//! src.scaleout: one scan of many files, split across DuckDB servers reached over
//! Quack.
//!
//! Each server reads its share of the files, filters them and, when the node
//! aggregates, pre-aggregates them. Duckle fetches every share's result and
//! finishes the aggregate. DuckDB Scales splits a query the same way: file
//! shares, partial aggregates, a final stage.
//!
//! What can be split is decided here, at plan time, from the node's own fields:
//! `sum`, `count`, `min` and `max` combine from their partials, and `avg` is
//! carried as a sum and a count. Anything else (a median, a distinct count) does
//! not combine from partials, so it is refused rather than computed wrongly.
//!
//! This module only writes SQL. Fetching the shares is `scaleout.rs` in the
//! engine crate, because how they are fetched is a measured constraint, not a
//! detail: see its module comment.

use super::{columns_list, quote_ident, string_prop};
use crate::{sql_escape, EngineError};
use serde_json::Value as JsonValue;

/// The port `quack_serve` listens on unless told otherwise.
pub const QUACK_PORT: u16 = 9494;

/// How the files are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanFormat {
    Parquet,
    Csv,
    Json,
}

impl ScanFormat {
    fn reader(self) -> &'static str {
        match self {
            ScanFormat::Parquet => "read_parquet",
            ScanFormat::Csv => "read_csv",
            ScanFormat::Json => "read_json",
        }
    }

    /// Whether a reader sniffs column types from the data. Each server would
    /// sniff its own share and could settle on other types than the next, so
    /// the types one DuckDB reading the whole pattern settles on are found once
    /// and handed to every server.
    pub fn sniffs_types(self) -> bool {
        !matches!(self, ScanFormat::Parquet)
    }
}

/// An aggregate that combines from per-server partials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SplitFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitAggregate {
    pub func: SplitFunc,
    /// None counts rows (`count(*)`).
    pub column: Option<String>,
    pub alias: String,
}

#[derive(Debug, Clone)]
pub struct ScaleOutSpec {
    pub node_id: String,
    /// `quack:host:port` for each server, in the order the node lists them.
    pub servers: Vec<String>,
    pub token: Option<String>,
    /// Plain HTTP. Quack's own default is TLS for any server not on this machine.
    pub disable_ssl: bool,
    /// The file or pattern every server reads its share of.
    pub path: String,
    pub format: ScanFormat,
    /// Extra reader options, as written (`header = true, delim = ';'`).
    pub read_options: Option<String>,
    pub filter: Option<String>,
    /// The columns sent back when nothing is aggregated. Empty means all.
    pub columns: Vec<String>,
    pub group_by: Vec<String>,
    pub aggregates: Vec<SplitAggregate>,
}

impl ScaleOutSpec {
    pub fn aggregates_rows(&self) -> bool {
        !self.group_by.is_empty() || !self.aggregates.is_empty()
    }

    pub fn quack_auth(&self) -> QuackAuth {
        QuackAuth { token: self.token.clone(), disable_ssl: self.disable_ssl }
    }
}

/// What every call to a Quack server carries: the token, and whether it
/// speaks plain HTTP.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QuackAuth {
    pub token: Option<String>,
    pub disable_ssl: bool,
}

/// The Quack address of each server a node lists. An entry is `host:port`,
/// `host` (port 9494), `quack:host:port`, or `[v6]:port`; entries come one per
/// line or separated by commas, or as a JSON array.
pub fn quack_servers(props: &JsonValue) -> Vec<String> {
    let raw: Vec<String> = match props.get("servers") {
        Some(JsonValue::Array(a)) => a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect(),
        Some(JsonValue::String(s)) => s.split(['\n', ',']).map(str::to_string).collect(),
        _ => Vec::new(),
    };
    raw.iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(quack_uri)
        .collect()
}

fn quack_uri(entry: &str) -> String {
    let s = entry.strip_prefix("quack:").unwrap_or(entry);
    let has_port = match s.strip_prefix('[') {
        Some(v6) => v6.contains("]:"),
        None => s.contains(':'),
    };
    if has_port {
        format!("quack:{s}")
    } else {
        format!("quack:{s}:{QUACK_PORT}")
    }
}

/// The host a `quack:` address reaches, for the domain policy.
pub fn quack_host(uri: &str) -> String {
    crate::policy::netloc_host(uri.strip_prefix("quack:").unwrap_or(uri))
}

/// Read a src.scaleout node.
pub fn spec_from_props(props: &JsonValue, node_id: &str) -> Result<ScaleOutSpec, EngineError> {
    const C: &str = "src.scaleout";
    let servers = quack_servers(props);
    if servers.is_empty() {
        return Err(EngineError::Config(format!(
            "{C}: name at least one Quack server (host:port), one per line"
        )));
    }
    let path = string_prop(props, "path")
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
        .ok_or_else(|| EngineError::Config(format!("{C}: the files to read are required")))?;
    let format = match string_prop(props, "format").as_deref().map(str::trim) {
        None | Some("") | Some("parquet") => ScanFormat::Parquet,
        Some("csv") => ScanFormat::Csv,
        Some("json") => ScanFormat::Json,
        Some(other) => {
            return Err(EngineError::Config(format!(
                "{C}: format '{other}' is not one of parquet, csv, json"
            )))
        }
    };
    let text = |key: &str| string_prop(props, key).map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    let columns = columns_list(props, "columns");
    let group_by = columns_list(props, "groupBy");
    let aggregates = split_aggregates(props)?;
    if !columns.is_empty() && (!group_by.is_empty() || !aggregates.is_empty()) {
        return Err(EngineError::Config(format!(
            "{C}: set Columns or Group by / Aggregations, not both. With aggregation the output is the \
             group columns and the aggregates"
        )));
    }
    Ok(ScaleOutSpec {
        node_id: node_id.to_string(),
        servers,
        token: text("token"),
        disable_ssl: props.get("disableSsl").and_then(JsonValue::as_bool).unwrap_or(false),
        path,
        format,
        read_options: text("readOptions"),
        filter: text("filter"),
        columns,
        group_by,
        aggregates,
    })
}

/// The node's aggregations, in the `{column, func, output}` shape the
/// Aggregations field writes (`function` / `alias` accepted too).
fn split_aggregates(props: &JsonValue) -> Result<Vec<SplitAggregate>, EngineError> {
    let Some(list) = props.get("aggregations").and_then(JsonValue::as_array) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for agg in list {
        let column = agg
            .get("column")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|c| !c.is_empty() && *c != "*")
            .map(str::to_string);
        // As in the Aggregate node: counting rows is the one thing a missing
        // function can mean. A named column without one would silently become a
        // row count where a sum was meant.
        let name = match agg
            .get("func")
            .or_else(|| agg.get("function"))
            .and_then(JsonValue::as_str)
            .map(|f| f.trim().to_lowercase())
            .filter(|f| !f.is_empty())
        {
            Some(f) => f,
            None => match &column {
                None => "count".to_string(),
                Some(c) => {
                    return Err(EngineError::Config(format!(
                        "src.scaleout: the aggregation on '{c}' needs a function (sum, count, min, max or avg)"
                    )))
                }
            },
        };
        let func = match name.as_str() {
            "count" => SplitFunc::Count,
            "sum" => SplitFunc::Sum,
            "min" => SplitFunc::Min,
            "max" => SplitFunc::Max,
            "avg" | "mean" => SplitFunc::Avg,
            other => {
                return Err(EngineError::Config(format!(
                    "src.scaleout: {other} cannot be split across servers (sum, count, min, max and avg \
                     can). Aggregate it after this node with an Aggregate node instead"
                )))
            }
        };
        if column.is_none() && func != SplitFunc::Count {
            return Err(EngineError::Config(format!("src.scaleout: {name} needs a column")));
        }
        let alias = agg
            .get("output")
            .or_else(|| agg.get("alias"))
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("{name}_{}", column.as_deref().unwrap_or("all")));
        out.push(SplitAggregate { func, column, alias });
    }
    Ok(out)
}

fn quoted_list(items: &[String]) -> String {
    items.iter().map(|f| format!("'{}'", sql_escape(f))).collect::<Vec<_>>().join(", ")
}

/// The reader over `files`. `columns`, when given, are the types the whole
/// pattern reads as (`name` and DuckDB type), handed to a reader that would
/// otherwise sniff them per server.
pub fn reader_sql(spec: &ScaleOutSpec, files: &[String], columns: &[(String, String)]) -> String {
    let mut options: Vec<String> = Vec::new();
    if !columns.is_empty() {
        let typed = columns
            .iter()
            .map(|(n, t)| format!("'{}': '{}'", sql_escape(n), sql_escape(t)))
            .collect::<Vec<_>>()
            .join(", ");
        options.push(format!("columns = {{{typed}}}"));
    }
    if let Some(o) = &spec.read_options {
        options.push(o.clone());
    }
    let opts = if options.is_empty() { String::new() } else { format!(", {}", options.join(", ")) };
    format!("{}([{}]{opts})", spec.format.reader(), quoted_list(files))
}

/// Whether the node's own read options already fix the column types.
pub fn types_given(spec: &ScaleOutSpec) -> bool {
    spec.read_options
        .as_deref()
        .is_some_and(|o| o.to_ascii_lowercase().contains("columns"))
}

fn partial_name(i: usize, part: &str) -> String {
    quote_ident(&format!("__duckle_part{i}{part}"))
}

/// The group columns and the partial aggregates one server computes over its
/// share. Multi-server mode builds its shares from the same terms.
pub(crate) fn partial_terms(group_by: &[String], aggregates: &[SplitAggregate]) -> Vec<String> {
    let mut select: Vec<String> = group_by.iter().map(|c| quote_ident(c)).collect();
    for (i, a) in aggregates.iter().enumerate() {
        let arg = a.column.as_deref().map(quote_ident).unwrap_or_else(|| "*".into());
        match a.func {
            SplitFunc::Count => select.push(format!("count({arg}) AS {}", partial_name(i, ""))),
            SplitFunc::Sum => select.push(format!("sum({arg}) AS {}", partial_name(i, ""))),
            SplitFunc::Min => select.push(format!("min({arg}) AS {}", partial_name(i, ""))),
            SplitFunc::Max => select.push(format!("max({arg}) AS {}", partial_name(i, ""))),
            SplitFunc::Avg => {
                select.push(format!("sum({arg}) AS {}", partial_name(i, "_sum")));
                select.push(format!("count({arg}) AS {}", partial_name(i, "_n")));
            }
        }
    }
    select
}

/// What one server runs over its share of the files.
pub fn share_sql(spec: &ScaleOutSpec, files: &[String], columns: &[(String, String)]) -> String {
    let projection = if spec.aggregates_rows() {
        partial_terms(&spec.group_by, &spec.aggregates).join(", ")
    } else if spec.columns.is_empty() {
        "*".to_string()
    } else {
        spec.columns.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ")
    };
    let mut sql = format!("SELECT {projection} FROM {}", reader_sql(spec, files, columns));
    if let Some(f) = &spec.filter {
        sql.push_str(&format!(" WHERE {f}"));
    }
    if !spec.group_by.is_empty() {
        let keys = spec.group_by.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ");
        sql.push_str(&format!(" GROUP BY {keys}"));
    }
    sql
}

/// The alias a share's result is attached under, read-only, in the run's
/// database. Each share's rows are kept in a DuckDB file of their own, table
/// `share`: a Parquet file has no 128-bit integer, so the HUGEINT a sum of
/// integers gives came back from one as a DOUBLE, which drops digits past 2^53.
pub fn part_alias(i: usize) -> String {
    format!("duckle_scaleout_part{i}")
}

/// What Duckle runs over the shares' results, attached as [`part_alias`], to
/// give the node's rows.
pub fn final_sql(spec: &ScaleOutSpec, parts: usize) -> String {
    // BY NAME: shares are separate reads, and one that matched no rows of a
    // column cannot be relied on to give it the same type as the others.
    let from = format!(
        "({})",
        (0..parts)
            .map(|i| format!("SELECT * FROM {}.share", part_alias(i)))
            .collect::<Vec<_>>()
            .join(" UNION ALL BY NAME ")
    );
    if !spec.aggregates_rows() {
        return format!("SELECT * FROM {from}");
    }
    combine_sql(&spec.group_by, &spec.aggregates, &from)
}

/// The node's aggregates, combined from the partials [`partial_terms`] gave,
/// over `from`: the shares' results, unioned.
pub(crate) fn combine_sql(group_by: &[String], aggregates: &[SplitAggregate], from: &str) -> String {
    let mut select: Vec<String> = group_by.iter().map(|c| quote_ident(c)).collect();
    for (i, a) in aggregates.iter().enumerate() {
        let alias = quote_ident(&a.alias);
        let p = partial_name(i, "");
        select.push(match a.func {
            // A count's partials sum to a HUGEINT; count(*) itself is a BIGINT.
            SplitFunc::Count => format!("CAST(sum({p}) AS BIGINT) AS {alias}"),
            SplitFunc::Sum => format!("sum({p}) AS {alias}"),
            SplitFunc::Min => format!("min({p}) AS {alias}"),
            SplitFunc::Max => format!("max({p}) AS {alias}"),
            SplitFunc::Avg => format!(
                "sum({}) / sum({}) AS {alias}",
                partial_name(i, "_sum"),
                partial_name(i, "_n")
            ),
        });
    }
    let mut sql = format!("SELECT {} FROM {from}", select.join(", "));
    if !group_by.is_empty() {
        let keys = group_by.iter().map(|c| quote_ident(c)).collect::<Vec<_>>().join(", ");
        sql.push_str(&format!(" GROUP BY {keys}"));
    }
    sql
}

/// The files dealt to each server: file `i` to server `i % n`, in name order,
/// so a server's share does not depend on how the listing came back. A server
/// with nothing to read is left out.
pub fn deal(files: &[String], servers: usize) -> Vec<Vec<String>> {
    let n = servers.max(1).min(files.len().max(1));
    let mut shares = vec![Vec::new(); n];
    for (i, f) in files.iter().enumerate() {
        shares[i % n].push(f.clone());
    }
    shares.retain(|s| !s.is_empty());
    shares
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn spec(props: JsonValue) -> ScaleOutSpec {
        spec_from_props(&props, "n1").unwrap()
    }

    #[test]
    fn a_server_without_a_port_gets_quacks_own() {
        let props = json!({ "servers": "w1.internal\nw2.internal:9000, quack:w3:9100\n\n[::1]:9200\n[fe80::1]" });
        assert_eq!(
            quack_servers(&props),
            [
                "quack:w1.internal:9494",
                "quack:w2.internal:9000",
                "quack:w3:9100",
                "quack:[::1]:9200",
                "quack:[fe80::1]:9494"
            ]
        );
        assert_eq!(quack_servers(&json!({ "servers": ["a:1", " b "] })), ["quack:a:1", "quack:b:9494"]);
        assert_eq!(quack_host("quack:W2.Internal:9000"), "w2.internal");
        assert_eq!(quack_host("quack:[::1]:9200"), "::1");
    }

    #[test]
    fn each_server_pre_aggregates_and_duckle_finishes() {
        let s = spec(json!({
            "servers": "a:1\nb:2", "path": "s3://b/*.parquet", "filter": "v > 10",
            "groupBy": ["k"],
            "aggregations": [
                { "column": "", "func": "count", "output": "n" },
                { "column": "v", "func": "sum", "output": "total" },
                { "column": "v", "func": "min" },
                { "column": "v", "func": "max" },
                { "column": "v", "func": "avg", "output": "mean" }
            ]
        }));
        let files = vec!["s3://b/1.parquet".to_string(), "s3://b/it's.parquet".to_string()];
        assert_eq!(
            share_sql(&s, &files, &[]),
            "SELECT \"k\", count(*) AS \"__duckle_part0\", sum(\"v\") AS \"__duckle_part1\", \
             min(\"v\") AS \"__duckle_part2\", max(\"v\") AS \"__duckle_part3\", \
             sum(\"v\") AS \"__duckle_part4_sum\", count(\"v\") AS \"__duckle_part4_n\" \
             FROM read_parquet(['s3://b/1.parquet', 's3://b/it''s.parquet']) WHERE v > 10 GROUP BY \"k\""
        );
        assert_eq!(
            final_sql(&s, 2),
            "SELECT \"k\", CAST(sum(\"__duckle_part0\") AS BIGINT) AS \"n\", sum(\"__duckle_part1\") AS \"total\", \
             min(\"__duckle_part2\") AS \"min_v\", max(\"__duckle_part3\") AS \"max_v\", \
             sum(\"__duckle_part4_sum\") / sum(\"__duckle_part4_n\") AS \"mean\" \
             FROM (SELECT * FROM duckle_scaleout_part0.share UNION ALL BY NAME SELECT * FROM duckle_scaleout_part1.share) \
             GROUP BY \"k\""
        );
    }

    #[test]
    fn without_aggregation_the_rows_come_back_as_they_are() {
        let s = spec(json!({ "servers": "a", "path": "/d/*.csv", "format": "csv",
                             "readOptions": "header = true", "columns": ["id", "v"] }));
        let typed = [("id".to_string(), "BIGINT".to_string()), ("v".to_string(), "DOUBLE".to_string())];
        assert_eq!(
            share_sql(&s, &["/d/a.csv".to_string()], &typed),
            "SELECT \"id\", \"v\" FROM read_csv(['/d/a.csv'], columns = {'id': 'BIGINT', 'v': 'DOUBLE'}, header = true)"
        );
        assert_eq!(final_sql(&s, 1), "SELECT * FROM (SELECT * FROM duckle_scaleout_part0.share)");
        assert!(s.format.sniffs_types() && !types_given(&s));
    }

    #[test]
    fn what_does_not_combine_from_partials_is_refused() {
        for func in ["median", "count_distinct", "approx_count_distinct", "string_agg"] {
            let err = spec_from_props(
                &json!({ "servers": "a", "path": "/x", "aggregations": [{ "column": "v", "func": func }] }),
                "n1",
            )
            .unwrap_err();
            assert!(format!("{err}").contains("cannot be split across servers"), "{func}: {err}");
        }
        let both = spec_from_props(
            &json!({ "servers": "a", "path": "/x", "columns": ["v"], "groupBy": ["k"] }),
            "n1",
        );
        assert!(both.is_err(), "Columns with Group by must be refused, not one of them ignored");
        assert!(spec_from_props(&json!({ "path": "/x" }), "n1").is_err(), "no server");
        assert!(spec_from_props(&json!({ "servers": "a" }), "n1").is_err(), "no files");
        assert!(spec_from_props(&json!({ "servers": "a", "path": "/x", "format": "orc" }), "n1").is_err());
    }

    #[test]
    fn files_are_dealt_in_turn_and_an_idle_server_is_left_out() {
        let files: Vec<String> = (0..5).map(|i| format!("f{i}")).collect();
        assert_eq!(deal(&files, 2), [vec!["f0", "f2", "f4"], vec!["f1", "f3"]]);
        assert_eq!(deal(&files[..1], 3), [vec!["f0"]]);
        assert_eq!(deal(&files, 1), [files.clone()]);
    }
}
