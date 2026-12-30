//! Multi-server mode: what DuckDB servers can run of a pipeline, split across
//! them over Quack, and everything else left where it was.
//!
//! The switch belongs to the run, like GPU acceleration: `DUCKLE_EXECUTION` is
//! `single` (the default, which changes nothing) or `multi`, with the servers in
//! `DUCKLE_QUACK_SERVERS` and their token in `DUCKLE_QUACK_TOKEN`. Settings,
//! `duckle-runner --execution` and MCP `run_pipeline` set them.
//!
//! What the servers can do is found once the pipeline has compiled, from the
//! compiled stages, as fragments. A fragment starts at a source the servers read
//! themselves: files, dealt out by file, or a Postgres, MySQL or SQLite table,
//! split into ranges of a key column. It takes in the row-by-row steps after the
//! source, one consumer at a time, and ends with an aggregate that combines from
//! per-server partials, with a file sink each server writes its own part of, or
//! with the rows coming back. Joins, sorts, windows, distinct and limits need
//! every row in one place, and the API, streaming and warehouse connectors are
//! read by Duckle itself, so those run on this machine.
//!
//! A fragment that neither shrinks the rows nor writes them stays here too:
//! sending every row back costs more than reading it locally (measured
//! 2026-12-02: 10% of 120M Parquet rows back from three servers took 0.93 s,
//! against 0.58 s read on one machine).
//!
//! No secret goes to a server. Quack keeps what a client sets, a temporary
//! secret included, for every later client of that server (measured on 2.0), so
//! each server reads the files and opens the databases with credentials of its
//! own.
//!
//! Only the source's stage changes: its runtime tries the servers first and, if
//! they cannot do the work (they do not see this machine's files, or cannot open
//! the database), runs the source here as it always did, and the rest of the
//! pipeline follows unchanged. This module writes SQL; `multi.rs` in the engine
//! crate runs it.

use super::scaleout::{self, QuackAuth, SplitAggregate, SplitFunc};
use super::{
    columns_from_props, quote_ident, relational_qualified, string_prop, PipelineDoc, Stage,
    StageKind,
};
use super::{db_dsn, raw_connstr, AttachParquetSourceSpec, RuntimeSpec};
use crate::{sql_escape, EngineError};
use serde_json::Value as JsonValue;
use std::collections::HashMap;

/// `single` or `multi`.
pub const EXECUTION_ENV: &str = "DUCKLE_EXECUTION";
/// The Quack servers, `host:port`, separated by commas or new lines.
pub const SERVERS_ENV: &str = "DUCKLE_QUACK_SERVERS";
/// The token every server was started with.
pub const TOKEN_ENV: &str = "DUCKLE_QUACK_TOKEN";
/// `1` when the servers speak plain HTTP (a private network).
pub const PLAIN_HTTP_ENV: &str = "DUCKLE_QUACK_PLAIN_HTTP";

/// Stands for a share's files, or a share's key range, in a template.
const MARK: &str = "\u{1}DUCKLE_SHARE\u{1}";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiConfig {
    /// `quack:host:port` for each server, in the order they were given.
    pub servers: Vec<String>,
    pub auth: QuackAuth,
}

/// The run's execution mode from the environment: `None` for single server.
pub fn config_from_env() -> Result<Option<MultiConfig>, EngineError> {
    let get = |k: &str| std::env::var(k).ok();
    config_from(
        get(EXECUTION_ENV).as_deref(),
        get(SERVERS_ENV).as_deref(),
        get(TOKEN_ENV).as_deref(),
        get(PLAIN_HTTP_ENV).as_deref(),
    )
}

pub fn config_from(
    mode: Option<&str>,
    servers: Option<&str>,
    token: Option<&str>,
    plain_http: Option<&str>,
) -> Result<Option<MultiConfig>, EngineError> {
    match mode.map(|m| m.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("single") => Ok(None),
        Some("multi") => {
            let servers = scaleout::quack_servers(
                &serde_json::json!({ "servers": servers.unwrap_or_default() }),
            );
            if servers.is_empty() {
                return Err(EngineError::Config(format!(
                    "Multi-server mode needs at least one Quack server: set {SERVERS_ENV} (host:port, \
                     separated by commas), or set {EXECUTION_ENV} back to single"
                )));
            }
            let token = token
                .map(str::trim)
                .filter(|t| !t.is_empty())
                .map(str::to_string);
            let disable_ssl = matches!(
                plain_http.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
                Some("1" | "true" | "yes" | "on")
            );
            Ok(Some(MultiConfig {
                servers,
                auth: QuackAuth { token, disable_ssl },
            }))
        }
        Some(other) => Err(EngineError::Config(format!(
            "{EXECUTION_ENV} is '{other}': it takes single or multi"
        ))),
    }
}

/// How a fragment's input is split.
#[derive(Debug, Clone, PartialEq)]
pub enum ShareSource {
    Files(FileShares),
    Ranges(RangeShares),
}

#[derive(Debug, Clone, PartialEq)]
pub struct FileShares {
    /// The source's SELECT, with `MARK` where its path was.
    pub select: String,
    /// The reader call alone, `MARK` for its files: what a DESCRIBE over the
    /// whole pattern reads, for a reader that sniffs its column types.
    pub reader: String,
    /// The path or pattern, as written.
    pub pattern: String,
    /// CSV or JSON whose node fixes no column types. Each server would sniff
    /// its own share and could settle on other types than the next, so the
    /// types the whole pattern reads as are found once and handed to all.
    pub sniffs: bool,
    /// A path on a file system rather than a URL: split only when the servers
    /// see the same files there as this machine.
    pub local: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RangeShares {
    /// What each server runs before reading: the database attached read-only,
    /// with no password. Empty for SQLite, which needs no attach.
    pub prepare: String,
    /// The read, `MARK` where the range predicate goes.
    pub read: String,
    /// The key column as the predicate names it.
    pub key: String,
    /// The predicate sits inside a quoted query (a `postgres_query` call), so
    /// its quotes are doubled.
    pub in_literal: bool,
    /// Run here, with this run's own connection: one row, `lo` and `hi`.
    pub bounds: String,
    /// A SQLite file on a file system: split only when the servers see the
    /// same file.
    pub local_file: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FragmentEnd {
    /// The last step's rows come back.
    Rows,
    /// Each server pre-aggregates its share; this machine combines them.
    Aggregate {
        group_by: Vec<String>,
        aggregates: Vec<SplitAggregate>,
    },
    /// Each server writes its share's part of the sink's output.
    Sink(ServerSink),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkMode {
    Overwrite,
    Append,
    ErrorIfExists,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ServerSink {
    /// The sink's path, which becomes the folder the parts go in.
    pub folder: String,
    /// The parts' extension: the sink file's own (`csv.gz`), or the format's.
    pub ext: String,
    /// The sink's COPY options, as it would have written its one file.
    pub options: String,
    pub mode: SinkMode,
}

/// One fragment, as planned: what the servers run, and what this machine runs
/// if they cannot.
#[derive(Debug, Clone)]
pub struct DistSpec {
    pub source_id: String,
    pub source: ShareSource,
    /// Each row-by-row step: node id and its SELECT over the step before.
    pub steps: Vec<(String, String)>,
    pub end: FragmentEnd,
    /// The node the fragment's result belongs to: the last step, the
    /// aggregate or the sink.
    pub end_id: String,
    pub config: MultiConfig,
    /// The source stage's own read-once runtime, run instead when the servers
    /// cannot take the fragment. `None` is a plain SQL stage.
    pub local: Option<AttachParquetSourceSpec>,
}

impl DistSpec {
    /// Every node the servers run, in order, source first.
    pub fn covered(&self) -> Vec<String> {
        let mut out = vec![self.source_id.clone()];
        out.extend(self.steps.iter().map(|(id, _)| id.clone()));
        if self.end_id != *out.last().unwrap_or(&String::new()) {
            out.push(self.end_id.clone());
        }
        out
    }

    /// Every piece of SQL this fragment sends to a server, for a check that
    /// nothing secret is in it.
    pub fn sent_sql(&self) -> String {
        let mut out = match &self.source {
            ShareSource::Files(f) => f.select.clone(),
            ShareSource::Ranges(r) => format!("{} {}", r.prepare, r.read),
        };
        for (_, select) in &self.steps {
            out.push(' ');
            out.push_str(select);
        }
        if let FragmentEnd::Sink(sink) = &self.end {
            out.push(' ');
            out.push_str(&sink.options);
        }
        out
    }

    /// The SELECT the source gives for one share: its files, or its range.
    pub fn source_select(&self, share: &str) -> String {
        match &self.source {
            ShareSource::Files(f) => f.select.replacen(MARK, share, 1),
            ShareSource::Ranges(r) => r.read.replacen(MARK, share, 1),
        }
    }

    /// The source's rows followed through every step, for one share.
    fn chain(&self, source_select: &str) -> String {
        let mut ctes = vec![format!(
            "{} AS ({source_select})",
            quote_ident(&self.source_id)
        )];
        for (id, select) in &self.steps {
            ctes.push(format!("{} AS ({select})", quote_ident(id)));
        }
        let last = self
            .steps
            .last()
            .map(|(id, _)| id.as_str())
            .unwrap_or(&self.source_id);
        format!(
            "WITH {} SELECT * FROM {}",
            ctes.join(", "),
            quote_ident(last)
        )
    }

    /// What a server runs for one share whose rows come back: the rows, or the
    /// partial aggregates.
    pub fn share_query(&self, source_select: &str) -> String {
        let chain = self.chain(source_select);
        match &self.end {
            FragmentEnd::Aggregate {
                group_by,
                aggregates,
            } => {
                let mut sql = format!(
                    "SELECT {} FROM ({chain}) AS duckle_rows",
                    scaleout::partial_terms(group_by, aggregates).join(", ")
                );
                if !group_by.is_empty() {
                    let keys = group_by
                        .iter()
                        .map(|c| quote_ident(c))
                        .collect::<Vec<_>>()
                        .join(", ");
                    sql.push_str(&format!(" GROUP BY {keys}"));
                }
                sql
            }
            _ => chain,
        }
    }

    /// What a server runs to write one share's part of a server-written sink.
    pub fn share_copy(&self, source_select: &str, part: &str) -> Option<String> {
        let FragmentEnd::Sink(sink) = &self.end else {
            return None;
        };
        Some(format!(
            "COPY ({}) TO '{}' {}",
            self.chain(source_select),
            sql_escape(part),
            sink.options
        ))
    }

    /// The fragment's rows, over the shares' results: `from` unions them.
    pub fn final_query(&self, from: &str) -> String {
        match &self.end {
            FragmentEnd::Aggregate {
                group_by,
                aggregates,
            } => scaleout::combine_sql(group_by, aggregates, from),
            _ => format!("SELECT * FROM {from}"),
        }
    }
}

/// The files given to share `i`, for its reader: a list of quoted paths.
pub fn files_arg(files: &[String], columns: &[(String, String)]) -> String {
    let list = files
        .iter()
        .map(|f| format!("'{}'", sql_escape(f)))
        .collect::<Vec<_>>()
        .join(", ");
    if columns.is_empty() {
        format!("[{list}]")
    } else {
        let typed = columns
            .iter()
            .map(|(n, t)| format!("'{}': '{}'", sql_escape(n), sql_escape(t)))
            .collect::<Vec<_>>()
            .join(", ");
        format!("[{list}], columns = {{{typed}}}")
    }
}

/// The predicate for share `i` of `n` over `lo..=hi`. The first share takes
/// everything below its end and the last everything from its start, NULL keys
/// included, so a row added beyond the bounds after they were read, or a row
/// with no key, still lands in exactly one share.
pub fn range_predicate(key: &str, lo: i64, hi: i64, i: usize, n: usize) -> String {
    if n <= 1 {
        return "TRUE".into();
    }
    let span = (hi as i128 - lo as i128 + 1).max(1);
    let width = (span + n as i128 - 1) / n as i128;
    let start = lo as i128 + width * i as i128;
    let end = start + width;
    if i == 0 {
        format!("{key} < {end}")
    } else if i + 1 == n {
        format!("({key} >= {start} OR {key} IS NULL)")
    } else {
        format!("{key} >= {start} AND {key} < {end}")
    }
}

/// Fill a range read's predicate in.
pub fn range_read(r: &RangeShares, predicate: &str) -> String {
    let p = if r.in_literal {
        sql_escape(predicate)
    } else {
        predicate.to_string()
    };
    r.read.replacen(MARK, &p, 1)
}

/// What multi-server mode does with a pipeline: the fragments, and a note for
/// every source it read here instead and why.
#[derive(Debug, Default)]
pub struct Plan {
    /// The index of each fragment's source stage, and the fragment.
    pub fragments: Vec<(usize, DistSpec)>,
    pub notes: Vec<String>,
}

/// File sources the servers can read: a `read_*` call over a path or pattern.
const FILE_SOURCES: &[&str] = &[
    "src.parquet",
    "src.csv",
    "src.tsv",
    "src.json",
    "src.jsonl",
    "src.s3",
    "src.gcs",
    "src.azureblob",
    "src.minio",
    "src.r2",
    "src.b2",
];

/// Database sources split into key ranges.
const RANGE_SOURCES: &[&str] = &[
    "src.postgres",
    "src.cockroach",
    "src.mysql",
    "src.mariadb",
    "src.sqlite",
];

/// Steps that work row by row: each output row comes from one input row, so a
/// share's rows through the step are the step's rows for that share. Anything
/// that looks across rows (a sort, a window, a join, distinct, a limit, a
/// running total, a z-score) is not here.
const ROW_STEPS: &[&str] = &[
    "xf.filter",
    "xf.log",
    "xf.project",
    "xf.addcol",
    "xf.coalesce",
    "xf.pyexpr",
    "xf.cast",
    "xf.rename",
    "xf.drop",
    "xf.dropcol",
    "xf.reorder",
    "xf.map",
    "xf.regex",
    "xf.regex.extract",
    "xf.regex.match",
    "xf.trim",
    "xf.case",
    "xf.length",
    "xf.substring",
    "xf.concat",
    "xf.split",
    "xf.format",
    "xf.url.parse",
    "xf.hash",
    "xf.ip.parse",
    "xf.num.round",
    "xf.num.abs",
    "xf.num.mod",
    "xf.num.power",
    "xf.num.sqrt",
    "xf.num.log",
    "xf.num.clamp",
    "xf.num.sign",
    "xf.fill_constant",
    "xf.row_hash",
    "xf.dt.bin",
    "xf.dt.parse",
    "xf.dt.format",
    "xf.dt.extract",
    "xf.dt.trunc",
    "xf.dt.tz",
    "xf.dt.add",
    "xf.dt.diff",
    "xf.dt.epoch",
    "xf.json.parse",
    "xf.json.stringify",
    "xf.json.path",
    "xf.text.similarity",
    "xf.text.base64",
    "xf.text.padding",
    "xf.text.match",
    "xf.text.reverse",
    "xf.text.repeat",
    "xf.text.replace",
    "xf.text.slug",
    "xf.text.strip_html",
    "xf.arr.length",
    "xf.arr.element",
    "xf.arr.contains",
];

/// Steps whose rows are fewer or narrower than their input's, which is what
/// makes sending a share's rows back pay.
const SHRINKING_STEPS: &[&str] = &["xf.filter", "xf.project", "xf.drop", "xf.dropcol"];

/// File sinks a server can write a part of.
const FILE_SINKS: &[&str] = &[
    "snk.parquet",
    "snk.csv",
    "snk.tsv",
    "snk.json",
    "snk.jsonl",
    "snk.s3",
    "snk.gcs",
    "snk.azureblob",
    "snk.minio",
    "snk.r2",
    "snk.b2",
];

/// What multi-server mode can do with these stages.
pub fn plan(stages: &[Stage], doc: &PipelineDoc, config: &MultiConfig) -> Plan {
    let mut out = Plan::default();
    let props: HashMap<&str, JsonValue> = doc
        .nodes
        .iter()
        .map(|n| {
            (
                n.id.as_str(),
                n.data.properties.clone().unwrap_or(JsonValue::Null),
            )
        })
        .collect();
    let aliased: HashMap<&str, bool> = doc
        .nodes
        .iter()
        .map(|n| {
            (
                n.id.as_str(),
                n.data
                    .alias
                    .as_deref()
                    .is_some_and(|a| !a.trim().is_empty()),
            )
        })
        .collect();
    let index: HashMap<&str, usize> = stages
        .iter()
        .enumerate()
        .map(|(i, s)| (s.node_id.as_str(), i))
        .collect();
    let run_vars = super::run_var_names(doc);
    for (i, stage) in stages.iter().enumerate() {
        let cid = stage.component_id.as_str();
        if !FILE_SOURCES.contains(&cid) && !RANGE_SOURCES.contains(&cid) {
            continue;
        }
        let node_props = props
            .get(stage.node_id.as_str())
            .cloned()
            .unwrap_or(JsonValue::Null);
        // A run variable's value is set while the run goes, into this
        // machine's database, which no server has: a server would read the
        // name as written, and a query comparing with it finds nothing.
        if let Some((_, name)) = super::run_var_in_settings(Some(&node_props), &run_vars) {
            out.notes.push(format!(
                "{}: read here: it reads the run variable `{name}`, which no server has",
                stage.node_id
            ));
            continue;
        }
        let local = match &stage.runtime {
            None => None,
            Some(RuntimeSpec::AttachParquetSource(s)) if RANGE_SOURCES.contains(&cid) => {
                Some(s.clone())
            }
            Some(_) => {
                out.notes.push(format!(
                    "{}: read here: its read runs outside DuckDB",
                    stage.node_id
                ));
                continue;
            }
        };
        let source = match source_shares(stage, &node_props) {
            Ok(s) => s,
            Err(why) => {
                out.notes
                    .push(format!("{}: read here: {why}", stage.node_id));
                continue;
            }
        };
        // Follow the one consumer at a time while the next node is a step a
        // share can run.
        let mut steps: Vec<(String, String)> = Vec::new();
        let mut end = FragmentEnd::Rows;
        let mut cur = stage.node_id.clone();
        let mut covered_up_to = i;
        loop {
            let Some(next) = sole_consumer(doc, &cur) else {
                break;
            };
            let Some(&j) = index.get(next.as_str()) else {
                break;
            };
            if j <= covered_up_to {
                break;
            }
            let st = &stages[j];
            let next_props = props.get(next.as_str()).cloned().unwrap_or(JsonValue::Null);
            if let Some(select) = row_step(st, &cur, doc) {
                // A step with a friendly name is read by name by SQL elsewhere,
                // and its relation would not exist.
                if aliased.get(next.as_str()).copied().unwrap_or(false) {
                    break;
                }
                steps.push((next.clone(), select));
                cur = next;
                covered_up_to = j;
                continue;
            }
            if matches!(st.component_id.as_str(), "xf.agg" | "xf.groupby") && st.runtime.is_none() {
                if let Some((group_by, aggregates)) = combinable_aggregate(&next_props) {
                    end = FragmentEnd::Aggregate {
                        group_by,
                        aggregates,
                    };
                    cur = next;
                }
                break;
            }
            if let Some(sink) = server_sink(st, &cur) {
                end = FragmentEnd::Sink(sink);
                cur = next;
            }
            break;
        }
        let shrinks = steps.iter().any(|(id, _)| {
            index
                .get(id.as_str())
                .is_some_and(|&k| SHRINKING_STEPS.contains(&stages[k].component_id.as_str()))
        });
        if matches!(end, FragmentEnd::Rows) && !shrinks {
            out.notes.push(format!(
                "{}: read here: nothing after it on the servers would shrink its rows, and sending \
                 every row back costs more than reading it here",
                stage.node_id
            ));
            continue;
        }
        // A covered step another stage names directly (raw SQL) would be
        // missing: its relation is never made here.
        let covered: Vec<&str> = std::iter::once(stage.node_id.as_str())
            .chain(steps.iter().map(|(id, _)| id.as_str()))
            .collect();
        let hidden = stages.iter().any(|s| {
            !covered.contains(&s.node_id.as_str())
                && s.node_id != cur
                && covered
                    .iter()
                    .any(|c| *c != cur && s.sql.contains(&quote_ident(c)))
        });
        if hidden {
            out.notes.push(format!(
                "{}: read here: another step's SQL names a step the servers would run",
                stage.node_id
            ));
            continue;
        }
        out.fragments.push((
            i,
            DistSpec {
                source_id: stage.node_id.clone(),
                source,
                steps,
                end,
                end_id: cur,
                config: config.clone(),
                local,
            },
        ));
    }
    out
}

/// Give each fragment's source stage its multi-server runtime.
pub fn apply(stages: &mut [Stage], plan: Plan) {
    for (i, spec) in plan.fragments {
        stages[i].runtime = Some(RuntimeSpec::Distributed(Box::new(spec)));
        stages[i].cache_output = false;
    }
}

/// The node that is the only one reading `id`, over a plain data link.
fn sole_consumer(doc: &PipelineDoc, id: &str) -> Option<String> {
    let mut outs = doc.edges.iter().filter(|e| e.source == id);
    let e = outs.next()?;
    if outs.next().is_some() {
        return None;
    }
    if !matches!(e.source_handle.as_deref(), None | Some("" | "main")) {
        return None;
    }
    if let Some(d) = &e.data {
        if d.connection_type != "main"
            || d.breakpoint
                .as_deref()
                .is_some_and(|b| !b.trim().is_empty())
        {
            return None;
        }
    }
    // The consumer reads only this.
    if doc.edges.iter().filter(|x| x.target == e.target).count() != 1 {
        return None;
    }
    let disabled = doc
        .nodes
        .iter()
        .find(|n| n.id == e.target)
        .and_then(|n| n.data.disabled)
        .unwrap_or(false);
    (!disabled).then(|| e.target.clone())
}

/// `CREATE OR REPLACE VIEW "<id>" AS <select>` (or TABLE): the select.
fn view_select<'a>(sql: &'a str, id: &str) -> Option<&'a str> {
    let sql = sql.trim().trim_end_matches(';').trim();
    let ident = quote_ident(id);
    let select = sql
        .strip_prefix(&format!("CREATE OR REPLACE VIEW {ident} AS "))
        .or_else(|| sql.strip_prefix(&format!("CREATE OR REPLACE TABLE {ident} AS ")))?;
    (!select.contains(';')).then_some(select)
}

/// How many times `word` appears as a whole word, ignoring case.
fn word_count(sql: &str, word: &str) -> usize {
    let upper = sql.to_ascii_uppercase();
    let bytes = upper.as_bytes();
    upper
        .match_indices(word)
        .filter(|(at, _)| {
            let before = at.checked_sub(1).map(|b| bytes[b]);
            let after = bytes.get(at + word.len()).copied();
            let edge =
                |c: Option<u8>| c.map_or(true, |c| !(c.is_ascii_alphanumeric() || c == b'_'));
            edge(before) && edge(after)
        })
        .count()
}

/// The select of a row-by-row step over `upstream`, when the step is one a
/// share can run: a listed component, one plain view over `upstream` and
/// nothing else, with no subquery and no window.
fn row_step(stage: &Stage, upstream: &str, doc: &PipelineDoc) -> Option<String> {
    if !ROW_STEPS.contains(&stage.component_id.as_str())
        || stage.runtime.is_some()
        || stage.kind != StageKind::View
        || stage.no_output_relation
    {
        return None;
    }
    let select = view_select(&stage.sql, &stage.node_id)?;
    if word_count(select, "SELECT") != 1 || word_count(select, "OVER") != 0 {
        return None;
    }
    if select.matches(&quote_ident(upstream)).count() != 1 {
        return None;
    }
    // No other node's relation: a server has none of them.
    let names_another = doc
        .nodes
        .iter()
        .any(|n| n.id != upstream && select.contains(&quote_ident(&n.id)));
    (!names_another).then(|| select.to_string())
}

/// The aggregate node's group columns and aggregates, when every one of them
/// combines from per-server partials. Read the way `build_aggregate` reads the
/// node, so the columns come out named the same.
fn combinable_aggregate(props: &JsonValue) -> Option<(Vec<String>, Vec<SplitAggregate>)> {
    // A HAVING clause is written against the input's columns, which the
    // combining step no longer has.
    if string_prop(props, "havingClause")
        .or_else(|| string_prop(props, "having"))
        .is_some_and(|h| !h.trim().is_empty())
    {
        return None;
    }
    let group_by: Vec<String> = columns_from_props(props, "groupKeys")
        .or_else(|| columns_from_props(props, "groupBy"))
        .unwrap_or_default();
    let list = props
        .get("aggregations")
        .and_then(JsonValue::as_array)
        .cloned()
        .unwrap_or_default();
    let mut aggregates = Vec::new();
    for agg in &list {
        let column = agg
            .get("column")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|c| !c.is_empty())
            .unwrap_or("*");
        let func = match agg
            .get("function")
            .or_else(|| agg.get("func"))
            .and_then(JsonValue::as_str)
        {
            Some(f) => f.to_uppercase(),
            None if column == "*" => "COUNT".to_string(),
            None => return None,
        };
        let split = match func.as_str() {
            "COUNT" => SplitFunc::Count,
            "SUM" => SplitFunc::Sum,
            "MIN" => SplitFunc::Min,
            "MAX" => SplitFunc::Max,
            "AVG" | "MEAN" => SplitFunc::Avg,
            _ => return None,
        };
        let alias = agg
            .get("alias")
            .or_else(|| agg.get("output"))
            .and_then(JsonValue::as_str)
            .map(String::from)
            .unwrap_or_else(|| format!("{}_{}", func.to_lowercase(), column.replace('*', "all")));
        let column = (column != "*").then(|| column.to_string());
        if column.is_none() && split != SplitFunc::Count {
            return None;
        }
        aggregates.push(SplitAggregate {
            func: split,
            column,
            alias,
        });
    }
    if group_by.is_empty() && aggregates.is_empty() {
        aggregates.push(SplitAggregate {
            func: SplitFunc::Count,
            column: None,
            alias: "row_count".into(),
        });
    }
    Some((group_by, aggregates))
}

/// A file sink reading `upstream` that each server can write its part of.
fn server_sink(stage: &Stage, upstream: &str) -> Option<ServerSink> {
    if !FILE_SINKS.contains(&stage.component_id.as_str())
        || stage.kind != StageKind::Sink
        || stage.runtime.is_some()
    {
        return None;
    }
    let mode = match stage.sink_mode.as_deref() {
        None | Some("" | "overwrite") => SinkMode::Overwrite,
        Some("append") => SinkMode::Append,
        Some("error") => SinkMode::ErrorIfExists,
        Some(_) => return None,
    };
    let path = stage.sink_path.clone()?;
    let copy = stage.sql.trim().trim_end_matches(';');
    let head = format!("COPY (SELECT * FROM {}) TO '", quote_ident(upstream));
    let rest = copy.strip_prefix(&head)?;
    // The destination literal, then the options.
    let mut end = None;
    let bytes = rest.as_bytes();
    let mut k = 0;
    while k < bytes.len() {
        if bytes[k] == b'\'' {
            if bytes.get(k + 1) == Some(&b'\'') {
                k += 2;
                continue;
            }
            end = Some(k);
            break;
        }
        k += 1;
    }
    let options = rest[end? + 1..].trim();
    let upper = options.to_ascii_uppercase();
    if !options.starts_with('(')
        || !options.ends_with(')')
        || upper.contains("PARTITION_BY")
        || upper.contains("PER_THREAD_OUTPUT")
        || upper.contains("FILENAME_PATTERN")
        || options.contains(';')
    {
        return None;
    }
    // Written in place on each server: there is no file to rename afterwards.
    let options = options
        .split(", ")
        .filter(|o| !o.to_ascii_uppercase().contains("USE_TMP_FILE"))
        .collect::<Vec<_>>()
        .join(", ");
    let options = if options.ends_with(')') {
        options
    } else {
        format!("{options})")
    };
    let format = upper
        .split(|c: char| c == ',' || c == '(' || c == ')')
        .map(str::trim)
        .find_map(|o| o.strip_prefix("FORMAT "))
        .map(|f| f.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "parquet".into());
    let name = path.rsplit(['/', '\\']).next().unwrap_or(&path);
    let ext = match name.split_once('.') {
        Some((_, e)) if !e.is_empty() => e.to_string(),
        _ => format,
    };
    Some(ServerSink {
        folder: path,
        ext,
        options,
        mode,
    })
}

/// How a source's input is split, or why it is read here.
fn source_shares(stage: &Stage, props: &JsonValue) -> Result<ShareSource, String> {
    let cid = stage.component_id.as_str();
    if FILE_SOURCES.contains(&cid) {
        if stage.kind != StageKind::View {
            return Err("its reader runs outside DuckDB".into());
        }
        let select = view_select(&stage.sql, &stage.node_id).ok_or("it is not one plain read")?;
        return file_shares(select).map(ShareSource::Files);
    }
    range_shares(cid, props).map(ShareSource::Ranges)
}

const READERS: &[&str] = &[
    "read_parquet",
    "read_csv_auto",
    "read_csv",
    "read_json_auto",
    "read_json",
    "read_ndjson_auto",
    "read_ndjson",
];

/// The select's one reader call over a path or pattern of files.
fn file_shares(select: &str) -> Result<FileShares, String> {
    let calls: Vec<(usize, &str)> = READERS
        .iter()
        .flat_map(|r| {
            let open = format!("{r}(");
            select
                .match_indices(&open)
                .filter(move |(at, _)| {
                    // `read_csv(` is not the start of `read_csv_auto(`, but the
                    // reverse check matters: a match must not continue a name.
                    let before = at.checked_sub(1).map(|b| select.as_bytes()[b]);
                    before.map_or(true, |c| !(c.is_ascii_alphanumeric() || c == b'_'))
                })
                .map(|(at, _)| (at, *r))
                .collect::<Vec<_>>()
        })
        .collect();
    let [(at, reader)] = calls.as_slice() else {
        return Err("it is not one file reader".into());
    };
    let arg_start = at + reader.len() + 1;
    let bytes = select.as_bytes();
    if bytes.get(arg_start) != Some(&b'\'') {
        return Err("its files are not a quoted path".into());
    }
    // The path literal: '' is a quote inside it.
    let mut k = arg_start + 1;
    let mut path = String::new();
    loop {
        match bytes.get(k) {
            None => return Err("its path never ends".into()),
            Some(b'\'') if bytes.get(k + 1) == Some(&b'\'') => {
                path.push('\'');
                k += 2;
            }
            Some(b'\'') => break,
            Some(_) => {
                let ch = select[k..].chars().next().unwrap_or_default();
                path.push(ch);
                k += ch.len_utf8();
            }
        }
    }
    let arg_end = k + 1;
    // The call's closing parenthesis, outside quotes.
    let (mut depth, mut quoted, mut close) = (1usize, false, None);
    for (off, c) in select[arg_end..].char_indices() {
        match c {
            '\'' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => {
                depth -= 1;
                if depth == 0 {
                    close = Some(arg_end + off);
                    break;
                }
            }
            _ => {}
        }
    }
    let close = close.ok_or("its reader never closes")?;
    if !path.contains(['*', '?', '[']) {
        return Err("it is one file, which is not split".into());
    }
    let call = &select[*at..=close];
    let lower = call.to_ascii_lowercase();
    let typed = lower.contains("columns") || lower.contains("types") || lower.contains("dtypes");
    Ok(FileShares {
        select: format!("{}{MARK}{}", &select[..arg_start], &select[arg_end..]),
        reader: format!(
            "{}{MARK}{}",
            &select[*at..arg_start],
            &select[arg_end..=close]
        ),
        sniffs: !reader.starts_with("read_parquet") && !typed,
        local: !path.contains("://"),
        pattern: path,
    })
}

/// A stable short name for a database a server attaches: the same database
/// gets the same name on every run, and two databases never share one.
fn attach_alias(kind: &str, dsn: &str) -> String {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in kind.bytes().chain([0]).chain(dsn.bytes()) {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    format!("duckle_db_{h:016x}")
}

/// A database source split into ranges of its `splitColumn`.
fn range_shares(cid: &str, props: &JsonValue) -> Result<RangeShares, String> {
    let text = |k: &str| {
        string_prop(props, k)
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    };
    let key = text("splitColumn").ok_or("name a Split column to read it across the servers")?;
    if cid == "src.sqlite" {
        let database = text("database").ok_or("it names no database file")?;
        if text("sql").is_some() {
            return Err("a SQLite query is read here; name a table to split it".into());
        }
        let table = text("tableName").ok_or("it names no table")?;
        let scan = format!(
            "sqlite_scan('{}', '{}')",
            sql_escape(&database),
            sql_escape(&table)
        );
        return Ok(RangeShares {
            prepare: String::new(),
            read: format!("SELECT * FROM {scan} WHERE {MARK}"),
            key: quote_ident(&key),
            in_literal: false,
            bounds: format!(
                "SELECT min({k}) AS lo, max({k}) AS hi FROM {scan}",
                k = quote_ident(&key)
            ),
            local_file: (!database.contains("://")).then_some(database),
        });
    }
    let (ext, port, func) = match cid {
        "src.mysql" | "src.mariadb" => ("mysql", 3306, "mysql_query"),
        _ => ("postgres", 5432, "postgres_query"),
    };
    // Extra parameters are appended to the connection string as written, so a
    // password among them would go to every server.
    if string_prop(props, "connParams")
        .or_else(|| string_prop(props, "extraParams"))
        .is_some_and(|p| p.to_ascii_lowercase().contains("password"))
    {
        return Err(
            "its extra connection parameters hold a password, which no server is sent".into(),
        );
    }
    if raw_connstr(props).is_some() {
        return Err(
            "it connects with a connection string, which Duckle cannot take the password out of; \
             use the host and port fields"
                .into(),
        );
    }
    let dsn = db_dsn(props, ext, port, false);
    if dsn.is_empty() {
        return Err("it names no host".into());
    }
    let alias = attach_alias(ext, &dsn);
    let prepare = format!(
        "ATTACH IF NOT EXISTS '{}' AS {alias} (TYPE {}, READ_ONLY);",
        sql_escape(&dsn),
        ext.to_uppercase()
    );
    // The database's own quoting, for SQL that runs inside it.
    let dialect = |s: &str| {
        if ext == "mysql" {
            format!("`{}`", s.replace('`', "``"))
        } else {
            quote_ident(s)
        }
    };
    let query = text("sql").or_else(|| text("query"));
    let schema = text("schemaName");
    let table = text("tableName");
    // Here, with the run's own connection (attached as duckle_src): the bounds
    // are worked out where they are cheap, inside the database.
    let here = super::db_attach(props, ext, port, true);
    let (read, key_sql, in_literal, inner) = match (&query, &table) {
        (Some(q), _) => {
            let q = q.trim().trim_end_matches(';');
            let read = format!(
                "SELECT * FROM {func}('{alias}', '{}')",
                sql_escape(&format!("SELECT * FROM ({q}) AS duckle_q WHERE {MARK}"))
            );
            (read, dialect(&key), true, format!("({q}) AS duckle_q"))
        }
        (None, Some(t)) => {
            let from = relational_qualified(&alias, cid, schema.as_deref(), t);
            let inner = match (ext, &schema) {
                ("postgres", Some(s)) => format!("{}.{}", dialect(s), dialect(t)),
                ("postgres", None) => format!("{}.{}", dialect("public"), dialect(t)),
                _ => dialect(t),
            };
            (
                format!("SELECT * FROM {from} WHERE {MARK}"),
                quote_ident(&key),
                false,
                inner,
            )
        }
        (None, None) => return Err("it names no table or query".into()),
    };
    let k = dialect(&key);
    let bounds = format!(
        "{here}SELECT * FROM {func}('duckle_src', '{}')",
        sql_escape(&format!(
            "SELECT min({k}) AS lo, max({k}) AS hi FROM {inner}"
        ))
    );
    Ok(RangeShares {
        prepare,
        read,
        key: key_sql,
        in_literal,
        bounds,
        local_file: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::compile;

    fn pipeline_from_json(s: &str) -> PipelineDoc {
        serde_json::from_str(s).expect("valid pipeline JSON")
    }

    fn cfg() -> MultiConfig {
        config_from(Some("multi"), Some("w1:9494, w2"), Some("tok"), Some("1"))
            .unwrap()
            .unwrap()
    }

    fn planned(json: &str) -> (Vec<Stage>, Plan) {
        let doc = pipeline_from_json(json);
        let compiled = compile(&doc).unwrap();
        let p = plan(&compiled.stages, &doc, &cfg());
        (compiled.stages, p)
    }

    fn node(id: &str, cid: &str, props: &str) -> String {
        format!(
            r#"{{"id":"{id}","position":{{"x":0,"y":0}},"data":{{"label":"{id}","componentId":"{cid}","properties":{props}}}}}"#
        )
    }

    fn edge(a: &str, b: &str) -> String {
        format!(
            r#"{{"id":"{a}{b}","source":"{a}","target":"{b}","data":{{"connectionType":"main"}}}}"#
        )
    }

    fn doc(nodes: &[String], edges: &[String]) -> String {
        format!(
            r#"{{"nodes":[{}],"edges":[{}]}}"#,
            nodes.join(","),
            edges.join(",")
        )
    }

    #[test]
    fn single_is_the_default_and_multi_needs_a_server() {
        assert_eq!(config_from(None, None, None, None).unwrap(), None);
        assert_eq!(
            config_from(Some("single"), Some("w1"), None, None).unwrap(),
            None
        );
        let c = cfg();
        assert_eq!(c.servers, vec!["quack:w1:9494", "quack:w2:9494"]);
        assert_eq!(
            c.auth,
            QuackAuth {
                token: Some("tok".into()),
                disable_ssl: true
            }
        );
        let none = config_from(Some("multi"), Some(" , "), None, None)
            .unwrap_err()
            .to_string();
        assert!(none.contains(SERVERS_ENV), "{none}");
        let odd = config_from(Some("cluster"), Some("w1"), None, None)
            .unwrap_err()
            .to_string();
        assert!(odd.contains("single or multi"), "{odd}");
    }

    #[test]
    fn a_filter_and_an_aggregate_over_files_run_on_the_servers() {
        let (stages, p) = planned(&doc(
            &[
                node(
                    "s",
                    "src.csv",
                    r#"{"path":"/data/o/*.csv","hasHeader":true}"#,
                ),
                node("f", "xf.filter", r#"{"predicate":"status = 'paid'"}"#),
                node(
                    "a",
                    "xf.agg",
                    r#"{"groupKeys":["region"],"aggregations":[{"column":"amount","func":"sum","output":"total"},{"column":"","func":"count","output":"n"},{"column":"amount","func":"avg"}]}"#,
                ),
                node(
                    "k",
                    "snk.duckdb",
                    r#"{"database":"/out/x.duckdb","tableName":"t"}"#,
                ),
            ],
            &[edge("s", "f"), edge("f", "a"), edge("a", "k")],
        ));
        assert_eq!(p.fragments.len(), 1, "{:?}", p.notes);
        let (i, spec) = &p.fragments[0];
        assert_eq!(stages[*i].node_id, "s");
        assert_eq!(spec.covered(), vec!["s", "f", "a"]);
        assert_eq!(spec.end_id, "a");
        let ShareSource::Files(f) = &spec.source else {
            panic!("files")
        };
        assert_eq!(f.pattern, "/data/o/*.csv");
        assert!(f.sniffs && f.local);
        let share =
            spec.share_query(&spec.source_select(&files_arg(&["/data/o/a.csv".into()], &[])));
        assert_eq!(
            share,
            "SELECT \"region\", sum(\"amount\") AS \"__duckle_part0\", count(*) AS \"__duckle_part1\", \
             sum(\"amount\") AS \"__duckle_part2_sum\", count(\"amount\") AS \"__duckle_part2_n\" FROM \
             (WITH \"s\" AS (SELECT * FROM read_csv_auto(['/data/o/a.csv'], header=true)), \
             \"f\" AS (SELECT * FROM \"s\" WHERE status = 'paid') SELECT * FROM \"f\") AS duckle_rows \
             GROUP BY \"region\""
        );
        // The same names the Aggregate node gives.
        let fin = spec.final_query("parts");
        assert!(
            fin.contains("AS \"total\"")
                && fin.contains("AS \"n\"")
                && fin.contains("AS \"avg_amount\""),
            "{fin}"
        );
    }

    #[test]
    fn a_reader_that_sniffs_takes_the_types_the_whole_pattern_reads_as() {
        let f = file_shares("SELECT * FROM read_csv_auto('/d/*.csv', header=true)").unwrap();
        let arg = files_arg(
            &["/d/a.csv".into(), "/d/b.csv".into()],
            &[("v".into(), "VARCHAR".into())],
        );
        assert_eq!(
            f.select.replacen(MARK, &arg, 1),
            "SELECT * FROM read_csv_auto(['/d/a.csv', '/d/b.csv'], columns = {'v': 'VARCHAR'}, header=true)"
        );
        assert_eq!(
            f.reader.replacen(MARK, "'/d/*.csv'", 1),
            "read_csv_auto('/d/*.csv', header=true)"
        );
        // Parquet carries its types; a node that fixes them needs no sniff.
        assert!(
            !file_shares("SELECT a FROM read_parquet('s3://b/*.parquet')")
                .unwrap()
                .sniffs
        );
        assert!(
            !file_shares("SELECT * FROM read_csv('/d/*.csv', columns={'a':'INT'})")
                .unwrap()
                .sniffs
        );
        assert!(
            !file_shares("SELECT * FROM read_parquet('s3://b/*.parquet')")
                .unwrap()
                .local
        );
        // A quote in a path survives.
        let q = file_shares("SELECT * FROM read_parquet('/d/o''k/*.parquet')").unwrap();
        assert_eq!(q.pattern, "/d/o'k/*.parquet");
    }

    #[test]
    fn one_file_or_no_reader_is_read_here() {
        assert!(file_shares("SELECT * FROM read_parquet('/d/one.parquet')")
            .unwrap_err()
            .contains("one file"));
        assert!(file_shares("SELECT * FROM t").is_err());
        assert!(file_shares(
            "SELECT * FROM read_parquet('/a/*.p') JOIN read_parquet('/b/*.p') USING (k)"
        )
        .is_err());
    }

    #[test]
    fn a_plain_copy_stays_here_because_nothing_shrinks() {
        let (_, p) = planned(&doc(
            &[
                node("s", "src.parquet", r#"{"path":"/d/*.parquet"}"#),
                node(
                    "k",
                    "snk.duckdb",
                    r#"{"database":"/out/x.duckdb","tableName":"t"}"#,
                ),
            ],
            &[edge("s", "k")],
        ));
        assert!(p.fragments.is_empty());
        assert!(p.notes[0].contains("would shrink"), "{:?}", p.notes);
    }

    #[test]
    fn a_file_sink_after_the_steps_is_written_by_the_servers() {
        let (stages, p) = planned(&doc(
            &[
                node("s", "src.parquet", r#"{"path":"s3://lake/in/*.parquet"}"#),
                node("c", "xf.cast", r#"{"column":"amount","type":"DOUBLE"}"#),
                node(
                    "k",
                    "snk.csv",
                    r#"{"path":"/out/orders.csv.gz","compression":"gzip"}"#,
                ),
            ],
            &[edge("s", "c"), edge("c", "k")],
        ));
        assert_eq!(p.fragments.len(), 1, "{:?}", p.notes);
        let spec = &p.fragments[0].1;
        assert_eq!(spec.covered(), vec!["s", "c", "k"]);
        let FragmentEnd::Sink(sink) = &spec.end else {
            panic!("{:?}", spec.end)
        };
        assert_eq!(sink.folder, "/out/orders.csv.gz");
        assert_eq!(sink.ext, "csv.gz");
        assert_eq!(sink.mode, SinkMode::Overwrite);
        assert!(!sink.options.contains("USE_TMP_FILE"), "{}", sink.options);
        assert!(sink.options.starts_with("(FORMAT CSV"), "{}", sink.options);
        let copy = spec
            .share_copy(
                &spec.source_select("['s3://lake/in/a.parquet']"),
                "/out/orders.csv.gz/part-0.csv.gz",
            )
            .unwrap();
        assert!(copy.starts_with("COPY (WITH \"s\" AS (SELECT * FROM read_parquet(['s3://lake/in/a.parquet'])), \"c\" AS ("), "{copy}");
        assert!(
            copy.contains(") TO '/out/orders.csv.gz/part-0.csv.gz' (FORMAT CSV"),
            "{copy}"
        );
        // The sink's stage keeps its own SQL: only the source's stage changes.
        assert_eq!(stages[0].node_id, "s");
    }

    #[test]
    fn a_step_that_looks_across_rows_ends_the_fragment() {
        let (_, p) = planned(&doc(
            &[
                node("s", "src.parquet", r#"{"path":"/d/*.parquet"}"#),
                node("f", "xf.filter", r#"{"predicate":"v > 0"}"#),
                node("o", "xf.sort", r#"{"columns":["v"]}"#),
                node("k", "snk.parquet", r#"{"path":"/out/x.parquet"}"#),
            ],
            &[edge("s", "f"), edge("f", "o"), edge("o", "k")],
        ));
        let spec = &p.fragments[0].1;
        assert_eq!(
            spec.covered(),
            vec!["s", "f"],
            "the sort needs every row in one place"
        );
        assert_eq!(spec.end, FragmentEnd::Rows);
        // A predicate with a subquery reads more than its own row.
        let (_, p) = planned(&doc(
            &[
                node("s", "src.parquet", r#"{"path":"/d/*.parquet"}"#),
                node(
                    "f",
                    "xf.filter",
                    r#"{"predicate":"v > (SELECT avg(v) FROM \"s\")"}"#,
                ),
                node("k", "snk.parquet", r#"{"path":"/out/x.parquet"}"#),
            ],
            &[edge("s", "f"), edge("f", "k")],
        ));
        assert!(p.fragments.is_empty(), "{:?}", p.fragments);
    }

    #[test]
    fn an_aggregate_that_does_not_combine_stays_here() {
        let (_, p) = planned(&doc(
            &[
                node("s", "src.parquet", r#"{"path":"/d/*.parquet"}"#),
                node("f", "xf.filter", r#"{"predicate":"v > 0"}"#),
                node(
                    "a",
                    "xf.agg",
                    r#"{"groupKeys":["k"],"aggregations":[{"column":"v","func":"count_distinct"}]}"#,
                ),
            ],
            &[edge("s", "f"), edge("f", "a")],
        ));
        let spec = &p.fragments[0].1;
        assert_eq!(spec.covered(), vec!["s", "f"]);
        assert!(combinable_aggregate(
            &serde_json::json!({"aggregations":[{"column":"v","func":"sum"}],"having":"sum(v) > 1"})
        )
        .is_none());
    }

    #[test]
    fn a_source_read_twice_is_not_split() {
        let (_, p) = planned(&doc(
            &[
                node("s", "src.parquet", r#"{"path":"/d/*.parquet"}"#),
                node("f", "xf.filter", r#"{"predicate":"v > 0"}"#),
                node("g", "xf.filter", r#"{"predicate":"v < 0"}"#),
            ],
            &[edge("s", "f"), edge("s", "g")],
        ));
        assert!(p.fragments.is_empty());
    }

    #[test]
    fn ranges_cover_every_key_once_and_nulls_land_in_the_last() {
        assert_eq!(range_predicate("\"id\"", 1, 100, 0, 1), "TRUE");
        let preds: Vec<String> = (0..3)
            .map(|i| range_predicate("\"id\"", 1, 100, i, 3))
            .collect();
        assert_eq!(
            preds,
            vec![
                "\"id\" < 35",
                "\"id\" >= 35 AND \"id\" < 69",
                "(\"id\" >= 69 OR \"id\" IS NULL)"
            ]
        );
        // Fewer keys than shares leaves the extra shares empty, not wrong.
        assert_eq!(range_predicate("k", 5, 5, 1, 3), "k >= 6 AND k < 7");
    }

    #[test]
    fn a_postgres_table_is_read_in_ranges_without_its_password() {
        let props = serde_json::json!({"host":"db","port":5432,"database":"shop","user":"etl","password":"pw!",
            "schemaName":"public","tableName":"orders","splitColumn":"id"});
        let r = range_shares("src.postgres", &props).unwrap();
        assert!(!r.prepare.contains("pw!"), "{}", r.prepare);
        assert!(
            r.prepare.starts_with(
                "ATTACH IF NOT EXISTS 'host=db port=5432 dbname=shop user=etl' AS duckle_db_"
            ),
            "{}",
            r.prepare
        );
        assert!(
            r.prepare.ends_with("(TYPE POSTGRES, READ_ONLY);"),
            "{}",
            r.prepare
        );
        let read = range_read(&r, &range_predicate(&r.key, 1, 10, 0, 2));
        assert!(
            read.contains(".\"public\".\"orders\" WHERE \"id\" < 6"),
            "{read}"
        );
        // The bounds are read here, with this run's own connection.
        assert!(
            r.bounds.contains("password=pw!") && r.bounds.contains("postgres_query('duckle_src'"),
            "{}",
            r.bounds
        );
        assert!(
            r.bounds
                .contains("min(\"id\") AS lo, max(\"id\") AS hi FROM \"public\".\"orders\""),
            "{}",
            r.bounds
        );
        // A custom query runs inside the database, the range with it.
        let q = range_shares("src.mysql", &serde_json::json!({"host":"m","user":"u","sql":"SELECT * FROM t WHERE x = 'a'","splitColumn":"id"})).unwrap();
        let read = range_read(&q, &range_predicate(&q.key, 1, 10, 1, 2));
        assert!(read.contains("mysql_query('duckle_db_"), "{read}");
        assert!(
            read.contains("WHERE x = ''a'') AS duckle_q WHERE (`id` >= 6 OR `id` IS NULL)"),
            "{read}"
        );
        // No split column, or a connection string, is read here.
        assert!(range_shares(
            "src.postgres",
            &serde_json::json!({"host":"db","tableName":"t"})
        )
        .is_err());
        // Nor a password among the extra connection parameters.
        let e = range_shares(
            "src.postgres",
            &serde_json::json!({"host":"db","tableName":"t","splitColumn":"id",
            "connParams":"sslmode=require password=hunter2"}),
        )
        .unwrap_err();
        assert!(e.contains("password"), "{e}");
        assert!(range_shares("src.postgres", &serde_json::json!({"connString":"postgresql://u:p@h/d","tableName":"t","splitColumn":"id"})).is_err());
    }

    #[test]
    fn everything_a_fragment_sends_is_in_its_sent_sql() {
        let (_, p) = planned(&doc(
            &[
                node("s", "src.parquet", r#"{"path":"/d/*.parquet"}"#),
                node("f", "xf.filter", r#"{"predicate":"code = 'k3y-value'"}"#),
                node("k", "snk.csv", r#"{"path":"/out/x.csv"}"#),
            ],
            &[edge("s", "f"), edge("f", "k")],
        ));
        let sent = p.fragments[0].1.sent_sql();
        assert!(
            sent.contains("read_parquet(")
                && sent.contains("'k3y-value'")
                && sent.contains("FORMAT CSV"),
            "{sent}"
        );
    }

    #[test]
    fn a_database_query_that_reads_a_run_variable_is_read_here() {
        // A run variable is set while the run goes, into this machine's
        // database. A server running the query would compare with its name.
        let nodes = |sql: &str| {
            vec![
                node("v", "ctl.setvar", r#"{"name":"region","value":"'north'"}"#),
                node(
                    "s",
                    "src.postgres",
                    &serde_json::json!({"host":"db","database":"shop","user":"etl",
                        "sql":sql,"splitColumn":"id"})
                    .to_string(),
                ),
                node(
                    "a",
                    "xf.agg",
                    r#"{"groupKeys":["region"],"aggregations":[{"column":"amount","func":"sum","output":"total"}]}"#,
                ),
                node("k", "snk.duckdb", r#"{"database":"/out/x.duckdb","tableName":"t"}"#),
            ]
        };
        let edges = [edge("s", "a"), edge("a", "k")];
        let (_, p) = planned(&doc(
            &nodes("SELECT * FROM orders WHERE region = '${region}'"),
            &edges,
        ));
        let sent: Vec<String> = p.fragments.iter().map(|(_, f)| f.sent_sql()).collect();
        assert!(p.fragments.is_empty(), "sent to the servers: {sent:?}");
        assert!(
            p.notes
                .iter()
                .any(|n| n.starts_with("s: read here") && n.contains("`region`")),
            "{:?}",
            p.notes
        );
        // The same query with the value written in is read on the servers.
        let (_, p) = planned(&doc(
            &nodes("SELECT * FROM orders WHERE region = 'north'"),
            &edges,
        ));
        assert_eq!(p.fragments.len(), 1, "{:?}", p.notes);
    }

    #[test]
    fn the_same_database_gets_the_same_name_and_another_does_not() {
        assert_eq!(
            attach_alias("postgres", "host=a"),
            attach_alias("postgres", "host=a")
        );
        assert_ne!(
            attach_alias("postgres", "host=a"),
            attach_alias("postgres", "host=b")
        );
        assert_ne!(
            attach_alias("postgres", "host=a"),
            attach_alias("mysql", "host=a")
        );
    }
}
