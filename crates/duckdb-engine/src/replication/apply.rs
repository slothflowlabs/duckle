//! Copying tables to a target and applying stored batches to it, by
//! generating ordinary Duckle pipelines and running them. The sinks that write
//! here are the ones every pipeline writes through: the same connections,
//! credentials, bulk paths and per-database upsert and delete handling.

use super::pg::META;
use super::store::{batch_dir, Manifest};
use super::task::{target_kind, target_table, Mode, TableName, Task, TargetSpec};
use crate::PipelineDoc;
use serde_json::{json, Map, Value as JsonValue};
use std::path::Path;

/// The change id a history target is keyed on: which batch, which change.
pub(crate) const CHANGE_ID: &str = "_duckle_change_id";

fn q(s: &str) -> String {
    crate::plan::quote_ident(s)
}

fn sql_text(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// The sink's properties for one table: the target's connection, plus where
/// the table goes.
fn sink_props(target: &TargetSpec, table: &TableName) -> Map<String, JsonValue> {
    let mut props = target.properties.clone();
    if let Some(kind) = target_kind(&target.component_id) {
        let (schema, name) = target_table(target, table);
        props.insert(kind.table_key.into(), JsonValue::from(name));
        if let (Some(key), Some(schema)) = (kind.schema_key, schema) {
            props.insert(key.into(), JsonValue::from(schema));
        }
    }
    props
}

fn node(id: &str, kind: &str, label: &str, component: &str, props: Map<String, JsonValue>, x: f64, y: f64) -> JsonValue {
    json!({
        "id": id,
        "type": kind,
        "position": {"x": x, "y": y},
        "data": {"label": label, "componentId": component, "properties": JsonValue::Object(props)}
    })
}

fn edge(id: &str, from: &str, to: &str) -> JsonValue {
    json!({
        "id": id, "source": from, "target": to,
        "sourceHandle": "main", "targetHandle": "main",
        "data": {"connectionType": "main"}
    })
}

fn doc(nodes: Vec<JsonValue>, edges: Vec<JsonValue>) -> Result<PipelineDoc, String> {
    serde_json::from_value(json!({"nodes": nodes, "edges": edges})).map_err(|e| format!("generated pipeline: {e}"))
}

/// A pipeline that copies one source table to a target: the first copy, and
/// every reload. A history target gets the rows marked as a snapshot, each
/// with an id of its own. `columns` are the ones replication keeps.
pub(crate) fn load_doc(task: &Task, target: &TargetSpec, table: &TableName, columns: &[(String, String)]) -> Result<PipelineDoc, String> {
    let (mut nodes, mut edges, upstream) = source_part(task, table, columns);
    let mut sink = sink_props(target, table);
    sink.insert(
        "mode".into(),
        json!(match target.initial_load {
            super::task::InitialLoad::Truncate => "truncate",
            _ => "overwrite",
        }),
    );
    let into_sink = if target.mode == Mode::History {
        let sql = format!(
            "SELECT *, 'snapshot' AS _duckle_op, CAST(NULL AS VARCHAR) AS _duckle_lsn, \
             CAST(NULL AS BIGINT) AS _duckle_xid, CAST(NULL AS TIMESTAMPTZ) AS _duckle_commit_ts, \
             CAST(0 AS BIGINT) AS _duckle_batch, CAST(row_number() OVER () AS BIGINT) AS _duckle_seq, \
             'snapshot-' || CAST(row_number() OVER () AS VARCHAR) AS {CHANGE_ID} FROM \"{upstream}\""
        );
        let mut p = Map::new();
        p.insert("sql".into(), json!(sql));
        p.insert("rawSql".into(), json!(true));
        nodes.push(node("mark", "transform", "mark as snapshot", "code.sql", p, 250.0, 0.0));
        edges.push(edge("e0", upstream, "mark"));
        "mark"
    } else {
        upstream
    };
    nodes.push(node("dst", "sink", &table.to_string(), &target.component_id, sink, 500.0, 0.0));
    edges.push(edge("e1", into_sink, "dst"));
    doc(nodes, edges)
}

/// The steps that read one source table as replication keeps it, and the id
/// of the last: what a first copy reads, and what verify and repair read, so
/// a row is read the same way by each of them.
pub(crate) fn source_part(task: &Task, table: &TableName, columns: &[(String, String)]) -> (Vec<JsonValue>, Vec<JsonValue>, &'static str) {
    let mut src = task.source.properties.clone();
    src.insert("mode".into(), json!("table"));
    src.insert("schemaName".into(), json!(table.schema));
    src.insert("tableName".into(), json!(table.table));
    if task.sqlserver_source() {
        // The columns change data capture records and no others, typed as a
        // captured change is, so a row reads the same either way.
        let b = super::sqlserver::bracket;
        let list: Vec<String> = columns.iter().map(|(c, _)| b(c)).collect();
        src.insert("query".into(), json!(format!("SELECT {} FROM {}.{}", list.join(", "), b(&table.schema), b(&table.table))));
        src.insert("declaredTypes".into(), json!(true));
    }
    if task.oracle_source() {
        // Each column as the text a captured change carries for it, typed
        // below the same way, so a row reads the same either way.
        let q = super::oracle::quoted;
        let list: Vec<String> = columns.iter().map(|(c, ty)| super::oracle::copied(c, ty)).collect();
        src.insert("query".into(), json!(format!("SELECT {} FROM {}.{}", list.join(", "), q(&table.schema), q(&table.table))));
    }
    let mut nodes = vec![node("src", "source", &table.to_string(), &task.source.component_id, src, 0.0, 0.0)];
    let mut edges = Vec::new();
    let mut upstream = "src";
    if task.oracle_source() {
        let q = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
        let list: Vec<String> = columns.iter().map(|(c, ty)| format!("{} AS {}", super::oracle::typed(&q(c), ty), q(c))).collect();
        let mut p = Map::new();
        p.insert("sql".into(), json!(format!("SELECT {} FROM \"src\"", list.join(", "))));
        p.insert("rawSql".into(), json!(true));
        nodes.push(node("cast", "transform", "type as captured", "code.sql", p, 125.0, 0.0));
        edges.push(edge("ec", "src", "cast"));
        upstream = "cast";
    }
    (nodes, edges, upstream)
}

/// A pipeline that reads one source table, as its first copy reads it, into
/// a Parquet file: the source's side of a verify.
pub(crate) fn dump_doc(task: &Task, table: &TableName, columns: &[(String, String)], path: &Path) -> Result<PipelineDoc, String> {
    let (mut nodes, mut edges, upstream) = source_part(task, table, columns);
    let mut p = Map::new();
    p.insert("path".into(), json!(path.display().to_string().replace('\\', "/")));
    nodes.push(node("dst", "sink", &format!("{table} to compare"), "snk.parquet", p, 500.0, 0.0));
    edges.push(edge("e1", upstream, "dst"));
    doc(nodes, edges)
}

/// A pipeline that rewrites, on a mirror target, the rows a verify found
/// different: what the source holds for them now, through the target's own
/// sink, and a delete for each the source no longer has.
pub(crate) fn repair_doc(
    task: &Task,
    target: &TargetSpec,
    table: &TableName,
    columns: &[(String, String)],
    key: &[String],
    differences: &Path,
) -> Result<PipelineDoc, String> {
    if key.is_empty() {
        return Err(format!("{table} has no key to match rows on"));
    }
    let (mut nodes, mut edges, upstream) = source_part(task, table, columns);
    let names: Vec<String> = columns.iter().map(|(c, _)| c.clone()).collect();
    let file = differences.display().to_string().replace('\\', "/");
    let mut p = Map::new();
    p.insert("sql".into(), json!(repair_sql(upstream, &file, key, &names)));
    p.insert("rawSql".into(), json!(true));
    nodes.push(node("fix", "transform", "rows to repair", "code.sql", p, 250.0, 0.0));
    edges.push(edge("ef", upstream, "fix"));
    let mut props = sink_props(target, table);
    props.insert("mode".into(), json!("upsert"));
    props.insert("conflictColumns".into(), json!(key));
    props.insert("deleteColumn".into(), json!("_duckle_op"));
    props.insert("deleteValue".into(), json!("delete"));
    props.remove("validateBeforeInsert");
    nodes.push(node("dst", "sink", &table.to_string(), &target.component_id, props, 500.0, 0.0));
    edges.push(edge("e1", "fix", "dst"));
    doc(nodes, edges)
}

/// The rows a repair writes, from the step `upstream` that reads the source
/// table and the `differences` a verify found: each key's row as the source
/// holds it now, marked to be written, and each key the source no longer has,
/// marked to be deleted. Nothing else is touched.
pub(crate) fn repair_sql(upstream: &str, differences: &str, key: &[String], columns: &[String]) -> String {
    let keys: Vec<String> = key.iter().map(|k| q(k)).collect();
    let on: Vec<String> = key.iter().map(|k| format!("s.{0} = d.{0}", q(k))).collect();
    let cols: Vec<String> = columns.iter().map(|c| format!("s.{}", q(c))).collect();
    let d_keys: Vec<String> = key.iter().map(|k| format!("d.{}", q(k))).collect();
    format!(
        "WITH d AS (SELECT DISTINCT {} FROM read_parquet({})), s AS (SELECT * FROM {}) \
         SELECT {}, 'upsert' AS _duckle_op FROM s SEMI JOIN d ON {} \
         UNION ALL BY NAME \
         SELECT {}, 'delete' AS _duckle_op FROM d ANTI JOIN s ON {}",
        keys.join(", "),
        sql_text(differences),
        q(upstream),
        cols.join(", "),
        on.join(" AND "),
        d_keys.join(", "),
        on.join(" AND ")
    )
}

/// One table's stored changes across a run of batches.
pub(crate) struct TableBatches {
    pub table: TableName,
    pub files: Vec<String>,
    /// Every column any of the batches carried, in order.
    pub columns: Vec<String>,
    pub key: Vec<String>,
    pub truncated: bool,
}

/// Group a run of batches by table.
pub(crate) fn by_table(workspace: &Path, task: &str, manifests: &[Manifest]) -> Vec<TableBatches> {
    let mut out: Vec<TableBatches> = Vec::new();
    for m in manifests {
        let dir = batch_dir(workspace, task, m.seq);
        for t in &m.tables {
            let Some(name) = TableName::parse(&t.table) else { continue };
            let pos = match out.iter().position(|b| b.table == name) {
                Some(p) => p,
                None => {
                    out.push(TableBatches { table: name, files: vec![], columns: vec![], key: vec![], truncated: false });
                    out.len() - 1
                }
            };
            let entry = &mut out[pos];
            entry.files.push(dir.join(&t.file).display().to_string().replace('\\', "/"));
            for (c, _) in &t.columns {
                if !entry.columns.contains(c) {
                    entry.columns.push(c.clone());
                }
            }
            entry.key = t.key.clone();
            entry.truncated |= t.counts.truncates > 0;
        }
    }
    out
}

/// The SQL that reads a table's changes and keeps, for each key, only its last
/// state: what the target must end up holding. Applied twice, it lands the
/// same, which is what makes a retried batch safe.
///
/// A truncate in the run empties the table, so only what came after the last
/// one is kept, and the target is emptied before it is written.
pub(crate) fn mirror_sql(t: &TableBatches) -> String {
    let files: Vec<String> = t.files.iter().map(|f| sql_text(f)).collect();
    let read = format!("read_parquet([{}], union_by_name = true)", files.join(", "));
    let cols: Vec<String> = t.columns.iter().map(|c| q(c)).collect();
    let keys: Vec<String> = t.key.iter().map(|c| q(c)).collect();
    let latest = format!(
        "QUALIFY row_number() OVER (PARTITION BY {} ORDER BY _duckle_batch DESC, _duckle_seq DESC) = 1",
        keys.join(", ")
    );
    if t.truncated {
        format!(
            "WITH c AS (SELECT * FROM {read}), \
             cut AS (SELECT _duckle_batch AS b, _duckle_seq AS s FROM c WHERE _duckle_op = 'truncate' \
                     ORDER BY b DESC, s DESC LIMIT 1), \
             f AS (SELECT c.* FROM c, cut WHERE c._duckle_op <> 'truncate' \
                   AND (c._duckle_batch > cut.b OR (c._duckle_batch = cut.b AND c._duckle_seq > cut.s)) {latest}) \
             SELECT {} FROM f WHERE _duckle_op <> 'delete'",
            cols.join(", ")
        )
    } else {
        format!(
            "SELECT {}, CASE WHEN _duckle_op = 'delete' THEN 'delete' ELSE 'upsert' END AS _duckle_op \
             FROM {read} WHERE _duckle_op <> 'truncate' {latest}",
            cols.join(", ")
        )
    }
}

/// Every change as a row of its own, keyed by an id that is the same every
/// time the batch is applied.
pub(crate) fn history_sql(t: &TableBatches) -> String {
    let files: Vec<String> = t.files.iter().map(|f| sql_text(f)).collect();
    let cols: Vec<String> = t.columns.iter().map(|c| q(c)).collect();
    format!(
        "SELECT {}, _duckle_op, _duckle_lsn, _duckle_xid, _duckle_commit_ts, _duckle_batch, _duckle_seq, \
         CAST(_duckle_batch AS VARCHAR) || '-' || CAST(_duckle_seq AS VARCHAR) AS {CHANGE_ID} \
         FROM read_parquet([{}], union_by_name = true) ORDER BY _duckle_batch, _duckle_seq",
        cols.join(", "),
        files.join(", ")
    )
}

/// The pipeline that applies a run of batches to one target, one source step
/// and one sink per table. Returns it with the node id each table writes
/// through, so a failure can be put in terms of a table.
pub(crate) fn apply_doc(
    target: &TargetSpec,
    tables: &[TableBatches],
) -> Result<(PipelineDoc, Vec<(String, TableName)>), String> {
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    let mut sinks = Vec::new();
    for (i, t) in tables.iter().enumerate() {
        let (sql, mut props) = match target.mode {
            Mode::Mirror => {
                if t.key.is_empty() {
                    return Err(format!("{} has no key to match rows on", t.table));
                }
                let mut p = sink_props(target, &t.table);
                if t.truncated {
                    p.insert("mode".into(), json!("truncate"));
                } else {
                    p.insert("mode".into(), json!("upsert"));
                    p.insert("conflictColumns".into(), json!(t.key));
                    p.insert("deleteColumn".into(), json!("_duckle_op"));
                    p.insert("deleteValue".into(), json!("delete"));
                }
                (mirror_sql(t), p)
            }
            Mode::History => {
                let mut p = sink_props(target, &t.table);
                p.insert("mode".into(), json!("upsert"));
                p.insert("conflictColumns".into(), json!([CHANGE_ID]));
                (history_sql(t), p)
            }
        };
        let src = format!("c{i}");
        let dst = format!("w{i}");
        let mut sp = Map::new();
        sp.insert("sql".into(), json!(sql));
        sp.insert("rawSql".into(), json!(true));
        let y = 150.0 * i as f64;
        nodes.push(node(&src, "source", &format!("{} changes", t.table), "code.sql", sp, 0.0, y));
        props.remove("validateBeforeInsert");
        nodes.push(node(&dst, "sink", &t.table.to_string(), &target.component_id, props, 400.0, y));
        edges.push(edge(&format!("e{i}"), &src, &dst));
        sinks.push((dst, t.table.clone()));
    }
    Ok((doc(nodes, edges)?, sinks))
}

/// The statement that gives a freshly copied table the primary key the
/// target's upsert needs (PostgreSQL's ON CONFLICT and MySQL's ON DUPLICATE KEY
/// match on one). None for a sink that matches by MERGE or by its own delete,
/// which need no key on the table.
pub(crate) fn primary_key_sql(target: &TargetSpec, table: &TableName, key: &[String]) -> Option<String> {
    let kind = target_kind(&target.component_id)?;
    let (ext, port) = kind.attach?;
    let (schema, name) = target_table(target, table);
    let props = JsonValue::Object(target.properties.clone());
    let attach = crate::plan::db_attach(&props, ext, port, false);
    if attach.is_empty() || key.is_empty() {
        return None;
    }
    let (quote, call): (fn(&str) -> String, &str) = match ext {
        "mysql" => (|s| format!("`{}`", s.replace('`', "``")), "mysql_execute"),
        _ => (|s| format!("\"{}\"", s.replace('"', "\"\"")), "postgres_execute"),
    };
    let qualified = match schema {
        Some(s) => format!("{}.{}", quote(&s), quote(&name)),
        None => quote(&name),
    };
    let cols: Vec<String> = key.iter().map(|k| quote(k)).collect();
    let statement = format!("ALTER TABLE {qualified} ADD PRIMARY KEY ({})", cols.join(", "));
    Some(format!("{attach}CALL {call}('duckle_dst', {});", sql_text(&statement)))
}

/// The key a target table is written by.
pub(crate) fn write_key(mode: Mode, key: &[String]) -> Vec<String> {
    match mode {
        Mode::Mirror => key.to_vec(),
        Mode::History => vec![CHANGE_ID.to_string()],
    }
}

/// Whether a column belongs to replication rather than to the table.
pub(crate) fn is_meta(column: &str) -> bool {
    META.contains(&column) || column == CHANGE_ID
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    fn duckdb() -> Option<String> {
        std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists())
    }

    /// Run SQL in DuckDB and return its rows as `a|b` lines, a NULL as `NULL`
    /// (said explicitly: the CLI's default for it has changed between versions).
    fn rows(bin: &str, sql: &str) -> Vec<String> {
        let out = Command::new(bin)
            .args([":memory:", "-list", "-noheader", "-nullvalue", "NULL", "-c", sql])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).lines().map(str::to_string).collect()
    }

    /// Write a change file the way capture stores one.
    fn changes(bin: &str, path: &Path, batch: u64, rows_sql: &str) {
        let sql = format!(
            "COPY (SELECT CAST({batch} AS BIGINT) AS _duckle_batch, CAST(s AS BIGINT) AS _duckle_seq, op AS _duckle_op, \
             '0/1' AS _duckle_lsn, CAST(1 AS BIGINT) AS _duckle_xid, now() AS _duckle_commit_ts, CAST(id AS INTEGER) AS id, note \
             FROM (VALUES {rows_sql}) v(s, op, id, note)) TO '{}' (FORMAT parquet)",
            path.display().to_string().replace('\\', "/")
        );
        rows(bin, &sql);
    }

    fn batches(files: Vec<String>, truncated: bool) -> TableBatches {
        TableBatches {
            table: TableName { schema: "public".into(), table: "orders".into() },
            files,
            columns: vec!["id".into(), "note".into()],
            key: vec!["id".into()],
            truncated,
        }
    }

    /// The last state of each key wins, across batches; a delete stays a
    /// delete; a key that moved leaves a delete under the old key.
    #[test]
    fn each_key_ends_at_its_last_change_across_batches() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = (dir.path().join("a.parquet"), dir.path().join("b.parquet"));
        changes(&bin, &a, 1, "(1,'insert',1,'one'), (2,'insert',2,'two'), (3,'update',1,'uno'), (4,'delete',3,NULL)");
        changes(&bin, &b, 2, "(1,'delete',2,NULL), (2,'update',7,'two moved'), (3,'insert',3,'three again')");
        let t = batches(
            vec![a.display().to_string().replace('\\', "/"), b.display().to_string().replace('\\', "/")],
            false,
        );
        let got = rows(&bin, &format!("{} ORDER BY id", mirror_sql(&t)));
        assert_eq!(got, vec!["1|uno|upsert", "2|NULL|delete", "3|three again|upsert", "7|two moved|upsert"]);
        // The same batches applied again give the same rows.
        assert_eq!(rows(&bin, &format!("{} ORDER BY id", mirror_sql(&t))), got);
    }

    #[test]
    fn a_truncate_keeps_only_what_came_after_it() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.parquet");
        changes(
            &bin,
            &a,
            1,
            "(1,'insert',1,'before'), (2,'truncate',NULL,NULL), (3,'insert',2,'after'), (4,'insert',4,'gone'), (5,'delete',4,NULL)",
        );
        let t = batches(vec![a.display().to_string().replace('\\', "/")], true);
        assert_eq!(rows(&bin, &mirror_sql(&t)), vec!["2|after"]);
    }

    #[test]
    fn history_keeps_every_change_under_an_id_stable_across_retries() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.parquet");
        changes(&bin, &a, 9, "(1,'insert',1,'one'), (2,'update',1,'uno'), (3,'delete',1,NULL)");
        let t = batches(vec![a.display().to_string().replace('\\', "/")], false);
        let got = rows(&bin, &format!("SELECT id, _duckle_op, {CHANGE_ID} FROM ({}) ORDER BY 3", history_sql(&t)));
        assert_eq!(got, vec!["1|insert|9-1", "1|update|9-2", "1|delete|9-3"]);
    }

    /// A repair writes each key the source still has, as the source has it
    /// now, and deletes each it no longer has; a key not named is left alone,
    /// and a key typed as the target holds it still finds its source row.
    #[test]
    fn a_repair_rewrites_the_keys_named_and_deletes_the_ones_gone() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let diff = dir.path().join("d.parquet").display().to_string().replace('\\', "/");
        rows(
            &bin,
            &format!("COPY (SELECT * FROM (VALUES (2::BIGINT, 'different'), (3::BIGINT, 'extra')) v(id, _duckle_diff)) TO '{diff}' (FORMAT parquet)"),
        );
        let sql = repair_sql("src", &diff, &["id".into()], &["id".into(), "note".into()]);
        let got = rows(
            &bin,
            &format!("CREATE TABLE src AS SELECT * FROM (VALUES (1, 'one'), (2, 'two')) v(id, note); SELECT id, note, _duckle_op FROM ({sql}) ORDER BY id"),
        );
        assert_eq!(got, vec!["2|two|upsert", "3|NULL|delete"]);
    }

    fn target(component: &str, schema: Option<&str>) -> TargetSpec {
        serde_json::from_value(json!({
            "name": "t", "componentId": component,
            "properties": {"host": "db.example", "database": "app", "username": "u"},
            "schema": schema
        }))
        .unwrap()
    }

    #[test]
    fn the_sink_is_told_its_table_in_its_own_property_names() {
        let orders = TableName { schema: "sales".into(), table: "orders".into() };
        let pg = sink_props(&target("snk.postgres", None), &orders);
        assert_eq!((pg["schemaName"].as_str(), pg["tableName"].as_str()), (Some("sales"), Some("orders")));
        let ms = sink_props(&target("snk.sqlserver", Some("replica")), &orders);
        assert_eq!((ms["schema"].as_str(), ms["tableName"].as_str()), (Some("replica"), Some("orders")));
        let my = sink_props(&target("snk.mysql", None), &orders);
        assert!(my.get("schemaName").is_none(), "MySQL writes into the connection's database: {my:?}");
    }

    #[test]
    fn a_mirror_writes_by_key_and_deletes_by_flag() {
        let t = batches(vec!["x.parquet".into()], false);
        let (d, sinks) = apply_doc(&target("snk.postgres", None), &[t]).unwrap();
        let sink = d.nodes.iter().find(|n| n.id == sinks[0].0).unwrap();
        let p = sink.data.properties.as_ref().unwrap();
        assert_eq!(p["mode"], json!("upsert"));
        assert_eq!(p["conflictColumns"], json!(["id"]));
        assert_eq!((p["deleteColumn"].as_str(), p["deleteValue"].as_str()), (Some("_duckle_op"), Some("delete")));
        assert_eq!(d.edges.len(), 1);
    }

    #[test]
    fn a_primary_key_is_added_only_where_the_upsert_needs_one() {
        let orders = TableName { schema: "public".into(), table: "orders".into() };
        let pg = primary_key_sql(&target("snk.postgres", None), &orders, &["id".into()]).unwrap();
        assert!(pg.contains("postgres_execute") && pg.contains(r#"ALTER TABLE "public"."orders" ADD PRIMARY KEY ("id")"#), "{pg}");
        let my = primary_key_sql(&target("snk.mysql", None), &orders, &["id".into()]).unwrap();
        assert!(my.contains("mysql_execute") && my.contains("ALTER TABLE `orders` ADD PRIMARY KEY (`id`)"), "{my}");
        assert!(primary_key_sql(&target("snk.sqlserver", None), &orders, &["id".into()]).is_none());
    }
}
