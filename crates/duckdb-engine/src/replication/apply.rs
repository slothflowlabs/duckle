//! Copying tables to a target and applying stored batches to it, by
//! generating ordinary Duckle pipelines and running them. The sinks that write
//! here are the ones every pipeline writes through: the same connections,
//! credentials, bulk paths and per-database upsert and delete handling.

use super::pg::META;
use super::store::{batch_dir, Manifest};
use super::task::{reads_back, replaces, target_kind, target_table, Mode, TableName, Task, TargetSpec};
use crate::PipelineDoc;
use serde_json::{json, Map, Value as JsonValue};
use std::path::Path;

/// The change id a history target is keyed on: which batch, which change.
pub(crate) const CHANGE_ID: &str = "_duckle_change_id";

/// What a target that keeps deleted rows adds to each table: whether the
/// source deleted the row, and when that delete was committed.
pub(crate) const DELETED: &str = "_duckle_deleted";
pub(crate) const DELETED_AT: &str = "_duckle_deleted_at";

/// Which rows of a target that keeps deleted rows are live. Holds where the
/// flag is stored as a number or as text, as SQLite keeps it.
pub(crate) fn live_sql() -> String {
    format!("NOT coalesce(CAST({} AS BOOLEAN), false)", q(DELETED))
}

/// Tell a sink to write a table by its key: a row flagged for delete is
/// deleted, or on a target that keeps deleted rows, marked.
fn by_key(props: &mut Map<String, JsonValue>, key: &[String], soft: bool) {
    props.insert("mode".into(), json!("upsert"));
    props.insert("conflictColumns".into(), json!(key));
    props.insert("deleteColumn".into(), json!("_duckle_op"));
    props.insert("deleteValue".into(), json!("delete"));
    if soft {
        props.insert("softDeleteColumns".into(), json!([DELETED, DELETED_AT]));
    }
}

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
/// with an id of its own; one that keeps deleted rows gets each row live.
/// `columns` are the ones replication keeps. `over`: the copy is written by
/// this key over the rows the target holds, which a step before removed:
/// marked deleted where the target keeps deleted rows, so they stay.
/// `after`: a copy into a history target that holds the table, which keeps
/// every row it holds, as the batch after every one stored before the copy,
/// and what names the copy. It is added ahead of that batch's changes, under
/// ids of its own.
pub(crate) fn load_doc(
    task: &Task,
    target: &TargetSpec,
    table: &TableName,
    columns: &[(String, String)],
    over: Option<&[String]>,
    after: Option<(u64, &str)>,
) -> Result<PipelineDoc, String> {
    let (mut nodes, mut edges, upstream) = source_part(task, table, columns);
    let mut sink = sink_props(target, table);
    match (over, after) {
        (Some(key), _) => by_key(&mut sink, key, target.soft_delete),
        // Added to the history it holds by change id, as every batch is.
        (None, Some(_)) => {
            sink.insert("mode".into(), json!("upsert"));
            sink.insert("conflictColumns".into(), json!([CHANGE_ID]));
            sink.remove("validateBeforeInsert");
        }
        (None, None) => {
            // A sink that adds a copy's rows to the table there has it emptied
            // first, even for a copy of no rows: a copy never leaves an older one
            // beside it, or rows the source no longer has.
            let empties = target.mode == Mode::Mirror && !replaces(target);
            let mode = match target.initial_load {
                // A history target's first copy makes its table, as does one
                // into a target that started from the changes and holds none.
                _ if target.mode == Mode::History => "overwrite",
                super::task::InitialLoad::Overwrite if !empties => "overwrite",
                // Into the target's own table: `truncate`, or a reload where
                // the target held the rows when it started.
                _ => "truncate",
            };
            sink.insert("mode".into(), json!(mode));
            if empties {
                sink.insert("truncateWhenEmpty".into(), json!(true));
            }
        }
    }
    let into_sink = if target.mode == Mode::History {
        // A first copy is batch 0, numbered from 1. One added after a history
        // is seq 0 of the batch after it, ahead of that batch's changes, which
        // count from 1, its ids from what names it: digits only, into the SQL.
        let (batch, seq, ids) = match after {
            Some((batch, asked)) => {
                let asked: String = asked.chars().filter(char::is_ascii_digit).collect();
                (batch, "0".to_string(), format!("snapshot-{asked}-"))
            }
            None => (0, "row_number() OVER ()".to_string(), "snapshot-".to_string()),
        };
        let sql = format!(
            "SELECT *, 'snapshot' AS _duckle_op, CAST(NULL AS VARCHAR) AS _duckle_lsn, \
             CAST(NULL AS BIGINT) AS _duckle_xid, CAST(NULL AS TIMESTAMPTZ) AS _duckle_commit_ts, \
             CAST({batch} AS BIGINT) AS _duckle_batch, CAST({seq} AS BIGINT) AS _duckle_seq, \
             '{ids}' || CAST(row_number() OVER () AS VARCHAR) AS {CHANGE_ID} FROM \"{upstream}\""
        );
        let mut p = Map::new();
        p.insert("sql".into(), json!(sql));
        p.insert("rawSql".into(), json!(true));
        nodes.push(node("mark", "transform", "mark as snapshot", "code.sql", p, 250.0, 0.0));
        edges.push(edge("e0", upstream, "mark"));
        "mark"
    } else if target.soft_delete {
        let op = if over.is_some() { ", 'upsert' AS _duckle_op" } else { "" };
        let mut p = Map::new();
        p.insert(
            "sql".into(),
            json!(format!(
                "SELECT *, false AS {}, CAST(NULL AS TIMESTAMPTZ) AS {}{op} FROM \"{upstream}\"",
                q(DELETED),
                q(DELETED_AT)
            )),
        );
        p.insert("rawSql".into(), json!(true));
        nodes.push(node("live", "transform", "mark as live", "code.sql", p, 250.0, 0.0));
        edges.push(edge("e0", upstream, "live"));
        "live"
    } else if over.is_some() {
        let mut p = Map::new();
        p.insert("sql".into(), json!(format!("SELECT *, 'upsert' AS _duckle_op FROM \"{upstream}\"")));
        p.insert("rawSql".into(), json!(true));
        nodes.push(node("keyed", "transform", "write by key", "code.sql", p, 250.0, 0.0));
        edges.push(edge("e0", upstream, "keyed"));
        "keyed"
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
    p.insert("sql".into(), json!(repair_sql(upstream, &file, key, &names, target.soft_delete)));
    p.insert("rawSql".into(), json!(true));
    nodes.push(node("fix", "transform", "rows to repair", "code.sql", p, 250.0, 0.0));
    edges.push(edge("ef", upstream, "fix"));
    let mut props = sink_props(target, table);
    by_key(&mut props, key, target.soft_delete);
    props.remove("validateBeforeInsert");
    nodes.push(node("dst", "sink", &table.to_string(), &target.component_id, props, 500.0, 0.0));
    edges.push(edge("e1", "fix", "dst"));
    doc(nodes, edges)
}

/// The rows a repair writes, from the step `upstream` that reads the source
/// table and the `differences` a verify found: each key's row as the source
/// holds it now, marked to be written, and each key the source no longer has,
/// marked to be deleted. Nothing else is touched. On a target that keeps
/// deleted rows (`soft`), a row written is live and one gone is marked now.
pub(crate) fn repair_sql(upstream: &str, differences: &str, key: &[String], columns: &[String], soft: bool) -> String {
    let keys: Vec<String> = key.iter().map(|k| q(k)).collect();
    let on: Vec<String> = key.iter().map(|k| format!("s.{0} = d.{0}", q(k))).collect();
    let cols: Vec<String> = columns.iter().map(|c| format!("s.{}", q(c))).collect();
    let d_keys: Vec<String> = key.iter().map(|k| format!("d.{}", q(k))).collect();
    let (live, gone) = if soft {
        (
            format!(", false AS {}, CAST(NULL AS TIMESTAMPTZ) AS {}", q(DELETED), q(DELETED_AT)),
            format!(", true AS {}, now() AS {}", q(DELETED), q(DELETED_AT)),
        )
    } else {
        (String::new(), String::new())
    };
    format!(
        "WITH d AS (SELECT DISTINCT {} FROM read_parquet({})), s AS (SELECT * FROM {}) \
         SELECT {}{live}, 'upsert' AS _duckle_op FROM s SEMI JOIN d ON {} \
         UNION ALL BY NAME \
         SELECT {}{gone}, 'delete' AS _duckle_op FROM d ANTI JOIN s ON {}",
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
/// one is kept, each row an upsert: the target is emptied before it is
/// written (Replicator::remove_held), or where it cannot be read back, its
/// sink replaces its rows with them.
///
/// A target that keeps deleted rows (`soft`) is written as soft_mirror_sql.
pub(crate) fn mirror_sql(t: &TableBatches, soft: bool) -> String {
    let files: Vec<String> = t.files.iter().map(|f| sql_text(f)).collect();
    let read = format!("read_parquet([{}], union_by_name = true)", files.join(", "));
    let cols: Vec<String> = t.columns.iter().map(|c| q(c)).collect();
    let keys: Vec<String> = t.key.iter().map(|c| q(c)).collect();
    let latest = format!(
        "QUALIFY row_number() OVER (PARTITION BY {} ORDER BY _duckle_batch DESC, _duckle_seq DESC) = 1",
        keys.join(", ")
    );
    if soft {
        return soft_mirror_sql(t, &read, &latest);
    }
    if t.truncated {
        format!(
            "WITH c AS (SELECT * FROM {read}), \
             cut AS (SELECT _duckle_batch AS b, _duckle_seq AS s FROM c WHERE _duckle_op = 'truncate' \
                     ORDER BY b DESC, s DESC LIMIT 1), \
             f AS (SELECT c.* FROM c, cut WHERE c._duckle_op <> 'truncate' \
                   AND (c._duckle_batch > cut.b OR (c._duckle_batch = cut.b AND c._duckle_seq > cut.s)) {latest}) \
             SELECT {}, 'upsert' AS _duckle_op FROM f WHERE f._duckle_op <> 'delete'",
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

/// On a target that keeps deleted rows, each key the run names ends as its
/// last write left it: live, or deleted at the first removal after that write
/// (its own delete, or a truncate), keeping the values the write gave it. So
/// a row written and deleted before the target applies them is kept all the
/// same, however the changes were batched. A key the run only deletes is
/// marked where the target holds it, the values there left as they are. The
/// rows a truncate removes that the run never names are marked by a step of
/// their own (truncated_at).
fn soft_mirror_sql(t: &TableBatches, read: &str, latest: &str) -> String {
    let keys: Vec<String> = t.key.iter().map(|c| q(c)).collect();
    let on = |a: &str, b: &str| keys.iter().map(|k| format!("{a}.{k} = {b}.{k}")).collect::<Vec<_>>().join(" AND ");
    let of = |a: &str| keys.iter().map(|k| format!("{a}.{k}")).collect::<Vec<_>>().join(", ");
    let out: Vec<String> = t
        .columns
        .iter()
        .map(|c| {
            let c = q(c);
            if keys.contains(&c) {
                format!("coalesce(w.{c}, r.{c}) AS {c}")
            } else {
                format!("w.{c}")
            }
        })
        .collect();
    format!(
        "WITH c AS (SELECT * FROM {read}), \
         w AS (SELECT * FROM c WHERE _duckle_op NOT IN ('delete', 'truncate') {latest}), \
         x AS (SELECT {k}, _duckle_batch AS _duckle_xb, _duckle_seq AS _duckle_xs, _duckle_commit_ts AS _duckle_xt \
                 FROM c WHERE _duckle_op = 'delete' \
               UNION ALL \
               SELECT {ks}, t._duckle_batch, t._duckle_seq, t._duckle_commit_ts \
                 FROM (SELECT DISTINCT {k} FROM c WHERE _duckle_op <> 'truncate') AS ks, c AS t \
                WHERE t._duckle_op = 'truncate'), \
         r AS (SELECT x.* FROM x LEFT JOIN w ON {xw} \
                WHERE w._duckle_batch IS NULL OR x._duckle_xb > w._duckle_batch \
                   OR (x._duckle_xb = w._duckle_batch AND x._duckle_xs > w._duckle_seq) \
               QUALIFY row_number() OVER (PARTITION BY {xk} ORDER BY x._duckle_xb, x._duckle_xs) = 1) \
         SELECT {out}, r._duckle_xb IS NOT NULL AS {del}, r._duckle_xt AS {at}, \
                CASE WHEN w._duckle_batch IS NULL THEN 'delete' ELSE 'upsert' END AS _duckle_op \
           FROM w FULL JOIN r ON {wr}",
        k = keys.join(", "),
        ks = of("ks"),
        xw = on("x", "w"),
        xk = of("x"),
        wr = on("w", "r"),
        out = out.join(", "),
        del = q(DELETED),
        at = q(DELETED_AT),
    )
}

/// When the first truncate in a run of batches was committed, as SQL: the
/// time a target that keeps deleted rows marks every row it held before the
/// run, the truncate that removed them.
pub(crate) fn truncated_at(t: &TableBatches) -> String {
    let files: Vec<String> = t.files.iter().map(|f| sql_text(f)).collect();
    format!(
        "(SELECT _duckle_commit_ts FROM read_parquet([{}], union_by_name = true) WHERE _duckle_op = 'truncate' \
         ORDER BY _duckle_batch, _duckle_seq LIMIT 1)",
        files.join(", ")
    )
}

/// Every row a target that keeps deleted rows held, by the key read from it
/// into the Parquet file `keys`, marked deleted at `at` (SQL).
pub(crate) fn mark_sql(keys: &str, key: &[String], at: &str) -> String {
    let cols: Vec<String> = key.iter().map(|k| q(k)).collect();
    format!(
        "SELECT {}, true AS {}, CAST({at} AS TIMESTAMPTZ) AS {}, 'delete' AS _duckle_op FROM read_parquet({})",
        cols.join(", "),
        q(DELETED),
        q(DELETED_AT),
        sql_text(keys)
    )
}

/// Every row a target held, by the key read from it into the Parquet file
/// `keys`, to be deleted.
pub(crate) fn clear_sql(keys: &str, key: &[String]) -> String {
    let cols: Vec<String> = key.iter().map(|k| q(k)).collect();
    format!("SELECT {}, 'delete' AS _duckle_op FROM read_parquet({})", cols.join(", "), sql_text(keys))
}

/// A pipeline that removes the rows `sql` names (mark_sql, or clear_sql) from
/// a target through its own sink: marked deleted where it keeps deleted rows,
/// deleted anywhere else.
pub(crate) fn mark_doc(target: &TargetSpec, table: &TableName, key: &[String], sql: &str) -> Result<PipelineDoc, String> {
    let mut p = Map::new();
    p.insert("sql".into(), json!(sql));
    p.insert("rawSql".into(), json!(true));
    let mut props = sink_props(target, table);
    by_key(&mut props, key, target.soft_delete);
    props.remove("validateBeforeInsert");
    let nodes = vec![
        node("marks", "source", "rows to mark deleted", "code.sql", p, 0.0, 0.0),
        node("dst", "sink", &table.to_string(), &target.component_id, props, 400.0, 0.0),
    ];
    doc(nodes, vec![edge("e1", "marks", "dst")])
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
                // A truncated table was emptied row by row before this, where
                // the target can be read back; elsewhere its sink replaces it,
                // with the rows after the truncate or with none.
                if t.truncated && !reads_back(&target.component_id) {
                    p.insert("mode".into(), json!("truncate"));
                    p.insert("truncateWhenEmpty".into(), json!(true));
                    (format!("SELECT * EXCLUDE (_duckle_op) FROM ({})", mirror_sql(t, false)), p)
                } else {
                    by_key(&mut p, &t.key, target.soft_delete);
                    (mirror_sql(t, target.soft_delete), p)
                }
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
/// which need no key on the table. Each column of `sized` is given its type
/// first: MySQL keys a TEXT or BLOB column only by a prefix, and a copy makes
/// one of every string column, so those in the key are given a length to be
/// keyed whole.
pub(crate) fn primary_key_sql(target: &TargetSpec, table: &TableName, key: &[String], sized: &[(String, &str)]) -> Option<String> {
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
    let sized: String = sized.iter().map(|(c, ty)| format!("MODIFY {} {ty} NOT NULL, ", quote(c))).collect();
    let statement = format!("ALTER TABLE {qualified} {sized}ADD PRIMARY KEY ({})", cols.join(", "));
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
        let got = rows(&bin, &format!("{} ORDER BY id", mirror_sql(&t, false)));
        assert_eq!(got, vec!["1|uno|upsert", "2|NULL|delete", "3|three again|upsert", "7|two moved|upsert"]);
        // The same batches applied again give the same rows.
        assert_eq!(rows(&bin, &format!("{} ORDER BY id", mirror_sql(&t, false))), got);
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
        assert_eq!(rows(&bin, &mirror_sql(&t, false)), vec!["2|after|upsert"]);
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
        let sql = repair_sql("src", &diff, &["id".into()], &["id".into(), "note".into()], false);
        let got = rows(
            &bin,
            &format!("CREATE TABLE src AS SELECT * FROM (VALUES (1, 'one'), (2, 'two')) v(id, note); SELECT id, note, _duckle_op FROM ({sql}) ORDER BY id"),
        );
        assert_eq!(got, vec!["2|two|upsert", "3|NULL|delete"]);
    }

    /// Write a change file whose changes each carry when they were committed.
    fn timed(bin: &str, path: &Path, batch: u64, rows_sql: &str) {
        let sql = format!(
            "COPY (SELECT CAST({batch} AS BIGINT) AS _duckle_batch, CAST(s AS BIGINT) AS _duckle_seq, op AS _duckle_op, \
             '0/1' AS _duckle_lsn, CAST(1 AS BIGINT) AS _duckle_xid, CAST(ts AS TIMESTAMPTZ) AS _duckle_commit_ts, \
             CAST(id AS INTEGER) AS id, note FROM (VALUES {rows_sql}) v(s, op, id, note, ts)) TO '{}' (FORMAT parquet)",
            path.display().to_string().replace('\\', "/")
        );
        rows(bin, &sql);
    }

    /// A time read back in UTC, whatever zone this machine is in.
    fn utc(sql: &str) -> String {
        format!("SET TimeZone = 'UTC'; {sql}")
    }

    /// On a target that keeps deleted rows, a delete marks its key with when
    /// it was committed, keeping the values its last write gave it, even one
    /// in the same run; a key written again comes back live; a key the run
    /// only deletes is marked where the target holds it.
    #[test]
    fn a_soft_mirror_marks_a_delete_with_when_it_was_committed() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.parquet");
        timed(
            &bin,
            &a,
            1,
            "(1,'insert',1,'one','2026-12-15 10:00:00+00'), (2,'insert',2,'two','2026-12-15 10:01:00+00'), \
             (3,'delete',2,NULL,'2026-12-15 10:05:00+00'), (4,'delete',3,NULL,'2026-12-15 10:06:00+00'), \
             (5,'insert',3,'three again','2026-12-15 10:07:00+00'), (6,'delete',5,NULL,'2026-12-15 10:08:00+00'), \
             (7,'insert',6,'first','2026-12-15 10:09:00+00'), (8,'delete',6,NULL,'2026-12-15 10:10:00+00'), \
             (9,'insert',6,'second','2026-12-15 10:11:00+00'), (10,'update',6,'second b','2026-12-15 10:11:30+00'), \
             (11,'delete',6,NULL,'2026-12-15 10:12:00+00')",
        );
        let t = batches(vec![a.display().to_string().replace('\\', "/")], false);
        let got = rows(&bin, &utc(&format!("{} ORDER BY id", mirror_sql(&t, true))));
        assert_eq!(
            got,
            vec![
                "1|one|false|NULL|upsert",
                "2|two|true|2026-12-15 10:05:00+00|upsert",
                "3|three again|false|NULL|upsert",
                "5|NULL|true|2026-12-15 10:08:00+00|delete",
                "6|second b|true|2026-12-15 10:12:00+00|upsert"
            ]
        );
    }

    /// A truncate empties nothing on a target that keeps deleted rows: a row
    /// written in the run is marked at the first truncate or delete after its
    /// last write, and the rows held before the run at the first truncate, by
    /// a step of their own.
    #[test]
    fn a_soft_mirror_after_a_truncate_keeps_the_deletes_and_its_time() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.parquet");
        timed(
            &bin,
            &a,
            1,
            "(1,'insert',1,'before','2026-12-15 10:00:00+00'), (2,'delete',7,NULL,'2026-12-15 10:00:30+00'), \
             (3,'truncate',NULL,NULL,'2026-12-15 10:01:00+00'), (4,'insert',2,'after','2026-12-15 10:02:00+00'), \
             (5,'insert',4,'gone','2026-12-15 10:03:00+00'), (6,'delete',4,NULL,'2026-12-15 10:09:00+00'), \
             (7,'truncate',NULL,NULL,'2026-12-15 10:10:00+00'), (8,'insert',5,'last','2026-12-15 10:11:00+00')",
        );
        let t = batches(vec![a.display().to_string().replace('\\', "/")], true);
        assert_eq!(
            rows(&bin, &utc(&format!("{} ORDER BY id", mirror_sql(&t, true)))),
            vec![
                "1|before|true|2026-12-15 10:01:00+00|upsert",
                "2|after|true|2026-12-15 10:10:00+00|upsert",
                "4|gone|true|2026-12-15 10:09:00+00|upsert",
                "5|last|false|NULL|upsert",
                "7|NULL|true|2026-12-15 10:00:30+00|delete"
            ]
        );
        assert_eq!(rows(&bin, &utc(&format!("SELECT {}", truncated_at(&t)))), vec!["2026-12-15 10:01:00+00"]);
    }

    /// The rows a truncate or a reload leaves behind are marked deleted, by
    /// the key the target holds them under, at the time given.
    #[test]
    fn the_rows_held_are_marked_deleted_at_the_time_given() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let keys = dir.path().join("k.parquet").display().to_string().replace('\\', "/");
        rows(&bin, &format!("COPY (SELECT * FROM (VALUES (1), (5)) v(id)) TO '{keys}' (FORMAT parquet)"));
        let sql = mark_sql(&keys, &["id".into()], "TIMESTAMPTZ '2026-12-15 10:01:00+00'");
        assert_eq!(
            rows(&bin, &utc(&format!("{sql} ORDER BY id"))),
            vec!["1|true|2026-12-15 10:01:00+00|delete", "5|true|2026-12-15 10:01:00+00|delete"]
        );
    }

    /// On a target that keeps deleted rows a repair writes each row live, and
    /// marks a key the source no longer has rather than delete it.
    #[test]
    fn a_soft_repair_marks_the_keys_gone() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let diff = dir.path().join("d.parquet").display().to_string().replace('\\', "/");
        rows(
            &bin,
            &format!("COPY (SELECT * FROM (VALUES (2::BIGINT, 'different'), (3::BIGINT, 'extra')) v(id, _duckle_diff)) TO '{diff}' (FORMAT parquet)"),
        );
        let sql = repair_sql("src", &diff, &["id".into()], &["id".into(), "note".into()], true);
        let got = rows(
            &bin,
            &format!(
                "CREATE TABLE src AS SELECT * FROM (VALUES (1, 'one'), (2, 'two')) v(id, note); \
                 SELECT id, note, {DELETED}, {DELETED_AT} IS NOT NULL, _duckle_op FROM ({sql}) ORDER BY id"
            ),
        );
        assert_eq!(got, vec!["2|two|false|false|upsert", "3|NULL|true|true|delete"]);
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

    /// A target that keeps deleted rows is written by key, a truncated table
    /// too, and its sink is told which columns mark a row. Its first copy
    /// starts every row live; a copy over the rows held is written by key.
    #[test]
    fn a_soft_target_is_written_by_key_and_never_emptied() {
        let props = |d: &PipelineDoc, id: &str| d.nodes.iter().find(|n| n.id == id).unwrap().data.properties.clone().unwrap();
        let mut soft = target("snk.postgres", None);
        soft.soft_delete = true;
        let (d, sinks) = apply_doc(&soft, &[batches(vec!["x.parquet".into()], true)]).unwrap();
        let p = props(&d, &sinks[0].0);
        assert_eq!(p["mode"], json!("upsert"));
        assert_eq!(p["softDeleteColumns"], json!([DELETED, DELETED_AT]));
        let (d, sinks) = apply_doc(&target("snk.postgres", None), &[batches(vec!["x.parquet".into()], true)]).unwrap();
        let p = props(&d, &sinks[0].0);
        assert_eq!((p["mode"].as_str(), p["deleteColumn"].as_str()), (Some("upsert"), Some("_duckle_op")));
        assert!(p.get("softDeleteColumns").is_none(), "{p:?}");
        // A target that cannot be read back is not emptied row by row first:
        // its sink replaces the table's rows, given no column of its own.
        let (d, sinks) = apply_doc(&target("snk.snowflake", None), &[batches(vec!["x.parquet".into()], true)]).unwrap();
        assert_eq!(props(&d, &sinks[0].0)["mode"], json!("truncate"));
        let src = d.nodes.iter().find(|n| n.data.component_id.as_deref() == Some("code.sql")).unwrap();
        let sql = src.data.properties.as_ref().unwrap()["sql"].as_str().unwrap().to_string();
        assert!(sql.starts_with("SELECT * EXCLUDE (_duckle_op) FROM ("), "{sql}");

        let task: Task = serde_json::from_value(json!({
            "name": "t1",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.orders"]},
            "targets": []
        }))
        .unwrap();
        let orders = TableName { schema: "public".into(), table: "orders".into() };
        let cols = vec![("id".to_string(), "integer".to_string())];
        let first = load_doc(&task, &soft, &orders, &cols, None, None).unwrap();
        assert_eq!(props(&first, "dst")["mode"], json!("overwrite"));
        let live = props(&first, "live")["sql"].as_str().unwrap().to_string();
        assert!(live.contains(&format!("false AS {}", q(DELETED))) && !live.contains("_duckle_op"), "{live}");
        let over = load_doc(&task, &soft, &orders, &cols, Some(&["id".to_string()]), None).unwrap();
        let p = props(&over, "dst");
        assert_eq!((p["mode"].as_str(), p["softDeleteColumns"].clone()), (Some("upsert"), json!([DELETED, DELETED_AT])));
        assert!(props(&over, "live")["sql"].as_str().unwrap().contains("'upsert' AS _duckle_op"));
        assert!(load_doc(&task, &target("snk.postgres", None), &orders, &cols, None, None).unwrap().nodes.iter().all(|n| n.id != "live"));
        // Any other target copied over the rows it holds is written by key too,
        // every row one to write.
        let hard = load_doc(&task, &target("snk.postgres", None), &orders, &cols, Some(&["id".to_string()]), None).unwrap();
        let p = props(&hard, "dst");
        assert_eq!((p["mode"].as_str(), p.get("softDeleteColumns")), (Some("upsert"), None));
        assert!(props(&hard, "keyed")["sql"].as_str().unwrap().contains("'upsert' AS _duckle_op"));
    }

    /// A copy into a target whose sink adds its rows to the table there would
    /// leave what that table held beside the copy: such a target is emptied
    /// first, even by a copy, or a truncate, with no rows after it.
    #[test]
    fn a_copy_into_a_sink_that_adds_its_rows_empties_the_table_first() {
        let props = |d: &PipelineDoc, id: &str| d.nodes.iter().find(|n| n.id == id).unwrap().data.properties.clone().unwrap();
        let task: Task = serde_json::from_value(json!({
            "name": "t1",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.orders"]},
            "targets": []
        }))
        .unwrap();
        let orders = TableName { schema: "public".into(), table: "orders".into() };
        let cols = vec![("id".to_string(), "integer".to_string())];
        let copy = |t: &TargetSpec| {
            let p = props(&load_doc(&task, t, &orders, &cols, None, None).unwrap(), "dst");
            (p["mode"].as_str().map(str::to_string), p.get("truncateWhenEmpty").cloned())
        };
        let mut driver = target("snk.sqlserver", None);
        driver.properties.insert("bulk".into(), json!(false));
        for t in [target("snk.oracle", None), target("snk.snowflake", None), target("snk.databricks", None), driver] {
            assert_eq!(copy(&t), (Some("truncate".into()), Some(json!(true))), "{}", t.component_id);
        }
        // Those that make the table again from the rows keep doing so.
        for c in ["snk.postgres", "snk.mysql", "snk.sqlserver", "snk.duckdb", "snk.sqlite"] {
            assert_eq!(copy(&target(c, None)), (Some("overwrite".into()), None), "{c}");
        }
        // A history target keeps every row it holds.
        let mut history = target("snk.oracle", None);
        history.mode = Mode::History;
        assert_eq!(copy(&history), (Some("overwrite".into()), None));
        // A truncate at the source reaches such a target with no row after it too.
        let (d, sinks) = apply_doc(&target("snk.oracle", None), &[batches(vec!["x.parquet".into()], true)]).unwrap();
        let p = props(&d, &sinks[0].0);
        assert_eq!((p["mode"].as_str(), p["truncateWhenEmpty"].as_bool()), (Some("truncate"), Some(true)));
    }

    /// A reload into a target that held the rows when it started (`initialLoad`
    /// `none`) copies into the target's own table, as `truncate` does: never
    /// made again from the rows.
    #[test]
    fn a_reload_into_a_table_the_target_started_with_keeps_its_definition() {
        let props = |d: &PipelineDoc, id: &str| d.nodes.iter().find(|n| n.id == id).unwrap().data.properties.clone().unwrap();
        let task: Task = serde_json::from_value(json!({
            "name": "t1",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.orders"]},
            "targets": []
        }))
        .unwrap();
        let orders = TableName { schema: "public".into(), table: "orders".into() };
        let cols = vec![("id".to_string(), "integer".to_string())];
        for (component, flag) in [("snk.postgres", None), ("snk.oracle", Some(json!(true)))] {
            let mut held = target(component, None);
            held.initial_load = super::super::task::InitialLoad::None;
            let p = props(&load_doc(&task, &held, &orders, &cols, None, None).unwrap(), "dst");
            assert_eq!((p["mode"].as_str(), p.get("truncateWhenEmpty").cloned()), (Some("truncate"), flag), "{component}");
        }
    }

    /// A reload into a history target keeps every row it holds: the fresh copy
    /// is added by change id, as a batch is, as seq 0 of the batch it is given,
    /// so it reads after the history and ahead of that batch's changes, which
    /// count from 1. Its ids are its own, from when the reload was asked, so
    /// neither an earlier copy nor a change is written over, and a copy tried
    /// again writes the same rows. Where there is no history to keep, the copy
    /// is a first one: batch 0 numbered from 1, the table made from the rows,
    /// on a target that started from the changes too.
    #[test]
    fn a_reload_into_a_history_target_adds_its_copy_after_the_history() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let props = |d: &PipelineDoc, id: &str| d.nodes.iter().find(|n| n.id == id).unwrap().data.properties.clone().unwrap();
        let task: Task = serde_json::from_value(json!({
            "name": "t1",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.orders"]},
            "targets": []
        }))
        .unwrap();
        let orders = TableName { schema: "public".into(), table: "orders".into() };
        let cols = vec![("id".to_string(), "integer".to_string())];
        // What a copy writes, read from a stand-in for the source table.
        let written = |d: &PipelineDoc| {
            let from = &d.edges.iter().find(|e| e.target == "mark").unwrap().source;
            let sql = props(d, "mark")["sql"].as_str().unwrap().to_string();
            let mut got = rows(
                &bin,
                &format!(
                    "CREATE TABLE \"{from}\" AS SELECT * FROM (VALUES (1), (2)) v(id); \
                     SELECT _duckle_op, _duckle_batch, _duckle_seq, {CHANGE_ID} FROM ({sql})"
                ),
            );
            got.sort();
            got
        };
        for component in ["snk.postgres", "snk.duckdb", "snk.oracle", "snk.snowflake", "snk.databricks"] {
            let mut history = target(component, None);
            history.mode = Mode::History;
            history.properties.insert("validateBeforeInsert".into(), json!(true));
            let added = load_doc(&task, &history, &orders, &cols, None, Some((13, "2026-12-24T12:15:30.123Z"))).unwrap();
            let p = props(&added, "dst");
            assert_eq!((p["mode"].as_str(), p["conflictColumns"].clone()), (Some("upsert"), json!([CHANGE_ID])), "{component}");
            assert!(p.get("validateBeforeInsert").is_none() && p.get("truncateWhenEmpty").is_none(), "{component}: {p:?}");
            assert_eq!(
                written(&added),
                vec!["snapshot|13|0|snapshot-20261224121530123-1", "snapshot|13|0|snapshot-20261224121530123-2"],
                "{component}"
            );
            for start in [super::super::task::InitialLoad::Overwrite, super::super::task::InitialLoad::None] {
                history.initial_load = start;
                let first = load_doc(&task, &history, &orders, &cols, None, None).unwrap();
                assert_eq!(props(&first, "dst")["mode"], json!("overwrite"), "{component} {start:?}");
                assert_eq!(written(&first), vec!["snapshot|0|1|snapshot-1", "snapshot|0|2|snapshot-2"], "{component} {start:?}");
            }
        }
    }

    #[test]
    fn a_primary_key_is_added_only_where_the_upsert_needs_one() {
        let orders = TableName { schema: "public".into(), table: "orders".into() };
        let pg = primary_key_sql(&target("snk.postgres", None), &orders, &["id".into()], &[]).unwrap();
        assert!(pg.contains("postgres_execute") && pg.contains(r#"ALTER TABLE "public"."orders" ADD PRIMARY KEY ("id")"#), "{pg}");
        let my = primary_key_sql(&target("snk.mysql", None), &orders, &["id".into()], &[]).unwrap();
        assert!(my.contains("mysql_execute") && my.contains("ALTER TABLE `orders` ADD PRIMARY KEY (`id`)"), "{my}");
        // A key column made TEXT is given its length in the same statement.
        let key = ["code".to_string(), "n".to_string()];
        let sized = primary_key_sql(&target("snk.mysql", None), &orders, &key, &[("code".into(), "VARCHAR(255)")]).unwrap();
        assert!(sized.contains("ALTER TABLE `orders` MODIFY `code` VARCHAR(255) NOT NULL, ADD PRIMARY KEY (`code`, `n`)"), "{sized}");
        assert!(primary_key_sql(&target("snk.sqlserver", None), &orders, &["id".into()], &[]).is_none());
    }
}
