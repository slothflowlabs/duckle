//! Reading a PostgreSQL database's changes for a replication task: one
//! publication and one logical slot for all of the task's tables, read through
//! SQL with the built-in `pgoutput` plugin, so nothing is installed on the
//! server and no streaming connection is held open between batches.

use super::state::TableShape;
use super::task::TableName;
use crate::pgoutput::{format_lsn, Decoder, Op};
use crate::DuckdbEngine;
use serde_json::{Map, Value as JsonValue};
use std::collections::{BTreeMap, HashMap};

/// The columns every stored change carries before the row's own.
pub(crate) const META: &[&str] =
    &["_duckle_batch", "_duckle_seq", "_duckle_op", "_duckle_lsn", "_duckle_xid", "_duckle_commit_ts"];

fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn text(row: &JsonValue, key: &str) -> Option<String> {
    match row.get(key)? {
        JsonValue::Null => None,
        JsonValue::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

fn flag(row: &JsonValue, key: &str) -> bool {
    match row.get(key) {
        Some(JsonValue::Bool(b)) => *b,
        Some(JsonValue::String(s)) => matches!(s.as_str(), "t" | "true" | "1"),
        Some(JsonValue::Number(n)) => n.as_i64() == Some(1),
        _ => false,
    }
}

/// What the server is and allows, for `validate` and for refusing early.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    pub wal_level: String,
    pub version_num: u32,
    pub max_slots: u32,
    pub used_slots: u32,
    pub can_replicate: bool,
}

/// A source table as the catalog describes it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TableInfo {
    pub name: TableName,
    /// `r` a table, `p` a partitioned table, anything else is not a table.
    pub kind: String,
    /// `d` default (the primary key), `n` nothing, `f` full, `i` an index.
    pub identity: String,
    pub columns: Vec<(String, String)>,
    pub primary_key: Vec<String>,
    pub identity_key: Vec<String>,
    pub generated: Vec<String>,
}

impl TableInfo {
    /// The columns a row is matched on: the replica identity index when the
    /// table names one, else the primary key. The identity is what PostgreSQL
    /// sends the old values of when an update changes it, so it is the only
    /// key a move to a new key can be seen on.
    pub fn key(&self) -> Vec<String> {
        if self.identity == "i" && !self.identity_key.is_empty() {
            self.identity_key.clone()
        } else {
            self.primary_key.clone()
        }
    }

    pub fn shape(&self) -> TableShape {
        TableShape { columns: self.columns.clone(), key: self.key() }
    }
}

/// What makes a table unsafe or impossible to replicate, as a sentence.
/// `needs_key` is whether any target is a mirror, which matches rows by key.
pub(crate) fn table_problems(info: &TableInfo, needs_key: bool) -> Vec<String> {
    let name = &info.name;
    let mut out = Vec::new();
    if !matches!(info.kind.as_str(), "r" | "p") {
        out.push(format!("{name} is not a table (a view or another kind of relation), so it has no change log"));
        return out;
    }
    // Publishing a table PostgreSQL cannot identify rows of makes every UPDATE
    // and DELETE on it fail - in the source application, not here. Refused
    // before the publication is touched.
    if info.identity == "n" {
        out.push(format!(
            "{name} has REPLICA IDENTITY NOTHING: once published, PostgreSQL would refuse every UPDATE and DELETE on it in your application. Run ALTER TABLE {name} REPLICA IDENTITY DEFAULT (with a primary key) or FULL"
        ));
    } else if info.identity == "d" && info.primary_key.is_empty() {
        out.push(format!(
            "{name} has no primary key, so PostgreSQL has nothing to identify its rows by: once published, every UPDATE and DELETE on it would fail in your application. Add a primary key, or run ALTER TABLE {name} REPLICA IDENTITY FULL and use a history target"
        ));
    } else if needs_key && info.key().is_empty() {
        out.push(format!(
            "{name} has no primary key or unique replica identity index, which a mirror target matches rows on. Add one, or use a history target"
        ));
    }
    for c in &info.columns {
        if c.0.starts_with("_duckle_") {
            out.push(format!("{name} has a column {}, a name replication uses for its own columns", c.0));
        }
    }
    out
}

/// Things about a table worth saying that do not stop it.
pub(crate) fn table_warnings(info: &TableInfo) -> Vec<String> {
    info.generated
        .iter()
        .map(|c| {
            format!(
                "{}.{c} is a generated column: PostgreSQL does not send its new values with a change, so the target's copy keeps the value from the first load. Compute it on the target instead",
                info.name
            )
        })
        .collect()
}

/// The source database, reached through DuckDB's postgres extension.
pub(crate) struct Source<'a> {
    engine: &'a DuckdbEngine,
    read: String,
    write: String,
    pub slot: String,
    pub publication: String,
    /// The publication is the task's own (its default name), so the task may
    /// set its table list. One named by the user may serve others too, so the
    /// task only ever adds to it.
    pub owns_publication: bool,
}

impl<'a> Source<'a> {
    pub fn new(
        engine: &'a DuckdbEngine,
        props: &Map<String, JsonValue>,
        slot: String,
        publication: String,
        owns_publication: bool,
    ) -> Result<Self, String> {
        let props = JsonValue::Object(props.clone());
        let read = crate::plan::db_attach(&props, "postgres", 5432, true);
        if read.is_empty() {
            return Err("the source has no connection: pick a saved connection, or give a host or a connection string".into());
        }
        let write = crate::plan::db_attach(&props, "postgres", 5432, false);
        Ok(Source { engine, read, write, slot, publication, owns_publication })
    }

    fn query(&self, inner: &str) -> Result<Vec<JsonValue>, String> {
        self.engine
            .run_rows(None, &format!("{}SELECT * FROM postgres_query('duckle_src', {});", self.read, lit(inner)))
            .map_err(|e| e.to_string())
    }

    /// A statement that changes something, through the writable attach: a
    /// read-only transaction refuses CREATE PUBLICATION.
    fn execute(&self, statement: &str) -> Result<(), String> {
        self.engine
            .run(None, &format!("{}CALL postgres_execute('duckle_dst', {});", self.write, lit(statement)), false)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    pub fn server(&self) -> Result<ServerInfo, String> {
        let rows = self.query(
            "SELECT current_setting('wal_level') AS wal_level, \
             current_setting('server_version_num')::int AS version_num, \
             current_setting('max_replication_slots')::int AS max_slots, \
             (SELECT count(*) FROM pg_replication_slots)::int AS used_slots, \
             (SELECT rolsuper OR rolreplication FROM pg_roles WHERE rolname = current_user) AS can_replicate",
        )?;
        let row = rows.first().ok_or("the server did not describe itself")?;
        let num = |k: &str| text(row, k).and_then(|s| s.parse::<u32>().ok()).unwrap_or(0);
        Ok(ServerInfo {
            wal_level: text(row, "wal_level").unwrap_or_default(),
            version_num: num("version_num"),
            max_slots: num("max_slots"),
            used_slots: num("used_slots"),
            can_replicate: flag(row, "can_replicate"),
        })
    }

    /// Describe the task's tables. A table missing from the result does not
    /// exist (or is not visible to this user).
    pub fn tables(&self, names: &[TableName]) -> Result<Vec<TableInfo>, String> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let wanted: Vec<String> =
            names.iter().map(|n| format!("({}, {})", lit(&n.schema), lit(&n.table))).collect();
        // to_jsonb(a) ->> 'attgenerated' reads a column PostgreSQL 11 and older
        // do not have without failing on them.
        let rows = self.query(&format!(
            "SELECT n.nspname::text AS schema, c.relname::text AS name, c.relkind::text AS kind, \
             c.relreplident::text AS ident, a.attnum::int AS num, a.attname::text AS col, \
             format_type(a.atttypid, a.atttypmod) AS type, \
             coalesce(to_jsonb(a) ->> 'attgenerated', '') AS generated, \
             EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary AND a.attnum = ANY(i.indkey)) AS pk, \
             EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisreplident AND a.attnum = ANY(i.indkey)) AS ri \
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
             WHERE (n.nspname, c.relname) IN (VALUES {}) ORDER BY 1, 2, 5",
            wanted.join(", ")
        ))?;
        let mut by: BTreeMap<TableName, TableInfo> = BTreeMap::new();
        for r in &rows {
            let (Some(schema), Some(table)) = (text(r, "schema"), text(r, "name")) else { continue };
            let name = TableName { schema, table };
            let info = by.entry(name.clone()).or_insert_with(|| TableInfo {
                name,
                kind: text(r, "kind").unwrap_or_default(),
                identity: text(r, "ident").unwrap_or_default(),
                columns: Vec::new(),
                primary_key: Vec::new(),
                identity_key: Vec::new(),
                generated: Vec::new(),
            });
            let col = text(r, "col").unwrap_or_default();
            if flag(r, "pk") {
                info.primary_key.push(col.clone());
            }
            if flag(r, "ri") {
                info.identity_key.push(col.clone());
            }
            if !text(r, "generated").unwrap_or_default().is_empty() {
                info.generated.push(col.clone());
            }
            info.columns.push((col, text(r, "type").unwrap_or_default()));
        }
        Ok(names.iter().filter_map(|n| by.remove(n)).collect())
    }

    /// Make the publication publish exactly these tables (or, for one the
    /// task does not own, at least these). Returns the tables added.
    pub fn ensure_publication(&self, tables: &[TableInfo], via_root: bool) -> Result<Vec<TableName>, String> {
        let qualified: Vec<String> =
            tables.iter().map(|t| format!("{}.{}", ident(&t.name.schema), ident(&t.name.table))).collect();
        let found = self.query(&format!(
            "SELECT puballtables AS all_tables FROM pg_publication WHERE pubname = {}",
            lit(&self.publication)
        ))?;
        let Some(publication) = found.first() else {
            let mut with = "publish = 'insert, update, delete, truncate'".to_string();
            if via_root {
                // A partitioned table's changes are otherwise published under
                // each partition's name, which no task asked for, and would be
                // passed over.
                with.push_str(", publish_via_partition_root = true");
            }
            self.execute(&format!(
                "CREATE PUBLICATION {} FOR TABLE {} WITH ({with})",
                ident(&self.publication),
                qualified.join(", ")
            ))?;
            return Ok(tables.iter().map(|t| t.name.clone()).collect());
        };
        if flag(publication, "all_tables") {
            return Ok(Vec::new());
        }
        let current: Vec<TableName> = self
            .query(&format!(
                "SELECT schemaname::text AS schema, tablename::text AS name FROM pg_publication_tables WHERE pubname = {}",
                lit(&self.publication)
            ))?
            .iter()
            .filter_map(|r| Some(TableName { schema: text(r, "schema")?, table: text(r, "name")? }))
            .collect();
        let added: Vec<TableName> =
            tables.iter().map(|t| t.name.clone()).filter(|n| !current.contains(n)).collect();
        let removed = current.iter().any(|n| !tables.iter().any(|t| &t.name == n));
        if self.owns_publication && (removed || !added.is_empty()) {
            self.execute(&format!("ALTER PUBLICATION {} SET TABLE {}", ident(&self.publication), qualified.join(", ")))?;
        } else if !added.is_empty() {
            let add: Vec<String> =
                added.iter().map(|n| format!("{}.{}", ident(&n.schema), ident(&n.table))).collect();
            self.execute(&format!("ALTER PUBLICATION {} ADD TABLE {}", ident(&self.publication), add.join(", ")))?;
        }
        Ok(added)
    }

    /// The slot's state, or None when there is no slot of this name.
    pub fn slot_state(&self) -> Result<Option<SlotState>, String> {
        let rows = self.query(&format!(
            "SELECT plugin::text AS plugin, (database = current_database()) AS here, \
             confirmed_flush_lsn::text AS confirmed, coalesce(to_jsonb(s) ->> 'wal_status', '') AS wal_status, \
             pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint AS lag \
             FROM pg_replication_slots s WHERE slot_name = {}",
            lit(&self.slot)
        ))?;
        Ok(rows.first().map(|r| SlotState {
            plugin: text(r, "plugin").unwrap_or_default(),
            same_database: flag(r, "here"),
            confirmed: text(r, "confirmed"),
            wal_status: text(r, "wal_status").unwrap_or_default(),
            lag_bytes: text(r, "lag").and_then(|s| s.parse::<i64>().ok()).unwrap_or(0).max(0) as u64,
        }))
    }

    /// Create the slot. Returns where it starts: nothing committed before
    /// that point will ever be read from it.
    pub fn create_slot(&self) -> Result<String, String> {
        // A statement of its own: PostgreSQL will not create a slot in a
        // transaction that has written anything.
        let rows = self.query(&format!(
            "SELECT lsn::text AS lsn FROM pg_create_logical_replication_slot({}, 'pgoutput')",
            lit(&self.slot)
        ))?;
        rows.first().and_then(|r| text(r, "lsn")).ok_or_else(|| "the slot was created but its position was not returned".into())
    }

    /// Release what the source holds for every change up to `lsn`. Forward
    /// only: PostgreSQL refuses to move a slot back.
    pub fn advance(&self, lsn: &str) -> Result<(), String> {
        if lsn.is_empty() || !lsn.chars().all(|c| c.is_ascii_hexdigit() || c == '/') {
            return Err(format!("'{lsn}' is not a log position"));
        }
        let behind = self.query(&format!(
            "SELECT (confirmed_flush_lsn < {}::pg_lsn) AS behind FROM pg_replication_slots WHERE slot_name = {}",
            lit(lsn),
            lit(&self.slot)
        ))?;
        if behind.first().map(|r| flag(r, "behind")).unwrap_or(false) {
            self.query(&format!(
                "SELECT end_lsn::text AS lsn FROM pg_replication_slot_advance({}, {}::pg_lsn)",
                lit(&self.slot),
                lit(lsn)
            ))?;
        }
        Ok(())
    }

    /// Read changes without consuming them: up to `max` messages, always
    /// ending on a whole transaction.
    pub fn peek(&self, max: u64) -> Result<Vec<(String, Vec<u8>)>, String> {
        let rows = self.query(&format!(
            "SELECT lsn::text AS lsn, encode(data, 'hex') AS data \
             FROM pg_logical_slot_peek_binary_changes({}, NULL, {}, 'proto_version', '1', 'publication_names', {})",
            lit(&self.slot),
            max.max(1),
            lit(&self.publication)
        ))?;
        rows.iter()
            .map(|r| {
                let bytes = crate::connectors::decode_hex(&text(r, "data").unwrap_or_default())?;
                Ok((text(r, "lsn").unwrap_or_default(), bytes))
            })
            .collect()
    }

    /// Remove the slot and, when the task owns it, the publication. After
    /// this the source keeps nothing for the task.
    pub fn drop_all(&self) -> Result<Vec<String>, String> {
        let mut done = Vec::new();
        if self.slot_state()?.is_some() {
            self.query(&format!("SELECT pg_drop_replication_slot({}) IS NULL AS dropped", lit(&self.slot)))?;
            done.push(format!("dropped slot {}", self.slot));
        }
        if self.owns_publication {
            self.execute(&format!("DROP PUBLICATION IF EXISTS {}", ident(&self.publication)))?;
            done.push(format!("dropped publication {}", self.publication));
        }
        Ok(done)
    }

    /// The number of rows in each table now, for `compare`.
    pub fn count(&self, table: &TableName) -> Result<u64, String> {
        let rows = self.query(&format!(
            "SELECT count(*)::bigint AS n FROM {}.{}",
            ident(&table.schema),
            ident(&table.table)
        ))?;
        rows.first()
            .and_then(|r| text(r, "n"))
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("no count for {table}"))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SlotState {
    pub plugin: String,
    pub same_database: bool,
    pub confirmed: Option<String>,
    pub wal_status: String,
    pub lag_bytes: u64,
}

/// Counts of what happened at the source, by kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Counts {
    pub inserts: u64,
    pub updates: u64,
    pub deletes: u64,
    pub truncates: u64,
}

impl Counts {
    pub fn total(&self) -> u64 {
        self.inserts + self.updates + self.deletes + self.truncates
    }
}

/// One table's changes in a batch, as rows of text ready to be typed.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct TableChanges {
    /// One JSON object per stored change.
    pub rows: Vec<String>,
    /// Every column a change in this batch carried, in the order first seen.
    pub columns: Vec<String>,
    pub counts: Counts,
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct Decoded {
    pub tables: BTreeMap<TableName, TableChanges>,
    /// Where this read ends: the last commit in it.
    pub end_lsn: Option<String>,
    pub first_commit_micros: Option<i64>,
    pub last_commit_micros: Option<i64>,
    /// Changes to tables the task does not hold, passed over.
    pub elsewhere: u64,
}

/// Turn peeked messages into each table's changes.
///
/// An UPDATE that changed a row's key is stored as a delete of the old key
/// followed by the new row: applied as one upsert, it would leave the row
/// under its old key behind as well.
pub(crate) fn decode(
    batch: u64,
    messages: &[(String, Vec<u8>)],
    shapes: &BTreeMap<TableName, TableShape>,
) -> Result<Decoded, String> {
    let mut decoder = Decoder::default();
    let mut out = Decoded::default();
    let mut seq: u64 = 0;
    let mut key_positions: HashMap<u32, Vec<usize>> = HashMap::new();
    for (lsn, bytes) in messages {
        if bytes.first() == Some(&b'C') {
            out.end_lsn = Some(lsn.clone());
        }
        if bytes.first() == Some(&b'R') {
            // A relation can be described again mid-batch after an ALTER, and
            // its key positions with it.
            key_positions.clear();
        }
        for change in decoder.decode_all(bytes)? {
            let Some(rel) = decoder.relation(change.relation_oid) else { continue };
            let name = TableName { schema: rel.namespace.clone(), table: rel.name.clone() };
            let Some(shape) = shapes.get(&name) else {
                out.elsewhere += 1;
                continue;
            };
            let columns: Vec<String> = rel.columns.iter().map(|c| c.name.clone()).collect();
            let keys = key_positions
                .entry(change.relation_oid)
                .or_insert_with(|| {
                    shape.key.iter().filter_map(|k| columns.iter().position(|c| c == k)).collect()
                })
                .clone();
            let micros = change.commit_ts_micros;
            out.first_commit_micros.get_or_insert(micros);
            out.last_commit_micros = Some(micros);
            let mut stored: Vec<String> = Vec::new();
            let mut counts = Counts::default();
            let mut push = |op: &str, values: &[Option<String>]| {
                seq += 1;
                let mut row = Map::new();
                row.insert("_duckle_batch".into(), JsonValue::from(batch.to_string()));
                row.insert("_duckle_seq".into(), JsonValue::from(seq.to_string()));
                row.insert("_duckle_op".into(), JsonValue::from(op));
                row.insert("_duckle_lsn".into(), JsonValue::from(format_lsn(change.commit_lsn)));
                row.insert("_duckle_xid".into(), JsonValue::from(change.xid.to_string()));
                row.insert(
                    "_duckle_commit_ts".into(),
                    JsonValue::from(crate::connectors::pg_epoch_micros_to_text(micros)),
                );
                for (col, value) in columns.iter().zip(values.iter()) {
                    row.insert(col.clone(), value.clone().map(JsonValue::from).unwrap_or(JsonValue::Null));
                }
                stored.push(JsonValue::Object(row).to_string());
            };
            match change.op {
                Op::Insert => {
                    counts.inserts += 1;
                    push("insert", &change.values);
                }
                Op::Update => {
                    counts.updates += 1;
                    if let Some(old) = change.moved_from(rel, &keys) {
                        push("delete", old);
                    }
                    push("update", &change.values);
                }
                Op::Delete => {
                    counts.deletes += 1;
                    push("delete", &change.values);
                }
                Op::Truncate => {
                    counts.truncates += 1;
                    push("truncate", &[]);
                }
            }
            let entry = out.tables.entry(name).or_default();
            for c in &columns {
                if !entry.columns.contains(c) {
                    entry.columns.push(c.clone());
                }
            }
            entry.rows.extend(stored);
            entry.counts.inserts += counts.inserts;
            entry.counts.updates += counts.updates;
            entry.counts.deletes += counts.deletes;
            entry.counts.truncates += counts.truncates;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// pgoutput messages, byte for byte as the manual lays them out.
    struct Msg(Vec<u8>);
    impl Msg {
        fn new(tag: u8) -> Self {
            Msg(vec![tag])
        }
        fn u8(mut self, v: u8) -> Self {
            self.0.push(v);
            self
        }
        fn i16(mut self, v: i16) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        fn i32(mut self, v: i32) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        fn i64(mut self, v: i64) -> Self {
            self.0.extend_from_slice(&v.to_be_bytes());
            self
        }
        fn cstr(mut self, s: &str) -> Self {
            self.0.extend_from_slice(s.as_bytes());
            self.0.push(0);
            self
        }
        fn tuple(mut self, cols: &[Option<&str>]) -> Self {
            self = self.i16(cols.len() as i16);
            for c in cols {
                self = match c {
                    None => self.u8(b'n'),
                    Some(v) => {
                        let mut s = self.u8(b't').i32(v.len() as i32);
                        s.0.extend_from_slice(v.as_bytes());
                        s
                    }
                };
            }
            self
        }
    }

    fn begin() -> (String, Vec<u8>) {
        ("0/1".into(), Msg::new(b'B').i64(0x100).i64(0).i32(9).0)
    }
    fn commit(lsn: &str) -> (String, Vec<u8>) {
        (lsn.into(), Msg::new(b'C').u8(0).i64(1).i64(2).i64(3).0)
    }
    /// public.orders(id int key, note text) as 1; public.audit(x int) as 2.
    fn relations() -> Vec<(String, Vec<u8>)> {
        vec![
            (
                "0/1".into(),
                Msg::new(b'R')
                    .i32(1)
                    .cstr("public")
                    .cstr("orders")
                    .u8(b'd')
                    .i16(2)
                    .u8(1)
                    .cstr("id")
                    .i32(23)
                    .i32(-1)
                    .u8(0)
                    .cstr("note")
                    .i32(25)
                    .i32(-1)
                    .0,
            ),
            ("0/1".into(), Msg::new(b'R').i32(2).cstr("public").cstr("audit").u8(b'd').i16(1).u8(1).cstr("x").i32(23).i32(-1).0),
        ]
    }
    fn shapes() -> BTreeMap<TableName, TableShape> {
        let mut m = BTreeMap::new();
        m.insert(
            TableName { schema: "public".into(), table: "orders".into() },
            TableShape {
                columns: vec![("id".into(), "integer".into()), ("note".into(), "text".into())],
                key: vec!["id".into()],
            },
        );
        m
    }
    fn rows(d: &Decoded) -> Vec<JsonValue> {
        d.tables
            .get(&TableName { schema: "public".into(), table: "orders".into() })
            .map(|t| t.rows.iter().map(|r| serde_json::from_str(r).unwrap()).collect())
            .unwrap_or_default()
    }

    #[test]
    fn a_key_change_is_stored_as_a_delete_of_the_old_key_then_the_new_row() {
        let mut msgs = vec![begin()];
        msgs.extend(relations());
        msgs.push((
            "0/2".into(),
            Msg::new(b'U').i32(1).u8(b'K').tuple(&[Some("1"), None]).u8(b'N').tuple(&[Some("7"), Some("moved")]).0,
        ));
        msgs.push(commit("0/3"));
        let d = decode(4, &msgs, &shapes()).unwrap();
        let r = rows(&d);
        assert_eq!(r.len(), 2, "{r:?}");
        assert_eq!((r[0]["_duckle_op"].as_str(), r[0]["id"].as_str()), (Some("delete"), Some("1")));
        assert_eq!((r[1]["_duckle_op"].as_str(), r[1]["id"].as_str()), (Some("update"), Some("7")));
        assert!(r[0]["_duckle_seq"].as_str().unwrap().parse::<u64>().unwrap() < r[1]["_duckle_seq"].as_str().unwrap().parse::<u64>().unwrap());
        assert_eq!(r[0]["_duckle_batch"].as_str(), Some("4"));
        assert_eq!(d.end_lsn.as_deref(), Some("0/3"));
        let c = d.tables.values().next().unwrap().counts;
        assert_eq!((c.updates, c.deletes), (1, 0), "one source update, not a delete");
    }

    /// A full old row (REPLICA IDENTITY FULL) is sent with every update; only a
    /// changed key makes a delete.
    #[test]
    fn a_full_old_row_with_the_same_key_is_one_update() {
        let mut msgs = vec![begin()];
        msgs.extend(relations());
        msgs.push((
            "0/2".into(),
            Msg::new(b'U').i32(1).u8(b'O').tuple(&[Some("1"), Some("was")]).u8(b'N').tuple(&[Some("1"), Some("is")]).0,
        ));
        msgs.push(commit("0/3"));
        let r = rows(&decode(1, &msgs, &shapes()).unwrap());
        assert_eq!(r.len(), 1, "{r:?}");
        assert_eq!(r[0]["note"].as_str(), Some("is"));
    }

    #[test]
    fn other_tables_are_passed_over_and_a_truncate_is_kept_in_order() {
        let mut msgs = vec![begin()];
        msgs.extend(relations());
        msgs.push(("0/2".into(), Msg::new(b'I').i32(2).u8(b'N').tuple(&[Some("5")]).0));
        msgs.push(("0/2".into(), Msg::new(b'I').i32(1).u8(b'N').tuple(&[Some("1"), Some("a")]).0));
        msgs.push(("0/2".into(), Msg::new(b'T').i32(1).u8(0).i32(1).0));
        msgs.push(("0/2".into(), Msg::new(b'I').i32(1).u8(b'N').tuple(&[Some("2"), Some("b")]).0));
        msgs.push(commit("0/9"));
        let d = decode(1, &msgs, &shapes()).unwrap();
        assert_eq!(d.elsewhere, 1);
        let r = rows(&d);
        let ops: Vec<&str> = r.iter().map(|r| r["_duckle_op"].as_str().unwrap()).collect();
        assert_eq!(ops, vec!["insert", "truncate", "insert"]);
    }

    #[test]
    fn a_read_with_no_commit_has_no_end() {
        let d = decode(1, &relations(), &shapes()).unwrap();
        assert_eq!(d.end_lsn, None);
        assert!(d.tables.is_empty());
    }

    fn info(identity: &str, pk: &[&str], ri: &[&str]) -> TableInfo {
        TableInfo {
            name: TableName { schema: "public".into(), table: "t".into() },
            kind: "r".into(),
            identity: identity.into(),
            columns: vec![("id".into(), "integer".into())],
            primary_key: pk.iter().map(|s| s.to_string()).collect(),
            identity_key: ri.iter().map(|s| s.to_string()).collect(),
            generated: vec![],
        }
    }

    /// Rows are matched on what PostgreSQL identifies them by: an identity
    /// index when the table names one, since that is the key a move shows on.
    #[test]
    fn rows_are_matched_on_the_replica_identity() {
        assert_eq!(info("i", &["id"], &["code"]).key(), vec!["code".to_string()]);
        assert_eq!(info("d", &["id"], &[]).key(), vec!["id".to_string()]);
        assert_eq!(info("f", &["id"], &[]).key(), vec!["id".to_string()], "FULL: the primary key");
        assert!(info("f", &[], &[]).key().is_empty());
    }

    /// Publishing a table PostgreSQL cannot identify rows of breaks UPDATE and
    /// DELETE in the source application. Each such shape is refused.
    #[test]
    fn a_table_publishing_would_break_is_refused() {
        assert!(table_problems(&info("d", &[], &[]), false)[0].contains("no primary key"));
        assert!(table_problems(&info("n", &["id"], &[]), false)[0].contains("REPLICA IDENTITY NOTHING"));
        assert!(table_problems(&info("d", &["id"], &[]), true).is_empty());
        assert!(table_problems(&info("i", &[], &["id"]), true).is_empty(), "a unique identity index is a key");
        assert!(table_problems(&info("f", &[], &[]), false).is_empty(), "FULL publishes safely; a history target can take it");
        assert!(table_problems(&info("f", &[], &[]), true)[0].contains("mirror target matches rows on"));
        let mut view = info("d", &["id"], &[]);
        view.kind = "v".into();
        assert!(table_problems(&view, true)[0].contains("not a table"));
    }
}
