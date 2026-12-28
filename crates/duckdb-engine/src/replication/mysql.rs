//! Reading a MySQL database's changes for a replication task: its binary log,
//! read the way a replica reads it. A pass opens one non-blocking dump from the
//! position the task last stored to the end of the log as it stands, keeps
//! whole transactions only, and closes it again: nothing is installed on the
//! server and no connection stays open between batches.
//!
//! MySQL keeps no position for a reader, as a PostgreSQL slot does. The task's
//! stored position is the only one and moves only once a batch is stored, and
//! the server keeps its logs for `binlog_expire_logs_seconds` whether anyone
//! has read them or not: a task stopped for longer than that finds its place
//! gone, and says so rather than carry on with changes missing.

use super::pg::{Counts, Decoded};
use super::state::TableShape;
use super::task::TableName;
use crate::mysql_cdc::{cell_text, connect, decode_panic, default_server_id, log_end, Column};
use mysql_async::binlog::events::{EventData, OptionalMetadataField, RowsEventData, TableMapEvent};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType;
use mysql_async::prelude::Queryable;
use mysql_async::{BinlogStreamRequest, Conn, Value};
use serde_json::{Map, Value as JsonValue};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Seconds from the Unix epoch to PostgreSQL's, which stored commit times count from.
pub(super) const PG_EPOCH_SECS: i64 = 946_684_800;

/// How to reach the server: the fields a `src.mysql` node takes, or its raw
/// `connString`, which wins where it says something, as it does for the copy.
#[derive(Clone)]
pub(crate) struct Login {
    host: String,
    port: u16,
    user: String,
    password: String,
    ssl_mode: String,
}

impl Login {
    pub(crate) fn from_props(props: &Map<String, JsonValue>) -> Result<Login, String> {
        let field = |k: &str| match props.get(k) {
            Some(JsonValue::String(v)) => Some(v.trim().to_string()).filter(|v| !v.is_empty()),
            Some(JsonValue::Number(n)) => Some(n.to_string()),
            _ => None,
        };
        let pairs = field("connString").map(|c| conn_pairs(&c)).unwrap_or_default();
        let pick = |keys: &[&str], fields: &[&str]| -> Option<String> {
            keys.iter().find_map(|k| pairs.get(*k).cloned()).or_else(|| fields.iter().find_map(|f| field(f)))
        };
        let host = pick(&["host"], &["host"]).ok_or("the source has no host")?;
        let port = match pick(&["port"], &["port"]) {
            None => 3306,
            Some(p) => p.parse().map_err(|_| format!("port '{p}' is not a port number"))?,
        };
        Ok(Login {
            host,
            port,
            user: pick(&["user"], &["user", "username"]).unwrap_or_default(),
            password: pick(&["password"], &["password"]).unwrap_or_default(),
            ssl_mode: pick(&["ssl_mode", "sslmode"], &["sslMode"]).unwrap_or_else(|| "preferred".into()).to_ascii_lowercase(),
        })
    }
}

/// The `key=value` pairs of a connection string as Duckle writes one: a value
/// in single quotes when it has a space, a quote or a backslash in it, with
/// `\'` and `\\` inside.
fn conn_pairs(s: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut chars = s.chars().peekable();
    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let mut key = String::new();
        while let Some(c) = chars.next_if(|c| *c != '=' && !c.is_whitespace()) {
            key.push(c);
        }
        if key.is_empty() {
            break;
        }
        if chars.next_if_eq(&'=').is_none() {
            continue;
        }
        let mut value = String::new();
        if chars.next_if_eq(&'\'').is_some() {
            while let Some(c) = chars.next() {
                match c {
                    '\\' => value.extend(chars.next()),
                    '\'' => break,
                    c => value.push(c),
                }
            }
        } else {
            while let Some(c) = chars.next_if(|c| !c.is_whitespace()) {
                value.push(c);
            }
        }
        out.insert(key.to_ascii_lowercase(), value);
    }
    out
}

/// A column from the type MySQL declares it with (`COLUMN_TYPE`), as a
/// stored batch carries it: `int unsigned`, `decimal(10,2)`, `enum('a','b')`.
pub(crate) fn column(name: &str, declared: &str) -> Column {
    let column_type = declared.trim().to_ascii_lowercase();
    let data_type = column_type.chars().take_while(|c| c.is_ascii_alphabetic()).collect();
    Column { name: name.to_string(), data_type, column_type }
}

/// `decimal(p,s)` wider than the 38 digits DuckDB holds.
fn wide_decimal(c: &Column) -> bool {
    c.column_type
        .split_once('(')
        .and_then(|(_, r)| r.split(|ch| ch == ',' || ch == ')').next())
        .and_then(|p| p.trim().parse::<u32>().ok())
        .is_some_and(|p| p > 38)
}

/// The DuckDB expression a stored change's text is typed with: `q` is the
/// quoted column, `declared` what MySQL declares it as, `zone` the server's
/// time zone. The types are the ones DuckDB's MySQL reader gives the same
/// column, so a row reads the same whether it came with a table's first copy
/// or from the log afterwards: `tinyint(1)` and `bit(1)` as BOOLEAN, wider
/// bits and binaries as BLOB, TIME and JSON as text, and a TIMESTAMP as the
/// server's wall-clock time.
pub(crate) fn typed(q: &str, declared: &str, zone: &str) -> String {
    let c = column("", declared);
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    match c.data_type.as_str() {
        "tinyint" if c.column_type.starts_with("tinyint(1)") => format!("(CAST({q} AS SMALLINT) <> 0)"),
        "bit" if c.column_type == "bit(1)" => format!("(CAST({q} AS UBIGINT) <> 0)"),
        "bit" => {
            let bits = c.column_type.trim_start_matches("bit(").trim_end_matches(')').parse::<u32>().unwrap_or(64);
            format!("from_hex(lpad(to_hex(CAST({q} AS UBIGINT)), {}, '0'))", bits.div_ceil(8) * 2)
        }
        "decimal" | "numeric" if wide_decimal(&c) => format!("CAST({q} AS DOUBLE)"),
        "timestamp" => format!("(TRY_CAST({q} AS TIMESTAMPTZ) AT TIME ZONE {})", lit(zone)),
        "year" => format!("CAST({q} AS INTEGER)"),
        "time" | "json" => q.to_string(),
        _ => crate::mysql_cdc::cast_for(&c).replace("{c}", q),
    }
}

/// The type a column MySQL declares this way is added with on a PostgreSQL
/// target: what a first copy of it would have been created with.
pub(crate) fn pg_type(declared: &str) -> String {
    let c = column("", declared);
    let unsigned = c.column_type.contains("unsigned");
    let t = match c.data_type.as_str() {
        "tinyint" if c.column_type.starts_with("tinyint(1)") => "boolean",
        "tinyint" => "smallint",
        "smallint" if unsigned => "integer",
        "smallint" => "smallint",
        "mediumint" | "int" | "integer" if unsigned => "bigint",
        "mediumint" | "int" | "integer" => "integer",
        "bigint" if unsigned => "numeric(20,0)",
        "bigint" => "bigint",
        "decimal" | "numeric" if wide_decimal(&c) => "double precision",
        "decimal" | "numeric" => {
            return match c.column_type.split_once('(').and_then(|(_, r)| r.split_once(')')) {
                Some((ps, _)) => format!("numeric({})", ps.replace(' ', "")),
                None => "numeric".into(),
            }
        }
        "float" => "real",
        "double" | "real" => "double precision",
        "bit" if c.column_type == "bit(1)" => "boolean",
        "date" => "date",
        "datetime" | "timestamp" => "timestamp",
        "year" => "integer",
        "bit" | "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "geometry" | "point"
        | "linestring" | "polygon" | "multipoint" | "multilinestring" | "multipolygon" | "geomcollection"
        | "geometrycollection" | "vector" => "bytea",
        _ => "text",
    };
    t.to_string()
}

/// The time zone a MySQL session reads TIMESTAMP values in, named the way
/// DuckDB takes it: an offset such as `+05:30` as `GMT+05:30`, `SYSTEM` as
/// the zone the server runs in.
fn duckdb_zone(session: &str, system: &str) -> String {
    let z = if session.eq_ignore_ascii_case("SYSTEM") { system } else { session }.trim();
    let offset = z.len() >= 5
        && z.starts_with(['+', '-'])
        && z[1..].split_once(':').is_some_and(|(h, m)| h.parse::<u8>().is_ok() && m.parse::<u8>().is_ok());
    match z {
        "" | "+00:00" | "-00:00" | "+0:00" => "UTC".into(),
        _ if offset => format!("GMT{z}"),
        _ => z.to_string(),
    }
}

/// Refuse a server time zone DuckDB does not know, before a TIMESTAMP value
/// is read in it: the store would fail on every batch with one in it.
pub(crate) fn check_zone(engine: &crate::DuckdbEngine, zone: &str) -> Result<(), String> {
    let sql = format!("SELECT TIMESTAMPTZ '2000-01-01 00:00:00+00' AT TIME ZONE '{}' AS t;", zone.replace('\'', "''"));
    engine.run_rows(None, &sql).map(|_| ()).map_err(|_| {
        format!(
            "the source server's time zone is '{zone}', which TIMESTAMP columns are read in and which DuckDB does not know. Set the server's time_zone to a zone name such as 'Europe/Berlin', an offset such as '+01:00', or 'UTC'"
        )
    })
}

/// What the server is and how it logs, for `validate` and for refusing early.
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    pub version: String,
    pub log_bin: bool,
    pub binlog_format: String,
    pub binlog_row_image: String,
    pub binlog_row_metadata: String,
    pub binlog_row_value_options: String,
    /// How long the server keeps its logs, in seconds; 0 when it does not say.
    pub expire_logs_seconds: u64,
    /// The zone a session reads TIMESTAMP values in, as DuckDB names it.
    pub time_zone: String,
}

impl ServerInfo {
    /// What stops changes from being read at all.
    pub(crate) fn problems(&self) -> Vec<String> {
        let mut out = Vec::new();
        if !self.log_bin {
            out.push("binary logging is off on this server (log_bin), so there is no change log to read; start it with --log-bin (the default since MySQL 8.0)".to_string());
            return out;
        }
        if !self.binlog_format.eq_ignore_ascii_case("ROW") {
            out.push(format!(
                "binlog_format is {}; reading changes needs ROW (SET PERSIST binlog_format = 'ROW')",
                self.binlog_format
            ));
        }
        if !self.binlog_row_image.eq_ignore_ascii_case("FULL") {
            out.push(format!(
                "binlog_row_image is {}, which leaves columns out of updates and deletes; it needs FULL (SET PERSIST binlog_row_image = 'FULL')",
                self.binlog_row_image
            ));
        }
        if self.binlog_row_value_options.to_ascii_uppercase().contains("PARTIAL_JSON") {
            out.push("binlog_row_value_options is PARTIAL_JSON, which logs only what changed in a JSON value; set it to '' (SET PERSIST binlog_row_value_options = '')".to_string());
        }
        out
    }

    /// What is worth knowing but does not stop a task.
    pub(crate) fn warnings(&self) -> Vec<String> {
        let mut out = Vec::new();
        if !self.binlog_row_metadata.eq_ignore_ascii_case("FULL") {
            out.push(format!(
                "binlog_row_metadata is {}, so the log does not name columns: a column added to a replicated table while the task is behind stops it until it is reset. SET PERSIST binlog_row_metadata = 'FULL' lets it carry on by itself",
                if self.binlog_row_metadata.is_empty() { "not set" } else { &self.binlog_row_metadata }
            ));
        }
        if self.expire_logs_seconds > 0 {
            let days = self.expire_logs_seconds as f64 / 86_400.0;
            out.push(format!(
                "the server keeps its binary logs for {days:.1} days: a task stopped for longer than that must be reset and copy every table again"
            ));
        }
        out
    }
}

/// A source table as information_schema describes it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TableInfo {
    pub name: TableName,
    /// BASE TABLE, VIEW, SYSTEM VIEW.
    pub kind: String,
    /// InnoDB, MyISAM...
    pub engine: String,
    pub columns: Vec<Column>,
    pub primary_key: Vec<String>,
    /// A unique key of NOT NULL columns, for a table with no primary key.
    pub unique_key: Vec<String>,
}

impl TableInfo {
    /// The columns a row is matched on: the primary key, or else a unique key
    /// of NOT NULL columns, which InnoDB itself uses in its place.
    pub fn key(&self) -> Vec<String> {
        if self.primary_key.is_empty() {
            self.unique_key.clone()
        } else {
            self.primary_key.clone()
        }
    }

    pub fn shape(&self) -> TableShape {
        TableShape {
            columns: self.columns.iter().map(|c| (c.name.clone(), c.column_type.clone())).collect(),
            key: self.key(),
        }
    }
}

/// What makes a table impossible to replicate, as a sentence. `needs_key` is
/// whether any target is a mirror, which matches rows by key.
pub(crate) fn table_problems(info: &TableInfo, needs_key: bool) -> Vec<String> {
    let name = &info.name;
    let mut out = Vec::new();
    if !info.kind.eq_ignore_ascii_case("BASE TABLE") {
        out.push(format!("{name} is not a table (a view, or another kind of relation), so it has no change log"));
        return out;
    }
    if needs_key && info.key().is_empty() {
        out.push(format!(
            "{name} has no primary key or unique key of NOT NULL columns, which a mirror target matches rows on. Add one, or use a history target"
        ));
    }
    for c in &info.columns {
        if c.name.starts_with("_duckle_") {
            out.push(format!("{name} has a column {}, a name replication uses for its own columns", c.name));
        }
    }
    out
}

/// `file:position`, as a task stores where it read to.
fn position(at: &str) -> Result<(String, u64), String> {
    at.rsplit_once(':')
        .and_then(|(f, p)| Some((f.to_string(), p.parse().ok()?)))
        .filter(|(f, _)| !f.is_empty())
        .ok_or_else(|| format!("'{at}' is not a binary log position (file:position)"))
}

/// The table a `TRUNCATE [TABLE] name` statement empties, in the database the
/// statement ran in when it does not name one.
fn truncated(sql: &str, current: &str) -> Option<TableName> {
    let s = sql.trim_start();
    let rest = s.get(..8).filter(|w| w.eq_ignore_ascii_case("TRUNCATE")).map(|_| &s[8..])?;
    if !rest.starts_with(|c: char| c.is_whitespace() || c == '`') {
        return None;
    }
    let mut rest = rest.trim_start();
    if rest.get(..5).is_some_and(|w| w.eq_ignore_ascii_case("TABLE")) && rest[5..].starts_with(|c: char| c.is_whitespace() || c == '`') {
        rest = rest[5..].trim_start();
    }
    let mut parts = Vec::new();
    let mut chars = rest.chars().peekable();
    loop {
        let mut part = String::new();
        if chars.next_if_eq(&'`').is_some() {
            while let Some(c) = chars.next() {
                if c == '`' {
                    if chars.next_if_eq(&'`').is_none() {
                        break;
                    }
                }
                part.push(c);
            }
        } else {
            while let Some(c) = chars.next_if(|c| c.is_alphanumeric() || *c == '_' || *c == '$') {
                part.push(c);
            }
        }
        if part.is_empty() {
            return None;
        }
        parts.push(part);
        if chars.next_if_eq(&'.').is_none() {
            break;
        }
    }
    match parts.as_slice() {
        [table] if !current.is_empty() => Some(TableName { schema: current.to_string(), table: table.clone() }),
        [schema, table] => Some(TableName { schema: schema.clone(), table: table.clone() }),
        _ => None,
    }
}

/// The column types a binary log describes a column MySQL declares this way
/// with. Empty: not checked.
fn logged_as(data_type: &str) -> &'static [ColumnType] {
    use ColumnType::*;
    match data_type {
        "tinyint" => &[MYSQL_TYPE_TINY],
        "smallint" => &[MYSQL_TYPE_SHORT],
        "mediumint" => &[MYSQL_TYPE_INT24],
        "int" | "integer" => &[MYSQL_TYPE_LONG],
        "bigint" => &[MYSQL_TYPE_LONGLONG],
        "float" => &[MYSQL_TYPE_FLOAT],
        "double" | "real" => &[MYSQL_TYPE_DOUBLE],
        "decimal" | "numeric" => &[MYSQL_TYPE_NEWDECIMAL, MYSQL_TYPE_DECIMAL],
        "date" => &[MYSQL_TYPE_DATE, MYSQL_TYPE_NEWDATE],
        "datetime" => &[MYSQL_TYPE_DATETIME, MYSQL_TYPE_DATETIME2],
        "timestamp" => &[MYSQL_TYPE_TIMESTAMP, MYSQL_TYPE_TIMESTAMP2],
        "time" => &[MYSQL_TYPE_TIME, MYSQL_TYPE_TIME2],
        "year" => &[MYSQL_TYPE_YEAR],
        "bit" => &[MYSQL_TYPE_BIT],
        "json" => &[MYSQL_TYPE_JSON],
        "varchar" | "varbinary" => &[MYSQL_TYPE_VARCHAR, MYSQL_TYPE_VAR_STRING],
        "char" | "binary" | "enum" | "set" => &[MYSQL_TYPE_STRING, MYSQL_TYPE_ENUM, MYSQL_TYPE_SET],
        "tinytext" | "text" | "mediumtext" | "longtext" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
            &[MYSQL_TYPE_BLOB, MYSQL_TYPE_TINY_BLOB, MYSQL_TYPE_MEDIUM_BLOB, MYSQL_TYPE_LONG_BLOB]
        }
        _ => &[],
    }
}

/// The columns a rows event carries, each with what reads its values: by the
/// names the log gives (binlog_row_metadata = FULL), or else by position, but
/// only while the table has as many columns, of the same kinds, as when the
/// change was logged. Anything else could put a value in the wrong column.
fn logged_columns(tme: &TableMapEvent<'_>, name: &TableName, now: Option<&Vec<Column>>) -> Result<Vec<Column>, String> {
    let now = now.ok_or_else(|| format!("{name} is no longer at the source (or not visible to this user)"))?;
    let count = tme.columns_count() as usize;
    let mut names: Vec<String> = Vec::new();
    for field in tme.iter_optional_meta() {
        if let Ok(OptionalMetadataField::ColumnName(n)) = field {
            names = n.iter_names().filter_map(|c| c.ok().map(|c| c.name().into_owned())).collect();
        }
    }
    if names.len() == count {
        return Ok(names
            .into_iter()
            .map(|n| now.iter().find(|c| c.name == n).cloned().unwrap_or_else(|| column(&n, "varchar")))
            .collect());
    }
    let agree = count == now.len()
        && now.iter().enumerate().all(|(i, c)| {
            let expect = logged_as(&c.data_type);
            expect.is_empty() || tme.get_column_type(i).ok().flatten().is_none_or(|t| expect.contains(&t))
        });
    if agree {
        return Ok(now.clone());
    }
    Err(format!(
        "{name} changed shape after these changes were logged ({count} columns then, {} now), and this server's log does not name columns (binlog_row_metadata = MINIMAL), so they cannot be matched to the table safely. Set binlog_row_metadata to FULL (SET PERSIST binlog_row_metadata = 'FULL') and reset the task to start again from a fresh copy",
        now.len()
    ))
}

/// A change read from the log, held until its transaction ends.
pub(super) enum Change {
    Row { table: TableName, op: Op, columns: Arc<Vec<String>>, before: Option<Vec<JsonValue>>, after: Option<Vec<JsonValue>> },
    Truncate(TableName),
}

impl Change {
    fn table(&self) -> &TableName {
        match self {
            Change::Row { table, .. } | Change::Truncate(table) => table,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Op {
    Insert,
    Update,
    Delete,
}

/// Where and when a transaction committed.
pub(super) struct Commit<'a> {
    pub lsn: &'a str,
    pub xid: u64,
    pub micros: i64,
}

/// Store one transaction's changes in `out`, in order, the way the
/// PostgreSQL reader stores its own: an update that moved a row to a new key
/// becomes a delete of the old key followed by the new row, as an upsert of
/// the new row alone would leave the old one behind. Returns how many it
/// stored.
pub(super) fn commit(
    out: &mut Decoded,
    seq: &mut u64,
    batch: u64,
    held: Vec<Change>,
    at: &Commit<'_>,
    shapes: &BTreeMap<TableName, TableShape>,
) -> u64 {
    let mut stored = 0;
    for change in held {
        let table = change.table().clone();
        let mut rows: Vec<String> = Vec::new();
        let mut counts = Counts::default();
        let mut push = |op: &str, columns: &[String], values: &[JsonValue]| {
            *seq += 1;
            let mut row = Map::new();
            row.insert("_duckle_batch".into(), JsonValue::from(batch.to_string()));
            row.insert("_duckle_seq".into(), JsonValue::from(seq.to_string()));
            row.insert("_duckle_op".into(), JsonValue::from(op));
            row.insert("_duckle_lsn".into(), JsonValue::from(at.lsn));
            row.insert("_duckle_xid".into(), JsonValue::from(at.xid.to_string()));
            row.insert("_duckle_commit_ts".into(), JsonValue::from(crate::connectors::pg_epoch_micros_to_text(at.micros)));
            for (c, v) in columns.iter().zip(values) {
                row.insert(c.clone(), v.clone());
            }
            rows.push(JsonValue::Object(row).to_string());
        };
        let known: Vec<String>;
        let columns: &[String];
        match &change {
            Change::Truncate(_) => {
                counts.truncates += 1;
                push("truncate", &[], &[]);
                // No row image to name them: the table's columns as the task
                // knows them, so a batch holding nothing else is still read
                // with every column.
                known = shapes.get(&table).map(|s| s.columns.iter().map(|(c, _)| c.clone()).collect()).unwrap_or_default();
                columns = &known;
            }
            Change::Row { op, columns: cols, before, after, .. } => {
                columns = cols;
                let empty = Vec::new();
                let (before, after) = (before.as_ref().unwrap_or(&empty), after.as_ref().unwrap_or(&empty));
                match op {
                    Op::Insert => {
                        counts.inserts += 1;
                        push("insert", cols, after);
                    }
                    Op::Delete => {
                        counts.deletes += 1;
                        push("delete", cols, before);
                    }
                    Op::Update => {
                        counts.updates += 1;
                        let key = shapes.get(&table).map(|s| s.key.as_slice()).unwrap_or_default();
                        let moved = !key.is_empty()
                            && key.iter().any(|k| {
                                cols.iter().position(|c| c == k).is_some_and(|i| before.get(i) != after.get(i))
                            });
                        if moved && !before.is_empty() {
                            push("delete", cols, before);
                        }
                        push("update", cols, after);
                    }
                }
            }
        }
        stored += rows.len() as u64;
        let entry = out.tables.entry(table).or_default();
        for c in columns {
            if !entry.columns.contains(c) {
                entry.columns.push(c.clone());
            }
        }
        entry.rows.extend(rows);
        entry.counts.inserts += counts.inserts;
        entry.counts.updates += counts.updates;
        entry.counts.deletes += counts.deletes;
        entry.counts.truncates += counts.truncates;
    }
    stored
}

/// A row image as the text each column's cast reads. TIME and JSON are
/// written as MySQL writes them, which is how a first copy reads them.
fn image(columns: &[Column], row: &BinlogRow) -> Result<Vec<JsonValue>, String> {
    columns
        .iter()
        .enumerate()
        .map(|(i, c)| match row.as_ref(i) {
            Some(BinlogValue::Value(Value::Time(neg, days, h, m, s, us))) => {
                Ok(JsonValue::String(time_text(*neg, *days, *h, *m, *s, *us)))
            }
            Some(BinlogValue::Jsonb(j)) => {
                let v = JsonValue::try_from(j.clone()).map_err(|e| format!("{}: {e}", c.name))?;
                Ok(JsonValue::String(json_text(&v)))
            }
            v => cell_text(c, v),
        })
        .collect()
}

/// A TIME as MySQL writes it: hours of at least two digits, and a fraction
/// only as long as it needs to be.
fn time_text(neg: bool, days: u32, h: u8, m: u8, s: u8, us: u32) -> String {
    let hours = u64::from(days) * 24 + u64::from(h);
    let mut out = format!("{}{hours:02}:{m:02}:{s:02}", if neg { "-" } else { "" });
    if us > 0 {
        out.push_str(format!(".{us:06}").trim_end_matches('0'));
    }
    out
}

/// JSON as MySQL writes it: `{"a": [1, 2]}`, with a space after each colon
/// and comma, in the order the value holds its keys.
fn json_text(v: &JsonValue) -> String {
    struct Spaced;
    impl serde_json::ser::Formatter for Spaced {
        fn begin_array_value<W: ?Sized + std::io::Write>(&mut self, w: &mut W, first: bool) -> std::io::Result<()> {
            if first { Ok(()) } else { w.write_all(b", ") }
        }
        fn begin_object_key<W: ?Sized + std::io::Write>(&mut self, w: &mut W, first: bool) -> std::io::Result<()> {
            if first { Ok(()) } else { w.write_all(b", ") }
        }
        fn begin_object_value<W: ?Sized + std::io::Write>(&mut self, w: &mut W) -> std::io::Result<()> {
            w.write_all(b": ")
        }
    }
    use serde::Serialize as _;
    let mut out = serde_json::Serializer::with_formatter(Vec::new(), Spaced);
    v.serialize(&mut out).expect("a JSON value serializes");
    String::from_utf8(out.into_inner()).expect("JSON is UTF-8")
}

/// Run `work` on a thread and runtime of its own, so it can be called from
/// anywhere: a plain thread, a blocking task, or inside another runtime.
pub(super) fn on_own_runtime<T: Send>(work: impl std::future::Future<Output = Result<T, String>> + Send) -> Result<T, String> {
    std::thread::scope(|s| {
        s.spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| format!("tokio runtime: {e}"))?
                .block_on(work)
        })
        .join()
        .map_err(|_| "the change reader stopped unexpectedly".to_string())?
    })
}

/// The binary logs the server has: (name, size in bytes).
async fn binary_logs(conn: &mut Conn) -> Result<Vec<(String, u64)>, String> {
    // Log_name, File_size, and on MySQL 8 Encrypted after them.
    let rows: Vec<mysql_async::Row> = conn.query("SHOW BINARY LOGS").await.map_err(|e| e.to_string())?;
    Ok(rows.iter().filter_map(|r| Some((r.get::<String, _>(0)?, r.get::<u64, _>(1).unwrap_or(0)))).collect())
}

/// Bytes of log from `at` to the end; None when `at`'s file is gone.
fn behind(logs: &[(String, u64)], at: &(String, u64)) -> Option<u64> {
    let i = logs.iter().position(|(n, _)| *n == at.0)?;
    Some(logs[i..].iter().map(|(_, size)| size).sum::<u64>().saturating_sub(at.1))
}

fn purged(at: &(String, u64)) -> String {
    format!(
        "the binary log {}, where this task last read ({}:{}), was purged before it was read, and the changes in it with it. Reset the task to start again from a fresh copy of every table, and keep the logs longer (binlog_expire_logs_seconds) than the task may be stopped for",
        at.0, at.0, at.1
    )
}

/// The source database, reached over MySQL's own protocol.
pub(crate) struct Source {
    login: Login,
    server_id: u32,
}

impl Source {
    /// `task` names the replica id the reader registers as: made from the task
    /// name, so it stays the same pass after pass and differs between tasks.
    pub(crate) fn new(props: &Map<String, JsonValue>, task: &str) -> Result<Source, String> {
        Ok(Source { login: Login::from_props(props)?, server_id: default_server_id(Some("replication"), task) })
    }

    async fn connect(&self) -> Result<Conn, String> {
        let l = &self.login;
        connect(&l.host, l.port, &l.user, &l.password, &l.ssl_mode).await
    }

    pub(crate) fn server(&self) -> Result<ServerInfo, String> {
        on_own_runtime(async {
            let mut conn = self.connect().await?;
            let rows: Vec<(String, String)> = conn
                .query(
                    "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('version', 'log_bin', 'binlog_format', 'binlog_row_image', \
                     'binlog_row_metadata', 'binlog_row_value_options', 'binlog_expire_logs_seconds', 'expire_logs_days', \
                     'time_zone', 'system_time_zone')",
                )
                .await
                .map_err(|e| e.to_string())?;
            let _ = conn.disconnect().await;
            let var = |k: &str| rows.iter().find(|(n, _)| n.eq_ignore_ascii_case(k)).map(|(_, v)| v.clone()).unwrap_or_default();
            let seconds = var("binlog_expire_logs_seconds").parse::<u64>().ok().filter(|s| *s > 0);
            let days = var("expire_logs_days").parse::<u64>().unwrap_or(0);
            Ok(ServerInfo {
                version: var("version"),
                log_bin: matches!(var("log_bin").to_ascii_uppercase().as_str(), "ON" | "1"),
                binlog_format: var("binlog_format"),
                binlog_row_image: var("binlog_row_image"),
                binlog_row_metadata: var("binlog_row_metadata"),
                binlog_row_value_options: var("binlog_row_value_options"),
                expire_logs_seconds: seconds.unwrap_or(days * 86_400),
                time_zone: duckdb_zone(&var("time_zone"), &var("system_time_zone")),
            })
        })
    }

    /// Describe the task's tables. A table missing from the result does not
    /// exist, or this user cannot see it.
    pub(crate) fn tables(&self, names: &[TableName]) -> Result<Vec<TableInfo>, String> {
        on_own_runtime(async {
            let mut conn = self.connect().await?;
            let out = describe(&mut conn, names).await;
            let _ = conn.disconnect().await;
            out
        })
    }

    /// The end of the log as it stands, as `file:position`.
    pub(crate) fn log_end(&self) -> Result<String, String> {
        on_own_runtime(async {
            let mut conn = self.connect().await?;
            let (file, pos) = log_end(&mut conn).await?;
            let _ = conn.disconnect().await;
            Ok(format!("{file}:{pos}"))
        })
    }

    /// How far `at` is behind the end of the log; an error when the log no
    /// longer holds it.
    pub(crate) fn lag(&self, at: &str) -> Result<u64, String> {
        let at = position(at)?;
        on_own_runtime(async {
            let mut conn = self.connect().await?;
            let logs = binary_logs(&mut conn).await;
            let _ = conn.disconnect().await;
            behind(&logs?, &at).ok_or_else(|| purged(&at))
        })
    }

    /// Rows in a table now, for `compare`.
    pub(crate) fn count(&self, table: &TableName) -> Result<u64, String> {
        let q = |s: &str| format!("`{}`", s.replace('`', "``"));
        let sql = format!("SELECT COUNT(*) FROM {}.{}", q(&table.schema), q(&table.table));
        on_own_runtime(async {
            let mut conn = self.connect().await?;
            let n: Option<u64> = conn.query_first(sql).await.map_err(|e| e.to_string())?;
            let _ = conn.disconnect().await;
            n.ok_or_else(|| "no count came back".to_string())
        })
    }

    /// Read whole transactions from `from` to the end of the log, stopping
    /// after the one that takes the batch to `max` changes. Returns the
    /// changes to the task's tables and how many bytes of log remain after
    /// them. A read that finds nothing new returns no end position.
    pub(crate) fn read(
        &self,
        batch: u64,
        from: &str,
        max: u64,
        shapes: &BTreeMap<TableName, TableShape>,
    ) -> Result<(Decoded, u64), String> {
        let start = position(from)?;
        on_own_runtime(async {
            use futures_util::StreamExt;
            let mut conn = self.connect().await?;
            let end = log_end(&mut conn).await?;
            if end == start {
                let _ = conn.disconnect().await;
                return Ok((Decoded::default(), 0));
            }
            let logs = binary_logs(&mut conn).await?;
            if behind(&logs, &start).is_none() {
                return Err(purged(&start));
            }
            let names: Vec<TableName> = shapes.keys().cloned().collect();
            let infos = describe(&mut conn, &names).await?;
            let now: BTreeMap<TableName, Vec<Column>> = infos.iter().map(|i| (i.name.clone(), i.columns.clone())).collect();
            // A rolled-back transaction is in the log only for what its
            // non-transactional tables kept; what InnoDB rolled back is not.
            let kept_on_rollback: BTreeSet<TableName> =
                infos.iter().filter(|i| !i.engine.eq_ignore_ascii_case("InnoDB")).map(|i| i.name.clone()).collect();
            let request = BinlogStreamRequest::new(self.server_id)
                .with_filename(start.0.as_bytes())
                .with_pos(start.1)
                .with_non_blocking();
            let mut stream = conn.get_binlog_stream(request).await.map_err(|e| format!("reading the binary log: {e}"))?;
            let mut out = Decoded::default();
            let (mut seq, mut stored) = (0_u64, 0_u64);
            let (mut file, mut committed) = (start.0.clone(), start.clone());
            let (mut in_tx, mut xid, mut elsewhere) = (false, 0_u64, 0_u64);
            let mut held: Vec<Change> = Vec::new();
            const BINLOG_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
            while let Some(event) = tokio::time::timeout(BINLOG_READ_TIMEOUT, stream.next())
                .await
                .map_err(|_| "reading the binary log timed out after 60s".to_string())?
            {
                let event = event.map_err(|e| format!("reading the binary log: {e}"))?;
                let header = event.header();
                let pos = u64::from(header.log_pos());
                let mut ends = false;
                match event.read_data().map_err(|e| e.to_string())? {
                    Some(EventData::RotateEvent(r)) => {
                        // A dump opens with a rotate naming the file it starts in;
                        // only a rotate to the next file moves the position.
                        let name = r.name().into_owned();
                        if name != file && !in_tx {
                            committed = (name.clone(), r.position());
                            out.end_lsn = Some(format!("{}:{}", committed.0, committed.1));
                        }
                        file = name;
                        continue;
                    }
                    Some(EventData::RowsEvent(rows)) => {
                        in_tx = true;
                        let Some(tme) = stream.get_tme(rows.table_id()) else {
                            return Err(format!(
                                "reading the binary log: missing TableMapEvent for table_id {}",
                                rows.table_id()
                            ));
                        };
                        let name = TableName {
                            schema: tme.database_name().into_owned(),
                            table: tme.table_name().into_owned(),
                        };
                        if !shapes.contains_key(&name) {
                            elsewhere += 1;
                            continue;
                        }
                        let columns = logged_columns(tme, &name, now.get(&name))?;
                        let names = Arc::new(columns.iter().map(|c| c.name.clone()).collect::<Vec<_>>());
                        let op = match &rows {
                            RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => Op::Insert,
                            RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => Op::Delete,
                            _ => Op::Update,
                        };
                        // The decoder can panic on a value it misreads (see
                        // decode_panic): caught, the pass fails saying so.
                        let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let mut changes = Vec::new();
                            for row in rows.rows(tme) {
                                let (before, after) = row.map_err(|e| e.to_string())?;
                                let before = before.map(|r| image(&columns, &r)).transpose()?;
                                let after = after.map(|r| image(&columns, &r)).transpose()?;
                                changes.push(Change::Row { table: name.clone(), op, columns: names.clone(), before, after });
                            }
                            Ok::<_, String>(changes)
                        }))
                        .map_err(decode_panic)?;
                        held.extend(read.map_err(|e| format!("{name}: {e}"))?);
                    }
                    Some(EventData::QueryEvent(q)) => {
                        let sql = q.query();
                        match sql.trim().to_ascii_uppercase().as_str() {
                            "BEGIN" => in_tx = true,
                            "COMMIT" => (in_tx, ends) = (false, true),
                            "ROLLBACK" => {
                                held.retain(|c| kept_on_rollback.contains(c.table()));
                                (in_tx, ends) = (false, true);
                            }
                            _ if in_tx => {}
                            _ => {
                                // A statement of its own, committed by itself: DDL, or a TRUNCATE.
                                if let Some(t) = truncated(&sql, &q.schema()) {
                                    if shapes.contains_key(&t) {
                                        held.push(Change::Truncate(t));
                                    } else {
                                        elsewhere += 1;
                                    }
                                }
                                ends = true;
                            }
                        }
                    }
                    Some(EventData::XidEvent(x)) => {
                        xid = x.xid;
                        (in_tx, ends) = (false, true);
                    }
                    _ => {}
                }
                // The header events a dump begins with carry no position, or one
                // from before where it starts: the position only ever moves on.
                if ends && pos > 0 && (file != committed.0 || pos > committed.1) {
                    let lsn = format!("{file}:{pos}");
                    let micros = (i64::from(header.timestamp()) - PG_EPOCH_SECS) * 1_000_000;
                    if !held.is_empty() {
                        out.first_commit_micros.get_or_insert(micros);
                        out.last_commit_micros = Some(micros);
                    }
                    let at = Commit { lsn: &lsn, xid, micros };
                    stored += commit(&mut out, &mut seq, batch, std::mem::take(&mut held), &at, shapes);
                    out.elsewhere += std::mem::take(&mut elsewhere);
                    xid = 0;
                    committed = (file.clone(), pos);
                    out.end_lsn = Some(lsn);
                    if stored >= max {
                        break;
                    }
                }
            }
            drop(stream);
            let left = behind(&logs, &committed).map(|b| {
                let last = logs.last().map(|l| l.1).unwrap_or(0);
                // The sizes were read before the dump; the end has moved since.
                b.saturating_sub(last.saturating_sub(end.1))
            });
            Ok((out, left.unwrap_or(0)))
        })
    }
}

/// Columns, keys, kind and engine of the named tables, in one pass over
/// information_schema.
async fn describe(conn: &mut Conn, names: &[TableName]) -> Result<Vec<TableInfo>, String> {
    let schemas: BTreeSet<&str> = names.iter().map(|n| n.schema.as_str()).collect();
    if schemas.is_empty() {
        return Ok(Vec::new());
    }
    let marks = vec!["?"; schemas.len()].join(", ");
    let params: Vec<mysql_async::Value> = schemas.iter().map(|s| mysql_async::Value::from(*s)).collect();
    let wanted = |s: &str, t: &str| names.iter().any(|n| n.schema == s && n.table == t);

    let tables: Vec<(String, String, String, Option<String>)> = conn
        .exec(
            format!("SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA IN ({marks})"),
            params.clone(),
        )
        .await
        .map_err(|e| e.to_string())?;
    let columns: Vec<(String, String, String, String, String)> = conn
        .exec(
            format!(
                "SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS \
                 WHERE TABLE_SCHEMA IN ({marks}) ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
            ),
            params.clone(),
        )
        .await
        .map_err(|e| e.to_string())?;
    let keys: Vec<(String, String, String, i64, Option<String>, String)> = conn
        .exec(
            format!(
                "SELECT TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, NON_UNIQUE, COLUMN_NAME, NULLABLE FROM information_schema.STATISTICS \
                 WHERE TABLE_SCHEMA IN ({marks}) ORDER BY TABLE_SCHEMA, TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX"
            ),
            params,
        )
        .await
        .map_err(|e| e.to_string())?;

    let mut out = Vec::new();
    for (schema, table, kind, engine) in tables {
        if !wanted(&schema, &table) {
            continue;
        }
        let cols: Vec<Column> = columns
            .iter()
            .filter(|c| c.0 == schema && c.1 == table)
            .map(|c| Column { name: c.2.clone(), data_type: c.3.to_ascii_lowercase(), column_type: c.4.to_ascii_lowercase() })
            .collect();
        // Index name -> its columns, and whether it can stand for a primary key.
        let mut indexes: BTreeMap<&str, (Vec<String>, bool)> = BTreeMap::new();
        for k in keys.iter().filter(|k| k.0 == schema && k.1 == table && k.3 == 0) {
            let entry = indexes.entry(k.2.as_str()).or_insert((Vec::new(), true));
            match &k.4 {
                // A functional key part has no column to match a row on.
                Some(c) if k.5.is_empty() => entry.0.push(c.clone()),
                _ => entry.1 = false,
            }
        }
        let primary_key = indexes.get("PRIMARY").map(|i| i.0.clone()).unwrap_or_default();
        let unique_key = indexes
            .iter()
            .find(|(n, (cols, usable))| **n != "PRIMARY" && *usable && !cols.is_empty())
            .map(|(_, (cols, _))| cols.clone())
            .unwrap_or_default();
        out.push(TableInfo {
            name: TableName { schema, table },
            kind,
            engine: engine.unwrap_or_default(),
            columns: cols,
            primary_key,
            unique_key,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_string_is_read_as_duckle_writes_it() {
        let p = conn_pairs("host=db.internal port=3307 user=app password='p a\\'ss\\\\w' database=shop");
        assert_eq!(p.get("host").map(String::as_str), Some("db.internal"));
        assert_eq!(p.get("port").map(String::as_str), Some("3307"));
        assert_eq!(p.get("password").map(String::as_str), Some("p a'ss\\w"));
    }

    #[test]
    fn the_connection_string_wins_where_it_says_something() {
        let props = serde_json::json!({
            "host": "fields-host", "port": 3306, "username": "fielduser", "password": "x", "database": "d",
            "connString": "host=string-host port=4000"
        });
        let l = Login::from_props(props.as_object().unwrap()).unwrap();
        assert_eq!((l.host.as_str(), l.port, l.user.as_str()), ("string-host", 4000, "fielduser"));
    }

    #[test]
    fn a_truncate_names_its_table_however_it_was_written() {
        let t = |sql: &str| truncated(sql, "shop").map(|t| t.to_string());
        assert_eq!(t("TRUNCATE orders").as_deref(), Some("shop.orders"));
        assert_eq!(t("truncate table `sales`.`order lines`").as_deref(), Some("sales.order lines"));
        assert_eq!(t("TRUNCATE TABLE `a``b`").as_deref(), Some("shop.a`b"));
        assert_eq!(t("TRUNCATE  TABLE\n  stock.items").as_deref(), Some("stock.items"));
        assert_eq!(t("TRUNCATE tablex").as_deref(), Some("shop.tablex"));
        assert_eq!(t("TRUNCATEX orders"), None);
        assert_eq!(t("DELETE FROM orders"), None);
        assert_eq!(truncated("TRUNCATE orders", ""), None, "no database to put a bare name in");
    }

    #[test]
    fn a_declared_type_reads_as_its_kind() {
        assert_eq!(column("c", "int unsigned").data_type, "int");
        assert_eq!(column("c", "decimal(10,2)").data_type, "decimal");
        assert_eq!(column("c", "enum('a','b')").data_type, "enum");
        assert_eq!(column("c", "DATETIME(6)").column_type, "datetime(6)");
        assert_eq!(pg_type("int unsigned"), "bigint");
        assert_eq!(pg_type("decimal(10, 2)"), "numeric(10,2)");
        assert_eq!(pg_type("tinyint"), "smallint");
        assert_eq!(pg_type("bigint unsigned"), "numeric(20,0)");
        assert_eq!(pg_type("varchar(40)"), "text");
    }

    #[test]
    fn a_change_is_typed_as_the_first_copy_reads_the_column() {
        assert_eq!(typed("x", "tinyint(1)", "UTC"), "(CAST(x AS SMALLINT) <> 0)");
        assert_eq!(typed("x", "tinyint", "UTC"), "CAST(x AS TINYINT)");
        assert_eq!(typed("x", "bit(1)", "UTC"), "(CAST(x AS UBIGINT) <> 0)");
        assert_eq!(typed("x", "bit(12)", "UTC"), "from_hex(lpad(to_hex(CAST(x AS UBIGINT)), 4, '0'))");
        assert_eq!(typed("x", "decimal(50,5)", "UTC"), "CAST(x AS DOUBLE)");
        assert_eq!(typed("x", "decimal(10,2)", "UTC"), "CAST(x AS DECIMAL(10,2))");
        assert_eq!(typed("x", "timestamp(3)", "GMT+05:30"), "(TRY_CAST(x AS TIMESTAMPTZ) AT TIME ZONE 'GMT+05:30')");
        assert_eq!(typed("x", "year", "UTC"), "CAST(x AS INTEGER)");
        assert_eq!(typed("x", "time(3)", "UTC"), "x");
        assert_eq!(typed("x", "json", "UTC"), "x");
        assert_eq!(pg_type("tinyint(1)"), "boolean");
        assert_eq!(pg_type("timestamp"), "timestamp");
        assert_eq!(pg_type("decimal(50,5)"), "double precision");
        assert_eq!(pg_type("bit(8)"), "bytea");
        assert_eq!(pg_type("json"), "text");
    }

    #[test]
    fn the_server_zone_is_named_as_duckdb_takes_it() {
        assert_eq!(duckdb_zone("SYSTEM", "UTC"), "UTC");
        assert_eq!(duckdb_zone("+00:00", "CET"), "UTC");
        assert_eq!(duckdb_zone("+05:30", "UTC"), "GMT+05:30");
        assert_eq!(duckdb_zone("-07:00", "UTC"), "GMT-07:00");
        assert_eq!(duckdb_zone("Europe/Berlin", "UTC"), "Europe/Berlin");
        assert_eq!(duckdb_zone("SYSTEM", "IST"), "IST");
    }

    #[test]
    fn time_and_json_are_written_as_mysql_writes_them() {
        assert_eq!(time_text(true, 34, 22, 59, 59, 0), "-838:59:59");
        assert_eq!(time_text(false, 0, 1, 2, 3, 250_000), "01:02:03.25");
        assert_eq!(time_text(false, 0, 0, 0, 0, 1), "00:00:00.000001");
        let j: JsonValue =
            serde_json::from_str(r#"{"a":[1,2.5,"x"],"c":null,"bb":1,"dd":{"e":true},"f":{},"g":[],"h":"q\"t"}"#).unwrap();
        assert_eq!(json_text(&j), r#"{"a": [1, 2.5, "x"], "c": null, "bb": 1, "dd": {"e": true}, "f": {}, "g": [], "h": "q\"t"}"#);
    }

    #[test]
    fn a_position_is_a_file_and_an_offset() {
        assert_eq!(position("binlog.000003:1234").unwrap(), ("binlog.000003".to_string(), 1234));
        assert!(position("1234").is_err());
        assert!(position("binlog.000003:").is_err());
        let logs = vec![("b.1".to_string(), 1000), ("b.2".to_string(), 500)];
        assert_eq!(behind(&logs, &("b.1".to_string(), 400)), Some(1100));
        assert_eq!(behind(&logs, &("b.2".to_string(), 500)), Some(0));
        assert_eq!(behind(&logs, &("b.0".to_string(), 4)), None, "a purged file");
    }

    fn shapes(key: &[&str]) -> BTreeMap<TableName, TableShape> {
        let t = TableName { schema: "shop".into(), table: "orders".into() };
        BTreeMap::from([(t, TableShape { columns: vec![], key: key.iter().map(|k| k.to_string()).collect() })])
    }

    fn row(op: Op, before: Option<(i64, &str)>, after: Option<(i64, &str)>) -> Change {
        let v = |r: (i64, &str)| vec![JsonValue::from(r.0.to_string()), JsonValue::from(r.1)];
        Change::Row {
            table: TableName { schema: "shop".into(), table: "orders".into() },
            op,
            columns: Arc::new(vec!["id".into(), "note".into()]),
            before: before.map(v),
            after: after.map(v),
        }
    }

    #[test]
    fn a_key_move_is_stored_as_a_delete_then_the_new_row() {
        let mut out = Decoded::default();
        let mut seq = 0;
        let held = vec![
            row(Op::Insert, None, Some((1, "a"))),
            row(Op::Update, Some((1, "a")), Some((1, "b"))),
            row(Op::Update, Some((1, "b")), Some((2, "b"))),
            row(Op::Delete, Some((2, "b")), None),
        ];
        let at = Commit { lsn: "binlog.000001:500", xid: 9, micros: 0 };
        let n = commit(&mut out, &mut seq, 3, held, &at, &shapes(&["id"]));
        let t = &out.tables[&TableName { schema: "shop".into(), table: "orders".into() }];
        let ops: Vec<(String, String)> = t
            .rows
            .iter()
            .map(|r| serde_json::from_str::<JsonValue>(r).unwrap())
            .map(|r| (r["_duckle_op"].as_str().unwrap().to_string(), r["id"].as_str().unwrap().to_string()))
            .collect();
        assert_eq!(
            ops,
            [("insert", "1"), ("update", "1"), ("delete", "1"), ("update", "2"), ("delete", "2")]
                .map(|(a, b)| (a.to_string(), b.to_string()))
        );
        assert_eq!(n, 5);
        assert_eq!((t.counts.inserts, t.counts.updates, t.counts.deletes), (1, 2, 1));
        let first: JsonValue = serde_json::from_str(&t.rows[0]).unwrap();
        assert_eq!(first["_duckle_lsn"], "binlog.000001:500");
        assert_eq!(first["_duckle_xid"], "9");
        assert_eq!(first["_duckle_batch"], "3");
        assert_eq!(t.columns, vec!["id".to_string(), "note".to_string()]);
    }

    #[test]
    fn without_a_key_an_update_is_never_taken_for_a_move() {
        let mut out = Decoded::default();
        let mut seq = 0;
        let at = Commit { lsn: "b.1:9", xid: 0, micros: 0 };
        commit(&mut out, &mut seq, 1, vec![row(Op::Update, Some((1, "a")), Some((2, "a")))], &at, &shapes(&[]));
        let t = out.tables.values().next().unwrap();
        assert_eq!(t.rows.len(), 1, "a history target keeps it as one update");
    }

    /// A truncate has no row image to name the columns, so it is stored with
    /// the table's as the task knows them: a batch holding nothing else is
    /// still read with every column, as one from PostgreSQL is.
    #[test]
    fn a_truncate_alone_is_stored_with_the_tables_columns() {
        let mut out = Decoded::default();
        let mut seq = 0;
        let orders = TableName { schema: "shop".into(), table: "orders".into() };
        let shape = TableShape { columns: vec![("id".into(), "int".into()), ("note".into(), "text".into())], key: vec!["id".into()] };
        let at = Commit { lsn: "b.1:9", xid: 0, micros: 0 };
        commit(&mut out, &mut seq, 1, vec![Change::Truncate(orders.clone())], &at, &BTreeMap::from([(orders.clone(), shape)]));
        let t = &out.tables[&orders];
        assert_eq!((t.counts.truncates, t.rows.len()), (1, 1));
        assert_eq!(t.columns, vec!["id".to_string(), "note".to_string()]);
    }
}
