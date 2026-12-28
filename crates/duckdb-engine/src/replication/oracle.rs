//! Reading an Oracle database's changes for a replication task: its redo,
//! read with LogMiner in the database the task logs in to (a pluggable
//! database, or one that is not a container).
//!
//! Asked for a range of SCNs, LogMiner gives each committed transaction whole
//! and in commit order, with work rolled back left out - but only the part of
//! a transaction from where the range starts. So a task's place is two SCNs:
//! `committed`, up to which every transaction is stored, and `restart`, at or
//! before the first change of every transaction committed after that. A read
//! mines from `restart` and passes over what committed at or before
//! `committed`.
//!
//! A commit is given its SCN before its redo is written, and LogMiner reads
//! only what is written, without saying when it stopped short. So each read
//! first commits to a one-row table of the reader's own and waits for the
//! write: every commit up to the SCN the read stops at is then on disk.
//!
//! Oracle keeps archived redo until it is deleted. A task stopped for longer
//! than that finds the changes since gone, and is refused until reset.

use super::mysql::{commit, Change, Commit, Op, PG_EPOCH_SECS};
use super::pg::Decoded;
use super::state::TableShape;
use super::task::TableName;
use serde_json::{Map, Value as JsonValue};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The table, in the login user's own schema, a read commits to first.
pub(crate) const FLUSH_TABLE: &str = "DUCKLE_REPLICATION_FLUSH";

const DATE_FORMAT: &str = "YYYY-MM-DD HH24:MI:SS";
const STAMP_FORMAT: &str = "YYYY-MM-DD HH24:MI:SS.FF6";
const STAMP_TZ_FORMAT: &str = "YYYY-MM-DD HH24:MI:SS.FF6TZH:TZM";

/// The views a reader queries, each of which a DBA grants on its own.
const VIEWS: [&str; 5] = ["V_$DATABASE", "V_$TRANSACTION", "V_$LOG", "V_$ARCHIVED_LOG", "V_$LOGMNR_CONTENTS"];

/// How to reach the database: the fields a `src.oracle` node takes, read the
/// way the node reads them, so the first copy and capture reach the same place.
#[derive(Clone)]
pub(crate) struct Login {
    pub connect: String,
    pub user: String,
    pub password: String,
}

impl Login {
    pub(crate) fn from_props(props: &Map<String, JsonValue>) -> Result<Login, String> {
        let s = |k: &str| props.get(k).and_then(JsonValue::as_str).map(str::to_string);
        let connect = s("connect")
            .or_else(|| s("connectionString"))
            .filter(|c| !c.is_empty())
            .ok_or("src.oracle: connect required")?;
        let user = s("user").filter(|u| !u.is_empty()).ok_or("src.oracle: user required")?;
        Ok(Login { connect, user, password: s("password").unwrap_or_default() })
    }
}

/// `"name"`, as Oracle quotes a name exactly as written.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// An Oracle string literal.
fn lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// Where a task has read to. Every transaction committed at or before
/// `committed` is stored; every one committed after it made its first change
/// to a task's table at or after `restart`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct Position {
    pub committed: u64,
    pub restart: u64,
}

impl Position {
    pub(crate) fn parse(s: &str) -> Result<Position, String> {
        let bad = || format!("'{s}' is not an Oracle position (two SCNs, as committed:restart)");
        let (c, r) = s.trim().split_once(':').ok_or_else(bad)?;
        Ok(Position { committed: c.parse().map_err(|_| bad())?, restart: r.parse().map_err(|_| bad())? })
    }

    pub(crate) fn text(&self) -> String {
        format!("{}:{}", self.committed, self.restart)
    }
}

/// How a column's values are carried: what an Oracle type becomes.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Int,
    Decimal(u32, u32),
    /// A NUMBER too wide, or of no stated size: kept as its exact digits.
    Exact,
    Float,
    Double,
    Text,
    Date,
    Stamp,
    StampTz,
    StampLocal,
    Interval,
    Raw,
    /// CLOB, NCLOB, BLOB: LogMiner gives no value with the row, so not replicated.
    Lob,
    /// Anything else: not read.
    Other,
}

fn kind(declared: &str) -> Kind {
    let t = declared.trim().to_ascii_uppercase();
    if let Some(args) = t.strip_prefix("NUMBER(").and_then(|r| r.strip_suffix(')')) {
        let (p, s) = args.split_once(',').unwrap_or((args, "0"));
        let p: i64 = if p.trim() == "*" { 38 } else { p.trim().parse().unwrap_or(38) };
        let s: i64 = s.trim().parse().unwrap_or(0);
        // A negative scale rounds left of the point, so it holds integers of
        // p - s digits; a scale above the precision holds fractions under one.
        let (digits, scale) = if s < 0 {
            (p - s, 0)
        } else if s > p {
            (s, s)
        } else {
            (p, s)
        };
        return match (digits, scale) {
            (d, _) if d > 38 => Kind::Exact,
            (d, 0) if d <= 18 => Kind::Int,
            (d, s) => Kind::Decimal(d as u32, s as u32),
        };
    }
    match t.split(['(', ' ']).next().unwrap_or("") {
        "NUMBER" | "FLOAT" => Kind::Exact,
        "BINARY_FLOAT" => Kind::Float,
        "BINARY_DOUBLE" => Kind::Double,
        "VARCHAR2" | "NVARCHAR2" | "CHAR" | "NCHAR" => Kind::Text,
        "DATE" => Kind::Date,
        "TIMESTAMP" if t.ends_with("WITH LOCAL TIME ZONE") => Kind::StampLocal,
        "TIMESTAMP" if t.ends_with("WITH TIME ZONE") => Kind::StampTz,
        "TIMESTAMP" => Kind::Stamp,
        "INTERVAL" => Kind::Interval,
        "RAW" => Kind::Raw,
        "CLOB" | "NCLOB" | "BLOB" => Kind::Lob,
        _ => Kind::Other,
    }
}

/// The type as `ALL_TAB_COLS` describes it, written the way a column is declared.
fn declared(data_type: &str, precision: Option<&str>, scale: Option<&str>, chars: Option<&str>, bytes: Option<&str>) -> String {
    let t = data_type.trim();
    fn n(v: Option<&str>) -> Option<&str> {
        v.map(str::trim).filter(|v| !v.is_empty() && *v != "0")
    }
    match t {
        "NUMBER" => match (precision.map(str::trim).filter(|p| !p.is_empty()), scale.map(str::trim).filter(|s| !s.is_empty())) {
            (None, None) => "NUMBER".into(),
            (None, Some(s)) => format!("NUMBER(*,{s})"),
            (Some(p), s) => format!("NUMBER({p},{})", s.unwrap_or("0")),
        },
        "FLOAT" => n(precision).map(|p| format!("FLOAT({p})")).unwrap_or_else(|| t.into()),
        "VARCHAR2" | "NVARCHAR2" | "CHAR" | "NCHAR" => n(chars).map(|c| format!("{t}({c})")).unwrap_or_else(|| t.into()),
        "RAW" => n(bytes).map(|b| format!("RAW({b})")).unwrap_or_else(|| t.into()),
        _ => t.into(),
    }
}

/// The Oracle expression the first copy reads a column with: the text a
/// captured change carries for it, with the same formats, so `typed` reads
/// both the same way. Binary floats are read as they are; their text form
/// is the shortest that reads back to the same value.
pub(crate) fn copied(column: &str, declared: &str) -> String {
    let c = quoted(column);
    let expr = match kind(declared) {
        Kind::Int | Kind::Decimal(..) | Kind::Exact => format!("TO_CHAR({c}, 'TM', 'NLS_NUMERIC_CHARACTERS=''.,''')"),
        Kind::Date => format!("TO_CHAR({c}, '{DATE_FORMAT}')"),
        Kind::Stamp => format!("TO_CHAR({c}, '{STAMP_FORMAT}')"),
        Kind::StampTz => format!("TO_CHAR({c}, '{STAMP_TZ_FORMAT}')"),
        // Written in UTC, as the reader's session writes it.
        Kind::StampLocal => format!("TO_CHAR({c} AT TIME ZONE '+00:00', '{STAMP_FORMAT}')"),
        Kind::Interval => format!("TO_CHAR({c})"),
        Kind::Raw => format!("RAWTOHEX({c})"),
        Kind::Float | Kind::Double | Kind::Text | Kind::Lob | Kind::Other => c.clone(),
    };
    format!("{expr} AS {c}")
}

/// The DuckDB expression a stored change's text is typed with, the same one
/// the first copy is typed with: `q` is the quoted column.
pub(crate) fn typed(q: &str, declared: &str) -> String {
    match kind(declared) {
        Kind::Int => format!("CAST({q} AS BIGINT)"),
        Kind::Decimal(p, s) => format!("CAST({q} AS DECIMAL({p},{s}))"),
        // Oracle writes a fraction under one without its leading zero.
        Kind::Exact => format!("CASE WHEN {q} LIKE '.%' THEN '0' || {q} WHEN {q} LIKE '-.%' THEN '-0' || substr({q}, 2) ELSE {q} END"),
        Kind::Float => format!("CAST({q} AS FLOAT)"),
        Kind::Double => format!("CAST({q} AS DOUBLE)"),
        Kind::Date | Kind::Stamp => format!("CAST({q} AS TIMESTAMP)"),
        Kind::StampTz => format!("CAST({q} AS TIMESTAMPTZ)"),
        Kind::StampLocal => format!("CAST({q} || '+00:00' AS TIMESTAMPTZ)"),
        Kind::Raw => format!("from_hex({q})"),
        Kind::Text | Kind::Interval | Kind::Lob | Kind::Other => format!("CAST({q} AS VARCHAR)"),
    }
}

/// The type a column Oracle declares this way is added with on a PostgreSQL
/// target: what a first copy of it would have made there.
pub(crate) fn pg_type(declared: &str) -> String {
    match kind(declared) {
        Kind::Int => "bigint".into(),
        Kind::Decimal(p, s) => format!("numeric({p},{s})"),
        Kind::Float => "real".into(),
        Kind::Double => "double precision".into(),
        Kind::Date | Kind::Stamp => "timestamp".into(),
        Kind::StampTz | Kind::StampLocal => "timestamptz".into(),
        Kind::Raw => "bytea".into(),
        _ => "varchar".into(),
    }
}

/// What the database is and whether its redo can be read, for `validate` and
/// for refusing early.
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    pub version: String,
    /// The database logged in to: a pluggable database's name, or the database's.
    pub container: String,
    pub user: String,
    /// ARCHIVELOG or NOARCHIVELOG; empty when this user may not see.
    pub log_mode: String,
    /// Minimal supplemental logging: YES, IMPLICIT or NO.
    pub supplemental_min: String,
    /// Whether every column of a changed row is logged for every table.
    pub supplemental_all: bool,
    pub force_logging: bool,
    /// Whether this user can keep the one-row table a read commits to first.
    pub can_flush: bool,
    /// The views this user may not read.
    pub unreadable: Vec<String>,
    /// Why this user cannot read the redo with LogMiner, when it cannot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mining_error: Option<String>,
    /// Minutes the server's clock is ahead of UTC, which commit times are kept in.
    #[serde(skip)]
    pub utc_offset_minutes: i32,
}

impl ServerInfo {
    /// What stops changes from being read at all.
    pub(crate) fn problems(&self) -> Vec<String> {
        let u = &self.user;
        let mut out = Vec::new();
        if !self.log_mode.is_empty() && !self.log_mode.eq_ignore_ascii_case("ARCHIVELOG") {
            out.push(format!(
                "the database is in {} mode, so Oracle writes over its redo as each log fills and a task that falls behind loses changes; as SYSDBA: SHUTDOWN IMMEDIATE; STARTUP MOUNT; ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;",
                self.log_mode
            ));
        }
        if self.supplemental_min.eq_ignore_ascii_case("NO") {
            out.push(
                "minimal supplemental logging is off, and LogMiner needs it to put a change together; as SYSDBA in the root container: ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;"
                    .to_string(),
            );
        }
        if !self.unreadable.is_empty() {
            let grants: Vec<String> = self.unreadable.iter().map(|v| format!("GRANT SELECT ON SYS.{v} TO {u};")).collect();
            out.push(format!("{u} may not read {}; as SYSDBA: {}", self.unreadable.join(", ").replace("V_$", "V$"), grants.join(" ")));
        }
        if let Some(e) = &self.mining_error {
            out.push(format!(
                "{u} cannot read the redo with LogMiner ({e}); as SYSDBA: GRANT LOGMINING TO {u}; GRANT EXECUTE ON SYS.DBMS_LOGMNR TO {u};"
            ));
        }
        if !self.can_flush {
            out.push(format!(
                "{u} may not keep a table: before each read, replication commits to a one-row table, {FLUSH_TABLE}, in its schema, so every change committed before the read is written to the redo it reads. GRANT CREATE TABLE TO {u}; and give it a quota on its default tablespace (ALTER USER {u} QUOTA 1M ON <tablespace>;)"
            ));
        }
        out
    }

    /// What is worth knowing but does not stop a task.
    pub(crate) fn warnings(&self) -> Vec<String> {
        vec![
            "Oracle keeps archived redo until it is deleted (by RMAN or a retention policy): a task stopped for longer than archived logs are kept must be reset and copy every table again"
                .to_string(),
        ]
    }
}

/// A source table as the catalog describes it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TableInfo {
    pub name: TableName,
    /// A temporary table's rows are never written to the redo.
    pub temporary: bool,
    /// Whether a direct-path load into it is written to the redo.
    pub logging: bool,
    /// Every stored, visible column and the type Oracle declares it with, in table order.
    pub columns: Vec<(String, String)>,
    pub primary_key: Vec<String>,
    /// An enabled unique constraint on NOT NULL columns, for a table with no primary key.
    pub unique_key: Vec<String>,
    /// Whether every column of a changed row is written to the redo.
    pub all_logged: bool,
}

impl TableInfo {
    /// The columns a row is matched on.
    pub fn key(&self) -> Vec<String> {
        if self.primary_key.is_empty() {
            self.unique_key.clone()
        } else {
            self.primary_key.clone()
        }
    }

    /// The columns replication keeps, in table order. A copy takes these and
    /// no others, so a target never holds a value capture would leave behind.
    pub fn kept(&self) -> Vec<(String, String)> {
        self.columns.iter().filter(|(_, ty)| !matches!(kind(ty), Kind::Lob | Kind::Other)).cloned().collect()
    }

    pub fn shape(&self) -> TableShape {
        TableShape { columns: self.kept(), key: self.key() }
    }
}

/// A table the catalog does not show, as a sentence: written in lower case,
/// it is most likely a name Oracle keeps in capitals.
pub(crate) fn not_found(name: &TableName) -> String {
    let upper = TableName { schema: name.schema.to_uppercase(), table: name.table.to_uppercase() };
    if upper == *name {
        format!("{name} was not found at the source (or is not visible to this user)")
    } else {
        format!("{name} was not found at the source (or is not visible to this user); Oracle keeps a name written without quotes in capitals, so this is likely {upper}")
    }
}

/// What makes a table impossible to replicate, as a sentence. `needs_key` is
/// whether any target is a mirror, which matches rows by key.
pub(crate) fn table_problems(info: &TableInfo, needs_key: bool) -> Vec<String> {
    let name = &info.name;
    let mut out = Vec::new();
    if info.temporary {
        out.push(format!("{name} is a temporary table, whose rows Oracle never writes to the redo"));
        return out;
    }
    if name.table == FLUSH_TABLE {
        out.push(format!("{name} is the table replication commits to before each read; it has nothing to replicate"));
        return out;
    }
    for (c, ty) in &info.columns {
        if kind(ty) == Kind::Other {
            out.push(format!(
                "{name}: column {c} is {ty}, which replication does not read from Oracle: LogMiner gives no value for it, or no change at all to a table that has it"
            ));
        }
    }
    if !info.all_logged {
        out.push(format!(
            "{name} does not write every column of a changed row to the redo, so an update would arrive with columns missing; turn it on with ALTER TABLE {}.{} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS",
            quoted(&name.schema),
            quoted(&name.table)
        ));
    }
    if needs_key && info.key().is_empty() {
        out.push(format!(
            "{name} has no primary key or unique key of NOT NULL columns, which a mirror target matches rows on. Add one, or use a history target"
        ));
    }
    if info.kept().is_empty() {
        out.push(format!("{name} has no column replication reads, so there is nothing to replicate"));
    }
    for (c, _) in &info.columns {
        if c.to_ascii_lowercase().starts_with("_duckle_") {
            out.push(format!("{name} has a column {c}, a name replication uses for its own columns"));
        }
    }
    out
}

/// What is worth knowing about a table but does not stop it.
pub(crate) fn table_warnings(info: &TableInfo, force_logging: bool) -> Vec<String> {
    let name = &info.name;
    let mut out = Vec::new();
    let lobs: Vec<&str> = info.columns.iter().filter(|(_, ty)| kind(ty) == Kind::Lob).map(|(c, _)| c.as_str()).collect();
    if !lobs.is_empty() {
        out.push(format!(
            "{name}: {} not replicated: LogMiner gives no value for a CLOB, NCLOB or BLOB with the row",
            if lobs.len() == 1 { format!("column {} is", lobs[0]) } else { format!("columns {} are", lobs.join(", ")) }
        ));
    }
    if !info.logging && !force_logging {
        out.push(format!(
            "{name} is NOLOGGING: rows loaded into it with a direct-path insert (INSERT /*+ APPEND */, SQL*Loader direct) are not written to the redo, so they are not replicated. ALTER TABLE {}.{} LOGGING (or ALTER DATABASE FORCE LOGGING) writes them",
            quoted(&name.schema),
            quoted(&name.table)
        ));
    }
    out
}

/// One transaction's changes, as read.
struct Txn {
    id: (u64, u64, u64),
    commit: u64,
    /// When it committed, by the server's clock.
    at: Option<String>,
    changes: Vec<Change>,
}

impl Txn {
    /// The transaction id as one number: undo segment, slot and sequence.
    fn xid(&self) -> u64 {
        let (usn, slot, sqn) = self.id;
        ((usn & 0x7fff) << 48) | ((slot & 0xffff) << 32) | (sqn & 0xffff_ffff)
    }
}

/// The row values a change carries, in the order `columns` lists them.
fn values(json: Option<&str>, columns: &[String], what: &str) -> Result<Vec<JsonValue>, String> {
    let text = json.ok_or_else(|| format!("LogMiner gave no {what} for a change"))?;
    let map: Map<String, JsonValue> = serde_json::from_str(text).map_err(|e| format!("reading a change's {what}: {e}"))?;
    Ok(columns.iter().map(|c| map.get(c).cloned().unwrap_or(JsonValue::Null)).collect())
}

/// A DDL statement that removes or swaps rows without a change per row, which
/// replication cannot follow: a partition truncated, dropped or exchanged.
fn bulk_ddl(sql: &str) -> bool {
    let s = sql.to_ascii_uppercase().split_whitespace().collect::<Vec<_>>().join(" ");
    ["TRUNCATE PARTITION", "TRUNCATE SUBPARTITION", "DROP PARTITION", "DROP SUBPARTITION", "EXCHANGE PARTITION", "EXCHANGE SUBPARTITION"]
        .iter()
        .any(|k| s.contains(k))
}

fn is_truncate(sql: &str) -> bool {
    sql.trim_start().to_ascii_uppercase().starts_with("TRUNCATE")
}

/// What one pass read.
pub(crate) struct Read {
    pub decoded: Decoded,
    /// Bytes of changes in the redo after where this read stopped, estimated.
    pub left: u64,
}

/// The source database, reached through the Oracle client as the first copy
/// reaches it.
pub(crate) struct Source {
    #[cfg_attr(not(feature = "oracle"), allow(dead_code))]
    login: Login,
    /// The task, whose row in the flush table each read writes.
    #[cfg_attr(not(feature = "oracle"), allow(dead_code))]
    task: String,
}

#[cfg(not(feature = "oracle"))]
const NO_ORACLE: &str = "this build of Duckle has no Oracle support";

#[cfg(not(feature = "oracle"))]
impl Source {
    pub(crate) fn new(_: &Map<String, JsonValue>, _: &str) -> Result<Source, String> {
        Err(NO_ORACLE.into())
    }
    pub(crate) fn server(&self) -> Result<ServerInfo, String> {
        Err(NO_ORACLE.into())
    }
    pub(crate) fn tables(&self, _: &[TableName]) -> Result<Vec<TableInfo>, String> {
        Err(NO_ORACLE.into())
    }
    pub(crate) fn start(&self) -> Result<String, String> {
        Err(NO_ORACLE.into())
    }
    pub(crate) fn count(&self, _: &TableName) -> Result<u64, String> {
        Err(NO_ORACLE.into())
    }
    pub(crate) fn read(&self, _: u64, _: &str, _: u64, _: &BTreeMap<TableName, TableShape>) -> Result<Read, String> {
        Err(NO_ORACLE.into())
    }
    pub(crate) fn forget(&self) -> Result<Vec<String>, String> {
        Err(NO_ORACLE.into())
    }
}

#[cfg(feature = "oracle")]
type Conn = ::oracle::Connection;

#[cfg(feature = "oracle")]
fn rows(conn: &Conn, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    let set = conn.query(sql, &[]).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for row in set {
        let row = row.map_err(|e| e.to_string())?;
        let mut cells = Vec::with_capacity(row.sql_values().len());
        for i in 0..row.sql_values().len() {
            cells.push(row.get::<usize, Option<String>>(i).map_err(|e| e.to_string())?);
        }
        out.push(cells);
    }
    Ok(out)
}

#[cfg(feature = "oracle")]
fn first(conn: &Conn, sql: &str) -> Result<Vec<Option<String>>, String> {
    Ok(rows(conn, sql)?.into_iter().next().unwrap_or_default())
}

#[cfg(feature = "oracle")]
fn number(cell: Option<&Option<String>>) -> Option<u64> {
    cell.and_then(|c| c.as_deref()).and_then(|t| t.trim().parse().ok())
}

/// Whether an error is a view or table this user may not read.
#[cfg(feature = "oracle")]
fn denied(e: &str) -> bool {
    e.contains("ORA-00942") || e.contains("ORA-01031")
}

#[cfg(feature = "oracle")]
fn scn(conn: &Conn) -> Result<u64, String> {
    number(first(conn, "SELECT TO_CHAR(current_scn) FROM v$database")?.first()).ok_or_else(|| "Oracle gave no current SCN".to_string())
}

/// `+05:30` as minutes.
#[cfg(feature = "oracle")]
fn offset_minutes(tz: &str) -> i32 {
    let t = tz.trim();
    let (sign, rest) = match t.strip_prefix('-') {
        Some(r) => (-1, r),
        None => (1, t.trim_start_matches('+')),
    };
    let (h, m) = rest.split_once(':').unwrap_or((rest, "0"));
    sign * (h.trim().parse::<i32>().unwrap_or(0) * 60 + m.trim().parse::<i32>().unwrap_or(0))
}

#[cfg(feature = "oracle")]
impl Source {
    pub(crate) fn new(props: &Map<String, JsonValue>, task: &str) -> Result<Source, String> {
        Ok(Source { login: Login::from_props(props)?, task: task.to_string() })
    }

    /// A session that writes values as a captured change carries them: the
    /// formats the first copy reads with, and UTC for local-time values.
    fn connect(&self) -> Result<Conn, String> {
        let l = &self.login;
        let conn = crate::connectors::oracle_connect_bounded(&l.user, &l.password, &l.connect, crate::connectors::CONNECT_TIMEOUT)?;
        for s in [
            format!("ALTER SESSION SET NLS_DATE_FORMAT = '{DATE_FORMAT}'"),
            format!("ALTER SESSION SET NLS_TIMESTAMP_FORMAT = '{STAMP_FORMAT}'"),
            format!("ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = '{STAMP_TZ_FORMAT}'"),
            "ALTER SESSION SET NLS_NUMERIC_CHARACTERS = '.,'".to_string(),
            "ALTER SESSION SET TIME_ZONE = '+00:00'".to_string(),
        ] {
            conn.execute(&s, &[]).map_err(|e| e.to_string())?;
        }
        Ok(conn)
    }

    pub(crate) fn server(&self) -> Result<ServerInfo, String> {
        let conn = self.connect()?;
        let r = first(&conn, "SELECT SYS_CONTEXT('USERENV', 'CON_NAME'), USER, TO_CHAR(SYSTIMESTAMP, 'TZH:TZM') FROM dual")?;
        let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
        let mut info = ServerInfo { container: cell(0), user: cell(1), utc_offset_minutes: offset_minutes(&cell(2)), ..ServerInfo::default() };
        info.version = first(&conn, "SELECT version_full FROM product_component_version WHERE product LIKE 'Oracle%' AND ROWNUM = 1")
            .or_else(|_| first(&conn, "SELECT version FROM product_component_version WHERE product LIKE 'Oracle%' AND ROWNUM = 1"))
            .ok()
            .and_then(|r| r.into_iter().next().flatten())
            .unwrap_or_default();
        let mut current = None;
        match first(&conn, "SELECT log_mode, supplemental_log_data_min, supplemental_log_data_all, force_logging, TO_CHAR(current_scn) FROM v$database") {
            Ok(d) => {
                let get = |i: usize| d.get(i).cloned().flatten().unwrap_or_default();
                info.log_mode = get(0);
                info.supplemental_min = get(1);
                info.supplemental_all = get(2).eq_ignore_ascii_case("YES");
                info.force_logging = get(3).eq_ignore_ascii_case("YES");
                current = get(4).trim().parse::<u64>().ok();
            }
            Err(e) if denied(&e) => info.unreadable.push("V_$DATABASE".into()),
            Err(e) => return Err(e),
        }
        for (view, sql) in [
            ("V_$TRANSACTION", "SELECT COUNT(*) FROM v$transaction WHERE ROWNUM = 1"),
            ("V_$LOG", "SELECT COUNT(*) FROM v$log WHERE ROWNUM = 1"),
            ("V_$ARCHIVED_LOG", "SELECT COUNT(*) FROM v$archived_log WHERE ROWNUM = 1"),
        ] {
            match rows(&conn, sql) {
                Ok(_) => {}
                Err(e) if denied(&e) => info.unreadable.push(view.into()),
                Err(e) => return Err(e),
            }
        }
        // Whether this user can mine at all, tried on an empty range.
        if let Some(at) = current {
            let tried = conn
                .execute(&start_logmnr(at, at), &[])
                .map_err(|e| e.to_string())
                .and_then(|_| rows(&conn, "SELECT COUNT(*) FROM v$logmnr_contents WHERE ROWNUM = 1").map(|_| ()));
            let _ = conn.execute("BEGIN DBMS_LOGMNR.END_LOGMNR; END;", &[]);
            match tried {
                Ok(()) => {}
                Err(e) if e.contains("ORA-00942") => info.unreadable.push("V_$LOGMNR_CONTENTS".into()),
                Err(e) => info.mining_error = Some(e.lines().next().unwrap_or_default().to_string()),
            }
        }
        let f = first(
            &conn,
            &format!(
                "SELECT (SELECT COUNT(*) FROM user_tables WHERE table_name = '{FLUSH_TABLE}'), \
                 (SELECT COUNT(*) FROM session_privs WHERE privilege IN ('CREATE TABLE', 'CREATE ANY TABLE')), \
                 (SELECT COUNT(*) FROM session_privs WHERE privilege = 'UNLIMITED TABLESPACE'), \
                 (SELECT COUNT(*) FROM user_ts_quotas q JOIN user_users u ON q.tablespace_name = u.default_tablespace WHERE q.max_bytes <> 0) \
                 FROM dual"
            ),
        )?;
        let has = |i: usize| number(f.get(i)).unwrap_or(0) > 0;
        info.can_flush = has(0) || (has(1) && (has(2) || has(3)));
        // Every grant named once: a view a failed trial already named is not named again.
        info.unreadable.sort_by_key(|v| VIEWS.iter().position(|w| *w == v.as_str()));
        info.unreadable.dedup();
        Ok(info)
    }

    /// Describe the task's tables. A table missing from the result does not
    /// exist, or this user cannot see it.
    pub(crate) fn tables(&self, names: &[TableName]) -> Result<Vec<TableInfo>, String> {
        let conn = self.connect()?;
        describe(&conn, names)
    }

    /// Where a new task starts reading: after every transaction committed so
    /// far, and at or before the first change of every one still open. Every
    /// first copy is taken after this, and what changed since is applied after
    /// the copy.
    pub(crate) fn start(&self) -> Result<String, String> {
        let conn = self.connect()?;
        let (settled, end) = marks(&conn)?;
        Ok(Position { committed: end, restart: settled }.text())
    }

    /// Rows in a table now, for `compare`.
    pub(crate) fn count(&self, table: &TableName) -> Result<u64, String> {
        let conn = self.connect()?;
        let sql = format!("SELECT TO_CHAR(COUNT(*)) FROM {}.{}", quoted(&table.schema), quoted(&table.table));
        number(first(&conn, &sql)?.first()).ok_or_else(|| "no count came back".to_string())
    }

    /// Commit to this task's row in the flush table and wait for the redo to
    /// be written: every commit before this one is on disk once it returns.
    fn flush(&self, conn: &Conn, at: u64) -> Result<(), String> {
        let merge = format!(
            "MERGE INTO {FLUSH_TABLE} f USING (SELECT :1 AS task FROM dual) s ON (f.task = s.task) \
             WHEN MATCHED THEN UPDATE SET f.at_scn = {at} WHEN NOT MATCHED THEN INSERT (task, at_scn) VALUES (s.task, {at})"
        );
        if let Err(e) = conn.execute(&merge, &[&self.task]) {
            if !e.to_string().contains("ORA-00942") {
                return Err(format!("writing to {FLUSH_TABLE}, the one-row table replication commits to before each read: {e}"));
            }
            if let Err(e) = conn.execute(&format!("CREATE TABLE {FLUSH_TABLE} (task VARCHAR2(400) PRIMARY KEY, at_scn NUMBER)"), &[]) {
                // Made meanwhile by another task's read.
                if !e.to_string().contains("ORA-00955") {
                    return Err(format!("making {FLUSH_TABLE}, the one-row table replication commits to before each read: {e}"));
                }
            }
            conn.execute(&merge, &[&self.task]).map_err(|e| format!("writing to {FLUSH_TABLE}: {e}"))?;
        }
        conn.execute("COMMIT WRITE IMMEDIATE WAIT", &[]).map_err(|e| format!("committing to {FLUSH_TABLE}: {e}"))?;
        Ok(())
    }

    /// Take this task's row out of the flush table, and the table with it when
    /// no other task has one.
    pub(crate) fn forget(&self) -> Result<Vec<String>, String> {
        let conn = self.connect()?;
        match conn.execute(&format!("DELETE FROM {FLUSH_TABLE} WHERE task = :1"), &[&self.task]) {
            Ok(_) => {}
            Err(e) if e.to_string().contains("ORA-00942") => return Ok(Vec::new()),
            Err(e) => return Err(e.to_string()),
        }
        conn.commit().map_err(|e| e.to_string())?;
        let mut done = vec![format!("removed its row from {FLUSH_TABLE} at the source")];
        if number(first(&conn, &format!("SELECT TO_CHAR(COUNT(*)) FROM {FLUSH_TABLE}"))?.first()) == Some(0)
            && conn.execute(&format!("DROP TABLE {FLUSH_TABLE} PURGE"), &[]).is_ok()
        {
            done.push(format!("dropped {FLUSH_TABLE}, which no other task uses"));
        }
        Ok(done)
    }

    /// Read whole transactions committed after `from`, up to the current SCN,
    /// stopping after the one that takes the batch to `max` changes.
    pub(crate) fn read(&self, batch: u64, from: &str, max: u64, shapes: &BTreeMap<TableName, TableShape>) -> Result<Read, String> {
        let at = Position::parse(from)?;
        let conn = self.connect()?;
        let offset = first(&conn, "SELECT TO_CHAR(SYSTIMESTAMP, 'TZH:TZM') FROM dual")?
            .into_iter()
            .next()
            .flatten()
            .map(|t| offset_minutes(&t))
            .unwrap_or(0);
        let (settled, end) = marks(&conn)?;
        let mut out = Read { decoded: Decoded::default(), left: 0 };
        if end <= at.committed {
            out.decoded.end_lsn = Some(at.text());
            return Ok(out);
        }
        self.flush(&conn, end)?;
        // Described after `end`, so a column added before it is read.
        let names: Vec<TableName> = shapes.keys().cloned().collect();
        let infos = describe(&conn, &names)?;
        for name in &names {
            let Some(info) = infos.iter().find(|i| &i.name == name) else {
                return Err(format!("{}; it cannot be read any more", not_found(name)));
            };
            check_unchanged(info, shapes.get(name))?;
        }
        if !start_mining(&conn, at.restart, end)? {
            // A log switched and is being archived: read once it is.
            out.decoded.end_lsn = Some(at.text());
            return Ok(out);
        }
        let mined = mine(&conn, &infos, at, max);
        let _ = conn.execute("BEGIN DBMS_LOGMNR.END_LOGMNR; END;", &[]);
        let (taken, cut, rest_first, left) = mined?;
        let mut seq = 0_u64;
        for t in taken {
            let micros = t
                .at
                .as_deref()
                .and_then(|s| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").ok())
                .map(|t| (t - chrono::Duration::minutes(offset.into())).and_utc().timestamp_micros() - PG_EPOCH_SECS * 1_000_000)
                .unwrap_or(0);
            out.decoded.first_commit_micros.get_or_insert(micros);
            out.decoded.last_commit_micros = Some(micros);
            let lsn = t.commit.to_string();
            let xid = t.xid();
            commit(&mut out.decoded, &mut seq, batch, t.changes, &Commit { lsn: &lsn, xid, micros }, shapes);
        }
        let next = match cut {
            Some(c) => Position { committed: c, restart: rest_first.map_or(settled, |f| f.min(settled)) },
            None => Position { committed: end, restart: settled },
        };
        out.decoded.end_lsn = Some(next.text());
        out.left = left;
        Ok(out)
    }
}

/// Two SCNs, read in this order: the earliest a transaction not committed
/// yet can have made its first change at (the oldest open transaction's
/// start, or now), then the SCN a read stops at. Every transaction committed
/// after the second began at or after the first.
#[cfg(feature = "oracle")]
fn marks(conn: &Conn) -> Result<(u64, u64), String> {
    let now = scn(conn)?;
    let oldest = number(first(conn, "SELECT TO_CHAR(MIN(start_scn)) FROM v$transaction")?.first());
    let end = scn(conn)?;
    Ok((oldest.map_or(now, |o| o.min(now)), end))
}

#[cfg(feature = "oracle")]
fn start_logmnr(from: u64, to: u64) -> String {
    format!(
        "BEGIN DBMS_LOGMNR.START_LOGMNR(STARTSCN => {from}, ENDSCN => {to}, \
         OPTIONS => DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG + DBMS_LOGMNR.COMMITTED_DATA_ONLY); END;"
    )
}

/// Start LogMiner on `from..=to`. False when a log the range needs is being
/// archived, which LogMiner reports as missing until it is done; an error
/// when the redo is gone.
#[cfg(feature = "oracle")]
fn start_mining(conn: &Conn, from: u64, to: u64) -> Result<bool, String> {
    let Err(e) = conn.execute(&start_logmnr(from, to), &[]) else {
        return Ok(true);
    };
    let e = e.to_string();
    if !e.contains("ORA-01291") {
        return Err(format!("starting LogMiner: {}", e.lines().next().unwrap_or_default()));
    }
    let archiving = number(first(conn, "SELECT TO_CHAR(COUNT(*)) FROM v$log WHERE status <> 'CURRENT' AND archived = 'NO'")?.first()).unwrap_or(0) > 0;
    if archiving {
        return Ok(false);
    }
    let oldest = first(
        conn,
        "SELECT TO_CHAR(MIN(first_change#)) FROM (SELECT first_change# FROM v$log UNION ALL \
         SELECT first_change# FROM v$archived_log WHERE status = 'A' AND deleted = 'NO')",
    )
    .ok()
    .and_then(|r| number(r.first()));
    Err(format!(
        "Oracle has no redo log holding SCN {from} (ORA-01291){}. If the archived logs from then were deleted, the changes since are gone: reset the task to copy every table again",
        oldest.map(|o| format!("; the oldest log it still lists begins at SCN {o}")).unwrap_or_default()
    ))
}

/// Refuse to read a table whose columns changed under the task: changes
/// logged before a column was dropped or retyped cannot be read safely
/// against the table as it is now. Added columns are read.
#[cfg(feature = "oracle")]
fn check_unchanged(info: &TableInfo, shape: Option<&TableShape>) -> Result<(), String> {
    let name = &info.name;
    let problems = table_problems(info, false);
    if let Some(p) = problems.first() {
        return Err(p.clone());
    }
    let now = info.kept();
    for (c, ty) in shape.map(|s| s.columns.as_slice()).unwrap_or_default() {
        match now.iter().find(|(n, _)| n == c) {
            None => {
                return Err(format!(
                    "{name}: column {c} is gone from the source, and changes logged before it went cannot be read against the table as it is now; reset the task to copy {name} again"
                ))
            }
            Some((_, t)) if typed("x", t) != typed("x", ty) => {
                return Err(format!(
                    "{name}: column {c} was {ty} and is now {t}, so its values no longer read as the target's column holds them; reset the task to copy {name} again"
                ))
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(feature = "oracle")]
fn describe(conn: &Conn, names: &[TableName]) -> Result<Vec<TableInfo>, String> {
    if names.is_empty() {
        return Ok(Vec::new());
    }
    let pairs = names.iter().map(|n| format!("({}, {})", lit(&n.schema), lit(&n.table))).collect::<Vec<_>>().join(", ");
    let all_db = first(conn, "SELECT supplemental_log_data_all FROM v$database")
        .ok()
        .and_then(|r| r.into_iter().next().flatten())
        .is_some_and(|v| v.eq_ignore_ascii_case("YES"));
    let mut out: Vec<TableInfo> = Vec::new();
    for r in rows(conn, &format!("SELECT owner, table_name, temporary, logging FROM all_tables WHERE (owner, table_name) IN ({pairs})"))? {
        let s = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
        out.push(TableInfo {
            name: TableName { schema: s(0), table: s(1) },
            temporary: s(2) == "Y",
            logging: s(3) != "NO",
            columns: Vec::new(),
            primary_key: Vec::new(),
            unique_key: Vec::new(),
            all_logged: all_db,
        });
    }
    let find = |out: &[TableInfo], owner: &str, table: &str| out.iter().position(|t| t.name.schema == owner && t.name.table == table);
    for r in rows(
        conn,
        &format!(
            "SELECT owner, table_name, column_name, data_type, TO_CHAR(data_precision), TO_CHAR(data_scale), \
             TO_CHAR(char_length), TO_CHAR(data_length) FROM all_tab_cols \
             WHERE (owner, table_name) IN ({pairs}) AND hidden_column = 'NO' AND virtual_column = 'NO' \
             ORDER BY owner, table_name, column_id"
        ),
    )? {
        let s = |i: usize| r.get(i).cloned().flatten();
        if let Some(i) = find(&out, &s(0).unwrap_or_default(), &s(1).unwrap_or_default()) {
            let ty = declared(&s(3).unwrap_or_default(), s(4).as_deref(), s(5).as_deref(), s(6).as_deref(), s(7).as_deref());
            out[i].columns.push((s(2).unwrap_or_default(), ty));
        }
    }
    // Enabled keys, each a run of rows in column order; a unique key counts
    // only when every column of it is NOT NULL.
    let mut uniques: BTreeMap<(usize, String), (Vec<String>, bool)> = BTreeMap::new();
    for r in rows(
        conn,
        &format!(
            "SELECT c.owner, c.table_name, c.constraint_type, c.constraint_name, cc.column_name, t.nullable \
             FROM all_constraints c \
             JOIN all_cons_columns cc ON cc.owner = c.owner AND cc.constraint_name = c.constraint_name AND cc.table_name = c.table_name \
             JOIN all_tab_cols t ON t.owner = c.owner AND t.table_name = c.table_name AND t.column_name = cc.column_name \
             WHERE (c.owner, c.table_name) IN ({pairs}) AND c.constraint_type IN ('P', 'U') AND c.status = 'ENABLED' \
             ORDER BY c.owner, c.table_name, c.constraint_type, c.constraint_name, cc.position"
        ),
    )? {
        let s = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
        let Some(i) = find(&out, &s(0), &s(1)) else { continue };
        if s(2) == "P" {
            out[i].primary_key.push(s(4));
        } else {
            let u = uniques.entry((i, s(3))).or_insert((Vec::new(), true));
            u.0.push(s(4));
            u.1 &= s(5) == "N";
        }
    }
    for ((i, _), (cols, not_null)) in uniques {
        if not_null && out[i].unique_key.is_empty() {
            out[i].unique_key = cols;
        }
    }
    for r in rows(
        conn,
        &format!("SELECT owner, table_name FROM all_log_groups WHERE (owner, table_name) IN ({pairs}) AND log_group_type = 'ALL COLUMN LOGGING'"),
    )? {
        let s = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
        if let Some(i) = find(&out, &s(0), &s(1)) {
            out[i].all_logged = true;
        }
    }
    Ok(out)
}

/// Read the mined changes to `infos` committed after `at.committed`: whole
/// transactions in commit order until the batch holds `max` changes, then
/// only where the rest begin. Returns the transactions taken, the commit SCN
/// the batch was cut at (None when it took everything mined), the earliest
/// change of what it left, and that remainder's size.
#[cfg(feature = "oracle")]
#[allow(clippy::type_complexity)]
fn mine(conn: &Conn, infos: &[TableInfo], at: Position, max: u64) -> Result<(Vec<Txn>, Option<u64>, Option<u64>, u64), String> {
    let mut after = String::new();
    let mut before = String::new();
    let mut tables = Vec::new();
    let mut columns: BTreeMap<(String, String), Arc<Vec<String>>> = BTreeMap::new();
    for info in infos {
        let kept: Vec<String> = info.kept().into_iter().map(|(c, _)| c).collect();
        let (o, t) = (&info.name.schema, &info.name.table);
        let when = format!("seg_owner = {} AND table_name = {}", lit(o), lit(t));
        let object = |image: &str| {
            let pairs: Vec<String> = kept
                .iter()
                .map(|c| {
                    let path = format!("{}.{}.{}", quoted(o), quoted(t), quoted(c));
                    format!("{} VALUE DBMS_LOGMNR.MINE_VALUE({image}, {})", lit(c), lit(&path))
                })
                .collect();
            format!("JSON_OBJECT({} NULL ON NULL RETURNING CLOB)", pairs.join(", "))
        };
        after.push_str(&format!(" WHEN {when} AND operation_code IN (1, 3) THEN {}", object("redo_value")));
        before.push_str(&format!(" WHEN {when} AND operation_code IN (2, 3) THEN {}", object("undo_value")));
        tables.push(format!("({when})"));
        columns.insert((o.clone(), t.clone()), Arc::new(kept));
    }
    let sql = format!(
        "SELECT TO_CHAR(scn), TO_CHAR(commit_scn), TO_CHAR(xidusn), TO_CHAR(xidslt), TO_CHAR(xidsqn), \
         TO_CHAR(operation_code), seg_owner, table_name, TO_CHAR(commit_timestamp, '{DATE_FORMAT}'), \
         TO_CHAR(status), TO_CHAR(csf), \
         CASE WHEN operation_code = 5 THEN SUBSTR(sql_redo, 1, 400) END, \
         CASE WHEN operation_code = 255 OR status <> 0 THEN SUBSTR(info, 1, 400) END, \
         CASE{after} END, CASE{before} END \
         FROM v$logmnr_contents \
         WHERE commit_scn > {} AND operation_code IN (1, 2, 3, 5, 255) AND ({})",
        at.committed,
        tables.join(" OR ")
    );
    let mut stmt = conn.statement(&sql).fetch_array_size(500).build().map_err(|e| e.to_string())?;
    let set = stmt.query(&[]).map_err(|e| format!("reading the redo: {e}"))?;
    let mut taken: Vec<Txn> = Vec::new();
    let mut building: Option<Txn> = None;
    let mut seen = std::collections::HashSet::new();
    let mut count = 0_u64;
    let mut cut: Option<u64> = None;
    let mut rest_first: Option<u64> = None;
    let mut left = 0_u64;
    let mut current: Option<(u64, u64, u64)> = None;
    let mut continued = false;
    for row in set {
        let row = row.map_err(|e| format!("reading the redo: {e}"))?;
        let cell = |i: usize| row.get::<usize, Option<String>>(i).map_err(|e| e.to_string());
        let num = |i: usize| -> Result<u64, String> {
            match cell(i)? {
                None => Ok(0),
                Some(t) => {
                    let s = t.trim();
                    if s.is_empty() {
                        Ok(0)
                    } else {
                        s.parse::<u64>()
                            .map_err(|e| format!("reading the redo: invalid numeric column {i} ('{s}'): {e}"))
                    }
                }
            }
        };
        // A change too long for one row goes on in the next ones.
        let csf = num(10)? == 1;
        if continued {
            continued = csf;
            continue;
        }
        continued = csf;
        let (scn, commit_scn) = (num(0)?, num(1)?);
        let id = (num(2)?, num(3)?, num(4)?);
        if current != Some(id) {
            // A transaction's changes come together: the one before is whole.
            if let Some(t) = building.take() {
                count += t.changes.len() as u64;
                taken.push(t);
            }
            if !seen.insert(id) {
                return Err(format!("LogMiner gave transaction {}.{}.{} in pieces, which a read cannot put in order", id.0, id.1, id.2));
            }
            current = Some(id);
            if cut.is_none() {
                if let Some(last) = taken.last().filter(|l| count >= max && commit_scn > l.commit) {
                    cut = Some(last.commit);
                }
            }
            if cut.is_none() {
                building = Some(Txn { id, commit: commit_scn, at: cell(8)?, changes: Vec::new() });
            }
        }
        let after = cell(13)?;
        let before = cell(14)?;
        if cut.is_some() {
            rest_first = Some(rest_first.map_or(scn, |f| f.min(scn)));
            left += after.as_ref().map_or(0, |a| a.len() as u64) + before.as_ref().map_or(0, |b| b.len() as u64);
            continue;
        }
        let table = TableName { schema: cell(6)?.unwrap_or_default(), table: cell(7)?.unwrap_or_default() };
        let op = num(5)?;
        let status = num(9)?;
        let info = cell(12)?.unwrap_or_default();
        if op == 255 || (status != 0 && op != 5) {
            return Err(format!("LogMiner cannot read a change to {table} at SCN {scn}: {}", info.trim()));
        }
        let held = &mut building.as_mut().expect("a transaction is being read").changes;
        if op == 5 {
            let ddl = cell(11)?.unwrap_or_default();
            if bulk_ddl(&ddl) {
                return Err(format!(
                    "{table} lost or swapped rows at SCN {scn} without a change per row ({}); reset the task to copy {table} again",
                    ddl.trim()
                ));
            }
            if is_truncate(&ddl) {
                held.push(Change::Truncate(table));
            }
            continue;
        }
        let cols = columns.get(&(table.schema.clone(), table.table.clone())).cloned().unwrap_or_default();
        let change = match op {
            1 => Change::Row { table, op: Op::Insert, columns: cols.clone(), before: None, after: Some(values(after.as_deref(), &cols, "new row")?) },
            2 => Change::Row { table, op: Op::Delete, columns: cols.clone(), before: Some(values(before.as_deref(), &cols, "old row")?), after: None },
            _ => Change::Row {
                table,
                op: Op::Update,
                columns: cols.clone(),
                before: Some(values(before.as_deref(), &cols, "old row")?),
                after: Some(values(after.as_deref(), &cols, "new row")?),
            },
        };
        held.push(change);
    }
    if let Some(t) = building.take() {
        taken.push(t);
    }
    Ok((taken, cut, rest_first, left))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(columns: &[(&str, &str)]) -> TableInfo {
        TableInfo {
            name: TableName { schema: "HR".into(), table: "T".into() },
            temporary: false,
            logging: true,
            columns: columns.iter().map(|(c, t)| (c.to_string(), t.to_string())).collect(),
            primary_key: vec!["ID".into()],
            unique_key: Vec::new(),
            all_logged: true,
        }
    }

    #[test]
    fn a_position_is_two_scns_and_nothing_else() {
        assert_eq!(Position::parse("120:95").unwrap(), Position { committed: 120, restart: 95 });
        assert_eq!(Position::parse("120:95").unwrap().text(), "120:95");
        for bad in ["120", "x:1", "1:", "0x0000002A00000038000A"] {
            assert!(Position::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn numbers_are_typed_by_their_precision_and_scale() {
        assert_eq!(typed("c", "NUMBER(10,0)"), "CAST(c AS BIGINT)");
        assert_eq!(typed("c", "NUMBER(18,0)"), "CAST(c AS BIGINT)");
        assert_eq!(typed("c", "NUMBER(19,0)"), "CAST(c AS DECIMAL(19,0))");
        assert_eq!(typed("c", "NUMBER(12,2)"), "CAST(c AS DECIMAL(12,2))");
        assert_eq!(typed("c", "NUMBER(5,-2)"), "CAST(c AS BIGINT)", "hundreds: integers of seven digits");
        assert_eq!(typed("c", "NUMBER(3,5)"), "CAST(c AS DECIMAL(5,5))", "fractions under one");
        assert_eq!(typed("c", "NUMBER(*,0)"), "CAST(c AS DECIMAL(38,0))", "INTEGER");
        assert!(typed("c", "NUMBER").starts_with("CASE WHEN c LIKE '.%'"), "no precision: exact text");
        assert!(typed("c", "FLOAT(126)").starts_with("CASE"), "a FLOAT is decimal, of up to 126 bits");
        assert!(typed("c", "NUMBER(38,-5)").starts_with("CASE"), "43 digits: wider than a DECIMAL");
    }

    #[test]
    fn a_column_is_declared_as_the_catalog_describes_it() {
        assert_eq!(declared("NUMBER", None, None, None, Some("22")), "NUMBER");
        assert_eq!(declared("NUMBER", None, Some("0"), None, Some("22")), "NUMBER(*,0)");
        assert_eq!(declared("NUMBER", Some("10"), Some("2"), None, Some("22")), "NUMBER(10,2)");
        assert_eq!(declared("VARCHAR2", None, None, Some("40"), Some("160")), "VARCHAR2(40)");
        assert_eq!(declared("RAW", None, None, Some("0"), Some("16")), "RAW(16)");
        assert_eq!(declared("TIMESTAMP(6) WITH LOCAL TIME ZONE", None, Some("6"), None, Some("11")), "TIMESTAMP(6) WITH LOCAL TIME ZONE");
        assert_eq!(declared("FLOAT", Some("126"), None, None, Some("22")), "FLOAT(126)");
    }

    #[test]
    fn copy_and_capture_write_a_value_with_the_same_formats() {
        assert_eq!(copied("When", "DATE"), "TO_CHAR(\"When\", 'YYYY-MM-DD HH24:MI:SS') AS \"When\"");
        assert_eq!(copied("T", "TIMESTAMP(9)"), "TO_CHAR(\"T\", 'YYYY-MM-DD HH24:MI:SS.FF6') AS \"T\"");
        assert_eq!(copied("L", "TIMESTAMP(6) WITH LOCAL TIME ZONE"), "TO_CHAR(\"L\" AT TIME ZONE '+00:00', 'YYYY-MM-DD HH24:MI:SS.FF6') AS \"L\"");
        assert_eq!(copied("N", "NUMBER"), "TO_CHAR(\"N\", 'TM', 'NLS_NUMERIC_CHARACTERS=''.,''') AS \"N\"");
        assert_eq!(copied("R", "RAW(4)"), "RAWTOHEX(\"R\") AS \"R\"");
        assert_eq!(copied("D", "BINARY_DOUBLE"), "\"D\" AS \"D\"");
        assert_eq!(typed("\"L\"", "TIMESTAMP(6) WITH LOCAL TIME ZONE"), "CAST(\"L\" || '+00:00' AS TIMESTAMPTZ)");
    }

    #[test]
    fn lobs_are_left_out_with_a_warning_and_unknown_types_refuse_the_table() {
        let t = info(&[("ID", "NUMBER(10,0)"), ("BODY", "CLOB"), ("PIC", "BLOB"), ("NOTE", "VARCHAR2(10)")]);
        assert_eq!(t.kept(), vec![("ID".to_string(), "NUMBER(10,0)".to_string()), ("NOTE".to_string(), "VARCHAR2(10)".to_string())]);
        assert!(table_problems(&t, true).is_empty(), "{:?}", table_problems(&t, true));
        assert_eq!(table_warnings(&t, false), vec!["HR.T: columns BODY, PIC are not replicated: LogMiner gives no value for a CLOB, NCLOB or BLOB with the row".to_string()]);
        let b = info(&[("ID", "NUMBER(10,0)"), ("OK", "BOOLEAN")]);
        let p = table_problems(&b, true);
        assert!(p.iter().any(|m| m.contains("column OK is BOOLEAN")), "{p:?}");
    }

    #[test]
    fn a_table_that_does_not_log_every_column_is_refused_with_the_fix() {
        let mut t = info(&[("ID", "NUMBER(10,0)")]);
        t.all_logged = false;
        let p = table_problems(&t, false);
        assert!(p.iter().any(|m| m.contains("ALTER TABLE \"HR\".\"T\" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")), "{p:?}");
    }

    #[test]
    fn a_nologging_table_warns_unless_the_database_forces_logging() {
        let mut t = info(&[("ID", "NUMBER(10,0)")]);
        t.logging = false;
        assert!(table_warnings(&t, false).iter().any(|w| w.contains("NOLOGGING")));
        assert!(table_warnings(&t, true).is_empty());
    }

    #[test]
    fn a_lower_case_name_is_pointed_at_its_capitals() {
        let n = TableName { schema: "hr".into(), table: "emp".into() };
        assert!(not_found(&n).ends_with("so this is likely HR.EMP"), "{}", not_found(&n));
        let n = TableName { schema: "HR".into(), table: "EMP".into() };
        assert!(!not_found(&n).contains("likely"));
    }

    #[test]
    fn ddl_that_moves_rows_without_changes_is_told_from_a_truncate() {
        assert!(bulk_ddl("ALTER TABLE t  truncate   partition p1"));
        assert!(bulk_ddl("alter table t exchange partition p with table x"));
        assert!(!bulk_ddl("TRUNCATE TABLE t"));
        assert!(!bulk_ddl("ALTER TABLE t ADD (c NUMBER)"));
        assert!(is_truncate("  truncate table t;"));
        assert!(!is_truncate("ALTER TABLE t TRUNCATE PARTITION p"));
    }

    #[test]
    fn a_missing_grant_is_named_with_the_statement_that_gives_it() {
        let s = ServerInfo {
            user: "REPL".into(),
            log_mode: "ARCHIVELOG".into(),
            supplemental_min: "YES".into(),
            unreadable: vec!["V_$TRANSACTION".into()],
            mining_error: Some("ORA-01031: insufficient privileges".into()),
            can_flush: false,
            ..ServerInfo::default()
        };
        let p = s.problems().join("\n");
        assert!(p.contains("GRANT SELECT ON SYS.V_$TRANSACTION TO REPL;"), "{p}");
        assert!(p.contains("REPL may not read V$TRANSACTION"), "{p}");
        assert!(p.contains("GRANT LOGMINING TO REPL;"), "{p}");
        assert!(p.contains("GRANT CREATE TABLE TO REPL;"), "{p}");
        let fine = ServerInfo { can_flush: true, log_mode: "ARCHIVELOG".into(), supplemental_min: "IMPLICIT".into(), ..ServerInfo::default() };
        assert!(fine.problems().is_empty(), "{:?}", fine.problems());
        let noarch = ServerInfo { can_flush: true, log_mode: "NOARCHIVELOG".into(), ..ServerInfo::default() };
        assert!(noarch.problems()[0].contains("ALTER DATABASE ARCHIVELOG"));
    }
}
