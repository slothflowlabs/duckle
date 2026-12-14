//! Reading a SQL Server database's changes for a replication task: the change
//! tables SQL Server's change data capture fills from its log. A pass reads each
//! table's change table from the position the task last stored to the newest
//! change captured, keeps whole transactions, and puts the changes of every
//! table in commit order.
//!
//! SQL Server keeps no position for a reader. The task's stored position is the
//! only one, and the cleanup job removes captured changes after its retention
//! (three days unless changed) whether anyone has read them or not: a task
//! stopped for longer finds them gone, and says so rather than carry on with
//! changes missing.
//!
//! A column added to a captured table is not captured until a second capture
//! instance is made for the table. The task reads the older instance up to
//! where the newer one starts, and the newer one from there, so no change is
//! read twice or skipped.

use super::mysql::{commit, on_own_runtime, Change, Commit, Op, PG_EPOCH_SECS};
use super::pg::Decoded;
use super::state::TableShape;
use super::task::TableName;
use serde_json::{Map, Value as JsonValue};
use std::collections::BTreeMap;
use std::sync::Arc;

type Tds = tiberius::Client<tokio_util::compat::Compat<tokio::net::TcpStream>>;

/// How to reach the server: the fields a `src.sqlserver` node takes, read the
/// way the node reads them, so the first copy and capture reach the same place.
#[derive(Clone)]
pub(crate) struct Login {
    host: String,
    port: u16,
    user: String,
    password: String,
    database: String,
    trust_cert: bool,
    encrypt: bool,
}

impl Login {
    pub(crate) fn from_props(props: &Map<String, JsonValue>) -> Result<Login, String> {
        let text = |k: &str| props.get(k).and_then(JsonValue::as_str).map(str::to_string);
        let host = text("host").filter(|h| !h.is_empty()).ok_or("the source has no host")?;
        let user = text("user").filter(|u| !u.is_empty()).ok_or("the source has no user")?;
        let database = text("database")
            .filter(|d| !d.is_empty())
            .ok_or("the source has no database: change data capture is turned on per database")?;
        Ok(Login {
            host,
            port: props
                .get("port")
                .and_then(JsonValue::as_u64)
                .filter(|n| *n > 0 && *n < 65536)
                .map(|n| n as u16)
                .unwrap_or(1433),
            user,
            password: text("password").unwrap_or_default(),
            database,
            trust_cert: props.get("trustCert").and_then(JsonValue::as_bool).unwrap_or(false),
            encrypt: props.get("encrypt").and_then(JsonValue::as_bool).unwrap_or(true),
        })
    }
}

/// `[name]`, with any `]` in it doubled.
pub(crate) fn bracket(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

/// A T-SQL string literal.
fn nstr(s: &str) -> String {
    format!("N'{}'", s.replace('\'', "''"))
}

/// An LSN as `CONVERT(varchar(22), lsn, 1)` writes it: `0x` and twenty hex
/// digits, in capitals, which compare as text the way the LSNs compare.
pub(crate) fn lsn_text(s: &str) -> Result<String, String> {
    let t = s.trim();
    let hex = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")).unwrap_or(t);
    if hex.len() != 20 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(format!("'{s}' is not a SQL Server LSN (0x and 20 hex digits)"));
    }
    Ok(format!("0x{}", hex.to_ascii_uppercase()))
}

/// The LSN in T-SQL. Only ever given text `lsn_text` has checked.
fn lsn_sql(lsn: &str) -> String {
    format!("CONVERT(binary(10), '{lsn}', 1)")
}

/// The DuckDB expression a stored change's text is typed with, the same one
/// the first copy types the column with: `q` is the quoted column.
pub(crate) fn typed(q: &str, declared: &str) -> String {
    crate::sqlserver_cdc::cdc_column(declared).replace("{c}", q)
}

/// The type a column SQL Server declares this way is added with on a
/// PostgreSQL target: what a first copy of it would have made there.
pub(crate) fn pg_type(declared: &str) -> String {
    let t = declared.trim().to_ascii_lowercase();
    match t.split(['(', ' ']).next().unwrap_or("") {
        "bit" => "boolean".into(),
        // A tinyint is held as UTINYINT, which DuckDB writes to PostgreSQL as bigint.
        "tinyint" | "bigint" => "bigint".into(),
        "smallint" => "smallint".into(),
        "int" => "integer".into(),
        "real" => "real".into(),
        "float" => "double precision".into(),
        "decimal" | "numeric" => t.replacen("decimal", "numeric", 1),
        "money" => "numeric(19,4)".into(),
        "smallmoney" => "numeric(10,4)".into(),
        "date" => "date".into(),
        "time" => "time".into(),
        "datetime" | "datetime2" | "smalldatetime" => "timestamp".into(),
        "datetimeoffset" => "timestamptz".into(),
        "uniqueidentifier" => "uuid".into(),
        "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => "bytea".into(),
        _ => "varchar".into(),
    }
}

/// Whether Duckle can read a column of this type from SQL Server. The CLR
/// types arrive as bytes no reader here decodes, and would be read as NULL.
fn readable(declared: &str) -> bool {
    let t = declared.trim().to_ascii_lowercase();
    !matches!(t.split(['(', ' ']).next().unwrap_or(""), "geometry" | "geography" | "hierarchyid" | "sql_variant")
}

/// What the server is and whether it is capturing, for `validate` and for
/// refusing early.
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerInfo {
    pub version: String,
    /// SERVERPROPERTY('EngineEdition'): 5 is Azure SQL Database, which captures
    /// without SQL Server Agent.
    pub engine_edition: i32,
    pub database: String,
    pub cdc_enabled: bool,
    /// Whether SQL Server Agent is running; None when this user may not see.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_running: Option<bool>,
    /// Whether the database has a capture job; None when this user may not see.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capture_job: Option<bool>,
    /// How long the cleanup job keeps captured changes, in minutes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retention_minutes: Option<u64>,
    /// Minutes the server's clock is ahead of UTC, which commit times are kept in.
    #[serde(skip)]
    pub utc_offset_minutes: i32,
}

impl ServerInfo {
    /// What stops changes from being read at all.
    pub(crate) fn problems(&self) -> Vec<String> {
        if self.cdc_enabled {
            return Vec::new();
        }
        vec![format!(
            "change data capture is off for database {}, so there are no changes to read; turn it on with EXEC sys.sp_cdc_enable_db (as a sysadmin), then for each table with EXEC sys.sp_cdc_enable_table",
            self.database
        )]
    }

    /// What is worth knowing but does not stop a task.
    pub(crate) fn warnings(&self) -> Vec<String> {
        let mut out = Vec::new();
        // Azure SQL Database runs capture without an Agent.
        if self.cdc_enabled && self.engine_edition != 5 {
            if self.agent_running == Some(false) {
                out.push(
                    "SQL Server Agent is not running, so change data capture is not reading the log: no change arrives until it runs"
                        .to_string(),
                );
            } else if self.capture_job == Some(false) {
                out.push(format!(
                    "database {} has no capture job, so change data capture is not reading the log; add it with EXEC sys.sp_cdc_add_job @job_type = N'capture'",
                    self.database
                ));
            }
        }
        if let Some(minutes) = self.retention_minutes.filter(|m| *m > 0) {
            out.push(format!(
                "SQL Server keeps captured changes for {:.1} days (the cleanup job's retention): a task stopped for longer than that must be reset and copy every table again",
                minutes as f64 / 1440.0
            ));
        }
        out
    }
}

/// One capture instance of a table: what change data capture records for it
/// from `start_lsn` on.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Instance {
    pub name: String,
    /// The oldest change it still keeps; where it began, until the cleanup job
    /// moves it on.
    pub start_lsn: String,
    /// The columns it captures, in its change table's order.
    pub columns: Vec<String>,
    /// Whether it is limited to a role this user is not in.
    pub gated: bool,
}

/// A source table as the catalog describes it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TableInfo {
    pub name: TableName,
    /// sys.objects type: U for a table, V for a view.
    pub kind: String,
    /// Every column and the type SQL Server declares it with, in table order.
    pub columns: Vec<(String, String)>,
    pub primary_key: Vec<String>,
    /// A unique index of NOT NULL columns with no filter, for a table with no
    /// primary key.
    pub unique_key: Vec<String>,
    /// Its capture instances, oldest first.
    pub instances: Vec<Instance>,
    /// Instances this user may not read: limited to a role it is not in.
    pub gated: Vec<String>,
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

    /// The columns replication keeps, in table order: those a capture instance
    /// captures and Duckle can read. A copy takes these and no others, so a
    /// target never holds a value capture would leave behind.
    pub fn kept(&self) -> Vec<(String, String)> {
        self.columns
            .iter()
            .filter(|(c, ty)| readable(ty) && self.instances.iter().any(|i| i.columns.contains(c)))
            .cloned()
            .collect()
    }

    pub fn shape(&self) -> TableShape {
        TableShape { columns: self.kept(), key: self.key() }
    }
}

/// What makes a table impossible to replicate, as a sentence. `needs_key` is
/// whether any target is a mirror, which matches rows by key.
pub(crate) fn table_problems(info: &TableInfo, needs_key: bool) -> Vec<String> {
    let name = &info.name;
    let mut out = Vec::new();
    if info.kind.trim() != "U" {
        out.push(format!("{name} is not a table (a view, or another kind of object), so it has no change log"));
        return out;
    }
    for g in &info.gated {
        out.push(format!(
            "this user may not read capture instance {g} of {name}: it is limited to a role (EXEC sys.sp_cdc_help_change_data_capture names it); add the user to it"
        ));
    }
    if info.instances.is_empty() {
        if info.gated.is_empty() {
            out.push(format!(
                "change data capture is off for {name}; turn it on with EXEC sys.sp_cdc_enable_table @source_schema = {}, @source_name = {}, @role_name = NULL",
                nstr(&name.schema),
                nstr(&name.table)
            ));
        }
        return out;
    }
    let key = info.key();
    if needs_key && key.is_empty() {
        out.push(format!(
            "{name} has no primary key or unique key of NOT NULL columns, which a mirror target matches rows on. Add one, or use a history target"
        ));
    }
    for i in &info.instances {
        let missing: Vec<&String> = key.iter().filter(|k| !i.columns.contains(k)).collect();
        if needs_key && !missing.is_empty() {
            out.push(format!(
                "capture instance {} of {name} does not capture its key ({}), so a change cannot be matched to its row; make the instance again capturing it",
                i.name,
                missing.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")
            ));
        }
    }
    if info.kept().is_empty() {
        out.push(format!("{name}: change data capture records no column Duckle can read, so there is nothing to replicate"));
    }
    for (c, _) in &info.columns {
        if c.starts_with("_duckle_") {
            out.push(format!("{name} has a column {c}, a name replication uses for its own columns"));
        }
    }
    out
}

/// What is worth knowing about a table but does not stop it: columns that are
/// not replicated, and why.
pub(crate) fn table_warnings(info: &TableInfo) -> Vec<String> {
    let name = &info.name;
    let mut out = Vec::new();
    let uncaptured: Vec<&str> = info
        .columns
        .iter()
        .filter(|(c, ty)| readable(ty) && !info.instances.iter().any(|i| i.columns.contains(c)))
        .map(|(c, _)| c.as_str())
        .collect();
    if !info.instances.is_empty() && !uncaptured.is_empty() {
        let next = format!("{}_{}_{}", name.schema, name.table, info.instances.len() + 1);
        out.push(format!(
            "{name}: {} not captured by change data capture, so not replicated. To replicate {}, make a new capture instance for the table (it may have two at a time): EXEC sys.sp_cdc_enable_table @source_schema = {}, @source_name = {}, @role_name = NULL, @capture_instance = {}",
            if uncaptured.len() == 1 { format!("column {} is", uncaptured[0]) } else { format!("columns {} are", uncaptured.join(", ")) },
            if uncaptured.len() == 1 { "it" } else { "them" },
            nstr(&name.schema),
            nstr(&name.table),
            nstr(&next)
        ));
    }
    for (c, ty) in &info.columns {
        if !readable(ty) {
            out.push(format!("{name}: column {c} is {ty}, which Duckle cannot read from SQL Server, so it is not replicated"));
        }
    }
    out
}

/// The part of one table's changes one capture instance is read for: (lo, hi].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Segment {
    pub instance: String,
    pub columns: Vec<String>,
    pub lo: String,
    pub hi: String,
}

/// Which capture instance reads which part of (from, to] for one table, in
/// order. `current` is the instance the table was read from last, None for a
/// table not read yet; `instances` are oldest first. An instance takes over
/// from the one before it where it starts: the older one goes on recording
/// changes after that, but not those to the columns only the newer captures.
///
/// Refused, rather than read with changes missing: a position older than the
/// oldest change the instance keeps, and an instance dropped before every
/// change in it was read.
pub(crate) fn plan(
    table: &TableName,
    current: Option<&str>,
    instances: &[Instance],
    from: &str,
    to: &str,
) -> Result<Vec<Segment>, String> {
    if instances.is_empty() {
        return Err(format!(
            "change data capture was turned off for {table}, so its changes after {from}, where this task last read, were not captured. Turn it on again and reset the task"
        ));
    }
    let covering = instances.iter().rposition(|i| i.start_lsn.as_str() <= from);
    let first = match current {
        Some(name) => match instances.iter().position(|i| i.name == name) {
            Some(k) if instances[k].start_lsn.as_str() > from => {
                return Err(format!(
                    "the changes to {table} after {from}, where this task last read, were cleaned up before it read them (capture instance {name} now keeps them from {}). Reset the task to start again from a fresh copy of every table, and keep changes longer (the cleanup job's retention) than the task may be stopped for",
                    instances[k].start_lsn
                ))
            }
            Some(k) => k,
            None => covering.ok_or_else(|| {
                format!(
                    "capture instance {name}, which {table} was read from, was dropped before every change in it was read (the oldest left starts at {}). Reset the task to start again from a fresh copy of every table",
                    instances[0].start_lsn
                )
            })?,
        },
        // Not read yet: its copy is taken after this, so where it starts is enough.
        None => covering.unwrap_or(0),
    };
    let mut out = Vec::new();
    for j in first..instances.len() {
        let lo = if j == first { from } else { std::cmp::max(from, instances[j].start_lsn.as_str()) };
        let hi = match instances.get(j + 1) {
            Some(next) => std::cmp::min(to, next.start_lsn.as_str()),
            None => to,
        };
        if lo < hi {
            out.push(Segment {
                instance: instances[j].name.clone(),
                columns: instances[j].columns.clone(),
                lo: lo.to_string(),
                hi: hi.to_string(),
            });
        }
    }
    Ok(out)
}

/// The instance a table is read from once everything up to `at` is read: the
/// newest one that had started by then, and never one older than `current`.
/// None while no instance has started yet: a table whose capture began after
/// the task's position is read from its first instance's start, and holds no
/// instance until then, or the next pass would take that for changes lost.
pub(crate) fn reading_at(current: Option<&str>, instances: &[Instance], at: &str) -> Option<String> {
    let floor = current.and_then(|c| instances.iter().position(|i| i.name == c));
    let started = instances.iter().rposition(|i| i.start_lsn.as_str() <= at);
    let k = match (floor, started) {
        (Some(f), Some(s)) => f.max(s),
        (f, s) => f.or(s)?,
    };
    Some(instances[k].name.clone())
}

/// A change row as read from a change table.
struct Raw {
    lsn: String,
    seqval: String,
    /// 1 delete, 2 insert, 3 the row before an update, 4 the row after it.
    op: i32,
    table: TableName,
    columns: Arc<Vec<String>>,
    values: Vec<JsonValue>,
}

/// Turn change rows, in commit order, into each transaction's changes: an
/// update's row before and row after become one change.
fn transactions(rows: Vec<Raw>) -> Vec<(String, Vec<Change>)> {
    let mut out: Vec<(String, Vec<Change>)> = Vec::new();
    let mut before: Option<Raw> = None;
    for r in rows {
        if out.last().map(|(l, _)| l != &r.lsn).unwrap_or(true) {
            out.push((r.lsn.clone(), Vec::new()));
        }
        let held = &mut out.last_mut().expect("pushed above").1;
        match r.op {
            3 => {
                before = Some(r);
                continue;
            }
            4 => {
                let b = before
                    .take()
                    .filter(|b| b.seqval == r.seqval && b.table == r.table)
                    .map(|b| b.values);
                held.push(Change::Row { table: r.table, op: Op::Update, columns: r.columns, before: b, after: Some(r.values) });
            }
            1 => held.push(Change::Row { table: r.table, op: Op::Delete, columns: r.columns, before: Some(r.values), after: None }),
            _ => held.push(Change::Row { table: r.table, op: Op::Insert, columns: r.columns, before: None, after: Some(r.values) }),
        }
        before = None;
    }
    out
}

/// A cell as the text its cast reads: what the first copy writes for it.
fn cell(row: &tiberius::Row, col: &tiberius::Column, i: usize) -> JsonValue {
    match crate::DuckdbEngine::sqlserver_cell_to_json(row, col, i) {
        JsonValue::Null => JsonValue::Null,
        JsonValue::String(s) => JsonValue::String(s),
        other => JsonValue::String(other.to_string()),
    }
}

fn text(row: &tiberius::Row, i: usize) -> Option<String> {
    row.try_get::<&str, _>(i).ok().flatten().map(str::to_string)
}

async fn rows(client: &mut Tds, sql: &str) -> Result<Vec<tiberius::Row>, String> {
    let stream = client.simple_query(sql).await.map_err(|e| e.to_string())?;
    stream.into_first_result().await.map_err(|e| e.to_string())
}

/// What one pass read.
pub(crate) struct Read {
    pub decoded: Decoded,
    /// Bytes of captured changes after what was read, estimated.
    pub left: u64,
    /// The instance each table is read from now.
    pub reading: BTreeMap<String, String>,
    /// What changed about where tables are read from, for the task's events.
    pub notes: Vec<String>,
}

/// The source database, reached over TDS as the first copy reaches it.
pub(crate) struct Source {
    login: Login,
}

impl Source {
    pub(crate) fn new(props: &Map<String, JsonValue>) -> Result<Source, String> {
        Ok(Source { login: Login::from_props(props)? })
    }

    async fn connect(&self) -> Result<Tds, String> {
        let l = &self.login;
        let mut config = tiberius::Config::new();
        config.host(&l.host);
        config.port(l.port);
        config.authentication(tiberius::AuthMethod::sql_server(&l.user, &l.password));
        config.database(&l.database);
        if l.trust_cert {
            config.trust_cert();
        }
        if !l.encrypt {
            config.encryption(tiberius::EncryptionLevel::NotSupported);
        }
        crate::connectors::tds_connect(config, crate::connectors::CONNECT_TIMEOUT).await
    }

    pub(crate) fn server(&self) -> Result<ServerInfo, String> {
        on_own_runtime(async {
            let mut client = self.connect().await?;
            let r = rows(
                &mut client,
                "SELECT CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)), CAST(SERVERPROPERTY('EngineEdition') AS int), \
                 DB_NAME(), CAST(is_cdc_enabled AS int), DATEPART(TZOFFSET, SYSDATETIMEOFFSET()) \
                 FROM sys.databases WHERE database_id = DB_ID()",
            )
            .await?;
            let r = r.first().ok_or("the server did not describe its database")?;
            let mut info = ServerInfo {
                version: text(r, 0).unwrap_or_default(),
                engine_edition: r.try_get::<i32, _>(1).ok().flatten().unwrap_or(0),
                database: text(r, 2).unwrap_or_default(),
                cdc_enabled: r.try_get::<i32, _>(3).ok().flatten() == Some(1),
                utc_offset_minutes: r.try_get::<i32, _>(4).ok().flatten().unwrap_or(0),
                ..ServerInfo::default()
            };
            // Each needs a permission a reader may lack: unknown, then, not a problem.
            if let Ok(a) = rows(&mut client, "SELECT status_desc FROM sys.dm_server_services WHERE servicename LIKE N'SQL Server Agent%'").await {
                info.agent_running = a.first().and_then(|r| text(r, 0)).map(|s| s.eq_ignore_ascii_case("Running"));
            }
            if let Ok(j) = rows(&mut client, "SELECT job_type, CAST(retention AS bigint) FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID()").await {
                info.capture_job = Some(j.iter().any(|r| text(r, 0).is_some_and(|t| t.eq_ignore_ascii_case("capture"))));
                info.retention_minutes = j
                    .iter()
                    .find(|r| text(r, 0).is_some_and(|t| t.eq_ignore_ascii_case("cleanup")))
                    .and_then(|r| r.try_get::<i64, _>(1).ok().flatten())
                    .map(|m| m.max(0) as u64);
            }
            Ok(info)
        })
    }

    /// Describe the task's tables. A table missing from the result does not
    /// exist, or this user cannot see it.
    pub(crate) fn tables(&self, names: &[TableName]) -> Result<Vec<TableInfo>, String> {
        on_own_runtime(async {
            let mut client = self.connect().await?;
            describe(&mut client, names).await
        })
    }

    /// Where a new task starts reading: after every change captured so far,
    /// and never before a table's capture instance began. Every first copy is
    /// taken after this, and what changed since is applied after the copy.
    pub(crate) fn start(&self, infos: &[TableInfo]) -> Result<String, String> {
        let newest = on_own_runtime(async {
            let mut client = self.connect().await?;
            let r = rows(&mut client, "SELECT CONVERT(varchar(22), sys.fn_cdc_get_max_lsn(), 1)").await?;
            Ok(r.first().and_then(|r| text(r, 0)))
        })?;
        // Before the capture job first runs there is no newest change yet.
        let mut at = newest.as_deref().map(lsn_text).transpose()?;
        for i in infos.iter().flat_map(|t| &t.instances) {
            if at.as_deref().is_none_or(|a| i.start_lsn.as_str() > a) {
                at = Some(i.start_lsn.clone());
            }
        }
        at.ok_or_else(|| "no change data capture position to start from: no table here is captured".to_string())
    }

    /// Rows in a table now, for `compare`.
    pub(crate) fn count(&self, table: &TableName) -> Result<u64, String> {
        let sql = format!("SELECT COUNT_BIG(*) FROM {}.{}", bracket(&table.schema), bracket(&table.table));
        on_own_runtime(async {
            let mut client = self.connect().await?;
            let r = rows(&mut client, &sql).await?;
            r.first()
                .and_then(|r| r.try_get::<i64, _>(0).ok().flatten())
                .map(|n| n.max(0) as u64)
                .ok_or_else(|| "no count came back".to_string())
        })
    }

    /// Read whole transactions after `from`, up to the newest change captured,
    /// stopping after the one that takes the batch to `max` changes. `reading`
    /// is the instance each table was read from last.
    pub(crate) fn read(
        &self,
        batch: u64,
        from: &str,
        max: u64,
        shapes: &BTreeMap<TableName, TableShape>,
        reading: &BTreeMap<String, String>,
    ) -> Result<Read, String> {
        let from = lsn_text(from)?;
        on_own_runtime(async {
            let mut client = self.connect().await?;
            let head = rows(
                &mut client,
                "SELECT CONVERT(varchar(22), sys.fn_cdc_get_max_lsn(), 1), DATEPART(TZOFFSET, SYSDATETIMEOFFSET())",
            )
            .await?;
            let offset = head.first().and_then(|r| r.try_get::<i32, _>(1).ok().flatten()).unwrap_or(0);
            let mut out = Read { decoded: Decoded::default(), left: 0, reading: reading.clone(), notes: Vec::new() };
            let Some(to) = head.first().and_then(|r| text(r, 0)) else { return Ok(out) };
            let to = lsn_text(&to)?;
            let names: Vec<TableName> = shapes.keys().cloned().collect();
            let mut instances = instances_of(&mut client, &names).await?;
            for list in instances.values_mut() {
                list.retain(|i| !i.gated);
            }
            // Each table's segments of (from, to]. Every column an instance
            // captures is read: one the task does not know yet is how a column
            // added at the source arrives.
            let mut plans: Vec<(TableName, Vec<Segment>)> = Vec::new();
            for name in &names {
                let mine = instances.get(name).map(Vec::as_slice).unwrap_or_default();
                let current = reading.get(&name.to_string()).map(String::as_str);
                plans.push((name.clone(), plan(name, current, mine, &from, &to)?));
            }
            if to <= from {
                return Ok(out);
            }
            // At most `max` changes, ending on a whole transaction: every change
            // of a transaction shares its commit LSN.
            let union: Vec<String> = plans
                .iter()
                .flat_map(|(_, segs)| segs)
                .map(|s| {
                    format!(
                        "SELECT c.[__$start_lsn] AS l, c.[__$seqval] AS s FROM [cdc].{} AS c \
                         WHERE c.[__$operation] <> 3 AND c.[__$start_lsn] > {} AND c.[__$start_lsn] <= {}",
                        bracket(&format!("{}_CT", s.instance)),
                        lsn_sql(&s.lo),
                        lsn_sql(&s.hi)
                    )
                })
                .collect();
            let mut cut = to.clone();
            if !union.is_empty() {
                let r = rows(
                    &mut client,
                    &format!(
                        "SELECT CONVERT(varchar(22), MAX(x.l), 1), COUNT(*) FROM (SELECT TOP ({max}) u.l FROM ({}) u ORDER BY u.l, u.s) x",
                        union.join(" UNION ALL ")
                    ),
                )
                .await?;
                let taken = r.first().and_then(|r| r.try_get::<i32, _>(1).ok().flatten()).unwrap_or(0) as u64;
                if let Some(last) = r.first().and_then(|r| text(r, 0)).filter(|_| taken >= max) {
                    cut = lsn_text(&last)?;
                }
            }
            // The changes, each table's in commit order, then all of them.
            let mut raw: Vec<Raw> = Vec::new();
            for (name, segs) in &plans {
                for s in segs {
                    let hi = std::cmp::min(s.hi.as_str(), cut.as_str());
                    if s.lo.as_str() >= hi {
                        continue;
                    }
                    let cols = Arc::new(s.columns.clone());
                    let select: Vec<String> = s.columns.iter().map(|c| format!("c.{}", bracket(c))).collect();
                    let sql = format!(
                        "SELECT CONVERT(varchar(22), c.[__$start_lsn], 1), CONVERT(varchar(22), c.[__$seqval], 1), c.[__$operation]{}{} \
                         FROM [cdc].{} AS c WHERE c.[__$start_lsn] > {} AND c.[__$start_lsn] <= {} \
                         ORDER BY c.[__$start_lsn], c.[__$seqval], c.[__$operation]",
                        if select.is_empty() { "" } else { ", " },
                        select.join(", "),
                        bracket(&format!("{}_CT", s.instance)),
                        lsn_sql(&s.lo),
                        lsn_sql(hi)
                    );
                    for r in rows(&mut client, &sql).await.map_err(|e| format!("{name}: {e}"))? {
                        let values = r.columns().iter().enumerate().skip(3).map(|(i, c)| cell(&r, c, i)).collect();
                        raw.push(Raw {
                            lsn: text(&r, 0).unwrap_or_default(),
                            seqval: text(&r, 1).unwrap_or_default(),
                            op: r.try_get::<i32, _>(2).ok().flatten().unwrap_or(0),
                            table: name.clone(),
                            columns: cols.clone(),
                            values,
                        });
                    }
                }
            }
            raw.sort_by(|a, b| (&a.lsn, &a.seqval, a.op).cmp(&(&b.lsn, &b.seqval, b.op)));
            // When and as which transaction each committed.
            let mut commits: BTreeMap<String, (i64, u64)> = BTreeMap::new();
            if !raw.is_empty() {
                let m = rows(
                    &mut client,
                    &format!(
                        "SELECT CONVERT(varchar(22), start_lsn, 1), tran_end_time, CONVERT(varchar(22), tran_id, 1) \
                         FROM cdc.lsn_time_mapping WHERE start_lsn > {} AND start_lsn <= {}",
                        lsn_sql(&from),
                        lsn_sql(&cut)
                    ),
                )
                .await?;
                for r in &m {
                    let Some(lsn) = text(r, 0) else { continue };
                    let micros = r
                        .try_get::<chrono::NaiveDateTime, _>(1)
                        .ok()
                        .flatten()
                        .map(|t| (t - chrono::Duration::minutes(offset.into())).and_utc().timestamp_micros() - PG_EPOCH_SECS * 1_000_000)
                        .unwrap_or(0);
                    let xid = text(r, 2)
                        .map(|t| t.trim_start_matches("0x").to_string())
                        .map(|h| h[h.len().saturating_sub(16)..].to_string())
                        .and_then(|h| u64::from_str_radix(&h, 16).ok())
                        .unwrap_or(0);
                    commits.insert(lsn, (micros, xid));
                }
            }
            let mut seq = 0_u64;
            for (lsn, held) in transactions(raw) {
                let (micros, xid) = commits.get(&lsn).copied().unwrap_or((0, 0));
                out.decoded.first_commit_micros.get_or_insert(micros);
                out.decoded.last_commit_micros = Some(micros);
                commit(&mut out.decoded, &mut seq, batch, held, &Commit { lsn: &lsn, xid, micros }, shapes);
            }
            out.decoded.end_lsn = Some(cut.clone());
            // Where each table is read from now, and what that means.
            for name in &names {
                let mine = instances.get(name).map(Vec::as_slice).unwrap_or_default();
                let key = name.to_string();
                let before = reading.get(&key).cloned();
                let Some(now) = reading_at(before.as_deref(), mine, &cut) else {
                    out.reading.remove(&key);
                    continue;
                };
                if let Some(old) = before.as_ref().filter(|b| **b != now) {
                    let columns = |n: &str| mine.iter().find(|i| i.name == n).map(|i| i.columns.clone());
                    let added: Vec<String> = match (columns(old), columns(&now)) {
                        (Some(had), Some(has)) => has.into_iter().filter(|c| !had.contains(c)).collect(),
                        _ => Vec::new(),
                    };
                    out.notes.push(if added.is_empty() {
                        format!("{name}: now read from capture instance {now}, which took over from {old}")
                    } else {
                        format!(
                            "{name}: now read from capture instance {now}, which also captures {}. What {} held before {now} began was not captured: reload {name} to bring it over",
                            added.join(", "),
                            if added.len() == 1 { "it" } else { "they" }
                        )
                    });
                }
                out.reading.insert(key, now);
            }
            // How much is captured and not read yet: rows past the cut, at the
            // change table's average row size.
            if cut < to {
                for (_, segs) in &plans {
                    for s in segs {
                        let lo = std::cmp::max(s.lo.as_str(), cut.as_str());
                        if lo >= s.hi.as_str() {
                            continue;
                        }
                        let ct = format!("[cdc].{}", bracket(&format!("{}_CT", s.instance)));
                        let r = rows(
                            &mut client,
                            &format!(
                                "SELECT (SELECT COUNT_BIG(*) FROM {ct} WHERE [__$start_lsn] > {} AND [__$start_lsn] <= {}), \
                                 (SELECT SUM(p.rows) FROM sys.partitions p WHERE p.object_id = OBJECT_ID({}) AND p.index_id IN (0, 1)), \
                                 (SELECT SUM(a.used_pages) FROM sys.partitions p JOIN sys.allocation_units a ON a.container_id = p.partition_id \
                                  WHERE p.object_id = OBJECT_ID({}) AND p.index_id IN (0, 1))",
                                lsn_sql(lo),
                                lsn_sql(&s.hi),
                                nstr(&ct),
                                nstr(&ct)
                            ),
                        )
                        .await?;
                        let n = |i: usize| r.first().and_then(|r| r.try_get::<i64, _>(i).ok().flatten()).unwrap_or(0).max(0) as u64;
                        let (unread, total, pages) = (n(0), n(1), n(2));
                        out.left += unread * pages * 8192 / total.max(1);
                    }
                }
            }
            Ok(out)
        })
    }
}

/// The capture instances of the named tables, each table's oldest first, with
/// the columns each captures that Duckle can read: not the CLR types (type 240:
/// geometry, geography, hierarchyid) or sql_variant (98). Where an instance
/// starts is read from cdc.change_tables, which has it from the moment the
/// instance is made: sys.fn_cdc_get_min_lsn is NULL until the log is first
/// scanned for it, and all zeros for an instance this user may not read.
async fn instances_of(client: &mut Tds, names: &[TableName]) -> Result<BTreeMap<TableName, Vec<Instance>>, String> {
    let found = rows(
        client,
        "SELECT s.name, t.name, ct.capture_instance, CONVERT(varchar(22), ct.start_lsn, 1), \
         CASE WHEN col.system_type_id IN (240, 98) THEN NULL ELSE cc.column_name END, \
         CASE WHEN sys.fn_cdc_get_min_lsn(ct.capture_instance) = 0x00000000000000000000 THEN 1 ELSE 0 END \
         FROM cdc.change_tables ct JOIN sys.tables t ON t.object_id = ct.source_object_id \
         JOIN sys.schemas s ON s.schema_id = t.schema_id \
         JOIN cdc.captured_columns cc ON cc.object_id = ct.object_id \
         JOIN sys.columns col ON col.object_id = ct.source_object_id AND col.column_id = cc.column_id \
         ORDER BY s.name, t.name, ct.create_date, ct.capture_instance, cc.column_ordinal",
    )
    .await?;
    let mut out: BTreeMap<TableName, Vec<Instance>> = BTreeMap::new();
    for r in &found {
        let (Some(schema), Some(table), Some(instance)) = (text(r, 0), text(r, 1), text(r, 2)) else { continue };
        let name = TableName { schema, table };
        if !names.contains(&name) {
            continue;
        }
        // A start can be NULL, and no change is read from such an instance;
        // one that is there is checked like every LSN a query is given.
        let Some(start) = text(r, 3) else { continue };
        let start = lsn_text(&start)?;
        let gated = r.try_get::<i32, _>(5).ok().flatten() == Some(1);
        let list = out.entry(name).or_default();
        let column = text(r, 4);
        match list.iter_mut().find(|i| i.name == instance) {
            Some(i) => i.columns.extend(column),
            None => list.push(Instance { name: instance, start_lsn: start, columns: column.into_iter().collect(), gated }),
        }
    }
    Ok(out)
}

/// Kind, columns, keys and capture instances of the named tables.
async fn describe(client: &mut Tds, names: &[TableName]) -> Result<Vec<TableInfo>, String> {
    // With capture off for the database there is no cdc schema to look in.
    let captured = match instances_of(client, names).await {
        Ok(found) => found,
        Err(e) if e.contains("Invalid object name 'cdc.change_tables'") => BTreeMap::new(),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for name in names {
        let object = format!("{}.{}", bracket(&name.schema), bracket(&name.table));
        let kind = rows(
            client,
            &format!(
                "SELECT o.type FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id WHERE s.name = {} AND o.name = {}",
                nstr(&name.schema),
                nstr(&name.table)
            ),
        )
        .await?;
        let Some(kind) = kind.first().and_then(|r| text(r, 0)) else { continue };
        let columns = crate::sqlserver_cdc::declared_columns(client, &format!("SELECT * FROM {object}")).await?;
        let keys = rows(
            client,
            &format!(
                "SELECT i.name, CAST(i.is_primary_key AS int), c.name, CAST(c.is_nullable AS int), CAST(i.has_filter AS int) \
                 FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id \
                 JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id \
                 WHERE i.object_id = OBJECT_ID({}) AND i.is_unique = 1 AND i.is_disabled = 0 AND ic.is_included_column = 0 \
                 ORDER BY i.is_primary_key DESC, i.index_id, ic.key_ordinal",
                nstr(&object)
            ),
        )
        .await?;
        // Index name -> its columns, and whether it can stand for a primary key.
        let mut indexes: Vec<(String, bool, Vec<String>, bool)> = Vec::new();
        for r in &keys {
            let (Some(index), Some(column)) = (text(r, 0), text(r, 2)) else { continue };
            let primary = r.try_get::<i32, _>(1).ok().flatten() == Some(1);
            let usable = r.try_get::<i32, _>(3).ok().flatten() == Some(0) && r.try_get::<i32, _>(4).ok().flatten() == Some(0);
            match indexes.iter_mut().find(|i| i.0 == index) {
                Some(i) => {
                    i.2.push(column);
                    i.3 &= usable;
                }
                None => indexes.push((index, primary, vec![column], usable)),
            }
        }
        let primary_key = indexes.iter().find(|i| i.1).map(|i| i.2.clone()).unwrap_or_default();
        let unique_key = indexes.iter().find(|i| !i.1 && i.3).map(|i| i.2.clone()).unwrap_or_default();
        let all = captured.get(name).cloned().unwrap_or_default();
        out.push(TableInfo {
            name: name.clone(),
            kind: kind.trim().to_string(),
            columns,
            primary_key,
            unique_key,
            gated: all.iter().filter(|i| i.gated).map(|i| i.name.clone()).collect(),
            instances: all.into_iter().filter(|i| !i.gated).collect(),
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn name(t: &str) -> TableName {
        TableName::parse(t).unwrap()
    }

    fn instance(n: &str, start: &str, columns: &[&str]) -> Instance {
        Instance { name: n.into(), start_lsn: start.into(), columns: columns.iter().map(|c| c.to_string()).collect(), gated: false }
    }

    const L1: &str = "0x00000010000000100001";
    const L2: &str = "0x00000020000000200001";
    const L3: &str = "0x00000030000000300001";
    const L4: &str = "0x00000040000000400001";

    #[test]
    fn the_login_is_read_as_the_copy_reads_it() {
        let props = |v: JsonValue| v.as_object().unwrap().clone();
        let l = Login::from_props(&props(json!({"host": "db", "port": 51433, "database": "sales", "user": "u", "password": " p ", "trustCert": true})))
            .unwrap();
        assert_eq!((l.host.as_str(), l.port, l.database.as_str(), l.password.as_str()), ("db", 51433, "sales", " p "));
        assert!(l.trust_cert && l.encrypt, "encrypted unless told otherwise, as the node is");
        // The node reads a port only as a number; a string one would send the
        // copy and capture to different servers.
        let l = Login::from_props(&props(json!({"host": "db", "port": "51433", "database": "sales", "user": "u"}))).unwrap();
        assert_eq!(l.port, 1433);
        let e = Login::from_props(&props(json!({"host": "db", "user": "u"}))).err().unwrap();
        assert!(e.contains("database"), "{e}");
        assert!(Login::from_props(&props(json!({"host": "db", "database": "sales"}))).is_err(), "the node needs a user too");
    }

    #[test]
    fn an_lsn_is_kept_as_sql_server_writes_it() {
        assert_eq!(lsn_text("0x0000002b000004480004").unwrap(), "0x0000002B000004480004");
        assert_eq!(lsn_text("0000002B000004480004").unwrap(), "0x0000002B000004480004");
        for bad in ["0x12", "0x0000002B00000448000G", "x'; DROP TABLE t; --"] {
            assert!(lsn_text(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_newer_instance_takes_over_where_it_starts() {
        let t = name("dbo.t");
        let both = [instance("dbo_t", L1, &["id", "note"]), instance("dbo_t_2", L3, &["id", "note", "qty"])];
        let segs = plan(&t, Some("dbo_t"), &both, L2, L4).unwrap();
        assert_eq!(
            segs.iter().map(|s| (s.instance.as_str(), s.lo.as_str(), s.hi.as_str())).collect::<Vec<_>>(),
            [("dbo_t", L2, L3), ("dbo_t_2", L3, L4)],
            "the older up to where the newer starts, then only the newer: nothing read twice"
        );
        assert_eq!(reading_at(Some("dbo_t"), &both, L2).as_deref(), Some("dbo_t"));
        assert_eq!(reading_at(Some("dbo_t"), &both, L4).as_deref(), Some("dbo_t_2"));
        // Once past its start, the older one is not read again.
        let segs = plan(&t, Some("dbo_t_2"), &both, L3, L4).unwrap();
        assert_eq!(segs.iter().map(|s| s.instance.as_str()).collect::<Vec<_>>(), ["dbo_t_2"]);
    }

    #[test]
    fn a_position_the_cleanup_job_passed_is_refused() {
        let t = name("dbo.t");
        let cleaned = [instance("dbo_t", L3, &["id"])];
        let e = plan(&t, Some("dbo_t"), &cleaned, L2, L4).unwrap_err();
        assert!(e.contains("cleaned up") && e.contains("Reset"), "{e}");
        assert!(plan(&t, Some("dbo_t"), &cleaned, L3, L4).is_ok(), "nothing after the position was removed");
    }

    #[test]
    fn a_dropped_instance_is_refused_only_with_changes_unread_in_it() {
        let t = name("dbo.t");
        let left = [instance("dbo_t_2", L3, &["id"])];
        let e = plan(&t, Some("dbo_t"), &left, L2, L4).unwrap_err();
        assert!(e.contains("dropped") && e.contains("dbo_t"), "{e}");
        let segs = plan(&t, Some("dbo_t"), &left, L3, L4).unwrap();
        assert_eq!(segs.len(), 1, "read past where the newer starts: it holds everything after");
        assert!(plan(&t, Some("dbo_t"), &[], L2, L4).unwrap_err().contains("turned off"));
    }

    #[test]
    fn a_table_whose_capture_began_later_is_read_from_its_start() {
        let t = name("dbo.t");
        let later = [instance("dbo_t", L3, &["id"])];
        let segs = plan(&t, None, &later, L2, L4).unwrap();
        assert_eq!((segs[0].lo.as_str(), segs[0].hi.as_str()), (L2, L4));
        // No instance is held until it has started, or the next pass would take
        // its start for changes cleaned up.
        assert_eq!(reading_at(None, &later, L2), None);
        assert_eq!(reading_at(None, &later, L4).as_deref(), Some("dbo_t"));
    }

    fn raw(lsn: &str, seqval: &str, op: i32, table: &str, values: &[&str]) -> Raw {
        Raw {
            lsn: lsn.into(),
            seqval: seqval.into(),
            op,
            table: name(table),
            columns: Arc::new(vec!["code".into(), "v".into()]),
            values: values.iter().map(|v| json!(v)).collect(),
        }
    }

    #[test]
    fn an_update_is_its_row_before_and_after_and_a_moved_key_is_moved() {
        let rows = vec![
            raw(L1, "s1", 3, "dbo.u", &["a", "1"]),
            raw(L1, "s1", 4, "dbo.u", &["b", "1"]),
            raw(L1, "s2", 3, "dbo.u", &["c", "1"]),
            raw(L1, "s2", 4, "dbo.u", &["c", "2"]),
            raw(L2, "s3", 1, "dbo.u", &["b", "1"]),
            raw(L2, "s4", 2, "dbo.u", &["d", "5"]),
        ];
        let txs = transactions(rows);
        assert_eq!(txs.iter().map(|(l, c)| (l.as_str(), c.len())).collect::<Vec<_>>(), [(L1, 2), (L2, 2)]);
        let shapes = BTreeMap::from([(
            name("dbo.u"),
            TableShape { columns: vec![("code".into(), "varchar(10)".into()), ("v".into(), "int".into())], key: vec!["code".into()] },
        )]);
        let mut out = Decoded::default();
        let mut seq = 0;
        for (lsn, held) in txs {
            commit(&mut out, &mut seq, 7, held, &Commit { lsn: &lsn, xid: 1, micros: 0 }, &shapes);
        }
        let ops: Vec<(String, String)> = out.tables[&name("dbo.u")]
            .rows
            .iter()
            .map(|r| serde_json::from_str::<JsonValue>(r).unwrap())
            .map(|r| (r["_duckle_op"].as_str().unwrap().to_string(), r["code"].as_str().unwrap().to_string()))
            .collect();
        let want = [("delete", "a"), ("update", "b"), ("update", "c"), ("delete", "b"), ("insert", "d")];
        assert_eq!(ops, want.map(|(o, c)| (o.to_string(), c.to_string())), "a key changed by an update leaves no row behind under the old one");
    }

    #[test]
    fn a_change_is_typed_as_the_first_copy_types_it() {
        assert_eq!(typed("\"p\"", "decimal(10,2)"), "CAST(\"p\" AS DECIMAL(10,2))");
        assert_eq!(typed("\"n\"", "tinyint"), "CAST(\"n\" AS UTINYINT)");
        assert_eq!(typed("\"b\"", "varbinary(max)"), "from_base64(\"b\")");
        assert_eq!(typed("\"s\"", "nvarchar(40)"), "\"s\"");
        for (declared, pg) in [
            ("tinyint", "bigint"),
            ("int", "integer"),
            ("decimal(10,2)", "numeric(10,2)"),
            ("money", "numeric(19,4)"),
            ("datetime2(3)", "timestamp"),
            ("datetimeoffset(7)", "timestamptz"),
            ("uniqueidentifier", "uuid"),
            ("varbinary(16)", "bytea"),
            ("nvarchar(40)", "varchar"),
        ] {
            assert_eq!(pg_type(declared), pg, "{declared}");
        }
    }

    fn table(columns: &[(&str, &str)], key: &[&str], instances: Vec<Instance>) -> TableInfo {
        TableInfo {
            name: name("dbo.t"),
            kind: "U".into(),
            columns: columns.iter().map(|(c, t)| (c.to_string(), t.to_string())).collect(),
            primary_key: key.iter().map(|c| c.to_string()).collect(),
            unique_key: Vec::new(),
            instances,
            gated: Vec::new(),
        }
    }

    #[test]
    fn only_what_capture_records_is_replicated_and_the_rest_is_named() {
        let t = table(
            &[("id", "int"), ("note", "nvarchar(20)"), ("qty", "int"), ("spot", "geography")],
            &["id"],
            vec![instance("dbo_t", L1, &["id", "note"])],
        );
        assert_eq!(t.kept().iter().map(|(c, _)| c.as_str()).collect::<Vec<_>>(), ["id", "note"]);
        assert!(table_problems(&t, true).is_empty());
        let w = table_warnings(&t).join(" | ");
        assert!(w.contains("column qty is not captured") && w.contains("@capture_instance = N'dbo_t_2'"), "{w}");
        assert!(w.contains("spot is geography") && !w.contains("spot is not captured"), "{w}");
        let keyless = table(&[("id", "int"), ("note", "nvarchar(20)")], &["id"], vec![instance("dbo_t", L1, &["note"])]);
        assert!(table_problems(&keyless, true).join(" ").contains("does not capture its key (id)"));
        assert!(table_problems(&keyless, false).is_empty(), "a history target matches no rows");
        let off = table(&[("id", "int")], &["id"], Vec::new());
        assert!(table_problems(&off, true)[0].contains("sp_cdc_enable_table @source_schema = N'dbo', @source_name = N't'"));
    }

    #[test]
    fn a_table_whose_every_instance_is_gated_is_not_called_uncaptured() {
        let mut t = table(&[("id", "int")], &["id"], Vec::new());
        t.gated = vec!["dbo_t".into()];
        let p = table_problems(&t, true).join(" | ");
        assert!(p.contains("may not read capture instance dbo_t") && !p.contains("is off"), "{p}");
    }

    #[test]
    fn a_server_not_capturing_says_so() {
        let mut s = ServerInfo { database: "sales".into(), cdc_enabled: false, ..ServerInfo::default() };
        assert!(s.problems()[0].contains("sp_cdc_enable_db"));
        s.cdc_enabled = true;
        s.agent_running = Some(false);
        s.retention_minutes = Some(4320);
        let w = s.warnings().join(" | ");
        assert!(w.contains("Agent is not running") && w.contains("3.0 days"), "{w}");
        s.engine_edition = 5;
        assert!(!s.warnings().join(" ").contains("Agent"), "Azure SQL Database captures without one");
    }
}
