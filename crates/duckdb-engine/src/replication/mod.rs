//! Duckle Replication: keeps tables in other databases in step with a source
//! database by reading the source's change log, the way a database replica
//! does, instead of querying its tables again and again.
//!
//! A task reads its source's log once for all of its tables, stores what it
//! read as a batch - a Parquet file per table and a manifest with each file's
//! SHA-256 - and applies every batch, in order, to each of its targets
//! through the same sinks pipelines write with. See `cycle` for the order of
//! operations that makes it safe to stop anywhere.
//!
//! Layout, under the workspace:
//!
//! ```text
//! replications/<task>.json                     the definition (no secrets)
//! .duckle/replication/<task>/capture.json      where capture has read to
//! .duckle/replication/<task>/target-<t>.json   what each target has applied
//! .duckle/replication/<task>/status.json       the running process's last word
//! .duckle/replication/<task>/control.json      stop and reload requests
//! .duckle/replication/<task>/events.jsonl      what happened, one line each
//! .duckle/replication/<task>/changes/<seq>/    the stored batches
//! ```

mod apply;
mod bucket;
pub mod cycle;
mod mysql;
mod oracle;
mod pg;
mod sql_util;
mod sqlserver;
pub mod state;
pub mod status;
pub mod store;
pub mod task;
mod verify;

pub use cycle::{compare, remove, request_reload, request_stop, reset, Comparison, CycleReport, Replicator, Resolver};
pub use mysql::ServerInfo as MysqlServerInfo;
pub use oracle::ServerInfo as OracleServerInfo;
pub use pg::{Counts, ServerInfo};
pub use sqlserver::ServerInfo as SqlserverServerInfo;
pub use status::{list, status, TableStatus, TargetStatus, TaskStatus};
pub use task::{InitialLoad, Issue, Mode, Options, Severity, SourceSpec, TableName, TargetSpec, Task};
pub use verify::{request_repair, verify, Verification};

/// Whether a task can be started: its definition loads and has no errors.
pub fn check(workspace: &std::path::Path, name: &str) -> Result<Vec<Issue>, String> {
    let t = task::load(workspace, name)?;
    Ok(task::validate(&t))
}

/// One task as a console, the desktop or an agent is shown it: where it
/// stands, its definition with every plain-text secret masked, and its
/// latest events.
pub fn view(workspace: &std::path::Path, name: &str) -> Result<serde_json::Value, String> {
    let status = status(workspace, name)?;
    let definition = task::load(workspace, name).ok().map(|t| task::masked(&t));
    let events = state::read_events(workspace, name, 100);
    Ok(serde_json::json!({ "status": status, "definition": definition, "events": events }))
}

/// Create or replace a definition someone edited from what [`view`] showed
/// them. A `***` in place of a secret keeps the saved value, so a definition
/// can be edited without anyone seeing, or retyping, its password.
pub fn save_edited(workspace: &std::path::Path, definition: &serde_json::Value, by: &str) -> Result<serde_json::Value, String> {
    let mut t: Task = serde_json::from_value(definition.clone())
        .map_err(|e| format!("not a replication task definition: {e}"))?;
    let saved = task::load(workspace, &t.name).ok();
    task::unmask(&mut t, saved.as_ref())?;
    let warnings = task::validate(&t);
    let path = task::save(workspace, &t)?;
    let what = if saved.is_some() { "definition changed" } else { "definition created" };
    state::record_event(workspace, &t.name, "definition", by, what);
    Ok(serde_json::json!({ "saved": path, "task": t.name, "warnings": warnings }))
}

/// Check a task against its source without changing anything there: the
/// server logs what replication reads (logical decoding, a MySQL binary log
/// in ROW format, or SQL Server's change data capture), every table exists and
/// can be replicated, and a PostgreSQL slot (if there is one) is healthy.
/// `task` must be resolved.
pub fn validate_live(engine: &crate::DuckdbEngine, task: &Task) -> Result<LiveCheck, String> {
    let mut check = validate_live_unscrubbed(engine, task).map_err(|e| task.scrub(&e))?;
    for line in check.problems.iter_mut().chain(check.warnings.iter_mut()) {
        *line = task.scrub(line);
    }
    Ok(check)
}

fn validate_live_unscrubbed(engine: &crate::DuckdbEngine, task: &Task) -> Result<LiveCheck, String> {
    if task.mysql_source() {
        return validate_live_mysql(engine, task);
    }
    if task.sqlserver_source() {
        return validate_live_sqlserver(task);
    }
    if task.oracle_source() {
        return validate_live_oracle(task);
    }
    let owns = task.source.publication.as_deref().map(str::trim).unwrap_or("").is_empty();
    let source = pg::Source::new(engine, &task.source.properties, task.slot(), task.publication(), owns)?;
    let server = source.server()?;
    let mut problems = Vec::new();
    let mut warnings = Vec::new();
    if server.wal_level != "logical" {
        problems.push(format!(
            "wal_level is '{}'; reading changes needs 'logical' (ALTER SYSTEM SET wal_level = logical, then restart PostgreSQL)",
            server.wal_level
        ));
    }
    if !server.can_replicate {
        warnings.push(
            "the user is neither a superuser nor has REPLICATION; making the slot may be refused (managed services grant it through a role such as rds_replication)"
                .to_string(),
        );
    }
    let names = task.tables();
    let infos = source.tables(&names)?;
    for n in &names {
        if !infos.iter().any(|i| &i.name == n) {
            problems.push(format!("{n} was not found at the source (or is not visible to this user)"));
        }
    }
    let needs_key = task.targets.iter().any(|t| t.mode == Mode::Mirror);
    for i in &infos {
        problems.extend(pg::table_problems(i, needs_key));
        warnings.extend(pg::table_warnings(i));
    }
    let slot = source.slot_state()?;
    match &slot {
        Some(s) if s.plugin != "pgoutput" => problems.push(format!("slot {} decodes with '{}'", task.slot(), s.plugin)),
        Some(s) if !s.same_database => problems.push(format!("slot {} belongs to another database", task.slot())),
        Some(s) if s.wal_status == "lost" => problems.push(format!("slot {} lost the log it was holding; reset the task", task.slot())),
        None if server.used_slots >= server.max_slots => problems.push(format!(
            "every replication slot is in use ({} of max_replication_slots {}); free one or raise the limit",
            server.used_slots, server.max_slots
        )),
        _ => {}
    }
    Ok(LiveCheck {
        summary: format!(
            "PostgreSQL {}, wal_level {}, slots {}/{}",
            server.version_num, server.wal_level, server.used_slots, server.max_slots
        ),
        server: SourceServer::Postgres(server),
        tables: infos.iter().map(|i| (i.name.to_string(), i.key())).collect(),
        slot_exists: slot.is_some(),
        lag_bytes: slot.map(|s| s.lag_bytes).unwrap_or(0),
        problems,
        warnings,
    })
}

fn validate_live_mysql(engine: &crate::DuckdbEngine, task: &Task) -> Result<LiveCheck, String> {
    let source = mysql::Source::new(&task.source.properties, &task.name)?;
    let server = source.server()?;
    let mut problems = server.problems();
    let warnings = server.warnings();
    if let Err(e) = source.log_end() {
        problems.push(format!(
            "the binary log's position could not be read ({e}): the user needs REPLICATION CLIENT, and REPLICATION SLAVE to read the log"
        ));
    }
    let names = task.tables();
    let infos = source.tables(&names)?;
    for n in &names {
        if !infos.iter().any(|i| &i.name == n) {
            problems.push(format!("{n} was not found at the source (or is not visible to this user)"));
        }
    }
    let needs_key = task.targets.iter().any(|t| t.mode == Mode::Mirror);
    for i in &infos {
        problems.extend(mysql::table_problems(i, needs_key));
    }
    if infos.iter().any(|i| i.columns.iter().any(|c| c.data_type == "timestamp")) {
        problems.extend(mysql::check_zone(engine, &server.time_zone).err());
    }
    Ok(LiveCheck {
        summary: format!(
            "MySQL {}, binlog_format {}, binlog_row_image {}, binlog_row_metadata {}",
            server.version, server.binlog_format, server.binlog_row_image, server.binlog_row_metadata
        ),
        server: SourceServer::Mysql(server),
        tables: infos.iter().map(|i| (i.name.to_string(), i.key())).collect(),
        slot_exists: false,
        lag_bytes: 0,
        problems,
        warnings,
    })
}

fn validate_live_sqlserver(task: &Task) -> Result<LiveCheck, String> {
    let source = sqlserver::Source::new(&task.source.properties)?;
    let server = source.server()?;
    let mut problems = server.problems();
    let mut warnings = server.warnings();
    let names = task.tables();
    let infos = source.tables(&names)?;
    for n in &names {
        if !infos.iter().any(|i| &i.name == n) {
            problems.push(format!("{n} was not found at the source (or is not visible to this user)"));
        }
    }
    // With capture off for the database, that is the one thing to fix first.
    if server.cdc_enabled {
        let needs_key = task.targets.iter().any(|t| t.mode == Mode::Mirror);
        for i in &infos {
            problems.extend(sqlserver::table_problems(i, needs_key));
            warnings.extend(sqlserver::table_warnings(i));
        }
    }
    Ok(LiveCheck {
        summary: format!(
            "SQL Server {}, change data capture {} for database {}{}",
            server.version,
            if server.cdc_enabled { "on" } else { "off" },
            server.database,
            match server.agent_running {
                Some(true) => ", SQL Server Agent running",
                Some(false) => ", SQL Server Agent stopped",
                None => "",
            }
        ),
        server: SourceServer::Sqlserver(server),
        tables: infos.iter().map(|i| (i.name.to_string(), i.key())).collect(),
        slot_exists: false,
        lag_bytes: 0,
        problems,
        warnings,
    })
}

fn validate_live_oracle(task: &Task) -> Result<LiveCheck, String> {
    let source = oracle::Source::new(&task.source.properties, &task.name)?;
    let server = source.server()?;
    let mut problems = server.problems();
    let mut warnings = server.warnings();
    let names = task.tables();
    let infos = source.tables(&names)?;
    for n in &names {
        if !infos.iter().any(|i| &i.name == n) {
            problems.push(oracle::not_found(n));
        }
    }
    let needs_key = task.targets.iter().any(|t| t.mode == Mode::Mirror);
    for i in &infos {
        problems.extend(oracle::table_problems(i, needs_key));
        warnings.extend(oracle::table_warnings(i, server.force_logging));
    }
    Ok(LiveCheck {
        summary: format!(
            "Oracle {}, {}{}",
            server.version,
            server.container,
            if server.log_mode.is_empty() { String::new() } else { format!(" in {} mode", server.log_mode) }
        ),
        server: SourceServer::Oracle(server),
        tables: infos.iter().map(|i| (i.name.to_string(), i.key())).collect(),
        slot_exists: false,
        lag_bytes: 0,
        problems,
        warnings,
    })
}

/// Start a task in a process of its own that outlives the caller: how a
/// surface that does not stay up - an agent's tool call, the desktop app, the
/// CLI's `start` - runs one. `runner` is a duckle-runner binary; its output
/// goes to `runner.log` in the task's runtime folder. Returns the process id
/// once it holds the task, or what it printed if it stopped first.
pub fn launch(
    runner: &std::path::Path,
    workspace: &std::path::Path,
    name: &str,
    duckdb: Option<&std::path::Path>,
    by: &str,
) -> Result<u32, String> {
    use std::time::{Duration, Instant};
    let t = task::load(workspace, name)?;
    let errs: Vec<String> =
        task::errors(&task::validate(&t)).iter().map(|i| format!("{}: {}", i.field, i.message)).collect();
    if !errs.is_empty() {
        return Err(errs.join("; "));
    }
    if state::is_running(workspace, name) {
        return Err(format!("{name} is already running"));
    }
    state::update_control(workspace, name, by, |c| c.desired = state::Desired::Running)?;
    let dir = state::ensure_runtime_dir(workspace, name)?;
    let log_path = dir.join("runner.log");
    let log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map_err(|e| format!("open {}: {e}", log_path.display()))?;
    let start_len = log.metadata().map(|m| m.len()).unwrap_or(0);
    let mut cmd = std::process::Command::new(runner);
    cmd.arg("replicate").arg("run").arg(name).arg("--workspace").arg(workspace).arg("--by").arg(by);
    if let Some(d) = duckdb {
        cmd.arg("--duckdb").arg(d);
    }
    cmd.stdin(std::process::Stdio::null())
        .stdout(log.try_clone().map_err(|e| e.to_string())?)
        .stderr(log);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        // No console window, and a process group of its own so a Ctrl-C meant
        // for whoever started it does not stop it too.
        cmd.creation_flags(0x0800_0000 | 0x0000_0200);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let mut child = spawn_detached(&mut cmd).map_err(|e| format!("start {}: {e}", runner.display()))?;
    let pid = child.id();
    let said = || {
        let text = std::fs::read(&log_path).unwrap_or_default();
        let from = (start_len as usize).min(text.len());
        String::from_utf8_lossy(&text[from..]).trim().to_string()
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if state::is_running(workspace, name) {
            return Ok(pid);
        }
        if let Ok(Some(status)) = child.try_wait() {
            return Err(format!("the task stopped as soon as it started ({status}): {}", said()));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    Err(format!("the runner had not taken the task after 20 s; its output so far: {}", said()))
}

/// Start a task's process holding nothing of its launcher's but what it is
/// given. Windows hands a new process every handle its parent allows to be
/// shared, and a launcher's standard handles usually allow it: they are the
/// pipes whoever started the launcher reads. A task that kept them made that
/// caller wait for an end of output that came only when the task stopped. So
/// they are made private for the moment of the spawn, under a lock, so that
/// two launches cannot hand one back to each other's child.
#[cfg(windows)]
fn spawn_detached(cmd: &mut std::process::Command) -> std::io::Result<std::process::Child> {
    use std::ffi::c_void;
    const HANDLE_FLAG_INHERIT: u32 = 0x1;
    // STD_INPUT_HANDLE, STD_OUTPUT_HANDLE and STD_ERROR_HANDLE: (DWORD)-10, -11, -12.
    const STANDARD: [u32; 3] = [0xFFFF_FFF6, 0xFFFF_FFF5, 0xFFFF_FFF4];
    extern "system" {
        fn GetStdHandle(which: u32) -> *mut c_void;
        fn GetHandleInformation(handle: *mut c_void, flags: *mut u32) -> i32;
        fn SetHandleInformation(handle: *mut c_void, mask: u32, flags: u32) -> i32;
    }
    static ONE_LAUNCH: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one = ONE_LAUNCH.lock().unwrap_or_else(|e| e.into_inner());
    let mut shared = Vec::new();
    for which in STANDARD {
        // SAFETY: Win32 calls on this process's own standard handles; a null
        // or invalid one is skipped.
        unsafe {
            let h = GetStdHandle(which);
            if h.is_null() || h as isize == -1 {
                continue;
            }
            let mut flags = 0u32;
            if GetHandleInformation(h, &mut flags) != 0
                && flags & HANDLE_FLAG_INHERIT != 0
                && SetHandleInformation(h, HANDLE_FLAG_INHERIT, 0) != 0
            {
                shared.push(h);
            }
        }
    }
    let spawned = cmd.spawn();
    for h in shared {
        // SAFETY: as above, putting back the flag that was there.
        unsafe {
            SetHandleInformation(h, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT);
        }
    }
    spawned
}

/// Elsewhere the child's standard descriptors are replaced by what it is
/// given, and the standard library opens every other one close-on-exec.
#[cfg(not(windows))]
fn spawn_detached(cmd: &mut std::process::Command) -> std::io::Result<std::process::Child> {
    cmd.spawn()
}

/// The source server as `validate_live` found it.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(untagged)]
pub enum SourceServer {
    Postgres(ServerInfo),
    Mysql(MysqlServerInfo),
    Sqlserver(SqlserverServerInfo),
    Oracle(OracleServerInfo),
}

/// What `validate_live` found.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveCheck {
    pub server: SourceServer,
    /// The server in one line, for a person.
    pub summary: String,
    /// Each table found, with the columns rows are matched on.
    pub tables: Vec<(String, Vec<String>)>,
    pub slot_exists: bool,
    pub lag_bytes: u64,
    pub problems: Vec<String>,
    pub warnings: Vec<String>,
}
