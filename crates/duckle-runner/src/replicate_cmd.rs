//! `duckle-runner replicate ...` - Duckle Replication from the command line:
//! keep tables in other databases in step with a PostgreSQL, MySQL or SQL
//! Server database by reading its change log. Every other surface (the web console, MCP tools,
//! the desktop app) reads and writes the same files, and starts a task by
//! running `replicate run` in a process of its own.

use duckle_duckdb_engine::replication::{self, cycle::Resolver, Severity, Task};
use duckle_duckdb_engine::{DuckdbEngine, PipelineDoc};
use serde_json::{json, Value as JsonValue};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

fn usage() -> ExitCode {
    eprintln!(
        "usage: duckle-runner replicate <command> [task] [--workspace DIR] [--duckdb BIN] [--json]\n\
         \n\
         \x20 list                     every task, with where it stands\n\
         \x20 status <task>            one task: capture, each target, each table\n\
         \x20 validate <task>          check the definition and the source, changing nothing\n\
         \x20 run <task>               run it here until stopped (Ctrl-C stops after the batch in flight)\n\
         \x20     --max-cycles N       stop after N passes\n\
         \x20 start <task>             run it in a process of its own, in the background\n\
         \x20 stop <task>              ask a running task to stop after the batch in flight\n\
         \x20 reload <task> --table schema.table [--target NAME]\n\
         \x20                          copy a table again, on one target or all\n\
         \x20 compare <task> [--table schema.table]\n\
         \x20                          row counts at the source and on each target\n\
         \x20 verify <task> [--table schema.table] [--target NAME] [--wait SECONDS]\n\
         \x20                          compare every row by its key; while the task runs, wait up to\n\
         \x20                          SECONDS (60) for it to catch up and look again\n\
         \x20 repair <task> --table schema.table [--target NAME]\n\
         \x20                          rewrite from the source the rows the last verify found\n\
         \x20                          different, between batches, and delete the ones it lacks\n\
         \x20 events <task> [--limit N]\n\
         \x20                          what happened: starts, stops, loads, errors\n\
         \x20 reset <task> --yes       forget everything captured and copy every table afresh\n\
         \x20 remove <task> --yes [--keep-definition]\n\
         \x20                          drop what the task made at the source (a PostgreSQL slot\n\
         \x20                          and publication) and what it kept here\n\
         \n\
         A task is replications/<task>.json in the workspace:\n\
         \n\
         \x20 {{\n\
         \x20   \"name\": \"orders-eu\",\n\
         \x20   \"source\": {{ \"componentId\": \"src.postgres\", \"properties\": {{ \"connectionRef\": \"pg-prod\" }},\n\
         \x20               \"tables\": [\"public.orders\", \"public.customers\"] }},\n\
         \x20   \"targets\": [{{ \"name\": \"eu\", \"componentId\": \"snk.postgres\",\n\
         \x20                \"properties\": {{ \"connectionRef\": \"pg-eu\" }} }}]\n\
         \x20 }}\n\
         \n\
         A MySQL source is \"componentId\": \"src.mysql\", its tables written database.table; the\n\
         server must log rows (binlog_format ROW, binlog_row_image FULL, as MySQL 8 does by default).\n\
         A SQL Server source is \"componentId\": \"src.sqlserver\", its tables written schema.table\n\
         (dbo.orders), with change data capture on for the database and each table.\n\
         An Oracle source is \"componentId\": \"src.oracle\", its tables written schema.table\n\
         (HR.ORDERS), read from the redo with LogMiner: the database in ARCHIVELOG mode and each\n\
         table logging all its columns.\n\
         \n\
         A target applied in another region is given a \"site\", such as \"eu\", and the task a\n\
         store both reach: \"store\": {{ \"url\": \"s3://bucket/prefix\" }} (or gs://, az://, a shared\n\
         folder). Where the source is read, every batch is put there; a runner started with\n\
         DUCKLE_REPLICATION_SITE=eu applies only the eu targets, from the store."
    );
    ExitCode::from(2)
}

#[derive(Default)]
struct Args {
    verb: String,
    task: Option<String>,
    workspace: PathBuf,
    duckdb: Option<PathBuf>,
    json: bool,
    yes: bool,
    keep_definition: bool,
    table: Option<String>,
    target: Option<String>,
    max_cycles: Option<u64>,
    wait: Option<u64>,
    limit: usize,
    by: String,
}

fn parse() -> Result<Args, String> {
    let mut it = std::env::args().skip(2);
    let mut a = Args { workspace: PathBuf::from("."), limit: 50, by: "cli".into(), ..Default::default() };
    a.verb = it.next().ok_or("no command given")?;
    while let Some(arg) = it.next() {
        let mut value = |flag: &str| it.next().ok_or_else(|| format!("{flag} needs a value"));
        match arg.as_str() {
            "--workspace" => a.workspace = PathBuf::from(value("--workspace")?),
            "--duckdb" => a.duckdb = Some(PathBuf::from(value("--duckdb")?)),
            "--json" => a.json = true,
            "--yes" => a.yes = true,
            "--keep-definition" => a.keep_definition = true,
            "--table" => a.table = Some(value("--table")?),
            "--target" => a.target = Some(value("--target")?),
            "--by" => a.by = value("--by")?,
            "--max-cycles" => {
                a.max_cycles = Some(value("--max-cycles")?.parse().map_err(|_| "--max-cycles takes a number")?)
            }
            "--limit" => a.limit = value("--limit")?.parse().map_err(|_| "--limit takes a number")?,
            "--wait" => a.wait = Some(value("--wait")?.parse().map_err(|_| "--wait takes a number of seconds")?),
            other if other.starts_with('-') => return Err(format!("unknown flag {other}")),
            other if a.task.is_none() => a.task = Some(other.to_string()),
            other => return Err(format!("unexpected argument {other}")),
        }
    }
    Ok(a)
}

pub fn run() -> ExitCode {
    let a = match parse() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("duckle-runner replicate: {e}");
            return usage();
        }
    };
    let needs_task = !matches!(a.verb.as_str(), "list");
    if needs_task && a.task.is_none() {
        eprintln!("duckle-runner replicate {}: name the task", a.verb);
        return usage();
    }
    let result = match a.verb.as_str() {
        "list" => list(&a),
        "status" => status(&a),
        "validate" => validate(&a),
        "run" => run_here(&a),
        "start" => start(&a),
        "stop" => stop(&a),
        "reload" => reload(&a),
        "compare" => compare(&a),
        "verify" => verify(&a),
        "repair" => repair(&a),
        "events" => events(&a),
        "reset" => reset(&a),
        "remove" => remove(&a),
        other => {
            eprintln!("duckle-runner replicate: unknown command {other}");
            return usage();
        }
    };
    match result {
        Ok(code) => ExitCode::from(code),
        Err(e) => {
            eprintln!("duckle-runner replicate {}: {e}", a.verb);
            ExitCode::from(2)
        }
    }
}

fn name(a: &Args) -> &str {
    a.task.as_deref().unwrap_or_default()
}

fn print_json(v: &impl serde::Serialize) {
    println!("{}", serde_json::to_string_pretty(v).unwrap_or_default());
}

/// Fill in what a definition refers to - saved connections, secrets.env,
/// `${ENV:...}`, a vault, the workspace - with the same passes a pipeline run
/// takes, by running each property set through them as a pipeline node.
pub fn resolver(workspace: PathBuf) -> Resolver {
    Box::new(move |task: &mut Task| {
        let mut nodes = vec![node("source", &task.source.component_id, &task.source.properties)];
        for t in &task.targets {
            nodes.push(node(&format!("target-{}", t.name), &t.component_id, &t.properties));
        }
        if let Some(s) = &task.store {
            let mut props = serde_json::Map::new();
            props.insert("url".into(), json!(s.url));
            props.insert("storageOptions".into(), JsonValue::Object(s.storage_options.clone()));
            nodes.push(node("store", "replication.store", &props));
        }
        let mut doc: PipelineDoc =
            serde_json::from_value(json!({"nodes": nodes, "edges": []})).map_err(|e| e.to_string())?;
        duckle_secrets::resolve_connection_refs(&workspace, &mut doc.nodes)?;
        crate::apply_env_pass(&mut doc, &workspace, &workspace.join("secrets.env"))?;
        duckle_duckdb_engine::context::apply_workspace_context(&mut doc, &workspace);
        let props = |i: usize| -> serde_json::Map<String, JsonValue> {
            doc.nodes[i].data.properties.as_ref().and_then(|p| p.as_object().cloned()).unwrap_or_default()
        };
        task.source.properties = props(0);
        for (i, t) in task.targets.iter_mut().enumerate() {
            t.properties = props(i + 1);
        }
        if let Some(s) = &mut task.store {
            let p = props(task.targets.len() + 1);
            s.url = p.get("url").and_then(JsonValue::as_str).unwrap_or_default().to_string();
            s.storage_options = p.get("storageOptions").and_then(JsonValue::as_object).cloned().unwrap_or_default();
        }
        Ok(())
    })
}

fn node(id: &str, component: &str, props: &serde_json::Map<String, JsonValue>) -> JsonValue {
    json!({
        "id": id, "type": "source", "position": {"x": 0, "y": 0},
        "data": {"label": id, "componentId": component, "properties": JsonValue::Object(props.clone())}
    })
}

fn engine(a: &Args) -> Result<DuckdbEngine, String> {
    Ok(DuckdbEngine::new(crate::resolve_duckdb(a.duckdb.clone())?))
}

/// The definition, resolved so it can connect.
fn resolved(a: &Args) -> Result<Task, String> {
    let mut t = replication::task::load(&a.workspace, name(a))?;
    resolver(a.workspace.clone())(&mut t)?;
    Ok(t)
}

fn mb(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
}

fn print_status(s: &replication::TaskStatus) {
    let state = if s.running { format!("running ({})", s.phase) } else { "stopped".to_string() };
    let slot = if s.slot.is_empty() { String::new() } else { format!(" slot {}", s.slot) };
    println!("{}  {state}  source {}{slot}", s.name, s.source);
    if let Some(e) = &s.definition_error {
        println!("  definition: {e}");
        return;
    }
    println!(
        "  captured batch {}{}{}; {}{}",
        s.captured_seq,
        s.captured_lsn.as_deref().map(|l| format!(" to {l}")).unwrap_or_default(),
        s.last_commit_ts.as_deref().map(|t| format!(", last commit {t}")).unwrap_or_default(),
        if s.slot.is_empty() {
            format!("{} of log not read yet", mb(s.lag_bytes))
        } else {
            format!("the source keeps {} of log for it", mb(s.lag_bytes))
        },
        if s.lagging { " (over maxLagMb)" } else { "" }
    );
    if let Some(m) = &s.message {
        println!("  {m}");
    }
    if let Some(e) = &s.error {
        println!("  error: {e}");
    }
    for t in &s.targets {
        println!(
            "  target {} ({}, {:?}): applied {}, backlog {}{}",
            t.name,
            t.component,
            t.mode,
            t.applied_seq,
            t.backlog,
            t.latency_seconds.map(|l| format!(", {l:.1} s behind")).unwrap_or_default()
        );
        if let Some(e) = &t.error {
            println!("    error ({} in a row): {e}", t.failures);
        }
        for tb in &t.tables {
            println!(
                "    {:<32} {:<8} {}  +{} ~{} -{}{}",
                tb.table,
                format!("{:?}", tb.phase).to_lowercase(),
                match (tb.loaded_rows, &tb.loaded_at) {
                    (Some(n), _) => format!("copied {n} rows"),
                    (None, Some(_)) => "copied".to_string(),
                    (None, None) => "not copied yet".to_string(),
                },
                tb.inserts,
                tb.updates,
                tb.deletes,
                if tb.truncates > 0 { format!(" truncated {}x", tb.truncates) } else { String::new() }
            );
        }
    }
}

fn list(a: &Args) -> Result<u8, String> {
    let all = replication::list(&a.workspace);
    if a.json {
        print_json(&all);
    } else if all.is_empty() {
        println!("no replication tasks in {} (add replications/<task>.json)", a.workspace.display());
    } else {
        for s in &all {
            print_status(s);
        }
    }
    Ok(0)
}

fn status(a: &Args) -> Result<u8, String> {
    let s = replication::status(&a.workspace, name(a))?;
    if a.json {
        print_json(&s);
    } else {
        print_status(&s);
    }
    let unhealthy = s.definition_error.is_some() || s.error.is_some() || s.targets.iter().any(|t| t.error.is_some());
    Ok(if unhealthy { 1 } else { 0 })
}

fn validate(a: &Args) -> Result<u8, String> {
    let issues = replication::check(&a.workspace, name(a))?;
    let has_errors = issues.iter().any(|i| i.severity == Severity::Error);
    let live = if has_errors {
        None
    } else {
        let t = resolved(a)?;
        Some(replication::validate_live(&engine(a)?, &t))
    };
    if a.json {
        let live_json = match &live {
            Some(Ok(l)) => json!(l),
            Some(Err(e)) => json!({ "error": e }),
            None => JsonValue::Null,
        };
        print_json(&json!({ "definition": issues, "source": live_json }));
    } else {
        for i in &issues {
            println!("{:?} {}: {}", i.severity, i.field, i.message);
        }
        match &live {
            Some(Ok(l)) => {
                println!(
                    "source: {}{}",
                    l.summary,
                    if l.slot_exists { format!(", slot exists holding {}", mb(l.lag_bytes)) } else { String::new() }
                );
                for (t, key) in &l.tables {
                    println!("  {t}  key ({})", key.join(", "));
                }
                for w in &l.warnings {
                    println!("warning: {w}");
                }
                for p in &l.problems {
                    println!("problem: {p}");
                }
                if l.problems.is_empty() {
                    println!("ok: the task can start");
                }
            }
            Some(Err(e)) => println!("source: {e}"),
            None => {}
        }
    }
    let live_bad = match &live {
        Some(Ok(l)) => !l.problems.is_empty(),
        Some(Err(_)) => true,
        None => false,
    };
    Ok(if has_errors || live_bad { 1 } else { 0 })
}

fn run_here(a: &Args) -> Result<u8, String> {
    std::env::set_var("DUCKLE_WORKSPACE", &a.workspace);
    let site = std::env::var("DUCKLE_REPLICATION_SITE").ok();
    let mut r = replication::Replicator::new(engine(a)?, &a.workspace, name(a), &a.by, resolver(a.workspace.clone()))?
        .at_site(site.clone());
    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    if let Err(e) = ctrlc::set_handler(move || flag.store(true, Ordering::Relaxed)) {
        eprintln!("replicate: could not install a Ctrl-C handler ({e}); Ctrl-C will stop the process at once");
    }
    eprintln!(
        "duckle-runner replicate: {} (workspace {}{}). Ctrl-C stops after the batch in flight.",
        name(a),
        a.workspace.display(),
        site.as_deref().map(|s| format!(", site {s}")).unwrap_or_default()
    );
    let cycles = r.run(a.max_cycles, stop)?;
    eprintln!("duckle-runner replicate: stopped after {cycles} pass(es)");
    Ok(0)
}

fn start(a: &Args) -> Result<u8, String> {
    let me = std::env::current_exe().map_err(|e| format!("where is this runner? {e}"))?;
    let duckdb = crate::resolve_duckdb(a.duckdb.clone())?;
    let pid = replication::launch(&me, &a.workspace, name(a), Some(&duckdb), &a.by)?;
    println!("{} started (process {pid}); `duckle-runner replicate status {}` shows where it is", name(a), name(a));
    Ok(0)
}

fn stop(a: &Args) -> Result<u8, String> {
    replication::request_stop(&a.workspace, name(a), &a.by)?;
    let running = replication::state::is_running(&a.workspace, name(a));
    println!(
        "{}: stop requested{}",
        name(a),
        if running { "; it stops after the batch in flight" } else { " (it is not running)" }
    );
    Ok(0)
}

fn reload(a: &Args) -> Result<u8, String> {
    let table = a.table.as_deref().ok_or("--table schema.table is required")?;
    replication::request_reload(&a.workspace, name(a), table, a.target.as_deref(), &a.by)?;
    println!(
        "{}: {table} will be copied again{} on the next pass",
        name(a),
        a.target.as_deref().map(|t| format!(" to {t}")).unwrap_or_default()
    );
    Ok(0)
}

/// How long a verify waits, at most, for a running task to catch up.
const VERIFY_WAIT_SECS: u64 = 60;

fn verify(a: &Args) -> Result<u8, String> {
    let t = resolved(a)?;
    let wait = std::time::Duration::from_secs(a.wait.unwrap_or(VERIFY_WAIT_SECS));
    let rows = replication::verify(&engine(a)?, &a.workspace, &t, a.table.as_deref(), a.target.as_deref(), wait)?;
    if a.json {
        print_json(&rows);
    } else {
        for v in &rows {
            let n = |v: Option<u64>| v.map(|n| n.to_string()).unwrap_or_else(|| "?".into());
            let verdict = if v.matches {
                "same".to_string()
            } else if v.missing + v.extra + v.different > 0 {
                format!(
                    "DIFFERENT: {} missing, {} extra, {} different{}",
                    v.missing,
                    v.extra,
                    v.different,
                    if v.confirmed { "" } else { " (unconfirmed)" }
                )
            } else {
                "NOT CHECKED".to_string()
            };
            println!("{:<8} {:<32} source {:>10}  target {:>10}  {verdict}", v.target, v.table, n(v.source_rows), n(v.target_rows));
            if !v.sample.is_empty() {
                println!("{:<41} e.g. {}", "", v.sample.join("; "));
            }
            if let Some(note) = &v.note {
                println!("{:<41} ({note})", "");
            }
        }
    }
    Ok(if rows.iter().all(|v| v.matches) { 0 } else { 1 })
}

fn repair(a: &Args) -> Result<u8, String> {
    let table = a.table.as_deref().ok_or("--table schema.table is required")?;
    let targets = replication::request_repair(&a.workspace, name(a), table, a.target.as_deref(), &a.by)?;
    println!(
        "{}: the rows the last verify found different in {table} on {} will be put right on the next pass",
        name(a),
        targets.join(", ")
    );
    Ok(0)
}

fn compare(a: &Args) -> Result<u8, String> {
    let t = resolved(a)?;
    let rows = replication::compare(&engine(a)?, &a.workspace, &t, a.table.as_deref())?;
    if a.json {
        print_json(&rows);
    } else {
        for c in &rows {
            let n = |v: Option<u64>| v.map(|n| n.to_string()).unwrap_or_else(|| "?".into());
            println!(
                "{:<8} {:<32} source {:>10}  target {:>10}  {}{}",
                c.target,
                c.table,
                n(c.source_rows),
                n(c.target_rows),
                if c.matches { "same" } else { "DIFFERENT" },
                c.note.as_deref().map(|s| format!("  ({s})")).unwrap_or_else(|| {
                    if c.backlog > 0 { format!("  ({} batch(es) still to apply)", c.backlog) } else { String::new() }
                })
            );
        }
    }
    Ok(if rows.iter().all(|c| c.matches) { 0 } else { 1 })
}

fn events(a: &Args) -> Result<u8, String> {
    replication::task::load(&a.workspace, name(a))?;
    let evs = replication::state::read_events(&a.workspace, name(a), a.limit);
    if a.json {
        print_json(&evs);
    } else {
        for e in &evs {
            println!("{}  {:<16} {:<8} {}", e.at, e.kind, e.by, e.message);
        }
    }
    Ok(0)
}

fn print_done(a: &Args, done: Vec<String>) {
    if a.json {
        print_json(&json!({ "done": done }));
    } else {
        for line in done {
            println!("{line}");
        }
    }
}

fn reset(a: &Args) -> Result<u8, String> {
    if !a.yes {
        return Err(format!(
            "reset forgets everything {} captured and copies every table again; add --yes to do it",
            name(a)
        ));
    }
    let t = resolved(a)?;
    print_done(a, replication::reset(&engine(a)?, &a.workspace, &t, &a.by)?);
    Ok(0)
}

fn remove(a: &Args) -> Result<u8, String> {
    if !a.yes {
        return Err(format!(
            "remove drops what {} made at the source (a PostgreSQL slot and publication) and what it kept here; add --yes to do it",
            name(a)
        ));
    }
    let t = resolved(a)?;
    print_done(a, replication::remove(&engine(a)?, &a.workspace, &t, a.keep_definition)?);
    Ok(0)
}

// ---------------------------------------------------------------------------
// The web console's routes and the restart supervisor, both under `serve`.
// Answered here so the console, the CLI and the MCP tools share one
// implementation of each operation.
// ---------------------------------------------------------------------------

fn task_arg(body: &JsonValue) -> Result<&str, String> {
    let name = body.get("task").and_then(|v| v.as_str()).ok_or("missing task")?;
    if !replication::task::valid_name(name, 48) {
        return Err(format!("'{name}' is not a replication task name"));
    }
    Ok(name)
}

fn text_arg<'a>(body: &'a JsonValue, key: &str) -> Option<&'a str> {
    body.get(key).and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty())
}

/// The definition with what it refers to filled in.
fn resolved_task(workspace: &Path, name: &str) -> Result<Task, String> {
    let mut t = replication::task::load(workspace, name)?;
    resolver(workspace.to_path_buf())(&mut t)?;
    Ok(t)
}

/// GET: every task, or one in detail with its definition (secrets masked)
/// and its recent events.
pub fn api_get(workspace: &Path, task: Option<&str>) -> Result<JsonValue, String> {
    match task {
        Some(name) => replication::view(workspace, name),
        None => Ok(json!({ "tasks": replication::list(workspace) })),
    }
}

/// POST: start, stop, reload, validate or compare a task.
pub fn api_action(workspace: &Path, duckdb: &Path, body: &JsonValue, by: &str) -> Result<JsonValue, String> {
    let name = task_arg(body)?;
    match text_arg(body, "action").unwrap_or_default() {
        "start" => {
            let me = std::env::current_exe().map_err(|e| format!("where is this runner? {e}"))?;
            let pid = replication::launch(&me, workspace, name, Some(duckdb), by)?;
            Ok(json!({ "started": name, "pid": pid }))
        }
        "stop" => {
            replication::request_stop(workspace, name, by)?;
            Ok(json!({ "stopRequested": name, "running": replication::state::is_running(workspace, name) }))
        }
        "reload" => {
            let table = text_arg(body, "table").ok_or("reload needs a table")?;
            replication::request_reload(workspace, name, table, text_arg(body, "target"), by)?;
            Ok(json!({ "reloadRequested": table }))
        }
        "validate" => {
            let issues = replication::check(workspace, name)?;
            let source = if replication::task::errors(&issues).is_empty() {
                let t = resolved_task(workspace, name)?;
                match replication::validate_live(&DuckdbEngine::new(duckdb.to_path_buf()), &t) {
                    Ok(l) => json!(l),
                    Err(e) => json!({ "error": e }),
                }
            } else {
                JsonValue::Null
            };
            Ok(json!({ "definition": issues, "source": source }))
        }
        "compare" => {
            let t = resolved_task(workspace, name)?;
            let engine = DuckdbEngine::new(duckdb.to_path_buf());
            Ok(json!({ "comparison": replication::compare(&engine, workspace, &t, text_arg(body, "table"))? }))
        }
        "verify" => {
            let t = resolved_task(workspace, name)?;
            let engine = DuckdbEngine::new(duckdb.to_path_buf());
            // A request holds a connection open while it waits: ten minutes at most.
            let wait = body.get("wait").and_then(|v| v.as_u64()).unwrap_or(VERIFY_WAIT_SECS).min(600);
            let found = replication::verify(
                &engine,
                workspace,
                &t,
                text_arg(body, "table"),
                text_arg(body, "target"),
                std::time::Duration::from_secs(wait),
            )?;
            Ok(json!({ "verification": found }))
        }
        "repair" => {
            let table = text_arg(body, "table").ok_or("repair needs a table")?;
            let targets = replication::request_repair(workspace, name, table, text_arg(body, "target"), by)?;
            Ok(json!({ "repairRequested": table, "targets": targets }))
        }
        other => Err(format!("unknown action '{other}': start, stop, reload, validate, compare, verify or repair")),
    }
}

/// POST: create or replace a definition. A `***` the console showed in place
/// of a secret keeps the saved value.
pub fn api_save(workspace: &Path, body: &JsonValue, by: &str) -> Result<JsonValue, String> {
    let def = body.get("definition").filter(|v| v.is_object()).ok_or("missing definition")?;
    replication::save_edited(workspace, def, by)
}

/// POST: reset or remove a task. Both refuse while it runs.
pub fn api_destroy(workspace: &Path, duckdb: &Path, body: &JsonValue, by: &str) -> Result<JsonValue, String> {
    let name = task_arg(body)?;
    let t = resolved_task(workspace, name)?;
    let engine = DuckdbEngine::new(duckdb.to_path_buf());
    let done = match text_arg(body, "action").unwrap_or_default() {
        "reset" => replication::reset(&engine, workspace, &t, by)?,
        "remove" => {
            let keep = body.get("keepDefinition").and_then(|v| v.as_bool()).unwrap_or(false);
            replication::remove(&engine, workspace, &t, keep)?
        }
        other => return Err(format!("unknown action '{other}': reset or remove")),
    };
    Ok(json!({ "done": done }))
}

/// Whether the supervisor should start a task: someone started it (it has a
/// control file asking for it to run) and no process holds it.
fn wants_restart(workspace: &Path, name: &str) -> bool {
    replication::state::control_path(workspace, name).exists()
        && replication::state::read_control(workspace, name).desired == replication::state::Desired::Running
        && !replication::state::is_running(workspace, name)
}

/// Under `serve`: every 30 s, start again any task that was started and is
/// not running - the machine restarted, or its process died. A task someone
/// stopped stays stopped, one never started is left alone, and one that
/// keeps failing to start is tried less and less often, up to every 15 min.
pub fn supervise(workspace: PathBuf, duckdb: PathBuf) {
    use std::collections::HashMap;
    use std::time::{Duration, Instant};
    std::thread::spawn(move || {
        let mut backoff: HashMap<String, (Instant, u32)> = HashMap::new();
        loop {
            for name in replication::task::list(&workspace) {
                if !wants_restart(&workspace, &name) {
                    backoff.remove(&name);
                    continue;
                }
                let (not_before, failures) = backoff.get(&name).copied().unwrap_or((Instant::now(), 0));
                if Instant::now() < not_before {
                    continue;
                }
                let launched = std::env::current_exe()
                    .map_err(|e| e.to_string())
                    .and_then(|me| replication::launch(&me, &workspace, &name, Some(&duckdb), "supervisor"));
                match launched {
                    Ok(pid) => {
                        backoff.remove(&name);
                        replication::state::record_event(&workspace, &name, "restart", "supervisor", &format!("started again (process {pid})"));
                    }
                    Err(e) => {
                        let failures = failures + 1;
                        let wait = Duration::from_secs((30u64 << failures.min(5)).min(900));
                        backoff.insert(name.clone(), (Instant::now() + wait, failures));
                        replication::state::record_event(
                            &workspace,
                            &name,
                            "restart-failed",
                            "supervisor",
                            &format!("{e}; trying again in {} s", wait.as_secs()),
                        );
                    }
                }
            }
            std::thread::sleep(Duration::from_secs(30));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The supervisor starts again only what someone started, and only while
    /// no process holds it: never a task that was only saved, nor one stopped.
    #[test]
    fn only_a_started_task_that_is_not_running_is_started_again() {
        use replication::state::{update_control, Desired};
        let ws = tempfile::tempdir().unwrap();
        let t: Task = serde_json::from_value(json!({
            "name": "t",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.a"]},
            "targets": [{"name": "x", "componentId": "snk.duckdb", "properties": {"database": "x.duckdb"}}]
        }))
        .unwrap();
        replication::task::save(ws.path(), &t).unwrap();
        assert!(!wants_restart(ws.path(), "t"), "saved, never started");
        replication::request_reload(ws.path(), "t", "public.a", None, "test").unwrap();
        assert!(!wants_restart(ws.path(), "t"), "a reload asked of a task never started does not start it");
        update_control(ws.path(), "t", "test", |c| c.desired = Desired::Running).unwrap();
        assert!(wants_restart(ws.path(), "t"), "started, and nothing holds it");
        {
            let _held = replication::state::claim(ws.path(), "t").unwrap();
            assert!(!wants_restart(ws.path(), "t"), "a process holds it");
        }
        update_control(ws.path(), "t", "test", |c| c.desired = Desired::Stopped).unwrap();
        assert!(!wants_restart(ws.path(), "t"), "someone stopped it");
    }

    /// What a definition refers to - `${ENV:...}`, `${workspace}` - is filled
    /// in by the passes a pipeline run takes.
    #[test]
    fn a_definitions_references_are_filled_in_like_a_pipelines() {
        let ws = tempfile::tempdir().unwrap();
        let mut t: Task = serde_json::from_value(json!({
            "name": "t",
            "source": {"componentId": "src.postgres", "properties": {"host": "${ENV:REPL_TEST_HOST}"}, "tables": ["public.a"]},
            "targets": [{"name": "x", "componentId": "snk.duckdb", "properties": {"database": "${workspace}/x.duckdb"}}]
        }))
        .unwrap();
        std::env::set_var("REPL_TEST_HOST", "db.internal");
        resolver(ws.path().to_path_buf())(&mut t).unwrap();
        assert_eq!(t.source.properties["host"], json!("db.internal"));
        let db = t.targets[0].properties["database"].as_str().unwrap().to_string();
        assert!(!db.contains("${workspace}"), "{db}");
    }

    /// The store's url and options take the same passes, so its secret can
    /// stay in the environment and its folder sit beside the workspace.
    #[test]
    fn a_stores_references_are_filled_in_too() {
        let ws = tempfile::tempdir().unwrap();
        let mut t: Task = serde_json::from_value(json!({
            "name": "t",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.a"]},
            "targets": [{"name": "x", "componentId": "snk.duckdb", "properties": {"database": "x.duckdb"}}],
            "store": {"url": "${workspace}/store", "storageOptions": {"aws_secret_access_key": "${ENV:REPL_TEST_STORE_KEY}"}}
        }))
        .unwrap();
        std::env::set_var("REPL_TEST_STORE_KEY", "from-the-environment");
        resolver(ws.path().to_path_buf())(&mut t).unwrap();
        let store = t.store.expect("the store is kept");
        assert!(!store.url.contains("${workspace}") && store.url.ends_with("store"), "{}", store.url);
        assert_eq!(store.storage_options["aws_secret_access_key"], json!("from-the-environment"));
        assert_eq!(t.targets[0].properties["database"], json!("x.duckdb"), "the targets are still filled in from their own nodes");
    }

    /// A repair asked for over the API names its table, and is refused until a
    /// verify has found rows to put right; the actions are listed when one is
    /// not known.
    #[test]
    fn a_repair_waits_for_a_verify_to_find_something() {
        let ws = tempfile::tempdir().unwrap();
        let t: Task = serde_json::from_value(json!({
            "name": "t",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.a"]},
            "targets": [{"name": "x", "componentId": "snk.duckdb", "properties": {"database": "x.duckdb"}}]
        }))
        .unwrap();
        replication::task::save(ws.path(), &t).unwrap();
        let duckdb = Path::new("duckdb");
        let ask = |body: JsonValue| api_action(ws.path(), duckdb, &body, "alice").unwrap_err();
        assert_eq!(ask(json!({"task": "t", "action": "repair"})), "repair needs a table");
        let refused = ask(json!({"task": "t", "action": "repair", "table": "public.a"}));
        assert!(refused.contains("verify it first"), "{refused}");
        assert!(replication::state::read_control(ws.path(), "t").repair.is_empty(), "nothing was queued");
        let unknown = ask(json!({"task": "t", "action": "fix"}));
        assert!(unknown.contains("verify or repair"), "{unknown}");
    }
}
