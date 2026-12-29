//! The `serve` subcommand: a lightweight web management console for running
//! and monitoring Duckle pipelines on a server, with no desktop app.
//!
//! It hosts a small self-contained web panel (embedded HTML, no Node, no extra
//! binary) backed by a tiny std-only HTTP server, so the whole console ships
//! inside the runner you already deploy. The panel has three views:
//!   - Operations: run history across all pipelines (status, duration, rows,
//!     errors) plus per-pipeline run logs.
//!   - Pipelines:  every pipeline in the workspace with its last status and an
//!     editable interval schedule.
//!   - Run:        trigger any pipeline on demand and see the result.
//!
//! Runs execute in-process through the same engine as `duckle-runner run`, are
//! serialized by a single lock (so a manual run and a scheduled run never
//! collide on the shared workspace env), and append the same run history
//! (`<workspace>/runs/<id>.json`) and NDJSON logs (`<workspace>/logs/<id>/`)
//! the desktop and runner already write. A background scheduler triggers any
//! pipeline whose interval has elapsed. Reaching it means being able to run
//! any pipeline in the workspace, so it is open only on loopback and refuses
//! to start on any other host without a credential: see console_auth.

use duckle_duckdb_engine::format::strip_bom;
use duckle_duckdb_engine::{load_run_history, DuckdbEngine, PipelineDoc, RunRecord};
use serde_json::{json, Value};
use crate::serve_http::{
    find_subslice, header_authority, header_host, is_loopback_host, split_query, url_decode,
};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const PANEL_HTML: &str = include_str!("panel.html");
const SIGNIN_HTML: &str = include_str!("signin.html");
const SETUP_HTML: &str = include_str!("setup.html");

/// The page that claims an unclaimed console, and the request behind it.
const SETUP_PATH: &str = "/setup";
const SETUP_CLAIM_PATH: &str = "/api/setup/claim";
/// What an unclaimed server answers, the console and the editor alike.
const NOT_SET_UP: &str = "this server has not been set up yet. Open /setup to claim it";

use crate::audit;
use crate::console_auth;

struct ServeArgs {
    host: String,
    port: u16,
    workspace: PathBuf,
    duckdb: Option<PathBuf>,
    tick_interval: Duration,
    /// Console credential. Prefer DUCKLE_CONSOLE_TOKEN: an argument is visible
    /// to anyone who can list processes on the host.
    token: Option<String>,
}

fn parse_serve_args() -> Result<ServeArgs, String> {
    let mut host = "127.0.0.1".to_string();
    let mut port: u16 = 8080;
    let mut workspace: Option<PathBuf> = None;
    let mut duckdb: Option<PathBuf> = None;
    let mut tick_secs: Option<u64> = None;
    let mut token: Option<String> = None;
    let mut it = std::env::args().skip(2);
    while let Some(arg) = it.next() {
        let mut take = |label: &str| it.next().ok_or_else(|| format!("{} needs a value", label));
        match arg.as_str() {
            "--host" => host = take("--host")?,
            "--port" => {
                port = take("--port")?
                    .parse()
                    .map_err(|_| "--port must be a number".to_string())?
            }
            "--workspace" => workspace = Some(PathBuf::from(take("--workspace")?)),
            "--duckdb" => duckdb = Some(PathBuf::from(take("--duckdb")?)),
            "--token" => token = Some(take("--token")?),
            "--tick-interval" => {
                tick_secs = Some(
                    take("--tick-interval")?
                        .parse()
                        .map_err(|_| "--tick-interval must be a number (seconds)".to_string())?,
                )
            }
            "-h" | "--help" => {
                println!(
                    "duckle-runner serve - web management console\n\n\
                     USAGE:\n    duckle-runner serve [--host <ip>] [--port <n>] [--workspace <dir>] [--duckdb <path>] [--tick-interval <secs>]\n\n\
                     OPTIONS:\n    \
                     --host <ip>            Bind address (default 127.0.0.1; use 0.0.0.0 for remote access)\n    \
                     --port <n>             Port (default 8080)\n    \
                     --workspace <dir>      Workspace root holding pipelines, runs/, logs/ (default: current dir)\n    \
                     --duckdb <path>        DuckDB CLI (default: DUCKLE_DUCKDB_BIN, sibling bin/duckdb, or PATH)\n    \
                     --tick-interval <secs> Scheduler poll cadence in seconds (default 15; also DUCKLE_TICK_INTERVAL)\n    \
                     --token <secret>       Shared sign-in token (also DUCKLE_CONSOLE_TOKEN)\n\n\
                     On 127.0.0.1 with no accounts the console is open, because reaching it\n\
                     means already being on the machine. On any other --host with no credential\n\
                     it starts UNCLAIMED: for 15 minutes whoever holds the setup code it prints\n\
                     to its own output can claim it and become its administrator. Supply\n\
                     --token, DUCKLE_CONSOLE_TOKEN, or `duckle-runner console add-user <name>\n\
                     --role ...` to skip that.\n\
                     Put it behind a reverse proxy if you need TLS."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown serve argument: {}", other)),
        }
    }
    let workspace = workspace.unwrap_or_else(|| PathBuf::from("."));
    // Poll cadence: --tick-interval flag > DUCKLE_TICK_INTERVAL env > 15s default.
    let tick_interval = Duration::from_secs(
        tick_secs
            .or_else(|| {
                std::env::var("DUCKLE_TICK_INTERVAL")
                    .ok()
                    .and_then(|s| s.parse().ok())
            })
            .filter(|n| *n > 0)
            .unwrap_or(15),
    );
    Ok(ServeArgs { host, port, workspace, duckdb, tick_interval, token })
}

/// Bounds how many pipelines execute at once.
///
/// Runs used to be serialized outright. The stated reason was that the
/// workspace env vars are shared, but those are set once at startup and do not
/// vary per run, so the real constraint is resources: each concurrent run gets
/// its own DUCKLE_MEMORY_LIMIT and its own DuckDB child, so N at once needs
/// roughly N times the memory and spawns N times the threads.
///
/// So the default stays 1, byte-for-byte the old behaviour, and a power user
/// with cores and memory to spare raises it. Independent DuckDB queries were
/// measured scaling about 3.8x across 8 concurrent processes on a 20-core box,
/// which is where the headroom is - not in splitting one query, which measured
/// slower.
struct RunGate {
    /// Permits currently free. Guarded by the mutex, waited on via the condvar.
    free: Mutex<usize>,
    /// How many there were to begin with, so `free` can be read as saturation
    /// rather than as a bare number (#300).
    total: usize,
    ready: Condvar,
}

impl RunGate {
    fn new(permits: usize) -> Self {
        let permits = permits.max(1);
        RunGate { free: Mutex::new(permits), total: permits, ready: Condvar::new() }
    }

    /// Permits free right now, and how many there are in total (#300).
    ///
    /// A gauge, read without blocking: an operator alerting on "runs are
    /// queueing" needs to see saturation while it is happening, and a metrics
    /// scrape that waited for a permit would be the one thing guaranteed to
    /// make it worse.
    fn permits(&self) -> (usize, usize) {
        let free = *self.free.lock().unwrap_or_else(|p| p.into_inner());
        (free, self.total)
    }

    /// Block until a permit is free, then hold it until the guard drops.
    fn acquire(&self) -> RunPermit<'_> {
        let mut free = self.free.lock().unwrap_or_else(|p| p.into_inner());
        while *free == 0 {
            free = self.ready.wait(free).unwrap_or_else(|p| p.into_inner());
        }
        *free -= 1;
        RunPermit { gate: self }
    }
}

struct RunPermit<'a> {
    gate: &'a RunGate,
}

impl Drop for RunPermit<'_> {
    fn drop(&mut self) {
        let mut free = self.gate.free.lock().unwrap_or_else(|p| p.into_inner());
        *free += 1;
        // One permit freed wakes one waiter.
        self.gate.ready.notify_one();
    }
}

/// How many pipelines may run concurrently. 1 (the default) serializes them.
fn max_concurrent_runs() -> usize {
    std::env::var("DUCKLE_MAX_CONCURRENT_RUNS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(1)
}

// #289/#295: the gate lives in the engine's `pools` module now, so the console
// and a backfill admit runs through one implementation rather than two that
// drift.
use duckle_duckdb_engine::pools::Gates;

struct State {
    workspace: PathBuf,
    duckdb: PathBuf,
    /// Bounds concurrent pipeline execution. Defaults to one at a time; raise
    /// with DUCKLE_MAX_CONCURRENT_RUNS. See [`RunGate`].
    run_lock: Gates,
    /// Pipeline ids currently executing, so the console can show a live
    /// "Running" status (discussion #155). Populated for the duration of a run.
    running: Mutex<std::collections::HashSet<String>>,
    /// Who may call this console and what they may do. Decided once at
    /// startup, because a bind that cannot be authenticated must not serve at
    /// all rather than serve and warn.
    console: console_auth::Console,
    /// Bind host, for the cross-origin / DNS-rebind guard on state-changing
    /// routes. The web editor has had this since it shipped; the console did
    /// not, which left the default loopback console drivable by any page the
    /// operator happened to visit.
    host: String,
    /// Scheduler poll cadence (issue #135). Default 15s; overridable via
    /// --tick-interval or DUCKLE_TICK_INTERVAL.
    tick_interval: Duration,
    /// #310: OIDC login, when this deployment configured one. `None` leaves
    /// every route below exactly as it was.
    oidc: Option<crate::oidc::Config>,
    /// Discovered once and reused. Behind a lock rather than resolved at
    /// startup so a provider that is briefly down delays a login instead of
    /// stopping the server from starting.
    oidc_endpoints: Mutex<Option<crate::oidc::Endpoints>>,
    /// Logins between the redirect and the callback.
    oidc_logins: Mutex<crate::oidc::PendingLogins>,
    /// #259: runs accepted through POST /api/run/async, by run id. Holds the
    /// engine handle so the run can be cancelled, and the result once it is
    /// done. `running` above is pipeline ids only and cannot answer "how is
    /// run X going" - a different question.
    runs: Mutex<std::collections::HashMap<String, LiveRun>>,
    /// #325: delivery outcomes the ledger would not take, by delivery id. See
    /// `pump_deliveries`: held so the next tick writes them instead of running
    /// the consumer a second time.
    unrecorded_deliveries: Mutex<HashMap<String, duckle_duckdb_engine::subscribe::Delivery>>,
    /// When the scheduler last ticked, in unix milliseconds. Stamped at spawn and
    /// on every tick, so readiness and metrics can tell a scheduler that is
    /// keeping time from one whose thread has died or hung - which otherwise
    /// looks exactly like a quiet night.
    scheduler_heartbeat: std::sync::atomic::AtomicU64,
}

/// #259: one asynchronous run. `finished` is None while it is queued or
/// executing, and carries the same summary POST /api/run returns once it ends.
struct LiveRun {
    pipeline_id: String,
    started_at: String,
    /// The handle the run executes on, kept so DELETE /api/run can cancel it.
    /// Cancellation is polled at every stage boundary and kills the active
    /// DuckDB child, so even a long query stops promptly.
    engine: DuckdbEngine,
    finished: Option<Value>,
    /// Started by a schedule (#296). `overlap: replace` stops only these: a run a
    /// person started is never ended by a schedule coming due.
    scheduled: bool,
}

/// How many finished runs to remember in memory. The durable answer is the run
/// history on disk, which every record now carries a run id in; this only keeps
/// the common case - polling straight after a run ends - off the filesystem.
const MAX_REMEMBERED_RUNS: usize = 200;

/// #259: mint an id for an accepted run. The counter distinguishes two runs of
/// The console credential as supplied, refusing one that was supplied empty.
///
/// `DUCKLE_CONSOLE_TOKEN=` is what an unresolved secret reference looks like:
/// the deployment believes it passed a credential, the variable exists, and its
/// value is the empty string. Folding that into "no credential given" silently
/// opens the claim window on a server whose operator had every reason to think
/// it was locked, so it is refused rather than downgraded.
///
/// Both start paths call this. They had the rule separately and drifted: `serve`
/// refused, `web` filtered the empty value away and carried on - and `web` is
/// what the published image runs.
fn supplied_console_token(
    arg: Option<String>,
    env: Option<String>,
) -> Result<Option<String>, String> {
    let supplied = arg.or(env);
    if supplied.as_deref().is_some_and(|t| t.trim().is_empty()) {
        return Err(
            "a console credential was supplied but is empty. Set DUCKLE_CONSOLE_TOKEN (or              --token) to a real value, or remove it entirely to set the server up from a browser. Refusing to start rather than opening an administrator claim window."
                .to_string(),
        );
    }
    Ok(supplied)
}

/// the same pipeline inside one millisecond.
fn new_run_id(pipeline_id: &str) -> String {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let safe: String = pipeline_id
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    format!(
        "run-{}-{}-{}",
        safe,
        chrono::Utc::now().format("%Y%m%dT%H%M%S%3f"),
        n
    )
}

/// The workspace as an absolute path, WITHOUT the Windows extended-length
/// prefix (`\\?\`) that `canonicalize` adds there.
///
/// Both servers need this, and only `web` did it. Under `serve` the prefix
/// reached `${workspace}`, and DuckDB read `\\?\C:\...` as the RELATIVE path
/// `?\C:\...`: a pipeline whose DuckDB sink was `${workspace}/out/x.duckdb`
/// ran in the editor and failed on the server with "Cannot open file".
pub(crate) fn plain_workspace(path: &Path) -> PathBuf {
    let canon = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let s = canon.to_string_lossy().to_string();
    match s.strip_prefix(r"\\?\") {
        Some(plain) => PathBuf::from(plain),
        None => canon,
    }
}

pub fn run() -> Result<(), String> {
    let args = parse_serve_args()?;
    let workspace = plain_workspace(&args.workspace);
    let duckdb = crate::resolve_duckdb(args.duckdb.clone())?;

    // Set the workspace env once for the process; runs are serialized so these
    // stay consistent for every execution (matches the runner's run path).
    std::env::set_var("DUCKLE_DUCKDB_BIN", &duckdb);
    std::env::set_var("DUCKLE_WORKSPACE", &workspace);
    std::env::set_var("DUCKLE_LOG_DIR", workspace.join("logs"));
    apply_workspace_memory_limit(&workspace);

    reconcile_at_startup(&workspace);

    // Decide who may use this console before binding anything. An exposed bind
    // with no credential does not refuse to start any more - it comes up
    // unclaimed, so setup can be finished in a browser - but it then spends
    // fifteen minutes accepting an administrator claim from anyone who reaches
    // it. That is a deliberate trade, and it is only sound when "no credential"
    // means the operator chose not to supply one.
    //
    // An empty value is NOT that, and `supplied_console_token` says why.
    let token =
        supplied_console_token(args.token.clone(), std::env::var("DUCKLE_CONSOLE_TOKEN").ok())?;
    let console = console_auth::Console::configure(&workspace, &args.host, token.as_deref())?;
    let console_open = console.is_open();

    let state = Arc::new(State {
        workspace: workspace.clone(),
        duckdb: duckdb.clone(),
        run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::load(&workspace)),
        running: Mutex::new(std::collections::HashSet::new()),
        runs: Mutex::new(std::collections::HashMap::new()),
        console,
        host: args.host.clone(),
        tick_interval: args.tick_interval,
        // #310: absent leaves every route exactly as it was. A config that
        // exists and cannot be read stops the server rather than quietly
        // falling back to local accounts while an operator believes SSO is on.
        oidc: match crate::oidc::load(&workspace) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("duckle-runner: {e}");
                std::process::exit(2);
            }
        },
        oidc_endpoints: Mutex::new(None),
        oidc_logins: Mutex::new(Default::default()),
        unrecorded_deliveries: Mutex::new(Default::default()),
        scheduler_heartbeat: std::sync::atomic::AtomicU64::new(unix_millis()),
    });

    // Fold any pre-unification console store into schedules.json before the
    // scheduler reads it, so an existing install keeps firing across the change.
    migrate_legacy_schedules(&workspace);

    spawn_scheduler(state.clone());
    // Replication tasks that were running before this server stopped, or
    // whose process died, are started again.
    crate::replicate_cmd::supervise(state.workspace.clone(), state.duckdb.clone());

    let addr = format!("{}:{}", args.host, args.port);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("runtime: {e}"))?;
    runtime.block_on(async move {
        // Bound once, by the runtime that will serve it. Binding with std first to keep
        // the error message and then dropping it leaves a window where the port can be
        // taken between the two, and reports a confusing failure when it is.
        let listener = tokio::net::TcpListener::bind(&addr)
            .await
            .map_err(|e| format!("bind {}: {}", addr, e))?;
        eprintln!("duckle-runner: management console on http://{}", addr);
        eprintln!("duckle-runner: workspace {}", workspace.display());
        eprintln!("duckle-runner: DuckDB {}", duckdb.display());
        if console_open {
            eprintln!("duckle-runner: no token set; reachable only from this machine");
        } else {
            eprintln!("duckle-runner: sign-in required");
        }
        axum::serve(listener, console_router(state).into_make_service())
            .await
            .map_err(|e| format!("serve: {e}"))
    })
}

// ── Web editor mode (#75 phase 2 spike): serve the full frontend + an
//    HTTP command bridge so the React editor runs in a browser, backed by the
//    server-side engine/filesystem. Single-tenant, no auth (localhost / proxy).

struct WebArgs {
    host: String,
    port: u16,
    workspace: PathBuf,
    duckdb: Option<PathBuf>,
    dist: PathBuf,
    /// Editor credential. Prefer DUCKLE_CONSOLE_TOKEN over an argument, which
    /// anyone who can list processes on the host can read.
    token: Option<String>,
}

fn parse_web_args() -> Result<WebArgs, String> {
    let mut host = "127.0.0.1".to_string();
    let mut port: u16 = 8090;
    let mut workspace: Option<PathBuf> = None;
    let mut duckdb: Option<PathBuf> = None;
    let mut dist: Option<PathBuf> = None;
    let mut token: Option<String> = None;
    let mut it = std::env::args().skip(2);
    while let Some(arg) = it.next() {
        let mut take = |label: &str| it.next().ok_or_else(|| format!("{} needs a value", label));
        match arg.as_str() {
            "--host" => host = take("--host")?,
            "--port" => {
                port = take("--port")?.parse().map_err(|_| "--port must be a number".to_string())?
            }
            "--workspace" => workspace = Some(PathBuf::from(take("--workspace")?)),
            "--duckdb" => duckdb = Some(PathBuf::from(take("--duckdb")?)),
            "--dist" => dist = Some(PathBuf::from(take("--dist")?)),
            "--token" => token = Some(take("--token")?),
            "-h" | "--help" => {
                println!(
                    "duckle-runner web - serve the Duckle editor as a web app (spike)\n\n\
                     USAGE:\n    duckle-runner web --dist <dir> [--host <ip>] [--port <n>] [--workspace <dir>] [--token <secret>]\n\n\
                     Same accounts and roles as `duckle-runner serve`: open on 127.0.0.1\n\
                     with no accounts, and UNCLAIMED on any other --host without a credential:\n\
                     for 15 minutes it can be claimed at /setup with the setup code it prints.\n\
                     Supply --token, DUCKLE_CONSOLE_TOKEN, or `console add-user` to skip that\n\
                     window."
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown web argument: {}", other)),
        }
    }
    Ok(WebArgs {
        host,
        port,
        workspace: workspace.unwrap_or_else(|| PathBuf::from(".")),
        duckdb,
        dist: dist.ok_or("web mode needs --dist <frontend dist dir>")?,
        token,
    })
}

struct WebState {
    workspace: PathBuf,
    duckdb: PathBuf,
    dist: PathBuf,
    /// Bind host, for the cross-origin / DNS-rebind guard on POST routes.
    host: String,
    /// Bounds concurrent runs from the browser. One at a time by default; raise
    /// with DUCKLE_MAX_CONCURRENT_RUNS. See [`RunGate`].
    run_lock: Gates,
    /// Who may use this editor. Same policy object the console uses, so one
    /// set of accounts covers both.
    console: console_auth::Console,
    /// Runs the editor started that are still going, for the Stop button.
    editor_runs: EditorRuns,
}

/// Editor runs in flight on this server, so the Stop button can reach them.
///
/// Stop did nothing in the web edition: the browser never asked the server, and
/// each run built a throwaway engine nobody held a handle to, so a stopped run
/// kept going and still wrote its sinks. Each run is tagged with who started
/// it, because on a shared server one person's Stop must not end another's run.
#[derive(Default)]
struct EditorRuns {
    next: std::sync::atomic::AtomicU64,
    runs: Mutex<HashMap<u64, (String, DuckdbEngine)>>,
}

impl EditorRuns {
    /// Register a run for as long as the returned guard lives.
    fn start(&self, owner: &str, engine: &DuckdbEngine) -> EditorRun<'_> {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.runs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(id, (owner.to_string(), engine.clone()));
        EditorRun { runs: self, id }
    }

    /// Ask every run `owner` started to stop; how many that was.
    fn cancel(&self, owner: &str) -> usize {
        let runs = self.runs.lock().unwrap_or_else(|p| p.into_inner());
        let mut n = 0;
        for (who, engine) in runs.values() {
            if who == owner {
                engine.request_cancel();
                n += 1;
            }
        }
        n
    }
}

/// Removes its run from [`EditorRuns`] when dropped, a panicking run included.
struct EditorRun<'a> {
    runs: &'a EditorRuns,
    id: u64,
}

impl Drop for EditorRun<'_> {
    fn drop(&mut self) {
        self.runs.runs.lock().unwrap_or_else(|p| p.into_inner()).remove(&self.id);
    }
}

pub fn run_web() -> Result<(), String> {
    let args = parse_web_args()?;
    // A plain C:\... path, so the one the browser sees and echoes back in
    // /api/fs calls is too.
    let workspace = plain_workspace(&args.workspace);
    let duckdb = crate::resolve_duckdb(args.duckdb.clone())?;
    let dist = args.dist.canonicalize().map_err(|e| format!("--dist {}: {}", args.dist.display(), e))?;
    std::env::set_var("DUCKLE_DUCKDB_BIN", &duckdb);
    std::env::set_var("DUCKLE_WORKSPACE", &workspace);
    std::env::set_var("DUCKLE_LOG_DIR", workspace.join("logs"));
    apply_workspace_memory_limit(&workspace);

    reconcile_at_startup(&workspace);
    // The editor writes files, edits connections and runs pipelines, so it is
    // at least as powerful as the console and gets the same rule: loopback is
    // open, and anything else needs a credential, or is set up in a browser
    // with the code it prints, as the console is.
    let token =
        supplied_console_token(args.token.clone(), std::env::var("DUCKLE_CONSOLE_TOKEN").ok())?;
    let console = console_auth::Console::configure(&workspace, &args.host, token.as_deref())?;
    let console_open = console.is_open();

    let state = Arc::new(WebState {
        workspace: workspace.clone(),
        duckdb: duckdb.clone(),
        dist: dist.clone(),
        host: args.host.clone(),
        run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::load(&workspace)),
        console,
        editor_runs: EditorRuns::default(),
    });
    let addr = format!("{}:{}", args.host, args.port);
    let listener = TcpListener::bind(&addr).map_err(|e| format!("bind {}: {}", addr, e))?;
    eprintln!("duckle-runner: web editor on http://{}", addr);
    eprintln!("duckle-runner: workspace {}", workspace.display());
    eprintln!("duckle-runner: serving {}", dist.display());
    if console_open {
        eprintln!("duckle-runner: no token set; reachable only from this machine");
    } else {
        eprintln!("duckle-runner: sign-in required");
    }
    // A store that will not open is not a store with nothing in it. Saying nothing here
    // would be the exact failure this notice exists to prevent, so an unreadable one is
    // reported rather than counted as zero.
    match duckle_duckdb_engine::schedules::load(&workspace) {
        Ok(schedules) => {
            eprintln!("{}", scheduler_notice(schedules.iter().filter(|s| s.enabled).count()))
        }
        Err(e) => eprintln!(
            "duckle-runner: WARNING: the schedule store could not be read ({e}). \
             Whatever is in it will not run here either; the editor does not run schedules."
        ),
    }
    const MAX_WEB_CONNECTIONS: usize = 64;
    let active_conns = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    struct ConnGuard(Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for ConnGuard {
        fn drop(&mut self) {
            self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
    for stream in listener.incoming() {
        match stream {
            Ok(mut s) => {
                let prev = active_conns.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                if prev >= MAX_WEB_CONNECTIONS {
                    active_conns.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                    let _ = write_reply(
                        &mut s,
                        &respond_err("503 Service Unavailable", "server busy"),
                    );
                    continue;
                }
                let guard = ConnGuard(active_conns.clone());
                let st = state.clone();
                std::thread::spawn(move || {
                    let _guard = guard;
                    if let Err(e) = handle_web(s, &st) {
                        eprintln!("duckle-runner: request error: {}", e);
                    }
                });
            }
            Err(e) => eprintln!("duckle-runner: accept error: {}", e),
        }
    }
    Ok(())
}

/// A token that was accepted, with no session to show for it.
///
/// Answered as a failure, with no cookie and no "allowed" audit line: a cookie
/// for a session that was never written fails on the next request with nothing
/// to explain it, and the audit log would record a sign-in that never took.
fn session_not_saved(why: &str) -> Reply {
    eprintln!("duckle-runner: a sign-in was accepted but its session could not be saved: {why}");
    respond_err(
        "503 Service Unavailable",
        "the token was accepted, but the session could not be saved, so you are not signed in. Try again.",
    )
}

/// Exchange a token for a session cookie, for the editor.
fn web_sign_in(state: &WebState, req: &Request) -> Reply {
    let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
    let token = body.get("token").and_then(|v| v.as_str()).unwrap_or("");
    match state.console.sign_in(token) {
        Ok(Some((sid, who))) => {
            audit::record(&state.workspace, Some(&who), "session.sign_in", "editor", audit::Outcome::Allowed);
            respond_json(&json!({ "label": who.label, "role": who.role.as_str() }))
                .with_header(session_cookie_header(&sid, req.forwarded_proto.as_deref()))
        }
        Err(e) => session_not_saved(&e),
        Ok(None) => {
            audit::record(&state.workspace, None, "session.sign_in", "editor", audit::Outcome::Unauthenticated);
            respond_err("401 Unauthorized", "that token was not accepted")
        }
    }
}

/// The editor's gate: cross-origin, then identity, then role.
///
/// Extracted so the streaming route is held to the SAME checks as every other
/// route. It used to be reachable without any of them: `handle_web` matched
/// `/api/run_stream` and returned BEFORE calling `route_web`, which is where the
/// cross-origin guard, the sign-in check and the role check all live. Since
/// `run_stream` executes a pipeline taken from the request body, and resolves
/// this workspace's saved connections into it, that route accepted an
/// unauthenticated request and ran it with the workspace's credentials.
///
/// The reason for the early return was real - Server-Sent Events keep the socket
/// open, so there is no finished `Reply` to hand back - but the answer is to run
/// the checks first, not to skip them.
fn web_gate(
    req: &Request,
    state: &WebState,
    needed: console_auth::Role,
    action: &str,
) -> Result<console_auth::Identity, Reply> {
    if !guard_local(req, &state.host) {
        return Err(respond_403("blocked: cross-origin or non-local request"));
    }
    let Some(who) = state.console.identify(req.authorization.as_deref(), req.cookie.as_deref())
    else {
        audit::record(&state.workspace, None, action, &req.path, audit::Outcome::Unauthenticated);
        return Err(respond_err("401 Unauthorized", "sign in to use the editor"));
    };
    if !who.role.allows(needed) {
        audit::record(&state.workspace, Some(&who), action, &req.path, audit::Outcome::Denied);
        return Err(respond_403(&format!(
            "this needs the {} role; you have {}",
            needed.as_str(),
            who.role.as_str()
        )));
    }
    Ok(who)
}

fn handle_web(mut stream: TcpStream, state: &WebState) -> Result<(), String> {
    let req = read_request(&mut stream)?;
    // Server-Sent Events keep the socket: there is no finished response to hand
    // back, so this route is dispatched here rather than through `route_web`.
    // It is gated FIRST, with the same checks `route_web` applies, and the same
    // rule for who may run what.
    if req.method == "POST" && req.path == "/api/run_stream" {
        let needed = editor_run_requirement(&state.workspace, &req.body);
        let who = match web_gate(&req, state, needed, "editor.api") {
            Ok(w) => w,
            Err(reply) => return write_reply(&mut stream, &reply),
        };
        audit::record(
            &state.workspace,
            Some(&who),
            "editor.api",
            &req.path,
            audit::Outcome::Allowed,
        );
        let body = req.body.clone();
        return run_stream(&mut stream, state, &who, &body);
    }
    // The agent swarm streams the same way, under its own gate.
    if req.method == "POST" && req.path == "/api/swarm_stream" {
        let who = match swarm_gate(&req, state) {
            Ok(w) => w,
            Err(reply) => return write_reply(&mut stream, &reply),
        };
        audit::record(&state.workspace, Some(&who), "editor.api", &req.path, audit::Outcome::Allowed);
        return swarm_stream(&mut stream, state, &who, &req.body);
    }
    let reply = route_web(&req, state);
    write_reply(&mut stream, &reply)
}

/// Decide what the editor answers, without touching a socket.
fn route_web(req: &Request, state: &WebState) -> Reply {
    // Block cross-origin / non-local requests (CSRF + DNS-rebind) across API and MCP.
    if (req.path.starts_with("/api/") || req.path == crate::mcp_http::PATH)
        && !guard_local(&req, &state.host)
    {
        return respond_403("blocked: cross-origin or non-local request");
    }
    // The editor's MCP endpoint, behind the editor's own gate: an operator's. Landing
    // pipeline code here is an administrator's, as deploying it is on the console
    // (GHSA-62j4).
    if req.path == crate::mcp_http::PATH {
        return match web_gate(req, state, console_auth::Role::Operator, "mcp") {
            Ok(who) => {
                let mount = crate::mcp_http::Mount {
                    workspace: &state.workspace,
                    duckdb: &state.duckdb,
                    gates: &state.run_lock,
                    author: console_auth::Role::Admin,
                };
                crate::mcp_http::serve(&req.method, &req.body, &who, &mount)
            }
            Err(reply) => reply,
        };
    }
    if is_public_route(&req.method, &req.path) {
        // The editor schedules nothing, so it has no scheduler to report on.
        if let Some(reply) = probe_reply(&req.path, &state.workspace, None) {
            return reply;
        }
        if let Some(reply) = setup_route(req, &state.console, &state.workspace) {
            return reply;
        }
        if req.method == "POST" && req.path == "/api/session" {
            return web_sign_in(state, &req);
        }
        return respond_err("404 Not Found", "not found");
    }
    // Parse the route ONCE, here, and let both the gate and the dispatcher use
    // the result. They used to parse the path separately - the gate with
    // `starts_with("/api/cmd/connection")` and the dispatcher with
    // `trim_start_matches("/api/cmd/")` - and `trim_start_matches` strips its
    // prefix REPEATEDLY. So `/api/cmd//api/cmd/connection_decrypt_payload` was
    // not "a connection command" to the gate, which asked only for operator,
    // and was exactly `connection_decrypt_payload` to the dispatcher, which
    // decrypted the workspace's stored credentials. Two parsers over one string
    // is the bug; one parser is the fix.
    let cmd = req.path.strip_prefix("/api/cmd/");
    let fs_op = req.path.strip_prefix("/api/fs/");

    // Opening the editor needs operator, and an operator runs what is saved, as on
    // the console (GHSA-62j4). Handing the server something new to run, to dial or
    // to keep is an author's act, which needs admin, as deploying does there.
    // Anything touching connections, which is to say credentials, needs admin.
    let needed = match cmd {
        Some(c) if c.starts_with("connection") => console_auth::Role::Admin,
        // A replication definition holds connection details, and a reset or
        // remove throws away what a task captured: admin, as on the console.
        Some("replication_save" | "replication_destroy") => console_auth::Role::Admin,
        Some("run_pipeline") => editor_run_requirement(&state.workspace, &req.body),
        // What fires, the plans a schedule fires, and the SQL a test case
        // asserts with.
        Some("schedule_upsert" | "schedule_delete" | "plans_save" | "plans_delete" | "tests_save") => {
            console_auth::Role::Admin
        }
        // Binding a node's SQL runs it in DuckDB, and Browse and a live drift
        // check connect to whatever the node names, with secrets this server
        // resolves.
        Some("analyze_node_sql" | "source_tables") => console_auth::Role::Admin,
        Some("pipeline_trust_report") if checks_drift(&req.body) => console_auth::Role::Admin,
        // Every file in the workspace is part of what runs: its pipelines,
        // connections and tests, and the settings whose context file every run
        // reads (#424). Reading them is an operator's; changing them is not.
        _ if matches!(fs_op, Some("write" | "mkdir" | "remove")) => console_auth::Role::Admin,
        // Inspecting a source runs the query it is given.
        _ if req.path == "/api/inspect" => console_auth::Role::Admin,
        _ => console_auth::Role::Operator,
    };
    let action = if req.path.starts_with("/api/") { "editor.api" } else { "editor.open" };
    let who = state.console.identify(req.authorization.as_deref(), req.cookie.as_deref());
    let Some(who) = who else {
        // As on the console: until somebody sets the server up there is no
        // account to sign in with, so a sign-in page would be a dead end.
        if state.console.mode() == console_auth::Mode::Unclaimed {
            return respond_err("503 Service Unavailable", NOT_SET_UP);
        }
        audit::record(&state.workspace, None, action, &req.path, audit::Outcome::Unauthenticated);
        if req.method == "GET" && !req.path.starts_with("/api/") {
            return respond("401 Unauthorized", "text/html; charset=utf-8", SIGNIN_HTML.as_bytes());
        }
        return respond_err("401 Unauthorized", "sign in to use the editor");
    };
    if !who.role.allows(needed) {
        audit::record(&state.workspace, Some(&who), action, &req.path, audit::Outcome::Denied);
        return respond_403(&format!("this needs the {} role; you have {}", needed.as_str(), who.role.as_str()),
        );
    }
    if req.method == "POST" {
        audit::record(&state.workspace, Some(&who), action, &req.path, audit::Outcome::Allowed);
    }
    if req.method == "POST" {
        if let Some(cmd) = cmd {
            let cmd = cmd.to_string();
            // A panic inside a command (e.g. a source that misbehaves during a
            // live drift read) would otherwise unwind this connection's thread
            // and drop the socket, which the browser can only report as an
            // opaque "Failed to fetch". Catch it and answer with a real 500 the
            // editor can show.
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                dispatch_cmd(state, &who, &cmd, &req.body)
            }));
            return match outcome {
                Ok(r) => r,
                Err(_) => respond_err("500 Internal Server Error",
                    &format!("command '{cmd}' failed unexpectedly"),
                ),
            };
        }
        if let Some(op) = fs_op {
            return dispatch_fs(state, &op.to_string(), &req.body);
        }
    }
    if req.method == "POST" && req.path == "/api/inspect" {
        return inspect_schema(state, &req.body);
    }
    // Static frontend: map the URL path into the dist dir; unknown non-asset
    // paths fall back to index.html (SPA routing).
    serve_static(state, &req.path)
}

/// Server-side filesystem bridge for the web editor. The browser cannot touch
/// the server's disk, so the frontend's workspace file ops (read/write/list)
/// route here. Every path is confined to the workspace dir (no traversal out).
fn dispatch_fs(state: &WebState, op: &str, body: &[u8]) -> Reply {
    let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let path_arg = args.get("path").and_then(|v| v.as_str()).unwrap_or("");
    let target = match confine_to_workspace(&state.workspace, path_arg) {
        Ok(p) => p,
        Err(e) => return respond_err("400 Bad Request", &e),
    };
    match op {
        "exists" => respond_json(&serde_json::json!({ "exists": target.exists() })),
        "read" => match std::fs::read_to_string(&target) {
            Ok(content) => respond_json(&serde_json::json!({ "content": strip_bom(&content) })),
            Err(e) => respond_err("404 Not Found", &e.to_string()),
        },
        "write" => {
            let content = args.get("content").and_then(|v| v.as_str()).unwrap_or("");
            if let Some(parent) = target.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            match std::fs::write(&target, content) {
                Ok(()) => respond_json(&serde_json::json!({ "ok": true })),
                Err(e) => respond_err("500 Internal Server Error", &e.to_string()),
            }
        }
        "mkdir" => match std::fs::create_dir_all(&target) {
            Ok(()) => respond_json(&serde_json::json!({ "ok": true })),
            Err(e) => respond_err("500 Internal Server Error", &e.to_string()),
        },
        "remove" => {
            let r = if target.is_dir() { std::fs::remove_dir_all(&target) } else { std::fs::remove_file(&target) };
            match r {
                Ok(()) => respond_json(&serde_json::json!({ "ok": true })),
                Err(e) => respond_err("500 Internal Server Error", &e.to_string()),
            }
        }
        "readdir" => {
            let mut entries = Vec::new();
            if let Ok(rd) = std::fs::read_dir(&target) {
                for e in rd.flatten() {
                    let ft = e.file_type();
                    entries.push(serde_json::json!({
                        "name": e.file_name().to_string_lossy(),
                        "isFile": ft.as_ref().map(|t| t.is_file()).unwrap_or(false),
                        "isDirectory": ft.as_ref().map(|t| t.is_dir()).unwrap_or(false),
                    }));
                }
            }
            respond_json(&Value::Array(entries))
        }
        _ => respond_err("404 Not Found", &format!("unknown fs op: {}", op)),
    }
}

/// Resolve `path` (absolute or relative) and ensure it stays inside the
/// workspace even after following symlinks (including for not-yet-existing
/// write targets via their longest existing ancestor).
pub(crate) fn confine_to_workspace(workspace: &Path, path: &str) -> Result<PathBuf, String> {
    if path.is_empty() {
        return Err("path required".into());
    }
    let raw = PathBuf::from(path.replace('\\', "/"));
    let joined = if raw.is_absolute() { raw } else { workspace.join(raw) };
    // Normalize . and .. lexically.
    let mut normalized = PathBuf::new();
    for comp in joined.components() {
        use std::path::Component::*;
        match comp {
            ParentDir => {
                normalized.pop();
            }
            CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    // Resolve symlinks: canonicalize the longest existing ancestor and re-join
    // the non-existing tail. Reject dangling symlinks (symlink_metadata ok,
    // canonicalize err) because writing through one could create a file outside
    // the workspace.
    let canon_ws = workspace.canonicalize().unwrap_or_else(|_| workspace.to_path_buf());
    let mut cur = normalized.clone();
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let resolved = loop {
        match cur.canonicalize() {
            Ok(mut base) => {
                for part in tail.into_iter().rev() {
                    base.push(part);
                }
                break base;
            }
            Err(_) => {
                if cur.symlink_metadata().is_ok() {
                    return Err("path escapes the workspace".into());
                }
                match cur.file_name() {
                    Some(name) => {
                        tail.push(name.to_os_string());
                        if !cur.pop() {
                            break normalized.clone();
                        }
                    }
                    None => break normalized.clone(),
                }
            }
        }
    };
    // Compare normalized strings: tolerate \ vs /, the \\?\ prefix, and (on
    // Windows) case so the browser-built path matches the server workspace.
    let norm = |p: &Path| {
        p.to_string_lossy()
            .replace('\\', "/")
            .trim_start_matches("//?/")
            .trim_end_matches('/')
            .to_lowercase()
    };
    // A plain prefix test lets a SIBLING through: with a workspace of `/srv/duckle`,
    // the string `/srv/duckle-backup/x` starts with it. Require the boundary to fall
    // on a separator, or the paths to be equal.
    let (n, w) = (norm(&resolved), norm(&canon_ws));
    if !(n == w || n.starts_with(&format!("{w}/"))) {
        return Err("path escapes the workspace".into());
    }
    // The file bridge is reachable at operator level, while the commands that touch
    // credentials require admin. Without this, an operator reads the very things that
    // gate protects by asking for them as files: the AES key that decrypts every
    // stored secret, and the cached git token. Nothing legitimate fetches these over
    // HTTP, so they are refused for every role rather than raised to admin.
    let rel = n.strip_prefix(&w).unwrap_or("").trim_start_matches('/');
    if rel == ".duckle/keys"
        || rel.starts_with(".duckle/keys/")
        || rel == ".duckle/secrets"
        || rel.starts_with(".duckle/secrets/")
        || rel == ".duckle/console.db"
        || rel.starts_with(".duckle/console.db-")
        || rel == ".duckle/accounts.json"
        || rel.starts_with(".duckle/accounts.json.")
    {
        return Err("that path holds key material and is not reachable through the file API".into());
    }
    // The same holds for the credentials pipelines run with: secrets.env has them
    // in the clear and secrets.enc encrypted, and the editor reads neither.
    if rel == "secrets.env" || rel == "secrets.enc" {
        return Err("that file holds the workspace's secrets and is not reachable through the file API".into());
    }
    Ok(resolved)
}

/// The body of the two connection-secret commands, split out from the socket
/// so a test can drive the real path instead of re-implementing it. Encrypting
/// is strict: a failure must surface, never fall through to writing plaintext.
fn connection_secret_cmd(workspace: &Path, cmd: &str, body: &[u8]) -> Result<String, String> {
    let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let payload = args.get("payloadJson").and_then(|v| v.as_str()).unwrap_or("null");
    // The id binds each ciphertext to the connection it belongs to, so a blob
    // cannot be transplanted into another connection and decrypted there.
    let connection_id = args
        .get("connectionId")
        .and_then(|v| v.as_str())
        .unwrap_or_default();
    if cmd == "connection_encrypt_payload" {
        duckle_secrets::encrypt_payload_json(workspace, connection_id, payload)
    } else {
        duckle_secrets::decrypt_payload_json(workspace, connection_id, payload)
    }
}

fn dispatch_cmd(state: &WebState, who: &console_auth::Identity, cmd: &str, body: &[u8]) -> Reply {
    match cmd {
        // Drives the editor's runtime indicator offline -> ready.
        "ping" => respond_json(&Value::String("pong".into())),
        // What the swarm view can offer: the Anthropic sign-in on this server,
        // and which API keys its environment holds (never the keys).
        "swarm_status" => match crate::swarm_relay::status() {
            Ok(v) => respond_json(&v),
            Err(e) => respond_err("503 Service Unavailable", &e),
        },
        // The Schedules dialog. These had no web implementation, and the shim
        // turns a missing command into an empty answer, so the list always read
        // "No schedules yet" and a save was dropped as if it had worked. They
        // edit the workspace's one schedule store under the same rules as the
        // desktop. This editor does not FIRE schedules; `duckle-runner serve` on
        // the same workspace does, and the dialog says so.
        "schedule_list" => match duckle_duckdb_engine::schedules::load(&state.workspace) {
            Ok(list) => respond_json(&serde_json::to_value(&list).unwrap_or(json!([]))),
            Err(e) => respond_err("500 Internal Server Error", &e),
        },
        "schedule_upsert" => {
            use duckle_duckdb_engine::schedules;
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let mut schedule: schedules::Schedule =
                match serde_json::from_value(args.get("schedule").cloned().unwrap_or(Value::Null)) {
                    Ok(s) => s,
                    Err(e) => return respond_err("400 Bad Request", &format!("bad schedule: {e}")),
                };
            if let Err(e) = schedules::validate(&schedule) {
                return respond_err("400 Bad Request", &e);
            }
            if schedule.id.is_empty() {
                schedule.id = schedules::new_id();
            }
            // The process that fires it arms its own next run.
            schedule.next_run_at = None;
            let saved = schedule.clone();
            match schedules::update(&state.workspace, move |list| schedules::merge_saved(list, saved)) {
                Ok(_) => respond_json(&serde_json::to_value(&schedule).unwrap_or(Value::Null)),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        "schedule_delete" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let Some(id) = args.get("id").and_then(Value::as_str).map(str::to_string) else {
                return respond_err("400 Bad Request", "missing id");
            };
            match duckle_duckdb_engine::schedules::update(&state.workspace, move |list| {
                list.retain(|s| s.id != id)
            }) {
                Ok(_) => respond_json(&json!({ "ok": true })),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        // The Stop button: the caller's own runs, never anyone else's.
        "cancel_pipeline" => {
            respond_json(&json!({ "cancelled": state.editor_runs.cancel(&who.label) }))
        }
        // Connection secrets, encrypted at rest with the same AES-256-GCM
        // primitives and the same per-workspace key the desktop app uses, so a
        // workspace stays readable whichever edition wrote it.
        //
        // These two used to echo the payload back unchanged, which meant the
        // self-hosted web edition wrote passwords to connections/*.json in
        // clear text while the desktop encrypted them - the same product
        // quietly downgrading its own security depending on how it was
        // launched. Encrypt is strict, because failing to encrypt must never
        // fall through to writing plaintext. Decrypt is lenient by design:
        // when there is no key yet, or a field is still plain, the payload is
        // returned as-is so connections saved before this change keep opening.
        "connection_encrypt_payload" | "connection_decrypt_payload" => {
            match connection_secret_cmd(&state.workspace, cmd, body) {
                Ok(out) => respond_json(&Value::String(out)),
                Err(e) => respond_err("500 Internal Server Error",
                    &format!("connection secrets: {e}"),
                ),
            }
        }
        // Execute a pipeline on the server engine and return the RunResult (the
        // same shape the desktop returns). The frontend reads the final result
        // from this response; live per-stage events (the Channel) are not
        // streamed in the MVP. Concurrency is bounded by run_lock (1 by default).
        "run_pipeline" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let mut doc: PipelineDoc = match serde_json::from_value(args.get("pipeline").cloned().unwrap_or(Value::Null)) {
                Ok(d) => d,
                Err(e) => return respond_err("400 Bad Request", &format!("bad pipeline: {}", e)),
            };
            if !who.role.allows(console_auth::Role::Admin) {
                match saved_run_of(&state.workspace, &args) {
                    Some(saved) => doc = saved,
                    None => return respond_403(SAVED_RUNS_ONLY),
                }
            }
            // Saved Salesforce connection refs resolve server-side against this
            // workspace (#166 stage 2) - the browser never sees the secret.
            if let Err(e) = duckle_secrets::resolve_connection_refs(&state.workspace, &mut doc.nodes) {
                return respond_err("400 Bad Request", &e);
            }
            // Same placeholder resolution as /api/run (execute_one) and the
            // desktop: expand ${ENV:KEY} secrets - so a connection field stored as
            // ${ENV:...} still resolves after ref injection (#166 stage 2) - then the
            // workspace context, then the ${date}/${datetime} builtins.
            let env_file = state.workspace.join("secrets.env");
            if let Err(e) = crate::apply_env_pass(&mut doc, &state.workspace, &env_file) {
                return respond_err("400 Bad Request", &e);
            }
            if let Err(e) = apply_editor_params(&mut doc, &args) {
                return respond_err("400 Bad Request", &e);
            }
            duckle_duckdb_engine::context::apply_workspace_context_then_time(&mut doc, &state.workspace);
            let name = editor_state_name(&state.workspace, &args).unwrap_or_else(|| "web".to_string());
            let engine = DuckdbEngine::new(state.duckdb.clone());
            // Registered before the queue, so a Stop pressed while it waits lands.
            let _running = state.editor_runs.start(&who.label, &engine);
            let (_guard, pool, queued_ms) = state.run_lock.acquire(&doc.resource_pool);
            let receipt = begin_editor_run(
                &state.workspace,
                &doc,
                &name,
                args.get("pipelineId").and_then(|v| v.as_str()),
                "web",
                Some((pool, queued_ms)),
            );
            let result = engine.execute_pipeline_named(&doc, &name);
            duckle_duckdb_engine::retry::finish(
                &state.workspace,
                receipt,
                &result.status,
                duckle_duckdb_engine::retry::nodes_of(&result),
            );
            record_editor_history(&state.workspace, args.get("pipelineId").and_then(|v| v.as_str()), &result, "web");
            match serde_json::to_value(&result) {
                Ok(v) => respond_json(&v),
                Err(e) => respond_err("500 Internal Server Error", &e.to_string()),
            }
        }
        // Plans: several pipelines in ordered steps. Authoring only - these are the store
        // operations, mirroring the desktop's plans_* commands so the same editor works in
        // both. RUNNING a plan is not here: that needs the run lock, per-pipeline run
        // history and alerting the console's `/api/plans/run` already does, and a second
        // implementation of it is exactly how the two schedulers came to disagree about
        // what a schedule meant. The editor says so rather than running it differently.
        //
        // The workspace the desktop sends is ignored: this process knows the only workspace
        // it serves, and a browser must not be able to name a directory on the server.
        // Backfill, for the shared editor's Backfill panel. Without these the
        // panel is dead in the web edition while working on the desktop - the
        // parity gap #75 exists to prevent. The argument names match the Tauri
        // commands, because the same React code calls both.
        //
        // The workspace is ALWAYS this server's, never the one in the payload:
        // a browser must not be able to point a state edit at another folder.
        // The global context file's values, which the editor needs before a run:
        // to know which ${KEY} is already bound, and to let the file win over a
        // static context default as it does on the desktop. This server's own
        // workspace is read, never the one the request names.
        "settings_load_context_vars" => respond_json(
            &serde_json::to_value(duckle_duckdb_engine::context::context_file_vars(&state.workspace))
                .unwrap_or(json!({})),
        ),
        // The History tab. Same answer as the desktop's run_history: this
        // pipeline's retained runs, newest first. The id names the history file,
        // so one that is not a plain file name is refused.
        "run_history" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            match args.get("pipelineId").and_then(|v| v.as_str()).filter(|id| plain_file_name(id)) {
                Some(id) => {
                    let mut records = load_run_history(&state.workspace, id);
                    records.reverse();
                    respond_json(&serde_json::to_value(&records).unwrap_or(json!([])))
                }
                None => respond_err("400 Bad Request", "missing or invalid pipelineId"),
            }
        }
        // The Tests tab, on the same file `duckle test` runs. The workspace is this
        // server's, as for every command here.
        "tests_load" | "tests_save" | "tests_run" => {
            use duckle_duckdb_engine::testsuite;
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let Some(id) = args.get("pipelineId").and_then(Value::as_str) else {
                return respond_err("400 Bad Request", "missing pipelineId");
            };
            let answer = match cmd {
                "tests_load" => testsuite::load(&state.workspace, id).map(|s| json!(s)),
                "tests_save" => testsuite::save(&state.workspace, id, &args["suite"]).map(|()| json!({ "ok": true })),
                _ => std::env::current_exe().map_err(|e| e.to_string()).and_then(|runner| {
                    // A test run is a pipeline run, so it waits its turn in that pipeline's
                    // pool. A pipeline that cannot be read has no pool, and the run below
                    // says what is wrong with it.
                    testsuite::path(&state.workspace, id)?;
                    let file = state.workspace.join("pipelines").join(format!("{id}.json"));
                    let resource_pool = std::fs::read_to_string(file)
                        .ok()
                        .and_then(|t| serde_json::from_str::<PipelineDoc>(strip_bom(&t)).ok())
                        .map(|doc| doc.resource_pool)
                        .unwrap_or_default();
                    let (_guard, _pool, _queued) = state.run_lock.acquire(&resource_pool);
                    testsuite::run(
                        &runner,
                        &state.duckdb,
                        &state.workspace,
                        id,
                        args.get("record").and_then(Value::as_bool).unwrap_or(false),
                        args.get("caseName").and_then(Value::as_str),
                    )
                }),
            };
            match answer {
                Ok(v) => respond_json(&v),
                Err(e) => respond_err("400 Bad Request", &e),
            }
        }
        "watermark_list" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            match editor_state_name(&state.workspace, &args) {
                Some(name) => {
                    let entries = duckle_duckdb_engine::watermark::list(&state.workspace, &name);
                    respond_json(&serde_json::to_value(&entries).unwrap_or(json!([])))
                }
                None => respond_err("400 Bad Request", "missing pipelineId or pipelineName"),
            }
        }
        "watermark_set" => {
            use duckle_duckdb_engine::watermark as wm;
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let name = editor_state_name(&state.workspace, &args);
            let node = args.get("nodeId").and_then(|v| v.as_str());
            let (name, node) = match (name.as_deref(), node) {
                (Some(n), Some(d)) => (n, d),
                _ => return respond_err("400 Bad Request", "missing pipelineId or pipelineName, or nodeId"),
            };
            // Same engine guard as every other surface: a write that would
            // replace a different kind of state is refused, not applied.
            let done = if args.get("kind").and_then(|v| v.as_str()) == Some("snapshot") {
                match args.get("value").and_then(|v| v.as_str()).and_then(|v| v.parse::<u64>().ok()) {
                    Some(id) => wm::set_snapshot(&state.workspace, name, node, id),
                    None => return respond_err("400 Bad Request", "snapshot value must be a number"),
                }
            } else {
                match args.get("value").and_then(|v| v.as_str()) {
                    Some(v) => wm::set_incremental(
                        &state.workspace,
                        name,
                        node,
                        v,
                        args.get("valueType").and_then(|t| t.as_str()),
                    ),
                    None => return respond_err("400 Bad Request", "missing value"),
                }
            };
            match done {
                Ok(()) => respond_json(&json!({ "ok": true })),
                Err(e) => respond_err("400 Bad Request", &e.to_string()),
            }
        }
        "watermark_clear" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            match (editor_state_name(&state.workspace, &args), args.get("nodeId").and_then(|v| v.as_str())) {
                (Some(name), Some(node)) => {
                    match duckle_duckdb_engine::watermark::clear(&state.workspace, &name, node) {
                        Ok(()) => respond_json(&json!({ "ok": true })),
                        Err(e) => respond_err("400 Bad Request", &e.to_string()),
                    }
                }
                _ => respond_err("400 Bad Request", "missing pipelineId or pipelineName, or nodeId"),
            }
        }
        "plans_list" => match duckle_duckdb_engine::plans::load(&state.workspace) {
            Ok(list) => respond_json(&serde_json::to_value(&list).unwrap_or(json!([]))),
            Err(e) => respond_err("500 Internal Server Error", &e),
        },
        "plans_save" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let mut plan: duckle_duckdb_engine::plans::Plan =
                match serde_json::from_value(args.get("plan").cloned().unwrap_or(Value::Null)) {
                    Ok(p) => p,
                    Err(e) => return respond_err("400 Bad Request", &format!("that is not a plan: {e}")),
                };
            if let Err(e) = duckle_duckdb_engine::plans::prepare_for_save(&state.workspace, &mut plan) {
                return respond_err("400 Bad Request", &e);
            }
            match duckle_duckdb_engine::plans::update(&state.workspace, move |list| {
                list.retain(|p| p.id != plan.id);
                list.push(plan);
                list.sort_by(|a, b| a.id.cmp(&b.id));
            }) {
                Ok(list) => respond_json(&serde_json::to_value(&list).unwrap_or(json!([]))),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        "plans_delete" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let id = args.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            match duckle_duckdb_engine::plans::update(&state.workspace, move |list| {
                list.retain(|p| p.id != id)
            }) {
                Ok(list) => respond_json(&serde_json::to_value(&list).unwrap_or(json!([]))),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        // Duckle Replication from the Home tile: the functions the console's
        // /api/replications routes call, so both answer alike.
        "replication_list" => respond_json(&json!(duckle_duckdb_engine::replication::list(&state.workspace))),
        "replication_get" | "replication_control" | "replication_save" | "replication_destroy" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let by = who.label.as_str();
            let result = match cmd {
                "replication_get" => match args.get("task").and_then(|v| v.as_str()) {
                    Some(task) => duckle_duckdb_engine::replication::view(&state.workspace, task),
                    None => Err("missing task".to_string()),
                },
                "replication_control" => crate::replicate_cmd::api_action(&state.workspace, &state.duckdb, &args, by),
                "replication_save" => crate::replicate_cmd::api_save(&state.workspace, &args, by),
                _ => crate::replicate_cmd::api_destroy(&state.workspace, &state.duckdb, &args, by),
            };
            match result {
                Ok(v) => respond_json(&v),
                Err(e) => respond_err("400 Bad Request", &e),
            }
        }
        // Test a connection as the Connections editor holds it, saved or not.
        // The name starts with "connection", so the gate above asked for admin.
        "connection_test" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let payload = args.get("payload").cloned().unwrap_or(Value::Null);
            let engine = DuckdbEngine::new(state.duckdb.clone());
            respond_json(&serde_json::to_value(engine.test_connection(&payload)).unwrap_or(json!({})))
        }
        // #413: Browse on a source node: the tables and views it can read. Its
        // name does not start with "connection", so operator, as running the node
        // is: the saved connection is resolved here and never sent back.
        "source_tables" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let component = args.get("component").and_then(|v| v.as_str()).unwrap_or("").to_string();
            let mut props = args.get("props").cloned().unwrap_or_else(|| json!({}));
            if let Err(e) = duckle_secrets::resolve_connection_ref_props(&state.workspace, &component, &mut props) {
                return respond_err("400 Bad Request", &e);
            }
            let engine = DuckdbEngine::new(state.duckdb.clone());
            respond_json(&serde_json::to_value(engine.source_tables(&component, &props)).unwrap_or(json!({})))
        }
        // Compile to per-stage SQL for the Plan tab.
        "compile_pipeline" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let mut doc: PipelineDoc = match serde_json::from_value(args.get("pipeline").cloned().unwrap_or(Value::Null)) {
                Ok(d) => d,
                Err(e) => return respond_err("400 Bad Request", &format!("bad pipeline: {}", e)),
            };
            duckle_duckdb_engine::context::apply_workspace_context(&mut doc, &state.workspace);
            // Saved connections resolve as a run resolves them (#363), so a node
            // that takes its host from one plans instead of "host required".
            // compile_pipeline_sql still replaces secret values with placeholders.
            if let Err(e) = duckle_secrets::resolve_connection_refs(&state.workspace, &mut doc.nodes) {
                return respond_err("400 Bad Request", &e);
            }
            match duckle_duckdb_engine::compile_pipeline_sql(&doc) {
                Ok(stages) => match serde_json::to_value(&stages) {
                    Ok(v) => respond_json(&v),
                    Err(e) => respond_err("500 Internal Server Error", &e.to_string()),
                },
                Err(e) => respond_err("400 Bad Request", &e.to_string()),
            }
        }
        // #314. The web editor had none of the binder primitive at all: an
        // unknown command 404s and the web shim turns a 404 into a null no-op,
        // so the whole feature was silently dead here while the desktop had it.
        // `apply_workspace_context` first, like every other command on this
        // path and unlike the desktop one - without it a `${workspace}` in SQL
        // binds differently on the two surfaces.
        "analyze_node_sql" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let mut doc: PipelineDoc = match serde_json::from_value(args.get("pipeline").cloned().unwrap_or(Value::Null)) {
                Ok(d) => d,
                Err(e) => return respond_err("400 Bad Request", &format!("bad pipeline: {}", e)),
            };
            duckle_duckdb_engine::context::apply_workspace_context(&mut doc, &state.workspace);
            let engine = DuckdbEngine::new(state.duckdb.clone());
            // One node, with the upstream columns the EDITOR resolved - the
            // same call and the same arguments the desktop command makes.
            // Deriving them here instead would answer a subtly different
            // question on the two surfaces, which is the divergence #75 exists
            // to stop.
            let node_id = args
                .get("nodeId")
                .or_else(|| args.get("node"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let inputs: Vec<(String, Vec<duckle_duckdb_engine::Column>)> =
                serde_json::from_value(args.get("inputs").cloned().unwrap_or(json!([])))
                    .unwrap_or_default();
            match engine.analyze_node_sql(&doc, &node_id, &inputs) {
                Ok(analysis) => match serde_json::to_value(&analysis) {
                    Ok(v) => respond_json(&v),
                    Err(e) => respond_err("500 Internal Server Error", &e.to_string()),
                },
                Err(e) => respond_err("400 Bad Request", &e.to_string()),
            }
        }
        // #307: the same list the desktop gets, so an external component appears
        // in the web editor's palette too. Read from manifests; nothing runs.
        "external_components" => {
            let (found, problems) = duckle_duckdb_engine::plugin::discover(&state.workspace);
            respond_json(&json!({
                "components": found
                    .iter()
                    .map(duckle_duckdb_engine::plugin::as_catalog_entry)
                    .collect::<Vec<_>>(),
                "problems": problems,
            }))
        }
        // #314: the same completion the desktop gets, so the web editor is not
        // a lesser place to write SQL.
        "complete_node_sql" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let mut doc: PipelineDoc = match serde_json::from_value(args.get("pipeline").cloned().unwrap_or(Value::Null)) {
                Ok(d) => d,
                Err(e) => return respond_err("400 Bad Request", &format!("bad pipeline: {}", e)),
            };
            duckle_duckdb_engine::context::apply_workspace_context(&mut doc, &state.workspace);
            let node_id = args.get("nodeId").and_then(Value::as_str).unwrap_or_default().to_string();
            let inputs: Vec<(String, Vec<duckle_duckdb_engine::Column>)> =
                serde_json::from_value(args.get("inputs").cloned().unwrap_or(json!([])))
                    .unwrap_or_default();
            let cursor = args.get("cursor").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(12) as usize;
            let engine = DuckdbEngine::new(state.duckdb.clone());
            match engine.complete_node_sql(&doc, &node_id, &inputs, cursor, limit) {
                Ok(items) => respond_json(&serde_json::to_value(&items).unwrap_or_default()),
                Err(e) => respond_err("400 Bad Request", &e.to_string()),
            }
        }
        // "From SQL": the same conversion as the desktop command. Without an arm
        // here the shim would answer with nothing and the template would open
        // an empty canvas on the web.
        "pipeline_from_sql" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let sql = args.get("sql").and_then(|v| v.as_str()).unwrap_or_default();
            let engine = DuckdbEngine::new(state.duckdb.clone());
            match engine.pipeline_from_sql(sql) {
                Ok((pipeline, kept_whole)) => respond_json(&json!({ "pipeline": pipeline, "keptWhole": kept_whole })),
                Err(e) => respond_err("400 Bad Request", &e.to_string()),
            }
        }
        "pipeline_column_lineage" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let mut doc: PipelineDoc = match serde_json::from_value(args.get("pipeline").cloned().unwrap_or(Value::Null)) {
                Ok(d) => d,
                Err(e) => return respond_err("400 Bad Request", &format!("bad pipeline: {}", e)),
            };
            duckle_duckdb_engine::context::apply_workspace_context(&mut doc, &state.workspace);
            let engine = DuckdbEngine::new(state.duckdb.clone());
            match engine.pipeline_column_lineage(&doc) {
                Ok(result) => match serde_json::to_value(&result) {
                    Ok(v) => respond_json(&v),
                    Err(e) => respond_err("500 Internal Server Error", &e.to_string()),
                },
                Err(e) => respond_err("400 Bad Request", &e.to_string()),
            }
        }
        // Trust scorecard for the open pipeline (compile + structural risks +
        // ungoverned PII). Static by default; with checkDrift it also reads each
        // source's live schema (resolving ${workspace} against this server's
        // workspace first). Matches the desktop command and the MCP tool.
        "pipeline_trust_report" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let pipeline = args.get("pipeline").cloned().unwrap_or(Value::Null);
            let check_drift = checks_drift(body);
            if check_drift {
                if let Ok(mut doc) = serde_json::from_value::<PipelineDoc>(pipeline.clone()) {
                    duckle_duckdb_engine::context::apply_workspace_context_then_time(&mut doc, &state.workspace);
                    let resolved = match serde_json::to_value(&doc) {
                        Ok(v) => v,
                        Err(e) => return respond_err("500 Internal Server Error", &e.to_string()),
                    };
                    let engine = DuckdbEngine::new(state.duckdb.clone());
                    let report = duckle_duckdb_engine::trust::trust_report(&resolved, Some(&engine));
                    return respond_json(&report);
                }
            }
            let report = duckle_duckdb_engine::trust::trust_report(&pipeline, None);
            respond_json(&report)
        }
        // The Data Catalog panel: the engine calls the desktop commands make,
        // against this server's workspace, never the one the request names.
        "workspace_catalog" => catalog_reply(duckle_duckdb_engine::catalog::view(&state.workspace)),
        "workspace_catalog_rebuild" => catalog_reply(
            duckle_duckdb_engine::catalog::build_and_save(&state.workspace)
                .and_then(|_| duckle_duckdb_engine::catalog::view(&state.workspace)),
        ),
        "workspace_catalog_annotate" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let text = |key: &str| args.get(key).and_then(|v| v.as_str()).map(str::to_string);
            let tags = args
                .get("tags")
                .and_then(|v| v.as_array())
                .map(|list| list.iter().filter_map(|t| t.as_str().map(str::to_string)).collect());
            match duckle_duckdb_engine::catalog::annotate(
                &state.workspace,
                args.get("pipelines").and_then(|v| v.as_bool()).unwrap_or(false),
                &text("name").unwrap_or_default(),
                text("owner"),
                text("contact"),
                text("description"),
                tags,
            ) {
                Ok(()) => catalog_reply(duckle_duckdb_engine::catalog::view(&state.workspace)),
                Err(e) => respond_err("400 Bad Request", &e),
            }
        }
        "workspace_catalog_inspect" => {
            let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
            let asset = args.get("asset").and_then(|v| v.as_str()).unwrap_or_default();
            match duckle_duckdb_engine::catalog::inspect_target(&state.workspace, asset) {
                Ok((format, props)) => match DuckdbEngine::new(state.duckdb.clone()).inspect(&format, props) {
                    Ok(inspection) => respond_json(&json!(inspection
                        .schema
                        .iter()
                        .map(|c| c.name.clone())
                        .collect::<Vec<_>>())),
                    Err(e) => respond_err("422 Unprocessable Entity", &e.to_string()),
                },
                Err(e) => respond_err("400 Bad Request", &e),
            }
        }
        // Tells the browser editor which server workspace it is editing, so it
        // can auto-load it (there is no native folder picker on the web).
        "web_bootstrap" => respond_json(&serde_json::json!({ "workspace": state.workspace.to_string_lossy() }),
        ),
        // The browser build skips the engine-setup gate, but answer truthfully.
        "engine_status" => respond_json(&serde_json::json!([{
                "id": "duckdb",
                "name": "DuckDB",
                "description": "DuckDB engine",
                "required": true,
                "installed": true,
                "outdated": false,
                "version": "2.0.1",
                "target_version": "2.0.1",
                "path": state.duckdb.to_string_lossy(),
                "available": true,
            }]),
        ),
        // Genuinely unknown commands get a real 404 (correct HTTP semantics for
        // typos and for non-browser callers like curl/tools). Desktop-only
        // commands the shared frontend still invokes on the web build are kept
        // graceful by the web shim, which maps a 404 to a null no-op so the
        // editor keeps booting.
        _ => respond_err("404 Not Found", &format!("unknown command: {}", cmd)),
    }
}

/// Run a pipeline and STREAM its progress to the browser as Server-Sent Events:
/// each engine PipelineEvent is a `data:` line; the final RunResult is an

/// #259: record a run the web editor started.
///
/// The editor's Run button does not go through `execute_one_with` - it streams,
/// and run-to-here needs a target - so without this the two most-used console
/// run paths recorded nothing addressable. Returns the receipt to finish with.
fn begin_editor_run(
    workspace: &std::path::Path,
    doc: &PipelineDoc,
    name: &str,
    // The id the editor saved the pipeline under, which names its file.
    pipeline_id: Option<&str>,
    trigger: &str,
    // #289: recorded on the receipt so an editor or streaming run answers the
    // same "which pool, and how long did it wait" as a scheduled one.
    admission: Option<(String, u64)>,
) -> duckle_duckdb_engine::retry::RunReceipt {
    let hash = duckle_duckdb_engine::retry::pipeline_hash(doc);
    let run_id = duckle_duckdb_engine::retry::new_run_id(name, trigger);
    // The editor saves a pipeline as pipelines/<id>.json, so that is the file a
    // retry has to read. The receipt used the display name, which is not a file,
    // and retry could not find the pipeline of any web run. Both values come
    // from the browser, so one that is not a plain file name does not get to
    // name a path.
    let stem = pipeline_id
        .filter(|id| plain_file_name(id))
        .or(Some(name).filter(|n| plain_file_name(n)))
        .unwrap_or("web");
    let receipt = duckle_duckdb_engine::retry::begin(
        workspace,
        &run_id,
        trigger,
        name,
        &workspace.join("pipelines").join(format!("{stem}.json")).display().to_string(),
        &hash,
        None,
    );
    let receipt = duckle_duckdb_engine::retry::RunReceipt {
        components: duckle_duckdb_engine::plugin::used_by(
            workspace,
            &serde_json::to_value(doc).unwrap_or_default(),
        ),
        ..receipt
    };
    match admission {
        None => {
            let _ = duckle_duckdb_engine::retry::write(workspace, &receipt);
            receipt
        }
        Some((pool, queue_ms)) => {
            let receipt = duckle_duckdb_engine::retry::RunReceipt {
                resource_pool: Some(pool),
                queue_ms: Some(queue_ms),
                ..receipt
            };
            let _ = duckle_duckdb_engine::retry::write(workspace, &receipt);
            receipt
        }
    }
}

/// The name an editor request keeps its saved state under: the pipeline's file,
/// as every other run of it does. See `watermark::editor_state_name`.
fn editor_state_name(workspace: &Path, args: &Value) -> Option<String> {
    duckle_duckdb_engine::watermark::editor_state_name(
        Some(workspace),
        args.get("pipelineId").and_then(|v| v.as_str()),
        args.get("pipelineName").and_then(|v| v.as_str()),
    )
}

/// GHSA-62j4: the role an editor run needs. Running a pipeline as it is saved is
/// an operator's, as it is on the console. Any other run hands the server steps
/// to execute, and every step is code - a query, a sink's path, a command - so
/// it is an author's act, which on this server is an administrator's.
fn editor_run_requirement(workspace: &Path, body: &[u8]) -> console_auth::Role {
    let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    match saved_run_of(workspace, &args) {
        Some(_) => console_auth::Role::Operator,
        None => console_auth::Role::Admin,
    }
}

/// Why an operator's editor run was refused, when the page and the saved file
/// stopped agreeing between the gate and the run.
const SAVED_RUNS_ONLY: &str =
    "an operator runs a pipeline as it is saved; running an unsaved or edited one needs the admin role";

/// The saved pipeline an editor run is a run of: the file its id names, when the
/// page shows the same steps and links. The page's copy is never what runs for an
/// operator. The editor fills its placeholders in before sending it, so a step's
/// settings cannot be compared, and the saved file is resolved here instead, as
/// a console run is. None for a pipeline never saved, or one whose steps or links
/// have changed since.
fn saved_run_of(workspace: &Path, args: &Value) -> Option<PipelineDoc> {
    let id = args.get("pipelineId").and_then(Value::as_str).filter(|id| plain_file_name(id))?;
    let text = std::fs::read_to_string(workspace.join("pipelines").join(format!("{id}.json"))).ok()?;
    let saved: PipelineDoc = serde_json::from_str(strip_bom(&text)).ok()?;
    let sent: PipelineDoc = serde_json::from_value(args.get("pipeline")?.clone()).ok()?;
    (graph_of(&sent) == graph_of(&saved)).then_some(saved)
}

/// Which step is which component, whether it is switched off, and what feeds
/// what, in order, so the order the editor holds them in does not count.
type Graph = (Vec<(String, String, bool)>, Vec<(String, String, String, String)>);

fn graph_of(doc: &PipelineDoc) -> Graph {
    let mut steps: Vec<_> = doc
        .nodes
        .iter()
        .map(|n| (n.id.clone(), n.data.component_id.clone().unwrap_or_default(), n.data.disabled.unwrap_or(false)))
        .collect();
    let mut links: Vec<_> = doc
        .edges
        .iter()
        .map(|e| {
            let handle = |h: &Option<String>| h.clone().unwrap_or_default();
            (e.source.clone(), handle(&e.source_handle), e.target.clone(), handle(&e.target_handle))
        })
        .collect();
    steps.sort();
    links.sort();
    (steps, links)
}

/// Does a trust report ask for a live drift check? One reading, for the gate and
/// the command both.
fn checks_drift(body: &[u8]) -> bool {
    serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|args| args.get("checkDrift").and_then(Value::as_bool))
        .unwrap_or(false)
}

/// A value from the browser that may name a file: not empty, not `.` or `..`,
/// and with no separator, drive colon or NUL.
fn plain_file_name(s: &str) -> bool {
    !s.is_empty() && s != "." && s != ".." && !s.contains(['/', '\\', ':', '\0'])
}

/// Add an editor run to its pipeline's run history, which the History tab
/// reads, as the desktop does for its own runs. A run with no usable id has no
/// history file to add to.
fn record_editor_history(
    workspace: &Path,
    pipeline_id: Option<&str>,
    result: &duckle_duckdb_engine::RunResult,
    trigger: &str,
) {
    if let Some(id) = pipeline_id.filter(|id| plain_file_name(id)) {
        let record = RunRecord::from_result_in(workspace, id, result, trigger);
        duckle_duckdb_engine::record_run(workspace, id, record);
    }
}

/// `event: result` line. The frontend turns these back into the same live
/// per-node animation the desktop gets from the Tauri Channel.
/// #317: the parameter values an editor run carries, through the boundary every
/// other surface's run goes through: the pipeline's declared contract checks
/// them, fills its defaults, and treats each one as a value, not statement text.
/// Called where the console's run calls it, after the env pass and before the
/// workspace context, so the two agree on what wins.
fn apply_editor_params(doc: &mut PipelineDoc, args: &Value) -> Result<(), String> {
    let params: std::collections::HashMap<String, String> = args
        .get("params")
        .and_then(Value::as_object)
        .map(|o| o.iter().filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string()))).collect())
        .unwrap_or_default();
    duckle_duckdb_engine::context::apply_params(doc, &params).map(|_| ())
}

fn run_stream(
    stream: &mut TcpStream,
    state: &WebState,
    who: &console_auth::Identity,
    body: &[u8],
) -> Result<(), String> {
    let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let mut doc: PipelineDoc = match serde_json::from_value(args.get("pipeline").cloned().unwrap_or(Value::Null)) {
        Ok(d) => d,
        Err(e) => {
            let msg = format!("bad pipeline: {}", e);
            return write_reply(stream, &respond_err("400 Bad Request", &msg));
        }
    };
    if !who.role.allows(console_auth::Role::Admin) {
        match saved_run_of(&state.workspace, &args) {
            Some(saved) => doc = saved,
            None => return write_reply(stream, &respond_403(SAVED_RUNS_ONLY)),
        }
    }
    // Saved Salesforce connection refs resolve server-side against this
    // workspace (#166 stage 2) - the browser never sees the secret.
    if let Err(e) = duckle_secrets::resolve_connection_refs(&state.workspace, &mut doc.nodes) {
        return write_reply(stream, &respond_err("400 Bad Request", &e));
    }
    // Same placeholder resolution as /api/run (execute_one) and the desktop:
    // expand ${ENV:KEY} secrets - so a connection field stored as ${ENV:...}
    // still resolves after ref injection (#166 stage 2) - then the workspace
    // context, then the ${date}/${datetime} builtins.
    let env_file = state.workspace.join("secrets.env");
    if let Err(e) = crate::apply_env_pass(&mut doc, &state.workspace, &env_file) {
        return write_reply(stream, &respond_err("400 Bad Request", &e));
    }
    if let Err(e) = apply_editor_params(&mut doc, &args) {
        return write_reply(stream, &respond_err("400 Bad Request", &e));
    }
    duckle_duckdb_engine::context::apply_workspace_context_then_time(&mut doc, &state.workspace);
    let name = editor_state_name(&state.workspace, &args).unwrap_or_else(|| "web".to_string());
    // Optional run-to-here target: when set, the engine runs only the subgraph
    // up to and including this node (partial run).
    let target = args
        .get("targetNodeId")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    // SSE response head (no Content-Length; we stream until the run ends).
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n";
    stream.write_all(head.as_bytes()).map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;

    // The web editor runs through here, so this run stops at breakpoints on
    // links; a scheduled run of the same file does not ask, and runs on.
    let engine = DuckdbEngine::new(state.duckdb.clone()).with_breakpoints();
    // #372: a run-to-here that is mapping its target may ask to keep more of its
    // rows than the 100 every step keeps. Only the target grows; a full run has
    // none, so the engine ignores it there.
    let engine = match args.get("previewRows").and_then(|v| v.as_u64()) {
        Some(rows) => engine.with_target_preview_rows(rows as usize),
        None => engine,
    };
    // Registered before the queue, so a Stop pressed while it waits lands.
    let _running = state.editor_runs.start(&who.label, &engine);
    let (_guard, pool, queued_ms) = state.run_lock.acquire(&doc.resource_pool);
    // A second handle to the same socket for the event callback (the run is
    // synchronous, so events stream first, the result line follows).
    let mut ev = stream.try_clone().map_err(|e| e.to_string())?;
    // Run-to-here is still a run, and the one an operator is most likely to
    // want to find again.
    let receipt = begin_editor_run(
        &state.workspace,
        &doc,
        &name,
        args.get("pipelineId").and_then(|v| v.as_str()),
        if target.is_some() { "web-partial" } else { "web" },
        Some((pool, queued_ms)),
    );
    let result = engine.execute_pipeline_with_events(&doc, target.as_deref(), Some(&name), |evt| {
        if let Ok(j) = serde_json::to_string(&evt) {
            let _ = ev.write_all(format!("data: {}\n\n", j).as_bytes());
            let _ = ev.flush();
        }
    });
    duckle_duckdb_engine::retry::finish(
        &state.workspace,
        receipt,
        &result.status,
        duckle_duckdb_engine::retry::nodes_of(&result),
    );
    record_editor_history(
        &state.workspace,
        args.get("pipelineId").and_then(|v| v.as_str()),
        &result,
        if target.is_some() { "web-partial" } else { "web" },
    );
    let rj = serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_string());
    stream
        .write_all(format!("event: result\ndata: {}\n\n", rj).as_bytes())
        .map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;
    Ok(())
}

/// Run the agent swarm in this workspace and stream its events.
///
/// The workspace and the DuckDB binary are this server's, whatever the request
/// says: an editor user points the swarm at a goal, not at a folder.
/// Who may start a swarm: an administrator, whatever its kind. A pipeline
/// swarm's agents write pipeline files and run them, and a replication swarm's
/// save and reset a replication task, and each of those is an author's act
/// (GHSA-62j4), as it is on /api/deploy and /api/replications/definition.
fn swarm_gate(req: &Request, state: &WebState) -> Result<console_auth::Identity, Reply> {
    web_gate(req, state, console_auth::Role::Admin, "editor.api")
}

/// The request the swarm gets: the page's, run in this server's workspace with
/// its DuckDB, and for whoever signed in to start it, by this server's word
/// rather than the page's: each replication action is recorded as theirs.
/// None when the page sent no JSON object.
fn swarm_request(state: &WebState, who: &console_auth::Identity, body: &[u8]) -> Option<Value> {
    let mut request: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    if !request.is_object() {
        return None;
    }
    request["workspace"] = json!(state.workspace.to_string_lossy());
    request["duckdb"] = json!(state.duckdb.to_string_lossy());
    request["by"] = json!(who.label);
    Some(request)
}

fn swarm_stream(stream: &mut TcpStream, state: &WebState, who: &console_auth::Identity, body: &[u8]) -> Result<(), String> {
    let Some(request) = swarm_request(state, who, body) else {
        return write_reply(stream, &respond_err("400 Bad Request", "expected a JSON request"));
    };
    if let Err(e) = crate::swarm_relay::server() {
        return write_reply(stream, &respond_err("503 Service Unavailable", &e));
    }
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\n\r\n";
    stream.write_all(head.as_bytes()).map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())?;
    crate::swarm_relay::stream(stream, &request)
}

fn catalog_reply(view: Result<duckle_duckdb_engine::catalog::CatalogView, String>) -> Reply {
    match view {
        Ok(view) => respond_json(&json!(view)),
        Err(e) => respond_err("500 Internal Server Error", &e),
    }
}

/// Web-editor autodetect (issue #148). The browser cannot read the server's
/// sources, so schema inspection routes here and drives the SAME engine.inspect
/// the desktop `autodetect_schema` command uses: real driver reads, ${ENV:...}
/// resolved engine-side, and honest errors. Without this the web editor could
/// only fall back to a fabricated col_1/col_2/col_3 schema. The response shape
/// ({ columns, sampleRows }) matches the desktop InspectionPayload exactly.
fn inspect_schema(state: &WebState, body: &[u8]) -> Reply {
    let args: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let format = args.get("format").and_then(|v| v.as_str()).unwrap_or("");
    if format.is_empty() {
        return respond_err("400 Bad Request", "inspect: missing format");
    }
    let mut options = args
        .get("options")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    // #363: a node on a saved connection autodetects with the connection's
    // fields, as it runs, instead of failing "host required".
    if let Err(e) =
        duckle_secrets::resolve_connection_ref_props(&state.workspace, &format!("src.{}", format), &mut options)
    {
        return respond_err("400 Bad Request", &e);
    }
    let engine = DuckdbEngine::new(state.duckdb.clone());
    match engine.inspect(format, options) {
        Ok(insp) => respond_json(&serde_json::json!({ "columns": insp.schema, "sampleRows": insp.sample_rows }),
        ),
        Err(e) => respond_err("422 Unprocessable Entity", &e.to_string()),
    }
}

fn serve_static(state: &WebState, url_path: &str) -> Reply {
    let rel = url_path.trim_start_matches('/');
    let candidate = if rel.is_empty() { state.dist.join("index.html") } else { state.dist.join(rel) };
    // Confine to the dist dir, and SPA-fallback to index.html for non-asset paths.
    let file = match candidate.canonicalize() {
        Ok(p) if p.starts_with(&state.dist) && p.is_file() => p,
        _ => state.dist.join("index.html"),
    };
    match std::fs::read(&file) {
        Ok(bytes) => respond("200 OK", web_content_type(&file), &bytes),
        Err(e) => respond_err("404 Not Found", &format!("{}: {}", file.display(), e)),
    }
}

fn web_content_type(path: &Path) -> &'static str {
    match path.extension().and_then(|e| e.to_str()).unwrap_or("") {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "ttf" => "font/ttf",
        "wasm" => "application/wasm",
        "map" => "application/json",
        _ => "application/octet-stream",
    }
}

// ── HTTP (minimal, std-only) ──

struct Request {
    method: String,
    path: String,
    query: HashMap<String, String>,
    origin: Option<String>,
    host: Option<String>,
    /// `Authorization: Bearer <token>`, for API clients.
    authorization: Option<String>,
    /// Raw `Cookie` header, carrying the console's session id for browsers.
    cookie: Option<String>,
    /// `X-Forwarded-Proto` from a terminating proxy, so the session cookie can be marked
    /// Secure exactly when the browser's leg of the connection actually is.
    forwarded_proto: Option<String>,
    body: Vec<u8>,
}

/// How long a single read may stall before the connection is abandoned.
///
/// Generous per read, not per request, so a slow client on a bad link is fine.
/// Without any deadline a caller could open a socket, send one byte and park
/// the thread serving it forever - and since every connection gets its own
/// `std::thread::spawn` with no ceiling, a handful of those is the whole
/// server. It matters because this runs before anyone is identified: it is the
/// one part of the console an unauthenticated caller always reaches.
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// The largest request body that will be buffered.
///
/// `Content-Length` is the caller's own claim and was believed without limit,
/// so a declared and delivered 4 GiB was read into memory before anything
/// looked at who was asking. Pipeline documents and file writes are far below
/// this; anything above it is not a console request.
const MAX_BODY: usize = 32 << 20;

fn read_request(stream: &mut TcpStream) -> Result<Request, String> {
    // Both directions: a client that stops reading must not pin the thread on
    // a blocked write either.
    stream.set_read_timeout(Some(READ_TIMEOUT)).map_err(|e| e.to_string())?;
    stream.set_write_timeout(Some(READ_TIMEOUT)).map_err(|e| e.to_string())?;
    // Read until the end of headers (\r\n\r\n), then the body by Content-Length.
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 2048];
    let mut scanned = 0usize;
    let header_end;
    loop {
        let n = stream.read(&mut tmp).map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("connection closed before request".into());
        }
        buf.extend_from_slice(&tmp[..n]);
        let start = scanned.saturating_sub(3);
        if let Some(rel) = find_subslice(&buf[start..], b"\r\n\r\n") {
            header_end = start + rel;
            break;
        }
        scanned = buf.len();
        if buf.len() > 64 * 1024 {
            return Err("request headers too large".into());
        }
    }
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().ok_or("empty request")?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let raw_target = parts.next().unwrap_or("/").to_string();
    let (path, query) = split_query(&raw_target);

    let mut content_length = 0usize;
    let mut saw_content_length = false;
    let mut origin = None;
    let mut host = None;
    let mut authorization = None;
    let mut forwarded_proto = None;
    let mut cookie = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim();
            if key.eq_ignore_ascii_case("transfer-encoding") {
                return Err("Transfer-Encoding is not supported".into());
            } else if key.eq_ignore_ascii_case("content-length") {
                if saw_content_length {
                    return Err("duplicate Content-Length header".into());
                }
                saw_content_length = true;
                content_length = v
                    .trim()
                    .parse::<usize>()
                    .map_err(|_| "invalid Content-Length header".to_string())?;
            } else if key.eq_ignore_ascii_case("origin") {
                origin = Some(v.trim().to_string());
            } else if key.eq_ignore_ascii_case("host") {
                host = Some(v.trim().to_string());
            } else if key.eq_ignore_ascii_case("authorization") {
                authorization = Some(v.trim().to_string());
            } else if key.eq_ignore_ascii_case("x-forwarded-proto") {
                forwarded_proto = Some(v.trim().to_string());
            } else if key.eq_ignore_ascii_case("cookie") {
                cookie = Some(v.trim().to_string());
            }
        }
    }
    if content_length > MAX_BODY {
        return Err(format!("request body too large ({content_length} bytes)"));
    }
    let mut body = buf[header_end + 4..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut tmp).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_length);
    Ok(Request { method, path, query, origin, host, authorization, cookie, forwarded_proto, body })
}



/// What to tell an operator starting the editor, about schedules it will not run.
///
/// The scheduler lives in `serve`, not in the editor. That is easy to miss and expensive
/// when missed: the published image's entrypoint is the editor, so the ordinary way to
/// deploy Duckle in a container produces a console where schedules sit looking armed, and
/// nothing ever fires them. There is no error, because nothing failed.
///
/// So say it at startup, and say it louder when the workspace already has schedules that
/// are about to be silently ignored.
fn scheduler_notice(enabled_schedules: usize) -> String {
    if enabled_schedules == 0 {
        "duckle-runner: note: the editor does not run schedules; `duckle-runner serve` does"
            .to_string()
    } else {
        format!(
            "duckle-runner: WARNING: {} enabled schedule(s) in this workspace will NOT run. \
             The editor does not run the scheduler. Restart with `duckle-runner serve` to \
             run them on a cron.",
            enabled_schedules
        )
    }
}

/// The attributes to put on the session cookie, given what the browser's leg of the
/// connection actually is.
///
/// `Secure` cannot simply always be set: the console serves plain HTTP, and on a bare
/// `http://host:8080` a Secure cookie is dropped by the browser, which would lock everyone
/// out of the ordinary local case. Behind a proxy that terminates TLS the browser IS on
/// https, and there the flag should be set, or a session cookie can be sent in clear to
/// anything that reaches the console directly.
///
/// Trusting the header is safe in this direction: the worst a client can do by lying is
/// ask for a stricter cookie than it needs.
fn cookie_attributes(forwarded_proto: Option<&str>) -> &'static str {
    const BASE: &str = "; HttpOnly; SameSite=Strict; Path=/";
    const SECURE: &str = "; HttpOnly; SameSite=Strict; Path=/; Secure";
    // A chain of proxies appends, so the browser's own hop is the first entry.
    let browser_on_https = forwarded_proto
        .and_then(|p| p.split(',').next())
        .is_some_and(|p| p.trim().eq_ignore_ascii_case("https"));
    if browser_on_https {
        SECURE
    } else {
        BASE
    }
}

/// The liveness route. Unauthenticated by design, and it answers with two bytes.
pub const HEALTH_PATH: &str = "/healthz";

/// The readiness route (#300).
///
/// Separate from liveness because they fail differently and an orchestrator
/// acts differently on each: a process that is alive but not ready should stop
/// receiving traffic, not be restarted. Readiness here means the state store is
/// usable and the server can accept a run. It deliberately checks nothing
/// external - a source being down is not this server being unready, and probing
/// sources on every scrape would turn a health check into load.
pub const READY_PATH: &str = "/readyz";

/// The routes an unauthenticated caller may reach, in one place so the console and the
/// editor cannot drift apart on it.
///
/// It stays this short deliberately. Signing in cannot require being signed in, and an
/// orchestrator has to be able to ask whether the process is alive without holding a
/// credential: every route needing one means a Kubernetes HTTP probe gets 401 and the pod
/// is marked unhealthy forever. `/healthz` answers `ok` and nothing else, so it can say the
/// process is up without telling an anonymous caller anything about what is in it.
/// Where a browser starts an OIDC login, and where the provider sends it back.
///
/// Public because signing in cannot require being signed in - the same reason
/// `POST /api/session` is. Neither route trusts anything it is handed: the
/// callback is worthless without a `state` this process issued and is still
/// holding.
pub const OIDC_LOGIN_PATH: &str = "/auth/oidc/login";
pub const OIDC_CALLBACK_PATH: &str = "/auth/oidc/callback";

pub const PUBLIC_ROUTES: [(&str, &str); 7] = [
    ("POST", "/api/session"),
    ("GET", HEALTH_PATH),
    ("GET", READY_PATH),
    ("GET", SETUP_PATH),
    ("POST", SETUP_CLAIM_PATH),
    ("GET", OIDC_LOGIN_PATH),
    ("GET", OIDC_CALLBACK_PATH),
];

pub fn is_public_route(method: &str, path: &str) -> bool {
    PUBLIC_ROUTES.contains(&(method, path))
}



/// Whether a state-changing POST is allowed. Closes the no-auth CSRF /
/// DNS-rebinding gap that the web server otherwise has: a cross-origin Origin
/// (a random website's JS hitting localhost) is rejected, and when bound to
/// loopback the Host must be loopback too, so a DNS name rebound to 127.0.0.1
/// cannot drive the local server. A loopback bind (the default) is fully
/// guarded; a 0.0.0.0 / explicit-IP bind is an opted-in remote exposure (the
/// startup banner already warns "no authentication"), so only the cross-origin
/// check applies there.


fn guard_local(req: &Request, bind_host: &str) -> bool {
    let bound_loopback = is_loopback_host(bind_host);
    if bound_loopback {
        if let Some(h) = req.host.as_deref() {
            if !is_loopback_host(header_host(h)) {
                return false;
            }
        }
    }
    if let Some(o) = req.origin.as_deref() {
        let oh = header_host(o);
        let same_origin = req
            .host
            .as_deref()
            .map(|h| header_authority(h).eq_ignore_ascii_case(header_authority(o)))
            .unwrap_or(false);
        if !(same_origin || (!bound_loopback && oh == bind_host)) {
            return false;
        }
    }
    true
}




/// One HTTP response, built rather than written.
///
/// Handlers return this instead of writing to a socket. It is what lets the router be
/// exercised without opening a port, and it is the shape a framework wants: a request goes
/// in, a value comes out, and exactly one function knows how bytes reach a wire.
#[derive(Debug, Clone)]
pub struct Reply {
    pub status: String,
    pub content_type: String,
    pub body: Vec<u8>,
    /// Whole header lines, for the rare response needing one. Set-Cookie is the only user
    /// today, which is why this is a list of lines rather than a map.
    pub headers: Vec<String>,
}

impl Reply {
    pub fn with_header(mut self, line: String) -> Reply {
        self.headers.push(line);
        self
    }

    /// The numeric status, for tests and for the eventual framework mapping.
    pub fn code(&self) -> u16 {
        self.status.split_whitespace().next().and_then(|c| c.parse().ok()).unwrap_or(500)
    }
}

/// The only function that still knows about a socket.
fn write_reply(stream: &mut TcpStream, reply: &Reply) -> Result<(), String> {
    let mut head = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n",
        reply.status,
        reply.content_type,
        reply.body.len()
    );
    for line in &reply.headers {
        head.push_str(line);
        head.push_str("\r\n");
    }
    head.push_str("Connection: close\r\n\r\n");
    stream.write_all(head.as_bytes()).map_err(|e| e.to_string())?;
    stream.write_all(&reply.body).map_err(|e| e.to_string())?;
    Ok(())
}

/// Whether this server could accept a run right now (#300).
///
/// One write and one delete under `.duckle/`, which is where run state lives.
/// Cheap enough to run on every probe, and it fails for the reasons that
/// actually stop runs being recorded: a read-only mount, a full disk, a
/// workspace that has gone away underneath the process.
fn probe_ready(workspace: &Path) -> Result<(), String> {
    let dir = workspace.join(".duckle");
    std::fs::create_dir_all(&dir).map_err(|e| format!("{} is not writable: {e}", dir.display()))?;
    let probe = dir.join(".readyz");
    std::fs::write(&probe, b"ok").map_err(|e| format!("{} is not writable: {e}", dir.display()))?;
    let _ = std::fs::remove_file(&probe);
    Ok(())
}

/// The Prometheus exposition body (#300).
///
/// The run-history half is rendered by the engine, so the endpoint and the
/// textfile exporter cannot come to disagree about what a series means. What is
/// added here is the half a file cannot carry: what this process is doing right
/// now.
fn metrics_body(state: &State) -> String {
    let mut out = duckle_duckdb_engine::history::render_metrics(&state.workspace)
        .unwrap_or_else(|_| {
            // A workspace with no runs yet has no `runs/` directory. That is a
            // server with nothing to report, not a broken scrape - returning an
            // error here would make a fresh deployment look down.
            String::new()
        });
    let per_pool = state.run_lock.permits();
    // Permits in use, not distinct pipeline ids. `state.running` is a set of
    // ids for the console's "Running" badge, so two runs of one pipeline count
    // once and the first to finish removes the id while the other is still
    // going. Saturation is what an operator alerts on, and the gate knows it
    // exactly.
    let in_flight: usize = per_pool.iter().map(|(_, free, total)| total.saturating_sub(*free)).sum();
    let named = state.running.lock().map(|s| s.len()).unwrap_or(0);
    let accepted = state.runs.lock().map(|r| r.len()).unwrap_or(0);
    // Written line by line rather than as one continued string literal: a `\`
    // continuation keeps the indentation of the following source line, which
    // put nine spaces in front of every `# TYPE` and left the document invalid.
    // Prometheus requires each line to start in column zero.
    for (name, help, value) in [
        ("duckle_runs_in_flight", "Run slots in use right now.", in_flight),
        (
            "duckle_pipelines_running",
            "Distinct pipelines with at least one run in flight.",
            named,
        ),
        (
            "duckle_run_permits_total",
            "Run slots across every pool.",
            per_pool.iter().map(|(_, _, total)| *total).sum::<usize>(),
        ),
        (
            "duckle_run_permits_free",
            "Slots available. Zero for any length of time means runs are queueing.",
            per_pool.iter().map(|(_, free, _)| *free).sum::<usize>(),
        ),
        (
            "duckle_runs_tracked",
            "Runs this process is still holding, API and scheduled, finished or not.",
            accepted,
        ),
        (
            "duckle_scheduler_seconds_since_tick",
            "Seconds since the scheduler last ticked. Growing past a few tick intervals means no schedule is firing.",
            (unix_millis()
                .saturating_sub(state.scheduler_heartbeat.load(std::sync::atomic::Ordering::Relaxed))
                / 1000) as usize,
        ),
    ] {
        out.push_str(&format!("# HELP {name} {help}
# TYPE {name} gauge
{name} {value}
"));
    }
    // #289: per-pool, labelled. The totals above cannot answer "which pool is
    // saturated", which is the only question worth asking once there is more
    // than one - a network pool at 8/8 and a heavy pool idle sum to something
    // that looks half busy.
    out.push_str("# HELP duckle_pool_permits_total Run slots in this pool.
# TYPE duckle_pool_permits_total gauge
");
    for (pool, _, total) in &per_pool {
        out.push_str(&format!("duckle_pool_permits_total{{pool=\"{pool}\"}} {total}
"));
    }
    out.push_str("# HELP duckle_pool_permits_free Slots free in this pool. Zero for any length of time means runs are queueing here.
# TYPE duckle_pool_permits_free gauge
");
    for (pool, free, _) in &per_pool {
        out.push_str(&format!("duckle_pool_permits_free{{pool=\"{pool}\"}} {free}
"));
    }
    out
}

/// A replication answer, or what stopped it as a 400.
fn replication_reply(r: Result<Value, String>) -> Reply {
    match r {
        Ok(v) => respond_json(&v),
        Err(e) => respond_err("400 Bad Request", &e),
    }
}

/// #295: create, retry or cancel a backfill over the API.
///
/// Create and retry EXECUTE, which can take hours, so they are accepted and run
/// on a thread while the response returns the plan id immediately - the same
/// shape as an asynchronous run, for the same reason: an operator should get
/// something addressable rather than a held-open connection.
fn api_backfill_action(state: &Arc<State>, req: &Request) -> Reply {
    use duckle_duckdb_engine::backfill;
    let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
    let action = body.get("action").and_then(Value::as_str).unwrap_or_default();
    let ws = state.workspace.clone();
    let duckdb = state.duckdb.clone();

    match action {
        "create" => {
            let Some(file) = body.get("pipeline").and_then(Value::as_str) else {
                return respond_err("400 Bad Request", "create needs a pipeline path");
            };
            let path = match resolve_in_workspace(&ws, file) {
                Ok(p) => p,
                Err(e) => return respond_err("400 Bad Request", &e),
            };
            let plan = match duckle_duckdb_engine::backfill_exec::plan_for(
                &ws,
                &path,
                body.get("from").and_then(Value::as_str).unwrap_or_default(),
                body.get("to").and_then(Value::as_str).unwrap_or_default(),
                body.get("maxConcurrent").and_then(Value::as_u64).unwrap_or(4) as usize,
                body.get("occurrence").and_then(Value::as_str),
            ) {
                Ok(p) => p,
                Err(e) => return respond_err("400 Bad Request", &e),
            };
            // A dry run writes nothing. "What would this queue" must not be a
            // question that queues anything.
            if body.get("dryRun").and_then(Value::as_bool).unwrap_or(false) {
                return respond_json(&json!({
                    "dryRun": true,
                    "count": plan.partitions.len(),
                    "partitions": plan.partitions.iter().map(|p| &p.key).collect::<Vec<_>>(),
                }));
            }
            if let Err(e) = backfill::save(&ws, &plan) {
                return respond_err("500 Internal Server Error", &e);
            }
            let id = plan.id.clone();
            let logged = id.clone();
            let count = plan.partitions.len();
            let force = body.get("force").and_then(Value::as_bool).unwrap_or(false);
            std::thread::spawn(move || {
                if let Err(e) =
                    duckle_duckdb_engine::backfill_exec::execute_ledger(&ws, &duckdb, plan, force, &|doc| duckle_secrets::resolve_connection_refs(&ws, &mut doc.nodes), &|_| {})
                {
                    // Accepted-then-failed is still a failure, and a background
                    // thread that swallows it leaves the ledger as the only
                    // evidence.
                    eprintln!("backfill {logged}: {e}");
                }
            });
            respond_json(&json!({ "accepted": true, "id": id, "partitions": count }))
        }
        "retry" => {
            let Some(id) = body.get("id").and_then(Value::as_str) else {
                return respond_err("400 Bad Request", "retry needs an id");
            };
            let mut plan = match backfill::load_for_retry(
                &ws,
                id,
                &duckle_duckdb_engine::runlock::process_alive,
            ) {
                Ok(p) => p,
                Err(e) => return respond_err("404 Not Found", &e),
            };
            let only = body
                .get("partition")
                .and_then(Value::as_str)
                .map(|k| vec![k.to_string()]);
            let n = plan.retry_open(only.as_deref());
            if n == 0 {
                return respond_json(&json!({ "retried": 0, "id": id }));
            }
            plan.pid = backfill::this_process_owns(&ws, &plan.id);
            if let Err(e) = backfill::save(&ws, &plan) {
                return respond_err("500 Internal Server Error", &e);
            }
            let id = id.to_string();
            let logged = id.clone();
            std::thread::spawn(move || {
                // A retry is explicit: the operator decided this slice should
                // run, so it is not skipped as already-done.
                if let Err(e) =
                    duckle_duckdb_engine::backfill_exec::execute_ledger(&ws, &duckdb, plan, true, &|doc| duckle_secrets::resolve_connection_refs(&ws, &mut doc.nodes), &|_| {})
                {
                    // Accepted-then-failed is still a failure, and a background
                    // thread that swallows it leaves the ledger as the only
                    // evidence.
                    eprintln!("backfill {logged}: {e}");
                }
            });
            respond_json(&json!({ "accepted": true, "id": id, "retried": n }))
        }
        // Cancel is immediate: it only marks the open slices, so there is
        // nothing to wait for and an operator gets the answer rather than an
        // acceptance.
        "cancel" => {
            let Some(id) = body.get("id").and_then(Value::as_str) else {
                return respond_err("400 Bad Request", "cancel needs an id");
            };
            let mut plan = match backfill::load(&ws, id) {
                Ok(p) => p,
                Err(e) => return respond_err("404 Not Found", &e),
            };
            let n = plan.cancel();
            plan.pid = None;
            if let Err(e) = backfill::save(&ws, &plan) {
                return respond_err("500 Internal Server Error", &e);
            }
            respond_json(&json!({ "cancelled": n, "id": id }))
        }
        other => respond_err("400 Bad Request", &format!("unknown action {other:?}")),
    }
}

fn respond(status: &str, content_type: &str, body: &[u8]) -> Reply {
    Reply {
        status: status.to_string(),
        content_type: content_type.to_string(),
        body: body.to_vec(),
        headers: Vec::new(),
    }
}

fn respond_json(value: &Value) -> Reply {
    respond("200 OK", "application/json", value.to_string().as_bytes())
}

fn respond_err(status: &str, msg: &str) -> Reply {
    respond(status, "application/json", json!({ "error": msg }).to_string().as_bytes())
}

fn respond_403(msg: &str) -> Reply {
    respond("403 Forbidden", "text/plain", msg.as_bytes())
}

#[allow(dead_code)]
fn handle(mut stream: TcpStream, state: &Arc<State>) -> Result<(), String> {
    let req = read_request(&mut stream)?;
    let reply = route_console(&req, state);
    write_reply(&mut stream, &reply)
}

/// Decide what the console answers, without touching a socket.
///
/// Every authorisation decision lives here, which is what makes it testable: a request
/// goes in and a response comes out, so the 401 and 403 paths can be exercised without
/// standing up a server.
/// What a request is allowed to do, decided once.
///
/// Either the caller, or the response to send them instead. The extractor and the router
/// both call this, because a second copy of an authorisation rule is a second thing to
/// forget when the rule changes.
///
/// A public route yields no caller and no refusal: it is handled before anything needs an
/// identity, which is why sign-in can work without being signed in.
pub enum Access {
    /// Reachable without a credential. Nothing has been decided about a caller.
    Public,
    /// Who this is. Already checked against what the route requires.
    Caller(console_auth::Identity),
    /// Send this instead, and do not dispatch.
    Refused(Reply),
}

fn authorize(req: &Request, state: &State) -> Access {
    // Nobody administers this console yet, so there is no identity to establish and
    // nothing to authorise against. Exactly two things answer, and everything else says
    // what is actually wrong: 401 would claim the caller needs to sign in, when what they
    // need is for somebody to finish setting the server up.
    if state.console.mode() == console_auth::Mode::Unclaimed {
        // Liveness answers throughout. A probe that fails during setup gets the pod
        // killed, which restarts it, which re-opens the window and loses whatever was
        // typed: setup would be impossible on anything that health-checks.
        let setting_up = (req.method == "GET" && req.path == SETUP_PATH)
            || (req.method == "POST" && req.path == SETUP_CLAIM_PATH)
            || (req.method == "GET" && req.path == HEALTH_PATH);
        if !setting_up {
            return Access::Refused(respond_err("503 Service Unavailable", NOT_SET_UP));
        }
        return Access::Public;
    }

    // A loopback console with no token treats every caller as a local admin, on the
    // reasoning that reaching the socket means already being on the machine. A browser
    // breaks that reasoning: any page the operator visits can POST to 127.0.0.1 from their
    // machine. The editor has blocked cross-origin state changes since it shipped and the
    // console did not, so `fetch('http://127.0.0.1:8080/api/run', ...)` from a random site
    // ran a workspace pipeline. Same guard, same place in the request.
    //
    // GHSA-c3jh-48x5-mhpw: and it covers GET too. It did not, because the threat
    // modelled was a state change - but the exposure in Local mode is READING.
    // DNS rebinding makes an attacker's page same-origin with the loopback
    // console, and every GET then answers as a local admin: the audit log names
    // people, pipelines carry SQL and connection references, logs carry whatever
    // ran. A guard that stops the writes and serves the reads stops nothing that
    // matters here.
    if req.path.starts_with("/api/") && !guard_local(req, &state.host) {
        return Access::Refused(respond_403("blocked: cross-origin or non-local request"));
    }

    if is_public_route(&req.method, &req.path) {
        return Access::Public;
    }

    // Everything else is identified and authorised before it is dispatched, so a route
    // cannot be reached by forgetting to check it at the call site.
    let (needed, action) = audit::requirement(&req.method, &req.path);
    let target = audit_target(req);
    let who = state.console.identify(req.authorization.as_deref(), req.cookie.as_deref());
    let Some(who) = who else {
        audit::record(&state.workspace, None, action, &target, audit::Outcome::Unauthenticated);
        // A browser asking for the page gets the sign-in form; an API client gets a 401 it
        // can act on.
        if req.method == "GET" && (req.path == "/" || req.path == "/index.html") {
            return Access::Refused(respond(
                "401 Unauthorized",
                "text/html; charset=utf-8",
                SIGNIN_HTML.as_bytes(),
            ));
        }
        return Access::Refused(respond_err("401 Unauthorized", "sign in to use the console"));
    };
    if !who.role.allows(needed) {
        audit::record(&state.workspace, Some(&who), action, &target, audit::Outcome::Denied);
        return Access::Refused(respond_err(
            "403 Forbidden",
            &format!("this needs the {} role; you have {}", needed.as_str(), who.role.as_str()),
        ));
    }
    // Reads are not recorded: they would bury the events worth seeing under a dashboard
    // that polls every few seconds. Anything that changes something, and every refusal
    // above, is. The MCP endpoint records each tool call itself, so not its handshakes
    // and tool listings.
    if req.method != "GET" && req.path != crate::mcp_http::PATH {
        audit::record(&state.workspace, Some(&who), action, &target, audit::Outcome::Allowed);
    }
    Access::Caller(who)
}

/// The handful of things reachable without a credential.
///
/// Kept in one function so the socket path and the framework path answer identically, and
/// so the list of what needs no credential is somewhere a person can read in one go.
/// The OIDC login and callback (#310).
///
/// Both halves in one function because they are two steps of one exchange and
/// splitting them would put the state handling in two places.
fn oidc_route(req: &Request, state: &State) -> Reply {
    let Some(cfg) = state.oidc.as_ref() else {
        // Not configured is 404 and not 401: there is no such login here, and
        // saying "unauthorised" would suggest there is one to get past.
        return respond_err("404 Not Found", "this server has no OIDC login configured");
    };
    // Discovered lazily and cached, without holding the mutex across network I/O.
    let cached = state
        .oidc_endpoints
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let endpoints = match cached {
        Some(e) => e,
        None => match crate::oidc::discover(&cfg.issuer) {
            Ok(e) => {
                let mut slot = state.oidc_endpoints.lock().unwrap_or_else(|p| p.into_inner());
                slot.get_or_insert(e).clone()
            }
            Err(e) => return respond_err("502 Bad Gateway", &e),
        },
    };

    if req.path == OIDC_LOGIN_PATH {
        let (url, pending) = crate::oidc::begin(cfg, &endpoints);
        let browser = pending.browser.clone();
        state
            .oidc_logins
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(pending);
        return Reply {
            status: "302 Found".into(),
            content_type: "text/plain; charset=utf-8".into(),
            body: Vec::new(),
            headers: vec![
                format!("Location: {url}"),
                // Ties the callback to THIS browser. Without it the state is a
                // bearer token: an attacker starts a login, takes the callback
                // URL for their own identity, and gets a victim to visit it -
                // the victim is then signed in as the attacker.
                format!(
                    "Set-Cookie: {}={browser}{}",
                    crate::oidc::LOGIN_COOKIE,
                    cookie_attributes(req.forwarded_proto.as_deref())
                ),
            ],
        };
    }

    // The callback. Everything here is attacker-supplied until proven
    // otherwise, which is why the state is checked before anything is fetched.
    let (Some(code), Some(returned_state)) =
        (req.query.get("code"), req.query.get("state"))
    else {
        // A provider error comes back as ?error=..., and echoing it verbatim
        // would put attacker text on the page.
        return respond_err("400 Bad Request", "the OIDC callback carried no code");
    };
    let browser = req
        .cookie
        .as_deref()
        .and_then(|c| console_auth::cookie_value(c, crate::oidc::LOGIN_COOKIE));
    let Some(pending) = state
        .oidc_logins
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .take(returned_state, browser.as_deref())
    else {
        return respond_err(
            "400 Bad Request",
            "this callback does not match a login this server started, or it took too long",
        );
    };

    let id_token = match crate::oidc::exchange(cfg, &endpoints, code, &pending.verifier) {
        Ok(t) => t,
        Err(e) => return respond_err("502 Bad Gateway", &e),
    };
    let now = chrono::Utc::now().timestamp();
    let identity = match crate::oidc::verify(cfg, &endpoints, &id_token, &pending.nonce, now) {
        Ok(i) => i,
        // 403 and not 502: the provider answered, and the answer was that this
        // person does not get in.
        Err(e) => {
            audit::record(&state.workspace, None, "oidc.refused", &e, audit::Outcome::Denied);
            return respond_err("403 Forbidden", &e);
        }
    };

    // Audit carries the provider's STABLE subject, not the display name: a
    // name or an email can be reassigned to a different person, and an audit
    // trail that follows the label rather than the identity is worse than none.
    let sid = match state.console.sign_in_external(&identity.actor(), identity.role) {
        Ok(sid) => sid,
        Err(e) => return session_not_saved(&e),
    };
    audit::record(
        &state.workspace,
        None,
        "oidc.signin",
        &format!("{} as {}", identity.actor(), identity.role.as_str()),
        audit::Outcome::Allowed,
    );
    Reply {
        status: "302 Found".into(),
        content_type: "text/plain; charset=utf-8".into(),
        body: Vec::new(),
        headers: vec![
            "Location: /".to_string(),
            session_cookie_header(&sid, req.forwarded_proto.as_deref()),
            // And the login cookie is spent.
            format!(
                "Set-Cookie: {}=; Max-Age=0{}",
                crate::oidc::LOGIN_COOKIE,
                cookie_attributes(req.forwarded_proto.as_deref())
            ),
        ],
    }
}

/// Liveness and readiness, for whichever server is asking.
///
/// Shared by the console and the editor because both are processes an
/// orchestrator probes, and a probe that answers on one and redirects to a
/// sign-in page on the other is worse than not having it.
fn probe_reply(
    path: &str,
    workspace: &Path,
    scheduler: Option<(&std::sync::atomic::AtomicU64, Duration)>,
) -> Option<Reply> {
    if path == HEALTH_PATH {
        return Some(respond("200 OK", "text/plain; charset=utf-8", b"ok"));
    }
    if path == READY_PATH {
        // Writable, not merely present: a workspace mounted read-only, or one
        // whose disk has filled, answers every read fine and cannot record a
        // single run. That is exactly the state readiness exists to catch.
        // A console whose scheduler has stopped still answers every request,
        // and every schedule it holds silently stops firing - the state
        // readiness exists to surface. The editor passes None: it schedules
        // nothing.
        let stalled = scheduler.and_then(|(beat, tick)| {
            scheduler_stall(beat.load(std::sync::atomic::Ordering::Relaxed), unix_millis(), tick)
        });
        return Some(match probe_ready(workspace).and_then(|()| stalled.map_or(Ok(()), Err)) {
            Ok(()) => respond("200 OK", "text/plain; charset=utf-8", b"ready"),
            // 503, so a load balancer takes it out of rotation rather than
            // restarting it: the process is fine, its storage is not.
            Err(why) => respond(
                "503 Service Unavailable",
                "text/plain; charset=utf-8",
                format!("not ready: {why}
").as_bytes(),
            ),
        });
    }
    None
}

fn public_route(req: &Request, state: &State) -> Reply {
    let scheduler = Some((&state.scheduler_heartbeat, state.tick_interval));
    if let Some(reply) = probe_reply(&req.path, &state.workspace, scheduler) {
        return reply;
    }
    // Before the sign-in fallthrough below. A path in PUBLIC_ROUTES with no
    // branch here does not 404 - it is treated as a token sign-in attempt and
    // answered 401, which for a login route is a bug that looks like a
    // misconfigured provider.
    if req.path == OIDC_LOGIN_PATH || req.path == OIDC_CALLBACK_PATH {
        return oidc_route(req, state);
    }
    if let Some(reply) = setup_route(req, &state.console, &state.workspace) {
        return reply;
    }
    sign_in(state, req)
}

/// The setup page and the claim behind it. Whichever server an unclaimed one is,
/// the console or the editor, it printed a setup code and said to open it.
fn setup_route(req: &Request, console: &console_auth::Console, workspace: &Path) -> Option<Reply> {
    if req.method == "GET" && req.path == SETUP_PATH {
        // A console that is already set up has no setup page, and saying so is friendlier
        // than serving a form that will refuse whatever is typed into it.
        if console.mode() != console_auth::Mode::Unclaimed {
            return Some(respond_err("410 Gone", "this server has already been set up"));
        }
        return Some(respond("200 OK", "text/html; charset=utf-8", SETUP_HTML.as_bytes()));
    }
    if req.method == "POST" && req.path == SETUP_CLAIM_PATH {
        let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
        let label = body.get("label").and_then(|v| v.as_str()).unwrap_or("");
        // GHSA-x7pg-4h32-8r25: the code this process printed to its own output.
        // Reaching the port is not enough; reading the log is what proves the
        // claimant is the operator.
        let code = body.get("code").and_then(|v| v.as_str()).unwrap_or("");
        return Some(match console.claim(label, code) {
            Ok(token) => {
                // Worth an audit line of its own: this is the moment the server acquired
                // an owner, and it is the one event with nobody to attribute it to yet.
                audit::record(workspace, None, "console.claimed", label, audit::Outcome::Allowed);
                eprintln!("duckle-runner: claimed by '{label}'; setup is closed");
                respond_json(&json!({ "token": token, "label": label, "role": "admin" }))
            }
            // A refused claim is recorded too. Repeated lines here are someone
            // guessing at the setup code, and that is the one thing an operator
            // would want to see in the audit log rather than infer from silence.
            Err(e) => {
                audit::record(
                    workspace,
                    None,
                    "console.claim_refused",
                    label,
                    audit::Outcome::Denied,
                );
                respond_err("409 Conflict", &e)
            }
        });
    }
    None
}

#[allow(dead_code)]
fn route_console(req: &Request, state: &Arc<State>) -> Reply {
    match authorize(req, state) {
        Access::Refused(reply) => reply,
        Access::Public => public_route(req, state),
        Access::Caller(who) => dispatch_console(req, state, who),
    }
}

/// Answer a request whose caller has already been authorised.
///
/// Split from [`route_console`] so the axum path does not authorise a second time:
/// authorising twice would write two audit entries for one request.
fn dispatch_console(req: &Request, state: &Arc<State>, who: console_auth::Identity) -> Reply {
    let route = (req.method.as_str(), req.path.as_str());

    if route == ("DELETE", "/api/session") {
        state.console.sign_out(req.cookie.as_deref());
        return respond_json(&json!({ "ok": true }));
    }
    if route == ("GET", "/api/whoami") {
        return respond_json(&json!({ "label": who.label, "role": who.role.as_str(), "open": state.console.is_open() }),
        );
    }
    // Every MCP tool, each held to the role its console counterpart needs.
    if req.path == crate::mcp_http::PATH {
        let mount = crate::mcp_http::Mount {
            workspace: &state.workspace,
            duckdb: &state.duckdb,
            gates: &state.run_lock,
            // Deploying a pipeline is an admin's here, so handing one in is too.
            author: console_auth::Role::Admin,
        };
        return crate::mcp_http::serve(&req.method, &req.body, &who, &mount);
    }

    match route {
        ("GET", "/") | ("GET", "/index.html") => {
            respond("200 OK", "text/html; charset=utf-8", PANEL_HTML.as_bytes())
        }
        // #300. Authenticated, unlike /healthz and /readyz: pipeline names are
        // the shape of someone's business, and a probe saying "this process is
        // up" gives an anonymous caller nothing. A scraper sends the same
        // bearer token any other API client does.
        ("GET", "/metrics") => respond(
            "200 OK",
            // The version Prometheus negotiates for the text exposition format;
            // without it some scrapers fall back to guessing.
            "text/plain; version=0.0.4; charset=utf-8",
            metrics_body(state).as_bytes(),
        ),
        ("GET", "/api/summary") => respond_json(&api_summary(state)),
        ("GET", "/api/pipelines") => respond_json(&api_pipelines(state)),
        ("GET", "/api/pipeline") => match req.query.get("file") {
            Some(f) => match read_pipeline_file(state, f) {
                Ok(v) => respond_json(&v),
                Err(e) => respond_err("404 Not Found", &e),
            },
            None => respond_err("400 Bad Request", "missing file"),
        },
        ("GET", "/api/runs") => respond_json(&api_runs(state, req.query.get("id").map(|s| s.as_str()))),
        // #295: the persisted backfill plan, addressable over the server rather
        // than only by an in-process CLI invocation.
        ("GET", "/api/backfills") => match req.query.get("id") {
            Some(id) => match duckle_duckdb_engine::backfill::load(&state.workspace, id) {
                Ok(b) => respond_json(&serde_json::to_value(&b).unwrap_or_default()),
                Err(e) => respond_err("404 Not Found", &e),
            },
            None => respond_json(
                &json!({ "backfills": duckle_duckdb_engine::backfill::list(&state.workspace) }),
            ),
        },
        ("POST", "/api/backfills") => api_backfill_action(state, req),
        // Duckle Replication: the operations the CLI and the MCP tools use.
        ("GET", "/api/replications") => replication_reply(crate::replicate_cmd::api_get(
            &state.workspace,
            req.query.get("task").map(|s| s.as_str()),
        )),
        ("POST", "/api/replications") => replication_reply(crate::replicate_cmd::api_action(
            &state.workspace,
            &state.duckdb,
            &serde_json::from_slice(&req.body).unwrap_or(Value::Null),
            &who.label,
        )),
        ("POST", "/api/replications/definition") => replication_reply(crate::replicate_cmd::api_save(
            &state.workspace,
            &serde_json::from_slice(&req.body).unwrap_or(Value::Null),
            &who.label,
        )),
        ("POST", "/api/replications/destroy") => replication_reply(crate::replicate_cmd::api_destroy(
            &state.workspace,
            &state.duckdb,
            &serde_json::from_slice(&req.body).unwrap_or(Value::Null),
            &who.label,
        )),
        ("GET", "/api/log") => respond_json(&api_log(state, &req.query)),
        ("GET", "/api/catalog") => respond_json(&api_catalog(state)),
        ("GET", "/api/batches") => respond_json(&json!({ "batches": duckle_duckdb_engine::batch::statuses(&state.workspace) }),
        ),
        ("GET", "/api/batch") => match req.query.get("id") {
            Some(id) => {
                let status = duckle_duckdb_engine::batch::status(&state.workspace, id);
                let ledger = duckle_duckdb_engine::batch::ledger(&state.workspace, id);
                // Newest first: an operator opening a batch is looking for what
                // just went wrong, not for how it started.
                let mut recent: Vec<_> = ledger.into_iter().collect();
                recent.reverse();
                recent.truncate(200);
                respond_json(&json!({ "status": status, "recent": recent }))
            }
            None => respond_err("400 Bad Request", "missing id"),
        },
        ("POST", "/api/batch/redrive") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            match body.get("id").and_then(|v| v.as_str()) {
                Some(id) => match duckle_duckdb_engine::batch::redrive(&state.workspace, id) {
                    Ok(cleared) => respond_json(&json!({ "ok": true, "cleared": cleared,
                                 "status": duckle_duckdb_engine::batch::status(&state.workspace, id) }),
                    ),
                    Err(e) => respond_err("400 Bad Request", &e.to_string()),
                },
                None => respond_err("400 Bad Request", "missing id"),
            }
        }
        // Backfill: the saved state a pipeline resumes from. Same operations
        // the desktop Backfill panel and `duckle-runner backfill` use, so the
        // three surfaces cannot disagree about what a run will read.
        //
        // The pipeline is named by ?file=, resolved inside the workspace and
        // reduced to its file stem - exactly what execute_one hands to
        // execute_pipeline_named - so what this reports is what a run reads.
        ("GET", "/api/watermarks") => match watermark_target(state, req) {
            Ok((ws, name)) => {
                let entries = duckle_duckdb_engine::watermark::list(&ws, &name);
                respond_json(&json!({ "pipeline": name, "entries": entries }))
            }
            Err(e) => respond_err("400 Bad Request", &e),
        },
        ("POST", "/api/watermarks") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            match watermark_target(state, req) {
                Err(e) => respond_err("400 Bad Request", &e),
                Ok((ws, name)) => match body.get("node").and_then(|v| v.as_str()) {
                    None => respond_err("400 Bad Request", "missing node"),
                    Some(node) => {
                        use duckle_duckdb_engine::watermark as wm;
                        // A wrong-kind write is refused by the engine, not here:
                        // one guard, so this route cannot drift from the CLI.
                        let done = match (
                            body.get("value").and_then(|v| v.as_str()),
                            body.get("snapshot_id").and_then(|v| v.as_u64()),
                        ) {
                            (Some(v), None) => wm::set_incremental(
                                &ws,
                                &name,
                                node,
                                v,
                                body.get("type").and_then(|t| t.as_str()),
                            ),
                            (None, Some(id)) => wm::set_snapshot(&ws, &name, node, id),
                            (Some(_), Some(_)) => {
                                return respond_err(
                                    "400 Bad Request",
                                    "give value or snapshot_id, not both",
                                )
                            }
                            (None, None) => {
                                return respond_err(
                                    "400 Bad Request",
                                    "missing value or snapshot_id",
                                )
                            }
                        };
                        match done {
                            Ok(()) => respond_json(&json!({ "ok": true, "node": node })),
                            Err(e) => respond_err("400 Bad Request", &e.to_string()),
                        }
                    }
                },
            }
        }
        ("DELETE", "/api/watermarks") => match watermark_target(state, req) {
            Ok((ws, name)) => match req.query.get("node") {
                Some(node) => match duckle_duckdb_engine::watermark::clear(&ws, &name, node) {
                    Ok(()) => respond_json(&json!({ "ok": true, "cleared": node })),
                    Err(e) => respond_err("400 Bad Request", &e.to_string()),
                },
                None => respond_err("400 Bad Request", "missing node"),
            },
            Err(e) => respond_err("400 Bad Request", &e),
        },
        ("GET", "/api/audit") => {
            let filter = audit::Filter {
                actor: req.query.get("actor").cloned(),
                outcome: req.query.get("outcome").cloned(),
                action: req.query.get("action").cloned(),
                // A page, not the file. The console polls, and an unbounded
                // read would grow with the log until the poll was the most
                // expensive thing the server did.
                limit: req
                    .query
                    .get("limit")
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(200)
                    .clamp(1, 1000),
            };
            match audit::read(&state.workspace, &filter) {
                Ok(page) => respond_json(&json!(page)),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        ("POST", "/api/catalog") => {
            match duckle_duckdb_engine::catalog::build_and_save(&state.workspace) {
                Ok(_) => respond_json(&api_catalog(state)),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        ("GET", "/api/schedules") => match load_schedules(state) {
            Ok(mut v) => {
                mask_schedule_secrets(&state.workspace, &mut v);
                respond_json(&v)
            }
            Err(e) => respond_err("500 Internal Server Error", &e),
        },
        ("POST", "/api/schedules") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            match save_schedule(state, &body) {
                Ok(v) => respond_json(&v),
                Err(e) => respond_err("400 Bad Request", &e),
            }
        }
        ("GET", "/api/plans") => match duckle_duckdb_engine::plans::load(&state.workspace) {
            Ok(mut plans) => {
                for plan in &mut plans {
                    duckle_duckdb_engine::plans::mask_secrets(&state.workspace, plan);
                }
                respond_json(&json!({ "plans": plans }))
            }
            Err(e) => respond_err("500 Internal Server Error", &e),
        },
        ("POST", "/api/plans") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let mut plan: duckle_duckdb_engine::plans::Plan = match serde_json::from_value(body) {
                Ok(p) => p,
                Err(e) => return respond_err("400 Bad Request", &format!("that is not a plan: {e}")),
            };
            // Refused where it was written rather than at three in the morning. This
            // form does not show parameter values, so the stored ones are kept.
            if let Err(e) = duckle_duckdb_engine::plans::prepare_for_save(&state.workspace, &mut plan) {
                return respond_err("400 Bad Request", &e);
            }
            let id = plan.id.clone();
            match duckle_duckdb_engine::plans::update(&state.workspace, |list| {
                list.retain(|p| p.id != id);
                list.push(plan);
                list.sort_by(|a, b| a.id.cmp(&b.id));
            }) {
                Ok(_) => respond_json(&json!({ "saved": id })),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        ("DELETE", "/api/plans") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let id = body.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();
            match duckle_duckdb_engine::plans::update(&state.workspace, |list| {
                list.retain(|p| p.id != id)
            }) {
                Ok(_) => respond_json(&json!({ "removed": id })),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        ("POST", "/api/plans/run") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let id = body.get("id").and_then(|v| v.as_str()).unwrap_or("");
            let plan = match duckle_duckdb_engine::plans::load(&state.workspace) {
                Ok(list) => list.into_iter().find(|p| p.id == id),
                Err(e) => return respond_err("500 Internal Server Error", &e),
            };
            let Some(plan) = plan else {
                return respond_err("404 Not Found", "no plan with that id");
            };
            let params = parse_run_params(body.get("params"));
            // Each pipeline goes through the ordinary run path, so every one of them lands
            // in run history under its own name. A plan that produced a single opaque run
            // would answer "the nightly load failed" without answering which part.
            let outcome = duckle_duckdb_engine::plans::execute(&plan, |pipeline, values| {
                // #317: the step's own values for this pipeline, then the run input,
                // which wins - and the run's provenance says which it replaced.
                let mut supplied = sourced(values, "plan step");
                supplied.extend(sourced(&params, "run input"));
                plan_step_outcome(execute_one_with(
                    state,
                    // A step may be spelled as a bare id by the desktop editor; the run
                    // takes a workspace-relative file. Normalised so one plans.json means
                    // the same thing in both products.
                    &duckle_duckdb_engine::plans::step_pipeline_path(&state.workspace, pipeline),
                    "plan",
                    &supplied,
                    None,
                    None,
                ))
            });
            respond_json(&serde_json::to_value(&outcome).unwrap_or(json!({})))
        }
        ("GET", "/api/admin/users") => match state.console.list_accounts() {
            Ok(list) => respond_json(&json!({
                "users": list.iter().map(|(label, role)| json!({
                    "label": label, "role": role.as_str()
                })).collect::<Vec<_>>()
            })),
            Err(e) => respond_err("500 Internal Server Error", &e),
        },
        ("POST", "/api/admin/users") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let label = body.get("label").and_then(|v| v.as_str()).unwrap_or("");
            let role = body.get("role").and_then(|v| v.as_str()).unwrap_or("viewer");
            match console_auth::Console::role_from(role) {
                None => respond_err("400 Bad Request", "role must be viewer, operator or admin"),
                Some(role) => match state.console.create_account(label, role) {
                    // Shown once. There is no route that gives it back, by design.
                    Ok(token) => respond_json(&json!({ "label": label, "role": role.as_str(), "token": token })),
                    Err(e) => respond_err("400 Bad Request", &e),
                },
            }
        }
        ("DELETE", "/api/admin/users") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let label = body.get("label").and_then(|v| v.as_str()).unwrap_or("");
            // Removing the last administrator would leave a console nobody can administer,
            // and no amount of interface recovers from that. It only applies to removing an
            // administrator: an earlier version counted the survivors without checking what
            // was being removed, so deleting an operator was refused for leaving too few
            // admins, which it had nothing to do with.
            let accounts = state.console.list_accounts().unwrap_or_default();
            let removing_an_admin = accounts
                .iter()
                .any(|(n, r)| n == label && *r == console_auth::Role::Admin);
            let admins_left = accounts
                .iter()
                .filter(|(n, r)| *r == console_auth::Role::Admin && n != label)
                .count();
            if removing_an_admin && admins_left == 0 {
                return respond_err(
                    "409 Conflict",
                    "that is the last administrator; make someone else an admin first",
                );
            }
            match state.console.remove_account(label) {
                Ok(true) => respond_json(&json!({ "removed": label })),
                Ok(false) => respond_err("404 Not Found", "no account with that name"),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        ("GET", "/api/admin/keys") => match state.console.list_keys() {
            Ok(keys) => {
                let now = crate::auth_store::now_secs();
                respond_json(&json!({
                    "keys": keys.iter().map(|k| json!({
                        "label": k.label,
                        "role": k.role.as_str(),
                        "state": if k.revoked { "revoked" }
                                 else if k.expires_at.is_some_and(|e| e <= now) { "expired" }
                                 else { "live" },
                        "createdAt": k.created_at,
                        "expiresAt": k.expires_at,
                        "lastUsedAt": k.last_used_at,
                    })).collect::<Vec<_>>()
                }))
            }
            Err(e) => respond_err("500 Internal Server Error", &e),
        },
        ("POST", "/api/admin/keys") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let label = body.get("label").and_then(|v| v.as_str()).unwrap_or("");
            let role = body.get("role").and_then(|v| v.as_str()).unwrap_or("viewer");
            let days = body.get("expiresDays").and_then(|v| v.as_i64()).filter(|d| *d > 0);
            match console_auth::Console::role_from(role) {
                None => respond_err("400 Bad Request", "role must be viewer, operator or admin"),
                Some(role) => match state.console.create_key(label, role, days) {
                    Ok(key) => respond_json(&json!({ "label": label, "role": role.as_str(), "key": key })),
                    Err(e) => respond_err("400 Bad Request", &e),
                },
            }
        }
        ("POST", "/api/admin/keys/revoke") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let label = body.get("label").and_then(|v| v.as_str()).unwrap_or("");
            match state.console.revoke_key(label) {
                Ok(0) => respond_err("404 Not Found", "no live key with that name"),
                Ok(n) => respond_json(&json!({ "revoked": label, "count": n })),
                Err(e) => respond_err("500 Internal Server Error", &e),
            }
        }
        ("POST", "/api/deploy") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            match deploy_into(&state.workspace, &body) {
                Ok(v) => respond_json(&v),
                Err(e) => respond_err("400 Bad Request", &e),
            }
        }
        ("GET", "/api/params") => match req.query.get("file") {
            Some(f) => match discover_pipeline_params(state, f) {
                Ok(names) => respond_json(&json!({ "params": names })),
                Err(e) => respond_err("404 Not Found", &e),
            },
            None => respond_err("400 Bad Request", "missing file"),
        },
        ("POST", "/api/run") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let file = match body.get("file").and_then(|v| v.as_str()) {
                Some(f) => f.to_string(),
                None => return respond_err("400 Bad Request", "missing file"),
            };
            let params = parse_run_params(body.get("params"));
            // The lock the async route and a scheduled run take. c928dd61 gave it to
            // the async route only, and the console's Run button posts here, so a run
            // started from the console went ahead beside a scheduled run of the same
            // pipeline, unseen by any overlap policy. Held until the run returns,
            // which this request waits for.
            let pipeline_id = match resolve_in_workspace(&state.workspace, &file) {
                Ok(p) => p.file_stem().map_or_else(|| "pipeline".into(), |s| s.to_string_lossy().into_owned()),
                Err(e) => return respond_err("400 Bad Request", &e),
            };
            let _run_lock =
                match duckle_duckdb_engine::runlock::claim_for_run(&state.workspace, &pipeline_id) {
                    Ok(l) => l,
                    Err(e) => return respond_err("409 Conflict", &e),
                };
            match execute_one(state, &file, "manual", &params) {
                Ok(v) => respond_json(&v),
                Err(e) => respond_err("400 Bad Request", &e),
            }
        }
        // #259: the same run, but the HTTP request does not wait for it. A
        // backfill can outlive any reverse proxy's idle timeout, and a client
        // that gives up mid-run should not take the run down with it.
        ("POST", "/api/run/async") => {
            let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
            let file = match body.get("file").and_then(|v| v.as_str()) {
                Some(f) => f.to_string(),
                None => return respond_err("400 Bad Request", "missing file"),
            };
            let params = parse_run_params(body.get("params"));
            // Resolve before accepting: a 202 for a run that can never start is
            // worse than a 400, because the caller then polls for a run that
            // will never appear.
            let path = match resolve_in_workspace(&state.workspace, &file) {
                Ok(p) => p,
                Err(e) => return respond_err("400 Bad Request", &e),
            };
            let pipeline_id = path
                .file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_else(|| "pipeline".into());
            // The same per-pipeline lock a scheduled run takes, claimed BEFORE
            // the 202 for the reason the comment above gives: answering "accepted"
            // and then refusing on a background thread leaves the caller polling
            // a run that will never appear. A conflict is the honest answer.
            let run_lock =
                match duckle_duckdb_engine::runlock::claim_for_run(&state.workspace, &pipeline_id)
                {
                    Ok(l) => l,
                    Err(e) => return respond_err("409 Conflict", &e),
                };
            let run_id = new_run_id(&pipeline_id);
            let engine = DuckdbEngine::new(state.duckdb.clone());
            if let Ok(mut runs) = state.runs.lock() {
                runs.insert(
                    run_id.clone(),
                    LiveRun {
                        pipeline_id: pipeline_id.clone(),
                        started_at: chrono::Utc::now().to_rfc3339(),
                        engine: engine.clone(),
                        finished: None,
                        scheduled: false,
                    },
                );
            }
            // A request for this run can land on another server behind a load balancer. The
            // run's own receipt is what that server reads, and it has to exist before the
            // caller hears of this id, not whenever the run gets round to writing one.
            duckle_duckdb_engine::retry::accept(
                &state.workspace,
                &run_id,
                &pipeline_id,
                &path.to_string_lossy(),
            );
            let bg = Arc::clone(state);
            let rid = run_id.clone();
            let watching = Arc::clone(state);
            let watched = run_id.clone();
            std::thread::spawn(move || watch_for_remote_cancel(&watching, &watched));
            std::thread::spawn(move || {
                // Moved in so it is held for the whole run and released by
                // dropping, however the run ends - the kernel owns the lock, so
                // a panic or a kill releases it too.
                let _run_lock = run_lock;
                let outcome = outcome_or_panic_error("the run", || {
                    execute_one_with(&bg, &file, "manual", &sourced(&params, "run input"), Some(engine), Some(&rid))
                });
                // A run that never started left only what `accept` wrote.
                if let Err(e) = &outcome {
                    duckle_duckdb_engine::retry::abandon(&bg.workspace, &rid, e);
                }
                if let Ok(mut runs) = bg.runs.lock() {
                    let pid = runs.get(&rid).map(|r| r.pipeline_id.clone()).unwrap_or_default();
                    if let Some(live) = runs.get_mut(&rid) {
                        live.finished = Some(match outcome {
                            Ok(v) => v,
                            // execute_one answers Err only when the run could
                            // not START, which the poller still has to see.
                            Err(e) => json!({ "id": pid, "status": "error", "error": e }),
                        });
                    }
                    forget_oldest_finished_runs(&mut runs);
                }
            });
            respond(
                "202 Accepted",
                "application/json",
                json!({
                    "runId": run_id,
                    "pipelineId": pipeline_id,
                    "status": "queued",
                })
                .to_string()
                .as_bytes(),
            )
        }
        ("GET", "/api/run/status") => match req.query.get("runId") {
            Some(rid) => match run_status(state, rid) {
                Some(v) => respond_json(&v),
                None => respond_err("404 Not Found", "no such run"),
            },
            None => respond_err("400 Bad Request", "missing runId"),
        },
        // Cancellation is polled at every stage boundary and kills the active
        // DuckDB child, so this answers at once and the run stops shortly after
        // rather than at the end of whatever it was doing.
        ("DELETE", "/api/run") => match req.query.get("runId") {
            Some(rid) => {
                let hit = state.runs.lock().ok().and_then(|runs| {
                    runs.get(rid).map(|live| {
                        live.engine.request_cancel();
                        (live.pipeline_id.clone(), live.finished.is_some())
                    })
                });
                // Not one of this server's: the server that has it stops it.
                let hit = hit.or_else(|| cancel_elsewhere(state, rid));
                match hit {
                    Some((pid, done)) => respond_json(&json!({
                        "runId": rid,
                        "pipelineId": pid,
                        // Reporting "cancelling" for a run that already ended
                        // would be a lie the caller acts on.
                        "cancelling": !done,
                    })),
                    None => respond_err("404 Not Found", "no such run"),
                }
            }
            None => respond_err("400 Bad Request", "missing runId"),
        },
        _ => respond_err("404 Not Found", "not found"),
    }
}

/// What the request was aimed at, for the audit log. Never the body, which can
/// hold run parameters, and never the query string wholesale.
fn audit_target(req: &Request) -> String {
    if let Some(f) = req.query.get("file").or_else(|| req.query.get("id")) {
        return f.clone();
    }
    if req.method != "GET" {
        if let Ok(body) = serde_json::from_slice::<Value>(&req.body) {
            if let Some(t) = body.get("file").or_else(|| body.get("id")).and_then(|v| v.as_str()) {
                return t.to_string();
            }
        }
    }
    req.path.clone()
}

/// Exchange a token for a session cookie.
///
/// The token arrives in the body, never in the URL: a query string reaches the
/// server log, the browser history and any proxy in between.
/// The `Set-Cookie` line that hands a browser its session (#310).
///
/// One constructor for all three login paths - the console token, the editor
/// token and OIDC. There were three copies of this and the third spelled the
/// cookie name as a literal that did not match the one the console reads, so a
/// completed SSO login authenticated nobody: the session row was written, the
/// browser held a cookie under a name nothing looks at, and the audit log said
/// the user had signed in.
fn session_cookie_header(sid: &str, forwarded_proto: Option<&str>) -> String {
    // HttpOnly so page scripts cannot read it, SameSite=Strict so another site
    // cannot ride it, and Secure exactly when the browser's own hop is https.
    // Always setting it would stop the cookie being stored at all on plain-HTTP
    // local use; never setting it lets a session cookie travel in clear behind
    // a proxy that does terminate TLS.
    format!(
        "Set-Cookie: {}={sid}{}",
        console_auth::SESSION_COOKIE,
        cookie_attributes(forwarded_proto)
    )
}

fn sign_in(state: &State, req: &Request) -> Reply {
    let body: Value = serde_json::from_slice(&req.body).unwrap_or(json!({}));
    let token = body.get("token").and_then(|v| v.as_str()).unwrap_or("");
    match state.console.sign_in(token) {
        Ok(Some((sid, who))) => {
            audit::record(&state.workspace, Some(&who), "session.sign_in", "-", audit::Outcome::Allowed);
            respond_json(&json!({ "label": who.label, "role": who.role.as_str() }))
                .with_header(session_cookie_header(&sid, req.forwarded_proto.as_deref()))
        }
        Err(e) => session_not_saved(&e),
        Ok(None) => {
            audit::record(
                &state.workspace,
                None,
                "session.sign_in",
                "-",
                audit::Outcome::Unauthenticated,
            );
            respond_err("401 Unauthorized", "that token was not accepted")
        }
    }
}

// ── Pipeline discovery ──

/// Scan the workspace for pipeline files (a `.json` with a top-level `nodes`
/// array), skipping bookkeeping folders. Returns (absolute path, id, value).
/// Put right what an earlier process left behind, before this one takes work.
///
/// One function for `serve` and `web`, which each carried an identical copy of
/// this - and had each been handed the same wrong answer to "is that process
/// alive": only this one. So starting either declared EVERY other process's
/// live runs and backfill slices interrupted, including the desktop's own when
/// it opened the web panel, and a backfill retry then ran a still-running slice
/// a second time beside itself. Liveness is now actually checked.
fn reconcile_at_startup(workspace: &Path) {
    // Runs and backfill slices a dead process left `running`, shared with every
    // other surface that opens a workspace.
    duckle_duckdb_engine::recovery::reclaim_abandoned(workspace);
    // #325: and the third reconciler that had no caller. A publication whose
    // event append failed is a gap in an index, not lost work - the run record
    // carries everything the event does. Bounded by the sweep watermark, so it
    // rebuilds gaps without putting back what retention removed.
    let rebuilt = duckle_duckdb_engine::materialize::reconcile(
        workspace,
        &discover_pipelines(workspace).into_iter().map(|(_, id, _)| id).collect::<Vec<_>>(),
    );
    if !rebuilt.is_empty() {
        eprintln!(
            "duckle: {} publication event(s) were missing from the log and have been rebuilt",
            rebuilt.len()
        );
    }
}

fn discover_pipelines(workspace: &Path) -> Vec<(PathBuf, String, Value)> {
    let mut out = Vec::new();
    // One walk, shared with the catalog. Each keeping its own copy of the
    // folders to skip is how the two came to disagree: the console could open
    // a pipeline in a subfolder that the workspace graph could not see, so the
    // blast radius quietly omitted it.
    for path in duckle_duckdb_engine::catalog::discover_pipeline_files(workspace) {
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(_) => continue,
        };
        let v: Value = match serde_json::from_str(strip_bom(&text)) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if v.get("nodes").and_then(|n| n.as_array()).is_some() {
            let id = path.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
            out.push((path, id, v));
        }
    }
    out.sort_by(|a, b| a.1.to_lowercase().cmp(&b.1.to_lowercase()));
    out
}

/// Map of repo item id -> human name from <workspace>/repository.json. Workspace
/// pipeline files are saved as pipelines/<id>.json with no `name` field, so the
/// dashboard must resolve the friendly name here instead of showing the internal
/// id (#108). Best-effort: a missing / unreadable repository.json yields an empty
/// map and callers fall back to the id.
fn repo_names(workspace: &Path) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    let text = match std::fs::read_to_string(workspace.join("repository.json")) {
        Ok(t) => t,
        Err(_) => return map,
    };
    let items: Vec<Value> = serde_json::from_str(&text).unwrap_or_default();
    for it in items {
        if let (Some(id), Some(name)) = (
            it.get("id").and_then(|x| x.as_str()),
            it.get("name").and_then(|x| x.as_str()),
        ) {
            if !name.trim().is_empty() {
                map.insert(id.to_string(), name.to_string());
            }
        }
    }
    map
}

/// #102: apply the workspace's saved memory cap (.duckle/settings.json
/// memory_limit_mb, set from the desktop Settings UI) as DUCKLE_MEMORY_LIMIT so
/// web-editor runs honor the same per-workspace limit. An explicit
/// DUCKLE_MEMORY_LIMIT already in the launch environment wins.
fn apply_workspace_memory_limit(workspace: &Path) {
    if std::env::var("DUCKLE_MEMORY_LIMIT").map(|v| !v.is_empty()).unwrap_or(false) {
        return;
    }
    let text = match std::fs::read_to_string(workspace.join(".duckle").join("settings.json")) {
        Ok(t) => t,
        Err(_) => return,
    };
    let v: Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(_) => return,
    };
    if let Some(mb) = v.get("memory_limit_mb").and_then(|x| x.as_u64()).filter(|m| *m > 0) {
        std::env::set_var("DUCKLE_MEMORY_LIMIT", format!("{}MB", mb));
    }
}

fn rel(workspace: &Path, path: &Path) -> String {
    path.strip_prefix(workspace)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}

fn last_run(workspace: &Path, id: &str) -> Option<RunRecord> {
    // History is appended in order; the most recent record is last.
    load_run_history(workspace, id).into_iter().last()
}

fn api_pipelines(state: &State) -> Value {
    // A broken store must not take the pipeline list down with it; the
    // Schedules view reports the reason on its own.
    let mut scheds = load_schedules(state).unwrap_or_else(|_| json!({}));
    mask_schedule_secrets(&state.workspace, &mut scheds);
    let names = repo_names(&state.workspace);
    let items: Vec<Value> = discover_pipelines(&state.workspace)
        .into_iter()
        .map(|(path, id, v)| {
            let last = last_run(&state.workspace, &id);
            let sched = scheds
                .get(&id)
                .cloned()
                .unwrap_or(json!({ "enabled": false, "intervalSeconds": 0, "intervalMinutes": 0 }));
            let running = state.running.lock().map(|s| s.contains(&id)).unwrap_or(false);
            let next_at = next_run_at(&sched);
            let name = names
                .get(&id)
                .cloned()
                .or_else(|| {
                    v.get("name").and_then(|x| x.as_str()).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
                })
                .unwrap_or_else(|| id.clone());
            json!({
                "file": rel(&state.workspace, &path),
                "id": id,
                "name": name,
                "nodeCount": v.get("nodes").and_then(|n| n.as_array()).map(|a| a.len()).unwrap_or(0),
                "edgeCount": v.get("edges").and_then(|e| e.as_array()).map(|a| a.len()).unwrap_or(0),
                "lastStatus": last.as_ref().map(|r| r.status.clone()),
                "lastAt": last.as_ref().map(|r| r.at.clone()),
                "lastDurationMs": last.as_ref().map(|r| r.duration_ms),
                "lastRows": last.as_ref().map(|r| r.rows),
                "schedule": sched,
                "running": running,
                "nextRunAt": next_at,
            })
        })
        .collect();
    json!({ "pipelines": items })
}

fn api_summary(state: &State) -> Value {
    let pipes = discover_pipelines(&state.workspace);
    let mut total_runs = 0u64;
    let mut ok = 0u64;
    let mut failed = 0u64;
    for (_, id, _) in &pipes {
        for r in load_run_history(&state.workspace, id) {
            total_runs += 1;
            if r.status == "ok" {
                ok += 1;
            } else {
                failed += 1;
            }
        }
    }
    json!({
        "pipelineCount": pipes.len(),
        "totalRuns": total_runs,
        "ok": ok,
        "failed": failed,
        "workspace": state.workspace.to_string_lossy(),
    })
}

/// Run history across all pipelines (or one, when `id` is given), newest first,
/// each record tagged with its pipeline id/name.
/// #259: what is known about one run id.
///
/// In memory while the run is live and for a while after it ends; then from the
/// run history on disk, which is what lets an answer survive a console restart.
/// None means no run was ever accepted under that id.
fn run_status(state: &State, run_id: &str) -> Option<Value> {
    // Copy out from under the lock rather than holding it while also touching
    // `running`: two locks held at once is how deadlocks start.
    let live = state.runs.lock().ok().and_then(|runs| {
        runs.get(run_id)
            .map(|r| (r.pipeline_id.clone(), r.started_at.clone(), r.finished.clone()))
    });
    if let Some((pipeline_id, started_at, finished)) = live {
        if let Some(done) = finished {
            return Some(json!({
                "runId": run_id,
                "pipelineId": pipeline_id,
                "state": "finished",
                "startedAt": started_at,
                // The pipeline's own status, NOT whether the call succeeded: a
                // pipeline that ran and failed still finished.
                "status": done.get("status").cloned().unwrap_or(json!("unknown")),
                "result": done,
            }));
        }
        // The run gate defaults to one at a time, so an accepted run is often
        // waiting rather than executing. `running` gains the pipeline id the
        // moment the gate is acquired, which is exactly that distinction.
        let executing = state
            .running
            .lock()
            .map(|set| set.contains(&pipeline_id))
            .unwrap_or(false);
        return Some(json!({
            "runId": run_id,
            "pipelineId": pipeline_id,
            "state": if executing { "running" } else { "queued" },
            "startedAt": started_at,
        }));
    }
    // Another server's run, still going or cut short. Its receipt says which, and a run that
    // finished is answered below, where the history has its figures.
    let receipt = plain_file_name(run_id)
        .then(|| duckle_duckdb_engine::retry::load(&state.workspace, run_id).ok())
        .flatten();
    if let Some(r) = receipt.as_ref().filter(|r| r.state != duckle_duckdb_engine::retry::FINISHED) {
        return Some(json!({
            "runId": run_id,
            "pipelineId": receipt_pipeline(r),
            "state": r.state,
            "startedAt": r.at,
        }));
    }
    for (_path, id, _v) in discover_pipelines(&state.workspace) {
        for r in load_run_history(&state.workspace, &id) {
            if r.run_id.as_deref() == Some(run_id) {
                return Some(json!({
                    "runId": run_id,
                    "pipelineId": id,
                    "state": "finished",
                    "startedAt": r.at,
                    "status": r.status,
                    "durationMs": r.duration_ms,
                    "rows": r.rows,
                    "error": r.error,
                }));
            }
        }
    }
    // Finished without a history entry: it never got as far as starting.
    receipt.map(|r| {
        json!({
            "runId": run_id,
            "pipelineId": receipt_pipeline(&r),
            "state": r.state,
            "startedAt": r.at,
            "status": r.status,
        })
    })
}

/// The pipeline a receipt belongs to, as the rest of this API names it.
fn receipt_pipeline(r: &duckle_duckdb_engine::retry::RunReceipt) -> String {
    Path::new(&r.pipeline_path)
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| r.pipeline_name.clone())
}

/// Pass a cancel on to the server running this run: (pipeline, whether it has ended). The
/// id comes off a query string, so one that is not a plain file name names no file.
fn cancel_elsewhere(state: &State, run_id: &str) -> Option<(String, bool)> {
    use duckle_duckdb_engine::retry;
    let r = plain_file_name(run_id).then(|| retry::load(&state.workspace, run_id).ok()).flatten()?;
    let going = r.state == retry::QUEUED || r.state == retry::RUNNING;
    if going {
        if let Err(e) = retry::request_cancel(&state.workspace, run_id) {
            eprintln!("duckle-runner: {run_id}: could not ask for it to stop: {e}");
        }
    }
    Some((receipt_pipeline(&r), !going))
}

/// Stop this run if another server is asked to. See `retry::request_cancel`.
fn watch_for_remote_cancel(state: &State, run_id: &str) {
    loop {
        std::thread::sleep(Duration::from_secs(1));
        let Ok(runs) = state.runs.lock() else { return };
        let Some(live) = runs.get(run_id).filter(|r| r.finished.is_none()) else { return };
        if duckle_duckdb_engine::retry::cancel_requested(&state.workspace, run_id) {
            live.engine.request_cancel();
            return;
        }
    }
}

/// Keep the in-memory run map bounded. Only FINISHED runs are dropped: a live
/// run has to stay, or its cancel handle goes with it.
fn forget_oldest_finished_runs(runs: &mut std::collections::HashMap<String, LiveRun>) {
    let mut done: Vec<(String, String)> = runs
        .iter()
        .filter(|(_, r)| r.finished.is_some())
        .map(|(id, r)| (r.started_at.clone(), id.clone()))
        .collect();
    if done.len() <= MAX_REMEMBERED_RUNS {
        return;
    }
    // started_at is RFC3339 UTC, so a string sort orders by time; oldest first.
    done.sort();
    let excess = done.len() - MAX_REMEMBERED_RUNS;
    for (_, id) in done.into_iter().take(excess) {
        runs.remove(&id);
    }
}

fn api_runs(state: &State, only: Option<&str>) -> Value {
    let mut rows: Vec<Value> = Vec::new();
    let names = repo_names(&state.workspace);
    for (path, id, v) in discover_pipelines(&state.workspace) {
        if let Some(want) = only {
            if want != id {
                continue;
            }
        }
        let name = names
            .get(&id)
            .cloned()
            .or_else(|| {
                v.get("name").and_then(|x| x.as_str()).map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
            })
            .unwrap_or_else(|| id.clone());
        for r in load_run_history(&state.workspace, &id) {
            rows.push(json!({
                "id": id,
                "name": name,
                "file": rel(&state.workspace, &path),
                "at": r.at,
                "status": r.status,
                "durationMs": r.duration_ms,
                "rows": r.rows,
                "nodeCount": r.node_count,
                "trigger": r.trigger,
                "error": r.error,
                "category": r.category,
            }));
        }
    }
    // RunRecord.at is RFC3339 UTC, so a string sort orders by time; newest first.
    rows.sort_by(|a, b| {
        b.get("at").and_then(|v| v.as_str()).unwrap_or("")
            .cmp(a.get("at").and_then(|v| v.as_str()).unwrap_or(""))
    });
    json!({ "runs": rows })
}

fn read_pipeline_file(state: &State, file: &str) -> Result<Value, String> {
    let path = resolve_in_workspace(&state.workspace, file)?;
    let text = std::fs::read_to_string(&path).map_err(|e| format!("read {}: {}", path.display(), e))?;
    let doc: Value = serde_json::from_str(strip_bom(&text))
        .map_err(|e| format!("parse {}: {}", path.display(), e))?;
    // Confining to the workspace is not enough on its own. This route is rated
    // for viewers, and the workspace also holds `.duckle/console-users.json`
    // and `connections/*.json`, so "any JSON inside the workspace" handed the
    // lowest role the account hashes and the stored connection payloads. A
    // pipeline is the thing with a `nodes` array; anything else is refused
    // whatever its path.
    if doc.get("nodes").and_then(Value::as_array).is_none() {
        return Err(format!("{file} is not a pipeline"));
    }
    Ok(doc)
}

/// Where a deployed pipeline is allowed to land.
///
/// [`resolve_in_workspace`] cannot be used here: it canonicalises, which needs the file to
/// exist, and the whole point of a deploy is that it may not. So the check is lexical, and
/// it is strict on purpose. This takes a name off the network and turns it into a path
/// that gets written, which is the shape of every directory-traversal bug ever filed.
fn deploy_target(workspace: &Path, name: &str) -> Result<PathBuf, String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("a deployment needs a name".into());
    }
    // A drive letter or a leading separator is an absolute path in disguise.
    if name.starts_with('/') || name.starts_with('\\') || name.chars().nth(1) == Some(':') {
        return Err(format!("{name} is not a name inside the workspace"));
    }
    let mut path = workspace.to_path_buf();
    for part in name.split(['/', '\\']) {
        if part.is_empty() || part == "." || part == ".." {
            return Err(format!("{name} is not a name inside the workspace"));
        }
        path.push(part);
    }
    if path.extension().and_then(|e| e.to_str()) != Some("json") {
        path.set_extension("json");
    }
    Ok(path)
}

/// Land a pipeline an author sent, and the schedule it should eventually run on.
///
/// Split out from the handler so a test drives the same code the route runs.
fn deploy_into(workspace: &Path, body: &Value) -> Result<Value, String> {
    let name = body
        .get("name")
        .and_then(Value::as_str)
        .ok_or("a deployment needs a name")?
        .trim()
        .to_string();
    let pipeline = body.get("pipeline").ok_or("a deployment needs a pipeline")?;
    // The same rule the reader uses, for the same reason: the workspace also holds account
    // hashes and connection payloads, and a deploy writes a file into it. A pipeline is the
    // thing with a `nodes` array; anything else is refused whatever it is called.
    if pipeline.get("nodes").and_then(Value::as_array).is_none() {
        return Err(format!("{name} is not a pipeline"));
    }

    let target = deploy_target(workspace, &name)?;
    let replaced = target.exists();
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    }
    let text = serde_json::to_string_pretty(pipeline).map_err(|e| e.to_string())?;
    // Through a temporary file in the same directory, then rename over: a scheduler tick
    // landing mid-write must never read half a pipeline.
    let tmp = target.with_extension("json.deploying");
    std::fs::write(&tmp, text).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, &target).map_err(|e| format!("install {}: {e}", target.display()))?;

    // A schedule travels with the pipeline but arrives switched off. A cadence set while
    // testing on a laptop must not start firing the moment it reaches production; turning
    // it on is a separate act, and a deliberate one, needing only the operator role while
    // deploying the code needs admin.
    let scheduled = match body.get("schedule") {
        Some(sched) if !sched.is_null() => {
            let mut s = sched.clone();
            // Under the id the scheduler and the console know the pipeline by, its file
            // stem. The whole name filed `nightly/orders` under an id no pipeline has, so a
            // schedule deployed into a folder never fired and was never shown.
            let id = target.file_stem().map_or_else(|| name.clone(), |s| s.to_string_lossy().into_owned());
            s["id"] = json!(id);
            s["enabled"] = json!(false);
            save_schedule_at(workspace, &s)?;
            json!({ "saved": true, "enabled": false })
        }
        _ => Value::Null,
    };

    Ok(json!({ "deployed": name, "replaced": replaced, "schedule": scheduled }))
}

/// Resolve a workspace-relative path and refuse anything that escapes the
/// workspace (no `..` traversal beyond the root).
/// Workspace + pipeline NAME for a backfill request, from `?file=`.
///
/// The name has to be derived exactly the way a run derives it, or the API
/// reports one folder's state while runs read another. `execute_one` resolves
/// the file inside the workspace and hands `execute_pipeline_named` the file
/// stem; this does the same, and goes through `resolve_in_workspace` so a
/// `?file=../../etc` cannot read state outside the workspace.
fn watermark_target(state: &Arc<State>, req: &Request) -> Result<(PathBuf, String), String> {
    let file = req
        .query
        .get("file")
        .ok_or_else(|| "missing file".to_string())?;
    let path = resolve_in_workspace(&state.workspace, file)?;
    let name = path
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .ok_or_else(|| "cannot read a pipeline name from that path".to_string())?;
    Ok((state.workspace.clone(), name))
}

pub(crate) fn resolve_in_workspace(workspace: &Path, file: &str) -> Result<PathBuf, String> {
    let candidate = workspace.join(file);
    let canon = candidate.canonicalize().map_err(|_| format!("not found: {}", file))?;
    // Canonical on both sides. The workspace is kept without Windows' `\\?\`
    // prefix (see `plain_workspace`) while `canonicalize` adds it, and paths that
    // differ only in that prefix share no first component - every file would
    // read as outside.
    let root = workspace.canonicalize().unwrap_or_else(|_| workspace.to_path_buf());
    if !canon.starts_with(&root) {
        return Err("path escapes workspace".into());
    }
    Ok(canon)
}

fn api_log(state: &State, query: &HashMap<String, String>) -> Value {
    let id = match query.get("id") {
        Some(i) => i,
        None => return json!({ "entries": [] }),
    };
    let tail: usize = query.get("tail").and_then(|t| t.parse().ok()).unwrap_or(200);
    let file = state.workspace.join("logs").join(sanitize_segment(id)).join("runtime.log");
    let text = match std::fs::read_to_string(&file) {
        Ok(t) => t,
        Err(_) => return json!({ "entries": [], "file": file.to_string_lossy() }),
    };
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let start = lines.len().saturating_sub(tail);
    let entries: Vec<Value> = lines[start..]
        .iter()
        .map(|l| serde_json::from_str::<Value>(l).unwrap_or_else(|_| json!({ "raw": l })))
        .collect();
    json!({ "entries": entries, "file": file.to_string_lossy() })
}

/// Match the engine's per-pipeline log-folder sanitization (run_log.rs).
fn sanitize_segment(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' { c } else { '_' })
        .collect();
    if s.is_empty() { "pipeline".into() } else { s }
}

// ── Schedules ──

/// The workspace graph, for the console's Catalog tab.
///
/// Reads the saved graph rather than rescanning every pipeline, because the
/// dashboard polls every few seconds and a rebuild reads every pipeline file.
/// A POST to the same path rebuilds it deliberately.
fn api_catalog(state: &State) -> Value {
    // The SAME assembly the desktop screen uses, so the two surfaces cannot
    // drift into two slightly different catalogs. It reads the saved graph and
    // reports `stale`; rebuilding stays the Operator-rated POST, because this
    // route is Viewer-rated and a viewer opening a tab must not write a file.
    match duckle_duckdb_engine::catalog::view(&state.workspace) {
        Ok(view) => json!(view),
        Err(e) => json!({ "error": e }),
    }
}

/// Where the console's own store used to live, before both products moved to
/// the workspace `schedules.json` the desktop app already used. Only read now,
/// and only to carry an existing install's schedules across once.
fn legacy_schedules_path(workspace: &Path) -> PathBuf {
    workspace.join("panel-schedules.json")
}

/// GHSA-794c-v37x-xxxx: the schedules as a response shows them. [`load_schedules`] is
/// what the scheduler reads too, so it keeps the values. Here a value bound to
/// a parameter its pipeline declares secret reads as `***`, as a run's record
/// has it, and a schedule whose pipeline cannot be read has every value
/// hidden, since nothing says which are safe to show.
fn mask_schedule_secrets(workspace: &Path, schedules: &mut Value) {
    use duckle_duckdb_engine::params;
    let declared: HashMap<String, std::collections::BTreeSet<String>> = discover_pipelines(workspace)
        .into_iter()
        .filter_map(|(_, id, doc)| {
            let schema: params::Schema =
                serde_json::from_value(doc.get("parameters").cloned().unwrap_or_else(|| json!({}))).ok()?;
            Some((id, params::secret_names(&schema)))
        })
        .collect();
    for (pipeline, schedule) in schedules.as_object_mut().into_iter().flatten() {
        let secrets = declared.get(pipeline);
        for (name, value) in schedule.get_mut("params").and_then(Value::as_object_mut).into_iter().flatten() {
            if secrets.is_none_or(|s| s.contains(name)) {
                *value = json!(params::MASKED);
            }
        }
    }
}

/// The console's view of the shared store, one entry per pipeline id:
/// `{ "enabled": bool, "intervalSeconds": n, "intervalMinutes": n, "cron": "<expr>" }`.
/// A non-empty `cron` takes precedence over the interval (#132).
///
/// `intervalSeconds` is the real stored value. `intervalMinutes` is derived and
/// kept only so an older console page still renders something sensible; it is
/// rounded and must not be written back as if it were exact, because the
/// desktop editor offers seconds as a unit and a 30-second schedule saved from
/// a minutes-only view comes back as a minute.
///
/// The store can hold several schedules for one pipeline, and file-watch
/// schedules the console cannot express at all. Those are left strictly alone:
/// this view shows the first schedule the console can represent, and a save
/// edits that same record by id rather than replacing the pipeline's entry.
/// The schedule store, or why it could not be read.
///
/// The failure is returned rather than flattened to an empty map. An empty map
/// renders as "nothing is scheduled", which is the same sentence a healthy
/// workspace with no schedules produces - so a file that would not parse was
/// indistinguishable from one that said there was nothing to do.
fn load_schedules(state: &State) -> Result<Value, String> {
    let list = duckle_duckdb_engine::schedules::load(&state.workspace).inspect_err(|e| {
        eprintln!("duckle-runner: {e}");
    })?;
    let mut out = serde_json::Map::new();
    for s in &list {
        if out.contains_key(&s.pipeline_id) {
            continue;
        }
        let (seconds, cron) = match &s.kind {
            duckle_duckdb_engine::schedules::ScheduleKind::Cron { expr } => (0, expr.clone()),
            duckle_duckdb_engine::schedules::ScheduleKind::Interval { seconds } => {
                (*seconds, String::new())
            }
            // Not expressible here; leave the pipeline looking unscheduled to
            // the console rather than misrepresenting a watch as an interval.
            duckle_duckdb_engine::schedules::ScheduleKind::FileWatch { .. } => continue,
        };
        out.insert(
            s.pipeline_id.clone(),
            json!({
                "id": s.id,
                "enabled": s.enabled,
                "intervalSeconds": seconds,
                "intervalMinutes": seconds / 60,
                "cron": cron,
                // The scheduler reads this projection rather than the store, so anything
                // it needs has to appear here. Leaving this out meant a schedule that
                // named a plan fired the pipeline it was keyed by instead, and failed
                // looking for a file nobody had written.
                "planId": s.plan_id,
                // #318 and #296, for the same reason and after the same bug.
                // Both were stored, both were honoured by the desktop
                // scheduler, and NEITHER reached this projection - so `duckle
                // serve` fired a `Europe/Brussels` schedule at the container's
                // UTC clock, and ran on a date the operator had excluded. The
                // console's own next-run display read them from here too, so it
                // agreed with the wrong answer.
                "timezone": s.timezone,
                "exclude": s.exclude,
                // #296: and the misfire policy, for the same reason - the tick
                // loop reads this projection, so a policy that stops here is a
                // policy that does nothing.
                "misfire": s.misfire,
                "catchup": s.catchup,
                // #296: and the overlap policy, which the tick reads from here.
                "overlap": s.overlap,
                // #317: the parameter values the schedule binds, for the same
                // reason as every field above - absent here, absent to the run.
                "params": s.params,
            }),
        );
    }
    Ok(Value::Object(out))
}

/// Carry a pre-unification `panel-schedules.json` into the shared store.
///
/// Runs once at startup. Only pipelines with no schedule already in the shared
/// store are imported, so a workspace where the desktop app already scheduled
/// the same pipeline keeps the desktop's record rather than gaining a second
/// one. The old file is left on disk untouched: it costs nothing, and deleting
/// a user's data to tidy up is not this function's call to make.
fn migrate_legacy_schedules(workspace: &Path) {
    let legacy = legacy_schedules_path(workspace);
    let Ok(text) = std::fs::read_to_string(&legacy) else {
        return;
    };
    let Ok(Value::Object(entries)) = serde_json::from_str::<Value>(&text) else {
        return;
    };
    if entries.is_empty() {
        return;
    }
    let outcome = duckle_duckdb_engine::schedules::update(workspace, |list| {
        for (pipeline_id, cfg) in &entries {
            if list.iter().any(|s| &s.pipeline_id == pipeline_id) {
                continue;
            }
            let cron = cfg.get("cron").and_then(Value::as_str).unwrap_or("").trim();
            let minutes = cfg.get("intervalMinutes").and_then(Value::as_u64).unwrap_or(0);
            let kind = if !cron.is_empty() {
                duckle_duckdb_engine::schedules::ScheduleKind::Cron { expr: cron.to_string() }
            } else if minutes > 0 {
                duckle_duckdb_engine::schedules::ScheduleKind::Interval { seconds: minutes * 60 }
            } else {
                // Neither a cron nor a usable interval: nothing to carry over.
                continue;
            };
            list.push(duckle_duckdb_engine::schedules::Schedule {
                id: format!("panel-{pipeline_id}"),
                pipeline_id: pipeline_id.clone(),
                name: pipeline_id.clone(),
                plan_id: None,
                enabled: cfg.get("enabled").and_then(Value::as_bool).unwrap_or(false),
                kind,
                timezone: cfg
                    .get("timezone")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|t| !t.is_empty())
                    .map(str::to_string),
                exclude: cfg
                    .get("exclude")
                    .cloned()
                    .and_then(|v| serde_json::from_value(v).ok())
                    .unwrap_or_default(),
                misfire: cfg
                    .get("misfire")
                    .cloned()
                    .and_then(|v| serde_json::from_value(v).ok())
                    .unwrap_or_default(),
                catchup: cfg
                    .get("catchup")
                    .cloned()
                    .and_then(|v| serde_json::from_value(v).ok())
                    .unwrap_or_default(),
                overlap: cfg
                    .get("overlap")
                    .cloned()
                    .and_then(|v| serde_json::from_value(v).ok())
                    .unwrap_or_default(),
                params: None,
                last_run_at: None,
                last_run_status: None,
                last_run_duration_ms: None,
                last_run_error: None,
                next_run_at: None,
            });
        }
    });
    match outcome {
        Ok(_) => eprintln!(
            "duckle-runner: imported schedules from {} into schedules.json",
            legacy.display()
        ),
        Err(e) => eprintln!("duckle-runner: could not import {}: {e}", legacy.display()),
    }
}

/// The shared normaliser, not a copy of it.
///
/// serve kept its own `normalize_cron` after `cronzone` gained one "so the two
/// schedulers cannot drift", and then they drifted: when the shared one learned
/// to translate crontab weekdays, this copy went on validating the old way, so
/// the console refused `0 9 * * 0` - Sunday in standard cron - that the
/// evaluator would have run correctly.
use duckle_duckdb_engine::cronzone::normalize_cron;

/// The next time an enabled schedule is expected to fire, as an RFC3339 string
/// for the console to display beside "last run" (discussion #155). Cron uses the
/// exact next occurrence in local time; an interval the next instant on its grid.
/// Returns None when the schedule is disabled or has neither a cron nor a
/// positive interval.
fn next_run_at(sched: &Value) -> Option<String> {
    if !sched.get("enabled").and_then(Value::as_bool).unwrap_or(false) {
        return None;
    }
    let cron = sched.get("cron").and_then(Value::as_str).unwrap_or("").trim();
    if !cron.is_empty() {
        // #318: through the shared evaluator, so this console and the embedded
        // scheduler read the same expression as the same instant. They did not
        // once (#194), and the way that showed up was a job firing at two
        // different times depending on which surface owned it.
        let tz = sched.get("timezone").and_then(Value::as_str);
        let zone = duckle_duckdb_engine::cronzone::resolve_zone(tz).ok()?;
        let exclude: duckle_duckdb_engine::cronzone::Exclusions = sched
            .get("exclude")
            .cloned()
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        let (occ, _skipped) = duckle_duckdb_engine::cronzone::next_after_excluding(
            cron,
            &zone,
            &exclude,
            chrono::Utc::now(),
        )
        .ok()?;
        return occ.map(|o| o.at.to_rfc3339());
    }
    let interval = sched.get("intervalSeconds").and_then(Value::as_u64).unwrap_or(0);
    if interval == 0 {
        return None;
    }
    Some(duckle_duckdb_engine::occurrences::next_interval_slot(chrono::Utc::now(), interval).to_rfc3339())
}

fn save_schedule(state: &State, body: &Value) -> Result<Value, String> {
    save_schedule_at(&state.workspace, body)
}

/// The store half of saving a schedule, split out so a test can drive the same
/// code the handler runs rather than a copy of its logic.
fn save_schedule_at(workspace: &Path, body: &Value) -> Result<Value, String> {
    let id = body.get("id").and_then(|v| v.as_str()).ok_or("missing id")?;
    let enabled = body.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
    let interval = body.get("intervalMinutes").and_then(|v| v.as_u64()).unwrap_or(0);
    let cron = body.get("cron").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    // A schedule fires a plan when it names one, and a single pipeline otherwise, which is
    // what every schedule saved before plans existed means.
    //
    // Three answers, not two. No `planId` key means the caller is not talking about plans -
    // an older client, the desktop app, the Schedules tab toggling one on - and whatever the
    // schedule already runs is left alone. An empty one means "a pipeline, not a plan", and
    // is the only way to take a plan off a schedule.
    let plan_id: Option<Option<String>> = body.get("planId").map(|v| {
        v.as_str().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
    });
    // Validate a supplied cron expression up front so a bad one is rejected with
    // a clear message instead of silently never firing (#132).
    if !cron.is_empty()
        && normalize_cron(&cron).and_then(|e| e.parse::<cron::Schedule>().ok()).is_none()
    {
        return Err("Invalid cron expression (use 5 fields, e.g. `0 9 * * 1`)".to_string());
    }
    // #318: a zone typo is refused here, in front of whoever typed it, rather
    // than becoming a job that quietly runs on the container's UTC clock.
    if let Some(tz) = body.get("timezone").and_then(|v| v.as_str()) {
        duckle_duckdb_engine::cronzone::resolve_zone(Some(tz))?;
    }
    // The same three answers as `planId`, because the console's own save sends no
    // zone and no calendar: an absent key leaves what the schedule has alone, an
    // empty zone means the machine's own, and anything else replaces it.
    let timezone: Option<Option<String>> = body.get("timezone").map(|v| {
        v.as_str().map(str::trim).filter(|t| !t.is_empty()).map(str::to_string)
    });
    // #296: a maintenance calendar is checked where it is written. A misspelled
    // weekday excludes nothing, which looks exactly like no exclusion at all
    // until the day it was supposed to cover arrives.
    // #317: the same three answers again. The console's own form sends no values,
    // and saving it must not wipe the ones an API client or the editor bound.
    let params: Option<std::collections::BTreeMap<String, String>> = match body.get("params") {
        None => None,
        Some(Value::Object(m)) => Some(
            m.iter()
                .filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string())))
                .collect(),
        ),
        Some(_) => return Err("params must be an object of name: value".into()),
    };
    let exclude: Option<duckle_duckdb_engine::cronzone::Exclusions> = match body.get("exclude").cloned() {
        Some(v) => Some(
            serde_json::from_value(v).map_err(|e| format!("Invalid exclude calendar: {e}"))?,
        ),
        None => None,
    };
    if let Some(calendar) = &exclude {
        calendar.validate()?;
    }
    // #296: the policies, which no surface could set before: a schedule got one
    // only by editing schedules.json by hand. The same three answers as above,
    // and a name that is not one of a policy's is refused, not read as the default.
    let overlap: Option<duckle_duckdb_engine::occurrences::Overlap> = body
        .get("overlap")
        .map(|v| {
            serde_json::from_value(v.clone())
                .map_err(|_| format!("Invalid overlap policy {v}: use skip, queue, replace or allow"))
        })
        .transpose()?;
    let misfire: Option<duckle_duckdb_engine::occurrences::Misfire> = body
        .get("misfire")
        .map(|v| {
            serde_json::from_value(v.clone())
                .map_err(|_| format!("Invalid misfire policy {v}: use skip, latest or all"))
        })
        .transpose()?;
    let catchup: Option<duckle_duckdb_engine::occurrences::Bounds> = body
        .get("catchup")
        .map(|v| {
            serde_json::from_value(v.clone()).map_err(|e| format!("Invalid catch-up bounds: {e}"))
        })
        .transpose()?;
    // Seconds are what the store holds. A console that sends only minutes is
    // still honoured, but one that echoes back the intervalSeconds it was given
    // keeps a sub-minute schedule exactly as the desktop editor set it.
    let seconds = match body.get("intervalSeconds").and_then(|v| v.as_u64()) {
        Some(s) => s,
        None => interval.saturating_mul(60),
    };
    // An enabled schedule with neither a cron nor a positive interval is not a
    // schedule. The runner skips it, but the desktop scheduler computes
    // `now + 0s` as its next run and fires it on every tick, forever. Refusing
    // it here is better than either behaviour, and better than the console's
    // empty interval box quietly becoming "run continuously".
    if enabled && cron.is_empty() && seconds == 0 {
        return Err(
            "An enabled schedule needs a cron expression or an interval greater than zero".into(),
        );
    }
    let kind = if !cron.is_empty() {
        duckle_duckdb_engine::schedules::ScheduleKind::Cron { expr: cron }
    } else {
        duckle_duckdb_engine::schedules::ScheduleKind::Interval { seconds }
    };
    let pipeline_id = id.to_string();
    // GHSA-794c-v37x-xxxx: a read shows a secret as ***, so a save that sends back what it
    // read means the value already stored. One with nothing stored behind it is
    // refused rather than saved as a value of three stars.
    let masked = duckle_duckdb_engine::params::MASKED;
    let params = match params {
        Some(mut values) if values.values().any(|v| v == masked) => {
            let stored = duckle_duckdb_engine::schedules::load(workspace)?
                .into_iter()
                .find(|s| {
                    s.pipeline_id == pipeline_id
                        && !matches!(s.kind, duckle_duckdb_engine::schedules::ScheduleKind::FileWatch { .. })
                })
                .and_then(|s| s.params)
                .unwrap_or_default();
            for (name, value) in values.iter_mut().filter(|(_, v)| *v == masked) {
                *value = stored
                    .get(name)
                    .cloned()
                    .ok_or_else(|| format!("{name} is {masked} and the schedule holds no value for it: type it again"))?;
            }
            Some(values)
        }
        other => other,
    };
    // A plan's pipelines each have their own contract, so a plan schedule cannot
    // carry one set of values for them yet. Checked against the plan the schedule
    // will have after this save, not only the one this request names.
    if params.as_ref().is_some_and(|p| !p.is_empty()) {
        let current_plan = duckle_duckdb_engine::schedules::load(workspace)
            .unwrap_or_default()
            .into_iter()
            .find(|s| s.pipeline_id == pipeline_id)
            .and_then(|s| s.plan_id);
        if plan_id.clone().unwrap_or(current_plan).is_some() {
            return Err(
                "A schedule that runs a plan binds no values itself: each pipeline in a plan \
                 has its own parameters, so give them their values on the plan's steps"
                    .into(),
            );
        }
    }
    duckle_duckdb_engine::schedules::update(workspace, move |list| {
        // Edit the record this pipeline already has rather than adding another,
        // so saving from the console does not quietly double a schedule the
        // desktop app created. A file-watch record is not one the console can
        // edit, so it is skipped and a new record is added alongside it.
        let existing = list.iter_mut().find(|s| {
            s.pipeline_id == pipeline_id
                && !matches!(s.kind, duckle_duckdb_engine::schedules::ScheduleKind::FileWatch { .. })
        });
        match existing {
            Some(s) => {
                s.enabled = enabled;
                s.kind = kind;
                if let Some(wanted) = plan_id.clone() {
                    s.plan_id = wanted;
                }
                // Validated above and then dropped here, once: changing the zone
                // of an existing schedule answered ok and left it on the old clock.
                if let Some(zone) = timezone.clone() {
                    s.timezone = zone;
                }
                if let Some(calendar) = exclude.clone() {
                    s.exclude = calendar;
                }
                if let Some(values) = params.clone() {
                    s.params = Some(values);
                }
                if let Some(policy) = overlap {
                    s.overlap = policy;
                }
                if let Some(policy) = misfire {
                    s.misfire = policy;
                }
                if let Some(bounds) = catchup {
                    s.catchup = bounds;
                }
                // A changed trigger invalidates the time this process armed.
                s.next_run_at = None;
            }
            None => list.push(duckle_duckdb_engine::schedules::Schedule {
                id: format!("panel-{pipeline_id}"),
                pipeline_id: pipeline_id.clone(),
                name: pipeline_id.clone(),
                enabled,
                plan_id: plan_id.clone().flatten(),
                kind,
                timezone: timezone.clone().flatten(),
                exclude: exclude.clone().unwrap_or_default(),
                // #296: a policy this save does not name takes its default,
                // which is the behaviour every schedule had before it existed.
                misfire: misfire.unwrap_or_default(),
                catchup: catchup.unwrap_or_default(),
                overlap: overlap.unwrap_or_default(),
                params: params.clone(),
                last_run_at: None,
                last_run_status: None,
                last_run_duration_ms: None,
                last_run_error: None,
                next_run_at: None,
            }),
        }
    })
    .map_err(|e| format!("write schedules: {}", e))?;
    Ok(json!({ "ok": true }))
}

// ── Execution ──

/// Parse the optional `params` object from a run request into a {name: value}
/// map, keeping only non-empty string-ish values (a blank field means "use the
/// context default", so it is dropped rather than overriding with an empty value).
fn parse_run_params(v: Option<&Value>) -> HashMap<String, String> {
    let mut out = HashMap::new();
    if let Some(Value::Object(m)) = v {
        for (k, val) in m {
            let s = match val {
                Value::String(s) => s.clone(),
                Value::Null => continue,
                other => other.to_string(),
            };
            if !s.is_empty() {
                out.insert(k.clone(), s);
            }
        }
    }
    out
}

/// List the `${...}` parameters a pipeline file exposes, for the dashboard's
/// run-parameters form. Reads the file and delegates to the engine's discovery.
fn discover_pipeline_params(state: &State, file: &str) -> Result<Vec<String>, String> {
    let path = resolve_in_workspace(&state.workspace, file)?;
    let text = std::fs::read_to_string(&path).map_err(|e| format!("read {}: {}", path.display(), e))?;
    let doc: PipelineDoc = serde_json::from_str(strip_bom(&text))
        .map_err(|e| format!("parse {}: {}", path.display(), e))?;
    Ok(duckle_duckdb_engine::context::discover_parameters(&doc))
}

/// Run one pipeline by its workspace-relative file path, end to end: resolve
/// env/time placeholders (as the runner does), execute through the engine,
/// append a run-history record, and return a result summary. Serialized by the
/// run lock so a scheduled run never overlaps a manual one.
/// Removes a pipeline id from the running set when the run ends, no matter how
/// (normal return, `?` error, or panic). Paired with the insert in execute_one.
struct RunningGuard<'a> {
    set: &'a Mutex<std::collections::HashSet<String>>,
    id: String,
}
impl Drop for RunningGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut set) = self.set.lock() {
            set.remove(&self.id);
        }
    }
}

/// Fire a scheduled pipeline, unless another Duckle process already is.
///
/// The in-memory `last_fired` / `cron_next` maps below only stop THIS process
/// double-firing. A desktop app open on the same workspace runs its own
/// scheduler and knows nothing about this one, so the guard has to live on
/// disk. Skipping is the right response to a clash: the next tick comes round
/// anyway, and two runs of one pipeline race on the sink and on the
/// `xf.incremental` watermark, which is how a load quietly skips rows.
fn run_scheduled(
    state: &Arc<State>,
    id: &str,
    file: &str,
    params: &HashMap<String, String>,
    guard: RunGuard,
) {
    let _lock = match guard {
        RunGuard::Held(lock) => Some(lock),
        RunGuard::Shared => None,
        RunGuard::Take => match duckle_duckdb_engine::runlock::try_acquire(&state.workspace, id) {
            Some(l) => Some(l),
            None => {
                eprintln!("duckle-runner: scheduled {id} already running elsewhere, skipped");
                return;
            }
        },
    };
    // #296: registered like a run the API started, so the console's Stop, a
    // cancel passed on by another server, and `overlap: replace` all reach it.
    // A scheduled run used to keep its engine to itself, so stopping one wrote
    // a request that nothing read, and the run went on to write its sinks.
    let run_id = new_run_id(id);
    let engine = DuckdbEngine::new(state.duckdb.clone());
    if let Ok(mut runs) = state.runs.lock() {
        runs.insert(
            run_id.clone(),
            LiveRun {
                pipeline_id: id.to_string(),
                started_at: chrono::Utc::now().to_rfc3339(),
                engine: engine.clone(),
                finished: None,
                scheduled: true,
            },
        );
    }
    let (watching, watched) = (Arc::clone(state), run_id.clone());
    std::thread::spawn(move || watch_for_remote_cancel(&watching, &watched));
    // #317: named as the schedule's, so the run's provenance record says where
    // each value came from. A panic is an outcome like any other here: an
    // unwind would leave the registered run unfinished, and its cancel watcher
    // polling for it, for the life of the process.
    let outcome = outcome_or_panic_error("the scheduled run", || {
        execute_one_with(state, file, "scheduled", &sourced(params, "schedule"), Some(engine), Some(&run_id))
    });
    if let Ok(mut runs) = state.runs.lock() {
        if let Some(live) = runs.get_mut(&run_id) {
            live.finished = Some(match &outcome {
                Ok(v) => v.clone(),
                Err(e) => json!({ "id": id, "status": "error", "error": e }),
            });
        }
        forget_oldest_finished_runs(&mut runs);
    }
    match outcome {
        Ok(v) => {
            let status = v.get("status").and_then(|s| s.as_str()).unwrap_or("?");
            eprintln!("duckle-runner: scheduled {} -> {}", id, status);
            record_schedule_outcome(
                state,
                id,
                status,
                v.get("durationMs").and_then(|d| d.as_u64()).unwrap_or(0),
                v.get("error").and_then(|e| e.as_str()).map(str::to_string),
            );
        }
        Err(e) => {
            eprintln!("duckle-runner: scheduled {} failed: {}", id, e);
            // A run that could not even start is still an outcome, and leaving
            // it out is what makes a schedule look like it never fired.
            record_schedule_outcome(state, id, "error", 0, Some(e.clone()));
            alerts_notify(state, id, "error", 0, Some(e));
        }
    }
}

/// What a publication-triggered run is given.
///
/// #325: the subscription's explicit bindings, plus - where the producer and
/// consumer declare the SAME partition definition - the partition the producer
/// published, regenerated from that definition rather than copied.
///
/// Inheritance is filtered to parameters the consumer actually DECLARES, and
/// that filter is load-bearing rather than tidiness: an undeclared parameter is
/// a hard `param:unknown` error, so injecting a window into a consumer that
/// never asked for one would turn a working delivery into a failing run. What
/// is not declared is not sent.
///
/// An explicit binding wins over an inherited one. The operator wrote it down.
fn delivery_params(
    workspace: &Path,
    pipes: &HashMap<String, PathBuf>,
    events: &HashMap<String, duckle_duckdb_engine::materialize::Event>,
    delivery: &duckle_duckdb_engine::subscribe::Delivery,
    consumer_file: &str,
) -> HashMap<String, String> {
    let mut out: HashMap<String, String> = HashMap::new();
    let _ = workspace;
    if let Some(event) = events.get(&delivery.event_id) {
        let read = |p: &Path| -> Option<serde_json::Value> {
            serde_json::from_str(&std::fs::read_to_string(p).ok()?).ok()
        };
        let consumer = read(Path::new(consumer_file));
        let producer = pipes.get(&event.pipeline_id).and_then(|p| read(p));
        if let (Some(consumer), Some(producer)) = (&consumer, &producer) {
            let declared: std::collections::BTreeSet<String> = consumer
                .get("parameters")
                .and_then(|v| v.as_object())
                .map(|o| o.keys().cloned().collect())
                .unwrap_or_default();
            let inherited = duckle_duckdb_engine::subscribe::inherited_partition(
                duckle_duckdb_engine::partition::of(producer).as_ref(),
                duckle_duckdb_engine::partition::of(consumer).as_ref(),
                event.partition_key.as_deref(),
            );
            for (k, v) in inherited {
                if declared.contains(&k) {
                    out.insert(k, v);
                }
            }
        }
    }
    for (k, v) in &delivery.parameters {
        out.insert(k.clone(), v.clone());
    }
    out
}


/// #325: run what a publication triggered.
///
/// The pump, deliberately separate from the clock scheduler: a subscription is
/// not a clock, and the scheduler reads a flattened projection that cannot
/// express one. What it creates is an ORDINARY run through `execute_one`, so
/// the resource pool, the policy, the receipt and the logs are the same ones a
/// scheduled run gets - the trigger is new, the execution is not.
///
/// Every outcome is recorded against the delivery, including "could not start",
/// which is the state that otherwise looks identical to "never triggered".
fn pump_deliveries(state: &State) {
    use duckle_duckdb_engine::subscribe::{self, DeliveryState};
    // One process pumps a workspace at a time. Two would read the same pending deliveries
    // and each run the consumer, and the run lock only stops that overlapping. Held for the
    // whole pump, so a second server takes over on the tick after this one dies.
    let Some(_turn) =
        duckle_duckdb_engine::runlock::try_acquire_nested(&state.workspace, "duty", "deliveries")
    else {
        return;
    };
    // An outcome is written to the ledger, or held until it can be. The write
    // used to be ignored, and a delivery whose consumer HAD run but was never
    // written down still looked owed, so every tick ran the consumer again: a
    // duplicate run per tick for as long as the ledger stayed unwritable.
    let held = || state.unrecorded_deliveries.lock().unwrap_or_else(|p| p.into_inner());
    let record_or_hold = |delivery: subscribe::Delivery| {
        if let Err(e) = subscribe::record(&state.workspace, delivery.clone()) {
            eprintln!(
                "duckle-runner: the outcome of {} for {} could not be recorded ({e}); \
                 holding it so the consumer is not run again",
                delivery.event_id, delivery.pipeline_id
            );
            held().insert(delivery.delivery_id.clone(), delivery);
        }
    };
    // What earlier ticks could not write, first.
    let waiting: Vec<subscribe::Delivery> = held().values().cloned().collect();
    for delivery in waiting {
        if subscribe::record(&state.workspace, delivery.clone()).is_ok() {
            held().remove(&delivery.delivery_id);
        }
    }
    let now = chrono::Utc::now().to_rfc3339();
    let pending = subscribe::pending(&state.workspace, &now);
    if pending.is_empty() {
        return;
    }
    let pipes: HashMap<String, PathBuf> =
        discover_pipelines(&state.workspace).into_iter().map(|(p, id, _)| (id, p)).collect();
    // #325 criterion 7, as the last line of defence. `validate` refuses a loop
    // statically, but a workspace can be edited into one between validations,
    // and a loop that reaches the pump is not a slow bug - it is every pipeline
    // in the ring running forever. Deliveries into a ring are FAILED with the
    // loop named rather than skipped: skipping looks exactly like nothing was
    // published, which is the wrong thing to be told about a trigger storm that
    // was just prevented.
    let looping: HashMap<String, String> = match subscribe::load(&state.workspace) {
        Ok(subs) if !subs.is_empty() => {
            match duckle_duckdb_engine::catalog::load_or_rebuild(&state.workspace) {
                Ok(cat) => subscribe::cycles(&cat, &subs)
                    .iter()
                    .flat_map(|c| {
                        let described = c.describe();
                        c.path.clone().into_iter().map(move |p| (p, described.clone()))
                    })
                    .collect(),
                Err(_) => HashMap::new(),
            }
        }
        _ => HashMap::new(),
    };
    // #325: the publication a delivery came from, for the parameters it binds.
    // Read once rather than per delivery - one tick can carry many.
    let events: HashMap<String, duckle_duckdb_engine::materialize::Event> =
        duckle_duckdb_engine::materialize::read(&state.workspace)
            .into_iter()
            .map(|e| (e.event_id.clone(), e))
            .collect();
    for mut delivery in pending {
        // Its outcome is known and only the write is missing.
        if held().contains_key(&delivery.delivery_id) {
            continue;
        }
        delivery.attempts += 1;
        // A subscription binding a field the publication does not carry is a
        // standing misconfiguration, and it fails HERE - before a run exists -
        // which is the property the issue asks for.
        if let Some(why) = delivery.parameter_error.clone() {
            delivery.state = DeliveryState::Failed;
            delivery.last_error = Some(format!("parameters could not be bound: {why}"));
            record_or_hold(delivery);
            continue;
        }
        if let Some(loop_path) = looping.get(&delivery.pipeline_id) {
            delivery.state = DeliveryState::Failed;
            delivery.last_error = Some(format!(
                "not delivered: {loop_path} would trigger each other forever. Narrow the assets \
                 this subscription matches, or set a producer."
            ));
            record_or_hold(delivery);
            continue;
        }
        let Some(file) = pipes.get(&delivery.pipeline_id).map(|p| p.display().to_string()) else {
            // Recorded rather than skipped: a subscription naming a pipeline
            // that no longer exists is a broken subscription, and silence would
            // make it look like nothing was ever published.
            delivery.state = DeliveryState::Failed;
            delivery.last_error =
                Some(format!("no pipeline {:?} in this workspace", delivery.pipeline_id));
            record_or_hold(delivery);
            continue;
        };
        // The same on-disk lock a scheduled run takes. Two runs of one pipeline
        // race on its sink and on its watermark, and a publication arriving
        // while the consumer is already running is exactly when that happens.
        let _lock = match duckle_duckdb_engine::runlock::try_acquire(
            &state.workspace,
            &delivery.pipeline_id,
        ) {
            Some(l) => l,
            None => {
                // Left PENDING on purpose, not failed: it was not delivered and
                // the next tick will offer it again. Recording a failure here
                // would need a human to retry something that only needed a
                // minute.
                continue;
            }
        };
        let params = delivery_params(&state.workspace, &pipes, &events, &delivery, &file);
        match execute_one(state, &file, "materialization", &params) {
            Ok(v) => {
                let status = v.get("status").and_then(|s| s.as_str()).unwrap_or("?");
                delivery.run_id =
                    v.get("runId").and_then(|r| r.as_str()).map(str::to_string);
                // Delivered means the consumer RAN. A consumer that ran and
                // failed is a failed run, reachable by its run id - a different
                // problem from the delivery never arriving, which is the whole
                // reason these are separate states.
                delivery.state = DeliveryState::Delivered;
                delivery.last_error = match status {
                    "ok" => None,
                    other => Some(format!("the consumer run finished {other}")),
                };
                eprintln!(
                    "duckle-runner: {} triggered by {} -> {}",
                    delivery.pipeline_id, delivery.event_id, status
                );
            }
            Err(e) => {
                delivery.state = DeliveryState::Failed;
                delivery.last_error = Some(e.clone());
                eprintln!(
                    "duckle-runner: {} could not be triggered by {}: {e}",
                    delivery.pipeline_id, delivery.event_id
                );
            }
        }
        record_or_hold(delivery);
    }
}

/// Write a scheduled run's outcome back to the shared schedule store.
///
/// Only the desktop app used to do this, and once both products moved to one
/// `schedules.json` that left a runner-only deployment showing "never run"
/// forever while it was in fact running fine every hour - and made any
/// staleness check built on `lastRunAt` useless.
fn record_schedule_outcome(
    state: &State,
    pipeline_id: &str,
    status: &str,
    duration_ms: u64,
    error: Option<String>,
) {
    let (pipeline_id, status) = (pipeline_id.to_string(), status.to_string());
    let outcome = duckle_duckdb_engine::schedules::update(&state.workspace, move |list| {
        for s in list.iter_mut().filter(|s| s.pipeline_id == pipeline_id) {
            s.last_run_at = Some(chrono::Utc::now());
            s.last_run_status = Some(status.clone());
            s.last_run_duration_ms = Some(duration_ms);
            s.last_run_error = error.clone();
        }
    });
    if let Err(e) = outcome {
        eprintln!("duckle-runner: could not record the run against its schedule: {e}");
    }
}

/// Raise an alert for something that happened outside `execute_one`, which is
/// where the ordinary path already reports from.
fn alerts_notify(state: &State, pipeline_id: &str, status: &str, duration_ms: u64, error: Option<String>) {
    let result = duckle_duckdb_engine::RunResult {
        cache_keys: Default::default(),
        status: status.to_string(),
        // Synthesised for an alert about something outside a run.
        unchanged: false,
        incomplete: false,
        incomplete_reason: None,
        artifacts: Vec::new(),
        artifacts_truncated: false,
        duration_ms,
        nodes: Default::default(),
        preview: Vec::new(),
        link_previews: Vec::new(),
        stopped_at: None,
        category: error.as_deref().map(duckle_duckdb_engine::error_category::categorize_error)
            .map(str::to_string),
        error,
    };
    duckle_duckdb_engine::alerts::notify(&state.workspace, pipeline_id, &result);
}

/// A schedule came due and its pipeline is not there.
///
/// This used to do nothing at all: the fire site was `if let Some(path) =
/// pipes.get(id)`, so renaming or deleting a pipeline turned its schedule into
/// a no-op that reported nothing, forever. That is the worst shape a scheduler
/// failure can take, because everything looks healthy while the data quietly
/// stops arriving.
fn report_missing_pipeline(state: &State, id: &str) {
    let msg = format!(
        "scheduled pipeline '{id}' has no pipeline file in the workspace; \
         it was probably renamed, moved or deleted"
    );
    eprintln!("duckle-runner: {msg}");
    record_schedule_outcome(state, id, "error", 0, Some(msg.clone()));
    alerts_notify(state, id, "error", 0, Some(msg));
}

fn execute_one(
    state: &State,
    file: &str,
    trigger: &str,
    params: &HashMap<String, String>,
) -> Result<Value, String> {
    execute_one_with(state, file, trigger, &sourced(params, "run input"), None, None)
}

/// #259: the body of `execute_one`, with the engine handle and the run id
/// supplied by the caller.
///
/// An asynchronous run registers its engine handle BEFORE the run starts, or a
/// cancel arriving early has nothing to cancel, and it records the id it was
/// accepted under so the run can still be found after a restart. Both callers
/// otherwise take exactly the same path.
/// Values from one place, each named as coming from it (#317).
fn sourced<'a>(
    values: impl IntoIterator<Item = (&'a String, &'a String)>,
    source: &str,
) -> Vec<duckle_duckdb_engine::params::Supplied> {
    values
        .into_iter()
        .map(|(name, value)| duckle_duckdb_engine::params::Supplied {
            name: name.clone(),
            value: value.clone(),
            source: source.to_string(),
        })
        .collect()
}

/// `supplied` is lowest-authority first: a later source wins, and the run's
/// provenance record says what it replaced.
fn execute_one_with(
    state: &State,
    file: &str,
    trigger: &str,
    supplied: &[duckle_duckdb_engine::params::Supplied],
    engine: Option<DuckdbEngine>,
    run_id: Option<&str>,
) -> Result<Value, String> {
    let path = resolve_in_workspace(&state.workspace, file)?;
    let text = std::fs::read_to_string(&path).map_err(|e| format!("read {}: {}", path.display(), e))?;
    let mut doc: PipelineDoc = serde_json::from_str(strip_bom(&text))
        .map_err(|e| format!("parse {}: {}", path.display(), e))?;

    let id = path.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_else(|| "pipeline".into());


    // Mark this pipeline as running for the duration of the execution so the
    // console can show a live "Running" status (discussion #155). The guard
    // clears it on every exit path, including the `?` early returns below.
    if let Ok(mut set) = state.running.lock() {
        set.insert(id.clone());
    }
    let _running = RunningGuard { set: &state.running, id: id.clone() };

    // Same placeholder resolution as `duckle-runner run`: saved Salesforce
    // connection refs first (#166 stage 2, so a connection field stored as
    // ${ENV:...} still expands), then ${ENV:KEY} secrets, then the parameters
    // and the workspace context, and the dynamic ${date}/${datetime}/... builtins
    // last.
    duckle_secrets::resolve_connection_refs(&state.workspace, &mut doc.nodes)?;
    let env_file = state.workspace.join("secrets.env");
    crate::apply_env_pass(&mut doc, &state.workspace, &env_file)?;
    // Per-run input parameters from the dashboard (issue #127) override the
    // static workspace context for this run; applied before the context pass so a
    // supplied value wins and any unset ${KEY} still resolves from the context.
    // Refused rather than substituted when a parameter would inject shell syntax
    // into an executed property: /api/run needs only operator, and quietly allowing
    // that would hand an operator the execution /api/deploy reserves for admin.
    // #309: what the run was actually given, secrets already replaced. Taken
    // from the substitution boundary rather than from `params` here, because
    // that is the only place that knows the effective set (declared defaults
    // included) and which of them the pipeline declared secret.
    // #317: named, so the receipt can say where a value came from - and, when a
    // plan step's value and a run input both bind a name, which one replaced
    // the other.
    let (recorded_params, parameter_sources) =
        duckle_duckdb_engine::context::apply_params_from(&mut doc, supplied)?;
    // Match the web cmd paths and headless `duckle-runner --pipeline`: resolve
    // ${workspace}/${projectroot} and workspace-relative file paths before run,
    // so file-loaded pipelines (manual /api/run + scheduled runs) work too. The
    // date builtins follow, as on every run surface.
    duckle_duckdb_engine::context::apply_workspace_context_then_time(&mut doc, &state.workspace);

    let engine = engine.unwrap_or_else(|| DuckdbEngine::new(state.duckdb.clone()));
    // #259: every console execution is addressable, not only the async one.
    // `execute_one` passed None, so a synchronous run, a scheduled step and a
    // plan step each recorded no id at all - which is what made "which run was
    // that?" unanswerable for most of the ways a run actually starts. Minted
    // here because all of them come through this function.
    let owned_id = run_id
        .map(str::to_string)
        .unwrap_or_else(|| duckle_duckdb_engine::retry::new_run_id(&id, trigger));
    let hash = duckle_duckdb_engine::retry::pipeline_hash(&doc);
    let receipt = duckle_duckdb_engine::retry::begin(
        &state.workspace,
        &owned_id,
        trigger,
        &id,
        &path.display().to_string(),
        &hash,
        None,
    );
    // Written again straight away rather than only at `finish`: a run that is
    // killed still leaves a receipt, and "what was that run given?" is exactly
    // the question asked of a run that did not come back.
    let receipt = duckle_duckdb_engine::retry::RunReceipt {
        parameters: recorded_params,
        parameter_sources,
        // #307: the external components this pipeline names, with their hashes.
        components: duckle_duckdb_engine::plugin::used_by(
            &state.workspace,
            &serde_json::to_value(&doc).unwrap_or_default(),
        ),
        ..receipt
    };
    let _ = duckle_duckdb_engine::retry::write(&state.workspace, &receipt);
    // #259: log lines carry the id the receipt was written with.
    // #289: the receipt exists BEFORE the wait, so an API caller has a durable
    // id to inspect or cancel while capacity is unavailable rather than holding
    // the request open. `queued` is a real state - nothing has started, so
    // there is nothing to undo if it is cancelled here.
    let mut receipt = receipt;
    let asked = state.run_lock.pool_for(&doc.resource_pool);
    if state.run_lock.is_saturated(&asked) {
        duckle_duckdb_engine::retry::enqueue(
            &state.workspace,
            &mut receipt,
            &asked,
            "resource_pool_capacity",
        );
    }
    let (_guard, pool, queued_ms) = state.run_lock.acquire(&doc.resource_pool);
    duckle_duckdb_engine::retry::admitted(&state.workspace, &mut receipt, queued_ms);
    let receipt = duckle_duckdb_engine::retry::RunReceipt { resource_pool: Some(pool), ..receipt };

    let result = engine.with_run_id(&receipt.run_id).execute_pipeline_named(&doc, &id);
    duckle_duckdb_engine::retry::finish(
        &state.workspace,
        receipt,
        &result.status,
        duckle_duckdb_engine::retry::nodes_of(&result),
    );

    let mut record = RunRecord::from_result_in(&state.workspace, &id, &result, trigger);
    // #259: stamp the id the caller was handed, so a finished async run is
    // still answerable once it has left memory.
    record.run_id = Some(owned_id.clone());
    duckle_duckdb_engine::record_run(&state.workspace, &id, record);
    // After the run is recorded, so an unreachable channel can never cost a
    // run its history entry, and never changes the outcome reported below.
    duckle_duckdb_engine::alerts::notify(&state.workspace, &id, &result);

    Ok(json!({
        "id": id,
        // #325: the run this WAS, not only the pipeline it was of. It is minted
        // here and was kept here, so a caller could not say which run it had
        // just started - which is the same "which run was that?" the comment
        // above says was unanswerable, and what a delivery needs to point at
        // when the consumer it triggered fails.
        "runId": owned_id,
        "status": result.status,
        "durationMs": result.duration_ms,
        "error": result.error,
        "nodes": result.nodes.iter().map(|(nid, st)| json!({
            "id": nid, "status": st.status, "rows": st.rows, "durationMs": st.duration_ms, "error": st.error,
        })).collect::<Vec<_>>(),
    }))
}

/// Turn what `execute_one` returns into what a plan needs to know.
///
/// The two disagree about what a `Result` means, and the disagreement is easy to miss.
/// `execute_one` answers `Err` only when the run could not be started at all; a pipeline
/// that ran and failed comes back as `Ok` carrying `"status": "error"`. A plan asks a
/// simpler question - did this pipeline work - so the status has to be read, not just the
/// `Result`. Reading only the `Result` reported a plan of three failed pipelines as `ok` and
/// let every later step run against data that was never produced.
fn plan_step_outcome(result: Result<Value, String>) -> Result<(), String> {
    let value = result?;
    if value.get("status").and_then(|v| v.as_str()) == Some("error") {
        return Err(value
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("the pipeline failed")
            .to_string());
    }
    Ok(())
}

// ── Scheduler ──

/// Background loop: every 30s, run any enabled pipeline whose schedule is due.
/// Interval schedules are tracked in-memory from process start (first run fires
/// one interval after boot). Cron schedules are evaluated in LOCAL time so
/// "0 9 * * *" means 9am local, matching how the dashboard displays run times
/// (#132). Both keep next-run state in-memory, so a restart re-arms from the
/// next occurrence with no surprise burst of catch-up runs.
/// What this tick should do with a cron schedule, and what to arm next.
///
/// Returned rather than performed, so the decision can be tested without a
/// thread, a workspace and a wall clock.
///
/// The armed occurrence is remembered together with the expression it came
/// from. Keyed by schedule id alone, an edited cron expression did nothing
/// until the OLD occurrence came round: a schedule moved from 03:00 to 09:00
/// skipped 09:00 entirely and then fired at 03:00 the next morning, at the one
/// time it had just been moved away from.
///
/// #296/#318: the next occurrence comes from the SHARED evaluator, so the zone
/// and the exclusion calendar are read here rather than only displayed. Before
/// this it used `cron::Schedule::after` against `chrono::Local`, which meant a
/// schedule saying `Europe/Brussels` fired at the container's clock and a date
/// the operator had excluded was fired anyway - on the server, which is the
/// deployment those two features exist for.
fn cron_decision(
    armed: Option<&(String, chrono::DateTime<chrono::Utc>)>,
    expr: &str,
    zone: &duckle_duckdb_engine::cronzone::Zone,
    exclude: &duckle_duckdb_engine::cronzone::Exclusions,
    now: chrono::DateTime<chrono::Utc>,
) -> (bool, Option<(String, chrono::DateTime<chrono::Utc>)>) {
    let next_after_now = || {
        duckle_duckdb_engine::cronzone::next_after_excluding(expr, zone, exclude, now)
            .ok()
            .and_then(|(occ, _skipped)| occ)
            .map(|o| (expr.to_string(), o.at))
    };
    match armed {
        // Armed from this very expression, and its moment has come.
        Some((e, at)) if e == expr && now >= *at => (true, next_after_now()),
        // Armed from this expression, not due yet. Left exactly as it is:
        // re-arming here would push the occurrence away on every tick.
        Some((e, at)) if e == expr => (false, Some((e.clone(), *at))),
        // Never seen before, or the expression changed underneath us. Arm what
        // it says NOW, and do not fire: the edit is not itself an occurrence.
        _ => (false, next_after_now()),
    }
}


/// Take this occurrence for this process, or leave it to whichever got there first.
///
/// Claimed under the store's own id, which is what the desktop scheduler claims under, so
/// a laptop and a server on one workspace agree as well. A claim that cannot be made at all
/// fires anyway: bookkeeping that failed must not become a silent outage of every schedule.
fn take_occurrence(
    state: &State,
    schedule_id: &str,
    cfg: &Value,
    due: chrono::DateTime<chrono::Utc>,
) -> bool {
    let key = cfg.get("id").and_then(Value::as_str).unwrap_or(schedule_id);
    duckle_duckdb_engine::occurrences::claim(&state.workspace, key, due).unwrap_or_else(|e| {
        eprintln!("duckle-runner: schedule {schedule_id}: occurrence not claimed ({e}); firing anyway");
        true
    })
}

// How long a live scheduler can go without ticking (see `scheduler_stall`), and up to where a
// tick may decide what a schedule missed. In the engine, because the desktop's scheduler
// decides missed occurrences by the same rule.
use duckle_duckdb_engine::occurrences::{catch_up_horizon, stall_allowance};

/// #296: run and record whatever this schedule missed.
///
/// The policy decides; this only carries it out. Every overdue occurrence gets
/// a recorded outcome whether or not it runs, which is AC1 - "it was skipped"
/// and "nothing happened" are different states and a moved pointer renders them
/// the same.
#[allow(clippy::too_many_arguments)]
fn catch_up_schedule(
    state: &Arc<State>,
    in_flight: &Arc<Mutex<std::collections::HashSet<String>>>,
    schedule_id: &str,
    cfg: &Value,
    zone: &duckle_duckdb_engine::cronzone::Zone,
    exclude: &duckle_duckdb_engine::cronzone::Exclusions,
    now: chrono::DateTime<chrono::Utc>,
    armed: Option<chrono::DateTime<chrono::Utc>>,
    pipes: &HashMap<String, PathBuf>,
) {
    use duckle_duckdb_engine::occurrences::{self, Decision};
    let expr = cfg.get("cron").and_then(|v| v.as_str()).unwrap_or_default();
    let misfire = cfg
        .get("misfire")
        .cloned()
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    let bounds = cfg
        .get("catchup")
        .cloned()
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    let horizon = catch_up_horizon(now, state.tick_interval, armed);
    let overdue = match occurrences::catch_up(
        &state.workspace, schedule_id, expr, zone, exclude, misfire, &bounds, horizon,
    ) {
        Ok(o) if o.is_empty() => return,
        Ok(o) => o,
        Err(e) => {
            eprintln!("duckle-runner: schedule {schedule_id}: catch-up: {e}");
            return;
        }
    };
    let zone_name = cfg.get("timezone").and_then(|v| v.as_str());
    let decided_at = now.to_rfc3339();
    let mut to_run = Vec::new();
    for (occ, decision) in overdue {
        if decision == Decision::Fired {
            // Recorded by the runner below, immediately before its own run, so
            // the ledger never claims a firing that did not happen.
            to_run.push(occ);
            continue;
        }
        if !take_occurrence(state, schedule_id, cfg, occ.at) {
            continue;
        }
        // Nothing has to run for these, so record them here and be done: an
        // occurrence the policy skipped is decided the moment it is decided.
        let entry =
            occurrences::entry(schedule_id, &occ, zone_name, decision, None, &decided_at);
        if let Err(e) = occurrences::record(&state.workspace, &entry) {
            eprintln!("duckle-runner: schedule {schedule_id}: occurrence not recorded ({e})");
        }
    }
    if to_run.is_empty() {
        return;
    }
    // One scheduler catches a schedule up at a time, across processes. Taking occurrences
    // one by one is not enough: a second scheduler would take the next one while the first
    // was still running this one, and the run lock would then turn it away, already claimed.
    // Released when this is over, or by the OS if the holder dies, so the rest stay overdue
    // for whoever ticks next.
    let Some(turn) = duckle_duckdb_engine::runlock::try_acquire_nested(
        &state.workspace,
        "catch-up",
        schedule_id,
    ) else {
        return;
    };
    // #329: ONE thread for the whole catch-up, not one per occurrence.
    //
    // Per occurrence looks right and is not: `dispatch` refuses a schedule that
    // is already in flight, and the first catch-up run puts it there, so every
    // later occurrence was refused while its record already said "fired". With
    // `misfire: all` that turned N missed runs into one run and N-1 lies, and
    // the walk starts after the newest record, so the missed occurrences could
    // never be derived again. They run in order here, on the one thread, which
    // is also what `all` means: each of them, not whichever won a race.
    {
        let mut held = in_flight.lock().unwrap_or_else(|p| p.into_inner());
        if !held.insert(schedule_id.to_string()) {
            // Deliberately unrecorded: they are still overdue, and the next
            // tick will derive them again once the current run is done. A
            // record here would decide them without running them.
            eprintln!(
                "duckle-runner: scheduled {schedule_id} is still running; catching up {} occurrence(s) on a later tick",
                to_run.len()
            );
            return;
        }
    }
    let (state, in_flight) = (Arc::clone(state), Arc::clone(in_flight));
    let (id, cfg, pipes) = (schedule_id.to_string(), cfg.clone(), pipes.clone());
    let zone_name = zone_name.map(str::to_string);
    std::thread::spawn(move || {
        let _turn = turn;
        let _clear = InFlight::hold(in_flight, id.clone());
        for occ in to_run {
            if !take_occurrence(&state, &id, &cfg, occ.at) {
                continue;
            }
            // Recorded BEFORE its run, so a crash mid-catch-up leaves that
            // occurrence decided rather than due again - the same ordering the
            // ledger uses everywhere else. The ones after it are untouched, so
            // they stay overdue and the next tick picks them up.
            let entry = occurrences::entry(
                &id,
                &occ,
                zone_name.as_deref(),
                Decision::Fired,
                None,
                &decided_at,
            );
            if let Err(e) = occurrences::record(&state.workspace, &entry) {
                eprintln!("duckle-runner: schedule {id}: occurrence not recorded ({e})");
            }
            eprintln!("duckle-runner: {id}: catching up {}", occ.at.to_rfc3339());
            fire_schedule(&state, &id, &cfg, &pipes, RunGuard::Take);
        }
    });
}

/// #296: write what became of an occurrence this tick decided into the durable ledger.
///
/// Best effort, and deliberately: a ledger that could not be written is a gap
/// in the record, and refusing to run the schedule because of it would turn a
/// bookkeeping failure into a missed job. The record is what makes "did this
/// occurrence already run" answerable across a restart, which the serve
/// scheduler could not answer at all - its arming state is in memory.
fn record_occurrence(
    state: &State,
    schedule_id: &str,
    cfg: &Value,
    due: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
    decision: duckle_duckdb_engine::occurrences::Decision,
) {
    use duckle_duckdb_engine::occurrences;
    let timezone = cfg.get("timezone").and_then(|v| v.as_str());
    let local = duckle_duckdb_engine::cronzone::resolve_zone(timezone)
        .map(|z| duckle_duckdb_engine::cronzone::local_reading(&z, due))
        .unwrap_or_default();
    let entry = occurrences::Occurrence {
        occurrence_id: occurrences::occurrence_id(schedule_id, &due.to_rfc3339()),
        schedule_id: schedule_id.to_string(),
        scheduled_for: due.to_rfc3339(),
        local,
        timezone: timezone.map(str::to_string),
        decision,
        run_id: None,
        decided_at: now.to_rfc3339(),
    };
    if let Err(e) = occurrences::record(&state.workspace, &entry) {
        eprintln!("duckle-runner: schedule {schedule_id}: occurrence not recorded ({e})");
    }
}

/// How a scheduled run keeps clear of another run of its pipeline (#296).
enum RunGuard {
    /// Taken by the tick while deciding, so nothing could start in between.
    Held(duckle_duckdb_engine::runlock::RunLock),
    /// Taken by the run itself, which is skipped when another process has it.
    Take,
    /// None: `overlap: allow` runs alongside whatever is going.
    Shared,
}

/// Whether a schedule runs a plan, which takes no lock of its own: each of its
/// pipelines takes one as the plan reaches it.
fn runs_a_plan(cfg: &Value) -> bool {
    cfg.get("planId").and_then(|v| v.as_str()).is_some_and(|p| !p.trim().is_empty())
}

/// #296: start an occurrence that has come due or, when the schedule's previous
/// run is still going, do with it what the schedule's overlap policy says.
///
/// Decided before anything is recorded. The tick used to record `fired` and
/// then hand over, so an occurrence the still-running schedule turned away was
/// in the ledger as one that ran: exactly the silence AC1 exists to end.
///
/// `ledger` is false for an interval schedule, which records only an occurrence
/// that waits, because the record is what keeps that one across a restart. A
/// sub-minute schedule would otherwise append a line per tick to a ledger that
/// is read whole.
#[allow(clippy::too_many_arguments)]
fn start_due(
    state: &Arc<State>,
    in_flight: &Arc<Mutex<std::collections::HashSet<String>>>,
    idle: &mut std::collections::HashSet<String>,
    id: &str,
    cfg: &Value,
    pipes: &HashMap<String, PathBuf>,
    due: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
    ledger: bool,
) {
    use duckle_duckdb_engine::occurrences::{self, Decision, OnOverlap};
    let busy_here = in_flight.lock().unwrap_or_else(|p| p.into_inner()).contains(id);
    // Taken here and handed to the run, so nothing can start between finding the
    // pipeline free and running it.
    let free = if busy_here {
        None
    } else if runs_a_plan(cfg) {
        Some(RunGuard::Take)
    } else {
        duckle_duckdb_engine::runlock::try_acquire(&state.workspace, id).map(RunGuard::Held)
    };
    if let Some(guard) = free {
        if ledger {
            record_occurrence(state, id, cfg, due, now, Decision::Fired);
        }
        dispatch(state, in_flight, id, cfg, pipes, guard);
        return;
    }
    let overlap = cfg
        .get("overlap")
        .cloned()
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    match occurrences::on_overlap(overlap, &occurrences::waiting(&state.workspace, id)) {
        OnOverlap::Run => {
            if ledger {
                record_occurrence(state, id, cfg, due, now, Decision::Fired);
            }
            // Not through `dispatch`, which turns away a schedule already in
            // flight - the very thing allowed here - and whose set holds one
            // entry per schedule, so the first run to end would clear it while
            // the other was still going.
            let (state, id, cfg, pipes) = (Arc::clone(state), id.to_string(), cfg.clone(), pipes.clone());
            std::thread::spawn(move || fire_schedule(&state, &id, &cfg, &pipes, RunGuard::Shared));
        }
        OnOverlap::Skip(reason) => {
            eprintln!("duckle-runner: scheduled {id}: {reason}");
            if ledger {
                record_occurrence(state, id, cfg, due, now, Decision::Skipped { reason });
            }
        }
        OnOverlap::Wait { reason, stop_running, supersede } => {
            let at = now.to_rfc3339();
            for older in &supersede {
                let replaced = Decision::Skipped { reason: "replaced by a newer occurrence".into() };
                if let Err(e) = occurrences::record(&state.workspace, &occurrences::decided(older, replaced, &at)) {
                    eprintln!("duckle-runner: schedule {id}: occurrence not recorded ({e})");
                }
            }
            // Recorded for an interval schedule too: it is what keeps the
            // occurrence waiting across a restart.
            record_occurrence(state, id, cfg, due, now, Decision::Queued { reason: reason.clone() });
            idle.remove(id);
            eprintln!("duckle-runner: scheduled {id}: {reason}");
            if stop_running {
                let asked = stop_runs_of(state, id);
                eprintln!("duckle-runner: scheduled {id}: asked {asked} run(s) of it to stop");
            }
        }
    }
}

/// #296: start the occurrence that has been waiting for this schedule's
/// previous run, once that run has ended.
///
/// Read from the ledger, so an occurrence that was waiting when the server
/// stopped still runs when it comes back. `idle` holds the schedules known to
/// have none, so the ledger is read for each once after a start and afterwards
/// only when one is queued.
fn start_waiting(
    state: &Arc<State>,
    in_flight: &Arc<Mutex<std::collections::HashSet<String>>>,
    idle: &mut std::collections::HashSet<String>,
    id: &str,
    cfg: &Value,
    pipes: &HashMap<String, PathBuf>,
    now: chrono::DateTime<chrono::Utc>,
) {
    use duckle_duckdb_engine::occurrences::{self, Decision};
    if idle.contains(id) || in_flight.lock().unwrap_or_else(|p| p.into_inner()).contains(id) {
        return;
    }
    if occurrences::waiting(&state.workspace, id).is_empty() {
        idle.insert(id.to_string());
        return;
    }
    let guard = if runs_a_plan(cfg) {
        RunGuard::Take
    } else {
        match duckle_duckdb_engine::runlock::try_acquire(&state.workspace, id) {
            Some(lock) => RunGuard::Held(lock),
            // Still going in another process; asked again next tick.
            None => return,
        }
    };
    // Again, now the lock is held: another server may have started it meanwhile.
    let Some(next) = occurrences::waiting(&state.workspace, id).into_iter().next() else {
        idle.insert(id.to_string());
        return;
    };
    let fired = occurrences::decided(&next, Decision::Fired, &now.to_rfc3339());
    if let Err(e) = occurrences::record(&state.workspace, &fired) {
        eprintln!("duckle-runner: schedule {id}: occurrence not recorded ({e})");
    }
    eprintln!("duckle-runner: scheduled {id}: running the occurrence that waited ({})", next.scheduled_for);
    dispatch(state, in_flight, id, cfg, pipes, guard);
}

/// Ask every scheduled run of this pipeline that is still going to stop, for
/// `overlap: replace`. This server's own directly; another server's through its
/// receipt, which that server watches. How many were asked.
///
/// Only runs a schedule started: one a person started runs to the end, and the
/// occurrence waits for it.
fn stop_runs_of(state: &State, pipeline_id: &str) -> usize {
    use duckle_duckdb_engine::retry;
    let mut asked = 0;
    let mut here = std::collections::HashSet::new();
    if let Ok(runs) = state.runs.lock() {
        for (run_id, live) in runs.iter() {
            here.insert(run_id.clone());
            if live.scheduled && live.pipeline_id == pipeline_id && live.finished.is_none() {
                live.engine.request_cancel();
                asked += 1;
            }
        }
    }
    let Ok(entries) = std::fs::read_dir(retry::dir(&state.workspace)) else { return asked };
    for path in entries.flatten().map(|e| e.path()) {
        if path.extension().is_none_or(|x| x != "json") {
            continue;
        }
        let Some(r) = std::fs::read_to_string(&path)
            .ok()
            .and_then(|t| serde_json::from_str::<retry::RunReceipt>(&t).ok())
        else {
            continue;
        };
        let going = r.state == retry::QUEUED || r.state == retry::RUNNING;
        if going
            && r.trigger == "scheduled"
            && !here.contains(&r.run_id)
            && receipt_pipeline(&r) == pipeline_id
            && retry::request_cancel(&state.workspace, &r.run_id).is_ok()
        {
            asked += 1;
        }
    }
    asked
}

/// #329: hand a due schedule to its own thread and return.
///
/// The tick loop used to CALL `fire_schedule` and wait for the pipeline to
/// finish. Because that loop also polls every other schedule and pumps
/// materialization deliveries, one slow run stopped all of it: measured, a
/// five-second schedule fired 9 times in a minute alone and 2 times with a
/// single ~25s run beside it.
///
/// Three things made it worse than "one run is slow". `Gates::acquire` is an
/// untimed condvar wait, so a saturated pool held the loop as effectively as a
/// long run. A catch-up is N runs rather than one. And the freshness sweep in
/// the same loop had already been moved off-thread for exactly this reason -
/// the runs themselves are unboundedly slower than an SLA sweep.
///
/// A thread per firing rather than a pool, because what bounds concurrency is
/// already elsewhere and would be duplicated here: the resource pool bounds
/// what RUNS, the on-disk run lock stops one pipeline running twice, and
/// `in_flight` stops this handing the same schedule out again while it is
/// going. What is left to bound is the number of schedules an operator wrote,
/// and a parked thread per one of those is not the cost worth engineering away.
///
/// Not a durable queue. That is what `overlapPolicy: queue` needs (#296) and it
/// is a larger piece; this makes the scheduler responsive, which is true
/// regardless of which overlap policy a schedule chooses.
fn dispatch(
    state: &Arc<State>,
    in_flight: &Arc<Mutex<std::collections::HashSet<String>>>,
    id: &str,
    cfg: &Value,
    pipes: &HashMap<String, PathBuf>,
    guard: RunGuard,
) {
    {
        let mut held = in_flight.lock().unwrap_or_else(|p| p.into_inner());
        if !held.insert(id.to_string()) {
            // Already going. The run lock would refuse the second one anyway,
            // but only after a thread had been spawned to find that out.
            eprintln!("duckle-runner: scheduled {id} is still running, not started again");
            return;
        }
    }
    let (state, in_flight) = (Arc::clone(state), Arc::clone(in_flight));
    let (id, cfg, pipes) = (id.to_string(), cfg.clone(), pipes.clone());
    // Detached: nothing joins it. The run records itself through the ordinary
    // durable path, so there is no result for the tick to collect - which is
    // the point of handing it over.
    std::thread::spawn(move || {
        let _clear = InFlight::hold(in_flight, id.clone());
        fire_schedule(&state, &id, &cfg, &pipes, guard);
    });
}

/// Run `f`, turning a panic into an ordinary `Err` so the caller always has an
/// outcome to record.
///
/// A manual run executes on its own thread and reports by writing `finished`
/// into the shared run map afterwards. An unwind skips that write, and nothing
/// else ever performs it: `forget_oldest_finished_runs` only reaps entries that
/// finished, so the run stays `finished: None` for the life of the process and
/// the editor polls an outcome that never arrives.
///
/// The same reasoning as the `catch_unwind` already around command dispatch in
/// this file - a source that misbehaves should fail one run with a message,
/// not leave the caller waiting.
fn outcome_or_panic_error<T>(what: &str, f: impl FnOnce() -> Result<T, String>) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
        .unwrap_or_else(|_| Err(format!("{what} failed unexpectedly")))
}

/// Clears a schedule from `in_flight` however its run ends, including a panic.
///
/// Removing it on the line after `fire_schedule` looks equivalent and is not: a
/// panic anywhere in the engine unwinds past it, and the id then stays in the
/// set for the life of the process. The schedule reports "still running" on
/// every tick from then on and never fires again.
///
/// What makes that the wrong failure is the asymmetry. `in_flight` exists only
/// to save spawning a thread that the on-disk run lock would turn away anyway -
/// and that lock is released by unwinding, because it is held through a guard
/// (`run_scheduled`'s `_lock`). So on a panic the cheap pre-check outlives the
/// durable thing it stands in for, and becomes permanently stricter than it.
///
/// Panics here are not hypothetical: this file already wraps command dispatch
/// in `catch_unwind` because a source that misbehaves would otherwise unwind
/// the connection thread, and the PDF source catches them for the same reason.
struct InFlight {
    set: Arc<Mutex<std::collections::HashSet<String>>>,
    id: String,
}

impl InFlight {
    fn hold(set: Arc<Mutex<std::collections::HashSet<String>>>, id: String) -> Self {
        Self { set, id }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.set.lock().unwrap_or_else(|p| p.into_inner()).remove(&self.id);
    }
}

/// Holds an "already running" flag for work the tick hands to another thread,
/// and clears it however that work ends.
///
/// The same hazard as `InFlight`, and it was live in the freshness sweep:
/// storing `false` on the line after the call is skipped by an unwind, and the
/// sweep then never runs again for the life of the process. Freshness is the
/// thing that notices a schedule which stopped producing, so losing it silently
/// costs exactly the alerts it exists to raise.
struct Busy(Arc<std::sync::atomic::AtomicBool>);

impl Busy {
    /// Claim the flag, or `None` when the previous run has not finished.
    fn claim(flag: &Arc<std::sync::atomic::AtomicBool>) -> Option<Self> {
        if flag.swap(true, std::sync::atomic::Ordering::SeqCst) {
            None
        } else {
            Some(Self(Arc::clone(flag)))
        }
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Fire one schedule that has come due.
///
/// Both triggers, cron and interval, arrive here, and both used to carry their own copy of
/// the lookup. One copy means a schedule that names a plan is handled once rather than in
/// two places that can drift.
fn fire_schedule(
    state: &Arc<State>,
    id: &str,
    cfg: &Value,
    pipes: &HashMap<String, PathBuf>,
    guard: RunGuard,
) {
    let plan_id = cfg
        .get("planId")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(plan_id) = plan_id {
        fire_plan(state, plan_id);
        return;
    }
    let params: HashMap<String, String> = cfg
        .get("params")
        .and_then(Value::as_object)
        .map(|m| m.iter().filter_map(|(k, v)| v.as_str().map(|s| (k.clone(), s.to_string()))).collect())
        .unwrap_or_default();
    match pipes.get(id) {
        Some(path) => {
            let file = rel(&state.workspace, path);
            run_scheduled(state, id, &file, &params, guard);
        }
        None => report_missing_pipeline(state, id),
    }
}

/// Run a whole plan because its schedule came due.
///
/// Each pipeline still goes through the ordinary run path, so run history shows them
/// individually and a failure at three in the morning names the pipeline rather than the
/// plan. What is logged here is the shape of the attempt, which run history cannot show.
fn fire_plan(state: &State, plan_id: &str) {
    let plan = match duckle_duckdb_engine::plans::load(&state.workspace) {
        Ok(list) => list.into_iter().find(|p| p.id == plan_id),
        Err(e) => {
            eprintln!("duckle-runner: scheduled plan '{plan_id}': {e}");
            return;
        }
    };
    let Some(plan) = plan else {
        // The same shape of problem as a schedule pointing at a deleted pipeline: said
        // once, on the tick, rather than silently doing nothing forever.
        eprintln!("duckle-runner: schedule fires plan '{plan_id}', which does not exist");
        return;
    };
    let outcome = duckle_duckdb_engine::plans::execute(&plan, |pipeline, values| {
        // #317: each pipeline is given the values its step binds for it.
        plan_step_outcome(execute_one_with(
            state,
            &duckle_duckdb_engine::plans::step_pipeline_path(&state.workspace, pipeline),
            "schedule",
            &sourced(values, "plan step"),
            None,
            None,
        ))
    });
    let ran = outcome
        .steps
        .iter()
        .flat_map(|s| s.pipelines.iter())
        .filter(|p| p.status != "skipped")
        .count();
    eprintln!(
        "duckle-runner: plan '{}' {} ({} of {} pipelines ran)",
        plan.id,
        outcome.status,
        ran,
        outcome.steps.iter().map(|s| s.pipelines.len()).sum::<usize>()
    );
}

/// How often freshness is judged (#304).
///
/// Its own cadence rather than the scheduler's: an asset's age does not change
/// meaningfully between two scheduler ticks, and evaluating reads run history
/// for every asset, so doing it every tick would spend real work to learn
/// nothing. A minute is far finer than any freshness limit anyone declares -
/// they are written in hours - and coarse enough to be free.
const FRESHNESS_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Why the scheduler counts as stalled, or None while it is keeping time.
///
/// Five missed ticks, and never less than a minute, so a slow disk or a busy
/// machine is not reported as a dead scheduler. A thread that has panicked or
/// hung stops stamping altogether, which is what this is for: from the outside
/// it is otherwise indistinguishable from a night on which nothing was due.
fn scheduler_stall(last_tick_ms: u64, now_ms: u64, tick: Duration) -> Option<String> {
    let allowed = stall_allowance(tick);
    let since = now_ms.saturating_sub(last_tick_ms);
    (since > allowed).then(|| {
        format!(
            "the scheduler has not ticked for {}s (it ticks every {}s), so no schedule is firing",
            since / 1000,
            tick.as_secs().max(1)
        )
    })
}

/// What a server looks after once a minute, off the scheduler's thread.
fn minute_sweep(workspace: &Path) {
    // Another server sharing this workspace can die at any moment, and what it was doing
    // would otherwise read as `running` until something here restarted.
    duckle_duckdb_engine::recovery::reclaim_abandoned(workspace);
    let (assets, sent) = duckle_duckdb_engine::sla::check_and_alert(workspace, chrono::Utc::now());
    let stale: Vec<&str> = assets
        .iter()
        .filter(|a| a.state == duckle_duckdb_engine::sla::State::Stale)
        .map(|a| a.asset.as_str())
        .collect();
    if !stale.is_empty() {
        eprintln!(
            "duckle: {} asset(s) past their freshness limit ({} alert(s) sent): {}",
            stale.len(),
            sent,
            stale.join(", ")
        );
    }
}

fn spawn_scheduler(state: Arc<State>) {
    std::thread::spawn(move || {
        // The last grid instant each interval schedule was seen at. See
        // occurrences::interval_slot. In memory because it only arms: what has run is
        // decided by the claim, which every scheduler on the workspace shares.
        let mut interval_armed: HashMap<String, chrono::DateTime<chrono::Utc>> = HashMap::new();
        // The armed occurrence AND the expression it came from. See cron_decision.
        // UTC, not Local: the armed instant now comes from the shared
        // evaluator, which resolves the schedule's own zone. Keeping it in the
        // machine's zone would convert it back on every comparison for no
        // reason and reintroduce the local-clock assumption being removed.
        let mut cron_next: HashMap<String, (String, chrono::DateTime<chrono::Utc>)> =
            HashMap::new();
        // #304: checked on a clock, because the failures freshness exists for
        // produce no run at all - a schedule switched off, a server that was
        // down, a source that stopped publishing. Nothing here can be reached
        // from the end of a run.
        let mut last_freshness: Option<Instant> = None;
        let freshness_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // #329: the delivery pump runs pipelines too, so it belongs off this
        // thread for the same reason schedules do. Guarded so two pumps never
        // overlap, which keeps deliveries sequential exactly as they were.
        let deliveries_running = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // #329: schedules with a run in flight. The tick hands a run to its own
        // thread and moves on, so this is what stops it handing the SAME
        // schedule out twice - the on-disk run lock would refuse the second
        // one, but only after paying for a thread to find out.
        let in_flight: Arc<Mutex<std::collections::HashSet<String>>> =
            Arc::new(Mutex::new(std::collections::HashSet::new()));
        // #296: schedules known to have no occurrence waiting. See start_waiting.
        let mut idle: std::collections::HashSet<String> = std::collections::HashSet::new();
        loop {
            std::thread::sleep(state.tick_interval);
            // First thing on every tick, so a tick that hangs or panics below
            // stops the heartbeat, and readiness and metrics can say so.
            state
                .scheduler_heartbeat
                .store(unix_millis(), std::sync::atomic::Ordering::Relaxed);
            // #325: publications are checked every tick. Unlike freshness this
            // is cheap - the log is append-only and the delivery ledger is a
            // map - and unlike freshness it is latency that matters: the point
            // of a data trigger is that the consumer runs when the data lands,
            // not up to a minute later.
            // #329: handed off, not called. A delivered run is an ordinary
            // pipeline run and just as unboundedly slow, and this sits BEFORE
            // the schedules are even loaded - so a slow consumer stalled every
            // schedule exactly as a slow scheduled run used to, which is the
            // same bug reached through the other trigger.
            if let Some(busy) = Busy::claim(&deliveries_running) {
                let st = Arc::clone(&state);
                std::thread::spawn(move || {
                    let _busy = busy;
                    pump_deliveries(&st);
                });
            }
            if last_freshness.is_none_or(|t| t.elapsed() >= FRESHNESS_EVERY) {
                last_freshness = Some(Instant::now());
                // Off the scheduler's thread, so a slow evaluation delays no
                // schedule, and guarded so two can never overlap on a workspace
                // where it takes longer than the interval.
                if let Some(busy) = Busy::claim(&freshness_running) {
                    let ws = state.workspace.clone();
                    std::thread::spawn(move || {
                        // Cleared by dropping, so a panic in the sweep does not
                        // wedge the flag and stop freshness for good.
                        let _busy = busy;
                        minute_sweep(&ws);
                    });
                }
            }
            let scheds = match load_schedules(&state) {
                Ok(v) => v,
                // Already reported to stderr by load_schedules. Firing nothing
                // is the safe answer to a store that will not parse.
                Err(_) => continue,
            };
            let obj = match scheds.as_object() {
                Some(o) => o,
                None => continue,
            };
            // Map id -> its file path for the enabled, due ones.
            let pipes: HashMap<String, PathBuf> =
                discover_pipelines(&state.workspace).into_iter().map(|(p, id, _)| (id, p)).collect();
            for (id, cfg) in obj {
                // Cron schedule (local time) takes precedence over interval when
                // set (#132). Kept separate so the interval path below is unchanged.
                {
                    let enabled = cfg.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                    let cron = cfg.get("cron").and_then(|v| v.as_str()).unwrap_or("").trim();
                    if enabled && !cron.is_empty() {
                        interval_armed.remove(id);
                        // Zone and exclusions come off the projection, which
                        // now carries them. Absent means the machine's zone and
                        // no exclusions, which is what every schedule written
                        // before #318 and #296 means.
                        let zone = cfg
                            .get("timezone")
                            .and_then(|v| v.as_str())
                            .map(|t| duckle_duckdb_engine::cronzone::resolve_zone(Some(t)))
                            .unwrap_or_else(|| {
                                duckle_duckdb_engine::cronzone::resolve_zone(None)
                            });
                        let exclude: duckle_duckdb_engine::cronzone::Exclusions = cfg
                            .get("exclude")
                            .cloned()
                            .and_then(|v| serde_json::from_value(v).ok())
                            .unwrap_or_default();
                        match zone {
                            // A zone the machine cannot resolve is a refusal,
                            // not a silent fall back to local: firing a
                            // `Europe/Brussels` schedule at UTC because the
                            // name was misspelled is the bug this is fixing.
                            Err(e) => {
                                eprintln!("duckle-runner: schedule {id}: {e}; not firing");
                                cron_next.remove(id);
                            }
                            Ok(zone) => {
                                let now = chrono::Utc::now();
                                // What was armed IS the occurrence that comes
                                // due, so it is recorded before the decision
                                // moves past it. Read out first for that reason.
                                let due = cron_next.get(id).map(|(_, at)| *at);
                                // #296: occurrences that came due while nobody
                                // was listening. Decided over the ledger, so a
                                // restart measures from what was recorded
                                // rather than re-arming from "now" and losing
                                // the window - which is what this loop did,
                                // because its arming state is in memory.
                                // An occurrence left waiting for the previous run
                                // goes first: it is older than anything below.
                                start_waiting(&state, &in_flight, &mut idle, id, cfg, &pipes, now);
                                catch_up_schedule(
                                    &state, &in_flight, id, cfg, &zone, &exclude, now, due, &pipes,
                                );
                                let (fire, rearm) = cron_decision(
                                    cron_next.get(id),
                                    cron,
                                    &zone,
                                    &exclude,
                                    now,
                                );
                                // `fire` only ever comes from something armed.
                                if let Some(at) = due.filter(|_| fire) {
                                    // Another scheduler may have got here first, and
                                    // then this occurrence is already its to run.
                                    if take_occurrence(&state, id, cfg, at) {
                                        // #296: the occurrence is recorded whether
                                        // or not anything downstream succeeds. A
                                        // schedule that fired and a schedule that
                                        // did not are otherwise the same silence
                                        // once the tick loop has moved on.
                                        start_due(
                                            &state, &in_flight, &mut idle, id, cfg, &pipes, at, now, true,
                                        );
                                    }
                                }
                                match rearm {
                                    Some(next) => {
                                        cron_next.insert(id.clone(), next);
                                    }
                                    // No future occurrence at all. Forgetting
                                    // it leaves the schedule armed by nothing
                                    // rather than due every tick.
                                    None => {
                                        cron_next.remove(id);
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    // Not a cron schedule: drop any stale cron state and fall
                    // through to the interval logic below.
                    cron_next.remove(id);
                }
                let enabled = cfg.get("enabled").and_then(|v| v.as_bool()).unwrap_or(false);
                // Seconds, not minutes: the shared store keeps the exact value
                // the desktop editor set, and rounding it here would turn a
                // 30-second schedule into one that never fires.
                let seconds = cfg.get("intervalSeconds").and_then(|v| v.as_u64()).unwrap_or(0);
                if !enabled || seconds == 0 {
                    interval_armed.remove(id);
                    continue;
                }
                let now = chrono::Utc::now();
                start_waiting(&state, &in_flight, &mut idle, id, cfg, &pipes, now);
                let slot = duckle_duckdb_engine::occurrences::interval_slot(now, seconds);
                // First sighting arms and fires at the next instant on the grid, so a
                // restart neither fires early nor pushes the schedule back. Re-armed whether
                // or not the pipeline is there, so a missing one is not due on every tick.
                let due = interval_armed.insert(id.clone(), slot).is_some_and(|armed| armed < slot);
                if due && take_occurrence(&state, id, cfg, slot) {
                    start_due(&state, &in_flight, &mut idle, id, cfg, &pipes, slot, now, false);
                }
            }
        }
    });
}

// ---------------------------------------------------------------------------------
// HTTP transport for the console.
// ---------------------------------------------------------------------------------

use axum::response::IntoResponse as _;

impl axum::response::IntoResponse for Reply {
    fn into_response(self) -> axum::response::Response {
        let code = axum::http::StatusCode::from_u16(self.code())
            .unwrap_or(axum::http::StatusCode::INTERNAL_SERVER_ERROR);
        let mut builder = axum::response::Response::builder()
            .status(code)
            .header(axum::http::header::CONTENT_TYPE, self.content_type.clone());
        for line in &self.headers {
            if let Some((name, value)) = line.split_once(": ") {
                builder = builder.header(name, value);
            }
        }
        builder
            .body(axum::body::Body::from(self.body))
            .unwrap_or_else(|_| axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response())
    }
}

/// A caller who has already been authorised for the route they asked for.
///
/// This is the whole reason for the framework. A handler that takes a `Caller` cannot run
/// for a request that was refused, because the refusal happens before the handler is
/// entered. The permission table still decides what each route needs; what changes is that
/// there is no longer a call site at which to forget to consult it.
pub struct Caller(pub console_auth::Identity);

// axum 0.8 dropped its async_trait re-export: the trait now uses a native
// async fn, so the attribute is not only unnecessary but absent.
impl axum::extract::FromRequestParts<Arc<State>> for Caller {
    type Rejection = axum::response::Response;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &Arc<State>,
    ) -> Result<Self, Self::Rejection> {
        let req = request_from_parts(parts, Vec::new());
        match authorize(&req, state) {
            Access::Caller(who) => Ok(Caller(who)),
            Access::Refused(reply) => Err(reply.into_response()),
            // A public route is served by its own handler, which takes no Caller. Reaching
            // here would mean one was wired to an authorised handler by mistake.
            Access::Public => Err(
                respond_err("500 Internal Server Error", "public route reached an authorised handler")
                    .into_response(),
            ),
        }
    }
}

/// Rebuild the request shape the router already understands from axum's parts.
///
/// One conversion, so the handlers and every test keep speaking the same language.
fn request_from_parts(parts: &axum::http::request::Parts, body: Vec<u8>) -> Request {
    let uri = &parts.uri;
    let mut query = HashMap::new();
    if let Some(q) = uri.query() {
        for pair in q.split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            query.insert(url_decode(k), url_decode(v));
        }
    }
    let header = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
    };
    Request {
        method: parts.method.as_str().to_string(),
        path: uri.path().to_string(),
        query,
        origin: header("origin"),
        host: header("host"),
        authorization: header("authorization"),
        cookie: header("cookie"),
        forwarded_proto: header("x-forwarded-proto"),
        body,
    }
}

/// Everything that needs a credential. The `Caller` argument is the enforcement.
async fn console_authed(
    caller: Caller,
    axum::extract::State(state): axum::extract::State<Arc<State>>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, MAX_BODY).await {
        Ok(b) => b,
        Err(_) => {
            return respond_err("413 Payload Too Large", "request body exceeds maximum size")
                .into_response();
        }
    };
    let req = request_from_parts(&parts, bytes.to_vec());
    // A handler can run a pipeline, which blocks for as long as the pipeline takes, so it
    // does not belong on a thread the runtime needs for accepting connections.
    match tokio::task::spawn_blocking(move || dispatch_console(&req, &state, caller.0)).await {
        Ok(reply) => reply.into_response(),
        Err(e) => {
            eprintln!("console handler panicked: {e}");
            respond_err("500 Internal Server Error", "request failed").into_response()
        }
    }
}

/// The routes reachable without a credential, which take no `Caller` and so cannot
/// accidentally be treated as authorised.
async fn console_public(
    axum::extract::State(state): axum::extract::State<Arc<State>>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, MAX_BODY).await {
        Ok(b) => b,
        Err(_) => {
            return respond_err("413 Payload Too Large", "request body exceeds maximum size")
                .into_response();
        }
    };
    let req = request_from_parts(&parts, bytes.to_vec());
    match authorize(&req, &state) {
        Access::Refused(reply) => reply.into_response(),
        _ => match tokio::task::spawn_blocking(move || public_route(&req, &state)).await {
            Ok(reply) => reply.into_response(),
            Err(_) => {
                respond_err("500 Internal Server Error", "request failed").into_response()
            }
        },
    }
}

fn console_router(state: Arc<State>) -> axum::Router {
    // Built FROM `PUBLIC_ROUTES` rather than beside it. Listing them twice is
    // how `/readyz` came to be public to the authoriser and unknown to the
    // router: the fallback then ran the authorised handler, whose extractor
    // sees a public route and can only answer 500. Every hand-rolled test
    // passed, because those go through `route_console` and never touch this.
    //
    // Setup is reachable without a credential because there is not yet a
    // credential to have. `claim` refuses once the console has an owner, so it
    // cannot be replayed.
    let mut router = axum::Router::new();
    for (method, path) in PUBLIC_ROUTES {
        let handler = match method {
            "POST" => axum::routing::post(console_public),
            _ => axum::routing::get(console_public),
        };
        // `.fallback` on the METHOD router, not just on the Router. A path
        // registered for one method answers 405 to every other method itself,
        // and the Router-level fallback never runs - which took `DELETE
        // /api/session` out of service and made the console's Sign out button
        // a no-op, because `/api/session` is public for POST and authorised
        // for DELETE.
        router = router.route(path, handler.fallback(console_authed));
    }
    router
        // Everything else goes through the extractor, so a route added later is
        // authorised by existing, rather than by someone remembering to ask.
        .fallback(console_authed)
        .with_state(state)
}

#[cfg(test)]
mod tests {
    use super::{
        connection_secret_cmd, console_auth, cookie_attributes, cron_decision, deploy_into,
        deploy_target, is_public_route, load_schedules, plan_step_outcome, route_console,
        scheduler_notice, Request,
        migrate_legacy_schedules, normalize_cron, read_pipeline_file, read_request,
        save_schedule_at, web_gate, confine_to_workspace, RunGate, State, WebState, HEALTH_PATH, MAX_BODY,
        OIDC_CALLBACK_PATH, OIDC_LOGIN_PATH,
        Gates,
        route_web,
    };
    use std::sync::Mutex;
    use duckle_duckdb_engine::schedules::{self, ScheduleKind};

    fn pipeline() -> serde_json::Value {
        serde_json::json!({ "name": "Orders", "nodes": [], "edges": [] })
    }

    /// A value interpolated into an inline event handler goes through `jsq`, never `esc`.
    ///
    /// `esc` HTML-encodes a quote as `&#39;`, and the HTML parser decodes that entity
    /// back to `'` BEFORE the handler source is compiled. So `toggleJob('${esc(id)}')`
    /// with a pipeline file named `x');fetch('/api/admin/users',...);('` becomes a
    /// handler that closes the string and runs the rest as script, in the session of
    /// whoever clicks the row. A pipeline id is a file stem an Operator can choose
    /// through the web editor's file API, and the viewer can be an Admin.
    ///
    /// `jsq` encodes for JS first and HTML second, which is the order the browser
    /// undoes them in reverse.
    #[test]
    fn inline_handlers_encode_interpolated_values_for_javascript() {
        let html = super::PANEL_HTML;
        let mut handlers = Vec::new();
        let mut rest = html;
        // Every ` on<event>="..."` attribute, as the HTML parser would delimit it.
        while let Some(at) = rest.find(" on") {
            rest = &rest[at + 3..];
            let name_len = rest.bytes().take_while(u8::is_ascii_lowercase).count();
            if name_len == 0 || !rest[name_len..].starts_with("=\"") {
                continue;
            }
            let body = &rest[name_len + 2..];
            let Some(end) = body.find('"') else { break };
            if body[..end].contains("${") {
                handlers.push(body[..end].to_string());
            }
        }
        // 13 handler attributes interpolate a value today. A lower count means the
        // scan stopped seeing them, and "none are wrong" would then be vacuous.
        assert!(handlers.len() >= 13, "found only {} interpolating handlers", handlers.len());
        let wrong: Vec<&String> = handlers
            .iter()
            .filter(|h| h.split("${").skip(1).any(|v| !v.starts_with("jsq(")))
            .collect();
        assert!(
            wrong.is_empty(),
            "these handlers interpolate a value that is not JS-encoded, so an HTML entity \
             decodes back into a quote before the script runs: {wrong:#?}"
        );
    }

    /// The point of the whole feature: a pipeline authored somewhere else arrives and is
    /// there afterwards.
    #[test]
    fn a_deployed_pipeline_lands_in_the_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();

        let out = deploy_into(ws, &serde_json::json!({
            "name": "orders-load",
            "pipeline": pipeline(),
        }))
        .expect("deploys");

        assert_eq!(out["replaced"], false, "nothing was there before");
        let landed: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(ws.join("orders-load.json")).expect("written"),
        )
        .unwrap();
        assert_eq!(landed["name"], "Orders");
    }

    /// Sourav's call: a schedule travels with the pipeline but arrives switched off, so a
    /// cadence someone set while testing on a laptop cannot start firing in production the
    /// moment it lands. Turning it on is a separate, deliberate act.
    #[test]
    fn a_deployed_schedule_arrives_disabled_even_when_it_was_enabled() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();

        deploy_into(ws, &serde_json::json!({
            "name": "orders-load",
            "pipeline": pipeline(),
            "schedule": { "enabled": true, "intervalMinutes": 30 },
        }))
        .expect("deploys");

        let saved = schedules::load(ws).expect("store readable");
        assert_eq!(saved.len(), 1, "the schedule should travel");
        assert!(!saved[0].enabled, "it must arrive switched off");
    }

    /// A deployment may name a folder, and the pipeline lands in it. Its schedule was filed
    /// under the whole name while the scheduler and the console know a pipeline by its file
    /// stem, so a schedule deployed as `nightly/orders` never fired and was never shown.
    #[test]
    fn a_schedule_deployed_into_a_folder_is_one_the_scheduler_can_find() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();

        deploy_into(ws, &serde_json::json!({
            "name": "nightly/orders",
            "pipeline": pipeline(),
            "schedule": { "intervalSeconds": 60 },
        }))
        .expect("deploys");

        let known: Vec<String> = super::discover_pipelines(ws).into_iter().map(|(_, id, _)| id).collect();
        let saved = schedules::load(ws).expect("store readable");
        assert_eq!(saved.len(), 1, "the schedule should travel");
        assert!(
            known.contains(&saved[0].pipeline_id),
            "the schedule is for {:?}, and the scheduler knows only {known:?}",
            saved[0].pipeline_id
        );
    }

    /// Deploying again is an update, and saying so is the difference between a deploy and
    /// an accident.
    #[test]
    fn deploying_over_an_existing_pipeline_says_it_replaced_one() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        let body = serde_json::json!({ "name": "orders-load", "pipeline": pipeline() });

        deploy_into(ws, &body).expect("first");
        let second = deploy_into(ws, &body).expect("second");
        assert_eq!(second["replaced"], true);
    }

    /// This route takes a name off the network and writes a file at it, which is the shape
    /// of every directory traversal bug ever filed.
    #[test]
    fn a_deployment_cannot_be_written_outside_the_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        for name in [
            "../escaped",
            "../../etc/cron",
            "nested/../../out",
            "/abs/path",
            r"\abs\path",
            r"C:\Windows\evil",
            "",
            "   ",
        ] {
            assert!(
                deploy_target(ws, name).is_err(),
                "{name:?} was accepted as a deployment target"
            );
        }
        // A plain name and a nested one are both fine.
        assert!(deploy_target(ws, "orders").is_ok());
        assert!(deploy_target(ws, "team/orders.json").is_ok());
    }

    /// A deploy writes into the workspace, which also holds account hashes and connection
    /// payloads. Only something that is actually a pipeline may be written.
    #[test]
    fn a_body_that_is_not_a_pipeline_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        let err = deploy_into(ws, &serde_json::json!({
            "name": "console-users",
            "pipeline": { "label": "not a pipeline" },
        }))
        .expect_err("must refuse");
        assert!(err.contains("not a pipeline"), "unhelpful refusal: {err}");
        assert!(!ws.join("console-users.json").exists(), "it was written anyway");
    }

    /// The scheduler reads a projection of the schedule store, not the store, so anything
    /// it needs has to be in the projection. Leaving the plan out meant a schedule that
    /// named a plan fired the pipeline it happened to be keyed by, and failed looking for a
    /// file nobody had written.
    /// #329. The tick now hands each firing to its own thread and keeps an
    /// `in_flight` set so it does not hand the same schedule out twice. Clearing
    /// that entry on the line after the run looks equivalent to clearing it in a
    /// guard, and is not: a panic in the engine unwinds past the plain line, and
    /// the schedule is then marked "still running" for the life of the process.
    ///
    /// This drives the real guard through a real unwind. It does not run a
    /// pipeline - what it pins is the contract the dispatch thread relies on,
    /// which is the half that a panic breaks.
    #[test]
    fn a_panicking_run_does_not_leave_its_schedule_wedged_forever() {
        let in_flight: std::sync::Arc<std::sync::Mutex<std::collections::HashSet<String>>> =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        in_flight
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert("nightly".to_string());

        let held = std::sync::Arc::clone(&in_flight);
        let panicked = std::thread::spawn(move || {
            let _clear = super::InFlight::hold(held, "nightly".to_string());
            // Stands in for anything the engine can do on the way down; this
            // file already catches these on the HTTP path for the same reason.
            panic!("a source misbehaved mid-run");
        })
        .join();
        assert!(panicked.is_err(), "the run under test has to actually panic");

        assert!(
            !in_flight
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains("nightly"),
            "the schedule is still marked in flight after a panic, so the tick \
             would refuse to start it again for the life of the process - and the \
             on-disk run lock it stands in for was released by the same unwind"
        );
    }

    /// #329, the same hazard one branch over. The freshness sweep and the
    /// delivery pump are handed to their own threads under an "already running"
    /// flag, and that flag was stored back to `false` on the line after the
    /// work. An unwind skips it, and then the flag is never free again: no
    /// freshness evaluation and no deliveries for the life of the process.
    ///
    /// Freshness is what notices a schedule that quietly stopped producing, so
    /// losing it costs exactly the alerts it exists to raise.
    /// A manual run reports by writing `finished` into the shared run map after
    /// `execute_one_with` returns. An unwind skips that write, and nothing else
    /// performs it - `forget_oldest_finished_runs` only reaps entries that
    /// finished - so the run stays `finished: None` for the life of the process
    /// and the editor polls an outcome that never arrives.
    #[test]
    fn a_panicking_manual_run_still_produces_an_outcome_to_record() {
        let ok: Result<u8, String> = super::outcome_or_panic_error("the run", || Ok(7));
        assert_eq!(ok, Ok(7), "a run that succeeds is passed through untouched");

        let failed: Result<u8, String> =
            super::outcome_or_panic_error("the run", || Err("could not start".into()));
        assert_eq!(
            failed,
            Err("could not start".into()),
            "an ordinary failure keeps its own message"
        );

        let panicked: Result<u8, String> = super::outcome_or_panic_error("the run", || {
            panic!("a source misbehaved mid-run");
        });
        assert!(
            panicked.is_err(),
            "a panic has to become an outcome, or the run is never marked finished \
             and the entry is never reaped"
        );
    }

    #[test]
    fn a_panicking_sweep_does_not_wedge_its_busy_flag_forever() {
        let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

        let claimed = super::Busy::claim(&flag).expect("a free flag can be claimed");
        assert!(
            super::Busy::claim(&flag).is_none(),
            "a claimed flag must refuse a second holder, or two sweeps overlap"
        );

        let panicked = std::thread::spawn(move || {
            let _busy = claimed;
            panic!("the sweep hit something on the way down");
        })
        .join();
        assert!(panicked.is_err(), "the sweep under test has to actually panic");

        assert!(
            super::Busy::claim(&flag).is_some(),
            "the flag is still held after a panic, so this sweep never runs again"
        );
    }

    /// #317: the parameter values a pipeline's schedule binds reach its run, and
    /// they get there through the projection the tick loop reads, where a field
    /// has gone missing three times before. Saved the console's way, so its save
    /// route keeps them too.
    #[test]
    fn a_schedules_parameter_values_reach_the_run() {
        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::create_dir_all(ws.join("out")).unwrap();
        std::fs::write(ws.join("in.csv"), "id\n1\n").unwrap();
        std::fs::write(ws.join("pipelines").join("regional.json"), r#"{"parameters":{"region":{"type":"string","enum":["eu","us"],"default":"eu"}},
 "nodes":[{"id":"s","position":{"x":0,"y":0},"data":{"label":"s","componentId":"src.csv","properties":{"path":"${workspace}/in.csv","hasHeader":true}}},
          {"id":"k","position":{"x":0,"y":0},"data":{"label":"k","componentId":"snk.csv","properties":{"path":"${workspace}/out/${region}.csv"}}}],
 "edges":[{"id":"e","source":"s","target":"k"}]}"#).unwrap();
        save_schedule_at(
            &ws,
            &serde_json::json!({ "id": "regional", "enabled": true, "intervalSeconds": 3600, "params": { "region": "us" } }),
        )
        .expect("saves");
        // A later save from a form that knows nothing of parameters keeps them.
        save_schedule_at(&ws, &serde_json::json!({ "id": "regional", "enabled": true, "intervalSeconds": 7200 }))
            .expect("saves");

        let state = local_state_using(&ws, std::path::PathBuf::from(bin));
        let seen = load_schedules(&state).expect("projection reads");
        let cfg = seen.get("regional").expect("the schedule is there").clone();
        assert_eq!(cfg["params"]["region"], "us", "the tick loop is never told the values: {cfg}");

        let pipes: std::collections::HashMap<String, std::path::PathBuf> =
            [("regional".to_string(), ws.join("pipelines").join("regional.json"))].into_iter().collect();
        super::fire_schedule(&state, "regional", &cfg, &pipes, super::RunGuard::Take);
        assert!(ws.join("out").join("us.csv").exists(), "the bound value did not reach the run");
        assert!(!ws.join("out").join("eu.csv").exists(), "the run fell back to the default");
    }

    /// GHSA-fpvx-vmxc-wxxr: a value the run took from secrets.env is a secret because of
    /// where it came from. Quoted by a failing run in a property that is not
    /// secret-looking, it reached the run history and the run log, both of which
    /// a viewer reads, while the same value from a secret context variable was
    /// redacted.
    #[test]
    fn a_value_from_secrets_env_is_redacted_from_what_a_viewer_reads() {
        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        // In the file only, never in this process's environment.
        std::fs::write(ws.join("secrets.env"), "DUCKLE_FPVX_FILE_TOKEN=fpvx-file-value\n").unwrap();
        std::fs::write(ws.join("pipelines").join("leaky.json"), r#"{"nodes":[
          {"id":"s","position":{"x":0,"y":0},"data":{"label":"s","componentId":"src.csv","properties":{"path":"${workspace}/missing-${ENV:DUCKLE_FPVX_FILE_TOKEN}.csv","hasHeader":true}}},
          {"id":"k","position":{"x":0,"y":0},"data":{"label":"k","componentId":"snk.csv","properties":{"path":"${workspace}/out.csv"}}}],
         "edges":[{"id":"e","source":"s","target":"k"}]}"#).unwrap();
        let store = crate::auth_store::AuthStore::open(&ws).unwrap();
        let operator = store.create_api_key("operator", console_auth::Role::Operator, None).unwrap();
        let viewer = store.create_api_key("viewer", console_auth::Role::Viewer, None).unwrap();
        let state = std::sync::Arc::new(State {
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            host: "0.0.0.0".into(),
            ..std::sync::Arc::try_unwrap(local_state_using(&ws, std::path::PathBuf::from(bin))).ok().unwrap()
        });

        let mut run = request("POST", "/api/run", Some(&format!("Bearer {operator}")));
        run.body = serde_json::to_vec(&serde_json::json!({ "file": "pipelines/leaky.json" })).unwrap();
        let ran = route_console(&run, &state);
        let ran = String::from_utf8(ran.body).unwrap();
        assert!(ran.contains(r#""status":"error""#), "the run was meant to fail: {ran}");
        let read = |path: &str, query: &[(&str, &str)]| {
            let mut req = request("GET", path, Some(&format!("Bearer {viewer}")));
            req.query = query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
            let reply = route_console(&req, &state);
            assert_eq!(reply.code(), 200, "{path}");
            String::from_utf8(reply.body).unwrap()
        };
        let runs = read("/api/runs", &[]);
        for (what, body) in [("the run's reply", &ran), ("/api/runs", &runs), ("/api/log", &read("/api/log", &[("id", "leaky")]))] {
            assert!(!body.contains("fpvx-file-value"), "{what} quoted the secret: {body}");
        }
        assert!(runs.contains("${ENV:DUCKLE_FPVX_FILE_TOKEN}"), "the error no longer says what it could not read: {runs}");
    }

    /// GHSA-794c-v37x-xxxx: a value bound to a parameter its pipeline declares secret
    /// came back as stored from the schedule, pipeline and plan reads, to any
    /// signed-in role, while a run's record showed it as ***. The reads show
    /// *** now too, the scheduler still gets the value, and a save that sends
    /// back what it read keeps the value rather than storing three stars.
    #[test]
    fn a_secret_parameter_reads_as_masked_and_survives_a_save_back() {
        use duckle_duckdb_engine::plans;
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(
            ws.join("pipelines").join("feed.json"),
            r#"{"parameters":{"api_token":{"type":"secret"},"region":{"type":"string"}},"nodes":[],"edges":[]}"#,
        )
        .unwrap();
        let bound = serde_json::json!({ "api_token": "tok-bound-123", "region": "eu" });
        save_schedule_at(&ws, &serde_json::json!({ "id": "feed", "intervalMinutes": 60, "params": bound })).expect("saves");
        let plan: plans::Plan = serde_json::from_value(serde_json::json!({
            "id": "nightly",
            "steps": [{ "pipelines": ["pipelines/feed.json"], "params": { "pipelines/feed.json": bound } }]
        }))
        .unwrap();
        plans::update(&ws, |list| list.push(plan)).unwrap();

        let viewer = crate::auth_store::AuthStore::open(&ws)
            .unwrap()
            .create_api_key("viewer", console_auth::Role::Viewer, None)
            .unwrap();
        let state = std::sync::Arc::new(State {
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            host: "0.0.0.0".into(),
            ..std::sync::Arc::try_unwrap(local_state(&ws)).ok().unwrap()
        });
        let read = |path: &str| {
            let reply = route_console(&request("GET", path, Some(&format!("Bearer {viewer}"))), &state);
            assert_eq!(reply.code(), 200, "{path}");
            String::from_utf8(reply.body).unwrap()
        };
        for path in ["/api/schedules", "/api/pipelines", "/api/plans"] {
            let body = read(path);
            assert!(!body.contains("tok-bound-123"), "{path} gave a viewer the secret: {body}");
            assert!(body.contains(r#""api_token":"***""#) && body.contains(r#""region":"eu""#), "{path}: {body}");
        }
        let projection = load_schedules(&state).unwrap();
        assert_eq!(projection["feed"]["params"]["api_token"], "tok-bound-123", "the scheduler lost the value");

        save_schedule_at(&ws, &serde_json::json!({ "id": "feed", "intervalMinutes": 60, "params": { "api_token": "***", "region": "us" } }))
            .expect("a save of what was read");
        let projection = load_schedules(&state).unwrap();
        assert_eq!(projection["feed"]["params"], serde_json::json!({ "api_token": "tok-bound-123", "region": "us" }));
        let err = save_schedule_at(&ws, &serde_json::json!({ "id": "other", "intervalMinutes": 60, "params": { "api_token": "***" } }))
            .expect_err("*** with no value behind it");
        assert!(err.contains("api_token"), "{err}");

        let body: serde_json::Value = serde_json::from_str(&read("/api/plans")).unwrap();
        let mut as_read: plans::Plan = serde_json::from_value(body["plans"][0].clone()).unwrap();
        plans::prepare_for_save(&ws, &mut as_read).expect("a plan saved as it was read");
        assert_eq!(as_read.steps[0].params.as_ref().unwrap()["pipelines/feed.json"]["api_token"], "tok-bound-123");
    }

    /// #317: a scheduled plan gives each pipeline the values its step binds.
    #[test]
    fn a_plan_steps_values_reach_its_scheduled_runs() {
        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::create_dir_all(ws.join("out")).unwrap();
        std::fs::write(ws.join("in.csv"), "id\n1\n").unwrap();
        std::fs::write(ws.join("pipelines").join("regional.json"), r#"{"parameters":{"region":{"type":"string","enum":["eu","us"],"default":"eu"}},
 "nodes":[{"id":"s","position":{"x":0,"y":0},"data":{"label":"s","componentId":"src.csv","properties":{"path":"${workspace}/in.csv","hasHeader":true}}},
          {"id":"k","position":{"x":0,"y":0},"data":{"label":"k","componentId":"snk.csv","properties":{"path":"${workspace}/out/${region}.csv"}}}],
 "edges":[{"id":"e","source":"s","target":"k"}]}"#).unwrap();
        duckle_duckdb_engine::plans::update(&ws, |list| {
            list.push(duckle_duckdb_engine::plans::Plan {
                id: "nightly".into(),
                name: String::new(),
                stop_on_failure: true,
                steps: vec![duckle_duckdb_engine::plans::Step {
                    name: "Load".into(),
                    pipelines: vec!["pipelines/regional.json".into()],
                    continue_on_failure: None,
                    params: Some(
                        [(
                            "pipelines/regional.json".to_string(),
                            [("region".to_string(), "us".to_string())].into_iter().collect(),
                        )]
                        .into_iter()
                        .collect(),
                    ),
                }],
            })
        })
        .unwrap();

        let state = local_state_using(&ws, std::path::PathBuf::from(bin));
        super::fire_plan(&state, "nightly");
        assert!(ws.join("out").join("us.csv").exists(), "the step's value did not reach the run");
        assert!(!ws.join("out").join("eu.csv").exists(), "the run fell back to the default");
    }

    /// A deploy lands a pipeline at the workspace root, and the console's plan form offers
    /// it by that file. Every step was sent to `pipelines/<id>.json`, so a plan could never
    /// run a deployed pipeline: "not found: pipelines/report.json".
    #[test]
    fn a_plan_runs_a_pipeline_deployed_to_the_workspace_root() {
        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::create_dir_all(ws.join("out")).unwrap();
        std::fs::write(ws.join("in.csv"), "id\n1\n").unwrap();
        deploy_into(&ws, &serde_json::json!({ "name": "report", "pipeline": serde_json::json!({
            "nodes": [{"id":"s","position":{"x":0,"y":0},"data":{"label":"s","componentId":"src.csv","properties":{"path":"${workspace}/in.csv","hasHeader":true}}},
                      {"id":"k","position":{"x":0,"y":0},"data":{"label":"k","componentId":"snk.csv","properties":{"path":"${workspace}/out/report.csv"}}}],
            "edges": [{"id":"e","source":"s","target":"k"}]}) }))
        .expect("deploys");
        // spelled as the console's plan form spells it: the file /api/pipelines lists
        let offered: Vec<String> = super::discover_pipelines(&ws).into_iter().map(|(p, _, _)| super::rel(&ws, &p)).collect();
        assert_eq!(offered, ["report.json"], "the pipeline the form offers");
        duckle_duckdb_engine::plans::update(&ws, |list| {
            list.push(duckle_duckdb_engine::plans::Plan {
                id: "nightly".into(),
                name: String::new(),
                stop_on_failure: true,
                steps: vec![duckle_duckdb_engine::plans::Step {
                    name: "Report".into(),
                    pipelines: offered.clone(),
                    continue_on_failure: None,
                    params: None,
                }],
            })
        })
        .unwrap();

        let state = local_state_using(&ws, std::path::PathBuf::from(bin));
        super::fire_plan(&state, "nightly");
        assert!(ws.join("out").join("report.csv").exists(), "the scheduled plan did not run the deployed pipeline");

        // and the same plan from the console's Run now, which resolves its steps separately
        std::fs::remove_file(ws.join("out").join("report.csv")).unwrap();
        let mut req = request("POST", "/api/plans/run", None);
        req.body = serde_json::to_vec(&serde_json::json!({ "id": "nightly" })).unwrap();
        let reply = route_console(&req, &state);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["status"], "ok", "{body}");
        assert!(ws.join("out").join("report.csv").exists(), "Run now did not run the deployed pipeline");
    }

    #[test]
    fn a_schedule_that_names_a_plan_tells_the_scheduler_so() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        save_schedule_at(
            &ws,
            &serde_json::json!({
                "id": "nightly",
                "planId": "nightly",
                "enabled": true,
                "intervalSeconds": 60
            }),
        )
        .expect("saves");

        let state = guarded_state(&ws);
        let seen = load_schedules(&state).expect("projection reads");
        let entry = seen.get("nightly").expect("the schedule is there");
        assert_eq!(
            entry.get("planId").and_then(|v| v.as_str()),
            Some("nightly"),
            "the scheduler cannot fire a plan it is never told about"
        );
    }

    /// A pipeline that fails must fail its step, and stop the steps after it.
    ///
    /// `execute_one` answers `Ok` for a run that happened and `Err` only for one that could
    /// not be started, so a failed pipeline comes back as `Ok(status: "error")`. Reading
    /// only the `Result` therefore reported a plan whose every pipeline failed as a plan
    /// that worked, and - much worse - let every later step run against data the failed step
    /// was supposed to produce, which is the one thing a plan exists to prevent.
    ///
    /// Seen for real: three pipelines failed with "DuckDB engine isn't installed yet" and
    /// the plan said `ok (3 of 3 pipelines ran)`.
    #[test]
    fn a_pipeline_that_fails_fails_its_plan_and_stops_the_next_step() {
        let plan = duckle_duckdb_engine::plans::Plan {
            id: "nightly".into(),
            name: String::new(),
            stop_on_failure: true,
            steps: vec![
                duckle_duckdb_engine::plans::Step {
                    name: "Extract".into(),
                    pipelines: vec!["orders.json".into()],
                    continue_on_failure: None,
                    params: None,
                },
                duckle_duckdb_engine::plans::Step {
                    name: "Publish".into(),
                    pipelines: vec!["export.json".into()],
                    continue_on_failure: None,
                    params: None,
                },
            ],
        };

        // Exactly what execute_one hands back for a run that started and failed.
        let failed_but_ok = Ok(serde_json::json!({
            "id": "orders",
            "status": "error",
            "error": "DuckDB engine isn't installed yet. Open Setup to install it.",
        }));

        let mut attempted = Vec::new();
        let outcome = duckle_duckdb_engine::plans::execute(&plan, |pipeline, _| {
            attempted.push(pipeline.to_string());
            plan_step_outcome(failed_but_ok.clone())
        });

        assert_eq!(outcome.status, "failed", "a plan of failed pipelines is not an ok plan");
        assert_eq!(
            attempted,
            ["orders.json"],
            "the second step ran against data the first step never produced"
        );
        let first = &outcome.steps[0].pipelines[0];
        assert_eq!(first.status, "failed");
        assert!(
            first.error.as_deref().unwrap_or("").contains("DuckDB engine"),
            "the reason the pipeline failed was thrown away: {:?}",
            first.error
        );
    }

    /// Every schedule save that predates plans - the Schedules tab toggling one on, an older
    /// client, the desktop app - sends no `planId` at all. Reading that as "no plan" would
    /// leave the schedule pointed at the label in its pipeline_id, which is not a file, so
    /// switching a nightly plan off and on again would be enough to stop it running.
    ///
    /// Saying `"planId": ""` is different: that is somebody asking for a pipeline instead.
    #[test]
    fn a_save_that_says_nothing_about_a_plan_does_not_remove_one() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let save = |body: serde_json::Value| save_schedule_at(&ws, &body).expect("saves");
        let plan_of = || {
            duckle_duckdb_engine::schedules::load(&ws).unwrap()[0].plan_id.clone()
        };

        save(serde_json::json!({ "id": "nightly", "planId": "nightly", "enabled": true, "intervalSeconds": 60 }));
        assert_eq!(plan_of().as_deref(), Some("nightly"));

        // The Schedules tab turning it off and on again, which sends no planId.
        save(serde_json::json!({ "id": "nightly", "enabled": false, "intervalSeconds": 60 }));
        assert_eq!(plan_of().as_deref(), Some("nightly"), "toggling it off dropped the plan");

        // Asked for explicitly, it goes.
        save(serde_json::json!({ "id": "nightly", "planId": "", "enabled": true, "intervalSeconds": 60 }));
        assert_eq!(plan_of(), None, "an explicit empty planId means 'a pipeline, not a plan'");
    }

    /// #318 and #296 on a schedule that already exists: a zone and an exclusion
    /// calendar are validated, then applied. The route checked both and applied
    /// them only when it CREATED the record, so changing the zone of an existing
    /// schedule answered ok and left it on the old clock.
    ///
    /// The same three answers as `planId`: the console's own save sends neither
    /// key and must not wipe what the API set; a present key replaces; an empty
    /// zone clears.
    #[test]
    fn a_zone_and_calendar_sent_for_an_existing_schedule_are_applied() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let save = |body: serde_json::Value| save_schedule_at(&ws, &body).expect("saves");
        let stored = || duckle_duckdb_engine::schedules::load(&ws).unwrap()[0].clone();

        save(serde_json::json!({ "id": "p", "enabled": true, "cron": "0 3 * * *",
            "timezone": "Europe/Brussels", "exclude": { "weekdays": ["sunday"] } }));
        assert_eq!(stored().timezone.as_deref(), Some("Europe/Brussels"));

        save(serde_json::json!({ "id": "p", "enabled": true, "cron": "0 3 * * *",
            "timezone": "America/New_York", "exclude": { "dates": ["2026-12-25"] } }));
        let s = stored();
        assert_eq!(s.timezone.as_deref(), Some("America/New_York"), "the new zone was dropped");
        assert_eq!(s.exclude.dates, vec!["2026-12-25".to_string()], "the new calendar was dropped");
        assert!(s.exclude.weekdays.is_empty(), "a sent calendar replaces the old one");

        // The console toggling it, which sends neither key.
        save(serde_json::json!({ "id": "p", "enabled": false, "cron": "0 3 * * *" }));
        let s = stored();
        assert_eq!(s.timezone.as_deref(), Some("America/New_York"), "a save without a zone wiped it");
        assert_eq!(s.exclude.dates, vec!["2026-12-25".to_string()], "a save without a calendar wiped it");

        // Asked for explicitly, the zone goes.
        save(serde_json::json!({ "id": "p", "enabled": true, "cron": "0 3 * * *", "timezone": "" }));
        assert_eq!(stored().timezone, None, "an explicit empty zone means the machine's own");
        assert_eq!(duckle_duckdb_engine::schedules::load(&ws).unwrap().len(), 1);
    }

    /// Removing the last administrator leaves a console nobody can administer. Removing
    /// anyone else has nothing to do with that, and an earlier version counted the
    /// surviving admins without checking who was being removed, so deleting an operator
    /// was refused for leaving too few of them.
    #[test]
    fn only_the_last_administrator_is_protected_from_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = guarded_state(&ws);
        state.console.create_account("alice", console_auth::Role::Operator).unwrap();
        state.console.create_account("boss", console_auth::Role::Admin).unwrap();

        let remove = |label: &str| {
            let mut req = request("DELETE", "/api/admin/users", Some("Bearer s3cret"));
            req.body = serde_json::to_vec(&serde_json::json!({ "label": label })).unwrap();
            req.origin = None;
            route_console(&req, &state).code()
        };

        assert_eq!(remove("alice"), 200, "an operator is not an administrator");
        assert_eq!(remove("boss"), 409, "the last administrator must be protected");

        state.console.create_account("boss2", console_auth::Role::Admin).unwrap();
        assert_eq!(remove("boss"), 200, "with a second admin, removing one is fine");
    }

    /// Behind a proxy that terminates TLS the browser is on https, and a session cookie
    /// that is not marked Secure can be sent in clear to anything that reaches the console
    /// directly. That is the deployment shape the guide recommends, so it is the one that
    /// has to be right.
    #[test]
    fn a_session_cookie_is_secure_when_the_browser_is_on_https() {
        assert!(cookie_attributes(Some("https")).contains("Secure"));
        assert!(cookie_attributes(Some("HTTPS")).contains("Secure"), "the header is not case sensitive");
        assert!(
            cookie_attributes(Some("https, http")).contains("Secure"),
            "a chain of proxies leaves a list, and the first hop is the browser's"
        );
    }

    /// The other direction matters more: the console serves plain HTTP, and a browser
    /// silently discards a Secure cookie on http, which would lock everyone out of the
    /// ordinary local case rather than fail visibly.
    #[test]
    fn a_session_cookie_is_not_secure_on_plain_http() {
        for proto in [None, Some("http"), Some("HTTP")] {
            assert!(
                !cookie_attributes(proto).contains("Secure"),
                "Secure on {proto:?} would stop the cookie being stored at all"
            );
        }
    }

    /// Whatever else changes, these two do not: script cannot read it, another site cannot
    /// ride it.
    /// Both servers set `DUCKLE_WORKSPACE` from this, and `${workspace}` expands
    /// to it. A `\\?\` prefix there reached a DuckDB sink's ATTACH as a relative
    /// path, so the same pipeline ran in the editor and failed under `serve`.
    #[test]
    fn the_workspace_a_server_runs_in_carries_no_extended_length_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        assert!(!ws.to_string_lossy().starts_with(r"\\?\"), "{}", ws.display());
        assert!(ws.is_absolute() && ws.exists(), "{}", ws.display());
        // A path that does not exist is handed back rather than refused, as before.
        let missing = tmp.path().join("not-here");
        assert_eq!(super::plain_workspace(&missing), missing);
    }

    /// The workspace a server keeps is plain; the file a run names is resolved
    /// through `canonicalize`, which prefixes it on Windows. A file inside is
    /// found, and a path that climbs out is still refused.
    #[test]
    fn a_file_in_a_plain_workspace_resolves_and_one_outside_does_not() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(ws.join("pipelines").join("p.json"), "{}").unwrap();
        std::fs::write(tmp.path().parent().unwrap().join("duckle-outside.json"), "{}").ok();

        super::resolve_in_workspace(&ws, "pipelines/p.json").expect("a file in the workspace");
        let e = super::resolve_in_workspace(&ws, "../duckle-outside.json");
        assert_eq!(e.err().as_deref(), Some("path escapes workspace"));
    }

    /// Every page the binary serves uses only CSS variables it defines, and
    /// the brand orange rather than the lemon the rebrand retired. A missing
    /// variable fails silently: `var(--accent)` on the People screen drew no
    /// border at all, because the console's palette still said `--lemon`.
    #[test]
    fn the_console_pages_use_only_variables_they_define_and_the_brand_orange() {
        let defined = regex::Regex::new(r"(--[a-z0-9-]+)\s*:").unwrap();
        // Only a use WITHOUT a fallback: `var(--mono, monospace)` still draws.
        let used = regex::Regex::new(r"var\(\s*(--[a-z0-9-]+)\s*\)").unwrap();
        for (name, html) in [
            ("panel.html", include_str!("panel.html")),
            ("signin.html", include_str!("signin.html")),
            ("setup.html", include_str!("setup.html")),
        ] {
            let have: std::collections::BTreeSet<&str> =
                defined.captures_iter(html).map(|c| c.get(1).unwrap().as_str()).collect();
            let missing: std::collections::BTreeSet<&str> = used
                .captures_iter(html)
                .map(|c| c.get(1).unwrap().as_str())
                .filter(|v| !have.contains(v))
                .collect();
            assert!(missing.is_empty(), "{name} uses undefined {missing:?}");
            assert!(!html.to_lowercase().contains("#ffd84d"), "{name} still carries the retired lemon");
        }
    }

    #[test]
    fn a_session_cookie_is_always_httponly_and_samesite() {
        for proto in [None, Some("http"), Some("https")] {
            let a = cookie_attributes(proto);
            assert!(a.contains("HttpOnly"), "{proto:?}");
            assert!(a.contains("SameSite=Strict"), "{proto:?}");
        }
    }

    fn request(method: &str, path: &str, auth: Option<&str>) -> Request {
        Request {
            method: method.into(),
            path: path.into(),
            query: std::collections::HashMap::new(),
            origin: None,
            host: Some("127.0.0.1".into()),
            authorization: auth.map(String::from),
            cookie: None,
            forwarded_proto: None,
            body: Vec::new(),
        }
    }


    /// A scheduler that has stopped ticking is named, not mistaken for a quiet
    /// night. Five missed ticks and never under a minute, so a slow disk or a
    /// busy machine is not reported as a dead scheduler.
    #[test]
    fn a_stalled_scheduler_is_named_and_a_slow_one_is_not() {
        let tick = std::time::Duration::from_secs(15);
        assert!(super::scheduler_stall(1_000_000, 1_060_000, tick).is_none(), "at the limit");
        let why = super::scheduler_stall(1_000_000, 1_090_000, tick).expect("90s without a 15s tick");
        assert!(why.contains("not ticked for 90s"), "{why}");
        assert!(
            super::scheduler_stall(0, 45_000, std::time::Duration::from_secs(1)).is_none(),
            "a one-second tick still gets a minute's grace"
        );
    }

    /// Readiness answers 503 naming the scheduler, so an orchestrator sees it;
    /// the editor, which schedules nothing, is never held to it.
    #[test]
    fn readiness_reports_a_stalled_scheduler_and_only_where_there_is_one() {
        let tmp = tempfile::tempdir().unwrap();
        let tick = std::time::Duration::from_secs(15);
        let stalled = std::sync::atomic::AtomicU64::new(super::unix_millis() - 10 * 60_000);
        let reply = super::probe_reply(super::READY_PATH, tmp.path(), Some((&stalled, tick))).unwrap();
        assert!(reply.status.starts_with("503"), "{}", reply.status);
        assert!(String::from_utf8_lossy(&reply.body).contains("scheduler"));
        let fresh = std::sync::atomic::AtomicU64::new(super::unix_millis());
        let reply = super::probe_reply(super::READY_PATH, tmp.path(), Some((&fresh, tick))).unwrap();
        assert!(reply.status.starts_with("200"), "{}", reply.status);
        let reply = super::probe_reply(super::READY_PATH, tmp.path(), None).unwrap();
        assert!(reply.status.starts_with("200"), "no scheduler, nothing to report: {}", reply.status);
    }

    /// The same heartbeat as a number, so an alert can fire on a growing gap
    /// before readiness trips.
    #[test]
    fn metrics_expose_seconds_since_the_scheduler_ticked() {
        let tmp = tempfile::tempdir().unwrap();
        let state = local_state(tmp.path());
        state
            .scheduler_heartbeat
            .store(super::unix_millis() - 42_000, std::sync::atomic::Ordering::Relaxed);
        let body = super::metrics_body(&state);
        let value: u64 = body
            .lines()
            .find_map(|l| l.strip_prefix("duckle_scheduler_seconds_since_tick "))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or_else(|| panic!("no scheduler gauge in:\n{body}"));
        assert!((42..=45).contains(&value), "{value}");
    }

    /// The wiring, which is the half that silently does nothing if it is in the
    /// wrong place: the real loop stamps the heartbeat as it ticks.
    #[test]
    fn the_scheduler_loop_stamps_its_heartbeat() {
        let tmp = tempfile::tempdir().unwrap();
        let state = local_state_ticking(tmp.path(), std::time::Duration::from_millis(20));
        let started = state.scheduler_heartbeat.load(std::sync::atomic::Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(5));
        super::spawn_scheduler(state.clone());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while state.scheduler_heartbeat.load(std::sync::atomic::Ordering::Relaxed) <= started {
            assert!(std::time::Instant::now() < deadline, "the loop never stamped its heartbeat");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// A console bound to loopback with nothing configured, which is what
    /// `duckle-runner serve` does by default.
    fn local_state(ws: &std::path::Path) -> std::sync::Arc<State> {
        local_state_ticking(ws, std::time::Duration::from_secs(15))
    }

    fn local_state_ticking(ws: &std::path::Path, tick: std::time::Duration) -> std::sync::Arc<State> {
        local_state_with(ws, tick, std::path::PathBuf::from("duckdb"), "127.0.0.1")
    }

    /// A local console that runs pipelines with a real DuckDB.
    fn local_state_using(ws: &std::path::Path, duckdb: std::path::PathBuf) -> std::sync::Arc<State> {
        local_state_with(ws, std::time::Duration::from_secs(15), duckdb, "127.0.0.1")
    }

    fn local_state_with(
        ws: &std::path::Path,
        tick: std::time::Duration,
        duckdb: std::path::PathBuf,
        host: &str,
    ) -> std::sync::Arc<State> {
        std::sync::Arc::new(State {
            workspace: ws.to_path_buf(),
            duckdb,
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(
                Default::default(),
            )),
            running: Mutex::new(std::collections::HashSet::new()),
            runs: Mutex::new(std::collections::HashMap::new()),
            console: console_auth::Console::configure(ws, host, None).unwrap(),
            host: host.into(),
            tick_interval: tick,
            oidc: None,
            oidc_endpoints: Mutex::new(None),
            oidc_logins: Mutex::new(Default::default()),
            unrecorded_deliveries: Mutex::new(Default::default()),
            scheduler_heartbeat: std::sync::atomic::AtomicU64::new(crate::serve::unix_millis()),
        })
    }

    /// A request that reached a loopback console under an attacker's hostname,
    /// which is what DNS rebinding produces: the socket is 127.0.0.1, the Host
    /// header is not.
    fn rebound(method: &str, path: &str) -> Request {
        Request {
            method: method.into(),
            path: path.into(),
            query: std::collections::HashMap::new(),
            origin: Some("http://rebind.attacker.example".into()),
            host: Some("rebind.attacker.example:8080".into()),
            authorization: None,
            cookie: None,
            forwarded_proto: None,
            body: Vec::new(),
        }
    }

    /// GHSA-c3jh-48x5-mhpw: the rebinding guard skipped GET.
    ///
    /// A loopback console with nothing configured is `Mode::Local`, where every
    /// caller is a local Admin - the reasoning being that reaching the socket
    /// means already being on the machine. A rebound DNS name breaks that: the
    /// browser treats the attacker's page as same-origin with 127.0.0.1, so its
    /// GETs arrive from a page the operator merely visited.
    ///
    /// The guard existed and was sound; it was applied only to non-GET, because
    /// the threat modelled was a state change rather than a read. Reads are the
    /// whole exposure here: the audit log names people, and pipelines carry SQL
    /// and connection references.
    #[test]
    fn a_rebound_get_cannot_read_a_local_console() {
        let tmp = tempfile::tempdir().unwrap();
        let state = local_state(tmp.path());

        for path in [
            "/api/audit",
            "/api/admin/users",
            "/api/pipelines",
            "/api/runs",
            "/api/log",
        ] {
            let reply = route_console(&rebound("GET", path), &state);
            assert_eq!(
                reply.code(),
                403,
                "{path} answered a request that arrived under an attacker's hostname",
            );
        }
    }

    /// The other half, so the fix is not "refuse everything": the console's own
    /// GETs still work. Same socket, honest Host.
    #[test]
    fn a_local_get_from_the_console_itself_still_works() {
        let tmp = tempfile::tempdir().unwrap();
        let state = local_state(tmp.path());
        let reply = route_console(&request("GET", "/api/runs", None), &state);
        assert_ne!(
            reply.code(),
            403,
            "a loopback GET with a loopback Host is the ordinary local case",
        );
    }

    /// GHSA-9mw9-6w26-9rhq: `--host [::1]` binds loopback, written the way a URL writes
    /// it. The console counted it as loopback and gave every caller local
    /// Admin; the rebinding guard did not, so it never checked the Host, and a
    /// page served under an attacker's name read the console. A same-origin
    /// GET from such a page carries no Origin, so the Host is all there is.
    #[test]
    fn a_bracketed_loopback_bind_still_refuses_a_rebound_get() {
        let tmp = tempfile::tempdir().unwrap();
        let state = local_state_with(
            tmp.path(),
            std::time::Duration::from_secs(15),
            std::path::PathBuf::from("duckdb"),
            "[::1]",
        );
        for path in ["/api/audit", "/api/admin/users", "/api/pipelines", "/api/runs"] {
            let mut rebound_get = rebound("GET", path);
            rebound_get.origin = None;
            assert_eq!(route_console(&rebound_get, &state).code(), 403, "{path} answered a rebound GET on [::1]");
        }
        let mut own = request("GET", "/api/runs", None);
        own.host = Some("[::1]:8080".into());
        assert_ne!(route_console(&own, &state).code(), 403, "the console's own GET on [::1]");
    }

    /// And the health check, which orchestrators call without a credential and
    /// which is not under /api at all, is unaffected either way.
    #[test]
    fn the_health_check_is_not_caught_by_the_guard() {
        let tmp = tempfile::tempdir().unwrap();
        let state = local_state(tmp.path());
        assert_eq!(route_console(&request("GET", HEALTH_PATH, None), &state).code(), 200);
    }

    fn guarded_state(ws: &std::path::Path) -> std::sync::Arc<State> {
        std::sync::Arc::new(State {
            workspace: ws.to_path_buf(),
            duckdb: std::path::PathBuf::from("duckdb"),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            running: Mutex::new(std::collections::HashSet::new()),
            runs: Mutex::new(std::collections::HashMap::new()),
            console: console_auth::Console::configure(ws, "0.0.0.0", Some("s3cret")).unwrap(),
            host: "0.0.0.0".into(),
            tick_interval: std::time::Duration::from_secs(15),
            oidc: None,
            oidc_endpoints: Mutex::new(None),
            oidc_logins: Mutex::new(Default::default()),
            unrecorded_deliveries: Mutex::new(Default::default()),
            scheduler_heartbeat: std::sync::atomic::AtomicU64::new(crate::serve::unix_millis()),
        })
    }

    /// A sign-in the session store would not take is not a sign-in.
    ///
    /// The session write was ignored, so a token that verified was answered 200
    /// with a cookie naming a session that did not exist, and the audit log said
    /// "allowed". The browser then failed on its very next request with nothing to
    /// explain why, and the log recorded a sign-in that never took effect. The
    /// store refuses here because another connection dropped its sessions table.
    #[test]
    fn a_session_that_could_not_be_saved_is_not_handed_out() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = guarded_state(&ws);
        rusqlite::Connection::open(ws.join(".duckle").join("console.db"))
            .unwrap()
            .execute_batch("DROP TABLE sessions")
            .unwrap();

        let mut req = request("POST", "/api/session", None);
        req.body = serde_json::to_vec(&serde_json::json!({ "token": "s3cret" })).unwrap();
        let reply = route_console(&req, &state);

        assert_ne!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        assert!(
            !reply.headers.iter().any(|h| h.contains(console_auth::SESSION_COOKIE)),
            "a cookie was set for a session that was never saved: {:?}",
            reply.headers
        );
        let log = crate::audit::read(&ws, &crate::audit::Filter { limit: 50, ..Default::default() }).unwrap();
        assert!(
            !log.entries.iter().any(|e| e.action == "session.sign_in" && e.outcome == "allowed"),
            "the audit log records a sign-in that never took effect"
        );
    }

    /// #300: an operator can alert on failed and queued runs without the UI.
    #[test]
    fn metrics_serves_run_history_and_what_this_process_is_doing() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().to_path_buf();
        std::fs::create_dir_all(ws.join("runs")).unwrap();
        std::fs::write(
            ws.join("runs").join("nightly.json"),
            // snake_case, which is what append_run_record writes: RunRecord
            // carries no rename attribute.
            r#"[{"at":"2026-09-01T00:00:00Z","status":"error","duration_ms":1200,"rows":0,
                 "node_count":2,"trigger":"scheduled"}]"#,
        )
        .unwrap();
        let state = guarded_state(&ws);
        let reply = route_console(&request("GET", "/metrics", Some("Bearer s3cret")), &state);
        assert_eq!(reply.code(), 200);
        assert!(
            reply.content_type.starts_with("text/plain; version=0.0.4"),
            "a scraper negotiates on this: {}",
            reply.content_type
        );
        let body = String::from_utf8_lossy(&reply.body).into_owned();
        // The failed run, from history.
        assert!(
            body.contains("duckle_run_last_status{pipeline=\"nightly\"} 0"),
            "no failed-run series: {body}"
        );
        // And saturation, which no textfile can carry.
        assert!(body.contains("duckle_run_permits_total 1"), "{body}");
        assert!(body.contains("duckle_run_permits_free 1"), "{body}");
        assert!(body.contains("duckle_runs_in_flight 0"), "{body}");
    }

    /// Through the REAL axum Router, not the hand-rolled path.
    ///
    /// The regression this pins lived only in the router: `/api/session` is
    /// public for POST and authorised for DELETE, and registering the path for
    /// POST alone made axum's own method router answer 405 to DELETE, so the
    /// Router fallback never ran and the console's Sign out did nothing. Every
    /// existing test went through `route_console` and stayed green.
    #[tokio::test]
    async fn the_router_serves_every_method_a_public_path_also_has() {
        use tower::ServiceExt;
        let tmp = tempfile::tempdir().unwrap();
        let router = super::console_router(guarded_state(tmp.path()));
        let response = router
            .oneshot(
                axum::http::Request::builder()
                    .method("DELETE")
                    .uri("/api/session")
                    .header("authorization", "Bearer s3cret")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_ne!(
            response.status(),
            axum::http::StatusCode::METHOD_NOT_ALLOWED,
            "the method router answered 405 and the fallback never ran"
        );
        assert_eq!(response.status(), axum::http::StatusCode::OK);
    }

    #[test]
    fn a_scraper_does_not_need_an_admin_token() {
        // Handing a monitoring agent a credential that can also add users and
        // deploy pipelines is a worse trade than not scraping.
        let (role, action) = crate::audit::requirement("GET", "/metrics");
        assert_eq!(action, "metrics.read", "left to the fallback, which demands admin");
        assert!(
            crate::console_auth::Role::Viewer.allows(role),
            "a viewer cannot scrape; requirement is {role:?}"
        );
    }

    /// #289: a pool of one admits one run at a time, and a bigger pool admits
    /// more - measured on the real gate, not asserted from the config.
    #[test]
    fn a_pool_bounds_what_runs_at_once() {
        use std::collections::BTreeMap;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let mut limits = BTreeMap::new();
        limits.insert("heavy".to_string(), 1usize);
        limits.insert("network".to_string(), 4usize);
        let gates = std::sync::Arc::new(super::Gates::new(
            duckle_duckdb_engine::pools::Pools::from_limits(limits),
        ));

        for (pool, cap) in [("heavy", 1usize), ("network", 4usize)] {
            // Two properties, measured separately, because only one of them can
            // be observed by counting and the other cannot be observed by
            // waiting.
            //
            // 1. NEVER MORE than the cap. This is the guarantee, and a counter
            //    sees it whenever it is violated - so more contenders than
            //    permits is the right shape, and never seeing an overrun is the
            //    correct outcome rather than a weak one.
            let peak = std::sync::Arc::new(AtomicUsize::new(0));
            let live = std::sync::Arc::new(AtomicUsize::new(0));
            let mut handles = Vec::new();
            for _ in 0..cap * 2 + 2 {
                let (gates, peak, live) = (gates.clone(), peak.clone(), live.clone());
                handles.push(std::thread::spawn(move || {
                    let (_permit, got, _waited) = gates.acquire(pool);
                    assert_eq!(got, pool);
                    let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    live.fetch_sub(1, Ordering::SeqCst);
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
            let seen = peak.load(Ordering::SeqCst);
            assert!(seen <= cap, "pool {pool} admitted {seen} at once, over its cap of {cap}");

            // 2. THE CAP IS REACHABLE - the gate bounds rather than serialises.
            //    Asserted with a barrier of exactly `cap` threads rather than by
            //    hoping the OS overlaps them: every one has to ARRIVE before any
            //    leaves, so the barrier releases only if the gate really held
            //    `cap` permits at the same moment. The previous version asserted
            //    peak == cap after a sleep, which is a scheduling coincidence -
            //    on a loaded runner the threads serialise, the peak comes out
            //    under the cap, and the test fails while the gate is behaving
            //    perfectly. That reddened CI.
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(cap));
            let together = std::sync::Arc::new(AtomicUsize::new(0));
            let mut handles = Vec::new();
            for _ in 0..cap {
                let (gates, barrier, together) =
                    (gates.clone(), barrier.clone(), together.clone());
                handles.push(std::thread::spawn(move || {
                    let (_permit, _got, _waited) = gates.acquire(pool);
                    barrier.wait();
                    together.fetch_add(1, Ordering::SeqCst);
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
            assert_eq!(
                together.load(Ordering::SeqCst),
                cap,
                "pool {pool} never held {cap} permits at the same time"
            );
        }
    }

    /// A pipeline naming a pool nobody defined is admitted to the default
    /// rather than to a new unbounded one.
    #[test]
    fn an_invented_pool_does_not_escape_admission_control() {
        use std::collections::BTreeMap;
        let mut limits = BTreeMap::new();
        limits.insert("heavy".to_string(), 1usize);
        let gates = super::Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(limits));
        let (_permit, got, _) = gates.acquire("i-made-this-up");
        assert_eq!(got, duckle_duckdb_engine::pools::DEFAULT);
    }

    /// Every entry point that starts a run goes through a pool.
    ///
    /// The issue's own warning: a pool applied to scheduled runs but not to the
    /// API would let an agent bypass exactly the protection it exists for. This
    /// reads the source rather than trusting a review, because the failure is
    /// an acquire site that was never edited.
    #[test]
    fn no_run_path_acquires_without_naming_a_pool() {
        let src = include_str!("serve.rs");
        for (n, line) in src.lines().enumerate() {
            let trimmed = line.trim_start();
            if trimmed.starts_with("//") {
                continue;
            }
            // `let ... = state.run_lock.acquire(...)`, so the test does not
            // match its own assertion text below.
            if trimmed.starts_with("let ") && line.contains("run_lock.acquire(") {
                assert!(
                    line.contains("resource_pool"),
                    "serve.rs:{}: a run is admitted without naming a pool: {}",
                    n + 1,
                    line.trim()
                );
            }
        }
    }

    /// Whatever a login hands the browser, the console must find it.
    ///
    /// Reads the header the SERVER builds rather than one the test writes -
    /// which is the difference that matters: the bug that shipped was a login
    /// path spelling the cookie name itself, and a test that spells it too
    /// agrees with the bug.
    #[test]
    fn the_cookie_a_login_sets_is_the_cookie_the_console_reads() {
        let tmp = tempfile::tempdir().unwrap();
        let console =
            console_auth::Console::configure(tmp.path(), "0.0.0.0", Some("s3cret")).unwrap();
        let sid = console.sign_in_external("user-123 (Ada)", console_auth::Role::Operator).unwrap();

        let header = super::session_cookie_header(&sid, None);
        let sent_back = header
            .strip_prefix("Set-Cookie: ")
            .and_then(|c| c.split(';').next())
            .expect("a cookie");
        let who = console
            .identify(None, Some(sent_back))
            .expect("the console must find the session its own login just set");
        assert_eq!(who.role, console_auth::Role::Operator);
        assert!(header.contains("HttpOnly") && header.contains("SameSite=Strict"), "{header}");
    }

    /// The session an OIDC login mints must be one the console can actually
    /// find.
    ///
    /// This is the bug that shipped: the callback set `Set-Cookie: duckle_sid=`
    /// while the console reads `duckle_console`, so a completed SSO login
    /// authenticated nobody - the row was written, the browser held a cookie
    /// under a name nothing looks at, and the user landed back on the sign-in
    /// form while the audit log said they had signed in. Every existing test
    /// stopped at the 302 or the 400 and never reached the success path.
    #[test]
    fn a_session_minted_for_an_external_identity_is_one_the_console_finds() {
        let tmp = tempfile::tempdir().unwrap();
        let console =
            console_auth::Console::configure(tmp.path(), "0.0.0.0", Some("s3cret")).unwrap();
        let sid = console.sign_in_external("user-123 (Ada)", console_auth::Role::Operator).unwrap();

        // Exactly the header the browser will send back, built from the same
        // constant the callback must use.
        let cookie = format!("{}={sid}", console_auth::SESSION_COOKIE);
        let who = console
            .identify(None, Some(&cookie))
            .expect("the console must find the session its own login minted");
        assert_eq!(who.role, console_auth::Role::Operator);
        assert_eq!(who.label, "user-123 (Ada)", "the audited actor must survive");

        // And the name that did not work finds nothing, which is what makes
        // this test about the name rather than about sessions in general.
        assert!(console.identify(None, Some(&format!("duckle_sid={sid}"))).is_none());
    }

    /// Test connection makes the server dial whatever host the form names, with
    /// the credentials typed into it, so it is an administrator's command like the
    /// other connection commands, and an operator is refused.
    #[test]
    fn only_an_administrator_can_test_a_connection() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let operator = {
            let store = crate::auth_store::AuthStore::open(&ws).unwrap();
            store.create_api_key("op", console_auth::Role::Operator, None).unwrap()
        };
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let ask = |auth: &str| {
            let mut req = request("POST", "/api/cmd/connection_test", Some(auth));
            // A kind with no test, so the answer needs no server to exist.
            req.body = serde_json::to_vec(&serde_json::json!({ "payload": { "kind": "kafka" } })).unwrap();
            route_web(&req, &state)
        };
        assert_eq!(ask(&format!("Bearer {operator}")).code(), 403, "an operator must not test a connection");
        let reply = ask("Bearer s3cret");
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["ok"], false, "{body}");
        assert!(body["message"].as_str().unwrap_or("").contains("kafka"), "{body}");
    }

    /// #413: Browse lists a source node's tables through the node's own
    /// connection, which is what running the node does. An operator runs only
    /// what is saved (GHSA-62j4), and Browse dials whatever the node says now,
    /// so it is an administrator's, as running an edited node is.
    #[test]
    fn browsing_a_source_nodes_tables_is_an_administrators() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let operator = {
            let store = crate::auth_store::AuthStore::open(&ws).unwrap();
            store.create_api_key("op", console_auth::Role::Operator, None).unwrap()
        };
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let ask = |auth: &str| {
            let mut req = request("POST", "/api/cmd/source_tables", Some(auth));
            // A source with no catalog, so the answer needs no server to exist.
            req.body = serde_json::to_vec(&serde_json::json!({ "component": "src.csv", "props": { "path": "x.csv" } })).unwrap();
            route_web(&req, &state)
        };
        assert_eq!(ask(&format!("Bearer {operator}")).code(), 403, "an operator browsed");
        let reply = ask("Bearer s3cret");
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["ok"], false, "{body}");
        assert!(body["message"].as_str().unwrap_or("").contains("src.csv"), "{body}");
        assert!(body["tables"].as_array().is_some_and(|t| t.is_empty()), "{body}");
    }

    /// #314: the web editor can complete SQL, the same way the desktop does.
    #[test]
    fn the_web_editor_completes_a_nodes_sql() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let mut req = request("POST", "/api/cmd/complete_node_sql", Some("Bearer s3cret"));
        req.body = serde_json::to_vec(&serde_json::json!({
            "pipeline": { "nodes": [
                { "id": "q", "type": "transform", "position": {"x":0,"y":0},
                  "data": { "label": "sql", "componentId": "code.sql",
                            // A statement where the answer DEPENDS on the
                            // cursor: a column belongs at the start and a
                            // relation after FROM, so a request that ignored
                            // the position could not pass both halves.
                            "properties": { "sql": "SELECT region FROM " } } }
            ], "edges": [] },
            "nodeId": "q",
            "inputs": [["src", [{ "name": "region", "type": "string" }]]],
            "cursor": 19
        }))
        .unwrap();
        let reply = route_web(&req, &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let items = body.as_array().expect("a list");
        // After FROM, only relations belong.
        assert_eq!(items[0]["kind"], "relation", "{body}");
        assert!(
            items.iter().all(|i| i["kind"] == "relation"),
            "a column was offered where a relation belongs: {body}"
        );

        // The same request at the start of the statement answers differently,
        // which is what makes the cursor load-bearing rather than decorative.
        let mut payload: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
        payload["cursor"] = serde_json::json!(7);
        let mut at_start = request("POST", "/api/cmd/complete_node_sql", Some("Bearer s3cret"));
        at_start.body = serde_json::to_vec(&payload).unwrap();
        let early = route_web(&at_start, &state);
        let early: serde_json::Value = serde_json::from_slice(&early.body).unwrap();
        assert_eq!(early[0]["kind"], "column", "{early}");
    }

    /// #295: the backfill plan is addressable over the API, and a dry run
    /// queues nothing.
    #[test]
    fn a_backfill_dry_run_writes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        // Canonical, because resolve_in_workspace compares canonical paths and
        // a temp dir is a symlink on some platforms.
        let ws = &tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(
            ws.join("pipelines/daily.json"),
            r#"{"formatVersion":1,"name":"daily",
                "partition":{"type":"time","cadence":"day","timezone":"UTC"},
                "nodes":[{"id":"s","type":"source","position":{"x":0,"y":0},
                  "data":{"label":"In","componentId":"src.csv",
                          "properties":{"path":"in.csv","hasHeader":true}}}],
                "edges":[]}"#,
        )
        .unwrap();
        let state = guarded_state(ws);
        let mut req = request("POST", "/api/backfills", Some("Bearer s3cret"));
        req.body = serde_json::to_vec(&serde_json::json!({
            "action": "create", "pipeline": "pipelines/daily.json",
            "from": "2020-01-01", "to": "2020-01-03", "dryRun": true
        }))
        .unwrap();
        let reply = route_console(&req, &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["count"], 3);
        assert_eq!(body["partitions"][0], "2020-01-01");
        // "What would this queue" must not be a question that queues anything.
        assert!(
            duckle_duckdb_engine::backfill::list(ws).is_empty(),
            "a dry run persisted a plan"
        );
    }

    /// A backfill killed while serve stayed up: startup is the only place that
    /// reclaimed a dead executor's `running` slices, and retry moves only failed
    /// and interrupted ones, so the console could never retry it. `u32::MAX` is
    /// never a live pid; the partition filter matches nothing, so no executor
    /// thread is started.
    #[test]
    fn a_console_retry_reclaims_a_slice_its_dead_executor_left_running() {
        use duckle_duckdb_engine::backfill::{self, State};
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(
            ws.join("pipelines/daily.json"),
            r#"{"formatVersion":1,"name":"daily",
                "partition":{"type":"time","cadence":"day","timezone":"UTC"},
                "nodes":[],"edges":[]}"#,
        )
        .unwrap();
        let mut plan = duckle_duckdb_engine::backfill_exec::plan_for(
            &ws,
            &ws.join("pipelines/daily.json"),
            "2020-01-01",
            "2020-01-02",
            4,
            None,
        )
        .unwrap();
        backfill::released(&plan.id);
        plan.pid = Some(u32::MAX);
        plan.partitions[0].state = State::Running;
        backfill::save(&ws, &plan).unwrap();

        let state = guarded_state(&ws);
        let mut req = request("POST", "/api/backfills", Some("Bearer s3cret"));
        req.body = serde_json::to_vec(&serde_json::json!({
            "action": "retry", "id": plan.id, "partition": "no-such-slice"
        }))
        .unwrap();
        let reply = route_console(&req, &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        assert_eq!(
            backfill::load(&ws, &plan.id).unwrap().partitions[0].state,
            State::Interrupted,
            "the dead executor's slice is still `running`, so no retry can ever pick it up"
        );
    }

    /// Reading a backfill is a viewer's business; changing one is an
    /// operator's. Left to the catch-all both would need admin, and every
    /// operator would get a 403 with the action logged as "unknown".
    #[test]
    fn backfill_routes_ask_for_the_right_role() {
        let (read, read_action) = crate::audit::requirement("GET", "/api/backfills");
        assert_eq!(read_action, "backfills.read");
        assert!(console_auth::Role::Viewer.allows(read));
        let (write, write_action) = crate::audit::requirement("POST", "/api/backfills");
        assert_eq!(write_action, "backfill.write");
        assert!(console_auth::Role::Operator.allows(write));
        assert!(!console_auth::Role::Viewer.allows(write), "a viewer must not start a backfill");
    }

    /// The backfill and batch routes take an id from the request, and both
    /// stores joined it onto their folder as given. `../` in it let a viewer
    /// read a plan or a batch ledger from anywhere the server could reach, and
    /// let an operator's cancel or redrive write one back there.
    #[test]
    fn a_console_id_cannot_reach_a_file_outside_its_store() {
        use duckle_duckdb_engine::backfill;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().canonicalize().unwrap();
        let (ws, outside) = (root.join("ws"), root.join("outside"));
        for d in [ws.join("pipelines"), backfill::dir(&ws), duckle_duckdb_engine::batch::batches_dir(&ws), outside.clone()] {
            std::fs::create_dir_all(d).unwrap();
        }
        std::fs::write(
            ws.join("pipelines/daily.json"),
            r#"{"formatVersion":1,"name":"daily","partition":{"type":"time","cadence":"day","timezone":"UTC"},"nodes":[],"edges":[]}"#,
        )
        .unwrap();
        let mut plan =
            duckle_duckdb_engine::backfill_exec::plan_for(&ws, &ws.join("pipelines/daily.json"), "2020-01-01", "2020-01-02", 4, None)
                .unwrap();
        plan.id = "../../../outside/plan".into();
        let planted = serde_json::to_string(&plan).unwrap();
        std::fs::write(outside.join("plan.json"), &planted).unwrap();
        let ledger = "{\"v\":1,\"index\":0,\"status\":\"error\",\"at\":\"2026-08-27T10:00:00Z\",\"worker\":\"w\",\"error\":\"boom\"}\n";
        std::fs::write(outside.join("b.ledger.ndjson"), ledger).unwrap();

        let state = guarded_state(&ws);
        let call = |method: &str, path: &str, id: &str, body: serde_json::Value| {
            let mut req = request(method, path, Some("Bearer s3cret"));
            if method == "GET" {
                req.query.insert("id".into(), id.into());
            }
            req.body = serde_json::to_vec(&body).unwrap();
            let reply = route_console(&req, &state);
            (reply.code(), String::from_utf8_lossy(&reply.body).into_owned())
        };
        let (code, body) = call("GET", "/api/backfills", "../../../outside/plan", serde_json::Value::Null);
        assert!(code != 200 && !body.contains("2020-01-01"), "read a plan outside the workspace: {code} {body}");
        for action in ["cancel", "retry"] {
            let (code, body) =
                call("POST", "/api/backfills", "", serde_json::json!({ "action": action, "id": "../../../outside/plan" }));
            assert_ne!(code, 200, "{action} took a plan outside the workspace: {body}");
        }
        let (_, body) = call("GET", "/api/batch", "../../outside/b", serde_json::Value::Null);
        assert!(!body.contains("boom"), "read a ledger outside the workspace: {body}");
        call("POST", "/api/batch/redrive", "", serde_json::json!({ "id": "../../outside/b" }));

        assert_eq!(std::fs::read_to_string(outside.join("plan.json")).unwrap(), planted);
        assert_eq!(std::fs::read_to_string(outside.join("b.ledger.ndjson")).unwrap(), ledger);
        let (code, body) = call("GET", "/api/backfills", "bf-missing-1", serde_json::Value::Null);
        let name = root.file_name().unwrap().to_string_lossy().into_owned();
        assert!(code == 404 && !body.contains(&name), "a missing plan named the server's path: {body}");
    }

    /// #314: the web editor gets the same analysis shape the desktop does.
    ///
    /// One object for one node, using the upstream columns the EDITOR resolved
    /// - not an array, and not inputs this side derived. The two surfaces
    /// answering subtly different questions is the divergence #75 exists to
    /// stop, and it is invisible until someone compares them.
    #[test]
    fn the_web_editor_analyses_one_node_the_way_the_desktop_does() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let mut req = request("POST", "/api/cmd/analyze_node_sql", Some("Bearer s3cret"));
        req.body = serde_json::to_vec(&serde_json::json!({
            "pipeline": { "nodes": [
                { "id": "s", "type": "source", "position": {"x":0,"y":0},
                  "data": { "label": "in", "componentId": "src.postgres",
                            "properties": { "mode": "sql", "sql": "SELECT 1" } } }
            ], "edges": [] },
            "nodeId": "s",
            "inputs": []
        }))
        .unwrap();
        let reply = route_web(&req, &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert!(body.is_object(), "one node's analysis, not an array: {body}");
        assert_eq!(body["nodeId"], "s");
        // A source's SQL is remote, so it is reported as not validated rather
        // than checked against DuckDB - the same answer the desktop gives.
        assert_eq!(body["dialect"], "remote");
        assert_eq!(body["validated"], false);
    }

    /// #307: the web editor gets the same external components the desktop
    /// does, so a workspace's palette is not different in the two editors.
    #[test]
    fn the_web_console_serves_the_external_component_list() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        let d = ws.join("components").join("upper");
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(
            d.join("duckle-component.json"),
            r#"{"id":"ext.upper","version":"1.0.0","label":"Uppercase",
                "inputs":[{"name":"main"}],"outputs":[{"name":"main"}],
                "runtime":{"command":["python","run.py"]}}"#,
        )
        .unwrap();
        // The EDITOR server, which is where the palette lives and where the
        // /api/cmd/ dispatcher is - the console has its own routes.
        let ws = ws.canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let mut req = request("POST", "/api/cmd/external_components", Some("Bearer s3cret"));
        req.body = b"{}".to_vec();
        let reply = route_web(&req, &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let items = body["components"].as_array().expect("components");
        assert_eq!(items.len(), 1, "{body}");
        assert_eq!(items[0]["id"], "ext.upper");
        assert_eq!(items[0]["kind"], "transform", "derived from its ports");
        assert_eq!(items[0]["external"], true);
        // The form travels with it, or the tile cannot be configured.
        assert!(items[0]["manifest"].get("sections").is_some(), "{}", items[0]);
    }

    /// #310: the login routes are public, and a server with no OIDC config
    /// answers 404 rather than 401.
    #[test]
    fn the_oidc_routes_are_public_and_absent_when_unconfigured() {
        assert!(is_public_route("GET", OIDC_LOGIN_PATH), "signing in cannot require being signed in");
        assert!(is_public_route("GET", OIDC_CALLBACK_PATH));
        let tmp = tempfile::tempdir().unwrap();
        let state = guarded_state(tmp.path());
        for path in [OIDC_LOGIN_PATH, OIDC_CALLBACK_PATH] {
            let reply = route_console(&request("GET", path, None), &state);
            // 404 and not 401: there is no such login here, and "unauthorised"
            // would suggest there is one to get past. And NOT 401 by accident
            // either - a public path with no branch falls through to the token
            // sign-in and answers 401, which for a login route is a bug that
            // looks like a misconfigured provider.
            assert_eq!(reply.code(), 404, "{path} answered {}", reply.code());
        }
    }

    /// A callback with no login behind it is refused before anything is
    /// fetched, so an attacker cannot make this server talk to a provider.
    #[test]
    fn a_callback_without_a_matching_state_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().to_path_buf();
        std::fs::create_dir_all(ws.join(".duckle")).unwrap();
        std::fs::write(
            crate::oidc::config_path(&ws),
            r#"{"issuer":"https://idp.invalid","clientId":"c",
                "redirectUri":"https://console.invalid/auth/oidc/callback"}"#,
        )
        .unwrap();
        let mut state = guarded_state(&ws);
        std::sync::Arc::get_mut(&mut state).unwrap().oidc =
            crate::oidc::load(&ws).unwrap();
        // Endpoints pre-seeded so the test never touches the network: the point
        // is that the state check happens BEFORE the exchange.
        *std::sync::Arc::get_mut(&mut state).unwrap().oidc_endpoints.get_mut().unwrap() =
            Some(crate::oidc::Endpoints {
                authorization: "https://idp.invalid/authorize".into(),
                token: "https://idp.invalid/token".into(),
                jwks: "https://idp.invalid/jwks".into(),
                issuer: "https://idp.invalid".into(),
            });
        let state = state;

        let mut req = request("GET", OIDC_CALLBACK_PATH, None);
        req.query.insert("code".into(), "stolen".into());
        req.query.insert("state".into(), "never-issued".into());
        let reply = route_console(&req, &state);
        assert_eq!(reply.code(), 400);
        let body = String::from_utf8_lossy(&reply.body);
        assert!(body.contains("does not match a login"), "{body}");
    }

    /// The redirect carries a state this process is holding, and never the
    /// PKCE verifier.
    #[test]
    fn a_login_issues_a_state_and_keeps_the_verifier() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().to_path_buf();
        std::fs::create_dir_all(ws.join(".duckle")).unwrap();
        std::fs::write(
            crate::oidc::config_path(&ws),
            r#"{"issuer":"https://idp.invalid","clientId":"c",
                "redirectUri":"https://console.invalid/auth/oidc/callback"}"#,
        )
        .unwrap();
        let mut state = guarded_state(&ws);
        std::sync::Arc::get_mut(&mut state).unwrap().oidc = crate::oidc::load(&ws).unwrap();
        *std::sync::Arc::get_mut(&mut state).unwrap().oidc_endpoints.get_mut().unwrap() =
            Some(crate::oidc::Endpoints {
                authorization: "https://idp.invalid/authorize".into(),
                token: "https://idp.invalid/token".into(),
                jwks: "https://idp.invalid/jwks".into(),
                issuer: "https://idp.invalid".into(),
            });
        let state = state;

        let reply = route_console(&request("GET", OIDC_LOGIN_PATH, None), &state);
        assert_eq!(reply.code(), 302);
        let location = reply
            .headers
            .iter()
            .find(|h| h.starts_with("Location: "))
            .expect("a redirect");
        assert!(location.contains("code_challenge_method=S256"), "{location}");
        assert!(location.contains("state="), "{location}");
        assert_eq!(
            state.oidc_logins.lock().unwrap().len(),
            1,
            "the login must be held, or the callback has nothing to match"
        );
    }

    #[test]
    fn metrics_is_not_public() {
        // Pipeline names are the shape of someone's business. /healthz says the
        // process is up and tells an anonymous caller nothing else; this would
        // tell them everything.
        assert!(!is_public_route("GET", "/metrics"));
        let tmp = tempfile::tempdir().unwrap();
        let state = guarded_state(tmp.path());
        let reply = route_console(&request("GET", "/metrics", None), &state);
        assert_ne!(reply.code(), 200, "served metrics to an unauthenticated caller");
    }

    #[test]
    fn metrics_on_a_workspace_that_has_never_run_is_not_an_error() {
        // A fresh deployment has no runs/ directory. Reporting a broken scrape
        // for it would make every new install look down.
        let tmp = tempfile::tempdir().unwrap();
        let state = guarded_state(tmp.path());
        let reply = route_console(&request("GET", "/metrics", Some("Bearer s3cret")), &state);
        assert_eq!(reply.code(), 200);
        assert!(String::from_utf8_lossy(&reply.body).contains("duckle_run_permits_total"));
    }

    /// #300: liveness and readiness fail differently and are acted on
    /// differently, so they are separate routes.
    #[test]
    fn readyz_is_public_and_reports_a_workspace_it_cannot_write() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().to_path_buf();
        assert!(is_public_route("GET", "/readyz"), "an orchestrator probe holds no credential");
        let state = guarded_state(&ws);
        let ok = route_console(&request("GET", "/readyz", None), &state);
        assert_eq!(ok.code(), 200);
        assert_eq!(String::from_utf8_lossy(&ok.body), "ready");

        // Liveness is a different question and must not move with it.
        assert_eq!(route_console(&request("GET", "/healthz", None), &state).code(), 200);
    }

    #[test]
    fn readiness_fails_on_a_workspace_that_cannot_be_written() {
        // The probe itself rather than the route, because a State cannot be
        // built on an unwritable workspace at all - configuring the console is
        // the first thing that writes there. The route maps Err to 503 in three
        // lines above; what needs proving is that the probe says Err for a
        // workspace that genuinely cannot record a run.
        let tmp = tempfile::tempdir().unwrap();
        let not_a_directory = tmp.path().join("workspace-is-a-file");
        std::fs::write(&not_a_directory, b"x").unwrap();
        let why = crate::serve::probe_ready(&not_a_directory).unwrap_err();
        assert!(why.contains("not writable"), "{why}");

        // And a workspace that is fine says so, so the check is not simply
        // always failing.
        assert!(crate::serve::probe_ready(tmp.path()).is_ok());
    }

    /// #259: the whole asynchronous contract, end to end without a socket.
    ///
    /// Accept a run, get an id back straight away, poll it to completion, and
    /// find it in the durable run history under the same id. The last part is
    /// what makes the id worth handing out: a console that restarts mid-run can
    /// still answer for it.
    #[test]
    fn an_async_run_is_accepted_polled_and_recorded_under_its_id() {
        let duckdb = match std::env::var("DUCKLE_DUCKDB_BIN") {
            Ok(v) if !v.trim().is_empty() => std::path::PathBuf::from(v),
            _ => return, // no engine binary here; the engine suite skips the same way
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(ws.join("in.csv"), "id,name\n1,alice\n2,bob\n").unwrap();
        let doc = serde_json::json!({
            "nodes": [
                { "id": "s", "position": {"x":0,"y":0}, "data": { "label": "in", "componentId": "src.csv",
                  "properties": { "path": ws.join("in.csv").to_string_lossy(), "hasHeader": true } } },
                { "id": "k", "position": {"x":200,"y":0}, "data": { "label": "out", "componentId": "snk.csv",
                  "properties": { "path": ws.join("out.csv").to_string_lossy(), "hasHeader": true } } }
            ],
            "edges": [ { "id": "e1", "source": "s", "target": "k", "data": { "connectionType": "main" } } ]
        });
        std::fs::write(
            ws.join("pipelines").join("async_demo.json"),
            serde_json::to_string(&doc).unwrap(),
        )
        .unwrap();

        let mut state = guarded_state(&ws);
        // guarded_state points at a placeholder binary; this test actually runs.
        std::sync::Arc::get_mut(&mut state).unwrap().duckdb = duckdb;
        let state = state;

        let mut accept = request("POST", "/api/run/async", Some("Bearer s3cret"));
        accept.body = serde_json::json!({ "file": "pipelines/async_demo.json" })
            .to_string()
            .into_bytes();
        let reply = route_console(&accept, &state);
        assert_eq!(reply.code(), 202, "an async run must be ACCEPTED, not awaited");
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let run_id = body.get("runId").and_then(|v| v.as_str()).unwrap().to_string();
        assert!(!run_id.is_empty());
        assert_eq!(body.get("pipelineId").and_then(|v| v.as_str()), Some("async_demo"));

        // Poll the way a client would.
        let mut status = serde_json::Value::Null;
        for _ in 0..200 {
            let mut q = request("GET", "/api/run/status", Some("Bearer s3cret"));
            q.query.insert("runId".into(), run_id.clone());
            let r = route_console(&q, &state);
            assert_eq!(r.code(), 200, "status must answer for an accepted run");
            status = serde_json::from_slice(&r.body).unwrap();
            if status.get("state").and_then(|v| v.as_str()) == Some("finished") {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert_eq!(
            status.get("state").and_then(|v| v.as_str()),
            Some("finished"),
            "run did not finish in time: {status}"
        );
        // The pipeline's own status, not merely that the call worked.
        assert_eq!(
            status.get("status").and_then(|v| v.as_str()),
            Some("ok"),
            "run reported: {status}"
        );
        assert!(ws.join("out.csv").is_file(), "the run should have written its sink");

        // Durable: the history record carries the id the 202 handed out, so the
        // answer survives losing the in-memory registry.
        let recorded = duckle_duckdb_engine::history::load_run_history(&ws, "async_demo");
        assert!(
            recorded.iter().any(|r| r.run_id.as_deref() == Some(run_id.as_str())),
            "no run record carried run_id {run_id}"
        );

        // An id nobody was given is a 404, not an empty success.
        let mut unknown = request("GET", "/api/run/status", Some("Bearer s3cret"));
        unknown.query.insert("runId".into(), "run-nope-0".into());
        assert_eq!(route_console(&unknown, &state).code(), 404);
    }

    /// #259: cancelling an id that is not live is a 404 rather than a cheerful
    /// "cancelling" for a run that does not exist.
    #[test]
    fn cancelling_an_unknown_run_is_not_reported_as_cancelling() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = guarded_state(&ws);
        let mut req = request("DELETE", "/api/run", Some("Bearer s3cret"));
        req.query.insert("runId".into(), "run-missing-0".into());
        assert_eq!(route_console(&req, &state).code(), 404);
        // And with no id at all it is a bad request, not a 404.
        let bare = request("DELETE", "/api/run", Some("Bearer s3cret"));
        assert_eq!(route_console(&bare, &state).code(), 400);
    }

    /// The point of routing to a value rather than a socket: the authorisation decisions
    /// can be exercised directly. Before this they needed a listening server, so in
    /// practice they were only ever checked by hand.
    #[test]
    fn the_console_decides_who_gets_in_without_a_socket() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = guarded_state(&ws);

        assert_eq!(route_console(&request("GET", "/healthz", None), &state).code(), 200);
        assert_eq!(route_console(&request("GET", "/api/catalog", None), &state).code(), 401);
        assert_eq!(
            route_console(&request("GET", "/api/catalog", Some("Bearer wrong")), &state).code(),
            401
        );
        assert_eq!(
            route_console(&request("GET", "/api/catalog", Some("Bearer s3cret")), &state).code(),
            200
        );
    }

    /// The file bridge sits at operator level while the connection commands require
    /// admin. That gate is worth nothing if the same operator can ask for the key as
    /// a file, so the key and token directories are refused outright.
    #[test]
    fn the_file_api_cannot_reach_key_material() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        for path in [
            ".duckle/keys/secret.key",
            ".duckle/keys",
            ".duckle/secrets/git.json",
            "pipelines/../.duckle/keys/secret.key",
            ".duckle/console.db",
            ".duckle/console.db-wal",
            ".duckle/console.db-shm",
            ".duckle/accounts.json",
        ] {
            assert!(
                confine_to_workspace(&ws, path).is_err(),
                "the file API served key material at {path}"
            );
        }
        // Ordinary workspace files still resolve.
        assert!(confine_to_workspace(&ws, "pipelines/orders.json").is_ok());
    }

    /// A prefix test on strings treats a sibling directory as inside the workspace.
    #[test]
    fn a_sibling_directory_is_not_inside_the_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let sibling = format!("{}-backup/steal.json", ws.to_string_lossy());
        assert!(
            confine_to_workspace(&ws, &sibling).is_err(),
            "a sibling directory sharing the workspace name prefix was accepted"
        );
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_cannot_escape_workspace_or_reach_key_material() {
        use std::os::unix::fs::symlink;
        let outer = tempfile::tempdir().unwrap();
        let ws = outer.path().join("ws");
        std::fs::create_dir_all(ws.join(".duckle/keys")).unwrap();
        let secret = outer.path().join("outside.txt");
        std::fs::write(&secret, "secret").unwrap();
        let key = ws.join(".duckle/keys/secret.key");
        std::fs::write(&key, "key").unwrap();
        symlink(&secret, ws.join("escape.txt")).unwrap();
        symlink(&key, ws.join("key-link.txt")).unwrap();
        let dangling_target = outer.path().join("new-outside.txt");
        symlink(&dangling_target, ws.join("dangling.txt")).unwrap();
        let ws = ws.canonicalize().unwrap();
        assert!(confine_to_workspace(&ws, "escape.txt").is_err());
        assert!(confine_to_workspace(&ws, "key-link.txt").is_err());
        assert!(confine_to_workspace(&ws, "dangling.txt").is_err());
    }

    /// `/api/run_stream` executes a pipeline supplied in the request body, and
    /// resolves this workspace's saved connections into it before running. It was
    /// dispatched by `handle_web` before `route_web` was ever called, so it ran
    /// with no cross-origin guard, no sign-in and no role check: an unauthenticated
    /// POST executed arbitrary work with the workspace's credentials, on an image
    /// whose entrypoint is `duckle-runner web`.
    ///
    /// The gate is asserted here rather than through `handle_web`, which owns a
    /// socket. Reverting `web_gate`'s identity check turns this red.
    #[test]
    fn the_streaming_run_route_is_not_reachable_without_credentials() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };

        let anonymous = request("POST", "/api/run_stream", None);
        let refused = web_gate(&anonymous, &state, console_auth::Role::Operator, "editor.api")
            .expect_err("an unauthenticated streaming run must be refused");
        assert_eq!(
            refused.code(),
            401,
            "unauthenticated /api/run_stream answered {} instead of 401",
            refused.code()
        );

        let bearer = format!("Bearer {}", "s3cret");
        let signed_in = request("POST", "/api/run_stream", Some(&bearer));
        web_gate(&signed_in, &state, console_auth::Role::Operator, "editor.api")
            .expect("a credentialed operator must still be allowed to run");
    }

    /// #325: a consumer that ran is not run again because its delivery could not
    /// be written down.
    ///
    /// The pump ignored a failed write to the delivery ledger. The delivery then
    /// still looked owed, so every tick ran the consumer again - a duplicate run
    /// per tick for as long as the ledger stayed unwritable, which is the one
    /// thing the delivery id exists to prevent. No DuckDB needed: every attempt,
    /// even a failing one, leaves a run-history record to count.
    #[test]
    fn a_delivery_that_could_not_be_recorded_is_not_run_again() {
        use duckle_duckdb_engine::subscribe;
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        publish_to_a_consumer(&ws);
        // The ledger cannot be written: a directory stands where the file goes.
        std::fs::create_dir_all(subscribe::deliveries_path(&ws)).unwrap();

        let state = local_state(&ws);
        let runs = || duckle_duckdb_engine::load_run_history(&ws, "consumer").len();
        super::pump_deliveries(&state);
        assert_eq!(runs(), 1, "the publication must trigger the consumer once");
        super::pump_deliveries(&state);
        assert_eq!(runs(), 1, "an unrecorded delivery was run again on the next tick");

        // Once the ledger can be written, the delivery lands - still without a rerun.
        std::fs::remove_dir(subscribe::deliveries_path(&ws)).unwrap();
        super::pump_deliveries(&state);
        assert_eq!(runs(), 1, "recording the delivery late ran the consumer again");
        let recorded = subscribe::deliveries(&ws);
        assert_eq!(recorded.len(), 1, "the delivery never reached the ledger: {recorded:?}");
        assert_eq!(recorded.values().next().unwrap().state, subscribe::DeliveryState::Delivered);
    }

    /// Two servers read the same pending deliveries, so both would run the consumer, and
    /// the run lock only stops that overlapping. One pumps at a time, and the other takes
    /// over when it can.
    #[test]
    fn only_one_server_pumps_deliveries_at_a_time() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        publish_to_a_consumer(&ws);
        let state = local_state(&ws);
        let runs = || duckle_duckdb_engine::load_run_history(&ws, "consumer").len();

        let other_server = duckle_duckdb_engine::runlock::try_acquire_nested(&ws, "duty", "deliveries");
        assert!(other_server.is_some());
        super::pump_deliveries(&state);
        assert_eq!(runs(), 0, "a second server pumped alongside the first");

        drop(other_server);
        super::pump_deliveries(&state);
        assert_eq!(runs(), 1, "the delivery was never made once the first server had gone");
    }

    /// A run accepted by one server, asked about and stopped through another, which is what
    /// a load balancer in front of two of them does to a caller.
    #[test]
    fn a_run_on_another_server_can_be_followed_and_stopped() {
        use duckle_duckdb_engine::retry;
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let (owner, other) = (local_state(&ws), local_state(&ws));
        let engine = duckle_duckdb_engine::DuckdbEngine::new("duckdb".into());
        owner.runs.lock().unwrap().insert(
            "run-1".into(),
            super::LiveRun {
                pipeline_id: "daily".into(),
                started_at: "2026-10-30T12:00:00Z".into(),
                engine: engine.clone(),
                finished: None,
                scheduled: false,
            },
        );
        retry::accept(&ws, "run-1", "daily", "pipelines/daily.json");

        let seen = super::run_status(&other, "run-1").expect("the other server has heard of it");
        assert_eq!(seen["state"], "queued", "{seen}");
        assert_eq!(seen["pipelineId"], "daily", "{seen}");

        assert_eq!(super::cancel_elsewhere(&other, "run-1"), Some(("daily".to_string(), false)));
        // Returns once it has seen the request, and a test that hangs here has not.
        super::watch_for_remote_cancel(&owner, "run-1");
        assert!(engine.cancel_requested(), "the stop never reached the run");

        // A run that has ended has nothing to stop, and says so.
        retry::abandon(&ws, "run-1", "the test is over");
        assert_eq!(super::cancel_elsewhere(&other, "run-1"), Some(("daily".to_string(), true)));
        assert!(!retry::cancel_requested(&ws, "run-1"), "a finished run left its stop request");
        assert_eq!(super::run_status(&other, "run-1").unwrap()["state"], "finished");
        duckle_duckdb_engine::runlock::release_started("run-1");
    }

    #[test]
    fn a_run_id_that_is_not_a_file_name_is_nobodys_run() {
        let tmp = tempfile::tempdir().unwrap();
        let state = local_state(&tmp.path().canonicalize().unwrap());
        for id in ["../secrets", "a/b", "..", ""] {
            assert_eq!(super::cancel_elsewhere(&state, id), None, "{id:?}");
            assert_eq!(super::run_status(&state, id), None, "{id:?}");
        }
    }

    /// A server that dies leaves its runs marked running, and the servers still up are the
    /// ones to put that right. One still doing its own run is left to get on with it.
    #[test]
    fn a_live_server_reclaims_what_a_dead_one_left() {
        use duckle_duckdb_engine::retry;
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        retry::begin(&ws, "run-ours", "manual", "daily", "/p.json", "hash", None);
        retry::begin(&ws, "run-theirs", "manual", "daily", "/p.json", "hash", None);
        let mut theirs = retry::load(&ws, "run-theirs").unwrap();
        theirs.pid = Some(u32::MAX);
        retry::write(&ws, &theirs).unwrap();
        // The process that held this one is gone, which is what lets its witness go.
        duckle_duckdb_engine::runlock::release_started("run-theirs");

        super::minute_sweep(&ws);

        assert_eq!(retry::load(&ws, "run-theirs").unwrap().state, retry::INTERRUPTED);
        assert_eq!(retry::load(&ws, "run-ours").unwrap().state, retry::RUNNING);
        duckle_duckdb_engine::runlock::release_started("run-ours");
    }

    /// What the console shows as next is when it will fire, not when the last run plus the
    /// interval would have been.
    #[test]
    fn the_console_shows_the_next_instant_on_an_intervals_grid() {
        let shown = super::next_run_at(&serde_json::json!({ "enabled": true, "intervalSeconds": 300 }))
            .expect("an enabled interval has a next run");
        let at = chrono::DateTime::parse_from_rfc3339(&shown).unwrap();
        assert_eq!(at.timestamp() % 300, 0, "{shown} is off the grid");
        let wait = at.timestamp() - chrono::Utc::now().timestamp();
        assert!((0..=300).contains(&wait), "{shown} is {wait}s away");
    }

    #[test]
    fn a_tick_leaves_a_recent_occurrence_to_whoever_is_about_to_fire_it() {
        use chrono::TimeZone;
        let now = chrono::Utc.with_ymd_and_hms(2026, 10, 30, 12, 0, 0).unwrap();
        let (tick, fast) = (std::time::Duration::from_secs(15), std::time::Duration::from_secs(2));
        // Older than a live scheduler can go without ticking, and not a moment newer.
        assert_eq!(super::catch_up_horizon(now, tick, None), now - chrono::Duration::seconds(75));
        assert_eq!(super::catch_up_horizon(now, fast, None), now - chrono::Duration::seconds(60));
        // The occurrence this tick has armed is this tick's to fire, however old it is.
        let armed = now - chrono::Duration::minutes(10);
        assert!(super::catch_up_horizon(now, tick, Some(armed)) < armed);
    }

    /// One occurrence, one decision, with two schedulers reaching it together and the
    /// ledger not yet written by either.
    #[test]
    fn two_schedulers_catching_up_decide_each_occurrence_once() {
        use duckle_duckdb_engine::occurrences;
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let anchor = chrono::Utc::now() - chrono::Duration::minutes(6);
        let seed = duckle_duckdb_engine::cronzone::Occurrence {
            at: anchor,
            local: anchor.to_rfc3339(),
            offset_seconds: 0,
            adjustment: None,
        };
        occurrences::record(
            &ws,
            &occurrences::entry("s", &seed, Some("UTC"), occurrences::Decision::Fired, None, &anchor.to_rfc3339()),
        )
        .unwrap();
        let cfg = serde_json::json!({ "id": "s", "cron": "* * * * *", "timezone": "UTC" });
        let now = chrono::Utc::now();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let racers: Vec<_> = (0..2)
            .map(|_| {
                let (state, cfg, barrier) = (local_state(&ws), cfg.clone(), barrier.clone());
                std::thread::spawn(move || {
                    let zone = duckle_duckdb_engine::cronzone::resolve_zone(Some("UTC")).unwrap();
                    let in_flight = std::sync::Arc::new(Mutex::new(std::collections::HashSet::new()));
                    barrier.wait();
                    super::catch_up_schedule(
                        &state, &in_flight, "s", &cfg, &zone, &Default::default(), now, None, &Default::default(),
                    );
                })
            })
            .collect();
        for r in racers {
            r.join().unwrap();
        }
        let ids: Vec<String> = occurrences::read(&ws).into_iter().map(|o| o.occurrence_id).collect();
        let unique: std::collections::BTreeSet<&String> = ids.iter().collect();
        assert!(ids.len() >= 3, "the test needs occurrences to race over, got {ids:?}");
        assert_eq!(ids.len(), unique.len(), "an occurrence was decided twice: {ids:?}");
    }

    /// A workspace where a publication is owed to a subscribed consumer. No DuckDB needed:
    /// every attempt, even a failing one, leaves a run-history record to count.
    fn publish_to_a_consumer(ws: &std::path::Path) {
        use duckle_duckdb_engine::{materialize, subscribe};
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(ws.join("pipelines").join("consumer.json"), r#"{"nodes":[],"edges":[]}"#).unwrap();
        let sub = subscribe::Subscription {
            id: "s1".into(),
            pipeline_id: "consumer".into(),
            assets: vec!["/lake/orders".into()],
            producer: None,
            enabled: true,
            parameters: Default::default(),
        };
        std::fs::write(subscribe::store_path(ws), serde_json::to_string(&vec![sub]).unwrap()).unwrap();
        let event = materialize::Event {
            event_id: "mat-nightly-1".into(),
            pipeline_id: "nightly".into(),
            run_id: Some("run-1".into()),
            release_id: None,
            partition_key: None,
            trigger: "scheduled".into(),
            committed_at: "2026-09-17T10:00:00Z".into(),
            assets: vec!["/lake/orders".into()],
        };
        let log = materialize::log_path(ws);
        std::fs::create_dir_all(log.parent().unwrap()).unwrap();
        std::fs::write(&log, format!("{}\n", serde_json::to_string(&event).unwrap())).unwrap();
    }

    /// #259: a web editor run is recorded against the pipeline FILE, so
    /// `duckle-runner retry` can find it.
    ///
    /// The receipt named `pipelines/<display name>.json`, but the editor saves a
    /// pipeline under its id, so retry answered "cannot read the pipeline this
    /// run used" for every web run. The id comes from the browser, so one that is
    /// not a plain file name is not trusted to name a path.
    #[test]
    fn a_web_run_is_recorded_against_the_file_the_editor_saved() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let recorded_path = |id: &str| {
            let dir = duckle_duckdb_engine::retry::dir(&ws);
            let _ = std::fs::remove_dir_all(&dir);
            let mut req = request("POST", "/api/cmd/run_pipeline", Some("Bearer s3cret"));
            req.body = serde_json::to_vec(&serde_json::json!({
                "pipeline": { "nodes": [], "edges": [] },
                "pipelineId": id,
                "pipelineName": "Orders nightly",
            }))
            .unwrap();
            route_web(&req, &state);
            let receipts: Vec<_> = std::fs::read_dir(&dir).expect("a receipt was written").flatten().collect();
            assert_eq!(receipts.len(), 1, "one run, one receipt");
            let text = std::fs::read_to_string(receipts[0].path()).unwrap();
            let receipt: serde_json::Value = serde_json::from_str(&text).unwrap();
            std::path::PathBuf::from(receipt["pipeline_path"].as_str().or(receipt["pipelinePath"].as_str()).unwrap())
        };
        assert_eq!(recorded_path("p_7f3a"), ws.join("pipelines").join("p_7f3a.json"));
        let escaped = recorded_path("../../outside");
        assert!(
            escaped.starts_with(ws.join("pipelines")) && !escaped.to_string_lossy().contains(".."),
            "an id that is not a file name must not name a path: {}",
            escaped.display()
        );
    }

    /// A server run resolves the workspace context before the date builtins, as
    /// the scheduler and the desktop editor do.
    ///
    /// The server stamped `${date}` first, so a context that defines `date` (a
    /// business date) lost to today's date, and a context value that contains
    /// `${date}` - `OUT = exports/${date}` - was written into a folder literally
    /// named `${date}`. The same pipeline wrote somewhere else depending on
    /// which surface started it.
    #[test]
    fn a_server_run_resolves_the_context_before_the_date_builtins() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::write(ws.join("orders.csv"), "id\n1\n").unwrap();
        std::fs::write(ws.join("repository.json"), r#"[{"type":"context","id":"c","name":"Default"}]"#).unwrap();
        std::fs::create_dir_all(ws.join("contexts")).unwrap();
        std::fs::write(
            ws.join("contexts").join("c.json"),
            r#"{"variables":[{"key":"date","value":"2020-01-31"},{"key":"OUT","value":"exports/${date}"}]}"#,
        )
        .unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from(duckdb),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let root = ws.to_string_lossy().replace('\\', "/");
        let mut req = request("POST", "/api/cmd/run_pipeline", Some("Bearer s3cret"));
        req.body = serde_json::to_vec(&serde_json::json!({
            "pipelineName": "dated",
            "pipeline": {
                "nodes": [
                    { "id": "s", "position": {"x":0,"y":0}, "data": { "label": "in", "componentId": "src.csv",
                      "properties": { "path": format!("{root}/orders.csv"), "hasHeader": true } } },
                    { "id": "k", "position": {"x":0,"y":0}, "data": { "label": "out", "componentId": "snk.csv",
                      "properties": { "path": format!("{root}/${{OUT}}/${{date}}.csv"), "hasHeader": true } } }
                ],
                "edges": [ { "id": "e", "source": "s", "target": "k", "data": { "connectionType": "main" } } ]
            }
        }))
        .unwrap();
        let reply = route_web(&req, &state);
        let result: serde_json::Value = serde_json::from_slice(&reply.body).unwrap_or_default();
        assert_eq!(result["status"], "ok", "{result}");

        let folders: Vec<String> = std::fs::read_dir(ws.join("exports"))
            .expect("the sink wrote under exports/")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(folders.len(), 1, "{folders:?}");
        assert_ne!(folders[0], "${date}", "a context value's ${{date}} was left literal");
        assert!(
            ws.join("exports").join(&folders[0]).join("2020-01-31.csv").exists(),
            "the context's own date lost to today's: {:?}",
            std::fs::read_dir(ws.join("exports").join(&folders[0])).unwrap().flatten().map(|e| e.file_name()).collect::<Vec<_>>()
        );
    }

    /// The web editor's Data Catalog shows the workspace's assets and saves what
    /// is written about them.
    ///
    /// The web server had none of the catalog commands, which the web shim turns
    /// into an empty answer, so the panel said "No assets yet" for a workspace
    /// full of pipelines and an owner typed into it went nowhere. The panel's four
    /// commands make the engine calls the desktop makes, against this server's
    /// workspace rather than the one the request names.
    #[test]
    fn the_web_data_catalog_shows_and_annotates_the_workspace() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        std::fs::write(ws.join("orders.csv"), "id,amount\n1,10\n").unwrap();
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(
            ws.join("pipelines").join("p_orders.json"),
            serde_json::json!({
                "name": "orders",
                "nodes": [{ "id": "s", "data": { "componentId": "src.csv",
                    "properties": { "path": ws.join("orders.csv").to_string_lossy(), "hasHeader": true } } }],
                "edges": []
            })
            .to_string(),
        )
        .unwrap();
        let duckdb = std::env::var("DUCKLE_DUCKDB_BIN").ok();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from(duckdb.clone().unwrap_or_else(|| "duckdb".into())),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let cmd = |name: &str, body: serde_json::Value| {
            let mut req = request("POST", &format!("/api/cmd/{name}"), Some("Bearer s3cret"));
            req.body = serde_json::to_vec(&body).unwrap();
            let reply = route_web(&req, &state);
            (reply.code(), serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap_or_default())
        };

        let (code, view) = cmd("workspace_catalog", serde_json::json!({ "workspace": "/somewhere/else" }));
        assert_eq!(code, 200, "{view}");
        let asset = view["assets"][0]["id"].as_str().expect("the pipeline's source is an asset").to_string();

        let (code, view) = cmd(
            "workspace_catalog_annotate",
            serde_json::json!({ "workspace": "/somewhere/else", "pipelines": false, "name": asset,
                "owner": "data-eng", "contact": null, "description": null, "tags": ["finance"] }),
        );
        assert_eq!(code, 200, "{view}");
        let annotated = view["assets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == asset.as_str())
            .expect("the annotated asset");
        assert_eq!(annotated["owner"], "data-eng", "{annotated}");
        assert_eq!(annotated["tags"], serde_json::json!(["finance"]), "{annotated}");

        assert_eq!(cmd("workspace_catalog_rebuild", serde_json::json!({})).0, 200);
        let (code, refused) = cmd("workspace_catalog_inspect", serde_json::json!({ "asset": "nothing-reads-this" }));
        assert_eq!(code, 400, "{refused}");
        assert!(
            refused["error"].as_str().unwrap_or_default().contains("nothing in this workspace READS"),
            "{refused}"
        );
        if duckdb.is_some() {
            let (code, columns) = cmd("workspace_catalog_inspect", serde_json::json!({ "asset": asset }));
            assert_eq!(code, 200, "{columns}");
            assert_eq!(columns, serde_json::json!(["id", "amount"]));
        }
    }

    /// The web editor knows the values in the server's global context file.
    ///
    /// The server had no settings_load_context_vars, which the web shim turns into
    /// an empty answer, so Run asked for a ${KEY} the file defines. And because the
    /// browser substitutes a static context's value before the run reaches the
    /// server, a key in both kept the static default where the desktop takes the
    /// file's value. The workspace named in the request is not the one read.
    #[test]
    fn the_web_editor_reads_the_servers_global_context_file() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(ws.join(".duckle")).unwrap();
        std::fs::write(ws.join(".duckle").join("settings.json"), r#"{"context_file":"run.env"}"#).unwrap();
        std::fs::write(ws.join("run.env"), "REGION=eu-west\nBATCH=42\n").unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let mut req = request("POST", "/api/cmd/settings_load_context_vars", Some("Bearer s3cret"));
        req.body = serde_json::to_vec(&serde_json::json!({ "workspace": "/somewhere/else" })).unwrap();
        let reply = route_web(&req, &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let vars: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(vars, serde_json::json!({ "REGION": "eu-west", "BATCH": "42" }));
    }

    /// #296 AC1 + #329: a catch-up runs every occurrence it records as fired.
    ///
    /// The loop recorded each overdue occurrence as fired and then dispatched it,
    /// but dispatch refuses a schedule that is already in flight - so with
    /// `misfire: all` the first occurrence ran and every later one was recorded
    /// as fired while nothing started. The ledger then asserted runs that never
    /// existed, and because the catch-up walk begins strictly after the newest
    /// record, those occurrences could never be derived again: the evidence of
    /// the missed work was destroyed by the record claiming it had been done.
    ///
    /// "It was skipped" and "it ran" are the two states AC1 exists to keep
    /// apart, so this asserts the ledger against the runs rather than either on
    /// its own.
    #[test]
    fn a_catch_up_runs_every_occurrence_it_records_as_fired() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        use duckle_duckdb_engine::occurrences;
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(ws.join("in.csv"), "id\n1\n").unwrap();
        let pipeline = ws.join("pipelines").join("med.json");
        std::fs::write(
            &pipeline,
            serde_json::json!({
                "name": "med",
                "nodes": [
                    { "id": "s", "position": {"x":0,"y":0}, "data": { "label": "in", "componentId": "src.csv",
                      "properties": { "path": ws.join("in.csv").to_string_lossy(), "hasHeader": true } } },
                    { "id": "k", "position": {"x":0,"y":0}, "data": { "label": "out", "componentId": "snk.csv",
                      "properties": { "path": ws.join("out.csv").to_string_lossy(), "hasHeader": true } } }
                ],
                "edges": [ { "id": "e", "source": "s", "target": "k", "data": { "connectionType": "main" } } ]
            })
            .to_string(),
        )
        .unwrap();

        // Anchor the ledger five minutes back: the walk starts after the newest
        // record, so a minutely schedule is then five occurrences behind.
        let now = chrono::Utc::now();
        let anchor = now - chrono::Duration::minutes(5);
        let seed = duckle_duckdb_engine::cronzone::Occurrence {
            at: anchor,
            local: anchor.to_rfc3339(),
            offset_seconds: 0,
            adjustment: None,
        };
        occurrences::record(
            &ws,
            &occurrences::entry("med", &seed, Some("UTC"), occurrences::Decision::Fired, None, &anchor.to_rfc3339()),
        )
        .unwrap();

        let state = std::sync::Arc::new(State {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from(duckdb),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            running: Mutex::new(std::collections::HashSet::new()),
            runs: Mutex::new(std::collections::HashMap::new()),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            host: "0.0.0.0".into(),
            tick_interval: std::time::Duration::from_secs(15),
            oidc: None,
            oidc_endpoints: Mutex::new(None),
            oidc_logins: Mutex::new(Default::default()),
            unrecorded_deliveries: Mutex::new(Default::default()),
            scheduler_heartbeat: std::sync::atomic::AtomicU64::new(crate::serve::unix_millis()),
        });
        let in_flight = std::sync::Arc::new(Mutex::new(std::collections::HashSet::new()));
        let cfg = serde_json::json!({
            "id": "med",
            "cron": "* * * * *",
            "timezone": "UTC",
            "misfire": "all",
        });
        let zone = duckle_duckdb_engine::cronzone::resolve_zone(Some("UTC")).unwrap();
        let exclude = duckle_duckdb_engine::cronzone::Exclusions::default();
        let pipes: std::collections::HashMap<String, std::path::PathBuf> =
            [("med".to_string(), pipeline)].into_iter().collect();

        super::catch_up_schedule(&state, &in_flight, "med", &cfg, &zone, &exclude, now, None, &pipes);

        // The work is handed to a thread, so wait for it rather than joining:
        // a catch-up that never finishes must fail this test, not hang it.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        while std::time::Instant::now() < deadline {
            let busy = !in_flight.lock().unwrap().is_empty();
            if !busy {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        assert!(
            in_flight.lock().unwrap().is_empty(),
            "the catch-up was still in flight after two minutes"
        );

        let fired = occurrences::read(&ws)
            .into_iter()
            .filter(|o| o.schedule_id == "med" && o.decision == occurrences::Decision::Fired)
            .count()
            - 1; // the anchor this test seeded
        let runs = duckle_duckdb_engine::history::load_run_history(&ws, "med").len();
        assert!(
            fired >= 2,
            "the test needs several overdue occurrences to mean anything, got {fired}"
        );
        assert_eq!(
            runs, fired,
            "the ledger says {fired} occurrences fired and {runs} runs actually happened"
        );
    }

    // ---- #296: overlap policies -------------------------------------------------

    type InFlightSet = std::sync::Arc<Mutex<std::collections::HashSet<String>>>;

    /// A workspace with one pipeline `p` that takes `wait_ms` to run.
    fn overlap_workspace(
        wait_ms: u64,
    ) -> (tempfile::TempDir, std::path::PathBuf, std::collections::HashMap<String, std::path::PathBuf>) {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(ws.join("in.csv"), "id\n1\n").unwrap();
        let file = ws.join("pipelines").join("p.json");
        std::fs::write(
            &file,
            serde_json::json!({
                "name": "p",
                "nodes": [
                    { "id": "s", "position": {"x":0,"y":0}, "data": { "label": "in", "componentId": "src.csv",
                      "properties": { "path": ws.join("in.csv").to_string_lossy(), "hasHeader": true } } },
                    { "id": "w", "position": {"x":0,"y":0}, "data": { "label": "wait", "componentId": "ctl.wait",
                      "properties": { "duration": wait_ms, "unit": "ms" } } },
                    { "id": "k", "position": {"x":0,"y":0}, "data": { "label": "out", "componentId": "snk.csv",
                      "properties": { "path": ws.join("out.csv").to_string_lossy(), "hasHeader": true } } }
                ],
                "edges": [
                    { "id": "e1", "source": "s", "target": "w", "data": { "connectionType": "main" } },
                    { "id": "e2", "source": "w", "target": "k", "data": { "connectionType": "main" } }
                ]
            })
            .to_string(),
        )
        .unwrap();
        let pipes = [("p".to_string(), file)].into_iter().collect();
        (tmp, ws, pipes)
    }

    /// Wait for `done`, failing rather than hanging when it never comes.
    fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(90);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "{what} never happened");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    /// Every ledger record for `p`, oldest first: (scheduled for, decision, reason).
    fn ledger_of_p(ws: &std::path::Path) -> Vec<(String, String, String)> {
        use duckle_duckdb_engine::occurrences::{self, Decision};
        occurrences::read(ws)
            .into_iter()
            .filter(|o| o.schedule_id == "p")
            .map(|o| {
                let reason = match &o.decision {
                    Decision::Skipped { reason } | Decision::Queued { reason } => reason.clone(),
                    _ => String::new(),
                };
                (o.scheduled_for, o.decision.as_str().to_string(), reason)
            })
            .collect()
    }

    fn statuses_of_p(ws: &std::path::Path) -> Vec<String> {
        let mut s: Vec<String> =
            duckle_duckdb_engine::history::load_run_history(ws, "p").into_iter().map(|r| r.status).collect();
        s.sort();
        s
    }

    fn overlap_cfg(policy: &str) -> serde_json::Value {
        serde_json::json!({ "id": "sched-p", "cron": "0 * * * *", "timezone": "UTC", "overlap": policy })
    }

    fn at(minute: u32) -> chrono::DateTime<chrono::Utc> {
        use chrono::TimeZone;
        chrono::Utc.with_ymd_and_hms(2026, 11, 13, 9, minute, 0).single().unwrap()
    }

    /// AC1: an occurrence the still-running schedule turned away is in the ledger
    /// as skipped, with its reason. It was recorded as fired, before the hand-off
    /// that then declined to run it.
    #[test]
    fn an_occurrence_that_overlaps_a_run_is_recorded_skipped_not_fired() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(0);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        // Another process is running `p`.
        let other = duckle_duckdb_engine::runlock::try_acquire(&ws, "p").expect("free to take");

        super::start_due(&state, &in_flight, &mut idle, "p", &overlap_cfg("skip"), &pipes, at(0), at(0), true);
        eventually("the hand-off settling", || in_flight.lock().unwrap().is_empty());
        drop(other);

        let ledger = ledger_of_p(&ws);
        assert_eq!(ledger.len(), 1, "{ledger:?}");
        assert_eq!(ledger[0].1, "skipped", "{ledger:?}");
        assert!(ledger[0].2.contains("still going"), "{ledger:?}");
        assert!(statuses_of_p(&ws).is_empty(), "nothing was to run");
    }

    /// `queue`: the occurrence waits in the ledger while the run in its way goes
    /// on, then runs once that run has ended, recorded under the same identity.
    #[test]
    fn a_queued_occurrence_runs_once_the_run_in_its_way_has_ended() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(0);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        let cfg = overlap_cfg("queue");
        let other = duckle_duckdb_engine::runlock::try_acquire(&ws, "p").expect("free to take");

        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(0), at(0), true);
        super::start_waiting(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(1));
        assert_eq!(
            ledger_of_p(&ws).iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
            vec!["queued"],
            "nothing may start while the other run holds the pipeline"
        );
        assert!(statuses_of_p(&ws).is_empty());

        drop(other);
        super::start_waiting(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(2));
        eventually("the waiting run", || statuses_of_p(&ws).len() == 1);
        eventually("the hand-off settling", || in_flight.lock().unwrap().is_empty());

        let ledger = ledger_of_p(&ws);
        assert_eq!(
            ledger.iter().map(|r| (r.0.as_str(), r.1.as_str())).collect::<Vec<_>>(),
            vec![(ledger[0].0.as_str(), "queued"), (ledger[0].0.as_str(), "fired")],
            "the same occurrence, queued and then run"
        );
        assert_eq!(statuses_of_p(&ws), vec!["ok"]);
        assert!(duckle_duckdb_engine::occurrences::waiting(&ws, "p").is_empty());
    }

    /// One waits at most, and an interval schedule records only the one that
    /// waits: its turned-away occurrences are not appended to the ledger.
    #[test]
    fn a_second_occurrence_does_not_queue_behind_one_already_waiting() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(0);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        let cfg = overlap_cfg("queue");
        let _other = duckle_duckdb_engine::runlock::try_acquire(&ws, "p").expect("free to take");

        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(0), at(0), true);
        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(1), at(1), true);
        let ledger = ledger_of_p(&ws);
        assert_eq!(ledger.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(), vec!["queued", "skipped"]);
        assert!(ledger[1].2.contains("already waiting"), "{ledger:?}");

        // As an interval schedule, the third is turned away without a record.
        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(2), at(2), false);
        assert_eq!(ledger_of_p(&ws).len(), 2, "an interval schedule recorded a turned-away occurrence");
    }

    /// The waiting occurrence is in the ledger, not only in memory: a server that
    /// stopped with one waiting runs it when it comes back.
    #[test]
    fn an_occurrence_left_waiting_by_a_stopped_server_runs_when_it_comes_back() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        use duckle_duckdb_engine::occurrences;
        let (_tmp, ws, pipes) = overlap_workspace(0);
        let waited = occurrences::entry(
            "p",
            &duckle_duckdb_engine::cronzone::Occurrence {
                at: at(0),
                local: String::new(),
                offset_seconds: 0,
                adjustment: None,
            },
            Some("UTC"),
            occurrences::Decision::Queued { reason: "waiting for the previous run to end".into() },
            None,
            &at(0).to_rfc3339(),
        );
        occurrences::record(&ws, &waited).unwrap();

        // A fresh process: nothing in memory says anything is waiting.
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        super::start_waiting(&state, &in_flight, &mut idle, "p", &overlap_cfg("queue"), &pipes, at(5));
        eventually("the run that waited", || statuses_of_p(&ws).len() == 1);
        eventually("the hand-off settling", || in_flight.lock().unwrap().is_empty());
        assert_eq!(statuses_of_p(&ws), vec!["ok"]);
        assert!(occurrences::waiting(&ws, "p").is_empty());
    }

    /// `allow` runs alongside the run in its way, which still holds the pipeline.
    #[test]
    fn allow_runs_an_occurrence_alongside_the_run_still_going() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(0);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        let _other = duckle_duckdb_engine::runlock::try_acquire(&ws, "p").expect("free to take");

        super::start_due(&state, &in_flight, &mut idle, "p", &overlap_cfg("allow"), &pipes, at(0), at(0), true);
        eventually("the run alongside", || statuses_of_p(&ws).len() == 1);
        assert_eq!(statuses_of_p(&ws), vec!["ok"]);
        assert_eq!(ledger_of_p(&ws).iter().map(|r| r.1.as_str()).collect::<Vec<_>>(), vec!["fired"]);
    }

    /// `replace`: the scheduled run in the way is stopped and the new occurrence
    /// runs once it has.
    #[test]
    fn replace_stops_the_scheduled_run_in_the_way_and_runs_the_new_occurrence() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(3_000);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        let cfg = overlap_cfg("replace");

        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(0), at(0), true);
        eventually("the first run starting", || {
            state.runs.lock().unwrap().values().any(|r| r.scheduled && r.finished.is_none())
        });
        let asked = std::time::Instant::now();
        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(1), at(1), true);
        eventually("the first run ending", || in_flight.lock().unwrap().is_empty());
        assert!(asked.elapsed() < std::time::Duration::from_millis(2_500), "it ran out its wait: not stopped");

        super::start_waiting(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(2));
        eventually("the replacing run", || statuses_of_p(&ws).len() == 2);
        assert_eq!(statuses_of_p(&ws), vec!["cancelled", "ok"]);
        let ledger = ledger_of_p(&ws);
        assert_eq!(
            ledger.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
            vec!["fired", "queued", "fired"],
            "{ledger:?}"
        );
    }

    /// `replace` takes the place of an occurrence already waiting, which is
    /// recorded as replaced rather than left to run after it.
    #[test]
    fn replace_takes_the_place_of_the_occurrence_already_waiting() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(0);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        let cfg = overlap_cfg("replace");
        let _other = duckle_duckdb_engine::runlock::try_acquire(&ws, "p").expect("free to take");

        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(0), at(0), true);
        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(1), at(1), true);
        let ledger = ledger_of_p(&ws);
        assert_eq!(
            ledger.iter().map(|r| (r.0.clone(), r.1.as_str())).collect::<Vec<_>>(),
            vec![
                (at(0).to_rfc3339(), "queued"),
                (at(0).to_rfc3339(), "skipped"),
                (at(1).to_rfc3339(), "queued"),
            ],
            "{ledger:?}"
        );
        assert!(ledger[1].2.contains("replaced"), "{ledger:?}");
        let waiting = duckle_duckdb_engine::occurrences::waiting(&ws, "p");
        assert_eq!(waiting.iter().map(|o| o.scheduled_for.clone()).collect::<Vec<_>>(), vec![at(1).to_rfc3339()]);
    }

    /// `replace` ends only a run a schedule started. A person's run goes on, and
    /// the occurrence waits for it.
    #[test]
    fn replace_leaves_a_run_a_person_started_alone() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(1_500);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();
        let cfg = overlap_cfg("replace");

        let mut req = request("POST", "/api/run/async", None);
        req.body = serde_json::to_vec(&serde_json::json!({ "file": "pipelines/p.json" })).unwrap();
        let reply = route_console(&req, &state);
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let run_id = body["runId"].as_str().expect("an async run was accepted").to_string();

        super::start_due(&state, &in_flight, &mut idle, "p", &cfg, &pipes, at(0), at(0), true);
        assert_eq!(ledger_of_p(&ws).iter().map(|r| r.1.as_str()).collect::<Vec<_>>(), vec!["queued"]);
        eventually("the person's run ending", || {
            state.runs.lock().unwrap().get(&run_id).is_some_and(|r| r.finished.is_some())
        });
        assert_eq!(statuses_of_p(&ws), vec!["ok"], "a schedule stopped a run a person started");
    }

    /// A scheduled run can be stopped from the console like one the API started.
    /// It kept its engine to itself, so Stop wrote a request nothing read, said
    /// "cancelling", and the run went on to write its sink.
    #[test]
    fn a_scheduled_run_can_be_stopped_from_the_console() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(5_000);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();

        super::start_due(&state, &in_flight, &mut idle, "p", &overlap_cfg("skip"), &pipes, at(0), at(0), true);
        // The id the console reads, from a whole receipt: one still being written is a
        // `.json.tmp`, whose name is no run's id.
        let receipt = || -> Option<String> {
            std::fs::read_dir(duckle_duckdb_engine::retry::dir(&ws))
                .ok()?
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == "json"))
                .find_map(|p| {
                    let text = std::fs::read_to_string(p).ok()?;
                    serde_json::from_str::<duckle_duckdb_engine::retry::RunReceipt>(&text).ok()
                })
                .map(|r| r.run_id)
        };
        eventually("the receipt of the scheduled run", || receipt().is_some());
        let run_id = receipt().unwrap();
        let mut stop = request("DELETE", "/api/run", None);
        stop.query.insert("runId".into(), run_id.clone());
        let reply = route_console(&stop, &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));

        eventually("the run ending", || in_flight.lock().unwrap().is_empty());
        assert_eq!(statuses_of_p(&ws), vec!["cancelled"]);
        assert!(!ws.join("out.csv").exists(), "a stopped run still wrote its sink");
    }

    /// And by another server on the workspace, through the run's receipt, which
    /// is how `replace` reaches a run another server started.
    #[test]
    fn a_scheduled_run_stops_when_another_server_asks() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, pipes) = overlap_workspace(5_000);
        let state = local_state_using(&ws, duckdb.into());
        let in_flight = InFlightSet::default();
        let mut idle = std::collections::HashSet::new();

        super::start_due(&state, &in_flight, &mut idle, "p", &overlap_cfg("skip"), &pipes, at(0), at(0), true);
        // Another server knows the run only by its receipt, which is written
        // after the run is registered here: asked in between, it finds nothing.
        eventually("the scheduled run's receipt", || {
            std::fs::read_dir(duckle_duckdb_engine::retry::dir(&ws)).is_ok_and(|d| {
                d.flatten()
                    .any(|e| e.path().extension().is_some_and(|x| x == "json"))
            })
        });
        let other = local_state_using(&ws, std::path::PathBuf::from("duckdb"));
        assert_eq!(super::stop_runs_of(&other, "p"), 1, "the other server found no run to stop");

        eventually("the run ending", || in_flight.lock().unwrap().is_empty());
        assert_eq!(statuses_of_p(&ws), vec!["cancelled"]);
    }

    /// The policies can be set through the API, reach the tick through the
    /// projection it reads, and survive a save that does not mention them. No
    /// surface could set them before: only an edit of schedules.json by hand.
    #[test]
    fn the_policies_are_set_through_the_api_and_reach_the_tick() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let policies = serde_json::json!({
            "enabled": true, "intervalSeconds": 60,
            "overlap": "queue", "misfire": "latest",
            "catchup": { "maxCatchupRuns": 3, "maxCatchupAgeDays": 2 }
        });
        let with_id = |id: &str, body: &serde_json::Value| {
            let mut body = body.clone();
            body["id"] = serde_json::json!(id);
            body
        };
        // `p` is created with them; `q` exists first and is given them later.
        save_schedule_at(&ws, &with_id("p", &policies)).expect("saves");
        save_schedule_at(&ws, &serde_json::json!({ "id": "q", "enabled": true, "intervalSeconds": 60 })).unwrap();
        save_schedule_at(&ws, &with_id("q", &policies)).expect("saves");
        for id in ["p", "q"] {
            save_schedule_at(&ws, &serde_json::json!({ "id": id, "enabled": true, "intervalSeconds": 120 }))
                .expect("a save that names no policy");
        }

        let state = local_state_using(&ws, std::path::PathBuf::from("duckdb"));
        for id in ["p", "q"] {
            let cfg = load_schedules(&state).unwrap()[id].clone();
            assert_eq!(cfg["overlap"], "queue", "{id}: {cfg}");
            assert_eq!(cfg["misfire"], "latest", "{id}: {cfg}");
            assert_eq!(cfg["catchup"]["maxCatchupRuns"], 3, "{id}: {cfg}");
        }

        let refused = |body: serde_json::Value| save_schedule_at(&ws, &body).expect_err("refused");
        let e = refused(serde_json::json!({ "id": "p", "enabled": true, "intervalSeconds": 60, "overlap": "qeue" }));
        assert!(e.contains("skip, queue, replace or allow"), "{e}");
        let e = refused(serde_json::json!({ "id": "p", "enabled": true, "intervalSeconds": 60, "misfire": "often" }));
        assert!(e.contains("skip, latest or all"), "{e}");
        assert_eq!(load_schedules(&state).unwrap()["p"]["overlap"], "queue", "a refused save changed it");
    }

    /// The console's Run takes the lock a scheduled run takes. c928dd61 gave it to
    /// the async route, but the console's button posts to this one, so a run
    /// started from the console went ahead beside a scheduled run of the same
    /// pipeline, and no overlap policy could see it.
    #[test]
    fn the_consoles_run_takes_the_lock_a_scheduled_run_takes() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let (_tmp, ws, _pipes) = overlap_workspace(0);
        let state = local_state_using(&ws, duckdb.into());
        let run = || {
            let mut req = request("POST", "/api/run", None);
            req.body = serde_json::to_vec(&serde_json::json!({ "file": "pipelines/p.json" })).unwrap();
            route_console(&req, &state)
        };

        let scheduled = duckle_duckdb_engine::runlock::try_acquire(&ws, "p").expect("free to take");
        let refused = run();
        assert_eq!(refused.code(), 409, "{}", String::from_utf8_lossy(&refused.body));
        assert!(statuses_of_p(&ws).is_empty(), "it ran beside the scheduled run");

        drop(scheduled);
        let ran = run();
        assert_eq!(ran.code(), 200, "{}", String::from_utf8_lossy(&ran.body));
        assert_eq!(statuses_of_p(&ws), vec!["ok"]);
        assert!(duckle_duckdb_engine::runlock::try_acquire(&ws, "p").is_some(), "the lock outlived the run");
    }

    /// #317: a run the editor starts is held to the pipeline's parameter
    /// contract, as a run from any other surface is. Editor runs sent only nodes
    /// and edges and substituted prompted values in the browser, so a declared
    /// default never filled anything and a value outside the declaration ran.
    /// Both editor paths: the command and the stream.
    #[test]
    fn an_editor_run_is_held_to_the_pipelines_parameter_contract() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        let duckdb = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists());
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from(duckdb.clone().unwrap_or_else(|| "duckdb".into())),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        std::fs::write(ws.join("in.csv"), "id\n1\n").unwrap();
        let out = ws.join("out");
        std::fs::create_dir_all(&out).unwrap();
        let slash = |p: &std::path::Path| p.to_string_lossy().replace('\\', "/");
        let run = |params: serde_json::Value| {
            serde_json::json!({
                "pipeline": {
                    "parameters": { "region": { "type": "string", "enum": ["eu", "us"], "default": "eu" } },
                    "nodes": [
                        { "id": "s", "position": { "x": 0, "y": 0 },
                          "data": { "label": "s", "componentId": "src.csv",
                                    "properties": { "path": slash(&ws.join("in.csv")), "hasHeader": true } } },
                        { "id": "k", "position": { "x": 0, "y": 0 },
                          "data": { "label": "k", "componentId": "snk.csv",
                                    "properties": { "path": format!("{}/${{region}}.csv", slash(&out)) } } }
                    ],
                    "edges": [{ "id": "e", "source": "s", "target": "k" }]
                },
                "params": params,
                "pipelineName": "regional",
            })
        };
        let cmd = |body: &serde_json::Value| {
            let mut req = request("POST", "/api/cmd/run_pipeline", Some("Bearer s3cret"));
            req.body = serde_json::to_vec(body).unwrap();
            let reply = route_web(&req, &state);
            (reply.code(), String::from_utf8_lossy(&reply.body).into_owned())
        };

        let (code, body) = cmd(&run(serde_json::json!({ "region": "mars" })));
        assert_eq!(code, 400, "a value outside the enum ran: {body}");
        assert!(body.contains("region"), "{body}");

        let owner = state.console.identify(Some("Bearer s3cret"), None).expect("the owner signs in");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let streamed = serde_json::to_vec(&run(serde_json::json!({ "region": "mars" }))).unwrap();
        std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let (mut stream, _) = listener.accept().unwrap();
                super::run_stream(&mut stream, &state, &owner, &streamed)
            });
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut conn, &mut text);
            let _ = server.join().unwrap();
            assert!(text.starts_with("HTTP/1.1 400") && text.contains("region"), "the stream ran it: {text}");
        });
        assert_eq!(std::fs::read_dir(&out).unwrap().count(), 0, "a refused run wrote something");

        let Some(_) = duckdb else {
            eprintln!("skipping the default half: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let (code, body) = cmd(&run(serde_json::json!({})));
        assert_eq!(code, 200, "{body}");
        assert!(out.join("eu.csv").exists(), "the declared default did not fill ${{region}}: {body}");
    }

    /// The web editor's History tab lists the pipeline's runs, and the runs the
    /// editor starts are among them.
    ///
    /// The server had no run_history command, which the web shim turns into an
    /// empty answer, and neither editor run path added to run history, so the
    /// tab always said there was none. Both paths are driven: the command and the
    /// streaming route over a socket. The id comes from the browser and names the
    /// history file, so one that is not a plain file name is refused.
    #[test]
    fn the_web_history_tab_lists_the_runs_the_editor_started() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let cmd = |name: &str, body: serde_json::Value| {
            let mut req = request("POST", &format!("/api/cmd/{name}"), Some("Bearer s3cret"));
            req.body = serde_json::to_vec(&body).unwrap();
            let reply = route_web(&req, &state);
            (reply.code(), serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap_or_default())
        };
        let earlier: duckle_duckdb_engine::RunRecord = serde_json::from_str(
            r#"{"at":"2026-01-01T00:00:00Z","status":"ok","duration_ms":1,"rows":0,"node_count":1,"trigger":"scheduled"}"#,
        )
        .unwrap();
        duckle_duckdb_engine::append_run_record(&ws, "p_7f3a", earlier).unwrap();
        let run = serde_json::json!({
            "pipeline": { "nodes": [], "edges": [] },
            "pipelineId": "p_7f3a",
            "pipelineName": "Orders nightly",
        });

        assert_eq!(cmd("run_pipeline", run.clone()).0, 200);

        let owner = state.console.identify(Some("Bearer s3cret"), None).expect("the owner signs in");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = serde_json::to_vec(&run).unwrap();
        std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let (mut stream, _) = listener.accept().unwrap();
                super::run_stream(&mut stream, &state, &owner, &body)
            });
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut conn, &mut text);
            server.join().unwrap().expect("the stream completes");
            assert!(text.contains("event: result"), "the streamed run did not finish: {text}");
        });

        let (code, listed) = cmd("run_history", serde_json::json!({ "workspacePath": "/elsewhere", "pipelineId": "p_7f3a" }));
        assert_eq!(code, 200, "{listed}");
        let triggers: Vec<&str> = listed
            .as_array()
            .expect("a list of runs")
            .iter()
            .map(|r| r["trigger"].as_str().unwrap_or_default())
            .collect();
        assert_eq!(triggers, ["web", "web", "scheduled"], "newest first, with both editor runs in it");

        assert_eq!(cmd("run_history", serde_json::json!({ "pipelineId": "../outside" })).0, 400);
        let mut escaping = run.clone();
        escaping["pipelineId"] = "../outside".into();
        cmd("run_pipeline", escaping);
        assert!(!ws.join("outside.json").exists(), "an id that is not a file name named a history file");
    }

    /// #372: the web editor's run-to-here asks for more preview rows for the node
    /// it is mapping, as the desktop's does, and gets them; the step above keeps 100.
    #[test]
    fn a_web_run_to_here_keeps_the_preview_rows_it_asked_for() {
        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        let mut csv_body = String::from("id\n");
        for i in 0..400 {
            csv_body.push_str(&format!("{i}\n"));
        }
        std::fs::write(ws.join("in.csv"), csv_body).unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from(bin),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let csv = ws.join("in.csv").to_string_lossy().replace('\\', "/");
        let run = serde_json::json!({
            "pipeline": {
                "nodes": [
                    { "id": "s", "position": { "x": 0, "y": 0 },
                      "data": { "label": "s", "componentId": "src.csv", "properties": { "path": csv, "hasHeader": true } } },
                    { "id": "f", "position": { "x": 0, "y": 0 },
                      "data": { "label": "f", "componentId": "xf.filter", "properties": { "predicate": "id >= 0" } } }
                ],
                "edges": [{ "id": "e", "source": "s", "target": "f" }]
            },
            "targetNodeId": "f",
            "previewRows": 250,
        });
        let owner = state.console.identify(Some("Bearer s3cret"), None).expect("the owner signs in");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = serde_json::to_vec(&run).unwrap();
        let text = std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let (mut stream, _) = listener.accept().unwrap();
                super::run_stream(&mut stream, &state, &owner, &body)
            });
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut conn, &mut text);
            server.join().unwrap().expect("the stream completes");
            text
        });
        let result: serde_json::Value = text
            .split("event: result\ndata: ")
            .nth(1)
            .and_then(|rest| serde_json::from_str(rest.lines().next().unwrap_or("")).ok())
            .unwrap_or_else(|| panic!("no result in the stream: {text}"));
        let rows = |id: &str| {
            result["preview"]
                .as_array()
                .and_then(|ps| ps.iter().find(|p| p["node_id"] == id))
                .and_then(|p| p["rows"].as_array())
                .map(Vec::len)
        };
        assert_eq!(result["status"], "ok", "{result}");
        assert_eq!(rows("f"), Some(250), "the mapped node keeps the rows asked for");
        assert_eq!(rows("s"), Some(100), "the step above it keeps the usual 100");
    }

    /// A breakpoint is for the person debugging in the editor, and the web editor
    /// runs through here, so a run started here stops at one. A scheduled run of
    /// the same file goes through the engine without asking, and runs on.
    #[test]
    fn a_web_editor_run_stops_at_a_breakpoint() {
        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        std::fs::write(ws.join("in.csv"), "id,amount\n1,5\n2,-3\n").unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from(bin),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let csv = ws.join("in.csv").to_string_lossy().replace('\\', "/");
        let out = ws.join("out.csv").to_string_lossy().replace('\\', "/");
        let run = serde_json::json!({
            "pipeline": {
                "nodes": [
                    { "id": "s", "position": { "x": 0, "y": 0 },
                      "data": { "label": "s", "componentId": "src.csv", "properties": { "path": csv, "hasHeader": true } } },
                    { "id": "k", "position": { "x": 0, "y": 0 },
                      "data": { "label": "k", "componentId": "snk.csv", "properties": { "path": out, "hasHeader": true } } }
                ],
                "edges": [{ "id": "e", "source": "s", "target": "k",
                            "data": { "connectionType": "main", "breakpoint": "amount < 0" } }]
            },
        });
        let owner = state.console.identify(Some("Bearer s3cret"), None).expect("the owner signs in");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = serde_json::to_vec(&run).unwrap();
        let text = std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let (mut stream, _) = listener.accept().unwrap();
                super::run_stream(&mut stream, &state, &owner, &body)
            });
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut conn, &mut text);
            server.join().unwrap().expect("the stream completes");
            text
        });
        let result: serde_json::Value = text
            .split("event: result\ndata: ")
            .nth(1)
            .and_then(|rest| serde_json::from_str(rest.lines().next().unwrap_or("")).ok())
            .unwrap_or_else(|| panic!("no result in the stream: {text}"));
        assert_eq!(result["status"], "stopped", "{result}");
        assert_eq!(result["stopped_at"]["edge_id"], "e", "{result}");
        assert!(!ws.join("out.csv").exists(), "the sink past the breakpoint was written");
    }

    /// An editor run, and so its saved state, was named after the pipeline's
    /// display name; the CLI, the console and both schedulers name it after its
    /// file. One pipeline kept two watermarks, and the Backfill panel showed the
    /// editor's only.
    #[test]
    fn an_editor_run_and_the_backfill_panel_keep_state_under_the_pipeline_file() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let cmd = |name: &str, body: serde_json::Value| {
            let mut req = request("POST", &format!("/api/cmd/{name}"), Some("Bearer s3cret"));
            req.body = serde_json::to_vec(&body).unwrap();
            let reply = route_web(&req, &state);
            (reply.code(), serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap_or_default())
        };
        let ask = |extra: serde_json::Value| {
            let mut body = serde_json::json!({ "pipelineId": "orders", "pipelineName": "Orders (nightly)" });
            body.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            body
        };
        let saved = |folder: &str| ws.join("state").join(folder).join("inc.json");
        std::fs::create_dir_all(saved("Orders _nightly_").parent().unwrap()).unwrap();
        std::fs::write(saved("Orders _nightly_"), r#"{"value":"500","type":"BIGINT"}"#).unwrap();

        // The panel shows what the editor saved, now kept under the file's name.
        let (code, listed) = cmd("watermark_list", ask(serde_json::json!({})));
        assert_eq!(code, 200, "{listed}");
        assert_eq!(listed[0]["value"], "500", "{listed}");
        assert!(saved("orders").exists() && !saved("Orders _nightly_").exists());
        let set = ask(serde_json::json!({ "nodeId": "inc", "kind": "incremental", "value": "450", "valueType": "BIGINT" }));
        assert_eq!(cmd("watermark_set", set).0, 200);
        assert!(std::fs::read_to_string(saved("orders")).unwrap().contains("450"));

        // Both ways the editor runs a pipeline run it under the same name.
        let run = ask(serde_json::json!({ "pipeline": { "nodes": [], "edges": [] } }));
        assert_eq!(cmd("run_pipeline", run.clone()).0, 200);
        let owner = state.console.identify(Some("Bearer s3cret"), None).expect("the owner signs in");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = serde_json::to_vec(&run).unwrap();
        std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let (mut stream, _) = listener.accept().unwrap();
                super::run_stream(&mut stream, &state, &owner, &body)
            });
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut conn, &mut text);
            server.join().unwrap().expect("the stream completes");
        });
        let names: Vec<String> = std::fs::read_dir(duckle_duckdb_engine::retry::dir(&ws))
            .expect("the runs left receipts")
            .flatten()
            .map(|r| {
                let receipt: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(r.path()).unwrap()).unwrap();
                receipt["pipeline_name"].as_str().or(receipt["pipelineName"].as_str()).unwrap_or_default().to_string()
            })
            .collect();
        assert_eq!(names, ["orders", "orders"]);
    }

    /// The web editor's Schedules dialog reads and writes the workspace's real
    /// schedule store.
    ///
    /// The dialog's commands had no web implementation, and the web shim turns a
    /// missing command into an empty answer: the list always read "No schedules
    /// yet" while schedules.json held some, and a saved schedule was dropped with
    /// the dialog closing as if it had worked. Saving goes through the same rules
    /// as the desktop scheduler, so a bad expression is refused and a re-save
    /// keeps the run history the store already had.
    #[test]
    fn the_web_schedules_dialog_uses_the_workspace_store() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let cmd = |name: &str, body: serde_json::Value| {
            let mut req = request("POST", &format!("/api/cmd/{name}"), Some("Bearer s3cret"));
            req.body = serde_json::to_vec(&body).unwrap();
            let reply = route_web(&req, &state);
            (reply.code(), serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap_or_default())
        };
        let nightly = serde_json::json!({
            "id": "", "pipeline_id": "orders", "name": "Nightly", "enabled": true,
            "kind": { "type": "cron", "expr": "0 0 3 * * *" }, "timezone": "Europe/Brussels"
        });

        let (code, saved) = cmd("schedule_upsert", serde_json::json!({ "schedule": nightly }));
        assert_eq!(code, 200, "{saved}");
        let id = saved["id"].as_str().expect("a saved schedule gets an id").to_string();
        assert!(!id.is_empty());

        let (code, list) = cmd("schedule_list", serde_json::json!({}));
        assert_eq!(code, 200, "{list}");
        assert_eq!(list.as_array().map(Vec::len), Some(1), "the saved schedule is not listed: {list}");
        assert_eq!(list[0]["timezone"], "Europe/Brussels");

        // A run recorded by whoever fires it survives a re-save from the dialog.
        duckle_duckdb_engine::schedules::update(&ws, |l| l[0].last_run_status = Some("ok".into())).unwrap();
        let mut renamed = list[0].clone();
        renamed["name"] = "Nightly load".into();
        renamed.as_object_mut().unwrap().remove("last_run_status");
        assert_eq!(cmd("schedule_upsert", serde_json::json!({ "schedule": renamed })).0, 200);
        let stored = &duckle_duckdb_engine::schedules::load(&ws).unwrap()[0];
        assert_eq!(stored.name, "Nightly load");
        assert_eq!(stored.last_run_status.as_deref(), Some("ok"), "the re-save wiped the run history");

        let mut broken = nightly.clone();
        broken["kind"]["expr"] = "not a cron".into();
        assert_eq!(cmd("schedule_upsert", serde_json::json!({ "schedule": broken })).0, 400);
        assert_eq!(duckle_duckdb_engine::schedules::load(&ws).unwrap().len(), 1, "a refused save was stored");

        assert_eq!(cmd("schedule_delete", serde_json::json!({ "id": id })).0, 200);
        assert!(duckle_duckdb_engine::schedules::load(&ws).unwrap().is_empty(), "delete left the schedule");
    }

    /// The web editor's Stop button stops the run it started, and only that.
    ///
    /// Stop did nothing in the web edition: the browser never asked the server,
    /// and the server kept no handle on a run it could cancel, so the run went on
    /// and still wrote its sinks. Driven through the real streaming route over a
    /// socket. The run waits five seconds before its sink, and the Stop is sent
    /// as soon as the run is registered, so a sink file means Stop did nothing.
    #[test]
    fn the_web_stop_button_cancels_the_run_its_caller_started() {
        let Ok(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN") else {
            eprintln!("skipped: needs DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        std::fs::write(ws.join("in.csv"), "id\n1\n2\n").unwrap();
        let out = ws.join("out.csv");
        let state = std::sync::Arc::new(WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from(duckdb),
            dist: ws.clone(),
            host: "127.0.0.1".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        });
        let owner = state.console.identify(Some("Bearer s3cret"), None).expect("the owner signs in");
        let bob = state.console.create_account("bob", console_auth::Role::Operator).unwrap();

        let pipeline = serde_json::json!({
            "pipelineName": "stoppable",
            "pipeline": {
                "nodes": [
                    { "id": "s", "position": {"x":0,"y":0}, "data": { "label": "in", "componentId": "src.csv",
                      "properties": { "path": ws.join("in.csv").to_string_lossy(), "hasHeader": true } } },
                    { "id": "w", "position": {"x":0,"y":0}, "data": { "label": "wait", "componentId": "ctl.wait",
                      "properties": { "duration": 5000, "unit": "ms" } } },
                    { "id": "k", "position": {"x":0,"y":0}, "data": { "label": "out", "componentId": "snk.csv",
                      "properties": { "path": out.to_string_lossy(), "hasHeader": true } } }
                ],
                "edges": [
                    { "id": "e1", "source": "s", "target": "w", "data": { "connectionType": "main" } },
                    { "id": "e2", "source": "w", "target": "k", "data": { "connectionType": "main" } }
                ]
            }
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server_state = state.clone();
        let body = serde_json::to_vec(&pipeline).unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            super::run_stream(&mut stream, &server_state, &owner, &body)
        });
        let client = std::thread::spawn(move || {
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut conn, &mut text);
            text
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while state.editor_runs.runs.lock().unwrap().is_empty() {
            assert!(std::time::Instant::now() < deadline, "the run never started");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let stop = |bearer: &str| {
            let mut req = request("POST", "/api/cmd/cancel_pipeline", Some(bearer));
            req.body = b"{}".to_vec();
            let reply = route_web(&req, &state);
            assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
            serde_json::from_slice::<serde_json::Value>(&reply.body).unwrap()["cancelled"].clone()
        };
        assert_eq!(stop(&format!("Bearer {bob}")), 0, "another person's Stop must not end this run");
        assert_eq!(stop("Bearer s3cret"), 1, "the owner's Stop must reach the run");

        server.join().unwrap().expect("the stream completes");
        let events = client.join().unwrap();
        assert!(events.contains("\"status\":\"cancelled\""), "the run did not stop: {events}");
        assert!(!out.exists(), "a stopped run still wrote its sink");
        assert!(state.editor_runs.runs.lock().unwrap().is_empty(), "a finished run stayed registered");
    }

    /// A --token caller is an admin, so this proves the role gate rather than the token
    /// gate: an unknown route falls to admin and a viewer must not reach it.
    #[test]
    fn a_role_that_is_not_enough_is_refused_not_admitted() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        {
            let store = crate::auth_store::AuthStore::open(&ws).unwrap();
            store.create_api_key("dashboard", console_auth::Role::Viewer, None).unwrap();
        }
        let state = guarded_state(&ws);
        let key = {
            let store = crate::auth_store::AuthStore::open(&ws).unwrap();
            store.create_api_key("dash2", console_auth::Role::Viewer, None).unwrap()
        };

        let viewer = format!("Bearer {key}");
        assert_eq!(
            route_console(&request("GET", "/api/catalog", Some(&viewer)), &state).code(),
            200,
            "a viewer may read the catalog"
        );
        let refused = route_console(&request("POST", "/api/deploy", Some(&viewer)), &state);
        assert_eq!(refused.code(), 403, "a viewer must not deploy");

        // The shape of the refusal, not just its code. `docs/current/ci-and-orchestration.md`
        // tells people writing a CI step that a mis-scoped key comes back as
        // `{"error": "..."}`, and a pipeline that reads it with `jq -r .error` breaks
        // silently if this ever becomes plain text. The console has both kinds of refusal
        // in it - the cross-origin guard answers text/plain - so which one this route uses
        // is worth holding still.
        assert_eq!(
            refused.content_type, "application/json",
            "a documented JSON refusal became {}",
            refused.content_type
        );
        let body: serde_json::Value =
            serde_json::from_slice(&refused.body).expect("a 403 body must parse as JSON");
        assert_eq!(
            body["error"], "this needs the admin role; you have viewer",
            "the refusal must say which role is needed and which one the caller has"
        );
    }

    /// An orchestrator has to be able to ask whether the process is alive without holding
    /// a credential. Every route requiring one meant a Kubernetes HTTP probe got 401 and
    /// the pod was reported unhealthy for as long as it ran.
    #[test]
    fn liveness_can_be_checked_without_signing_in() {
        assert!(is_public_route("GET", HEALTH_PATH));
    }

    /// The other half, and the more important one: opening a hole for probes must not open
    /// one for anything else.
        /// The console's ENTIRE unauthenticated surface, asserted as an exact set.
    ///
    /// `nothing_else_is_reachable_without_signing_in` below is a denylist: it
    /// proves a handful of named routes are not public. It cannot notice a
    /// route being ADDED to PUBLIC_ROUTES, which is the change that actually
    /// costs something - and the one most likely to be made in passing, while
    /// making a probe or a callback work.
    ///
    /// So this asserts the whole list. An eighth entry fails here, and whoever
    /// adds it has to come to this test and say what it is and why it cannot
    /// hold a credential.
    #[test]
    fn the_unauthenticated_surface_is_exactly_these_seven_routes() {
        let mut got: Vec<String> =
            super::PUBLIC_ROUTES.iter().map(|(m, p)| format!("{m} {p}")).collect();
        got.sort();
        let mut want = vec![
            // Signing in cannot require being signed in.
            "POST /api/session".to_string(),
            format!("GET {}", OIDC_LOGIN_PATH),
            format!("GET {}", OIDC_CALLBACK_PATH),
            // An orchestrator probe holds no credential, and a probe that 401s
            // gets the pod killed and restarted forever.
            format!("GET {}", super::HEALTH_PATH),
            format!("GET {}", super::READY_PATH),
            // Claiming a server nobody administers yet. Refused once claimed.
            format!("GET {}", super::SETUP_PATH),
            format!("POST {}", super::SETUP_CLAIM_PATH),
        ];
        want.sort();
        assert_eq!(got, want, "the unauthenticated surface changed");
    }

    #[test]
    fn nothing_else_is_reachable_without_signing_in() {
        for (method, path) in [
            ("GET", "/"),
            ("GET", "/api/pipeline"),
            ("GET", "/api/catalog"),
            ("GET", "/api/audit"),
            ("POST", "/api/run"),
            ("POST", "/api/schedule"),
            ("DELETE", "/api/session"),
            ("GET", "/healthz/../api/audit"),
            ("POST", HEALTH_PATH),
        ] {
            assert!(
                !is_public_route(method, path),
                "{method} {path} must require a credential"
            );
        }
    }

    /// Deployed from the published image the entrypoint is the editor, so an operator who
    /// has armed schedules and sees nothing fire gets no error to explain it. Naming the
    /// count is the difference between a note and a warning worth acting on.
    #[test]
    fn armed_schedules_are_named_when_the_editor_will_not_run_them() {
        let n = scheduler_notice(3);
        assert!(n.contains("3"), "the count must appear: {n}");
        assert!(n.contains("NOT run"), "it must say they will not run: {n}");
        assert!(n.contains("serve"), "it must say what to run instead: {n}");
    }

    /// With nothing armed there is nothing to alarm anyone about, but the difference
    /// between the two modes is still worth stating once.
    #[test]
    fn an_empty_workspace_gets_a_note_rather_than_a_warning() {
        let n = scheduler_notice(0);
        assert!(!n.contains("WARNING"), "nothing is at risk yet: {n}");
        assert!(n.contains("serve"), "it must still say which mode schedules: {n}");
    }

    /// The console and the desktop app now keep one store, so a schedule saved
    /// here has to be a record the desktop reads, in the file the desktop reads.
    /// Before this, the console wrote `panel-schedules.json` and the desktop
    /// never saw it, which is why the same pipeline could end up scheduled twice.
    #[test]
    fn a_console_save_lands_in_the_store_the_desktop_reads() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();

        save_schedule_at(
            ws,
            &serde_json::json!({ "id": "nightly-load", "enabled": true, "intervalSeconds": 90 }),
        )
        .expect("save");

        let list = schedules::load(ws).expect("the desktop can read it");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].pipeline_id, "nightly-load");
        assert!(list[0].enabled);
        // 90 seconds, not "1 minute" or "0 minutes": the console works in the
        // same units the desktop editor offers, so an interval survives a save
        // from either side unchanged.
        assert!(
            matches!(list[0].kind, ScheduleKind::Interval { seconds: 90 }),
            "interval was not stored exactly: {:?}",
            list[0].kind
        );

        // Saving again edits that record rather than adding a second one, so a
        // pipeline cannot accumulate duplicate schedules by being saved twice.
        save_schedule_at(
            ws,
            &serde_json::json!({ "id": "nightly-load", "enabled": false, "cron": "0 9 * * 1" }),
        )
        .expect("second save");
        let list = schedules::load(ws).expect("still readable");
        assert_eq!(list.len(), 1, "a second save duplicated the schedule");
        assert!(!list[0].enabled);
        assert!(matches!(&list[0].kind, ScheduleKind::Cron { expr } if expr == "0 9 * * 1"));
    }

    #[test]
    fn an_enabled_schedule_with_no_cron_and_no_interval_is_refused() {
        // The console's interval box left empty posts intervalSeconds: 0. The
        // runner skips such a schedule, but the desktop scheduler computes
        // `now + 0s` as the next run and fires it on every tick, forever.
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        let err = save_schedule_at(
            ws,
            &serde_json::json!({ "id": "nightly-load", "enabled": true, "intervalSeconds": 0 }),
        )
        .expect_err("an enabled schedule with no trigger must be refused");
        assert!(err.contains("greater than zero"), "unhelpful message: {err}");

        // Disabling it is fine - that is how the console turns a schedule off.
        save_schedule_at(
            ws,
            &serde_json::json!({ "id": "nightly-load", "enabled": false, "intervalSeconds": 0 }),
        )
        .expect("a disabled schedule needs no trigger");
    }

    #[test]
    fn the_pipeline_reader_refuses_anything_that_is_not_a_pipeline() {
        // This route is rated for viewers, and the workspace also holds the
        // console account hashes and the connection files. Confining to the
        // workspace was the only check, so "any JSON under the workspace" was
        // readable by the lowest role there is.
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        // A saved connection: same workspace, same "it is JSON" shape, and it
        // holds an encrypted credential payload. (The account file makes the
        // same point but Console::configure rightly refuses to start against a
        // fabricated Argon2 hash, so this is the cleaner fixture.)
        std::fs::create_dir_all(ws.join("connections")).unwrap();
        std::fs::write(
            ws.join("connections").join("prod-db.json"),
            serde_json::json!({ "name": "prod", "payload": "<ciphertext>" }).to_string(),
        )
        .unwrap();
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(
            ws.join("pipelines").join("real.json"),
            serde_json::json!({ "name": "real", "nodes": [], "edges": [] }).to_string(),
        )
        .unwrap();

        // The server canonicalises the workspace at startup, and
        // resolve_in_workspace compares canonical paths - on Windows that means
        // a \?\ prefix on both sides or neither. A test holding the raw
        // temp path would fail every lookup for the wrong reason.
        let ws_canon = ws.canonicalize().unwrap();
        let state = State {
            workspace: ws_canon.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            running: Mutex::new(std::collections::HashSet::new()),
            runs: Mutex::new(std::collections::HashMap::new()),
            console: console_auth::Console::configure(&ws_canon, "127.0.0.1", None).unwrap(),
            host: "127.0.0.1".into(),
            tick_interval: std::time::Duration::from_secs(15),
            oidc: None,
            oidc_endpoints: Mutex::new(None),
            oidc_logins: Mutex::new(Default::default()),
            unrecorded_deliveries: Mutex::new(Default::default()),
            scheduler_heartbeat: std::sync::atomic::AtomicU64::new(crate::serve::unix_millis()),
        };

        let leaked = read_pipeline_file(&state, "connections/prod-db.json");
        assert!(leaked.is_err(), "a stored connection was readable through the pipeline route");
        assert!(read_pipeline_file(&state, "pipelines/real.json").is_ok(), "a real pipeline still reads");
    }

    /// An install that already had console schedules must keep firing across
    /// the move to the shared store, and must not gain a duplicate for a
    /// pipeline the desktop app had already scheduled.
    #[test]
    fn the_old_console_store_is_carried_over_without_duplicating() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();

        // The desktop already schedules one of these two pipelines.
        save_schedule_at(
            ws,
            &serde_json::json!({ "id": "already-known", "enabled": true, "intervalSeconds": 600 }),
        )
        .unwrap();

        std::fs::write(
            ws.join("panel-schedules.json"),
            serde_json::json!({
                "already-known": { "enabled": true, "intervalMinutes": 5, "cron": "" },
                "console-only": { "enabled": true, "intervalMinutes": 15, "cron": "" },
                "never-configured": { "enabled": false, "intervalMinutes": 0, "cron": "" },
            })
            .to_string(),
        )
        .unwrap();

        migrate_legacy_schedules(ws);

        let list = schedules::load(ws).unwrap();
        let ids: std::collections::HashSet<&str> =
            list.iter().map(|s| s.pipeline_id.as_str()).collect();
        assert!(ids.contains("console-only"), "a console schedule was lost");
        assert!(
            !ids.contains("never-configured"),
            "an entry with no cron and no interval was imported as a schedule"
        );
        assert_eq!(
            list.iter().filter(|s| s.pipeline_id == "already-known").count(),
            1,
            "the pipeline the desktop already scheduled gained a duplicate"
        );
        // ...and it kept the desktop's value rather than the console's 5 minutes.
        let known = list.iter().find(|s| s.pipeline_id == "already-known").unwrap();
        assert!(matches!(known.kind, ScheduleKind::Interval { seconds: 600 }));

        // Running again is a no-op, so a restart does not re-import.
        migrate_legacy_schedules(ws);
        assert_eq!(schedules::load(ws).unwrap().len(), list.len(), "re-imported on restart");
    }

    /// `serve` and `web` reconcile at startup through one function, and it must
    /// leave another process's live run alone.
    ///
    /// Both used to pass "only this process is alive", so starting either one -
    /// including the desktop opening its web panel on the same workspace -
    /// declared every other live run interrupted. The other runner here is a
    /// real, different process.
    #[test]
    fn startup_reconcile_leaves_another_processes_live_run_alone() {
        use duckle_duckdb_engine::retry;
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();

        #[cfg(windows)]
        let mut other = std::process::Command::new("cmd")
            .args(["/C", "ping", "-n", "60", "127.0.0.1"])
            .stdout(std::process::Stdio::null())
            .spawn()
            .expect("spawn the other runner");
        #[cfg(unix)]
        let mut other = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .expect("spawn the other runner");

        retry::begin(ws, "run-live", "manual", "daily", "/p.json", "hash", None);
        let mut r = retry::load(ws, "run-live").unwrap();
        r.pid = Some(other.id());
        retry::write(ws, &r).unwrap();
        // Standing in for a runner from before witnesses, so the pid is what answers.
        duckle_duckdb_engine::runlock::release_started("run-live");

        super::reconcile_at_startup(ws);
        assert_eq!(
            retry::load(ws, "run-live").unwrap().state,
            retry::RUNNING,
            "starting serve declared another process's live run interrupted"
        );

        other.kill().expect("kill the other runner");
        other.wait().expect("reap it");
        super::reconcile_at_startup(ws);
        assert_eq!(
            retry::load(ws, "run-live").unwrap().state,
            retry::INTERRUPTED,
            "a run whose process has gone was not reclaimed"
        );
    }

    #[test]
    fn normalize_cron_pads_five_fields_and_validates() {
        // A standard 5-field cron gets a "0 " seconds field prepended so the
        // `cron` crate (which wants 6/7 fields) accepts it, and the result parses.
        //
        // And its weekday is translated. This used to assert "0 0 9 * * 1", which
        // is the string the old code produced and a SUNDAY to the crate - the test
        // checked the text and never the day, so it held the bug in place. Crontab
        // 1 is Monday; the crate's Monday is 2.
        let five = normalize_cron("0 9 * * 1").expect("5-field accepted");
        assert_eq!(five, "0 0 9 * * 2");
        assert!(five.parse::<cron::Schedule>().is_ok(), "padded expr parses");
        // A 6-field expression passes through unchanged and parses.
        let six = normalize_cron("*/30 * * * * *").expect("6-field accepted");
        assert_eq!(six, "*/30 * * * * *");
        assert!(six.parse::<cron::Schedule>().is_ok());
        // Sunday as crontab writes it. serve validated with its own copy of this
        // function, which left the 0 alone, and the crate refuses a weekday 0 -
        // so the console turned away a valid schedule the evaluator would run.
        let sunday = normalize_cron("0 9 * * 0").expect("5-field accepted");
        assert!(
            sunday.parse::<cron::Schedule>().is_ok(),
            "0 is Sunday in crontab and the console must accept it: {sunday}"
        );
        // Garbage / wrong field counts are rejected (never fire silently).
        assert!(normalize_cron("not a cron").is_none());
        assert!(normalize_cron("* * *").is_none());
        assert!(normalize_cron("").is_none());
    }

    /// The web editor must encrypt connection secrets exactly like the desktop.
    ///
    /// This drives `connection_secret_cmd`, the same function the HTTP handler
    /// calls, so reverting that handler to the old echo-the-payload-back
    /// behaviour fails here. The assertion that matters is the negative one:
    /// the stored form must NOT contain the password. A round-trip assertion
    /// alone would have passed against the broken pass-through, because
    /// echoing a payload round-trips perfectly.
    #[test]
    fn web_editor_encrypts_connection_secrets() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        let body = serde_json::to_vec(&serde_json::json!({
            "payloadJson": r#"{"host":"db.internal","user":"reporting","password":"hunter2"}"#
        }))
        .unwrap();

        let stored = connection_secret_cmd(ws, "connection_encrypt_payload", &body).expect("encrypts");
        assert!(
            !stored.contains("hunter2"),
            "password reached disk in clear text: {stored}"
        );
        // Version-agnostic: the test cares THAT the value is sealed, not which
        // format version sealed it.
        assert!(
            duckle_secrets::is_encrypted(
                stored.split('"').find(|s| duckle_secrets::is_encrypted(s)).unwrap_or("")
            ),
            "no ciphertext marker: {stored}"
        );
        // Non-secret fields stay readable so the connection list still renders.
        assert!(stored.contains("db.internal"), "host should not be encrypted");

        let back_body =
            serde_json::to_vec(&serde_json::json!({ "payloadJson": stored })).unwrap();
        let back = connection_secret_cmd(ws, "connection_decrypt_payload", &back_body)
            .expect("decrypts");
        assert!(back.contains("hunter2"), "did not survive the round trip");
    }

    /// A workspace written before this fix holds plaintext. Opening it must
    /// keep working rather than erroring, which is why the decrypt side is
    /// deliberately lenient.
    #[test]
    fn web_editor_still_opens_legacy_plaintext_connections() {
        let tmp = tempfile::tempdir().unwrap();
        let body = serde_json::to_vec(&serde_json::json!({
            "payloadJson": r#"{"host":"db.internal","password":"hunter2"}"#
        }))
        .unwrap();
        let back = connection_secret_cmd(tmp.path(), "connection_decrypt_payload", &body)
            .expect("lenient");
        assert!(back.contains("hunter2"), "legacy plaintext must still load");
    }

    /// Editing a cron expression has to take effect before the old one fires.
    ///
    /// The armed occurrence was keyed by schedule id alone, so an edit changed
    /// nothing until the OLD occurrence came round. A schedule moved from
    /// 03:00 to 09:00 skipped 09:00 entirely and then fired at 03:00 the next
    /// morning: not merely late, but firing at the one time it had just been
    /// moved away from.
    #[test]
    fn an_edited_cron_expression_is_armed_from_the_new_one() {
        use chrono::{Datelike, TimeZone, Timelike};
        use duckle_duckdb_engine::cronzone::Exclusions;
        // A fixed zone, so the test reads the same clock wherever it runs. UTC
        // is the honest choice now the decision is made in UTC.
        let zone = duckle_duckdb_engine::cronzone::resolve_zone(Some("UTC")).unwrap();
        let none = Exclusions::default();
        let at = |h: u32, m: u32| {
            chrono::Utc.with_ymd_and_hms(2026, 8, 15, h, m, 0).single().expect("one instant")
        };

        // 03:00 daily, first seen at 08:00: arm tomorrow, do not fire.
        let (fire, armed) = cron_decision(None, "0 3 * * *", &zone, &none, at(8, 0));
        assert!(!fire, "a schedule fired the moment it was first seen");
        let armed = armed.expect("nothing was armed");
        assert_eq!(armed.0, "0 3 * * *");
        assert_eq!(armed.1.hour(), 3, "armed at the wrong hour");

        // Now it is edited to 09:00. The next tick must re-arm from the NEW
        // expression rather than keep waiting for tomorrow's 03:00.
        let (fire, rearmed) = cron_decision(Some(&armed), "0 9 * * *", &zone, &none, at(8, 0));
        assert!(!fire, "the edit itself fired a run");
        let rearmed = rearmed.expect("nothing was armed after the edit");
        assert_eq!(rearmed.0, "0 9 * * *", "still armed by the old expression");
        assert_eq!(rearmed.1.hour(), 9, "did not re-arm from the edited expression");
        assert_eq!(rearmed.1.day(), 15, "the edit was pushed to tomorrow");

        // And at 09:00 it fires, then arms the following day.
        let (fire, next) = cron_decision(Some(&rearmed), "0 9 * * *", &zone, &none, at(9, 0));
        assert!(fire, "the edited schedule did not fire at its new time");
        let next = next.expect("nothing was armed after firing");
        assert_eq!(next.1.day(), 16, "re-armed on the same day, so it would fire twice");

        // An unchanged expression that is not due yet is left exactly alone,
        // or the occurrence would be pushed away on every tick and never come.
        let (fire, held) = cron_decision(Some(&next), "0 9 * * *", &zone, &none, at(9, 1));
        assert!(!fire);
        assert_eq!(held.unwrap().1, next.1, "an armed occurrence was moved by a tick");
    }

    /// The first thing an unauthenticated caller reaches must be bounded.
    ///
    /// `read_request` runs before anyone is identified, on a thread spawned per
    /// connection with no ceiling. It had no read deadline, so one byte and
    /// silence parked that thread for the life of the process, and it believed
    /// whatever Content-Length it was handed, so a declared body was buffered
    /// whole before anything looked at who was asking.
    #[test]
    fn an_unidentified_caller_cannot_park_a_thread_or_name_its_own_body_size() {
        use std::io::Write;
        use std::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // An outsized Content-Length is refused before a byte of it is read.
        let sender = std::thread::spawn(move || {
            let mut c = TcpStream::connect(addr).unwrap();
            let _ = write!(
                c,
                "POST /api/run HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
                MAX_BODY + 1
            );
            // Deliberately never sends the body: the refusal must not depend
            // on the caller actually delivering what it claimed.
            std::thread::sleep(std::time::Duration::from_millis(200));
        });
        let (mut server, _) = listener.accept().unwrap();
        let err = match read_request(&mut server) {
            Err(e) => e,
            Ok(_) => panic!("an unbounded body was accepted"),
        };
        assert!(err.contains("too large"), "wrong refusal: {err}");
        sender.join().unwrap();

        // And an ordinary request leaves the socket with a deadline on it, so
        // no later read on this connection can block forever either.
        let sender = std::thread::spawn(move || {
            let mut c = TcpStream::connect(addr).unwrap();
            let _ = write!(c, "GET /api/summary HTTP/1.1\r\nHost: x\r\n\r\n");
            std::thread::sleep(std::time::Duration::from_millis(200));
        });
        let (mut server, _) = listener.accept().unwrap();
        let req = read_request(&mut server).expect("an ordinary request was refused");
        assert_eq!(req.path, "/api/summary");
        assert!(
            server.read_timeout().unwrap().is_some(),
            "the connection has no read deadline, so a stalled caller pins the thread"
        );
        sender.join().unwrap();
    }

    /// Both start paths refuse a credential that was supplied and is empty.
    ///
    /// `DUCKLE_CONSOLE_TOKEN=` is what an unresolved secret reference looks
    /// like: the deployment believes it passed a credential, the variable
    /// exists, and its value is the empty string. `serve` refuses to start on
    /// that, and says why. `web` filtered it away instead and carried on as
    /// though nothing had been supplied - so on a first deployment the same
    /// misconfiguration left an administrator claim window open rather than
    /// stopping, on the path that is the published image's ENTRYPOINT.
    ///
    /// Read from the source because both paths bind a socket before the
    /// decision is observable, and counted rather than merely searched for, so
    /// it cannot pass by matching nothing. The needle is built from pieces so
    /// it cannot match itself in this file.
    #[test]
    fn both_server_paths_refuse_a_supplied_but_empty_console_credential() {
        let src = include_str!("serve.rs");
        let needle = format!("{}(args.token.clone()", "supplied_console_token");
        let calls = src.matches(needle.as_str()).count();
        assert_eq!(
            calls, 2,
            "serve and web must answer an empty credential the same way and from one \
             place; found {calls} call(s)"
        );
    }

    /// The rule itself: absent is a choice, empty is a mistake.
    #[test]
    fn an_empty_console_credential_is_a_misconfiguration_not_an_absence() {
        assert_eq!(super::supplied_console_token(None, None), Ok(None), "nothing supplied");
        assert_eq!(
            super::supplied_console_token(None, Some("s3cret".into())),
            Ok(Some("s3cret".into())),
            "the environment carries it"
        );
        assert_eq!(
            super::supplied_console_token(Some("arg".into()), Some("env".into())),
            Ok(Some("arg".into())),
            "an explicit argument wins"
        );
        for empty in ["", "   ", "\t"] {
            assert!(
                super::supplied_console_token(None, Some(empty.into())).is_err(),
                "an unresolved secret reference ({empty:?}) must refuse, not downgrade"
            );
            assert!(
                super::supplied_console_token(Some(empty.into()), None).is_err(),
                "and the same through --token ({empty:?})"
            );
        }
    }

    /// #295: a killed process must not strand a backfill forever.
    ///
    /// A slice left `running` is not claimable - only `requested` is - and
    /// `retry` moves only `failed` and `interrupted`, so nothing could ever
    /// pick it up and the backfill was stuck for good. `backfill::reconcile`
    /// existed for exactly this and had NO production caller anywhere in the
    /// repo; its twin for run receipts was called here twice.
    ///
    /// Read from the source because the symptom is invisible until someone
    /// kills a backfill and tries to resume it days later. Both start paths go
    /// through one startup reconcile, so the check is that both call it and that
    /// it reconciles backfills and run receipts. The needles are built from
    /// pieces so they cannot match themselves in this file.
    #[test]
    fn a_killed_backfill_is_reconciled_when_the_server_starts() {
        let src = include_str!("serve.rs");
        let startup = format!("{}(&workspace);", "reconcile_at_startup");
        let calls = src
            .lines()
            .map(str::trim_start)
            .filter(|l| l.starts_with(&startup))
            .count();
        assert!(
            calls >= 2,
            "the startup reconcile runs at {calls} of the two server start paths, so a \
             backfill killed mid-run stays stuck in `running` and can never be retried"
        );
        // Both reconcilers live in the engine's shared recovery, whose own test
        // proves it reclaims receipts and backfill slices by running them.
        assert!(
            src.contains(&format!("recovery::{}(workspace", "reclaim_abandoned")),
            "runs and backfill slices are no longer reconciled at startup"
        );
    }

    /// A replication definition holds connection details, and a reset or a
    /// remove throws away what a task captured: in the editor, as on the
    /// console, those two are an administrator's. Reading and controlling a
    /// task are an operator's.
    #[test]
    fn only_an_administrator_can_save_or_destroy_a_replication_task() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let operator = {
            let store = crate::auth_store::AuthStore::open(&ws).unwrap();
            format!("Bearer {}", store.create_api_key("op", console_auth::Role::Operator, None).unwrap())
        };
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(Default::default())),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let ask = |auth: &str, cmd: &str, body: serde_json::Value| {
            let mut req = request("POST", &format!("/api/cmd/{cmd}"), Some(auth));
            req.body = serde_json::to_vec(&body).unwrap();
            route_web(&req, &state)
        };
        let definition = serde_json::json!({ "definition": {
            "name": "orders",
            "source": { "componentId": "src.postgres", "properties": {}, "tables": ["public.orders"] },
            "targets": [{ "name": "eu", "componentId": "snk.duckdb", "properties": { "database": "eu.duckdb" } }]
        }});
        let saved_file = ws.join("replications").join("orders.json");

        assert_eq!(ask(&operator, "replication_save", definition.clone()).code(), 403, "an operator wrote a definition");
        assert!(!saved_file.exists());
        let saved = ask("Bearer s3cret", "replication_save", definition);
        assert_eq!(saved.code(), 200, "{}", String::from_utf8_lossy(&saved.body));
        assert!(saved_file.exists());

        let listed = ask(&operator, "replication_list", serde_json::json!({}));
        assert_eq!(listed.code(), 200, "{}", String::from_utf8_lossy(&listed.body));
        let tasks: serde_json::Value = serde_json::from_slice(&listed.body).unwrap();
        assert_eq!(tasks[0]["name"], "orders", "{tasks}");
        let stop = ask(&operator, "replication_control", serde_json::json!({ "task": "orders", "action": "stop" }));
        assert_eq!(stop.code(), 200, "an operator controls a task: {}", String::from_utf8_lossy(&stop.body));

        let remove = serde_json::json!({ "task": "orders", "action": "remove" });
        assert_eq!(ask(&operator, "replication_destroy", remove).code(), 403, "an operator removed a task");
        assert!(saved_file.exists());
    }

}

#[cfg(test)]
mod freshness_tick {
    /// #304 asks for freshness to be evaluated "periodically in the
    /// server/scheduler, not only at the end of a run", and the module that
    /// does the evaluating had exactly one caller in the whole repo: a CLI
    /// subcommand. So the feature existed as a computation nobody performed -
    /// an SLA that only holds while an operator remembers to ask about it is
    /// not one.
    ///
    /// Read from the source because the symptom is silence: nothing fails, no
    /// alert arrives, and the asset that went stale looks exactly like the ones
    /// that did not. Needles are built from pieces so they cannot match
    /// themselves in this file.
    #[test]
    fn the_server_judges_freshness_on_a_clock() {
        let src = include_str!("serve.rs");
        let call = format!("sla::{}(", "check_and_alert");
        assert!(
            src.contains(&call),
            "the server never evaluates freshness, so a declared SLA is only checked when \
             someone runs the CLI by hand"
        );
        // And on its own cadence rather than every scheduler tick, which would
        // read run history for every asset several times a minute to learn
        // nothing.
        assert!(
            src.contains("FRESHNESS_EVERY"),
            "freshness is evaluated without a cadence of its own"
        );
        // Alerting is what makes it visible; evaluating and discarding would be
        // the same silence with more CPU.
        assert!(
            src.contains("past their freshness limit"),
            "a stale asset is found and then not reported anywhere"
        );
    }
}

/// #325: what a publication-triggered run is actually given.
#[cfg(test)]
mod delivery_parameters {
    use super::*;
    use duckle_duckdb_engine::materialize::Event;
    use duckle_duckdb_engine::subscribe::{Delivery, DeliveryState};

    fn day_partitioned(declares: &str) -> String {
        format!(
            r#"{{"partition":{{"type":"time","cadence":"day","timezone":"UTC"}},
                "parameters":{{{declares}}},"nodes":[],"edges":[]}}"#
        )
    }

    fn event() -> Event {
        Event {
            event_id: "mat-1".into(),
            pipeline_id: "producer".into(),
            run_id: Some("run-7".into()),
            release_id: None,
            partition_key: Some("2026-09-03".into()),
            trigger: "scheduled".into(),
            committed_at: "2026-09-03T04:00:00Z".into(),
            assets: vec!["/data/a.parquet".into()],
        }
    }

    fn delivery(params: &[(&str, &str)]) -> Delivery {
        Delivery {
            delivery_id: "dlv-1".into(),
            subscription_id: "s1".into(),
            event_id: "mat-1".into(),
            pipeline_id: "consumer".into(),
            state: DeliveryState::Pending,
            attempts: 0,
            last_error: None,
            run_id: None,
            at: "2026-09-03T05:00:00Z".into(),
            parameters: params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            parameter_error: None,
        }
    }

    /// Builds a workspace with a producer and a consumer, and returns what
    /// `delivery_params` would hand the consumer.
    fn bound(producer_doc: &str, consumer_doc: &str, d: &Delivery) -> HashMap<String, String> {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("producer.json");
        let c = tmp.path().join("consumer.json");
        std::fs::write(&p, producer_doc).unwrap();
        std::fs::write(&c, consumer_doc).unwrap();
        let pipes: HashMap<String, PathBuf> =
            [("producer".to_string(), p), ("consumer".to_string(), c.clone())].into();
        let events: HashMap<String, Event> = [("mat-1".to_string(), event())].into();
        delivery_params(tmp.path(), &pipes, &events, d, &c.display().to_string())
    }

    /// The safety property. An undeclared parameter is a hard `param:unknown`
    /// error, so inheriting a window into a consumer that never asked for one
    /// would turn a working delivery into a failing run.
    #[test]
    fn nothing_is_inherited_that_the_consumer_does_not_declare() {
        let out = bound(&day_partitioned(""), &day_partitioned(""), &delivery(&[]));
        assert!(out.is_empty(), "the consumer declares no parameters: {out:?}");
    }

    #[test]
    fn a_declared_partition_parameter_is_inherited() {
        let declares = r#""partition_key":{"type":"string"}"#;
        let out = bound(&day_partitioned(declares), &day_partitioned(declares), &delivery(&[]));
        assert_eq!(out.get("partition_key").map(String::as_str), Some("2026-09-03"));
        assert!(!out.contains_key("window_start"), "not declared, not sent: {out:?}");
    }

    #[test]
    fn declaring_the_window_gets_the_window() {
        let declares = r#""window_start":{"type":"datetime"},"window_end":{"type":"datetime"}"#;
        let out = bound(&day_partitioned(declares), &day_partitioned(declares), &delivery(&[]));
        assert!(out["window_start"].starts_with("2026-09-03T00:00:00+00"), "{out:?}");
        assert!(out["window_end"].starts_with("2026-09-04T00:00:00+00"), "{out:?}");
    }

    /// Different definitions describe different slices. Nothing crosses.
    #[test]
    fn a_different_cadence_inherits_nothing() {
        let declares = r#""partition_key":{"type":"string"}"#;
        let monthly = format!(
            r#"{{"partition":{{"type":"time","cadence":"month","timezone":"UTC"}},
                "parameters":{{{declares}}},"nodes":[],"edges":[]}}"#
        );
        let out = bound(&day_partitioned(declares), &monthly, &delivery(&[]));
        assert!(out.is_empty(), "{out:?}");
    }

    #[test]
    fn an_explicit_binding_reaches_the_run_and_wins() {
        let declares = r#""partition_key":{"type":"string"}"#;
        let out = bound(
            &day_partitioned(declares),
            &day_partitioned(declares),
            &delivery(&[("partition_key", "2026-01-01"), ("other", "x")]),
        );
        assert_eq!(out["partition_key"], "2026-01-01", "the operator wrote it down");
        assert_eq!(out["other"], "x");
    }

    /// An unpartitioned producer publishes nothing to inherit, and the
    /// delivery still carries what it bound explicitly.
    #[test]
    fn an_unpartitioned_producer_still_binds_explicitly() {
        let plain = r#"{"nodes":[],"edges":[]}"#;
        let declares = r#""partition_key":{"type":"string"}"#;
        let out = bound(plain, &day_partitioned(declares), &delivery(&[("x", "1")]));
        assert_eq!(out.len(), 1);
        assert_eq!(out["x"], "1");
    }
}

/// #296/#318: the server must honour the zone and the exclusion calendar it
/// was told about, not only display them.
#[cfg(test)]
mod serve_honours_the_schedule {
    use super::*;
    use chrono::TimeZone;
    use duckle_duckdb_engine::cronzone::{resolve_zone, Exclusions};

    fn utc(y: i32, mo: u32, d: u32, h: u32, mi: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc.with_ymd_and_hms(y, mo, d, h, mi, 0).single().expect("one instant")
    }

    /// The bug: `duckle serve` armed from `cron::Schedule::after` against the
    /// machine's clock, so "03:00 Europe/Brussels" fired at 03:00 UTC in a
    /// container - two hours early in summer, and on the wrong side of
    /// midnight for anything near it.
    #[test]
    fn a_zoned_expression_is_armed_at_the_zones_clock() {
        let brussels = resolve_zone(Some("Europe/Brussels")).unwrap();
        let none = Exclusions::default();
        // Mid-August: Brussels is UTC+2, so 03:00 there is 01:00 UTC.
        let (fire, armed) = cron_decision(None, "0 3 * * *", &brussels, &none, utc(2026, 8, 15, 0, 0));
        assert!(!fire, "first sighting must arm, not fire");
        let armed = armed.expect("armed");
        assert_eq!(
            armed.1,
            utc(2026, 8, 15, 1, 0),
            "03:00 Brussels in August is 01:00 UTC; armed at {:?}",
            armed.1
        );

        // And it fires there, not at 03:00 UTC.
        let (early, _) = cron_decision(Some(&armed), "0 3 * * *", &brussels, &none, utc(2026, 8, 15, 0, 59));
        assert!(!early, "fired before its own clock reached it");
        let (fire, _) = cron_decision(Some(&armed), "0 3 * * *", &brussels, &none, utc(2026, 8, 15, 1, 0));
        assert!(fire, "did not fire when Brussels reached 03:00");
    }

    /// The other half, and the one that shipped broken: an excluded date was
    /// honoured by the desktop scheduler and ignored by the server, which is
    /// the deployment a maintenance window exists for.
    #[test]
    fn an_excluded_date_is_not_fired_on_the_server() {
        let utc_zone = resolve_zone(Some("UTC")).unwrap();
        let christmas: Exclusions =
            serde_json::from_value(serde_json::json!({ "dates": ["2026-12-25"] })).unwrap();

        // Armed on the 24th, looking for the next 03:00.
        let (_, armed) =
            cron_decision(None, "0 3 * * *", &utc_zone, &christmas, utc(2026, 12, 24, 12, 0));
        let armed = armed.expect("armed");
        assert_eq!(
            armed.1,
            utc(2026, 12, 26, 3, 0),
            "the 25th was excluded, so the next occurrence is the 26th; got {:?}",
            armed.1
        );

        // Nothing fires while the excluded day passes.
        let (fire, _) =
            cron_decision(Some(&armed), "0 3 * * *", &utc_zone, &christmas, utc(2026, 12, 25, 3, 0));
        assert!(!fire, "fired on a date the operator excluded");
    }

    /// An excluded WEEKDAY, and in the schedule's own zone rather than UTC.
    #[test]
    fn an_excluded_weekday_is_read_in_the_schedules_zone() {
        let brussels = resolve_zone(Some("Europe/Brussels")).unwrap();
        let sundays: Exclusions =
            serde_json::from_value(serde_json::json!({ "weekdays": ["sunday"] })).unwrap();
        // 2026-08-16 is a Sunday. A 00:30 Brussels occurrence on that Sunday is
        // 22:30 UTC on the SATURDAY, so a UTC-based check would keep it.
        let (_, armed) =
            cron_decision(None, "30 0 * * *", &brussels, &sundays, utc(2026, 8, 15, 12, 0));
        let armed = armed.expect("armed");
        assert_ne!(
            armed.1,
            utc(2026, 8, 15, 22, 30),
            "that instant is Sunday 00:30 in Brussels and must be excluded"
        );
        assert_eq!(armed.1, utc(2026, 8, 16, 22, 30), "the next one is Monday 00:30 Brussels");
    }

    /// The projection is what the scheduler reads, so anything it needs has to
    /// be in it. Both of these were stored and neither arrived.
    #[test]
    fn the_projection_carries_what_the_scheduler_needs() {
        let s = duckle_duckdb_engine::schedules::Schedule {
            id: "s1".into(),
            pipeline_id: "p".into(),
            name: "nightly".into(),
            enabled: true,
            plan_id: None,
            kind: duckle_duckdb_engine::schedules::ScheduleKind::Cron { expr: "0 3 * * *".into() },
            timezone: Some("Europe/Brussels".into()),
            exclude: serde_json::from_value(serde_json::json!({ "dates": ["2026-12-25"] })).unwrap(),
            misfire: Default::default(),
            catchup: Default::default(),
            overlap: Default::default(),
            params: None,
            last_run_at: None,
            last_run_status: None,
            last_run_duration_ms: None,
            last_run_error: None,
            next_run_at: None,
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        duckle_duckdb_engine::schedules::update(&ws, |all| all.push(s)).unwrap();
        let state = State {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            run_lock: Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(
                Default::default(),
            )),
            running: Mutex::new(std::collections::HashSet::new()),
            runs: Mutex::new(std::collections::HashMap::new()),
            console: console_auth::Console::configure(&ws, "127.0.0.1", None).unwrap(),
            host: "127.0.0.1".into(),
            tick_interval: std::time::Duration::from_secs(15),
            oidc: None,
            oidc_endpoints: Mutex::new(None),
            oidc_logins: Mutex::new(Default::default()),
            unrecorded_deliveries: Mutex::new(Default::default()),
            scheduler_heartbeat: std::sync::atomic::AtomicU64::new(crate::serve::unix_millis()),
        };
        let projected = load_schedules(&state).expect("a projection");
        let one = projected.get("p").expect("the schedule");
        assert_eq!(one.get("timezone").and_then(|v| v.as_str()), Some("Europe/Brussels"));
        assert_eq!(
            one.get("exclude").and_then(|v| v.get("dates")).and_then(|v| v.as_array()).map(Vec::len),
            Some(1),
            "the exclusion calendar has to reach the scheduler: {one}"
        );
    }
}

/// `/api/mcp` behind each server's own gate. The endpoint itself is tested in
/// mcp_http; these hold the two mounts to the roles their servers use.
#[cfg(test)]
mod mcp_endpoint {
    use super::{console_auth, route_console, route_web, Request, State, WebState};
    use console_auth::Role;
    use serde_json::{json, Value};
    use std::sync::Mutex;

    fn post(auth: &str, body: &Value) -> Request {
        Request {
            method: "POST".into(),
            path: crate::mcp_http::PATH.into(),
            query: Default::default(),
            origin: None,
            host: Some("duckle.example.com".into()),
            authorization: Some(auth.into()),
            cookie: None,
            forwarded_proto: None,
            body: body.to_string().into_bytes(),
        }
    }

    /// An API key for `role`, sent the way Copilot Studio sends one.
    fn key(ws: &std::path::Path, role: Role) -> String {
        let store = crate::auth_store::AuthStore::open(ws).unwrap();
        format!("Bearer {}", store.create_api_key(role.as_str(), role, None).unwrap())
    }

    fn ping() -> Value {
        json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" })
    }

    fn pools() -> duckle_duckdb_engine::pools::Gates {
        duckle_duckdb_engine::pools::Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(
            Default::default(),
        ))
    }

    #[test]
    fn the_console_lets_every_role_in_and_records_no_handshake() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let viewer = key(&ws, Role::Viewer);
        let state = std::sync::Arc::new(State {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            run_lock: pools(),
            running: Mutex::new(Default::default()),
            runs: Mutex::new(Default::default()),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            host: "0.0.0.0".into(),
            tick_interval: std::time::Duration::from_secs(15),
            oidc: None,
            oidc_endpoints: Mutex::new(None),
            oidc_logins: Mutex::new(Default::default()),
            unrecorded_deliveries: Mutex::new(Default::default()),
            scheduler_heartbeat: std::sync::atomic::AtomicU64::new(crate::serve::unix_millis()),
        });
        let reply = route_console(&post(&viewer, &ping()), &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["result"], json!({}), "{body}");
        // A handshake is not an event. The endpoint records tool calls itself.
        let log = std::fs::read_to_string(crate::audit::audit_path(&ws)).unwrap_or_default();
        assert!(!log.contains(r#""action":"mcp""#), "{log}");

        // A client probing for a stream is told there is none, not that its
        // role falls short.
        let mut get = post(&viewer, &Value::Null);
        get.method = "GET".into();
        assert_eq!(route_console(&get, &state).code(), 405);
        assert_eq!(route_console(&post("Bearer wrong", &ping()), &state).code(), 401);
    }

    #[test]
    fn the_editor_lets_in_an_operator_as_the_editor_does() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let (viewer, operator) = (key(&ws, Role::Viewer), key(&ws, Role::Operator));
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: pools(),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        assert_eq!(route_web(&post(&viewer, &ping()), &state).code(), 403);
        let reply = route_web(&post(&operator, &ping()), &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["result"], json!({}), "{body}");
    }
}

/// Who may start a swarm in the web editor, and whose name its agents act in.
#[cfg(test)]
mod swarm_gate_tests {
    use super::{console_auth, swarm_gate, swarm_request, Reply, Request, WebState};
    use console_auth::Role;
    use serde_json::json;

    fn key(ws: &std::path::Path, role: Role) -> String {
        let store = crate::auth_store::AuthStore::open(ws).unwrap();
        format!("Bearer {}", store.create_api_key(role.as_str(), role, None).unwrap())
    }

    fn pools() -> duckle_duckdb_engine::pools::Gates {
        duckle_duckdb_engine::pools::Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(
            Default::default(),
        ))
    }

    fn request(method: &str, path: &str, auth: Option<&str>) -> Request {
        Request {
            method: method.into(),
            path: path.into(),
            query: Default::default(),
            origin: None,
            host: Some("duckle.example.com".into()),
            authorization: auth.map(str::to_string),
            cookie: None,
            forwarded_proto: None,
            body: Vec::new(),
        }
    }

    /// A pipeline swarm's agents write pipeline files and run them, and a
    /// replication swarm's save and reset a replication task: an author's acts,
    /// so every swarm is an administrator's (GHSA-62j4), whatever its kind. The
    /// swarm acts for whoever started it, by this server's word.
    #[test]
    fn every_swarm_needs_an_administrator_and_acts_for_them() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let (operator, admin) = (key(&ws, Role::Operator), key(&ws, Role::Admin));
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: pools(),
            console: console_auth::Console::configure(&ws, "0.0.0.0", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        };
        let swarm = |auth: &str, body: &str| {
            let mut req = request("POST", "/api/swarm_stream", Some(auth));
            req.body = body.as_bytes().to_vec();
            req
        };
        let code = |r: Result<console_auth::Identity, Reply>| r.map(|_| 200).unwrap_or_else(|reply| reply.code());

        for kind in [r#""#, r#","kind":"pipeline""#, r#","kind":"replication""#, r#","kind":7"#] {
            let body = format!(r#"{{"goal":"revenue per region"{kind}}}"#);
            assert_eq!(code(swarm_gate(&swarm(&operator, &body), &state)), 403, "{body}");
            assert_eq!(code(swarm_gate(&swarm(&admin, &body), &state)), 200, "{body}");
        }

        let body = r#"{"goal":"keep orders in step","kind":"replication","by":"someone else","workspace":"D:/other"}"#;
        let who = swarm_gate(&swarm(&admin, body), &state).unwrap();
        let sent = swarm_request(&state, &who, body.as_bytes()).unwrap();
        assert_eq!(sent["by"], json!(who.label));
        assert_eq!(sent["workspace"], json!(ws.to_string_lossy()));
        assert!(swarm_request(&state, &who, b"[1]").is_none());
    }
}

/// GHSA-62j4: in the web editor an operator runs what is saved, as on the
/// console. Everything that hands the server something new to run, to dial or
/// to keep is an author's act, which on this server is an administrator's, as
/// deploying a pipeline is on the console.
#[cfg(test)]
mod operator_runs_what_is_saved {
    use super::{console_auth, handle_web, route_web, Request, WebState};
    use console_auth::Role;
    use serde_json::{json, Value};
    use std::path::Path;

    fn key(ws: &Path, role: Role) -> String {
        let store = crate::auth_store::AuthStore::open(ws).unwrap();
        format!("Bearer {}", store.create_api_key(role.as_str(), role, None).unwrap())
    }

    fn state(ws: &Path) -> WebState {
        WebState {
            workspace: ws.to_path_buf(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.to_path_buf(),
            host: "127.0.0.1".into(),
            run_lock: duckle_duckdb_engine::pools::Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(
                Default::default(),
            )),
            console: console_auth::Console::configure(ws, "127.0.0.1", Some("s3cret")).unwrap(),
            editor_runs: Default::default(),
        }
    }

    fn post(path: &str, auth: &str, body: &Value) -> Request {
        Request {
            method: "POST".into(),
            path: path.into(),
            query: Default::default(),
            origin: None,
            host: Some("127.0.0.1".into()),
            authorization: Some(auth.to_string()),
            cookie: None,
            forwarded_proto: None,
            body: serde_json::to_vec(body).unwrap(),
        }
    }

    /// Where a test pipeline may write, spelled as the editor spells a path.
    fn at(ws: &Path, rel: &str) -> String {
        ws.join(rel).to_string_lossy().replace('\\', "/")
    }

    /// A saved pipeline that stops at planning, so running it needs no DuckDB:
    /// its source is a component this build does not have.
    fn save_orders(ws: &Path) -> Value {
        let pipeline = json!({
            "nodes": [
                { "id": "s", "position": { "x": 0, "y": 0 },
                  "data": { "label": "orders", "componentId": "src.not_a_component", "properties": {} } },
                { "id": "k", "position": { "x": 240, "y": 0 },
                  "data": { "label": "out", "componentId": "snk.csv", "properties": { "path": at(ws, "out.csv") } } }
            ],
            "edges": [{ "id": "e", "source": "s", "target": "k", "data": { "connectionType": "main" } }]
        });
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(ws.join("pipelines/orders.json"), pipeline.to_string()).unwrap();
        pipeline
    }

    fn run_of(pipeline: &Value, id: Value) -> Value {
        json!({ "pipeline": pipeline, "pipelineId": id, "pipelineName": "orders" })
    }

    /// One streamed run through `handle_web`, which owns the socket, and all of
    /// its answer.
    fn streamed(state: &WebState, auth: &str, run: &Value) -> String {
        let body = run.to_string();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let (stream, _) = listener.accept().unwrap();
                let _ = handle_web(stream, state);
            });
            let mut conn = std::net::TcpStream::connect(addr).unwrap();
            let head = format!(
                "POST /api/run_stream HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: {auth}\r\n\
                 Content-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            std::io::Write::write_all(&mut conn, head.as_bytes()).unwrap();
            std::io::Write::write_all(&mut conn, body.as_bytes()).unwrap();
            let mut text = String::new();
            let _ = std::io::Read::read_to_string(&mut conn, &mut text);
            text
        })
    }

    /// Running the pipeline as it is saved is an operator's. Where its steps sit
    /// on the canvas, the order the editor holds them in and the rows a preview
    /// left on them change nothing. A step added, removed, swapped for another
    /// component or switched off, a link moved, or a pipeline never saved, is a
    /// run of steps the caller wrote, and so an administrator's.
    #[test]
    fn an_operator_runs_a_pipeline_as_it_is_saved_and_nothing_else() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = state(&ws);
        let (operator, admin) = (key(&ws, Role::Operator), key(&ws, Role::Admin));
        let saved = save_orders(&ws);
        let code = |auth: &str, body: &Value| route_web(&post("/api/cmd/run_pipeline", auth, body), &state).code();

        let mut laid_out = saved.clone();
        laid_out["nodes"][1]["position"] = json!({ "x": 600, "y": 90 });
        laid_out["nodes"][0]["data"]["sampleRows"] = json!([{ "id": 1 }]);
        laid_out["nodes"].as_array_mut().unwrap().reverse();
        for (what, pipeline) in [("as saved", &saved), ("moved, reordered and previewed", &laid_out)] {
            assert_eq!(code(&operator, &run_of(pipeline, json!("orders"))), 200, "{what}");
        }

        let mut shell = saved.clone();
        shell["nodes"].as_array_mut().unwrap().push(json!({ "id": "x", "position": { "x": 0, "y": 0 },
            "data": { "label": "x", "componentId": "code.shell", "properties": { "command": "echo probe" } } }));
        let mut removed = saved.clone();
        removed["nodes"].as_array_mut().unwrap().pop();
        removed["edges"] = json!([]);
        let mut swapped = saved.clone();
        swapped["nodes"][1]["data"]["componentId"] = json!("snk.json");
        let mut switched_off = saved.clone();
        switched_off["nodes"][1]["data"]["disabled"] = json!(true);
        let mut moved = saved.clone();
        moved["edges"][0]["sourceHandle"] = json!("reject");
        let edited = [
            ("a step added", run_of(&shell, json!("orders"))),
            ("a step removed", run_of(&removed, json!("orders"))),
            ("a step swapped for another component", run_of(&swapped, json!("orders"))),
            ("a step switched off", run_of(&switched_off, json!("orders"))),
            ("a link moved", run_of(&moved, json!("orders"))),
            ("no pipeline id", run_of(&saved, Value::Null)),
            ("an id with no saved file", run_of(&saved, json!("nowhere"))),
            ("an id that is a path", run_of(&saved, json!("../pipelines/orders"))),
        ];
        for (what, body) in &edited {
            let reply = route_web(&post("/api/cmd/run_pipeline", &operator, body), &state);
            let text = String::from_utf8_lossy(&reply.body);
            assert_eq!(reply.code(), 403, "{what}: {text}");
            assert!(text.contains("admin"), "{what}: {text}");
            assert_eq!(code(&admin, body), 200, "{what}: an administrator authors");
        }
    }

    /// The page's copy of a saved pipeline is never what runs for an operator.
    /// The editor fills its placeholders in before it sends a run, so a step's
    /// settings cannot be compared with the file's, and the saved file runs,
    /// resolved here as a console run is. A sink pointed elsewhere on the page
    /// still writes where the file says. An administrator's run is the page's.
    #[test]
    fn an_operators_run_is_the_saved_file_and_never_the_page() {
        let Some(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists()) else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let ws = super::plain_workspace(tmp.path());
        let state = WebState { duckdb: std::path::PathBuf::from(duckdb), ..state(&ws) };
        let (operator, admin) = (key(&ws, Role::Operator), key(&ws, Role::Admin));
        std::fs::write(ws.join("in.csv"), "id\n1\n").unwrap();
        let saved = json!({
            "nodes": [
                { "id": "s", "position": { "x": 0, "y": 0 }, "data": { "label": "in", "componentId": "src.csv",
                  "properties": { "path": at(&ws, "in.csv"), "hasHeader": true } } },
                { "id": "k", "position": { "x": 240, "y": 0 }, "data": { "label": "out", "componentId": "snk.csv",
                  "properties": { "path": at(&ws, "saved.csv"), "hasHeader": true } } }
            ],
            "edges": [{ "id": "e", "source": "s", "target": "k", "data": { "connectionType": "main" } }]
        });
        std::fs::create_dir_all(ws.join("pipelines")).unwrap();
        std::fs::write(ws.join("pipelines/orders.json"), saved.to_string()).unwrap();
        let mut sent = saved.clone();
        sent["nodes"][1]["data"]["properties"]["path"] = json!(at(&ws, "sent.csv"));
        let run = |auth: &str| {
            let reply = route_web(&post("/api/cmd/run_pipeline", auth, &run_of(&sent, json!("orders"))), &state);
            let text = String::from_utf8_lossy(&reply.body).into_owned();
            assert_eq!(reply.code(), 200, "{text}");
            assert!(text.contains(r#""status":"ok""#), "{text}");
        };

        run(&operator);
        assert!(ws.join("saved.csv").exists(), "an operator's run did not run the saved file");
        assert!(!ws.join("sent.csv").exists(), "an operator's run ran the page's copy");
        std::fs::remove_file(ws.join("saved.csv")).unwrap();
        let events = streamed(&state, &operator, &run_of(&sent, json!("orders")));
        assert!(events.contains(r#""status":"ok""#), "{events}");
        assert!(ws.join("saved.csv").exists(), "an operator's streamed run did not run the saved file");
        assert!(!ws.join("sent.csv").exists(), "an operator's streamed run ran the page's copy");
        run(&admin);
        assert!(ws.join("sent.csv").exists(), "an administrator's run is the page's");
    }

    /// The streaming run is the run the editor's Run button makes, and it is
    /// dispatched before `route_web`, so it is held to the same rule on its own
    /// socket.
    #[test]
    fn the_streaming_run_holds_an_operator_to_the_saved_pipeline() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = state(&ws);
        let operator = key(&ws, Role::Operator);
        let saved = save_orders(&ws);
        let mut edited = saved.clone();
        edited["nodes"][1]["data"]["disabled"] = json!(true);
        let status = |pipeline: &Value| {
            let text = streamed(&state, &operator, &run_of(pipeline, json!("orders")));
            text.lines().next().unwrap_or_default().to_string()
        };
        assert_eq!(status(&edited), "HTTP/1.1 403 Forbidden");
        let line = status(&saved);
        assert!(line.starts_with("HTTP/1.1 ") && !line.contains("403"), "{line}");
    }

    /// The audit log records what the gate decided. An operator's edited run is
    /// refused at the gate, and logged as refused there; let through and then
    /// turned away, the log would say the operator ran steps they wrote.
    #[test]
    fn an_operators_edited_run_is_logged_as_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = state(&ws);
        let operator = key(&ws, Role::Operator);
        let saved = save_orders(&ws);
        let mut edited = saved.clone();
        edited["nodes"][1]["data"]["disabled"] = json!(true);
        let logged = |target: &str| -> Vec<String> {
            std::fs::read_to_string(crate::audit::audit_path(&ws))
                .unwrap_or_default()
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .filter(|entry| entry["target"] == target && entry["role"] == "operator")
                .map(|entry| entry["outcome"].as_str().unwrap_or_default().to_string())
                .collect()
        };
        let run = |pipeline: &Value| {
            route_web(&post("/api/cmd/run_pipeline", &operator, &run_of(pipeline, json!("orders"))), &state).code()
        };

        assert_eq!(run(&edited), 403);
        assert_eq!(logged("/api/cmd/run_pipeline"), ["denied"]);
        assert_eq!(run(&saved), 200);
        assert_eq!(logged("/api/cmd/run_pipeline"), ["denied", "allowed"]);

        let streamed = streamed(&state, &operator, &run_of(&edited, json!("orders")));
        assert!(streamed.starts_with("HTTP/1.1 403 Forbidden"), "{streamed}");
        assert_eq!(logged("/api/run_stream"), ["denied"]);
    }

    /// The workspace's files are what runs: its pipelines, connections, tests and
    /// settings, whose context file is read into every run (#424). An operator
    /// reads them; changing any of them is an administrator's.
    #[test]
    fn an_operator_reads_the_workspace_and_changes_none_of_it() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = state(&ws);
        let (operator, admin) = (key(&ws, Role::Operator), key(&ws, Role::Admin));
        save_orders(&ws);
        let fs = |op: &str, auth: &str, body: Value| route_web(&post(&format!("/api/fs/{op}"), auth, &body), &state).code();

        let settings = json!({ "path": ".duckle/settings.json", "content": "{\"contextFile\":\"x.env\"}" });
        let pipeline = json!({ "path": "pipelines/new.json", "content": "{\"nodes\":[]}" });
        assert_eq!(fs("write", &operator, settings.clone()), 403);
        assert_eq!(fs("write", &operator, pipeline), 403);
        assert_eq!(fs("mkdir", &operator, json!({ "path": "pipelines/sub" })), 403);
        assert_eq!(fs("remove", &operator, json!({ "path": "pipelines/orders.json" })), 403);
        assert!(!ws.join(".duckle/settings.json").exists() && !ws.join("pipelines/new.json").exists());
        assert!(!ws.join("pipelines/sub").exists() && ws.join("pipelines/orders.json").exists());

        for (op, body) in [
            ("read", json!({ "path": "pipelines/orders.json" })),
            ("exists", json!({ "path": "pipelines/orders.json" })),
            ("readdir", json!({ "path": "pipelines" })),
        ] {
            assert_eq!(fs(op, &operator, body), 200, "{op}");
        }
        assert_eq!(fs("write", &admin, settings), 200);
        assert!(ws.join(".duckle/settings.json").exists());
    }

    /// secrets.env holds the credentials pipelines run with, in the clear, and
    /// secrets.enc holds them encrypted. The editor fetches neither, and the
    /// commands that handle credentials are an administrator's, so the file API
    /// serves them to no role, under any spelling of the name.
    #[test]
    fn the_file_api_serves_no_role_the_workspace_secrets() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = state(&ws);
        let (operator, admin) = (key(&ws, Role::Operator), key(&ws, Role::Admin));
        save_orders(&ws);
        std::fs::write(ws.join("secrets.env"), "API_TOKEN=test-token-value\n").unwrap();
        std::fs::write(ws.join("secrets.enc"), "test-ciphertext-value").unwrap();
        let mut paths: Vec<String> = ["secrets.env", "SECRETS.ENV", "./secrets.env", "pipelines/../secrets.env", "secrets.enc"]
            .map(String::from)
            .to_vec();
        paths.push(at(&ws, "secrets.env"));
        if cfg!(windows) {
            // Windows opens the same file for a trailing dot or space, or a stream suffix.
            paths.extend(["secrets.env.", "secrets.env ", "secrets.env::$DATA"].map(String::from));
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(ws.join("secrets.env"), ws.join("notes.txt")).unwrap();
            paths.push("notes.txt".into());
        }
        let read = |auth: &str, path: &str| route_web(&post("/api/fs/read", auth, &json!({ "path": path })), &state);
        for (role, auth) in [("operator", &operator), ("admin", &admin)] {
            for path in &paths {
                let reply = read(auth, path);
                let text = String::from_utf8_lossy(&reply.body);
                assert!(
                    reply.code() != 200 && !text.contains("test-token-value") && !text.contains("test-ciphertext-value"),
                    "an {role} read {path}: {} {text}",
                    reply.code()
                );
            }
        }
        assert_eq!(read(&operator, "pipelines/orders.json").code(), 200);
    }

    /// Commands that hand the server SQL to run, a source to dial or a schedule
    /// to keep. Inspecting a source runs the query it is given, and Browse and a
    /// live drift check dial whatever host the request names with secrets this
    /// server resolves. Reading, compiling and a static report stay an operator's.
    #[test]
    fn an_operator_hands_the_server_nothing_to_run_dial_or_keep() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = state(&ws);
        let (operator, admin) = (key(&ws, Role::Operator), key(&ws, Role::Admin));
        let pipeline = save_orders(&ws);
        let schedule = json!({ "schedule": { "id": "nightly", "pipeline_id": "orders", "name": "nightly",
                                             "kind": { "type": "interval", "seconds": 3600 } } });
        let authoring = [
            ("/api/cmd/schedule_upsert", schedule),
            ("/api/cmd/schedule_delete", json!({ "id": "nightly" })),
            ("/api/cmd/plans_save", json!({ "plan": { "id": "daily", "steps": [{ "pipelines": ["orders"] }] } })),
            ("/api/cmd/plans_delete", json!({ "id": "daily" })),
            ("/api/cmd/tests_save", json!({ "pipelineId": "orders", "suite": { "cases": [] } })),
            ("/api/cmd/analyze_node_sql", json!({ "pipeline": pipeline, "nodeId": "k", "inputs": [] })),
            ("/api/cmd/source_tables", json!({ "component": "src.csv", "props": { "path": "x.csv" } })),
            ("/api/cmd/pipeline_trust_report", json!({ "pipeline": pipeline, "checkDrift": true })),
            ("/api/inspect", json!({ "format": "csv", "options": { "path": "x.csv" } })),
        ];
        for (path, body) in &authoring {
            let reply = route_web(&post(path, &operator, body), &state);
            assert_eq!(reply.code(), 403, "{path}: {}", String::from_utf8_lossy(&reply.body));
        }
        assert!(!ws.join("tests").exists(), "a refused suite was written");
        assert!(!ws.join("plans.json").exists(), "a refused plan was kept");
        let listed = route_web(&post("/api/cmd/schedule_list", &operator, &json!({})), &state);
        assert_eq!(String::from_utf8_lossy(&listed.body), "[]", "a refused schedule was kept");
        for (path, body) in &authoring {
            let reply = route_web(&post(path, &admin, body), &state);
            assert_ne!(reply.code(), 403, "{path}: {}", String::from_utf8_lossy(&reply.body));
        }

        for (path, body) in [
            ("/api/cmd/schedule_list", json!({})),
            ("/api/cmd/plans_list", json!({})),
            ("/api/cmd/tests_load", json!({ "pipelineId": "orders" })),
            ("/api/cmd/pipeline_trust_report", json!({ "pipeline": pipeline, "checkDrift": false })),
            ("/api/cmd/compile_pipeline", json!({ "pipeline": pipeline })),
        ] {
            let reply = route_web(&post(path, &operator, &body), &state);
            assert_ne!(reply.code(), 403, "{path}: {}", String::from_utf8_lossy(&reply.body));
        }
    }

    /// The editor's MCP endpoint takes pipeline code from whoever may land it,
    /// which is what deploying needs on the console: an administrator.
    #[test]
    fn the_editors_agent_endpoint_takes_pipeline_code_from_an_administrator() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = state(&ws);
        let operator = key(&ws, Role::Operator);
        let call = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
            "name": "create_pipeline",
            "arguments": { "name": "probe", "pipeline": { "nodes": [], "edges": [] } } } });
        let reply = route_web(&post(crate::mcp_http::PATH, &operator, &call), &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(body["result"]["isError"], json!(true), "{body}");
        let text = body["result"]["content"][0]["text"].as_str().unwrap_or_default();
        assert!(text.contains("needs the admin role"), "{body}");
        assert!(!ws.join("pipelines/probe.json").exists());
    }
}

/// Reachable off the machine with no token and no accounts, a server starts
/// unclaimed, prints a setup code and says to open it and finish setup. The
/// image starts the editor that way, on 0.0.0.0.
#[cfg(test)]
mod an_unclaimed_server {
    use super::{console_auth, route_console, route_web, Request, State, WebState};
    use serde_json::{json, Value};
    use std::sync::Mutex;

    fn request(method: &str, path: &str, auth: Option<&str>, body: &Value) -> Request {
        Request {
            method: method.into(),
            path: path.into(),
            query: Default::default(),
            origin: None,
            host: Some("127.0.0.1:8080".into()),
            authorization: auth.map(String::from),
            cookie: None,
            forwarded_proto: None,
            body: if body.is_null() { Vec::new() } else { body.to_string().into_bytes() },
        }
    }

    fn gates() -> duckle_duckdb_engine::pools::Gates {
        duckle_duckdb_engine::pools::Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(
            Default::default(),
        ))
    }

    #[test]
    fn the_editor_is_set_up_in_a_browser_with_the_code_it_printed() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = WebState {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            dist: ws.clone(),
            host: "0.0.0.0".into(),
            run_lock: gates(),
            console: console_auth::Console::configure(&ws, "0.0.0.0", None).unwrap(),
            editor_runs: Default::default(),
        };
        assert_eq!(state.console.mode(), console_auth::Mode::Unclaimed);
        let get = |path: &str| route_web(&request("GET", path, None, &Value::Null), &state);
        let claim = |code: &str| {
            let body = json!({ "label": "ops", "code": code });
            route_web(&request("POST", "/api/setup/claim", None, &body), &state)
        };

        // Whoever opens the address is told what is wrong and where to go: a
        // sign-in page here would ask for an account that does not exist.
        let opened = get("/");
        assert_eq!(opened.code(), 503, "{}", String::from_utf8_lossy(&opened.body));
        assert!(String::from_utf8_lossy(&opened.body).contains("/setup"));
        let page = get("/setup");
        assert_eq!(page.code(), 200, "{}", String::from_utf8_lossy(&page.body));

        // Reaching the port is not enough (GHSA-x7pg-4h32-8r25), and a wrong
        // code leaves the window open for the operator.
        assert_eq!(claim("not-the-code").code(), 409);
        let reply = claim(&state.console.setup_code().unwrap());
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        let key = format!("Bearer {}", body["token"].as_str().unwrap());

        // The key it hands back opens the editor, and setup is over.
        let ping = json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" });
        let mcp = route_web(&request("POST", crate::mcp_http::PATH, Some(&key), &ping), &state);
        assert_eq!(mcp.code(), 200, "{}", String::from_utf8_lossy(&mcp.body));
        assert_eq!(get("/").code(), 401, "now it asks to sign in");
        assert_eq!(get("/setup").code(), 410);
        assert_eq!(claim(&state.console.setup_code().unwrap()).code(), 409, "a second claim");
    }

    /// The console's setup, which the editor now shares.
    #[test]
    fn the_console_is_set_up_the_same_way() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().canonicalize().unwrap();
        let state = std::sync::Arc::new(State {
            workspace: ws.clone(),
            duckdb: std::path::PathBuf::from("duckdb"),
            run_lock: gates(),
            running: Mutex::new(Default::default()),
            runs: Mutex::new(Default::default()),
            console: console_auth::Console::configure(&ws, "0.0.0.0", None).unwrap(),
            host: "0.0.0.0".into(),
            tick_interval: std::time::Duration::from_secs(15),
            oidc: None,
            oidc_endpoints: Mutex::new(None),
            oidc_logins: Mutex::new(Default::default()),
            unrecorded_deliveries: Mutex::new(Default::default()),
            scheduler_heartbeat: std::sync::atomic::AtomicU64::new(crate::serve::unix_millis()),
        });
        let get = |path: &str| route_console(&request("GET", path, None, &Value::Null), &state);
        assert_eq!(get("/").code(), 503);
        assert_eq!(get("/setup").code(), 200);
        let body = json!({ "label": "ops", "code": state.console.setup_code().unwrap() });
        let reply = route_console(&request("POST", "/api/setup/claim", None, &body), &state);
        assert_eq!(reply.code(), 200, "{}", String::from_utf8_lossy(&reply.body));
        assert_eq!(get("/setup").code(), 410);
    }
}
