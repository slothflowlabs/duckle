//! Duckle DuckDB engine adapter - CLI-driven.
//!
//! Rather than statically linking libduckdb (which bloats the binary to
//! tens of MB and makes builds glacial), this drives the official DuckDB
//! **CLI** that Duckle downloads into the app-data dir on first launch.
//! The engine shells out to `duckdb -json -c "<sql>"` and parses the
//! JSON it prints. SQL generation lives in `plan.rs` and is unchanged;
//! only execution + inspection talk to the CLI here.
//!
//! Execution model: a temp on-disk `.duckdb` file. Each non-sink stage
//! materializes a `CREATE OR REPLACE TABLE` (so it persists across the
//! separate CLI invocations); sinks `COPY` from the upstream table.
//! Cancellation kills the in-flight child process.

// Re-exported: NodePreview.columns is public, so its element type has to be
// reachable by anything that reads a preview - the runner's test harness could
// not name the type of a field it was handed.
pub use duckle_metadata::{Column, DataType};
use duckle_plugin_sdk::{Inspection, InspectError};
use serde::Serialize;
use serde_json::Value as JsonValue;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use thiserror::Error;

pub mod context;
pub mod dive;
pub mod error_category;
pub mod history;
pub mod lineage;
pub mod gizmosql;
pub mod plan;
pub mod pyexpr;
pub mod drift;
pub mod qvd;
pub mod review;
pub mod alerts;
pub mod backfill;
pub mod backfill_exec;
pub mod capabilities;
pub mod materialize;
pub mod subscribe;
pub mod chunk_exec;
pub mod chunking;
pub mod partition;
pub mod sequence;
pub mod plugin;
pub mod pools;
pub mod release;
pub mod follow_session;
pub mod broadcast;
pub mod subflow;
pub mod sqlcomplete;
pub mod sqldiag;
pub mod openlineage;
pub mod rundiff;
pub mod props;
pub mod affected;
pub mod format;
pub mod fromsql;
pub mod connection_test;
pub mod catalog;
pub mod gpu;
pub mod runlock;
pub mod testsuite;
pub mod s3;
pub mod batch;
pub mod audit;
pub mod baseline;
pub mod budget;
pub mod checkpoint;
pub mod contracts;
pub mod cronzone;
pub mod mask;
pub mod nodeout;
pub mod occurrences;
pub mod outcache;
pub mod params;
pub mod pgoutput;
pub mod replication;
pub mod retry;
pub mod sla;
pub mod plans;
pub mod policy;
pub mod pyenv;
pub mod schedules;
pub mod talend;
pub mod trust;
pub mod launch_env;
pub mod ndjson;
pub mod recovery;
pub mod tls;
mod http_walk;
pub mod watermark;
pub mod xsd;
pub mod xsd_contract;
mod connectors;
mod sharepoint;
mod excel_online;
mod chroma;
mod pulsar;
mod pinecone;
mod grpc;
mod multi;
mod orc;
mod scaleout;
mod sqs;
mod trino;
mod sqlserver_cdc;
mod mongo_cdc;
mod mysql_cdc;
mod arrow_file;
mod edi;
mod influxdb;
mod servicebus;
mod mqtt;
mod ldap;
pub use connectors::remote_fingerprint;
mod run_log;
mod util;
pub(crate) use util::*;
pub use util::{
    is_secret_prop_key, is_typed_pair_secret, literal_secrets, url_passwords, NAMED_PAIR_PROPS,
    SECRET_NEEDLES,
};
pub use history::{append_run_record, load_run_history, record_run, RunRecord};
pub use plan::{CompiledPipeline, PipelineDoc, Stage, StageKind};

/// The Duckle release this was built from, as apps/desktop/tauri.conf.json
/// names it (build.rs). The crates' own version is a 0.0.1 placeholder.
pub const VERSION: &str = env!("DUCKLE_VERSION");
pub use connection_test::{ConnectionTest, SourceTable, SourceTables};
use plan::{
    quote_ident, AiChunkSpec, AiClassifySpec, AiDedupeSpec, AiEmbedSpec, AiLlmSpec, AiOnInvalid,
    AiPiiSpec, AiResponseFormat,
    AvroSinkSpec, AvroSourceSpec, CassandraSinkSpec, CassandraSourceSpec, ClickHouseSinkSpec,
    ClickHouseSourceSpec, ClipboardSourceSpec, DatabricksSinkSpec, DatabricksSourceSpec,
    DbtSpec, DynamoDbSourceSpec, ElasticSourceSpec, EmailSinkSpec, EmailSourceSpec,
    ManticoreSinkSpec, ManticoreSourceSpec, DruidSinkSpec, DruidSourceSpec,
    FormatFileSinkSpec,
    FormatFileSourceSpec, FormatKind, FtpSinkSpec, FtpSourceSpec, GitSourceSpec,
    GizmoSqlSinkSpec, GizmoSqlSourceSpec, HtmlSourceSpec, ModelCardSpec, PdfSourceSpec, HuggingFaceSinkSpec,
    JavaScriptSpec, JqSpec, PythonSpec,
    GSheetsAuth, GSheetsSinkSpec, GSheetsSourceSpec, GSheetsWriteMode, KafkaSinkSpec, KafkaSourceSpec, KinesisSinkSpec, KinesisSourceSpec,
    LanceSinkSpec, LanceSourceSpec,
    PixeltableSinkSpec, PixeltableSourceSpec,
    VortexSinkSpec, VortexSourceSpec,
    MilvusSourceSpec, MongoSinkSpec,
    MongoSourceSpec,
    NatsSinkSpec, NatsSourceSpec, OracleSinkSpec, OracleSourceSpec, PubSubSinkSpec,
    PubSubSourceSpec, QdrantSourceSpec, QvdSinkSpec, QvdSourceSpec, RabbitSinkSpec,
    RabbitSourceSpec, RedisSinkSpec,
    RedisSourceSpec, RestPagination, RestResponseFormat, RestSourceSpec, RuntimeSpec, ShellSpec,
    Dhis2SinkSpec, SalesforceBulkSinkSpec, SalesforceBulkSourceSpec, SalesforceSinkSpec, SftpSinkSpec, SftpSourceSpec, SnowflakeAuth,
    FileOpSpec,
    SnowflakeSinkSpec,
    SnowflakeSourceSpec,
    SqlServerSinkSpec,
    SqlServerSourceSpec, WasmSpec, WeaviateSourceSpec, WebSocketSinkSpec, WebSocketSourceSpec, WsServerSinkSpec,
    WebhookSourceSpec, WebhookSpec, XmlSinkSpec, XmlSourceSpec,
};

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("config: {0}")]
    Config(String),
    #[error("unsupported: {0}")]
    Unsupported(String),
    #[error("query: {0}")]
    Query(String),
    #[error("cancelled")]
    Cancelled,
    #[error("{0}")]
    Other(String),
}

impl EngineError {
    /// The same error with each secret value in its message shown as its
    /// placeholder.
    fn redacted(self, secrets: &[util::Secret]) -> Self {
        let r = |m: String| redact_secret_values(&m, secrets);
        match self {
            EngineError::Config(m) => EngineError::Config(r(m)),
            EngineError::Unsupported(m) => EngineError::Unsupported(r(m)),
            EngineError::Query(m) => EngineError::Query(r(m)),
            EngineError::Other(m) => EngineError::Other(r(m)),
            EngineError::Cancelled => EngineError::Cancelled,
        }
    }
}

/// #436: a step's own sentence and error with what its request took from run
/// variables shown as the step was written. A value worked out mid-run is often a
/// credential, and nothing marks it as one.
///
/// The sentence names the request only by its URL, so each URL as written goes
/// back in place of the URL as sent, and nothing else in it moves: a value can
/// equal a count. An error says whatever the HTTP library or the server said, in
/// any form, so there each value itself is shown as its placeholder.
fn scrubbed(
    result: Result<String, EngineError>,
    urls: &[(&str, &str)],
    used: &[util::Secret],
) -> Result<String, EngineError> {
    match result {
        Ok(note) => Ok(urls.iter().fold(note, |note, &(sent, written)| note.replace(sent, written))),
        Err(e) => Err(e.redacted(used)),
    }
}

/// GHSA-fpvx-vmxc-wxxr: the secrets of one node's options, collected as a run of that
/// node collects them.
fn inspect_secrets(
    format: &str,
    options: &JsonValue,
    resolved: std::collections::BTreeMap<String, String>,
) -> Vec<util::Secret> {
    let doc = serde_json::json!({ "nodes": [{ "id": "inspect", "position": { "x": 0, "y": 0 },
        "data": { "label": "inspect", "componentId": format!("src.{format}"), "properties": options } }] });
    let ws = std::env::var("DUCKLE_WORKSPACE").ok().filter(|w| !w.trim().is_empty());
    serde_json::from_value::<PipelineDoc>(doc)
        .map(|mut doc| {
            doc.resolved_secrets = resolved;
            collect_secrets(&doc, ws.as_deref().map(std::path::Path::new))
        })
        .unwrap_or_default()
}

impl From<EngineError> for InspectError {
    fn from(err: EngineError) -> Self {
        match err {
            EngineError::Config(m) => InspectError::Config(m),
            EngineError::Unsupported(m) => InspectError::Unsupported(m),
            other => InspectError::Other(other.to_string()),
        }
    }
}

/// Rows sampled alongside the schema for the Preview tab.
const PREVIEW_LIMIT: usize = 8;
/// Rows captured per stage during a run (shown in the node Preview tab).
const PREVIEW_ROW_LIMIT: usize = 100;
/// Most preview rows a run-to-here may keep for its target node (#372): enough
/// for a map to draw more than a sample, not so many that one request pulls a
/// whole table across the wire.
const TARGET_PREVIEW_MAX_ROWS: usize = 10_000;

/// Upper bound on input rows for xf.ai.dedupe. The stage compares every row
/// against all previously-kept rows (O(N^2) cosine), so an unbounded input can
/// hang the pipeline for minutes. Above this we fail loud with guidance rather
/// than silently grinding.
const AI_DEDUPE_MAX_ROWS: usize = 25_000;

/// Drives the downloaded DuckDB CLI. Cheap to clone; holds only the
/// binary path and a shared cancel flag.
#[derive(Clone)]
pub struct DuckdbEngine {
    bin: PathBuf,
    cancel: Arc<AtomicBool>,
    /// Whether per-node preview rows are wanted. See [`DuckdbEngine::without_previews`].
    previews: bool,
    /// #372: preview rows kept for the target of a partial run when more than
    /// [`PREVIEW_ROW_LIMIT`] were asked for. See [`DuckdbEngine::with_target_preview_rows`].
    target_preview_rows: Option<usize>,
    /// Whether this run stops at breakpoints on links. See [`DuckdbEngine::with_breakpoints`].
    breakpoints: bool,
    /// #292: the listeners snk.wsserver broadcasts through. Only the follow loop
    /// has them; see [`DuckdbEngine::with_broadcast_hub`].
    pub(crate) broadcast: Option<Arc<broadcast::Hub>>,
    /// Substitutions a job passes to everything it runs, however deep.
    ///
    /// A job's return file is named by whoever called it, but the rows may be written from
    /// a body lifted out of that job, which is one hop further down. Ordinary context
    /// variables reach the child only, so a value that has to survive the whole descent
    /// travels here instead.
    pub(crate) inherited_subs: Arc<std::sync::Mutex<std::collections::HashMap<String, String>>>,
    /// Files external components produced during this run (#307).
    ///
    /// Collected here because the engine runs the stage and the CALLER writes
    /// the receipt: without somewhere to put them, an artifact would be known
    /// only to the process that made it. Cleared per run for the same reason
    /// the run id is - what a previous run produced is that run's provenance.
    pub(crate) artifacts: Arc<std::sync::Mutex<Vec<ProducedArtifact>>>,
    /// #305: what each node durably produced, so a later retry can bind a
    /// VERIFIED output instead of trusting that a node once succeeded.
    pub(crate) outputs: Arc<std::sync::Mutex<
        std::collections::BTreeMap<String, crate::nodeout::NodeOutput>,
    >>,
    /// #305: node id -> a durable output to read INSTEAD of running that node.
    ///
    /// Set by a retry from a plan whose entries were verified - uri, size and
    /// sha256 - before they got here. The engine binds what it is given; the
    /// checking belongs to the planner, which is the thing that can explain a
    /// failure to a person.
    pub(crate) output_bindings: std::collections::BTreeMap<String, String>,
    /// #305: nodes this run does not have to do at all, because everything that
    /// reads them is bound from a file.
    pub(crate) skip_nodes: std::collections::BTreeSet<String>,
    /// Sinks a replay leaves unwritten: they are not after the step it starts
    /// from, so what they wrote in the run it replays stands.
    pub(crate) leave_sinks: std::collections::BTreeSet<String>,
    /// Where this run keeps every step's output for a later replay, when it
    /// was asked to (`duckle-runner --keep-outputs`).
    pub(crate) keep_outputs: Option<PathBuf>,
    /// The durable run id this engine is executing under (#259).
    ///
    /// Set by whoever minted it - always the same `retry::begin` that writes
    /// the receipt - so the run log, the receipt and the history record all
    /// name one run. Absent for a bare `execute` with no surrounding run, which
    /// falls back to a minted id rather than logging under an empty one.
    run_id: Option<String>,
    /// Whether this engine is a PROBE and must not change anything.
    ///
    /// Autodetect learns a driver source's schema by running it (#148), and
    /// some sources have effects when they run: a DuckLake CDC read advances
    /// the consumed snapshot, a Kafka read advances the offset. Persisting that
    /// from a probe makes the next real run see no changes - the schema preview
    /// silently eats the data it was only supposed to look at.
    probing: bool,
    /// src.webhook connections waiting to hear how THIS run ended, so they are
    /// answered from the run's outcome rather than the node's. Set per run by
    /// [`DuckdbEngine::execute_pipeline_with_events`]; `None` outside a run,
    /// where the node answers as soon as its rows are stored.
    webhook_acks: Option<Arc<std::sync::Mutex<Vec<std::net::TcpStream>>>>,
    /// #329 / #296: the run's `maxRunSeconds`, once armed. Set on the clone a
    /// run executes on, so a called child inherits it and arms no second one:
    /// the limit is on the run that was started.
    deadline: Option<Arc<Deadline>>,
    /// Multi-server mode for this engine's runs, when set by its caller:
    /// `Some(None)` single server, `Some(Some(_))` these servers. `None` reads
    /// the environment (`DUCKLE_EXECUTION`), which is how Settings and the
    /// runner set it; a caller running several pipelines at once sets it here
    /// instead, where one run cannot change another's.
    execution: Option<Option<plan::multi::MultiConfig>>,
}

/// A run's time limit, and whether it has been hit.
struct Deadline {
    secs: u64,
    fired: AtomicBool,
}

impl std::fmt::Debug for DuckdbEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckdbEngine")
            .field("bin", &self.bin)
            .finish()
    }
}

/// Does this SQL read a figure that only exists once an earlier node has finished?
fn references_node_stat(sql: &str) -> bool {
    sql.contains("_NB_LINE}") || sql.contains("_NB_FILE}") || sql.contains("_DURATION}")
}

/// One file an external component produced, and which node produced it.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProducedArtifact {
    pub node_id: String,
    #[serde(flatten)]
    pub artifact: crate::plugin::Artifact,
}

/// What binding one node's SQL said (#314).
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeAnalysis {
    pub node_id: String,
    pub component: String,
    /// `duckdb` when Duckle runs the SQL itself, `remote` when it is sent to
    /// another system. Criterion 5: never claim a DuckDB bind says anything
    /// about BigQuery.
    pub dialect: String,
    /// The inferred output schema, when DuckDB bound it.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<Column>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<sqldiag::Diagnostic>,
    /// Whether DuckDB actually looked. False means nothing was checked, which
    /// is not the same as checked and clean - the difference this field exists
    /// to keep.
    pub validated: bool,
    /// Why it did not look, when it did not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// The SQL a node's author actually wrote, if it has any.
fn authored_sql(node: &duckle_metadata::PipelineNode) -> Option<String> {
    let props = node.data.properties.as_ref()?;
    for key in ["sql", "query"] {
        if let Some(text) = props.get(key).and_then(|v| v.as_str()) {
            if !text.trim().is_empty() {
                return Some(text.to_string());
            }
        }
    }
    None
}

/// Locate a diagnostic by the identifier its message names, when the caret
/// cannot be used.
///
/// DuckDB truncates the source line it echoes as soon as the statement is wide
/// - and Duckle's compiled statement always is, because it prepends
/// `CREATE OR REPLACE VIEW "q" AS WITH input AS (...)`. The caret is then
/// aligned to a window whose starting offset is not printed, so it cannot be
/// turned into an offset in anything.
///
/// The message still names the token: `Referenced column "regionn" not found`.
/// Searching for it is honest only when it occurs EXACTLY once in the authored
/// SQL - twice and there is no way to tell which one DuckDB meant, and pointing
/// at the wrong one is the failure this whole path is trying to avoid.
fn by_token(mut d: sqldiag::Diagnostic, authored: &str) -> sqldiag::Diagnostic {
    d.line = None;
    d.column = None;
    let Some(token) = sqldiag::quoted(&d.message).into_iter().next() else { return d };
    let mut found = authored.match_indices(&token);
    let Some((at, _)) = found.next() else { return d };
    if found.next().is_some() {
        return d;
    }
    let before = &authored[..at];
    d.line = Some(before.lines().count().max(1) as u32);
    d.column = Some(before.lines().next_back().unwrap_or("").len() as u32 + 1);
    d
}

/// Move a diagnostic's position from the compiled SQL onto the SQL the user
/// wrote, or drop it.
///
/// The compiled text is not the authored text: a `WITH input AS (...)` preamble
/// is prepended, stub views for every upstream are prepended before that, and a
/// prelude can be prepended before those. A position that still pointed at the
/// compiled text would send the reader to a line they never typed, with total
/// confidence - so unless the authored SQL appears verbatim in what was run and
/// the diagnostic falls inside it, the position is removed and the diagnostic
/// stays node-level.
fn reposition(
    mut d: sqldiag::Diagnostic,
    executed: &str,
    authored: Option<&str>,
) -> sqldiag::Diagnostic {
    let Some(authored) = authored else {
        d.line = None;
        d.column = None;
        return d;
    };
    let (Some(line), Some(column)) = (d.line, d.column) else {
        return by_token(d, authored);
    };
    let Some(start) = executed.find(authored) else {
        return by_token(d, authored);
    };
    // Absolute offset of the diagnostic within what was executed.
    let mut offset = 0usize;
    for (n, text) in executed.lines().enumerate() {
        if n + 1 == line as usize {
            offset += (column as usize).saturating_sub(1);
            break;
        }
        offset += text.len() + 1;
    }
    if offset < start || offset >= start + authored.len() {
        return by_token(d, authored);
    }
    // And the same offset expressed against the authored text.
    let inner = &authored[..offset - start];
    d.line = Some(inner.lines().count().max(1) as u32);
    d.column = Some(inner.lines().next_back().unwrap_or("").len() as u32 + 1);
    d
}

/// What to say when there is no DuckDB CLI where the engine expected one.
///
/// Deliberately not "Open Setup": this engine is shared by the desktop app,
/// the headless runner and the console, and Setup only exists in the first.
/// Measured on a clean Arch container with the runner installed from a
/// package - the advice was to open a window that install has no way to show.
pub(crate) fn duckdb_missing_message(bin: &std::path::Path) -> String {
    format!(
        "DuckDB engine not found at {}. In the desktop app, install it from \
         Setup. Otherwise point DUCKLE_DUCKDB_BIN (or --duckdb) at a DuckDB \
         CLI, or install one on PATH.",
        bin.display()
    )
}

/// Whether the DuckDB CLI an engine was handed can be started.
///
/// A path is a file to look for. A bare name is what `Command` looks up on
/// PATH, and the runner hands one over when PATH is where it found DuckDB;
/// checked with `exists()` alone, the name was read against the working
/// directory, so a DuckDB installed on PATH failed every run as "not found".
pub(crate) fn cli_present(bin: &std::path::Path) -> bool {
    cli_present_on(bin, std::env::var_os("PATH").as_deref())
}

fn cli_present_on(bin: &std::path::Path, path: Option<&std::ffi::OsStr>) -> bool {
    if bin.exists() {
        return true;
    }
    let mut parts = bin.components();
    let bare = matches!((parts.next(), parts.next()), (Some(std::path::Component::Normal(_)), None));
    if !bare {
        return false;
    }
    // What `Command` also tries on Windows for a name without an extension.
    let exe = (cfg!(windows) && bin.extension().is_none()).then(|| bin.with_extension("exe"));
    path.is_some_and(|p| {
        std::env::split_paths(p)
            .any(|dir| dir.join(bin).is_file() || exe.as_ref().is_some_and(|e| dir.join(e).is_file()))
    })
}

impl DuckdbEngine {
    /// Construct an engine pointing at a DuckDB CLI binary. The binary
    /// need not exist yet - calls fail with a clear error if it's
    /// missing, and the first-run setup installs it.
    pub fn new(bin: PathBuf) -> Self {
        Self {
            previews: true,
            target_preview_rows: None,
            breakpoints: false,
            broadcast: None,
            bin,
            inherited_subs: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            cancel: Arc::new(AtomicBool::new(false)),
            artifacts: Arc::new(std::sync::Mutex::new(Vec::new())),
            outputs: Arc::new(std::sync::Mutex::new(Default::default())),
            output_bindings: Default::default(),
            skip_nodes: Default::default(),
            leave_sinks: Default::default(),
            keep_outputs: None,
            run_id: None,
            probing: false,
            webhook_acks: None,
            deadline: None,
            execution: None,
        }
    }

    /// Execute under a run id somebody else minted (#259).
    ///
    /// Given the id from `retry::begin`, so the run log names the same run as
    /// the receipt and the history record. Without it the engine mints a
    /// throwaway id that is written into log lines and nowhere else, which is
    /// what made run-scoped logs unaddressable by the id every other surface
    /// uses.
    /// What external components produced during this run, for the receipt.
    pub fn produced_artifacts(&self) -> Vec<ProducedArtifact> {
        self.artifacts.lock().map(|a| a.clone()).unwrap_or_default()
    }

    /// #305: read these durable outputs instead of running the nodes that made
    /// them. The retry planner supplies them, already verified.
    pub fn with_output_bindings(
        mut self,
        bindings: std::collections::BTreeMap<String, String>,
    ) -> Self {
        self.output_bindings = bindings;
        self
    }

    /// #305: do not stage these nodes at all. Everything that reads them is
    /// bound, so their relations have no reader.
    pub fn skipping(mut self, nodes: std::collections::BTreeSet<String>) -> Self {
        self.skip_nodes = nodes;
        self
    }

    /// A replay from a step: leave these sinks unwritten. See [`plan::leave_sinks`].
    pub fn leaving_sinks(mut self, sinks: std::collections::BTreeSet<String>) -> Self {
        self.leave_sinks = sinks;
        self
    }

    /// Keep every step's output in `dir` for a later replay: written as parquet,
    /// hashed, recorded, and read by the steps after it. Runs a step at a time,
    /// because the batched script has nowhere between steps to write one.
    pub fn keeping_outputs(mut self, dir: PathBuf) -> Self {
        self.keep_outputs = Some(dir);
        self
    }

    /// #305: what this run durably produced, per node, for the receipt.
    pub fn produced_outputs(
        &self,
    ) -> std::collections::BTreeMap<String, crate::nodeout::NodeOutput> {
        self.outputs.lock().map(|o| o.clone()).unwrap_or_default()
    }

    /// Record a node's durable output, hashing it now.
    ///
    /// Best effort, like the cache write it follows: a file that cannot be
    /// hashed means a later retry re-runs this node, which is the safe
    /// direction. Recording it unhashed would not be - it would let a retry
    /// bind bytes nobody checked.
    pub(crate) fn record_output(
        &self,
        node_id: &str,
        path: &Path,
        cache_key: Option<String>,
        columns: Vec<String>,
    ) {
        let Ok(mut out) =
            crate::nodeout::NodeOutput::of_file(node_id, self.run_id.as_deref(), crate::nodeout::Kind::Relation, path)
        else {
            return;
        };
        out.cache_key = cache_key;
        out.columns = columns;
        if let Ok(mut held) = self.outputs.lock() {
            held.insert(node_id.to_string(), out);
        }
    }

    /// Keep one step's output for a later replay, and point the step at it.
    ///
    /// Best effort, like the cache write: a step that could not be kept is run
    /// again by a replay, which is the safe direction.
    fn keep_output(&self, db: &Path, node_id: &str, dir: &Path) {
        if std::fs::create_dir_all(dir).is_err() {
            return;
        }
        let file = dir.join(format!("{}.parquet", crate::connectors::sanitize_path_segment(node_id)));
        let at = file.to_string_lossy().replace(char::from(92), "/").replace('\'', "''");
        let copy = format!(
            "COPY (SELECT * FROM {}) TO '{at}' (FORMAT PARQUET, COMPRESSION ZSTD)",
            plan::quote_ident(node_id)
        );
        if self.run(Some(db), &copy, false).is_err() {
            let _ = std::fs::remove_file(&file);
            return;
        }
        self.record_output(node_id, &file, None, self.parquet_columns(&file));
        // A view is worked out again by every reader. Pointed at the kept file,
        // the steps after it read what was kept, so a step whose rows differ
        // each time - a sample, a timestamp, an API call - hands on the rows a
        // replay will read. A table already holds them, and DuckDB refuses to
        // replace one with a view, which is why the error is not an error here.
        let _ = self.run(
            Some(db),
            &format!(
                "CREATE OR REPLACE VIEW {} AS SELECT * FROM read_parquet('{at}')",
                plan::quote_ident(node_id)
            ),
            false,
        );
    }

    pub(crate) fn record_artifacts(&self, node_id: &str, artifacts: &[crate::plugin::Artifact]) {
        if let Ok(mut held) = self.artifacts.lock() {
            held.extend(artifacts.iter().cloned().map(|artifact| ProducedArtifact {
                node_id: node_id.to_string(),
                artifact,
            }));
        }
    }

    /// Run single server (`None`) or across these Quack servers, whatever the
    /// environment says. See [`plan::multi`].
    pub fn with_execution(mut self, config: Option<plan::multi::MultiConfig>) -> Self {
        self.execution = Some(config);
        self
    }

    pub fn with_run_id(mut self, run_id: impl Into<String>) -> Self {
        let id = run_id.into();
        self.run_id = (!id.trim().is_empty()).then_some(id);
        self
    }

    /// Stop fetching per-node preview rows.
    ///
    /// A preview is `SELECT * FROM <node> LIMIT n` against the node's relation.
    /// On a view over a remote table it is a single-threaded read of every column
    /// that runs until it has n rows, so it is cheap when matches are plentiful
    /// and degrades toward a full scan when they are rare or absent.
    ///
    /// The canvas is the only consumer. A headless run reads the rows off the wire
    /// and discards them, so the runner turns previews off.
    pub fn without_previews(mut self) -> Self {
        self.previews = false;
        self
    }

    /// #372: keep up to `rows` preview rows for the target of a partial run, so a
    /// map of that node's geometry can draw more than the 100 every step keeps.
    /// Every other step keeps [`PREVIEW_ROW_LIMIT`], and a full run has no target,
    /// so this changes nothing there. Held between 100 and [`TARGET_PREVIEW_MAX_ROWS`].
    pub fn with_target_preview_rows(mut self, rows: usize) -> Self {
        self.target_preview_rows = Some(rows.clamp(PREVIEW_ROW_LIMIT, TARGET_PREVIEW_MAX_ROWS));
        self
    }

    /// Stop at breakpoints on links (see `EdgeData::breakpoint`). Only the editors
    /// ask for this: a scheduled, headless or deployed run of the same file must
    /// run straight through, so the default is to ignore them.
    pub fn with_breakpoints(mut self) -> Self {
        self.breakpoints = true;
        self
    }

    /// #292: broadcast through `hub`'s listeners. The follow loop passes the hub
    /// it owns, so a listener stays open across passes and a consumer stays
    /// attached between them. Any other run has none and refuses snk.wsserver.
    pub fn with_broadcast_hub(mut self, hub: Arc<broadcast::Hub>) -> Self {
        self.broadcast = Some(hub);
        self
    }

    /// Preview rows to keep for one step: the usual [`PREVIEW_ROW_LIMIT`], or what
    /// a run-to-here asked for when this step is its target (#372).
    fn preview_limit(&self, node_id: &str, target: Option<&str>) -> usize {
        match self.target_preview_rows {
            Some(rows) if target == Some(node_id) => rows,
            _ => PREVIEW_ROW_LIMIT,
        }
    }

    /// A clone of this engine carrying a FRESH, independent cancel flag, for a
    /// new top-level run. Each run owns its own cancellation scope: cancelling
    /// (or a stale cancel from) one run must not stop another concurrent run,
    /// and a nested sub-pipeline shares THIS run's flag (it clones this engine)
    /// rather than resetting it. Use this at every top-level entry point
    /// (interactive run, per-schedule run) so runs don't share one flag.
    pub fn for_new_run(&self) -> DuckdbEngine {
        DuckdbEngine {
            bin: self.bin.clone(),
            cancel: Arc::new(AtomicBool::new(false)),
            previews: self.previews,
            // Asked for by one run-to-here, for one node: never carried into the next run.
            target_preview_rows: None,
            // An editor asks for breakpoints run by run; a new run starts without.
            breakpoints: false,
            // A broadcast listener belongs to a follow loop, never to a fresh run.
            broadcast: None,
            // A new run is a new identity; carrying the previous one forward
            // would file this run's log lines under that run.
            run_id: None,
            artifacts: Arc::new(std::sync::Mutex::new(Vec::new())),
            outputs: Arc::new(std::sync::Mutex::new(Default::default())),
            output_bindings: Default::default(),
            skip_nodes: Default::default(),
            leave_sinks: Default::default(),
            keep_outputs: None,
            // A new top-level run inherits nothing: what a previous run handed down
            // belonged to that run's call chain.
            inherited_subs: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            // A real run is not a probe, whatever this engine was.
            probing: false,
            webhook_acks: None,
            deadline: None,
            execution: None,
        }
    }

    /// A clone of this engine that must not change anything.
    ///
    /// Shares this run's cancel flag, so cancelling still stops a probe, and
    /// nothing else: a probe's identity, artifacts and inherited substitutions
    /// are its own.
    fn for_probe(&self) -> DuckdbEngine {
        DuckdbEngine {
            bin: self.bin.clone(),
            cancel: Arc::clone(&self.cancel),
            previews: false,
            target_preview_rows: None,
            breakpoints: false,
            broadcast: None,
            run_id: None,
            artifacts: Arc::new(std::sync::Mutex::new(Vec::new())),
            outputs: Arc::new(std::sync::Mutex::new(Default::default())),
            output_bindings: Default::default(),
            skip_nodes: Default::default(),
            leave_sinks: Default::default(),
            keep_outputs: None,
            inherited_subs: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            probing: true,
            webhook_acks: None,
            deadline: None,
            execution: None,
        }
    }

    pub fn binary(&self) -> &Path {
        &self.bin
    }

    pub fn is_available(&self) -> bool {
        cli_present(&self.bin)
    }

    /// Signal any in-flight run to stop. The polling loop in `run` sees
    /// the flag and kills the active CLI child, so even a long query
    /// returns promptly.
    pub fn request_cancel(&self) {
        self.cancel.store(true, Ordering::Relaxed);
    }

    pub fn clear_cancel(&self) {
        self.cancel.store(false, Ordering::Relaxed);
    }

    /// Whether a stop has been asked for.
    pub fn cancel_requested(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }

    /// When a cancelled run was stopped by its own `maxRunSeconds`, the error to
    /// report instead: a timeout is a failure, so failure alerts fire, where a
    /// cancel somebody asked for is not.
    fn deadline_error(&self, was_cancelled: bool) -> Option<String> {
        let d = self.deadline.as_ref().filter(|d| was_cancelled && d.fired.load(Ordering::Relaxed))?;
        Some(format!(
            "the run exceeded its time limit of {}s (maxRunSeconds) and was stopped",
            d.secs
        ))
    }

    /// Returns Err(Cancelled) if a cancel has been requested. Used at
    /// the top of pagination / batch loops in source + sink runners so
    /// a long HTTP scan can be interrupted between pages rather than
    /// waiting for the whole walk to finish.
    fn check_cancelled(&self) -> Result<(), EngineError> {
        if self.cancel.load(Ordering::Relaxed) {
            Err(EngineError::Cancelled)
        } else {
            Ok(())
        }
    }

    /// Run SQL through the CLI against an optional db file. Returns raw
    /// stdout. Cancellation-aware: polls the child and kills it if a
    /// cancel was requested.
    fn run(&self, db: Option<&Path>, sql: &str, json: bool) -> Result<String, EngineError> {
        crate::policy::refuse_unsafe_sql(sql).map_err(EngineError::Query)?;
        if !cli_present(&self.bin) {
            return Err(EngineError::Config(format!(
                "DuckDB engine isn't installed (expected at {}). Open Setup to install it.",
                self.bin.display()
            )));
        }
        let mut cmd = std::process::Command::new(&self.bin);
        match db {
            Some(p) => {
                cmd.arg(p);
                // The throwaway run-db (this is always the temp duckle_run_*.duckdb;
                // user .duckdb files are ATTACHed via SQL, never opened here as the
                // main db). Open it at storage v1.5.0 - our bundled DuckDB's native
                // version - so GEOMETRY CRS/SRID metadata persists when one stage's
                // CLI process materializes a geometry table and a later stage's
                // process re-reads it. The pre-v1.5.0 default silently drops the CRS,
                // which made snk.spatial -> ESRI Shapefile emit no .prj (issue #150).
                cmd.arg("-storage-version").arg("v1.5.0");
            }
            None => {
                cmd.arg(":memory:");
            }
        }
        // Never process a user's ~/.duckdbrc. An init file that prints output
        // (e.g. a `.show` command) pollutes stdout and breaks autodetect,
        // schema inference, and pipeline runs. -no-init suppresses it.
        cmd.arg("-no-init");
        // DuckDB 2.0's CLI turns on "agent mode" when an AI agent variable
        // (AI_AGENT) is set and stdout is a pipe, which is how Duckle always
        // runs it, and often under such an agent. Its errors then arrive as JSON
        // behind a banner, and the banner was all a run reported. The variable
        // rather than `-no-agent`, which a 1.5 CLI refuses as an unknown option.
        cmd.env("DUCKDB_AGENT_MODE", "0");
        // A run with the GPU loads Sirius, which reads the config Duckle wrote
        // for it, if it wrote one (`gpu.rs`).
        if let Some(cfg) = crate::gpu::config_for_children() {
            cmd.env("SIRIUS_CONFIG_FILE", cfg);
        }
        if json {
            cmd.arg("-json");
        }
        if allow_unsigned_extensions() {
            cmd.arg("-unsigned");
        }
        // The SQL goes in on STDIN, not as `-c <sql>`.
        //
        // It carries the secret preamble - `CREATE SECRET ... (KEY_ID '...',
        // SECRET '...')` for S3, Azure and every ATTACH that needs a password -
        // and an argv is not private. On Linux any local user can read
        // /proc/<pid>/cmdline while the child runs, and `ps` shows it on most
        // systems. `execute_batched` has always fed its script through stdin
        // for this reason; this path did not, so the per-stage executor put on
        // the command line exactly what the batched one took care to keep off
        // it.
        //
        // Safe here specifically because stdout and stderr are already drained
        // by the threads below. The known hazard with a piped stdin is that the
        // CLI then fully buffers stdout and flushes only at exit, which breaks
        // reading it incrementally - a sentinel-framed persistent session. This
        // reads to EOF and waits for exit, so buffering until exit costs
        // nothing. Measured on the pinned 1.5.4: `-json` output arrives intact,
        // a failing statement still exits 1, and a clean one exits 0.
        cmd.arg("-bail");
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        // No console flash on Windows for the per-stage spawns.
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| EngineError::Other(format!("could not start duckdb: {}", e)))?;

        // Drain stdout AND stderr on dedicated threads so the child can
        // never deadlock against a full OS pipe buffer. The previous code
        // polled try_wait() to completion and only called wait_with_output()
        // *after* the process exited - but a Windows anonymous pipe holds
        // only ~64 KiB, so once DuckDB's result exceeds that it blocks
        // writing stdout while we block waiting for it to exit. A wide-table
        // preview (`SELECT * ... LIMIT 100` over ~36 columns is ~128 KiB)
        // hit this exactly, hanging the whole pipeline on the source node's
        // preview before it ever reached the sink (issue #4). Concurrent
        // readers keep the pipe drained regardless of result size.
        use std::io::Read;
        let mut stdout_pipe = child
            .stdout
            .take()
            .ok_or_else(|| EngineError::Other("duckdb stdout not captured".into()))?;
        let mut stderr_pipe = child
            .stderr
            .take()
            .ok_or_else(|| EngineError::Other("duckdb stderr not captured".into()))?;
        let stdout_reader = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stdout_pipe.read_to_end(&mut buf);
            buf
        });
        let stderr_reader = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let _ = stderr_pipe.read_to_end(&mut buf);
            buf
        });

        // Written only once both readers are running, so a script larger than a
        // pipe buffer cannot stall against a child that is blocked writing
        // output nobody is taking. Dropped straight after, because the CLI
        // reads to EOF and the handle staying open would hold it there.
        if let Some(mut stdin_pipe) = child.stdin.take() {
            use std::io::Write;
            let _ = stdin_pipe.write_all(sql.as_bytes());
            let _ = stdin_pipe.flush();
        }

        let status = loop {
            match child.try_wait() {
                Ok(Some(s)) => break s,
                Ok(None) => {
                    if self.cancel.load(Ordering::Relaxed) {
                        let _ = child.kill();
                        let _ = child.wait();
                        // Killing closes the pipes, so the reader threads
                        // unblock; join them so their handles are released.
                        let _ = stdout_reader.join();
                        let _ = stderr_reader.join();
                        return Err(EngineError::Cancelled);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(40));
                }
                Err(e) => return Err(EngineError::Other(e.to_string())),
            }
        };

        let stdout_bytes = stdout_reader.join().unwrap_or_default();
        let stderr_bytes = stderr_reader.join().unwrap_or_default();
        if !status.success() {
            let mut msg = String::from_utf8_lossy(&stderr_bytes).trim().to_string();
            if msg.is_empty() {
                msg = String::from_utf8_lossy(&stdout_bytes).trim().to_string();
            }
            if msg.is_empty() {
                msg = "DuckDB CLI exited with an error".into();
            }
            return Err(EngineError::Query(msg));
        }
        Ok(String::from_utf8_lossy(&stdout_bytes).into_owned())
    }

    /// Run SQL and return the first JSON array of rows it printed
    /// (DESCRIBE / SELECT produce one array; preludes produce none).
    /// #252: the identity of this stage's completed output, or None when the
    /// stage did not ask for caching or cannot be keyed honestly.
    ///
    /// Refused without an upstream relation on purpose. A stage that reads the
    /// outside world has no input identity this pipeline can checksum, so the
    /// only key available would be its configuration - and that would return
    /// last week's answer for a file that has since changed.
    fn output_cache_key(
        &self,
        db: &Path,
        stage: &plan::Stage,
        pipeline_name: Option<&str>,
    ) -> Option<outcache::Key> {
        if !stage.cache_output {
            return None;
        }
        // One run that must not touch the cache, without editing the pipeline.
        // Set by `duckle-runner --no-cache`. It neither reads nor writes: a run
        // taken to settle whether the cache is lying should not then overwrite
        // the evidence.
        if std::env::var("DUCKLE_NO_CACHE").map(|v| v != "0").unwrap_or(false) {
            return None;
        }
        let view = stage.cache_input_view.as_deref()?;
        let ws = std::env::var("DUCKLE_WORKSPACE")
            .ok()
            .filter(|s| !s.is_empty())?;
        // #246: for a Python stage the installed packages are part of the
        // input, and a stage with no workspace environment has no identity to
        // key on at all - so it is refused rather than keyed on the script.
        let env_hash = if stage.component_id == "code.python" {
            pyenv::inspect(std::path::Path::new(&ws)).environment_hash
        } else {
            None
        };
        let config_fp = outcache::config_with_environment(
            &stage.component_id,
            &stage.cache_config_fp,
            env_hash.as_deref(),
        )?;
        let input_fp =
            outcache::input_fingerprint(&self.bin, db, view, |d, sql| self.run_rows(Some(d), sql))
                .ok()?;
        Some(outcache::key_for(
            std::path::Path::new(&ws),
            pipeline_name.unwrap_or("pipeline"),
            &stage.node_id,
            &config_fp,
            &input_fp,
        ))
    }

    /// The columns of a parquet file, for the output record (#305).
    ///
    /// Best effort: an empty list means NOT RECORDED rather than "no columns",
    /// which is why nothing treats emptiness as evidence. Asked of DuckDB
    /// rather than inferred from the pipeline, because what matters later is
    /// the shape of the FILE a retry would bind, not the shape the document
    /// says the node has.
    fn parquet_columns(&self, file: &Path) -> Vec<String> {
        // `column_name`, not `name`: DESCRIBE names its first column
        // `column_name`, and asking for `name` is a binder error that comes
        // back as an empty list rather than a failure - which is how this
        // silently recorded no columns at all until it was run.
        let sql = format!(
            "SELECT column_name FROM (DESCRIBE SELECT * FROM read_parquet('{}'))",
            file.to_string_lossy().replace(char::from(92), "/").replace('\'', "''")
        );
        self.run_rows(None, &sql)
            .map(|rows| {
                rows.iter()
                    .filter_map(|r| r.get("column_name").and_then(|v| v.as_str()).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The rows of the LAST statement in `sql`, for a script that sets up
    /// before it asks. A `CREATE SECRET` answers with a `Success` row of its own,
    /// which `run_rows` returns as if it were the query's; measured on 1.5.5, an
    /// empty final result still prints `[]`, so the last array is always the
    /// final statement's.
    fn run_last_rows(&self, db: Option<&Path>, sql: &str) -> Result<Vec<JsonValue>, EngineError> {
        let out = self.run(db, sql, true)?;
        match parse_json_arrays_checked(&out) {
            Ok(arrays) => Ok(arrays.into_iter().last().unwrap_or_default()),
            Err((_, reason)) => Err(json_bridge_failure(&reason, &out)),
        }
    }

    fn run_rows(&self, db: Option<&Path>, sql: &str) -> Result<Vec<JsonValue>, EngineError> {
        let out = self.run(db, sql, true)?;
        // Checked, because these rows are the ones a sink writes: 26 sink
        // executors reach their target through here, and an unreadable result
        // that came back as "no rows" made every one of them report success
        // having written nothing.
        match parse_json_arrays_checked(&out) {
            Ok(arrays) => Ok(arrays.into_iter().next().unwrap_or_default()),
            Err((_, reason)) => Err(json_bridge_failure(&reason, &out)),
        }
    }

    /// Stream rows from `view` in bounded `batch_size` pages so warehouse sinks
    /// (Snowflake, SQL Server, Databricks) can avoid materializing entire large
    /// tables into `Vec<JsonValue>` at once.
    #[allow(dead_code)]
    fn run_view_batches<F>(
        &self,
        db: Option<&Path>,
        secret_prefix: &str,
        view: &str,
        batch_size: usize,
        mut on_batch: F,
    ) -> Result<usize, EngineError>
    where
        F: FnMut(Vec<JsonValue>) -> Result<(), EngineError>,
    {
        let page = batch_size.max(1);
        let mut offset = 0usize;
        let mut total = 0usize;
        loop {
            self.check_cancelled()?;
            let sql = format!(
                "{}SELECT * FROM {} LIMIT {} OFFSET {}",
                secret_prefix,
                plan::quote_ident(view),
                page,
                offset
            );
            let rows = self.run_rows(db, &sql)?;
            if rows.is_empty() {
                break;
            }
            let n = rows.len();
            on_batch(rows)?;
            total += n;
            offset += n;
            if n < page {
                break;
            }
        }
        Ok(total)
    }

    /// The run variables set so far, as text, for passing into a child job.
    ///
    /// A child runs in its own database, so a value the parent worked out cannot be
    /// read there the way a later step in the parent reads it. It is handed over the
    /// way every other value reaching a child is handed over: substituted as `${name}`
    /// before the child starts. Read from the run's own database, so it is whatever the
    /// run has actually set by the time the call is made.
    ///
    /// A name whose value is NULL is left out. It has no value, and the convention
    /// everywhere else is that an unset `${...}` stays as it is rather than arriving as
    /// the four characters of the word NULL.
    fn run_vars_so_far(&self, db: &Path) -> std::collections::HashMap<String, String> {
        let prefix = plan::run_var_relation("");
        let listed = self
            .run_rows(
                Some(db),
                &format!(
                    "SELECT table_name FROM duckdb_tables() WHERE table_name LIKE '{}%'",
                    prefix.replace('\'', "''")
                ),
            )
            .unwrap_or_default();
        let names: Vec<String> = listed
            .iter()
            .filter_map(|r| r.get("table_name").and_then(JsonValue::as_str))
            .filter_map(|t| t.strip_prefix(prefix.as_str()))
            .map(|n| n.to_string())
            .collect();
        if names.is_empty() {
            return Default::default();
        }
        // One question rather than one per name: every stage costs a process to ask.
        let query = names
            .iter()
            .map(|n| {
                format!(
                    "SELECT '{}' AS k, CAST(v AS VARCHAR) AS v FROM {}",
                    n.replace('\'', "''"),
                    plan::quote_ident(&plan::run_var_relation(n))
                )
            })
            .collect::<Vec<_>>()
            .join(" UNION ALL ");
        self.run_rows(Some(db), &query)
            .unwrap_or_default()
            .iter()
            .filter_map(|r| {
                let k = r.get("k").and_then(JsonValue::as_str)?;
                let v = r.get("v").and_then(JsonValue::as_str)?;
                Some((k.to_string(), v.to_string()))
            })
            .collect()
    }

    /// Row count of an already-materialized upstream view/table, for the
    /// ctl.log / ctl.warn `{rows}` token and ctl.die row-based conditions.
    /// Returns 0 when there's no input or the count can't be read - the
    /// caller treats "couldn't count" the same as empty rather than failing.
    /// Check a qa.assert expression against a view: None when it holds, or what went wrong.
    ///
    /// The expression is selected from the view, so one with an aggregate is a single
    /// statement about all the rows and one without is asked of each row. Anything but TRUE
    /// counts against it, because NULL means it could not say.
    fn check_assertion(
        &self,
        db: &Path,
        view: Option<&str>,
        expression: &str,
    ) -> Result<Option<String>, EngineError> {
        let view = view.ok_or_else(|| EngineError::Query("no input to check".into()))?;
        let rows = self.run_rows(
            Some(db),
            &format!(
                "SELECT count(*) AS total, count(*) FILTER (WHERE ok IS NOT TRUE) AS failed \
                 FROM (SELECT ({expression}) AS ok FROM {})",
                plan::quote_ident(view)
            ),
        )?;
        let count = |key: &str| rows.first().and_then(|r| r.get(key)).and_then(JsonValue::as_u64).unwrap_or(0);
        let (total, failed) = (count("total"), count("failed"));
        Ok((failed > 0).then(|| {
            if total == 1 {
                format!("{expression} does not hold")
            } else {
                format!("{failed} of {total} rows do not meet {expression}")
            }
        }))
    }

    fn count_view(&self, db: &Path, view: Option<&str>) -> u64 {
        let Some(view) = view else { return 0 };
        let sql = format!("SELECT count(*) AS c FROM {}", plan::quote_ident(view));
        self.run_rows(Some(db), &sql)
            .ok()
            .and_then(|rows| rows.into_iter().next())
            .and_then(|row| row.get("c").cloned())
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .unwrap_or(0)
    }

    // ---- Inspection ----------------------------------------------------

    /// Inspect a source for its schema and a small preview. `format` is
    /// the string the frontend ships (`"csv"`, `"parquet"`, `"s3"`, ...).
    pub fn inspect(&self, format: &str, options: JsonValue) -> Result<Inspection, EngineError> {
        // Resolve ${ENV:NAME} secrets from the environment exactly as the run
        // path does (context::apply_env). Without this a host or password stored
        // as ${ENV:...} reaches the ATTACH verbatim, the connection fails, and
        // autodetect falls back to a fake schema (issue #148).
        let mut options = options;
        let resolved = crate::context::apply_env_to_value(&mut options);
        // GHSA-fpvx-vmxc-wxxr: a driver's error can quote what it was given, a connection
        // string with its password say, so an inspect's error is redacted as a
        // run's is, whichever surface asked: the web editor, the desktop's
        // autodetect, the catalog.
        let secrets = inspect_secrets(format, &options, resolved);
        self.inspect_resolved(format, &options).map_err(|e| e.redacted(&secrets))
    }

    fn inspect_resolved(&self, format: &str, options: &JsonValue) -> Result<Inspection, EngineError> {
        // SQL Server / Synapse: introspect through the catalog, never a SELECT *
        // probe. The tiberius driver panics (todo!) while parsing the result
        // COLMETADATA for a sql_variant column or a CLR UDT (geometry /
        // geography / hierarchyid), so any SELECT * that touches such a column
        // aborts the probe - and autodetect uses SELECT *, so it meets them even
        // when a curated run that projects only supported columns would not
        // (#141). Describing the query with sys.dm_exec_describe_first_result_set
        // returns the schema as ordinary text columns, so the panic path is never taken
        // and every column type resolves. Returns None only when there is no
        // table / query to introspect, in which case we fall through.
        if matches!(format, "sqlserver" | "synapse") {
            if let Some(insp) = self.inspect_sqlserver_catalog(format, options)? {
                return Ok(insp);
            }
        }
        let select = match plan::source_select_for_format(format, options) {
            Some(select) => select,
            // An ATTACH-relational source (postgres/mysql/...) has a SELECT
            // builder; None here means its connection props are incomplete, not
            // that it is a driver source, so report it unsupported rather than
            // spawning a probe that would try to connect (this keeps
            // schema-drift's hermetic "not introspectable" classification).
            None if plan::is_attach_relational_format(format) => {
                return Err(EngineError::Unsupported(format!(
                    "Format '{}' is not supported",
                    format
                )))
            }
            // No plain SELECT at all: a driver / API source (oracle, sqlserver,
            // clickhouse, ...) that only produces rows at run time. Inspect it by
            // running the same driver with a capped query into a throwaway DB
            // (issue #148).
            None => return self.inspect_driver_source(format, options),
        };
        let prelude = self.source_prelude(format, options);

        // The prelude can open with a CREATE SECRET, whose own answer comes first.
        let describe_sql = format!("{}DESCRIBE {};", prelude, select);
        let cols = self.run_last_rows(None, &describe_sql)?;
        let schema: Vec<Column> = cols.iter().filter_map(parse_describe_row).collect();

        let sample_sql = format!("{}{} LIMIT {};", prelude, select, PREVIEW_LIMIT);
        let rows = self.run_last_rows(None, &sample_sql).unwrap_or_default();

        Ok(Inspection {
            schema,
            sample_rows: rows,
        })
    }

    /// Inspect a driver / API source (oracle, sqlserver, clickhouse, snowflake,
    /// databricks, teradata, cassandra, lancedb, xml, qvd, ...) that produces
    /// rows only at run time and so has no plain SELECT in
    /// `source_select_for_format`. Run the SAME driver the run path uses through
    /// a tiny synthetic `source -> parquet` pipeline with a capped sample, then
    /// read that parquet's real schema. The schema is therefore exactly what a
    /// run produces; a driver or connection failure returns the honest error,
    /// never a fabricated col_1/col_2/col_3 schema (issue #148).
    fn inspect_driver_source(
        &self,
        format: &str,
        options: &JsonValue,
    ) -> Result<Inspection, EngineError> {
        let out = self.run_driver_probe(format, options, PREVIEW_ROW_LIMIT)?;
        let out_str = out.to_string_lossy().replace('\\', "/");
        // The parquet carries the real schema the driver returned.
        let inspection = self.inspect("parquet", serde_json::json!({ "path": out_str }));
        let _ = std::fs::remove_file(&out);
        inspection
    }

    /// Run `src.<format>` with `options`, its query capped at `cap` rows, into a
    /// throwaway parquet, and return that file for the caller to read and remove.
    /// The driver is the one a run uses, so what lands in the file is what a run
    /// of the node would read.
    fn run_driver_probe(
        &self,
        format: &str,
        options: &JsonValue,
        cap: usize,
    ) -> Result<std::path::PathBuf, EngineError> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static INSPECT_SEQ: AtomicU64 = AtomicU64::new(0);

        // A probe RUNS the component, and DuckLake Maintenance compacts files,
        // expires snapshots and deletes orphans. Performing that to find out
        // which columns it returns is not a preview; it is maintenance nobody
        // asked for - and unlike a CDC snapshot it cannot be made repeatable by
        // declining to save state.
        if format == "ducklake.maintain" {
            return Err(EngineError::Unsupported(
                "src.ducklake.maintain cannot be autodetected: finding out what it returns would \
                 mean performing the maintenance operation. It emits what it did, so run it to \
                 see the columns."
                    .to_string(),
            ));
        }
        let component_id = format!("src.{}", format);
        // Cap the driver fetch where we can; correctness does not depend on it.
        let mut src_props = options.clone();
        if let Some(capped) = plan::preview_source_query(format, &src_props, cap) {
            if let Some(obj) = src_props.as_object_mut() {
                obj.insert("query".to_string(), JsonValue::String(capped));
            }
        }
        // Unique temp parquet for this probe (no wall-clock / rng in engine code;
        // pid + a process-local counter is unique enough).
        let unique = format!(
            "{}_{}",
            std::process::id(),
            INSPECT_SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let out = std::env::temp_dir().join(format!("duckle_inspect_{}.parquet", unique));
        let out_str = out.to_string_lossy().replace('\\', "/");

        let doc_json = serde_json::json!({
            "nodes": [
                { "id": "duckle_inspect_src", "position": { "x": 0, "y": 0 },
                  "data": { "label": "inspect", "componentId": component_id,
                            "properties": src_props } },
                { "id": "duckle_inspect_out", "position": { "x": 220, "y": 0 },
                  "data": { "label": "inspect_out", "componentId": "snk.parquet",
                            "properties": { "path": out_str } } }
            ],
            "edges": [
                { "id": "duckle_inspect_edge", "source": "duckle_inspect_src",
                  "target": "duckle_inspect_out", "sourceHandle": "main",
                  "targetHandle": "main", "data": { "connectionType": "main" } }
            ]
        });
        let doc: PipelineDoc = serde_json::from_value(doc_json)
            .map_err(|e| EngineError::Query(format!("autodetect: build probe pipeline: {}", e)))?;

        // A driver can panic (not just error) while decoding a column type it
        // does not support: tiberius hits an unimplemented decode path in the
        // SQL Server COLMETADATA for sql_variant or a CLR UDT (how geography /
        // geometry / hierarchyid arrive). Autodetect probes with SELECT *, so it
        // meets these columns even when a curated run that projects only the
        // supported columns would not. Contain the panic here so autodetect
        // surfaces a clean error instead of aborting the whole app (#141). This
        // relies on the unwind panic strategy set in the release profile; the
        // probe DB / parquet / NDJSON are throwaway per-call temporaries, so
        // AssertUnwindSafe is sound.
        let probe = self.for_probe();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            probe.execute_pipeline(&doc)
        }))
        .map_err(|_| {
            let _ = std::fs::remove_file(&out);
            EngineError::Query(format!(
                "autodetect: the src.{} driver hit a column type it cannot decode \
                 (for example a SQL Server sql_variant column, or a UDT such as \
                 geography, geometry or hierarchyid). Select only the supported \
                 columns in the source query to autodetect, or set the schema manually.",
                format
            ))
        })?;
        if result.status != "ok" {
            let _ = std::fs::remove_file(&out);
            let msg = result
                .nodes
                .get("duckle_inspect_src")
                .and_then(|n| n.error.clone())
                .or_else(|| result.nodes.values().find_map(|n| n.error.clone()))
                .unwrap_or_else(|| format!("autodetect failed for src.{}", format));
            return Err(EngineError::Query(msg));
        }
        Ok(out)
    }

    /// SQL Server / Synapse autodetect that never trips the tiberius COLMETADATA
    /// panic (#141). Instead of a `SELECT *` probe (which asks the driver to
    /// describe every column, and tiberius `todo!()`s on `sql_variant` and the
    /// CLR UDT types `geometry` / `geography` / `hierarchyid`), it describes the
    /// source query with the `sys.dm_exec_describe_first_result_set` TVF (SQL
    /// Server 2012+, so the reporter's 2014 is covered) and projects only
    /// `name` / `system_type_name` / `is_nullable`, each `CAST` to `nvarchar` /
    /// `int`. The bare `EXEC sp_describe_first_result_set` returns the proc's
    /// full native column set, which differs by server version and made tiberius
    /// panic decoding the describe result itself on 2014's older TDS; wrapping
    /// the TVF in a cast projection means the driver only ever meets two nvarchar
    /// and one int column. That yields the real name + type of every column
    /// regardless of type. The preview then reads a small sample with those
    /// unsafe types cast to text, so it does not trip the panic either. Returns
    /// `Ok(None)` when there is no table or query to introspect (the caller then
    /// falls back to the generic driver probe).
    fn inspect_sqlserver_catalog(
        &self,
        format: &str,
        options: &JsonValue,
    ) -> Result<Option<Inspection>, EngineError> {
        // The query to describe: an explicit query / sql wins, else SELECT * from
        // the qualified table. No table and no query -> nothing to introspect.
        let str_opt = |k: &str| {
            options
                .get(k)
                .and_then(JsonValue::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        let query = if let Some(q) = str_opt("query").or_else(|| str_opt("sql")) {
            q.to_string()
        } else if let Some(table) = str_opt("tableName").or_else(|| str_opt("table")) {
            let schema = str_opt("schema").unwrap_or("dbo");
            format!(
                "SELECT * FROM [{}].[{}]",
                schema.replace(']', "]]"),
                table.replace(']', "]]")
            )
        } else {
            return Ok(None);
        };

        // 1. Schema: one row per output column, columns `name` + `system_type_name`.
        //    Project only the three fields we read, each cast to a type tiberius
        //    always decodes, so the describe result can never panic the driver.
        let describe = format!(
            "SELECT CAST(name AS nvarchar(128)) AS name, \
             CAST(system_type_name AS nvarchar(256)) AS system_type_name, \
             CAST(is_nullable AS int) AS is_nullable \
             FROM sys.dm_exec_describe_first_result_set(N'{}', NULL, 0) \
             ORDER BY column_ordinal",
            sql_escape(&query)
        );
        let meta = self.sqlserver_probe_rows(format, options, &describe)?;
        if meta.is_empty() {
            return Err(EngineError::Query(format!(
                "autodetect: SQL Server returned no columns for the source. \
                 Check the table name / query. Query: {}",
                query
            )));
        }
        let schema: Vec<Column> = meta
            .iter()
            .filter_map(|r| {
                let name = r.get("name").and_then(JsonValue::as_str)?.to_string();
                let type_name = r
                    .get("system_type_name")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("");
                let nullable = r
                    .get("is_nullable")
                    .and_then(|v| v.as_bool().or_else(|| v.as_i64().map(|n| n != 0)))
                    .unwrap_or(true);
                Some(Column {
                    tags: Vec::new(),
                    name,
                    data_type: map_sqlserver_type(type_name),
                    nullable,
                    primary_key: None,
                    format: None,
                })
            })
            .collect();
        if schema.is_empty() {
            return Err(EngineError::Query(
                "autodetect: SQL Server described 0 usable columns".into(),
            ));
        }

        // 2. Sample rows: cap a read of the same query with the unsafe column
        //    types converted to text so tiberius only ever meets decodable types.
        //    Best-effort: if the sample still fails, return the schema alone.
        let proj = meta
            .iter()
            .filter_map(|r| {
                let name = r.get("name").and_then(JsonValue::as_str)?;
                let type_name = r
                    .get("system_type_name")
                    .and_then(JsonValue::as_str)
                    .unwrap_or("");
                Some(sqlserver_preview_expr(name, type_name))
            })
            .collect::<Vec<_>>()
            .join(", ");
        let sample_sql = format!("SELECT TOP {} {} FROM ({}) q", PREVIEW_LIMIT, proj, query);
        let sample_rows = self
            .sqlserver_probe_rows(format, options, &sample_sql)
            .unwrap_or_default();

        Ok(Some(Inspection {
            schema,
            sample_rows,
        }))
    }

    /// Run one SQL Server / Synapse query through the same driver the run path
    /// uses and return its rows as JSON. Drives a synthetic `src.<format>(query)
    /// -> snk.parquet` probe, then reads the parquet back. Used by
    /// `inspect_sqlserver_catalog` for catalog queries whose result columns are
    /// all decodable types.
    fn sqlserver_probe_rows(
        &self,
        format: &str,
        options: &JsonValue,
        query: &str,
    ) -> Result<Vec<JsonValue>, EngineError> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);

        let mut src_props = options.clone();
        if let Some(obj) = src_props.as_object_mut() {
            obj.insert("query".to_string(), JsonValue::String(query.to_string()));
            // The source builder can prefer a table over the query; drop it so
            // our catalog query is the one that runs.
            obj.remove("tableName");
            obj.remove("table");
        }
        let unique = format!(
            "{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let out = std::env::temp_dir().join(format!("duckle_mssql_probe_{}.parquet", unique));
        let out_str = out.to_string_lossy().replace('\\', "/");

        let doc_json = serde_json::json!({
            "nodes": [
                { "id": "probe_src", "position": { "x": 0, "y": 0 },
                  "data": { "label": "probe", "componentId": format!("src.{}", format),
                            "properties": src_props } },
                { "id": "probe_out", "position": { "x": 220, "y": 0 },
                  "data": { "label": "out", "componentId": "snk.parquet",
                            "properties": { "path": out_str } } }
            ],
            "edges": [
                { "id": "probe_edge", "source": "probe_src", "target": "probe_out",
                  "sourceHandle": "main", "targetHandle": "main",
                  "data": { "connectionType": "main" } }
            ]
        });
        let doc: PipelineDoc = serde_json::from_value(doc_json)
            .map_err(|e| EngineError::Query(format!("autodetect: build sqlserver probe: {}", e)))?;

        // The catalog queries return only decodable column types, so the tiberius
        // panic path is never taken; keep the guard so a driver quirk can never
        // abort the whole app. Temp parquet is a throwaway per-call file.
        let probe = self.for_probe();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            probe.execute_pipeline(&doc)
        }))
        .map_err(|_| {
            let _ = std::fs::remove_file(&out);
            EngineError::Query(
                "autodetect: the SQL Server driver panicked running a catalog query".into(),
            )
        })?;
        if result.status != "ok" {
            let _ = std::fs::remove_file(&out);
            let msg = result
                .nodes
                .get("probe_src")
                .and_then(|n| n.error.clone())
                .or_else(|| result.nodes.values().find_map(|n| n.error.clone()))
                .unwrap_or_else(|| "autodetect: sqlserver catalog query failed".into());
            return Err(EngineError::Query(msg));
        }
        let rows = self.run_rows(
            None,
            &format!("SELECT * FROM read_parquet('{}')", out_str),
        );
        let _ = std::fs::remove_file(&out);
        rows
    }

    /// Column-level lineage for a single SQL query: which source columns feed
    /// each projected column. Asks DuckDB to serialize the SQL to its AST
    /// (json_serialize_sql, a core function - no extension) and resolves the
    /// lineage from it. Foundation for impact analysis / breaking-change diff /
    /// data contracts.
    /// "From SQL": a pipeline document from a pasted SELECT, one step per CTE
    /// (see `fromsql`). Also returns why, when the query had to be kept as one
    /// step.
    pub fn pipeline_from_sql(&self, sql: &str) -> Result<(JsonValue, Option<String>), EngineError> {
        let q = format!("SELECT json_serialize_sql('{}') AS ast", sql_escape(sql));
        let ast = self
            .run_rows(None, &q)?
            .into_iter()
            .next()
            .and_then(|r| r.get("ast").cloned())
            .ok_or_else(|| EngineError::Query("from sql: no AST returned".into()))?;
        let ast = match ast {
            JsonValue::String(s) => serde_json::from_str(&s)
                .map_err(|e| EngineError::Query(format!("from sql: parse AST: {e}")))?,
            other => other,
        };
        let split = fromsql::split(&ast).map_err(EngineError::Query)?;
        // Every part back to SQL in one round trip, so the steps are DuckDB's
        // own reading of the query rather than text sliced out of it.
        let back: Vec<String> = split
            .parts
            .iter()
            .enumerate()
            .map(|(i, p)| {
                format!(
                    "SELECT {i} AS i, json_deserialize_sql('{}') AS sql",
                    sql_escape(&fromsql::statement_json(&p.node))
                )
            })
            .collect();
        let mut sql_of = vec![String::new(); split.parts.len()];
        for row in self.run_rows(None, &format!("{} ORDER BY i", back.join(" UNION ALL ")))? {
            let i = row.get("i").and_then(JsonValue::as_u64).unwrap_or(u64::MAX) as usize;
            if let (Some(slot), Some(text)) = (sql_of.get_mut(i), row.get("sql").and_then(JsonValue::as_str)) {
                *slot = text.to_string();
            }
        }
        if sql_of.iter().any(String::is_empty) {
            return Err(EngineError::Query("from sql: a step could not be turned back into SQL".into()));
        }
        Ok((fromsql::pipeline(&split, &sql_of), split.kept_whole.clone()))
    }

    pub fn column_lineage(&self, sql: &str) -> Result<Vec<lineage::OutputColumn>, EngineError> {
        self.column_lineage_over(sql, None)
    }

    /// `column_lineage` for a stage reading one input whose columns are known
    /// (`lineage::lineage_over_input`).
    fn column_lineage_over(
        &self,
        sql: &str,
        input: Option<(&str, &[String])>,
    ) -> Result<Vec<lineage::OutputColumn>, EngineError> {
        let q = format!("SELECT json_serialize_sql('{}') AS ast", sql_escape(sql));
        let rows = self.run_rows(None, &q)?;
        let ast = rows
            .into_iter()
            .next()
            .and_then(|r| r.get("ast").cloned())
            .ok_or_else(|| EngineError::Query("lineage: no AST returned".into()))?;
        // A JSON-typed column may come back as a nested object or as a string.
        let ast = match ast {
            JsonValue::String(s) => serde_json::from_str(&s)
                .map_err(|e| EngineError::Query(format!("lineage: parse AST: {}", e)))?,
            other => other,
        };
        if ast.get("error").and_then(|e| e.as_bool()) == Some(true) {
            return Err(EngineError::Query(
                "lineage: the SQL could not be parsed".into(),
            ));
        }
        Ok(lineage::lineage_over_input(&ast, input))
    }

    /// Whole-pipeline column lineage: for each stage, trace every output column
    /// back to the root source columns it came from, by stitching per-stage
    /// `column_lineage` across the edge graph. Returns node_id ->
    /// [(output_column, root_sources)]. Sources are roots; sinks / passthrough
    /// views are transparent. Best-effort: a stage whose SQL can't be serialized
    /// degrades to a passthrough rather than failing the whole trace.
    pub fn pipeline_column_lineage(
        &self,
        doc: &PipelineDoc,
    ) -> Result<std::collections::HashMap<String, Vec<(String, Vec<lineage::RootColumn>)>>, EngineError>
    {
        use std::collections::HashMap;
        let compiled = plan::compile(doc)?;
        // Upstream node ids feeding each node, from the edge graph.
        let mut upstreams: HashMap<String, Vec<String>> = HashMap::new();
        for e in &doc.edges {
            upstreams.entry(e.target.clone()).or_default().push(e.source.clone());
        }
        // Per-stage lineage: sources are roots; transforms get column_lineage on
        // their SELECT body; anything else (COPY sink, etc.) is a passthrough.
        let mut graph: HashMap<String, lineage::NodeLineage> = HashMap::new();
        for st in &compiled.stages {
            let ups = upstreams.get(&st.node_id).cloned().unwrap_or_default();
            let outputs = if st.component_id.starts_with("src.") {
                Vec::new()
            } else if let Some(sel) = lineage::select_body(&st.sql) {
                // Stages are topologically ordered, so a sole upstream is already in
                // the graph: when its columns are named, a `*` over it is named too.
                let known: Option<Vec<String>> = match ups.as_slice() {
                    [u] => graph
                        .get(u)
                        .map(|g| g.outputs.iter().map(|o| o.name.clone()).collect::<Vec<_>>())
                        .filter(|c| !c.is_empty() && !c.iter().any(|n| n == "*")),
                    _ => None,
                };
                let input = ups.first().map(String::as_str).zip(known.as_deref());
                self.column_lineage_over(&sel, input).unwrap_or_default()
            } else {
                Vec::new()
            };
            graph.insert(st.node_id.clone(), lineage::NodeLineage { outputs, upstreams: ups });
        }
        // Resolve roots for every column of every stage that projects columns.
        let mut out: HashMap<String, Vec<(String, Vec<lineage::RootColumn>)>> = HashMap::new();
        for st in &compiled.stages {
            if let Some(nl) = graph.get(&st.node_id) {
                if nl.outputs.is_empty() {
                    continue;
                }
                let cols = nl
                    .outputs
                    .iter()
                    .map(|o| (o.name.clone(), lineage::resolve_roots(&st.node_id, &o.name, &graph)))
                    .collect();
                out.insert(st.node_id.clone(), cols);
            }
        }
        // Make sinks and pass-through nodes transparent: a node that resolved no
        // columns of its own (a COPY sink, a pass-through view) carries through
        // the columns + roots of its sole upstream when that upstream resolved.
        // This lets lineage and impact reach the sink. Stages are topologically
        // ordered, so a single forward pass also propagates through chains.
        for st in &compiled.stages {
            if out.contains_key(&st.node_id) || st.component_id.starts_with("src.") {
                continue;
            }
            let ups = match upstreams.get(&st.node_id) {
                Some(u) if u.len() == 1 => u,
                _ => continue,
            };
            if let Some(cols) = out.get(&ups[0]).cloned() {
                out.insert(st.node_id.clone(), cols);
            }
        }
        Ok(out)
    }

    /// Statements that must run before a source query: cloud credentials,
    /// the azure extension, or ATTACH for a DuckDB file.
    fn source_prelude(&self, format: &str, options: &JsonValue) -> String {
        let mut p = String::new();
        if let Some(secret) = secret_statement(secret_family(format), "duckle_inspect", options) {
            p.push_str(&secret);
            p.push(' ');
        }
        if format == "azureblob" {
            p.push_str(&crate::policy::duckdb_extension_prelude("azure", false));
        }
        // What the RUN path loads for this component, asked OF the run path
        // rather than kept as a second list here.
        //
        // A second list is how `gdb` came to be missing (#327: autodetect said
        // "st_read is not in the catalog" on a node that ran fine) and how a
        // Hugging Face token secret was missing after it. attach_prelude
        // already knows every extension load and connector secret, so this
        // asks it instead of restating it.
        //
        // Excluded: the formats whose ATTACH this function issues below with
        // its own read-only variant. Attaching `duckle_src` twice is an error,
        // not a no-op.
        let attaches_here = matches!(format, "duckdb" | "ducklake" | "ducklake_snapshots")
            || plan::is_attach_relational_format(format);
        if !attaches_here {
            p.push_str(&plan::attach_prelude(&format!("src.{format}"), options));
        }
        if format == "duckdb" {
            if let Some(db) = options.get("database").and_then(JsonValue::as_str) {
                p.push_str(&format!(
                    "ATTACH '{}' AS duckle_src (READ_ONLY); ",
                    sql_escape(db)
                ));
            }
        }
        // DuckLake autodetect + snapshot inspector: ATTACH the catalog read-only
        // as duckle_src so the inspect SELECT (build_relational_source) or the
        // ducklake_snapshots() listing resolves (issue #18; Data Diff feature).
        if format == "ducklake" || format == "ducklake_snapshots" {
            p.push_str(&plan::ducklake_attach(options, true));
        }
        // ATTACH-based relational sources need their catalog attached as
        // duckle_src before the inspect DESCRIBE / sample SELECT can resolve the
        // table, exactly as the run path does (#129: Postgres autodetect
        // returned col_1/col_2/col_3 because no arm attached the catalog).
        if plan::is_attach_relational_format(format) {
            p.push_str(&plan::attach_prelude(&format!("src.{format}"), options));
        }
        p
    }

    // ---- Execution -----------------------------------------------------

    pub fn execute_pipeline(&self, doc: &PipelineDoc) -> RunResult {
        self.execute_pipeline_with_events(doc, None::<&str>, None, |_| {})
    }

    /// Like [`execute_pipeline`], naming the per-pipeline run-log folder
    /// (`<DUCKLE_LOG_DIR>/<pipeline_name>/runtime.log`). Used by headless
    /// runners (the scheduler) that have no event sink but still want the
    /// run logged under the pipeline's name rather than the fallback folder.
    pub fn execute_pipeline_named(&self, doc: &PipelineDoc, pipeline_name: &str) -> RunResult {
        self.execute_pipeline_with_events(doc, None::<&str>, Some(pipeline_name), |_| {})
    }

    /// Execute a pipeline, optionally only the subgraph upstream of
    /// `target`, streaming [`PipelineEvent`]s through `on_event`.
    ///
    /// A src.webhook in the run holds its senders' connections until the run
    /// ends and answers from the run's outcome: 200 when the whole run
    /// succeeded, 503 otherwise so the sender retries. It used to answer 200 as
    /// soon as its own rows were stored, and senders do not retry a 200, so an
    /// event whose run then failed further down was lost. The held connections
    /// belong to this run alone - one engine can drive several runs at once,
    /// and a child pipeline answers its own.
    pub fn execute_pipeline_with_events<F>(
        &self,
        doc: &PipelineDoc,
        target: Option<&str>,
        pipeline_name: Option<&str>,
        user_on_event: F,
    ) -> RunResult
    where
        F: FnMut(PipelineEvent),
    {
        use std::io::Write;
        let acks = Arc::new(std::sync::Mutex::new(Vec::new()));
        // #329 / #296: a limit is armed by the run that was started, never by a
        // child it calls - the child runs on this clone and inherits it.
        let deadline = match (&self.deadline, doc.max_run_seconds.filter(|s| *s > 0)) {
            (None, Some(secs)) => Some(Arc::new(Deadline { secs, fired: AtomicBool::new(false) })),
            _ => None,
        };
        let run = DuckdbEngine {
            webhook_acks: Some(Arc::clone(&acks)),
            deadline: deadline.clone().or_else(|| self.deadline.clone()),
            ..self.clone()
        };
        // The watchdog marks the deadline and then asks for a cancel, which
        // kills the running DuckDB child. It is told when the run ends and is
        // joined before anything reads the flag, so it cannot fire into the
        // engine's NEXT run.
        let watchdog = deadline.as_ref().map(|d| {
            let (done, wait) = std::sync::mpsc::channel::<()>();
            let (d, cancel) = (Arc::clone(d), Arc::clone(&run.cancel));
            let handle = std::thread::spawn(move || {
                if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) =
                    wait.recv_timeout(std::time::Duration::from_secs(d.secs))
                {
                    d.fired.store(true, Ordering::Relaxed);
                    cancel.store(true, Ordering::Relaxed);
                }
            });
            (done, handle)
        });
        let result = run.execute_pipeline_in_run(doc, target, pipeline_name, user_on_event);
        if let Some((done, handle)) = watchdog {
            let _ = done.send(());
            let _ = handle.join();
            // The cancel was the deadline's, not anyone's request, so it must not
            // outlive this run on an engine that is used again.
            if deadline.as_ref().is_some_and(|d| d.fired.load(Ordering::Relaxed)) {
                self.cancel.store(false, Ordering::Relaxed);
            }
        }
        let answer: &[u8] = if result.status == "ok" {
            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
        } else {
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 5\r\nConnection: close\r\n\r\nretry"
        };
        for mut sender in acks.lock().unwrap_or_else(|p| p.into_inner()).drain(..) {
            let _ = sender.write_all(answer);
            let _ = sender.flush();
        }
        result
    }

    fn execute_pipeline_in_run<F>(
        &self,
        doc: &PipelineDoc,
        target: Option<&str>,
        pipeline_name: Option<&str>,
        mut user_on_event: F,
    ) -> RunResult
    where
        F: FnMut(PipelineEvent),
    {
        let total_start = Instant::now();
        // NOTE: do NOT clear the cancel flag here. Each top-level run is given a
        // fresh flag via for_new_run(); clearing on every entry would let a
        // nested sub-pipeline run (ctl.iterate/foreach/runjob/parallelize) wipe
        // a cancel the user requested mid-loop.

        // #299: before ANY other check, including whether the engine is
        // installed. A newer format may carry settings this build cannot see -
        // a declared parameter contract, a schedule exclusion - and reading it
        // anyway runs something other than what the file describes without
        // failing. It is also the more useful of the two errors: upgrading
        // Duckle is what fixes it, and that installs the engine too.
        if let Err(e) = crate::format::refuse_if_too_new(doc.format_version) {
            return RunResult::failed(total_start, e.to_string());
        }
        // Sub-flows run as their own nodes inside this pipeline. Expanded before
        // anything reads the graph, so the plan, masking (tags by node id),
        // previews and lineage all see the same nodes.
        let subs = self.inherited_subs.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let expanded = match crate::subflow::expand(doc, &subs) {
            Ok(expanded) => expanded,
            Err(e) => return RunResult::failed(total_start, e.to_string()),
        };
        let doc = expanded.as_ref().unwrap_or(doc);

        if !cli_present(&self.bin) {
            return RunResult::failed(total_start, duckdb_missing_message(&self.bin));
        }

        // #298: a property no builder reads changed nothing, and before this
        // nothing said so - the run used the default and the numbers looked
        // fine. Warned rather than refused, because a pipeline that has quietly
        // carried a dead property for a year should start telling its operator,
        // not stop running the day they upgrade. DUCKLE_STRICT_PROPERTIES=1
        // turns it into a refusal for a workspace that wants one.
        let property_findings: Vec<crate::props::Finding> =
            crate::props::check(doc).into_iter().filter(|f| f.fails).collect();
        if !property_findings.is_empty() {
            if crate::props::strict_execution() {
                return RunResult::failed(
                    total_start,
                    property_findings
                        .iter()
                        .map(|f| format!("{}: {}", f.node, f.message))
                        .collect::<Vec<_>>()
                        .join("; "),
                );
            }
            for f in &property_findings {
                user_on_event(PipelineEvent::Log {
                    node_id: f.node.clone(),
                    level: "warn".into(),
                    message: f.message.clone(),
                });
            }
        }

        // #246: a Python stage against an environment that is not the one
        // uv.lock describes produces a run that is not the run the lock says it
        // is. Checked BEFORE anything executes, because the point is to catch
        // it instead of discovering it in the numbers afterwards. Silent unless
        // the workspace committed a lock, and silent for a pipeline with no
        // Python in it.
        if doc.nodes.iter().any(|n| {
            n.data.component_id.as_deref() == Some("code.python")
        }) {
            if let Ok(ws) = std::env::var("DUCKLE_WORKSPACE") {
                if !ws.trim().is_empty() {
                    match pyenv::guard(std::path::Path::new(&ws)) {
                        Ok(Some(note)) => user_on_event(PipelineEvent::Log {
                            node_id: String::new(),
                            level: "warn".into(),
                            message: note,
                        }),
                        Ok(None) => {}
                        Err(e) => return RunResult::failed(total_start, e.to_string()),
                    }
                }
            }
        }

        // Create the parent folder of every local file sink before running, so a
        // timestamped path like `exports/${date}/out.csv` (already resolved by
        // apply_time_builtins) doesn't fail because today's folder doesn't exist
        // yet - DuckDB's COPY does not create intermediate directories.
        ensure_local_sink_dirs(doc);

        // Secret values to scrub from any error string before it is surfaced or
        // persisted. DuckDB's postgres/mysql ATTACH echoes the full connection
        // string (password included) in connect errors, which would otherwise
        // land verbatim in the UI, run-history JSON, and NDJSON run logs. The
        // export path is already redacted (compile_pipeline_sql_opts); this
        // covers the execution path. (Named distinctly from the SECRET-prelude
        // `secrets` bound later in this fn.)
        // The workspace as well as the document: a context variable marked
        // `secret: true` and substituted into an ordinary property is a secret
        // because of where it came from, and nothing about the property it
        // landed in says so.
        let secret_ws = std::env::var("DUCKLE_WORKSPACE").ok().filter(|w| !w.trim().is_empty());
        let redact_secrets =
            collect_secrets(doc, secret_ws.as_deref().map(std::path::Path::new));

        let compiled = match target {
            Some(t) => plan::compile_partial(doc, t),
            None => plan::compile(doc),
        };
        let mut compiled = match compiled {
            Ok(c) => c,
            Err(e) => return RunResult::failed(total_start, e.to_string()),
        };
        // #305: a retry reads verified durable outputs instead of re-deriving
        // them. Applied AFTER compiling rather than inside it, so the compiler
        // stays a pure function of the document and nothing else has to learn
        // about retries.
        plan::apply_output_bindings(&mut compiled.stages, &self.output_bindings);
        plan::drop_stages(&mut compiled.stages, &self.skip_nodes);
        plan::leave_sinks(&mut compiled.stages, &self.leave_sinks);
        if let Err(e) = crate::subflow::refuse_unfed_inputs(doc, &compiled.stages) {
            return RunResult::failed(total_start, e.to_string());
        }
        // Multi-server mode: the fragments the Quack servers can run, decided
        // after compiling, as #305's bindings are, so the compiler stays a pure
        // function of the document. Never for a probe: a sample read stays
        // here, as GPU acceleration does.
        let mut multi_notes: Vec<String> = Vec::new();
        let multi_config = match (self.probing, &self.execution) {
            (true, _) => None,
            (false, Some(set)) => set.clone(),
            (false, None) => match plan::multi::config_from_env() {
                Ok(c) => c,
                Err(e) => return RunResult::failed(total_start, e.to_string()),
            },
        };
        if let Some(config) = &multi_config {
            let mut planned = plan::multi::plan(&compiled.stages, doc, config);
            // A fragment's source gets a runtime, so the run goes stage by
            // stage; a full run compiled for one batched session is compiled
            // again without the live views that only that session keeps.
            if !planned.fragments.is_empty() && target.is_none() {
                compiled = match plan::compile_per_stage(doc) {
                    Ok(c) => c,
                    Err(e) => return RunResult::failed(total_start, e.to_string()),
                };
                plan::apply_output_bindings(&mut compiled.stages, &self.output_bindings);
                plan::drop_stages(&mut compiled.stages, &self.skip_nodes);
                plan::leave_sinks(&mut compiled.stages, &self.leave_sinks);
                planned = plan::multi::plan(&compiled.stages, doc, config);
            }
            // A server keeps what it is sent, so a fragment whose SQL holds a
            // secret value (a secret context variable in a filter, say) runs here.
            planned.fragments.retain(|(_, spec)| {
                let leaks = crate::util::holds_secret(&spec.sent_sql(), &redact_secrets);
                if leaks {
                    planned.notes.push(format!(
                        "{}: read here: its SQL holds a secret value, and no server is sent one",
                        spec.source_id
                    ));
                }
                !leaks
            });
            multi_notes.push(format!(
                "multi-server mode: {} fragment(s) for {} server(s)",
                planned.fragments.len(),
                config.servers.len()
            ));
            multi_notes.extend(planned.notes.iter().map(|n| format!("multi-server: {n}")));
            plan::multi::apply(&mut compiled.stages, planned);
        }
        let compiled = compiled;

        // #406: a position an earlier run reached but could not record goes in
        // place before any node reads state. That run's sinks had written, so
        // starting from the position before it would read those rows again, and
        // a sink that appends would hold them twice. Full runs only: a probe or
        // a "Run from here" records no state, so it has nothing to put right and
        // must not fail over something it cannot fix.
        if target.is_none() && !self.probing {
            if let Some(dir) = crate::connectors::state_folder(pipeline_name) {
                match settle_unrecorded(&dir) {
                    Ok(notes) => {
                        for message in notes {
                            user_on_event(PipelineEvent::Log {
                                node_id: String::new(),
                                level: "warn".into(),
                                message,
                            });
                        }
                    }
                    Err(e) => return RunResult::failed(total_start, e),
                }
            }
        }

        // GPU acceleration (NVIDIA Sirius): decided once for the whole run, and
        // held until it ends, so every DuckDB process the run starts agrees and a
        // second run waits its turn on the CPU. Never for an autodetect probe:
        // a sample read would pay Sirius's start-up for nothing.
        let gpu_run = if self.probing {
            None
        } else {
            match crate::gpu::for_run(&self.bin) {
                Ok(crate::gpu::RunGpu::Gpu(run, note)) => {
                    user_on_event(PipelineEvent::Log { node_id: String::new(), level: "info".into(), message: note });
                    Some(run)
                }
                Ok(crate::gpu::RunGpu::Cpu(note)) => {
                    if let Some(message) = note {
                        user_on_event(PipelineEvent::Log { node_id: String::new(), level: "info".into(), message });
                    }
                    None
                }
                Err(e) => return RunResult::failed(total_start, e),
            }
        };

        // Component-level run log (Splunk / Dynatrace), gated on
        // DUCKLE_LOG_DIR. We tee every event through it so BOTH the fast
        // batched path and the per-stage path log uniformly, for every run
        // mode (interactive, scheduled, sub-pipeline). The map gives each
        // line its component id + label.
        let node_meta: std::collections::HashMap<String, run_log::NodeMeta> = doc
            .nodes
            .iter()
            .map(|n| {
                (
                    n.id.clone(),
                    run_log::NodeMeta {
                        component: n.data.component_id.clone().unwrap_or_default(),
                        label: n.data.label.clone(),
                    },
                )
            })
            .collect();
        // #259: the DURABLE run id when the caller minted one, so a log line
        // joins to the receipt and the history record for the same run. The
        // engine used to mint its own `run-{pid}-{nanos}` here and never
        // persist it, which is the third of the three competing id schemes
        // #259 set out to remove - and the one that survived, leaving
        // "run-scoped logs addressable by run_id" true of everything except
        // the logs.
        let run_id = self
            .run_id
            .clone()
            .unwrap_or_else(|| format!("run-{}-{}", std::process::id(), now_nanos()));
        let mut runlog = run_log::RunLog::open(pipeline_name, run_id, node_meta);
        let mut on_event = |evt: PipelineEvent| {
            if runlog.enabled() {
                runlog.record(&evt);
            }
            user_on_event(evt);
        };

        on_event(PipelineEvent::Started {
            total_stages: compiled.stages.len() as u32,
        });
        for message in multi_notes {
            on_event(PipelineEvent::Log { node_id: String::new(), level: "info".into(), message });
        }

        // Temp on-disk DB for this run. The atomic counter guarantees a
        // unique path even when several runs start in the same process at
        // the same clock tick (parallel tests, or concurrent scheduled
        // runs), which would otherwise collide and fight over the file.
        let db_path = std::env::temp_dir().join(format!(
            "duckle_run_{}_{}_{}.duckdb",
            std::process::id(),
            now_nanos(),
            RUN_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = TempDbGuard(db_path.clone());

        // A `ctl.runjob` with returnsRows names a handoff parquet at plan time: the
        // child writes it and the parent reads it through a lazy VIEW, so it has to
        // outlive the stage and can only be removed once the run is over. Nothing
        // removed it. The sweep in TempDbGuard keys on the run db's name, and this
        // file is named before a run db exists, so every returnsRows call left one
        // in the temp directory for good.
        let _handoffs = TempFilesGuard(
            compiled
                .stages
                .iter()
                .filter_map(|s| match s.runtime.as_ref() {
                    Some(RuntimeSpec::RunJob { vars, .. }) => vars
                        .iter()
                        .find(|(k, _)| k == "DUCKLE_RETURN")
                        .map(|(_, v)| PathBuf::from(v)),
                    _ => None,
                })
                .collect(),
        );

        // Asking the run database what it has set costs a process, and a call or a loop
        // is where that would be paid. A pipeline that sets nothing has nothing to
        // answer with, so it is not asked - which keeps every pipeline that does not use
        // the feature exactly as fast as it was. What a caller handed THIS job travels
        // on through `inherited_subs`, which is not this question.
        // A row count reads no column, and a reader running with `ignoreErrors`
        // drops a row only when the column it cannot decode is read. So a
        // pipeline that asked to skip bad rows reported the rows it skipped as
        // though it had written them - on every stage, because the source is a
        // view they all inline, and on every sink except snk.parquet, which
        // counts the file it wrote. Asked once here, where the document is.
        let counts_need_every_column = doc.nodes.iter().any(|n| {
            n.data
                .properties
                .as_ref()
                .and_then(|p| p.get("ignoreErrors"))
                .map(|v| v.as_bool().unwrap_or(false) || v.as_str() == Some("true"))
                .unwrap_or(false)
        });

        let sets_run_vars = compiled
            .stages
            .iter()
            .any(|s| s.component_id == "ctl.setvar");
        // #436: the names those steps set, which an HTTP step's request may name.
        let run_vars = match sets_run_vars {
            true => plan::run_var_names(doc),
            false => Default::default(),
        };

        // Cloud credentials, prefixed to every stage invocation (each is
        // a fresh CLI session).
        let secrets = collect_pipeline_secrets(doc);
        let secret_prefix = if secrets.is_empty() {
            String::new()
        } else {
            format!("{} ", secrets.join(" "))
        };

        let mut nodes: std::collections::BTreeMap<String, NodeRunStatus> = Default::default();
        // qa.assert outcomes so far, for src.runevents: (node, description, passed).
        let mut assertions: Vec<(String, String, bool)> = Vec::new();
        let mut cache_keys: std::collections::BTreeMap<String, String> = Default::default();
        let mut overall_error: Option<String> = None;
        // ctl.try installs a fallback path here. On any subsequent
        // stage failure, the engine runs it as a side effect before
        // surfacing the original error. Cleared/replaced by the most
        // recent ctl.try (no stacked nesting yet - DAG block refactor
        // would add that).
        let mut installed_fallback: Option<String> = None;
        // #258: set by the first stage that stops at a ceiling it was given.
        let mut incomplete_reason: Option<String> = None;
        let mut was_cancelled = false;
        let mut preview: Vec<NodePreview> = Vec::new();
        // xf.incremental high-water marks to persist - but only if the WHOLE
        // run succeeds, so a later-stage failure never advances the mark past
        // rows that were never actually delivered. (state file path, json).
        let mut pending_writes: Vec<PendingWrite> = Vec::new();
        // Messages a queue source (SQS, Service Bus) received, deleted or
        // completed only if the whole run succeeds. A preview or a probe only
        // looks: it deletes and completes nothing.
        let mut sqs_received: Vec<crate::sqs::SqsReceived> = Vec::new();
        let mut servicebus_received: Vec<crate::servicebus::ServiceBusReceived> = Vec::new();
        let queue_peek = target.is_some() || self.probing;
        // Remote objects this run reads or writes, for the signed manifest. A
        // local file source is already pinned by path; an s3:// or https:// one
        // has no path, so without this the most important boundary in a raw-zone
        // pipeline records nothing at all.
        let mut artifacts: Vec<ArtifactRef> = Vec::new();

        // Fast path: if every stage is pure-SQL with no per-stage
        // hooks, pipe the whole pipeline as one SQL stream into a
        // single duckdb.exe invocation. Saves ~47 ms of fixed spawn
        // overhead per stage on Windows (4.4x speedup on a 5-stage
        // pipeline measured locally).
        //
        // Stage-boundary signalling is file-based, not stdout-based:
        // each stage's SQL is followed by a tiny COPY ... TO
        // 'marker_dir/<i>.csv' that records the node id + COUNT(*).
        // A poll loop in the main thread watches the marker dir
        // and emits StageFinished events in real time. We don't
        // read stdout at all so the CLI's stdin-piped-stdout-buffering
        // behaviour is irrelevant here.
        //
        // Anything driver-based (Oracle / SQL Server / Kafka / REST
        // / Mongo / ...) or with mid-pipeline Rust control flow
        // (ctl.iterate / ctl.foreach / ctl.try / per-stage retry /
        // ctl.wait) drops to the per-stage path below. Same for
        // partial runs (subgraph-up-to-target), one-stage pipelines
        // (no win), per-stage memory_limit_mb overrides (would leak
        // PRAGMA across stages in a single session), and any
        // sink_mode="error" with a pre-existing local file (the
        // Rust pre-check guards against silent overwrite).
        let stage_batchable = |s: &plan::Stage| {
                s.is_pure_sql()
                    && s.retry_attempts <= 1
                    && s.wait_ms.is_none()
                    && s.memory_limit_mb.is_none()
                    // A soft stage needs the per-stage path: the batched script
                    // runs under -bail, so the first error ends the whole
                    // script and "carry on" has nowhere to happen.
                    && !s.continue_on_failure
                    // A stage that reads an earlier node's row or file count has to run
                    // after that node has finished. The batched script is one statement
                    // list, so nothing inside it can see a figure from earlier in itself.
                    && !references_node_stat(&s.sql)
                    && !(s.sink_mode.as_deref() == Some("error")
                        && s.sink_path.as_deref().map(is_local_path).unwrap_or(false)
                        && s.sink_path
                            .as_deref()
                            .map(|p| std::path::Path::new(p).exists())
                            .unwrap_or(false))
        };
        // A run with breakpoints goes a stage at a time: the batched path is one
        // DuckDB script, with nowhere between stages to stop.
        let armed = self.armed_breakpoints(doc);
        // Nor can a run that keeps its outputs: there is nowhere in one script to
        // write each step's rows to its own file.
        let batchable = target.is_none()
            && armed.is_empty()
            && self.keep_outputs.is_none()
            && compiled.stages.len() >= 2
            && compiled.stages.iter().all(&stage_batchable);

        // A publish group is one transaction, and a transaction lives inside one
        // DuckDB session. The per-stage path spawns a process per stage, so there
        // is no session to hold one open: the members would commit one at a time
        // while the pipeline still claimed they commit together. Name what forced
        // the slower path rather than running and quietly not being atomic.
        if !batchable {
            if let Some(group) = compiled
                .stages
                .iter()
                .find_map(|s| s.publish_group.as_deref())
            {
                let why = if target.is_some() {
                    "this is a partial run, which executes a stage at a time".to_string()
                } else if self.keep_outputs.is_some() {
                    "this run keeps its outputs, which executes a stage at a time".to_string()
                } else {
                    match compiled.stages.iter().find(|s| !stage_batchable(s)) {
                        Some(s) => format!(
                            "'{}' has to run in its own process, which splits the run into one session per stage",
                            s.label
                        ),
                        None => "the run has only one stage".to_string(),
                    }
                };
                return RunResult::failed(
                    total_start,
                    format!(
                        "publish group '{}' needs every stage in one session, but {}. The group's tables would be committed one at a time, which is what the group exists to prevent.",
                        group, why
                    ),
                );
            }
        }

        if batchable {
            let r = self.execute_batched(
                &db_path,
                &secret_prefix,
                &compiled.stages,
                &redact_secrets,
                total_start,
                &mask::tags_from_doc(doc),
                counts_need_every_column,
                &EndOfRun::from_doc(doc),
                &mut on_event,
                gpu_run.as_ref(),
            );
            let mut r = r;
            r.link_previews = self.link_previews(&db_path, doc, &r.nodes);
            return r;
        }

        // #146: dbt's dominant cost is parsing the project, not running the
        // model. For a dbt stage that sits behind upstream work, start
        // `dbt parse` now so it overlaps with those stages; the stage joins the
        // handle (in its dispatch below) before running, so `dbt run` reuses a
        // warm partial-parse cache instead of paying a cold parse. The parse
        // writes only the project's target/ dir (never the run database), and
        // the join keeps it from racing the stage's own dbt process. A leading
        // dbt stage has nothing to overlap, so it is skipped. Best-effort: a
        // missing or failing dbt just means the stage parses itself, as before.
        // Opt-out escape hatch (default on): DUCKLE_DBT_PREWARM=0 disables it.
        let dbt_prewarm_enabled =
            std::env::var("DUCKLE_DBT_PREWARM").as_deref() != Ok("0");
        let mut dbt_prewarm: std::collections::HashMap<String, std::thread::JoinHandle<()>> =
            std::collections::HashMap::new();
        for (i, st) in compiled.stages.iter().enumerate() {
            if i == 0 || !dbt_prewarm_enabled {
                continue;
            }
            if let Some(RuntimeSpec::Dbt(spec)) = st.runtime.as_ref() {
                let spec = spec.clone();
                let db = db_path.clone();
                let cancel = self.cancel.clone();
                dbt_prewarm.insert(
                    st.node_id.clone(),
                    std::thread::spawn(move || {
                        crate::connectors::prewarm_dbt(&cancel, &db, &spec);
                    }),
                );
            }
        }

        // A source that is the ONLY producer feeding a plain Parquet sink can
        // write that sink's file itself, turning encode-decode-encode into a
        // single encode. Worth ~15s of a 74s wide-table run, because the middle
        // decode is a real pass over every cell.
        //
        // Deliberately narrow, because getting this wrong means a sink silently
        // does not run: the sink must be snk.parquet with a literal path, no
        // partitioning, and a write mode this path can honour (overwrite, or
        // unset). Whether the source can actually do it is only known at run
        // time - it needs the Arrow fast path, which depends on the Oracle
        // column types - so nothing is skipped until the source confirms it
        // wrote the file.
        let direct_sink_for: std::collections::HashMap<String, (String, String, Option<String>)> = {
            let mut m = std::collections::HashMap::new();
            for sink in compiled.stages.iter() {
                // Opt-in only: faster, but the source's Parquet writer
                // compresses this shape several times worse than DuckDB's, so
                // nobody gets bigger files without asking.
                if !matches!(sink.kind, StageKind::Sink)
                    || sink.component_id != "snk.parquet"
                    || !sink.sink_direct
                {
                    continue;
                }
                let (Some(path), Some(from)) = (sink.sink_path.as_deref(), sink.from.as_deref())
                else {
                    continue;
                };
                let mode_ok = matches!(sink.sink_mode.as_deref(), None | Some("overwrite"));
                // A partitioned write fans out into a directory tree; a glob or
                // template is not a single file either.
                let plain = !path.contains('*')
                    && !path.contains('{')
                    && !sink.sql.contains("PARTITION_BY");
                if !mode_ok || !plain {
                    continue;
                }
                // Exactly one stage may read the source, and it must be this
                // sink. single_consumer already encodes the count; this also
                // guards against another stage naming it in `from`.
                let others = compiled
                    .stages
                    .iter()
                    .filter(|o| o.node_id != sink.node_id && o.from.as_deref() == Some(from))
                    .count();
                if others > 0 {
                    continue;
                }
                let eligible = compiled.stages.iter().any(|src| {
                    src.node_id == from
                        && matches!(
                            src.runtime.as_ref(),
                            Some(RuntimeSpec::OracleSource(sp))
                                if sp.single_consumer && sp.parallel_degree <= 1
                        )
                });
                if eligible {
                    m.insert(
                        from.to_string(),
                        (
                            sink.node_id.clone(),
                            path.to_string(),
                            sink.sink_compression.clone(),
                        ),
                    );
                }
            }
            m
        };
        // Sinks an upstream source has already written. Only ever filled in
        // after a confirmed write.
        let mut satisfied_sinks: std::collections::HashSet<String> = Default::default();
        // Multi-server mode: the nodes a fragment's servers ran, reported
        // without running here, and the sources whose own relation was never
        // made here because the servers read them.
        let mut on_servers: std::collections::HashMap<String, multi::OnServers> = Default::default();
        let mut read_on_servers: std::collections::HashSet<String> = Default::default();

        // Built from compiled.stages, never from the doc: compile_partial has
        // already dropped the sinks downstream of a partial run's target, so a
        // target view correctly falls back to counting itself.
        let direct_sink_sources: std::collections::HashSet<&str> =
            direct_sink_for.keys().map(|k| k.as_str()).collect();
        let counted_by_sink = views_counted_by_sink(&compiled.stages, &direct_sink_sources);
        // What each view's own count or preview failed with, for naming the
        // step that really failed ([`DuckdbEngine::culprit_of`]).
        let mut view_failures: std::collections::HashMap<String, String> = Default::default();
        let end = EndOfRun::from_doc(doc);

        let mut stopped_at: Option<BreakpointHit> = None;
        for stage in &compiled.stages {
            if self.cancel.load(Ordering::Relaxed) {
                was_cancelled = true;
                on_event(PipelineEvent::Cancelled);
                break;
            }
            // Its upstream already wrote this sink's file. Report it normally -
            // the row count still comes from counting the source relation,
            // which is now a view over the file that was written.
            if matches!(stage.kind, StageKind::Sink) && satisfied_sinks.contains(&stage.node_id) {
                on_event(PipelineEvent::StageStarted {
                    node_id: stage.node_id.clone(),
                    label: stage.label.clone(),
                    kind: "sink".into(),
                });
                // No self-count here: this stage never ran its own COPY, the
                // upstream source wrote the file. Guard 2 keeps that upstream
                // counting itself, so a figure is already recorded.
                let rows = self.sink_rows(&db_path, stage.from.as_deref(), None, &nodes);
                nodes.insert(
                    stage.node_id.clone(),
                    NodeRunStatus {
                        status: "ok".into(),
                        kind: Some("sink".into()),
                        component: Some(stage.component_id.clone()),
                        note: None,
                        rows,
                        duration_ms: Some(0),
                        error: None,
                        category: None,
                        sql: None,
                    },
                );
                on_event(PipelineEvent::StageFinished {
                    node_id: stage.node_id.clone(),
                    kind: "sink".into(),
                    status: "ok".into(),
                    rows,
                    duration_ms: 0,
                    error: None,
                    sql: None,
                });
                continue;
            }
            // A node a fragment's servers ran: reported, not run. The last one
            // has a relation of its own here, counted and previewed as usual.
            if let Some(done) = on_servers.get(&stage.node_id).cloned() {
                let kind_label = match stage.kind {
                    StageKind::Sink => "sink",
                    StageKind::View => "view",
                };
                on_event(PipelineEvent::StageStarted {
                    node_id: stage.node_id.clone(),
                    label: stage.label.clone(),
                    kind: kind_label.into(),
                });
                let (rows, view_preview, _) = if done.relation {
                    self.count_and_preview(
                        &db_path,
                        &stage.node_id,
                        true,
                        counts_need_every_column,
                        self.preview_limit(&stage.node_id, target),
                    )
                } else {
                    (done.rows, None, None)
                };
                nodes.insert(
                    stage.node_id.clone(),
                    NodeRunStatus {
                        status: "ok".into(),
                        kind: Some(kind_label.into()),
                        component: Some(stage.component_id.clone()),
                        note: Some(done.note.clone()),
                        rows,
                        duration_ms: Some(0),
                        error: None,
                        category: None,
                        sql: None,
                    },
                );
                on_event(PipelineEvent::StageFinished {
                    node_id: stage.node_id.clone(),
                    kind: kind_label.into(),
                    status: "ok".into(),
                    rows,
                    duration_ms: 0,
                    error: None,
                    sql: None,
                });
                if let Some(p) = view_preview {
                    preview.push(p);
                }
                continue;
            }
            let kind_label = match stage.kind {
                StageKind::Sink => "sink",
                StageKind::View => "view",
            };
            on_event(PipelineEvent::StageStarted {
                node_id: stage.node_id.clone(),
                label: stage.label.clone(),
                kind: kind_label.into(),
            });

            // ctl.wait / ctl.throttle inject an inter-stage delay
            // before running the SQL. Done in the executor so the
            // planner stays declarative.
            if let Some(ms) = stage.wait_ms {
                // In slices, so a cancel - asked for, or a run's time limit -
                // stops a wait instead of queueing behind it. One sleep of the
                // whole duration kept a run going for as long as it had asked
                // to wait, whatever happened meanwhile. The stage's own run
                // then sees the flag and reports the cancel.
                let until = Instant::now() + std::time::Duration::from_millis(ms);
                while !self.cancel.load(Ordering::Relaxed) {
                    let left = until.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    std::thread::sleep(left.min(std::time::Duration::from_millis(100)));
                }
            }
            let started = Instant::now();
            // Advanced settings: memoryLimitMb prepends a PRAGMA so heavy
            // aggregations can be capped per stage. The PRAGMA only lives
            // for the duration of this CLI invocation.
            //
            // Three resource knobs, all with environment-variable defaults
            // so a workspace config can cap the engine globally without
            // touching every stage. Per-stage settings still override
            // the env defaults.
            //
            //   DUCKLE_MEMORY_LIMIT - e.g. "4GB", "2048MB" (DuckDB syntax)
            //   DUCKLE_THREADS      - integer; DuckDB defaults to N cores
            //   DUCKLE_TEMP_DIR     - spill directory (default: OS temp)
            //
            // Plus a fixed performance preset (always on) that flips a
            // handful of DuckDB defaults that hurt typical ETL throughput:
            //
            //   preserve_insertion_order = false
            //     Lets DuckDB use multi-threaded sink writes for COPY and
            //     CREATE TABLE AS. The default-on insertion-order guarantee
            //     forces a serial collector at the end of every parallel
            //     scan, which can halve wall time on Parquet writes.
            //
            //   enable_progress_bar = false
            //     Saves a few percent CPU + avoids tearing the CLI output
            //     when we shell out non-interactively.
            //
            // Why env-vars instead of an EngineConfig struct: the engine
            // is constructed in many places (tests, scheduler, desktop)
            // and threading a config through every call site is invasive.
            // Env vars let the Tauri app's setup hook publish workspace
            // settings once, and tests can set them ad-hoc.
            // Same builder the batched path uses, so a setting added to one
            // cannot go missing from the other.
            let memory_pragma = resource_pragmas(Some(&db_path), stage.memory_limit_mb, gpu_run.as_ref());
            // Enforce "error if exists" before writing a local file sink.
            // A legacy job routinely branches on how many rows or files an earlier
            // component saw. Those figures are already recorded per node, so expose them
            // under the names the source tool used rather than leaving the caller to
            // re-count. Read from what has finished, so a stage only ever sees figures
            // that are already final.
            let mut stage_sql = stage.sql.clone();
            if stage_sql.contains("${") {
                for (id, st) in &nodes {
                    if let Some(r) = st.rows {
                        let r = r.to_string();
                        stage_sql = stage_sql.replace(&format!("${{{id}_NB_LINE}}"), &r);
                        stage_sql = stage_sql.replace(&format!("${{{id}_NB_FILE}}"), &r);
                    }
                    if let Some(d) = st.duration_ms {
                        stage_sql =
                            stage_sql.replace(&format!("${{{id}_DURATION}}"), &d.to_string());
                    }
                }
            }
            let sql = format!("{}{}{}", secret_prefix, memory_pragma, stage_sql);
            // Retry loop: retry_attempts >= 1; with the default of 1 we
            // call run() exactly once. Retries sleep retry_backoff_ms
            // (linearly scaled by attempt index) between attempts.
            // Cancellation is caught at the start of the *next* stage,
            // so the retry loop can complete its backoff naturally.
            let mut result = Err(EngineError::Query("stage did not run".into()));
            for attempt in 0..stage.retry_attempts {
                if attempt > 0 && stage.retry_backoff_ms > 0 {
                    let delay = stage.retry_backoff_ms.saturating_mul(attempt as u64);
                    std::thread::sleep(std::time::Duration::from_millis(delay));
                }
                // ctl.runpipeline / ctl.trigger: read + execute the
                // referenced pipeline file as a side effect *before*
                // the stage's own pass-through SQL. Failure retries
                // the whole stage (sub-pipeline + SQL together).
                // Sub-pipelines run in their own temp DB via the
                // engine's normal execute_pipeline; their output
                // isn't composed into the parent (the side-effect /
                // trigger model). Full block-scope composition needs
                // the DAG-engine refactor noted in the README.
                if let Some(RuntimeSpec::RunJob { path, vars, passes_rows }) = stage.runtime.as_ref() {
                    // What the run has worked out so far goes first, and what the call
                    // names goes over it: naming a value on the call is how a parent
                    // says "run the child with this one", so it has to win.
                    let mut subs = match sets_run_vars {
                        true => self.run_vars_so_far(&db_path),
                        false => Default::default(),
                    };
                    subs.extend(vars.iter().cloned());
                    // passesRows: snapshot the upstream the way ctl.parallelize does,
                    // hand it over as ${DUCKLE_INPUT}, and remove it once the child is
                    // done. Set last so a context variable of the same name cannot
                    // point the child at some other file.
                    let input = passes_rows.then(|| {
                        unique_rest_tmp_path(&stage.node_id).with_extension("parquet")
                    });
                    let res = match &input {
                        Some(file) => {
                            let from = stage.from.clone().unwrap_or_else(|| stage.node_id.clone());
                            let file_sql = file.display().to_string().replace('\\', "/");
                            let copy = format!(
                                "COPY (SELECT * FROM {}) TO '{}' (FORMAT PARQUET)",
                                plan::quote_ident(&from),
                                file_sql.replace('\'', "''")
                            );
                            subs.insert("DUCKLE_INPUT".to_string(), file_sql);
                            self.run(Some(&db_path), &copy, false)
                                .and_then(|_| self.run_subpipeline_with_subs(path, &subs))
                        }
                        None if subs.is_empty() => self.run_subpipeline(path),
                        None => self.run_subpipeline_with_subs(path, &subs),
                    };
                    if let Some(file) = &input {
                        let _ = std::fs::remove_file(file);
                    }
                    if let Err(e) = res {
                        result = Err(EngineError::Query(format!("ctl.runjob({}): {}", path, e)));
                        continue;
                    }
                }
                // ctl.iterate: run the sub-pipeline N times, substituting
                // ${ITER_INDEX} into the pipeline JSON before each call.
                if let Some(RuntimeSpec::Iterate { path: iter_path, count }) = stage.runtime.as_ref()
                {
                    let mut iter_err: Option<String> = None;
                    let carried = match sets_run_vars {
                        true => self.run_vars_so_far(&db_path),
                        false => Default::default(),
                    };
                    for i in 0..*count {
                        let mut subs = carried.clone();
                        subs.insert("ITER_INDEX".to_string(), i.to_string());
                        if let Err(e) = self.run_subpipeline_with_subs(iter_path, &subs) {
                            iter_err = Some(format!(
                                "ctl.iterate({})[iteration {}]: {}",
                                iter_path, i, e
                            ));
                            break;
                        }
                    }
                    if let Some(e) = iter_err {
                        result = Err(EngineError::Query(e));
                        continue;
                    }
                }
                // ctl.foreach: read upstream rows, run the sub-pipeline
                // once per row with ${ITER_ITEM_<FIELD>} substitutions.
                if let Some(RuntimeSpec::Foreach {
                    path: each_path,
                    concurrency,
                    item_key,
                    queue,
                    retry,
                    settings,
                }) =
                    stage.runtime.as_ref()
                {
                    // Materialize upstream first if it isn't already
                    // (the stage's own pass-through SQL runs *after*
                    // these hooks, so the upstream view is what we
                    // read - which is the parent's last stage output).
                    let select = match &stage.from {
                        Some(f) => format!("SELECT * FROM {}", plan::quote_ident(f)),
                        None => format!("SELECT * FROM {}", plan::quote_ident(&stage.node_id)),
                    };
                    let rows = match self.run_rows(Some(&db_path), &select) {
                        Ok(r) => r,
                        Err(e) => {
                            result = Err(EngineError::Query(format!(
                                "ctl.foreach({}): can't read upstream: {}",
                                each_path, e
                            )));
                            continue;
                        }
                    };
                    // Build each row's ${ITER_*} substitution map up front, plus
                    // the name this iteration runs under. With an itemKey the
                    // name carries the item, so `state/<child>@<item>/<node>.json`
                    // gives every table its own watermark instead of 400 tables
                    // sharing one. Without it, every iteration is the same run -
                    // the behaviour before itemKey existed.
                    // The run's own values travel into the body the same way they travel
                    // into a called job. The row's own values are put in after, so a
                    // column of the same name is the one the body is being run for.
                    let carried = match sets_run_vars {
                        true => self.run_vars_so_far(&db_path),
                        false => Default::default(),
                    };
                    let per_row: Vec<(std::collections::HashMap<String, String>, Option<String>)> = rows
                        .iter()
                        .enumerate()
                        .map(|(i, row)| {
                            let mut subs = carried.clone();
                            subs.insert("ITER_INDEX".to_string(), i.to_string());
                            if let Some(obj) = row.as_object() {
                                for (k, v) in obj {
                                    let val_str = v
                                        .as_str()
                                        .map(String::from)
                                        .unwrap_or_else(|| v.to_string());
                                    subs.insert(format!("ITER_ITEM_{}", k.to_uppercase()), val_str);
                                }
                            }
                            let item = item_key.as_ref().and_then(|key| {
                                subs.get(&format!("ITER_ITEM_{}", key.trim().to_uppercase())).cloned()
                            });
                            (subs, item)
                        })
                        .collect();
                    // Each row's values for the child's settings, as the row holds
                    // them. A column the rows do not have fails here, before any
                    // child runs half-filled.
                    let mut fills: Vec<Vec<(String, JsonValue)>> = Vec::with_capacity(rows.len());
                    let mut missing: Option<String> = None;
                    for row in &rows {
                        let mut each = Vec::with_capacity(settings.len());
                        for (target, column) in settings {
                            match row.get(column) {
                                Some(v) => each.push((target.clone(), v.clone())),
                                None => {
                                    let has: Vec<&str> = row
                                        .as_object()
                                        .map(|o| o.keys().map(String::as_str).collect())
                                        .unwrap_or_default();
                                    missing.get_or_insert_with(|| format!(
                                        "ctl.foreach({}): Settings from columns: the rows have no column '{}' for {} (they have: {})",
                                        each_path, column, target, has.join(", ")
                                    ));
                                }
                            }
                        }
                        fills.push(each);
                    }
                    if let Some(e) = missing {
                        result = Err(EngineError::Query(e));
                        continue;
                    }

                    // dispatch: "queue" - write the work out and return. The
                    // rows become a file any number of workers can claim from,
                    // instead of thread waves bounded by this one machine.
                    let mut each_err: Option<String> = None;
                    if *queue {
                        // Write the work out and fall through to the stage's own
                        // pass-through SQL, so the node still reports a normal
                        // run. Skipping that leaves the stage marked as never
                        // executed, which reads as a failure.
                        if let Err(e) = self
                            .queue_foreach_batch(&stage.node_id, each_path, &per_row, retry.as_ref())
                            .map(|note| eprintln!("duckle: {note}"))
                        {
                            each_err = Some(format!("ctl.foreach({}): {}", each_path, e));
                        }
                    } else if *concurrency <= 1 {
                        // Sequential: stop at the first failing row.
                        for (i, (subs, item)) in per_row.iter().enumerate() {
                            if let Err(e) =
                                self.run_subpipeline_as(each_path, subs, item.as_deref(), &fills[i])
                            {
                                each_err =
                                    Some(format!("ctl.foreach({})[row {}]: {}", each_path, i, e));
                                break;
                            }
                        }
                    } else {
                        // Concurrent: run the per-row children in bounded waves,
                        // each on its own thread (and its own temp DB via
                        // run_subpipeline_with_subs -> execute_pipeline). Rows
                        // write to independent targets, so there is no shared
                        // write state. Report the first error by row index.
                        let wave = (*concurrency).min(per_row.len().max(1));
                        'waves: for (chunk, chunk_fills) in per_row.chunks(wave).zip(fills.chunks(wave)) {
                            let mut handles = Vec::with_capacity(chunk.len());
                            for ((subs, item), fill) in chunk.iter().zip(chunk_fills) {
                                let engine = self.clone();
                                let path = each_path.clone();
                                let subs = subs.clone();
                                let item = item.clone();
                                let fill = fill.clone();
                                let idx = subs
                                    .get("ITER_INDEX")
                                    .cloned()
                                    .unwrap_or_default();
                                handles.push(std::thread::spawn(move || {
                                    engine
                                        .run_subpipeline_as(&path, &subs, item.as_deref(), &fill)
                                        .map_err(|e| (idx, e))
                                }));
                            }
                            for h in handles {
                                match h.join() {
                                    Ok(Ok(())) => {}
                                    Ok(Err((idx, e))) => {
                                        each_err = Some(format!(
                                            "ctl.foreach({})[row {}]: {}",
                                            each_path, idx, e
                                        ));
                                        break 'waves;
                                    }
                                    Err(_) => {
                                        each_err = Some(format!(
                                            "ctl.foreach({}): a child thread panicked",
                                            each_path
                                        ));
                                        break 'waves;
                                    }
                                }
                            }
                        }
                    }
                    if let Some(e) = each_err {
                        result = Err(EngineError::Query(e));
                        continue;
                    }
                }
                // ctl.parallelize: snapshot the upstream once, then run each
                // independent branch sub-pipeline concurrently (each in its own
                // temp DB). Side-effect before the pass-through SQL.
                if let Some(RuntimeSpec::Parallelize(spec)) = stage.runtime.as_ref() {
                    let from = stage.from.clone().unwrap_or_else(|| stage.node_id.clone());
                    let snap = unique_rest_tmp_path(&stage.node_id).with_extension("parquet");
                    let snap_sql = snap.display().to_string().replace('\\', "/").replace('\'', "''");
                    let copy = format!(
                        "COPY (SELECT * FROM {}) TO '{}' (FORMAT PARQUET)",
                        plan::quote_ident(&from),
                        snap_sql
                    );
                    let outcome = self.run(Some(&db_path), &copy, false).and_then(|_| {
                        self.run_parallel_branches(&spec.branches, &snap, spec.max_concurrency)
                    });
                    let _ = std::fs::remove_file(&snap);
                    match outcome {
                        Err(e) => {
                            result = Err(EngineError::Query(format!(
                                "ctl.parallelize({}): {}",
                                stage.node_id, e
                            )));
                            continue;
                        }
                        Ok(branch_results) => {
                            // Fold each branch's node statuses into this run so the
                            // Run report + "rows written" include the branch sinks
                            // (they execute as isolated sub-pipelines). Skip the
                            // injected snapshot source, whose id == the parallelize
                            // node id, so it doesn't shadow the parent's own entry.
                            for br in &branch_results {
                                for (nid, st) in &br.nodes {
                                    if *nid == stage.node_id {
                                        continue;
                                    }
                                    on_event(PipelineEvent::StageFinished {
                                        node_id: nid.clone(),
                                        kind: st.kind.clone().unwrap_or_default(),
                                        status: st.status.clone(),
                                        rows: st.rows,
                                        duration_ms: st.duration_ms.unwrap_or(0),
                                        error: st.error.clone(),
                                        sql: st.sql.clone(),
                                    });
                                    nodes.insert(
                                        nid.clone(),
                                        NodeRunStatus {
                                            status: st.status.clone(),
                                            kind: st.kind.clone(),
                                            component: st.component.clone(),
                                            note: None,
                                            rows: st.rows,
                                            duration_ms: st.duration_ms,
                                            error: st.error.clone(),
                                            category: st.category.clone(),
                                            sql: st.sql.clone(),
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
                // ctl.log / ctl.warn: emit a diagnostic line ({rows} -> the
                // upstream count), then fall through to the pass-through SQL.
                if let Some(RuntimeSpec::Log { level, message }) = stage.runtime.as_ref() {
                    let rows = self.count_view(&db_path, stage.from.as_deref());
                    let msg = message.replace("{rows}", &rows.to_string());
                    on_event(PipelineEvent::Log {
                        node_id: stage.node_id.clone(),
                        level: level.clone(),
                        message: msg,
                    });
                }
                // ctl.die: fail the run when the condition holds against the
                // upstream row count.
                if let Some(RuntimeSpec::Die { message, condition }) = stage.runtime.as_ref() {
                    let rows = self.count_view(&db_path, stage.from.as_deref());
                    let fire = match condition.as_str() {
                        "has-rows" => rows > 0,
                        "no-rows" => rows == 0,
                        _ => true, // "always"
                    };
                    if fire {
                        // #366: the first offending row, read only when the
                        // message names something other than {rows}.
                        let first = match (rows > 0, stage.from.as_deref()) {
                            (true, Some(view)) if message.replace("{rows}", "").contains('{') => self
                                .run_rows(
                                    Some(&db_path),
                                    &format!("SELECT * FROM {} LIMIT 1", plan::quote_ident(view)),
                                )
                                .ok()
                                .and_then(|r| r.into_iter().next()),
                            _ => None,
                        };
                        let msg = die_message(message, rows, first.as_ref());
                        on_event(PipelineEvent::Log {
                            node_id: stage.node_id.clone(),
                            level: "error".into(),
                            message: msg.clone(),
                        });
                        result = Err(EngineError::Query(format!("ctl.die: {}", msg)));
                        continue;
                    }
                }
                // qa.assert: check the rows, report it, and stop if told to. An expression
                // that cannot be evaluated stops the run whatever onFail says, because a
                // check that never ran is not a check that passed.
                if let Some(RuntimeSpec::Assert { description, expression, stop }) = stage.runtime.as_ref() {
                    match self.check_assertion(&db_path, stage.from.as_deref(), expression) {
                        Err(e) => {
                            result = Err(EngineError::Query(format!(
                                "qa.assert: {description}: could not be evaluated: {e}"
                            )));
                            continue;
                        }
                        Ok(detail) => {
                            let passed = detail.is_none();
                            let detail = detail.unwrap_or_default();
                            assertions.push((stage.node_id.clone(), description.clone(), passed));
                            on_event(PipelineEvent::Assertion {
                                node_id: stage.node_id.clone(),
                                description: description.clone(),
                                passed,
                                detail: detail.clone(),
                            });
                            if !passed && *stop {
                                result = Err(EngineError::Query(format!(
                                    "qa.assert: {description}: {detail}"
                                )));
                                continue;
                            }
                        }
                    }
                }
                // #252: an unchanged rerun of a deterministic stage does not
                // have to do the work again. The key is computed BEFORE the
                // stage runs, from the relation it is about to read, so a
                // changed input produces a different key and a genuine re-run.
                let cache_key = self.output_cache_key(&db_path, stage, pipeline_name);
                if let Some(k) = cache_key.as_ref() {
                    cache_keys.insert(stage.node_id.clone(), k.key.clone());
                }
                let restored = match cache_key.as_ref() {
                    Some(k) if outcache::hit(k) => {
                        match outcache::restore(&self.bin, &db_path, &stage.node_id, k) {
                            // Said out loud on the node, because a run that did
                            // no work must not look like a run that did.
                            Ok(()) => Some(format!("reused cached output {}", k.short())),
                            // A cache that cannot be read is a slow run, not a
                            // failed one - fall through and do the work.
                            Err(_) => None,
                        }
                    }
                    _ => None,
                };
                let did_restore = restored.is_some();
                result = match restored {
                    Some(note) => Ok(note),
                    None => match stage.runtime.as_ref() {
                    // HTTP sink (snk.webhook / snk.rest): materialize the
                    // upstream as JSON via DuckDB, then dispatch one request
                    // per row or one batched request via ureq.
                    //
                    // #436: a run variable goes into the URL and the headers. A text
                    // body's template is each row's `${column}`, filled row by row.
                    Some(RuntimeSpec::Webhook(spec)) if !run_vars.is_empty() => {
                        let mut filled = spec.clone();
                        let mut others = spec.clone();
                        others.url.clear();
                        others.headers.clear();
                        others.text_template = None;
                        match self.put_run_vars_in_request(
                            &db_path,
                            &run_vars,
                            &mut [&mut filled.url],
                            &mut filled.headers,
                            &format!("{others:?}"),
                        ) {
                            Ok(used) => scrubbed(
                                self.run_webhook(&db_path, &secret_prefix, &filled),
                                &[(filled.url.as_str(), spec.url.as_str())],
                                &used,
                            ),
                            Err(why) => Err(EngineError::Config(format!("{}: {why}", stage.component_id))),
                        }
                    }
                    Some(RuntimeSpec::Webhook(spec)) => {
                        self.run_webhook(&db_path, &secret_prefix, spec)
                    }
                    // snk.execsource (#115): run CREATE TABLE AS on the source
                    // server itself via postgres_execute / mysql_execute.
                    Some(RuntimeSpec::RemoteExec(spec)) => {
                        self.run_remote_exec(&db_path, &secret_prefix, spec)
                    }
                    // Snowflake / Databricks SQL API sinks: multi-row INSERTs
                    // batched and POSTed with Bearer / token auth.
                    Some(RuntimeSpec::SnowflakeSink(spec)) => {
                        self.run_snowflake_sink(&db_path, &secret_prefix, spec)
                    }
                    // Local Delta Lake append, creating the table on first use.
                    Some(RuntimeSpec::DeltaSink(spec)) => self.run_delta_sink(&db_path, spec),
                    Some(RuntimeSpec::DatabricksSink(spec)) => {
                        self.run_databricks_sink(&db_path, &secret_prefix, spec)
                    }
                    Some(RuntimeSpec::SalesforceSink(spec)) => {
                        self.run_salesforce_sink(&db_path, &secret_prefix, spec)
                    }
                    Some(RuntimeSpec::Dhis2Sink(spec)) => {
                        self.run_dhis2_sink(&db_path, &secret_prefix, spec)
                    }
                    Some(RuntimeSpec::SalesforceBulkSink(spec)) => {
                        self.run_salesforce_bulk_sink(&db_path, &secret_prefix, spec)
                    }
                    Some(RuntimeSpec::SalesforceBulkSource(spec)) => {
                        self.run_salesforce_bulk_source(&db_path, spec)
                    }
                    // Snowflake / Databricks sources: POST SELECT, parse the
                    // response, materialize as node_id via read_json_auto.
                    Some(RuntimeSpec::SnowflakeSource(spec)) => {
                        self.run_snowflake_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::DatabricksSource(spec)) => {
                        self.run_databricks_source(&db_path, spec)
                    }
                    // Generic HTTP source: fetch URL, walk response_path,
                    // follow cursor pagination, materialize as table.
                    //
                    // #436: a run variable goes into the URLs and the headers.
                    Some(RuntimeSpec::RestSource(spec)) if !run_vars.is_empty() => {
                        let mut filled = spec.clone();
                        let mut others = spec.clone();
                        others.url.clear();
                        others.url_template = None;
                        others.headers.clear();
                        // The raw capture's copy of the headers is never sent: it
                        // writes to S3 or to a file.
                        others.raw_auth.headers.clear();
                        let put = {
                            let mut urls = vec![&mut filled.url];
                            urls.extend(filled.url_template.as_mut());
                            self.put_run_vars_in_request(
                                &db_path,
                                &run_vars,
                                &mut urls,
                                &mut filled.headers,
                                &format!("{others:?}"),
                            )
                        };
                        match put {
                            // Its note never names the request.
                            Ok(used) => scrubbed(
                                self.run_rest_source(&db_path, &filled, pipeline_name, &mut pending_writes),
                                &[],
                                &used,
                            ),
                            Err(why) => Err(EngineError::Config(format!("{}: {why}", stage.component_id))),
                        }
                    }
                    Some(RuntimeSpec::RestSource(spec)) => {
                        self.run_rest_source(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::ElasticSource(spec)) => {
                        self.run_elastic_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::ManticoreSource(spec)) => {
                        self.run_manticore_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::DruidSource(spec)) => self.run_druid_source(&db_path, spec),
                    Some(RuntimeSpec::DruidSink(spec)) => {
                        self.run_druid_sink(&db_path, &secret_prefix, spec)
                    }
                    Some(RuntimeSpec::ManticoreSink(spec)) => {
                        self.run_manticore_sink(&db_path, &secret_prefix, spec)
                    }
                    Some(RuntimeSpec::MongoSink(spec)) => self.run_mongo_sink(&db_path, spec),
                    Some(RuntimeSpec::HuggingFaceSink(spec)) => {
                        self.run_huggingface_sink(&db_path, spec)
                    }
                    Some(RuntimeSpec::MongoSource(spec)) => self.run_mongo_source(&db_path, spec),
                    Some(RuntimeSpec::LanceSink(spec)) => self.run_lance_sink(&db_path, spec),
                    Some(RuntimeSpec::LanceSource(spec)) => self.run_lance_source(&db_path, spec),
                    Some(RuntimeSpec::PixeltableSink(spec)) => {
                        self.run_pixeltable_sink(&db_path, spec)
                    }
                    Some(RuntimeSpec::PixeltableSource(spec)) => {
                        self.run_pixeltable_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::VortexSink(spec)) => self.run_vortex_sink(&db_path, spec),
                    Some(RuntimeSpec::VortexSource(spec)) => self.run_vortex_source(&db_path, spec),
                    Some(RuntimeSpec::Tumble(spec)) => {
                        self.run_tumble(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::ChangedSource(spec)) => {
                        self.run_changed_source(
                            &db_path,
                            spec,
                            pipeline_name,
                            &mut pending_writes,
                            &mut artifacts,
                        )
                    }
                    Some(RuntimeSpec::ArtifactCopy(spec)) => {
                        self.run_artifact_copy(&db_path, &secret_prefix, spec, &mut artifacts)
                    }
                    Some(RuntimeSpec::ArchiveExtract(spec)) => {
                        self.run_archive_extract(&db_path, &secret_prefix, spec, &mut artifacts)
                    }
                    Some(RuntimeSpec::Baseline(spec)) => self.run_baseline(
                        &db_path,
                        &secret_prefix,
                        spec,
                        pipeline_name,
                        &mut pending_writes,
                    ),
                    Some(RuntimeSpec::DuckLakeMaintain(spec)) => {
                        self.run_ducklake_maintain(&db_path, spec)
                    }
                    Some(RuntimeSpec::SpoolSource(spec)) => {
                        self.run_spool_source(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::Neo4jSource(spec)) => self.run_neo4j_source(&db_path, spec),
                    Some(RuntimeSpec::Neo4jSink(spec)) => self.run_neo4j_sink(&db_path, spec),
                    Some(RuntimeSpec::TursoSource(spec)) => self.run_turso_source(&db_path, spec),
                    Some(RuntimeSpec::TursoSink(spec)) => self.run_turso_sink(&db_path, spec),
                    Some(RuntimeSpec::Db2Source(spec)) => self.run_db2_source(&db_path, spec),
                    Some(RuntimeSpec::Db2Sink(spec)) => self.run_db2_sink(&db_path, spec),
                    Some(RuntimeSpec::AccessSource(spec)) => self.run_access_source(&db_path, spec),
                    Some(RuntimeSpec::AccessSink(spec)) => self.run_access_sink(&db_path, spec),
                    Some(RuntimeSpec::SharePointSource(spec)) => self.run_sharepoint_source(&db_path, spec),
                    Some(RuntimeSpec::SharePointSink(spec)) => self.run_sharepoint_sink(&db_path, spec),
                    Some(RuntimeSpec::ExcelOnlineSource(spec)) => self.run_excel_online_source(&db_path, spec),
                    Some(RuntimeSpec::ChromaSource(spec)) => self.run_chroma_source(&db_path, spec),
                    Some(RuntimeSpec::ChromaSink(spec)) => self.run_chroma_sink(&db_path, spec),
                    Some(RuntimeSpec::PulsarSource(spec)) => {
                        self.run_pulsar_source(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::PulsarSink(spec)) => self.run_pulsar_sink(&db_path, spec),
                    Some(RuntimeSpec::PineconeSource(spec)) => self.run_pinecone_source(&db_path, spec),
                    Some(RuntimeSpec::GrpcSource(spec)) => self.run_grpc_source(&db_path, spec),
                    Some(RuntimeSpec::ClickhouseSink(spec)) => {
                        self.run_clickhouse_sink(&db_path, spec)
                    }
                    Some(RuntimeSpec::ClickhouseSource(spec)) => {
                        self.run_clickhouse_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::SqlserverSink(spec)) => {
                        self.run_sqlserver_sink(&db_path, spec)
                    }
                    Some(RuntimeSpec::SqlserverSource(spec)) => {
                        self.run_sqlserver_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::CassandraSink(spec)) => {
                        self.run_cassandra_sink(&db_path, spec)
                    }
                    Some(RuntimeSpec::CassandraSource(spec)) => {
                        self.run_cassandra_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::OracleSink(spec)) => self.run_oracle_sink(&db_path, spec),
                    Some(RuntimeSpec::OracleSource(spec)) => {
                        let target = direct_sink_for.get(&stage.node_id);
                        let flag = std::sync::atomic::AtomicBool::new(false);
                        let dst = target.map(|(_, path, comp)| connectors::DirectSinkTarget {
                            path: path.as_str(),
                            compression: comp.as_deref(),
                            written: &flag,
                        });
                        let r = self.run_oracle_source(&db_path, spec, dst.as_ref());
                        if r.is_ok() && flag.load(Ordering::Relaxed) {
                            if let Some((sink_id, _, _)) = target {
                                satisfied_sinks.insert(sink_id.clone());
                            }
                        }
                        r
                    }
                    Some(RuntimeSpec::AdbcSource(spec)) => self.run_adbc_source(&db_path, spec),
                    Some(RuntimeSpec::AdbcSink(spec)) => self.run_adbc_sink(&db_path, spec),
                    Some(RuntimeSpec::TeradataSource(spec)) => {
                        self.run_teradata_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::TeradataSink(spec)) => {
                        self.run_teradata_sink(&db_path, spec)
                    }
                    Some(RuntimeSpec::AttachParquetSource(spec)) => {
                        self.run_attach_parquet_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::MaterializeDuckDb(spec)) => {
                        self.run_materialize_duckdb(&db_path, spec)
                    }
                    Some(RuntimeSpec::RedisSink(spec)) => self.run_redis_sink(&db_path, spec),
                    Some(RuntimeSpec::RedisSource(spec)) => self.run_redis_source(&db_path, spec),
                    Some(RuntimeSpec::QdrantSource(spec)) => self.run_qdrant_source(&db_path, spec),
                    Some(RuntimeSpec::WeaviateSource(spec)) => {
                        self.run_weaviate_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::MilvusSource(spec)) => self.run_milvus_source(&db_path, spec),
                    Some(RuntimeSpec::FormatSource(spec)) => self.run_format_source(&db_path, spec),
                    Some(RuntimeSpec::FormatSink(spec)) => self.run_format_sink(&db_path, spec),
                    Some(RuntimeSpec::KafkaSink(spec)) => self.run_kafka_sink(&db_path, spec),
                    Some(RuntimeSpec::KinesisSink(spec)) => self.run_kinesis_sink(&db_path, spec),
                    Some(RuntimeSpec::GSheetsSource(spec)) => self.run_gsheets_source(&db_path, spec),
                    Some(RuntimeSpec::GSheetsSink(spec)) => self.run_gsheets_sink(&db_path, spec),
                    Some(RuntimeSpec::KafkaSource(spec)) => {
                        self.run_kafka_source(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::AvroSource(spec)) => self.run_avro_source(&db_path, spec),
                    Some(RuntimeSpec::QvdSource(spec)) => self.run_qvd_source(&db_path, spec),
                    Some(RuntimeSpec::NatsSink(spec)) => self.run_nats_sink(&db_path, spec),
                    Some(RuntimeSpec::NatsSource(spec)) => self.run_nats_source(&db_path, spec),
                    Some(RuntimeSpec::PubsubSink(spec)) => self.run_pubsub_sink(&db_path, spec),
                    Some(RuntimeSpec::PubsubSource(spec)) => self.run_pubsub_source(&db_path, spec),
                    Some(RuntimeSpec::PdfSource(spec)) => {
                        self.run_pdf_source(&db_path, &secret_prefix, spec)
                    }
            Some(RuntimeSpec::HtmlSource(spec)) => {
                self.run_html_source(&db_path, &secret_prefix, spec)
            }
            Some(RuntimeSpec::XmlSource(spec)) => {
                self.run_xml_source(&db_path, &secret_prefix, spec, &mut artifacts)
            }
                    Some(RuntimeSpec::XmlSink(spec)) => self.run_xml_sink(&db_path, spec),
                    Some(RuntimeSpec::AvroSink(spec)) => self.run_avro_sink(&db_path, spec),
                    Some(RuntimeSpec::QvdSink(spec)) => self.run_qvd_sink(&db_path, spec),
                    Some(RuntimeSpec::OrcSource(spec)) => self.run_orc_source(&db_path, spec),
                    Some(RuntimeSpec::ScaleOutSource(spec)) => self.run_scaleout_source(&db_path, spec),
                    Some(RuntimeSpec::Distributed(spec)) => {
                        self.run_distributed(&db_path, spec, &sql).map(|done| {
                            if !done.covered.is_empty() {
                                read_on_servers.insert(stage.node_id.clone());
                            }
                            on_servers.extend(done.covered);
                            done.note
                        })
                    }
                    Some(RuntimeSpec::OrcSink(spec)) => self.run_orc_sink(&db_path, spec),
                    Some(RuntimeSpec::SqsSource(spec)) => {
                        self.run_sqs_source(&db_path, spec, queue_peek, &mut sqs_received)
                    }
                    Some(RuntimeSpec::SqsSink(spec)) => self.run_sqs_sink(&db_path, spec),
                    Some(RuntimeSpec::ServiceBusSource(spec)) => {
                        self.run_servicebus_source(&db_path, spec, queue_peek, &mut servicebus_received)
                    }
                    Some(RuntimeSpec::ServiceBusSink(spec)) => self.run_servicebus_sink(&db_path, spec),
                    Some(RuntimeSpec::MqttSource(spec)) => self.run_mqtt_source(&db_path, spec, queue_peek),
                    Some(RuntimeSpec::MqttSink(spec)) => self.run_mqtt_sink(&db_path, spec),
                    Some(RuntimeSpec::LdapSource(spec)) => self.run_ldap_source(&db_path, spec),
                    Some(RuntimeSpec::TrinoSource(spec)) => self.run_trino_source(&db_path, spec),
                    Some(RuntimeSpec::SqlServerCdc(spec)) => {
                        self.run_sqlserver_cdc(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::MongoCdc(spec)) => {
                        self.run_mongo_cdc(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::MysqlCdc(spec)) => {
                        self.run_mysql_cdc(&db_path, spec, pipeline_name, &mut pending_writes)
                    }
                    Some(RuntimeSpec::ArrowSource(spec)) => self.run_arrow_source(&db_path, spec),
                    Some(RuntimeSpec::ArrowSink(spec)) => self.run_arrow_sink(&db_path, spec),
                    Some(RuntimeSpec::EdiSource(spec)) => self.run_edi_source(&db_path, spec),
                    Some(RuntimeSpec::InfluxSource(spec)) => self.run_influxdb_source(&db_path, spec),
                    Some(RuntimeSpec::InfluxSink(spec)) => self.run_influxdb_sink(&db_path, spec),
                    Some(RuntimeSpec::GizmoSqlSource(spec)) => {
                        self.run_gizmosql_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::GizmoSqlSink(spec)) => self.run_gizmosql_sink(&db_path, spec),
                    Some(RuntimeSpec::RabbitSink(spec)) => self.run_rabbit_sink(&db_path, spec),
                    Some(RuntimeSpec::RabbitSource(spec)) => self.run_rabbit_source(&db_path, spec),
                    Some(RuntimeSpec::GitSource(spec)) => self.run_git_source(&db_path, spec),
                    Some(RuntimeSpec::Shell(spec)) => self.run_shell(&db_path, spec),
                    Some(RuntimeSpec::Dbt(spec)) => {
                        // Wait for the #146 pre-warm parse (started before the
                        // loop) so the run reuses its warm cache and the two dbt
                        // processes never write target/ at the same time.
                        if let Some(h) = dbt_prewarm.remove(&stage.node_id) {
                            let _ = h.join();
                        }
                        self.run_dbt(&db_path, spec)
                    }
                    Some(RuntimeSpec::FtpSource(spec)) => self.run_ftp_source(&db_path, spec),
                    Some(RuntimeSpec::SftpSource(spec)) => self.run_sftp_source(&db_path, spec),
                    Some(RuntimeSpec::FtpSink(spec)) => self.run_ftp_sink(&db_path, spec),
                    Some(RuntimeSpec::SftpSink(spec)) => self.run_sftp_sink(&db_path, spec),
                    Some(RuntimeSpec::ClipboardSource(spec)) => {
                        self.run_clipboard_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::AiEmbed(spec)) => {
                        self.run_ai_embed(&db_path, spec, pipeline_name)
                    }
                    Some(RuntimeSpec::Wasm(spec)) => self.run_wasm(&db_path, spec),
                    Some(RuntimeSpec::Javascript(spec)) => self.run_javascript(&db_path, spec),
                    Some(RuntimeSpec::Jq(spec)) => self.run_jq(&db_path, spec),
                    Some(RuntimeSpec::Python(spec)) => self.run_python(&db_path, spec),
                    Some(RuntimeSpec::Plugin(spec)) => {
                        // The workspace is where components are installed and
                        // where policy lives; both are needed before this can
                        // run anything.
                        let ws = std::env::var("DUCKLE_WORKSPACE")
                            .map(std::path::PathBuf::from)
                            .unwrap_or_else(|_| std::path::PathBuf::from("."));
                        self.run_plugin(&db_path, spec, &ws, self.run_id.as_deref().unwrap_or(""))
                    }
                    Some(RuntimeSpec::AiChunk(spec)) => self.run_ai_chunk(&db_path, spec),
                    Some(RuntimeSpec::AiPii(spec)) => self.run_ai_pii(&db_path, spec),
                    Some(RuntimeSpec::AiLlm(spec)) => {
                        self.run_ai_llm(&db_path, spec, pipeline_name)
                    }
                    Some(RuntimeSpec::AiClassify(spec)) => {
                        self.run_ai_classify(&db_path, spec, pipeline_name)
                    }
                    Some(RuntimeSpec::AiDedupe(spec)) => self.run_ai_dedupe(&db_path, spec),
                    Some(RuntimeSpec::EmailSource(spec)) => self.run_email_source(&db_path, spec),
                    Some(RuntimeSpec::WebhookSource(spec)) => {
                        self.run_webhook_source(&db_path, spec)
                    }
                    // The stages that have already failed in this run, as rows.
                    // Read straight off this run's results rather than a log
                    // file, so it needs nothing to be readable mid-run and
                    // reports exactly what happened before this node.
                    Some(RuntimeSpec::FileOp(spec)) => run_file_op(spec),
                    Some(RuntimeSpec::RunEvents) => {
                        let rows: Vec<JsonValue> = nodes
                            .iter()
                            .filter(|(_, n)| n.status == "error")
                            .map(|(id, n)| {
                                serde_json::json!({
                                    "node_id": id,
                                    "kind": n.kind.clone().unwrap_or_default(),
                                    "status": n.status.clone(),
                                    "message": n.error.clone().unwrap_or_default(),
                                    "category": n.category.clone().unwrap_or_default(),
                                    "duration_ms": n.duration_ms.unwrap_or(0),
                                })
                            })
                            .chain(assertions.iter().map(|(id, description, passed)| {
                                serde_json::json!({
                                    "node_id": id,
                                    "kind": "assert",
                                    "status": if *passed { "ok" } else { "failed" },
                                    "message": description,
                                    "category": "assertion",
                                    "duration_ms": 0,
                                })
                            }))
                            .collect();
                        // A run with nothing wrong still has to produce the
                        // columns, or the good path fails to bind downstream.
                        materialize_jsonobjects_as_table_typed(
                            &self.bin,
                            &db_path,
                            &stage.node_id,
                            &rows,
                            Some(&run_events_columns()),
                        )
                        .map(|_| String::new())
                    }
                    Some(RuntimeSpec::WebSocketSource(spec)) => {
                        self.run_websocket_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::WebSocketSink(spec)) => {
                        self.run_websocket_sink(&db_path, spec)
                    }
                    Some(RuntimeSpec::WsServerSink(spec)) => self.run_wsserver_sink(&db_path, spec),
                    Some(RuntimeSpec::EmailSink(spec)) => self.run_email_sink(&db_path, spec),
                    Some(RuntimeSpec::DynamodbSource(spec)) => {
                        self.run_dynamodb_source(&db_path, spec)
                    }
                    Some(RuntimeSpec::KinesisSource(spec)) => {
                        self.run_kinesis_source(&db_path, spec)
                    }
                    // Relational-DB upsert: DESCRIBE the upstream first to get
                    // the column list, then assemble INSERT ... ON CONFLICT
                    // (Postgres) or ON DUPLICATE KEY UPDATE (MySQL).
                    Some(RuntimeSpec::Upsert(spec)) => {
                        self.run_upsert(&db_path, &secret_prefix, spec)
                    }
                    // FTS in DuckDB v1.5+ can't see tables created in the same
                    // -c invocation, so we stage in one CLI call then index +
                    // query in a second.
                    Some(RuntimeSpec::TextSearch(spec)) => {
                        self.run_text_search(&db_path, &secret_prefix, &stage.node_id, spec)
                    }
                    // Watermark incremental load: materialize only rows past
                    // the saved mark; queue the new mark for persist-on-success.
                    // #253: queue the model card rather than writing it, so a
                    // training run that fails later never registers a model.
                    Some(RuntimeSpec::ModelCard(spec)) => {
                        self.run_model_card(&db_path, spec, &mut pending_writes)
                    }
                    Some(RuntimeSpec::Incremental(spec)) => self.run_incremental(
                        &db_path,
                        spec,
                        pipeline_name,
                        &mut pending_writes,
                    ),
                    // DuckLake change-data-feed source: materialize table_changes
                    // since the saved snapshot; persist the new snapshot on success.
                    Some(RuntimeSpec::DuckLakeCdc(spec)) => self.run_ducklake_cdc(
                        &db_path,
                        spec,
                        pipeline_name,
                        &mut pending_writes,
                    ),
                    // PostgreSQL log-based change feed: peek the slot, persist the
                    // position on success, advance the slot on the next run.
                    Some(RuntimeSpec::PgCdc(spec)) => self.run_pg_cdc(
                        &db_path,
                        spec,
                        pipeline_name,
                        &mut pending_writes,
                    ),
                    // Control-flow variants (RunJob / InstallFallback /
                    // Iterate / Foreach / Log / Warn / non-firing Die) already
                    // ran their side effect above, so they fall through here to
                    // the stage's pass-through SQL - as does a plain SQL stage
                    // (None).
                    _ => {
                        if stage.sink_mode.as_deref() == Some("error")
                            && stage
                                .sink_path
                                .as_deref()
                                .map(is_local_path)
                                .unwrap_or(false)
                            && std::path::Path::new(stage.sink_path.as_deref().unwrap()).exists()
                        {
                            Err(EngineError::Query(format!(
                                "Output file already exists: {} (write mode is 'Error if exists')",
                                stage.sink_path.as_deref().unwrap()
                            )))
                        } else {
                            self.run(Some(&db_path), &sql, false)
                        }
                    }
                    },
                };
                // Keep what the stage produced, so the next unchanged run skips
                // it. Only on success, and only when the work actually ran.
                if let Some(k) = cache_key.as_ref() {
                    if !did_restore && result.is_ok() {
                        outcache::store(&self.bin, &db_path, &stage.node_id, k);
                        // #305: and record WHAT was stored, not just the key it
                        // was filed under. A key is a hash of the inputs - it
                        // says this work would produce the same answer, not
                        // that the answer is still on disk, and a cache pruned
                        // between the two runs is the ordinary way those
                        // differ. Only after a hit, so nothing is recorded for
                        // a store that silently failed.
                        if outcache::hit(k) {
                            let file = k.file();
                            self.record_output(
                                &stage.node_id,
                                &file,
                                Some(k.key.clone()),
                                self.parquet_columns(&file),
                            );
                        }
                    }
                }
                // Stop retrying on success OR cancellation - a cancel must
                // exit immediately, not burn through the remaining attempts
                // (the contract is "retry on engine errors, not cancellation").
                if result.is_ok() || matches!(result, Err(EngineError::Cancelled)) {
                    break;
                }
            }
            // A staged sink publishes now that its COPY has finished. Inside the
            // retry loop would publish a partial answer between attempts; after
            // the run's own success is decided is where it belongs.
            let result = match result {
                Ok(msg) => match publish_staged(stage) {
                    Ok(()) => Ok(msg),
                    Err(e) => Err(EngineError::Query(e)),
                },
                err => err,
            };
            let elapsed_ms = started.elapsed().as_millis() as u64;

            // A runtime stage can report that it checked its source and found
            // nothing to do. The marker is stripped here so the message shown
            // is the plain one, and only the node's status carries the fact.
            let stage_unchanged = matches!(&result, Ok(m) if m.starts_with(UNCHANGED_MARKER));
            // The sentence the connector returned, with the internal marker
            // taken off. Pure-SQL stages return an empty string and get None.
            // #258: a stage that stopped at a ceiling. Recorded before the
            // note is rendered so the marker never reaches a person.
            let stage_incomplete = match &result {
                Ok(m) => split_incomplete(m),
                Err(_) => None,
            };
            if let Some((reason, _)) = &stage_incomplete {
                incomplete_reason.get_or_insert_with(|| reason.clone());
            }
            let stage_note = match &result {
                Ok(m) => {
                    let text = match &stage_incomplete {
                        Some((_, text)) => text.clone(),
                        None => split_unchanged(m).1,
                    };
                    Some(text).filter(|t| !t.trim().is_empty())
                }
                Err(_) => None,
            };
            match result {
                Ok(_) => {
                    // snk.excel post-write: DuckDB's xlsx writer drops
                    // xml:space="preserve" on cell text, so Excel strips
                    // leading/trailing whitespace on load. Reopen the file and
                    // add the attribute. Best-effort - a failure here leaves the
                    // (still valid) file untouched rather than failing the run
                    // (#141).
                    if stage.component_id == "snk.excel" {
                        if let Some(p) = stage.sink_path.as_deref() {
                            if is_local_path(p) && std::path::Path::new(p).exists() {
                                if let Err(e) = crate::util::finalize_xlsx_whitespace(
                                    std::path::Path::new(p),
                                ) {
                                    eprintln!(
                                        "duckle: snk.excel whitespace finalize failed for {}: {}",
                                        p, e
                                    );
                                }
                            }
                        }
                    }
                    // #102: expose this node's output under its user alias so a
                    // downstream raw / pure SQL stage (run later in this loop
                    // against the same db file) can reference it by a friendly
                    // name. The node-id relation was just created by the stage,
                    // so this view binds against it. Best-effort: an alias that
                    // can't be created (e.g. an effect-only node) shouldn't fail
                    // the run - the downstream reference would surface the error.
                    if matches!(stage.kind, StageKind::View) && !stage.no_output_relation {
                        if let Some(alias) = stage.alias.as_deref() {
                            let av = format!(
                                "CREATE OR REPLACE VIEW {} AS SELECT * FROM {};",
                                plan::quote_ident(alias),
                                plan::quote_ident(&stage.node_id),
                            );
                            let _ = self.run(Some(&db_path), &av, false);
                        }
                    }
                    // A run that keeps its outputs for replay keeps this step's
                    // now, before anything after it reads it. A step bound from
                    // an earlier run's file is that run's output, not this one's.
                    if let Some(dir) = self.keep_outputs.as_deref() {
                        if matches!(stage.kind, StageKind::View)
                            && !stage.no_output_relation
                            && !read_on_servers.contains(&stage.node_id)
                            && !self.output_bindings.contains_key(&stage.node_id)
                        {
                            self.keep_output(&db_path, &stage.node_id, dir);
                        }
                    }
                    // A View stage needs count + schema + preview rows; fetch
                    // all three in ONE duckdb spawn (count_and_preview)
                    // instead of three separate ones - saves ~2 process
                    // spawns/stage of fixed overhead on the per-stage path
                    // (audit B8). Sink stages only need a count of their
                    // upstream and have no preview. A Pure SQL node creates no
                    // `<node>` relation, so there is nothing to count/preview.
                    let (rows_opt, view_preview) = match stage.kind {
                        StageKind::Sink => (
                            self.sink_rows(
                                &db_path,
                                stage.from.as_deref(),
                                sink_self_count(stage, true),
                                &nodes,
                            ),
                            None,
                        ),
                        StageKind::View if stage.no_output_relation => (None, None),
                        StageKind::View if read_on_servers.contains(&stage.node_id) => (None, None),
                        // A view whose rows a self-counting sink is about to
                        // write skips its own COUNT(*) and keeps its preview;
                        // the figure arrives when that sink reports.
                        // A run with breakpoints can stop before the sink that
                        // would have counted this view, so it counts itself.
                        StageKind::View => {
                            let (rows, preview, failed) = self.count_and_preview(
                                &db_path,
                                &stage.node_id,
                                !counted_by_sink.contains(stage.node_id.as_str()) || !armed.is_empty(),
                                counts_need_every_column,
                                self.preview_limit(&stage.node_id, target),
                            );
                            if let Some(e) = failed {
                                view_failures.insert(stage.node_id.clone(), e);
                            }
                            (rows, preview)
                        }
                    };
                    nodes.insert(
                        stage.node_id.clone(),
                        NodeRunStatus {
                            status: if stage_unchanged { "unchanged" } else { "ok" }.into(),
                            kind: Some(kind_label.into()),
                            component: Some(stage.component_id.clone()),
                            note: stage_note.clone(),
                            rows: rows_opt,
                            duration_ms: Some(elapsed_ms),
                            error: None,
                            category: None,
                            sql: None,
                        },
                    );
                    on_event(PipelineEvent::StageFinished {
                        node_id: stage.node_id.clone(),
                        kind: kind_label.into(),
                        status: "ok".into(),
                        rows: rows_opt,
                        duration_ms: elapsed_ms,
                        error: None,
                        sql: None,
                    });
                    if let Some(p) = view_preview {
                        preview.push(p);
                    }
                    // The view whose rows this sink wrote skipped its own
                    // COUNT(*), so it reported "ok" with no figure. The sink has
                    // just counted the file, which holds the same rows. Only on
                    // the success arm: a ctl.try fallback can write the same path
                    // after a failure, and that file is not this view's output.
                    let backfill = match (&stage.kind, stage.from.as_deref(), rows_opt) {
                        (StageKind::Sink, Some(from), Some(r)) => match nodes.get_mut(from) {
                            Some(up) if up.rows.is_none() => {
                                up.rows = Some(r);
                                Some((
                                    from.to_string(),
                                    up.kind.clone().unwrap_or_else(|| "transform".into()),
                                    up.duration_ms.unwrap_or(0),
                                    r,
                                ))
                            }
                            _ => None,
                        },
                        _ => None,
                    };
                    if let Some((node_id, kind, duration_ms, r)) = backfill {
                        on_event(PipelineEvent::StageFinished {
                            node_id,
                            kind,
                            status: "ok".into(),
                            rows: Some(r),
                            duration_ms,
                            error: None,
                            sql: None,
                        });
                    }
                }
                Err(EngineError::Cancelled) => {
                    was_cancelled = true;
                    on_event(PipelineEvent::Cancelled);
                    break;
                }
                Err(err) => {
                    let raw = err.to_string();
                    // The step to name: this one, unless a view it reads raised
                    // the error on being read.
                    let named = self
                        .culprit_of(
                            &db_path,
                            &compiled.stages,
                            stage,
                            &raw,
                            &end.main_input,
                            &view_failures,
                            |id| counted_by_sink.contains(id) && armed.is_empty(),
                        )
                        .unwrap_or(stage);
                    let (kind_label, elapsed_ms) = if named.node_id == stage.node_id {
                        (kind_label, elapsed_ms)
                    } else {
                        ("view", nodes.get(&named.node_id).and_then(|n| n.duration_ms).unwrap_or(0))
                    };
                    let msg = redact_secret_values(&raw, &redact_secrets);
                    // #118: a binder error naming one of our own generated guards
                    // is about the column, not about `length`.
                    let msg = sqldiag::explain_generated(&msg, &named.sql, &named.component_id)
                        // and an empty JSON read is about the file, not about the
                        // transform that named a column it does not have.
                        .or_else(|| sqldiag::explain_empty_json(&msg, &named.sql))
                        .map(|explained| format!("{}: {}", named.node_id, explained))
                        .unwrap_or(msg);
                    let category = error_category::categorize_error(&msg);
                    let failing_sql = Some(redact_secret_values(&named.sql, &redact_secrets));
                    nodes.insert(
                        named.node_id.clone(),
                        NodeRunStatus {
                            status: "error".into(),
                            kind: Some(kind_label.into()),
                            component: Some(named.component_id.clone()),
                            note: None,
                            rows: None,
                            duration_ms: Some(elapsed_ms),
                            error: Some(msg.clone()),
                            category: Some(category.into()),
                            sql: failing_sql.clone(),
                        },
                    );
                    on_event(PipelineEvent::StageFinished {
                        node_id: named.node_id.clone(),
                        kind: kind_label.into(),
                        status: "error".into(),
                        rows: None,
                        duration_ms: elapsed_ms,
                        error: Some(msg.clone()),
                        sql: failing_sql.clone(),
                    });
                    // ctl.try fallback: if an upstream ctl.try installed
                    // a recovery pipeline, run it as a side effect before
                    // we surface the original error. Take() so we only
                    // fire once per fallback installation.
                    if let Some(fallback) = installed_fallback.take() {
                        if let Err(fe) = self.run_subpipeline(&fallback) {
                            overall_error.get_or_insert(format!(
                                "{}: {} (and fallback '{}' also failed: {})",
                                named.label, msg, fallback, fe
                            ));
                            break;
                        }
                        // Fallback ran cleanly; still propagate the
                        // original error - this is "side-effect" semantics.
                    }
                    overall_error.get_or_insert(format!("{}: {}", named.label, msg));
                    // Allowed to fail is not the same as pretended to have
                    // worked: the stage stays recorded as failed and the run
                    // still ends failed. It only decides whether what comes
                    // after is attempted, which is what a job means by a step
                    // that logs its error and carries on.
                    if stage.continue_on_failure {
                        continue;
                    }
                    break;
                }
            }
            // ctl.try sets the InstallFallback runtime spec on the stage;
            // after a successful run, install it for subsequent stages.
            if let Some(RuntimeSpec::InstallFallback(p)) = stage.runtime.as_ref() {
                installed_fallback = Some(p.clone());
            }
            // #258: a stage that stopped at a ceiling leaves a partial relation
            // behind. Nothing after it may run, because the damage a budget
            // stop does is not the stopping - it is a downstream sink
            // publishing a tenth of a dataset as if it were all of it.
            if incomplete_reason.is_some() {
                break;
            }
            // A breakpoint on a link leaving this step stops the run here when a
            // row that went down the link matches, before any step downstream
            // reads one. A condition that cannot be checked fails the run: a
            // breakpoint that could never fire looks just like one that found nothing.
            let finished = nodes
                .get(&stage.node_id)
                .is_some_and(|s| s.status == "ok" || s.status == "unchanged");
            if finished && !armed.is_empty() {
                match self.breakpoint_hit(&db_path, &armed, &stage.node_id) {
                    Ok(Some(hit)) => {
                        stopped_at = Some(hit);
                        break;
                    }
                    Ok(None) => {}
                    Err(e) => {
                        overall_error = Some(redact_secret_values(&e, &redact_secrets));
                        break;
                    }
                }
            }
        }
        // Every stage after the stop is recorded as skipped, so the run report
        // says which work did not happen rather than simply omitting it.
        if incomplete_reason.is_some() || stopped_at.is_some() {
            let why = if stopped_at.is_some() {
                "not run: the run stopped at a breakpoint"
            } else {
                "not run: an earlier stage stopped at its budget"
            };
            for stage in &compiled.stages {
                if nodes.contains_key(&stage.node_id) {
                    continue;
                }
                nodes.insert(
                    stage.node_id.clone(),
                    NodeRunStatus {
                        status: "skipped".into(),
                        kind: None,
                        component: Some(stage.component_id.clone()),
                        note: Some(why.into()),
                        rows: None,
                        duration_ms: None,
                        error: None,
                        category: None,
                        sql: None,
                    },
                );
            }
        }

        if let Some(timeout) = self.deadline_error(was_cancelled) {
            was_cancelled = false;
            overall_error = Some(timeout);
        }
        let mut final_status = if was_cancelled {
            "cancelled"
        } else if overall_error.is_some() {
            "error"
        } else if stopped_at.is_some() {
            "stopped"
        } else {
            "ok"
        };

        // Persist deferred state - xf.incremental / DuckLake-CDC high-water
        // marks, and snk.model cards (#253) - ONLY on a fully successful, FULL
        // run. If anything failed or was cancelled we drop them, so the next run
        // re-reads the same window rather than skipping undelivered rows, and a
        // failed training run does not register a model. We also skip a partial
        // "Run from here" run (target.is_some()): it loads rows into a throwaway
        // temp DB and may stop before the sink, so advancing a watermark there
        // would make the next full run skip rows that were never written to any
        // sink, and registering a model there would publish one from a run that
        // never reached its sink either.
        // An incomplete run must NOT advance a watermark. It read a window and
        // processed part of it; recording the end of that window would make the
        // next run skip everything the budget stopped, permanently. This is the
        // one place where "not a failure" must still behave like one.
        // `!self.probing`: autodetect RUNS the source to learn its schema, and a
        // probe that advanced a CDC snapshot or a Kafka offset would make the
        // next real run skip the rows it was only looking at.
        if final_status == "ok" && target.is_none() && incomplete_reason.is_none() && !self.probing {
            // A failure here is NOT ignorable, which is what it used to be.
            // "ok" from a pipeline that registered a model means the card is on
            // disk; if the write failed, saying ok is a lie a later run acts on -
            // src.model would read a stale `latest`, or nothing at all.
            //
            // The rows are already written by this point, so this reports a run
            // whose OUTPUT succeeded and whose recorded STATE did not. A position
            // left where it was is NOT harmless (#406): the next run would read
            // these rows again and an appending sink would hold them twice. So a
            // position that cannot be put in place is kept beside its file, and
            // the next run puts it in place before it reads anything.
            let mut failures: Vec<String> = Vec::new();
            for PendingWrite { path, value, prior } in &pending_writes {
                // Somebody changed this while the run was in flight. Their
                // change wins: they made it deliberately, and this run's rows
                // are already written. Overwriting would put the position back
                // where they moved it away from, and say nothing about it.
                if let PriorState::Was(expected) = prior {
                    if read_state_snapshot(path).as_deref() != expected.as_deref() {
                        failures.push(format!(
                            "{}: changed while this run was in flight, so the run's position was NOT written - the change made during the run stands, and the next run resumes from it",
                            path.display()
                        ));
                        continue;
                    }
                }
                let Err(failure) = write_state_file(path, value) else {
                    continue;
                };
                failures.push(match prior {
                    // A model card is not a position: the next run registers its own.
                    PriorState::Unchecked => failure,
                    PriorState::Was(read) => match keep_unrecorded(path, value, read) {
                        Some(side) => format!(
                            "{failure}. The position it reached is kept in {} and goes in place before the next run \
                             reads anything, so these rows are not read again; delete that file first to read them again",
                            side.display()
                        ),
                        None => format!(
                            "{failure}. The next run starts from the earlier position and reads these rows again, \
                             so a sink that appends holds them twice"
                        ),
                    },
                });
            }
            // Received messages are deleted only now, the run known to have
            // succeeded. One left undeleted comes back, which the run says.
            let undeleted: Vec<String> = sqs_received
                .iter()
                .filter_map(|r| crate::sqs::delete_received(r).err())
                .chain(servicebus_received.iter().filter_map(|r| crate::servicebus::complete_received(self, r).err()))
                .collect();
            if !undeleted.is_empty() {
                overall_error.get_or_insert(format!("the pipeline ran, but {}", undeleted.join("; ")));
                final_status = "error";
            }
            if !failures.is_empty() {
                overall_error.get_or_insert(format!(
                    "the pipeline ran and wrote its output, but {} could not be recorded: {}",
                    if failures.len() == 1 {
                        "its state".to_string()
                    } else {
                        format!("{} pieces of its state", failures.len())
                    },
                    failures.join("; ")
                ));
                final_status = "error";
            }
        }

        end_of_run(&compiled.stages, &mut nodes, &end, &mut on_event);
        on_event(PipelineEvent::Finished {
            status: final_status.into(),
            duration_ms: total_start.elapsed().as_millis() as u64,
        });

        let category = overall_error
            .as_deref()
            .map(|e| error_category::categorize_error(e).to_string());
        // #301: mask before the previews leave the engine. Every inspection
        // surface - the desktop panel, the CLI, the console API, the MCP tools
        // an agent calls - reads this same list, so masking here makes them
        // consistent by construction rather than by four callers remembering.
        // Values only: the columns, their types and the row count are what make
        // a preview useful for debugging and none of them is the sensitive part.
        let mut preview = preview;
        mask::mask_previews(&mut preview, &mask::tags_from_doc(doc));
        let link_previews = self.link_previews(&db_path, doc, &nodes);
        // The rows a breakpoint stopped on are masked like any other preview.
        let stopped_at = stopped_at.map(|mut hit| {
            mask::mask_previews(std::slice::from_mut(&mut hit.preview), &mask::tags_from_doc(doc));
            hit
        });
        let unchanged = run_was_unchanged(&nodes);
        RunResult {
            cache_keys,
            status: final_status.into(),
            duration_ms: total_start.elapsed().as_millis() as u64,
            nodes,
            preview,
            link_previews,
            stopped_at,
            error: overall_error,
            category,
            unchanged,
            incomplete: incomplete_reason.is_some(),
            incomplete_reason,
            // Capped so one copy of a hundred thousand files cannot put a
            // hundred thousand entries in a signed manifest. The flag says the
            // list is partial, so a truncated one never reads as complete.
            artifacts_truncated: artifacts.len() > ARTIFACT_RECORD_CAP,
            artifacts: {
                artifacts.truncate(ARTIFACT_RECORD_CAP);
                artifacts
            },
        }
    }

    /// Run an all-pure-SQL pipeline as a single `duckdb.exe` invocation
    /// fed by stdin. Each stage's SQL is followed by a COPY that drops
    /// a small NDJSON marker (node id + row count) plus, for view
    /// stages, a schema + preview COPY. The main thread polls the
    /// marker dir and emits StageStarted / StageFinished as each
    /// marker lands, so the UI still sees per-stage progress.
    ///
    /// Saves ~47 ms of fixed spawn overhead per stage on Windows
    /// (measured locally with 5 stages: 245 ms per-spawn vs 56 ms
    /// batched). The win shows up most on small-data pipelines with
    /// many stages - exactly the dev / debug loop where users feel
    /// slowness.
    ///
    /// We never read the CLI's stdout - we only wait for its exit
    /// code and read stderr on failure. The stdin-piped-stdout-buffers
    /// behaviour that blocked the persistent-session attempt doesn't
    /// matter here.
    fn execute_batched(
        &self,
        db_path: &Path,
        secret_prefix: &str,
        stages: &[plan::Stage],
        redact_secrets: &[Secret],
        total_start: Instant,
        // #301: the batched path has stages rather than the document, so the
        // column tags are handed in by the caller that does have it.
        mask_tags: &mask::TagMap,
        // Same reason: whether any node asked for `ignoreErrors`, which decides
        // whether a row count has to read every column to be true.
        counts_need_every_column: bool,
        // What the end of the run reports from the document. Same reason again.
        end: &EndOfRun,
        on_event: &mut dyn FnMut(PipelineEvent),
        // The run's GPU, decided by the caller for every path alike.
        gpu: Option<&crate::gpu::GpuRun>,
    ) -> RunResult {
        use std::io::Write;
        use std::process::Stdio;

        let mut nodes: std::collections::BTreeMap<String, NodeRunStatus> = Default::default();
        let mut overall_error: Option<String> = None;
        let mut preview: Vec<NodePreview> = Vec::new();
        let mut was_cancelled = false;

        let marker_dir = std::env::temp_dir().join(format!(
            "duckle_marks_{}_{}_{}",
            std::process::id(),
            now_nanos(),
            RUN_SEQ.fetch_add(1, Ordering::Relaxed),
        ));
        if let Err(e) = std::fs::create_dir_all(&marker_dir) {
            return RunResult::failed(
                total_start,
                format!("could not create marker dir: {}", e),
            );
        }
        let _marker_guard = TempDirGuard(marker_dir.clone());

        let path_to_sql = |p: &Path| -> String {
            p.display()
                .to_string()
                .replace('\\', "/")
                .replace('\'', "''")
        };

        // Pre-compute the set of node ids whose stage SQL produces a
        // view backed by a DuckDB extension's ATTACH machinery
        // (postgres, mysql, sqlite, duckdb, motherduck, etc.). Their
        // views work for sinks downstream that do plain COPY, but
        // they break the marker's `SELECT COUNT(*) AS r FROM <v>`:
        // DuckDB's binder rejects the aliased-aggregate shape inside
        // a batched session with "Failed to bind column reference r".
        // Per-stage avoids it because each spawn is a fresh session.
        // For these stages and any sink that reads from them, emit a
        // count-less marker; we lose batched-mode row counts on
        // those, but the pipeline still runs and the perf win for
        // the rest of the pipeline is preserved.
        let extension_attach = |cid: &str| -> bool {
            matches!(
                cid,
                "src.postgres"
                    | "src.cockroach"
                    | "src.pgvector"
                    | "src.redshift"
                    | "src.mysql"
                    | "src.mariadb"
                    | "src.motherduck"
                    | "src.ducklake"
                    | "src.bigquery"
                    | "src.quack"
                    | "src.athena"
                    | "src.duckdb"
                    | "src.sqlite"
            )
        };
        let extension_node_ids: std::collections::HashSet<&str> = stages
            .iter()
            .filter(|s| extension_attach(&s.component_id))
            .map(|s| s.node_id.as_str())
            .collect();

        // Build the batched SQL: secret prefix, settings preset (once),
        // then per-stage SQL + per-stage markers + per-view previews.
        let mut batched_sql = String::new();
        if !secret_prefix.is_empty() {
            batched_sql.push_str(secret_prefix);
            batched_sql.push('\n');
        }
        batched_sql.push_str(&resource_pragmas(Some(&db_path), None, gpu));

        // Relations this batch has already emitted a COUNT(*) for. A sink
        // counts its UPSTREAM relation, which is normally the view the
        // preceding stage just counted - and over a remote source that
        // second COUNT(*) is a full extra pass across the wire for a number
        // we already have. Count each relation once; the sink takes the
        // upstream's figure when its marker comes back NULL.
        let mut counted: std::collections::HashSet<String> = Default::default();
        // Relations a sink is going to write to a file it can count for free.
        // Their own COUNT(*) is a second full pass for a number the sink is
        // about to produce, so it is skipped here and back-filled when the
        // sink reports (see drain_batched_markers).
        let counted_by_sink: std::collections::HashSet<&str> = stages
            .iter()
            .filter(|s| sink_self_count(s, false).is_some())
            .filter_map(|s| s.from.as_deref())
            .collect();
        // The span a publish group's transaction covers: from the first grouped
        // sink to the last. Stages between them are inside it too - the
        // topological order interleaves independent branches by construction, so
        // demanding that members be contiguous would refuse the ordinary case.
        //
        // Two groups in one pipeline share the one transaction rather than
        // nesting (DuckDB has no nested transactions). That is stronger than
        // either group asked for, never weaker, and it matches what the rest of
        // the engine already promises: a failed run changes nothing.
        let group_span: Option<(usize, usize)> = {
            let idx: Vec<usize> = stages
                .iter()
                .enumerate()
                .filter(|(_, s)| s.publish_group.is_some())
                .map(|(i, _)| i)
                .collect();
            match (idx.first(), idx.last()) {
                (Some(a), Some(b)) => Some((*a, *b)),
                _ => None,
            }
        };

        for (i, stage) in stages.iter().enumerate() {
            if group_span.map(|(first, _)| i == first).unwrap_or(false) {
                batched_sql.push_str("BEGIN TRANSACTION;\n");
            }
            batched_sql.push_str(&stage.sql);
            // Planner does not always terminate stage.sql with ';' -
            // the per-stage path tolerates it because each CLI invocation
            // gets exactly one logical statement and parses fine at EOF.
            // In batched mode the marker COPY follows immediately, so we
            // need an explicit ';' to keep the parser from gluing them.
            if !stage.sql.trim_end().ends_with(';') {
                batched_sql.push(';');
            }
            batched_sql.push('\n');
            // Before this stage's marker, not after: the marker is the "done"
            // signal and its COUNT(*) should read what actually landed, so a
            // commit that fails cannot leave a stage reported as ok.
            if group_span.map(|(_, last)| i == last).unwrap_or(false) {
                batched_sql.push_str("COMMIT; DETACH duckle_dst;\n");
            }
            // #102: expose this node's output under its user alias so raw / pure
            // SQL nodes downstream can reference it by a friendly name. The
            // node-id relation was just created by stage.sql above, so the alias
            // view binds immediately and is visible to later batched stages.
            if matches!(stage.kind, plan::StageKind::View)
                && !stage.no_output_relation
            {
                if let Some(alias) = stage.alias.as_deref() {
                    batched_sql.push_str(&format!(
                        "CREATE OR REPLACE VIEW {} AS SELECT * FROM {};\n",
                        plan::quote_ident(alias),
                        plan::quote_ident(&stage.node_id),
                    ));
                }
            }
            // Two cases where the marker MUST NOT query <node>:
            //   - ctl.switch creates <node>__case_N + <node>__default
            //     tables instead of a <node> view, so querying <node>
            //     itself fails with "table does not exist".
            //   - xf.assert wraps an error() call in its view body;
            //     querying the view eagerly fires the error here even
            //     when the actual assertion failure should surface at
            //     the downstream sink (matches per-stage semantics).
            // Other view stages CAN be counted - querying them only
            // evaluates the same view body the downstream sink would
            // anyway, so it's free.
            let count_unsafe = matches!(
                stage.component_id.as_str(),
                "ctl.switch" | "xf.assert"
            ) || stage.no_output_relation;
            let marker = marker_dir.join(format!("{}.json", i));
            let count_target = match stage.kind {
                plan::StageKind::Sink => Some(stage.from.as_deref().unwrap_or(&stage.node_id)),
                plan::StageKind::View if !count_unsafe => Some(stage.node_id.as_str()),
                plan::StageKind::View => None,
            };
            // Skip the COUNT(*) entirely if the target is an extension
            // ATTACH view; the binder bug above otherwise aborts the
            // batch.
            let count_target = count_target.filter(|t| !extension_node_ids.contains(t));
            // Preview is emitted BEFORE the count marker (below) for view
            // stages, and only if querying the view for preview rows wouldn't
            // trigger an eager-evaluation problem. We accept the cost here
            // because the preview is the user-visible payoff for batched mode;
            // users would lose it otherwise. Skip preview for components that
            // don't produce <node> and for xf.assert (where the predicate check
            // would fire here rather than at the downstream sink).
            if self.previews
                && matches!(stage.kind, plan::StageKind::View)
                && stage.component_id != "ctl.switch"
                && stage.component_id != "xf.assert"
                && !stage.no_output_relation
                && !extension_node_ids.contains(stage.node_id.as_str())
            {
                let schema = marker_dir.join(format!("{}_schema.json", i));
                let rows = marker_dir.join(format!("{}_rows.json", i));
                batched_sql.push_str(&format!(
                    "COPY (SELECT * FROM (DESCRIBE {})) TO '{}' (FORMAT 'json', ARRAY false);\n",
                    plan::quote_ident(&stage.node_id),
                    path_to_sql(&schema),
                ));
                batched_sql.push_str(&format!(
                    "COPY (SELECT * FROM {} LIMIT {}) TO '{}' (FORMAT 'json', ARRAY false);\n",
                    plan::quote_ident(&stage.node_id),
                    PREVIEW_ROW_LIMIT,
                    path_to_sql(&rows),
                ));
            }
            // The count marker (<i>.json) is the per-stage "done" signal that
            // drain_batched_markers uses to mark stage i "ok" and advance
            // `completed`, so it MUST be the LAST statement for the stage -
            // emitted only after the row-evaluating preview SELECT above has
            // succeeded. Otherwise, because COUNT(*) lets DuckDB prune the
            // projection, the marker would land even when the view body errors
            // on full-row evaluation (e.g. a divide-by-zero / failed CAST on
            // some row): `completed` would advance past stage i, the preview
            // SELECT would then fail and -bail would abort the batch, and the
            // failure would be mis-attributed to the next (downstream) stage
            // while the real culprit showed as "ok" (audit).
            //
            // Marker shape is just `SELECT COUNT(*) AS _duckle_r FROM <t>`
            // (or `SELECT NULL AS _duckle_r` when there's no countable
            // target). No string-literal projected alongside the
            // aggregate: DuckDB's binder repeatedly tripped on
            // `SELECT 'literal' AS x, COUNT(*) AS y FROM <foreign>`
            // when <foreign> was an extension-backed ATTACH view
            // (mysql + postgres), with internal "Failed to bind
            // column reference ..." errors. The stage's identity is
            // already in the marker FILE NAME (<i>.json), so we don't
            // need it inside the payload.
            // What this stage's marker counts, if anything. A sink that can
            // count the file it just wrote does so. A view whose rows such a
            // sink writes counts nothing and takes the sink's figure. Anything
            // else counts its relation, but only the first time this batch
            // names it: a sink's target is normally the view the preceding
            // stage has just counted.
            let count_of = |from: &str| {
                format!(
                    "SELECT COUNT(*) AS _duckle_r{} FROM {}",
                    Self::count_projection(counts_need_every_column),
                    from
                )
            };
            let count_select: Option<String> = match sink_self_count(stage, false) {
                // Counted while attached and the figure kept, so the file is
                // detached again before the marker: the marker stays the stage's
                // last statement, and a later stage writing the same file finds
                // it free.
                Some(SelfCount::Sql { attach: Some(db), from }) => {
                    batched_sql.push_str(&format!(
                        "{}CREATE OR REPLACE TEMP TABLE duckle_cnt_rows AS SELECT COUNT(*) AS n FROM {}; DETACH duckle_cnt;\n",
                        attach_for_count(&db),
                        from,
                    ));
                    Some("SELECT n AS _duckle_r FROM duckle_cnt_rows".to_string())
                }
                Some(SelfCount::Sql { attach: None, from }) => Some(count_of(&from)),
                // Counted once the batch has published the file (below the run),
                // so the marker carries no figure.
                Some(SelfCount::CsvRecords { .. }) => None,
                None if matches!(stage.kind, plan::StageKind::View)
                    && counted_by_sink.contains(stage.node_id.as_str()) =>
                {
                    None
                }
                None => match count_target {
                    Some(t) if counted.insert(t.to_string()) => Some(count_of(&plan::quote_ident(t))),
                    _ => None,
                },
            };
            match count_select {
                Some(select) => batched_sql.push_str(&format!(
                    "COPY ({}) TO '{}' (FORMAT 'json', ARRAY false);\n",
                    select,
                    path_to_sql(&marker),
                )),
                None => batched_sql.push_str(&format!(
                    "COPY (SELECT NULL AS _duckle_r) TO '{}' (FORMAT 'json', ARRAY false);\n",
                    path_to_sql(&marker),
                )),
            }
        }

        // The batched executor is its own CLI entry point: it never calls
        // `run()`, so the guard there covered the per-stage path and left the
        // DEFAULT one open. A pure-SQL stage carries its body verbatim, so an
        // INSTALL in one really did download an extension under an enforcing
        // policy until this line existed.
        if let Err(e) = crate::policy::refuse_unsafe_sql(&batched_sql) {
            return RunResult::failed(total_start, e);
        }

        let mut cmd = std::process::Command::new(&self.bin);
        cmd.arg(db_path);
        // Same as run(): open the throwaway run-db at v1.5.0 so GEOMETRY CRS
        // survives the batched session too (issue #150).
        cmd.arg("-storage-version").arg("v1.5.0");
        // -no-init: ignore ~/.duckdbrc so a user init file cannot pollute output.
        cmd.arg("-no-init");
        // Agent mode off, as in run(): this path passes no output mode either.
        cmd.env("DUCKDB_AGENT_MODE", "0");
        // A run with the GPU loads Sirius, which reads the config Duckle wrote
        // for it, if it wrote one (`gpu.rs`).
        if let Some(cfg) = crate::gpu::config_for_children() {
            cmd.env("SIRIUS_CONFIG_FILE", cfg);
        }
        if allow_unsigned_extensions() {
            cmd.arg("-unsigned");
        }
        cmd.arg("-bail")
            .stdin(Stdio::piped())
            // stdout MUST be piped, not null. On Windows the DuckDB
            // CLI suppresses stderr output entirely when stdout is
            // redirected to NUL - verified empirically: same SQL,
            // stdout=null gives 0 bytes of stderr; stdout=piped or
            // inherit gives the full error text. We never look at
            // the bytes we read here, but a background thread has
            // to drain the pipe so its kernel buffer doesn't fill
            // and block the CLI.
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
        }
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => {
                return RunResult::failed(
                    total_start,
                    format!("could not start duckdb: {}", e),
                );
            }
        };

        // Write the SQL on a side thread so the main thread is free
        // to poll markers + cancel. Closing stdin (drop on thread
        // exit) signals EOF to the CLI = "no more statements coming."
        let stdin = match child.stdin.take() {
            Some(s) => s,
            None => {
                return RunResult::failed(total_start, "duckdb stdin not captured".into());
            }
        };
        let sql_for_writer = batched_sql;
        let writer_thread = std::thread::spawn(move || {
            let mut s = stdin;
            let _ = s.write_all(sql_for_writer.as_bytes());
        });

        // Drain stdout + stderr on side threads. The pipe kernel
        // buffer (~4 KB on Windows) fills if no one reads, and the
        // CLI blocks on write -> deadlock. We discard stdout (we
        // don't read result sets via stdout) but still have to
        // drain it. Stderr is what carries CLI errors; we keep it.
        let stdout_handle = match child.stdout.take() {
            Some(s) => s,
            None => {
                return RunResult::failed(total_start, "duckdb stdout not captured".into());
            }
        };
        let _stdout_drain = std::thread::spawn(move || {
            use std::io::Read;
            let mut s = stdout_handle;
            let mut sink = [0u8; 4096];
            while let Ok(n) = s.read(&mut sink) {
                if n == 0 {
                    break;
                }
            }
        });
        let stderr_handle = match child.stderr.take() {
            Some(s) => s,
            None => {
                return RunResult::failed(total_start, "duckdb stderr not captured".into());
            }
        };
        let stderr_thread = std::thread::spawn(move || {
            use std::io::Read;
            let mut s = stderr_handle;
            let mut buf = Vec::new();
            let _ = s.read_to_end(&mut buf);
            buf
        });

        // Emit StageStarted for stage 0 + record its wall-clock start.
        let mut stage_started_at: Vec<Instant> = vec![Instant::now(); stages.len()];
        if let Some(first) = stages.first() {
            on_event(PipelineEvent::StageStarted {
                node_id: first.node_id.clone(),
                label: first.label.clone(),
                kind: stage_kind_label(&first.kind).into(),
            });
        }

        let mut completed = 0usize;
        let mut failed_stage_idx: Option<usize> = None;
        let cli_stderr: Vec<u8>;

        loop {
            drain_batched_markers(
                &mut completed,
                stages,
                &marker_dir,
                &mut stage_started_at,
                &mut nodes,
                on_event,
                false,
            );
            match child.try_wait() {
                Ok(Some(status)) => {
                    drain_batched_markers(
                        &mut completed,
                        stages,
                        &marker_dir,
                        &mut stage_started_at,
                        &mut nodes,
                        on_event,
                        true,
                    );
                    if !status.success() {
                        failed_stage_idx = Some(completed);
                    }
                    break;
                }
                Ok(None) => {
                    if self.cancel.load(Ordering::Relaxed) {
                        let _ = child.kill();
                        let _ = child.wait();
                        was_cancelled = true;
                        on_event(PipelineEvent::Cancelled);
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(e) => {
                    overall_error = Some(format!("duckdb wait: {}", e));
                    break;
                }
            }
        }

        // Best-effort join: the writer should be done as soon as the
        // CLI EOF'd or errored (broken pipe wakes write_all). Doesn't
        // matter if it isn't - the thread is detached cleanly either
        // way.
        let _ = writer_thread.join();
        cli_stderr = stderr_thread.join().unwrap_or_default();

        // Publish the staged sinks. Markers drain in order and one is written
        // after each stage's own statement, so `completed` is exactly how far
        // the script got: the sinks below it wrote their file in full, which is
        // what this path published before staging existed.
        for stage in stages.iter().take(completed) {
            if let Err(e) = publish_staged(stage) {
                overall_error.get_or_insert(e);
            }
        }

        // A CSV sink's records are counted once its file is published, outside
        // the script, and its marker carried no figure: fill in the sink, and
        // the view it wrote, which skipped its own count for it.
        for stage in stages.iter().take(completed) {
            let Some(SelfCount::CsvRecords { path, header }) = sink_self_count(stage, true) else {
                continue;
            };
            if nodes.get(&stage.node_id).map_or(true, |n| n.rows.is_some()) {
                continue;
            }
            let from = stage.from.as_deref();
            let Some(rows) = count_csv_records(&path, header)
                .or_else(|| from.and_then(|f| self.count_rows(db_path, f).ok()))
            else {
                continue;
            };
            for id in std::iter::once(stage.node_id.as_str()).chain(from) {
                if let Some(n) = nodes.get_mut(id).filter(|n| n.rows.is_none()) {
                    n.rows = Some(rows);
                    on_event(PipelineEvent::StageFinished {
                        node_id: id.to_string(),
                        kind: n.kind.clone().unwrap_or_else(|| "transform".into()),
                        status: n.status.clone(),
                        rows: Some(rows),
                        duration_ms: n.duration_ms.unwrap_or(0),
                        error: None,
                        sql: None,
                    });
                }
            }
        }

        if let Some(idx) = failed_stage_idx {
            if idx < stages.len() {
                let failed = &stages[idx];
                let stderr_str = String::from_utf8_lossy(&cli_stderr).trim().to_string();
                // The step to name: this one, unless a view it reads raised the
                // error on being read. The batch stops at the first stage that
                // fails, so no view before it has a failure of its own on record.
                let stage = Some(&stderr_str)
                    .filter(|e| !e.is_empty())
                    .and_then(|e| {
                        self.culprit_of(
                            db_path,
                            stages,
                            failed,
                            e,
                            &end.main_input,
                            &Default::default(),
                            |id| !counted.contains(id),
                        )
                    })
                    .unwrap_or(failed);
                let kind = stage_kind_label(&stage.kind);
                let elapsed = if stage.node_id == failed.node_id {
                    Instant::now().duration_since(stage_started_at[idx]).as_millis() as u64
                } else {
                    nodes.get(&stage.node_id).and_then(|n| n.duration_ms).unwrap_or(0)
                };
                let msg = if stderr_str.is_empty() {
                    "duckdb exited with error (no diagnostic on stderr)".to_string()
                } else {
                    redact_secret_values(&stderr_str, &redact_secrets)
                };
                // #118: as above - explain our own guard rather than repeating
                // DuckDB's words about a function the author never wrote.
                let msg = sqldiag::explain_generated(&msg, &stage.sql, &stage.component_id)
                    // and as above, an empty JSON read upstream.
                    .or_else(|| sqldiag::explain_empty_json(&msg, &stage.sql))
                    .map(|explained| format!("{}: {}", stage.node_id, explained))
                    .unwrap_or(msg);
                let failing_sql = Some(redact_secret_values(&stage.sql, &redact_secrets));
                nodes.insert(
                    stage.node_id.clone(),
                    NodeRunStatus {
                        status: "error".into(),
                        kind: Some(kind.into()),
                        component: Some(stage.component_id.clone()),
                        note: None,
                        rows: None,
                        duration_ms: Some(elapsed),
                        error: Some(msg.clone()),
                        category: Some(error_category::categorize_error(&msg).into()),
                        sql: failing_sql.clone(),
                    },
                );
                on_event(PipelineEvent::StageFinished {
                    node_id: stage.node_id.clone(),
                    kind: kind.into(),
                    status: "error".into(),
                    rows: None,
                    duration_ms: elapsed,
                    error: Some(msg.clone()),
                    sql: failing_sql.clone(),
                });
                overall_error.get_or_insert(format!("{}: {}", stage.label, msg));
            } else {
                let stderr_str = redact_secret_values(
                    &String::from_utf8_lossy(&cli_stderr).trim().to_string(),
                    &redact_secrets,
                );
                overall_error.get_or_insert(format!("duckdb pipeline error: {}", stderr_str));
            }
        }

        // Read previews for the view stages that actually completed. With
        // previews off the batch never emitted them, so there is nothing to
        // read - iterating would push an empty NodePreview per view stage.
        let preview_stages: &[plan::Stage] = if self.previews { stages } else { &[] };
        for (i, stage) in preview_stages.iter().enumerate() {
            if !matches!(stage.kind, plan::StageKind::View) {
                continue;
            }
            if i >= completed {
                continue;
            }
            let schema_path = marker_dir.join(format!("{}_schema.json", i));
            let rows_path = marker_dir.join(format!("{}_rows.json", i));
            let schema_rows = read_ndjson(&schema_path);
            let schema: Vec<Column> = schema_rows.iter().filter_map(parse_describe_row).collect();
            let rows = read_ndjson(&rows_path);
            preview.push(NodePreview {
                node_id: stage.node_id.clone(),
                columns: schema,
                rows,
                // Same rows, same filter, so the two stay aligned by index.
                sql_types: schema_rows.iter().filter_map(describe_row_sql_type).collect(),
            });
        }

        if let Some(timeout) = self.deadline_error(was_cancelled) {
            was_cancelled = false;
            overall_error = Some(timeout);
        }
        let final_status = if was_cancelled {
            "cancelled"
        } else if overall_error.is_some() {
            "error"
        } else {
            "ok"
        };
        let duration_ms = total_start.elapsed().as_millis() as u64;
        end_of_run(stages, &mut nodes, end, on_event);
        on_event(PipelineEvent::Finished {
            status: final_status.into(),
            duration_ms,
        });

        let category = overall_error
            .as_deref()
            .map(|e| error_category::categorize_error(e).to_string());
        // #301: mask before the previews leave the engine. Every inspection
        // surface - the desktop panel, the CLI, the console API, the MCP tools
        // an agent calls - reads this same list, so masking here makes them
        // consistent by construction rather than by four callers remembering.
        // Values only: the columns, their types and the row count are what make
        // a preview useful for debugging and none of them is the sensitive part.
        let mut preview = preview;
        mask::mask_previews(&mut preview, mask_tags);
        let unchanged = run_was_unchanged(&nodes);
        RunResult {
            cache_keys: Default::default(),
            status: final_status.into(),
            duration_ms,
            nodes,
            preview,
            link_previews: Vec::new(),
            stopped_at: None,
            error: overall_error,
            category,
            unchanged,
            // A stage with a runtime spec is not pure SQL, so an inference
            // budget can never stop a batched run.
            incomplete: false,
            incomplete_reason: None,
            // Nothing here observes an artifact: a stage with a runtime spec is
            // not pure SQL, so it never reaches the batched path.
            artifacts: Vec::new(),
            artifacts_truncated: false,
        }
    }


    /// Rows for a sink, taken from the upstream stage that already reported them.
    ///
    /// A sink's `from` is the relation its upstream stage produced, and stages are
    /// named by node id, so that stage has usually just recorded a count in
    /// `nodes`. Counting it again is not cheap when the relation is a VIEW over a
    /// remote table: `SELECT count(*)` re-executes the whole chain, so a
    /// source -> filter -> sink graph scanned a 96M-row Postgres table three times
    /// for one pass of real work, once for the filter's own count and once more
    /// here. Reusing the number the upstream already computed removes that pass
    /// and cannot disagree with it, because nothing between the two writes to the
    /// upstream relation: the sink reads it.
    ///
    /// Falls back to counting when the upstream is not a node we ran (a raw alias,
    /// or a stage that reported no count).
    fn sink_rows(
        &self,
        db: &Path,
        from: Option<&str>,
        self_count: Option<SelfCount>,
        nodes: &std::collections::BTreeMap<String, NodeRunStatus>,
    ) -> Option<u64> {
        // Order is by cost. A figure the upstream already recorded is free; the
        // self-count is one cheap spawn over a footer; counting the relation
        // re-runs the whole chain. Trying the recorded figure first means this
        // never adds a spawn to a pipeline whose view counted itself.
        if let Some(rows) = from.and_then(|f| nodes.get(f)).and_then(|n| n.rows) {
            return Some(rows);
        }
        if let Some(sc) = self_count {
            let counted = match sc {
                SelfCount::Sql { attach, from } => {
                    let prelude = attach.as_deref().map(attach_for_count).unwrap_or_default();
                    self.count_from_expr(db, &prelude, &from).ok()
                }
                SelfCount::CsvRecords { path, header } => count_csv_records(&path, header),
            };
            if let Some(n) = counted {
                return Some(n);
            }
            // Reading the file back can fail where counting the relation would
            // not - a half-written file, an extension the fresh spawn lacks. Fall
            // through rather than losing a number we used to report.
        }
        self.count_rows(db, from?).ok()
    }

/// The projection a row count needs in order to be honest.
///
/// `COUNT(*)` needs no column, so DuckDB reads none - and a reader running with
/// `ignore_errors` drops a row only when the column that cannot be decoded is
/// actually read. The count therefore reported rows the run never saw: measured
/// on the pinned 1.5.4 CLI over a 5-row CSV whose second row is latin-1,
/// `SELECT count(*)` returns 5 while `SELECT *` returns 4, and the sink writes
/// 4. Every stage downstream inherits it, because the source is a view they
/// inline.
///
/// `COUNT(COLUMNS(*))` alongside it forces every column, which is what makes the
/// row drop happen before the count. Counting rather than hashing because it is
/// defined for every type, nested ones included.
///
/// Only when the pipeline asked for `ignoreErrors`: it is one aggregate per
/// column per row, and no other pipeline should pay for it.
fn count_projection(every_column: bool) -> &'static str {
    if every_column {
        ", COUNT(COLUMNS(*))"
    } else {
        ""
    }
}

    fn count_rows(&self, db: &Path, name: &str) -> Result<u64, EngineError> {
        self.count_from_expr(db, "", &plan::quote_ident(name))
    }

    /// COUNT(*) over an arbitrary FROM-expression, not just a quoted relation.
    /// `sink_self_count` hands back `read_parquet('...')`, which `count_rows`
    /// would quote into an identifier, or a table that `prelude` attaches.
    fn count_from_expr(&self, db: &Path, prelude: &str, from: &str) -> Result<u64, EngineError> {
        let sql = format!("{}SELECT COUNT(*) AS n FROM {};", prelude, from);
        let rows = self.run_rows(Some(db), &sql)?;
        let n = rows
            .first()
            .and_then(|r| r.get("n"))
            .and_then(|v| v.as_u64().or_else(|| v.as_i64().map(|x| x.max(0) as u64)))
            .unwrap_or(0);
        Ok(n)
    }

    /// The breakpoints this run stops at: none unless it asked for them (see
    /// [`DuckdbEngine::with_breakpoints`]), and only links whose condition is not blank.
    fn armed_breakpoints(&self, doc: &PipelineDoc) -> Vec<ArmedBreakpoint> {
        if !self.breakpoints {
            return Vec::new();
        }
        doc.edges
            .iter()
            .filter_map(|e| {
                let condition = e.data.as_ref()?.breakpoint.as_deref()?.trim();
                if condition.is_empty() {
                    return None;
                }
                Some(ArmedBreakpoint {
                    edge_id: e.id.clone(),
                    source: e.source.clone(),
                    target: e.target.clone(),
                    port: e.source_handle.as_deref().map(plan::canonical_port).unwrap_or("main").to_string(),
                    condition: condition.to_string(),
                })
            })
            .collect()
    }

    /// Whether a breakpoint on a link leaving `step` matches any of the rows that
    /// went down that link: how many did, and the first of them. Err when its
    /// condition cannot be checked, which the caller reports rather than skips.
    fn breakpoint_hit(&self, db: &Path, armed: &[ArmedBreakpoint], step: &str) -> Result<Option<BreakpointHit>, String> {
        for bp in armed.iter().filter(|b| b.source == step) {
            let q = plan::quote_ident(&plan::output_table_ref(&bp.source, Some(&bp.port)));
            let cond = &bp.condition;
            let sql = format!(
                "SELECT count(*) AS n FROM {q} WHERE ({cond}); SELECT * FROM (DESCRIBE {q}); \
                 SELECT * FROM {q} WHERE ({cond}) LIMIT {PREVIEW_ROW_LIMIT};"
            );
            let text = self.run(Some(db), &sql, true).map_err(|e| {
                format!(
                    "The breakpoint on the link {} -> {} could not be checked ({}): {}",
                    bp.source, bp.target, bp.condition, e
                )
            })?;
            let arrays = parse_json_arrays(&text);
            let matched = arrays
                .first()
                .and_then(|a| a.first())
                .and_then(|r| r.get("n"))
                .and_then(|v| v.as_u64().or_else(|| v.as_i64().map(|x| x.max(0) as u64)))
                .unwrap_or(0);
            if matched == 0 {
                continue;
            }
            let schema_rows = arrays.get(1).cloned().unwrap_or_default();
            return Ok(Some(BreakpointHit {
                edge_id: bp.edge_id.clone(),
                source: bp.source.clone(),
                target: bp.target.clone(),
                port: bp.port.clone(),
                condition: bp.condition.clone(),
                matched,
                preview: NodePreview {
                    node_id: bp.source.clone(),
                    columns: schema_rows.iter().filter_map(parse_describe_row).collect(),
                    rows: arrays.get(2).cloned().unwrap_or_default(),
                    sql_types: schema_rows.iter().filter_map(describe_row_sql_type).collect(),
                },
            }));
        }
        Ok(None)
    }

    /// The rows that went down each link leaving a port other than `main`, read
    /// from the run's database after its steps ran. A main-port link carries its
    /// step's own preview, so it is not repeated.
    ///
    /// Read after the run rather than inside it: the batched path is one DuckDB
    /// script under -bail, where a read that failed would fail the run, and the
    /// rows of a link must never be able to do that. A port whose rows cannot be
    /// read simply has none. Masked by the tags of the step the link leaves, the
    /// same rule as that step's own preview (#301).
    fn link_previews(
        &self,
        db: &Path,
        doc: &PipelineDoc,
        ran: &std::collections::BTreeMap<String, NodeRunStatus>,
    ) -> Vec<LinkPreview> {
        if !self.previews {
            return Vec::new();
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut out = Vec::new();
        for edge in &doc.edges {
            let port = edge.source_handle.as_deref().map(plan::canonical_port).unwrap_or("main");
            let finished = ran
                .get(&edge.source)
                .is_some_and(|s| s.status == "ok" || s.status == "unchanged");
            if port == "main" || !finished || !seen.insert((edge.source.clone(), port.to_string())) {
                continue;
            }
            let q = plan::quote_ident(&plan::output_table_ref(&edge.source, Some(port)));
            let sql = format!("SELECT * FROM (DESCRIBE {q}); SELECT * FROM {q} LIMIT {PREVIEW_ROW_LIMIT};");
            let Ok(text) = self.run(Some(db), &sql, true) else { continue };
            let arrays = parse_json_arrays(&text);
            let Some(schema_rows) = arrays.first() else { continue };
            out.push(LinkPreview {
                port: port.to_string(),
                preview: NodePreview {
                    node_id: edge.source.clone(),
                    columns: schema_rows.iter().filter_map(parse_describe_row).collect(),
                    rows: arrays.get(1).cloned().unwrap_or_default(),
                    sql_types: schema_rows.iter().filter_map(describe_row_sql_type).collect(),
                },
            });
        }
        let tags = mask::tags_from_doc(doc);
        for link in &mut out {
            mask::mask_previews(std::slice::from_mut(&mut link.preview), &tags);
        }
        out
    }

    /// Count + schema + preview for a view stage's relation in ONE duckdb
    /// spawn instead of three (count_rows + a DESCRIBE + a SELECT). Runs the
    /// three statements together; -json mode prints one result array per
    /// statement, which parse_json_arrays splits. Returns (count, preview);
    /// both None when the relation can't be read (e.g. ctl.switch /
    /// xf.assert nodes that never create a plain `<node>` relation) -
    /// matching the old behavior where count_rows().ok() was None and the
    /// preview was skipped.
    /// `want_count` false means a self-counting sink downstream will supply this
    /// relation's figure, so paying a COUNT(*) here would be a second pass over
    /// the same rows. With previews also off there is nothing left to ask for.
    /// A view's count and preview, with nothing to report when they fail.
    ///
    /// A failure is not the run's: `-bail` fails the invocation for a relation
    /// a stage made under another name (ctl.switch), and that has nothing to
    /// report. It is handed back beside the figures all the same, because it
    /// can be the first time the view's body ran: when that body raises, the
    /// step that reads the view next fails with the same text, and the view is
    /// the step to name ([`DuckdbEngine::culprit_of`]).
    fn count_and_preview(
        &self,
        db: &Path,
        name: &str,
        want_count: bool,
        every_column: bool,
        preview_rows: usize,
    ) -> (Option<u64>, Option<NodePreview>, Option<String>) {
        if !want_count && !self.previews {
            return (None, None, None);
        }
        let q = plan::quote_ident(name);
        // Headless runs have no canvas, so the DESCRIBE and the preview SELECT
        // fetch columns and rows that are then discarded. Ask for the count alone.
        let mut sql = String::new();
        if want_count {
            sql.push_str(&format!(
                "SELECT COUNT(*) AS n{} FROM {q};",
                Self::count_projection(every_column),
                q = q
            ));
        }
        if self.previews {
            sql.push_str(&format!(
                " SELECT * FROM (DESCRIBE {q}); SELECT * FROM {q} LIMIT {lim};",
                q = q,
                lim = preview_rows
            ));
        }
        // -bail makes a missing relation fail the whole invocation; treat
        // that as "nothing to report".
        let out = match self.run(Some(db), &sql, true) {
            Ok(o) => o,
            Err(e) => return (None, None, Some(e.to_string())),
        };
        let arrays = parse_json_arrays(&out);
        // One result array per statement. Dropping the count shifts the DESCRIBE
        // into slot 0, so index from what was actually asked for; a fixed 0/1/2
        // would feed schema rows to the count parser and blank every preview.
        let base = usize::from(want_count);
        let count = if want_count {
            arrays
                .first()
                .and_then(|a| a.first())
                .and_then(|r| r.get("n"))
                .and_then(|v| v.as_u64().or_else(|| v.as_i64().map(|x| x.max(0) as u64)))
        } else {
            None
        };
        let preview = arrays.get(base).map(|schema_rows| {
            let schema: Vec<Column> = schema_rows.iter().filter_map(parse_describe_row).collect();
            NodePreview {
                node_id: name.to_string(),
                columns: schema,
                rows: arrays.get(base + 1).cloned().unwrap_or_default(),
                // Same rows, same filter, so the two stay aligned by index.
                sql_types: schema_rows.iter().filter_map(describe_row_sql_type).collect(),
            }
        });
        (count, preview, None)
    }

    /// The step whose own SQL raised the error that `failed` stopped with,
    /// when that is a view upstream of it rather than `failed` itself.
    ///
    /// A view runs where something reads it, so an error in its body - a
    /// quality gate set to fail, a check that raises - can first happen inside
    /// a later step, and that step was named as the failure while the view
    /// read ok. Found recording a tutorial: a gate that stopped the run showed
    /// ok, and the sink after it carried the gate's message.
    ///
    /// Only on evidence, so it never changes whether a run failed, only which
    /// step it names. Up the main inputs from `failed`, earliest first: a view
    /// whose own count or preview already failed with this error. Failing
    /// that, a view that can raise and was never counted by itself (its count
    /// left to the sink, or skipped as unsafe): it runs once, here, and is
    /// named when it raises the same error alone. That is a pass after a
    /// failure, never one on a run that succeeds.
    fn culprit_of<'a>(
        &self,
        db: &Path,
        stages: &'a [plan::Stage],
        failed: &plan::Stage,
        error: &str,
        main_input: &std::collections::BTreeMap<String, String>,
        view_failures: &std::collections::HashMap<String, String>,
        never_counted: impl Fn(&str) -> bool,
    ) -> Option<&'a plan::Stage> {
        // Nearest first; a cycle cannot occur in a compiled plan, but a
        // malformed edge list must not hang a failed run.
        let mut chain: Vec<&'a plan::Stage> = Vec::new();
        let mut next = main_input.get(&failed.node_id);
        while let Some(id) = next {
            if chain.len() > stages.len() {
                break;
            }
            let Some(view) = stages.iter().find(|s| {
                &s.node_id == id && matches!(s.kind, StageKind::View) && !s.no_output_relation
            }) else {
                break;
            };
            chain.push(view);
            next = main_input.get(id);
        }
        if let Some(view) = chain
            .iter()
            .rev()
            .find(|v| view_failures.get(&v.node_id).is_some_and(|e| same_failure(e, error)))
        {
            return Some(view);
        }
        chain
            .iter()
            .rev()
            .filter(|v| never_counted(&v.node_id) && v.sql.to_ascii_lowercase().contains("error("))
            .find(|v| {
                let sql = format!(
                    "SELECT COUNT(*) AS n{} FROM {};",
                    Self::count_projection(true),
                    plan::quote_ident(&v.node_id)
                );
                matches!(self.run_rows(Some(db), &sql), Err(e) if same_failure(&e.to_string(), error))
            })
            .copied()
    }

    /// #226: the columns a node really produces, worked out without running it.
    ///
    /// The GUI derives each node's output schema from a per-component table, and
    /// a component missing from that table falls through to "schema unchanged" -
    /// so its new columns never appear in the Schema or Preview tabs, and a column
    /// it dropped stays listed and renders empty. That is a whole CLASS of bug: it
    /// is one entry per component, and there are far more components than entries.
    ///
    /// This removes the class instead of adding entries. The node's own compiled
    /// SQL is run against a ZERO-ROW typed stub of its inputs, and DuckDB is asked
    /// to DESCRIBE the result. The answer is whatever the transform actually
    /// produces, for any component, including ones written after this code.
    ///
    /// Nothing is read: the stubs are `SELECT CAST(NULL AS ...) WHERE 1=0`, so no
    /// file is opened, no credential is used and no network is touched. That is
    /// what makes it usable for a Schema tab rather than only for a run.
    pub fn describe_node_columns(
        &self,
        doc: &PipelineDoc,
        node_id: &str,
        inputs: &[(String, Vec<Column>)],
    ) -> Result<Vec<Column>, EngineError> {
        let analysis = self.analyze_node_sql(doc, node_id, inputs)?;
        // The contract this had before #314, kept exactly. A node that was not
        // looked at, and a node that would not bind, are both errors here - not
        // an empty column list, which a caller would read as "it has no
        // columns". Callers wanting the detail ask `analyze_node_sql`.
        if let Some(note) = analysis.note {
            return Err(EngineError::Config(note));
        }
        match analysis.diagnostics.first() {
            Some(first) => Err(EngineError::Query(first.message.clone())),
            None => Ok(analysis.columns),
        }
    }

    /// #314: what could come next at this position in a node's SQL.
    ///
    /// Completion answers on every keystroke, so nothing expensive may depend
    /// on the edit. The only thing read from DuckDB is its own function list,
    /// which is a property of the binary and is cached for the process; the
    /// columns come from the caller, who already has them. The user's SQL is
    /// never executed - #314 is explicit that completion must not run source
    /// queries or cause side effects.
    pub fn complete_node_sql(
        &self,
        doc: &PipelineDoc,
        node_id: &str,
        inputs: &[(String, Vec<Column>)],
        cursor: usize,
        limit: usize,
    ) -> Result<Vec<sqlcomplete::Completion>, EngineError> {
        let node = doc.nodes.iter().find(|n| n.id == node_id);
        let sql = node.and_then(authored_sql).unwrap_or_default();
        let candidates = sqlcomplete::Candidates {
            columns: inputs
                .iter()
                .flat_map(|(_, cols)| cols.iter())
                .map(|c| (c.name.clone(), format!("{:?}", c.data_type)))
                .collect(),
            // `input` is what a default-mode code.sql node reads; the node ids
            // are what a raw-mode one does. Offering both means the author does
            // not have to know which mode they are in to get the name right.
            relations: std::iter::once("input".to_string())
                .chain(inputs.iter().map(|(id, _)| id.clone()))
                .collect(),
            functions: self.sql_functions(),
            parameters: doc.parameters.keys().cloned().collect(),
        };
        Ok(sqlcomplete::complete(&sql, cursor, &candidates, limit.max(1)))
    }

    /// Every function this DuckDB has, cached for the process.
    ///
    /// It cannot change under a running binary, and asking per keystroke would
    /// spawn a process per keystroke - which is the whole reason completion is
    /// a separate path from the bind.
    fn sql_functions(&self) -> Vec<String> {
        static FUNCTIONS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
        FUNCTIONS
            .get_or_init(|| {
                let Ok(out) = self.run(
                    None,
                    "SELECT DISTINCT function_name FROM duckdb_functions() ORDER BY 1;",
                    true,
                ) else {
                    // No binary, no suggestions from it. Columns and keywords
                    // still work, which is most of the value.
                    return Vec::new();
                };
                parse_json_arrays(&out)
                    .last()
                    .map(|rows| {
                        rows.iter()
                            .filter_map(|r| r.get("function_name").and_then(|v| v.as_str()))
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default()
            })
            .clone()
    }

    /// #314: analyse every SQL-bearing node of a pipeline, in dependency order.
    ///
    /// Each node is bound against the columns its upstreams were just found to
    /// produce, so a whole pipeline can be checked without a run and without
    /// the caller having to resolve schemas itself. This is what makes
    /// criterion 4 true by construction: the CLI, MCP and the editor call the
    /// same function rather than three that agree until they do not.
    ///
    /// Nodes whose upstream could not be resolved are analysed with whatever
    /// was resolved; a node with no known inputs at all binds against nothing
    /// and says so through its own diagnostics rather than being skipped
    /// silently.
    pub fn analyze_pipeline_sql(&self, doc: &PipelineDoc) -> Result<Vec<NodeAnalysis>, EngineError> {
        let stages = compile_pipeline_sql(doc)?;
        let mut known: std::collections::HashMap<String, Vec<Column>> =
            std::collections::HashMap::new();
        // A declared schema is the author's statement of what a source
        // produces, and it is the only thing available for one: binding a
        // source would mean connecting to it.
        for node in &doc.nodes {
            if let Some(schema) = node.data.schema.as_ref() {
                if !schema.is_empty() {
                    known.insert(node.id.clone(), schema.clone());
                }
            }
        }
        let mut upstreams: std::collections::HashMap<&str, Vec<&str>> =
            std::collections::HashMap::new();
        for e in &doc.edges {
            upstreams.entry(e.target.as_str()).or_default().push(e.source.as_str());
        }

        let mut out = Vec::new();
        // Stage order is already dependency order, which is what lets one pass
        // carry each node's columns forward to the nodes that read it.
        for stage in &stages {
            let inputs: Vec<(String, Vec<Column>)> = upstreams
                .get(stage.node_id.as_str())
                .into_iter()
                .flatten()
                .filter_map(|u| known.get(*u).map(|c| ((*u).to_string(), c.clone())))
                .collect();
            let analysis = self.analyze_node_sql(doc, &stage.node_id, &inputs)?;
            if !analysis.columns.is_empty() {
                known.insert(stage.node_id.clone(), analysis.columns.clone());
            }
            out.push(analysis);
        }
        Ok(out)
    }

    /// #314: bind a node's SQL without running anything, and report what DuckDB
    /// said about it.
    ///
    /// The same side-effect-free bind [`describe_node_columns`] does, keeping
    /// its diagnostics instead of collapsing them into one string. A typo was
    /// already being caught here; the message naming the column, its position
    /// and DuckDB's suggested replacement were all thrown away, so every
    /// surface could say only that the node did not resolve.
    ///
    /// Never returns Err for a SQL problem: a pipeline whose SQL is wrong is
    /// exactly the case this exists to describe. Err is reserved for not being
    /// able to look at all.
    pub fn analyze_node_sql(
        &self,
        doc: &PipelineDoc,
        node_id: &str,
        inputs: &[(String, Vec<Column>)],
    ) -> Result<NodeAnalysis, EngineError> {
        let node = doc.nodes.iter().find(|n| n.id == node_id);
        let component = node.and_then(|n| n.data.component_id.clone()).unwrap_or_default();
        let authored = node.and_then(authored_sql);
        // A source only has a REMOTE dialect if it has SQL at all. `src.csv`
        // reads a file and sends nothing anywhere; calling it remote and saying
        // its SQL was not validated describes a node that has none, which is
        // both wrong and the sort of thing that teaches people to skim the
        // output.
        let remote = component.starts_with("src.") && authored.is_some();
        let mut analysis = NodeAnalysis {
            node_id: node_id.to_string(),
            component: component.clone(),
            dialect: match remote {
                true => "remote".into(),
                false => "duckdb".into(),
            },
            columns: Vec::new(),
            diagnostics: Vec::new(),
            validated: false,
            note: None,
        };
        // Criterion 5, said once and plainly. A source's `query` runs on
        // Postgres or BigQuery or Snowflake; binding it against DuckDB would
        // either reject valid SQL or accept invalid SQL, and either way the
        // answer would be about the wrong engine.
        if remote {
            analysis.note = Some(format!(
                "{component} sends its SQL to the remote system, so DuckDB cannot validate it. Checking it here would say nothing true about that dialect."
            ));
            // What CAN be said without knowing the dialect. Not a validation
            // and not claimed as one - `validated` stays false - but an
            // unclosed quote is an error on every engine there is, and saying
            // so beats sending it and waiting for the round trip to say it in
            // a message about a token far from the mistake.
            analysis.diagnostics = sqldiag::remote_hints(&authored.unwrap_or_default());
            return Ok(analysis);
        }
        if authored.is_none() && component.starts_with("src.") {
            analysis.note = Some(format!("{component} has no SQL to check"));
            return Ok(analysis);
        }

        let stages = compile_pipeline_sql(doc)?;
        let stage = stages
            .iter()
            .find(|s| s.node_id == node_id)
            .ok_or_else(|| EngineError::Config(format!("no stage for node {node_id:?}")))?;
        // A sink's stage SQL is `COPY (...) TO 'file'`. Running it to find out
        // its columns would WRITE that file - here, against a zero-row stub, so
        // it would truncate the user's real output to nothing. The editor calls
        // this whenever a node is selected, which would make that data loss a
        // click away.
        //
        // Guarded here rather than in the caller: this is the code that holds
        // the loaded gun, and a sink has no output columns to describe anyway.
        if stage.kind == "sink" {
            analysis.note = Some(format!(
                "node {node_id:?} is a {} stage, which produces no relation to describe - and running it to find out would perform its writes",
                stage.kind
            ));
            return Ok(analysis);
        }
        // Defence in depth, because this function RUNS what it is handed and a
        // "view" is not automatically inert: a source view can carry an ATTACH
        // prelude that would dial a real database, and a prelude can INSTALL.
        // A transform compiles to exactly one CREATE OR REPLACE VIEW over its
        // upstream, so anything else is refused rather than executed to see
        // what it does.
        if !stage
            .sql
            .trim_start()
            .to_ascii_uppercase()
            .starts_with("CREATE OR REPLACE VIEW")
        {
            // Two different nodes reach here and they deserve different
            // answers: a Pure SQL node is an effect step by design, and being
            // told it "does not compile to a plain view" reads as a defect in
            // something the author configured deliberately.
            let pure = node
                .and_then(|n| n.data.properties.as_ref())
                .and_then(|p| p.get("pureSql"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            analysis.note = Some(match pure {
                true => format!(
                    "node {node_id:?} is a Pure SQL node: its statements run verbatim and may create, write or PRAGMA, so binding it to find its columns would perform those effects. That is what Pure SQL is for; it cannot also be checked without running."
                ),
                false => format!(
                    "node {node_id:?} does not compile to a plain view, so describing it would run something with effects. Only derived relations can be described this way."
                ),
            });
            return Ok(analysis);
        }
        // A wired input whose columns nobody gave gets no stub, and DuckDB then
        // says a table of that name does not exist: true of the stub database,
        // false of the pipeline. The editor sends only the inputs it knows, so
        // an SCD node read as broken until something had looked at its history.
        let mut unknown: Vec<&str> = Vec::new();
        for e in doc.edges.iter().filter(|e| e.target == node_id && plan::is_data_edge(e)) {
            let given = inputs.iter().any(|(name, _)| *name == e.source);
            if !given && !unknown.contains(&e.source.as_str()) {
                unknown.push(e.source.as_str());
            }
        }
        if !unknown.is_empty() {
            let names = unknown.iter().map(|u| format!("{u:?}")).collect::<Vec<_>>().join(", ");
            analysis.note = Some(format!(
                "node {node_id:?} reads {names}, whose columns are not known yet (declare or detect that \
                 input's schema), so it cannot be checked until they are"
            ));
            return Ok(analysis);
        }

        let mut sql = String::new();
        for (name, cols) in inputs {
            // A zero-row relation with the right column names and types. WHERE 1=0
            // keeps it empty while still binding, so the transform sees the shape
            // it would see at run time and none of the data.
            let projected: Vec<String> = cols
                .iter()
                .map(|c| {
                    format!(
                        "CAST(NULL AS {}) AS {}",
                        plan::data_type_to_duckdb_sql(&c.data_type),
                        plan::quote_ident(&c.name)
                    )
                })
                .collect();
            if projected.is_empty() {
                continue;
            }
            sql.push_str(&format!(
                "CREATE OR REPLACE VIEW {} AS SELECT {} WHERE 1=0;\n",
                plan::quote_ident(name),
                projected.join(", ")
            ));
            // #314: also under the upstream's ALIAS, when it has one. The
            // executor creates `"<alias>"` so raw SQL can say `FROM orders`
            // instead of `FROM node_3`; stubbing only the node ids meant that
            // SQL failed to bind here and the author was told their pipeline
            // "does not compile to a plain view" - about a node that compiles
            // and runs perfectly well.
            if let Some(alias) = doc
                .nodes
                .iter()
                .find(|n| &n.id == name)
                .and_then(|n| plan::node_sql_name(n.data.alias.as_deref(), name))
            {
                sql.push_str(&format!(
                    "CREATE OR REPLACE VIEW {} AS SELECT {} WHERE 1=0;
",
                    plan::quote_ident(alias),
                    projected.join(", ")
                ));
            }
        }
        sql.push_str(stage.sql.trim_end_matches(';'));
        sql.push_str(";\n");
        sql.push_str(&format!("DESCRIBE {};", plan::quote_ident(node_id)));

        match self.run(None, &sql, true) {
            Ok(out) => {
                let arrays = parse_json_arrays(&out);
                // The DESCRIBE is the last statement, so its rows are last.
                let described = arrays
                    .last()
                    .ok_or_else(|| EngineError::Query("no schema came back".into()))?;
                analysis.columns = described.iter().filter_map(parse_describe_row).collect();
                analysis.validated = true;
            }
            Err(EngineError::Query(stderr)) => {
                analysis.diagnostics = sqldiag::parse(&stderr)
                    .into_iter()
                    .map(|d| reposition(d, &sql, authored.as_deref()))
                    .collect();
                // Nothing came back, but DuckDB DID bind it and object, which
                // is a different thing from not having looked.
                analysis.validated = true;
                if analysis.diagnostics.is_empty() {
                    // A failure this build cannot parse. Saying nothing about
                    // it would report the node as clean.
                    analysis.diagnostics.push(sqldiag::Diagnostic {
                        kind: crate::error_category::categorize_error(&stderr).to_string(),
                        message: stderr,
                        line: None,
                        column: None,
                        candidates: Vec::new(),
                    });
                }
            }
            Err(other) => return Err(other),
        }
        Ok(analysis)
    }

    /// Run a single read-only SELECT and return its schema + up to `row_limit`
    /// rows in ONE DuckDB spawn. A lock-free read for dives: it does not take the
    /// run_lock or create a temp db (so it can run alongside a pipeline run), and
    /// it is not bound by PREVIEW_ROW_LIMIT. The SQL must be self-contained (read
    /// its source inline, e.g. read_parquet('...')).
    pub fn query(&self, sql: &str, row_limit: usize) -> Result<QueryResult, EngineError> {
        let s = sql.trim().trim_end_matches(';').trim();
        let combined = format!("DESCRIBE ({s}); SELECT * FROM ({s}) LIMIT {row_limit};");
        let out = self.run(None, &combined, true)?;
        let arrays = parse_json_arrays_checked(&out)
            .map_err(|(_, reason)| json_bridge_failure(&reason, &out))?;
        let columns = arrays
            .first()
            .map(|rows| rows.iter().filter_map(parse_describe_row).collect())
            .unwrap_or_default();
        let rows = arrays.get(1).cloned().unwrap_or_default();
        Ok(QueryResult { columns, rows })
    }

    /// Like [`Engine::query`] but opens `db` as the default catalog for the
    /// query (`duckdb <db> -json -c ...`), so the SQL can name the database's own
    /// tables (`SELECT * FROM t`, `duckdb_tables()`). Read-only: no run_lock, no
    /// temp db. Used to inspect a branch database file.
    pub fn query_db(&self, db: &Path, sql: &str, row_limit: usize) -> Result<QueryResult, EngineError> {
        let s = sql.trim().trim_end_matches(';').trim();
        let combined = format!("DESCRIBE ({s}); SELECT * FROM ({s}) LIMIT {row_limit};");
        let out = self.run(Some(db), &combined, true)?;
        let arrays = parse_json_arrays_checked(&out)
            .map_err(|(_, reason)| json_bridge_failure(&reason, &out))?;
        let columns = arrays
            .first()
            .map(|rows| rows.iter().filter_map(parse_describe_row).collect())
            .unwrap_or_default();
        let rows = arrays.get(1).cloned().unwrap_or_default();
        Ok(QueryResult { columns, rows })
    }
}

/// Removes the temp run database (and its WAL) when dropped, plus any
/// `<db>.*.parquet` temp files that single-consumer sources kept alive as lazy
/// read_parquet VIEWs for the duration of the run (src.adbc -> `<db>.adbc-*`,
/// network-DB sources -> `<db>.attsrc-*`, src.oracle -> `<db>.oraarrow-*`).
struct TempDbGuard(PathBuf);
impl Drop for TempDbGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        // The per-run spill directory under DUCKLE_TEMP_DIR, if one was made.
        // Named after this run's db file, so it cannot belong to another run.
        if let Ok(d) = std::env::var("DUCKLE_TEMP_DIR") {
            let d = d.trim();
            if !d.is_empty() {
                if let Some(name) = self.0.file_name() {
                    let _ = std::fs::remove_dir_all(std::path::Path::new(d).join(name));
                }
            }
        }
        let mut wal = self.0.clone().into_os_string();
        wal.push(".wal");
        let _ = std::fs::remove_file(PathBuf::from(wal));
        // Sweep this run's view parquets, all named "<db_file>.*.parquet" as a
        // sibling of the run db (keyed off the unique run db name so concurrent
        // runs never sweep each other's files).
        if let (Some(dir), Some(db_name)) = (
            self.0.parent(),
            self.0.file_name().map(|s| s.to_string_lossy().into_owned()),
        ) {
            let prefix = format!("{}.", db_name);
            if let Ok(entries) = std::fs::read_dir(dir) {
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if name.starts_with(&prefix) && name.ends_with(".parquet") {
                        let _ = std::fs::remove_file(entry.path());
                    }
                }
            }
        }
    }
}

/// Removes temp files a run named for itself, at the end of the run. For files
/// the `<db>.*.parquet` sweep above cannot see because their name is fixed
/// before the run db exists: the ctl.runjob handoff parquet is one.
struct TempFilesGuard(Vec<PathBuf>);
impl Drop for TempFilesGuard {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Removes the per-run marker / preview directory when the batched
/// executor returns. Failures here are ignored - leftover temp files
/// would only matter for disk pressure, and the OS temp dir gets
/// reaped on its own schedule.
struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn stage_kind_label(k: &plan::StageKind) -> &'static str {
    match k {
        plan::StageKind::Sink => "sink",
        plan::StageKind::View => "view",
    }
}

/// Whether a batched marker file has finished being written.
///
/// DuckDB's `COPY ... TO file` creates the output file EMPTY at the
/// start of the statement and writes the row only once the (possibly
/// slow) source query finishes - verified: counting a 2 M-row CSV view
/// leaves the marker at 0 bytes for hundreds of ms. The poll loop must
/// not consume a marker in that window, or it reads an empty file, gets
/// no count, and advances past the stage forever (the "0 rows written
/// despite RUN SUCCEEDED" bug). So we distinguish "not finished writing"
/// from "finished, and the count is legitimately null".
enum MarkerState {
    /// Missing, empty, partially written, or momentarily unreadable
    /// (DuckDB still holds the handle open). Caller must wait + retry.
    Pending,
    /// Fully written. Inner is the row count, or None for the count-less
    /// markers (ctl.switch / xf.assert; see execute_batched).
    Ready(Option<u64>),
}

/// Read the single-row NDJSON marker the batched executor emits at each
/// stage boundary. Returns [`MarkerState::Pending`] until the file is a
/// complete, parseable JSON object carrying `_duckle_r`.
fn read_marker(path: &Path) -> MarkerState {
    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(_) => return MarkerState::Pending,
    };
    let line = match content.lines().next() {
        Some(l) => l.trim(),
        None => return MarkerState::Pending,
    };
    if line.is_empty() {
        return MarkerState::Pending;
    }
    let v: JsonValue = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(_) => return MarkerState::Pending,
    };
    match v.get("_duckle_r") {
        None => MarkerState::Pending,
        Some(JsonValue::Null) => MarkerState::Ready(None),
        Some(x) => {
            MarkerState::Ready(x.as_u64().or_else(|| x.as_i64().map(|i| i.max(0) as u64)))
        }
    }
}

/// Post-exit wait: once the CLI has exited every marker is final, but
/// the last one may still be flushing to disk. Give it a bounded moment
/// to become readable rather than recording a spurious None.
fn wait_for_marker(path: &Path) -> MarkerState {
    for _ in 0..50 {
        if let MarkerState::Ready(r) = read_marker(path) {
            return MarkerState::Ready(r);
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    read_marker(path)
}

/// Promote every marker file `<i>.json` present on disk into a
/// StageFinished event + `NodeRunStatus` entry, advancing `completed`
/// past each one. Also emits StageStarted for the next stage after
/// each completion so the UI sees a continuous progress stream.
///
/// Free function (not a method or closure) so the borrow checker can
/// see we only touch the arguments we declare - on_event is `&mut dyn`
/// so the caller can pass a different closure each invocation.
fn drain_batched_markers(
    completed: &mut usize,
    stages: &[plan::Stage],
    marker_dir: &Path,
    stage_started_at: &mut [Instant],
    nodes: &mut std::collections::BTreeMap<String, NodeRunStatus>,
    on_event: &mut dyn FnMut(PipelineEvent),
    final_pass: bool,
) {
    while *completed < stages.len() {
        let marker = marker_dir.join(format!("{}.json", *completed));
        if !marker.exists() {
            break;
        }
        // Only consume a marker once DuckDB has finished writing it. An
        // existing-but-empty file means the COPY is still running: break
        // and let the caller poll again. After the CLI has exited
        // (final_pass) the file is final, so wait briefly for the last
        // flush instead of recording a spurious None.
        let rows = match read_marker(&marker) {
            MarkerState::Ready(r) => r,
            MarkerState::Pending if final_pass => match wait_for_marker(&marker) {
                MarkerState::Ready(r) => r,
                MarkerState::Pending => break,
            },
            MarkerState::Pending => break,
        };
        let finish = Instant::now();
        let elapsed = finish
            .duration_since(stage_started_at[*completed])
            .as_millis() as u64;
        let stage = &stages[*completed];
        // NULL marker on a sink means the batch skipped its COUNT(*) because
        // an earlier stage had already counted the same relation. Stages
        // drain in order, so that count is in `nodes` now.
        let rows = match rows {
            None if matches!(stage.kind, plan::StageKind::Sink) => stage
                .from
                .as_deref()
                .and_then(|f| nodes.get(f))
                .and_then(|n| n.rows),
            other => other,
        };
        let kind = stage_kind_label(&stage.kind);
        nodes.insert(
            stage.node_id.clone(),
            NodeRunStatus {
                status: "ok".into(),
                kind: Some(kind.into()),
                component: Some(stage.component_id.clone()),
                note: None,
                rows,
                duration_ms: Some(elapsed),
                error: None,
                category: None,
                sql: None,
            },
        );
        on_event(PipelineEvent::StageFinished {
            node_id: stage.node_id.clone(),
            kind: kind.into(),
            status: "ok".into(),
            rows,
            duration_ms: elapsed,
            error: None,
            sql: None,
        });
        // A view whose rows this sink wrote had its own COUNT(*) skipped, so it
        // reported "ok" with no figure. The sink has just counted the file it
        // wrote, which is the same set of rows. Fill it in and re-announce the
        // stage: the canvas keys nodes by id, so this replaces the blank.
        let backfill = match (&stage.kind, stage.from.as_deref(), rows) {
            (plan::StageKind::Sink, Some(from), Some(r)) => match nodes.get_mut(from) {
                Some(up) if up.rows.is_none() => {
                    up.rows = Some(r);
                    Some((
                        from.to_string(),
                        up.kind.clone().unwrap_or_else(|| "transform".into()),
                        up.duration_ms.unwrap_or(0),
                        r,
                    ))
                }
                _ => None,
            },
            _ => None,
        };
        if let Some((node_id, kind, duration_ms, r)) = backfill {
            on_event(PipelineEvent::StageFinished {
                node_id,
                kind,
                status: "ok".into(),
                rows: Some(r),
                duration_ms,
                error: None,
                sql: None,
            });
        }
        *completed += 1;
        if *completed < stages.len() {
            stage_started_at[*completed] = finish;
            let next = &stages[*completed];
            on_event(PipelineEvent::StageStarted {
                node_id: next.node_id.clone(),
                label: next.label.clone(),
                kind: stage_kind_label(&next.kind).into(),
            });
        }
    }
}

/// Error returned when a paginated source stops at its `maxPages` cap
/// while more data is still available upstream. `maxPages` is a runaway
/// safety net, not a hard maximum, so hitting it means the result was
/// truncated - surface that loudly instead of reporting a partial pull
/// as success (silent data loss).
fn pagination_capped_err(component: &str, fetched: usize, max_pages: u64) -> EngineError {
    EngineError::Query(format!(
        "{}: reached the maxPages={} page limit after {} row(s); more data may remain upstream. \
         Raise the 'maxPages' property to pull the complete result set (maxPages is a runaway \
         safety cap, not a hard maximum).",
        component, max_pages, fetched
    ))
}

/// Read an NDJSON file (one JSON object per line) emitted by DuckDB's
/// `COPY ... TO 'x.json' (FORMAT 'json', ARRAY false)`. Used by the
/// batched executor to read back per-stage previews + schema.
fn read_ndjson(path: &Path) -> Vec<JsonValue> {
    let content = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(_) => return Vec::new(),
    };
    content
        .lines()
        .filter_map(|l| {
            let l = l.trim();
            if l.is_empty() {
                None
            } else {
                serde_json::from_str(l).ok()
            }
        })
        .collect()
}

/// Per-process counter making each run's temp DB path unique even when
/// the wall clock does not advance between runs.
static RUN_SEQ: AtomicU64 = AtomicU64::new(0);

fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

/// Best-effort: create the parent directory of every local file sink's output
/// before the run. Neither DuckDB's `COPY ... TO` nor `ATTACH` creates
/// intermediate directories, so a timestamped path like `exports/${date}/out.csv`
/// (already resolved by [`context::apply_time_builtins`]) or a fresh
/// `out/warehouse.duckdb` would otherwise fail the first time the folder is
/// needed. Considers `snk.*` nodes; the output file lives in `path` for the
/// COPY-to-file sinks and in `database` for the file-backed DB sinks
/// (snk.duckdb / snk.sqlite). Skips cloud URIs (anything containing `://`) and
/// values with no parent directory (a bare server DB name like `mydb`, or
/// `:memory:`). Errors are ignored - the COPY / ATTACH surfaces the real one if
/// the directory still can't be made.
fn ensure_local_sink_dirs(doc: &PipelineDoc) {
    for node in &doc.nodes {
        let is_sink = node
            .data
            .component_id
            .as_deref()
            .map(|c| c.starts_with("snk."))
            .unwrap_or(false);
        if !is_sink {
            continue;
        }
        let props = match node.data.properties.as_ref() {
            Some(p) => p,
            None => continue,
        };
        for key in ["path", "database"] {
            let target = match props.get(key).and_then(|v| v.as_str()).map(str::trim) {
                Some(p) if !p.is_empty() && !p.contains("://") => p,
                _ => continue,
            };
            if let Some(parent) = Path::new(target).parent() {
                if !parent.as_os_str().is_empty() {
                    let _ = std::fs::create_dir_all(parent);
                }
            }
        }
    }
}

/// Parse an RFC 5988 Link header and return the URL of the rel="next"
/// entry, if present. Format example:
///   Link: <https://api.example.com/items?page=2>; rel="next", <...>; rel="prev"
fn parse_link_next(header: &str) -> Option<String> {
    for part in header.split(',') {
        let p = part.trim();
        if !p.starts_with('<') {
            continue;
        }
        let close = match p.find('>') {
            Some(i) => i,
            None => continue,
        };
        let url = &p[1..close];
        let rest = &p[close + 1..];
        // Each parameter is `name=value`, separated by ';'. RFC 8288 allows
        // whitespace around '=' (`rel = "next"`), an optional quoted value,
        // and multiple space-separated rel values (`rel="prefetch next"`),
        // so match a whitespace-delimited "next" token rather than a raw
        // substring - the old check missed those forms and could also have
        // false-matched an unquoted `rel=nextpage`.
        for param in rest.split(';') {
            let Some((name, value)) = param.split_once('=') else {
                continue;
            };
            if !name.trim().eq_ignore_ascii_case("rel") {
                continue;
            }
            let value = value.trim().trim_matches('"');
            if value.split_whitespace().any(|tok| tok.eq_ignore_ascii_case("next")) {
                return Some(url.to_string());
            }
        }
    }
    None
}

/// URL-encode a string for use as a query parameter value.
/// Conservative escaping: alphanumerics + safe characters pass
/// through; everything else gets %XX. Avoids pulling in the `url`
/// crate just for this.
fn urlencode_simple(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for byte in s.as_bytes() {
        let c = *byte as char;
        if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~') {
            out.push(c);
        } else {
            out.push_str(&format!("%{:02X}", byte));
        }
    }
    out
}

/// Materialize a Vec<JsonValue> of row objects as a DuckDB table.
/// Variant of materialize_arrayrows_as_table for sources whose
/// response is already object-shaped (no column zipping needed).
/// ctl.file: perform one typed filesystem operation.
///
/// `move` is a rename first and a copy-then-remove second, because a rename
/// across volumes fails and staging a file between a landing area and a
/// working area routinely crosses one.
///
/// A missing source is reported rather than raised unless `fail_on_error` is
/// set: staging is usually housekeeping, and a job that has nothing to move
/// has not gone wrong.
fn run_file_op(spec: &FileOpSpec) -> Result<String, EngineError> {
    use std::path::Path as P;
    let src = P::new(&spec.source);
    let dst = P::new(&spec.destination);

    let outcome: Result<String, String> = (|| {
        if spec.op != "delete" && !src.exists() {
            return Err(format!("source does not exist: {}", spec.source));
        }
        match spec.op.as_str() {
            "delete" => {
                if !src.exists() {
                    return Ok(format!("nothing to delete at {}", spec.source));
                }
                std::fs::remove_file(src)
                    .map(|_| format!("deleted {}", spec.source))
                    .map_err(|e| format!("delete {}: {}", spec.source, e))
            }
            "archive" => {
                // Zip the source into the destination. Retiring a processed file
                // into an archive is the last step of a great many batch jobs,
                // and doing it with a shell command means one pipeline per
                // platform.
                //
                // The same guard the copy/move arm applies. It used to live only
                // there, and File::create below TRUNCATES, so archiving over an
                // existing archive destroyed it however the Overwrite box was
                // set - against FileOpSpec.overwrite's own documented meaning,
                // "Off means an existing file is an error".
                if dst.exists() && !spec.overwrite {
                    return Err(format!("destination exists: {}", spec.destination));
                }
                if let Some(parent) = dst.parent() {
                    if !parent.as_os_str().is_empty() && !parent.exists() {
                        std::fs::create_dir_all(parent)
                            .map_err(|e| format!("create {}: {}", parent.display(), e))?;
                    }
                }
                let f = std::fs::File::create(dst)
                    .map_err(|e| format!("create {}: {}", spec.destination, e))?;
                let mut zip = zip::ZipWriter::new(f);
                let name = src
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_else(|| "file".into());
                let opts: zip::write::FileOptions<()> = zip::write::FileOptions::default()
                    .compression_method(zip::CompressionMethod::Deflated);
                zip.start_file(name, opts)
                    .map_err(|e| format!("zip entry: {}", e))?;
                let bytes = std::fs::read(src)
                    .map_err(|e| format!("read {}: {}", spec.source, e))?;
                use std::io::Write;
                zip.write_all(&bytes)
                    .map_err(|e| format!("zip write: {}", e))?;
                zip.finish().map_err(|e| format!("zip finish: {}", e))?;
                Ok(format!("archived {} bytes to {}", bytes.len(), spec.destination))
            }
            op => {
                if dst.exists() && !spec.overwrite {
                    return Err(format!("destination exists: {}", spec.destination));
                }
                if let Some(parent) = dst.parent() {
                    if !parent.as_os_str().is_empty() && !parent.exists() {
                        std::fs::create_dir_all(parent)
                            .map_err(|e| format!("create {}: {}", parent.display(), e))?;
                    }
                }
                // Windows will not rename over an existing file, so clear it
                // first when overwriting was asked for.
                if dst.exists() && spec.overwrite {
                    let _ = std::fs::remove_file(dst);
                }
                if op == "move" {
                    if std::fs::rename(src, dst).is_ok() {
                        return Ok(format!("moved to {}", spec.destination));
                    }
                    // Cross-volume rename fails; fall back to copy and remove.
                    std::fs::copy(src, dst)
                        .map_err(|e| format!("copy {}: {}", spec.source, e))?;
                    std::fs::remove_file(src)
                        .map_err(|e| format!("remove {}: {}", spec.source, e))?;
                    Ok(format!("moved to {} (across volumes)", spec.destination))
                } else {
                    std::fs::copy(src, dst)
                        .map(|n| format!("copied {} bytes to {}", n, spec.destination))
                        .map_err(|e| format!("copy {}: {}", spec.source, e))
                }
            }
        }
    })();

    match outcome {
        Ok(msg) => Ok(msg),
        Err(e) if spec.fail_on_error => Err(EngineError::Query(format!("ctl.file: {}", e))),
        Err(e) => Ok(format!("ctl.file: {} (continuing, failOnError is off)", e)),
    }
}

/// The shape src.runevents always produces, so a clean run still binds.
fn run_events_columns() -> Vec<Column> {
    use duckle_metadata::DataType;
    let text = |n: &str| Column {
        tags: Vec::new(),
        name: n.to_string(),
        data_type: DataType::String,
        nullable: true,
        primary_key: None,
        format: None,
    };
    let mut cols: Vec<Column> = ["node_id", "kind", "status", "message", "category"]
        .iter()
        .map(|n| text(n))
        .collect();
    cols.push(Column {
        tags: Vec::new(),
        name: "duration_ms".to_string(),
        data_type: DataType::Int64,
        nullable: true,
        primary_key: None,
        format: None,
    });
    cols
}

fn materialize_jsonobjects_as_table(
    bin: &Path,
    db: &Path,
    node_id: &str,
    rows: &[JsonValue],
) -> Result<(), EngineError> {
    materialize_jsonobjects_as_table_typed(bin, db, node_id, rows, None)
}

/// Like `materialize_jsonobjects_as_table`, but carries the node's declared
/// schema so an EMPTY `rows` slice produces a typed 0-row relation with the
/// real columns instead of a single `json` column (issue #170). `None` schema
/// -> an empty result is a clear source-level error rather than a misleading
/// binder error on the next node.
fn materialize_jsonobjects_as_table_typed(
    bin: &Path,
    db: &Path,
    node_id: &str,
    rows: &[JsonValue],
    empty_schema: Option<&[duckle_metadata::Column]>,
) -> Result<(), EngineError> {
    // Bulk-Vec path. Most REST connectors collect a bounded response
    // (a single API call's worth of rows) and hand it in here. For
    // sources that pull millions of rows from a database, use
    // JsonLinesWriter directly so the rows never collect in RAM.
    let mut writer = JsonLinesWriter::open_with_schema(node_id, empty_schema.map(|s| s.to_vec()))?;
    for row in rows {
        writer.write_row(row)?;
    }
    writer.finalize_into_table(bin, db, node_id)
}

/// Materialize an EMPTY result set (0 rows) for a node that streamed no rows
/// through a JsonLinesWriter. With a declared schema, creates a typed 0-row
/// relation so downstream SQL binds the real columns; without one, returns a
/// clear source-level error instead of the misleading single-`json` column
/// read_json_auto produces over an empty file (issue #170).
fn materialize_empty_result(
    bin: &Path,
    db: &Path,
    node_id: &str,
    schema: Option<&[duckle_metadata::Column]>,
) -> Result<(), EngineError> {
    match schema {
        Some(cols) if !cols.is_empty() => {
            let select_list = cols
                .iter()
                .map(|c| {
                    format!(
                        "NULL::{} AS {}",
                        plan::data_type_to_duckdb_sql(&c.data_type),
                        plan::quote_ident(&c.name)
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "CREATE OR REPLACE TABLE {} AS SELECT {} LIMIT 0",
                plan::quote_ident(node_id),
                select_list
            );
            apply_duckdb_sql(bin, db, &sql)
        }
        _ => Err(EngineError::Query(format!(
            "{}: query returned 0 records and no schema is declared to type an empty result",
            node_id
        ))),
    }
}

/// Materialize an empty (0-row) table shaped exactly like `from_view`, for a
/// transform whose upstream produced no rows. Preserves the upstream columns so
/// downstream SQL still binds, instead of erroring or emitting a single `json`
/// column (issue #170).
fn materialize_empty_like_view(
    bin: &Path,
    db: &Path,
    node_id: &str,
    from_view: &str,
) -> Result<(), EngineError> {
    let sql = format!(
        "CREATE OR REPLACE TABLE {} AS SELECT * FROM {} LIMIT 0",
        plan::quote_ident(node_id),
        plan::quote_ident(from_view)
    );
    apply_duckdb_sql(bin, db, &sql)
}

/// Streaming NDJSON writer used by source loops that don't want to
/// hold every fetched row in memory at once. A 1 M-row x 37-col
/// Oracle pull through the Vec path peaks at ~30 GB resident set;
/// through this writer it's O(64 KiB) regardless of row count.
///
/// Usage:
///   let mut w = JsonLinesWriter::open(&spec.node_id)?;
///   for row in cursor { w.write_row(&row_as_json)?; }
///   w.finalize_into_table(db, &spec.node_id)?;
pub(crate) struct JsonLinesWriter {
    writer: std::io::BufWriter<std::fs::File>,
    /// The NDJSON path, held by a guard so that abandoning the writer takes the
    /// file with it. Only the two finalizers used to remove it, and there are a
    /// dozen `?`s between `open` and either of them - an HTTP error mid-page,
    /// `onError: fail`, a cancelled run - each of which left a file on the temp
    /// volume that nothing would ever collect.
    tmp: TempJson,
    /// Rows written so far. When 0 at finalize time the NDJSON file is empty and
    /// read_json_auto would type the node as a single `json` column, breaking
    /// every downstream column reference; the finalizer builds a typed 0-row
    /// relation from `empty_schema` (or errors clearly) instead (issue #170).
    rows_written: usize,
    /// The node's declared output columns, used ONLY to type an empty result.
    /// None -> an empty result is a clear source-level error rather than a
    /// misleading single-`json` column.
    empty_schema: Option<Vec<duckle_metadata::Column>>,
    /// #283: convert to Parquet every N rows instead of growing one NDJSON file
    /// to the size of the whole result.
    spill: Option<Spill>,
}

/// Bounded materialization: roll the NDJSON to a compressed Parquet part every
/// `every` rows, and read the parts back as one relation at the end.
///
/// #283: a streaming parser is out-of-core in RAM, but writing every parsed row
/// to one NDJSON file puts the whole result on the temp volume - and NDJSON
/// repeats every property name on every row, so a 30 GB compressed XML source
/// can produce hundreds of gigabytes of intermediate. Rolling to Parquet keeps
/// the uncompressed text bounded by one part and stores the rest columnar.
/// A path as DuckDB SQL wants it: forward slashes, quotes doubled.
fn sql_path(p: &std::path::Path) -> String {
    p.display().to_string().replace('\\', "/").replace('\'', "''")
}

/// Owns the writer's NDJSON: removed when the writer goes out of scope, by any
/// route. The finalizers already removed it on their way out and still do - the
/// removals are `let _ =` and a second one is a no-op - so this only adds the
/// paths that had no owner before.
struct TempJson {
    path: PathBuf,
}

impl Drop for TempJson {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        // `roll_part` parks the handle on a `.rolling` file while DuckDB reads
        // the NDJSON, and removes it once the part is written. A part that
        // fails to convert returns before that, leaving the empty file behind.
        let _ = std::fs::remove_file(self.path.with_extension("rolling"));
    }
}

pub(crate) struct Spill {
    bin: PathBuf,
    db: PathBuf,
    /// The declared columns, so each part is typed as it is written rather than
    /// inferred per part - two parts inferring different types for one column
    /// is a union error at the end, and the declared schema is what makes this
    /// path available in the first place.
    columns_spec: String,
    every: usize,
    dir: PathBuf,
    parts: usize,
    rows_in_part: usize,
}

impl Drop for Spill {
    fn drop(&mut self) {
        // The parts are sized for the whole result - that is the point of
        // rolling them - so a writer abandoned mid-stream leaves behind exactly
        // the directory this path exists to avoid writing. `finalize_typed`
        // used to be the only remover, and it is not reached on any error path.
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl JsonLinesWriter {
    pub(crate) fn open(node_id: &str) -> Result<Self, EngineError> {
        Self::open_with_schema(node_id, None)
    }

    /// Like `open`, but carries the node's declared schema so an EMPTY result
    /// set materializes as a typed 0-row relation with the real columns instead
    /// of a single `json` column (issue #170).
    pub(crate) fn open_with_schema(
        node_id: &str,
        empty_schema: Option<Vec<duckle_metadata::Column>>,
    ) -> Result<Self, EngineError> {
        let path = unique_rest_tmp_path(node_id);
        let file = std::fs::File::create(&path)
            .map_err(|e| EngineError::Query(format!("rest source: create tmp file: {}", e)))?;
        Ok(Self {
            writer: std::io::BufWriter::with_capacity(64 * 1024, file),
            tmp: TempJson { path },
            rows_written: 0,
            empty_schema,
            spill: None,
        })
    }

    /// Turn on bounded materialization (#283).
    ///
    /// Only available with a declared schema, because each part has to be typed
    /// as it is written: two parts inferring different types for the same column
    /// would fail to union at the end, and inference per part is exactly where
    /// that happens.
    pub(crate) fn spilling_every(
        mut self,
        bin: &Path,
        db: &Path,
        columns_spec: &str,
        every: usize,
    ) -> Result<Self, EngineError> {
        let dir = self.tmp.path.with_extension("parts");
        std::fs::create_dir_all(&dir)
            .map_err(|e| EngineError::Query(format!("spill: create {}: {e}", dir.display())))?;
        self.spill = Some(Spill {
            bin: bin.to_path_buf(),
            db: db.to_path_buf(),
            columns_spec: columns_spec.to_string(),
            every: every.max(1),
            dir,
            parts: 0,
            rows_in_part: 0,
        });
        Ok(self)
    }

    /// Close the current NDJSON, convert it to a Parquet part, and start a new
    /// one. DuckDB does the conversion, so there is no second JSON reader here
    /// to disagree with the one that reads the parts back.
    fn roll_part(&mut self) -> Result<(), EngineError> {
        use std::io::Write;
        let Some(spill) = self.spill.as_mut() else {
            return Ok(());
        };
        if spill.rows_in_part == 0 {
            return Ok(());
        }
        self.writer
            .flush()
            .map_err(|e| EngineError::Query(format!("spill: flush: {e}")))?;
        // Reopen onto a fresh file after the conversion; the handle has to be
        // closed first because DuckDB reads the same path.
        let empty = std::fs::File::create(self.tmp.path.with_extension("rolling"))
            .map_err(|e| EngineError::Query(format!("spill: create: {e}")))?;
        let old = std::mem::replace(
            &mut self.writer,
            std::io::BufWriter::with_capacity(64 * 1024, empty),
        );
        drop(old);

        let part = spill.dir.join(format!("part-{:06}.parquet", spill.parts));
        let sql = format!(
            "COPY (SELECT * FROM read_json('{}', format='newline_delimited', columns={{{}}})) TO '{}' (FORMAT PARQUET, COMPRESSION ZSTD)",
            sql_path(&self.tmp.path),
            spill.columns_spec,
            sql_path(&part),
        );
        apply_duckdb_sql(&spill.bin, &spill.db, &sql)?;
        spill.parts += 1;
        spill.rows_in_part = 0;

        // The NDJSON for this part is now redundant, and removing it here is
        // what bounds the temp volume to one part rather than the whole result.
        let _ = std::fs::remove_file(&self.tmp.path);
        let fresh = std::fs::File::create(&self.tmp.path)
            .map_err(|e| EngineError::Query(format!("spill: reopen: {e}")))?;
        let rolling = std::mem::replace(
            &mut self.writer,
            std::io::BufWriter::with_capacity(64 * 1024, fresh),
        );
        drop(rolling);
        let _ = std::fs::remove_file(self.tmp.path.with_extension("rolling"));
        Ok(())
    }

    pub(crate) fn write_row(&mut self, row: &JsonValue) -> Result<(), EngineError> {
        use std::io::Write;
        serde_json::to_writer(&mut self.writer, row)
            .map_err(|e| EngineError::Query(format!("rest source: JSON encode: {}", e)))?;
        self.writer
            .write_all(b"\n")
            .map_err(|e| EngineError::Query(format!("rest source: write tmp file: {}", e)))?;
        self.rows_written += 1;
        if let Some(spill) = self.spill.as_mut() {
            spill.rows_in_part += 1;
            if spill.rows_in_part >= spill.every {
                self.roll_part()?;
            }
        }
        Ok(())
    }

    pub(crate) fn finalize_into_table(
        mut self,
        bin: &Path,
        db: &Path,
        node_id: &str,
    ) -> Result<(), EngineError> {
        use std::io::Write;
        self.writer
            .flush()
            .map_err(|e| EngineError::Query(format!("rest source: flush tmp file: {}", e)))?;
        // Drop the buffer (closes file handle) before DuckDB reads it.
        drop(self.writer);
        // Empty result set (issue #170): the NDJSON file has no rows, so
        // read_json_auto would type the node as a single `json` column and every
        // downstream column reference would fail with a confusing binder error.
        // Instead build a typed 0-row relation from the node's declared schema,
        // or fail with a clear source-level message when none exists.
        if self.rows_written == 0 {
            let r = materialize_empty_result(bin, db, node_id, self.empty_schema.as_deref());
            let _ = std::fs::remove_file(&self.tmp.path);
            return r;
        }
        // sample_size=-1 makes read_json_auto scan every row for type
        // inference instead of only the first ~20480. Without it, a column
        // that is null across the sample window (typed JSON, then recovered by
        // the #140 ALTER below) or whose first conflicting value appears past
        // the window (which HARD-ABORTS the whole load) mis-detects; scanning
        // all rows types late-null columns as VARCHAR directly and never
        // aborts on a late type conflict. The pass is over an already-on-disk
        // local NDJSON, so the cost is a linear read (issue #141 follow-up).
        let sql = format!(
            "CREATE OR REPLACE TABLE {} AS SELECT * FROM read_json_auto('{}', format='newline_delimited', sample_size=-1)",
            plan::quote_ident(node_id),
            self.tmp.path
                .display()
                .to_string()
                .replace('\\', "/")
                .replace('\'', "''")
        );
        let r = apply_duckdb_sql(bin, db, &sql);
        // #140: read_json_auto assigns DuckDB's JSON logical type to any column
        // whose NDJSON values mix scalar kinds across rows (a string in one row,
        // a number in another). A JSON column keeps string values quoted
        // ("hello", not hello), so writing the table on to Parquet / another
        // sink leaks literal double-quotes into the text. Coerce every such
        // column back to VARCHAR, unwrapping the JSON root (`->> '$'`) so the
        // stored text matches the source. No-op when nothing was typed as JSON.
        if r.is_ok() {
            let json_cols = duckdb_query_json(
                bin,
                db,
                &format!(
                    "SELECT name FROM pragma_table_info('{}') WHERE type = 'JSON'",
                    node_id.replace('\'', "''")
                ),
            );
            let alters: Vec<String> = json_cols
                .iter()
                .filter_map(|v| v.get("name").and_then(|n| n.as_str()))
                .map(|c| {
                    let q = plan::quote_ident(c);
                    format!(
                        "ALTER TABLE {t} ALTER {q} TYPE VARCHAR USING ({q} ->> '$');",
                        t = plan::quote_ident(node_id),
                        q = q
                    )
                })
                .collect();
            if !alters.is_empty() {
                let _ = apply_duckdb_sql(bin, db, &alters.join(" "));
            }
        }
        // Clean up the temp NDJSON file whether the load succeeded or failed
        // (DuckDB has already read it by now); otherwise duckle-rest-*.json
        // accumulate in the temp dir forever.
        let _ = std::fs::remove_file(&self.tmp.path);
        r
    }

    /// Like finalize_into_table, but reads every JSON field as VARCHAR and
    /// projects through a caller-supplied SELECT list, so the caller can apply
    /// exact per-column casts. Used by the Snowflake source, whose cells are
    /// all JSON strings that must be cast to their real types (TIMESTAMP /
    /// DATE / DECIMAL ...) rather than left to read_json_auto's inference.
    /// `columns_spec` is the body of read_json's `columns={...}` map (no
    /// braces); `select_list` is the projection (e.g. `expr AS "name", ...`).
    pub(crate) fn finalize_typed(
        mut self,
        bin: &Path,
        db: &Path,
        node_id: &str,
        columns_spec: &str,
        select_list: &str,
    ) -> Result<usize, EngineError> {
        use std::io::Write;
        // Whatever is still in the current NDJSON becomes the last part.
        self.roll_part()?;
        self.writer
            .flush()
            .map_err(|e| EngineError::Query(format!("rest source: flush tmp file: {}", e)))?;
        drop(self.writer);
        let path = self
            .tmp
            .path
            .display()
            .to_string()
            .replace('\\', "/")
            .replace('\'', "''");
        // #283: with spilling on, the rows are already in Parquet parts and the
        // NDJSON only ever held the tail. Reading the parts back is one relation
        // either way, so nothing downstream can tell the difference.
        let sql = if let Some(spill) = self.spill.as_ref() {
            format!(
                "CREATE OR REPLACE TABLE {} AS SELECT {} FROM read_parquet('{}')",
                plan::quote_ident(node_id),
                select_list,
                sql_path(&spill.dir.join("part-*.parquet")),
            )
        } else {
            format!(
                "CREATE OR REPLACE TABLE {} AS SELECT {} FROM read_json('{}', format='newline_delimited', columns={{{}}})",
                plan::quote_ident(node_id),
                select_list,
                path,
                columns_spec,
            )
        };
        let r = apply_duckdb_sql(bin, db, &sql);
        let parts = self.spill.as_ref().map(|s| s.parts).unwrap_or(0);
        // Every part is redundant once the relation exists, and the parts
        // directory is removed as this writer drops - on this path and on every
        // error path, which is why `Spill` owns it rather than this function.
        // Remove the temp NDJSON regardless of the load result; otherwise
        // duckle-rest-*.json accumulate in the temp dir forever (mirrors
        // finalize_into_table). With spilling on it only ever held the tail.
        let _ = std::fs::remove_file(&self.tmp.path);
        r.map(|()| parts)
    }
}

#[cfg(test)]
mod jsonlines_cleanup_tests {
    use super::JsonLinesWriter;
    use std::path::Path;

    /// A writer that is never finalized still owns files on the temp volume.
    /// Thirteen call sites open one, and between `open` and `finalize` sit the
    /// request, the pagination loop and every `?` in them: a 404 on page two,
    /// `onError: fail`, a cancelled run. Each of those used to leave the NDJSON
    /// behind for good - nothing else knows the name, and no sweep matches it.
    #[test]
    fn an_abandoned_writer_takes_its_ndjson_with_it() {
        let mut w = JsonLinesWriter::open("cleanup_abandoned").unwrap();
        let path = w.tmp.path.clone();
        w.write_row(&serde_json::json!({ "a": 1 })).unwrap();
        assert!(path.exists(), "the writer creates its NDJSON at open");
        drop(w); // the error path: no finalize
        assert!(
            !path.exists(),
            "abandoned NDJSON left behind: {}",
            path.display()
        );
    }

    /// And with spilling on it owns a directory of Parquet parts sized for the
    /// whole result - the very thing spilling exists to keep off the temp
    /// volume. `finalize_typed` removed it; no error path reaches that.
    #[test]
    fn an_abandoned_spilling_writer_takes_its_parts_with_it() {
        let w = JsonLinesWriter::open("cleanup_spill")
            .unwrap()
            .spilling_every(
                Path::new("duckdb"),
                Path::new("unused.duckdb"),
                "a: 'BIGINT'",
                1_000_000,
            )
            .unwrap();
        let dir = w.spill.as_ref().unwrap().dir.clone();
        assert!(dir.exists(), "spilling creates the parts directory at open");
        drop(w);
        assert!(
            !dir.exists(),
            "abandoned spill directory left behind: {}",
            dir.display()
        );
    }
}

/// Unique temp path for a REST/Snowflake/Databricks source's
/// materialization. Includes node_id + process id + nanoseconds +
/// thread id so cargo test's parallel runs can't clobber each
/// other when two tests reuse the same node_id.
fn unique_rest_tmp_path(node_id: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let tid = format!("{:?}", std::thread::current().id())
        .replace(|c: char| !c.is_ascii_alphanumeric(), "");
    std::env::temp_dir().join(format!(
        "duckle-rest-{}-{}-{}-{}.json",
        node_id,
        std::process::id(),
        nanos,
        tid,
    ))
}

/// Column-zip a batch of positional array-rows into an NDJSON writer (one
/// `{col: cell}` object per row, cells aligned by index). Shared by the
/// streaming src.snowflake / src.databricks sources: the caller opens one
/// JsonLinesWriter, streams each partition / chunk through this as it arrives
/// (so the whole result set never lives in RAM at once), then finalizes via
/// finalize_into_table (Databricks) or finalize_typed (Snowflake). A cell
/// beyond the column list, or a non-array row, yields NULL - identical to the
/// prior collect-then-materialize behavior, and column order is the cols order.
pub(crate) fn write_arrayrows_to(
    writer: &mut JsonLinesWriter,
    cols: &[String],
    rows: &[JsonValue],
) -> Result<(), EngineError> {
    for row in rows {
        let arr = row.as_array();
        let mut obj = serde_json::Map::new();
        for (i, name) in cols.iter().enumerate() {
            let v = arr
                .and_then(|a| a.get(i))
                .cloned()
                .unwrap_or(JsonValue::Null);
            obj.insert(name.clone(), v);
        }
        writer.write_row(&JsonValue::Object(obj))?;
    }
    Ok(())
}

/// Run a single SQL statement against `db` using the engine's own DuckDB
/// binary. `bin` is threaded down from `&self.bin` so this never depends on
/// the DUCKLE_DUCKDB_BIN environment variable being set - the engine can be
/// constructed with a valid binary and still materialize results even when
/// the process env is empty (tests, embedded hosts).
pub(crate) fn apply_duckdb_sql(bin: &Path, db: &Path, sql: &str) -> Result<(), EngineError> {
    use std::process::Command;
    // The third CLI entry point, reached from the connectors and the output
    // cache. Same reason as the other two.
    crate::policy::refuse_unsafe_sql(sql).map_err(EngineError::Query)?;
    let mut cmd = Command::new(bin);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    cmd.arg(db.to_string_lossy().to_string());
    // Open the throwaway run-db at v1.5.0, same as run() / execute_batched:
    // a connector source (src.rest etc) materializes its table through this
    // helper BEFORE any other stage, so it is often the process that CREATES
    // the run-db file. -storage-version only takes effect at file creation, so
    // omitting it here locks the file to the pre-1.5.0 default and every later
    // stage silently drops GEOMETRY CRS - which made a REST/JSON source -> ESRI
    // Shapefile emit no .prj while an identical CSV source (whose first process
    // is the v1.5.0 batched executor) did (issue #163, follow-up to #150).
    cmd.arg("-storage-version").arg("v1.5.0");
    // -no-init: ignore ~/.duckdbrc so a user init file cannot pollute output.
    cmd.arg("-no-init");
    // Agent mode off, as in run(): no output mode is passed here either.
    cmd.env("DUCKDB_AGENT_MODE", "0");
    if allow_unsigned_extensions() {
        cmd.arg("-unsigned");
    }
    let output = cmd
        .arg("-c")
        .arg(sql)
        .output()
        .map_err(|e| EngineError::Query(format!("duckdb CLI: {}", e)))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).to_string();
        // Named for the helper, not for one of its callers. This started as the
        // rest source's own materialize and now has nine callers - an artifact
        // list, a spill, the output cache, the finalizers - so saying "rest
        // source" sent anyone reading a failed cache restore to the wrong node.
        return Err(EngineError::Query(format!(
            "duckdb statement failed: {}",
            stderr.chars().take(500).collect::<String>()
        )));
    }
    Ok(())
}

/// #143: opt-in gate to allow loading UNSIGNED / community DuckDB extensions
/// (e.g. a custom `quack` build). DuckDB refuses unsigned extensions unless the
/// CLI is started with `-unsigned`. `allow_unsigned_extensions` is a startup-only
/// option and cannot be changed with `SET` once the database is running, so it
/// has to be a process argument, not SQL. Default OFF preserves the signed-only
/// security posture; set DUCKLE_ALLOW_UNSIGNED_EXTENSIONS=1 (or true/yes/on).
fn allow_unsigned_extensions() -> bool {
    let asked = std::env::var("DUCKLE_ALLOW_UNSIGNED_EXTENSIONS")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    if !asked {
        return false;
    }
    // #285: `extensions.allowUnsigned: false` can WITHHOLD this; it can never
    // grant it. An environment variable is set by whoever launches the run, so
    // on its own it is not a boundary - the policy file lives outside the
    // workspace precisely so that what writes pipelines cannot reach it.
    //
    // Only reached when someone actually asked for unsigned extensions, so the
    // default path never touches the disk. A policy that cannot be read means
    // no `-unsigned`, which is the safe direction.
    let ws = std::env::var("DUCKLE_WORKSPACE")
        .ok()
        .filter(|w| !w.is_empty())
        .map(std::path::PathBuf::from);
    policy::load(ws.as_deref())
        .map(|p| p.allow_unsigned_extensions)
        .unwrap_or(false)
}

/// #366: a ctl.die message with its placeholders filled.
///
/// `{rows}` is the input's row count, as it always was; `{name}` is that
/// column of `first`, the first offending row, so the message can say why the
/// run went red rather than only how many rows did. A name that is not a column
/// stays as typed. One pass, so a value that itself contains `{...}` is written
/// out as it is rather than expanded again.
fn die_message(template: &str, rows: u64, first: Option<&JsonValue>) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let after = &rest[open + 1..];
        let Some(close) = after.find(['{', '}']).filter(|&i| after.as_bytes()[i] == b'}') else {
            out.push('{');
            rest = after;
            continue;
        };
        let name = &after[..close];
        match (name, first.and_then(|r| r.get(name))) {
            ("rows", _) => out.push_str(&rows.to_string()),
            (_, Some(JsonValue::String(s))) => out.push_str(s),
            (_, Some(JsonValue::Null)) => out.push_str("NULL"),
            (_, Some(v)) => out.push_str(&v.to_string()),
            (_, None) => {
                out.push('{');
                out.push_str(name);
                out.push('}');
            }
        }
        rest = &after[close + 1..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod die_message_tests {
    use super::die_message;
    use serde_json::json;

    #[test]
    fn a_placeholder_names_a_column_of_the_first_offending_row() {
        let row = json!({ "reason": "store [1] not visible", "fail_code": "subset", "n": 3, "gone": null });
        assert_eq!(
            die_message("failed: {reason} (fail_code={fail_code}, n={n}, gone={gone}, rows={rows})", 2, Some(&row)),
            "failed: store [1] not visible (fail_code=subset, n=3, gone=NULL, rows=2)"
        );
    }

    /// `{rows}` keeps its meaning even when a column shares the name, a name
    /// that is not a column stays as typed, and a value is not expanded again.
    #[test]
    fn rows_unknown_names_and_substituted_values_are_left_alone() {
        let row = json!({ "rows": "column value", "reason": "{rows} {fail_code}" });
        assert_eq!(
            die_message("{rows} | {reason} | {nope} | { | {unclosed", 7, Some(&row)),
            "7 | {rows} {fail_code} | {nope} | { | {unclosed"
        );
    }

    /// With no offending row (a no-rows die) only `{rows}` has a value.
    #[test]
    fn without_a_row_only_rows_is_filled() {
        assert_eq!(die_message("empty: {rows} {reason}", 0, None), "empty: 0 {reason}");
    }
}

/// Run a read-only query via the duckdb CLI in `-json` mode and return the
/// parsed rows. Best-effort: any failure yields an empty vec (callers treat
/// "no rows" as "nothing to do"). Used by finalize_into_table to discover
/// JSON-typed columns.
fn duckdb_query_json(bin: &Path, db: &Path, sql: &str) -> Vec<JsonValue> {
    use std::process::Command;
    let mut cmd = Command::new(bin);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    cmd.arg(db.to_string_lossy().to_string());
    // Match apply_duckdb_sql: open the run-db at v1.5.0 so this reader never
    // creates the file at an older storage version (see #163 / #150).
    cmd.arg("-storage-version").arg("v1.5.0");
    // -no-init: ignore ~/.duckdbrc so a user init file cannot pollute the JSON
    // this reader parses from stdout.
    cmd.arg("-no-init");
    if allow_unsigned_extensions() {
        cmd.arg("-unsigned");
    }
    match cmd
        .arg("-json")
        .arg("-c")
        .arg(sql)
        .output()
    {
        Ok(o) if o.status.success() => {
            serde_json::from_slice::<Vec<JsonValue>>(&o.stdout).unwrap_or_default()
        }
        _ => Vec::new(),
    }
}

/// Snowflake SQL API request - shared by run_snowflake_source and
/// its polling/partition helpers. method = "POST" or "GET"; for GET
/// body is None.
fn sf_request(
    url: &str,
    method: &str,
    auth_header: &str,
    is_jwt: bool,
    body: Option<&str>,
) -> Result<JsonValue, EngineError> {
    let mut req = crate::tls::http_agent()
        .request(method, url)
        .set("Authorization", auth_header)
        .set("Accept", "application/json");
    if body.is_some() {
        req = req.set("Content-Type", "application/json");
    }
    if is_jwt {
        req = req.set("X-Snowflake-Authorization-Token-Type", "KEYPAIR_JWT");
    }
    let resp = match body {
        Some(b) => req.send_string(b),
        None => req.call(),
    };
    match resp {
        Ok(r) => r
            .into_json()
            .map_err(|e| EngineError::Query(format!("Snowflake response not JSON: {}", e))),
        Err(ureq::Error::Status(code, r)) => {
            let body = r.into_string().unwrap_or_default();
            Err(EngineError::Query(format!(
                "Snowflake HTTP {} from {}: {}",
                code,
                url,
                body.chars().take(300).collect::<String>()
            )))
        }
        Err(e) => Err(EngineError::Query(format!(
            "Snowflake HTTP transport to {}: {}",
            url, e
        ))),
    }
}

/// Snowflake async polling: GET /api/v2/statements/<handle> until
/// the response carries `data`. Backoff is fixed 500ms; cap at 60
/// iterations (~30s total) before bailing.
fn poll_snowflake_until_done(
    base_url: &str,
    auth_header: &str,
    is_jwt: bool,
    handle: &str,
) -> Result<JsonValue, EngineError> {
    let poll_url = format!("{}/{}", base_url, handle);
    for _ in 0..60 {
        let resp = sf_request(&poll_url, "GET", auth_header, is_jwt, None)?;
        if resp.get("data").is_some() {
            return Ok(resp);
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
    }
    Err(EngineError::Query(format!(
        "Snowflake statement {} did not complete within 30s of polling",
        handle
    )))
}

/// Databricks Statement API request - shared by source + chunk
/// follower. method = "POST" or "GET".
fn dbr_request(
    url: &str,
    method: &str,
    auth_header: &str,
    body: Option<&str>,
) -> Result<JsonValue, EngineError> {
    let mut req = crate::tls::http_agent()
        .request(method, url)
        .set("Authorization", auth_header)
        .set("Accept", "application/json");
    if body.is_some() {
        req = req.set("Content-Type", "application/json");
    }
    let resp = match body {
        Some(b) => req.send_string(b),
        None => req.call(),
    };
    match resp {
        Ok(r) => r
            .into_json()
            .map_err(|e| EngineError::Query(format!("Databricks response not JSON: {}", e))),
        Err(ureq::Error::Status(code, r)) => {
            let body = r.into_string().unwrap_or_default();
            Err(EngineError::Query(format!(
                "Databricks HTTP {} from {}: {}",
                code,
                url,
                body.chars().take(300).collect::<String>()
            )))
        }
        Err(e) => Err(EngineError::Query(format!(
            "Databricks HTTP transport to {}: {}",
            url, e
        ))),
    }
}

/// Databricks polling: GET .../statements/<id> until status.state
/// becomes SUCCEEDED. Bails on FAILED / CANCELED / CLOSED. Cap at
/// 60 iterations (~30s).
fn poll_databricks_until_done(
    poll_url: &str,
    auth_header: &str,
) -> Result<JsonValue, EngineError> {
    for _ in 0..60 {
        let resp = dbr_request(poll_url, "GET", auth_header, None)?;
        let state = resp
            .pointer("/status/state")
            .and_then(|v| v.as_str())
            .unwrap_or("UNKNOWN")
            .to_string();
        match state.as_str() {
            "SUCCEEDED" => return Ok(resp),
            "PENDING" | "RUNNING" => {
                std::thread::sleep(std::time::Duration::from_millis(500));
            }
            other => {
                let err = resp
                    .pointer("/status/error/message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("(no message)");
                return Err(EngineError::Query(format!(
                    "Databricks statement state {}: {}",
                    other, err
                )));
            }
        }
    }
    Err(EngineError::Query(format!(
        "Databricks statement at {} did not succeed within 30s of polling",
        poll_url
    )))
}

/// Snowflake identifier quoting: double quotes, internal quotes
/// doubled, and the identifier is treated case-sensitive.
fn sf_quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// The account identifier Snowflake expects inside a key-pair JWT's `iss` /
/// `sub` claims. The REST URL uses the full account (with region / cloud /
/// `privatelink`), but the JWT must use ONLY the account locator: strip
/// everything from the first `.` onward, or for `.global` replication accounts
/// from the first `-` onward. Mirrors Snowflake's official
/// sql-api-generate-jwt generator. Result is uppercased.
///
/// Without this, a regional / PrivateLink account like `xy12345.us-east-1`
/// (or `xy12345.us-east-1.privatelink`) yields `iss = "XY12345.US-EAST-1.USER..."`,
/// which Snowflake rejects with 390144 "JWT token is invalid" (GitHub #22).
fn snowflake_jwt_account(account: &str) -> String {
    let acct = if account.contains(".global") {
        match account.find('-') {
            Some(i) if i > 0 => &account[..i],
            _ => account,
        }
    } else {
        match account.find('.') {
            Some(i) if i > 0 => &account[..i],
            _ => account,
        }
    };
    acct.to_uppercase()
}

/// Build the Authorization header value for a Snowflake request.
/// PAT: just "Bearer <token>". JWT: read the PEM private key,
/// compute the public-key fingerprint Snowflake wants
/// (SHA256:<base64(SHA-256 of SubjectPublicKeyInfo DER)>), build the
/// claims (iss = "ACCOUNT.USER.SHA256:fp", sub = "ACCOUNT.USER",
/// iat = now, exp = now + 3600), sign RS256, and prefix with
/// "Bearer ". ACCOUNT here is the locator-only form (see
/// snowflake_jwt_account). Snowflake also wants the X-Snowflake-Authorization-
/// Token-Type: KEYPAIR_JWT header for JWT requests, set at the
/// dispatch point.
fn build_snowflake_auth_header(
    account: &str,
    auth: &SnowflakeAuth,
) -> Result<String, EngineError> {
    match auth {
        SnowflakeAuth::Pat { token } => Ok(format!("Bearer {}", token)),
        SnowflakeAuth::Jwt { user, private_key_pem } => {
            use base64::Engine as _;
            use rsa::pkcs8::{DecodePrivateKey, EncodePublicKey};
            use rsa::RsaPrivateKey;
            use sha2::{Digest, Sha256};
            let private_key = RsaPrivateKey::from_pkcs8_pem(private_key_pem).map_err(|e| {
                EngineError::Config(format!("snowflake jwt: bad PEM: {}", e))
            })?;
            let public_key = private_key.to_public_key();
            let der = public_key
                .to_public_key_der()
                .map_err(|e| EngineError::Config(format!("snowflake jwt: DER encode: {}", e)))?;
            let fp = Sha256::digest(der.as_bytes());
            let fp_b64 = base64::engine::general_purpose::STANDARD.encode(fp);
            let account_upper = snowflake_jwt_account(account);
            let user_upper = user.to_uppercase();
            let qualified_user = format!("{}.{}", account_upper, user_upper);
            let iss = format!("{}.SHA256:{}", qualified_user, fp_b64);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let claims = serde_json::json!({
                "iss": iss,
                "sub": qualified_user,
                "iat": now,
                "exp": now + 3600,
            });
            let header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
            let key = jsonwebtoken::EncodingKey::from_rsa_pem(private_key_pem.as_bytes())
                .map_err(|e| EngineError::Config(format!("snowflake jwt: key encode: {}", e)))?;
            let token = jsonwebtoken::encode(&header, &claims, &key)
                .map_err(|e| EngineError::Config(format!("snowflake jwt: sign: {}", e)))?;
            Ok(format!("Bearer {}", token))
        }
    }
}

/// Databricks SQL identifier quoting: backticks, internal backticks
/// doubled. Works in both Spark SQL and ANSI mode.
fn db_quote_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

/// SQL Server identifier quoting: square brackets, internal `]` doubled.
fn ss_quote_ident(s: &str) -> String {
    format!("[{}]", s.replace(']', "]]"))
}

/// ClickHouse identifier quoting: backticks, with a backslash or a backtick
/// inside escaped by a backslash. ClickHouse reads backslash escapes in a
/// quoted name, so doubling the backtick alone leaves a name that ends in a
/// backslash free to swallow the closing one.
fn ch_quote_ident(s: &str) -> String {
    format!("`{}`", s.replace('\\', "\\\\").replace('`', "\\`"))
}

/// Convert a two's-complement big-endian byte string (CQL varint encoding)
/// to an exact base-10 string. Arbitrary precision - varints and the
/// unscaled part of decimals can exceed i64/i128, so we do the base-256
/// to base-10 conversion by hand rather than going through a fixed int.
fn cql_be_twos_complement_to_decimal(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "0".to_string();
    }
    let negative = bytes[0] & 0x80 != 0;
    // Work on the magnitude: for negatives, take the two's complement.
    let mut mag: Vec<u8> = bytes.to_vec();
    if negative {
        for b in mag.iter_mut() {
            *b = !*b;
        }
        let mut carry = 1u16;
        for b in mag.iter_mut().rev() {
            let v = *b as u16 + carry;
            *b = (v & 0xff) as u8;
            carry = v >> 8;
            if carry == 0 {
                break;
            }
        }
    }
    // Base-256 (big-endian) -> base-10, accumulating little-endian digits.
    let mut decimal: Vec<u8> = vec![0];
    for &byte in &mag {
        let mut carry = byte as u32;
        for d in decimal.iter_mut() {
            let v = (*d as u32) * 256 + carry;
            *d = (v % 10) as u8;
            carry = v / 10;
        }
        while carry > 0 {
            decimal.push((carry % 10) as u8);
            carry /= 10;
        }
    }
    while decimal.len() > 1 && *decimal.last().unwrap() == 0 {
        decimal.pop();
    }
    let mut s = String::new();
    if negative && !(decimal.len() == 1 && decimal[0] == 0) {
        s.push('-');
    }
    for d in decimal.iter().rev() {
        s.push((b'0' + d) as char);
    }
    s
}

/// Render a CQL decimal (unscaled two's-complement BE bytes + scale) as an
/// exact decimal string. value = unscaled * 10^(-scale).
fn cql_decimal_to_string(bytes: &[u8], scale: i32) -> String {
    let unscaled = cql_be_twos_complement_to_decimal(bytes);
    if scale == 0 {
        return unscaled;
    }
    let (sign, digits) = match unscaled.strip_prefix('-') {
        Some(rest) => ("-", rest.to_string()),
        None => ("", unscaled),
    };
    if scale < 0 {
        // Multiply by 10^(-scale): append zeros.
        return format!("{}{}{}", sign, digits, "0".repeat((-scale) as usize));
    }
    let scale = scale as usize;
    if digits.len() > scale {
        let point = digits.len() - scale;
        format!("{}{}.{}", sign, &digits[..point], &digits[point..])
    } else {
        format!("{}0.{}{}", sign, "0".repeat(scale - digits.len()), digits)
    }
}

/// scylla::CqlValue -> JsonValue. Scalars map to their natural JSON type;
/// temporal types render as ISO-8601 strings; decimal/varint keep full
/// precision (decimal as a string, varint as a number when it fits i64 else
/// a string); blob as a `0x...` hex string; inet as its textual address;
/// and list/set/map/tuple/UDT recurse into JSON arrays/objects. Earlier this
/// fell through to Rust `{:?}` Debug for every non-scalar, corrupting
/// timestamps, decimals, collections, etc.
fn cql_value_to_json(v: &scylla::value::CqlValue) -> JsonValue {
    use scylla::value::CqlValue;
    match v {
        CqlValue::Boolean(b) => JsonValue::Bool(*b),
        CqlValue::TinyInt(n) => JsonValue::from(*n as i64),
        CqlValue::SmallInt(n) => JsonValue::from(*n as i64),
        CqlValue::Int(n) => JsonValue::from(*n as i64),
        CqlValue::BigInt(n) => JsonValue::from(*n),
        CqlValue::Counter(c) => JsonValue::from(c.0),
        CqlValue::Float(f) => serde_json::Number::from_f64(*f as f64)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        CqlValue::Double(f) => serde_json::Number::from_f64(*f)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        CqlValue::Text(s) | CqlValue::Ascii(s) => JsonValue::String(s.clone()),
        CqlValue::Uuid(u) => JsonValue::String(u.to_string()),
        CqlValue::Timeuuid(u) => JsonValue::String(u.to_string()),
        CqlValue::Empty => JsonValue::Null,
        // Milliseconds since the unix epoch -> RFC-3339 UTC.
        CqlValue::Timestamp(ts) => chrono::DateTime::from_timestamp_millis(ts.0)
            .map(|dt| JsonValue::String(dt.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)))
            .unwrap_or_else(|| JsonValue::from(ts.0)),
        // Days offset by 2^31 from the unix epoch -> YYYY-MM-DD.
        CqlValue::Date(d) => {
            let days = d.0 as i64 - (1i64 << 31);
            chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
                .and_then(|e| chrono::Duration::try_days(days).and_then(|dur| e.checked_add_signed(dur)))
                .map(|nd| JsonValue::String(nd.format("%Y-%m-%d").to_string()))
                .unwrap_or_else(|| JsonValue::from(d.0))
        }
        // Nanoseconds since midnight -> HH:MM:SS[.fffffffff].
        CqlValue::Time(t) => {
            let secs = (t.0 / 1_000_000_000) as u32;
            let nanos = (t.0 % 1_000_000_000) as u32;
            chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos)
                .map(|nt| JsonValue::String(nt.to_string()))
                .unwrap_or_else(|| JsonValue::from(t.0))
        }
        CqlValue::Decimal(dec) => {
            let (bytes, scale) = dec.as_signed_be_bytes_slice_and_exponent();
            JsonValue::String(cql_decimal_to_string(bytes, scale))
        }
        CqlValue::Varint(vi) => {
            let s = cql_be_twos_complement_to_decimal(vi.as_signed_bytes_be_slice());
            match s.parse::<i64>() {
                Ok(n) => JsonValue::from(n),
                Err(_) => JsonValue::String(s),
            }
        }
        CqlValue::Blob(bytes) => {
            let mut s = String::with_capacity(2 + bytes.len() * 2);
            s.push_str("0x");
            for b in bytes {
                s.push_str(&format!("{:02x}", b));
            }
            JsonValue::String(s)
        }
        CqlValue::Inet(addr) => JsonValue::String(addr.to_string()),
        CqlValue::Duration(d) => {
            let mut obj = serde_json::Map::new();
            obj.insert("months".into(), JsonValue::from(d.months));
            obj.insert("days".into(), JsonValue::from(d.days));
            obj.insert("nanoseconds".into(), JsonValue::from(d.nanoseconds));
            JsonValue::Object(obj)
        }
        CqlValue::List(items) | CqlValue::Set(items) => {
            JsonValue::Array(items.iter().map(cql_value_to_json).collect())
        }
        CqlValue::Map(pairs) => {
            let mut obj = serde_json::Map::new();
            for (k, val) in pairs {
                let key = match cql_value_to_json(k) {
                    JsonValue::String(s) => s,
                    other => other.to_string(),
                };
                obj.insert(key, cql_value_to_json(val));
            }
            JsonValue::Object(obj)
        }
        CqlValue::Tuple(items) => JsonValue::Array(
            items
                .iter()
                .map(|o| o.as_ref().map(cql_value_to_json).unwrap_or(JsonValue::Null))
                .collect(),
        ),
        CqlValue::UserDefinedType { fields, .. } => {
            let mut obj = serde_json::Map::new();
            for (name, val) in fields {
                obj.insert(
                    name.clone(),
                    val.as_ref().map(cql_value_to_json).unwrap_or(JsonValue::Null),
                );
            }
            JsonValue::Object(obj)
        }
        // The set of CQL types is open, so a driver upgrade can add one. Rendering an
        // unknown value as its debug form keeps the row readable and says plainly that
        // this type has no mapping yet, rather than dropping the column silently.
        other => JsonValue::String(format!("{other:?}")),
    }
}

#[cfg(test)]
mod json_bridge_tests {
    use super::{json_bridge_failure, parse_json_arrays, parse_json_arrays_checked};

    /// The CLI prints a non-finite double as a bare `NaN` token, and the row
    /// bridge used to read that as "no rows".
    ///
    /// Verified against the pinned binary:
    /// `duckdb -json -c "SELECT 1 AS id, 'nan'::DOUBLE AS v"` prints
    /// `[{"id":1,"v":NaN}]`, which no JSON reader accepts.
    #[test]
    fn a_bare_nan_is_reported_rather_than_read_as_no_rows() {
        let out = "[{\"id\":1,\"v\":NaN},\n{\"id\":2,\"v\":Infinity}]";
        let err = parse_json_arrays_checked(out).expect_err("this is not JSON");
        assert!(err.0.is_empty(), "nothing was read: {:?}", err.0);
        let msg = json_bridge_failure(&err.1, out).to_string();
        assert!(msg.contains("non-finite"), "{msg}");
        assert!(msg.contains("isfinite"), "the message has to say what to do: {msg}");
    }

    #[test]
    fn ordinary_output_still_parses_including_several_statements() {
        let out = "[{\"a\":1}]\n[{\"b\":2},{\"b\":3}]";
        let arrays = parse_json_arrays_checked(out).expect("valid JSON");
        assert_eq!(arrays.len(), 2);
        assert_eq!(arrays[1].len(), 2);
        assert!(parse_json_arrays_checked("").expect("empty is not a failure").is_empty());
    }

    /// The lenient wrapper keeps exactly its old behaviour, because a preview
    /// and a suggestion list are better off ignoring junk on the end.
    #[test]
    fn the_lenient_parser_still_returns_what_it_read() {
        let out = "[{\"a\":1}]\nnot json at all";
        let arrays = parse_json_arrays(out);
        assert_eq!(arrays.len(), 1, "the good array survives: {arrays:?}");
    }
}

#[cfg(test)]
mod snowflake_jwt_tests {
    use super::snowflake_jwt_account;

    #[test]
    fn strips_region_and_privatelink_for_jwt() {
        // Plain locator stays as-is (uppercased).
        assert_eq!(snowflake_jwt_account("xy12345"), "XY12345");
        // Region is dropped (Snowflake JWT wants the locator only).
        assert_eq!(snowflake_jwt_account("xy12345.us-east-1"), "XY12345");
        // Cloud platform suffix is dropped too.
        assert_eq!(snowflake_jwt_account("xy12345.us-east-1.aws"), "XY12345");
        // PrivateLink (GitHub #22): everything after the first '.' is dropped.
        assert_eq!(snowflake_jwt_account("xy12345.us-east-1.privatelink"), "XY12345");
        // org-account form (no dot) is kept whole.
        assert_eq!(snowflake_jwt_account("myorg-acct1"), "MYORG-ACCT1");
        // `.global` replication accounts strip at the first '-' instead.
        assert_eq!(snowflake_jwt_account("xy12345-9999.global"), "XY12345");
    }
}

#[cfg(test)]
mod cql_value_tests {
    use super::{cql_be_twos_complement_to_decimal, cql_decimal_to_string, cql_value_to_json};
    use scylla::value::CqlValue;
    use scylla::value::{
        CqlDate, CqlDecimal, CqlDuration, CqlTime, CqlTimestamp, CqlVarint,
    };
    use serde_json::json;

    #[test]
    fn varint_be_to_decimal() {
        assert_eq!(cql_be_twos_complement_to_decimal(&[]), "0");
        assert_eq!(cql_be_twos_complement_to_decimal(&[0x00]), "0");
        assert_eq!(cql_be_twos_complement_to_decimal(&[0x04, 0xD2]), "1234");
        assert_eq!(cql_be_twos_complement_to_decimal(&[0xFF]), "-1");
        assert_eq!(cql_be_twos_complement_to_decimal(&[0x80]), "-128");
        assert_eq!(cql_be_twos_complement_to_decimal(&[0xFF, 0x00]), "-256");
    }

    #[test]
    fn decimal_with_scale() {
        assert_eq!(cql_decimal_to_string(&[0x04, 0xD2], 2), "12.34");
        assert_eq!(cql_decimal_to_string(&[0x04, 0xD2], 0), "1234");
        assert_eq!(cql_decimal_to_string(&[0x01], 4), "0.0001");
        // 0xFF9C = -100, scale 1 -> -10.0
        assert_eq!(cql_decimal_to_string(&[0xFF, 0x9C], 1), "-10.0");
        // negative scale multiplies by 10^(-scale)
        assert_eq!(cql_decimal_to_string(&[0x01], -3), "1000");
    }

    #[test]
    fn temporal_types_render_iso() {
        assert_eq!(
            cql_value_to_json(&CqlValue::Timestamp(CqlTimestamp(1_700_000_000_000))),
            json!("2023-11-14T22:13:20.000Z")
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Date(CqlDate(1u32 << 31))),
            json!("1970-01-01")
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Time(CqlTime(3_661_000_000_000))),
            json!("01:01:01")
        );
    }

    #[test]
    fn numeric_and_binary_types() {
        assert_eq!(
            cql_value_to_json(&CqlValue::Varint(CqlVarint::from_signed_bytes_be_slice(&[0x04, 0xD2]))),
            json!(1234)
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Decimal(
                CqlDecimal::from_signed_be_bytes_slice_and_exponent(&[0x04, 0xD2], 2)
            )),
            json!("12.34")
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF])),
            json!("0xdeadbeef")
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Inet("10.0.0.1".parse().unwrap())),
            json!("10.0.0.1")
        );
    }

    #[test]
    fn collections_recurse() {
        assert_eq!(
            cql_value_to_json(&CqlValue::List(vec![CqlValue::Int(1), CqlValue::Int(2)])),
            json!([1, 2])
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Map(vec![(
                CqlValue::Text("a".into()),
                CqlValue::Int(1)
            )])),
            json!({ "a": 1 })
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Tuple(vec![Some(CqlValue::Int(1)), None])),
            json!([1, null])
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::UserDefinedType {
                keyspace: "ks".into(),
                name: "t".into(),
                fields: vec![("x".into(), Some(CqlValue::Int(5)))],
            }),
            json!({ "x": 5 })
        );
        assert_eq!(
            cql_value_to_json(&CqlValue::Duration(CqlDuration {
                months: 1,
                days: 2,
                nanoseconds: 3,
            })),
            json!({ "months": 1, "days": 2, "nanoseconds": 3 })
        );
    }
}

/// Render a serde_json::Value as a Snowflake SQL literal.
/// - NULL  -> NULL
/// - bool  -> TRUE / FALSE
/// - num   -> verbatim
/// - str   -> 'escaped' (single quotes doubled)
/// - obj/arr -> PARSE_JSON('escaped json') so it lands in a VARIANT column
/// The DuckDB type for a SQL Server date/time column, from the type the
/// server reports for it (#362). None for everything else, whose JSON values
/// carry their type well enough.
fn sqlserver_column_type(t: tiberius::ColumnType) -> Option<&'static str> {
    use tiberius::ColumnType;
    match t {
        ColumnType::Datetime | ColumnType::Datetime2 | ColumnType::Datetime4 | ColumnType::Datetimen => {
            Some("TIMESTAMP")
        }
        ColumnType::Daten => Some("DATE"),
        ColumnType::Timen => Some("TIME"),
        ColumnType::DatetimeOffsetn => Some("TIMESTAMPTZ"),
        _ => None,
    }
}

/// Render a SQL Server NUMERIC/DECIMAL as an exact decimal string from
/// tiberius' unscaled i128 value + scale. tiberius' own Display formats
/// the integer and fractional parts independently and signs both, so a
/// negative value like -1.2500 comes out as "-1.-2500". This formats it
/// correctly with a single leading sign and zero-padded fraction, with no
/// precision loss.
fn mssql_numeric_to_string(value: i128, scale: u8) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let neg = value < 0;
    let abs = value.unsigned_abs();
    let pow = 10u128.pow(scale as u32);
    let int_part = abs / pow;
    let frac_part = abs % pow;
    let body = format!("{}.{:0>width$}", int_part, frac_part, width = scale as usize);
    if neg {
        format!("-{}", body)
    } else {
        body
    }
}

/// Map a DuckDB column type (from DESCRIBE) to the closest SQL Server
/// type, for auto-creating a sink table that doesn't exist yet.
fn duckdb_type_to_sqlserver(t: &str) -> String {
    let up = t.trim().to_ascii_uppercase();
    if up.starts_with("DECIMAL") || up.starts_with("NUMERIC") {
        // DECIMAL(p,s) carries straight over; NUMERIC is the same thing.
        return up.replacen("NUMERIC", "DECIMAL", 1);
    }
    match up.as_str() {
        "BOOLEAN" | "BOOL" => "BIT",
        "TINYINT" | "UTINYINT" => "SMALLINT",
        "SMALLINT" | "INT2" | "USMALLINT" => "SMALLINT",
        "INTEGER" | "INT" | "INT4" | "UINTEGER" => "INT",
        "BIGINT" | "INT8" => "BIGINT",
        "UBIGINT" => "DECIMAL(20,0)",
        "HUGEINT" | "UHUGEINT" => "DECIMAL(38,0)",
        "REAL" | "FLOAT" | "FLOAT4" => "REAL",
        "DOUBLE" | "FLOAT8" => "FLOAT",
        "DATE" => "DATE",
        "TIME" => "TIME",
        "TIMESTAMP" | "DATETIME" | "TIMESTAMP_NS" | "TIMESTAMP_MS" | "TIMESTAMP_S" => {
            "DATETIME2"
        }
        "TIMESTAMP WITH TIME ZONE" | "TIMESTAMPTZ" => "DATETIMEOFFSET",
        "UUID" => "UNIQUEIDENTIFIER",
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => "VARBINARY(MAX)",
        _ => "NVARCHAR(MAX)",
    }
    .to_string()
}

/// Map a DuckDB column type to the closest Oracle type, for auto-creating
/// a sink table that doesn't exist yet.
#[cfg(feature = "oracle")]
fn duckdb_type_to_oracle(t: &str) -> String {
    let up = t.trim().to_ascii_uppercase();
    if up.starts_with("DECIMAL") || up.starts_with("NUMERIC") {
        // DECIMAL(p,s) -> NUMBER(p,s).
        return up.replacen("DECIMAL", "NUMBER", 1).replacen("NUMERIC", "NUMBER", 1);
    }
    match up.as_str() {
        "BOOLEAN" | "BOOL" => "NUMBER(1)",
        "TINYINT" | "UTINYINT" | "SMALLINT" | "USMALLINT" | "INT2" => "NUMBER(5)",
        "INTEGER" | "INT" | "INT4" | "UINTEGER" => "NUMBER(10)",
        "BIGINT" | "INT8" => "NUMBER(19)",
        "UBIGINT" => "NUMBER(20)",
        "HUGEINT" | "UHUGEINT" => "NUMBER(38)",
        "REAL" | "FLOAT" | "FLOAT4" => "BINARY_FLOAT",
        "DOUBLE" | "FLOAT8" => "BINARY_DOUBLE",
        "DATE" => "DATE",
        "TIMESTAMP" | "DATETIME" | "TIMESTAMP_NS" | "TIMESTAMP_MS" | "TIMESTAMP_S" => "TIMESTAMP",
        "TIMESTAMP WITH TIME ZONE" | "TIMESTAMPTZ" => "TIMESTAMP WITH TIME ZONE",
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => "BLOB",
        _ => "VARCHAR2(4000)",
    }
    .to_string()
}

/// Map a DuckDB column type to a Snowflake type for auto-creating a sink
/// table. Uses Snowflake type SYNONYMS (BIGINT/DECIMAL/DOUBLE/VARCHAR/...)
/// that Snowflake accepts as aliases for NUMBER/FLOAT/etc. - these are also
/// valid DuckDB type names, so the same DDL works against real Snowflake and
/// the DuckDB-backed local emulator used for tests.
fn duckdb_type_to_snowflake(t: &str) -> String {
    let up = t.trim().to_ascii_uppercase();
    if up.starts_with("DECIMAL") || up.starts_with("NUMERIC") {
        // Snowflake accepts DECIMAL(p,s) as a synonym for NUMBER(p,s).
        return up.replacen("NUMERIC", "DECIMAL", 1);
    }
    match up.as_str() {
        "BOOLEAN" | "BOOL" => "BOOLEAN",
        "TINYINT" | "UTINYINT" | "SMALLINT" | "USMALLINT" | "INT2" | "INTEGER" | "INT"
        | "INT4" | "UINTEGER" | "BIGINT" | "INT8" | "UBIGINT" | "HUGEINT" | "UHUGEINT" => {
            "BIGINT"
        }
        "REAL" | "FLOAT" | "FLOAT4" | "DOUBLE" | "FLOAT8" => "DOUBLE",
        "DATE" => "DATE",
        "TIME" => "TIME",
        "TIMESTAMP" | "DATETIME" | "TIMESTAMP_NS" | "TIMESTAMP_MS" | "TIMESTAMP_S" => "TIMESTAMP",
        "TIMESTAMP WITH TIME ZONE" | "TIMESTAMPTZ" => "TIMESTAMP_TZ",
        _ => "VARCHAR",
    }
    .to_string()
}

/// Map a DuckDB column type to the closest Teradata type, for auto-creating a
/// sink table that doesn't exist yet. Best-effort, mirroring the Oracle / SQL
/// Server mappers; text falls back to VARCHAR(4000).
#[cfg(feature = "odbc")]
fn duckdb_type_to_teradata(t: &str) -> String {
    let up = t.trim().to_ascii_uppercase();
    if up.starts_with("DECIMAL") || up.starts_with("NUMERIC") {
        // DECIMAL(p,s) carries over; Teradata caps precision at 38.
        return up.replacen("NUMERIC", "DECIMAL", 1);
    }
    match up.as_str() {
        "BOOLEAN" | "BOOL" | "TINYINT" | "UTINYINT" => "BYTEINT",
        "SMALLINT" | "INT2" | "USMALLINT" => "SMALLINT",
        "INTEGER" | "INT" | "INT4" | "UINTEGER" => "INTEGER",
        "BIGINT" | "INT8" | "UBIGINT" => "BIGINT",
        "HUGEINT" | "UHUGEINT" => "DECIMAL(38,0)",
        "REAL" | "FLOAT" | "FLOAT4" | "DOUBLE" | "FLOAT8" => "FLOAT",
        "DATE" => "DATE",
        "TIME" => "TIME(6)",
        "TIMESTAMP" | "DATETIME" | "TIMESTAMP_NS" | "TIMESTAMP_MS" | "TIMESTAMP_S" => {
            "TIMESTAMP(6)"
        }
        "TIMESTAMP WITH TIME ZONE" | "TIMESTAMPTZ" => "TIMESTAMP(6) WITH TIME ZONE",
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => "BLOB",
        _ => "VARCHAR(4000)",
    }
    .to_string()
}

/// Map a DuckDB column type to the closest IBM DB2 type, for auto-creating a
/// target table. DB2 LUW 11.1+ has a real BOOLEAN but DB2 for z/OS does not,
/// so booleans land in SMALLINT as 1/0 - portable across both, and lossless.
#[cfg(feature = "odbc")]
fn duckdb_type_to_db2(t: &str) -> String {
    let up = t.trim().to_ascii_uppercase();
    if up.starts_with("DECIMAL") || up.starts_with("NUMERIC") {
        // DECIMAL(p,s) carries over; DB2 caps precision at 31.
        return up.replacen("NUMERIC", "DECIMAL", 1);
    }
    match up.as_str() {
        "BOOLEAN" | "BOOL" | "TINYINT" | "UTINYINT" => "SMALLINT",
        "SMALLINT" | "INT2" | "USMALLINT" => "SMALLINT",
        "INTEGER" | "INT" | "INT4" | "UINTEGER" => "INTEGER",
        "BIGINT" | "INT8" | "UBIGINT" => "BIGINT",
        // DB2 DECIMAL tops out at 31 digits, so a 38-digit HUGEINT cannot be
        // represented exactly; VARCHAR keeps every digit rather than silently
        // truncating one.
        "HUGEINT" | "UHUGEINT" => "VARCHAR(40)",
        "REAL" | "FLOAT4" => "REAL",
        "FLOAT" | "DOUBLE" | "FLOAT8" => "DOUBLE",
        "DATE" => "DATE",
        "TIME" => "TIME",
        "TIMESTAMP" | "DATETIME" | "TIMESTAMP_NS" | "TIMESTAMP_MS" | "TIMESTAMP_S" => {
            "TIMESTAMP(6)"
        }
        // DB2 has no timestamp-with-timezone type at all; the offset would be
        // dropped by a TIMESTAMP column, so keep the full ISO text instead.
        "TIMESTAMP WITH TIME ZONE" | "TIMESTAMPTZ" => "VARCHAR(64)",
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" => "BLOB",
        _ => "VARCHAR(4000)",
    }
    .to_string()
}

/// (name, DuckDB type) pairs for a view/table, via DuckDB DESCRIBE. Used
/// by driver sinks to auto-create a target table with sensible types.
fn describe_columns(engine: &DuckdbEngine, db: &Path, view: &str) -> Vec<(String, String)> {
    engine
        .run_rows(Some(db), &format!("DESCRIBE {}", plan::quote_ident(view)))
        .unwrap_or_default()
        .iter()
        .filter_map(|d| {
            let n = d.get("column_name").and_then(|v| v.as_str())?;
            let t = d.get("column_type").and_then(|v| v.as_str()).unwrap_or("VARCHAR");
            Some((n.to_string(), t.to_string()))
        })
        .collect()
}

/// SQL dialect for literal rendering in driver sinks. JsonNative covers
/// Snowflake + Databricks (both accept `TRUE`/`FALSE` and `PARSE_JSON(...)`);
/// the others need dialect-specific forms (live-confirmed on Oracle 21c,
/// SQL Server 2022, Cassandra 5).
#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    JsonNative,
    Oracle,
    SqlServer,
    Cassandra,
    Teradata,
    Db2,
}

/// Render a JSON cell value as a SQL literal for `dialect`, using the
/// target column's DuckDB type (`target_type`, when the sink knows it) to
/// pick a correct form. The universal-DuckDB rendering broke non-DuckDB
/// sinks: `TRUE`/`FALSE` and `PARSE_JSON(...)` are rejected by Oracle
/// (ORA-00984 / ORA-00904) and SQL Server (Msg 207 / 195), and Oracle does
/// not implicitly parse ISO date/timestamp strings (ORA-01861/01843).
/// Snowflake + Databricks (JsonNative) keep the original behavior exactly.
fn sql_literal(v: &JsonValue, target_type: Option<&str>, dialect: Dialect) -> String {
    // Snowflake + Databricks treat backslash as a string-literal escape
    // char by default, so a value like 'C:\path' silently loses its
    // backslashes (verified: stored as 'C:path'). Double backslashes first
    // for those dialects. Oracle / SQL Server / Cassandra take backslashes
    // literally, so they only need single-quote doubling.
    let quote = |s: &str| {
        let body = match dialect {
            Dialect::JsonNative => s.replace('\\', "\\\\").replace('\'', "''"),
            _ => s.replace('\'', "''"),
        };
        format!("'{}'", body)
    };
    match v {
        JsonValue::Null => "NULL".into(),
        JsonValue::Bool(b) => match dialect {
            // Oracle has no boolean literal in INSERT before 23c; SQL Server
            // BIT takes 1/0. Cassandra CQL and Snowflake/Databricks accept
            // real booleans (CQL is lowercase).
            // Teradata has no boolean literal either; BYTEINT takes 1/0.
            Dialect::Oracle | Dialect::SqlServer | Dialect::Teradata | Dialect::Db2 => {
                if *b { "1" } else { "0" }.into()
            }
            Dialect::Cassandra => if *b { "true" } else { "false" }.into(),
            Dialect::JsonNative => if *b { "TRUE" } else { "FALSE" }.into(),
        },
        JsonValue::Number(n) => n.to_string(),
        JsonValue::String(s) => {
            // Oracle is the only dialect that needs explicit date/timestamp
            // construction; the rest accept a quoted ISO string. Key off the
            // DuckDB column type, never the value shape, so a VARCHAR column
            // holding a date-like string stays a plain string.
            if dialect == Dialect::Oracle {
                if let Some(t) = target_type {
                    let norm = t.trim().to_ascii_uppercase();
                    if norm == "DATE" {
                        return format!("TO_DATE({}, 'YYYY-MM-DD')", quote(s));
                    }
                    // TIMESTAMP WITH TIME ZONE / TIMESTAMPTZ carry an offset
                    // suffix (e.g. +00 / +05:30); TO_TIMESTAMP_TZ with TZR
                    // consumes it. .FF6 accepts both fractional and
                    // non-fractional values (verified on Oracle 21c).
                    if norm.contains("TIME ZONE") || norm.contains("TIMESTAMPTZ") {
                        return format!(
                            "TO_TIMESTAMP_TZ({}, 'YYYY-MM-DD HH24:MI:SS.FF6 TZR')",
                            quote(s)
                        );
                    }
                    if norm.starts_with("TIMESTAMP") || norm == "DATETIME" {
                        return format!(
                            "TO_TIMESTAMP({}, 'YYYY-MM-DD HH24:MI:SS.FF6')",
                            quote(s)
                        );
                    }
                }
            }
            // Teradata accepts ANSI typed literals for temporal columns; a bare
            // quoted string is not implicitly cast to DATE/TIMESTAMP in an
            // INSERT. Key off the target column type, never the value shape.
            if dialect == Dialect::Teradata {
                if let Some(t) = target_type {
                    let norm = t.trim().to_ascii_uppercase();
                    if norm == "DATE" {
                        return format!("DATE {}", quote(s));
                    }
                    if norm == "TIME" {
                        return format!("TIME {}", quote(s));
                    }
                    if norm.starts_with("TIMESTAMP") || norm == "DATETIME" {
                        return format!("TIMESTAMP {}", quote(s));
                    }
                }
            }
            // DB2 casts a quoted ISO string to DATE/TIME/TIMESTAMP implicitly
            // in most contexts, but not when the target is a parameter-less
            // INSERT into a typed column of a different family. The scalar
            // constructors are unambiguous and accepted on both LUW and z/OS.
            if dialect == Dialect::Db2 {
                if let Some(t) = target_type {
                    let norm = t.trim().to_ascii_uppercase();
                    if norm == "DATE" {
                        return format!("DATE({})", quote(s));
                    }
                    if norm == "TIME" {
                        return format!("TIME({})", quote(s));
                    }
                    if norm.starts_with("TIMESTAMP") || norm == "DATETIME" {
                        return format!("TIMESTAMP({})", quote(s));
                    }
                }
            }
            // SQL Server's DATETIMEOFFSET takes an offset as +HH:MM only, and
            // DuckDB prints a whole-hour one as +HH (every host in UTC): the
            // minutes are added. Keyed off the column type, as above.
            if dialect == Dialect::SqlServer {
                if let Some(t) = target_type {
                    let norm = t.trim().to_ascii_uppercase();
                    let whole_hour = s.len() > 3 && matches!(s.as_bytes()[s.len() - 3], b'+' | b'-');
                    if (norm.contains("TIME ZONE") || norm.contains("TIMESTAMPTZ")) && whole_hour {
                        return quote(&format!("{s}:00"));
                    }
                }
            }
            quote(s)
        }
        JsonValue::Array(_) | JsonValue::Object(_) => {
            let j = serde_json::to_string(v).unwrap_or_else(|_| "null".into());
            match dialect {
                // PARSE_JSON is Snowflake/Databricks-only; elsewhere store
                // the JSON as a plain quoted string (lands in VARCHAR/text).
                // The JSON text can contain backslashes (escaped chars in
                // string values), so escape it the same way as a string
                // literal for the dialect - quote() handles backslash +
                // single-quote doubling.
                Dialect::JsonNative => format!("PARSE_JSON({})", quote(&j)),
                _ => quote(&j),
            }
        }
    }
}

/// Back-compat shim: the original universal renderer is exactly
/// `sql_literal(v, None, Dialect::JsonNative)`.
#[allow(dead_code)]
fn json_to_sql_literal(v: &JsonValue) -> String {
    sql_literal(v, None, Dialect::JsonNative)
}

/// Oracle's multitable INSERT ALL caps the cumulative number of inserted
/// column-values across every INTO branch at 999. With `num_cols` columns,
/// each appended row contributes `num_cols` values, so at most
/// floor(999 / num_cols) rows fit in one statement. Clamp to the user's
/// `batch_size`, and never go below 1 so a wide table still makes progress
/// one row at a time. (A table with 1000+ columns cannot be represented by
/// INSERT ALL at all and is rejected up front by the caller.)
fn oracle_insert_all_rows_per_stmt(num_cols: usize, batch_size: usize) -> usize {
    let per_stmt = 999 / num_cols.max(1);
    batch_size.min(per_stmt.max(1))
}

/// True for a local filesystem path (not a cloud / http URI).
/// A relation that counts what a sink just wrote, when reading the sink's own
/// output is cheaper than re-running the relation it read.
///
/// Parquet records a row count per row group in its footer, so counting a file
/// DuckDB has just written is a metadata lookup. Measured on a 96M-row Postgres
/// table filtered to 65,541 rows: counting the written file took 0.06s, while
/// counting the upstream view re-ran the whole chain and took 16.7s - as long
/// as the extract itself.
///
/// Deliberately narrow, because the number has to mean "rows this sink wrote".
/// That only holds where the sink owns the whole file: an append would also
/// count rows that were already there, and a partitioned write spreads them
/// across a directory tree this path does not name.
/// Publish a staged sink: rename what the COPY wrote onto the destination.
///
/// The destination therefore only ever holds a file that was finished, and the
/// file being written carries an extension no source glob matches, so a
/// downstream `*.csv` cannot pick up a run that is still going - or one that was
/// killed, whose staged file simply waits to be overwritten by the next run of
/// the same sink.
///
/// A missing staged file is not a failure: a sink whose upstream source wrote
/// the destination itself (`directWrite`) never ran a COPY.
///
/// A failed rename IS a failure. The rows are on disk under a name nothing else
/// reads, and a run that reported ok would have published nothing.
///
/// An append (#367) to a file that already holds something adds the staged rows
/// to its end instead; to a new or empty file it is the same rename.
fn publish_staged(stage: &plan::Stage) -> Result<(), String> {
    let (Some(staged), Some(dest)) = (stage.staged_write.as_deref(), stage.sink_path.as_deref())
    else {
        return Ok(());
    };
    if !std::path::Path::new(staged).exists() {
        return Ok(());
    }
    let append = stage.sink_mode.as_deref().is_some_and(|m| m.trim().eq_ignore_ascii_case("append"));
    if append && std::fs::metadata(dest).is_ok_and(|m| m.len() > 0) {
        return append_staged(staged, dest, stage.staged_header)
            .map_err(|e| format!("appending to {}: {}", dest, e));
    }
    std::fs::rename(staged, dest)
        .map_err(|e| format!("publishing {} from {}: {}", dest, staged, e))
}

/// #367: add a staged file's rows to the end of `dest`, then remove it.
///
/// With `header`, the staged file's first line is its CSV header: it has to be
/// the line `dest` starts with, since rows added under a different header are
/// read as the wrong columns, and it is left out because `dest` has it already.
/// A `dest` that does not end in a line break gets one first, so the first new
/// row is not run into its last line. A write that fails is cut back off, so
/// `dest` holds what it held before rather than part of a row.
fn append_staged(staged: &str, dest: &str, header: bool) -> Result<(), String> {
    use std::io::{BufRead, Read, Seek, Write};
    let mut rows = std::io::BufReader::new(std::fs::File::open(staged).map_err(|e| e.to_string())?);
    if header {
        let line = |r: &mut dyn BufRead| -> Result<String, String> {
            let mut l = String::new();
            r.read_line(&mut l).map_err(|e| e.to_string())?;
            Ok(l.trim_end_matches(['\r', '\n']).to_string())
        };
        let new = line(&mut rows)?;
        let old = line(&mut std::io::BufReader::new(
            std::fs::File::open(dest).map_err(|e| e.to_string())?,
        ))?;
        if new != old {
            let cut = |s: &str| s.chars().take(200).collect::<String>();
            return Err(format!(
                "the rows have the columns {} and the file starts with {}; nothing was added",
                cut(&new),
                cut(&old)
            ));
        }
    }
    let mut out = std::fs::OpenOptions::new()
        .read(true)
        .append(true)
        .open(dest)
        .map_err(|e| e.to_string())?;
    let len = out.metadata().map_err(|e| e.to_string())?.len();
    let written = (|| -> std::io::Result<()> {
        let mut last = [0u8];
        out.seek(std::io::SeekFrom::End(-1))?;
        out.read_exact(&mut last)?;
        if last[0] != b'\n' {
            out.write_all(b"\n")?;
        }
        std::io::copy(&mut rows, &mut out)?;
        out.sync_all()
    })();
    if let Err(e) = written {
        let _ = out.set_len(len);
        return Err(e.to_string());
    }
    drop(rows);
    std::fs::remove_file(staged).map_err(|e| format!("removing {}: {}", staged, e))
}

/// What a sink counts in place of its upstream: the rows it has just written,
/// read back from where they landed.
enum SelfCount {
    /// Counted in SQL: `from`, once `attach` (a DuckDB file) is attached
    /// read-only as `duckle_cnt`.
    Sql { attach: Option<String>, from: String },
    /// A CSV file, counted by [`count_csv_records`] once it is published.
    CsvRecords { path: String, header: bool },
}

/// Attaches a sink's DuckDB file read-only, as `duckle_cnt`, for its count.
fn attach_for_count(db: &str) -> String {
    format!("ATTACH '{}' AS duckle_cnt (READ_ONLY); ", sql_escape(db))
}

/// Records in a CSV file DuckDB wrote: the line breaks outside quotes, less a
/// header line. DuckDB quotes any field holding a line break and doubles a
/// quote inside one, so flipping on every quote leaves only the ends of records
/// outside. Read here rather than through DuckDB's CSV reader, which refuses a
/// line over its maximum size: a count that failed would fail a run whose write
/// had succeeded, and this one only has to find line breaks.
///
/// None for anything it cannot count exactly: a zstd file (no decoder here), or
/// a quote left open at the end, which DuckDB never writes.
fn count_csv_records(path: &str, header: bool) -> Option<u64> {
    use std::io::Read;
    let mut magic = [0u8; 4];
    let got = std::fs::File::open(path).ok()?.read(&mut magic).ok()?;
    let file = std::fs::File::open(path).ok()?;
    let mut reader: Box<dyn Read> = match &magic[..got] {
        [0x1f, 0x8b, ..] => Box::new(flate2::read::MultiGzDecoder::new(file)),
        [0x28, 0xb5, 0x2f, 0xfd] => return None,
        _ => Box::new(file),
    };
    let mut buf = vec![0u8; 1 << 16];
    let (mut quoted, mut breaks, mut last) = (false, 0u64, b'\n');
    loop {
        let n = reader.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        for &b in &buf[..n] {
            if b == b'"' {
                quoted = !quoted;
            } else if b == b'\n' && !quoted {
                breaks += 1;
            }
        }
        last = buf[n - 1];
    }
    if quoted {
        return None;
    }
    // A last record without a line break of its own still counts.
    let lines = breaks + u64::from(last != b'\n');
    Some(lines.saturating_sub(u64::from(header)))
}

/// `published`: the staged file has already been renamed onto its destination.
/// The per-stage path publishes a stage before it counts it; the batched path
/// counts inside its own script, before the publish.
fn sink_self_count(stage: &plan::Stage, published: bool) -> Option<SelfCount> {
    if stage.component_id == "snk.duckdb" {
        return duckdb_sink_self_count(stage);
    }
    let csv_header = match stage.sink_count {
        Some(plan::SinkCount::CsvRecords { header }) => Some(header),
        _ => None,
    };
    if stage.component_id != "snk.parquet" && csv_header.is_none() {
        return None;
    }
    // Absent means overwrite for a file sink, as at the direct-write check above.
    if !matches!(stage.sink_mode.as_deref(), None | Some("overwrite")) {
        return None;
    }
    if stage.sql.contains("PARTITION_BY") {
        return None;
    }
    // The staged file until it is published, the destination after. Counting
    // the staged name once it had been renamed found nothing, and the per-stage
    // path then re-ran the whole upstream to count instead.
    let path = match published {
        false => stage.staged_write.as_deref().or(stage.sink_path.as_deref()),
        true => stage.sink_path.as_deref(),
    }?;
    // read_parquet globs, and the sink wrote ONE literal file. Measured against
    // DuckDB 1.5.4: `o[12].parquet` expands and counts files this sink never
    // wrote, and `o{1,2}.parquet` raises "No files found that match the
    // pattern" - which in the batched path fails the marker COPY and, under
    // -bail, aborts a run whose write had already succeeded. Both are worse
    // than the pass this helper exists to avoid, so hand any glob character
    // back to the caller and let it count the relation instead.
    if !is_local_path(path) || path.contains(['*', '?', '[', '{']) {
        return None;
    }
    Some(match csv_header {
        Some(header) => SelfCount::CsvRecords { path: path.to_string(), header },
        None => SelfCount::Sql {
            attach: None,
            from: format!(
                "read_parquet('{}')",
                path.replace(std::path::MAIN_SEPARATOR, "/").replace('\'', "''")
            ),
        },
    })
}

/// A DuckDB file sink that replaced its table holds exactly this run's rows,
/// and DuckDB counts a table from its row-group metadata: 0.2 ms for 6M rows,
/// where a CSV source counting itself reads the whole file again - 84 s of a
/// 209 s load of 80M taxi rows. The sink's own SQL detaches the file when it
/// finishes, so the count attaches it again, read-only.
fn duckdb_sink_self_count(stage: &plan::Stage) -> Option<SelfCount> {
    // Absent means overwrite, as in build_db_sink. Every other mode leaves rows
    // in the table that this run did not write.
    if !matches!(stage.sink_mode.as_deref(), None | Some("overwrite")) {
        return None;
    }
    // A publish group keeps its attachment open across stages, and a runtime
    // spec writes some other way than the SQL whose table is counted here.
    if stage.publish_group.is_some() || stage.runtime.is_some() {
        return None;
    }
    let Some(plan::SinkCount::Table { database: db, table }) = &stage.sink_count else {
        return None;
    };
    // Re-opening is only safe for a file. `:memory:` is gone once the sink
    // detaches it, and `md:` or `s3://` would be a remote connection made for a
    // number - which, under the batched path's -bail, fails a run whose write
    // had already succeeded. A one-letter prefix is a Windows drive.
    let d = db.trim();
    let scheme = d.split_once(':').map_or(false, |(s, _)| s.len() > 1);
    if d.is_empty() || d.starts_with(':') || scheme {
        return None;
    }
    Some(SelfCount::Sql {
        attach: Some(db.clone()),
        from: format!("duckle_cnt.{}", plan::quote_ident(table)),
    })
}

/// Views whose row count a downstream sink will supply for free, so counting
/// them here would be a second pass over rows the sink is about to write.
///
/// The batched path gets away with a simpler test (lib.rs, `counted_by_sink`)
/// because it excludes looping and driver stages up front. This path runs them,
/// so three extra guards are load-bearing:
///
/// - EXACTLY ONE consumer. With a second sink on the same relation, whichever
///   runs first finds no recorded figure and pays the full count anyway, and
///   stage order between siblings is not fixed.
/// - NOT a direct-write source. There the source writes the sink's file itself
///   and the sink stage is skipped entirely, so nothing ever self-counts and the
///   view would keep `rows: None` forever.
/// - The name must BE a view stage we run. A sink's `from` is routinely
///   `<node>__reject`, `<node>__case_N` or a user alias, none of which is a node
///   id, and suppressing a count for one of those would silence the wrong node.
fn views_counted_by_sink<'a>(
    stages: &'a [plan::Stage],
    direct_sink_sources: &std::collections::HashSet<&str>,
) -> std::collections::HashSet<&'a str> {
    stages
        .iter()
        .filter(|s| sink_self_count(s, true).is_some())
        .filter_map(|s| s.from.as_deref())
        .filter(|f| !direct_sink_sources.contains(f))
        .filter(|f| stages.iter().filter(|o| o.from.as_deref() == Some(*f)).count() == 1)
        .filter(|f| {
            stages.iter().any(|v| {
                v.node_id == *f
                    && matches!(v.kind, plan::StageKind::View)
                    && !v.no_output_relation
            })
        })
        .collect()
}

/// Whether `own` is the failure `error` reports: the first line DuckDB gave,
/// without the engine's `query: ` prefix, appears in it.
fn same_failure(own: &str, error: &str) -> bool {
    let own = own.trim();
    let line = own.strip_prefix("query: ").unwrap_or(own).lines().next().unwrap_or("").trim();
    !line.is_empty() && error.contains(line)
}

fn is_local_path(p: &str) -> bool {
    let lower = p.to_ascii_lowercase();
    !["s3://", "gs://", "gcs://", "az://", "azure://", "http://", "https://"]
        .iter()
        .any(|scheme| lower.starts_with(scheme))
}

/// Parse the (possibly multiple) top-level JSON arrays the DuckDB CLI
/// prints in `-json` mode.
///
/// Lenient: output that stops parsing part way yields what was read so far.
/// That is right for a preview or a suggestion list, where junk on the end is
/// worth ignoring, and WRONG for the rows a sink is about to write - which is
/// why anything carrying data uses [`parse_json_arrays_checked`].
fn parse_json_arrays(s: &str) -> Vec<Vec<JsonValue>> {
    parse_json_arrays_checked(s).unwrap_or_else(|(arrays, _)| arrays)
}

/// The same parse, but saying so when the output was not JSON.
///
/// The CLI prints a non-finite double as the bare token `NaN` or `Infinity`,
/// which no JSON reader accepts. Swallowing that failure turned one such value
/// anywhere in a result into ZERO rows for the caller, and a sink that writes
/// zero rows and returns Ok reports a green run having written nothing at all -
/// over a target it may just have cleared. Louder is the only safe direction:
/// the rows either arrive or the stage fails.
///
/// On failure, returns the arrays read before the failure alongside the reason,
/// so the lenient wrapper keeps its old behaviour exactly.
#[allow(clippy::type_complexity)]
fn parse_json_arrays_checked(s: &str) -> Result<Vec<Vec<JsonValue>>, (Vec<Vec<JsonValue>>, String)> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let stream = serde_json::Deserializer::from_str(trimmed).into_iter::<JsonValue>();
    for value in stream {
        match value {
            Ok(JsonValue::Array(a)) => out.push(a),
            Ok(_) => {}
            Err(e) => return Err((out, e.to_string())),
        }
    }
    Ok(out)
}

/// Why the CLI output did not parse, in terms the author can act on.
fn json_bridge_failure(reason: &str, raw: &str) -> EngineError {
    // Named specifically when it is the known cause, because the generic
    // message would send the reader looking for a bug in their own data.
    if raw.contains("NaN") || raw.contains("Infinity") || raw.contains("-Infinity") {
        return EngineError::Query(format!(
            "the result contains a non-finite number (NaN or Infinity), which DuckDB prints \
             as a bare token that is not valid JSON, so the rows cannot be carried to this \
             node. Replace them upstream - for example `CASE WHEN isfinite(x) THEN x END` in \
             a Select or Custom SQL node - or cast the column to VARCHAR. ({reason})"
        ));
    }
    EngineError::Query(format!("the DuckDB output could not be read as JSON: {reason}"))
}

/// Turn one DuckDB `DESCRIBE` row into a Column.
/// #250: the raw `column_type` from a DESCRIBE row, kept verbatim.
fn describe_row_sql_type(v: &JsonValue) -> Option<String> {
    v.get("column_name")?;
    Some(
        v.get("column_type")
            .and_then(JsonValue::as_str)
            .unwrap_or("VARCHAR")
            .to_string(),
    )
}

fn parse_describe_row(v: &JsonValue) -> Option<Column> {
    let name = v.get("column_name")?.as_str()?.to_string();
    let type_name = v
        .get("column_type")
        .and_then(JsonValue::as_str)
        .unwrap_or("VARCHAR");
    let nullable = v
        .get("null")
        .and_then(JsonValue::as_str)
        .map(|s| !s.eq_ignore_ascii_case("NO"))
        .unwrap_or(true);
    Some(Column {
        tags: Vec::new(),
        name,
        data_type: map_duckdb_type(type_name),
        nullable,
        primary_key: None,
        format: None,
    })
}

/// #250: a type name a person WROTE, parsed strictly.
///
/// Accepts SQL spellings (`BIGINT`, `DECIMAL(18,3)`, `TIMESTAMP`) and Duckle's
/// own names (`int64`, `decimal`), so a test can be written in whichever
/// vocabulary its author thinks in.
///
/// `None` for anything unrecognised, which is the whole reason this is not
/// [`map_duckdb_type`]: that one falls back to String, so a typo in a test file
/// would quietly assert VARCHAR and pass against a VARCHAR column. An assertion
/// that cannot fail is worse than no assertion.
pub fn parse_type_name(t: &str) -> Option<DataType> {
    let raw = t.trim();
    if raw.is_empty() {
        return None;
    }
    // Duckle's own vocabulary first: these are exact, so they cannot be
    // confused with a SQL spelling.
    for dt in [
        DataType::String,
        DataType::Int32,
        DataType::Int64,
        DataType::Float32,
        DataType::Float64,
        DataType::Bool,
        DataType::Date,
        DataType::Timestamp,
        DataType::Time,
        DataType::Decimal,
        DataType::Json,
        DataType::Binary,
        DataType::Geometry,
    ] {
        if raw.eq_ignore_ascii_case(dt.name()) {
            return Some(dt);
        }
    }
    // SQL spellings, via the same table the engine uses to read a DESCRIBE - so
    // an assertion and a real column are judged by one rule. VARCHAR has to be
    // listed explicitly because map_duckdb_type reaches String by falling
    // through, which is exactly what must not happen for an unknown name.
    let base = raw.to_uppercase();
    let base = base.split('(').next().unwrap_or(&base).trim();
    if matches!(base, "VARCHAR" | "TEXT" | "STRING" | "CHAR" | "BPCHAR" | "UUID") {
        return Some(DataType::String);
    }
    let mapped = map_duckdb_type(raw);
    // Anything that only mapped because of the fallback is unknown.
    (mapped != DataType::String).then_some(mapped)
}

fn map_duckdb_type(t: &str) -> DataType {
    let upper = t.to_uppercase();
    let base = upper.split('(').next().unwrap_or(&upper).trim();
    match base {
        "BOOLEAN" | "BOOL" => DataType::Bool,
        "TINYINT" | "SMALLINT" | "INTEGER" | "INT" | "INT4" | "INT2" | "UTINYINT" | "USMALLINT"
        | "UINTEGER" => DataType::Int32,
        "BIGINT" | "INT8" | "HUGEINT" | "UBIGINT" => DataType::Int64,
        "REAL" | "FLOAT" | "FLOAT4" => DataType::Float32,
        "DOUBLE" | "FLOAT8" => DataType::Float64,
        "DECIMAL" | "NUMERIC" => DataType::Decimal,
        "DATE" => DataType::Date,
        "TIME" => DataType::Time,
        "TIMESTAMP" | "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_NS" | "TIMESTAMP_US"
        | "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => DataType::Timestamp,
        // VARIANT (DuckDB 2.0) holds JSON-like values, typed per row.
        "JSON" | "MAP" | "STRUCT" | "LIST" | "ARRAY" | "VARIANT" => DataType::Json,
        "BLOB" | "VARBINARY" => DataType::Binary,
        // DuckDB 1.5 made GEOMETRY a core type; DESCRIBE reports it plain or
        // parameterized ("geometry", "geometry('epsg:4326')"), both normalized to
        // GEOMETRY by the split('(') above. Surface it as a first-class geometry
        // type instead of falling through to string (issue #151).
        "GEOMETRY" => DataType::Geometry,
        _ => DataType::String,
    }
}

/// Map a SQL Server `system_type_name` (as returned by
/// sp_describe_first_result_set, e.g. "int", "nvarchar(4000)", "decimal(18,4)",
/// "sql_variant", "geometry") to a duckle DataType. Keys off the leading type
/// token; any length / precision in parentheses is ignored (#141).
fn map_sqlserver_type(system_type_name: &str) -> DataType {
    let base = system_type_name
        .split(['(', ' '])
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match base.as_str() {
        "bigint" => DataType::Int64,
        "int" | "smallint" | "tinyint" => DataType::Int32,
        "bit" => DataType::Bool,
        "decimal" | "numeric" | "money" | "smallmoney" => DataType::Decimal,
        "float" => DataType::Float64,
        "real" => DataType::Float32,
        "date" => DataType::Date,
        "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => DataType::Timestamp,
        "time" => DataType::Time,
        // SQL Server's `timestamp` / `rowversion` is an 8-byte binary, NOT a
        // datetime, so it lands here with the other binary types.
        "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => DataType::Binary,
        "geometry" | "geography" => DataType::Geometry,
        // char / varchar / text / nchar / nvarchar / ntext / uniqueidentifier /
        // xml / sql_variant / hierarchyid / sysname / ... render as text.
        _ => DataType::String,
    }
}

/// Build the preview SELECT expression for one SQL Server column. The types the
/// tiberius driver cannot decode in COLMETADATA (`sql_variant`, and the CLR UDTs
/// `geometry` / `geography` / `hierarchyid`) are converted to text server-side
/// so the sample-row probe never trips the panic; every other column is selected
/// as-is (#141).
fn sqlserver_preview_expr(name: &str, system_type_name: &str) -> String {
    let q = format!("[{}]", name.replace(']', "]]"));
    let base = system_type_name
        .split(['(', ' '])
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match base.as_str() {
        "sql_variant" => format!("CAST({} AS nvarchar(4000)) AS {}", q, q),
        "geometry" | "geography" => format!("{}.STAsText() AS {}", q, q),
        "hierarchyid" => format!("{}.ToString() AS {}", q, q),
        _ => q,
    }
}

pub(crate) fn sql_escape(s: &str) -> String {
    s.replace('\'', "''")
}

/// Build a `CREATE OR REPLACE SECRET` statement for a cloud format if
/// the options carry credentials. `secret_name` keeps per-source
/// secrets distinct so connections don't trample each other.
/// Compose the upsert + cleanup SQL that runs natively on the target
/// DB (through postgres_execute / mysql_execute), reading from the
/// staging table we just populated via ATTACH. Identifiers are native
/// to each family: double-quoted for Postgres, backticks for MySQL.
/// Build the native upsert statements to run on the target DB, one per
/// entry. Neither extension takes a multi-statement string any more: MySQL's
/// raises "Commands out of sync", and DuckDB 2.0's postgres_execute prepares
/// its SQL, which Postgres refuses with "cannot insert multiple commands into a
/// prepared statement" (1.5 sent it as a simple query). The caller keeps the
/// Postgres statements atomic by running them in one transaction.
fn build_native_upsert_sql(
    spec: &plan::UpsertSpec,
    set_cols: &[&String],
    data_cols: &[&String],
    target_native: &str,
    staging_native: &str,
) -> Vec<String> {
    match spec.family {
        plan::UpsertFamily::Postgres => {
            let key_list = spec
                .conflict_cols
                .iter()
                .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(", ");
            let conflict = if set_cols.is_empty() {
                format!("ON CONFLICT ({}) DO NOTHING", key_list)
            } else {
                let set_clause = set_cols
                    .iter()
                    .map(|c| {
                        let q = format!("\"{}\"", c.replace('"', "\"\""));
                        format!("{q} = EXCLUDED.{q}")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("ON CONFLICT ({}) DO UPDATE SET {}", key_list, set_clause)
            };
            match spec.delete_column.as_deref() {
                // No delete propagation: insert every staged row. Name the
                // columns explicitly (like the delete branch) so a subset /
                // reordered upstream maps by name and unprovided target columns
                // take their defaults, instead of a positional SELECT * that
                // requires every target column present in exact order.
                None => {
                    let col_list = data_cols
                        .iter()
                        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                        .collect::<Vec<_>>()
                        .join(", ");
                    vec![
                        format!(
                            "INSERT INTO {target} ({cols}) SELECT {cols} FROM {staging} {conflict}",
                            target = target_native,
                            staging = staging_native,
                            cols = col_list,
                            conflict = conflict
                        ),
                        format!("DROP TABLE {staging}", staging = staging_native),
                    ]
                }
                // Delete propagation: the flag column is staged but is not a
                // target column, so the INSERT lists explicit data columns and
                // skips flagged rows; a prior DELETE removes flagged keys.
                Some(dc) => {
                    let flag = format!("\"{}\"", dc.replace('"', "\"\""));
                    let (deletes, stays) =
                        plan::delete_flag_sql(&flag, &spec.delete_value, |v| v.replace('\'', "''"));
                    let col_list = data_cols
                        .iter()
                        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let removes = if spec.soft_delete_columns.is_empty() {
                        format!(
                            "DELETE FROM {target} WHERE ({keys}) IN (SELECT {keys} FROM {staging} WHERE {deletes})",
                            target = target_native,
                            staging = staging_native,
                            keys = key_list,
                            deletes = deletes,
                        )
                    } else {
                        // Keeping deleted rows: a flagged row sets only the
                        // soft-delete columns of the row with its key.
                        let q = |c: &str| format!("\"{}\"", c.replace('"', "\"\""));
                        let (flagged, _) =
                            plan::delete_flag_sql(&format!("s.{flag}"), &spec.delete_value, |v| v.replace('\'', "''"));
                        let set = spec.soft_delete_columns.iter().map(|c| format!("{c} = s.{c}", c = q(c))).collect::<Vec<_>>();
                        let on = spec.conflict_cols.iter().map(|c| format!("t.{c} = s.{c}", c = q(c))).collect::<Vec<_>>();
                        format!(
                            "UPDATE {target_native} AS t SET {} FROM {staging_native} AS s WHERE {} AND {flagged}",
                            set.join(", "),
                            on.join(" AND ")
                        )
                    };
                    vec![
                        removes,
                        format!(
                            "INSERT INTO {target} ({cols}) SELECT {cols} FROM {staging} WHERE {stays} {conflict}",
                            target = target_native,
                            staging = staging_native,
                            stays = stays,
                            cols = col_list,
                            conflict = conflict
                        ),
                        format!("DROP TABLE {staging}", staging = staging_native),
                    ]
                }
            }
        }
        plan::UpsertFamily::MySql => {
            // MySQL relies on the target's existing UNIQUE/PRIMARY KEY.
            // INSERT IGNORE is the fallback when there are no non-key
            // columns to update. The target is re-quoted with backticks
            // from the raw name (DuckDB's `target` uses double quotes, which
            // MySQL rejects unless ANSI_QUOTES is set).
            let target_native = match &spec.raw_schema {
                Some(s) => format!("`{}`.`{}`", s.replace('`', "``"), spec.raw_table.replace('`', "``")),
                None => format!("`{}`", spec.raw_table.replace('`', "``")),
            };
            let target_native = target_native.as_str();
            let on_dup = if set_cols.is_empty() {
                None
            } else {
                Some(
                    set_cols
                        .iter()
                        .map(|c| {
                            let q = format!("`{}`", c.replace('`', "``"));
                            format!("{q} = VALUES({q})")
                        })
                        .collect::<Vec<_>>()
                        .join(", "),
                )
            };
            match spec.delete_column.as_deref() {
                None => {
                    // Name the columns explicitly so a subset / reordered
                    // upstream maps by name; a positional SELECT * breaks when
                    // the target has extra / DB-managed columns or a different
                    // column order.
                    let col_list = data_cols
                        .iter()
                        .map(|c| format!("`{}`", c.replace('`', "``")))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let insert = if let Some(set_clause) = on_dup {
                        format!(
                            "INSERT INTO {target} ({cols}) SELECT {cols} FROM {staging} ON DUPLICATE KEY UPDATE {set}",
                            target = target_native,
                            staging = staging_native,
                            cols = col_list,
                            set = set_clause
                        )
                    } else {
                        format!(
                            "INSERT IGNORE INTO {target} ({cols}) SELECT {cols} FROM {staging}",
                            target = target_native,
                            staging = staging_native,
                            cols = col_list
                        )
                    };
                    vec![insert, format!("DROP TABLE {}", staging_native)]
                }
                Some(dc) => {
                    let flag = format!("`{}`", dc.replace('`', "``"));
                    let (deletes, stays) =
                        plan::delete_flag_sql(&flag, &spec.delete_value, |v| v.replace('\'', "''"));
                    let key_list = spec
                        .conflict_cols
                        .iter()
                        .map(|c| format!("`{}`", c.replace('`', "``")))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let col_list = data_cols
                        .iter()
                        .map(|c| format!("`{}`", c.replace('`', "``")))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let insert_head = match &on_dup {
                        Some(_) => format!("INSERT INTO {}", target_native),
                        None => format!("INSERT IGNORE INTO {}", target_native),
                    };
                    let on_dup_tail = match on_dup {
                        Some(set_clause) => format!(" ON DUPLICATE KEY UPDATE {}", set_clause),
                        None => String::new(),
                    };
                    let removes = if spec.soft_delete_columns.is_empty() {
                        format!(
                            "DELETE FROM {target} WHERE ({keys}) IN (SELECT {keys} FROM {staging} WHERE {deletes})",
                            target = target_native,
                            staging = staging_native,
                            keys = key_list,
                            deletes = deletes
                        )
                    } else {
                        let q = |c: &str| format!("`{}`", c.replace('`', "``"));
                        let (flagged, _) =
                            plan::delete_flag_sql(&format!("s.{flag}"), &spec.delete_value, |v| v.replace('\'', "''"));
                        let set = spec.soft_delete_columns.iter().map(|c| format!("t.{c} = s.{c}", c = q(c))).collect::<Vec<_>>();
                        let on = spec.conflict_cols.iter().map(|c| format!("t.{c} = s.{c}", c = q(c))).collect::<Vec<_>>();
                        format!(
                            "UPDATE {target_native} AS t JOIN {staging_native} AS s ON {} SET {} WHERE {flagged}",
                            on.join(" AND "),
                            set.join(", ")
                        )
                    };
                    vec![
                        removes,
                        format!(
                            "{head} ({cols}) SELECT {cols} FROM {staging} WHERE {stays}{tail}",
                            staging = staging_native,
                            stays = stays,
                            cols = col_list,
                            head = insert_head,
                            tail = on_dup_tail
                        ),
                        format!("DROP TABLE {}", staging_native),
                    ]
                }
            }
        }
    }
}

#[cfg(test)]
mod native_upsert_tests {
    use super::*;

    fn spec(family: plan::UpsertFamily, soft: &[&str]) -> plan::UpsertSpec {
        plan::UpsertSpec {
            family,
            attach: String::new(),
            target: "duckle_dst.\"app\".\"people\"".into(),
            from_view: "up".into(),
            raw_schema: Some("app".into()),
            raw_table: "people".into(),
            conflict_cols: vec!["id".into()],
            delete_column: Some("op".into()),
            delete_value: "delete".into(),
            soft_delete_columns: soft.iter().map(|s| s.to_string()).collect(),
        }
    }

    /// Keeping deleted rows: a flagged row updates only the soft-delete
    /// columns of the row with its key, and no statement deletes anything.
    #[test]
    fn a_soft_delete_updates_the_flag_columns_instead_of_deleting() {
        let cols: Vec<String> = ["id", "name", "deleted", "deleted_at"].iter().map(|s| s.to_string()).collect();
        let data: Vec<&String> = cols.iter().collect();
        let set: Vec<&String> = cols[1..].iter().collect();
        let soft = ["deleted", "deleted_at"];

        let pg = build_native_upsert_sql(&spec(plan::UpsertFamily::Postgres, &soft), &set, &data, "\"app\".\"people\"", "public.stage");
        assert_eq!(
            pg[0],
            "UPDATE \"app\".\"people\" AS t SET \"deleted\" = s.\"deleted\", \"deleted_at\" = s.\"deleted_at\" \
             FROM public.stage AS s WHERE t.\"id\" = s.\"id\" AND s.\"op\" IN ('delete', 'deleted')"
        );
        assert!(pg[1].starts_with("INSERT INTO \"app\".\"people\" (\"id\", \"name\", \"deleted\", \"deleted_at\") SELECT"), "{}", pg[1]);
        assert!(pg.iter().all(|s| !s.starts_with("DELETE")), "{pg:?}");

        let my = build_native_upsert_sql(&spec(plan::UpsertFamily::MySql, &soft), &set, &data, "", "stage");
        assert_eq!(
            my[0],
            "UPDATE `app`.`people` AS t JOIN stage AS s ON t.`id` = s.`id` \
             SET t.`deleted` = s.`deleted`, t.`deleted_at` = s.`deleted_at` WHERE s.`op` IN ('delete', 'deleted')"
        );
        assert!(my.iter().all(|s| !s.starts_with("DELETE")), "{my:?}");

        // Without soft-delete columns a flagged row is still deleted.
        let hard = build_native_upsert_sql(&spec(plan::UpsertFamily::Postgres, &[]), &set, &data, "\"app\".\"people\"", "public.stage");
        assert!(hard[0].starts_with("DELETE FROM \"app\".\"people\""), "{}", hard[0]);
    }

    /// GHSA-4v3p-f96j-26qp: a column's name comes from the data upstream (a
    /// CSV header, say), so a backtick in it is doubled in the update list too.
    #[test]
    fn a_backtick_in_a_column_name_is_doubled_in_the_update_list() {
        let cols: Vec<String> = ["id", "na`me"].iter().map(|s| s.to_string()).collect();
        let data: Vec<&String> = cols.iter().collect();
        let set: Vec<&String> = cols[1..].iter().collect();
        let mut plain = spec(plan::UpsertFamily::MySql, &[]);
        plain.delete_column = None;
        let my = build_native_upsert_sql(&plain, &set, &data, "", "stage");
        assert_eq!(
            my[0],
            "INSERT INTO `app`.`people` (`id`, `na``me`) SELECT `id`, `na``me` FROM stage \
             ON DUPLICATE KEY UPDATE `na``me` = VALUES(`na``me`)"
        );
    }
}

/// The credential family a source or sink belongs to, given its format string
/// (the component id minus the `src.` / `snk.` prefix).
///
/// MinIO, Cloudflare R2 and Backblaze B2 are S3-compatible: they are read
/// through the `s3://` scheme and share the `TYPE S3` secret, which is also the
/// only way the ENDPOINT and URL_STYLE their forms collect ever reach DuckDB.
/// Three places already aliased them - the run's secret collection, the view
/// SQL, and schema drift - and the inspect prelude was the fourth that did not,
/// so Autodetect on a MinIO bucket signed against real AWS with no credentials
/// and failed on a node that ran perfectly well. One function now, so a fifth
/// caller cannot disagree.
pub(crate) fn secret_family(format: &str) -> &str {
    match format {
        "minio" | "r2" | "b2" => "s3",
        other => other,
    }
}

pub(crate) fn secret_statement(
    format: &str,
    secret_name: &str,
    options: &JsonValue,
) -> Option<String> {
    let get = |k: &str| options.get(k).and_then(JsonValue::as_str);
    let sane = secret_name
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { '_' })
        .collect::<String>();
    match format {
        "s3" => {
            // S3-compatible (MinIO / R2 / B2) sets endpoint + url_style +
            // use_ssl. Empty / missing values are skipped so plain AWS S3
            // keeps its defaults.
            let endpoint = get("endpoint").filter(|s| !s.is_empty());
            let url_style = get("urlStyle").filter(|s| !s.is_empty());
            let use_ssl = get("useSsl").filter(|s| !s.is_empty());
            let mut parts = vec!["TYPE S3".to_string()];
            if get("cloudAuth") == Some("environment") {
                // No key in the pipeline: the AWS chain finds one where the run
                // is - env vars, a profile, SSO, IRSA, an instance or container
                // role. It fails at create when there is none, so a run with no
                // identity stops there rather than as a 403 on the first read.
                // Keys still in the form are not sent: they would win.
                parts.push("PROVIDER credential_chain".to_string());
                if let Some(r) = get("region").map(str::trim).filter(|s| !s.is_empty()) {
                    parts.push(format!("REGION '{}'", sql_escape(r)));
                }
            } else {
                let key = get("accessKey")?;
                let sec = get("secretKey")?;
                let region = get("region").unwrap_or("us-east-1");
                parts.push(format!("KEY_ID '{}'", sql_escape(key)));
                parts.push(format!("SECRET '{}'", sql_escape(sec)));
                parts.push(format!("REGION '{}'", sql_escape(region)));
                if let Some(s) = get("sessionToken") {
                    parts.push(format!("SESSION_TOKEN '{}'", sql_escape(s)));
                }
            }
            if let Some(e) = endpoint {
                parts.push(format!("ENDPOINT '{}'", sql_escape(e)));
            }
            if let Some(u) = url_style {
                parts.push(format!("URL_STYLE '{}'", sql_escape(u)));
            }
            if let Some(s) = use_ssl {
                // DuckDB takes USE_SSL as a bool literal, not a string.
                parts.push(format!("USE_SSL {}", s));
            }
            Some(format!(
                "CREATE OR REPLACE SECRET secret_{} ({});",
                sane,
                parts.join(", ")
            ))
        }
        "gcs" => {
            let key = get("accessKey")?;
            let sec = get("secretKey")?;
            let mut parts = vec![
                "TYPE GCS".to_string(),
                format!("KEY_ID '{}'", sql_escape(key)),
                format!("SECRET '{}'", sql_escape(sec)),
            ];
            // A regional bucket has to be asked for in its own region. The form takes
            // one and it was not put into the secret, so the request went out with no
            // region and the store answered 404 for a bucket that is there.
            //
            // Only when given: a bucket that never needed one keeps working as before,
            // and a blank is the same as not given - an empty region is the thing that
            // was wrong in the first place.
            if let Some(r) = get("region").map(str::trim).filter(|s| !s.is_empty()) {
                parts.push(format!("REGION '{}'", sql_escape(r)));
            }
            // The rest of what the form already asks for, and none of which was reaching
            // the secret either: an interoperability or private endpoint, the path/vhost
            // style that goes with one, whether to use TLS, and a temporary token. DuckDB
            // takes all of them on a GCS secret exactly as it does on an S3 one.
            if let Some(e) = get("endpoint").map(str::trim).filter(|s| !s.is_empty()) {
                parts.push(format!("ENDPOINT '{}'", sql_escape(e)));
            }
            if let Some(u) = get("urlStyle").map(str::trim).filter(|s| !s.is_empty()) {
                parts.push(format!("URL_STYLE '{}'", sql_escape(u)));
            }
            if let Some(t) = get("sessionToken").map(str::trim).filter(|s| !s.is_empty()) {
                parts.push(format!("SESSION_TOKEN '{}'", sql_escape(t)));
            }
            if let Some(v) = get("useSsl").map(str::trim).filter(|s| !s.is_empty()) {
                // A bool literal, not a string - the same as the S3 secret takes.
                parts.push(format!("USE_SSL {}", v));
            }
            Some(format!(
                "CREATE OR REPLACE SECRET secret_{} ({});",
                sane,
                parts.join(", ")
            ))
        }
        "azureblob" => {
            let account = get("accountName")?;
            if get("cloudAuth") == Some("environment") {
                // A managed identity, workload identity, the Azure CLI or the
                // environment, by DuckDB's default chain. Never without the
                // account: that secret is an INTERNAL error at the first read.
                let account = Some(account.trim()).filter(|a| !a.is_empty())?;
                return Some(format!(
                    "CREATE OR REPLACE SECRET secret_{} (TYPE AZURE, PROVIDER credential_chain, ACCOUNT_NAME '{}');",
                    sane,
                    sql_escape(account)
                ));
            }
            let key = get("accountKey")?;
            Some(format!(
                "CREATE OR REPLACE SECRET secret_{} (TYPE AZURE, CONNECTION_STRING 'DefaultEndpointsProtocol=https;AccountName={};AccountKey={};EndpointSuffix=core.windows.net');",
                sane,
                sql_escape(account),
                sql_escape(key)
            ))
        }
        _ => None,
    }
}

/// CREATE SECRET statements for every cloud source/sink with creds.
pub(crate) fn collect_pipeline_secrets(doc: &PipelineDoc) -> Vec<String> {
    let mut out = Vec::new();
    for node in &doc.nodes {
        let id = match node.data.component_id.as_deref() {
            Some(s) => s,
            None => continue,
        };
        // S3-compatible (plain S3 + MinIO / R2 / B2) all use the same
        // CREATE SECRET (TYPE S3) machinery; the MinIO / R2 / B2 variants add
        // ENDPOINT + URL_STYLE in the form. The alias is `secret_family` so this
        // and the inspect prelude cannot drift apart again.
        let bare = id.split_once('.').map(|(_, f)| f).unwrap_or(id);
        let format = match secret_family(bare) {
            f @ ("s3" | "gcs" | "azureblob") => f,
            _ => continue,
        };
        if let Some(props) = node.data.properties.as_ref() {
            if let Some(stmt) = secret_statement(format, &node.id, props) {
                out.push(stmt);
            }
        }
    }
    out
}

// ---- Streaming events + run result -------------------------------------

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum PipelineEvent {
    Started {
        total_stages: u32,
    },
    StageStarted {
        node_id: String,
        label: String,
        kind: String,
    },
    StageFinished {
        node_id: String,
        kind: String,
        status: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        rows: Option<u64>,
        duration_ms: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// The compiled SQL that failed (redacted) - present only on error, so
        /// every component's failure carries the exact statement for tracebacks.
        #[serde(skip_serializing_if = "Option::is_none")]
        sql: Option<String>,
    },
    Cancelled,
    /// A diagnostic line from a ctl.log / ctl.warn node (and, on failure,
    /// the ctl.die message). `level` is "info" / "warn" / "error".
    Log {
        node_id: String,
        level: String,
        message: String,
    },
    /// The outcome of a qa.assert, pass or fail. `detail` says what failed.
    Assertion {
        node_id: String,
        description: String,
        passed: bool,
        detail: String,
    },
    Finished {
        status: String,
        duration_ms: u64,
    },
}

/// Prefix a runtime stage's message with this to report that node as
/// `unchanged` rather than `ok`: it checked its source successfully and there
/// was nothing to do.
///
/// A marker in the message rather than a change to the return type, because
/// every runtime arm returns `Result<String, EngineError>` and threading a new
/// type through all of them to carry one bit is not worth it. The control
/// characters make a collision with real message text impossible, and the
/// executor strips it before anyone sees the message.
///
/// NODE level only. The run status stays ok/error/cancelled, so nothing that
/// keys off it - alerts, plans, exit codes, the scheduler, the batch ledger,
/// the console, the desktop UI - can misread a quiet poll as a failure.
pub(crate) const UNCHANGED_MARKER: &str = "\u{1}unchanged\u{1}";

/// #258: a stage stopped at a ceiling it was given. What follows the second
/// marker is the machine-readable reason (`budget:maxRequests`), then a space,
/// then the sentence for a person.
///
/// A marker rather than a status value, for the same reason `unchanged` is one:
/// `status` is read in about forty places and a value none of them know turns a
/// deliberate stop into a page or a red CI job.
pub(crate) const INCOMPLETE_MARKER: &str = "\u{1}incomplete\u{1}";

/// Split an `INCOMPLETE_MARKER` message into (reason, text).
pub(crate) fn split_incomplete(msg: &str) -> Option<(String, String)> {
    let rest = msg.strip_prefix(INCOMPLETE_MARKER)?;
    let (reason, text) = rest.split_once(' ').unwrap_or((rest, ""));
    Some((reason.to_string(), text.to_string()))
}

/// Split an `unchanged` marker off a stage message.
pub(crate) fn split_unchanged(msg: &str) -> (bool, String) {
    match msg.strip_prefix(UNCHANGED_MARKER) {
        Some(rest) => (true, rest.to_string()),
        None => (false, msg.to_string()),
    }
}

/// Did this run do any publishable work?
///
/// A node being unchanged is normal and says nothing about the run; the RUN is
/// unchanged only when it checked, found nothing, and wrote nothing. A run
/// where one source was unchanged and another loaded rows is an ordinary `ok`.
pub(crate) fn run_was_unchanged(
    nodes: &std::collections::BTreeMap<String, NodeRunStatus>,
) -> bool {
    nodes.values().any(|n| n.status == "unchanged")
        && !nodes
            .values()
            .filter(|n| n.kind.as_deref() == Some("sink"))
            .any(|n| n.rows.unwrap_or(0) > 0)
}

/// The resource and performance pragmas every DuckDB invocation opens with.
///
/// ONE builder, used by both execution paths. They had a copy each and had
/// already drifted: the per-stage path gave each run its own spill
/// subdirectory - the fix for a real collision, where four concurrent
/// spilling queries sharing one temp directory lost 3 of 12 to segfaults and
/// "Failed to delete file" - and the batched path still pointed every run at
/// the same directory. A second copy of a setting is a second chance to miss
/// one.
/// The resource limits this process will actually apply, for the record.
///
/// #278: the budget is settable but was nowhere in the signed manifest, so a
/// run that spilled differently from another could not be told apart from one
/// that was given different limits. Only what is SET appears: an absent key
/// means DuckDB's own default, and inventing a value for it would claim a
/// setting nobody chose.
pub fn effective_resource_limits() -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    for (env, key) in [
        ("DUCKLE_MEMORY_LIMIT", "memoryLimit"),
        ("DUCKLE_THREADS", "threads"),
        ("DUCKLE_TEMP_DIR", "tempDirectory"),
        ("DUCKLE_MAX_TEMP_DIR_SIZE", "maxTempDirectorySize"),
        ("DUCKLE_ASYNC_THREADS", "asyncThreads"),
        ("DUCKLE_READ_AHEAD_DEPTH", "readAheadDepth"),
        // GPU acceleration as asked for: a GPU sums floats in another order.
        ("DUCKLE_GPU", "gpu"),
        // Multi-server mode and where it ran; never the token.
        ("DUCKLE_EXECUTION", "execution"),
        ("DUCKLE_QUACK_SERVERS", "quackServers"),
    ] {
        if let Some(v) = std::env::var(env).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty()) {
            out.insert(key.to_string(), v);
        }
    }
    out
}

pub(crate) fn resource_pragmas(
    run_db: Option<&std::path::Path>,
    stage_memory_mb: Option<u32>,
    // The run has the GPU: every DuckDB process it starts loads Sirius.
    gpu: Option<&crate::gpu::GpuRun>,
) -> String {
    // Always on. These flip DuckDB defaults that cost ETL throughput.
    //
    // SET, never `PRAGMA x=...`: DuckDB 2.0 deprecates that form and prints a
    // warning on stdout, ahead of the results, for each one. SET reads the same
    // on 1.5. enable_object_cache is gone: a no-op since 1.5, retired in 2.0.
    let mut p = String::from(
        "SET preserve_insertion_order=false;\n\
         SET enable_progress_bar=false;\n",
    );
    // #290: where the policy restricts the network, take DuckDB off it too.
    // First, so nothing in the run can get a request out ahead of it.
    if crate::policy::duckdb_external_io_denied() {
        p.push_str(crate::policy::DUCKDB_OFF_NETWORK);
    }
    let env = |k: &str| {
        std::env::var(k)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let mem = stage_memory_mb
        .map(|mb| format!("{}MB", mb))
        .or_else(|| env("DUCKLE_MEMORY_LIMIT"));
    if let Some(m) = mem {
        p.push_str(&format!("SET memory_limit='{}';\n", m.replace('\'', "''")));
    }
    if let Some(t) = env("DUCKLE_THREADS") {
        if let Ok(n) = t.parse::<u32>() {
            if n > 0 {
                p.push_str(&format!("SET threads={};\n", n));
            }
        }
    }
    // DuckDB 2.0 reads object storage and HTTP on a pool of I/O threads of its
    // own (4 x cores by default, up to 256) with a read-ahead budget, and
    // neither follows `threads`. Sent only when asked for: 1.5 refuses both.
    // Ranges are DuckDB's to police, so a bad depth fails the run by name.
    if let Some(n) = env("DUCKLE_ASYNC_THREADS").and_then(|t| t.parse::<u32>().ok()) {
        p.push_str(&format!("SET async_threads={};\n", n));
    }
    if let Some(n) = env("DUCKLE_READ_AHEAD_DEPTH").and_then(|t| t.parse::<i64>().ok()) {
        p.push_str(&format!("SET read_ahead_depth={};\n", n));
    }
    // Without this DuckDB's default cap is "90% of available disk space", so
    // one unexpectedly large join can fill the volume the OS is on and take
    // unrelated services with it. On a shared machine that is the difference
    // between one slow pipeline and an outage.
    if let Some(sz) = env("DUCKLE_MAX_TEMP_DIR_SIZE") {
        p.push_str(&format!(
            "SET max_temp_directory_size='{}';\n",
            sz.replace('\'', "''")
        ));
    }
    if let Some(d) = env("DUCKLE_TEMP_DIR") {
        // A private subdirectory per run. Pointing every run at one directory
        // is what a user does to move spill onto a bigger disk, and it
        // silently made concurrent runs unsafe.
        let target = match run_db.and_then(|db| db.file_name()) {
            Some(nm) => {
                let sub = std::path::Path::new(&d).join(nm);
                match std::fs::create_dir_all(&sub) {
                    Ok(()) => sub.to_string_lossy().into_owned(),
                    Err(_) => d.clone(),
                }
            }
            None => d.clone(),
        };
        p.push_str(&format!(
            "SET temp_directory='{}';\n",
            target.replace('\'', "''").replace('\\', "/")
        ));
    }
    // Last, after every setting above: Sirius reads its own config when it
    // starts, and nothing it does depends on these being set first.
    if let Some(run) = gpu {
        p.push_str(&crate::gpu::session_sql(run));
    }
    p
}

/// A state write held until the run succeeds.
///
/// `prior` carries what was on disk when this run READ that state, for writes
/// where somebody else may have changed it since. An operator can move a
/// watermark through the backfill panel, the CLI, the API or MCP while a run
/// is in flight; without this the run's flush lands afterwards and silently
/// undoes their change, and the next run resumes from the position they
/// thought they had replaced.
///
/// A lock would not do here: only scheduled runs take one (serve.rs), and
/// extending it to every run would deadlock a parallel `ctl.foreach` whose
/// children re-enter the same named-run path. Comparing what we read is
/// cheaper, covers every run path, and also catches an edit that lands between
/// the read and the flush - which a lock taken at the start would not.
#[derive(Debug, Clone)]
pub(crate) struct PendingWrite {
    pub path: std::path::PathBuf,
    pub value: JsonValue,
    pub prior: PriorState,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PriorState {
    /// Write whatever is there. For outputs like a model card, which nobody
    /// hand-edits between a run reading and writing them.
    Unchecked,
    /// What the run read. `None` means the file did not exist then.
    Was(Option<String>),
}

impl PendingWrite {
    /// Resumable position state, whose write must not clobber a mid-run edit.
    pub(crate) fn state(
        path: std::path::PathBuf,
        value: JsonValue,
        prior: Option<String>,
    ) -> Self {
        Self { path, value, prior: PriorState::Was(prior) }
    }

    /// An output, written unconditionally.
    pub(crate) fn output(path: std::path::PathBuf, value: JsonValue) -> Self {
        Self { path, value, prior: PriorState::Unchecked }
    }
}

/// Read a state file as raw text for the conflict check. Missing reads as
/// `None`, which is a real prior state: "there was nothing here when I looked".
pub(crate) fn read_state_snapshot(path: &std::path::Path) -> Option<String> {
    std::fs::read_to_string(path).ok()
}

/// Where a position waits when the run that reached it could not put it in
/// place (#406): beside the node's state file, as `<node>.json.unrecorded`.
/// Not a `.json`, so nothing that lists state reads it as a node of its own.
pub(crate) fn unrecorded_path(state: &std::path::Path) -> std::path::PathBuf {
    let mut name = state.as_os_str().to_owned();
    name.push(".unrecorded");
    std::path::PathBuf::from(name)
}

/// Put `value` at `path` through a temp file renamed over it, so a reader never
/// sees half a file: a model pointer is read by other pipelines while this one
/// runs, and a torn read there is a wrong answer rather than an error. On
/// Windows rename replaces the destination, so removing it first would only
/// open a window where it does not exist. The error names the path and the step.
fn write_state_file(path: &std::path::Path, value: &JsonValue) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("{}: create {}: {}", path.display(), parent.display(), e))?;
    }
    let text = serde_json::to_string_pretty(value).map_err(|e| format!("{}: serialize: {}", path.display(), e))?;
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = std::path::PathBuf::from(tmp);
    std::fs::write(&tmp, text).map_err(|e| format!("{}: write: {}", path.display(), e))?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("{}: rename into place: {}", path.display(), e)
    })
}

/// Keep the position a run reached beside its state file, for the next run to
/// put in place (#406). `prior` is what the run read, so that run can tell
/// whether anybody moved the position in between. `None` when not even this
/// file can be written.
fn keep_unrecorded(path: &std::path::Path, value: &JsonValue, prior: &Option<String>) -> Option<std::path::PathBuf> {
    let side = unrecorded_path(path);
    write_state_file(&side, &serde_json::json!({ "prior": prior, "value": value }))
        .ok()
        .map(|()| side)
}

/// Put in place every position an earlier run of this pipeline reached but
/// could not record, before anything reads state (#406).
///
/// That run's sinks had written, so starting from the position before it reads
/// those rows again, and an appending sink holds them twice. A position changed
/// since then - through the backfill tools or by hand - wins, as a change made
/// during a run wins over its flush, and the kept one is dropped with a note.
/// One that still cannot be put in place, or whose state cannot be read to
/// check, is an error: the run must not start.
pub(crate) fn settle_unrecorded(dir: &std::path::Path) -> Result<Vec<String>, String> {
    let mut notes = Vec::new();
    // qa.baseline keeps its state a folder down, in `baselines/`.
    let mut folders = vec![dir.to_path_buf()];
    while let Some(folder) = folders.pop() {
        let Ok(entries) = std::fs::read_dir(&folder) else {
            continue;
        };
        for entry in entries.flatten() {
            let side = entry.path();
            if side.is_dir() {
                folders.push(side);
                continue;
            }
            let file_name = entry.file_name();
            let Some(state_name) = file_name
                .to_str()
                .and_then(|n| n.strip_suffix(".unrecorded"))
                .filter(|n| n.ends_with(".json"))
            else {
                continue;
            };
            let state = side.with_file_name(state_name);
            let still = |why: String| {
                format!(
                    "the position the last run reached is still not recorded: {why}. This run did not start, \
                     so nothing was read twice. The position is kept in {}; delete that file to read those rows again instead.",
                    side.display()
                )
            };
            let kept = std::fs::read_to_string(&side)
                .ok()
                .and_then(|t| serde_json::from_str::<JsonValue>(&t).ok())
                .and_then(|v| {
                    let prior = v.get("prior").and_then(JsonValue::as_str).map(String::from);
                    v.get("value").cloned().map(|value| (prior, value))
                });
            let Some((prior, value)) = kept else {
                return Err(still(format!("{} cannot be read", side.display())));
            };
            let current = match std::fs::read_to_string(&state) {
                Ok(text) => Some(text),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => return Err(still(format!("{}: read: {}", state.display(), e))),
            };
            if current != prior {
                let _ = std::fs::remove_file(&side);
                notes.push(format!(
                    "{} changed after the run that reached the position kept in {} failed to record it, so that position was dropped and the change stands",
                    state.display(),
                    side.display()
                ));
                continue;
            }
            write_state_file(&state, &value).map_err(still)?;
            let _ = std::fs::remove_file(&side);
        }
    }
    Ok(notes)
}

/// One artifact a run read or wrote, as the provenance manifest needs it.
///
/// #247: a pipeline whose most important boundary is "we pulled this PDF
/// bundle out of B2 and parsed it" had that boundary invisible to the signed
/// manifest, which pinned only local file inputs by path. A remote object has
/// no path, so it recorded nothing at all.
///
/// The fields are what can honestly be known about a remote object, in
/// descending order of strength: a sha256 when the bytes actually passed
/// through us, and otherwise the ETag with the size and mtime - none of which
/// is a content hash, but all of which is comparable to itself across runs.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactRef {
    pub node: String,
    /// "input" for something the run read, "output" for something it wrote.
    pub role: String,
    pub uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<i64>,
    /// Present only when the bytes passed through this run. An artifact that
    /// was merely OBSERVED has no hash, and claiming one would be a lie.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified_at: Option<String>,
}

/// How many artifacts one run records before it stops. A copy of a hundred
/// thousand files would otherwise put a hundred thousand entries in a signed
/// manifest; the count of what was dropped is recorded instead, so a truncated
/// list never reads as a complete one.
pub const ARTIFACT_RECORD_CAP: usize = 1000;

#[derive(Debug, Serialize)]
pub struct RunResult {
    /// #305: the output-cache key each node's result was stored under, when it
    /// had one. Carried so a run can record what it produced in terms a later
    /// retry can verify: "node D succeeded" says nothing about whether D's
    /// output still exists, and a content key does.
    ///
    /// Empty for every node that is not cache-eligible, which is most of them,
    /// so it is skipped when empty rather than padding every API response.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub cache_keys: std::collections::BTreeMap<String, String>,
    pub status: String,
    pub duration_ms: u64,
    pub nodes: std::collections::BTreeMap<String, NodeRunStatus>,
    pub preview: Vec<NodePreview>,
    /// The rows a link carried when they are not its source step's own preview:
    /// what a reject, filter or switch-case port sent on. A main-port link carries
    /// the step's entry in `preview`, so it is not repeated here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub link_previews: Vec<LinkPreview>,
    /// Where a run that asked for breakpoints stopped, and the rows that made it
    /// stop. Present only when `status` is "stopped".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopped_at: Option<BreakpointHit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Coarse bucket of `error` (see error_category) - present only on failure.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    /// The run checked its sources, found nothing changed, and wrote nothing.
    ///
    /// Beside `status`, not a fourth status value. A healthy poll can be
    /// unchanged hundreds of times between real updates and that is worth
    /// counting separately - but `status` is read in about forty places, and a
    /// value none of them know turns a quiet poll into a page, a failed plan
    /// step or a red CI job. `plans.rs` also already uses "skipped" for the
    /// opposite meaning (a step an earlier failure stopped from running).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unchanged: bool,
    /// #258: the run produced rows, they are correct, and they are not all of
    /// them - a stage stopped at a ceiling it was given.
    ///
    /// Beside `status` for the same reason as `unchanged`, and distinct from it
    /// in the one way that matters: `unchanged` does not stop anything
    /// downstream, because there was nothing to stop. This does, because there
    /// is a partial dataset that must not be published.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub incomplete: bool,
    /// Why, machine-readable (`budget:maxRequests`). Alerting has to tell "we
    /// hit the ceiling" apart from "it broke", and a sentence cannot be matched
    /// on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_reason: Option<String>,
    /// Remote objects this run read or wrote, for the provenance manifest.
    /// Capped at ARTIFACT_RECORD_CAP; `artifacts_truncated` says how many more
    /// there were.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<ArtifactRef>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub artifacts_truncated: bool,
}

impl RunResult {
    fn failed(start: Instant, error: String) -> Self {
        let category = error_category::categorize_error(&error);
        RunResult {
            cache_keys: Default::default(),
            status: "error".into(),
            duration_ms: start.elapsed().as_millis() as u64,
            nodes: Default::default(),
            preview: Vec::new(),
            link_previews: Vec::new(),
            stopped_at: None,
            error: Some(error),
            category: Some(category.into()),
            // A failure is never "nothing to do".
            unchanged: false,
            incomplete: false,
            incomplete_reason: None,
            artifacts: Vec::new(),
            artifacts_truncated: false,
        }
    }
}

/// What the end of a run reports, read from the document once. The batched
/// path is handed this rather than the document, as it is the column tags.
pub(crate) struct EndOfRun {
    /// "Log row count": ticked nodes, with their labels.
    log_row_count: std::collections::BTreeMap<String, String>,
    /// #101: quality checks whose failing rows leave the main output.
    reject_watch: std::collections::BTreeMap<String, RejectWatch>,
    /// Each node's main input, from a main-to-main edge: the way up from a
    /// failed step to the view whose body raised ([`DuckdbEngine::culprit_of`]).
    main_input: std::collections::BTreeMap<String, String>,
}

struct RejectWatch {
    label: String,
    /// The node feeding its main input, whose row count is the check's input.
    input: String,
    /// Whether anything reads its reject port.
    wired: bool,
}

/// Quality checks whose pass and reject outputs split their input, so what
/// they rejected is input rows minus output rows.
const REJECTING_CHECKS: [&str; 7] = [
    "qa.notnull",
    "qa.schemavalidate",
    "qa.range",
    "qa.regex",
    "qa.unique",
    "qa.outlier",
    "qa.refintegrity",
];

impl EndOfRun {
    pub(crate) fn from_doc(doc: &PipelineDoc) -> Self {
        let main = |h: &Option<String>| matches!(h.as_deref(), None | Some("") | Some("main"));
        let log_row_count = doc
            .nodes
            .iter()
            .filter(|n| {
                n.data.properties.as_ref().and_then(|p| p.get("logRowCount")).and_then(|v| v.as_bool())
                    == Some(true)
            })
            .map(|n| (n.id.clone(), n.data.label.clone()))
            .collect();
        let reject_watch = doc
            .nodes
            .iter()
            .filter(|n| REJECTING_CHECKS.contains(&n.data.component_id.as_deref().unwrap_or("")))
            // warn keeps every row on the main output and fail stops the run,
            // so only reject (the default) takes rows away.
            .filter(|n| {
                let on_fail = n
                    .data
                    .properties
                    .as_ref()
                    .and_then(|p| p.get("onFail"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                on_fail.is_empty() || on_fail == "reject"
            })
            .filter_map(|n| {
                // Only from a main-to-main edge is the upstream's count the
                // check's input; anything else is not a count this can use.
                let input = doc
                    .edges
                    .iter()
                    .find(|e| e.target == n.id && main(&e.target_handle) && main(&e.source_handle))?
                    .source
                    .clone();
                let wired = doc.edges.iter().any(|e| {
                    e.source == n.id && matches!(e.source_handle.as_deref(), Some("reject") | Some("filter"))
                });
                Some((n.id.clone(), RejectWatch { label: n.data.label.clone(), input, wired }))
            })
            .collect();
        let main_input = doc
            .edges
            .iter()
            .filter(|e| main(&e.target_handle) && main(&e.source_handle))
            .map(|e| (e.target.clone(), e.source.clone()))
            .collect();
        Self { log_row_count, reject_watch, main_input }
    }
}

/// What the end of the run says, sent by BOTH execution paths just before it
/// finishes - the one point where every count is settled.
fn end_of_run(
    stages: &[plan::Stage],
    nodes: &mut std::collections::BTreeMap<String, NodeRunStatus>,
    end: &EndOfRun,
    on_event: &mut dyn FnMut(PipelineEvent),
) {
    // #101: rows a quality check rejected, on its node. Rows that went nowhere
    // are also a warning: a check with nothing on its reject port discarded
    // them, and the run otherwise reported ok without a word about it.
    for stage in stages {
        let Some(w) = end.reject_watch.get(&stage.node_id) else { continue };
        let rows_in = nodes.get(&w.input).and_then(|n| n.rows);
        let rows_out = nodes.get(&stage.node_id).and_then(|n| n.rows);
        let (Some(rows_in), Some(rows_out)) = (rows_in, rows_out) else { continue };
        let Some(rejected) = rows_in.checked_sub(rows_out).filter(|n| *n > 0) else { continue };
        let what = if w.wired {
            format!("{rejected} rows failed the check and went to its reject port")
        } else {
            format!("{rejected} rows failed the check and were dropped: nothing is connected to its reject port")
        };
        if let Some(st) = nodes.get_mut(&stage.node_id) {
            st.note = Some(match st.note.take().filter(|n| !n.trim().is_empty()) {
                Some(prev) => format!("{prev}; {what}"),
                None => what.clone(),
            });
        }
        if !w.wired {
            on_event(PipelineEvent::Log {
                node_id: stage.node_id.clone(),
                level: "warn".into(),
                message: format!("{}: {what}", w.label),
            });
        }
    }
    row_count_logs(stages, nodes, &end.log_row_count, on_event);
}

/// "Log row count": each ticked node's final count as a log line, in stage
/// order, sent by BOTH execution paths just before the run finishes. Not at the
/// node's own finish, because only then is every count settled - on the
/// per-stage path a view feeding a self-counting sink has its figure back-filled
/// from the sink afterwards.
fn row_count_logs(
    stages: &[plan::Stage],
    nodes: &std::collections::BTreeMap<String, NodeRunStatus>,
    wanted: &std::collections::BTreeMap<String, String>,
    on_event: &mut dyn FnMut(PipelineEvent),
) {
    for stage in stages {
        let (Some(label), Some(rows)) =
            (wanted.get(&stage.node_id), nodes.get(&stage.node_id).and_then(|n| n.rows))
        else {
            continue;
        };
        on_event(PipelineEvent::Log {
            node_id: stage.node_id.clone(),
            level: "info".into(),
            message: format!("{label}: {rows} rows"),
        });
    }
}

#[derive(Debug, Serialize)]
pub struct NodeRunStatus {
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The node's component id (`src.rest`, `xf.filter`, ...), so metrics and
    /// diffs can group by WHAT ran rather than only by node id. Absent for
    /// stages back-filled without a component.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub component: Option<String>,
    /// What the node reported on SUCCESS, when it had something to say.
    ///
    /// Driver connectors already return a sentence describing what they did -
    /// "compact: files 4 -> 1", "changed: 2 of 40 entries changed" - and it was
    /// being thrown away for every successful stage, so the only way to see it
    /// was to read stderr. A maintenance run that has to record what it did
    /// (#279) needs somewhere for that to live, and so does every other node
    /// that was already producing one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Coarse error bucket (auth/network/timeout/oom/disk/schema/syntax/
    /// cancelled/other) - present only when `error` is. See error_category.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
    /// The compiled SQL statement that failed, redacted - present only on
    /// error, so any component's failure shows the exact statement DuckDB
    /// rejected (easy tracebacks for every node).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct NodePreview {
    pub node_id: String,
    pub columns: Vec<Column>,
    pub rows: Vec<JsonValue>,
    /// #250: the DuckDB type exactly as DESCRIBE reported it, aligned with
    /// `columns` by index.
    ///
    /// `Column.data_type` collapses `DECIMAL(18,3)` to `decimal`, which is
    /// right for the schema model and wrong for an assertion about precision:
    /// `DECIMAL(18,3)` becoming `DECIMAL(10,2)` can round, lose precision or
    /// overflow while reading as the same broad type. Kept beside rather than
    /// inside `Column`, because precision is a fact about THIS run's relation,
    /// not part of the declared-schema vocabulary.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sql_types: Vec<String>,
}

/// A breakpoint a run will stop at: a link and the condition on its rows.
struct ArmedBreakpoint {
    edge_id: String,
    source: String,
    target: String,
    port: String,
    condition: String,
}

/// A breakpoint that matched: the link it is on, its condition, how many of the
/// link's rows matched, and the first of them. `preview.node_id` is the step the
/// link leaves, so that step's masking rules apply to these rows too.
#[derive(Debug, Serialize)]
pub struct BreakpointHit {
    pub edge_id: String,
    pub source: String,
    pub target: String,
    pub port: String,
    pub condition: String,
    pub matched: u64,
    pub preview: NodePreview,
}

/// The rows that went down one link from a port other than `main` (see
/// [`RunResult::link_previews`]). `preview.node_id` is the step the link leaves,
/// so the masking rules for that step apply to these rows as to its own.
#[derive(Debug, Serialize)]
pub struct LinkPreview {
    /// The port as the link names it: `reject`, `filter`, `case_1`, `default`.
    pub port: String,
    #[serde(flatten)]
    pub preview: NodePreview,
}

/// Schema + rows from a single read-only query ([`Engine::query`]). The
/// lock-free read path for dives: no run_lock, no temp db, caller-set row limit.
pub struct QueryResult {
    pub columns: Vec<Column>,
    pub rows: Vec<JsonValue>,
}

/// SQL for a single stage - returned by the `compile_pipeline` command
/// so the frontend can show / copy the generated SQL without running.
#[derive(Debug, Serialize)]
pub struct StageSql {
    pub node_id: String,
    pub label: String,
    pub kind: String,
    pub sql: String,
}

/// Whether a stage creates its node's relation as a TABLE rather than a VIEW.
/// The planner decides per stage (two readers, a reject split, a source that
/// has to be read once) and the statement is the only place it says so. The
/// closing quote of the name keeps `"a"` from matching `"a__reject"`.
fn creates_table(sql: &str, node_id: &str) -> bool {
    let table = format!("TABLE {}", plan::quote_ident(node_id));
    sql.contains(&format!("CREATE OR REPLACE {table}")) || sql.contains(&format!("CREATE {table}"))
}

pub fn compile_pipeline_sql(doc: &PipelineDoc) -> Result<Vec<StageSql>, EngineError> {
    // By default the exported / displayed SQL has its secret values
    // replaced with named placeholders. Setting DUCKLE_EXPORT_INCLUDE_SECRETS
    // to a truthy value (1/true/yes/on) opts in to emitting the real
    // credentials so the script runs unchanged against the source (issue
    // #9). The value is then live and the output must be handled with care.
    let include_secrets = std::env::var("DUCKLE_EXPORT_INCLUDE_SECRETS")
        .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(false);
    compile_pipeline_sql_opts(doc, include_secrets)
}

/// Compile a pipeline to display-only SQL, choosing explicitly whether to
/// keep real secret values (`include_secrets = true`) or replace them with
/// named placeholders. `compile_pipeline_sql` is the env-driven wrapper;
/// this variant lets callers (and tests) decide deterministically.
pub fn compile_pipeline_sql_opts(
    doc: &PipelineDoc,
    include_secrets: bool,
) -> Result<Vec<StageSql>, EngineError> {
    let compiled = plan::compile(doc)?;
    // This SQL is for DISPLAY only (Plan tab, copy-to-clipboard, export) -
    // it is never executed. The execution path uses the real credentials.
    // Some stages (relational ATTACH, secrets prelude) interpolate a
    // plaintext password / token / key into the SQL, which would otherwise
    // leak into the exported script. Replace those secret VALUES with named
    // placeholders unless the caller explicitly opted in to raw secrets.
    let secrets = if include_secrets {
        Vec::new()
    } else {
        // Same reasoning as the execution path: an exported script would
        // otherwise carry a context secret in plaintext wherever it was
        // substituted into a property this does not recognise as secret.
        let ws = std::env::var("DUCKLE_WORKSPACE").ok().filter(|w| !w.trim().is_empty());
        collect_secrets(doc, ws.as_deref().map(std::path::Path::new))
    };
    // The batched executor wraps a publish group in one transaction. The export
    // has to show it, or the script a user copies out is not the script that
    // runs - it would publish each table on its own while the pipeline claims
    // they publish together.
    let group_span: Option<(usize, usize)> = {
        let idx: Vec<usize> = compiled
            .stages
            .iter()
            .enumerate()
            .filter(|(_, s)| s.publish_group.is_some())
            .map(|(i, _)| i)
            .collect();
        match (idx.first(), idx.last()) {
            (Some(a), Some(b)) => Some((*a, *b)),
            _ => None,
        }
    };
    Ok(compiled
        .stages
        .into_iter()
        .enumerate()
        .map(|(i, s)| {
            // Driver-backed and control-flow stages carry no DuckDB SQL
            // (they run in the Duckle runtime via Rust connectors / hooks).
            // For the SQL export we annotate them so the exported script
            // reflects the WHOLE pipeline order, not just the parts that
            // lower to SQL - issue #7.
            // Control-flow stages (ctl.runjob/iterate/foreach/parallelize/try)
            // carry a non-empty PASS-THROUGH view so downstream wiring works,
            // which would otherwise hide their orchestration side effect from
            // the export. Prepend the procedural note to (not replace) their SQL
            // so the export documents which sub-pipeline runs / fans out (#7).
            let sql = if s.sql.trim().is_empty() {
                procedural_note(&s)
            } else if matches!(
                s.runtime.as_ref(),
                Some(
                    RuntimeSpec::RunJob { .. }
                        | RuntimeSpec::Iterate { .. }
                        | RuntimeSpec::Foreach { .. }
                        | RuntimeSpec::Parallelize(_)
                        | RuntimeSpec::InstallFallback(_)
                )
            ) {
                format!("{}\n{}", procedural_note(&s), redact_secret_values(&s.sql, &secrets))
            } else {
                redact_secret_values(&s.sql, &secrets)
            };
            let sql = match group_span {
                Some((first, last)) if i == first && i == last => {
                    format!("BEGIN TRANSACTION;\n{}\nCOMMIT; DETACH duckle_dst;", sql)
                }
                Some((first, _)) if i == first => {
                    format!("BEGIN TRANSACTION;\n{}", sql)
                }
                Some((_, last)) if i == last => {
                    format!("{}\nCOMMIT; DETACH duckle_dst;", sql)
                }
                _ => sql,
            };
            let kind = match s.kind {
                StageKind::Sink => "sink",
                StageKind::View if creates_table(&s.sql, &s.node_id) => "table",
                StageKind::View => "view",
            };
            StageSql {
                node_id: s.node_id,
                label: s.label,
                kind: kind.into(),
                sql,
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::{
        aws_sigv4_sign, chunk_text, cosine_similarity, glob_match, map_sqlserver_type,
        mssql_numeric_to_string, parse_link_next, pii_patterns, read_marker, render_prompt_template,
        secret_placeholder, sqlserver_preview_expr, unwrap_dynamodb_attrs, DuckdbEngine, MarkerState,
    };
    use duckle_metadata::DataType;
    use std::path::PathBuf;

    #[test]
    fn for_new_run_isolates_cancel_but_clones_share_within_a_run() {
        let base = DuckdbEngine::new(PathBuf::from("duckdb"));
        // A fresh run scope: cancelling it must NOT affect a separate run.
        let run_a = base.for_new_run();
        let run_b = base.for_new_run();
        run_a.request_cancel();
        assert!(run_a.check_cancelled().is_err(), "run A should be cancelled");
        assert!(run_b.check_cancelled().is_ok(), "run B must be independent of run A");
        assert!(base.check_cancelled().is_ok(), "the base engine is unaffected");
        // A plain clone (how sub-pipelines / parallelize branches get an engine)
        // shares the SAME run's flag, so a cancel propagates to children.
        let child = run_b.clone();
        run_b.request_cancel();
        assert!(child.check_cancelled().is_err(), "a clone shares the run's flag");
    }

    #[test]
    fn empty_result_types_from_schema_or_errors_170() {
        // #170: an empty result set must NOT materialize as a single `json`
        // column (which breaks every downstream column reference). It must
        // become a typed 0-row relation from the declared schema, mirror the
        // upstream view for a transform, or fail with a clear source message.
        use super::{
            materialize_empty_like_view, materialize_jsonobjects_as_table,
            materialize_jsonobjects_as_table_typed,
        };
        use duckle_metadata::Column;

        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN")
            .ok()
            .map(PathBuf::from)
            .filter(|p| p.exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN to a duckdb CLI to run");
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let col = |name: &str, dt: DataType| Column {
            tags: Vec::new(),
            name: name.into(),
            data_type: dt,
            nullable: true,
            primary_key: None,
            format: None,
        };
        let scalar = |db: &std::path::Path, sql: &str| -> String {
            let out = std::process::Command::new(&bin)
                .arg(db)
                .arg("-noheader")
                .arg("-list")
                .arg("-c")
                .arg(sql)
                .output()
                .unwrap();
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        // 1. Empty rows + declared schema -> typed 0-row table; downstream
        // column references bind instead of the #170 "Candidate bindings: json".
        let db1 = dir.path().join("a.db");
        let schema = vec![col("uid", DataType::Int64), col("name", DataType::String)];
        materialize_jsonobjects_as_table_typed(&bin, &db1, "n", &[], Some(&schema)).unwrap();
        assert_eq!(scalar(&db1, "SELECT count(*) FROM n"), "0");
        assert_eq!(scalar(&db1, "SELECT count(uid) FROM n"), "0");
        assert_eq!(
            scalar(&db1, "SELECT string_agg(name, ',' ORDER BY cid) FROM pragma_table_info('n')"),
            "uid,name"
        );

        // 2. Empty rows + no schema -> clear source-level error, not a json col.
        let db2 = dir.path().join("b.db");
        let err = materialize_jsonobjects_as_table(&bin, &db2, "n", &[]).unwrap_err();
        let msg = format!("{err:?}");
        assert!(
            msg.contains("0 records") && msg.contains("no schema"),
            "unexpected error: {msg}"
        );

        // 3. Non-empty rows still materialize normally.
        let db3 = dir.path().join("c.db");
        let rows = vec![serde_json::json!({"uid": 1, "name": "a"})];
        materialize_jsonobjects_as_table(&bin, &db3, "n", &rows).unwrap();
        assert_eq!(scalar(&db3, "SELECT count(*) FROM n"), "1");

        // 4. Empty transform upstream -> table shaped like the upstream view.
        let db4 = dir.path().join("d.db");
        std::process::Command::new(&bin)
            .arg(&db4)
            .arg("-c")
            .arg("CREATE TABLE up AS SELECT 1::INTEGER AS a, 'x'::VARCHAR AS b LIMIT 0;")
            .output()
            .unwrap();
        materialize_empty_like_view(&bin, &db4, "n", "up").unwrap();
        assert_eq!(scalar(&db4, "SELECT count(*) FROM n"), "0");
        assert_eq!(
            scalar(&db4, "SELECT string_agg(name, ',' ORDER BY cid) FROM pragma_table_info('n')"),
            "a,b"
        );
    }

    #[test]
    fn sqlserver_type_mapping_covers_every_family() {
        // #141: autodetect maps sp_describe_first_result_set's system_type_name
        // (which carries length / precision) to a duckle DataType by the leading
        // token. Locks the whole family so a driver type can never silently
        // become String again.
        for (t, want) in [
            ("bigint", DataType::Int64),
            ("int", DataType::Int32),
            ("smallint", DataType::Int32),
            ("tinyint", DataType::Int32),
            ("bit", DataType::Bool),
            ("decimal(18,4)", DataType::Decimal),
            ("numeric(10,2)", DataType::Decimal),
            ("money", DataType::Decimal),
            ("smallmoney", DataType::Decimal),
            ("float", DataType::Float64),
            ("real", DataType::Float32),
            ("date", DataType::Date),
            ("datetime", DataType::Timestamp),
            ("datetime2(7)", DataType::Timestamp),
            ("datetimeoffset(7)", DataType::Timestamp),
            ("time(7)", DataType::Time),
            ("nvarchar(4000)", DataType::String),
            ("varchar(max)", DataType::String),
            ("uniqueidentifier", DataType::String),
            ("xml", DataType::String),
            ("sql_variant", DataType::String),
            ("hierarchyid", DataType::String),
            ("binary(4)", DataType::Binary),
            ("varbinary(max)", DataType::Binary),
            ("image", DataType::Binary),
            // SQL Server `timestamp` / `rowversion` is an 8-byte binary, not a
            // datetime, so it must land on Binary.
            ("timestamp", DataType::Binary),
            ("geometry", DataType::Geometry),
            ("geography", DataType::Geometry),
        ] {
            assert_eq!(map_sqlserver_type(t), want, "type {}", t);
        }

        // The preview projection converts only the types tiberius cannot decode
        // in COLMETADATA; everything else is selected verbatim.
        assert_eq!(sqlserver_preview_expr("a", "int"), "[a]");
        assert_eq!(
            sqlserver_preview_expr("v", "sql_variant"),
            "CAST([v] AS nvarchar(4000)) AS [v]"
        );
        assert_eq!(
            sqlserver_preview_expr("g", "geometry"),
            "[g].STAsText() AS [g]"
        );
        assert_eq!(
            sqlserver_preview_expr("h", "hierarchyid"),
            "[h].ToString() AS [h]"
        );
    }

    #[test]
    fn secret_placeholder_derives_env_style_name() {
        // Issue #9: secret values are replaced with a named placeholder so
        // the exported SQL stays valid; the name comes from the prop key.
        assert_eq!(secret_placeholder("password"), "${DUCKLE_PASSWORD}");
        assert_eq!(secret_placeholder("client_secret"), "${DUCKLE_CLIENT_SECRET}");
        assert_eq!(secret_placeholder("apiKey"), "${DUCKLE_API_KEY}");
        assert_eq!(secret_placeholder("connectionString"), "${DUCKLE_CONNECTION_STRING}");
    }

    #[test]
    fn link_next_basic_and_quoted() {
        let h = "<https://api.example.com/items?page=2>; rel=\"next\", \
                 <https://api.example.com/items?page=1>; rel=\"prev\"";
        assert_eq!(
            parse_link_next(h).as_deref(),
            Some("https://api.example.com/items?page=2")
        );
    }

    #[test]
    fn link_next_multi_value_rel() {
        // RFC 8288 allows several space-separated rel values; the old
        // substring check missed "next" when it was not exactly rel="next".
        let h = "<https://api.example.com/p2>; rel=\"prefetch next\"";
        assert_eq!(parse_link_next(h).as_deref(), Some("https://api.example.com/p2"));
        let h2 = "<https://api.example.com/p2>; rel=\"next prev\"";
        assert_eq!(parse_link_next(h2).as_deref(), Some("https://api.example.com/p2"));
    }

    #[test]
    fn link_next_whitespace_around_equals() {
        let h = "<https://api.example.com/p2>; rel = next";
        assert_eq!(parse_link_next(h).as_deref(), Some("https://api.example.com/p2"));
    }

    #[test]
    fn link_next_ignores_lookalikes_and_missing() {
        // A different rel must not match.
        assert_eq!(parse_link_next("<https://x/p2>; rel=\"prev\"").as_deref(), None);
        // "nextpage" is a distinct token and must not match "next".
        assert_eq!(parse_link_next("<https://x/p2>; rel=\"nextpage\"").as_deref(), None);
        // No params at all -> no next, and must not panic.
        assert_eq!(parse_link_next("<https://x/p2>").as_deref(), None);
        assert_eq!(parse_link_next("").as_deref(), None);
    }

    #[test]
    fn mssql_numeric_to_string_signs_once() {
        // tiberius Numeric stores an unscaled i128 value + scale; its own
        // Display signs both parts (-1.2500 -> "-1.-2500"). Ours must sign
        // once and zero-pad the fraction.
        assert_eq!(mssql_numeric_to_string(-12500, 4), "-1.2500");
        assert_eq!(mssql_numeric_to_string(99999999999, 4), "9999999.9999");
        assert_eq!(mssql_numeric_to_string(500, 4), "0.0500"); // zero-pad
        assert_eq!(mssql_numeric_to_string(-5, 2), "-0.05");
        assert_eq!(mssql_numeric_to_string(42, 0), "42"); // scale 0
        assert_eq!(mssql_numeric_to_string(0, 4), "0.0000");
    }
    use serde_json::json;

    /// A bare Stage for the skip-set guard tests. Only the fields
    /// `views_counted_by_sink` and `sink_self_count` read are ever varied.
    fn st(node_id: &str, component_id: &str, kind: crate::plan::StageKind) -> crate::plan::Stage {
        crate::plan::Stage {
            cache_output: false,
            cache_input_view: None,
            cache_config_fp: String::new(),
            node_id: node_id.into(),
            component_id: component_id.into(),
            label: node_id.into(),
            sql: String::new(),
            kind,
            from: None,
            publish_group: None,
            sink_path: None,
            staged_write: None,
            staged_header: false,
            sink_mode: None,
            sink_compression: None,
            sink_direct: false,
            sink_count: None,
            runtime: None,
            wait_ms: None,
            retry_attempts: 0,
            continue_on_failure: false,
            retry_backoff_ms: 0,
            memory_limit_mb: None,
            attach_view: false,
            alias: None,
            no_output_relation: false,
        }
    }

    /// view "v" -> a plain local overwrite parquet sink reading it.
    fn view_and_parquet_sink(path: &str) -> Vec<crate::plan::Stage> {
        let v = st("v", "xf.filter", crate::plan::StageKind::View);
        let mut k = st("k", "snk.parquet", crate::plan::StageKind::Sink);
        k.from = Some("v".into());
        k.sink_path = Some(path.into());
        vec![v, k]
    }

    /// What DuckDB 1.5.5 wrote for these values, byte for byte: a quoted line
    /// break, doubled quotes, an empty string, a NULL and the delimiter inside
    /// a value.
    const DUCKDB_CSV: &[u8] =
        b"id,s\n1,plain\n2,\"has \"\"quote\"\"\"\n3,\"two\nlines\"\n4,\"\"\n5,\n6,\"a,b\"\n";

    fn file(dir: &std::path::Path, name: &str, bytes: &[u8]) -> String {
        let p = dir.join(name);
        std::fs::write(&p, bytes).unwrap();
        p.to_string_lossy().into_owned()
    }

    #[test]
    fn csv_records_are_the_line_breaks_outside_quotes() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let plain = file(dir.path(), "a.csv", DUCKDB_CSV);
        assert_eq!(super::count_csv_records(&plain, true), Some(6));
        assert_eq!(super::count_csv_records(&plain, false), Some(7));

        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(DUCKDB_CSV).unwrap();
        let gz = file(dir.path(), "a.csv.gz", &gz.finish().unwrap());
        assert_eq!(super::count_csv_records(&gz, true), Some(6), "read through gzip");

        let unterminated = file(dir.path(), "b.csv", b"id\n1\n2");
        assert_eq!(super::count_csv_records(&unterminated, true), Some(2));
        let header_only = file(dir.path(), "c.csv", b"id\n");
        assert_eq!(super::count_csv_records(&header_only, true), Some(0));
        let empty = file(dir.path(), "d.csv", b"");
        assert_eq!(super::count_csv_records(&empty, false), Some(0));
    }

    #[test]
    fn csv_records_are_not_guessed() {
        let dir = tempfile::tempdir().unwrap();
        // A quote left open: not something DuckDB writes, so not counted.
        let open = file(dir.path(), "a.csv", b"id\n\"1\n");
        assert_eq!(super::count_csv_records(&open, true), None);
        // zstd has no decoder here.
        let zstd = file(dir.path(), "b.csv.zst", &[0x28, 0xb5, 0x2f, 0xfd, 0, 0]);
        assert_eq!(super::count_csv_records(&zstd, true), None);
        assert_eq!(super::count_csv_records(&dir.path().join("none.csv").to_string_lossy(), true), None);
    }

    fn no_direct() -> std::collections::HashSet<&'static str> {
        Default::default()
    }

    #[test]
    fn views_counted_by_sink_takes_a_plain_parquet_sinks_upstream() {
        let stages = view_and_parquet_sink("C:/out/res.parquet");
        let got = super::views_counted_by_sink(&stages, &no_direct());
        assert_eq!(got.into_iter().collect::<Vec<_>>(), vec!["v"]);
    }

    #[test]
    fn views_counted_by_sink_rejects_every_unsafe_shape() {
        // Each case must be rejected on its own: the view then counts itself,
        // which costs a pass but is always correct. Being wrong here means
        // reporting a row count the sink never wrote.
        let cases: Vec<(&str, Vec<crate::plan::Stage>)> = vec![
            ("a second consumer races for the figure", {
                let mut v = view_and_parquet_sink("C:/out/res.parquet");
                let mut csv = st("k2", "snk.csv", crate::plan::StageKind::Sink);
                csv.from = Some("v".into());
                v.push(csv);
                v
            }),
            ("append also counts rows already in the file", {
                let mut v = view_and_parquet_sink("C:/out/res.parquet");
                v[1].sink_mode = Some("append".into());
                v
            }),
            ("a partitioned write fans out into a directory", {
                let mut v = view_and_parquet_sink("C:/out/res.parquet");
                v[1].sql = "COPY (SELECT * FROM v) TO 'C:/out' (PARTITION_BY (a))".into();
                v
            }),
            ("a remote path is not a footer read", {
                let mut v = view_and_parquet_sink("C:/out/res.parquet");
                v[1].sink_path = Some("s3://bucket/res.parquet".into());
                v
            }),
            ("a glob would count files the sink never wrote", {
                view_and_parquet_sink("C:/out/res[1].parquet")
            }),
            ("a brace path fails read_parquet outright", {
                view_and_parquet_sink("C:/out/res{a,b}.parquet")
            }),
            ("a text sink has no footer to read", {
                let mut v = view_and_parquet_sink("C:/out/res.csv");
                v[1].component_id = "snk.csv".into();
                v
            }),
            ("from names a synthetic relation, not a node we run", {
                let mut v = view_and_parquet_sink("C:/out/res.parquet");
                v[1].from = Some("v__reject".into());
                v
            }),
            ("the upstream produces no relation to count", {
                let mut v = view_and_parquet_sink("C:/out/res.parquet");
                v[0].no_output_relation = true;
                v
            }),
        ];
        for (why, stages) in cases {
            let got = super::views_counted_by_sink(&stages, &no_direct());
            assert!(got.is_empty(), "should have been rejected: {} (got {:?})", why, got);
        }
    }

    #[test]
    fn views_counted_by_sink_rejects_a_direct_write_source() {
        // The source writes the sink's file itself and the sink stage is then
        // skipped entirely, so nothing self-counts and nothing back-fills.
        let stages = view_and_parquet_sink("C:/out/res.parquet");
        let direct: std::collections::HashSet<&str> = ["v"].into_iter().collect();
        assert!(super::views_counted_by_sink(&stages, &direct).is_empty());
    }

    /// Flatten MarkerState for assertions: None = Pending, Some(r) = Ready(r).
    fn marker_state(s: MarkerState) -> Option<Option<u64>> {
        match s {
            MarkerState::Pending => None,
            MarkerState::Ready(r) => Some(r),
        }
    }

    #[test]
    fn read_marker_waits_for_complete_file() {
        use std::io::Write;
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, body: &str| {
            let p = dir.path().join(name);
            let mut f = std::fs::File::create(&p).unwrap();
            f.write_all(body.as_bytes()).unwrap();
            f.flush().unwrap();
            p
        };
        // Missing file -> Pending (caller keeps polling).
        assert_eq!(marker_state(read_marker(&dir.path().join("nope.json"))), None);
        // Empty file -> Pending. This is the bug: DuckDB's COPY creates
        // the marker empty while a slow COUNT runs; consuming it here
        // produced "0 rows written despite RUN SUCCEEDED".
        assert_eq!(marker_state(read_marker(&write("empty.json", ""))), None);
        // Partially written JSON -> Pending.
        assert_eq!(marker_state(read_marker(&write("partial.json", "{\"_duckle_"))), None);
        // Object without the key -> Pending.
        assert_eq!(marker_state(read_marker(&write("nokey.json", "{\"x\":1}"))), None);
        // Complete count -> Ready(Some(n)), including large counts.
        assert_eq!(
            marker_state(read_marker(&write("full.json", "{\"_duckle_r\":2000000}"))),
            Some(Some(2_000_000))
        );
        // Legitimate count-less marker (ctl.switch / xf.assert) -> Ready(None).
        assert_eq!(
            marker_state(read_marker(&write("null.json", "{\"_duckle_r\":null}"))),
            Some(None)
        );
    }

    fn redact_all(text: &str) -> String {
        let patterns = pii_patterns(&[]);
        patterns
            .iter()
            .fold(text.to_string(), |acc, (re, lbl)| re.replace_all(&acc, *lbl).into_owned())
    }

    #[test]
    fn unwrap_dynamodb_attrs_handles_known_types() {
        // Simple row with S/N/BOOL
        let row = json!({
            "name": {"S": "alice"},
            "age": {"N": "30"},
            "active": {"BOOL": true},
        });
        let out = unwrap_dynamodb_attrs(&row);
        assert_eq!(out["name"], json!("alice"));
        assert_eq!(out["age"], json!(30));
        assert_eq!(out["active"], json!(true));
        // NULL
        let row = json!({"x": {"NULL": true}});
        assert_eq!(unwrap_dynamodb_attrs(&row), json!({"x": null}));
        // List (L) with nested types
        let row = json!({"tags": {"L": [{"S": "a"}, {"S": "b"}, {"N": "3"}]}});
        assert_eq!(
            unwrap_dynamodb_attrs(&row),
            json!({"tags": ["a", "b", 3]})
        );
        // Map (M)
        let row = json!({"addr": {"M": {"city": {"S": "Tokyo"}, "zip": {"N": "100"}}}});
        assert_eq!(
            unwrap_dynamodb_attrs(&row),
            json!({"addr": {"city": "Tokyo", "zip": 100}})
        );
        // Numeric strings that aren't valid numbers fall back to string
        let row = json!({"weird": {"N": "not-a-num"}});
        assert_eq!(
            unwrap_dynamodb_attrs(&row),
            json!({"weird": "not-a-num"})
        );
        // Float
        let row = json!({"pi": {"N": "3.14159"}});
        let out = unwrap_dynamodb_attrs(&row);
        let pi = out["pi"].as_f64().unwrap();
        assert!((pi - 3.14159).abs() < 1e-6);
    }

    /// A Kinesis call is sent as JSON 1.1, and the signature must cover that
    /// content type, or AWS refuses the call; kinesis-mock and the test stubs do
    /// not check signatures, so nothing else would notice. The expected value was
    /// worked out apart from this code, by SigV4 as AWS documents it, written
    /// separately and first checked against AWS's own get-vanilla test vector.
    #[test]
    fn a_kinesis_call_is_signed_for_the_json_version_it_sends() {
        let signed = aws_sigv4_sign(
            "POST",
            "/",
            "",
            "kinesis.us-east-1.amazonaws.com",
            "20261117T120000Z",
            "20261117",
            "kinesis",
            "us-east-1",
            "Kinesis_20131202.ListShards",
            r#"{"StreamName":"orders"}"#,
            "AKIDEXAMPLE",
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            None,
        );
        assert_eq!(
            signed.authorization,
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20261117/us-east-1/kinesis/aws4_request, \
             SignedHeaders=content-type;host;x-amz-date;x-amz-target, \
             Signature=16f20d48ca231dab3049baf1dd1377586d6d7108043e24170339a586eb850bf7"
        );
    }

    #[test]
    fn aws_sigv4_sign_matches_known_canonical_example() {
        // Use the AWS documentation's well-known SigV4 test vector to
        // sanity-check our derivation chain. (Not a strict roundtrip
        // of the full doc example - we use DynamoDB headers - but if
        // the signature differs for the same inputs across runs we
        // have a determinism bug.)
        let sig1 = aws_sigv4_sign(
            "POST",
            "/",
            "",
            "dynamodb.us-east-1.amazonaws.com",
            "20250525T000000Z",
            "20250525",
            "dynamodb",
            "us-east-1",
            "DynamoDB_20120810.Scan",
            r#"{"TableName":"Music"}"#,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
        );
        let sig2 = aws_sigv4_sign(
            "POST",
            "/",
            "",
            "dynamodb.us-east-1.amazonaws.com",
            "20250525T000000Z",
            "20250525",
            "dynamodb",
            "us-east-1",
            "DynamoDB_20120810.Scan",
            r#"{"TableName":"Music"}"#,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            None,
        );
        // Same inputs -> same signature (determinism)
        assert_eq!(sig1.authorization, sig2.authorization);
        // Authorization should contain the standard fields
        assert!(sig1.authorization.starts_with("AWS4-HMAC-SHA256 Credential="));
        assert!(sig1.authorization.contains("AKIAIOSFODNN7EXAMPLE/20250525/us-east-1/dynamodb/aws4_request"));
        assert!(sig1.authorization.contains("SignedHeaders="));
        assert!(sig1.authorization.contains("Signature="));
        // Session token should appear in SignedHeaders if supplied
        let with_tok = aws_sigv4_sign(
            "POST",
            "/",
            "",
            "dynamodb.us-east-1.amazonaws.com",
            "20250525T000000Z",
            "20250525",
            "dynamodb",
            "us-east-1",
            "DynamoDB_20120810.Scan",
            r#"{"TableName":"Music"}"#,
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            Some("AQoDYXdzEJ..."),
        );
        assert!(with_tok.authorization.contains("x-amz-security-token"));
        assert_ne!(sig1.authorization, with_tok.authorization);
    }

    #[test]
    fn cosine_similarity_basic_cases() {
        // Identical vectors -> 1.0
        let sim = cosine_similarity(&[1.0, 2.0, 3.0], &[1.0, 2.0, 3.0]);
        assert!((sim - 1.0).abs() < 1e-9, "expected 1.0, got {}", sim);
        // Orthogonal -> 0.0
        let sim = cosine_similarity(&[1.0, 0.0], &[0.0, 1.0]);
        assert!(sim.abs() < 1e-9, "expected 0.0, got {}", sim);
        // Opposite -> -1.0
        let sim = cosine_similarity(&[1.0, 0.0], &[-1.0, 0.0]);
        assert!((sim - (-1.0)).abs() < 1e-9, "expected -1.0, got {}", sim);
        // Mismatched length -> 0.0 (degrade gracefully)
        assert_eq!(cosine_similarity(&[1.0, 2.0], &[1.0]), 0.0);
        // Zero vector -> 0.0 (no division by zero)
        assert_eq!(cosine_similarity(&[0.0, 0.0], &[1.0, 2.0]), 0.0);
        // Almost-identical -> close to 1.0
        let sim = cosine_similarity(&[1.0, 1.0, 1.0], &[1.0, 1.0, 0.99]);
        assert!(sim > 0.99, "expected > 0.99, got {}", sim);
    }

    #[test]
    fn render_prompt_template_substitutes_row_values() {
        let row = json!({"name": "alice", "city": "Tokyo", "age": 30});
        assert_eq!(
            render_prompt_template("Hello {name} from {city}!", &row),
            "Hello alice from Tokyo!"
        );
        // numbers get stringified
        assert_eq!(
            render_prompt_template("{name} is {age} years old", &row),
            "alice is 30 years old"
        );
        // missing columns become empty
        assert_eq!(
            render_prompt_template("Hi {name}, your {nonexistent} is here", &row),
            "Hi alice, your  is here"
        );
        // unclosed brace stays literal so user notices
        assert_eq!(
            render_prompt_template("hi {name", &row),
            "hi {name"
        );
        // no placeholders = passthrough
        assert_eq!(
            render_prompt_template("just plain text", &row),
            "just plain text"
        );
    }

    #[test]
    fn pii_patterns_redact_known_shapes() {
        // emails
        assert_eq!(
            redact_all("contact alice@example.com please"),
            "contact [REDACTED-EMAIL] please"
        );
        // SSN
        assert_eq!(
            redact_all("SSN: 123-45-6789"),
            "SSN: [REDACTED-SSN]"
        );
        // phone, parenthesized
        assert_eq!(
            redact_all("call (415) 555-0100 today"),
            "call [REDACTED-PHONE] today"
        );
        // credit card (Luhn-ish 16-digit)
        assert_eq!(
            redact_all("Card: 4242 4242 4242 4242"),
            "Card: [REDACTED-CREDIT-CARD]"
        );
        // no false positive on a normal sentence
        assert_eq!(
            redact_all("hello world, this is fine"),
            "hello world, this is fine"
        );
    }

    #[test]
    fn pii_phone_does_not_eat_bare_digit_runs() {
        // Regression: the phone pattern used to match any 10-digit run,
        // destroying order ids / account numbers / timestamps as
        // [REDACTED-PHONE]. It now requires a separator, so bare digit
        // runs pass through untouched (favor false-negatives).
        // 10-digit runs (below the credit_card pattern's 13-19 range) used
        // to be eaten by phone; they now pass through.
        assert_eq!(redact_all("order id 1234567890 shipped"), "order id 1234567890 shipped");
        assert_eq!(redact_all("account 0001234567"), "account 0001234567");
        // Real, separator-formatted phones are still redacted.
        assert_eq!(redact_all("ring 415-555-0100 now"), "ring [REDACTED-PHONE] now");
        assert_eq!(redact_all("intl +1 415 555 0100 ok"), "intl [REDACTED-PHONE] ok");
    }

    #[test]
    fn chunk_text_splits_with_overlap_and_preserves_utf8() {
        // shorter than size = one chunk untouched
        assert_eq!(chunk_text("abc", 10, 2), vec!["abc"]);
        // exact-size = one chunk
        assert_eq!(chunk_text("abcde", 5, 1), vec!["abcde"]);
        // size 3, overlap 1, step 2: abc, cde, efg, ghi (last is short)
        let chunks = chunk_text("abcdefghi", 3, 1);
        assert_eq!(chunks, vec!["abc", "cde", "efg", "ghi"]);
        // UTF-8 chars treated as single units (not bytes)
        let chunks = chunk_text("hello", 2, 0);
        assert_eq!(chunks, vec!["he", "ll", "o"]);
        // empty input = single empty chunk
        assert_eq!(chunk_text("", 5, 1), vec![""]);
        // overlap >= size collapses to step=1 (no infinite loop)
        let chunks = chunk_text("abcde", 2, 10);
        assert!(!chunks.is_empty());
    }

    #[test]
    fn glob_match_handles_star_and_question() {
        // exact matches
        assert!(glob_match("orders.csv", "orders.csv"));
        assert!(!glob_match("orders.csv", "orders.json"));
        // leading and trailing star
        assert!(glob_match("*.csv", "orders.csv"));
        assert!(glob_match("orders_*.csv", "orders_2025-05.csv"));
        assert!(!glob_match("orders_*.csv", "shipments_2025.csv"));
        // star matches empty
        assert!(glob_match("orders*.csv", "orders.csv"));
        // ? is exactly one char
        assert!(glob_match("v?.txt", "v1.txt"));
        assert!(!glob_match("v?.txt", "v.txt"));
        assert!(!glob_match("v?.txt", "v10.txt"));
        // multiple stars collapse
        assert!(glob_match("**.csv", "orders.csv"));
        // bare star matches anything (including empty)
        assert!(glob_match("*", ""));
        assert!(glob_match("*", "anything"));
    }
}

#[cfg(test)]
mod sql_literal_tests {
    use super::{sql_literal, Dialect};
    use serde_json::json;

    #[test]
    fn json_native_unchanged() {
        // Snowflake / Databricks must keep the original behavior exactly.
        let d = Dialect::JsonNative;
        assert_eq!(sql_literal(&json!(null), None, d), "NULL");
        assert_eq!(sql_literal(&json!(true), None, d), "TRUE");
        assert_eq!(sql_literal(&json!(false), None, d), "FALSE");
        assert_eq!(sql_literal(&json!(42), None, d), "42");
        assert_eq!(sql_literal(&json!("hi"), None, d), "'hi'");
        assert_eq!(sql_literal(&json!([1, 2]), None, d), "PARSE_JSON('[1,2]')");
        assert_eq!(sql_literal(&json!({"k":1}), None, d), "PARSE_JSON('{\"k\":1}')");
    }

    #[test]
    fn json_native_doubles_backslash() {
        // Snowflake / Databricks treat backslash as a string escape, so a
        // Windows path or regex would silently lose its backslashes
        // (verified on a Snowflake-API emulator: 'C:\path' stored as
        // 'C:path'). Double them. Oracle / SQL Server / Cassandra take
        // backslash literally, so they must NOT be doubled there.
        let v = json!("C:\\path\\file");
        assert_eq!(sql_literal(&v, None, Dialect::JsonNative), "'C:\\\\path\\\\file'");
        assert_eq!(sql_literal(&v, None, Dialect::Oracle), "'C:\\path\\file'");
        assert_eq!(sql_literal(&v, None, Dialect::SqlServer), "'C:\\path\\file'");
        assert_eq!(sql_literal(&v, None, Dialect::Cassandra), "'C:\\path\\file'");
        // A JSON value with a backslash inside a string also gets it
        // doubled in the PARSE_JSON payload for JsonNative.
        let arr = json!(["a\\b"]);
        assert_eq!(
            sql_literal(&arr, None, Dialect::JsonNative),
            "PARSE_JSON('[\"a\\\\\\\\b\"]')"
        );
    }

    #[test]
    fn booleans_per_dialect() {
        assert_eq!(sql_literal(&json!(true), None, Dialect::Oracle), "1");
        assert_eq!(sql_literal(&json!(false), None, Dialect::Oracle), "0");
        assert_eq!(sql_literal(&json!(true), None, Dialect::SqlServer), "1");
        assert_eq!(sql_literal(&json!(false), None, Dialect::SqlServer), "0");
        // CQL has real boolean literals (lowercase).
        assert_eq!(sql_literal(&json!(true), None, Dialect::Cassandra), "true");
        assert_eq!(sql_literal(&json!(false), None, Dialect::Cassandra), "false");
    }

    #[test]
    fn arrays_objects_per_dialect() {
        // Non-JsonNative dialects get a plain quoted JSON string, not PARSE_JSON.
        for d in [Dialect::Oracle, Dialect::SqlServer, Dialect::Cassandra] {
            assert_eq!(sql_literal(&json!([1, 2]), None, d), "'[1,2]'");
            assert_eq!(sql_literal(&json!({"k":1}), None, d), "'{\"k\":1}'");
        }
    }

    #[test]
    fn oracle_temporal_wrapping() {
        let d = Dialect::Oracle;
        assert_eq!(
            sql_literal(&json!("2024-12-31"), Some("DATE"), d),
            "TO_DATE('2024-12-31', 'YYYY-MM-DD')"
        );
        assert_eq!(
            sql_literal(&json!("2024-12-31 14:30:00"), Some("TIMESTAMP"), d),
            "TO_TIMESTAMP('2024-12-31 14:30:00', 'YYYY-MM-DD HH24:MI:SS.FF6')"
        );
        // Microsecond form takes the same .FF6 mask (verified on Oracle 21c).
        assert_eq!(
            sql_literal(&json!("2024-12-31 14:30:00.123456"), Some("TIMESTAMP_NS"), d),
            "TO_TIMESTAMP('2024-12-31 14:30:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF6')"
        );
        // TIMESTAMP WITH TIME ZONE carries an offset suffix -> TO_TIMESTAMP_TZ.
        assert_eq!(
            sql_literal(&json!("2024-12-31 09:00:00+00"), Some("TIMESTAMP WITH TIME ZONE"), d),
            "TO_TIMESTAMP_TZ('2024-12-31 09:00:00+00', 'YYYY-MM-DD HH24:MI:SS.FF6 TZR')"
        );
    }

    /// SQL Server's DATETIMEOFFSET takes an offset as +HH:MM only, and
    /// DuckDB prints a whole-hour one as +HH, as on every host in UTC: the
    /// minutes are added. The column type decides, never the value's shape.
    #[test]
    fn sqlserver_time_zone_offsets_carry_minutes() {
        let d = Dialect::SqlServer;
        let tz = Some("TIMESTAMP WITH TIME ZONE");
        assert_eq!(sql_literal(&json!("2026-12-15 09:04:12.123456+00"), tz, d), "'2026-12-15 09:04:12.123456+00:00'");
        assert_eq!(sql_literal(&json!("2026-12-15 04:04:12-05"), Some("TIMESTAMPTZ"), d), "'2026-12-15 04:04:12-05:00'");
        assert_eq!(sql_literal(&json!("2026-12-15 14:34:12.5+05:30"), tz, d), "'2026-12-15 14:34:12.5+05:30'");
        assert_eq!(sql_literal(&json!("infinity"), tz, d), "'infinity'");
        assert_eq!(sql_literal(&json!(""), tz, d), "''");
        assert_eq!(sql_literal(&json!("2026-12-15 09:04:12+00"), Some("VARCHAR"), d), "'2026-12-15 09:04:12+00'");
        assert_eq!(sql_literal(&json!("2026-12-15 09:04:12+00"), None, d), "'2026-12-15 09:04:12+00'");
    }

    #[test]
    fn oracle_no_wrap_without_temporal_type() {
        // The deciding input is the column TYPE, never the value shape:
        // a date-looking string in a VARCHAR (or unknown) column stays plain.
        let d = Dialect::Oracle;
        assert_eq!(sql_literal(&json!("2024-12-31"), None, d), "'2024-12-31'");
        assert_eq!(
            sql_literal(&json!("2024-12-31"), Some("VARCHAR2(4000)"), d),
            "'2024-12-31'"
        );
        // A non-string value into a DATE column is not wrapped.
        assert_eq!(sql_literal(&json!(42), Some("DATE"), d), "42");
    }

    #[test]
    fn sqlserver_leaves_dates_as_strings() {
        // SQL Server implicitly casts ISO date/timestamp strings (live-OK),
        // so it must NOT get TO_DATE wrapping - only bool + JSON change.
        let d = Dialect::SqlServer;
        assert_eq!(sql_literal(&json!("2024-12-31"), Some("DATE"), d), "'2024-12-31'");
        assert_eq!(
            sql_literal(&json!("2024-12-31 14:30:00"), Some("DATETIME2"), d),
            "'2024-12-31 14:30:00'"
        );
    }

    #[test]
    fn quote_escaping_preserved() {
        // Single quotes double in every quoted form, across dialects.
        for d in [Dialect::Oracle, Dialect::SqlServer, Dialect::Cassandra, Dialect::JsonNative] {
            assert_eq!(sql_literal(&json!("O'Brien"), None, d), "'O''Brien'");
        }
    }
}

#[cfg(test)]
mod cloud_secret_tests {
    use super::{secret_family, secret_statement, JsonValue};

    #[test]
    fn a_gcs_bucket_keeps_the_region_it_was_given() {
        // A regional bucket has to be asked for in its own region. The form takes one
        // and it was never put into the secret, so the request went out with no region
        // at all and the store answered 404 for a bucket that is there - and the error
        // said region '', which is the only reason it was findable.
        let with = secret_statement(
            "gcs",
            "src_gcs_1",
            &serde_json::json!({ "accessKey": "k", "secretKey": "s", "region": "europe-west4" }),
        )
        .expect("a key and a secret are enough to make one");
        assert!(with.contains("REGION 'europe-west4'"), "got: {with}");

        // Everything else the form asks for reaches the secret too - it was all being
        // dropped, region was just the one that named itself in the error.
        let full = secret_statement(
            "gcs",
            "src_gcs_1",
            &serde_json::json!({
                "accessKey": "k", "secretKey": "s", "region": "europe-west4",
                "endpoint": "storage.googleapis.com", "urlStyle": "path",
                "sessionToken": "tok", "useSsl": "true"
            }),
        )
        .expect("makes one");
        assert!(full.contains("ENDPOINT 'storage.googleapis.com'"), "got: {full}");
        assert!(full.contains("URL_STYLE 'path'"), "got: {full}");
        assert!(full.contains("SESSION_TOKEN 'tok'"), "got: {full}");
        assert!(full.contains("USE_SSL true"), "a bool, not a string: {full}");

        // Not given, nothing is said about it - so a bucket that never needed one keeps
        // working exactly as before.
        let without = secret_statement(
            "gcs",
            "src_gcs_1",
            &serde_json::json!({ "accessKey": "k", "secretKey": "s" }),
        )
        .expect("still makes one");
        assert!(!without.contains("REGION"), "got: {without}");

        // Blank is the same as not given: an empty region is what the store complained
        // about in the first place.
        let blank = secret_statement(
            "gcs",
            "src_gcs_1",
            &serde_json::json!({ "accessKey": "k", "secretKey": "s", "region": "" }),
        )
        .expect("still makes one");
        assert!(!blank.contains("REGION"), "got: {blank}");
    }

    #[test]
    fn a_keyless_s3_node_takes_its_credentials_from_the_environment() {
        // An IAM role, an instance profile, IRSA, SSO or an AWS profile: no key
        // in the pipeline at all, and the secret is made all the same.
        let s = secret_statement(
            "s3",
            "src_s3_1",
            &serde_json::json!({ "cloudAuth": "environment", "region": "eu-west-1" }),
        )
        .expect("no keys are needed");
        assert!(s.contains("PROVIDER credential_chain"), "got: {s}");
        assert!(s.contains("REGION 'eu-west-1'"), "got: {s}");

        // Keys left in the form from before are not sent alongside: the choice
        // was the environment, and a stale key would quietly win over it.
        let stale = secret_statement(
            "s3",
            "src_s3_1",
            &serde_json::json!({ "cloudAuth": "environment", "accessKey": "k", "secretKey": "s" }),
        )
        .expect("makes one");
        assert!(!stale.contains("KEY_ID"), "got: {stale}");

        // No region given, none is invented: the chain finds the environment's
        // own, where the key path defaults to us-east-1.
        let bare = secret_statement("s3", "src_s3_1", &serde_json::json!({ "cloudAuth": "environment" }))
            .expect("makes one");
        assert!(!bare.contains("REGION"), "got: {bare}");

        // S3-compatible stores keep their endpoint.
        let minio = secret_statement(
            "s3",
            "src_minio_1",
            &serde_json::json!({ "cloudAuth": "environment", "endpoint": "localhost:9000", "urlStyle": "path", "useSsl": "false" }),
        )
        .expect("makes one");
        assert!(minio.contains("ENDPOINT 'localhost:9000'"), "got: {minio}");
        assert!(minio.contains("URL_STYLE 'path'"), "got: {minio}");
        assert!(minio.contains("USE_SSL false"), "got: {minio}");
    }

    #[test]
    fn a_keyless_azure_node_signs_in_as_its_identity() {
        // A managed identity, workload identity, the Azure CLI or the
        // environment: DuckDB's default chain, for the account named.
        let s = secret_statement(
            "azureblob",
            "src_az_1",
            &serde_json::json!({ "cloudAuth": "environment", "accountName": "acct" }),
        )
        .expect("no key is needed");
        assert!(s.contains("TYPE AZURE"), "got: {s}");
        assert!(s.contains("PROVIDER credential_chain"), "got: {s}");
        assert!(s.contains("ACCOUNT_NAME 'acct'"), "got: {s}");
        assert!(!s.contains("AccountKey"), "got: {s}");

        // Without an account DuckDB fails that secret with an INTERNAL error at
        // the first read. None instead, which reads "No valid Azure credentials"
        // (both measured on the 1.5.5 CLI).
        assert!(
            secret_statement("azureblob", "src_az_1", &serde_json::json!({ "cloudAuth": "environment" }))
                .is_none()
        );
    }

    /// Every cloud storage form, filled in, makes the secret its runs need.
    ///
    /// The Azure form offered an access key and a secret key, and the Azure
    /// secret is made from an account name and an account key. Nothing mapped
    /// one onto the other, so a node set up from its own form ran with no
    /// credentials at all; only a saved connection, which does carry the
    /// account fields, ever worked. Read from the generated catalog, so it is
    /// the form as the editor draws it that is checked.
    #[test]
    fn every_cloud_form_offers_the_fields_its_secret_is_made_from() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("duckle-mcp")
            .join("catalog.json");
        let catalog: JsonValue =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("catalog.json")).expect("JSON");
        let mut checked = Vec::new();
        for c in catalog["components"].as_array().expect("components") {
            let id = c["id"].as_str().unwrap_or_default();
            let bare = id.split_once('.').map(|(_, f)| f).unwrap_or(id);
            let family = secret_family(bare);
            if !matches!(family, "s3" | "gcs" | "azureblob") {
                continue;
            }
            // Every field the form declares, filled in; the auth choice left
            // at its default, which is the keys.
            let mut props = serde_json::Map::new();
            for s in c["manifest"]["sections"].as_array().into_iter().flatten() {
                for f in s["fields"].as_array().into_iter().flatten() {
                    if let Some(k) = f["key"].as_str().filter(|k| *k != "cloudAuth") {
                        props.insert(k.to_string(), JsonValue::String("x".into()));
                    }
                }
            }
            assert!(
                secret_statement(family, "n", &JsonValue::Object(props)).is_some(),
                "{id}: filling in every field its form offers makes no {family} secret"
            );
            checked.push(id.to_string());
        }
        // Not vacuous: the families are there to be checked.
        for id in ["src.s3", "snk.s3", "src.gcs", "src.azureblob", "snk.azureblob", "src.minio"] {
            assert!(checked.iter().any(|c| c == id), "{id} was not checked: {checked:?}");
        }
    }
}

#[cfg(test)]
mod oracle_insert_all_tests {
    use super::oracle_insert_all_rows_per_stmt as f;

    #[test]
    fn never_exceeds_999_cumulative() {
        // Every statement must keep rows * cols <= 999 (Oracle's INSERT ALL
        // cumulative-value cap). cols >= 1000 is rejected by the caller, so
        // it is not exercised here.
        for &c in &[1usize, 2, 36, 999] {
            assert!(f(c, 1000) * c <= 999, "cols={} overflowed", c);
        }
    }

    #[test]
    fn fixes_reported_off_by_one() {
        // The bug: batch_size 1000 * 1 col = 1000 > 999 -> ORA-00913.
        assert_eq!(f(1, 1000), 999);
        assert_eq!(f(2, 1000), 499); // 998 <= 999
        assert_eq!(f(36, 1000), 27); // 972 <= 999
    }

    #[test]
    fn respects_smaller_batch_size() {
        // A user batch smaller than the 999 cap is honored, not raised.
        assert_eq!(f(1, 10), 10);
    }

    #[test]
    fn always_at_least_one() {
        assert_eq!(f(999, 1000), 1);
        assert_eq!(f(500, 1000), 1);
    }

    #[test]
    fn zero_cols_defensive() {
        // Defensive divisor max(1): 999 / 1 = 999, then .min(1000) = 999.
        assert_eq!(f(0, 1000), 999);
    }
}

#[cfg(test)]
mod resource_pragma_tests {
    use super::{resource_pragmas, DuckdbEngine};

    fn guard() -> std::sync::MutexGuard<'static, ()> {
        static L: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let g = L.lock().unwrap_or_else(|e| e.into_inner());
        for k in [
            "DUCKLE_MEMORY_LIMIT",
            "DUCKLE_THREADS",
            "DUCKLE_TEMP_DIR",
            "DUCKLE_MAX_TEMP_DIR_SIZE",
            "DUCKLE_ASYNC_THREADS",
            "DUCKLE_READ_AHEAD_DEPTH",
            // The policy pair is cleared here too, because this mutex only
            // serialises THIS module: the rest of the suite runs beside it, and
            // a leaked DUCKLE_POLICY_FILE makes an unrelated test think it is in
            // a restricted-network run. That reaches further than it looks -
            // the policy decides prelude text and is consulted wherever SQL
            // meets the CLI - so a leak is cleared on the way in rather than
            // relied on being cleared on the way out.
            "DUCKLE_POLICY_FILE",
            "DUCKLE_WORKSPACE",
        ] {
            std::env::remove_var(k);
        }
        g
    }

    /// #290: a policy that restricts the network must take DuckDB off it too.
    ///
    /// Duckle's own HTTP client enforces the domain allowlist, but SQL that
    /// DuckDB runs never passes through that client. `read_parquet` over
    /// https, a remote `ATTACH`, a `COPY ... TO` a remote URI all leave
    /// through a door the client cannot see, and scanning the SQL for them is
    /// not a boundary: it is generated by dbt, Python, templates and MCP, and
    /// a path can be built at run time from a row.
    #[test]
    fn a_restricted_network_takes_duckdb_off_the_network_too() {
        let _g = guard();
        let tmp = tempfile::tempdir().unwrap();
        let pol = tmp.path().join("policy.yaml");
        std::fs::write(
            &pol,
            "mode: enforce
network:
  allowedDomains:
    - api.example
",
        )
        .unwrap();
        std::env::set_var("DUCKLE_POLICY_FILE", &pol);

        // Everything that reads the policy happens here, and the variable is
        // cleared before a single assertion runs.
        //
        // Not for tidiness: `assert!` panics, so a removal placed after the
        // assertions is SKIPPED by the first one that fails, and
        // DUCKLE_POLICY_FILE then stays set for the rest of the process. This
        // module's mutex does not help, because the other two thousand tests
        // are not holding it. One failing assertion here would turn into
        // unrelated failures elsewhere, which is a bad way to find out.
        let pragmas = resource_pragmas(None, None, None);
        let prelude = crate::policy::duckdb_extension_prelude("httpfs", false);
        let refusal = DuckdbEngine::new("missing-duckdb".into())
            .run(None, "INSTALL httpfs;", false)
            .unwrap_err()
            .to_string();
        std::env::remove_var("DUCKLE_POLICY_FILE");

        assert!(
            pragmas.contains("disabled_filesystems"),
            "DuckDB could still read https:// itself, outside the allowlist: {pragmas}"
        );
        assert!(
            pragmas.contains("allow_community_extensions=false"),
            "an extension carrying its own network code would still load: {pragmas}"
        );
        assert_eq!(
            prelude, "LOAD httpfs; ",
            "restricted runs must never emit an extension download"
        );
        assert!(refusal.contains("INSTALL is disabled"), "raw install escaped: {refusal}");
    }

    /// And an environment with no policy is not hardened, so an ordinary local
    /// run is completely unchanged.
    #[test]
    fn no_policy_leaves_duckdb_on_the_network() {
        let _g = guard();
        std::env::remove_var("DUCKLE_POLICY_FILE");
        std::env::remove_var("DUCKLE_WORKSPACE");
        assert!(!resource_pragmas(None, None, None).contains("disabled_filesystems"));
    }

    /// DuckDB 2.0 deprecates the `PRAGMA x=...` form of a setting and says so on
    /// STDOUT, ahead of the results, once per setting; it is also retiring
    /// `enable_object_cache`, a no-op since 1.5, which will then stop every run.
    /// The preset goes in front of every stage, so run it through the pinned CLI
    /// with every knob set, and DuckDB must have nothing to say about it.
    #[test]
    fn duckdb_takes_the_preset_without_a_word() {
        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN")
            .ok()
            .filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping: set DUCKLE_DUCKDB_BIN to run");
            return;
        };
        let _g = guard();
        let tmp = tempfile::tempdir().unwrap();
        let knobs = [
            ("DUCKLE_MEMORY_LIMIT", "1GB"),
            ("DUCKLE_THREADS", "2"),
            ("DUCKLE_MAX_TEMP_DIR_SIZE", "10GB"),
        ];
        for (k, v) in knobs {
            std::env::set_var(k, v);
        }
        std::env::set_var("DUCKLE_TEMP_DIR", tmp.path());
        let preset = resource_pragmas(Some(&tmp.path().join("run.duckdb")), None, None);
        for (k, _) in knobs {
            std::env::remove_var(k);
        }
        std::env::remove_var("DUCKLE_TEMP_DIR");

        let out = std::process::Command::new(&bin)
            .env("DUCKDB_AGENT_MODE", "0")
            .args(["-csv", "-noheader", ":memory:", "-c"])
            .arg(format!("{preset}SELECT current_setting('threads');"))
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{stderr}");
        assert_eq!(stdout.trim(), "2", "DuckDB said more than the answer:\n{stdout}{stderr}");
        assert!(!stderr.contains("deprecated"), "{stderr}");
    }

    /// DuckDB 2.0 reads object storage on a pool of I/O threads of its own, with
    /// a read-ahead budget, and neither follows `threads`: SET threads=4 on a
    /// 20-core machine leaves 80 of them and an HTTP pool as large. Both can be
    /// bounded and are recorded when they are, and are never sent unasked,
    /// because 1.5 has neither setting and refuses both.
    #[test]
    fn async_io_is_bounded_only_when_asked() {
        let _g = guard();
        let p = resource_pragmas(None, None, None);
        assert!(
            !p.contains("async_threads") && !p.contains("read_ahead_depth"),
            "sent unasked, which a 1.5 engine refuses: {p}"
        );

        std::env::set_var("DUCKLE_ASYNC_THREADS", "6");
        std::env::set_var("DUCKLE_READ_AHEAD_DEPTH", "0");
        let p = resource_pragmas(None, None, None);
        let limits = super::effective_resource_limits();
        std::env::remove_var("DUCKLE_ASYNC_THREADS");
        std::env::remove_var("DUCKLE_READ_AHEAD_DEPTH");
        assert_eq!(limits.get("asyncThreads").map(String::as_str), Some("6"), "{limits:?}");
        assert_eq!(limits.get("readAheadDepth").map(String::as_str), Some("0"), "{limits:?}");

        let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN")
            .ok()
            .filter(|b| std::path::Path::new(b).exists())
        else {
            eprintln!("skipping the engine half: set DUCKLE_DUCKDB_BIN to run it");
            return;
        };
        let ask = |sql: String| {
            let out = std::process::Command::new(&bin)
                .env("DUCKDB_AGENT_MODE", "0")
                .args(["-csv", "-noheader", ":memory:", "-c"])
                .arg(sql)
                .output()
                .unwrap();
            let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
            (text, String::from_utf8_lossy(&out.stderr).into_owned())
        };
        let (has, _) = ask(
            "SELECT count(*) FROM duckdb_settings() WHERE name = 'async_threads';".into(),
        );
        if has != "1" {
            eprintln!("skipping the engine half: this DuckDB has no asynchronous I/O");
            return;
        }
        let (got, err) = ask(format!(
            "{p}SELECT current_setting('async_threads'), current_setting('read_ahead_depth');"
        ));
        assert_eq!(got, "6,0", "{err}");
    }

    /// The preset is unconditional, so a pipeline with no resource settings
    /// still gets the throughput defaults.
    #[test]
    fn the_performance_preset_is_always_present() {
        let _g = guard();
        let p = resource_pragmas(None, None, None);
        assert!(p.contains("preserve_insertion_order=false"));
        assert!(p.contains("enable_progress_bar=false"));
        // Nothing configured means nothing capped - DuckDB's own defaults.
        assert!(!p.contains("memory_limit"));
        assert!(!p.contains("max_temp_directory_size"));
    }

    /// The one that stops a runaway job filling the volume the OS is on.
    /// DuckDB's own default is "90% of available disk space", which on a
    /// shared machine is the difference between a slow pipeline and an outage.
    #[test]
    fn the_temp_size_cap_is_emitted_when_set() {
        let _g = guard();
        std::env::set_var("DUCKLE_MAX_TEMP_DIR_SIZE", "300GB");
        let p = resource_pragmas(None, None, None);
        assert!(
            p.contains("SET max_temp_directory_size='300GB'"),
            "spill would be capped at 90% of the disk instead: {p}"
        );
        std::env::remove_var("DUCKLE_MAX_TEMP_DIR_SIZE");
    }

    #[test]
    fn a_per_stage_memory_limit_beats_the_environment() {
        let _g = guard();
        std::env::set_var("DUCKLE_MEMORY_LIMIT", "16GB");
        assert!(resource_pragmas(None, None, None).contains("memory_limit='16GB'"));
        assert!(
            resource_pragmas(None, Some(512), None).contains("memory_limit='512MB'"),
            "a stage that asked for a limit must get the one it asked for"
        );
        std::env::remove_var("DUCKLE_MEMORY_LIMIT");
    }

    /// Concurrent runs sharing one spill directory lost 3 of 12 queries to
    /// segfaults and delete failures. Each run gets its own subdirectory, and
    /// this is what both execution paths now go through - the batched one used
    /// to skip it.
    #[test]
    fn each_run_spills_into_its_own_directory() {
        let _g = guard();
        let tmp = tempfile::tempdir().unwrap();
        std::env::set_var("DUCKLE_TEMP_DIR", tmp.path());
        let a = resource_pragmas(Some(std::path::Path::new("/x/duckle_run_1.duckdb")), None, None);
        let b = resource_pragmas(Some(std::path::Path::new("/x/duckle_run_2.duckdb")), None, None);
        assert!(a.contains("duckle_run_1.duckdb"), "{a}");
        assert!(b.contains("duckle_run_2.duckdb"), "{b}");
        assert_ne!(a, b, "two runs must not be pointed at the same spill directory");
        std::env::remove_var("DUCKLE_TEMP_DIR");
    }

    #[test]
    fn a_quote_in_a_setting_cannot_break_out_of_the_pragma() {
        let _g = guard();
        std::env::set_var("DUCKLE_MEMORY_LIMIT", "4GB'; DROP TABLE x; --");
        assert!(
            std::env::var("DUCKLE_MEMORY_LIMIT").is_ok(),
            "the value did not survive set_var"
        );
        let p = resource_pragmas(None, None, None);
        let line = p
            .lines()
            .find(|l| l.contains("memory_limit"))
            .expect("the setting should be emitted");
        // Doubling is what keeps it ONE string literal: SQL reads '' as a
        // literal quote rather than the end of the string, so the rest cannot
        // become a second statement.
        assert!(line.contains("'4GB''; DROP TABLE x; --'"), "not escaped: {line}");
        assert_eq!(
            line.matches('\'').count() % 2,
            0,
            "an odd number of quotes means the literal is not closed: {line}"
        );
        std::env::remove_var("DUCKLE_MEMORY_LIMIT");
    }
}

#[cfg(test)]
mod autodetect_probe_tests {
    use super::*;

    fn engine() -> DuckdbEngine {
        DuckdbEngine::new(PathBuf::from("no-such-duckdb-binary"))
    }

    /// Autodetect learns a driver source's schema by RUNNING it. DuckLake
    /// Maintenance compacts files, expires snapshots and deletes orphans, so
    /// running it to find out which columns it returns is not a preview - it is
    /// maintenance nobody asked for, against a real lake.
    #[test]
    fn maintenance_is_not_performed_to_find_out_what_it_returns() {
        let e = engine().inspect("ducklake.maintain", serde_json::json!({ "path": "x.ducklake" }));
        let err = e.expect_err("autodetect ran a maintenance operation");
        let msg = err.to_string();
        assert!(
            msg.contains("cannot be autodetected"),
            "the refusal does not say why: {msg}"
        );
    }

    /// The reported bug: Autodetect on DuckLake CDC or Data Diff said
    /// "autodetect failed for src.ducklake" - a component the author had not
    /// chosen. The probe has to be of the component that was selected, or the
    /// error describes something else entirely.
    #[test]
    fn a_probe_is_of_the_component_that_was_chosen() {
        for format in ["ducklake.changes", "ducklake.diff"] {
            let err = engine()
                .inspect(format, serde_json::json!({ "path": "x.ducklake", "table": "t" }))
                .expect_err("a probe with no DuckDB should fail");
            let msg = err.to_string();
            assert!(
                msg.contains(format),
                "the probe was of some other component: {msg}"
            );
        }
    }

    /// A probe must not advance anything a run would.
    ///
    /// Read from the source rather than exercised, because the failure has no
    /// visible symptom here: it shows up later, as a real CDC run that finds no
    /// changes because the schema preview already consumed them. The needle is
    /// built from pieces so it cannot match itself in this file.
    #[test]
    fn a_probe_never_persists_what_a_run_would() {
        let src = include_str!("lib.rs");
        let gate = format!("!self.{}", "probing");
        let line = src
            .lines()
            .map(str::trim_start)
            .find(|l| l.starts_with("if final_status ==") && l.contains("incomplete_reason"))
            .expect("the deferred-state persistence condition");
        assert!(
            line.contains(&gate),
            "deferred state is persisted without checking for a probe, so autodetecting a CDC \
             source would advance its snapshot: {line}"
        );
    }
}

#[cfg(test)]
mod inspect_prelude_tests {
    use super::*;

    /// Every format autodetect can inspect, so the guard covers a format added
    /// later rather than only the ones that were wrong.
    const INSPECTABLE: &[&str] = &[
        "csv", "tsv", "parquet", "json", "jsonl", "ndjson", "sqlite", "duckdb", "excel", "avro",
        "inline", "filelist", "iceberg", "delta", "spatial", "gdb", "huggingface", "fixedwidth",
        "ducklake", "ducklake_snapshots", "s3", "gcs", "azureblob", "http", "https", "minio",
        "r2", "b2",
    ];

    /// #327: autodetect must load whatever its OWN generated SQL needs.
    ///
    /// `src.gdb` failed with "Table Function with name st_read is not in the
    /// catalog" while running the pipeline worked, because the run path loads
    /// spatial for src.gdb and the inspect path had an arm for `spatial` and
    /// none for `gdb`. Two hand-maintained lists of which formats need an
    /// extension will disagree again, so this asks the SQL: if what inspect is
    /// about to run mentions an `ST_` function, its prelude has to load spatial.
    #[test]
    fn an_inspect_prelude_loads_the_extension_its_own_sql_needs() {
        // Enough properties that every builder produces something; a builder
        // that wants none of them ignores the rest.
        let props = serde_json::json!({
            "path": "sample.gdb",
            "database": "sample.duckdb",
            "tableName": "orders",
            "table": "orders",
            "layer": "roads",
            "url": "https://example.invalid/x.csv",
            "dataset": "org/ds",
            "repo": "org/ds",
            "rows": [{ "a": 1 }],
            "columns": [{ "name": "a", "type": "int64" }],
        });
        let engine = DuckdbEngine::new(PathBuf::from("duckdb"));
        let mut checked = 0;
        for format in INSPECTABLE {
            let Some(sql) = plan::source_select_for_format(format, &props) else { continue };
            if !plan::references_spatial(&sql) {
                continue;
            }
            checked += 1;
            let prelude = engine.source_prelude(format, &props);
            assert!(
                prelude.contains("LOAD spatial"),
                "autodetect of {format:?} runs {sql:?}, which needs the spatial extension, and \
                 its prelude does not load it: {prelude:?}"
            );
        }
        // If this ever hits zero the test has stopped testing anything - a
        // renamed builder, or props no longer good enough to produce SQL.
        assert!(checked >= 2, "only {checked} spatial format(s) were exercised");
    }

    /// And the credential half of the same rule.
    ///
    /// MinIO, R2 and B2 are read through the `s3://` scheme and share the
    /// `TYPE S3` secret, which is the only way the ENDPOINT their forms collect
    /// reaches DuckDB. Inspect passed the un-aliased format to
    /// `secret_statement`, which matches only `s3`/`gcs`/`azureblob`, so it
    /// created nothing and Autodetect signed against real AWS with no key -
    /// on a node that ran perfectly well.
    ///
    /// Stated as the parity property rather than as a list: if the credentials
    /// on this node would produce a secret for its family, the inspect prelude
    /// has to contain one.
    #[test]
    fn an_inspect_prelude_creates_the_secret_its_own_credentials_imply() {
        let props = serde_json::json!({
            "bucket": "b",
            "key": "data.parquet",
            "path": "b/data.parquet",
            "accessKey": "AKIAEXAMPLE",
            "secretKey": "s3cret",
            "region": "us-east-1",
            "endpoint": "localhost:9000",
            "urlStyle": "path",
            "useSsl": false,
        });
        let engine = DuckdbEngine::new(PathBuf::from("duckdb"));
        let mut checked = 0;
        for format in INSPECTABLE {
            // What the RUN path would make for this node, by family.
            if secret_statement(secret_family(format), "duckle_run", &props).is_none() {
                continue;
            }
            // Only formats autodetect actually builds a SELECT for; anything
            // else goes to inspect_driver_source and gets the run path itself.
            if plan::source_select_for_format(format, &props).is_none() {
                continue;
            }
            checked += 1;
            let prelude = engine.source_prelude(format, &props);
            assert!(
                prelude.contains("SECRET"),
                "autodetect of {format:?} reads a cloud URL with credentials set and creates no \
                 secret, so it authenticates as nobody: {prelude:?}"
            );
        }
        assert!(
            checked >= 4,
            "only {checked} credentialled format(s) were exercised - the props are no longer \
             enough to make a secret, so this test proves nothing"
        );
    }

    /// The general form, which the two above are instances of.
    ///
    /// Autodetect runs the same read a pipeline does, so whatever the run path
    /// loads before that read, inspect has to load too. Stated once, over every
    /// format, so the next connector to need an extension or a connector secret
    /// is covered without anyone adding it to a list - which is exactly what
    /// went wrong for `gdb` (#327), for the Hugging Face token, and for the
    /// S3-compatible endpoints.
    #[test]
    fn an_inspect_prelude_contains_everything_the_run_path_loads() {
        let props = serde_json::json!({
            "path": "sample.gdb",
            "repo": "org/private-ds",
            "token": "hf_example",
            "bucket": "b",
            "key": "data.parquet",
            "accessKey": "AKIAEXAMPLE",
            "secretKey": "s3cret",
            "endpoint": "localhost:9000",
            "layer": "roads",
        });
        let engine = DuckdbEngine::new(PathBuf::from("duckdb"));
        let mut checked = 0;
        for format in INSPECTABLE {
            // These issue their own read-only ATTACH in source_prelude;
            // attaching duckle_src twice is an error, not a no-op.
            if matches!(*format, "duckdb" | "ducklake" | "ducklake_snapshots")
                || plan::is_attach_relational_format(format)
            {
                continue;
            }
            let run = plan::attach_prelude(&format!("src.{format}"), &props);
            if run.trim().is_empty() {
                continue;
            }
            checked += 1;
            let inspect = engine.source_prelude(format, &props);
            assert!(
                inspect.contains(&run),
                "autodetect of {format:?} omits what the run path loads.
  run wants: {run:?}
                   inspect has: {inspect:?}"
            );
        }
        assert!(checked >= 3, "only {checked} format(s) had a run-path prelude to compare");
    }

    /// The three cases named in the commit, spelled out, so a reader can see
    /// what the general rule buys without re-deriving it.
    #[test]
    fn the_three_known_gaps_are_closed() {
        let engine = DuckdbEngine::new(PathBuf::from("duckdb"));

        // #327: ESRI FileGDB.
        let gdb = engine.source_prelude("gdb", &serde_json::json!({ "path": "x.gdb" }));
        assert!(gdb.contains("LOAD spatial"), "gdb: {gdb:?}");

        // A private Hugging Face dataset: httpfs, and the token secret.
        let hf = engine.source_prelude(
            "huggingface",
            &serde_json::json!({ "repo": "org/private", "token": "hf_example" }),
        );
        assert!(hf.contains("LOAD httpfs"), "huggingface: {hf:?}");
        assert!(hf.contains("TYPE HUGGINGFACE"), "huggingface token secret missing: {hf:?}");

        // MinIO / R2 / B2: the TYPE S3 secret, which is the only way the
        // endpoint the form collects ever reaches DuckDB.
        for format in ["minio", "r2", "b2"] {
            let p = engine.source_prelude(
                format,
                &serde_json::json!({
                    "bucket": "b", "key": "k.parquet",
                    "accessKey": "AK", "secretKey": "SK",
                    "endpoint": "localhost:9000"
                }),
            );
            assert!(p.contains("TYPE S3"), "{format} has no S3 secret: {p:?}");
            assert!(
                p.contains("localhost:9000"),
                "{format} loses the endpoint, so autodetect aims at real AWS: {p:?}"
            );
        }
    }
}

/// The DuckDB extensions a component's run-time prelude loads.
///
/// Derived from `attach_prelude` - the very statements a run emits - rather
/// than written down a second time. `duckle build` decides what to embed in a
/// self-contained bundle, and it kept its own list, which had drifted: the
/// engine force-loads spatial for `src.gdb`, the geometry checks and five geo
/// transforms, and none of them were on it. A bundle containing one shipped
/// without spatial and failed at run time with "st_read is not in the catalog",
/// offline, where INSTALL cannot rescue it.
///
/// Only what the prelude LOADs. A component whose extension arrives some other
/// way - the json and parquet readers are built in, the relational families
/// come through their ATTACH - is not reported here, so the caller unions this
/// with whatever else it knows rather than replacing its own knowledge.
pub fn extensions_for_component(component_id: &str, props: &JsonValue) -> Vec<String> {
    let prelude = plan::attach_prelude(component_id, props);
    let mut out: Vec<String> = Vec::new();
    for (i, _) in prelude.match_indices("LOAD ") {
        let rest = &prelude[i + "LOAD ".len()..];
        let name: String = rest
            .chars()
            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
            .collect();
        if !name.is_empty() && !out.contains(&name) {
            out.push(name);
        }
    }
    out
}

#[cfg(test)]
mod component_extension_tests {
    use super::*;

    /// The engine is the authority on what a component loads, so this asks it
    /// the same way the bundler will.
    #[test]
    fn a_components_extensions_come_from_the_prelude_it_actually_emits() {
        let none = serde_json::json!({ "path": "x" });
        assert_eq!(extensions_for_component("src.gdb", &none), vec!["spatial".to_string()]);
        assert_eq!(extensions_for_component("src.avro", &none), vec!["avro".to_string()]);
        assert_eq!(extensions_for_component("qa.geomvalidate", &none), vec!["spatial".to_string()]);
        // A component with no prelude reports nothing rather than guessing.
        assert!(extensions_for_component("src.csv", &none).is_empty());
    }
}

/// ctl.file's "Overwrite an existing destination" guard covered copy and move
/// and not archive.
///
/// FileOpSpec.overwrite is documented as "Off means an existing file is an
/// error", and the check that enforces it lives in the catch-all `op =>` arm.
/// The "archive" arm returns before ever reaching it and opens the destination
/// with File::create, which TRUNCATES. So archiving over yesterday's archive
/// destroyed it with the box unticked.
#[cfg(test)]
mod file_op_overwrite {
    use super::*;

    fn spec(op: &str, src: &str, dst: &str, overwrite: bool) -> FileOpSpec {
        FileOpSpec {
            op: op.to_string(),
            source: src.to_string(),
            destination: dst.to_string(),
            overwrite,
            fail_on_error: true,
        }
    }

    #[test]
    fn archive_refuses_an_existing_destination_unless_overwrite_is_set() {
        let tmp = std::env::temp_dir().join(format!("duckle-archive-guard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        let src = tmp.join("data.txt");
        let dst = tmp.join("out.zip");
        std::fs::write(&src, b"fresh").unwrap();
        std::fs::write(&dst, b"an archive somebody already cared about").unwrap();
        let before = std::fs::read(&dst).unwrap();

        let err = run_file_op(&spec(
            "archive",
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            false,
        ));
        assert!(err.is_err(), "archive must refuse to clobber an existing destination");
        assert_eq!(
            std::fs::read(&dst).unwrap(),
            before,
            "the existing file must still be there, byte for byte"
        );

        // With overwrite on it goes ahead, which is the whole point of the box.
        run_file_op(&spec("archive", src.to_str().unwrap(), dst.to_str().unwrap(), true))
            .expect("overwrite=true must archive");
        assert_ne!(std::fs::read(&dst).unwrap(), before, "overwrite=true must replace it");

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn archive_still_writes_when_the_destination_is_new() {
        let tmp = std::env::temp_dir().join(format!("duckle-archive-new-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        let src = tmp.join("data.txt");
        let dst = tmp.join("new.zip");
        std::fs::write(&src, b"fresh").unwrap();

        run_file_op(&spec("archive", src.to_str().unwrap(), dst.to_str().unwrap(), false))
            .expect("a destination that does not exist yet is not a clobber");
        assert!(dst.exists(), "the archive should have been written");

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
