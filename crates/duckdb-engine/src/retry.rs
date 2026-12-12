//! #305: retry a failed run without repeating what is already known-good, and
//! without repeating a side effect nobody asked to repeat.
//!
//! ## Why a receipt exists at all
//!
//! A retry has to answer "is this the same work?" before it can reuse anything,
//! and nothing recorded today can answer it. [`crate::history::RunRecord`] keeps
//! aggregate status, a row total and an error string; it has no per-node
//! outcome, no pipeline identity, and no link between runs. `RunResult` and
//! `NodeRunStatus` carry the detail but are `Serialize` only, so a finished run
//! is unreadable the moment the process ends. The run log is NDJSON gated on
//! `DUCKLE_LOG_DIR`, with every run of a pipeline in one unindexed file.
//!
//! So this module writes a small, addressable **receipt** per run, and the
//! retry planner reads it. The receipt is deliberately not the run history: the
//! history is a human-facing list capped at 50 entries, and a retry needs a
//! record keyed by run id that does not age out from under it.
//!
//! ## What a retry can and cannot reuse
//!
//! Reuse rides entirely on the existing output cache, and that cache is
//! narrower than it looks:
//!
//! - It is **opt-in per node** (`cacheOutput`), declared by six components out
//!   of ~382, so a pipeline that never ticked the box reuses nothing.
//! - It skips a stage's **own compute**, given an input that already exists in
//!   this run. `outcache::input_fingerprint` reads the upstream relation out of
//!   the run's temp database to form the key, so the input must have been
//!   produced first. It does not skip producing the input, and sources are
//!   refused outright.
//!
//! That is why this planner promises reuse per node rather than "resume from
//! node N": the honest unit is a stage whose recorded output still exists and
//! whose identity still matches, not a cut across the graph.
//!
//! ## The refusal is the point
//!
//! A sink writes somewhere outside the run. Nothing in the engine can currently
//! tell an idempotent sink from one that must not be repeated: there is no
//! side-effect classification, and write mode is a per-connector property with
//! no shared meaning. So the planner does not guess. It reports every sink it
//! would re-execute and refuses to plan the retry until the operator says to
//! rewrite them. Being told "this will write to 3 sinks again" is the whole
//! value; quietly doing it is the failure this exists to prevent.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The engine build a run happened under. A parser fix or a changed default
/// makes the same input produce a different answer, which is the same reason
/// the output cache bakes the build into its key. The release version: the
/// crates' own is a 0.0.1 placeholder no upgrade ever changed.
pub const ENGINE_VERSION: &str = crate::VERSION;

/// Components that write outside the run without carrying the `snk.` prefix
/// the refusal was keyed on (#305).
///
/// `ctl.file` is a typed filesystem operation - its `op` is copy, move or
/// delete - and `code.shell` runs a command. Repeating either is precisely "a
/// side effect nobody asked to repeat", and neither could ever be refused,
/// because the classification read the prefix. Verified reuse does not rescue
/// them either: an output is only recorded after an output-cache hit for a
/// stage that produced a cacheable relation, which neither of these does, so
/// they land on "nothing durable was recorded for it" and re-execute.
///
/// Deliberately short. `xf.dbt` and the `xf.ai.*` transforms also reach outside
/// the run and are NOT here: dbt is idempotent for most people, and refusing
/// every dbt retry would teach operators to pass `--rerun-sinks` by reflex,
/// which costs more than the gap it closes. Add one only with a reason.
const WRITES_OUTSIDE_THE_RUN: [&str; 2] = ["ctl.file", "code.shell"];

/// One node, as the run left it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ReceiptNode {
    /// "ok", "unchanged", "skipped", "error" - straight off the run result.
    pub status: String,
    /// "source" / "transform" / "sink" and friends. Carried because the sink
    /// refusal depends on it and re-deriving it later would mean re-planning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The output-cache key this node's result was stored under, when it had
    /// one. Absent for every node that is not cache-eligible, which is most of
    /// them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_cache_key: Option<String>,
    /// Rows the node reported, when it reported any (#309).
    ///
    /// Absent is not zero: a run that failed at node two has counts for nothing
    /// after it, and calling those zero would make a comparison report a
    /// collapse in volume that never happened.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    /// How long the node took, when it was measured (#309).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

/// Every node of a finished run, in receipt terms.
///
/// One constructor because there were six copies of this mapping - the runner,
/// MCP, two in the console, two in the scheduler - and adding a field to the
/// receipt meant finding all six. #259 already shipped once having missed two
/// surfaces; this is the shape that stops it happening a third time.
pub fn nodes_of(result: &crate::RunResult) -> BTreeMap<String, ReceiptNode> {
    result
        .nodes
        .iter()
        .map(|(id, st)| {
            (
                id.clone(),
                ReceiptNode {
                    status: st.status.clone(),
                    kind: st.kind.clone(),
                    output_cache_key: result.cache_keys.get(id).cloned(),
                    rows: st.rows,
                    duration_ms: st.duration_ms,
                },
            )
        })
        .collect()
}

/// What a run was, in the terms a retry needs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RunReceipt {
    pub run_id: String,
    /// What started this run: "manual", "scheduled", "plan", "api", "mcp",
    /// "retry", "follow", "desktop".
    ///
    /// #259: recorded because "why did this run" is the first question asked of
    /// a run nobody remembers starting, and the answer was previously spread
    /// across four surfaces that each described it differently or not at all.
    #[serde(default = "unknown_trigger")]
    pub trigger: String,
    /// Where the run got to.
    ///
    /// Written as `running` BEFORE the work starts, so a run that never
    /// finishes still exists to be found. A process that dies leaves its
    /// receipt saying `running` forever, which is what [`reconcile`] turns into
    /// an honest `interrupted`.
    #[serde(default = "unknown_state")]
    pub state: String,
    /// The OS process that owns this run while it is `running`.
    ///
    /// Only meaningful together with `state == "running"`, and only on the host
    /// that wrote it. Used by [`reconcile`] to avoid calling a live run dead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    /// The run this one was a retry of. `None` for an original run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_run_id: Option<String>,
    pub at: String,
    pub status: String,
    pub pipeline_name: String,
    /// Where the pipeline file was, so a retry can find the same one rather
    /// than asking the operator to remember.
    pub pipeline_path: String,
    /// sha256 of the pipeline document **as parsed**, before any resolution
    /// pass. Taken pre-resolution deliberately: `apply_time_builtins` stamps a
    /// fresh date into the document on every run, so a hash taken afterwards
    /// would differ every day and call an unchanged pipeline changed.
    pub pipeline_hash: String,
    pub engine_version: String,
    /// The parameters the run was given, with every declared secret replaced by
    /// `***` (#309).
    ///
    /// Replaced rather than dropped: a missing key reads as "never supplied",
    /// and "was this run given a token at all?" is a question worth being able
    /// to answer. The redaction is [`crate::params::Resolved::for_history`], so
    /// what counts as a secret is the pipeline's own declaration rather than a
    /// guess made here about the name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parameters: BTreeMap<String, String>,
    /// Files this run produced through an external component (#307).
    ///
    /// Referenced rather than streamed: a document, a model or a report is a
    /// file, and a run's provenance should say where it is and what it hashed
    /// to rather than carrying its bytes through a table.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifacts: Vec<crate::ProducedArtifact>,
    /// #305: what each node durably produced, by node id.
    ///
    /// This is what makes reuse mean something. `nodes[id].status == "ok"` is a
    /// fact about the past; an entry here is a uri, a size and a sha256, which
    /// a retry can CHECK before binding it. A run that reuses an output never
    /// reuses a historical status by itself.
    ///
    /// Empty for a run whose nodes were not cache-eligible, which is most of
    /// them, and for every run written before this existed.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub outputs: BTreeMap<String, crate::nodeout::NodeOutput>,
    /// The external components this run's pipeline named, with their hashes
    /// (#307 criterion 4).
    ///
    /// A version alone would not answer "what exactly did this run execute":
    /// a component edited in place keeps its version, which is the case worth
    /// guarding against.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub components: Vec<crate::plugin::Used>,
    /// The partition this run processed (#295).
    ///
    /// With `parent_run_id` naming the backfill, this makes "which slice
    /// produced this output" answerable from the receipt alone, rather than by
    /// correlating timestamps against a plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_key: Option<String>,
    /// The admission pool this run was queued in (#289).
    ///
    /// Absent for a run that predates pools or went through a path with no
    /// gate. Recorded because "which pool was this in" is the first question
    /// when a pipeline is slower than expected and the answer is that it spent
    /// four minutes waiting rather than running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_pool: Option<String>,
    /// Why the run is queued, when it is.
    ///
    /// `resource_pool_capacity` is the only reason today. Named rather than
    /// implied so pool capacity is distinguishable from the other things that
    /// can hold a run back - pipeline overlap, a backfill's own bound - without
    /// having to infer it from what else is running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_reason: Option<String>,
    /// When the run entered the queue, and when it actually started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    /// How long the run waited for a permit, in milliseconds.
    ///
    /// Separate from duration, which is time spent running. A pool that is
    /// never saturated and one that queues for ten minutes are
    /// indistinguishable without this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_ms: Option<u64>,
    /// The release this run was produced by, when the workspace has an active
    /// one (#297 criterion 5).
    ///
    /// Read at `begin`, so a run is bound to the release that was active when
    /// it started. A run already in flight when someone activates a new release
    /// keeps naming the one it started under - it did not silently change code
    /// halfway through, and its record should not claim otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_id: Option<String>,
    /// Where each parameter came from, and what it displaced (#317).
    ///
    /// Beside `parameters` rather than replacing it: that map is what #309
    /// compares two runs on, and it stays a plain name-to-value document. This
    /// answers the different question - was this value deliberately overridden,
    /// or bound twice by accident - which last-write-wins with no record cannot.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameter_sources: Vec<crate::params::Effective>,
    pub nodes: BTreeMap<String, ReceiptNode>,
}

fn unknown_trigger() -> String {
    "unknown".to_string()
}

fn unknown_state() -> String {
    // A receipt written before states existed finished one way or another and
    // is not running now, so reading it as `running` would make `reconcile`
    // rewrite history it knows nothing about.
    "finished".to_string()
}

/// The states a run passes through (#259).
/// #289: the run exists and is waiting for an admission permit.
///
/// A distinct state rather than an early `running`, because the two need
/// opposite handling: a queued run has started nothing, can be cancelled with
/// no side effects to undo, and its wait is not execution time. It also gives
/// an API or MCP caller a durable id immediately instead of holding the request
/// open until capacity appears.
pub const QUEUED: &str = "queued";
pub const RUNNING: &str = "running";
pub const INTERRUPTED: &str = "interrupted";
pub const FINISHED: &str = "finished";

/// Mint a run id and record that the run has STARTED, before any work happens.
///
/// This is the half #259 is really about. A receipt written only at the end
/// exists exactly when it is least needed: a run that was killed, or whose
/// server went down, leaves nothing at all, so "what was running when this box
/// rebooted?" has no answer. Writing first and updating after means an
/// unfinished run is still a run you can find.
pub fn begin(
    workspace: &Path,
    run_id: &str,
    trigger: &str,
    pipeline_name: &str,
    pipeline_path: &str,
    pipeline_hash: &str,
    parent_run_id: Option<String>,
) -> RunReceipt {
    // A pid alone cannot say who owns this receipt, so remember that we do.
    crate::runlock::claim_started(workspace, run_id);
    let receipt =
        new_receipt(workspace, run_id, trigger, pipeline_name, pipeline_path, pipeline_hash, parent_run_id);
    // Best effort: a run that cannot record itself is still a run that happens.
    let _ = write(workspace, &receipt);
    export_lineage(workspace, &receipt, crate::openlineage::EventType::Start);
    receipt
}

/// Record a run that has been accepted and not started yet, before the caller hears of it.
///
/// So that another server asked about this id can answer. `begin` replaces this when the run
/// gets going, which is why it sends nothing to lineage: the run has not started.
pub fn accept(workspace: &Path, run_id: &str, pipeline_name: &str, pipeline_path: &str) {
    crate::runlock::claim_started(workspace, run_id);
    let mut receipt = new_receipt(workspace, run_id, "manual", pipeline_name, pipeline_path, "", None);
    receipt.state = QUEUED.to_string();
    receipt.status = QUEUED.to_string();
    receipt.queued_at = Some(chrono::Utc::now().to_rfc3339());
    let _ = write(workspace, &receipt);
}

/// An accepted run that never started. Finished as an error, or it would read as queued
/// for ever.
pub fn abandon(workspace: &Path, run_id: &str, why: &str) {
    if let Ok(receipt) = load(workspace, run_id) {
        if receipt.state != FINISHED {
            eprintln!("duckle: {run_id} did not start: {why}");
            finish(workspace, receipt, "error", BTreeMap::new());
        }
    }
}

fn new_receipt(
    workspace: &Path,
    run_id: &str,
    trigger: &str,
    pipeline_name: &str,
    pipeline_path: &str,
    pipeline_hash: &str,
    parent_run_id: Option<String>,
) -> RunReceipt {
    RunReceipt {
        run_id: run_id.to_string(),
        trigger: trigger.to_string(),
        state: RUNNING.to_string(),
        pid: Some(std::process::id()),
        parent_run_id,
        at: chrono::Utc::now().to_rfc3339(),
        status: RUNNING.to_string(),
        pipeline_name: pipeline_name.to_string(),
        pipeline_path: pipeline_path.to_string(),
        pipeline_hash: pipeline_hash.to_string(),
        engine_version: ENGINE_VERSION.to_string(),
        // Whatever `DUCKLE_ENVIRONMENT` names, defaulting to the one an
        // unconfigured workspace uses. Absent when the workspace has no
        // releases at all, which is every workspace that has not asked for
        // them.
        release_id: crate::release::active(
            workspace,
            &std::env::var("DUCKLE_ENVIRONMENT").unwrap_or_else(|_| "default".into()),
        ),
        parameters: BTreeMap::new(),
        parameter_sources: Vec::new(),
        components: Vec::new(),
        artifacts: Vec::new(),
        outputs: BTreeMap::new(),
        partition_key: None,
        resource_pool: None,
        queue_reason: None,
        queued_at: None,
        started_at: None,
        queue_ms: None,
        nodes: BTreeMap::new(),
    }
}

/// Ask whoever owns a run to stop it.
///
/// A server can only stop a run it started: the handle that kills the engine is in that
/// process. So a request reaching another server leaves this beside the receipt, the owner
/// polls for it, and `finish` clears it.
pub fn request_cancel(workspace: &Path, run_id: &str) -> std::io::Result<()> {
    std::fs::write(cancel_path(workspace, run_id), b"")
}

/// Whether somebody has asked for this run to stop.
pub fn cancel_requested(workspace: &Path, run_id: &str) -> bool {
    cancel_path(workspace, run_id).exists()
}

fn cancel_path(workspace: &Path, run_id: &str) -> PathBuf {
    path_for(workspace, run_id).with_extension("cancel")
}

/// Emit one OpenLineage event, if the workspace has asked for them (#311).
///
/// Called from `begin` and `finish` rather than from each surface, because
/// there are eight of those and a lineage feed that covers six is one nobody
/// can reason about - the missing runs look like runs that never happened. The
/// same reason `nodes_of` exists.
///
/// Every step is best effort. Nothing here may end a run.
fn export_lineage(workspace: &Path, receipt: &RunReceipt, kind: crate::openlineage::EventType) {
    let Some(cfg) = crate::openlineage::load(workspace) else { return };
    // The catalog names what each node touches. Reading only the SAVED graph
    // left every event without datasets until someone ran `catalog build`, and
    // a lineage feed nobody can draw is the failure it exists to prevent.
    // `load_or_rebuild` rescans only when the graph is missing or its
    // stat-only fingerprint says the pipelines changed, and only for a
    // workspace that asked for these events. If even that fails, the run's
    // identity, timing and outcome still go out with `catalogAvailable`
    // false, so a consumer can tell unknown datasets from none.
    let catalog = crate::catalog::load_or_rebuild(workspace).ok();
    let pipeline_id = Path::new(&receipt.pipeline_path)
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| receipt.pipeline_name.clone());
    let empty = crate::catalog::Catalog::default();
    let mut event = crate::openlineage::event(
        &cfg,
        kind,
        receipt,
        catalog.as_ref().unwrap_or(&empty),
        &pipeline_id,
    );
    event["run"]["facets"]["duckle"]["catalogAvailable"] =
        serde_json::Value::Bool(catalog.is_some());
    crate::openlineage::emit(workspace, &cfg, &event);
}

/// Record how a run ended.
pub fn finish(
    workspace: &Path,
    mut receipt: RunReceipt,
    status: &str,
    nodes: BTreeMap<String, ReceiptNode>,
) {
    receipt.state = FINISHED.to_string();
    receipt.status = status.to_string();
    receipt.pid = None;
    crate::runlock::release_started(&receipt.run_id);
    let _ = std::fs::remove_file(cancel_path(workspace, &receipt.run_id));
    receipt.nodes = nodes;
    let _ = write(workspace, &receipt);
    // After the receipt is durable, so a crash between the two loses the
    // telemetry rather than the record.
    export_lineage(workspace, &receipt, crate::openlineage::EventType::from_status(status));
}

/// Turn abandoned `running` receipts into an honest `interrupted`.
///
/// Called when a server or scheduler starts: anything still marked running that
/// this process does not own was killed rather than completed. `interrupted` is
/// deliberately a distinct answer from `error` - the run did not fail, it
/// stopped being observed, and a caller that treats those the same will retry
/// things that may well have finished.
///
/// Receipts belonging to a LIVE process are left alone, so a second runner on
/// the same workspace does not declare the first one dead.
/// Record that a run exists and is waiting for capacity (#289).
///
/// Written before the wait, so an API caller has a durable id to cancel or
/// inspect while it waits, and a restart finds the run rather than losing it.
pub fn enqueue(workspace: &Path, receipt: &mut RunReceipt, pool: &str, reason: &str) {
    receipt.state = QUEUED.to_string();
    receipt.status = QUEUED.to_string();
    receipt.resource_pool = Some(pool.to_string());
    receipt.queue_reason = Some(reason.to_string());
    receipt.queued_at = Some(chrono::Utc::now().to_rfc3339());
    let _ = write(workspace, receipt);
}

/// The permit arrived; the run is now executing.
pub fn admitted(workspace: &Path, receipt: &mut RunReceipt, waited_ms: u64) {
    receipt.state = RUNNING.to_string();
    receipt.status = RUNNING.to_string();
    receipt.queue_reason = None;
    receipt.started_at = Some(chrono::Utc::now().to_rfc3339());
    receipt.queue_ms = Some(waited_ms);
    let _ = write(workspace, receipt);
}

pub fn reconcile(workspace: &Path, live_pids: &dyn Fn(u32) -> bool) -> Vec<String> {
    let mut changed = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir(workspace)) else {
        return changed;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.extension().is_none_or(|x| x != "json") {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&p) else { continue };
        let Ok(mut r) = serde_json::from_str::<RunReceipt>(&text) else { continue };
        // A QUEUED run whose process is gone is as interrupted as a running
        // one: nobody is waiting for its permit any more, and leaving it queued
        // forever is the stale capacity Louis asked to avoid.
        if r.state != RUNNING && r.state != QUEUED {
            continue;
        }
        // Alive, and ours: the pid answers the first half only. A receipt
        // naming THIS process's pid that this process never started was left by
        // a previous life of that pid, which is every restart of a container
        // whose entrypoint is PID 1. `process_alive` says pid 1 is alive because
        // it is, so the run stayed `running` for ever - and prune and retention
        // both skip `running`, so nothing could ever clear it.
        if r.pid.is_some_and(|pid| crate::runlock::owner_alive(workspace, &r.run_id, pid, live_pids)) {
            continue;
        }
        r.state = INTERRUPTED.to_string();
        r.status = INTERRUPTED.to_string();
        r.pid = None;
        if write(workspace, &r).is_ok() {
            // #311: the run had a START event and would otherwise never get a
            // terminal one, so a collector shows it RUNNING forever -
            // indistinguishable from a run still in flight, which is the exact
            // state the ABORT distinction exists to avoid. This is the only
            // place `interrupted` is ever produced; without it here the ABORT
            // mapping is unreachable from anywhere but a unit test.
            export_lineage(workspace, &r, crate::openlineage::EventType::Abort);
            // And into the run history, which is where monitoring reads.
            //
            // `append_run_record` is only called when a run FINISHES, so an
            // interrupted one left no record at all - and `render_metrics` /
            // `write_metrics_textfile` are rendered from that history. The
            // textfile therefore still carried the PREVIOUS successful run:
            // measured on a workspace whose last run was killed,
            // `duckle_run_last_status 1` and `duckle_run_last_rows 8000000`
            // from the run before it. An operator alerting on
            // `duckle_run_last_status == 0` is never paged, and a pipeline whose
            // only runs were interrupted emits no series at all, so even an
            // alert on "status != 1" has nothing to match.
            //
            // Best-effort, like the lineage export above it: a run that cannot
            // record itself is still a run that was interrupted, and failing
            // here would leave the receipt reconciled but the loop stopped.
            let record = crate::history::RunRecord {
                run_id: Some(r.run_id.clone()),
                at: r.at.clone(),
                status: INTERRUPTED.to_string(),
                duration_ms: 0,
                rows: 0,
                node_count: 0,
                trigger: r.trigger.clone(),
                error: None,
                unchanged: false,
                incomplete: false,
                incomplete_reason: None,
                category: None,
                assets: Vec::new(),
                nodes: Vec::new(),
            };
            let _ = crate::history::append_run_record(workspace, &r.pipeline_name, record);
            let _ = crate::history::write_metrics_textfile(workspace);
            changed.push(r.run_id.clone());
        }
    }
    changed
}

/// Mint a run id for a trigger.
///
/// One format everywhere, because three different ones is what #259 found:
/// the engine minted `run-{pid}-{nanos}` and never persisted it, the console
/// minted its own, and the run history only ever carried the console's.
pub fn new_run_id(pipeline_name: &str, trigger: &str) -> String {
    let safe: String = pipeline_name
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
        .collect();
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or_default();
    format!("run-{trigger}-{safe}-{stamp}")
}

/// Receipts live beside the run history but keyed by run id, because that is
/// what a retry has in its hand.
pub fn dir(workspace: &Path) -> PathBuf {
    workspace.join("runs").join("receipts")
}

/// Where a run started with `--keep-outputs` keeps each step's output, for a
/// later replay. It goes with the run's receipt: see [`sweep_kept_outputs`].
pub fn outputs_dir(workspace: &Path, run_id: &str) -> PathBuf {
    workspace
        .join("runs")
        .join("outputs")
        .join(crate::connectors::sanitize_path_segment(run_id))
}

/// Delete what a run kept for replay once its receipt is gone, whoever removed
/// it - [`prune`], or a retention policy. Without the receipt the run cannot be
/// replayed, so its outputs are only disk, and a run keeps one file per step.
fn sweep_kept_outputs(workspace: &Path, receipts: &Path) {
    let Ok(rd) = std::fs::read_dir(workspace.join("runs").join("outputs")) else { return };
    for e in rd.flatten() {
        let receipt = receipts.join(format!("{}.json", e.file_name().to_string_lossy()));
        if !receipt.exists() {
            let _ = std::fs::remove_dir_all(e.path());
        }
    }
}

/// Where a receipt lives. Public for tests that need to remove one, which is
/// what retention does to it (#303).
pub fn path_for_test(workspace: &Path, run_id: &str) -> PathBuf {
    path_for(workspace, run_id)
}

fn path_for(workspace: &Path, run_id: &str) -> PathBuf {
    dir(workspace).join(format!("{}.json", crate::connectors::sanitize_path_segment(run_id)))
}

/// How many receipts a workspace keeps. Larger than the history's 50 because a
/// receipt is small and a retry is most wanted for a run that is not the most
/// recent one.
const MAX_RECEIPTS: usize = 200;

/// The identity of a pipeline document, for deciding whether two runs are the
/// same work.
pub fn pipeline_hash(doc: &crate::PipelineDoc) -> String {
    let bytes = serde_json::to_vec(doc).unwrap_or_default();
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(&bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// What each step is, for deciding whether an output it recorded still
/// describes it: its component and settings, and the same of every step that
/// feeds it, through the ports it is wired by. Not its name or its place on the
/// canvas, which change nothing it produces.
///
/// Taken on the document as authored, like [`pipeline_hash`], so a `${date}`
/// that resolves differently every day does not make an unchanged step look
/// changed. A setting held outside the document - a connection, a context
/// variable, a child pipeline - is not part of it: a replay reads what the run
/// it replays had, which is the point of one.
pub fn step_identities(doc: &crate::PipelineDoc) -> BTreeMap<String, String> {
    use sha2::{Digest, Sha256};
    fn visit<'a>(
        id: &'a str,
        doc: &'a crate::PipelineDoc,
        shared: &str,
        done: &mut BTreeMap<String, String>,
        visiting: &mut std::collections::BTreeSet<&'a str>,
    ) -> String {
        if let Some(h) = done.get(id) {
            return h.clone();
        }
        let Some(node) = doc.nodes.iter().find(|n| n.id == id) else {
            return format!("missing {id}");
        };
        let mut h = Sha256::new();
        h.update(shared.as_bytes());
        let mut data = serde_json::to_value(&node.data).unwrap_or_default();
        if let Some(o) = data.as_object_mut() {
            o.remove("label");
            o.remove("subtitle");
        }
        h.update(node.flow_type.as_deref().unwrap_or_default().as_bytes());
        h.update(data.to_string().as_bytes());
        visiting.insert(id);
        for e in doc.edges.iter().filter(|e| e.target == id) {
            let mut wire = serde_json::to_value(e).unwrap_or_default();
            if let Some(o) = wire.as_object_mut() {
                o.remove("id");
                if let Some(d) = o.get_mut("data").and_then(|d| d.as_object_mut()) {
                    d.remove("label");
                    d.remove("breakpoint");
                }
            }
            h.update(wire.to_string().as_bytes());
            // The compiler refuses a cycle; here it must only not recurse forever.
            let parent = match visiting.contains(e.source.as_str()) {
                true => "cycle".to_string(),
                false => visit(&e.source, doc, shared, done, visiting),
            };
            h.update(parent.as_bytes());
        }
        visiting.remove(id);
        let out: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
        done.insert(id.to_string(), out.clone());
        out
    }
    // A declared parameter's default can reach any step through `${name}`.
    let shared = serde_json::json!({
        "step": 1,
        "formatVersion": doc.format_version,
        "parameters": doc.parameters,
    })
    .to_string();
    let mut done = BTreeMap::new();
    let mut visiting = std::collections::BTreeSet::new();
    for n in &doc.nodes {
        visit(&n.id, doc, &shared, &mut done, &mut visiting);
    }
    done
}

/// Write a receipt. Best-effort in the caller's hands: a run that cannot record
/// itself is still a run that happened.
pub fn write(workspace: &Path, receipt: &RunReceipt) -> std::io::Result<()> {
    let d = dir(workspace);
    std::fs::create_dir_all(&d)?;
    let text = serde_json::to_string_pretty(receipt).unwrap_or_default();
    // Temp file then rename, so a reader gets the whole of one version or the
    // whole of the other. A plain write truncates first, and every reader here
    // treats an unparseable receipt as a run that is NOT in flight - which is
    // what lets `prune`, running on this very line, delete the receipt of a run
    // that is still going. The temp name carries this writer's pid and a
    // sequence so two writers cannot share it (see `alerts::save_state`).
    let path = path_for(workspace, &receipt.run_id);
    static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = path.with_extension(format!("json.{}.{seq}.tmp", std::process::id()));
    std::fs::write(&tmp, text)?;
    if let Err(e) = std::fs::rename(&tmp, &path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    prune(workspace, &d);
    sweep_kept_outputs(workspace, &d);
    Ok(())
}

/// Is the run behind this id still in flight?
///
/// The same question [`prune`] asks, exposed because retention prunes receipts
/// too and had no way to ask it - so its count-based sweep could delete the
/// receipt of a run that was still going.
pub fn is_in_flight(workspace: &Path, run_id: &str) -> bool {
    is_running(&path_for(workspace, run_id))
}

/// Is this receipt for a run that has not finished?
///
/// Read rather than assumed, because the answer decides whether the file may be
/// deleted. An unreadable receipt is treated as NOT running, so a corrupt file
/// can still be pruned instead of accumulating forever.
fn is_running(path: &Path) -> bool {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|t| serde_json::from_str::<RunReceipt>(&t).ok())
        .is_some_and(|r| r.state == RUNNING)
}

/// Is this receipt one that has positively FINISHED?
///
/// [`prune`] deletes what this says yes to, so the burden of proof sits here: a
/// receipt that cannot be read AT THIS MOMENT is not evidence of a finished run.
/// It used to be - the question was asked the other way round, "is it running",
/// with anything unreadable answering no - and that hands an in-flight run's
/// receipt to the deleter for the duration of any window in which the file
/// cannot be read. On Windows there is such a window on every write: replacing
/// the file is a MoveFileEx, and a reader in that instant gets NotFound. Under a
/// loaded suite this machine measured 884 such reads out of 2776.
///
/// The cost is that a genuinely corrupt receipt is now kept rather than pruned.
/// That is the right way round: a corrupt file is a bounded amount of disk, and
/// the thing on the other side of the trade is the record of a run that is still
/// going - which is what this whole file exists to keep.
fn is_finished(path: &Path) -> bool {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|t| serde_json::from_str::<RunReceipt>(&t).ok())
        .is_some_and(|r| r.state != RUNNING)
}

/// Keep the newest [`MAX_RECEIPTS`] FINISHED receipts, and anything a durable
/// record still names. Best-effort: failing to prune must never fail a run.
///
/// The second half was missing, and it quietly undid the first half of someone
/// else's rule. `retention` deliberately spares a receipt that a retained
/// publication or delivery names, "however old it is", so that "which run
/// produced this" stays answerable for a record still on the log. This runs on
/// EVERY receipt write, so the next pipeline to run took it away again - the
/// protection lasted until the next run, which is to say it did not hold.
fn prune(workspace: &Path, d: &Path) {
    // What the ledgers still point at. Read here rather than passed in, because
    // every caller of `write` would otherwise have to remember to compute it,
    // and the one that forgot would be the bug again.
    let referenced = crate::materialize::referenced_runs(
        &crate::materialize::read(workspace),
        &crate::subscribe::deliveries(workspace).values().cloned().collect::<Vec<_>>(),
    );
    let mut entries: Vec<(std::time::SystemTime, PathBuf)> = match std::fs::read_dir(d) {
        Ok(rd) => rd
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|x| x == "json"))
            .filter_map(|e| {
                let m = e.metadata().ok()?;
                Some((m.modified().ok()?, e.path()))
            })
            // A receipt is written at `begin`, so a long run has an OLD mtime
            // while it is still in flight, and pruning oldest-first would
            // delete it out from under itself. On a busy workspace that is a
            // multi-hour backfill losing exactly the in-flight record this
            // exists to keep.
            //
            // Asked as "is it finished", not "is it not running": only a receipt
            // this has READ and found finished may be deleted. See `is_finished`.
            .filter(|(_, p)| is_finished(p))
            // And not one a publication or delivery still names.
            .filter(|(_, p)| {
                let id = p.file_stem().map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
                !referenced.contains(&id)
            })
            .collect(),
        Err(_) => return,
    };
    if entries.len() <= MAX_RECEIPTS {
        return;
    }
    entries.sort_by_key(|(t, _)| *t);
    for (_, p) in entries.iter().take(entries.len() - MAX_RECEIPTS) {
        let _ = std::fs::remove_file(p);
    }
}

/// Why a receipt could not be read. Absent and unreadable are told apart on
/// purpose: the run history collapses both into an empty list, so a corrupt
/// file there reads as "no runs", and a retry must not repeat that.
#[derive(Debug, PartialEq)]
pub enum LoadError {
    NotFound,
    Unreadable(String),
}

pub fn load(workspace: &Path, run_id: &str) -> Result<RunReceipt, LoadError> {
    let p = path_for(workspace, run_id);
    let text = match std::fs::read_to_string(&p) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(LoadError::NotFound),
        Err(e) => return Err(LoadError::Unreadable(e.to_string())),
    };
    serde_json::from_str(&text).map_err(|e| LoadError::Unreadable(e.to_string()))
}

/// What the retry will do with one node.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", tag = "action")]
pub enum Action {
    /// The recorded output still exists and the identity still matches.
    Reuse { evidence: String },
    /// It will run again, and why.
    ReExecute { reason: String },
    /// It will run again AND it writes somewhere outside the run.
    RewriteSink { reason: String },
    /// #305: not executed and not even read. Its output is reusable, and
    /// nothing that DOES execute depends on it, so binding it would be a file
    /// read for no reader. This is where the hours actually go: a retry that
    /// starts at `normalize` never touches `download` at all.
    Skip { reason: String },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    pub node_id: String,
    #[serde(flatten)]
    pub action: Action,
}

/// A refusal is a plan that was not made. It carries a stable code so a caller
/// can branch on it without matching on prose.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Refusal {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub run_id: String,
    pub parent_run_id: String,
    /// Set when the retry cannot be planned. When present, `decisions` is
    /// empty: a refusal plans nothing, rather than planning something and
    /// hoping the caller checks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refusal: Option<Refusal>,
    pub decisions: Vec<Decision>,
    /// Sinks that would be written again. Empty unless the plan proceeds.
    pub sinks_to_rewrite: Vec<String>,
    /// #305: node id -> the durable output to bind as that node's relation.
    ///
    /// Only the nodes an executing node actually reads. This is what the run
    /// consumes to skip the upstream work; a plan with no bindings re-executes
    /// everything, which is what a retry did before this existed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bindings: BTreeMap<String, String>,
    /// The earliest node that must run again, and why.
    ///
    /// The sentence an operator needs when reuse did not reach as far as they
    /// hoped: "it starts at parse because parse's output is gone" is
    /// actionable, and "reuse did not apply" is not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starts_at: Option<StartsAt>,
    /// Sinks a replay leaves unwritten, because they are not after the step it
    /// starts from: what they wrote in the run it replays stands. Always empty
    /// for a retry, which never leaves a sink.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sinks_left: Vec<String>,
}

/// Where the work actually begins, and what put it there.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StartsAt {
    pub node_id: String,
    pub reason: String,
}

impl Plan {
    /// #305: the nodes this retry does not have to run at all.
    pub fn skipped(&self) -> std::collections::BTreeSet<String> {
        self.decisions
            .iter()
            .filter(|d| matches!(d.action, Action::Skip { .. }))
            .map(|d| d.node_id.clone())
            .collect()
    }

    fn refused(parent: &str, code: &str, message: String) -> Self {
        Plan {
            run_id: String::new(),
            parent_run_id: parent.to_string(),
            refusal: Some(Refusal { code: code.to_string(), message }),
            decisions: Vec::new(),
            sinks_to_rewrite: Vec::new(),
            bindings: BTreeMap::new(),
            starts_at: None,
            sinks_left: Vec::new(),
        }
    }
}

/// Plan a retry of `run_id` against the pipeline as it stands now.
///
/// #305: there is no `cache_hit` hook any more. Reuse used to ask "is something
/// filed under this key still on disk?", which needed the planner to be told
/// where the cache keeps things - and answered a question about a KEY, which is
/// a hash of the inputs. It now reads the durable output the producing run
/// recorded and checks that file itself: uri, size, sha256. A retry reuses a
/// verified output, never a historical status.
pub fn plan(
    workspace: &Path,
    run_id: &str,
    doc: &crate::PipelineDoc,
    new_run_id: &str,
    allow_changed: bool,
    rerun_sinks: bool,
    // #305: the parameters this retry WILL run with. The issue lists "same
    // normalized non-secret parameters" among the safety checks, and it is not
    // decoration: a stage's cached output was computed under the values the
    // original run was given, so reusing it under different ones is the wrong
    // answer produced quickly.
    params: &BTreeMap<String, String>,
) -> Plan {
    plan_from(workspace, run_id, doc, new_run_id, allow_changed, rerun_sinks, params, None)
}

/// [`plan`], or with `from` a REPLAY of the run from that step.
///
/// A replay runs the step and everything after it again, whatever their
/// recorded outputs say, and leaves the rest of the run as it was: a sink that
/// is not after the step is not written, because what it wrote stands. A step
/// before it is read from its kept output when that output is verified and the
/// step, with every step feeding it, is unchanged - so a step can be fixed and
/// the run replayed from it without re-running what feeds it. A run that
/// succeeded can be replayed, which is most of what a replay is for.
#[allow(clippy::too_many_arguments)]
pub fn plan_from(
    workspace: &Path,
    run_id: &str,
    doc: &crate::PipelineDoc,
    new_run_id: &str,
    allow_changed: bool,
    rerun_sinks: bool,
    params: &BTreeMap<String, String>,
    from: Option<&str>,
) -> Plan {
    let prior = match load(workspace, run_id) {
        Ok(r) => r,
        Err(LoadError::NotFound) => {
            return Plan::refused(
                run_id,
                "retry:no-receipt",
                format!(
                    "no receipt for run {run_id}. Only a run started by `duckle-runner --pipeline` \
                     writes one, so a run from the API, the scheduler or the desktop app cannot be \
                     retried by id yet."
                ),
            )
        }
        Err(LoadError::Unreadable(e)) => {
            return Plan::refused(
                run_id,
                "retry:unreadable-receipt",
                format!("the receipt for run {run_id} could not be read ({e}). Refusing to guess."),
            )
        }
    };

    // #259: `interrupted` is not a failure, but it is not a success either -
    // the run stopped being observed and may have written anything or nothing.
    // Retrying it is legitimate; the sink refusal below is what keeps it safe.
    // Resolved first, so a step that is not there is refused rather than
    // planned as a replay of nothing.
    let from: Option<&str> = match from {
        None => None,
        Some(step) => {
            let named = crate::plan::steps_named(doc, step);
            let ids = |at: &[usize]| {
                at.iter().map(|&i| doc.nodes[i].id.as_str()).collect::<Vec<_>>().join(", ")
            };
            match named.len() {
                1 => Some(doc.nodes[named[0]].id.as_str()),
                0 => {
                    return Plan::refused(
                        run_id,
                        "retry:no-such-step",
                        format!(
                            "this pipeline has no step '{step}' to replay from. Its steps: {}.",
                            ids(&(0..doc.nodes.len()).collect::<Vec<_>>())
                        ),
                    )
                }
                n => {
                    return Plan::refused(
                        run_id,
                        "retry:ambiguous-step",
                        format!(
                            "{n} steps are named '{step}', so name the one to replay from by its id: {}.",
                            ids(&named)
                        ),
                    )
                }
            }
        }
    };

    // A replay names where it starts, and the sinks after that step are asked
    // about like any other write, so a run that worked can be replayed.
    if prior.status == "ok" && from.is_none() {
        return Plan::refused(
            run_id,
            "retry:run-succeeded",
            format!(
                "run {run_id} succeeded. Retrying it would repeat work that already landed, \
                 including anything it wrote."
            ),
        );
    }

    let now_hash = pipeline_hash(doc);
    // A replay asks this of each step instead: an output is read only while the
    // step that produced it, and every step feeding it, is unchanged.
    if now_hash != prior.pipeline_hash && !allow_changed && from.is_none() {
        return Plan::refused(
            run_id,
            "retry:pipeline-changed",
            format!(
                "the pipeline has changed since run {run_id} (was {}, now {}). Nothing recorded by \
                 that run describes this pipeline, so reuse cannot be justified. Re-run it \
                 normally, or pass --allow-changed to retry with reuse disabled.",
                &prior.pipeline_hash[..prior.pipeline_hash.len().min(12)],
                &now_hash[..now_hash.len().min(12)]
            ),
        );
    }
    if prior.engine_version != ENGINE_VERSION && !allow_changed {
        return Plan::refused(
            run_id,
            "retry:engine-changed",
            format!(
                "run {run_id} ran under engine {} and this is {ENGINE_VERSION}. A fix or a changed \
                 default can make the same input produce a different answer, so its outputs are \
                 not reusable. Pass --allow-changed to retry with reuse disabled.",
                prior.engine_version
            ),
        );
    }
    if params != &prior.parameters && !allow_changed {
        let differing: Vec<String> = prior
            .parameters
            .keys()
            .chain(params.keys())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .filter(|k| prior.parameters.get(*k) != params.get(*k))
            .cloned()
            .collect();
        return Plan::refused(
            run_id,
            "retry:parameters-changed",
            format!(
                "run {run_id} was given different parameters from the ones this retry would use \
                 ({}). Its recorded outputs were computed under the old values, so reusing them \
                 would produce an answer that belongs to neither set. Pass --allow-changed to \
                 retry with reuse disabled.",
                differing.join(", ")
            ),
        );
    }
    // A changed pipeline or engine may still be retried, but never with reuse:
    // the recorded outputs describe work that no longer exists.
    // Parameters belong in this condition, not only in the refusal above:
    // --allow-changed lets a retry PROCEED, and it must not thereby let it
    // bind an output computed under values it is no longer using. Without this
    // the escape hatch is the one path where the safety check does not hold.
    let reuse_allowed = (now_hash == prior.pipeline_hash || from.is_some())
        && prior.engine_version == ENGINE_VERSION
        && params == &prior.parameters;
    let identities = step_identities(doc);
    // The step a replay starts from, and everything after it.
    let mut after: std::collections::BTreeSet<&str> = from.into_iter().collect();
    let mut walk: Vec<&str> = after.iter().copied().collect();
    while let Some(n) = walk.pop() {
        for e in doc.edges.iter().filter(|e| e.source == n) {
            if after.insert(e.target.as_str()) {
                walk.push(e.target.as_str());
            }
        }
    }
    let mut sink_ids: std::collections::BTreeSet<String> = Default::default();

    let mut decisions: Vec<Decision> = Vec::new();
    let mut sinks = Vec::new();
    for node in &doc.nodes {
        let id = node.id.clone();
        let prior_node = prior.nodes.get(&id);
        // Whether this writes outside the run is a property of the PIPELINE, not
        // of what the broken run managed to record. A run that died at the first
        // node records nothing for anything downstream, so asking the receipt
        // would answer "not a sink" for every sink the failure never reached -
        // and the retry would then re-run them without saying so.
        let is_sink = node
            .data
            .component_id
            .as_deref()
            .is_some_and(|c| c.starts_with("snk.") || WRITES_OUTSIDE_THE_RUN.contains(&c))
            || prior_node.and_then(|n| n.kind.as_deref()) == Some("sink");

        if is_sink {
            sink_ids.insert(id.clone());
        }

        let action = if after.contains(id.as_str()) {
            let reason = match from == Some(id.as_str()) {
                true => "the replay starts here".to_string(),
                false => format!("it is after {}, where the replay starts", from.unwrap_or_default()),
            };
            if is_sink { Action::RewriteSink { reason } } else { Action::ReExecute { reason } }
        } else if !reuse_allowed {
            let reason = "the pipeline or engine changed, so nothing recorded is reusable".to_string();
            if is_sink { Action::RewriteSink { reason } } else { Action::ReExecute { reason } }
        } else {
            match prior_node {
                None => {
                    let reason = "the previous run did not record this node".to_string();
                    if is_sink { Action::RewriteSink { reason } } else { Action::ReExecute { reason } }
                }
                Some(n) if n.status == "error" => {
                    let reason = "it failed last time".to_string();
                    if is_sink { Action::RewriteSink { reason } } else { Action::ReExecute { reason } }
                }
                // A sink is never reused, whatever was recorded: its effect
                // is outside the run, and binding a relation does not undo or
                // redo that.
                Some(_) if is_sink => Action::RewriteSink {
                    reason: "a sink writes outside the run, so its result is not reusable".into(),
                },
                // #305: reuse rides on a VERIFIED durable output, never on the
                // recorded status. `nodes[id].status == "ok"` is a fact about
                // the past; an output record is a uri, a size and a hash, and
                // those can be checked now.
                Some(n) => match prior.outputs.get(&id) {
                    // Only a replay gets here with a changed pipeline.
                    Some(out)
                        if now_hash != prior.pipeline_hash
                            && out.step.as_ref() != identities.get(&id) =>
                    {
                        Action::ReExecute { reason: format!("it, or a step feeding it, changed since run {run_id}") }
                    }
                    Some(out) => match out.verify() {
                        Ok(()) => Action::Reuse {
                            evidence: format!("{} ({} bytes, sha256 {})", out.uri, out.bytes, &out.sha256[..out.sha256.len().min(12)]),
                        },
                        // Trusting the receipt here is exactly what would turn
                        // "verified reuse" into decoration.
                        Err(why) => Action::ReExecute { reason: why.describe() },
                    },
                    None => {
                        let reason = match n.output_cache_key.is_some() {
                            // It was cached but under a key alone, by a build
                            // before outputs were recorded. A key is a hash of
                            // the INPUTS - it cannot say the file is still
                            // there - so it is not evidence.
                            true => "its output was not recorded in a form that can be verified"
                                .to_string(),
                            false => "nothing durable was recorded for it".to_string(),
                        };
                        Action::ReExecute { reason }
                    }
                },
            }
        };
        if matches!(action, Action::RewriteSink { .. }) {
            sinks.push(id.clone());
        }
        decisions.push(Decision { node_id: id, action });
    }

    // #305: what actually has to happen, walked BACKWARDS from the ends.
    //
    // Forwards does not work, and getting it wrong is not subtle: it leaves the
    // download running. The question is not "does anything read this node" but
    // "is this node still needed at all" - and a node whose consumer is bound
    // from a file is not, because a bound node reads that file rather than its
    // parents. So the walk starts at the ends and stops at every binding:
    //
    //     required(sink)
    //     required(n) and n is bound   -> stop, its parents are not needed
    //     required(n) and n must run   -> its parents become required
    let reusable: std::collections::BTreeSet<&str> = decisions
        .iter()
        .filter(|d| matches!(d.action, Action::Reuse { .. }))
        .map(|d| d.node_id.as_str())
        .collect();
    let mut parents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut has_consumer: std::collections::BTreeSet<&str> = Default::default();
    for e in &doc.edges {
        parents.entry(e.target.as_str()).or_default().push(e.source.as_str());
        has_consumer.insert(e.source.as_str());
    }
    // The ends: every sink, and every node nothing reads - a pipeline may
    // finish in a transform, and dropping it would plan a run that produces
    // nothing. A replay's ends are the step it starts from and everything after
    // it, so a sink that is not after that step is never reached.
    let mut queue: Vec<&str> = match from {
        Some(_) => after.iter().copied().collect(),
        None => decisions
            .iter()
            .filter(|d| {
                matches!(d.action, Action::RewriteSink { .. })
                    || !has_consumer.contains(d.node_id.as_str())
            })
            .map(|d| d.node_id.as_str())
            .collect(),
    };
    let mut required: std::collections::BTreeSet<&str> = Default::default();
    while let Some(n) = queue.pop() {
        if !required.insert(n) {
            continue;
        }
        // A bound node reads its file, not its inputs. The chain stops here,
        // and everything above it is the work this retry does not do.
        if reusable.contains(n) {
            continue;
        }
        if let Some(ps) = parents.get(n) {
            queue.extend(ps.iter().copied());
        }
    }

    // Only a write this run will make is asked about. For a retry that is every
    // sink, since each is an end; a replay reaches only the ones after its step.
    sinks.retain(|s| required.contains(s.as_str()));
    if !sinks.is_empty() && !rerun_sinks {
        return Plan::refused(
            run_id,
            "retry:would-rewrite-sinks",
            format!(
                "this retry would write again to {}: {}. Nothing here can tell a write that is \
                 safe to repeat from one that is not, so it will not be decided for you. Re-run \
                 with --rerun-sinks once you know repeating those writes is safe.",
                sinks.len(),
                sinks.join(", ")
            ),
        );
    }
    let required: std::collections::BTreeSet<String> =
        required.into_iter().map(str::to_string).collect();

    let mut bindings = BTreeMap::new();
    let mut sinks_left = Vec::new();
    for d in decisions.iter_mut() {
        if !required.contains(&d.node_id) {
            let reason = match from.filter(|_| sink_ids.contains(&d.node_id)) {
                Some(f) => {
                    sinks_left.push(d.node_id.clone());
                    match prior.nodes.get(&d.node_id).map(|n| n.status.as_str()) {
                        Some("ok") | Some("unchanged") => {
                            format!("not after {f}, so what it wrote in run {run_id} stands")
                        }
                        Some(status) => format!("not after {f}; run {run_id} left it {status}"),
                        None => format!("not after {f}; run {run_id} did not reach it"),
                    }
                }
                None => "nothing this retry has to produce depends on it".into(),
            };
            d.action = Action::Skip { reason };
            continue;
        }
        if matches!(d.action, Action::Reuse { .. }) {
            if let Some(out) = prior.outputs.get(&d.node_id) {
                bindings.insert(d.node_id.clone(), out.uri.clone());
            }
        }
    }

    // The earliest node in document order that has to run again. Document order
    // is the order the compiler stages them, so "earliest" is the one an
    // operator would point at first.
    let starts_at = decisions
        .iter()
        .find(|d| matches!(d.action, Action::ReExecute { .. } | Action::RewriteSink { .. }))
        .map(|d| StartsAt {
            node_id: d.node_id.clone(),
            reason: match &d.action {
                Action::ReExecute { reason } | Action::RewriteSink { reason } => reason.clone(),
                _ => String::new(),
            },
        });

    Plan {
        run_id: new_run_id.to_string(),
        parent_run_id: run_id.to_string(),
        refusal: None,
        decisions,
        sinks_to_rewrite: sinks,
        bindings,
        starts_at,
        sinks_left,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A receipt is written whole, not over the top of the old one.
    ///
    /// `write` truncated the file in place, and `prune` runs on EVERY receipt
    /// write and asks about every OTHER receipt in the workspace. An unreadable
    /// receipt counts as not running, on purpose, so a reader that caught a
    /// write mid-flight concluded a multi-hour backfill had finished and pruned
    /// it - its mtime being old by definition, which is the case that filter
    /// exists for. `duckle retry <id>` then reports no receipt for a live run.
    ///
    /// Proven through an open handle rather than a racing thread: a handle on
    /// the old file keeps reading the old file across a rename, and sees the new
    /// bytes (or a truncated file) across an in-place write. That is the
    /// difference, stated without a timing window - and without the heavy
    /// concurrent I/O that a spin-loop version puts on the whole test binary.
    #[test]
    fn a_receipt_is_written_whole_rather_than_over_the_old_one() {
        use std::io::Read;
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().to_path_buf();
        let mut r = begin(&ws, "run-atomic", "scheduled", "orders", "pipelines/orders.json", "h", None);
        r.pipeline_name = "first".into();
        write(&ws, &r).unwrap();

        // Opened BEFORE the second write, and held across it.
        let mut held = std::fs::File::open(path_for(&ws, "run-atomic")).unwrap();

        r.pipeline_name = "second".into();
        write(&ws, &r).unwrap();

        let mut seen = String::new();
        held.read_to_string(&mut seen).unwrap();
        assert!(
            seen.contains("first"),
            "the write went over the top of the file a reader already had open, so a \
             reader mid-write sees a partial receipt: {}",
            &seen[..seen.len().min(120)]
        );
        // And the new version is the one on disk.
        assert_eq!(load(&ws, "run-atomic").unwrap().pipeline_name, "second");
        // No temp file left behind.
        let leftovers: Vec<String> = std::fs::read_dir(dir(&ws))
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "temp files left behind: {leftovers:?}");
    }

    /// An interrupted run reaches the run history and the metrics.
    ///
    /// `append_run_record` is only called when a run FINISHES, so an interrupted
    /// one left no record - and the metrics are rendered from that history. The
    /// textfile therefore kept reporting the PREVIOUS successful run: measured
    /// on a workspace whose last run was killed, `duckle_run_last_status 1` and
    /// `duckle_run_last_rows 8000000` from the run before it. An operator
    /// alerting on `duckle_run_last_status == 0` is never paged, and a pipeline
    /// whose only runs were interrupted emits no series at all.
    #[test]
    fn an_interrupted_run_reaches_the_history_and_the_metrics() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().to_path_buf();

        // A run that finished successfully, which is what monitoring last saw.
        crate::history::append_run_record(
            &ws,
            "orders",
            crate::history::RunRecord {
                run_id: Some("run-ok".into()),
                at: "2026-09-20T10:00:00Z".into(),
                status: "ok".into(),
                duration_ms: 1200,
                rows: 8_000_000,
                node_count: 3,
                trigger: "scheduled".into(),
                error: None,
                unchanged: false,
                incomplete: false,
                incomplete_reason: None,
                category: None,
                assets: Vec::new(),
                nodes: Vec::new(),
            },
        )
        .unwrap();

        // And then one that was killed: still `running`, owned by a pid that is
        // never alive on either platform.
        let mut killed = begin(&ws, "run-killed", "scheduled", "orders", "pipelines/orders.json", "h", None);
        killed.pid = Some(u32::MAX);
        write(&ws, &killed).unwrap();
        crate::runlock::release_started("run-killed");

        let changed = reconcile(&ws, &|_pid| false);
        assert_eq!(changed, vec!["run-killed".to_string()]);

        let history = crate::history::load_run_history(&ws, "orders");
        let last = history.last().expect("the interrupted run is recorded");
        assert_eq!(
            last.status, INTERRUPTED,
            "the newest record must be the interrupted run, not the success before it: {history:?}"
        );
        assert_eq!(last.run_id.as_deref(), Some("run-killed"));

        // And the rendered metrics stop claiming the last run succeeded.
        crate::history::write_metrics_textfile(&ws).unwrap();
        let rendered = crate::history::render_metrics(&ws).expect("metrics render");
        let status_line = rendered
            .lines()
            .find(|l| l.starts_with("duckle_run_last_status") && l.contains("orders"))
            .unwrap_or_default()
            .to_string();
        assert!(
            !status_line.trim_end().ends_with(" 1"),
            "the gauge still reports the previous success: {status_line}"
        );
    }

    /// Prune deletes only what it has read and found finished.
    ///
    /// It used to delete anything that did not READ as running, so a receipt
    /// that could not be read at that instant - a half-written file before the
    /// write became atomic, or the Windows rename window that replaces it - was
    /// handed to the deleter. The run it belonged to was still going.
    #[test]
    fn prune_keeps_a_receipt_it_could_not_read() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path().to_path_buf();

        // Oldest first, so under the old rule this is the one deletion made.
        let unreadable = dir(&ws);
        std::fs::create_dir_all(&unreadable).unwrap();
        let corrupt = unreadable.join("run-corrupt.json");
        std::fs::write(&corrupt, "{ this is not a receipt").unwrap();

        // Exactly MAX_RECEIPTS finished ones, so the corrupt file is the only
        // thing that can take the count over the limit.
        for i in 0..MAX_RECEIPTS {
            let mut r = begin(&ws, &format!("run-{i:04}"), "manual", "p", "p.json", "h", None);
            r.state = "success".into();
            r.status = "success".into();
            write(&ws, &r).unwrap();
        }

        assert!(
            corrupt.exists(),
            "a receipt that could not be read was deleted, and the run it belongs to may still be going"
        );
        assert_eq!(
            load(&ws, "run-0000").map(|r| r.state),
            Ok("success".to_string()),
            "and the finished ones are still here, since nothing was over the limit"
        );
    }

    /// #289: a run waiting for capacity exists, and says why.
    #[test]
    fn a_queued_run_is_durable_and_names_its_reason() {
        let tmp = tempfile::tempdir().unwrap();
        let mut r = begin(tmp.path(), "run-q-1", "api", "p", "pipelines/p.json", "h", None);
        enqueue(tmp.path(), &mut r, "heavy", "resource_pool_capacity");

        // An API caller can find it while it waits - which is the point.
        let stored = load(tmp.path(), "run-q-1").expect("a queued run is on disk");
        assert_eq!(stored.state, QUEUED);
        assert_eq!(stored.status, QUEUED);
        assert_eq!(stored.resource_pool.as_deref(), Some("heavy"));
        assert_eq!(stored.queue_reason.as_deref(), Some("resource_pool_capacity"));
        assert!(stored.queued_at.is_some());
        assert!(stored.started_at.is_none(), "it has not started");

        admitted(tmp.path(), &mut r, 4200);
        let started = load(tmp.path(), "run-q-1").unwrap();
        assert_eq!(started.state, RUNNING);
        assert_eq!(started.queue_ms, Some(4200));
        assert!(started.started_at.is_some());
        assert_eq!(started.queue_reason, None, "it is no longer waiting for anything");
        // The wait is recorded separately from execution time.
        assert!(started.queued_at.is_some());
    }

    /// #360: a run on another machine, whose pid means nothing here. It used to be rewritten
    /// to interrupted, and a backfill slice treated that way became claimable and ran twice.
    #[test]
    fn a_run_another_process_is_still_doing_is_not_declared_dead() {
        let tmp = tempfile::tempdir().unwrap();
        let mut r = begin(tmp.path(), "run-far", "api", "p", "pipelines/p.json", "h", None);
        r.pid = Some(u32::MAX);
        write(tmp.path(), &r).unwrap();

        assert_eq!(reconcile(tmp.path(), &|_| false), Vec::<String>::new());
        assert_eq!(load(tmp.path(), "run-far").unwrap().state, RUNNING);

        // The holder goes, which is the only thing that lets a witness go.
        crate::runlock::release_started("run-far");
        assert_eq!(reconcile(tmp.path(), &|_| false), vec!["run-far".to_string()]);
    }

    /// A run another server has accepted exists on disk before anybody hears its id, and is
    /// not reported to lineage until it starts.
    #[test]
    fn an_accepted_run_is_queued_until_it_begins() {
        let tmp = tempfile::tempdir().unwrap();
        accept(tmp.path(), "run-a-1", "p", "pipelines/p.json");
        assert_eq!(load(tmp.path(), "run-a-1").unwrap().state, QUEUED);

        let begun = begin(tmp.path(), "run-a-1", "manual", "p", "pipelines/p.json", "h", None);
        assert_eq!(begun.state, RUNNING);
        assert_eq!(load(tmp.path(), "run-a-1").unwrap().pipeline_hash, "h");
        assert!(reconcile(tmp.path(), &|_| false).is_empty(), "begin dropped the witness accept took");
        finish(tmp.path(), begun, "ok", BTreeMap::new());
    }

    #[test]
    fn a_queued_run_whose_process_died_is_interrupted_not_left_queued() {
        // Otherwise it sits in the queue forever, which is the stale capacity
        // a restart is supposed to clear.
        let tmp = tempfile::tempdir().unwrap();
        let mut r = begin(tmp.path(), "run-q-2", "api", "p", "pipelines/p.json", "h", None);
        enqueue(tmp.path(), &mut r, "heavy", "resource_pool_capacity");
        crate::runlock::release_started("run-q-2");
        let changed = reconcile(tmp.path(), &|_| false);
        assert_eq!(changed, vec!["run-q-2".to_string()]);
        assert_eq!(load(tmp.path(), "run-q-2").unwrap().state, INTERRUPTED);
    }

    fn doc_with(nodes: &[(&str, &str)]) -> crate::PipelineDoc {
        let ns: Vec<serde_json::Value> = nodes
            .iter()
            .map(|(id, comp)| {
                serde_json::json!({
                    "id": id,
                    "position": { "x": 0, "y": 0 },
                    "data": { "label": id, "componentId": comp, "properties": {} }
                })
            })
            .collect();
        serde_json::from_value(serde_json::json!({ "nodes": ns, "edges": [] })).unwrap()
    }

    pub(super) fn receipt(status: &str, hash: &str, nodes: &[(&str, &str, Option<&str>, &str)]) -> RunReceipt {
        RunReceipt {
            run_id: "r1".into(),
            trigger: "manual".into(),
            state: FINISHED.into(),
            pid: None,
            parent_run_id: None,
            at: "2026-08-31T00:00:00Z".into(),
            components: Vec::new(),
            artifacts: Vec::new(),
        outputs: BTreeMap::new(),
            partition_key: None,
            status: status.into(),
            pipeline_name: "p".into(),
            pipeline_path: "/tmp/p.json".into(),
            pipeline_hash: hash.into(),
            engine_version: ENGINE_VERSION.into(),
            parameters: Default::default(),
            parameter_sources: Vec::new(),
            release_id: None,
            resource_pool: None,
            queue_reason: None,
            queued_at: None,
            started_at: None,
            queue_ms: None,
            nodes: nodes
                .iter()
                .map(|(id, st, key, kind)| {
                    (
                        (*id).to_string(),
                        ReceiptNode {
                            status: (*st).to_string(),
                            kind: Some((*kind).to_string()),
                            output_cache_key: key.map(|k| k.to_string()),
                            rows: None,
                            duration_ms: None,
                        },
                    )
                })
                .collect(),
        }
    }

    /// A receipt that records a node's output as a real file on disk.
    fn with_output(mut r: RunReceipt, node: &str, path: &std::path::Path) -> RunReceipt {
        let out =
            crate::nodeout::NodeOutput::of_file(node, Some("r1"), crate::nodeout::Kind::Relation, path)
                .expect("hashable");
        r.outputs.insert(node.to_string(), out);
        r
    }

    fn cached(dir: &std::path::Path, node: &str) -> std::path::PathBuf {
        let p = dir.join(format!("{node}.parquet"));
        std::fs::write(&p, b"rows").unwrap();
        p
    }

    /// A receipt has to survive the process, or a retry has nothing to read.
    #[test]
    fn a_receipt_round_trips() {
        let tmp = tempfile::tempdir().unwrap();
        let r = receipt("error", "abc", &[("a", "ok", Some("K"), "source")]);
        write(tmp.path(), &r).unwrap();
        assert_eq!(load(tmp.path(), "r1").unwrap(), r);
    }

    /// Pruning must never delete a run that is still going.
    ///
    /// The receipt is written at `begin`, so a long run has an OLD mtime while
    /// still being in flight - and prune removes oldest-first. On a busy
    /// workspace a multi-hour backfill would have its record deleted out from
    /// under it, which is precisely the in-flight record #259 exists to keep.
    #[test]
    fn pruning_never_removes_a_run_that_is_still_running() {
        let tmp = tempfile::tempdir().unwrap();
        // A long run, started first and still going.
        begin(tmp.path(), "run-long", "manual", "backfill", "/p.json", "h", None);
        // Then more finished runs than the cap, all newer.
        for i in 0..(MAX_RECEIPTS + 5) {
            let r = begin(tmp.path(), &format!("run-{i}"), "api", "p", "/p.json", "h", None);
            finish(tmp.path(), r, "ok", BTreeMap::new());
        }
        assert!(
            load(tmp.path(), "run-long").is_ok(),
            "the in-flight run's receipt was pruned while it was still running"
        );
    }

    /// #259: the receipt exists BEFORE the work does. A receipt written only at
    /// the end is missing exactly when it is most needed - a killed run, or a
    /// server that went down, leaves nothing to find.
    #[test]
    fn a_run_is_recorded_before_it_starts_and_updated_when_it_ends() {
        let tmp = tempfile::tempdir().unwrap();
        let r = begin(tmp.path(), "run-1", "scheduled", "daily", "/p.json", "hash", None);

        let mid = load(tmp.path(), "run-1").expect("recorded before any work");
        assert_eq!(mid.state, RUNNING, "an unfinished run must be findable");
        assert_eq!(mid.trigger, "scheduled", "and must say what started it");
        assert_eq!(mid.pid, Some(std::process::id()));

        finish(tmp.path(), r, "ok", BTreeMap::new());
        let done = load(tmp.path(), "run-1").unwrap();
        assert_eq!(done.state, FINISHED);
        assert_eq!(done.status, "ok");
        assert_eq!(done.pid, None, "a finished run owns no process");
    }

    /// A process that died leaves its receipt saying `running` forever.
    /// `interrupted` is a distinct answer from `error`: the run did not fail,
    /// it stopped being observed, and treating those the same would retry work
    /// that may well have completed.
    #[test]
    fn an_abandoned_run_becomes_interrupted_rather_than_staying_running() {
        let tmp = tempfile::tempdir().unwrap();
        begin(tmp.path(), "run-dead", "api", "daily", "/p.json", "hash", None);
        crate::runlock::release_started("run-dead");

        let changed = reconcile(tmp.path(), &|_| false); // nothing is alive
        assert_eq!(changed, vec!["run-dead".to_string()]);
        let r = load(tmp.path(), "run-dead").unwrap();
        assert_eq!(r.state, INTERRUPTED);
        assert_ne!(r.status, "error", "interrupted is not the same as failed");
    }

    /// The dangerous direction: a second runner on the same workspace must not
    /// declare the first one's live run dead.
    ///
    /// This used to record its OWN pid and ask "is this process alive", so both
    /// runners were the test process and the case it is named for could not
    /// fail - while serve, handed exactly that predicate, did the thing this
    /// forbids to every other live process. The first runner here is a real,
    /// different process, and liveness is the answer production uses.
    #[test]
    fn reconcile_leaves_a_live_run_alone() {
        let tmp = tempfile::tempdir().unwrap();
        let mut other = crate::runlock::test_sleeper();
        begin(tmp.path(), "run-live", "manual", "daily", "/p.json", "hash", None);
        let mut r = load(tmp.path(), "run-live").unwrap();
        r.pid = Some(other.id());
        write(tmp.path(), &r).unwrap();
        // Standing in for a runner from before witnesses, so the pid is what answers.
        crate::runlock::release_started("run-live");

        let changed = reconcile(tmp.path(), &crate::runlock::process_alive);
        assert!(changed.is_empty(), "another runner's live run was declared dead: {changed:?}");
        assert_eq!(load(tmp.path(), "run-live").unwrap().state, RUNNING);

        // And once that process really has gone, the same call reclaims it -
        // a fix that only ever said "alive" would pass the half above.
        other.kill().expect("kill the other runner");
        other.wait().expect("reap it");
        let changed = reconcile(tmp.path(), &crate::runlock::process_alive);
        assert_eq!(changed, vec!["run-live".to_string()], "a dead runner's run was not reclaimed");
        assert_eq!(load(tmp.path(), "run-live").unwrap().state, INTERRUPTED);
    }

    /// A receipt from a PREVIOUS life of this pid is not a live run.
    ///
    /// A pid is not an identity, and a container entrypoint is PID 1 every time
    /// it starts: Dockerfile.web has no init shim, so a restarted container
    /// finds its OWN pid in the receipt the killed process left, and
    /// `process_alive` answers - correctly - that pid 1 is alive. The run then
    /// stays `running` for ever rather than for "a bounded delay", because the
    /// process it is waiting on is this one. `prune` and `retention` both skip
    /// `running`, so MAX_RECEIPTS never applied to them and the directory grew
    /// without bound, on the one surface with no console to fix it from.
    #[test]
    fn a_receipt_naming_this_pid_that_this_process_never_began_is_reclaimed() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        std::fs::create_dir_all(dir(ws)).unwrap();

        // Exactly what the previous life left behind: `running`, owned by a pid
        // that is alive because it is now OURS.
        std::fs::write(
            dir(ws).join("run-previous-life.json"),
            serde_json::json!({
                "runId": "run-previous-life",
                "state": RUNNING,
                "status": RUNNING,
                "pid": std::process::id(),
                "at": "2026-09-20T10:00:00Z",
                "pipelineName": "orders",
                "pipelinePath": "/pipelines/orders.json",
                "pipelineHash": "h",
                "engineVersion": "0.0.1",
                "nodes": {},
            })
            .to_string(),
        )
        .unwrap();

        // And a run this process really is doing, with the same pid. Without
        // this half, declaring every self-pid receipt dead would pass.
        begin(ws, "run-mine", "manual", "orders", "/pipelines/orders.json", "h", None);
        write(ws, &load(ws, "run-mine").unwrap()).unwrap();

        let changed = reconcile(ws, &crate::runlock::process_alive);
        assert_eq!(
            changed,
            vec!["run-previous-life".to_string()],
            "a receipt this process never began, naming this process's pid, is stale"
        );
        assert_eq!(load(ws, "run-previous-life").unwrap().state, INTERRUPTED);
        assert_eq!(
            load(ws, "run-mine").unwrap().state,
            RUNNING,
            "this process's own run was declared dead"
        );
    }
    /// A receipt written before states existed finished one way or another.
    /// Reading it as `running` would let reconcile rewrite history it knows
    /// nothing about.
    #[test]
    fn an_older_receipt_without_a_state_is_not_declared_interrupted() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir(tmp.path())).unwrap();
        std::fs::write(
            dir(tmp.path()).join("old.json"),
            r#"{"runId":"old","at":"2026-01-01T00:00:00Z","status":"error",
                "pipelineName":"p","pipelinePath":"/p.json","pipelineHash":"h",
                "engineVersion":"0.0.1","nodes":{}}"#,
        )
        .unwrap();
        let changed = reconcile(tmp.path(), &|_| false);
        assert!(changed.is_empty(), "an old receipt is not an abandoned run: {changed:?}");
        assert_eq!(load(tmp.path(), "old").unwrap().status, "error");
    }

    /// One id format everywhere, carrying the trigger - three different formats
    /// is what #259 found.
    #[test]
    fn a_run_id_names_its_trigger_and_is_filesystem_safe() {
        let id = new_run_id("lake/daily load", "scheduled");
        assert!(id.starts_with("run-scheduled-"), "got {id}");
        assert!(!id.contains('/') && !id.contains(' '), "got {id}");
    }

    /// Absent and unreadable are different answers. The run history collapses
    /// both into an empty list, so a corrupt file there reads as "no runs";
    /// a retry that repeated that would silently refuse for the wrong reason.
    #[test]
    fn an_absent_receipt_is_not_an_unreadable_one() {
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(load(tmp.path(), "nope"), Err(LoadError::NotFound));
        std::fs::create_dir_all(dir(tmp.path())).unwrap();
        std::fs::write(dir(tmp.path()).join("bad.json"), "{ not json").unwrap();
        assert!(matches!(load(tmp.path(), "bad"), Err(LoadError::Unreadable(_))));
    }

    /// The pipeline hash must ignore what a run stamps into the document.
    /// `apply_time_builtins` rewrites a dated path on every run, so a hash
    /// taken after resolution would call an unchanged pipeline changed every
    /// day and reuse would never once apply.
    #[test]
    fn the_hash_is_of_the_document_as_authored() {
        let a = doc_with(&[("n", "src.csv")]);
        let b = doc_with(&[("n", "src.csv")]);
        assert_eq!(pipeline_hash(&a), pipeline_hash(&b));
        let c = doc_with(&[("n", "src.json")]);
        assert_ne!(pipeline_hash(&a), pipeline_hash(&c), "a real edit must change it");
    }

    /// AC1, as far as it honestly reaches: a node whose output was cached and
    /// still exists is reused.
    #[test]
    fn an_unchanged_pipeline_plans_reuse_for_a_cached_node() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("extract", "src.xml")]);
        let h = pipeline_hash(&d);
        let file = cached(tmp.path(), "extract");
        let r = receipt("error", &h, &[("extract", "ok", Some("K"), "source")]);
        write(tmp.path(), &with_output(r, "extract", &file)).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        assert!(p.refusal.is_none(), "should plan: {:?}", p.refusal);
        // Nothing reads it, so it is the pipeline's END - required, and served
        // from its verified output rather than re-derived.
        match &p.decisions[0].action {
            Action::Reuse { evidence } => {
                assert!(evidence.contains("sha256"), "the evidence is the file: {evidence}")
            }
            other => panic!("a verified output must not be re-executed: {other:?}"),
        }
    }

    /// The word "verified" in the acceptance criteria has to mean something.
    /// The receipt saying a node succeeded is not evidence its output still
    /// exists; only looking is.
    #[test]
    fn a_missing_cache_file_is_not_reuse() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("extract", "src.xml")]);
        let h = pipeline_hash(&d);
        let file = cached(tmp.path(), "extract");
        let r = receipt("error", &h, &[("extract", "ok", Some("K"), "source")]);
        write(tmp.path(), &with_output(r, "extract", &file)).unwrap();
        // Recorded, then pruned - the ordinary way a receipt and reality differ.
        std::fs::remove_file(&file).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        assert_eq!(
            p.decisions[0].action,
            Action::ReExecute { reason: "its output is gone".into() },
            "trusting the receipt here would promise reuse of a file that is not there"
        );
    }

    /// AC2. A refusal plans NOTHING - it does not hand back decisions and hope
    /// the caller checks the refusal first.
    #[test]
    fn a_changed_pipeline_refuses_and_plans_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("extract", "src.xml")]);
        write(tmp.path(), &receipt("error", "a-different-hash", &[("extract", "ok", Some("K"), "source")]))
            .unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        assert_eq!(p.refusal.as_ref().map(|r| r.code.as_str()), Some("retry:pipeline-changed"));
        assert!(p.decisions.is_empty(), "a refusal must not also plan work");
    }

    /// Every release before this one recorded the crates' 0.0.1 placeholder as
    /// its engine, so an upgrade never registered and a retry reused outputs
    /// the replaced engine had computed. A run from another build is refused.
    #[test]
    fn a_run_from_another_release_is_not_reused() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("extract", "src.xml")]);
        let mut prior = receipt("error", &pipeline_hash(&d), &[("extract", "ok", Some("K"), "source")]);
        prior.engine_version = "0.0.1".into();
        write(tmp.path(), &prior).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        assert_eq!(p.refusal.as_ref().map(|r| r.code.as_str()), Some("retry:engine-changed"));
    }

    /// --allow-changed proceeds, but never with reuse: the recorded outputs
    /// describe work that no longer exists.
    #[test]
    fn allow_changed_proceeds_without_reusing_anything() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("extract", "src.xml")]);
        write(tmp.path(), &receipt("error", "a-different-hash", &[("extract", "ok", Some("K"), "source")]))
            .unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", true, false, &Default::default());
        assert!(p.refusal.is_none(), "allow-changed must proceed: {:?}", p.refusal);
        assert!(
            !matches!(p.decisions[0].action, Action::Reuse { .. }),
            "but it must not reuse an output from a pipeline that changed"
        );
    }

    /// AC3, the part that matters. A sink writes outside the run and nothing
    /// here can tell a safe repeat from an unsafe one, so it is not decided
    /// for the operator.
    #[test]
    fn a_retry_that_would_write_to_a_sink_refuses_until_told() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("extract", "src.xml"), ("publish", "snk.csv")]);
        let h = pipeline_hash(&d);
        write(
            tmp.path(),
            &receipt(
                "error",
                &h,
                &[("extract", "ok", Some("K"), "source"), ("publish", "error", None, "sink")],
            ),
        )
        .unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        let r = p.refusal.expect("must refuse");
        assert_eq!(r.code, "retry:would-rewrite-sinks");
        assert!(r.message.contains("publish"), "must name the sink: {}", r.message);

        // Told explicitly, it proceeds and still says which sinks it will write.
        let ok = plan(tmp.path(), "r1", &d, "r2", false, true, &Default::default());
        assert!(ok.refusal.is_none());
        assert_eq!(ok.sinks_to_rewrite, vec!["publish".to_string()]);
    }

    /// A sink is never reused even when a key was recorded for it: restoring a
    /// table does not redo, or undo, a write that happened outside the run.
    #[test]
    fn a_sink_is_never_reused_even_with_a_cache_key() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("publish", "snk.csv")]);
        let h = pipeline_hash(&d);
        write(tmp.path(), &receipt("error", &h, &[("publish", "ok", Some("K"), "sink")])).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, true, &Default::default());
        assert!(
            matches!(p.decisions[0].action, Action::RewriteSink { .. }),
            "got {:?}",
            p.decisions[0].action
        );
    }

    /// #305: writing outside the run is not the same thing as being a `snk.`.
    ///
    /// `ctl.file` is a typed filesystem operation - its `op` is copy, move or
    /// delete - and `code.shell` runs a command. Both were classified by prefix
    /// alone, so both were re-executed silently on every path that re-runs a
    /// node, while the refusal that exists to stop exactly that fired only for
    /// `snk.`. A retry of `extract -> ctl.file (archive) -> snk.x` re-ran the
    /// move against a file that was no longer there; with `op: delete` there
    /// was nothing to undo.
    #[test]
    fn a_file_operation_and_a_shell_command_are_not_repeated_silently() {
        for comp in ["ctl.file", "code.shell"] {
            let tmp = tempfile::tempdir().unwrap();
            let d = doc_with(&[("step", comp)]);
            let h = pipeline_hash(&d);
            // Recorded as it really would be: the catalog kind for these is
            // "control" / "custom", never "sink", so the receipt cannot rescue
            // them either.
            write(tmp.path(), &receipt("error", &h, &[("step", "ok", Some("K"), "control")]))
                .unwrap();

            let p = plan(tmp.path(), "r1", &d, "r2", false, true, &Default::default());
            assert!(
                matches!(p.decisions[0].action, Action::RewriteSink { .. }),
                "{comp} would repeat its side effect: got {:?}",
                p.decisions[0].action
            );

            // And without --rerun-sinks the plan is refused rather than made,
            // which is the whole point of the classification.
            let refused = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
            assert_eq!(
                refused.refusal.as_ref().map(|r| r.code.as_str()),
                Some("retry:would-rewrite-sinks"),
                "{comp} should stop the plan until the operator says to repeat it"
            );
        }
    }

    /// A transform is still re-executed rather than refused - broadening the
    /// classification must not turn every retry into an acknowledgement.
    #[test]
    fn an_ordinary_transform_is_still_re_executed() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("step", "xf.sql")]);
        let h = pipeline_hash(&d);
        write(tmp.path(), &receipt("error", &h, &[("step", "error", None, "transform")])).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        assert!(p.refusal.is_none(), "a transform must not refuse: {:?}", p.refusal);
        assert!(
            matches!(p.decisions[0].action, Action::ReExecute { .. }),
            "got {:?}",
            p.decisions[0].action
        );
    }

    /// A sink the previous run never REACHED is still a sink.
    ///
    /// The failure that motivated this test: a run that died at the first node
    /// records nothing for anything downstream, so asking the receipt "was this
    /// a sink?" answers no, and the retry planned a quiet re-run of a node that
    /// writes outside the run. The kind has to come from the pipeline being
    /// retried, not from what the broken run managed to record.
    #[test]
    fn a_sink_the_previous_run_never_reached_is_still_a_sink() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("extract", "src.csv"), ("publish", "snk.csv")]);
        let h = pipeline_hash(&d);
        // Only `extract` is recorded, and it failed. `publish` never ran.
        write(tmp.path(), &receipt("error", &h, &[("extract", "error", None, "source")])).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        let r = p.refusal.expect("a retry that would write to an unreached sink must still refuse");
        assert_eq!(r.code, "retry:would-rewrite-sinks");
        assert!(r.message.contains("publish"), "must name it: {}", r.message);
    }

    /// Retrying a run that worked would repeat everything it did, including
    /// what it wrote.
    #[test]
    fn a_run_that_succeeded_is_not_retried() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("n", "src.xml")]);
        let h = pipeline_hash(&d);
        write(tmp.path(), &receipt("ok", &h, &[("n", "ok", None, "source")])).unwrap();
        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        assert_eq!(p.refusal.map(|r| r.code), Some("retry:run-succeeded".to_string()));
    }

    /// Most runs write no receipt yet. Saying so beats guessing at what the
    /// run did.
    #[test]
    fn a_run_with_no_receipt_says_so() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("n", "src.xml")]);
        let p = plan(tmp.path(), "ghost", &d, "r2", false, false, &Default::default());
        let r = p.refusal.expect("must refuse");
        assert_eq!(r.code, "retry:no-receipt");
        assert!(r.message.contains("duckle-runner"), "must say who writes one: {}", r.message);
    }

    /// A node the previous run never reached is re-executed, not assumed fine.
    #[test]
    fn a_node_the_previous_run_never_reached_is_re_executed() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_with(&[("a", "src.xml"), ("b", "xf.filter")]);
        let h = pipeline_hash(&d);
        write(tmp.path(), &receipt("error", &h, &[("a", "ok", Some("K"), "source")])).unwrap();
        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        let b = p.decisions.iter().find(|d| d.node_id == "b").unwrap();
        assert_eq!(
            b.action,
            Action::ReExecute { reason: "the previous run did not record this node".into() }
        );
    }
}

/// #305 AC1: a late failure reuses verified upstream outputs.
#[cfg(test)]
mod chain_reuse {
    use super::tests::receipt;
    use super::*;

    /// The issue's own pipeline: download -> parse -> normalize -> enrich ->
    /// validate -> publish, wired as a line.
    fn chain(nodes: &[(&str, &str)]) -> crate::PipelineDoc {
        let ns: Vec<serde_json::Value> = nodes
            .iter()
            .map(|(id, comp)| {
                serde_json::json!({
                    "id": id,
                    "position": { "x": 0, "y": 0 },
                    "data": { "label": id, "componentId": comp, "properties": {} }
                })
            })
            .collect();
        let es: Vec<serde_json::Value> = nodes
            .windows(2)
            .map(|w| serde_json::json!({ "id": format!("{}-{}", w[0].0, w[1].0),
                                          "source": w[0].0, "target": w[1].0 }))
            .collect();
        serde_json::from_value(serde_json::json!({ "nodes": ns, "edges": es })).unwrap()
    }

    const PIPE: &[(&str, &str)] = &[
        ("download", "src.rest"),
        ("parse", "xf.sql"),
        ("normalize", "xf.sql"),
        ("enrich", "xf.sql"),
        ("publish", "snk.parquet"),
    ];

    /// Record `ok` for the nodes that finished and `error` for the one that
    /// broke, with a real durable output for each that produced one.
    fn prior(
        tmp: &std::path::Path,
        done: &[&str],
        failed: &str,
        with_outputs: &[&str],
    ) -> crate::PipelineDoc {
        let d = chain(PIPE);
        let h = pipeline_hash(&d);
        let mut nodes: Vec<(&str, &str, Option<&str>, &str)> = Vec::new();
        for (id, comp) in PIPE {
            let kind = if comp.starts_with("snk.") { "sink" } else { "transform" };
            if done.contains(id) {
                nodes.push((id, "ok", Some("K"), kind));
            } else if id == &failed {
                nodes.push((id, "error", None, kind));
            }
        }
        let mut r = receipt("error", &h, &nodes);
        for id in with_outputs {
            let p = tmp.join(format!("{id}.parquet"));
            std::fs::write(&p, format!("rows of {id}").as_bytes()).unwrap();
            r.outputs.insert(
                (*id).to_string(),
                crate::nodeout::NodeOutput::of_file(
                    id,
                    Some("r1"),
                    crate::nodeout::Kind::Relation,
                    &p,
                )
                .unwrap(),
            );
        }
        write(tmp, &r).unwrap();
        d
    }

    fn action<'a>(p: &'a Plan, node: &str) -> &'a Action {
        &p.decisions.iter().find(|d| d.node_id == node).expect("a decision").action
    }

    /// The whole point of the issue: `normalize` failed, so `download` is not
    /// touched at all and `parse` is bound from its verified output.
    #[test]
    fn a_late_failure_does_not_repeat_the_download() {
        let tmp = tempfile::tempdir().unwrap();
        let d = prior(tmp.path(), &["download", "parse"], "normalize", &["download", "parse"]);

        let p = plan(tmp.path(), "r1", &d, "r2", false, true, &Default::default());
        assert!(p.refusal.is_none(), "{:?}", p.refusal);

        // Nothing that runs reads `download` - `parse` is bound - so it is not
        // even a file read. This is where the hours are saved.
        assert!(matches!(action(&p, "download"), Action::Skip { .. }), "{:?}", action(&p, "download"));
        assert!(matches!(action(&p, "parse"), Action::Reuse { .. }), "{:?}", action(&p, "parse"));
        assert!(matches!(action(&p, "normalize"), Action::ReExecute { .. }));
        assert!(matches!(action(&p, "enrich"), Action::ReExecute { .. }));
        assert!(matches!(action(&p, "publish"), Action::RewriteSink { .. }));

        // Only what an executing node actually reads is bound.
        assert_eq!(p.bindings.keys().collect::<Vec<_>>(), ["parse"], "{:?}", p.bindings);
        assert!(p.bindings["parse"].ends_with("parse.parquet"));

        let starts = p.starts_at.as_ref().expect("somewhere to start");
        assert_eq!(starts.node_id, "normalize");
        assert!(starts.reason.contains("failed last time"), "{}", starts.reason);
    }

    /// AC1's other half, which Louis asked for by name: when the expected
    /// output is gone, the planner walks back to the earliest stage that must
    /// rerun and says why.
    #[test]
    fn a_pruned_output_walks_the_start_back_and_explains_it() {
        let tmp = tempfile::tempdir().unwrap();
        let d = prior(tmp.path(), &["download", "parse"], "normalize", &["download", "parse"]);
        // `parse` was recorded and has since been pruned.
        std::fs::remove_file(tmp.path().join("parse.parquet")).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, true, &Default::default());
        assert!(matches!(action(&p, "parse"), Action::ReExecute { .. }), "{:?}", action(&p, "parse"));

        let starts = p.starts_at.as_ref().expect("somewhere to start");
        assert_eq!(starts.node_id, "parse", "the start walked back one stage");
        assert!(starts.reason.contains("gone"), "and says why: {}", starts.reason);

        // `parse` now runs, so `download` IS read - and is bound rather than
        // re-downloaded, which is the saving that survives.
        assert!(matches!(action(&p, "download"), Action::Reuse { .. }));
        assert_eq!(p.bindings.keys().collect::<Vec<_>>(), ["download"]);
    }

    /// An output edited underneath is not reusable, and is a different sentence
    /// from one that was deleted.
    #[test]
    fn an_output_that_changed_is_refused_by_its_hash() {
        let tmp = tempfile::tempdir().unwrap();
        let d = prior(tmp.path(), &["download", "parse"], "normalize", &["download", "parse"]);
        std::fs::write(tmp.path().join("parse.parquet"), b"different bytes entirely").unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, true, &Default::default());
        match action(&p, "parse") {
            Action::ReExecute { reason } => {
                assert!(reason.contains("bytes") || reason.contains("hash"), "{reason}")
            }
            other => panic!("edited bytes must not be reused: {other:?}"),
        }
    }

    /// A node recorded by an older build - a cache key and no durable output -
    /// is not evidence. A key is a hash of the INPUTS and cannot say the file
    /// is still there.
    #[test]
    fn a_cache_key_alone_is_not_a_durable_output() {
        let tmp = tempfile::tempdir().unwrap();
        let d = prior(tmp.path(), &["download", "parse"], "normalize", &[]);
        let p = plan(tmp.path(), "r1", &d, "r2", false, true, &Default::default());
        match action(&p, "parse") {
            Action::ReExecute { reason } => assert!(reason.contains("verif"), "{reason}"),
            other => panic!("a key is not an output: {other:?}"),
        }
        assert!(p.bindings.is_empty());
        assert_eq!(p.starts_at.as_ref().unwrap().node_id, "download");
    }

    /// A changed pipeline disables reuse entirely, so nothing is bound even
    /// though the files are all still there (AC2).
    #[test]
    fn a_changed_pipeline_binds_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let _ = prior(tmp.path(), &["download", "parse"], "normalize", &["download", "parse"]);
        // A different pipeline, same node ids.
        let edited = chain(&[
            ("download", "src.rest"),
            ("parse", "xf.jq"),
            ("normalize", "xf.sql"),
            ("enrich", "xf.sql"),
            ("publish", "snk.parquet"),
        ]);
        let p = plan(tmp.path(), "r1", &edited, "r2", true, true, &Default::default());
        assert!(p.refusal.is_none(), "{:?}", p.refusal);
        assert!(p.bindings.is_empty(), "recorded outputs describe work that no longer exists");
        assert!(p.decisions.iter().all(|d| !matches!(d.action, Action::Reuse { .. })));
    }
}

/// #305: "same normalized non-secret parameters" is a safety check, not a note.
#[cfg(test)]
mod parameters_must_match {
    use super::tests::receipt;
    use super::*;

    fn doc_one(id: &str) -> crate::PipelineDoc {
        serde_json::from_value(serde_json::json!({
            "nodes": [{
                "id": id,
                "position": { "x": 0, "y": 0 },
                "data": { "label": id, "componentId": "src.xml", "properties": {} }
            }],
            "edges": []
        }))
        .unwrap()
    }

    fn given(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    /// The failure this closes. A console run bound `jurisdiction=BE`; the
    /// retry would have run with whatever the pipeline defaults to while
    /// reusing a cached output computed for BE - an answer belonging to
    /// neither set.
    #[test]
    fn a_retry_with_different_parameters_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_one("extract");
        let h = pipeline_hash(&d);
        let mut r = receipt("error", &h, &[("extract", "ok", Some("K"), "source")]);
        r.parameters = given(&[("jurisdiction", "BE"), ("full_refresh", "false")]);
        write(tmp.path(), &r).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &given(&[("jurisdiction", "NL")]));
        let refusal = p.refusal.as_ref().expect("a different binding must be refused");
        assert_eq!(refusal.code, "retry:parameters-changed");
        assert!(refusal.message.contains("jurisdiction"), "it names what differs: {}", refusal.message);
        assert!(
            refusal.message.contains("full_refresh"),
            "and a parameter that was dropped entirely: {}",
            refusal.message
        );
        assert!(p.decisions.is_empty(), "a refusal plans nothing");
        assert!(p.bindings.is_empty());
    }

    /// Replaying the recorded set is what the retry command actually does, so
    /// the ordinary path must not be refused.
    #[test]
    fn replaying_the_recorded_parameters_is_allowed() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_one("extract");
        let h = pipeline_hash(&d);
        let mut r = receipt("error", &h, &[("extract", "ok", Some("K"), "source")]);
        r.parameters = given(&[("jurisdiction", "BE")]);
        write(tmp.path(), &r).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &given(&[("jurisdiction", "BE")]));
        assert!(p.refusal.is_none(), "the same values must plan: {:?}", p.refusal);
    }

    /// A run that was given nothing, retried with nothing, is the ordinary
    /// headless case and must stay untouched.
    #[test]
    fn a_run_with_no_parameters_is_unaffected() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_one("extract");
        let h = pipeline_hash(&d);
        write(tmp.path(), &receipt("error", &h, &[("extract", "ok", Some("K"), "source")])).unwrap();
        let p = plan(tmp.path(), "r1", &d, "r2", false, false, &Default::default());
        assert!(p.refusal.is_none(), "{:?}", p.refusal);
    }

    /// --allow-changed is the stated escape hatch, and it disables reuse the
    /// same way a changed pipeline does rather than permitting it.
    #[test]
    fn allow_changed_retries_without_reuse() {
        let tmp = tempfile::tempdir().unwrap();
        let d = doc_one("extract");
        let h = pipeline_hash(&d);
        let mut r = receipt("error", &h, &[("extract", "ok", Some("K"), "source")]);
        r.parameters = given(&[("jurisdiction", "BE")]);
        // A durable output that WOULD be reusable, so the test can tell
        // "refused" from "allowed but not reused".
        let file = tmp.path().join("extract.parquet");
        std::fs::write(&file, b"rows").unwrap();
        r.outputs.insert(
            "extract".to_string(),
            crate::nodeout::NodeOutput::of_file(
                "extract",
                Some("r1"),
                crate::nodeout::Kind::Relation,
                &file,
            )
            .unwrap(),
        );
        write(tmp.path(), &r).unwrap();

        let p = plan(tmp.path(), "r1", &d, "r2", true, false, &given(&[("jurisdiction", "NL")]));
        assert!(p.refusal.is_none(), "the escape hatch must let it through: {:?}", p.refusal);
        assert!(
            p.bindings.is_empty(),
            "but nothing computed under the old values may be bound: {:?}",
            p.bindings
        );
    }

    /// Retention spares a receipt that a retained publication or delivery names,
    /// "however old it is", because "which run produced this" has to stay
    /// answerable for a record deliberately still on the log.
    ///
    /// `prune` runs on EVERY receipt write and knew nothing about that, so the
    /// next run undid it. The protection lasted until the next pipeline ran.
    #[test]
    fn a_receipt_a_publication_still_names_outlives_the_count() {
        let ws = tempfile::tempdir().unwrap();
        let d = dir(ws.path());
        std::fs::create_dir_all(&d).unwrap();

        // One publication naming the run we must not lose.
        crate::materialize::keep_only(
            ws.path(),
            &[crate::materialize::Event {
                event_id: "mat-1".into(),
                pipeline_id: "producer".into(),
                run_id: Some("keep-me".into()),
                release_id: None,
                partition_key: None,
                trigger: "scheduled".into(),
                committed_at: "2026-01-01T00:00:00Z".into(),
                assets: vec!["/data/a.parquet".into()],
            }],
        )
        .unwrap();

        // The named receipt is the OLDEST, so a count-only prune takes it first.
        let finished = |id: &str| {
            let mut r = tests::receipt("ok", "h", &[]);
            r.run_id = id.into();
            r
        };
        write(ws.path(), &finished("keep-me")).unwrap();
        for i in 0..MAX_RECEIPTS + 5 {
            write(ws.path(), &finished(&format!("filler-{i:04}"))).unwrap();
        }

        assert!(
            path_for(ws.path(), "keep-me").is_file(),
            "the publication still names this run, so the receipt that says what produced it \
             must outlive the count"
        );
    }
}

#[cfg(test)]
mod replay {
    use super::tests::receipt;
    use super::*;

    /// `src -> parse -> normalize -> out`, with `audit` written from `src` beside
    /// it: a sink that is not after `normalize`.
    fn pipe_json(parse: &str, normalize: &str) -> serde_json::Value {
        let n = |id: &str, label: &str, comp: &str, props: serde_json::Value| {
            serde_json::json!({ "id": id, "position": { "x": 0, "y": 0 },
                                "data": { "label": label, "componentId": comp, "properties": props } })
        };
        serde_json::json!({
            "nodes": [
                n("src", "Download", "src.rest", serde_json::json!({ "url": "https://example.org" })),
                n("parse", "Parse", "xf.sql", serde_json::json!({ "sql": parse })),
                n("normalize", "Normalize", "xf.sql", serde_json::json!({ "sql": normalize })),
                n("out", "Publish", "snk.parquet", serde_json::json!({})),
                n("audit", "Audit copy", "snk.csv", serde_json::json!({})),
            ],
            "edges": [
                { "id": "e1", "source": "src", "target": "parse" },
                { "id": "e2", "source": "parse", "target": "normalize" },
                { "id": "e3", "source": "normalize", "target": "out" },
                { "id": "e4", "source": "src", "target": "audit" },
            ]
        })
    }

    fn pipe(parse: &str, normalize: &str) -> crate::PipelineDoc {
        serde_json::from_value(pipe_json(parse, normalize)).unwrap()
    }

    /// A run of `d` that finished `status` with every node ok, and each step
    /// that is not a sink kept as a real file stamped with what the step was.
    fn kept(tmp: &Path, d: &crate::PipelineDoc, status: &str) {
        let is_sink = |n: &duckle_metadata::PipelineNode| n.data.component_id.as_deref().is_some_and(|c| c.starts_with("snk."));
        let nodes: Vec<(&str, &str, Option<&str>, &str)> = d
            .nodes
            .iter()
            .map(|n| (n.id.as_str(), "ok", None, if is_sink(n) { "sink" } else { "transform" }))
            .collect();
        let mut r = receipt(status, &pipeline_hash(d), &nodes);
        let ids = step_identities(d);
        for n in d.nodes.iter().filter(|n| !is_sink(n)) {
            let p = tmp.join(format!("{}.parquet", n.id));
            std::fs::write(&p, format!("rows of {}", n.id)).unwrap();
            let mut out =
                crate::nodeout::NodeOutput::of_file(&n.id, Some("r1"), crate::nodeout::Kind::Relation, &p).unwrap();
            out.step = ids.get(&n.id).cloned();
            r.outputs.insert(n.id.clone(), out);
        }
        write(tmp, &r).unwrap();
    }

    fn action<'a>(p: &'a Plan, id: &str) -> &'a Action {
        &p.decisions.iter().find(|d| d.node_id == id).unwrap_or_else(|| panic!("no decision for {id}")).action
    }

    fn replay(tmp: &Path, d: &crate::PipelineDoc, from: &str, rerun_sinks: bool) -> Plan {
        plan_from(tmp, "r1", d, "r2", false, rerun_sinks, &Default::default(), Some(from))
    }

    /// The step and everything after it run; what feeds it is read from what the
    /// run kept, and only as far back as something has to be read.
    #[test]
    fn a_replay_runs_its_step_and_what_follows_and_reads_what_came_before() {
        let tmp = tempfile::tempdir().unwrap();
        let d = pipe("SELECT 1", "SELECT 1");
        kept(tmp.path(), &d, "ok");

        let p = replay(tmp.path(), &d, "normalize", true);
        assert!(p.refusal.is_none(), "a run that worked can be replayed: {:?}", p.refusal);
        assert!(matches!(action(&p, "normalize"), Action::ReExecute { .. }), "{:?}", action(&p, "normalize"));
        assert!(matches!(action(&p, "out"), Action::RewriteSink { .. }), "{:?}", action(&p, "out"));
        assert!(matches!(action(&p, "parse"), Action::Reuse { .. }), "{:?}", action(&p, "parse"));
        assert!(matches!(action(&p, "src"), Action::Skip { .. }), "only parse is read: {:?}", action(&p, "src"));
        assert_eq!(p.bindings.keys().collect::<Vec<_>>(), vec!["parse"]);
    }

    /// A sink that is not after the step keeps what the run wrote: it is not
    /// written again, and not asked about.
    #[test]
    fn a_replay_leaves_a_sink_that_is_not_after_its_step() {
        let tmp = tempfile::tempdir().unwrap();
        let d = pipe("SELECT 1", "SELECT 1");
        kept(tmp.path(), &d, "ok");

        let p = replay(tmp.path(), &d, "normalize", true);
        match action(&p, "audit") {
            Action::Skip { reason } => assert!(reason.contains("stands"), "{reason}"),
            other => panic!("audit is not after normalize, so it is not written again: {other:?}"),
        }
        assert_eq!(p.sinks_left, vec!["audit".to_string()]);
        assert_eq!(p.sinks_to_rewrite, vec!["out".to_string()]);

        let asked = replay(tmp.path(), &d, "normalize", false);
        let r = asked.refusal.expect("out is written again, so it is asked about");
        assert_eq!(r.code, "retry:would-rewrite-sinks");
        assert!(r.message.contains("out") && !r.message.contains("audit"), "{}", r.message);
    }

    /// The point of a replay: fix a step, then run from it without re-running
    /// what feeds it. A plain retry of the same edit still refuses, because a
    /// retry means the same work again.
    #[test]
    fn a_step_fixed_since_the_run_is_replayed_without_rerunning_what_feeds_it() {
        let tmp = tempfile::tempdir().unwrap();
        kept(tmp.path(), &pipe("SELECT 1", "SELECT 1"), "error");
        let fixed = pipe("SELECT 1", "SELECT 2");

        let p = replay(tmp.path(), &fixed, "normalize", true);
        assert!(p.refusal.is_none(), "{:?}", p.refusal);
        assert!(matches!(action(&p, "parse"), Action::Reuse { .. }), "parse did not change: {:?}", action(&p, "parse"));

        let retry = plan(tmp.path(), "r1", &fixed, "r2", false, true, &Default::default());
        assert_eq!(retry.refusal.map(|r| r.code), Some("retry:pipeline-changed".to_string()));
    }

    /// A kept output describes the step as it was. Once that step, or one
    /// feeding it, changes, the output is not read; an unchanged step before it is.
    #[test]
    fn a_changed_step_before_the_replay_runs_again() {
        let tmp = tempfile::tempdir().unwrap();
        kept(tmp.path(), &pipe("SELECT 1", "SELECT 1"), "ok");

        let p = replay(tmp.path(), &pipe("SELECT 9", "SELECT 1"), "normalize", true);
        match action(&p, "parse") {
            Action::ReExecute { reason } => assert!(reason.contains("changed since run r1"), "{reason}"),
            other => panic!("parse changed, so what it kept does not describe it: {other:?}"),
        }
        assert!(matches!(action(&p, "src"), Action::Reuse { .. }), "src did not change: {:?}", action(&p, "src"));
    }

    /// An output recorded without its step - by a build before this - is read
    /// only while the whole pipeline is unchanged, which still vouches for it.
    #[test]
    fn an_output_kept_without_its_step_is_read_only_while_the_pipeline_is_unchanged() {
        let tmp = tempfile::tempdir().unwrap();
        let d = pipe("SELECT 1", "SELECT 1");
        kept(tmp.path(), &d, "ok");
        let mut r = load(tmp.path(), "r1").unwrap();
        for o in r.outputs.values_mut() {
            o.step = None;
        }
        write(tmp.path(), &r).unwrap();

        let changed = replay(tmp.path(), &pipe("SELECT 1", "SELECT 2"), "normalize", true);
        assert!(matches!(action(&changed, "parse"), Action::ReExecute { .. }), "{:?}", action(&changed, "parse"));
        let same = replay(tmp.path(), &d, "normalize", true);
        assert!(matches!(action(&same, "parse"), Action::Reuse { .. }), "{:?}", action(&same, "parse"));
    }

    /// A step that is not there is refused, naming the steps that are, rather
    /// than planned as a replay of nothing. A step is also found by its name.
    #[test]
    fn a_replay_from_a_step_the_pipeline_does_not_have_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let d = pipe("SELECT 1", "SELECT 1");
        kept(tmp.path(), &d, "ok");

        let p = replay(tmp.path(), &d, "nope", true);
        let r = p.refusal.expect("refused");
        assert_eq!(r.code, "retry:no-such-step");
        assert!(r.message.contains("src, parse, normalize, out, audit"), "{}", r.message);
        assert!(p.decisions.is_empty(), "a refusal plans nothing");
        assert!(replay(tmp.path(), &d, "Normalize", true).refusal.is_none(), "found by its name");
    }

    /// What a step is: its settings and what feeds it, not its name or place.
    #[test]
    fn a_steps_identity_is_what_it_does_and_what_feeds_it() {
        let ids = step_identities(&pipe("SELECT 1", "SELECT 1"));
        let mut moved = pipe_json("SELECT 1", "SELECT 1");
        moved["nodes"][1]["data"]["label"] = "Parse it".into();
        moved["nodes"][1]["position"]["x"] = 500.into();
        assert_eq!(step_identities(&serde_json::from_value(moved).unwrap()), ids, "renamed and moved");

        let edited = step_identities(&pipe("SELECT 9", "SELECT 1"));
        assert_eq!(edited["src"], ids["src"], "a step before the edit");
        assert_ne!(edited["parse"], ids["parse"], "the edited step");
        assert_ne!(edited["normalize"], ids["normalize"], "a step after it");
        assert_eq!(edited["audit"], ids["audit"], "a step beside it");
    }

    /// What a run kept goes with its receipt.
    #[test]
    fn kept_outputs_are_deleted_once_their_receipt_is_gone() {
        let tmp = tempfile::tempdir().unwrap();
        let ws = tmp.path();
        let d = pipe("SELECT 1", "SELECT 1");
        kept(ws, &d, "ok");
        for run in ["r1", "gone"] {
            std::fs::create_dir_all(outputs_dir(ws, run)).unwrap();
            std::fs::write(outputs_dir(ws, run).join("s.parquet"), b"rows").unwrap();
        }
        // Any receipt write sweeps.
        write(ws, &load(ws, "r1").unwrap()).unwrap();
        assert!(outputs_dir(ws, "r1").exists(), "r1 still has its receipt");
        assert!(!outputs_dir(ws, "gone").exists(), "no receipt, so no replay, so only disk");
    }
}
