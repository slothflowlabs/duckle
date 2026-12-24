//! What a running task remembers, as small JSON files under
//! `.duckle/replication/<task>/`. Every file is replaced atomically, so a
//! reader - the web console, an agent, a second process - never sees half of
//! one, and a crash leaves the previous version in place.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The folder everything a task keeps at run time lives in.
pub fn runtime_dir(workspace: &Path, task: &str) -> PathBuf {
    workspace.join(".duckle").join("replication").join(task)
}

/// Make the runtime folder, and keep it out of version control: it holds
/// copies of source rows, which do not belong in a repository. The ignore
/// file ignores itself too, so nothing here ever shows as untracked.
pub fn ensure_runtime_dir(workspace: &Path, task: &str) -> Result<PathBuf, String> {
    let dir = runtime_dir(workspace, task);
    std::fs::create_dir_all(&dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    let ignore = workspace.join(".duckle").join("replication").join(".gitignore");
    if !ignore.exists() {
        std::fs::write(&ignore, "*\n").map_err(|e| format!("write {}: {e}", ignore.display()))?;
    }
    Ok(dir)
}

/// Replace `path` with `text` in one step: write beside it, then rename over
/// it. A rename within one folder replaces the old file on every platform
/// Duckle runs on.
pub fn write_atomic(path: &Path, text: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    }
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    std::fs::write(&tmp, text).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("replace {}: {e}", path.display())
    })
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Option<T> {
    let text = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let text = serde_json::to_string_pretty(value).map_err(|e| e.to_string())?;
    write_atomic(path, &format!("{text}\n"))
}

pub fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// A source table as capture last found it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TableShape {
    /// Column name and the type the source declares, in table order.
    pub columns: Vec<(String, String)>,
    /// The columns a row is matched on.
    pub key: Vec<String>,
}

/// How far capture has read, and what it found. The batch store is the truth
/// about what was stored; this is the summary every reader can afford.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct CaptureState {
    /// The last batch stored.
    pub last_seq: u64,
    /// Where the source's log was read to: the commit that ended the last batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_lsn: Option<String>,
    /// When the newest change captured was committed at the source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit_ts: Option<String>,
    /// Where the slot stood when this task made it: nothing before it is
    /// captured, which is why every table is copied once first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_created_lsn: Option<String>,
    /// How much of its log the source is keeping for this task, last measured.
    #[serde(default)]
    pub lag_bytes: u64,
    #[serde(default)]
    pub tables: BTreeMap<String, TableShape>,
    /// The capture instance each SQL Server table is read from.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub instances: BTreeMap<String, String>,
    /// Where the task stands in the store it shares with other sites.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shared: Option<Shared>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

pub fn capture_path(workspace: &Path, task: &str) -> PathBuf {
    runtime_dir(workspace, task).join("capture.json")
}

pub fn read_capture(workspace: &Path, task: &str) -> CaptureState {
    read_json(&capture_path(workspace, task)).unwrap_or_default()
}

pub fn write_capture(workspace: &Path, task: &str, state: &CaptureState) -> Result<(), String> {
    write_json(&capture_path(workspace, task), state)
}

/// Where a task stands in the store it shares with other sites.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Shared {
    /// Begun when the task first puts its batches in the store, and again
    /// after a reset.
    pub generation: String,
    /// The oldest batch still in the store.
    pub first_seq: u64,
    /// Every batch up to this one is in the store.
    pub put_seq: u64,
}

/// The site a workspace runs a task at, kept from the first time it runs one
/// with a store: none where the source is read.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Site {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site: Option<String>,
}

pub fn read_site(workspace: &Path, task: &str) -> Option<Site> {
    read_json(&runtime_dir(workspace, task).join("site.json"))
}

pub fn write_site(workspace: &Path, task: &str, site: &Site) -> Result<(), String> {
    write_json(&runtime_dir(workspace, task).join("site.json"), site)
}

/// Where one table stands on one target.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub enum TablePhase {
    /// Waiting for its first copy, or for a requested reload.
    #[default]
    Pending,
    /// Copied; changes apply to it.
    Ready,
    /// No longer in the task. Its table on the target is left as it is.
    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TableProgress {
    pub phase: TablePhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loaded_at: Option<String>,
    /// None until copied, and after a copy the target could not count.
    #[serde(default)]
    pub loaded_rows: Option<u64>,
    #[serde(default)]
    pub inserts: u64,
    #[serde(default)]
    pub updates: u64,
    #[serde(default)]
    pub deletes: u64,
    #[serde(default)]
    pub truncates: u64,
    /// The columns the target table is known to have, so a column added at the
    /// source is noticed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    /// When a reload asked for this copy, which a target that held the rows
    /// when it started (`initialLoad` `none`) is given too. A history target
    /// names the copy it adds by it, so a copy tried again writes the same rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reload_at: Option<String>,
}

/// What one target has applied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TargetState {
    /// Every batch up to and including this one has landed.
    pub applied_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_at: Option<String>,
    /// The commit time of the newest change applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit_ts: Option<String>,
    /// Seconds from the source committing the newest change to it landing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_latency_seconds: Option<f64>,
    #[serde(default)]
    pub tables: BTreeMap<String, TableProgress>,
    /// The last failure, kept until the next success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_at: Option<String>,
    /// Failures in a row, for backing off.
    #[serde(default)]
    pub failures: u32,
}

pub fn target_path(workspace: &Path, task: &str, target: &str) -> PathBuf {
    runtime_dir(workspace, task).join(format!("target-{target}.json"))
}

pub fn read_target(workspace: &Path, task: &str, target: &str) -> TargetState {
    read_json(&target_path(workspace, task, target)).unwrap_or_default()
}

pub fn write_target(workspace: &Path, task: &str, target: &str, state: &TargetState) -> Result<(), String> {
    write_json(&target_path(workspace, task, target), state)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub enum Desired {
    Running,
    /// Until someone starts it: a task only saved, or only asked to copy a
    /// table again, is not one anybody asked to run.
    #[default]
    Stopped,
}

/// A table someone asked to copy again.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ReloadRequest {
    /// `schema.table`.
    pub table: String,
    /// One target, or every target when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    pub requested_at: String,
    pub requested_by: String,
}

/// A request to put right, on one target, the rows of a table that the last
/// verify there found different.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RepairRequest {
    /// `schema.table`.
    pub table: String,
    pub target: String,
    pub requested_at: String,
    pub requested_by: String,
}

/// What surfaces ask a running task to do. The task reads it between batches.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Control {
    pub desired: Desired,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reload: Vec<ReloadRequest>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repair: Vec<RepairRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changed_at: Option<String>,
}

pub fn control_path(workspace: &Path, task: &str) -> PathBuf {
    runtime_dir(workspace, task).join("control.json")
}

pub fn read_control(workspace: &Path, task: &str) -> Control {
    read_json(&control_path(workspace, task)).unwrap_or_default()
}

/// Change the control file under a lock, so a stop asked for by one surface
/// is not lost to a reload asked for by another at the same moment.
pub fn update_control(
    workspace: &Path,
    task: &str,
    by: &str,
    change: impl FnOnce(&mut Control),
) -> Result<Control, String> {
    ensure_runtime_dir(workspace, task)?;
    let _guard = crate::runlock::lock_store(workspace, &format!("replication-control-{task}"))?;
    let mut control = read_control(workspace, task);
    change(&mut control);
    control.changed_by = Some(by.to_string());
    control.changed_at = Some(now_rfc3339());
    write_json(&control_path(workspace, task), &control)?;
    Ok(control)
}

/// The last thing the running process said about itself.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Heartbeat {
    pub pid: u32,
    #[serde(default)]
    pub host: String,
    pub started_at: String,
    pub beat_at: String,
    /// What it is doing: capturing, loading, applying, idle, waiting, stopped.
    pub phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// When the last pass that found nothing left to do began: every change
    /// made before then had reached each target here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caught_up_since: Option<String>,
}

pub fn heartbeat_path(workspace: &Path, task: &str) -> PathBuf {
    runtime_dir(workspace, task).join("status.json")
}

pub fn read_heartbeat(workspace: &Path, task: &str) -> Option<Heartbeat> {
    read_json(&heartbeat_path(workspace, task))
}

pub fn write_heartbeat(workspace: &Path, task: &str, beat: &Heartbeat) -> Result<(), String> {
    write_json(&heartbeat_path(workspace, task), beat)
}

/// One line of the task's history: who started or stopped it, what was
/// reloaded, what failed and when it recovered.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Event {
    pub at: String,
    pub kind: String,
    pub by: String,
    pub message: String,
}

pub fn events_path(workspace: &Path, task: &str) -> PathBuf {
    runtime_dir(workspace, task).join("events.jsonl")
}

/// The most the event log is allowed to grow to before its older half goes.
const EVENTS_MAX_BYTES: u64 = 1024 * 1024;

pub fn record_event(workspace: &Path, task: &str, kind: &str, by: &str, message: &str) {
    use std::io::Write;
    if ensure_runtime_dir(workspace, task).is_err() {
        return;
    }
    let path = events_path(workspace, task);
    let line = serde_json::to_string(&Event {
        at: now_rfc3339(),
        kind: kind.to_string(),
        by: by.to_string(),
        message: message.to_string(),
    })
    .unwrap_or_default();
    if std::fs::metadata(&path).map(|m| m.len() > EVENTS_MAX_BYTES).unwrap_or(false) {
        if let Ok(text) = std::fs::read_to_string(&path) {
            let lines: Vec<&str> = text.lines().collect();
            let keep = lines[lines.len() / 2..].join("\n");
            let _ = write_atomic(&path, &format!("{keep}\n"));
        }
    }
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&path) {
        let _ = writeln!(f, "{line}");
    }
}

/// The newest `limit` events, oldest first.
pub fn read_events(workspace: &Path, task: &str, limit: usize) -> Vec<Event> {
    let text = std::fs::read_to_string(events_path(workspace, task)).unwrap_or_default();
    let all: Vec<Event> = text.lines().filter_map(|l| serde_json::from_str(l).ok()).collect();
    let skip = all.len().saturating_sub(limit);
    all.into_iter().skip(skip).collect()
}

/// Whether a process is running this task now. Answered by the operating
/// system's lock, not by a file that a crash could leave saying "running".
pub fn is_running(workspace: &Path, task: &str) -> bool {
    crate::runlock::try_acquire_nested(workspace, "replication", task).is_none()
}

/// Take the task for this process, or say who has it.
pub fn claim(workspace: &Path, task: &str) -> Result<crate::runlock::RunLock, String> {
    ensure_runtime_dir(workspace, task)?;
    crate::runlock::try_acquire_nested(workspace, "replication", task).ok_or_else(|| {
        let who = read_heartbeat(workspace, task)
            .map(|b| format!(" (process {} on {}, since {})", b.pid, b.host, b.started_at))
            .unwrap_or_default();
        format!("replication task {task} is already running{who}; one task runs in one place at a time")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_runtime_folder_keeps_itself_out_of_version_control() {
        let ws = tempfile::tempdir().unwrap();
        let dir = ensure_runtime_dir(ws.path(), "t").unwrap();
        assert!(dir.ends_with("t"));
        let ignore = std::fs::read_to_string(ws.path().join(".duckle/replication/.gitignore")).unwrap();
        assert_eq!(ignore.trim(), "*");
    }

    #[test]
    fn a_missing_or_unreadable_state_file_reads_as_a_fresh_start() {
        let ws = tempfile::tempdir().unwrap();
        assert_eq!(read_capture(ws.path(), "t"), CaptureState::default());
        ensure_runtime_dir(ws.path(), "t").unwrap();
        std::fs::write(capture_path(ws.path(), "t"), "{ half a fi").unwrap();
        assert_eq!(read_capture(ws.path(), "t").last_seq, 0);
    }

    #[test]
    fn control_changes_are_kept_and_say_who_made_them() {
        let ws = tempfile::tempdir().unwrap();
        update_control(ws.path(), "t", "cli", |c| c.desired = Desired::Stopped).unwrap();
        update_control(ws.path(), "t", "mcp", |c| {
            c.reload.push(ReloadRequest {
                table: "public.orders".into(),
                target: None,
                requested_at: now_rfc3339(),
                requested_by: "mcp".into(),
            })
        })
        .unwrap();
        let c = read_control(ws.path(), "t");
        assert_eq!(c.desired, Desired::Stopped, "the reload did not undo the stop");
        assert_eq!(c.reload.len(), 1);
        assert_eq!(c.changed_by.as_deref(), Some("mcp"));
    }

    #[test]
    fn one_process_holds_a_task_and_the_lock_says_so() {
        let ws = tempfile::tempdir().unwrap();
        assert!(!is_running(ws.path(), "t"));
        let held = claim(ws.path(), "t").unwrap();
        assert!(is_running(ws.path(), "t"));
        let err = claim(ws.path(), "t").expect_err("taken");
        assert!(err.contains("already running"), "{err}");
        drop(held);
        assert!(!is_running(ws.path(), "t"));
    }

    #[test]
    fn the_event_log_is_read_newest_last_and_bounded() {
        let ws = tempfile::tempdir().unwrap();
        for i in 0..5 {
            record_event(ws.path(), "t", "note", "test", &format!("event {i}"));
        }
        let last = read_events(ws.path(), "t", 2);
        assert_eq!(last.iter().map(|e| e.message.as_str()).collect::<Vec<_>>(), vec!["event 3", "event 4"]);
    }
}
