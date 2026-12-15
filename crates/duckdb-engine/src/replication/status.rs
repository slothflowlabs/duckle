//! Where a task stands, read from its files alone: no database is touched,
//! so the web console, an agent or the desktop can ask as often as they like,
//! whether or not the task is running.

use super::state::{self, Desired, TablePhase};
use super::store;
use super::task::{self, Mode};
use serde::Serialize;
use std::path::Path;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskStatus {
    pub name: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub source: String,
    pub tables: Vec<String>,
    /// A process holds the task now.
    pub running: bool,
    pub desired: Desired,
    /// What the process last said it was doing, or `stopped`.
    pub phase: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// The last pass's failure, while it lasts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub beat_at: Option<String>,
    pub slot: String,
    pub captured_seq: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub captured_lsn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_commit_ts: Option<String>,
    /// Log the source keeps for this task, last measured.
    pub lag_bytes: u64,
    /// Over the task's maxLagMb.
    pub lagging: bool,
    pub stored_batches: usize,
    pub targets: Vec<TargetStatus>,
    /// The definition could not be read; nothing else here is reliable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub definition_error: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TargetStatus {
    pub name: String,
    pub component: String,
    pub mode: Mode,
    pub applied_seq: u64,
    /// Batches captured but not yet applied here.
    pub backlog: u64,
    /// How far behind the source this target is, in seconds: for a backlog,
    /// since the oldest change waiting was committed; otherwise how long the
    /// last change took to arrive.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub latency_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_commit_ts: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub applied_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub failures: u32,
    pub tables: Vec<TableStatus>,
    /// The site it is applied at, when that is not where the source is read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub site: Option<String>,
    /// It keeps a row the source deletes, marked deleted.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub soft_delete: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TableStatus {
    pub table: String,
    pub phase: TablePhase,
    pub loaded_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub loaded_at: Option<String>,
    pub inserts: u64,
    pub updates: u64,
    pub deletes: u64,
    pub truncates: u64,
}

fn seconds_since(ts: &str) -> Option<f64> {
    // Commit times are stored the way PostgreSQL prints them, `+00` offset.
    let parsed = chrono::DateTime::parse_from_rfc3339(ts)
        .or_else(|_| chrono::DateTime::parse_from_str(&format!("{ts}00"), "%Y-%m-%d %H:%M:%S%.f%z"))
        .ok()?;
    Some(((chrono::Utc::now() - parsed.with_timezone(&chrono::Utc)).num_milliseconds() as f64 / 1000.0).max(0.0))
}

/// One task's status.
pub fn status(workspace: &Path, name: &str) -> Result<TaskStatus, String> {
    if !task::valid_name(name, 48) {
        return Err(format!("'{name}' is not a replication task name"));
    }
    let def = task::load(workspace, name);
    let running = state::is_running(workspace, name);
    let control = state::read_control(workspace, name);
    let beat = state::read_heartbeat(workspace, name);
    let cap = state::read_capture(workspace, name);
    let stored = store::list(workspace, name);
    let captured_seq = cap.last_seq.max(stored.last().copied().unwrap_or(0));
    let (task, definition_error) = match def {
        Ok(t) => (Some(t), None),
        Err(e) => (None, Some(e)),
    };
    let max_lag = task.as_ref().map(|t| t.options.max_lag_mb).unwrap_or(u64::MAX);
    let mut targets = Vec::new();
    // At another site, the targets applied there; where the source is read,
    // every one, those elsewhere as they last said they stood.
    let here = state::read_site(workspace, name).and_then(|s| s.site);
    if let Some(t) = &task {
        for target in t.targets.iter().filter(|t| here.is_none() || t.site == here) {
            let st = state::read_target(workspace, name, &target.name);
            let backlog = captured_seq.saturating_sub(st.applied_seq);
            let latency_seconds = if backlog > 0 {
                store::read_manifest(workspace, name, st.applied_seq + 1)
                    .ok()
                    .and_then(|m| m.first_commit_ts)
                    .and_then(|ts| seconds_since(&ts))
            } else {
                st.last_latency_seconds
            };
            let mut tables: Vec<TableStatus> = st
                .tables
                .iter()
                .map(|(table, p)| TableStatus {
                    table: table.clone(),
                    phase: p.phase,
                    loaded_rows: p.loaded_rows,
                    loaded_at: p.loaded_at.clone(),
                    inserts: p.inserts,
                    updates: p.updates,
                    deletes: p.deletes,
                    truncates: p.truncates,
                })
                .collect();
            for table in t.tables() {
                let name = table.to_string();
                if !tables.iter().any(|s| s.table == name) {
                    tables.push(TableStatus {
                        table: name,
                        phase: TablePhase::Pending,
                        loaded_rows: None,
                        loaded_at: None,
                        inserts: 0,
                        updates: 0,
                        deletes: 0,
                        truncates: 0,
                    });
                }
            }
            targets.push(TargetStatus {
                name: target.name.clone(),
                component: target.component_id.clone(),
                mode: target.mode,
                applied_seq: st.applied_seq,
                backlog,
                latency_seconds,
                last_commit_ts: st.last_commit_ts.clone(),
                applied_at: st.applied_at.clone(),
                error: st.error.clone(),
                failures: st.failures,
                tables,
                site: target.site.clone(),
                soft_delete: target.soft_delete,
            });
        }
    }
    let phase = if running {
        beat.as_ref().map(|b| b.phase.clone()).unwrap_or_else(|| "starting".into())
    } else {
        "stopped".into()
    };
    Ok(TaskStatus {
        name: name.to_string(),
        description: task.as_ref().map(|t| t.description.clone()).unwrap_or_default(),
        source: task.as_ref().map(|t| t.source.component_id.clone()).unwrap_or_default(),
        tables: task.as_ref().map(|t| t.tables().iter().map(|n| n.to_string()).collect()).unwrap_or_default(),
        running,
        desired: control.desired,
        phase,
        message: if running { beat.as_ref().and_then(|b| b.message.clone()) } else { None },
        error: beat.as_ref().and_then(|b| b.error.clone()),
        started_at: if running { beat.as_ref().map(|b| b.started_at.clone()) } else { None },
        beat_at: beat.as_ref().map(|b| b.beat_at.clone()),
        // A MySQL source is read from its binary log: there is no slot.
        slot: task.as_ref().filter(|t| t.postgres_source()).map(|t| t.slot()).unwrap_or_default(),
        captured_seq,
        captured_lsn: cap.end_lsn.clone(),
        last_commit_ts: cap.last_commit_ts.clone(),
        lag_bytes: cap.lag_bytes,
        lagging: cap.lag_bytes > max_lag.saturating_mul(1024 * 1024),
        stored_batches: stored.len(),
        targets,
        definition_error,
    })
}

/// Every task in the workspace.
pub fn list(workspace: &Path) -> Vec<TaskStatus> {
    task::list(workspace).iter().filter_map(|n| status(workspace, n).ok()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_task_that_never_ran_is_stopped_with_every_table_pending() {
        let ws = tempfile::tempdir().unwrap();
        let t: task::Task = serde_json::from_value(json!({
            "name": "orders",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.orders"]},
            "targets": [{"name": "eu", "componentId": "snk.duckdb", "properties": {"database": "x.duckdb"}}]
        }))
        .unwrap();
        task::save(ws.path(), &t).unwrap();
        let s = status(ws.path(), "orders").unwrap();
        assert!(!s.running);
        assert_eq!(s.phase, "stopped");
        assert_eq!(s.slot, "duckle_orders");
        assert_eq!(s.targets.len(), 1);
        assert_eq!(s.targets[0].tables[0].phase, TablePhase::Pending);
        assert_eq!(s.targets[0].backlog, 0);
        assert_eq!(list(ws.path()).len(), 1);
    }

    /// Nobody asked a saved task to run, and a reload asked of it does not
    /// change that: a console shows it stopped, not stopped unexpectedly.
    #[test]
    fn a_task_never_started_is_not_wanted_running_even_after_a_reload_request() {
        let ws = tempfile::tempdir().unwrap();
        let t: task::Task = serde_json::from_value(json!({
            "name": "orders",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.orders"]},
            "targets": [{"name": "eu", "componentId": "snk.duckdb", "properties": {"database": "x.duckdb"}}]
        }))
        .unwrap();
        task::save(ws.path(), &t).unwrap();
        assert_eq!(status(ws.path(), "orders").unwrap().desired, Desired::Stopped, "saved only");
        crate::replication::request_reload(ws.path(), "orders", "public.orders", None, "test").unwrap();
        assert_eq!(status(ws.path(), "orders").unwrap().desired, Desired::Stopped, "a reload is not a start");
    }

    #[test]
    fn a_broken_definition_is_reported_not_hidden() {
        let ws = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(ws.path().join("replications")).unwrap();
        std::fs::write(ws.path().join("replications/broken.json"), "{ not json").unwrap();
        let s = status(ws.path(), "broken").unwrap();
        assert!(s.definition_error.is_some());
        assert_eq!(list(ws.path()).len(), 1, "listed, with its error");
    }

    #[test]
    fn commit_times_in_both_stored_forms_are_read() {
        assert!(seconds_since("2026-01-01 00:00:00.000000+00").is_some());
        assert!(seconds_since("2026-01-01T00:00:00.000Z").is_some());
        assert!(seconds_since("not a time").is_none());
    }
}
