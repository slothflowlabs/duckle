//! The replication loop: read what changed at the source, store it, apply it
//! to every target, and go round again.
//!
//! Each step is made durable before the next relies on it, which is what lets
//! the loop be stopped, killed or crash anywhere:
//!
//! 1. a batch is stored (whole, or not at all) before the source is told it
//!    may let go of those changes;
//! 2. a target records a batch as applied only after every table in it has
//!    landed, and applying a batch twice lands the same rows;
//! 3. a table's first copy is taken while the slot already holds every change
//!    made since, and those changes are applied after it.

use super::apply;
use super::bucket::{self, Applied, Bucket, Pointer, Published};
use super::mysql;
use super::oracle;
use super::pg::{self, Source};
use super::sqlserver;
use super::state::{self, now_rfc3339, Desired, TablePhase, TableProgress, TableShape};
use super::store::{self, Manifest};
use super::task::{self, InitialLoad, Mode, TableName, Task, TargetSpec};
use super::verify;
use crate::DuckdbEngine;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

/// Fills in what a definition refers to - saved connections, `${ENV:...}`,
/// the workspace - so the task can connect. Supplied by the caller, because
/// the resolvers live in crates that depend on this one.
pub type Resolver = Box<dyn Fn(&mut Task) -> Result<(), String> + Send + Sync>;

/// How many stored batches one apply may take together. Applying several at
/// once lands the same rows as applying them one by one, in far fewer writes.
const MAX_BATCHES_PER_APPLY: usize = 50;

/// How often the site that reads the source reads the other sites' progress
/// and prunes the store.
const TEND_EVERY: Duration = Duration::from_secs(60);

/// What one pass did.
#[derive(Debug, Default, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CycleReport {
    /// The batch stored this pass, and the changes in it.
    pub stored: Option<(u64, u64)>,
    /// Per target: batches applied and the last one.
    pub applied: Vec<(String, usize, u64)>,
    /// Tables copied: target, table, rows.
    /// Target, table, rows copied (None when the target could not be counted).
    pub loaded: Vec<(String, String, Option<u64>)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capture_error: Option<String>,
    /// Per target: what stopped it this pass.
    pub target_errors: Vec<(String, String)>,
    /// What kept the store from the other sites this pass. It holds up only
    /// them, so this site goes on at its own pace.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub store_error: Option<String>,
    /// Target, table, rows put right after a verify.
    pub repaired: Vec<(String, String, u64)>,
}

impl CycleReport {
    pub fn did_work(&self) -> bool {
        self.stored.is_some() || self.applied.iter().any(|a| a.1 > 0) || !self.loaded.is_empty() || !self.repaired.is_empty()
    }

    pub fn errors(&self) -> Vec<String> {
        let mut out: Vec<String> = self.capture_error.iter().map(|e| format!("capture: {e}")).collect();
        out.extend(self.target_errors.iter().map(|(t, e)| format!("{t}: {e}")));
        out.extend(self.store_error.iter().map(|e| format!("store: {e}")));
        out
    }
}

pub struct Replicator {
    engine: DuckdbEngine,
    workspace: PathBuf,
    name: String,
    actor: String,
    resolve: Resolver,
    task: Task,
    definition_mtime: Option<SystemTime>,
    /// The source has been checked and its publication and slot made, for the
    /// definition as it now is.
    prepared: bool,
    shapes: BTreeMap<TableName, TableShape>,
    /// The zone a MySQL source's TIMESTAMP values are read in.
    zone: String,
    started_at: String,
    /// The site this runner applies targets for (DUCKLE_REPLICATION_SITE):
    /// none where the source is read.
    site: Option<String>,
    /// The store shared with the other sites, opened when first needed.
    bucket: Option<Bucket>,
    /// At another site: what the site that reads the source last published,
    /// and the tag it was read with.
    upstream: Option<(Published, Option<String>)>,
    /// What this runner last put in the store, so it is not put there again
    /// unchanged: the publication, and each target's progress by name.
    sent: BTreeMap<String, Vec<u8>>,
    /// When the store was last tended.
    tended: Option<Instant>,
    /// When the last pass that found nothing left to do began.
    caught_up_since: Option<String>,
}

fn mtime(p: &Path) -> Option<SystemTime> {
    std::fs::metadata(p).and_then(|m| m.modified()).ok()
}

fn host() -> String {
    std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_default()
}

impl Replicator {
    /// Load, check and resolve a task. Refuses a definition with errors.
    pub fn new(engine: DuckdbEngine, workspace: &Path, name: &str, actor: &str, resolve: Resolver) -> Result<Self, String> {
        let path = task::definition_path(workspace, name);
        let mut task = task::load(workspace, name)?;
        let issues = task::validate(&task);
        let errs = task::errors(&issues);
        if !errs.is_empty() {
            return Err(errs.iter().map(|i| format!("{}: {}", i.field, i.message)).collect::<Vec<_>>().join("; "));
        }
        resolve(&mut task)?;
        Ok(Replicator {
            engine: engine.without_previews(),
            workspace: workspace.to_path_buf(),
            name: name.to_string(),
            actor: actor.to_string(),
            resolve,
            task,
            definition_mtime: mtime(&path),
            prepared: false,
            shapes: BTreeMap::new(),
            zone: String::new(),
            started_at: now_rfc3339(),
            site: None,
            bucket: None,
            upstream: None,
            sent: BTreeMap::new(),
            tended: None,
            caught_up_since: None,
        })
    }

    /// Run at another site: apply the targets named for `site`, from the
    /// batches in the store, rather than read the source.
    pub fn at_site(mut self, site: Option<String>) -> Self {
        self.site = site.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
        self
    }

    pub fn task(&self) -> &Task {
        &self.task
    }

    fn event(&self, kind: &str, message: &str) {
        state::record_event(&self.workspace, &self.name, kind, &self.actor, &self.task.scrub(message));
    }

    fn beat(&self, phase: &str, message: Option<String>, error: Option<String>) {
        let _ = state::write_heartbeat(
            &self.workspace,
            &self.name,
            &state::Heartbeat {
                pid: std::process::id(),
                host: host(),
                started_at: self.started_at.clone(),
                beat_at: now_rfc3339(),
                phase: phase.to_string(),
                message,
                error,
                caught_up_since: self.caught_up_since.clone(),
            },
        );
    }

    /// Pick up an edited definition between passes: a table added is copied and
    /// then followed, one removed is let go.
    fn reload_definition_if_changed(&mut self) -> Result<(), String> {
        let path = task::definition_path(&self.workspace, &self.name);
        let now = mtime(&path);
        if now == self.definition_mtime {
            return Ok(());
        }
        let mut fresh = task::load(&self.workspace, &self.name)?;
        let issues = task::validate(&fresh);
        let errs = task::errors(&issues);
        if !errs.is_empty() {
            return Err(format!(
                "the edited definition has errors, so the previous one is kept: {}",
                errs.iter().map(|i| format!("{}: {}", i.field, i.message)).collect::<Vec<_>>().join("; ")
            ));
        }
        (self.resolve)(&mut fresh)?;
        if fresh.slot() != self.task.slot() || fresh.publication() != self.task.publication() {
            return Err("the slot or publication was renamed in the definition; stop the task and reset it to move to the new names".into());
        }
        self.task = fresh;
        self.definition_mtime = now;
        self.prepared = false;
        // The store may be another one now.
        self.bucket = None;
        self.upstream = None;
        self.sent.clear();
        self.tended = None;
        self.event("definition", "definition changed; picked up");
        Ok(())
    }

    /// Whether this runner applies a target: one named for its site, or,
    /// where the source is read, one named for no site.
    fn applies(&self, target: &TargetSpec) -> bool {
        target.site.as_deref() == self.site.as_deref()
    }

    fn bucket(&mut self) -> Result<&Bucket, String> {
        if self.bucket.is_none() {
            let spec = self.task.store.as_ref().ok_or("the task names no store")?;
            self.bucket = Some(Bucket::open(spec, &self.name)?);
        }
        Ok(self.bucket.as_ref().expect("opened above"))
    }

    /// A workspace keeps the site it first ran a task at with a store: a
    /// runner that lost its site would read the source a second time, and
    /// one given another site would apply another site's targets.
    fn check_site(&self) -> Result<(), String> {
        if self.task.store.is_none() {
            return match &self.site {
                Some(s) => Err(format!(
                    "{} names no store, so it runs only where its source is read, and this runner runs at site {s} (DUCKLE_REPLICATION_SITE)",
                    self.name
                )),
                None => Ok(()),
            };
        }
        if let Some(s) = &self.site {
            if !self.task.targets.iter().any(|t| t.site.as_deref() == Some(s.as_str())) {
                return Err(format!("no target of {} is applied at site {s}", self.name));
            }
        }
        let here = state::Site { site: self.site.clone() };
        match state::read_site(&self.workspace, &self.name) {
            Some(before) if before != here => Err(format!(
                "this workspace ran {} {}, and this runner would run it {}: a workspace keeps its site. \
                 Remove the task here, keeping its definition, to run it as another",
                self.name,
                site_words(&before.site),
                site_words(&here.site)
            )),
            Some(_) => Ok(()),
            None => {
                state::ensure_runtime_dir(&self.workspace, &self.name)?;
                state::write_site(&self.workspace, &self.name, &here)
            }
        }
    }

    /// Where the source is read: put every batch stored here and not yet in
    /// the store there, in order, then publish how far that is.
    fn share(&mut self) -> Result<(), String> {
        if self.task.store.is_none() {
            return Ok(());
        }
        let (ws, name) = (self.workspace.clone(), self.name.clone());
        let mut cap = state::read_capture(&ws, &name);
        let stored = store::list(&ws, &name);
        let mut shared = cap.shared.clone().unwrap_or_else(|| {
            // The first time, or the first after a reset: a new generation,
            // from the oldest batch still here.
            let first = stored.first().copied().unwrap_or(cap.last_seq + 1);
            state::Shared { generation: bucket::new_generation(), first_seq: first, put_seq: first - 1 }
        });
        let unput: Vec<u64> = stored.into_iter().filter(|s| *s > shared.put_seq).collect();
        for seq in unput {
            if seq != shared.put_seq + 1 {
                return Err(format!(
                    "batch {} is missing here, so the batches after it cannot be put in the store in order: reset the task",
                    shared.put_seq + 1
                ));
            }
            self.bucket()?.upload(&ws, &name, &shared.generation, seq)?;
            shared.put_seq = seq;
            cap.shared = Some(shared.clone());
            state::write_capture(&ws, &name, &cap)?;
        }
        if cap.shared.is_none() {
            cap.shared = Some(shared);
            state::write_capture(&ws, &name, &cap)?;
        }
        self.publish(&cap, false)
    }

    /// Say in the store how far its batches go and what the tables are, when
    /// that changed or `again`. A store that says so for another reading of
    /// the source refuses it: only one site may read the source.
    fn publish(&mut self, cap: &state::CaptureState, again: bool) -> Result<(), String> {
        // Until the source is read, the tables' shapes are not known.
        let Some(shared) = cap.shared.clone().filter(|_| self.prepared) else {
            return Ok(());
        };
        let p = Published {
            format: bucket::FORMAT,
            task: self.name.clone(),
            generation: shared.generation.clone(),
            first_seq: shared.first_seq,
            targets: self.task.targets.iter().map(|t| t.name.clone()).collect(),
            capture: state::CaptureState { last_seq: shared.put_seq, shared: None, ..cap.clone() },
        };
        // What moves on every pass is no reason to publish again.
        let steady = Published {
            capture: state::CaptureState { end_lsn: None, lag_bytes: 0, updated_at: None, ..p.capture.clone() },
            ..p.clone()
        };
        let key = serde_json::to_vec(&steady).map_err(|e| e.to_string())?;
        if !again && self.sent.get("capture.json") == Some(&key) {
            return Ok(());
        }
        let name = self.name.clone();
        let bucket = self.bucket()?;
        if let Some(there) = bucket.published()?.filter(|there| there.generation != p.generation) {
            return Err(format!(
                "the store holds the batches of another reading of {name}'s source (generation {}): only one site may read it. \
                 If this is the site that reads it, reset the task here to start every site over; \
                 if not, give this runner the site it applies (DUCKLE_REPLICATION_SITE)",
                there.generation
            ));
        }
        bucket.publish(&p)?;
        self.sent.insert("capture.json".into(), key);
        Ok(())
    }

    /// At another site: take what the site that reads the source published.
    /// When that site began again from nothing, every target here does too.
    fn follow(&mut self) -> Result<(), String> {
        let seen = self.upstream.as_ref().and_then(|(_, tag)| tag.clone());
        let (p, tag) = match self.bucket()?.published_since(seen.as_deref())? {
            Pointer::Unchanged => return Ok(()),
            Pointer::Changed(p, tag) => (*p, tag),
            Pointer::Missing => {
                // Not put there yet, or emptied by a reset where the source is read.
                self.upstream = None;
                self.prepared = false;
                return Ok(());
            }
        };
        let ws = self.workspace.clone();
        let cap = state::read_capture(&ws, &self.name);
        if cap.shared.as_ref().is_some_and(|s| s.generation != p.generation) {
            for t in self.task.targets.iter().filter(|t| self.applies(t)) {
                let _ = std::fs::remove_file(state::target_path(&ws, &self.name, &t.name));
            }
            let _ = std::fs::remove_dir_all(store::changes_dir(&ws, &self.name));
            self.sent.clear();
            self.event("reset", "the site that reads the source began again from nothing, so every table is copied again here");
        }
        let unnamed: Vec<&str> =
            self.task.targets.iter().filter(|t| self.applies(t) && !p.targets.contains(&t.name)).map(|t| t.name.as_str()).collect();
        if !unnamed.is_empty() {
            return Err(format!(
                "the definition where the source is read does not name {}: add it there too, or the store may let go of batches before it has them",
                unnamed.join(", ")
            ));
        }
        let unread: Vec<String> =
            self.task.tables().iter().map(|t| t.to_string()).filter(|t| !p.capture.tables.contains_key(t)).collect();
        if !unread.is_empty() {
            return Err(format!("the site that reads the source does not read {} yet: add it to the definition there", unread.join(", ")));
        }
        self.shapes = p.capture.tables.iter().filter_map(|(n, s)| Some((TableName::parse(n)?, s.clone()))).collect();
        let shared = state::Shared { generation: p.generation.clone(), first_seq: p.first_seq, put_seq: p.capture.last_seq };
        let mirror = state::CaptureState { shared: Some(shared), ..p.capture.clone() };
        if mirror != cap {
            state::write_capture(&ws, &self.name, &mirror)?;
        }
        self.prepared = true;
        self.upstream = Some((p, tag));
        Ok(())
    }

    /// At another site: bring the batches after `seq` here from the store,
    /// as many as one apply takes.
    fn fetch_after(&self, seq: u64) -> Result<(), String> {
        let (Some((p, _)), Some(bucket)) = (&self.upstream, &self.bucket) else {
            return Ok(());
        };
        let here = store::list(&self.workspace, &self.name);
        let last = p.capture.last_seq.min(seq + MAX_BATCHES_PER_APPLY as u64);
        for s in seq + 1..=last {
            if here.contains(&s) {
                continue;
            }
            if s < p.first_seq || !bucket.download(&self.workspace, &self.name, &p.generation, s)? {
                return Err(format!(
                    "batch {s} is no longer in the store, so the batches after it cannot be applied in order. Reload every table on this target"
                ));
            }
        }
        Ok(())
    }

    /// The last batch there is: here, or at another site, in the store.
    fn store_end(&self) -> u64 {
        match &self.upstream {
            Some((p, _)) => p.capture.last_seq,
            None => store::list(&self.workspace, &self.name).last().copied().unwrap_or(0),
        }
    }

    /// At another site: tell the store how far a target got, when that
    /// changed, so the site that reads the source keeps every batch it still
    /// needs and shows where it is.
    fn report_progress(&mut self, target: &TargetSpec) -> Result<(), String> {
        let (Some(site), Some(generation)) = (self.site.clone(), self.upstream.as_ref().map(|(p, _)| p.generation.clone())) else {
            return Ok(());
        };
        let a = Applied {
            format: bucket::FORMAT,
            generation,
            site,
            state: state::read_target(&self.workspace, &self.name, &target.name),
        };
        let bytes = serde_json::to_vec(&a).map_err(|e| e.to_string())?;
        if self.sent.get(&target.name) == Some(&bytes) {
            return Ok(());
        }
        self.bucket()?.record_applied(&target.name, &a)?;
        self.sent.insert(target.name.clone(), bytes);
        Ok(())
    }

    /// Where the source is read, once a minute: read how far each target at
    /// another site got and keep it here for the status, prune from the
    /// store what every target has, and say again how far the store goes.
    fn tend(&mut self) -> Result<(), String> {
        if self.site.is_some() || self.task.store.is_none() || self.tended.is_some_and(|t| t.elapsed() < TEND_EVERY) {
            return Ok(());
        }
        self.tended = Some(Instant::now());
        let (ws, name) = (self.workspace.clone(), self.name.clone());
        let mut cap = state::read_capture(&ws, &name);
        let Some(mut shared) = cap.shared.clone() else {
            return Ok(());
        };
        let mut floor = shared.put_seq;
        for t in self.task.targets.clone() {
            let applied = match &t.site {
                None => state::read_target(&ws, &name, &t.name).applied_seq,
                Some(_) => {
                    let marker = self.bucket()?.applied(&t.name)?;
                    match marker.filter(|a| a.generation == shared.generation) {
                        Some(a) => {
                            state::write_target(&ws, &name, &t.name, &a.state)?;
                            a.state.applied_seq
                        }
                        // Not heard from in this generation: it may need every batch.
                        None => 0,
                    }
                }
            };
            floor = floor.min(applied);
        }
        let retain = self.task.options.retain_hours;
        let bucket = self.bucket()?;
        let first = bucket.prune(&shared.generation, shared.first_seq, floor, retain)?;
        bucket.drop_other_generations(&shared.generation)?;
        if first != shared.first_seq {
            shared.first_seq = first;
            cap.shared = Some(shared);
            state::write_capture(&ws, &name, &cap)?;
        }
        self.publish(&cap, true)
    }

    fn source(&self) -> Result<Source<'_>, String> {
        let owns = self.task.source.publication.as_deref().map(str::trim).unwrap_or("").is_empty();
        Source::new(&self.engine, &self.task.source.properties, self.task.slot(), self.task.publication(), owns)
    }

    /// Check the source and make its publication and slot, once per definition.
    fn prepare(&mut self) -> Result<(), String> {
        if self.task.mysql_source() {
            return self.prepare_mysql();
        }
        if self.task.sqlserver_source() {
            return self.prepare_sqlserver();
        }
        if self.task.oracle_source() {
            return self.prepare_oracle();
        }
        let source = self.source()?;
        let server = source.server()?;
        if server.wal_level != "logical" {
            return Err(format!(
                "the source's wal_level is '{}'; reading changes needs 'logical'. Run ALTER SYSTEM SET wal_level = logical and restart PostgreSQL (on a managed service, set it in the parameter group)",
                server.wal_level
            ));
        }
        let names = self.task.tables();
        let infos = source.tables(&names)?;
        let missing: Vec<String> =
            names.iter().filter(|n| !infos.iter().any(|i| &i.name == *n)).map(|n| n.to_string()).collect();
        if !missing.is_empty() {
            return Err(format!("not found at the source (or not visible to this user): {}", missing.join(", ")));
        }
        let needs_key = self.task.targets.iter().any(|t| t.mode == Mode::Mirror);
        let problems: Vec<String> = infos.iter().flat_map(|i| pg::table_problems(i, needs_key)).collect();
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        for w in infos.iter().flat_map(pg::table_warnings) {
            self.event("warning", &w);
        }
        let via_root = server.version_num >= 130_000 && infos.iter().any(|i| i.kind == "p");
        let added = source.ensure_publication(&infos, via_root)?;
        if !added.is_empty() {
            let list: Vec<String> = added.iter().map(|n| n.to_string()).collect();
            self.event("source", &format!("publication {} now publishes {}", source.publication, list.join(", ")));
        }

        let mut cap = self.reconciled_capture()?;
        match source.slot_state()? {
            Some(slot) => {
                if slot.plugin != "pgoutput" {
                    return Err(format!("slot {} decodes with '{}'; this task needs a slot of its own", source.slot, slot.plugin));
                }
                if !slot.same_database {
                    return Err(format!("slot {} belongs to another database on this server", source.slot));
                }
                if slot.wal_status == "lost" {
                    return Err(format!(
                        "slot {} lost the log it was holding (PostgreSQL removed it, usually because of max_slot_wal_keep_size), so changes are missing. Reset the task to start again from a fresh copy",
                        source.slot
                    ));
                }
                cap.lag_bytes = slot.lag_bytes;
            }
            None => {
                if cap.last_seq > 0 || cap.end_lsn.is_some() {
                    return Err(format!(
                        "slot {} no longer exists, so the changes made since this task last read ({}) are gone. Reset the task to start again from a fresh copy of every table",
                        source.slot,
                        cap.end_lsn.clone().unwrap_or_default()
                    ));
                }
                let at = source.create_slot()?;
                self.event("source", &format!("created slot {} at {at}", source.slot));
                cap.slot_created_lsn = Some(at);
            }
        }
        self.shapes = infos.iter().map(|i| (i.name.clone(), i.shape())).collect();
        cap.tables = infos.iter().map(|i| (i.name.to_string(), i.shape())).collect();
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        self.prepared = true;
        Ok(())
    }

    /// Check a MySQL source and fix where its log is read from, once per
    /// definition. Nothing is made at the source: the log is there already.
    fn prepare_mysql(&mut self) -> Result<(), String> {
        let source = mysql::Source::new(&self.task.source.properties, &self.name)?;
        let server = source.server()?;
        let problems = server.problems();
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        let names = self.task.tables();
        let infos = source.tables(&names)?;
        let missing: Vec<String> =
            names.iter().filter(|n| !infos.iter().any(|i| &i.name == *n)).map(|n| n.to_string()).collect();
        if !missing.is_empty() {
            return Err(format!("not found at the source (or not visible to this user): {}", missing.join(", ")));
        }
        let needs_key = self.task.targets.iter().any(|t| t.mode == Mode::Mirror);
        let problems: Vec<String> = infos.iter().flat_map(|i| mysql::table_problems(i, needs_key)).collect();
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        if infos.iter().any(|i| i.columns.iter().any(|c| c.data_type == "timestamp")) {
            mysql::check_zone(&self.engine, &server.time_zone)?;
        }
        let mut cap = self.reconciled_capture()?;
        match &cap.end_lsn {
            // Refused when the log no longer holds it: changes are missing.
            Some(at) => cap.lag_bytes = source.lag(at)?,
            None => {
                // Read from here on. Every first copy is taken after this
                // point, and what changed since is applied after the copy.
                let at = source.log_end()?;
                self.event("source", &format!("reading the binary log from {at}"));
                cap.end_lsn = Some(at.clone());
                cap.slot_created_lsn = Some(at);
            }
        }
        self.zone = server.time_zone;
        self.shapes = infos.iter().map(|i| (i.name.clone(), i.shape())).collect();
        cap.tables = infos.iter().map(|i| (i.name.to_string(), i.shape())).collect();
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        self.prepared = true;
        Ok(())
    }

    /// Check a SQL Server source and fix where its changes are read from, once
    /// per definition. Nothing is made at the source: change data capture
    /// fills its change tables whether anyone reads them or not.
    fn prepare_sqlserver(&mut self) -> Result<(), String> {
        let source = sqlserver::Source::new(&self.task.source.properties)?;
        let server = source.server()?;
        let problems = server.problems();
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        let names = self.task.tables();
        let infos = source.tables(&names)?;
        let missing: Vec<String> =
            names.iter().filter(|n| !infos.iter().any(|i| &i.name == *n)).map(|n| n.to_string()).collect();
        if !missing.is_empty() {
            return Err(format!("not found at the source (or not visible to this user): {}", missing.join(", ")));
        }
        let needs_key = self.task.targets.iter().any(|t| t.mode == Mode::Mirror);
        let problems: Vec<String> = infos.iter().flat_map(|i| sqlserver::table_problems(i, needs_key)).collect();
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        for w in server.warnings().into_iter().chain(infos.iter().flat_map(sqlserver::table_warnings)) {
            self.event("warning", &w);
        }
        let mut cap = self.reconciled_capture()?;
        let from = match cap.end_lsn.clone() {
            Some(at) => at,
            None => {
                // Read from here on. Every first copy is taken after this
                // point, and what changed since is applied after the copy.
                let at = source.start(&infos)?;
                self.event("source", &format!("reading change data capture from {at}"));
                cap.end_lsn = Some(at.clone());
                cap.slot_created_lsn = Some(at.clone());
                at
            }
        };
        for i in &infos {
            let key = i.name.to_string();
            let current = cap.instances.get(&key).cloned();
            // Refused here when changes since are gone, before any copy.
            sqlserver::plan(&i.name, current.as_deref(), &i.instances, &from, &from)?;
            match sqlserver::reading_at(current.as_deref(), &i.instances, &from) {
                Some(now) => cap.instances.insert(key, now),
                None => cap.instances.remove(&key),
            };
        }
        self.shapes = infos.iter().map(|i| (i.name.clone(), i.shape())).collect();
        cap.tables = infos.iter().map(|i| (i.name.to_string(), i.shape())).collect();
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        self.prepared = true;
        Ok(())
    }

    fn prepare_oracle(&mut self) -> Result<(), String> {
        let source = oracle::Source::new(&self.task.source.properties, &self.name)?;
        let server = source.server()?;
        let problems = server.problems();
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        let names = self.task.tables();
        let infos = source.tables(&names)?;
        let needs_key = self.task.targets.iter().any(|t| t.mode == Mode::Mirror);
        let problems: Vec<String> = names
            .iter()
            .filter(|n| !infos.iter().any(|i| &i.name == *n))
            .map(oracle::not_found)
            .chain(infos.iter().flat_map(|i| oracle::table_problems(i, needs_key)))
            .collect();
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        for w in server.warnings().into_iter().chain(infos.iter().flat_map(|i| oracle::table_warnings(i, server.force_logging))) {
            self.event("warning", &w);
        }
        let mut cap = self.reconciled_capture()?;
        if cap.end_lsn.is_none() {
            // Read from here on. Every first copy is taken after this point,
            // and what changed since is applied after the copy.
            let at = source.start()?;
            let committed = oracle::Position::parse(&at)?.committed;
            self.event("source", &format!("reading the redo from SCN {committed}"));
            cap.end_lsn = Some(at.clone());
            cap.slot_created_lsn = Some(at);
        }
        self.shapes = infos.iter().map(|i| (i.name.clone(), i.shape())).collect();
        cap.tables = infos.iter().map(|i| (i.name.to_string(), i.shape())).collect();
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        self.prepared = true;
        Ok(())
    }

    /// The capture state, caught up with the store: a batch stored by a pass
    /// that died before saving its state is still a batch that exists.
    fn reconciled_capture(&self) -> Result<state::CaptureState, String> {
        let mut cap = state::read_capture(&self.workspace, &self.name);
        if let Some(&last) = store::list(&self.workspace, &self.name).last() {
            if last > cap.last_seq {
                let m = store::read_manifest(&self.workspace, &self.name, last)?;
                cap.last_seq = last;
                cap.end_lsn = Some(m.end_lsn);
                cap.last_commit_ts = m.last_commit_ts;
            }
        }
        Ok(cap)
    }

    /// Read and store what changed. Returns the batch stored, if any.
    fn capture(&mut self) -> Result<Option<Manifest>, String> {
        if !self.prepared {
            self.prepare()?;
        }
        if self.task.mysql_source() {
            return self.capture_mysql();
        }
        if self.task.sqlserver_source() {
            return self.capture_sqlserver();
        }
        if self.task.oracle_source() {
            return self.capture_oracle();
        }
        let source = self.source()?;
        let mut cap = self.reconciled_capture()?;
        if let Some(lsn) = &cap.end_lsn {
            source.advance(lsn)?;
        }
        let messages = source.peek(self.task.options.max_batch_changes)?;
        let seq = cap.last_seq + 1;
        let decoded = pg::decode(seq, &messages, &self.shapes)?;
        let fresh = match has_new_columns(&decoded, &self.shapes) {
            true => Some(source.tables(&self.task.tables())?.iter().map(|i| (i.name.clone(), i.shape())).collect()),
            false => None,
        };
        let shapes = fresh.as_ref().unwrap_or(&self.shapes);
        let mut stored = None;
        if decoded.tables.values().any(|t| !t.rows.is_empty()) {
            let cast = crate::connectors::pg_text_cast;
            let m = store::write(&self.engine, &self.workspace, &self.name, seq, &decoded, shapes, &cast)?;
            cap.last_seq = seq;
            cap.end_lsn = Some(m.end_lsn.clone());
            cap.last_commit_ts = m.last_commit_ts.clone();
            stored = Some(m);
        } else if let Some(end) = decoded.end_lsn {
            // Transactions that changed nothing this task holds: move past them,
            // or the source would keep their log for nothing.
            cap.end_lsn = Some(end);
        }
        if let Some(slot) = source.slot_state()? {
            cap.lag_bytes = slot.lag_bytes;
        }
        if let Some(f) = &fresh {
            cap.tables = f.iter().map(|(n, s)| (n.to_string(), s.clone())).collect();
        }
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        if let Some(end) = &cap.end_lsn {
            // Stored, so the source may let go now rather than next pass.
            source.advance(end)?;
        }
        if let Some(f) = fresh {
            self.shapes = f;
        }
        Ok(stored)
    }

    /// Read and store what changed at a MySQL source, from where the last
    /// stored batch ended. The server keeps no place for the task, so there is
    /// nothing to tell it afterwards.
    fn capture_mysql(&mut self) -> Result<Option<Manifest>, String> {
        let source = mysql::Source::new(&self.task.source.properties, &self.name)?;
        let mut cap = self.reconciled_capture()?;
        let from = cap.end_lsn.clone().ok_or("the task has no place in the source's binary log yet")?;
        let seq = cap.last_seq + 1;
        let (decoded, left) = source.read(seq, &from, self.task.options.max_batch_changes, &self.shapes)?;
        if has_new_columns(&decoded, &self.shapes) {
            self.shapes = source.tables(&self.task.tables())?.iter().map(|i| (i.name.clone(), i.shape())).collect();
            cap.tables = self.shapes.iter().map(|(n, s)| (n.to_string(), s.clone())).collect();
        }
        let mut stored = None;
        if decoded.tables.values().any(|t| !t.rows.is_empty()) {
            let zone = self.zone.clone();
            let cast = move |q: &str, ty: &str| mysql::typed(q, ty, &zone);
            let m = store::write(&self.engine, &self.workspace, &self.name, seq, &decoded, &self.shapes, &cast)?;
            cap.last_seq = seq;
            cap.end_lsn = Some(m.end_lsn.clone());
            cap.last_commit_ts = m.last_commit_ts.clone();
            stored = Some(m);
        } else if let Some(end) = decoded.end_lsn {
            cap.end_lsn = Some(end);
        }
        cap.lag_bytes = left;
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        Ok(stored)
    }

    /// Read and store what changed at a SQL Server source, from where the last
    /// stored batch ended. SQL Server keeps no place for the task either.
    fn capture_sqlserver(&mut self) -> Result<Option<Manifest>, String> {
        let source = sqlserver::Source::new(&self.task.source.properties)?;
        let mut cap = self.reconciled_capture()?;
        let from = cap.end_lsn.clone().ok_or("the task has no place in the source's change data capture yet")?;
        let seq = cap.last_seq + 1;
        let read = source.read(seq, &from, self.task.options.max_batch_changes, &self.shapes, &cap.instances)?;
        for note in &read.notes {
            self.event("source", note);
        }
        if has_new_columns(&read.decoded, &self.shapes) {
            self.shapes = source.tables(&self.task.tables())?.iter().map(|i| (i.name.clone(), i.shape())).collect();
            cap.tables = self.shapes.iter().map(|(n, s)| (n.to_string(), s.clone())).collect();
        }
        let mut stored = None;
        if read.decoded.tables.values().any(|t| !t.rows.is_empty()) {
            let cast = sqlserver::typed;
            let m = store::write(&self.engine, &self.workspace, &self.name, seq, &read.decoded, &self.shapes, &cast)?;
            cap.last_seq = seq;
            cap.end_lsn = Some(m.end_lsn.clone());
            cap.last_commit_ts = m.last_commit_ts.clone();
            stored = Some(m);
        } else if let Some(end) = read.decoded.end_lsn {
            cap.end_lsn = Some(end);
        }
        cap.instances = read.reading;
        cap.lag_bytes = read.left;
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        Ok(stored)
    }

    /// Read and store what changed at an Oracle source, from where the last
    /// stored batch ended. Oracle keeps no place for the task either.
    fn capture_oracle(&mut self) -> Result<Option<Manifest>, String> {
        let source = oracle::Source::new(&self.task.source.properties, &self.name)?;
        let mut cap = self.reconciled_capture()?;
        let from = cap.end_lsn.clone().ok_or("the task has no place in the source's redo yet")?;
        let seq = cap.last_seq + 1;
        let read = source.read(seq, &from, self.task.options.max_batch_changes, &self.shapes)?;
        if has_new_columns(&read.decoded, &self.shapes) {
            self.shapes = source.tables(&self.task.tables())?.iter().map(|i| (i.name.clone(), i.shape())).collect();
            cap.tables = self.shapes.iter().map(|(n, s)| (n.to_string(), s.clone())).collect();
        }
        let mut stored = None;
        if read.decoded.tables.values().any(|t| !t.rows.is_empty()) {
            let cast = oracle::typed;
            let m = store::write(&self.engine, &self.workspace, &self.name, seq, &read.decoded, &self.shapes, &cast)?;
            cap.last_seq = seq;
            cap.end_lsn = Some(m.end_lsn.clone());
            cap.last_commit_ts = m.last_commit_ts.clone();
            stored = Some(m);
        } else if let Some(end) = read.decoded.end_lsn {
            cap.end_lsn = Some(end);
        }
        cap.lag_bytes = read.left;
        cap.updated_at = Some(now_rfc3339());
        state::write_capture(&self.workspace, &self.name, &cap)?;
        Ok(stored)
    }

    /// Turn reload requests into tables waiting for a fresh copy, and clear
    /// them from the control file.
    fn take_reloads(&self) -> Result<(), String> {
        let control = state::read_control(&self.workspace, &self.name);
        if control.reload.is_empty() {
            return Ok(());
        }
        for r in &control.reload {
            let mut queued = false;
            for target in self.task.targets.iter().filter(|t| self.applies(t)) {
                if r.target.as_deref().is_some_and(|t| t != target.name) {
                    continue;
                }
                let mut st = state::read_target(&self.workspace, &self.name, &target.name);
                let p = st.tables.entry(r.table.clone()).or_default();
                p.phase = TablePhase::Pending;
                p.loaded_at = None;
                // Asked again before the copy is taken: still the one copy.
                p.reload_at.get_or_insert_with(now_rfc3339);
                state::write_target(&self.workspace, &self.name, &target.name, &st)?;
                queued = true;
            }
            if queued {
                self.event("reload", &format!("{} queued for a fresh copy (asked by {})", r.table, r.requested_by));
            }
        }
        let taken = control.reload.clone();
        state::update_control(&self.workspace, &self.name, &self.actor, |c| c.reload.retain(|r| !taken.contains(r)))?;
        Ok(())
    }

    /// Put right the rows a verify found different, where asked: here,
    /// between batches, so that no change can land on a row between the
    /// repair reading it and writing it.
    fn take_repairs(&self, report: &mut CycleReport) -> Result<(), String> {
        let control = state::read_control(&self.workspace, &self.name);
        if control.repair.is_empty() {
            return Ok(());
        }
        let mut taken = Vec::new();
        for r in &control.repair {
            // A target that failed this pass is repaired once it recovers.
            if report.target_errors.iter().any(|(t, _)| *t == r.target) {
                continue;
            }
            taken.push(r.clone());
            let outcome = match self.task.target(&r.target).filter(|t| self.applies(t)) {
                Some(target) => self.repair(target, &r.table),
                None => Err(format!("{} is not a target applied here", r.target)),
            };
            match outcome {
                Ok(Some(k)) => {
                    self.event(
                        "repair",
                        &format!(
                            "put right {} row(s) of {} on {}: {} missing, {} extra, {} different (asked by {})",
                            k.total(),
                            r.table,
                            r.target,
                            k.missing,
                            k.extra,
                            k.different,
                            r.requested_by
                        ),
                    );
                    report.repaired.push((r.target.clone(), r.table.clone(), k.total()));
                }
                Ok(None) => self.event("repair", &format!("nothing to put right in {} on {}: verify it again first", r.table, r.target)),
                Err(e) => self.event("error", &format!("repairing {} on {}: {e}", r.table, r.target)),
            }
        }
        state::update_control(&self.workspace, &self.name, &self.actor, |c| c.repair.retain(|r| !taken.contains(r)))?;
        Ok(())
    }

    /// Rewrite from the source, as it is now, the rows of `table` the last
    /// verify found different on `target`, and delete those the source no
    /// longer has. None when no differences are kept for it.
    fn repair(&self, target: &TargetSpec, table: &str) -> Result<Option<verify::Kinds>, String> {
        let name = TableName::parse(table).ok_or_else(|| format!("'{table}' is not a table name"))?;
        let file = verify::differences_path(&self.workspace, &self.name, &target.name, &name);
        if !file.exists() {
            return Ok(None);
        }
        let st = state::read_target(&self.workspace, &self.name, &target.name);
        if !st.tables.get(table).is_some_and(|p| p.phase == TablePhase::Ready) {
            let _ = std::fs::remove_file(&file);
            return Err("it is waiting to be copied again, which puts every row right".into());
        }
        let shape = self.shapes.get(&name).ok_or("it has not been read from the source yet")?;
        let found = verify::kinds(&self.engine, &file, &shape.key)?;
        self.beat("repairing", Some(format!("putting right {} row(s) of {table} on {}", found.total(), target.name)), None);
        let doc = apply::repair_doc(&self.task, target, &name, &shape.columns, &shape.key, &file)?;
        let result = self.engine.execute_pipeline_named(&doc, &format!("replication-{}-{}-repair", self.name, target.name));
        if result.status != "ok" {
            return Err(result.error.clone().unwrap_or_else(|| format!("the repair ended {}", result.status)));
        }
        let _ = std::fs::remove_file(&file);
        Ok(Some(found))
    }

    /// Copy one table to a target and give it the key its upsert needs.
    ///
    /// A target that keeps deleted rows keeps them through every copy: where
    /// it holds the table with its marks already, every row there is marked
    /// deleted, then the copy written over them by key, so a row the source no
    /// longer has stays, marked.
    ///
    /// Any other target copied into its own table (`initialLoad` `truncate`,
    /// or `none` on a reload) has every row it holds there deleted by key, then
    /// the copy written by key, each column by name, where it can be read back.
    ///
    /// A history target keeps every row it holds: a copy into a table it holds
    /// is added after them (`after`, as load_doc takes it).
    fn load(
        &self,
        target: &TargetSpec,
        table: &TableName,
        key: &[String],
        columns: &[(String, String)],
        after: Option<(u64, &str)>,
    ) -> Result<Option<u64>, String> {
        let over = if target.mode == Mode::History {
            false
        } else if target.soft_delete {
            match held_columns(&self.engine, target, table)? {
                Some(has) if marks_missing(&has).is_empty() => true,
                // Kept as the target made it, so it needs the marks first.
                Some(has) if target.initial_load != InitialLoad::Overwrite => {
                    return Err(needs_marks(target, table, &marks_missing(&has)));
                }
                _ => false,
            }
        } else if target.initial_load != InitialLoad::Overwrite {
            held_columns(&self.engine, target, table)?.is_some()
        } else {
            false
        };
        if over {
            if unique_key_missing(&self.engine, target, table, key)? {
                return Err(needs_unique_key(target, table, key));
            }
            self.remove_held(target, table, key, "now()")?;
        }
        let doc = apply::load_doc(&self.task, target, table, columns, over.then_some(key), after)?;
        let run = format!("replication-{}-{}-load", self.name, target.name);
        let result = self.engine.execute_pipeline_named(&doc, &run);
        if result.status != "ok" {
            return Err(format!(
                "copying {table}: {}",
                result.error.clone().unwrap_or_else(|| format!("the run ended {}", result.status))
            ));
        }
        // A table made from the rows, which needs the key its upsert matches on.
        let made = match target.mode {
            Mode::History => after.is_none(),
            Mode::Mirror => target.initial_load == InitialLoad::Overwrite && !over,
        };
        if made {
            let key = apply::write_key(target.mode, key);
            let sized = prefix_keyed(&self.engine, target, table, &key)
                .map_err(|e| format!("copied {table}, but could not read how its key is typed: {e}"))?;
            if let Some(sql) = apply::primary_key_sql(target, table, &key, &sized) {
                self.engine
                    .run(None, &sql, false)
                    .map_err(|e| format!("copied {table}, but could not give it a primary key: {e}"))?;
            }
        }
        // Most database sinks count nothing, as a count would be another pass
        // over the source. Such a copy is counted where it landed, and one that
        // cannot be counted there is reported as not counted, never as 0 rows.
        Ok(result.nodes.get("dst").and_then(|n| n.rows).or_else(|| count_target(&self.engine, target, table).ok()))
    }

    /// Bring one target up to date: copy what needs copying, then apply every
    /// stored batch it has not, in order.
    fn apply_target(&self, target: &TargetSpec, report: &mut CycleReport) -> Result<(), String> {
        let ws = &self.workspace;
        let mut st = state::read_target(ws, &self.name, &target.name);
        let wanted: Vec<String> = self.task.tables().iter().map(|t| t.to_string()).collect();
        for t in &wanted {
            let p = st.tables.entry(t.clone()).or_default();
            if p.phase == TablePhase::Removed {
                p.phase = TablePhase::Pending;
            }
        }
        for (t, p) in st.tables.iter_mut() {
            if !wanted.contains(t) {
                p.phase = TablePhase::Removed;
            }
        }

        // A copy into a history target that holds the table, a reload's or a
        // table's added back, keeps every row it holds: the copy is added after
        // them, and after every batch stored before it, none passed over. Where
        // the target can be read and holds no table, there is nothing to keep:
        // a first copy. A copy is named by when it was asked, or by the copy
        // before it, so one tried again writes the same rows.
        let mut adds = BTreeMap::new();
        if target.mode == Mode::History {
            for (t, p) in st.tables.iter().filter(|(_, p)| p.phase == TablePhase::Pending) {
                let Some(asked) = p.reload_at.clone().or_else(|| p.loaded_at.clone()) else { continue };
                let name = TableName::parse(t).ok_or_else(|| format!("'{t}' is not a table name"))?;
                if !task::reads_back(&target.component_id) || held_columns(&self.engine, target, &name)?.is_some() {
                    adds.insert(t.clone(), asked);
                }
            }
        }

        // A target with every table waiting for a copy of its own needs no
        // batch stored before now: those changes were committed before the
        // copies below are taken, so the copies hold them. It starts where the
        // store ends, which is what lets a target added after the oldest
        // batches were pruned start at all.
        let all_waiting = st.tables.iter().filter(|(t, _)| wanted.contains(t)).all(|(t, p)| {
            p.phase == TablePhase::Pending
                && !adds.contains_key(t)
                && (target.initial_load != InitialLoad::None || p.loaded_at.is_some() || p.reload_at.is_some())
        });
        if all_waiting {
            st.applied_seq = st.applied_seq.max(self.store_end());
        }

        // First copies and reloads, once the source is holding every change
        // made from here on: a copy taken before that would miss the changes
        // between it and where reading starts, for good.
        let pending: Vec<String> = st
            .tables
            .iter()
            .filter(|(_, p)| self.prepared && p.phase == TablePhase::Pending)
            .map(|(t, _)| t.clone())
            .collect();
        for t in pending {
            let name = TableName::parse(&t).ok_or_else(|| format!("'{t}' is not a table name"))?;
            let shape = self.shapes.get(&name).cloned().unwrap_or_default();
            let p = st.tables.get_mut(&t).expect("listed above");
            if target.initial_load == InitialLoad::None && p.loaded_at.is_none() && p.reload_at.is_none() {
                let key = apply::write_key(target.mode, &shape.key);
                if unique_key_missing(&self.engine, target, &name, &key)? {
                    return Err(needs_unique_key(target, &name, &key));
                }
                p.phase = TablePhase::Ready;
                p.columns = shape.columns.iter().map(|c| c.0.clone()).collect();
                continue;
            }
            // Added after the history, given any column added at the source
            // first.
            let after = adds.get(&t).map(|asked| (st.applied_seq.max(self.store_end()) + 1, asked.as_str()));
            if after.is_some() {
                let columns: Vec<String> = shape.columns.iter().map(|c| c.0.clone()).collect();
                self.add_new_columns(target, &name, &columns, &mut st)?;
            }
            self.beat("loading", Some(format!("copying {t} to {}", target.name)), None);
            let rows = self.load(target, &name, &shape.key, &shape.columns, after)?;
            let p = st.tables.get_mut(&t).expect("listed above");
            *p = TableProgress {
                phase: TablePhase::Ready,
                loaded_at: Some(now_rfc3339()),
                loaded_rows: rows,
                columns: shape.columns.iter().map(|c| c.0.clone()).collect(),
                reload_at: None,
                ..p.clone()
            };
            state::write_target(ws, &self.name, &target.name, &st)?;
            self.event("load", &format!("copied {t} to {}{}", target.name, counted(rows)));
            report.loaded.push((target.name.clone(), t.clone(), rows));
        }

        // Stored batches, in order: at another site, brought from the store
        // first.
        self.fetch_after(st.applied_seq)?;
        let waiting: Vec<u64> =
            store::list(ws, &self.name).into_iter().filter(|s| *s > st.applied_seq).take(MAX_BATCHES_PER_APPLY).collect();
        if waiting.is_empty() {
            state::write_target(ws, &self.name, &target.name, &st)?;
            report.applied.push((target.name.clone(), 0, st.applied_seq));
            return Ok(());
        }
        if waiting[0] != st.applied_seq + 1 {
            return Err(format!(
                "batch {} is not in the store, so the batches after it cannot be applied in order. Reload every table on this target",
                st.applied_seq + 1
            ));
        }
        let run: Vec<u64> = waiting.iter().enumerate().take_while(|(i, s)| **s == waiting[0] + *i as u64).map(|(_, s)| *s).collect();
        let mut manifests = Vec::new();
        for seq in &run {
            let m = store::read_manifest(ws, &self.name, *seq)?;
            store::verify(ws, &self.name, &m)?;
            manifests.push(m);
        }
        // A table waiting for a copy to be added after its history takes its
        // changes all the same: they are that history, and the copy goes
        // after them. Any other table waiting for a copy gets them in it.
        let takes = |t: &str, p: &TableProgress| p.phase == TablePhase::Ready || adds.contains_key(t);
        let ready: Vec<apply::TableBatches> = apply::by_table(ws, &self.name, &manifests)
            .into_iter()
            .filter(|b| {
                let t = b.table.to_string();
                st.tables.get(&t).is_some_and(|p| takes(&t, p))
            })
            .collect();
        if !ready.is_empty() {
            let tables: Vec<&TableName> = ready.iter().map(|b| &b.table).collect();
            let explain = |e: String| self.explain_marks(target, &tables, e);
            for b in &ready {
                self.add_new_columns(target, &b.table, &b.columns, &mut st).map_err(&explain)?;
            }
            for b in ready.iter().filter(|b| b.truncated && task::reads_back(&target.component_id)) {
                let how = if target.soft_delete { "marking" } else { "removing" };
                self.remove_held(target, &b.table, &b.key, &apply::truncated_at(b))
                    .map_err(|e| explain(format!("{how} the rows of {} the source truncated: {e}", b.table)))?;
            }
            self.beat("applying", Some(format!("applying batches {}-{} to {}", run[0], run[run.len() - 1], target.name)), None);
            let (doc, sinks) = apply::apply_doc(target, &ready)?;
            let label = format!("replication-{}-{}", self.name, target.name);
            let result = self.engine.execute_pipeline_named(&doc, &label);
            if result.status != "ok" {
                let mut parts: Vec<String> = sinks
                    .iter()
                    .filter_map(|(id, table)| {
                        let n = result.nodes.get(id)?;
                        n.error.as_ref().map(|e| format!("{table}: {e}"))
                    })
                    .collect();
                if parts.is_empty() {
                    parts.push(result.error.clone().unwrap_or_else(|| format!("the apply ended {}", result.status)));
                }
                return Err(explain(format!("applying batches {}-{}: {}", run[0], run[run.len() - 1], parts.join("; "))));
            }
        }
        for m in &manifests {
            for t in &m.tables {
                if let Some(p) = st.tables.get_mut(&t.table).filter(|p| takes(&t.table, p)) {
                    p.inserts += t.counts.inserts;
                    p.updates += t.counts.updates;
                    p.deletes += t.counts.deletes;
                    p.truncates += t.counts.truncates;
                }
            }
        }
        let last = manifests.last().expect("at least one batch");
        st.applied_seq = last.seq;
        st.applied_at = Some(now_rfc3339());
        if let Some(ts) = &last.last_commit_ts {
            st.last_commit_ts = Some(ts.clone());
            if let Ok(t) = chrono::DateTime::parse_from_str(&format!("{ts}00"), "%Y-%m-%d %H:%M:%S%.f%z") {
                let secs = (chrono::Utc::now() - t.with_timezone(&chrono::Utc)).num_milliseconds() as f64 / 1000.0;
                st.last_latency_seconds = Some(secs.max(0.0));
            }
        }
        st.error = None;
        st.error_at = None;
        st.failures = 0;
        state::write_target(ws, &self.name, &target.name, &st)?;
        report.applied.push((target.name.clone(), manifests.len(), last.seq));
        Ok(())
    }

    /// A column added at the source arrives in a batch, or in a copy added to a
    /// history target, before the target table has it. A PostgreSQL target is
    /// given it, typed as the source declares it; anywhere else the apply stops
    /// and says what to add.
    fn add_new_columns(&self, target: &TargetSpec, source: &TableName, columns: &[String], st: &mut state::TargetState) -> Result<(), String> {
        let table = source.to_string();
        let Some(p) = st.tables.get_mut(&table) else { return Ok(()) };
        if p.columns.is_empty() {
            p.columns = columns.to_vec();
            return Ok(());
        }
        let new: Vec<String> = columns.iter().filter(|c| !p.columns.contains(c) && !apply::is_meta(c)).cloned().collect();
        if new.is_empty() {
            return Ok(());
        }
        let declared = |c: &str| {
            self.shapes
                .get(source)
                .and_then(|s| s.columns.iter().find(|(n, _)| n == c).map(|(_, t)| t.clone()))
                .unwrap_or_else(|| "text".into())
        };
        if target.component_id != "snk.postgres" {
            // Added to the target by hand since: carry on.
            let has = target_columns(&self.engine, target, source)?;
            let missing: Vec<&String> = new
                .iter()
                .filter(|c| !has.as_ref().is_some_and(|h| h.iter().any(|h| h.eq_ignore_ascii_case(c))))
                .collect();
            if missing.is_empty() {
                self.event("schema", &format!("{table} on {} has column(s) {}, carrying on", target.name, new.join(", ")));
                p.columns.extend(new);
                return Ok(());
            }
            let adds: Vec<String> = missing.iter().map(|c| format!("{c} ({})", declared(c))).collect();
            let then = match has {
                Some(_) => "and the task carries on by itself".to_string(),
                None => format!("then reload {table} on {}", target.name),
            };
            return Err(format!("{table} gained column(s) {} at the source; add them to the target table, {then}", adds.join(", ")));
        }
        let (schema, name) = task::target_table(target, source);
        let qi = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
        let qualified = match schema {
            Some(s) => format!("{}.{}", qi(&s), qi(&name)),
            None => qi(&name),
        };
        let attach = crate::plan::db_attach(&serde_json::Value::Object(target.properties.clone()), "postgres", 5432, false);
        for c in &new {
            let ty = if self.task.mysql_source() {
                mysql::pg_type(&declared(c))
            } else if self.task.sqlserver_source() {
                sqlserver::pg_type(&declared(c))
            } else if self.task.oracle_source() {
                oracle::pg_type(&declared(c))
            } else {
                declared(c)
            };
            let statement = format!("ALTER TABLE {qualified} ADD COLUMN IF NOT EXISTS {} {ty}", qi(c));
            self.engine
                .run(None, &format!("{attach}CALL postgres_execute('duckle_dst', '{}');", statement.replace('\'', "''")), false)
                .map_err(|e| format!("{table}: adding column {c} on the target: {e}"))?;
            self.event("schema", &format!("added column {c} to {table} on {}", target.name));
        }
        p.columns.extend(new);
        Ok(())
    }

    /// Why a target that keeps deleted rows failed, where one of `tables` is
    /// a table of its own without the columns marking them: what to add.
    /// Anything else is left as it was.
    fn explain_marks(&self, target: &TargetSpec, tables: &[&TableName], e: String) -> String {
        if !target.soft_delete {
            return e;
        }
        tables
            .iter()
            .find_map(|t| {
                let missing = marks_missing(&held_columns(&self.engine, target, t).ok()??);
                (!missing.is_empty()).then(|| needs_marks(target, t, &missing))
            })
            .unwrap_or(e)
    }

    /// Remove every row of `table` a target holds, by its key read from the
    /// target: on one that keeps deleted rows, mark each live one deleted at
    /// `at` (SQL); on any other, delete it.
    fn remove_held(&self, target: &TargetSpec, table: &TableName, key: &[String], at: &str) -> Result<(), String> {
        let (attach, from) = target_relation(target, table)?.ok_or("the target cannot be read")?;
        let file = state::ensure_runtime_dir(&self.workspace, &self.name)?.join(format!("marks-{}.parquet", target.name));
        let path = file.display().to_string().replace('\\', "/");
        let keys: Vec<String> = key.iter().map(|k| crate::plan::quote_ident(k)).collect();
        let marked = (|| {
            self.engine
                .run(None, &format!("{attach}COPY (SELECT {} FROM {from}) TO '{}' (FORMAT parquet);", keys.join(", "), path.replace('\'', "''")), false)
                .map_err(|e| format!("reading the rows it holds: {e}"))?;
            let sql = if target.soft_delete { apply::mark_sql(&path, key, at) } else { apply::clear_sql(&path, key) };
            let doc = apply::mark_doc(target, table, key, &sql)?;
            let result = self.engine.execute_pipeline_named(&doc, &format!("replication-{}-{}-mark", self.name, target.name));
            if result.status != "ok" {
                return Err(result.error.clone().unwrap_or_else(|| format!("marking ended {}", result.status)));
            }
            Ok(())
        })();
        let _ = std::fs::remove_file(&file);
        marked
    }

    /// When a target that failed may try again: doubling, up to five minutes.
    fn backed_off(st: &state::TargetState) -> bool {
        if st.failures == 0 {
            return false;
        }
        let wait = Duration::from_secs((1u64 << st.failures.min(8)).min(300));
        st.error_at
            .as_deref()
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .map(|t| chrono::Utc::now() - t.with_timezone(&chrono::Utc) < chrono::Duration::from_std(wait).unwrap_or_default())
            .unwrap_or(false)
    }

    /// One pass: capture, then every target. A source that cannot be read does
    /// not stop the targets catching up on what was already stored, and one
    /// target failing does not hold up the others.
    pub fn cycle(&mut self) -> CycleReport {
        let began = now_rfc3339();
        let mut report = CycleReport::default();
        // Every error below is scrubbed where it is caught: from here it goes
        // to the status, the events and whoever asked.
        if let Err(e) = self.reload_definition_if_changed() {
            report.capture_error = Some(self.task.scrub(&e));
            return report;
        }
        if let Err(e) = self.check_site() {
            report.capture_error = Some(self.task.scrub(&e));
            return report;
        }
        if let Err(e) = self.take_reloads() {
            report.capture_error = Some(self.task.scrub(&e));
        }
        if self.site.is_none() {
            self.beat("capturing", None, None);
            match self.capture() {
                Ok(Some(m)) => report.stored = Some((m.seq, m.changes())),
                Ok(None) => {}
                Err(e) => {
                    self.prepared = false;
                    report.capture_error = Some(self.task.scrub(&e));
                }
            }
            if let Err(e) = self.share() {
                report.store_error = Some(self.task.scrub(&e));
            }
        } else {
            self.beat("following", None, None);
            if let Err(e) = self.follow() {
                self.prepared = false;
                self.upstream = None;
                report.capture_error = Some(self.task.scrub(&e));
            }
        }
        for target in self.task.targets.clone() {
            // At another site, nothing is applied until the site that reads
            // the source has said where its batches stand.
            if !self.applies(&target) || (self.site.is_some() && self.upstream.is_none()) {
                continue;
            }
            let mut st = state::read_target(&self.workspace, &self.name, &target.name);
            if Self::backed_off(&st) {
                continue;
            }
            if let Err(e) = self.apply_target(&target, &mut report) {
                let e = self.task.scrub(&e);
                st = state::read_target(&self.workspace, &self.name, &target.name);
                let repeated = st.error.as_deref() == Some(e.as_str());
                st.failures = st.failures.saturating_add(1);
                st.error = Some(e.clone());
                st.error_at = Some(now_rfc3339());
                let _ = state::write_target(&self.workspace, &self.name, &target.name, &st);
                if !repeated {
                    self.event("error", &format!("{}: {e}", target.name));
                }
                report.target_errors.push((target.name.clone(), e));
            }
            if let Err(e) = self.report_progress(&target) {
                also(&mut report.store_error, self.task.scrub(&e));
            }
        }
        if let Err(e) = self.take_repairs(&mut report) {
            also(&mut report.capture_error, self.task.scrub(&e));
        }
        // A batch goes from here once every target here has it and, where
        // the source is read, once it is in the store too.
        let applied_here = self
            .task
            .targets
            .iter()
            .filter(|t| self.applies(t))
            .map(|t| state::read_target(&self.workspace, &self.name, &t.name).applied_seq);
        let put = (self.site.is_none() && self.task.store.is_some())
            .then(|| state::read_capture(&self.workspace, &self.name).shared.map_or(0, |s| s.put_seq));
        let floor = applied_here.chain(put).min().unwrap_or(0);
        store::prune(&self.workspace, &self.name, floor, self.task.options.retain_hours);
        if let Err(e) = self.tend() {
            also(&mut report.store_error, self.task.scrub(&e));
        }
        // Nothing left to do anywhere here: every change made before this
        // pass began is on each target, which is what a verify waits for.
        let all_applied =
            self.task.targets.iter().filter(|t| self.applies(t)).all(|t| report.applied.iter().any(|a| a.0 == t.name));
        if all_applied && !report.did_work() && report.errors().is_empty() {
            self.caught_up_since = Some(began);
        }
        report
    }

    /// Run until stopped: by the flag, or by a stop asked for in the control
    /// file, or after `max_cycles` passes. Holds the task for its whole life,
    /// so a second runner of the same task is refused.
    pub fn run(&mut self, max_cycles: Option<u64>, stop: Arc<AtomicBool>) -> Result<u64, String> {
        let _held = state::claim(&self.workspace, &self.name)?;
        state::update_control(&self.workspace, &self.name, &self.actor, |c| c.desired = Desired::Running)?;
        store::clean_partial(&self.workspace, &self.name);
        self.started_at = now_rfc3339();
        self.event("start", &format!("started (process {})", std::process::id()));
        let mut cycles = 0u64;
        let mut failures = 0u32;
        let mut last_error: Option<String> = None;
        let wants_stop = |ws: &Path, name: &str| {
            stop.load(Ordering::Relaxed) || state::read_control(ws, name).desired == Desired::Stopped
        };
        while !wants_stop(&self.workspace, &self.name) {
            let report = self.cycle();
            cycles += 1;
            let errors = report.errors();
            let pause = if errors.is_empty() {
                failures = 0;
                if last_error.take().is_some() {
                    self.event("recovered", "running normally again");
                }
                let phase = if report.did_work() { "running" } else { "idle" };
                self.beat(phase, Some(summary(&report)), None);
                if report.did_work() {
                    Duration::ZERO
                } else {
                    Duration::from_millis(self.task.options.idle_ms)
                }
            } else {
                // The store out of reach holds up only the other sites: this
                // one goes on at its own pace.
                let held = report.capture_error.is_some() || !report.target_errors.is_empty();
                failures = if held { failures.saturating_add(1) } else { 0 };
                let joined = errors.join("; ");
                if (report.capture_error.is_some() || report.store_error.is_some()) && last_error.as_deref() != Some(joined.as_str()) {
                    self.event("error", &joined);
                }
                last_error = Some(joined.clone());
                let phase = if held { "waiting" } else if report.did_work() { "running" } else { "idle" };
                self.beat(phase, Some(summary(&report)), Some(joined));
                match held {
                    true => Duration::from_secs((1u64 << failures.min(8)).min(300)),
                    false if report.did_work() => Duration::ZERO,
                    false => Duration::from_millis(self.task.options.idle_ms),
                }
            };
            if max_cycles.is_some_and(|m| cycles >= m) {
                break;
            }
            let until = Instant::now() + pause;
            let mut checked = Instant::now();
            while Instant::now() < until {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                if checked.elapsed() >= Duration::from_secs(1) {
                    if state::read_control(&self.workspace, &self.name).desired == Desired::Stopped {
                        break;
                    }
                    checked = Instant::now();
                }
                std::thread::sleep(Duration::from_millis(100).min(until.saturating_duration_since(Instant::now())));
            }
        }
        self.beat("stopped", None, None);
        self.event("stop", &format!("stopped after {cycles} pass(es)"));
        Ok(cycles)
    }
}

/// Add an error to one a pass already has.
fn also(slot: &mut Option<String>, e: String) {
    *slot = Some(match slot.take() {
        Some(before) => format!("{before}; {e}"),
        None => e,
    });
}

/// Where a runner runs a task, in words.
pub(super) fn site_words(site: &Option<String>) -> String {
    match site {
        Some(s) => format!("at site {s}"),
        None => "where its source is read".into(),
    }
}

fn summary(r: &CycleReport) -> String {
    let mut parts = Vec::new();
    if let Some((seq, n)) = r.stored {
        parts.push(format!("stored batch {seq} ({n} changes)"));
    }
    for (t, n, last) in &r.applied {
        if *n > 0 {
            parts.push(format!("{t}: applied {n} batch(es) to {last}"));
        }
    }
    for (t, table, rows) in &r.loaded {
        parts.push(format!("{t}: copied {table}{}", counted(*rows)));
    }
    for (t, table, rows) in &r.repaired {
        parts.push(format!("{t}: put right {rows} row(s) of {table}"));
    }
    if parts.is_empty() {
        "no new changes".into()
    } else {
        parts.join("; ")
    }
}

/// Ask a task to stop. A running task stops after the batch in flight.
pub fn request_stop(workspace: &Path, name: &str, by: &str) -> Result<(), String> {
    task::load(workspace, name)?;
    state::update_control(workspace, name, by, |c| c.desired = Desired::Stopped)?;
    state::record_event(workspace, name, "stop-requested", by, "stop requested");
    Ok(())
}

/// Ask for a table to be copied again, on one target or all of them.
pub fn request_reload(workspace: &Path, name: &str, table: &str, target: Option<&str>, by: &str) -> Result<(), String> {
    let t = task::load(workspace, name)?;
    let parsed = TableName::parse(table).ok_or_else(|| format!("'{table}' is not schema.table"))?;
    if !t.tables().contains(&parsed) {
        return Err(format!("{parsed} is not one of this task's tables"));
    }
    if let Some(target) = target {
        let Some(spec) = t.target(target) else {
            return Err(format!("this task has no target named {target}"));
        };
        // Only the runner that applies a target takes its reloads.
        let here = state::read_site(workspace, name).and_then(|s| s.site);
        if spec.site != here {
            return Err(format!("{target} is applied {}: ask for the reload there", site_words(&spec.site)));
        }
    }
    state::update_control(workspace, name, by, |c| {
        c.reload.push(state::ReloadRequest {
            table: parsed.to_string(),
            target: target.map(str::to_string),
            requested_at: now_rfc3339(),
            requested_by: by.to_string(),
        })
    })?;
    state::record_event(workspace, name, "reload-requested", by, &format!("reload of {parsed} requested"));
    Ok(())
}

/// Start again from nothing: forget what was captured and applied, remove the
/// slot, and copy every table afresh on the next run. For a slot that lost its
/// log, or a target that must be rebuilt. Refused while the task runs.
pub fn reset(engine: &DuckdbEngine, workspace: &Path, task: &Task, by: &str) -> Result<Vec<String>, String> {
    reset_unscrubbed(engine, workspace, task, by).map_err(|e| task.scrub(&e))
}

fn reset_unscrubbed(engine: &DuckdbEngine, workspace: &Path, task: &Task, by: &str) -> Result<Vec<String>, String> {
    if state::is_running(workspace, &task.name) {
        return Err(format!("{} is running; stop it first", task.name));
    }
    let mut done = Vec::new();
    let reads = reads_source(workspace, task);
    // Where the source is read, the store is emptied first: the next run
    // begins a new generation, which a store still holding the old one
    // refuses, and every other site starts over from it.
    if let Some(spec) = task.store.as_ref().filter(|_| reads) {
        Bucket::open(spec, &task.name)
            .and_then(|b| b.remove_all())
            .map_err(|e| format!("the store could not be emptied, so nothing was reset: {e}"))?;
        let mut cap = state::read_capture(workspace, &task.name);
        if cap.shared.take().is_some() {
            state::write_capture(workspace, &task.name, &cap)?;
        }
        done.push("emptied its part of the store; every other site copies every table again".into());
    }
    // A MySQL or SQL Server source keeps nothing for the task: the next run
    // reads its changes from where they end, after copying every table again.
    if reads && task.postgres_source() {
        let owns = task.source.publication.as_deref().map(str::trim).unwrap_or("").is_empty();
        let source = Source::new(engine, &task.source.properties, task.slot(), task.publication(), owns)?;
        if source.slot_state()?.is_some() {
            source.drop_all().map(|d| done.extend(d.into_iter().filter(|s| s.contains("slot"))))?;
        }
    }
    let dir = state::runtime_dir(workspace, &task.name);
    let control = state::read_control(workspace, &task.name);
    for f in ["capture.json", "status.json"] {
        let _ = std::fs::remove_file(dir.join(f));
    }
    for t in &task.targets {
        let _ = std::fs::remove_file(state::target_path(workspace, &task.name, &t.name));
    }
    let _ = std::fs::remove_dir_all(store::changes_dir(workspace, &task.name));
    state::update_control(workspace, &task.name, by, |c| *c = state::Control { desired: control.desired, ..Default::default() })?;
    done.push(match reads {
        true => "cleared captured changes and progress; every table is copied again on the next run".into(),
        false => "cleared what this site applied; every table is copied again here on the next run".into(),
    });
    state::record_event(workspace, &task.name, "reset", by, &done.join("; "));
    Ok(done)
}

/// Whether this workspace reads the task's source, which is what lets reset
/// and remove let go of what the task keeps there and in its store. With a
/// store, a workspace that ran the task at another site does not, and one
/// that has not run it since the store was named does only if it captured
/// something before then.
fn reads_source(workspace: &Path, task: &Task) -> bool {
    if task.store.is_none() {
        return true;
    }
    match state::read_site(workspace, &task.name) {
        Some(s) => s.site.is_none(),
        None => state::read_capture(workspace, &task.name) != state::CaptureState::default(),
    }
}

/// Remove a task: its slot and publication at the source, what it kept here,
/// and (unless kept) its definition. Target tables are left as they are.
pub fn remove(engine: &DuckdbEngine, workspace: &Path, task: &Task, keep_definition: bool) -> Result<Vec<String>, String> {
    remove_unscrubbed(engine, workspace, task, keep_definition).map_err(|e| task.scrub(&e))
}

fn remove_unscrubbed(engine: &DuckdbEngine, workspace: &Path, task: &Task, keep_definition: bool) -> Result<Vec<String>, String> {
    if state::is_running(workspace, &task.name) {
        return Err(format!("{} is running; stop it first", task.name));
    }
    let mut done = Vec::new();
    let reads = reads_source(workspace, task);
    if !reads {
        done.push(format!("left the source and the store alone: this workspace does not read the source of {}", task.name));
    }
    if reads && task.postgres_source() {
        let owns = task.source.publication.as_deref().map(str::trim).unwrap_or("").is_empty();
        let source = Source::new(engine, &task.source.properties, task.slot(), task.publication(), owns)?;
        done = source.drop_all()?;
    }
    if let Some(spec) = task.store.as_ref().filter(|_| reads) {
        match Bucket::open(spec, &task.name).and_then(|b| b.remove_all()) {
            Ok(()) => done.push("removed its batches from the store".into()),
            Err(e) => done.push(format!("left its batches in the store, which could not be reached: {e}")),
        }
    }
    // Its row in the table each read commits to; the source being out of
    // reach is no reason to keep the task.
    if reads && task.oracle_source() {
        match oracle::Source::new(&task.source.properties, &task.name).and_then(|s| s.forget()) {
            Ok(d) => done.extend(d),
            Err(e) => done.push(format!("left its row in {} at the source, which could not be reached: {e}", oracle::FLUSH_TABLE)),
        }
    }
    let dir = state::runtime_dir(workspace, &task.name);
    if dir.exists() {
        std::fs::remove_dir_all(&dir).map_err(|e| format!("remove {}: {e}", dir.display()))?;
        done.push("removed its captured changes and progress".into());
    }
    if !keep_definition {
        let def = task::definition_path(workspace, &task.name);
        std::fs::remove_file(&def).map_err(|e| format!("remove {}: {e}", def.display()))?;
        done.push(format!("removed {}", def.display()));
    }
    Ok(done)
}

/// Rows on each side, per table and target, for checking a copy by eye.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Comparison {
    pub target: String,
    pub table: String,
    pub source_rows: Option<u64>,
    pub target_rows: Option<u64>,
    /// Batches captured but not yet applied to this target: counts differ
    /// while there are any.
    pub backlog: u64,
    pub matches: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Count rows at the source and on each target that DuckDB can reach directly.
pub fn compare(engine: &DuckdbEngine, workspace: &Path, task: &Task, only_table: Option<&str>) -> Result<Vec<Comparison>, String> {
    let mut rows = compare_unscrubbed(engine, workspace, task, only_table).map_err(|e| task.scrub(&e))?;
    for c in &mut rows {
        c.note = c.note.as_deref().map(|n| task.scrub(n));
    }
    Ok(rows)
}

fn compare_unscrubbed(engine: &DuckdbEngine, workspace: &Path, task: &Task, only_table: Option<&str>) -> Result<Vec<Comparison>, String> {
    let count: Box<dyn Fn(&TableName) -> Result<u64, String> + '_> = if task.mysql_source() {
        let source = mysql::Source::new(&task.source.properties, &task.name)?;
        Box::new(move |t| source.count(t))
    } else if task.sqlserver_source() {
        let source = sqlserver::Source::new(&task.source.properties)?;
        Box::new(move |t| source.count(t))
    } else if task.oracle_source() {
        let source = oracle::Source::new(&task.source.properties, &task.name)?;
        Box::new(move |t| source.count(t))
    } else {
        let owns = task.source.publication.as_deref().map(str::trim).unwrap_or("").is_empty();
        let source = Source::new(engine, &task.source.properties, task.slot(), task.publication(), owns)?;
        Box::new(move |t| source.count(t))
    };
    let captured = state::read_capture(workspace, &task.name).last_seq;
    // At another site, only its own targets: the others' progress is not
    // kept here.
    let here = state::read_site(workspace, &task.name).and_then(|s| s.site);
    let mut out = Vec::new();
    for table in task.tables() {
        if only_table.is_some_and(|t| TableName::parse(t).as_ref() != Some(&table)) {
            continue;
        }
        let source_rows = count(&table).ok();
        for target in task.targets.iter().filter(|t| here.is_none() || t.site == here) {
            let st = state::read_target(workspace, &task.name, &target.name);
            let (target_rows, note) = match count_target(engine, target, &table) {
                Ok(n) => (Some(n), None),
                Err(e) => (None, Some(e)),
            };
            let backlog = captured.saturating_sub(st.applied_seq);
            let comparable = target.mode == Mode::Mirror;
            out.push(Comparison {
                target: target.name.clone(),
                table: table.to_string(),
                source_rows,
                target_rows,
                backlog,
                matches: comparable && source_rows.is_some() && source_rows == target_rows,
                note: note.or_else(|| (!comparable).then(|| "a history target holds every change, not the same rows".into())),
            });
        }
    }
    Ok(out)
}

/// Whether a batch carries a column the task does not know the type of: one
/// added at the source since its tables were last read. Without reading them
/// again it would be stored, and added to a target, as text.
fn has_new_columns(decoded: &pg::Decoded, shapes: &BTreeMap<TableName, TableShape>) -> bool {
    decoded.tables.iter().any(|(t, c)| {
        let known = shapes.get(t);
        c.columns.iter().any(|col| !known.is_some_and(|s| s.columns.iter().any(|(n, _)| n == col)))
    })
}

/// ` (N rows)` after a copy, or nothing when it could not be counted.
fn counted(rows: Option<u64>) -> String {
    rows.map(|n| format!(" ({n} rows)")).unwrap_or_default()
}

/// How DuckDB reaches a target's copy of `table`: what attaches the target,
/// and the table's name there; for one that keeps deleted rows, its live
/// rows. None for a target it cannot read.
pub(super) fn target_relation(target: &TargetSpec, table: &TableName) -> Result<Option<(String, String)>, String> {
    let Some((attach, from)) = held_relation(target, table)? else { return Ok(None) };
    if target.soft_delete {
        return Ok(Some((attach, format!("(SELECT * FROM {from} WHERE {})", apply::live_sql()))));
    }
    Ok(Some((attach, from)))
}

/// A target's copy of `table` as it is, every row it holds.
fn held_relation(target: &TargetSpec, table: &TableName) -> Result<Option<(String, String)>, String> {
    let (schema, name) = task::target_table(target, table);
    let qi = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let props = serde_json::Value::Object(target.properties.clone());
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    Ok(Some(match target.component_id.as_str() {
        "snk.postgres" | "snk.mysql" => {
            let ext = if target.component_id == "snk.postgres" { ("postgres", 5432) } else { ("mysql", 3306) };
            let attach = crate::plan::db_attach(&props, ext.0, ext.1, true);
            let from = match schema {
                Some(s) => format!("duckle_src.{}.{}", qi(&s), qi(&name)),
                None => format!("duckle_src.{}", qi(&name)),
            };
            (attach, from)
        }
        "snk.duckdb" | "snk.sqlite" => {
            let db = props.get("database").and_then(|v| v.as_str()).ok_or("the target has no database file")?;
            let kind = if target.component_id == "snk.sqlite" { ", TYPE sqlite" } else { "" };
            (format!("ATTACH {} AS t (READ_ONLY{kind}); ", lit(db)), format!("t.{}", qi(&name)))
        }
        // Through the same extension the sink writes with by default.
        "snk.sqlserver" => {
            let attach = crate::plan::mssql_attach(&props);
            if attach.is_empty() {
                return Err("the target has no host".into());
            }
            let from = match schema {
                Some(s) => format!("duckle_dst.{}.{}", qi(&s), qi(&name)),
                None => format!("duckle_dst.{}", qi(&name)),
            };
            (attach, from)
        }
        _ => return Ok(None),
    }))
}

/// Every column a target's copy of `table` has: None where it holds no such
/// table yet, or one DuckDB cannot read. A table that is not there is told
/// apart from a target that cannot be reached, which is an error.
fn held_columns(engine: &DuckdbEngine, target: &TargetSpec, table: &TableName) -> Result<Option<Vec<String>>, String> {
    // A database file not made yet holds nothing; SQLite will not say so.
    let file = target.properties.get("database").and_then(|v| v.as_str());
    if matches!(target.component_id.as_str(), "snk.duckdb" | "snk.sqlite") && file.is_some_and(|f| !Path::new(f).exists()) {
        return Ok(None);
    }
    let Some((attach, from)) = held_relation(target, table)? else { return Ok(None) };
    match engine.run_rows(None, &format!("{attach}DESCRIBE {from};")) {
        Ok(rows) => Ok(Some(
            rows.iter().filter_map(|r| r.get("column_name").and_then(|v| v.as_str()).map(str::to_string)).collect(),
        )),
        Err(e) if e.to_string().contains("does not exist") => Ok(None),
        Err(e) => Err(e.to_string()),
    }
}

/// The columns marking a deleted row that a table with columns `has` lacks,
/// each with what it holds.
fn marks_missing(has: &[String]) -> Vec<String> {
    [(apply::DELETED, "true or false"), (apply::DELETED_AT, "a timestamp")]
        .iter()
        .filter(|(c, _)| !has.iter().any(|h| h.eq_ignore_ascii_case(c)))
        .map(|(c, holds)| format!("{c} ({holds})"))
        .collect()
}

fn needs_marks(target: &TargetSpec, table: &TableName, missing: &[String]) -> String {
    format!(
        "{table} on {} keeps deleted rows, so its table needs column(s) {}; add them to the target table, \
         and the task carries on by itself",
        target.name,
        missing.join(", ")
    )
}

/// Whether a target's copy of `table` lacks the unique index its writes match
/// rows by. PostgreSQL's ON CONFLICT and MySQL's ON DUPLICATE KEY need one on
/// exactly `key`: without it PostgreSQL refuses every write, and MySQL adds a
/// second row for every update. False where the table is not there yet, and
/// on a target that matches rows another way.
fn unique_key_missing(engine: &DuckdbEngine, target: &TargetSpec, table: &TableName, key: &[String]) -> Result<bool, String> {
    let (schema, name) = task::target_table(target, table);
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    // One row for a table with no unique index, none for no table at all.
    let (call, inner) = match target.component_id.as_str() {
        "snk.postgres" => (
            "postgres_query",
            format!(
                "SELECT i.indexrelid::text AS idx, a.attname::text AS col FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisunique AND i.indpred IS NULL AND i.indexprs IS NULL \
                 LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) \
                 WHERE n.nspname = {} AND c.relname = {}",
                schema.as_deref().map(lit).unwrap_or_else(|| "current_schema()".into()),
                lit(&name)
            ),
        ),
        "snk.mysql" => (
            "mysql_query",
            format!(
                "SELECT s.index_name AS idx, s.column_name AS col FROM information_schema.tables t \
                 LEFT JOIN information_schema.statistics s ON s.table_schema = t.table_schema \
                 AND s.table_name = t.table_name AND s.non_unique = 0 AND s.sub_part IS NULL \
                 WHERE t.table_schema = {} AND t.table_name = {}",
                schema.as_deref().map(lit).unwrap_or_else(|| "DATABASE()".into()),
                lit(&name)
            ),
        ),
        _ => return Ok(false),
    };
    let Some((attach, _)) = held_relation(target, table)? else { return Ok(false) };
    let rows = engine
        .run_rows(None, &format!("{attach}SELECT * FROM {call}('duckle_src', {});", lit(&inner)))
        .map_err(|e| e.to_string())?;
    Ok(lacks_unique_key(&rows, key))
}

/// Whether a table has no unique index on exactly `key`, from a row per
/// column of each unique index it has (`idx`, `col`): one row of nulls for a
/// table with none, and no row at all for a table not there, which lacks
/// nothing yet.
fn lacks_unique_key(rows: &[serde_json::Value], key: &[String]) -> bool {
    let mut indexes: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    for r in rows {
        if let (Some(i), Some(c)) = (r["idx"].as_str(), r["col"].as_str()) {
            indexes.entry(i).or_default().push(c.to_ascii_lowercase());
        }
    }
    let mut want: Vec<String> = key.iter().map(|k| k.to_ascii_lowercase()).collect();
    want.sort();
    !rows.is_empty()
        && !indexes.into_values().any(|mut cols| {
            cols.sort();
            cols == want
        })
}

fn needs_unique_key(target: &TargetSpec, table: &TableName, key: &[String]) -> String {
    format!(
        "{table} on {} is written by its key ({}), so its table needs a primary key or a unique index on \
         exactly that; add one to the target table, and the task carries on by itself",
        target.name,
        key.join(", ")
    )
}

/// The columns of `key` a MySQL target's copy of `table` holds as TEXT or
/// BLOB, each with a type MySQL keys whole: it keys those only by a prefix,
/// and a copy makes every string and uuid column TEXT, every binary one
/// BLOB. Nothing on any other target.
fn prefix_keyed(engine: &DuckdbEngine, target: &TargetSpec, table: &TableName, key: &[String]) -> Result<Vec<(String, &'static str)>, String> {
    if target.component_id != "snk.mysql" {
        return Ok(Vec::new());
    }
    let Some((attach, _)) = held_relation(target, table)? else { return Ok(Vec::new()) };
    let (schema, name) = task::target_table(target, table);
    let lit = |s: &str| format!("'{}'", s.replace('\'', "''"));
    let inner = format!(
        "SELECT column_name AS col, data_type AS ty FROM information_schema.columns \
         WHERE table_schema = {} AND table_name = {}",
        schema.as_deref().map(lit).unwrap_or_else(|| "DATABASE()".into()),
        lit(&name)
    );
    let rows = engine
        .run_rows(None, &format!("{attach}SELECT * FROM mysql_query('duckle_src', {});", lit(&inner)))
        .map_err(|e| e.to_string())?;
    let out: Vec<(String, &'static str)> = rows
        .iter()
        .filter_map(|r| {
            let col = r["col"].as_str()?;
            let ty = match r["ty"].as_str()?.to_ascii_lowercase().as_str() {
                "tinytext" | "text" | "mediumtext" | "longtext" => "VARCHAR(255)",
                "tinyblob" | "blob" | "mediumblob" | "longblob" => "VARBINARY(255)",
                _ => return None,
            };
            key.iter().find(|k| k.eq_ignore_ascii_case(col)).map(|k| (k.clone(), ty))
        })
        .collect();
    // Guard against exceeding InnoDB's 3072-byte composite index key limit
    // (utf8mb4 VARCHAR(255) uses up to 255 * 4 = 1020 bytes; VARBINARY(255) = 255).
    let index_bytes: usize = out
        .iter()
        .map(|(_, ty)| if *ty == "VARCHAR(255)" { 255 * 4 } else { 255 })
        .sum();
    if index_bytes > 3072 {
        return Err(format!(
            "{table} on {}: coerced primary key ({}) would require up to {index_bytes} bytes, exceeding InnoDB's 3072-byte index limit",
            target.name,
            out.iter().map(|(c, _)| c.as_str()).collect::<Vec<_>>().join(", ")
        ));
    }
    Ok(out)
}

/// The columns a target's copy of `table` has now; None for a target that
/// cannot be read from here.
fn target_columns(engine: &DuckdbEngine, target: &TargetSpec, table: &TableName) -> Result<Option<Vec<String>>, String> {
    let Some((attach, from)) = held_relation(target, table)? else { return Ok(None) };
    let rows = engine.run_rows(None, &format!("{attach}DESCRIBE {from};")).map_err(|e| e.to_string())?;
    Ok(Some(rows.iter().filter_map(|r| r.get("column_name").and_then(|v| v.as_str()).map(str::to_string)).collect()))
}

fn count_target(engine: &DuckdbEngine, target: &TargetSpec, table: &TableName) -> Result<u64, String> {
    let Some((attach, from)) = target_relation(target, table)? else {
        return Err(format!("counting rows on {} is not available yet; check it with a query on the target", target.component_id));
    };
    let sql = format!("{attach}SELECT count(*)::BIGINT AS n FROM {from};");
    let rows = engine.run_rows(None, &sql).map_err(|e| e.to_string())?;
    rows.first()
        .and_then(|r| r.get("n"))
        .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
        .ok_or_else(|| "no count came back".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Only a unique index on exactly the key counts: one on other columns,
    /// or on part of the key, does not, and a table not there lacks nothing.
    #[test]
    fn a_table_lacks_a_unique_key_unless_one_is_on_exactly_the_key() {
        let key = |k: &[&str]| k.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let index = |idx: &str, cols: &[&str]| cols.iter().map(|c| json!({ "idx": idx, "col": c })).collect::<Vec<_>>();
        assert!(!lacks_unique_key(&[], &key(&["id"])), "no table");
        assert!(lacks_unique_key(&[json!({ "idx": null, "col": null })], &key(&["id"])), "no unique index");
        assert!(lacks_unique_key(&index("u_note", &["note"]), &key(&["id"])), "one on another column");
        assert!(!lacks_unique_key(&index("pk", &["id"]), &key(&["id"])));
        assert!(!lacks_unique_key(&index("PRIMARY", &["ID"]), &key(&["id"])), "names match in any case");
        assert!(!lacks_unique_key(&[index("u_note", &["note"]), index("pk", &["b", "a"])].concat(), &key(&["a", "b"])));
        assert!(lacks_unique_key(&index("u_a", &["a"]), &key(&["a", "b"])), "part of the key");
        assert!(lacks_unique_key(&index("u_abc", &["a", "b", "c"]), &key(&["a", "b"])), "more than the key");
    }

    /// A reload asks every target it reaches for a copy, one that started from
    /// the changes and a history target too, under when it was asked: a history
    /// target names the copy it adds by it. Asked again before the copy is
    /// taken, it is still the one copy, under the first time, so a copy that
    /// stopped part way is tried again under the same ids.
    #[test]
    fn a_reload_asks_every_target_it_reaches_for_one_copy() {
        let ws = tempfile::tempdir().unwrap();
        let def: Task = serde_json::from_value(json!({
            "name": "t1",
            "source": {"componentId": "src.postgres", "properties": {"connectionRef": "pg"}, "tables": ["public.orders"]},
            "targets": [
                {"name": "held", "componentId": "snk.duckdb", "initialLoad": "none", "properties": {"database": "a.duckdb"}},
                {"name": "log", "componentId": "snk.duckdb", "mode": "history", "initialLoad": "none", "properties": {"database": "b.duckdb"}}
            ]
        }))
        .unwrap();
        task::save(ws.path(), &def).unwrap();
        request_reload(ws.path(), "t1", "public.orders", None, "test").unwrap();
        let r = Replicator::new(DuckdbEngine::new("duckdb".into()), ws.path(), "t1", "test", Box::new(|_: &mut Task| Ok(()))).unwrap();
        r.take_reloads().unwrap();
        let asked = |name: &str| {
            let st = state::read_target(ws.path(), "t1", name);
            st.tables.get("public.orders").filter(|p| p.phase == TablePhase::Pending).and_then(|p| p.reload_at.clone())
        };
        let first = asked("log");
        assert!(asked("held").is_some() && first.is_some(), "held {:?}, log {first:?}", asked("held"));
        let said: Vec<String> = state::read_events(ws.path(), "t1", 10).into_iter().filter(|e| e.kind == "reload").map(|e| e.message).collect();
        assert!(said.iter().any(|m| m.contains("queued for a fresh copy")) && !said.iter().any(|m| m.contains("not copied")), "{said:?}");
        std::thread::sleep(std::time::Duration::from_millis(5));
        request_reload(ws.path(), "t1", "public.orders", None, "test").unwrap();
        r.take_reloads().unwrap();
        assert_eq!(asked("log"), first, "asked again before the copy is taken");
    }
}
