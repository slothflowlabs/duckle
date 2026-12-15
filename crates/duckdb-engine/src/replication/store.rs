//! The change store: every batch capture reads, kept until each target has
//! applied it. One folder per batch, `changes/<seq>/`, with a Parquet file per
//! table and a manifest naming each file's SHA-256.
//!
//! A batch is written into a folder of its own and renamed into place only
//! when complete, so a batch that exists is whole. A file whose digest no
//! longer matches is refused rather than applied.

use super::pg::{Counts, Decoded, META};
use super::state::{now_rfc3339, runtime_dir, TableShape};
use super::task::TableName;
use crate::DuckdbEngine;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// The manifest's own format, so a later Duckle can tell an older batch.
pub const FORMAT: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub format: u32,
    pub task: String,
    pub seq: u64,
    /// The commit that ends this batch: capture resumes after it.
    pub end_lsn: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_commit_ts: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_commit_ts: Option<String>,
    pub created_at: String,
    pub tables: Vec<ManifestTable>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ManifestTable {
    /// `schema.table` at the source.
    pub table: String,
    /// The file, inside the batch's folder.
    pub file: String,
    pub rows: u64,
    pub sha256: String,
    /// Every column a change carried, with the type the source declares.
    pub columns: Vec<(String, String)>,
    pub key: Vec<String>,
    pub counts: Counts,
}

impl Manifest {
    pub fn changes(&self) -> u64 {
        self.tables.iter().map(|t| t.counts.total()).sum()
    }
}

pub fn changes_dir(workspace: &Path, task: &str) -> PathBuf {
    runtime_dir(workspace, task).join("changes")
}

pub fn batch_dir(workspace: &Path, task: &str, seq: u64) -> PathBuf {
    changes_dir(workspace, task).join(format!("{seq:012}"))
}

/// Every complete batch, oldest first.
pub fn list(workspace: &Path, task: &str) -> Vec<u64> {
    let mut seqs: Vec<u64> = std::fs::read_dir(changes_dir(workspace, task))
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter(|e| e.path().join("manifest.json").is_file())
                .filter_map(|e| e.file_name().to_str()?.parse::<u64>().ok())
                .collect()
        })
        .unwrap_or_default();
    seqs.sort_unstable();
    seqs
}

pub fn read_manifest(workspace: &Path, task: &str, seq: u64) -> Result<Manifest, String> {
    let path = batch_dir(workspace, task, seq).join("manifest.json");
    let text = std::fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let m: Manifest = serde_json::from_str(&text).map_err(|e| format!("{} is not a batch manifest: {e}", path.display()))?;
    if m.format != FORMAT || m.seq != seq || m.task != task {
        return Err(format!("{} does not describe batch {seq} of {task}", path.display()));
    }
    Ok(m)
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

/// Check every file of a batch against its manifest. Changed, missing or
/// extra-long files all fail: a batch is applied exactly as it was stored.
pub fn verify(workspace: &Path, task: &str, m: &Manifest) -> Result<(), String> {
    verify_in(&batch_dir(workspace, task, m.seq), m)
}

/// A file a manifest names, in its batch's folder `dir`. A name that would
/// reach outside the folder is refused.
pub(crate) fn file_in(dir: &Path, seq: u64, file: &str) -> Result<PathBuf, String> {
    if file.contains(['/', '\\']) || file.starts_with('.') {
        return Err(format!("batch {seq} names a file outside its folder: {file}"));
    }
    Ok(dir.join(file))
}

/// `verify`, for a batch whose files are in `dir`.
pub(crate) fn verify_in(dir: &Path, m: &Manifest) -> Result<(), String> {
    for t in &m.tables {
        let path = file_in(dir, m.seq, &t.file)?;
        let bytes = std::fs::read(&path).map_err(|e| format!("batch {}: read {}: {e}", m.seq, path.display()))?;
        let got = sha256_hex(&bytes);
        if got != t.sha256 {
            return Err(format!(
                "batch {} file {} ({}) does not match its manifest: it was changed or damaged after capture, so it is not applied",
                m.seq, t.file, t.table
            ));
        }
    }
    Ok(())
}

/// Remove folders a crash left half-written. Nothing refers to them: a batch
/// counts only once its folder carries the final name.
pub fn clean_partial(workspace: &Path, task: &str) {
    if let Ok(rd) = std::fs::read_dir(changes_dir(workspace, task)) {
        for e in rd.filter_map(|e| e.ok()) {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.contains(".partial") {
                let _ = std::fs::remove_dir_all(e.path());
            }
        }
    }
}

/// The DuckDB expression that types a quoted column's text as the source
/// declares it: (quoted column, declared type).
pub(crate) type Cast<'a> = &'a dyn Fn(&str, &str) -> String;

/// Type the batch's text values as the source declares them and store it.
pub(crate) fn write(
    engine: &DuckdbEngine,
    workspace: &Path,
    task: &str,
    seq: u64,
    decoded: &Decoded,
    shapes: &BTreeMap<TableName, TableShape>,
    cast: Cast<'_>,
) -> Result<Manifest, String> {
    let end_lsn = decoded.end_lsn.clone().ok_or("a batch needs the commit it ends on")?;
    let final_dir = batch_dir(workspace, task, seq);
    if final_dir.exists() {
        return Err(format!("batch {seq} of {task} is already stored"));
    }
    let partial = changes_dir(workspace, task).join(format!("{seq:012}.partial-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&partial);
    std::fs::create_dir_all(&partial).map_err(|e| format!("create {}: {e}", partial.display()))?;
    let result = write_into(engine, &partial, task, seq, &end_lsn, decoded, shapes, cast);
    let manifest = match result {
        Ok(m) => m,
        Err(e) => {
            let _ = std::fs::remove_dir_all(&partial);
            return Err(e);
        }
    };
    std::fs::rename(&partial, &final_dir).map_err(|e| {
        let _ = std::fs::remove_dir_all(&partial);
        format!("store batch {seq}: {e}")
    })?;
    Ok(manifest)
}

fn sql_path(p: &Path) -> String {
    p.display().to_string().replace('\\', "/").replace('\'', "''")
}

#[allow(clippy::too_many_arguments)]
fn write_into(
    engine: &DuckdbEngine,
    dir: &Path,
    task: &str,
    seq: u64,
    end_lsn: &str,
    decoded: &Decoded,
    shapes: &BTreeMap<TableName, TableShape>,
    cast: Cast<'_>,
) -> Result<Manifest, String> {
    let mut script = String::new();
    let mut tables = Vec::new();
    for (i, (name, changes)) in decoded.tables.iter().enumerate() {
        if changes.rows.is_empty() {
            continue;
        }
        let shape = shapes.get(name).cloned().unwrap_or_default();
        let declared = |c: &str| shape.columns.iter().find(|(n, _)| n == c).map(|(_, t)| t.clone());
        let ndjson = dir.join(format!("t{i}.ndjson"));
        std::fs::write(&ndjson, changes.rows.join("\n")).map_err(|e| format!("write {}: {e}", ndjson.display()))?;
        let mut raw: Vec<String> = META.iter().map(|m| m.to_string()).collect();
        raw.extend(changes.columns.iter().cloned());
        let types: Vec<String> = raw.iter().map(|c| format!("'{}': 'VARCHAR'", c.replace('\'', "''"))).collect();
        let mut select = vec![
            "CAST(_duckle_batch AS BIGINT) AS _duckle_batch".to_string(),
            "CAST(_duckle_seq AS BIGINT) AS _duckle_seq".to_string(),
            "_duckle_op".to_string(),
            "_duckle_lsn".to_string(),
            "CAST(_duckle_xid AS BIGINT) AS _duckle_xid".to_string(),
            "CAST(_duckle_commit_ts AS TIMESTAMPTZ) AS _duckle_commit_ts".to_string(),
        ];
        let mut columns = Vec::new();
        for c in &changes.columns {
            let q = crate::plan::quote_ident(c);
            let ty = declared(c).unwrap_or_else(|| "text".to_string());
            select.push(format!("{} AS {q}", cast(&q, &ty)));
            columns.push((c.clone(), ty));
        }
        let file = format!("t{i}.parquet");
        script.push_str(&format!(
            "COPY (SELECT {} FROM read_json('{}', format='newline_delimited', columns={{{}}})) TO '{}' (FORMAT parquet, COMPRESSION zstd);\n",
            select.join(", "),
            sql_path(&ndjson),
            types.join(", "),
            sql_path(&dir.join(&file))
        ));
        tables.push(ManifestTable {
            table: name.to_string(),
            file,
            rows: changes.rows.len() as u64,
            sha256: String::new(),
            columns,
            key: shape.key.clone(),
            counts: changes.counts,
        });
    }
    if !script.is_empty() {
        engine.run(None, &script, false).map_err(|e| format!("store batch {seq}: {e}"))?;
    }
    for t in &mut tables {
        let path = dir.join(&t.file);
        let bytes = std::fs::read(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
        t.sha256 = sha256_hex(&bytes);
        let _ = std::fs::remove_file(dir.join(t.file.replace(".parquet", ".ndjson")));
    }
    let ts = |m: Option<i64>| m.map(crate::connectors::pg_epoch_micros_to_text);
    let manifest = Manifest {
        format: FORMAT,
        task: task.to_string(),
        seq,
        end_lsn: end_lsn.to_string(),
        first_commit_ts: ts(decoded.first_commit_micros),
        last_commit_ts: ts(decoded.last_commit_micros),
        created_at: now_rfc3339(),
        tables,
    };
    let text = serde_json::to_string_pretty(&manifest).map_err(|e| e.to_string())?;
    std::fs::write(dir.join("manifest.json"), format!("{text}\n")).map_err(|e| format!("write manifest: {e}"))?;
    Ok(manifest)
}

/// Delete batches every target has applied and that are older than the
/// retention window. Returns how many went.
pub fn prune(workspace: &Path, task: &str, applied_by_all: u64, retain_hours: u64) -> usize {
    let cutoff = chrono::Utc::now() - chrono::Duration::hours(retain_hours as i64);
    let mut removed = 0;
    for seq in list(workspace, task) {
        if seq > applied_by_all {
            break;
        }
        let old_enough = read_manifest(workspace, task, seq)
            .ok()
            .and_then(|m| chrono::DateTime::parse_from_rfc3339(&m.created_at).ok())
            .map(|t| t.with_timezone(&chrono::Utc) <= cutoff)
            .unwrap_or(true);
        if old_enough && std::fs::remove_dir_all(batch_dir(workspace, task, seq)).is_ok() {
            removed += 1;
        }
    }
    removed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(task: &str, seq: u64) -> Manifest {
        Manifest {
            format: FORMAT,
            task: task.into(),
            seq,
            end_lsn: "0/10".into(),
            first_commit_ts: None,
            last_commit_ts: None,
            created_at: now_rfc3339(),
            tables: vec![],
        }
    }

    fn put(ws: &Path, task: &str, seq: u64, file: &[u8]) -> Manifest {
        let dir = batch_dir(ws, task, seq);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("t0.parquet"), file).unwrap();
        let mut m = manifest(task, seq);
        m.tables.push(ManifestTable {
            table: "public.orders".into(),
            file: "t0.parquet".into(),
            rows: 1,
            sha256: sha256_hex(file),
            columns: vec![],
            key: vec![],
            counts: Counts::default(),
        });
        std::fs::write(dir.join("manifest.json"), serde_json::to_string(&m).unwrap()).unwrap();
        m
    }

    #[test]
    fn a_batch_changed_after_capture_is_refused() {
        let ws = tempfile::tempdir().unwrap();
        let m = put(ws.path(), "t", 1, b"the rows as captured");
        verify(ws.path(), "t", &m).expect("untouched");
        std::fs::write(batch_dir(ws.path(), "t", 1).join("t0.parquet"), b"the rows as altered").unwrap();
        let err = verify(ws.path(), "t", &m).expect_err("altered");
        assert!(err.contains("does not match its manifest"), "{err}");
    }

    #[test]
    fn a_manifest_cannot_point_outside_its_batch() {
        let ws = tempfile::tempdir().unwrap();
        let mut m = put(ws.path(), "t", 1, b"x");
        m.tables[0].file = "../../secrets.env".into();
        assert!(verify(ws.path(), "t", &m).unwrap_err().contains("outside its folder"));
    }

    #[test]
    fn only_whole_batches_are_listed_and_partial_ones_are_cleaned() {
        let ws = tempfile::tempdir().unwrap();
        put(ws.path(), "t", 2, b"b");
        put(ws.path(), "t", 1, b"a");
        let partial = changes_dir(ws.path(), "t").join("000000000003.partial-1");
        std::fs::create_dir_all(&partial).unwrap();
        assert_eq!(list(ws.path(), "t"), vec![1, 2]);
        clean_partial(ws.path(), "t");
        assert!(!partial.exists());
        assert_eq!(read_manifest(ws.path(), "t", 2).unwrap().seq, 2);
        assert!(read_manifest(ws.path(), "other", 2).is_err());
    }

    #[test]
    fn pruning_keeps_what_a_target_has_not_applied() {
        let ws = tempfile::tempdir().unwrap();
        for seq in 1..=3 {
            put(ws.path(), "t", seq, b"x");
        }
        assert_eq!(prune(ws.path(), "t", 2, 0), 2);
        assert_eq!(list(ws.path(), "t"), vec![3]);
        assert_eq!(prune(ws.path(), "t", 3, 24), 0, "inside the retention window");
    }
}
