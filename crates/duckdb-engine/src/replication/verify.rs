//! Checking a target row by row against its source, and putting right only
//! the rows that differ.
//!
//! A verify reads each table at the source the way its first copy does, and
//! the target's copy through DuckDB, and joins the two on the key. Values are
//! compared as the target holds them: the source's cast to the target's
//! column types, as writing them there casts them, so a narrower column on
//! the target is not taken for rows that differ. A running
//! task keeps changing both, so where rows differ it waits for the runner to
//! catch up and looks again: a row is reported only if it still differs and
//! neither side of it changed in between. A repair is done by the runner,
//! between batches, so no change can land on a row between the repair reading
//! it and writing it.

use super::apply;
use super::cycle::{site_words, target_relation};
use super::state::{self, now_rfc3339, TablePhase};
use super::store::sha256_hex;
use super::task::{self, Mode, TableName, Task, TargetSpec};
use crate::DuckdbEngine;
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How many of the keys that differ a verify shows.
const SAMPLE: usize = 10;

/// How long after a first look the pass that catches the task up must begin
/// for a second look to confirm anything: time for a change made before the
/// first look to reach the log the runner reads. SQL Server's capture job,
/// for one, harvests every five seconds.
const SETTLE: Duration = Duration::from_secs(10);

/// What a verify found for one table on one target.
#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Verification {
    pub target: String,
    pub table: String,
    pub source_rows: Option<u64>,
    pub target_rows: Option<u64>,
    /// Rows the source has and the target does not.
    pub missing: u64,
    /// Rows the target has and the source does not, or has more than once.
    pub extra: u64,
    /// Rows on both whose values differ.
    pub different: u64,
    /// Rows that differed while a change to them was still on its way.
    pub changing: u64,
    /// Some of the keys that differ, and how.
    pub sample: Vec<String>,
    /// The differences were seen twice, with the task caught up in between.
    /// False when that could not be done; then some may be changes on their
    /// way.
    pub confirmed: bool,
    pub matches: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Where the keys a verify found different on a target are kept, for a repair.
pub(crate) fn differences_path(workspace: &Path, task: &str, target: &str, table: &TableName) -> PathBuf {
    let id = sha256_hex(format!("{target}\n{table}").as_bytes());
    state::runtime_dir(workspace, task).join("verify").join(format!("{}.parquet", &id[..24]))
}

/// A column compared: its name at the source, its name on the target, and
/// the target's type for it, which the source's values are cast to.
#[derive(Debug, Clone)]
struct Compared {
    name: String,
    target: String,
    ty: String,
}

fn q(s: &str) -> String {
    crate::plan::quote_ident(s)
}

fn lit(p: &Path) -> String {
    format!("'{}'", p.display().to_string().replace('\\', "/").replace('\'', "''"))
}

fn number(row: &JsonValue, field: &str) -> Option<u64> {
    let v = row.get(field)?;
    v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

/// One look at a table on a target: the target's copy read into `copy`;
/// every key that differs written to `diff`, with how it differs and a hash
/// of each side's row; and both sides' row counts.
fn look_sql(attach: &str, from: &str, source: &Path, copy: &Path, diff: &Path, key: &[String], columns: &[Compared]) -> String {
    let read: Vec<String> = columns.iter().map(|c| format!("{} AS {}", q(&c.target), q(&c.name))).collect();
    let cast: Vec<String> = columns.iter().map(|c| format!("TRY_CAST({0} AS {1}) AS {0}", q(&c.name), c.ty)).collect();
    let keys: Vec<String> = key.iter().map(|k| q(k)).collect();
    let keys = keys.join(", ");
    let names: Vec<String> = columns.iter().map(|c| q(&c.name)).collect();
    let side = |s: &str| names.iter().map(|n| format!("{s}.{n}")).collect::<Vec<_>>().join(", ");
    let pick: Vec<String> = key.iter().map(|k| format!("COALESCE(s.{0}, t.{0}) AS {0}", q(k))).collect();
    let on: Vec<String> = key.iter().map(|k| format!("s.{0} = t.{0}", q(k))).collect();
    let mut differs = vec!["s._duckle_in IS NULL".to_string(), "t._duckle_in IS NULL".into(), "t._duckle_n > 1".into()];
    differs.extend(columns.iter().filter(|c| !key.contains(&c.name)).map(|c| format!("s.{0} IS DISTINCT FROM t.{0}", q(&c.name))));
    let (source, copy, diff) = (lit(source), lit(copy), lit(diff));
    format!(
        "{attach}COPY (SELECT {read} FROM {from}) TO {copy} (FORMAT parquet);\n\
         COPY (WITH s AS (SELECT {cast}, true AS _duckle_in FROM read_parquet({source})), \
         t AS (SELECT {t_cols}, true AS _duckle_in, count(*) OVER (PARTITION BY {keys}) AS _duckle_n, \
         sum(hash({t_cols})) OVER (PARTITION BY {keys}) AS _duckle_h FROM read_parquet({copy}) \
         QUALIFY row_number() OVER (PARTITION BY {keys}) = 1) \
         SELECT {pick}, CASE WHEN s._duckle_in IS NULL OR t._duckle_n > 1 THEN 'extra' \
         WHEN t._duckle_in IS NULL THEN 'missing' ELSE 'different' END AS _duckle_diff, \
         CASE WHEN s._duckle_in THEN hash({s_side}) END AS _duckle_source, t._duckle_h AS _duckle_target \
         FROM s FULL OUTER JOIN t ON {on} WHERE {differs}) TO {diff} (FORMAT parquet);\n\
         SELECT (SELECT count(*) FROM read_parquet({source}))::BIGINT AS source_rows, \
         (SELECT count(*) FROM read_parquet({copy}))::BIGINT AS target_rows;",
        read = read.join(", "),
        cast = cast.join(", "),
        t_cols = names.join(", "),
        pick = pick.join(", "),
        s_side = side("s"),
        on = on.join(" AND "),
        differs = differs.join(" OR "),
    )
}

/// The keys two looks both found different, with neither side's row changed
/// between them, written to `out`; and how many keys either look found.
fn confirm_sql(first: &Path, second: &Path, out: &Path, key: &[String]) -> String {
    let keys: Vec<String> = key.iter().map(|k| q(k)).collect();
    let on: Vec<String> = key.iter().map(|k| format!("a.{0} IS NOT DISTINCT FROM b.{0}", q(k))).collect();
    let (first, second, out) = (lit(first), lit(second), lit(out));
    format!(
        "COPY (SELECT b.* FROM read_parquet({first}) a JOIN read_parquet({second}) b ON {on} \
         AND a._duckle_source IS NOT DISTINCT FROM b._duckle_source \
         AND a._duckle_target IS NOT DISTINCT FROM b._duckle_target) TO {out} (FORMAT parquet);\n\
         SELECT count(*)::BIGINT AS seen FROM (SELECT {keys} FROM read_parquet({first}) \
         UNION SELECT {keys} FROM read_parquet({second}));",
        on = on.join(" AND "),
        keys = keys.join(", "),
    )
}

/// How many keys in a differences file differ in each way, and the first
/// few of them in key order.
fn summary_sql(diff: &Path, key: &[String]) -> String {
    let text: Vec<String> = key.iter().map(|k| format!("coalesce(CAST({} AS VARCHAR), 'NULL')", q(k))).collect();
    let text = if text.len() == 1 { text[0].clone() } else { format!("'(' || concat_ws(', ', {}) || ')'", text.join(", ")) };
    let keys: Vec<String> = key.iter().map(|k| q(k)).collect();
    format!(
        "SELECT count(*) FILTER (WHERE _duckle_diff = 'missing')::BIGINT AS missing, \
         count(*) FILTER (WHERE _duckle_diff = 'extra')::BIGINT AS extra, \
         count(*) FILTER (WHERE _duckle_diff = 'different')::BIGINT AS different, \
         to_json(coalesce(list({text} || ': ' || _duckle_diff ORDER BY {keys}), [])[1:{SAMPLE}]) AS sample \
         FROM read_parquet({});",
        lit(diff),
        keys = keys.join(", "),
    )
}

/// How many keys differ in each way.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Kinds {
    pub missing: u64,
    pub extra: u64,
    pub different: u64,
    pub sample: Vec<String>,
}

impl Kinds {
    pub fn total(&self) -> u64 {
        self.missing + self.extra + self.different
    }
}

pub(crate) fn kinds(engine: &DuckdbEngine, diff: &Path, key: &[String]) -> Result<Kinds, String> {
    let rows = engine.run_last_rows(None, &summary_sql(diff, key)).map_err(|e| e.to_string())?;
    let row = rows.first().ok_or("the differences could not be counted")?;
    let sample = match row.get("sample") {
        Some(JsonValue::String(s)) => serde_json::from_str(s).unwrap_or_default(),
        Some(v) => serde_json::from_value(v.clone()).unwrap_or_default(),
        None => Vec::new(),
    };
    Ok(Kinds {
        missing: number(row, "missing").unwrap_or(0),
        extra: number(row, "extra").unwrap_or(0),
        different: number(row, "different").unwrap_or(0),
        sample,
    })
}

/// The rows each side had in one look.
#[derive(Debug, Clone, Copy, Default)]
struct Counted {
    source: u64,
    target: u64,
}

#[allow(clippy::too_many_arguments)]
fn look(
    engine: &DuckdbEngine,
    attach: &str,
    from: &str,
    source: &Path,
    copy: &Path,
    diff: &Path,
    key: &[String],
    columns: &[Compared],
) -> Result<Counted, String> {
    let rows = engine.run_last_rows(None, &look_sql(attach, from, source, copy, diff, key, columns)).map_err(|e| e.to_string())?;
    let _ = std::fs::remove_file(copy);
    let row = rows.first().ok_or("the rows could not be counted")?;
    Ok(Counted {
        source: number(row, "source_rows").ok_or("the source's rows could not be counted")?,
        target: number(row, "target_rows").ok_or("the target's rows could not be counted")?,
    })
}

/// The columns to compare: those replication keeps that the source's copy
/// has, each matched to the target's column of that name (in any case) and
/// its type there, and the kept ones the target lacks.
fn compared(kept: &[(String, String)], dumped: &[(String, String)], on_target: &[(String, String)]) -> (Vec<Compared>, Vec<String>) {
    let mut out = Vec::new();
    let mut lacking = Vec::new();
    for (name, _) in kept.iter().filter(|(n, _)| dumped.iter().any(|(d, _)| d == n)) {
        let target =
            on_target.iter().find(|(t, _)| t == name).or_else(|| on_target.iter().find(|(t, _)| t.eq_ignore_ascii_case(name)));
        match target {
            Some((t, ty)) => out.push(Compared { name: name.clone(), target: t.clone(), ty: ty.clone() }),
            None => lacking.push(name.clone()),
        }
    }
    (out, lacking)
}

fn describe(engine: &DuckdbEngine, sql: &str) -> Result<Vec<(String, String)>, String> {
    let rows = engine.run_last_rows(None, sql).map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .filter_map(|r| {
            let name = r.get("column_name")?.as_str()?.to_string();
            let ty = r.get("column_type")?.as_str()?.to_string();
            Some((name, ty))
        })
        .collect())
}

/// Removes what a verify wrote along the way, however it ends.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One table on one target, being verified.
struct Pair {
    target: TargetSpec,
    table: TableName,
    /// The table's place in the task, which names its files.
    index: usize,
    key: Vec<String>,
    attach: String,
    from: String,
    columns: Vec<Compared>,
    /// The target lacks these kept columns.
    lacking: Vec<String>,
    first: PathBuf,
    counted: Counted,
    differs: bool,
}

/// Compare the rows of each table on each target here with the source's,
/// by key. Where rows differ and the task runs here, wait up to `wait` for
/// it to catch up and look again, and report only what is still different.
/// The keys that differ are kept for a repair.
pub fn verify(
    engine: &DuckdbEngine,
    workspace: &Path,
    task: &Task,
    only_table: Option<&str>,
    only_target: Option<&str>,
    wait: Duration,
) -> Result<Vec<Verification>, String> {
    let mut out = verify_unscrubbed(engine, workspace, task, only_table, only_target, wait).map_err(|e| task.scrub(&e))?;
    for v in &mut out {
        v.note = v.note.as_deref().map(|n| task.scrub(n));
    }
    Ok(out)
}

fn verify_unscrubbed(
    engine: &DuckdbEngine,
    workspace: &Path,
    task: &Task,
    only_table: Option<&str>,
    only_target: Option<&str>,
    wait: Duration,
) -> Result<Vec<Verification>, String> {
    let engine = engine.clone().without_previews();
    let here = state::read_site(workspace, &task.name).and_then(|s| s.site);
    if let Some(name) = only_target {
        let spec = task.target(name).ok_or_else(|| format!("this task has no target named {name}"))?;
        if spec.site != here {
            return Err(format!("{name} is applied {}: verify it there", site_words(&spec.site)));
        }
    }
    let only = match only_table {
        Some(t) => {
            let parsed = TableName::parse(t).ok_or_else(|| format!("'{t}' is not schema.table"))?;
            if !task.tables().contains(&parsed) {
                return Err(format!("{parsed} is not one of this task's tables"));
            }
            Some(parsed)
        }
        None => None,
    };
    let targets: Vec<&TargetSpec> =
        task.targets.iter().filter(|t| t.site == here && only_target.map_or(true, |n| n == t.name)).collect();
    let shapes = state::read_capture(workspace, &task.name).tables;
    let scratch = Scratch(state::ensure_runtime_dir(workspace, &task.name)?.join("verify").join(format!(
        "run-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_millis()
    )));
    std::fs::create_dir_all(&scratch.0).map_err(|e| format!("making {}: {e}", scratch.0.display()))?;
    let running = state::is_running(workspace, &task.name);
    let refused = |target: &TargetSpec, table: &TableName, note: String| {
        let _ = std::fs::remove_file(differences_path(workspace, &task.name, &target.name, table));
        Verification { target: target.name.clone(), table: table.to_string(), note: Some(note), ..Default::default() }
    };

    // A first look at each table on each target.
    let mut results = Vec::new();
    let mut pairs: Vec<Pair> = Vec::new();
    for (index, table) in task.tables().into_iter().enumerate() {
        if only.as_ref().is_some_and(|o| *o != table) {
            continue;
        }
        let shape = shapes.get(&table.to_string());
        let mut eligible = Vec::new();
        for target in &targets {
            let phase = state::read_target(workspace, &task.name, &target.name).tables.get(&table.to_string()).map(|p| p.phase);
            let note = if target.mode != Mode::Mirror {
                Some("a history target holds every change, not the same rows".to_string())
            } else if shape.is_none() {
                Some("not read from the source yet: run the task first".into())
            } else if shape.is_some_and(|s| s.key.is_empty()) {
                Some(format!("{table} has no key to match rows on"))
            } else if phase != Some(TablePhase::Ready) {
                Some("not copied to this target yet".into())
            } else {
                match target_relation(target, &table) {
                    Ok(Some(_)) => None,
                    Ok(None) => Some(format!("verifying rows on {} is not available yet", target.component_id)),
                    Err(e) => Some(e),
                }
            };
            match note {
                Some(n) => results.push(refused(target, &table, n)),
                None => eligible.push(*target),
            }
        }
        let Some(shape) = shape.filter(|_| !eligible.is_empty()) else { continue };
        let dump = scratch.0.join(format!("source-{index}.parquet"));
        let dumped = match dump_source(&engine, task, &table, &shape.columns, &dump) {
            Ok(d) => d,
            Err(e) => {
                results.extend(eligible.iter().map(|t| refused(t, &table, format!("reading the source: {e}"))));
                continue;
            }
        };
        for (n, target) in eligible.into_iter().enumerate() {
            let first = scratch.0.join(format!("first-{index}-{n}.parquet"));
            let copy = scratch.0.join(format!("copy-{index}-{n}.parquet"));
            let attempt = (|| -> Result<Pair, String> {
                let (attach, from) = target_relation(target, &table)?.ok_or("the target cannot be read")?;
                let on_target = describe(&engine, &format!("{attach}DESCRIBE {from};"))?;
                let (columns, lacking) = compared(&shape.columns, &dumped, &on_target);
                if let Some(k) = shape.key.iter().find(|k| !columns.iter().any(|c| &c.name == *k)) {
                    return Err(format!("the target has no column {k} to match rows on"));
                }
                let counted = look(&engine, &attach, &from, &dump, &copy, &first, &shape.key, &columns)?;
                let differs = kinds(&engine, &first, &shape.key)?.total() > 0;
                Ok(Pair {
                    target: (*target).clone(),
                    table: table.clone(),
                    index,
                    key: shape.key.clone(),
                    attach,
                    from,
                    columns,
                    lacking,
                    first,
                    counted,
                    differs,
                })
            })();
            match attempt {
                Ok(p) => pairs.push(p),
                Err(e) => results.push(refused(target, &table, e)),
            }
        }
        let _ = std::fs::remove_file(&dump);
    }

    // A second look where the first found rows that differ, once the runner
    // here has finished a pass that began well after the first look and
    // found nothing left to do.
    let mut second: BTreeMap<usize, Result<(PathBuf, Counted), String>> = BTreeMap::new();
    let mut unconfirmed = String::new();
    if pairs.iter().any(|p| p.differs) {
        let after = chrono::Utc::now() + chrono::Duration::from_std(SETTLE).expect("a short time");
        let caught_up = match running {
            false => Err("the task is not running here, so these include changes made at the source that it has not applied yet".into()),
            true => caught_up_after(workspace, &task.name, after, wait),
        };
        match caught_up {
            Err(why) => unconfirmed = why,
            Ok(()) => {
                let mut dumps: BTreeMap<usize, Result<PathBuf, String>> = BTreeMap::new();
                for (i, p) in pairs.iter().enumerate().filter(|(_, p)| p.differs) {
                    let dump = dumps.entry(p.index).or_insert_with(|| {
                        let path = scratch.0.join(format!("source-again-{}.parquet", p.index));
                        let columns = shapes.get(&p.table.to_string()).map(|s| s.columns.clone()).unwrap_or_default();
                        dump_source(&engine, task, &p.table, &columns, &path).map(|_| path)
                    });
                    let outcome = match dump {
                        Err(e) => Err(format!("reading the source again: {e}")),
                        Ok(path) => {
                            let again = scratch.0.join(format!("second-{i}.parquet"));
                            let copy = scratch.0.join(format!("copy-again-{i}.parquet"));
                            look(&engine, &p.attach, &p.from, path, &copy, &again, &p.key, &p.columns).map(|c| (again, c))
                        }
                    };
                    second.insert(i, outcome);
                }
            }
        }
    }

    for (i, p) in pairs.iter().enumerate() {
        let keep = differences_path(workspace, &task.name, &p.target.name, &p.table);
        let mut v = Verification {
            target: p.target.name.clone(),
            table: p.table.to_string(),
            source_rows: Some(p.counted.source),
            target_rows: Some(p.counted.target),
            ..Default::default()
        };
        let mut notes: Vec<String> = Vec::new();
        if !p.lacking.is_empty() {
            notes.push(format!("the target lacks {}, so it was not compared", p.lacking.join(", ")));
        }
        match outcome(&engine, &scratch.0, i, p, second.remove(&i), &unconfirmed, &mut v, &mut notes) {
            Ok(Some(last)) => {
                let kept = std::fs::create_dir_all(keep.parent().expect("a file in a folder")).and_then(|_| std::fs::copy(&last, &keep));
                if let Err(e) = kept {
                    notes.push(format!("the differences could not be kept for a repair: {e}"));
                }
            }
            Ok(None) => {
                let _ = std::fs::remove_file(&keep);
            }
            Err(e) => {
                let _ = std::fs::remove_file(&keep);
                v.confirmed = false;
                notes.push(e);
            }
        }
        v.matches = v.confirmed && v.missing + v.extra + v.different == 0 && p.lacking.is_empty();
        v.note = (!notes.is_empty()).then(|| notes.join("; "));
        results.push(v);
    }
    // In the task's order: by table, then by target.
    let tables: Vec<String> = task.tables().iter().map(|t| t.to_string()).collect();
    results.sort_by_key(|v| {
        (
            tables.iter().position(|t| *t == v.table).unwrap_or(usize::MAX),
            task.targets.iter().position(|t| t.name == v.target).unwrap_or(usize::MAX),
        )
    });
    Ok(results)
}

/// What one pair's looks add up to, filled into `v`: the differences file to
/// keep for a repair, or None when nothing differs.
#[allow(clippy::too_many_arguments)]
fn outcome(
    engine: &DuckdbEngine,
    scratch: &Path,
    i: usize,
    p: &Pair,
    second: Option<Result<(PathBuf, Counted), String>>,
    unconfirmed: &str,
    v: &mut Verification,
    notes: &mut Vec<String>,
) -> Result<Option<PathBuf>, String> {
    if !p.differs {
        v.confirmed = true;
        return Ok(None);
    }
    let (last, seen) = match second {
        None => {
            notes.push(unconfirmed.to_string());
            (p.first.clone(), None)
        }
        Some(looked) => {
            let (again, counted) = looked?;
            v.source_rows = Some(counted.source);
            v.target_rows = Some(counted.target);
            let both = scratch.join(format!("confirmed-{i}.parquet"));
            let rows = engine.run_last_rows(None, &confirm_sql(&p.first, &again, &both, &p.key)).map_err(|e| e.to_string())?;
            let seen = rows.first().and_then(|r| number(r, "seen")).ok_or("the differences could not be counted")?;
            (both, Some(seen))
        }
    };
    let found = kinds(engine, &last, &p.key)?;
    if let Some(seen) = seen {
        v.confirmed = true;
        v.changing = seen.saturating_sub(found.total());
        if v.changing > 0 {
            notes.push(format!("{} row(s) changed while being compared, so are not counted", v.changing));
        }
    }
    v.missing = found.missing;
    v.extra = found.extra;
    v.different = found.different;
    let any = found.total() > 0;
    v.sample = found.sample;
    Ok(any.then_some(last))
}

/// Read a source table into a Parquet file, the way its first copy reads it,
/// and return the file's columns and types.
fn dump_source(engine: &DuckdbEngine, task: &Task, table: &TableName, columns: &[(String, String)], path: &Path) -> Result<Vec<(String, String)>, String> {
    let doc = apply::dump_doc(task, table, columns, path)?;
    let result = engine.execute_pipeline_named(&doc, &format!("replication-{}-verify", task.name));
    if result.status != "ok" {
        return Err(result.error.clone().unwrap_or_else(|| format!("the read ended {}", result.status)));
    }
    describe(engine, &format!("DESCRIBE SELECT * FROM read_parquet({});", lit(path)))
}

/// Wait until the runner here has finished a pass that began at `after` or
/// later and found nothing left to do, so every change made before then has
/// reached its targets. Gives up, saying why, after `wait`.
fn caught_up_after(workspace: &Path, task: &str, after: chrono::DateTime<chrono::Utc>, wait: Duration) -> Result<(), String> {
    let deadline = Instant::now().checked_add(wait);
    loop {
        let beat = state::read_heartbeat(workspace, task);
        let since = beat
            .as_ref()
            .and_then(|b| b.caught_up_since.as_deref())
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .map(|t| t.with_timezone(&chrono::Utc));
        if since.is_some_and(|s| s >= after) {
            return Ok(());
        }
        if !state::is_running(workspace, task) {
            return Err("the task stopped before it caught up, so these may include changes on their way".into());
        }
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(format!(
                "the task did not catch up within {} s, so these may include changes on their way: verify again when it is quieter, or wait longer",
                wait.as_secs()
            ));
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Ask the runner here to put right the rows the last verify found different
/// in `table`, on one target or on each that has some. Returns the targets.
pub fn request_repair(workspace: &Path, name: &str, table: &str, target: Option<&str>, by: &str) -> Result<Vec<String>, String> {
    let t = task::load(workspace, name)?;
    let parsed = TableName::parse(table).ok_or_else(|| format!("'{table}' is not schema.table"))?;
    if !t.tables().contains(&parsed) {
        return Err(format!("{parsed} is not one of this task's tables"));
    }
    let here = state::read_site(workspace, name).and_then(|s| s.site);
    if let Some(target) = target {
        let spec = t.target(target).ok_or_else(|| format!("this task has no target named {target}"))?;
        if spec.site != here {
            return Err(format!("{target} is applied {}: ask for the repair there", site_words(&spec.site)));
        }
    }
    let targets: Vec<String> = t
        .targets
        .iter()
        .filter(|s| s.site == here && target.map_or(true, |n| n == s.name))
        .filter(|s| differences_path(workspace, name, &s.name, &parsed).exists())
        .map(|s| s.name.clone())
        .collect();
    if targets.is_empty() {
        return Err(format!(
            "no rows are known to differ in {parsed}{}: verify it first",
            target.map(|t| format!(" on {t}")).unwrap_or_default()
        ));
    }
    let at = now_rfc3339();
    state::update_control(workspace, name, by, |c| {
        for g in &targets {
            if !c.repair.iter().any(|r| r.table == parsed.to_string() && r.target == *g) {
                c.repair.push(state::RepairRequest {
                    table: parsed.to_string(),
                    target: g.clone(),
                    requested_at: at.clone(),
                    requested_by: by.to_string(),
                });
            }
        }
    })?;
    state::record_event(workspace, name, "repair-requested", by, &format!("repair of {parsed} on {} requested", targets.join(", ")));
    Ok(targets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::process::Command;

    fn duckdb() -> Option<String> {
        std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists())
    }

    /// Run SQL in DuckDB, in a database file or in memory, and return its rows
    /// as `a|b` lines.
    fn run(bin: &str, db: Option<&Path>, sql: &str) -> Vec<String> {
        let db = db.map(|d| d.display().to_string()).unwrap_or_else(|| ":memory:".into());
        let out = Command::new(bin).args([db.as_str(), "-list", "-noheader", "-nullvalue", "NULL", "-c", sql]).output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).lines().map(str::to_string).collect()
    }

    fn path_sql(p: &Path) -> String {
        lit(p)
    }

    fn orders() -> TableName {
        TableName { schema: "public".into(), table: "orders".into() }
    }

    fn duck_target(db: &Path) -> TargetSpec {
        serde_json::from_value(json!({
            "name": "dst", "componentId": "snk.duckdb",
            "properties": {"database": db.display().to_string()}
        }))
        .unwrap()
    }

    /// The source's copy of `public.orders`, as a verify's read writes it.
    fn source(bin: &str, path: &Path, rows: &str) {
        run(
            bin,
            None,
            &format!(
                "COPY (SELECT CAST(id AS INTEGER) AS id, note, CAST(amount AS DECIMAL(10,2)) AS amount, CAST(u AS UUID) AS u, \
                 'kept' AS tag, CAST(2.25 AS DOUBLE) AS score FROM (VALUES {rows}) v(id, note, amount, u)) TO {} (FORMAT parquet)",
                path_sql(path)
            ),
        );
    }

    const KEPT: [(&str, &str); 6] =
        [("id", "integer"), ("note", "text"), ("amount", "numeric"), ("u", "uuid"), ("tag", "text"), ("score", "double precision")];

    fn kept() -> Vec<(String, String)> {
        KEPT.iter().map(|(n, t)| (n.to_string(), t.to_string())).collect()
    }

    /// The first look at the target in `db`, through the functions a verify
    /// uses: what is compared, the look, and its counts.
    fn first_look(engine: &DuckdbEngine, db: &Path, dump: &Path, dir: &Path) -> (Pair, Kinds) {
        let target = duck_target(db);
        let (attach, from) = target_relation(&target, &orders()).unwrap().unwrap();
        let dumped = describe(engine, &format!("DESCRIBE SELECT * FROM read_parquet({});", lit(dump))).unwrap();
        let on_target = describe(engine, &format!("{attach}DESCRIBE {from};")).unwrap();
        let (columns, lacking) = compared(&kept(), &dumped, &on_target);
        let first = dir.join("first.parquet");
        let key = vec!["id".to_string()];
        let counted = look(engine, &attach, &from, dump, &dir.join("copy.parquet"), &first, &key, &columns).unwrap();
        let found = kinds(engine, &first, &key).unwrap();
        let pair = Pair {
            target,
            table: orders(),
            index: 0,
            key,
            attach,
            from,
            columns,
            lacking,
            first,
            counted,
            differs: found.total() > 0,
        };
        (pair, found)
    }

    /// Missing, extra, a key twice and a changed value are each found; values
    /// the target holds in other types, and a column named in another case,
    /// compare equal when they are; a value a narrower column on the target
    /// cannot hold whole compares as the target holds it, as a fresh copy
    /// would write it; a column the target lacks is named.
    #[test]
    fn a_look_finds_each_way_a_row_can_differ() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let dump = dir.path().join("source.parquet");
        let u = "'5f0c0d5e-1b2a-4c3d-8e9f-0a1b2c3d4e5f'";
        source(
            &bin,
            &dump,
            &format!("(1, 'a', 1.50, {u}), (2, 'b', 2.00, {u}), (3, 'c', 3.00, {u}), (4, 'd', 4.00, {u}), (5, 'e', 5.25, {u})"),
        );
        let db = dir.path().join("target.duckdb");
        run(
            &bin,
            Some(&db),
            &format!(
                "CREATE TABLE orders (id BIGINT, \"Note\" VARCHAR, amount VARCHAR, u VARCHAR, score INTEGER); \
                 INSERT INTO orders VALUES (1, 'a', '1.50', {u}, 2), (2, 'B', '2.00', {u}, 2), (4, 'd', '4.00', {u}, 2), \
                 (4, 'd', '4.00', {u}, 2), (5, 'e', '5.25', {u}, 2), (6, 'f', '6.00', {u}, 2);"
            ),
        );
        let engine = DuckdbEngine::new(bin.clone().into());
        let (pair, found) = first_look(&engine, &db, &dump, dir.path());
        assert_eq!((pair.counted.source, pair.counted.target), (5, 6));
        assert_eq!(pair.lacking, vec!["tag".to_string()]);
        assert_eq!(pair.columns.iter().find(|c| c.name == "note").map(|c| c.target.as_str()), Some("Note"));
        assert_eq!((found.missing, found.extra, found.different), (1, 2, 1), "{found:?}");
        assert_eq!(found.sample, vec!["2: different", "3: missing", "4: extra", "6: extra"]);
    }

    /// A second look confirms only a row that still differs with neither
    /// side changed: one whose source row or target row moved on, or that
    /// differed in only one of the looks, is counted as changing.
    #[test]
    fn a_second_look_confirms_only_rows_that_held_still() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let u = "'5f0c0d5e-1b2a-4c3d-8e9f-0a1b2c3d4e5f'";
        let dump = dir.path().join("source.parquet");
        source(&bin, &dump, &format!("(1, 'a', 1, {u}), (2, 'b', 2, {u}), (3, 'c', 3, {u}), (4, 'd', 4, {u})"));
        let db = dir.path().join("target.duckdb");
        run(
            &bin,
            Some(&db),
            &format!(
                "CREATE TABLE orders (id INTEGER, note VARCHAR, amount DECIMAL(10,2), u UUID, score INTEGER); \
                 INSERT INTO orders VALUES (1, 'a', 1, {u}, 2), (2, 'X', 2, {u}, 2), (3, 'Y', 3, {u}, 2), (4, 'W', 4, {u}, 2);"
            ),
        );
        let engine = DuckdbEngine::new(bin.clone().into());
        let (pair, found) = first_look(&engine, &db, &dump, dir.path());
        assert_eq!((found.different, found.sample.len()), (3, 3));

        // Between the looks: the source's row 3 moves on, the target's row 4
        // moves on, and the target's row 1 changes; row 2 holds still on
        // both sides.
        let again = dir.path().join("again.parquet");
        source(&bin, &again, &format!("(1, 'a', 1, {u}), (2, 'b', 2, {u}), (3, 'c2', 3, {u}), (4, 'd', 4, {u})"));
        run(&bin, Some(&db), "UPDATE orders SET note = 'Z' WHERE id = 1; UPDATE orders SET note = 'W2' WHERE id = 4;");
        let second = dir.path().join("second.parquet");
        let counted = look(&engine, &pair.attach, &pair.from, &again, &dir.path().join("copy2.parquet"), &second, &pair.key, &pair.columns)
            .map(|c| (second, c));

        let mut v = Verification::default();
        let mut notes = Vec::new();
        let kept = outcome(&engine, dir.path(), 0, &pair, Some(counted), "unused", &mut v, &mut notes).unwrap();
        assert!(v.confirmed);
        assert_eq!((v.missing, v.extra, v.different, v.changing), (0, 0, 1, 3), "{v:?}");
        assert_eq!(v.sample, vec!["2: different"]);
        assert!(notes.iter().any(|n| n.contains("3 row(s) changed")), "{notes:?}");
        let kept = kept.expect("a row differs, so its key is kept");
        assert_eq!(run(&bin, None, &format!("SELECT id FROM read_parquet({})", lit(&kept))), vec!["2"]);
    }

    /// Without a second look nothing is confirmed, and the reason is given.
    #[test]
    fn one_look_alone_confirms_nothing() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let u = "'5f0c0d5e-1b2a-4c3d-8e9f-0a1b2c3d4e5f'";
        let dump = dir.path().join("source.parquet");
        source(&bin, &dump, &format!("(1, 'a', 1, {u})"));
        let db = dir.path().join("target.duckdb");
        run(
            &bin,
            Some(&db),
            &format!("CREATE TABLE orders (id INTEGER, note VARCHAR, amount DECIMAL(10,2), u UUID, score INTEGER); INSERT INTO orders VALUES (1, 'X', 1, {u}, 2);"),
        );
        let engine = DuckdbEngine::new(bin.clone().into());
        let (pair, _) = first_look(&engine, &db, &dump, dir.path());
        let mut v = Verification::default();
        let mut notes = Vec::new();
        let kept = outcome(&engine, dir.path(), 0, &pair, None, "the task is not running here", &mut v, &mut notes).unwrap();
        assert!(!v.confirmed);
        assert_eq!(v.different, 1);
        assert_eq!(notes, vec!["the task is not running here".to_string()]);
        assert_eq!(kept, Some(pair.first.clone()));
    }

    /// A repair is queued only for a target here with differences kept for
    /// the table, once however often it is asked for; one applied at another
    /// site is refused with where to ask.
    #[test]
    fn a_repair_is_asked_of_the_targets_with_rows_to_put_right() {
        let ws = tempfile::tempdir().unwrap();
        let store = ws.path().join("store").display().to_string();
        let t: Task = serde_json::from_value(json!({
            "name": "t",
            "source": {"componentId": "src.postgres", "properties": {}, "tables": ["public.orders", "public.lines"]},
            "targets": [
                {"name": "near", "componentId": "snk.duckdb", "properties": {"database": "near.duckdb"}},
                {"name": "also", "componentId": "snk.duckdb", "properties": {"database": "also.duckdb"}},
                {"name": "far", "componentId": "snk.duckdb", "properties": {"database": "far.duckdb"}, "site": "eu"}
            ],
            "store": {"url": store}
        }))
        .unwrap();
        task::save(ws.path(), &t).unwrap();
        let kept = differences_path(ws.path(), "t", "near", &orders());
        std::fs::create_dir_all(kept.parent().unwrap()).unwrap();
        std::fs::write(&kept, b"keys").unwrap();

        assert_eq!(request_repair(ws.path(), "t", "public.orders", None, "alice").unwrap(), vec!["near".to_string()]);
        request_repair(ws.path(), "t", "public.orders", Some("near"), "bob").unwrap();
        let queued = state::read_control(ws.path(), "t").repair;
        assert_eq!(queued.len(), 1, "asked twice, queued once: {queued:?}");
        assert_eq!((queued[0].table.as_str(), queued[0].target.as_str(), queued[0].requested_by.as_str()), ("public.orders", "near", "alice"));

        let none = request_repair(ws.path(), "t", "public.lines", None, "alice").unwrap_err();
        assert!(none.contains("verify it first"), "{none}");
        let other = request_repair(ws.path(), "t", "public.orders", Some("also"), "alice").unwrap_err();
        assert!(other.contains("on also: verify it first"), "{other}");
        let far = request_repair(ws.path(), "t", "public.orders", Some("far"), "alice").unwrap_err();
        assert!(far.contains("applied at site eu"), "{far}");
        let unknown = request_repair(ws.path(), "t", "public.nope", None, "alice").unwrap_err();
        assert!(unknown.contains("not one of this task's tables"), "{unknown}");
    }

    /// A key of several columns is shown whole, in brackets.
    #[test]
    fn a_key_of_several_columns_is_shown_whole() {
        let Some(bin) = duckdb() else { return eprintln!("skipping: DUCKLE_DUCKDB_BIN") };
        let dir = tempfile::tempdir().unwrap();
        let diff = dir.path().join("d.parquet");
        run(
            &bin,
            None,
            &format!(
                "COPY (SELECT * FROM (VALUES (2, 'b', 'extra'), (1, NULL, 'missing')) v(a, b, _duckle_diff)) TO {} (FORMAT parquet)",
                lit(&diff)
            ),
        );
        let engine = DuckdbEngine::new(bin.into());
        let found = kinds(&engine, &diff, &["a".to_string(), "b".to_string()]).unwrap();
        assert_eq!(found.sample, vec!["(1, NULL): missing", "(2, b): extra"]);
        assert_eq!((found.missing, found.extra, found.different), (1, 1, 0));
    }
}
