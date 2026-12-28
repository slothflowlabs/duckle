//! Duckle Replication against a real PostgreSQL.
//!
//! Needs a server with `wal_level=logical` and a role that may create
//! publications and replication slots, through the DUCKLE_PG_HOST / _PORT /
//! _DB / _USER / _PASS the other live Postgres tests read, plus
//! DUCKLE_DUCKDB_BIN. The MySQL and SQL Server target tests also need
//! DUCKLE_MYSQL_* and DUCKLE_MSSQL_*. Without them the tests skip. For a
//! throwaway source:
//!
//!   docker run -d -p 55432:5432 -e POSTGRES_PASSWORD=pw postgres:17-alpine -c wal_level=logical
//!   DUCKLE_PG_HOST=127.0.0.1 DUCKLE_PG_PORT=55432 DUCKLE_PG_PASS=pw
//!
//! Each test owns its tables, task, slot and publication by name and removes
//! them first, so a run that died halfway does not poison the next. They run
//! one at a time: making a slot waits for every open transaction on the
//! server, including another test's.

use duckle_duckdb_engine::replication::{self, state, CycleReport, Replicator, Task};
use duckle_duckdb_engine::DuckdbEngine;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Mutex;

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

struct Live {
    bin: String,
    dsn: String,
    props: Value,
}

fn live() -> Option<Live> {
    let bin = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists())?;
    let host = std::env::var("DUCKLE_PG_HOST").ok().filter(|h| !h.trim().is_empty())?;
    let var = |k: &str, default: &str| std::env::var(k).unwrap_or_else(|_| default.to_string());
    let port: u64 = var("DUCKLE_PG_PORT", "5432").parse().unwrap_or(5432);
    let (db, user, pass) = (var("DUCKLE_PG_DB", "postgres"), var("DUCKLE_PG_USER", "postgres"), var("DUCKLE_PG_PASS", ""));
    Some(Live {
        bin,
        dsn: format!("host={host} port={port} dbname={db} user={user} password={pass}"),
        props: json!({ "host": host, "port": port, "database": db, "user": user, "password": pass }),
    })
}

macro_rules! live_or_skip {
    () => {
        match live() {
            Some(l) => l,
            None => {
                eprintln!("skipping: set DUCKLE_DUCKDB_BIN and DUCKLE_PG_HOST to run");
                return;
            }
        }
    };
}

fn duckdb(bin: &str, script: &str) -> Vec<Value> {
    let out = std::process::Command::new(bin).args([":memory:", "-json", "-c", script]).output().expect("duckdb runs");
    assert!(out.status.success(), "`{script}` failed: {}", String::from_utf8_lossy(&out.stderr));
    let text = String::from_utf8_lossy(&out.stdout);
    serde_json::from_str(text.trim()).unwrap_or_default()
}

fn q(s: &str) -> String {
    s.replace('\'', "''")
}

impl Live {
    /// Statements on the source, each in its own transaction.
    fn exec(&self, statements: &[&str]) {
        for sql in statements {
            duckdb(
                &self.bin,
                &format!(
                    "LOAD postgres; ATTACH '{}' AS pg (TYPE postgres); CALL postgres_execute('pg', '{}');",
                    q(&self.dsn),
                    q(sql)
                ),
            );
        }
    }

    fn rows(&self, sql: &str) -> Vec<Value> {
        duckdb(
            &self.bin,
            &format!(
                "LOAD postgres; ATTACH '{}' AS pg (TYPE postgres, READ_ONLY); SELECT * FROM postgres_query('pg', '{}');",
                q(&self.dsn),
                q(sql)
            ),
        )
    }

    /// Remove what an earlier run of a test left: its slot, publication,
    /// tables and target schema.
    fn reset(&self, task: &str, tables: &[&str]) {
        let slot = format!("duckle_{}", task.replace('-', "_"));
        self.exec(&[
            &format!("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '{slot}'"),
            &format!("DROP PUBLICATION IF EXISTS {slot}"),
            "DROP SCHEMA IF EXISTS rp_replica CASCADE",
        ]);
        for t in tables {
            self.exec(&[&format!("DROP TABLE IF EXISTS {t} CASCADE")]);
        }
    }

    fn engine(&self) -> DuckdbEngine {
        DuckdbEngine::new(self.bin.clone().into())
    }

    fn task(&self, ws: &Path, def: Value) -> Task {
        let mut def = def;
        def["source"]["componentId"] = json!("src.postgres");
        def["source"]["properties"] = self.props.clone();
        let t: Task = serde_json::from_value(def).expect("a task");
        replication::task::save(ws, &t).expect("saved");
        t
    }

    fn replicator(&self, ws: &Path, name: &str) -> Replicator {
        Replicator::new(self.engine(), ws, name, "test", Box::new(|_: &mut Task| Ok(()))).expect("replicator")
    }
}

/// Rows of a DuckDB target table.
fn target(bin: &str, db: &Path, sql: &str) -> Vec<Value> {
    let path = db.to_string_lossy().replace('\\', "/");
    duckdb(bin, &format!("ATTACH '{}' AS d (READ_ONLY); USE d; {sql}", q(&path)))
}

fn ok(r: &CycleReport) {
    assert!(r.errors().is_empty(), "the pass failed: {:?}", r.errors());
}

/// Pass after pass until one finds nothing to do, each one clean.
fn settle(r: &mut Replicator) -> Vec<CycleReport> {
    let mut out = Vec::new();
    for _ in 0..10 {
        let rep = r.cycle();
        ok(&rep);
        let busy = rep.did_work();
        out.push(rep);
        if !busy {
            return out;
        }
    }
    panic!("still busy after 10 passes: {out:?}");
}

fn ids_and_notes(rows: &[Value]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|r| (r["id"].as_i64().unwrap_or(-1), r["note"].as_str().unwrap_or("NULL").to_string()))
        .collect()
}

/// The whole contract on one table: every row copied once, then every insert,
/// update, delete and move to a new key applied in commit order, with typed
/// values, and nothing applied twice.
#[test]
fn a_table_is_copied_then_every_change_is_applied_in_order() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-basic", &["public.rp_basic"]);
    l.exec(&[
        "CREATE TABLE public.rp_basic(id int PRIMARY KEY, note text, amount numeric(10,2), placed timestamptz, ok boolean)",
        "INSERT INTO public.rp_basic VALUES (1, 'one', 1.50, '2026-01-02 03:04:05+00', true), (2, 'two', NULL, NULL, false), (3, 'three', 3, NULL, NULL)",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-basic",
            "source": { "tables": ["public.rp_basic"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-basic");
    let first = settle(&mut r);
    let loaded: Vec<_> = first.iter().flat_map(|c| c.loaded.clone()).collect();
    assert_eq!(loaded, vec![("local".to_string(), "public.rp_basic".to_string(), Some(3))], "{first:?}");
    let all = "SELECT id, note, CAST(amount AS VARCHAR) AS amount, ok FROM rp_basic ORDER BY id";
    assert_eq!(
        ids_and_notes(&target(&l.bin, &db, all)),
        vec![(1, "one".into()), (2, "two".into()), (3, "three".into())]
    );

    l.exec(&[
        "INSERT INTO public.rp_basic VALUES (4, 'four', 4.25, now(), true)",
        "UPDATE public.rp_basic SET note = 'uno', amount = 1.75 WHERE id = 1",
        "DELETE FROM public.rp_basic WHERE id = 2",
        "UPDATE public.rp_basic SET id = 30 WHERE id = 3",
    ]);
    let passes = settle(&mut r);
    assert!(passes[0].stored.is_some(), "the changes were captured: {passes:?}");
    let rows = target(&l.bin, &db, all);
    assert_eq!(
        ids_and_notes(&rows),
        vec![(1, "uno".into()), (4, "four".into()), (30, "three".into())],
        "inserted, updated, deleted, moved: {rows:?}"
    );
    assert_eq!(rows[0]["amount"], json!("1.75"), "numeric arrives as a number: {rows:?}");
    assert_eq!(rows[1]["ok"], json!(true), "boolean arrives as a boolean: {rows:?}");

    let status = replication::status(ws.path(), "rp-basic").unwrap();
    let t = &status.targets[0];
    assert_eq!(t.backlog, 0, "{status:?}");
    assert_eq!(t.applied_seq, status.captured_seq);
    let table = &t.tables[0];
    assert_eq!((table.inserts, table.updates, table.deletes), (1, 2, 1), "{table:?}");

    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "{cmp:?}");
    assert_eq!(cmp[0].source_rows, Some(3));
}

/// A task stopped anywhere loses nothing and applies nothing twice: a new
/// process takes up from what was stored, and a batch applied again - as
/// after a crash between applying and recording it - lands the same rows.
#[test]
fn a_restarted_task_resumes_and_a_repeated_batch_changes_nothing() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-resume", &["public.rp_resume"]);
    l.exec(&[
        "CREATE TABLE public.rp_resume(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_resume VALUES (1, 'a'), (2, 'b')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-resume",
            "source": { "tables": ["public.rp_resume"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    settle(&mut l.replicator(ws.path(), "rp-resume"));

    // Changes while nothing runs are held by the slot, not lost.
    l.exec(&["UPDATE public.rp_resume SET note = 'b2' WHERE id = 2", "INSERT INTO public.rp_resume VALUES (3, 'c')"]);
    settle(&mut l.replicator(ws.path(), "rp-resume"));
    let all = "SELECT id, note FROM rp_resume ORDER BY id";
    let want = vec![(1, "a".to_string()), (2, "b2".to_string()), (3, "c".to_string())];
    assert_eq!(ids_and_notes(&target(&l.bin, &db, all)), want);

    // As if the process died after applying but before recording it.
    let mut st = state::read_target(ws.path(), "rp-resume", "local");
    assert!(st.applied_seq >= 1, "{st:?}");
    st.applied_seq = 0;
    state::write_target(ws.path(), "rp-resume", "local", &st).unwrap();
    let again = settle(&mut l.replicator(ws.path(), "rp-resume"));
    assert!(again[0].applied.iter().any(|a| a.1 > 0), "the batches were applied again: {again:?}");
    assert_eq!(ids_and_notes(&target(&l.bin, &db, all)), want, "and changed nothing");
}

/// A target added once the oldest batches are pruned starts from a copy of
/// every table. What was pruned was committed before that copy, so the copy
/// holds it.
#[test]
fn a_target_added_after_batches_are_pruned_starts_from_a_copy() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-late", &["public.rp_late"]);
    l.exec(&["CREATE TABLE public.rp_late(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_late VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let (first, second) = (ws.path().join("first.duckdb"), ws.path().join("second.duckdb"));
    let duck = |name: &str, db: &Path| json!({ "name": name, "componentId": "snk.duckdb", "properties": { "database": db.to_string_lossy() } });
    let def = |targets: Vec<Value>| {
        json!({ "name": "rp-late", "source": { "tables": ["public.rp_late"] }, "targets": targets, "options": { "retainHours": 0 } })
    };
    l.task(ws.path(), def(vec![duck("first", &first)]));
    settle(&mut l.replicator(ws.path(), "rp-late"));
    l.exec(&["INSERT INTO public.rp_late VALUES (2, 'b')", "UPDATE public.rp_late SET note = 'a2' WHERE id = 1"]);
    settle(&mut l.replicator(ws.path(), "rp-late"));
    assert!(replication::store::list(ws.path(), "rp-late").is_empty(), "every batch was applied, then pruned");

    l.task(ws.path(), def(vec![duck("first", &first), duck("second", &second)]));
    l.exec(&["INSERT INTO public.rp_late VALUES (3, 'c')"]);
    settle(&mut l.replicator(ws.path(), "rp-late"));
    let all = "SELECT id, note FROM rp_late ORDER BY id";
    let want = vec![(1, "a2".to_string()), (2, "b".to_string()), (3, "c".to_string())];
    assert_eq!(ids_and_notes(&target(&l.bin, &first, all)), want);
    assert_eq!(ids_and_notes(&target(&l.bin, &second, all)), want);
}

/// A target whose table holds the rows already (initial load none) is copied
/// nothing, so it needs every change kept since the task started, even when
/// it joins later.
#[test]
fn a_target_holding_the_rows_already_gets_every_change_kept() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-held", &["public.rp_held"]);
    l.exec(&["CREATE TABLE public.rp_held(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_held VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let (first, held) = (ws.path().join("first.duckdb"), ws.path().join("held.duckdb"));
    // The rows as a restore would leave them, before the task started.
    duckdb(
        &l.bin,
        &format!(
            "ATTACH '{}' AS h; CREATE TABLE h.rp_held(id INTEGER PRIMARY KEY, note VARCHAR); INSERT INTO h.rp_held VALUES (1, 'a');",
            q(&held.to_string_lossy().replace('\\', "/"))
        ),
    );
    let first_target = json!({ "name": "first", "componentId": "snk.duckdb", "properties": { "database": first.to_string_lossy() } });
    let def = |targets: Vec<Value>| json!({ "name": "rp-held", "source": { "tables": ["public.rp_held"] }, "targets": targets });
    l.task(ws.path(), def(vec![first_target.clone()]));
    settle(&mut l.replicator(ws.path(), "rp-held"));
    l.exec(&["UPDATE public.rp_held SET note = 'a2' WHERE id = 1", "INSERT INTO public.rp_held VALUES (2, 'b')"]);
    settle(&mut l.replicator(ws.path(), "rp-held"));
    assert!(!replication::store::list(ws.path(), "rp-held").is_empty(), "the batches are kept");

    let held_target = json!({ "name": "held", "componentId": "snk.duckdb", "initialLoad": "none",
                              "properties": { "database": held.to_string_lossy() } });
    l.task(ws.path(), def(vec![first_target, held_target]));
    settle(&mut l.replicator(ws.path(), "rp-held"));
    let all = "SELECT id, note FROM rp_held ORDER BY id";
    assert_eq!(ids_and_notes(&target(&l.bin, &held, all)), vec![(1, "a2".to_string()), (2, "b".to_string())]);
}

/// Files under `dir` whose names end in `suffix`.
fn files_ending(dir: &Path, suffix: &str) -> usize {
    std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| match e.path().is_dir() {
                    true => files_ending(&e.path(), suffix),
                    false => usize::from(e.file_name().to_string_lossy().ends_with(suffix)),
                })
                .sum()
        })
        .unwrap_or(0)
}

/// Two sites and a store they share. Where the source is read, the near
/// target is applied and every batch put in the store; a runner at site eu
/// applies only the far target, from the store. A batch leaves the store once
/// both have it, the reading site shows how far eu got, and a reset where the
/// source is read starts eu over too.
#[test]
fn a_second_site_applies_its_own_target_from_the_store() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-sites", &["public.rp_sites"]);
    l.exec(&["CREATE TABLE public.rp_sites(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_sites VALUES (1, 'a')"]);
    let (here, there, shared) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (near, far) = (here.path().join("near.duckdb"), there.path().join("far.duckdb"));
    let def = json!({
        "name": "rp-sites",
        "source": { "tables": ["public.rp_sites"] },
        "targets": [
            { "name": "near", "componentId": "snk.duckdb", "properties": { "database": near.to_string_lossy() } },
            { "name": "far", "componentId": "snk.duckdb", "site": "eu", "properties": { "database": far.to_string_lossy() } }
        ],
        "store": { "url": shared.path().to_string_lossy() },
        "options": { "retainHours": 0 }
    });
    let task = l.task(here.path(), def.clone());
    l.task(there.path(), def);
    let mut reader = l.replicator(here.path(), "rp-sites");
    let mut eu = l.replicator(there.path(), "rp-sites").at_site(Some("eu".into()));
    settle(&mut reader);
    assert!(!far.exists(), "where the source is read, eu's target is left to eu");
    settle(&mut eu);
    let all = "SELECT id, note FROM rp_sites ORDER BY id";
    assert_eq!(ids_and_notes(&target(&l.bin, &far, all)), vec![(1, "a".to_string())], "eu copied its target");
    assert_eq!(state::read_target(there.path(), "rp-sites", "near"), state::TargetState::default(), "eu left near alone");

    // Its word lost, eu keeps every batch: a reader tending the store
    // before eu says how far it got prunes none of them.
    std::fs::remove_file(shared.path().join("rp-sites/applied/far.json")).unwrap();
    l.exec(&["INSERT INTO public.rp_sites VALUES (2, 'b')", "UPDATE public.rp_sites SET note = 'a2' WHERE id = 1"]);
    let stored = settle(&mut reader);
    assert!(stored.iter().any(|r| r.stored.is_some()), "{stored:?}");
    settle(&mut l.replicator(here.path(), "rp-sites"));
    let applied = settle(&mut eu);
    assert!(applied.iter().any(|r| r.applied.iter().any(|a| a.0 == "far" && a.1 > 0)), "eu applied from the store: {applied:?}");
    let want = vec![(1, "a2".to_string()), (2, "b".to_string())];
    assert_eq!(ids_and_notes(&target(&l.bin, &near, all)), want);
    assert_eq!(ids_and_notes(&target(&l.bin, &far, all)), want);

    // A reader started again tends the store at once: it shows how far eu
    // got, and prunes what both targets have.
    settle(&mut l.replicator(here.path(), "rp-sites"));
    let status = replication::status(here.path(), "rp-sites").unwrap();
    let far_status = status.targets.iter().find(|t| t.name == "far").expect("far is shown where the source is read");
    assert_eq!((far_status.site.as_deref(), far_status.backlog, far_status.error.as_deref()), (Some("eu"), 0, None), "{status:?}");
    assert!(far_status.applied_seq >= 1, "{status:?}");
    let in_store = shared.path().join("rp-sites");
    assert_eq!((files_ending(&in_store, ".parquet"), files_ending(&in_store, "manifest.json")), (0, 0), "both have every batch");
    let at_eu = replication::status(there.path(), "rp-sites").unwrap();
    assert_eq!(at_eu.targets.iter().map(|t| (t.name.as_str(), t.backlog)).collect::<Vec<_>>(), vec![("far", 0)], "{at_eu:?}");

    // A reset where the source is read: eu starts over from the new copy.
    replication::reset(&l.engine(), here.path(), &task, "test").unwrap();
    l.exec(&["INSERT INTO public.rp_sites VALUES (3, 'c')"]);
    settle(&mut l.replicator(here.path(), "rp-sites"));
    settle(&mut eu);
    let want = vec![(1, "a2".to_string()), (2, "b".to_string()), (3, "c".to_string())];
    assert_eq!(ids_and_notes(&target(&l.bin, &far, all)), want);
    let events = state::read_events(there.path(), "rp-sites", 50);
    assert!(events.iter().any(|e| e.kind == "reset" && e.message.contains("began again")), "{events:?}");
}

/// What a site is refused: applying a target the reading site's definition
/// does not name (the store would let go of its batches too early), a site
/// no target has, a site without the store it needs, and a workspace
/// changing site. Removing the task at another site leaves the source and
/// the store alone.
#[test]
fn a_site_out_of_step_with_the_store_is_refused() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-wrong", &["public.rp_wrong"]);
    l.exec(&["CREATE TABLE public.rp_wrong(id int PRIMARY KEY, note text)"]);
    let (here, there, plain, shared) =
        (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let duck = |name: &str, site: Option<&str>, dir: &Path| {
        let mut t = json!({ "name": name, "componentId": "snk.duckdb", "properties": { "database": dir.join(format!("{name}.duckdb")).to_string_lossy() } });
        if let Some(s) = site {
            t["site"] = json!(s);
        }
        t
    };
    let def = |targets: Vec<Value>| {
        json!({ "name": "rp-wrong", "source": { "tables": ["public.rp_wrong"] }, "targets": targets,
                "store": { "url": shared.path().to_string_lossy() } })
    };
    l.task(here.path(), def(vec![duck("near", None, here.path())]));
    settle(&mut l.replicator(here.path(), "rp-wrong"));
    let errors = |r: &mut Replicator| r.cycle().errors();

    l.task(there.path(), def(vec![duck("near", None, here.path()), duck("far", Some("eu"), there.path())]));
    let e = errors(&mut l.replicator(there.path(), "rp-wrong").at_site(Some("eu".into())));
    assert!(e.iter().any(|e| e.contains("does not name far")), "{e:?}");
    let e = errors(&mut l.replicator(there.path(), "rp-wrong").at_site(Some("asia".into())));
    assert!(e.iter().any(|e| e.contains("no target of rp-wrong is applied at site asia")), "{e:?}");
    let e = errors(&mut l.replicator(there.path(), "rp-wrong"));
    assert!(e.iter().any(|e| e.contains("a workspace keeps its site")), "{e:?}");

    let mut alone = def(vec![duck("near", None, plain.path())]);
    alone.as_object_mut().unwrap().remove("store");
    l.task(plain.path(), alone);
    let e = errors(&mut l.replicator(plain.path(), "rp-wrong").at_site(Some("eu".into())));
    assert!(e.iter().any(|e| e.contains("names no store")), "{e:?}");

    // A reload is taken only where its target is applied.
    let e = replication::request_reload(there.path(), "rp-wrong", "public.rp_wrong", Some("near"), "test");
    assert!(e.is_err_and(|e| e.contains("near is applied where its source is read")), "a reload of near at eu");

    let at_eu = replication::task::load(there.path(), "rp-wrong").unwrap();
    let done = replication::remove(&l.engine(), there.path(), &at_eu, true).unwrap();
    assert!(done.iter().any(|d| d.contains("does not read the source")), "{done:?}");
    let slot = l.rows("SELECT slot_name FROM pg_replication_slots WHERE slot_name = 'duckle_rp_wrong'");
    assert_eq!(slot.len(), 1, "the slot is the reading site's: {slot:?}");
    assert!(shared.path().join("rp-wrong").join("capture.json").is_file(), "and so is the store");

    // The store saying another reading of the source put it there: this
    // reader is refused rather than take over.
    let pointer = shared.path().join("rp-wrong").join("capture.json");
    let mut published: Value = serde_json::from_slice(&std::fs::read(&pointer).unwrap()).unwrap();
    published["generation"] = json!("20261214T000000Z-elsewhere");
    std::fs::write(&pointer, serde_json::to_vec(&published).unwrap()).unwrap();
    let refused = l.replicator(here.path(), "rp-wrong").cycle();
    let why = refused.store_error.clone().unwrap_or_default();
    assert!(why.contains("only one site may read it"), "{refused:?}");
    assert!(refused.capture_error.is_none() && refused.target_errors.is_empty(), "{refused:?}");
}

/// A store out of reach holds up only the other sites. Where the source is
/// read, its own target goes on, and every batch is kept until it is in the
/// store; once it can be reached, they go there in order and the other site
/// applies them.
#[test]
fn a_store_out_of_reach_holds_up_only_the_other_sites() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-away", &["public.rp_away"]);
    l.exec(&["CREATE TABLE public.rp_away(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_away VALUES (1, 'a')"]);
    let (here, there, shared) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (near, far) = (here.path().join("near.duckdb"), there.path().join("far.duckdb"));
    let store = shared.path().join("store");
    let def = json!({
        "name": "rp-away",
        "source": { "tables": ["public.rp_away"] },
        "targets": [
            { "name": "near", "componentId": "snk.duckdb", "properties": { "database": near.to_string_lossy() } },
            { "name": "far", "componentId": "snk.duckdb", "site": "eu", "properties": { "database": far.to_string_lossy() } }
        ],
        "store": { "url": store.to_string_lossy() },
        "options": { "retainHours": 0 }
    });
    l.task(here.path(), def.clone());
    l.task(there.path(), def);
    let mut reader = l.replicator(here.path(), "rp-away");
    let mut eu = l.replicator(there.path(), "rp-away").at_site(Some("eu".into()));
    settle(&mut reader);
    settle(&mut eu);

    // A file where the store's folder was: nothing can be put there.
    let away = shared.path().join("store-away");
    std::fs::rename(&store, &away).unwrap();
    std::fs::write(&store, b"not a folder").unwrap();
    l.exec(&["INSERT INTO public.rp_away VALUES (2, 'b')", "UPDATE public.rp_away SET note = 'a2' WHERE id = 1"]);
    let all = "SELECT id, note FROM rp_away ORDER BY id";
    let want = vec![(1, "a2".to_string()), (2, "b".to_string())];
    let mut passes = Vec::new();
    while passes.len() < 10 && ids_and_notes(&target(&l.bin, &near, all)) != want {
        let r = reader.cycle();
        assert!(r.capture_error.is_none() && r.target_errors.is_empty(), "only the store is out of reach: {r:?}");
        passes.push(r);
    }
    assert_eq!(ids_and_notes(&target(&l.bin, &near, all)), want, "near went on: {passes:?}");
    assert!(passes.iter().all(|r| r.store_error.is_some()), "{passes:?}");
    assert!(!replication::store::list(here.path(), "rp-away").is_empty(), "every batch is kept until it is in the store");

    std::fs::remove_file(&store).unwrap();
    std::fs::rename(&away, &store).unwrap();
    settle(&mut reader);
    settle(&mut eu);
    assert_eq!(ids_and_notes(&target(&l.bin, &far, all)), want, "eu applied what was kept");
}

/// A TRUNCATE empties the target table, and rows inserted after it arrive.
#[test]
fn a_truncate_empties_the_target_and_later_rows_arrive() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-trunc", &["public.rp_trunc"]);
    l.exec(&[
        "CREATE TABLE public.rp_trunc(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_trunc VALUES (1, 'a'), (2, 'b')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-trunc",
            "source": { "tables": ["public.rp_trunc"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-trunc");
    settle(&mut r);
    l.exec(&[
        "INSERT INTO public.rp_trunc VALUES (3, 'c')",
        "TRUNCATE public.rp_trunc",
        "INSERT INTO public.rp_trunc VALUES (100, 'after')",
    ]);
    settle(&mut r);
    let all = "SELECT id, note FROM rp_trunc ORDER BY id";
    assert_eq!(ids_and_notes(&target(&l.bin, &db, all)), vec![(100, "after".into())]);
    let st = replication::status(ws.path(), "rp-trunc").unwrap();
    assert_eq!(st.targets[0].tables[0].truncates, 1, "{st:?}");
}

/// A TRUNCATE empties every kind of target even when the run that carries it
/// has no row to write: nothing written after it, or rows written and deleted
/// again before the target applies them. MySQL and SQL Server join when their
/// servers are given.
#[test]
fn a_truncate_with_no_row_after_it_empties_every_target() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-trunc-all", &["public.rp_trunc_all"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_trunc_all(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_trunc_all VALUES (1, 'a'), (2, 'b')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let duck = ws.path().join("copy.duckdb");
    let file = ws.path().join("copy.sqlite");
    let lite = file.to_string_lossy().replace('\\', "/");
    let mut targets = vec![
        json!({ "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "properties": l.props.clone() }),
        json!({ "name": "duck", "componentId": "snk.duckdb", "properties": { "database": duck.to_string_lossy() } }),
        json!({ "name": "lite", "componentId": "snk.sqlite", "properties": { "database": file.to_string_lossy() } }),
    ];
    let mysql = mysql_props();
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "DROP TABLE IF EXISTS rp_trunc_all");
        let schema = my["database"].as_str().unwrap_or("duckle").to_string();
        targets.push(json!({ "name": "my", "componentId": "snk.mysql", "schema": schema, "properties": my.clone() }));
    }
    let mssql = mssql_props();
    if let Some(ms) = &mssql {
        mssql_exec(ms, "DROP TABLE IF EXISTS dbo.rp_trunc_all");
        targets.push(json!({ "name": "ms", "componentId": "snk.sqlserver", "schema": "dbo", "properties": ms.clone() }));
    }
    l.task(ws.path(), json!({ "name": "rp-trunc-all", "source": { "tables": ["public.rp_trunc_all"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-trunc-all");
    settle(&mut r);

    let held = |name: &str| -> Vec<(i64, String)> {
        let sql = |t: &str| format!("SELECT id, note FROM {t} ORDER BY id");
        let rows = match name {
            "pg" => l.rows(&sql("rp_replica.rp_trunc_all")),
            "duck" => target(&l.bin, &duck, &sql("rp_trunc_all")),
            "lite" => duckdb(
                &l.bin,
                &format!("LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite, READ_ONLY); {}", q(&lite), sql("s.rp_trunc_all")),
            ),
            "my" => mysql_rows(&l.bin, mysql.as_ref().unwrap(), &sql("rp_trunc_all")),
            // SQL Server's reader types a result from its rows, so an empty
            // table is read with a row of no id that is then left out.
            _ => mssql_rows(&l, mssql.as_ref().unwrap(), "SELECT id, note FROM dbo.rp_trunc_all UNION ALL SELECT -1, NULL ORDER BY id")
                .into_iter()
                .filter(|r| r["id"] != json!(-1))
                .collect(),
        };
        ids_and_notes(&rows)
    };
    let names: Vec<String> = r.task().targets.iter().map(|t| t.name.clone()).collect();
    let none: Vec<(i64, String)> = Vec::new();
    for n in &names {
        assert_eq!(held(n), vec![(1, "a".to_string()), (2, "b".to_string())], "{n}: the copy");
    }

    l.exec(&["TRUNCATE public.rp_trunc_all"]);
    settle(&mut r);
    for n in &names {
        assert_eq!(held(n), none, "{n}: a truncate and nothing after it");
    }

    l.exec(&["INSERT INTO public.rp_trunc_all VALUES (3, 'c')"]);
    settle(&mut r);
    l.exec(&[
        "TRUNCATE public.rp_trunc_all",
        "INSERT INTO public.rp_trunc_all VALUES (4, 'd')",
        "DELETE FROM public.rp_trunc_all WHERE id = 4",
    ]);
    settle(&mut r);
    for n in &names {
        assert_eq!(held(n), none, "{n}: a truncate whose rows after it were deleted");
    }

    l.exec(&["INSERT INTO public.rp_trunc_all VALUES (5, 'e')"]);
    settle(&mut r);
    for n in &names {
        assert_eq!(held(n), vec![(5, "e".to_string())], "{n}: a row after them");
    }
    let v = replication::verify(&l.engine(), ws.path(), r.task(), None, None, std::time::Duration::from_secs(30)).unwrap();
    assert!(v.iter().all(|v| v.matches), "{v:?}");
}

/// A copy with `initialLoad` `truncate` keeps the target's own table and
/// replaces every row it holds, writing each column by name whatever order the
/// table keeps them in. A reload of a table the source has emptied empties it
/// too. MySQL and SQL Server join when their servers are given.
#[test]
fn a_copy_into_the_targets_own_table_replaces_its_rows_by_name() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-own", &["public.rp_own"]);
    // The target's own table: the key, its columns in another order, and a
    // row of its own.
    let own = "(id int PRIMARY KEY, b varchar(20), a varchar(20))";
    let stale = "(9, 'stale b', 'stale a')";
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_own(id int PRIMARY KEY, a text, b text)",
        "INSERT INTO public.rp_own VALUES (1, 'a1', 'b1'), (2, 'a2', 'b2')",
        &format!("CREATE TABLE rp_replica.rp_own{own}"),
        &format!("INSERT INTO rp_replica.rp_own VALUES {stale}"),
    ]);
    let ws = tempfile::tempdir().unwrap();
    let duck = ws.path().join("copy.duckdb").to_string_lossy().replace('\\', "/");
    let lite = ws.path().join("copy.sqlite").to_string_lossy().replace('\\', "/");
    duckdb(
        &l.bin,
        &format!(
            "ATTACH '{}' AS d; CREATE TABLE d.rp_own{own}; INSERT INTO d.rp_own VALUES {stale}; DETACH d; \
             LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite); CREATE TABLE s.rp_own{own}; INSERT INTO s.rp_own VALUES {stale}; SELECT 1 AS made",
            q(&duck),
            q(&lite)
        ),
    );
    let mut targets = vec![
        json!({ "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "initialLoad": "truncate",
                "properties": l.props.clone() }),
        json!({ "name": "duck", "componentId": "snk.duckdb", "initialLoad": "truncate", "properties": { "database": duck } }),
        json!({ "name": "lite", "componentId": "snk.sqlite", "initialLoad": "truncate", "properties": { "database": lite } }),
    ];
    let mysql = mysql_props();
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "DROP TABLE IF EXISTS rp_own");
        mysql_exec(&l.bin, my, &format!("CREATE TABLE rp_own{own}"));
        mysql_exec(&l.bin, my, &format!("INSERT INTO rp_own VALUES {stale}"));
        let schema = my["database"].as_str().unwrap_or("duckle").to_string();
        targets.push(json!({ "name": "my", "componentId": "snk.mysql", "schema": schema, "initialLoad": "truncate",
                             "properties": my.clone() }));
    }
    let mssql = mssql_props();
    if let Some(ms) = &mssql {
        mssql_exec(ms, "DROP TABLE IF EXISTS dbo.rp_own");
        mssql_exec(ms, &format!("CREATE TABLE dbo.rp_own{own}"));
        mssql_exec(ms, &format!("INSERT INTO dbo.rp_own VALUES {stale}"));
        targets.push(json!({ "name": "ms", "componentId": "snk.sqlserver", "schema": "dbo", "initialLoad": "truncate",
                             "properties": ms.clone() }));
    }
    l.task(ws.path(), json!({ "name": "rp-own", "source": { "tables": ["public.rp_own"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-own");
    settle(&mut r);

    // What each target holds, as id and "a/b".
    let held = |name: &str| -> Vec<(i64, String)> {
        let rows = match name {
            "pg" => l.rows("SELECT id, a || '/' || b AS note FROM rp_replica.rp_own ORDER BY id"),
            "duck" => duckdb(&l.bin, &format!("ATTACH '{}' AS d (READ_ONLY); SELECT id, a || '/' || b AS note FROM d.rp_own ORDER BY id", q(&duck))),
            "lite" => duckdb(
                &l.bin,
                &format!("LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite, READ_ONLY); SELECT id, a || '/' || b AS note FROM s.rp_own ORDER BY id", q(&lite)),
            ),
            "my" => mysql_rows(&l.bin, mysql.as_ref().unwrap(), "SELECT id, CONCAT(a, '/', b) AS note FROM rp_own ORDER BY id"),
            // SQL Server's reader types a result from its rows, so an empty
            // table is read with a row of no id that is then left out.
            _ => mssql_rows(&l, mssql.as_ref().unwrap(), "SELECT id, CONCAT(a, '/', b) AS note FROM dbo.rp_own UNION ALL SELECT -1, NULL ORDER BY id")
                .into_iter()
                .filter(|r| r["id"] != json!(-1))
                .collect(),
        };
        ids_and_notes(&rows)
    };
    let names: Vec<String> = r.task().targets.iter().map(|t| t.name.clone()).collect();
    for n in &names {
        assert_eq!(held(n), vec![(1, "a1/b1".to_string()), (2, "a2/b2".to_string())], "{n}: the copy");
    }

    // The source empties the table; then each target is given a row of its
    // own again, and a reload must take it away.
    l.exec(&["DELETE FROM public.rp_own"]);
    settle(&mut r);
    l.exec(&[&format!("INSERT INTO rp_replica.rp_own VALUES {stale}")]);
    duckdb(
        &l.bin,
        &format!(
            "ATTACH '{}' AS d; INSERT INTO d.rp_own VALUES {stale}; DETACH d; \
             LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite); INSERT INTO s.rp_own VALUES {stale}; SELECT 1 AS made",
            q(&duck),
            q(&lite)
        ),
    );
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, &format!("INSERT INTO rp_own VALUES {stale}"));
    }
    if let Some(ms) = &mssql {
        mssql_exec(ms, &format!("INSERT INTO dbo.rp_own VALUES {stale}"));
    }
    replication::request_reload(ws.path(), "rp-own", "public.rp_own", None, "test").unwrap();
    settle(&mut r);
    let none: Vec<(i64, String)> = Vec::new();
    for n in &names {
        assert_eq!(held(n), none, "{n}: a reload of an empty table");
    }
}

/// A target whose sink adds a copy's rows to the table there, as SQL Server's
/// does with `bulk` off, is emptied by the copy first: a reload leaves one
/// copy rather than a second beside the first, and a reload of a table the
/// source has emptied leaves none.
#[test]
fn a_reload_into_a_sink_that_adds_rows_leaves_one_copy() {
    let l = live_or_skip!();
    let Some(ms) = mssql_props() else {
        eprintln!("skipping: set DUCKLE_MSSQL_HOST to run");
        return;
    };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-adds", &["public.rp_adds"]);
    l.exec(&["CREATE TABLE public.rp_adds(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_adds VALUES (1, 'one'), (2, 'two')"]);
    mssql_exec(&ms, "DROP TABLE IF EXISTS dbo.rp_adds");
    let mut props = ms.clone();
    props["bulk"] = json!(false);
    let ws = tempfile::tempdir().unwrap();
    let target = json!({ "name": "ms", "componentId": "snk.sqlserver", "schema": "dbo", "properties": props });
    l.task(ws.path(), json!({ "name": "rp-adds", "source": { "tables": ["public.rp_adds"] }, "targets": [target] }));
    let mut r = l.replicator(ws.path(), "rp-adds");
    settle(&mut r);
    // SQL Server's reader types a result from its rows, so an empty table is
    // read with a row of no id that is then left out.
    let held = || {
        let rows = mssql_rows(&l, &ms, "SELECT id, note FROM dbo.rp_adds UNION ALL SELECT -1, NULL ORDER BY id");
        ids_and_notes(&rows.into_iter().filter(|r| r["id"] != json!(-1)).collect::<Vec<_>>())
    };
    let both = vec![(1, "one".to_string()), (2, "two".to_string())];
    assert_eq!(held(), both, "the first copy");

    // A row the source never had, then a reload.
    mssql_exec(&ms, "INSERT INTO dbo.rp_adds VALUES (9, 'stale')");
    replication::request_reload(ws.path(), "rp-adds", "public.rp_adds", None, "test").unwrap();
    settle(&mut r);
    assert_eq!(held(), both, "a reload, once");

    // The source empties the table, the target is given a row of its own
    // again, and a reload of the empty table takes it away.
    l.exec(&["DELETE FROM public.rp_adds"]);
    settle(&mut r);
    mssql_exec(&ms, "INSERT INTO dbo.rp_adds VALUES (9, 'stale')");
    replication::request_reload(ws.path(), "rp-adds", "public.rp_adds", None, "test").unwrap();
    settle(&mut r);
    assert_eq!(held(), Vec::<(i64, String)>::new(), "a reload of an empty table");
}

/// A target that held the rows when it started (`initialLoad` `none`) copies
/// nothing then; a reload copies the table into its own table all the same,
/// each column by name, so a row the source never had is gone after one.
/// MySQL and SQL Server join when their servers are given.
#[test]
fn a_reload_copies_into_a_target_that_started_from_the_changes() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-none", &["public.rp_none"]);
    // The target's own table, its columns in another order.
    let own = "(note varchar(20), id int PRIMARY KEY)";
    let rows = "('one', 1), ('two', 2), ('stale', 9)";
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_none(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_none VALUES (1, 'one'), (2, 'two')",
        &format!("CREATE TABLE rp_replica.rp_none{own}"),
        &format!("INSERT INTO rp_replica.rp_none VALUES {rows}"),
    ]);
    let ws = tempfile::tempdir().unwrap();
    let duck = ws.path().join("held.duckdb").to_string_lossy().replace('\\', "/");
    let lite = ws.path().join("held.sqlite").to_string_lossy().replace('\\', "/");
    duckdb(
        &l.bin,
        &format!(
            "ATTACH '{}' AS d; CREATE TABLE d.rp_none{own}; INSERT INTO d.rp_none VALUES {rows}; DETACH d; \
             LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite); CREATE TABLE s.rp_none{own}; INSERT INTO s.rp_none VALUES {rows}; SELECT 1 AS made",
            q(&duck),
            q(&lite)
        ),
    );
    let mut targets = vec![
        json!({ "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "initialLoad": "none", "properties": l.props.clone() }),
        json!({ "name": "duck", "componentId": "snk.duckdb", "initialLoad": "none", "properties": { "database": duck } }),
        json!({ "name": "lite", "componentId": "snk.sqlite", "initialLoad": "none", "properties": { "database": lite } }),
    ];
    let mysql = mysql_props();
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "DROP TABLE IF EXISTS rp_none");
        mysql_exec(&l.bin, my, &format!("CREATE TABLE rp_none{own}"));
        mysql_exec(&l.bin, my, &format!("INSERT INTO rp_none VALUES {rows}"));
        let schema = my["database"].as_str().unwrap_or("duckle").to_string();
        targets.push(json!({ "name": "my", "componentId": "snk.mysql", "schema": schema, "initialLoad": "none", "properties": my.clone() }));
    }
    let mssql = mssql_props();
    if let Some(ms) = &mssql {
        mssql_exec(ms, "DROP TABLE IF EXISTS dbo.rp_none");
        mssql_exec(ms, &format!("CREATE TABLE dbo.rp_none{own}"));
        mssql_exec(ms, &format!("INSERT INTO dbo.rp_none VALUES {rows}"));
        targets.push(json!({ "name": "ms", "componentId": "snk.sqlserver", "schema": "dbo", "initialLoad": "none", "properties": ms.clone() }));
    }
    l.task(ws.path(), json!({ "name": "rp-none", "source": { "tables": ["public.rp_none"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-none");
    settle(&mut r);

    let held = |name: &str| -> Vec<(i64, String)> {
        let sql = "SELECT id, note FROM rp_none ORDER BY id";
        let rows = match name {
            "pg" => l.rows("SELECT id, note FROM rp_replica.rp_none ORDER BY id"),
            "duck" => duckdb(&l.bin, &format!("ATTACH '{}' AS d (READ_ONLY); USE d; {sql}", q(&duck))),
            "lite" => duckdb(&l.bin, &format!("LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite, READ_ONLY); USE s; {sql}", q(&lite))),
            "my" => mysql_rows(&l.bin, mysql.as_ref().unwrap(), sql),
            _ => mssql_rows(&l, mssql.as_ref().unwrap(), "SELECT id, note FROM dbo.rp_none ORDER BY id"),
        };
        ids_and_notes(&rows)
    };
    let names: Vec<String> = r.task().targets.iter().map(|t| t.name.clone()).collect();
    let pair = |id: i64, note: &str| (id, note.to_string());
    for n in &names {
        assert_eq!(held(n), vec![pair(1, "one"), pair(2, "two"), pair(9, "stale")], "{n}: nothing copied at the start");
    }
    replication::request_reload(ws.path(), "rp-none", "public.rp_none", None, "test").unwrap();
    settle(&mut r);
    for n in &names {
        assert_eq!(held(n), vec![pair(1, "one"), pair(2, "two")], "{n}: a reload");
    }
}

/// A PostgreSQL or MySQL target writes each row by a unique key of its table.
/// A table of its own with none on the key, not copied or copied into by a
/// truncate, is told to add one before anything is written to it: PostgreSQL
/// would refuse every write, and MySQL add a second row for every update. The
/// task carries on by itself once the key is there, with nothing lost.
#[test]
fn a_table_of_its_own_with_no_unique_key_is_told_to_add_one() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-ownkey", &["public.rp_ownkey"]);
    l.exec(&[
        "DROP SCHEMA IF EXISTS rp_ownkey_t CASCADE",
        "CREATE SCHEMA rp_replica",
        "CREATE SCHEMA rp_ownkey_t",
        "CREATE TABLE public.rp_ownkey(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_ownkey VALUES (1, 'a')",
        // Each target's own table, the key unique in neither: one has a
        // unique index on another column, and a row of its own.
        "CREATE TABLE rp_replica.rp_ownkey(id int, note text)",
        "INSERT INTO rp_replica.rp_ownkey VALUES (1, 'a')",
        "CREATE TABLE rp_ownkey_t.rp_ownkey(id int, note text UNIQUE)",
        "INSERT INTO rp_ownkey_t.rp_ownkey VALUES (7, 'own')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let mut targets = vec![
        json!({ "name": "none", "componentId": "snk.postgres", "schema": "rp_replica", "initialLoad": "none",
                "properties": l.props.clone() }),
        json!({ "name": "trunc", "componentId": "snk.postgres", "schema": "rp_ownkey_t", "initialLoad": "truncate",
                "properties": l.props.clone() }),
    ];
    let mysql = mysql_props();
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "DROP TABLE IF EXISTS rp_ownkey");
        mysql_exec(&l.bin, my, "CREATE TABLE rp_ownkey(id int, note varchar(20))");
        mysql_exec(&l.bin, my, "INSERT INTO rp_ownkey VALUES (1, 'a')");
        let schema = my["database"].as_str().unwrap_or("duckle").to_string();
        targets.push(json!({ "name": "my", "componentId": "snk.mysql", "schema": schema, "initialLoad": "none",
                             "properties": my.clone() }));
    }
    l.task(ws.path(), json!({ "name": "rp-ownkey", "source": { "tables": ["public.rp_ownkey"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-ownkey");
    let held = |name: &str| -> Vec<(i64, String)> {
        let rows = match name {
            "none" => l.rows("SELECT id, note FROM rp_replica.rp_ownkey ORDER BY id, note"),
            "trunc" => l.rows("SELECT id, note FROM rp_ownkey_t.rp_ownkey ORDER BY id, note"),
            _ => mysql_rows(&l.bin, mysql.as_ref().unwrap(), "SELECT id, note FROM rp_ownkey ORDER BY id, note"),
        };
        ids_and_notes(&rows)
    };
    let names: Vec<String> = r.task().targets.iter().map(|t| t.name.clone()).collect();

    let first = r.cycle();
    l.exec(&["UPDATE public.rp_ownkey SET note = 'b' WHERE id = 1"]);
    let passes = [r.cycle(), r.cycle()];
    let a = vec![(1, "a".to_string())];
    let found: Vec<(String, Vec<(i64, String)>)> = names.iter().map(|n| (n.clone(), held(n))).collect();
    let untouched: Vec<(String, Vec<(i64, String)>)> =
        names.iter().map(|n| (n.clone(), if n == "trunc" { vec![(7, "own".to_string())] } else { a.clone() })).collect();
    assert_eq!(found, untouched, "nothing is written to a table with no key: {first:?} {passes:?}");
    for n in &names {
        let want = format!(
            "{n}: public.rp_ownkey on {n} is written by its key (id), so its table needs a primary key or a \
             unique index on exactly that; add one to the target table, and the task carries on by itself"
        );
        assert!(first.errors().contains(&want), "{n} is told what to add: {:?}", first.errors());
    }

    l.exec(&[
        "ALTER TABLE rp_replica.rp_ownkey ADD PRIMARY KEY (id)",
        "CREATE UNIQUE INDEX rp_ownkey_id ON rp_ownkey_t.rp_ownkey (id)",
    ]);
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "ALTER TABLE rp_ownkey ADD PRIMARY KEY (id)");
    }
    // A target that failed is tried again after a wait: two seconds after one failure.
    std::thread::sleep(std::time::Duration::from_millis(2100));
    settle(&mut r);
    for n in &names {
        assert_eq!(held(n), vec![(1, "b".to_string())], "{n}: once it has a key");
    }
}

/// A table PostgreSQL could not identify rows of would make every UPDATE and
/// DELETE on it fail in the source application once published. It is refused
/// before anything is published.
#[test]
fn a_table_publishing_would_break_is_refused_before_it_is_published() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-nokey", &["public.rp_nokey"]);
    l.exec(&["CREATE TABLE public.rp_nokey(x int, y text)", "INSERT INTO public.rp_nokey VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    l.task(
        ws.path(),
        json!({
            "name": "rp-nokey",
            "source": { "tables": ["public.rp_nokey"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": ws.path().join("c.duckdb").to_string_lossy() } }]
        }),
    );
    let rep = l.replicator(ws.path(), "rp-nokey").cycle();
    let err = rep.capture_error.clone().unwrap_or_default();
    assert!(err.contains("no primary key"), "{rep:?}");
    let published = l.rows("SELECT count(*)::int AS n FROM pg_publication_tables WHERE pubname = 'duckle_rp_nokey'");
    assert_eq!(published[0]["n"], json!(0), "nothing was published");
    let slots = l.rows("SELECT count(*)::int AS n FROM pg_replication_slots WHERE slot_name = 'duckle_rp_nokey'");
    assert_eq!(slots[0]["n"], json!(0), "and no slot holds log for it");
    // The application's own writes still work.
    l.exec(&["UPDATE public.rp_nokey SET y = 'b' WHERE x = 1", "DELETE FROM public.rp_nokey WHERE x = 1"]);
}

/// A history target keeps every change as its own row, in commit order, under
/// an id that stays the same if a batch is applied again.
#[test]
fn a_history_target_keeps_every_change() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-hist", &["public.rp_hist"]);
    l.exec(&["CREATE TABLE public.rp_hist(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_hist VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("hist.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-hist",
            "source": { "tables": ["public.rp_hist"] },
            "targets": [{ "name": "audit", "componentId": "snk.duckdb", "mode": "history",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-hist");
    settle(&mut r);
    l.exec(&[
        "UPDATE public.rp_hist SET note = 'b' WHERE id = 1",
        "INSERT INTO public.rp_hist VALUES (2, 'c')",
        "DELETE FROM public.rp_hist WHERE id = 1",
    ]);
    settle(&mut r);
    let sql = "SELECT id, note, _duckle_op AS op FROM rp_hist ORDER BY _duckle_batch NULLS FIRST, _duckle_seq NULLS FIRST";
    let rows = target(&l.bin, &db, sql);
    let ops: Vec<(i64, String)> =
        rows.iter().map(|r| (r["id"].as_i64().unwrap_or(-1), r["op"].as_str().unwrap_or("?").to_string())).collect();
    assert_eq!(
        ops,
        vec![(1, "snapshot".into()), (1, "update".into()), (2, "insert".into()), (1, "delete".into())],
        "{rows:?}"
    );
    let mut st = state::read_target(ws.path(), "rp-hist", "audit");
    st.applied_seq = 0;
    state::write_target(ws.path(), "rp-hist", "audit", &st).unwrap();
    settle(&mut l.replicator(ws.path(), "rp-hist"));
    assert_eq!(target(&l.bin, &db, sql).len(), 4, "a repeated batch adds no rows");
}

/// A MySQL history target is keyed on its change ids, which MySQL keys only
/// as a column of known length and a copy makes as TEXT: every change lands
/// once, and a batch applied again adds no row.
#[test]
fn a_mysql_history_target_is_keyed_on_its_change_ids() {
    let l = live_or_skip!();
    let Some(my) = mysql_props() else { return eprintln!("skipping: DUCKLE_MYSQL_HOST") };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-myhist", &["public.rp_myhist"]);
    l.exec(&["CREATE TABLE public.rp_myhist(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_myhist VALUES (1, 'a')"]);
    mysql_exec(&l.bin, &my, "DROP TABLE IF EXISTS rp_myhist");
    let ws = tempfile::tempdir().unwrap();
    let schema = my["database"].as_str().unwrap_or("duckle").to_string();
    l.task(
        ws.path(),
        json!({
            "name": "rp-myhist",
            "source": { "tables": ["public.rp_myhist"] },
            "targets": [{ "name": "my", "componentId": "snk.mysql", "schema": schema, "mode": "history", "properties": my.clone() }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-myhist");
    settle(&mut r);
    l.exec(&["UPDATE public.rp_myhist SET note = 'b' WHERE id = 1"]);
    settle(&mut r);
    let sql = "SELECT id, _duckle_op AS op FROM rp_myhist ORDER BY _duckle_batch, _duckle_seq";
    let ops = || -> Vec<(i64, String)> {
        mysql_rows(&l.bin, &my, sql).iter().map(|r| (r["id"].as_i64().unwrap_or(-1), r["op"].as_str().unwrap_or("?").to_string())).collect()
    };
    assert_eq!(ops(), vec![(1, "snapshot".to_string()), (1, "update".to_string())]);
    let mut st = state::read_target(ws.path(), "rp-myhist", "my");
    st.applied_seq = 0;
    state::write_target(ws.path(), "rp-myhist", "my", &st).unwrap();
    settle(&mut l.replicator(ws.path(), "rp-myhist"));
    assert_eq!(ops().len(), 2, "a batch applied again adds no row");
}

/// A MySQL target of tables keyed by text, by a uuid and by bytes, columns a
/// copy makes TEXT or BLOB, which MySQL keys only by a prefix, is keyed on
/// them whole, and only them: every change after the copy lands on its own
/// row, and a column outside the key keeps what the copy gave it, NULL too.
#[test]
fn a_mysql_target_of_a_table_keyed_by_text_is_keyed_whole() {
    let l = live_or_skip!();
    let Some(my) = mysql_props() else { return eprintln!("skipping: DUCKLE_MYSQL_HOST") };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let tables = ["rp_mytext", "rp_myuuid", "rp_mybytes"];
    l.reset("rp-mytext", &tables.map(|t| format!("public.{t}")).iter().map(String::as_str).collect::<Vec<_>>());
    l.exec(&[
        "CREATE TABLE public.rp_mytext(code text PRIMARY KEY, note text)",
        "CREATE TABLE public.rp_myuuid(id uuid PRIMARY KEY, note text)",
        "CREATE TABLE public.rp_mybytes(k bytea PRIMARY KEY, note text)",
        "INSERT INTO public.rp_mytext VALUES ('a', 'one'), ('b', NULL)",
        "INSERT INTO public.rp_myuuid VALUES ('00000000-0000-0000-0000-000000000001', 'one')",
        "INSERT INTO public.rp_mybytes VALUES ('\\x01', 'one')",
    ]);
    for t in tables {
        mysql_exec(&l.bin, &my, &format!("DROP TABLE IF EXISTS {t}"));
    }
    let ws = tempfile::tempdir().unwrap();
    let schema = my["database"].as_str().unwrap_or("duckle").to_string();
    l.task(
        ws.path(),
        json!({
            "name": "rp-mytext",
            "source": { "tables": tables.map(|t| format!("public.{t}")) },
            "targets": [{ "name": "my", "componentId": "snk.mysql", "schema": schema, "properties": my.clone() }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-mytext");
    settle(&mut r);
    l.exec(&[
        "UPDATE public.rp_mytext SET note = 'uno' WHERE code = 'a'",
        "DELETE FROM public.rp_mytext WHERE code = 'b'",
        "INSERT INTO public.rp_mytext VALUES ('c', 'three')",
        "UPDATE public.rp_myuuid SET note = 'uno'",
        "UPDATE public.rp_mybytes SET note = 'uno'",
    ]);
    settle(&mut r);
    let held = |sql: &str| -> Vec<(String, String)> {
        let rows = mysql_rows(&l.bin, &my, sql);
        rows.iter().map(|r| (r["k"].as_str().unwrap_or("?").to_string(), r["note"].as_str().unwrap_or("?").to_string())).collect()
    };
    let pairs = |p: &[(&str, &str)]| -> Vec<(String, String)> { p.iter().map(|(k, n)| (k.to_string(), n.to_string())).collect() };
    assert_eq!(held("SELECT code AS k, note FROM rp_mytext ORDER BY code"), pairs(&[("a", "uno"), ("c", "three")]));
    assert_eq!(held("SELECT id AS k, note FROM rp_myuuid"), pairs(&[("00000000-0000-0000-0000-000000000001", "uno")]));
    assert_eq!(held("SELECT HEX(k) AS k, note FROM rp_mybytes"), pairs(&[("01", "uno")]));
}

/// A reload into a history target keeps every change it holds and adds a
/// fresh copy after them, on every database, a target that started from the
/// changes (`initialLoad` `none`) too: the copy reads after every change
/// stored before it and ahead of those stored after it. A copy tried again
/// writes the same rows, and a second reload, after a change, keeps the change
/// and adds a second copy after it. MySQL and SQL Server join when their
/// servers are given.
#[test]
fn a_reload_into_a_history_target_adds_a_fresh_copy_after_the_history() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-hrel", &["public.rp_hrel"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_hrel(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_hrel VALUES (1, 'a'), (2, 'b')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let duck = ws.path().join("hist.duckdb").to_string_lossy().replace('\\', "/");
    let lite = ws.path().join("hist.sqlite").to_string_lossy().replace('\\', "/");
    // A history of its own, which a target that started from the changes adds to.
    let kept = ws.path().join("kept.duckdb").to_string_lossy().replace('\\', "/");
    duckdb(
        &l.bin,
        &format!(
            "ATTACH '{}' AS h; CREATE TABLE h.rp_hrel(id INTEGER, note VARCHAR, _duckle_op VARCHAR, _duckle_lsn VARCHAR, \
             _duckle_xid BIGINT, _duckle_commit_ts TIMESTAMPTZ, _duckle_batch BIGINT, _duckle_seq BIGINT, \
             _duckle_change_id VARCHAR PRIMARY KEY); \
             INSERT INTO h.rp_hrel VALUES (1, 'a', 'insert', NULL, NULL, NULL, 0, 1, 'kept-1'), \
             (2, 'b', 'insert', NULL, NULL, NULL, 0, 2, 'kept-2'); SELECT 1 AS made",
            q(&kept)
        ),
    );
    let mut targets = vec![
        json!({ "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "mode": "history", "properties": l.props.clone() }),
        json!({ "name": "duck", "componentId": "snk.duckdb", "mode": "history", "properties": { "database": duck } }),
        json!({ "name": "lite", "componentId": "snk.sqlite", "mode": "history", "properties": { "database": lite } }),
        json!({ "name": "kept", "componentId": "snk.duckdb", "mode": "history", "initialLoad": "none", "properties": { "database": kept } }),
    ];
    let mysql = mysql_props();
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "DROP TABLE IF EXISTS rp_hrel");
        let schema = my["database"].as_str().unwrap_or("duckle").to_string();
        targets.push(json!({ "name": "my", "componentId": "snk.mysql", "schema": schema, "mode": "history", "properties": my.clone() }));
    }
    let mssql = mssql_props();
    if let Some(ms) = &mssql {
        mssql_exec(ms, "DROP TABLE IF EXISTS dbo.rp_hrel");
        targets.push(json!({ "name": "ms", "componentId": "snk.sqlserver", "schema": "dbo", "mode": "history", "properties": ms.clone() }));
    }
    l.task(ws.path(), json!({ "name": "rp-hrel", "source": { "tables": ["public.rp_hrel"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-hrel");
    settle(&mut r);
    l.exec(&[
        "UPDATE public.rp_hrel SET note = 'a2' WHERE id = 1",
        "INSERT INTO public.rp_hrel VALUES (3, 'c')",
        "DELETE FROM public.rp_hrel WHERE id = 2",
    ]);
    settle(&mut r);

    // Each row as (copy, op, id, note), in the order the README gives: `copy`
    // names, by its change ids, the copy a snapshot row is from.
    let read = |name: &str| -> Vec<(String, String, i64, String)> {
        let sql = |table: &str| {
            format!(
                "SELECT _duckle_op AS op, id, note, _duckle_change_id AS cid FROM {table} \
                 ORDER BY _duckle_batch, _duckle_seq, _duckle_change_id"
            )
        };
        let rows = match name {
            "pg" => l.rows(&sql("rp_replica.rp_hrel")),
            "duck" | "kept" => {
                let file = if name == "duck" { &duck } else { &kept };
                duckdb(&l.bin, &format!("ATTACH '{}' AS d (READ_ONLY); USE d; {}", q(file), sql("rp_hrel")))
            }
            "lite" => duckdb(&l.bin, &format!("LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite, READ_ONLY); USE s; {}", q(&lite), sql("rp_hrel"))),
            "my" => mysql_rows(&l.bin, mysql.as_ref().unwrap(), &sql("rp_hrel")),
            _ => mssql_rows(&l, mssql.as_ref().unwrap(), &sql("dbo.rp_hrel")),
        };
        rows.iter()
            .map(|r| {
                let op = r["op"].as_str().unwrap_or("?").to_string();
                let cid = r["cid"].as_str().map(str::to_string).unwrap_or_else(|| r["cid"].to_string());
                let copy = if op == "snapshot" { cid.rsplit_once('-').map_or(String::new(), |(c, _)| c.to_string()) } else { String::new() };
                // What a delete carries besides its key is the source's to say.
                let note = if op == "delete" { "-".to_string() } else { r["note"].as_str().unwrap_or("NULL").to_string() };
                (copy, op, r["id"].as_i64().unwrap_or(-1), note)
            })
            .collect()
    };
    // The history as (op, id, note): the rows of one copy, which have no order
    // of their own, by id.
    let history = |name: &str| -> Vec<(String, i64, String)> {
        let mut rows = read(name);
        let mut i = 0;
        while i < rows.len() {
            let end = if rows[i].0.is_empty() { i + 1 } else { (i..rows.len()).find(|&j| rows[j].0 != rows[i].0).unwrap_or(rows.len()) };
            rows[i..end].sort_by_key(|r| r.2);
            i = end;
        }
        rows.into_iter().map(|(_, op, id, note)| (op, id, note)).collect()
    };
    let row = |op: &str, id: i64, note: &str| (op.to_string(), id, note.to_string());
    let start = |name: &str| {
        let op = if name == "kept" { "insert" } else { "snapshot" };
        vec![row(op, 1, "a"), row(op, 2, "b")]
    };
    let changes = vec![row("update", 1, "a2"), row("insert", 3, "c"), row("delete", 2, "-")];
    let copy = vec![row("snapshot", 1, "a2"), row("snapshot", 3, "c")];
    let names: Vec<String> = r.task().targets.iter().map(|t| t.name.clone()).collect();
    for n in &names {
        assert_eq!(history(n), [start(n), changes.clone()].concat(), "{n}: the changes");
    }

    replication::request_reload(ws.path(), "rp-hrel", "public.rp_hrel", None, "test").unwrap();
    settle(&mut r);
    let once = |n: &str| [start(n), changes.clone(), copy.clone()].concat();
    for n in &names {
        assert_eq!(history(n), once(n), "{n}: a reload");
    }

    // The copy tried again, as after a stop before it was recorded: under the
    // same ids, so the same rows.
    for n in &names {
        let made = read(n).into_iter().map(|r| r.0).find(|c| c.len() > "snapshot".len()).expect("the reload's copy");
        let mut st = state::read_target(ws.path(), "rp-hrel", n);
        let p = st.tables.get_mut("public.rp_hrel").unwrap();
        p.phase = state::TablePhase::Pending;
        p.reload_at = Some(made["snapshot-".len()..].to_string());
        state::write_target(ws.path(), "rp-hrel", n, &st).unwrap();
    }
    settle(&mut r);
    for n in &names {
        assert_eq!(history(n), once(n), "{n}: the copy tried again");
    }

    // A second reload, after a change it holds: the change is kept, and the
    // second copy added after it.
    l.exec(&["INSERT INTO public.rp_hrel VALUES (4, 'd')"]);
    replication::request_reload(ws.path(), "rp-hrel", "public.rp_hrel", None, "test").unwrap();
    settle(&mut r);
    for n in &names {
        let again = [once(n), vec![row("insert", 4, "d")], copy.clone(), vec![row("snapshot", 4, "d")]].concat();
        assert_eq!(history(n), again, "{n}: a second reload");
    }

    // A third reload, with nothing changed since the second: the two copies
    // share a place, and their ids, from when each was asked, put the later
    // one last, each copy's rows together.
    replication::request_reload(ws.path(), "rp-hrel", "public.rp_hrel", None, "test").unwrap();
    settle(&mut r);
    let second = vec![row("snapshot", 1, "a2"), row("snapshot", 3, "c"), row("snapshot", 4, "d")];
    for n in &names {
        let thrice = [once(n), vec![row("insert", 4, "d")], second.clone(), second.clone()].concat();
        assert_eq!(history(n), thrice, "{n}: a third reload");
        let mut copies: Vec<String> = read(n).into_iter().map(|r| r.0).filter(|c| !c.is_empty()).collect();
        copies.dedup();
        let made = if n == "kept" { 3 } else { 4 };
        assert!(copies.len() == made && copies.windows(2).all(|w| w[0] < w[1]), "{n}: copies in the order asked: {copies:?}");
    }
    let places = l.rows("SELECT DISTINCT _duckle_batch AS b FROM rp_replica.rp_hrel WHERE _duckle_seq = 0");
    assert_eq!(places.len(), 2, "the first reload's copy, then the second's and third's in one place: {places:?}");

    // A reload into a target that holds no table has no history to keep: a
    // first copy, which holds the change made before it, keyed for the
    // changes after it, which each land once.
    l.exec(&["DROP TABLE rp_replica.rp_hrel"]);
    for file in [&duck, &kept] {
        duckdb(&l.bin, &format!("ATTACH '{}' AS d; DROP TABLE d.rp_hrel; SELECT 1 AS dropped", q(file)));
    }
    duckdb(&l.bin, &format!("LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite); DROP TABLE s.rp_hrel; SELECT 1 AS dropped", q(&lite)));
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "DROP TABLE rp_hrel");
    }
    if let Some(ms) = &mssql {
        mssql_exec(ms, "DROP TABLE dbo.rp_hrel");
    }
    l.exec(&["UPDATE public.rp_hrel SET note = 'a3' WHERE id = 1"]);
    replication::request_reload(ws.path(), "rp-hrel", "public.rp_hrel", None, "test").unwrap();
    settle(&mut r);
    l.exec(&["INSERT INTO public.rp_hrel VALUES (5, 'e')"]);
    settle(&mut r);
    let fresh = vec![row("snapshot", 1, "a3"), row("snapshot", 3, "c"), row("snapshot", 4, "d"), row("insert", 5, "e")];
    for n in &names {
        assert_eq!(history(n), fresh, "{n}: a reload into no table");
        let mut st = state::read_target(ws.path(), "rp-hrel", n);
        st.applied_seq -= 1;
        state::write_target(ws.path(), "rp-hrel", n, &st).unwrap();
    }
    settle(&mut r);
    for n in &names {
        assert_eq!(history(n), fresh, "{n}: a batch applied again adds no row");
    }
}

/// A table taken out of the definition and added back is copied again, and a
/// history target keeps every change it holds: the fresh copy is added after
/// them, ahead of the changes made after it.
#[test]
fn a_table_added_back_keeps_its_history_on_a_history_target() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-hadd", &["public.rp_hadd", "public.rp_hstay"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_hadd(id int PRIMARY KEY, note text)",
        "CREATE TABLE public.rp_hstay(id int PRIMARY KEY)",
        "INSERT INTO public.rp_hadd VALUES (1, 'a')",
        "INSERT INTO public.rp_hstay VALUES (1)",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let duck = ws.path().join("hadd.duckdb").to_string_lossy().replace('\\', "/");
    let define = |tables: &[&str]| {
        let targets = json!([
            { "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "mode": "history", "properties": l.props.clone() },
            { "name": "duck", "componentId": "snk.duckdb", "mode": "history", "properties": { "database": duck } }
        ]);
        l.task(ws.path(), json!({ "name": "rp-hadd", "source": { "tables": tables }, "targets": targets }));
    };
    define(&["public.rp_hadd", "public.rp_hstay"]);
    let mut r = l.replicator(ws.path(), "rp-hadd");
    settle(&mut r);
    l.exec(&["UPDATE public.rp_hadd SET note = 'b' WHERE id = 1"]);
    settle(&mut r);
    define(&["public.rp_hstay"]);
    settle(&mut r);
    l.exec(&["UPDATE public.rp_hadd SET note = 'c' WHERE id = 1"]);
    settle(&mut r);
    define(&["public.rp_hadd", "public.rp_hstay"]);
    settle(&mut r);
    l.exec(&["UPDATE public.rp_hadd SET note = 'd' WHERE id = 1"]);
    settle(&mut r);
    let sql = |table: &str| format!("SELECT _duckle_op AS op, note FROM {table} ORDER BY _duckle_batch, _duckle_seq");
    let history = |name: &str| -> Vec<(String, String)> {
        let rows = if name == "pg" {
            l.rows(&sql("rp_replica.rp_hadd"))
        } else {
            duckdb(&l.bin, &format!("ATTACH '{}' AS d (READ_ONLY); {}", q(&duck), sql("d.rp_hadd")))
        };
        rows.iter().map(|r| (r["op"].as_str().unwrap_or("?").to_string(), r["note"].as_str().unwrap_or("?").to_string())).collect()
    };
    let want: Vec<(String, String)> =
        [("snapshot", "a"), ("update", "b"), ("snapshot", "c"), ("update", "d")].iter().map(|(o, n)| (o.to_string(), n.to_string())).collect();
    for n in ["pg", "duck"] {
        assert_eq!(history(n), want, "{n}");
    }
}

/// A change stored while a history target waited out a failure reaches its
/// history even when the pass that takes a reload cannot read the source:
/// the copy is not taken then, but the change is applied all the same, and
/// the copy is added after it once the source can be read again.
#[test]
fn a_change_stored_before_a_reload_stays_in_the_history_when_the_source_fails() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-hgap", &["public.rp_hgap", "public.rp_hgap_away"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_hgap(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_hgap VALUES (1, 'a')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let duck = ws.path().join("hgap.duckdb").to_string_lossy().replace('\\', "/");
    let targets = json!([
        { "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "mode": "history", "properties": l.props.clone() },
        { "name": "duck", "componentId": "snk.duckdb", "mode": "history", "properties": { "database": duck } }
    ]);
    l.task(ws.path(), json!({ "name": "rp-hgap", "source": { "tables": ["public.rp_hgap"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-hgap");
    settle(&mut r);
    let wait = |failures: u32| {
        for n in ["pg", "duck"] {
            let mut st = state::read_target(ws.path(), "rp-hgap", n);
            st.failures = failures;
            st.error = (failures > 0).then(|| "away".to_string());
            st.error_at = (failures > 0).then(|| chrono::Utc::now().to_rfc3339());
            state::write_target(ws.path(), "rp-hgap", n, &st).unwrap();
        }
    };
    // Stored while both targets wait out a failure.
    wait(8);
    l.exec(&["UPDATE public.rp_hgap SET note = 'b' WHERE id = 1"]);
    let rep = r.cycle();
    assert!(rep.stored.is_some() && rep.applied.is_empty(), "{rep:?}");
    // Back, a reload is asked, and the pass that takes it cannot read the source.
    wait(0);
    replication::request_reload(ws.path(), "rp-hgap", "public.rp_hgap", None, "test").unwrap();
    l.exec(&["ALTER TABLE public.rp_hgap RENAME TO rp_hgap_away"]);
    let rep = l.replicator(ws.path(), "rp-hgap").cycle();
    l.exec(&["ALTER TABLE public.rp_hgap_away RENAME TO rp_hgap"]);
    assert!(rep.capture_error.as_deref().is_some_and(|e| e.contains("not found at the source")), "{rep:?}");
    settle(&mut l.replicator(ws.path(), "rp-hgap"));
    let sql = |table: &str| format!("SELECT _duckle_op AS op, note FROM {table} ORDER BY _duckle_batch, _duckle_seq, _duckle_change_id");
    let history = |name: &str| -> Vec<(String, String)> {
        let rows = if name == "pg" {
            l.rows(&sql("rp_replica.rp_hgap"))
        } else {
            duckdb(&l.bin, &format!("ATTACH '{}' AS d (READ_ONLY); {}", q(&duck), sql("d.rp_hgap")))
        };
        rows.iter().map(|r| (r["op"].as_str().unwrap_or("?").to_string(), r["note"].as_str().unwrap_or("?").to_string())).collect()
    };
    let want: Vec<(String, String)> =
        [("snapshot", "a"), ("update", "b"), ("snapshot", "b")].iter().map(|(o, n)| (o.to_string(), n.to_string())).collect();
    for n in ["pg", "duck"] {
        assert_eq!(history(n), want, "{n}");
        let st = state::read_target(ws.path(), "rp-hgap", n);
        assert_eq!(st.tables["public.rp_hgap"].updates, 1, "{n}: the change is counted where it was applied");
    }
}

/// A TRUNCATE at the source is a change a history target keeps, after every
/// change it holds: nothing it holds is removed.
#[test]
fn a_truncate_is_kept_as_a_change_on_a_history_target() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-htrunc", &["public.rp_htrunc"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_htrunc(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_htrunc VALUES (1, 'a')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let duck = ws.path().join("htrunc.duckdb").to_string_lossy().replace('\\', "/");
    let targets = json!([
        { "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "mode": "history", "properties": l.props.clone() },
        { "name": "duck", "componentId": "snk.duckdb", "mode": "history", "properties": { "database": duck } }
    ]);
    l.task(ws.path(), json!({ "name": "rp-htrunc", "source": { "tables": ["public.rp_htrunc"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-htrunc");
    settle(&mut r);
    l.exec(&["UPDATE public.rp_htrunc SET note = 'b' WHERE id = 1"]);
    settle(&mut r);
    l.exec(&["TRUNCATE public.rp_htrunc", "INSERT INTO public.rp_htrunc VALUES (2, 'c')"]);
    settle(&mut r);
    let sql = |table: &str| format!("SELECT _duckle_op AS op, note FROM {table} ORDER BY _duckle_batch, _duckle_seq, _duckle_change_id");
    let history = |name: &str| -> Vec<(String, String)> {
        let rows = if name == "pg" {
            l.rows(&sql("rp_replica.rp_htrunc"))
        } else {
            duckdb(&l.bin, &format!("ATTACH '{}' AS d (READ_ONLY); {}", q(&duck), sql("d.rp_htrunc")))
        };
        rows.iter().map(|r| (r["op"].as_str().unwrap_or("?").to_string(), r["note"].as_str().unwrap_or("NULL").to_string())).collect()
    };
    let want: Vec<(String, String)> = [("snapshot", "a"), ("update", "b"), ("truncate", "NULL"), ("insert", "c")]
        .iter()
        .map(|(o, n)| (o.to_string(), n.to_string()))
        .collect();
    for n in ["pg", "duck"] {
        assert_eq!(history(n), want, "{n}");
    }
}

/// A column added at the source, then a reload: the copy holds the column, so
/// a PostgreSQL history target is given it before the copy is added, the rows
/// before reading NULL there.
#[test]
fn a_reload_gives_a_postgres_history_target_a_column_added_at_the_source() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-hcol", &["public.rp_hcol"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_hcol(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_hcol VALUES (1, 'a')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    l.task(
        ws.path(),
        json!({
            "name": "rp-hcol",
            "source": { "tables": ["public.rp_hcol"] },
            "targets": [{ "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "mode": "history", "properties": l.props.clone() }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-hcol");
    settle(&mut r);
    l.exec(&["ALTER TABLE public.rp_hcol ADD COLUMN extra text", "UPDATE public.rp_hcol SET extra = 'x' WHERE id = 1"]);
    replication::request_reload(ws.path(), "rp-hcol", "public.rp_hcol", None, "test").unwrap();
    settle(&mut r);
    let rows = l.rows("SELECT _duckle_op AS op, id, extra FROM rp_replica.rp_hcol ORDER BY _duckle_batch, _duckle_seq");
    let got: Vec<(String, i64, String)> = rows
        .iter()
        .map(|r| (r["op"].as_str().unwrap_or("?").to_string(), r["id"].as_i64().unwrap_or(-1), r["extra"].as_str().unwrap_or("NULL").to_string()))
        .collect();
    let row = |op: &str, id: i64, extra: &str| (op.to_string(), id, extra.to_string());
    assert_eq!(got, vec![row("snapshot", 1, "NULL"), row("update", 1, "x"), row("snapshot", 1, "x")]);
}

/// Into PostgreSQL (here a second schema of the same server): the copy gets
/// the source's primary key, so upserts work, and a column added at the
/// source is added to the target before the rows that carry it.
#[test]
fn a_postgres_target_gets_the_key_and_new_columns() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-pg", &["public.rp_pg"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_pg(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_pg VALUES (1, 'a'), (2, 'b')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    l.task(
        ws.path(),
        json!({
            "name": "rp-pg",
            "source": { "tables": ["public.rp_pg"] },
            "targets": [{ "name": "replica", "componentId": "snk.postgres", "schema": "rp_replica",
                          "properties": l.props.clone() }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-pg");
    settle(&mut r);
    let pk = l.rows(
        "SELECT count(*)::int AS n FROM pg_index WHERE indrelid = 'rp_replica.rp_pg'::regclass AND indisprimary",
    );
    assert_eq!(pk[0]["n"], json!(1), "the copy has a primary key");

    l.exec(&[
        "ALTER TABLE public.rp_pg ADD COLUMN extra text, ADD COLUMN qty int",
        "UPDATE public.rp_pg SET extra = 'x', note = 'a2', qty = 5 WHERE id = 1",
        "UPDATE public.rp_pg SET id = 20 WHERE id = 2",
        "INSERT INTO public.rp_pg VALUES (3, 'c', 'y', 6)",
    ]);
    settle(&mut r);
    let rows = l.rows("SELECT id, note, extra FROM rp_replica.rp_pg ORDER BY id");
    let got: Vec<(i64, String, String)> = rows
        .iter()
        .map(|r| {
            (
                r["id"].as_i64().unwrap_or(-1),
                r["note"].as_str().unwrap_or("NULL").into(),
                r["extra"].as_str().unwrap_or("NULL").into(),
            )
        })
        .collect();
    assert_eq!(
        got,
        vec![(1, "a2".into(), "x".into()), (3, "c".into(), "y".into()), (20, "b".into(), "NULL".into())],
        "{rows:?}"
    );
    let qty = l.rows(
        "SELECT data_type, (SELECT string_agg(qty::text, ',' ORDER BY id) FROM rp_replica.rp_pg) AS v \
         FROM information_schema.columns WHERE table_schema = 'rp_replica' AND table_name = 'rp_pg' AND column_name = 'qty'",
    );
    assert_eq!(qty[0]["data_type"], json!("integer"), "a new column is added as the source declares it");
    assert_eq!(qty[0]["v"], json!("5,6"));
}

/// Anywhere but PostgreSQL, a column added at the source stops the target
/// until it is added there too; then the target carries on by itself, the
/// rows written meanwhile arriving with their values.
#[test]
fn a_target_given_a_new_column_by_hand_carries_on() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-newcol", &["public.rp_newcol"]);
    l.exec(&["CREATE TABLE public.rp_newcol(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_newcol VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("newcol.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-newcol",
            "source": { "tables": ["public.rp_newcol"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb", "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-newcol");
    settle(&mut r);
    l.exec(&["ALTER TABLE public.rp_newcol ADD COLUMN region text", "INSERT INTO public.rp_newcol VALUES (2, 'b', 'eu')"]);
    let rep = r.cycle();
    assert!(rep.errors().iter().any(|e| e.contains("gained column(s) region")), "the target is told what to add: {rep:?}");
    let path = db.to_string_lossy().replace('\\', "/");
    duckdb(&l.bin, &format!("ATTACH '{}' AS d; USE d; ALTER TABLE rp_newcol ADD COLUMN region VARCHAR", q(&path)));
    // A target that failed is tried again after a wait: two seconds after one failure.
    std::thread::sleep(std::time::Duration::from_millis(2100));
    settle(&mut r);
    l.exec(&["UPDATE public.rp_newcol SET region = 'us' WHERE id = 1"]);
    settle(&mut r);
    assert_eq!(
        target(&l.bin, &db, "SELECT id, region FROM rp_newcol ORDER BY id"),
        vec![json!({ "id": 1, "region": "us" }), json!({ "id": 2, "region": "eu" })]
    );
}

/// A slot that disappeared took the changes it was holding with it. The task
/// says so and stops, rather than making a new slot and silently skipping
/// them; a reset copies every table again.
#[test]
fn a_lost_slot_is_not_silently_made_again() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-lost", &["public.rp_lost"]);
    l.exec(&["CREATE TABLE public.rp_lost(id int PRIMARY KEY, note text)", "INSERT INTO public.rp_lost VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let t = l.task(
        ws.path(),
        json!({
            "name": "rp-lost",
            "source": { "tables": ["public.rp_lost"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-lost");
    settle(&mut r);
    l.exec(&["INSERT INTO public.rp_lost VALUES (2, 'b')"]);
    settle(&mut r);
    drop(r);

    l.exec(&[
        "SELECT pg_drop_replication_slot('duckle_rp_lost')",
        "INSERT INTO public.rp_lost VALUES (3, 'lost with the slot')",
    ]);
    let rep = l.replicator(ws.path(), "rp-lost").cycle();
    let err = rep.capture_error.clone().unwrap_or_default();
    assert!(err.contains("eset"), "the task says to reset: {rep:?}");
    let slots = l.rows("SELECT count(*)::int AS n FROM pg_replication_slots WHERE slot_name = 'duckle_rp_lost'");
    assert_eq!(slots[0]["n"], json!(0), "no slot was made behind the operator's back");

    replication::reset(&l.engine(), ws.path(), &t, "test").unwrap();
    settle(&mut l.replicator(ws.path(), "rp-lost"));
    let all = "SELECT id, note FROM rp_lost ORDER BY id";
    assert_eq!(
        ids_and_notes(&target(&l.bin, &db, all)),
        vec![(1, "a".into()), (2, "b".into()), (3, "lost with the slot".into())],
        "the reset copied the table again"
    );
}

/// One transaction larger than a batch is read whole, and lands whole.
#[test]
fn a_transaction_larger_than_a_batch_lands_whole() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-big", &["public.rp_big"]);
    l.exec(&["CREATE TABLE public.rp_big(id int PRIMARY KEY, note text)"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-big",
            "source": { "tables": ["public.rp_big"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }],
            "options": { "maxBatchChanges": 500 }
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-big");
    settle(&mut r);
    l.exec(&[
        "INSERT INTO public.rp_big SELECT g, 'row ' || g FROM generate_series(1, 5000) g",
        "UPDATE public.rp_big SET note = 'even' WHERE id % 2 = 0",
    ]);
    settle(&mut r);
    let n = target(&l.bin, &db, "SELECT count(*) AS n, count(*) FILTER (WHERE note = 'even') AS even FROM rp_big");
    assert_eq!((n[0]["n"].as_i64(), n[0]["even"].as_i64()), (Some(5000), Some(2500)), "{n:?}");
}

/// Into MySQL: the same contract, through its own upsert.
#[test]
fn a_mysql_target_follows_inserts_updates_deletes_and_moves() {
    let l = live_or_skip!();
    let Some(mysql) = mysql_props() else {
        return eprintln!("skipping: set DUCKLE_MYSQL_HOST to run");
    };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-my", &["public.rp_my"]);
    l.exec(&[
        "CREATE TABLE public.rp_my(id int PRIMARY KEY, note text, amount numeric(10,2))",
        "INSERT INTO public.rp_my VALUES (1, 'a', 1.5), (2, 'b', 2.5), (3, 'c', NULL)",
    ]);
    let schema = mysql["database"].as_str().unwrap_or("duckle").to_string();
    mysql_exec(&l.bin, &mysql, "DROP TABLE IF EXISTS rp_my");
    let ws = tempfile::tempdir().unwrap();
    l.task(
        ws.path(),
        json!({
            "name": "rp-my",
            "source": { "tables": ["public.rp_my"] },
            "targets": [{ "name": "my", "componentId": "snk.mysql", "schema": schema, "properties": mysql.clone() }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-my");
    let first = settle(&mut r);
    let loaded: Vec<_> = first.iter().flat_map(|c| c.loaded.clone()).collect();
    assert_eq!(loaded, vec![("my".to_string(), "public.rp_my".to_string(), Some(3))], "the copy says what it copied: {first:?}");
    l.exec(&[
        "UPDATE public.rp_my SET note = 'a2', amount = 9.25 WHERE id = 1",
        "DELETE FROM public.rp_my WHERE id = 2",
        "UPDATE public.rp_my SET id = 30 WHERE id = 3",
        "INSERT INTO public.rp_my VALUES (4, 'd', 4)",
    ]);
    settle(&mut r);
    let rows = mysql_rows(&l.bin, &mysql, "SELECT id, note, CAST(amount AS CHAR) AS amount FROM rp_my ORDER BY id");
    assert_eq!(
        ids_and_notes(&rows),
        vec![(1, "a2".into()), (4, "d".into()), (30, "c".into())],
        "{rows:?}"
    );
    assert_eq!(rows[0]["amount"], json!("9.25"), "{rows:?}");
    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "{cmp:?}");
}

/// Into SQL Server: the same contract, through MERGE.
#[test]
fn a_sqlserver_target_follows_inserts_updates_deletes_and_moves() {
    let l = live_or_skip!();
    let Some(mssql) = mssql_props() else {
        return eprintln!("skipping: set DUCKLE_MSSQL_HOST to run");
    };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-ms", &["public.rp_ms"]);
    l.exec(&[
        "CREATE TABLE public.rp_ms(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_ms VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    l.task(
        ws.path(),
        json!({
            "name": "rp-ms",
            "source": { "tables": ["public.rp_ms"] },
            "targets": [{ "name": "ms", "componentId": "snk.sqlserver", "schema": "dbo", "properties": mssql.clone() }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-ms");
    let first = settle(&mut r);
    let loaded: Vec<_> = first.iter().flat_map(|c| c.loaded.clone()).collect();
    assert_eq!(loaded, vec![("ms".to_string(), "public.rp_ms".to_string(), Some(3))], "the copy says what it copied: {first:?}");
    l.exec(&[
        "UPDATE public.rp_ms SET note = 'a2' WHERE id = 1",
        "DELETE FROM public.rp_ms WHERE id = 2",
        "UPDATE public.rp_ms SET id = 30 WHERE id = 3",
        "INSERT INTO public.rp_ms VALUES (4, 'd')",
    ]);
    settle(&mut r);
    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "{cmp:?}");
    let rows = mssql_rows(&l, &mssql, "SELECT id, note FROM dbo.rp_ms ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a2".into()), (4, "d".into()), (30, "c".into())], "{rows:?}");
}

/// Into a SQLite file, through the same sink a pipeline uses: the first copy,
/// then inserts, updates, deletes and a key that moved.
#[test]
fn a_sqlite_target_follows_inserts_updates_deletes_and_moves() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-lite", &["public.rp_lite"]);
    l.exec(&[
        "CREATE TABLE public.rp_lite(id int PRIMARY KEY, note text, amount numeric(10,2))",
        "INSERT INTO public.rp_lite VALUES (1, 'a', 1.5), (2, 'b', 2.5), (3, 'c', NULL)",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let file = ws.path().join("copy.sqlite");
    l.task(
        ws.path(),
        json!({
            "name": "rp-lite",
            "source": { "tables": ["public.rp_lite"] },
            "targets": [{ "name": "lite", "componentId": "snk.sqlite",
                          "properties": { "database": file.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-lite");
    let first = settle(&mut r);
    let loaded: Vec<_> = first.iter().flat_map(|c| c.loaded.clone()).collect();
    assert_eq!(loaded, vec![("lite".to_string(), "public.rp_lite".to_string(), Some(3))], "{first:?}");
    l.exec(&[
        "UPDATE public.rp_lite SET note = 'a2', amount = 9.25 WHERE id = 1",
        "DELETE FROM public.rp_lite WHERE id = 2",
        "UPDATE public.rp_lite SET id = 30 WHERE id = 3",
        "INSERT INTO public.rp_lite VALUES (4, 'd', 4)",
    ]);
    settle(&mut r);
    let path = file.to_string_lossy().replace('\\', "/");
    let rows = duckdb(
        &l.bin,
        &format!(
            "LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite, READ_ONLY); \
             SELECT id, note, CAST(amount AS VARCHAR) AS amount FROM s.rp_lite ORDER BY id",
            q(&path)
        ),
    );
    assert_eq!(
        ids_and_notes(&rows),
        vec![(1, "a2".into()), (4, "d".into()), (30, "c".into())],
        "{rows:?}"
    );
    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "{cmp:?}");
}

/// DuckDB quotes the whole connection string when it cannot connect, password
/// and all. Nothing a task reports may carry one: not a check, a pass, a
/// comparison, a reset or a remove, and not its events or status on disk, which
/// the editor, the console and every agent read. Needs only DuckDB: both ends
/// are a port nothing listens on.
#[test]
fn an_unreachable_server_never_reports_a_password() {
    let Some(bin) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists()) else {
        return eprintln!("skipping: set DUCKLE_DUCKDB_BIN to run");
    };
    let (source_secret, target_secret) = ("Src-Sekret-4821", "Tgt-Sekret-9930");
    let ws = tempfile::tempdir().unwrap();
    let task: Task = serde_json::from_value(json!({
        "name": "rp-leak",
        "source": { "componentId": "src.postgres", "tables": ["public.x"],
                    "properties": { "host": "127.0.0.1", "port": 9, "database": "postgres", "user": "postgres", "password": source_secret } },
        "targets": [{ "name": "eu", "componentId": "snk.postgres",
                      "properties": { "host": "127.0.0.1", "port": 9, "database": "postgres", "user": "postgres", "password": target_secret } }]
    }))
    .unwrap();
    replication::task::save(ws.path(), &task).unwrap();
    let engine = DuckdbEngine::new(bin.into());
    let clean = |what: &str, text: String| {
        assert!(!text.contains(source_secret) && !text.contains(target_secret), "{what} carries a password: {text}");
    };

    clean("the check", format!("{:?}", replication::validate_live(&engine, &task)));
    match Replicator::new(engine.clone(), ws.path(), "rp-leak", "test", Box::new(|_: &mut Task| Ok(()))) {
        Ok(mut r) => {
            for _ in 0..2 {
                clean("a pass", format!("{:?}", r.cycle()));
            }
        }
        Err(e) => clean("starting", e),
    }
    clean("the comparison", format!("{:?}", replication::compare(&engine, ws.path(), &task, None)));
    clean("a reset", format!("{:?}", replication::reset(&engine, ws.path(), &task, "test")));
    clean("a remove", format!("{:?}", replication::remove(&engine, ws.path(), &task, true)));

    let mut dirs = vec![ws.path().join(".duckle")];
    let mut read = 0;
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                read += 1;
                clean(&path.display().to_string(), String::from_utf8_lossy(&std::fs::read(&path).unwrap()).into_owned());
            }
        }
    }
    assert!(read > 0, "the task wrote nothing to look at");
}

/// A target that lost a row, gained one and had one changed is found out row
/// by row, and a repair puts those three right from the source.
#[test]
fn a_verify_finds_rows_a_target_lost_and_a_repair_puts_only_them_right() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-verify", &["public.rp_verify"]);
    l.exec(&[
        "CREATE TABLE public.rp_verify(id int PRIMARY KEY, note text, amount numeric(10,2), placed timestamptz, ok boolean)",
        "INSERT INTO public.rp_verify VALUES (1, 'one', 1.50, '2026-01-02 03:04:05+00', true), (2, 'two', NULL, NULL, false), \
         (3, 'three', 3, now(), NULL), (4, 'four', 4.25, now(), true), (5, 'five', 5, NULL, true)",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-verify",
            "source": { "tables": ["public.rp_verify"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-verify");
    settle(&mut r);
    let wait = std::time::Duration::from_secs(30);
    let same = replication::verify(&l.engine(), ws.path(), r.task(), None, None, wait).unwrap();
    assert_eq!(same.len(), 1, "{same:?}");
    assert!(same[0].matches && same[0].confirmed, "a fresh copy matches: {same:?}");
    assert_eq!((same[0].source_rows, same[0].target_rows), (Some(5), Some(5)));

    // The target drifts: a row lost, one changed, and one that never was.
    let path = db.to_string_lossy().replace('\\', "/");
    duckdb(
        &l.bin,
        &format!(
            "ATTACH '{}' AS d; USE d; DELETE FROM rp_verify WHERE id = 2; UPDATE rp_verify SET note = 'THREE' WHERE id = 3; \
             INSERT INTO rp_verify (id, note) VALUES (99, 'stray');",
            q(&path)
        ),
    );

    let found = replication::verify(&l.engine(), ws.path(), r.task(), Some("public.rp_verify"), Some("local"), wait).unwrap();
    let v = &found[0];
    assert_eq!((v.missing, v.extra, v.different), (1, 1, 1), "{v:?}");
    assert_eq!(v.sample, vec!["2: missing", "3: different", "99: extra"]);
    assert!(!v.matches && !v.confirmed, "the task is not running, so nothing is confirmed: {v:?}");
    assert!(v.note.as_deref().unwrap_or("").contains("not running"), "{v:?}");

    let asked = replication::request_repair(ws.path(), "rp-verify", "public.rp_verify", None, "test").unwrap();
    assert_eq!(asked, vec!["local".to_string()]);
    let pass = r.cycle();
    ok(&pass);
    let events = state::read_events(ws.path(), "rp-verify", 10);
    assert_eq!(pass.repaired, vec![("local".to_string(), "public.rp_verify".to_string(), 3)], "{pass:?} {events:?}");
    assert!(events.iter().any(|e| e.message.contains("put right 3 row(s)")), "{events:?}");

    let rows = target(&l.bin, &db, "SELECT id, note FROM rp_verify ORDER BY id");
    assert_eq!(
        ids_and_notes(&rows),
        vec![(1, "one".into()), (2, "two".into()), (3, "three".into()), (4, "four".into()), (5, "five".into())],
        "{rows:?}"
    );
    // The repair used up what the verify kept: another needs a verify first.
    let again = replication::request_repair(ws.path(), "rp-verify", "public.rp_verify", None, "test").unwrap_err();
    assert!(again.contains("verify it first"), "{again}");
    let after = replication::verify(&l.engine(), ws.path(), r.task(), None, None, wait).unwrap();
    assert!(after[0].matches, "{after:?}");
}

/// On a PostgreSQL target a repair writes the rows that differ and no others:
/// every other row is still the version an earlier transaction wrote.
#[test]
fn a_repair_on_a_postgres_target_leaves_the_other_rows_alone() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-repair-pg", &["public.rp_repair_pg"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_repair_pg(id int PRIMARY KEY, note text, amount numeric(10,2), placed timestamptz, ok boolean)",
        "INSERT INTO public.rp_repair_pg VALUES (1, 'one', 1.50, '2026-01-02 03:04:05+00', true), (2, 'two', 2, now(), false), \
         (3, 'three', 3, NULL, NULL), (4, 'four', 4.25, now(), true), (5, 'five', NULL, now(), true)",
    ]);
    let ws = tempfile::tempdir().unwrap();
    l.task(
        ws.path(),
        json!({
            "name": "rp-repair-pg",
            "source": { "tables": ["public.rp_repair_pg"] },
            "targets": [{ "name": "replica", "componentId": "snk.postgres", "schema": "rp_replica",
                          "properties": l.props.clone() }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-repair-pg");
    settle(&mut r);
    let wait = std::time::Duration::from_secs(30);
    let same = replication::verify(&l.engine(), ws.path(), r.task(), None, None, wait).unwrap();
    assert!(same[0].matches, "typed values read back the same from PostgreSQL: {same:?}");

    l.exec(&[
        "DELETE FROM rp_replica.rp_repair_pg WHERE id = 2",
        "UPDATE rp_replica.rp_repair_pg SET amount = 30 WHERE id = 3",
        "INSERT INTO rp_replica.rp_repair_pg (id, note) VALUES (99, 'stray')",
    ]);
    let found = replication::verify(&l.engine(), ws.path(), r.task(), None, None, wait).unwrap();
    assert_eq!((found[0].missing, found[0].extra, found[0].different), (1, 1, 1), "{found:?}");
    // The transaction that wrote each row's current version.
    let written = || l.rows("SELECT id, xmin::text AS x FROM rp_replica.rp_repair_pg ORDER BY id");
    let before = written();
    replication::request_repair(ws.path(), "rp-repair-pg", "public.rp_repair_pg", Some("replica"), "test").unwrap();
    let pass = r.cycle();
    ok(&pass);
    assert_eq!(pass.repaired, vec![("replica".to_string(), "public.rp_repair_pg".to_string(), 3)], "{pass:?}");

    let rows = l.rows("SELECT id, amount::text AS amount FROM rp_replica.rp_repair_pg ORDER BY id");
    let got: Vec<(i64, String)> =
        rows.iter().map(|r| (r["id"].as_i64().unwrap_or(-1), r["amount"].as_str().unwrap_or("NULL").to_string())).collect();
    assert_eq!(
        got,
        vec![(1, "1.50".into()), (2, "2.00".into()), (3, "3.00".into()), (4, "4.25".into()), (5, "NULL".into())],
        "the missing row is back, the changed one put right, the stray gone: {rows:?}"
    );
    let after = written();
    let version = |rows: &[Value], id: i64| rows.iter().find(|r| r["id"] == json!(id)).map(|r| r["x"].clone());
    for id in [1, 4, 5] {
        assert_eq!(version(&after, id), version(&before, id), "row {id} was written again: {before:?} {after:?}");
    }
    assert_ne!(version(&after, 3), version(&before, 3), "row 3 was put right: {after:?}");
    let again = replication::verify(&l.engine(), ws.path(), r.task(), None, None, wait).unwrap();
    assert!(again[0].matches, "{again:?}");
}

/// While the task runs, a row a change is still on its way to is not
/// reported: the verify waits for the task to catch up and looks again, and
/// only the row that stays different is.
#[test]
fn a_verify_of_a_running_task_reports_only_rows_that_stay_different() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-verify-live", &["public.rp_verify_live"]);
    l.exec(&[
        "CREATE TABLE public.rp_verify_live(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_verify_live VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let task = l.task(
        ws.path(),
        json!({
            "name": "rp-verify-live",
            "source": { "tables": ["public.rp_verify_live"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-verify-live");
    settle(&mut r);
    let path = db.to_string_lossy().replace('\\', "/");
    duckdb(&l.bin, &format!("ATTACH '{}' AS d; USE d; UPDATE rp_verify_live SET note = 'THREE' WHERE id = 3;", q(&path)));
    // A change at the source the target does not have yet.
    l.exec(&["UPDATE public.rp_verify_live SET note = 'deux' WHERE id = 2"]);

    // This process stands in for the runner: it holds the task, and passes
    // run while the verify waits.
    let _held = state::claim(ws.path(), "rp-verify-live").unwrap();
    let (engine, wsp) = (l.engine(), ws.path().to_path_buf());
    let verifying = std::thread::spawn(move || {
        replication::verify(&engine, &wsp, &task, None, None, std::time::Duration::from_secs(90))
    });
    std::thread::sleep(std::time::Duration::from_secs(2));
    while !verifying.is_finished() {
        ok(&r.cycle());
        std::thread::sleep(std::time::Duration::from_millis(300));
    }
    let found = verifying.join().unwrap().unwrap();
    let v = &found[0];
    assert!(v.confirmed, "looked again once the task caught up: {v:?}");
    assert_eq!((v.missing, v.extra, v.different), (0, 0, 1), "{v:?}");
    assert_eq!(v.sample, vec!["3: different"]);
    assert!(v.changing <= 1, "{v:?}");
    let rows = target(&l.bin, &db, "SELECT id, note FROM rp_verify_live ORDER BY id");
    assert_eq!(ids_and_notes(&rows)[1], (2, "deux".to_string()), "the change arrived meanwhile: {rows:?}");
}

/// A target that keeps deleted rows: a delete marks its row with when it was
/// committed and keeps the values it last had, even a row written and deleted
/// before the target applied either; a key written again comes back live; a
/// truncate marks every row held then, at its time; a verify and a compare
/// count only live rows; and a reload keeps the rows the source no longer has
/// as they were marked, and marks a row only the target had.
#[test]
fn a_soft_delete_target_keeps_each_deleted_row_marked() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-soft", &["public.rp_soft"]);
    l.exec(&[
        "CREATE TABLE public.rp_soft(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_soft VALUES (1, 'one'), (2, 'two'), (3, 'three')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        json!({
            "name": "rp-soft",
            "source": { "tables": ["public.rp_soft"] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb", "softDelete": true,
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-soft");
    settle(&mut r);
    let status = serde_json::to_value(replication::status(ws.path(), "rp-soft").unwrap()).unwrap();
    assert_eq!(status["targets"][0]["softDelete"], json!(true), "the status says the target keeps deleted rows");
    let held = || {
        ids_and_notes(&target(
            &l.bin,
            &db,
            "SELECT id, coalesce(note, '-') || ':' || _duckle_deleted || ':' || (_duckle_deleted_at IS NOT NULL) AS note \
             FROM rp_soft ORDER BY id",
        ))
    };
    let live = |n: &str| format!("{n}:false:false");
    let gone = |n: &str| format!("{n}:true:true");
    assert_eq!(held(), vec![(1, live("one")), (2, live("two")), (3, live("three"))]);

    let now = || std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64();
    let before = now();
    l.exec(&[
        "UPDATE public.rp_soft SET note = 'uno' WHERE id = 1",
        "DO $$ BEGIN UPDATE public.rp_soft SET note = 'dos' WHERE id = 2; DELETE FROM public.rp_soft WHERE id = 2; END $$",
        "INSERT INTO public.rp_soft VALUES (4, 'four')",
        "DO $$ BEGIN INSERT INTO public.rp_soft VALUES (6, 'six'); DELETE FROM public.rp_soft WHERE id = 6; END $$",
        "DELETE FROM public.rp_soft WHERE id = 3",
    ]);
    let after = now();
    settle(&mut r);
    assert_eq!(
        held(),
        vec![(1, live("uno")), (2, gone("dos")), (3, gone("three")), (4, live("four")), (6, gone("six"))]
    );
    let at = target(&l.bin, &db, "SELECT epoch(_duckle_deleted_at) AS at FROM rp_soft WHERE id = 2")[0]["at"].as_f64().unwrap();
    assert!(at > before - 5.0 && at < after + 5.0, "marked when the delete was committed: {at} is not in {before}..{after}");

    l.exec(&["INSERT INTO public.rp_soft VALUES (2, 'two again')"]);
    settle(&mut r);
    assert_eq!(held()[1], (2, live("two again")), "a key written again comes back");

    l.exec(&["TRUNCATE public.rp_soft", "INSERT INTO public.rp_soft VALUES (5, 'five')"]);
    settle(&mut r);
    assert_eq!(
        held(),
        vec![
            (1, gone("uno")),
            (2, gone("two again")),
            (3, gone("three")),
            (4, gone("four")),
            (5, live("five")),
            (6, gone("six"))
        ]
    );
    let truncated = target(
        &l.bin,
        &db,
        "SELECT count(DISTINCT _duckle_deleted_at) AS n, CAST(max(_duckle_deleted_at) AS VARCHAR) AS at, \
         max(_duckle_deleted_at) > (SELECT _duckle_deleted_at FROM rp_soft WHERE id = 6) AS later \
         FROM rp_soft WHERE _duckle_deleted AND id IN (1, 2, 4)",
    );
    assert_eq!(truncated[0]["n"], json!(1), "every row the truncate left is marked at its time: {truncated:?}");
    assert_eq!(truncated[0]["later"], json!(true), "a row deleted before keeps its own time: {truncated:?}");

    let wait = std::time::Duration::from_secs(30);
    let v = replication::verify(&l.engine(), ws.path(), r.task(), None, None, wait).unwrap();
    assert!(v[0].matches, "only live rows are compared: {v:?}");
    assert_eq!((v[0].source_rows, v[0].target_rows), (Some(1), Some(1)), "{v:?}");
    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "only live rows are counted: {cmp:?}");

    // A row only the target had, then a reload.
    let path = db.to_string_lossy().replace('\\', "/");
    duckdb(&l.bin, &format!("ATTACH '{}' AS d; INSERT INTO d.rp_soft VALUES (99, 'stray', false, NULL);", q(&path)));
    replication::request_reload(ws.path(), "rp-soft", "public.rp_soft", None, "test").unwrap();
    settle(&mut r);
    assert_eq!(
        held(),
        vec![
            (1, gone("uno")),
            (2, gone("two again")),
            (3, gone("three")),
            (4, gone("four")),
            (5, live("five")),
            (6, gone("six")),
            (99, gone("stray"))
        ]
    );
    let kept = target(&l.bin, &db, "SELECT CAST(max(_duckle_deleted_at) AS VARCHAR) AS at FROM rp_soft WHERE id IN (1, 2, 4)");
    assert_eq!(kept[0]["at"], truncated[0]["at"], "a reload leaves the marks it found");
    let v = replication::verify(&l.engine(), ws.path(), r.task(), None, None, wait).unwrap();
    assert!(v[0].matches, "{v:?}");
}

/// A target that keeps deleted rows in a table of its own, copied into by a
/// truncate or not copied at all, is told which columns marking them it
/// needs, then carries on by itself once they are added.
#[test]
fn a_soft_target_of_its_own_is_told_which_columns_to_add() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-soft-own", &["public.rp_soft_own"]);
    l.exec(&[
        "CREATE TABLE public.rp_soft_own(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_soft_own VALUES (1, 'one')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let (kept, held) = (ws.path().join("kept.duckdb"), ws.path().join("held.duckdb"));
    let file = |db: &Path| q(&db.to_string_lossy().replace('\\', "/"));
    let own = "CREATE TABLE d.rp_soft_own(id int PRIMARY KEY, note text);";
    duckdb(&l.bin, &format!("ATTACH '{}' AS d; {own}", file(&kept)));
    duckdb(&l.bin, &format!("ATTACH '{}' AS d; {own} INSERT INTO d.rp_soft_own VALUES (1, 'one');", file(&held)));
    l.task(
        ws.path(),
        json!({
            "name": "rp-soft-own",
            "source": { "tables": ["public.rp_soft_own"] },
            "targets": [
                { "name": "kept", "componentId": "snk.duckdb", "softDelete": true, "initialLoad": "truncate",
                  "properties": { "database": kept.to_string_lossy() } },
                { "name": "held", "componentId": "snk.duckdb", "softDelete": true, "initialLoad": "none",
                  "properties": { "database": held.to_string_lossy() } }
            ]
        }),
    );
    let mut r = l.replicator(ws.path(), "rp-soft-own");
    let told = |target: &str, rep: &CycleReport| {
        let want = format!(
            "{target}: public.rp_soft_own on {target} keeps deleted rows, so its table needs column(s) \
             _duckle_deleted (true or false), _duckle_deleted_at (a timestamp); add them to the target table, \
             and the task carries on by itself"
        );
        assert!(rep.errors().contains(&want), "{target} is told what to add: {:?}", rep.errors());
    };
    told("kept", &r.cycle());
    l.exec(&["INSERT INTO public.rp_soft_own VALUES (2, 'two')"]);
    told("held", &r.cycle());

    for db in [&kept, &held] {
        duckdb(
            &l.bin,
            &format!(
                "ATTACH '{}' AS d; ALTER TABLE d.rp_soft_own ADD COLUMN _duckle_deleted BOOLEAN; \
                 ALTER TABLE d.rp_soft_own ADD COLUMN _duckle_deleted_at TIMESTAMPTZ;",
                file(db)
            ),
        );
    }
    // A target that failed is tried again after a wait: two seconds after one failure.
    std::thread::sleep(std::time::Duration::from_millis(2100));
    settle(&mut r);
    let live = "SELECT id, note || ':' || CAST(NOT coalesce(_duckle_deleted, false) AS VARCHAR) AS note FROM rp_soft_own ORDER BY id";
    for db in [&kept, &held] {
        assert_eq!(ids_and_notes(&target(&l.bin, db, live)), vec![(1, "one:true".into()), (2, "two:true".into())], "{db:?}");
    }
    let v = replication::verify(&l.engine(), ws.path(), r.task(), None, None, std::time::Duration::from_secs(30)).unwrap();
    assert!(v.iter().all(|v| v.matches), "{v:?}");
}

/// Every kind of target that keeps deleted rows, through its own sink: a
/// delete marks the row and keeps the values it last had, a row written and
/// deleted in one go arrives marked, and a truncate marks every row held
/// then. MySQL and SQL Server join when their servers are given.
#[test]
fn every_target_that_keeps_deleted_rows_marks_them() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset("rp-soft-all", &["public.rp_soft_all"]);
    l.exec(&[
        "CREATE SCHEMA rp_replica",
        "CREATE TABLE public.rp_soft_all(id int PRIMARY KEY, note text)",
        "INSERT INTO public.rp_soft_all VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let file = ws.path().join("copy.sqlite");
    let lite = file.to_string_lossy().replace('\\', "/");
    let mut targets = vec![
        json!({ "name": "pg", "componentId": "snk.postgres", "schema": "rp_replica", "softDelete": true,
                "properties": l.props.clone() }),
        json!({ "name": "lite", "componentId": "snk.sqlite", "softDelete": true,
                "properties": { "database": file.to_string_lossy() } }),
    ];
    let mysql = mysql_props();
    if let Some(my) = &mysql {
        mysql_exec(&l.bin, my, "DROP TABLE IF EXISTS rp_soft_all");
        let schema = my["database"].as_str().unwrap_or("duckle").to_string();
        targets.push(json!({ "name": "my", "componentId": "snk.mysql", "schema": schema, "softDelete": true,
                             "properties": my.clone() }));
    }
    let mssql = mssql_props();
    if let Some(ms) = &mssql {
        // Marks found in the target are kept, so an earlier run's go first.
        mssql_exec(ms, "DROP TABLE IF EXISTS dbo.rp_soft_all");
        targets.push(json!({ "name": "ms", "componentId": "snk.sqlserver", "schema": "dbo", "softDelete": true,
                             "properties": ms.clone() }));
    }
    l.task(ws.path(), json!({ "name": "rp-soft-all", "source": { "tables": ["public.rp_soft_all"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rp-soft-all");
    settle(&mut r);

    // What each target holds, as id and "note:deleted:has a time".
    let held = |name: &str| -> Vec<(i64, String)> {
        let rows = match name {
            "pg" => l.rows(
                "SELECT id, coalesce(note, '-') || ':' || _duckle_deleted::text || ':' || (_duckle_deleted_at IS NOT NULL)::text AS note \
                 FROM rp_replica.rp_soft_all ORDER BY id",
            ),
            "lite" => duckdb(
                &l.bin,
                &format!(
                    "LOAD sqlite; ATTACH '{}' AS s (TYPE sqlite, READ_ONLY); \
                     SELECT id, coalesce(note, '-') || ':' || CAST(CAST(_duckle_deleted AS BOOLEAN) AS VARCHAR) || ':' \
                     || CAST(_duckle_deleted_at IS NOT NULL AS VARCHAR) AS note FROM s.rp_soft_all ORDER BY id",
                    q(&lite)
                ),
            ),
            "my" => mysql_rows(
                &l.bin,
                mysql.as_ref().unwrap(),
                "SELECT id, CONCAT(COALESCE(note, '-'), ':', IF(_duckle_deleted, 'true', 'false'), ':', \
                 IF(_duckle_deleted_at IS NULL, 'false', 'true')) AS note FROM rp_soft_all ORDER BY id",
            ),
            _ => mssql_rows(
                &l,
                mssql.as_ref().unwrap(),
                "SELECT id, CONCAT(COALESCE(note, '-'), ':', CASE WHEN _duckle_deleted = 1 THEN 'true' ELSE 'false' END, ':', \
                 CASE WHEN _duckle_deleted_at IS NULL THEN 'false' ELSE 'true' END) AS note FROM dbo.rp_soft_all ORDER BY id",
            ),
        };
        ids_and_notes(&rows)
    };
    let names: Vec<String> = r.task().targets.iter().map(|t| t.name.clone()).collect();
    let (live, gone) = (|n: &str| format!("{n}:false:false"), |n: &str| format!("{n}:true:true"));
    for n in &names {
        assert_eq!(held(n), vec![(1, live("a")), (2, live("b")), (3, live("c"))], "{n}: the copy");
    }

    l.exec(&[
        "UPDATE public.rp_soft_all SET note = 'a2' WHERE id = 1",
        "DO $$ BEGIN UPDATE public.rp_soft_all SET note = 'b2' WHERE id = 2; DELETE FROM public.rp_soft_all WHERE id = 2; END $$",
        "INSERT INTO public.rp_soft_all VALUES (4, 'd')",
        "DO $$ BEGIN INSERT INTO public.rp_soft_all VALUES (6, 'f'); DELETE FROM public.rp_soft_all WHERE id = 6; END $$",
        "DELETE FROM public.rp_soft_all WHERE id = 3",
    ]);
    settle(&mut r);
    for n in &names {
        assert_eq!(
            held(n),
            vec![(1, live("a2")), (2, gone("b2")), (3, gone("c")), (4, live("d")), (6, gone("f"))],
            "{n}: a delete"
        );
    }

    l.exec(&["TRUNCATE public.rp_soft_all", "INSERT INTO public.rp_soft_all VALUES (5, 'e')"]);
    settle(&mut r);
    for n in &names {
        assert_eq!(
            held(n),
            vec![(1, gone("a2")), (2, gone("b2")), (3, gone("c")), (4, gone("d")), (5, live("e")), (6, gone("f"))],
            "{n}: a truncate"
        );
    }
    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "only live rows are counted: {cmp:?}");
    let v = replication::verify(&l.engine(), ws.path(), r.task(), None, None, std::time::Duration::from_secs(30)).unwrap();
    assert!(v.iter().all(|v| v.matches), "only live rows are compared: {v:?}");
}

fn mysql_props() -> Option<Value> {
    let host = std::env::var("DUCKLE_MYSQL_HOST").ok().filter(|h| !h.trim().is_empty())?;
    let var = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    Some(json!({
        "host": host,
        "port": var("DUCKLE_MYSQL_PORT", "3306").parse::<u64>().unwrap_or(3306),
        "database": var("DUCKLE_MYSQL_DB", "duckle"),
        "user": var("DUCKLE_MYSQL_USER", "root"),
        "password": var("DUCKLE_MYSQL_PASS", ""),
    }))
}

fn mysql_attach(p: &Value) -> String {
    format!(
        "LOAD mysql; ATTACH 'host={} port={} database={} user={} password={}' AS my (TYPE mysql);",
        p["host"].as_str().unwrap_or_default(),
        p["port"],
        p["database"].as_str().unwrap_or_default(),
        p["user"].as_str().unwrap_or_default(),
        q(p["password"].as_str().unwrap_or_default())
    )
}

fn mysql_exec(bin: &str, p: &Value, sql: &str) {
    duckdb(bin, &format!("{} CALL mysql_execute('my', '{}');", mysql_attach(p), q(sql)));
}

fn mysql_rows(bin: &str, p: &Value, sql: &str) -> Vec<Value> {
    duckdb(bin, &format!("{} SELECT * FROM mysql_query('my', '{}');", mysql_attach(p), q(sql)))
}

fn mssql_props() -> Option<Value> {
    let host = std::env::var("DUCKLE_MSSQL_HOST").ok().filter(|h| !h.trim().is_empty())?;
    let var = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_string());
    Some(json!({
        "host": host,
        "port": var("DUCKLE_MSSQL_PORT", "1433").parse::<u64>().unwrap_or(1433),
        "database": var("DUCKLE_MSSQL_DB", "master"),
        "user": var("DUCKLE_MSSQL_USER", "sa"),
        "password": var("DUCKLE_MSSQL_PASS", ""),
        "trustCert": true,
    }))
}

/// A T-SQL batch on the SQL Server given.
fn mssql_exec(p: &Value, sql: &str) {
    use tokio_util::compat::TokioAsyncWriteCompatExt;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut config = tiberius::Config::new();
        config.host(p["host"].as_str().unwrap_or_default());
        config.port(p["port"].as_u64().unwrap_or(1433) as u16);
        config.authentication(tiberius::AuthMethod::sql_server(
            p["user"].as_str().unwrap_or_default(),
            p["password"].as_str().unwrap_or_default(),
        ));
        config.database(p["database"].as_str().unwrap_or("master"));
        config.trust_cert();
        let tcp = tokio::net::TcpStream::connect(config.get_addr()).await.expect("connect to SQL Server");
        let mut client = tiberius::Client::connect(config, tcp.compat_write()).await.expect("log in to SQL Server");
        client
            .simple_query(sql)
            .await
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
            .into_results()
            .await
            .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    });
}

/// SQL Server rows, read through the engine's own SQL Server source.
fn mssql_rows(l: &Live, p: &Value, sql: &str) -> Vec<Value> {
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("rows.csv").to_string_lossy().replace('\\', "/");
    let mut props = p.clone();
    props["query"] = json!(sql);
    let doc: duckle_duckdb_engine::PipelineDoc = serde_json::from_value(json!({
        "nodes": [
            { "id": "s", "position": { "x": 0, "y": 0 },
              "data": { "label": "s", "componentId": "src.sqlserver", "properties": props } },
            { "id": "k", "position": { "x": 0, "y": 0 },
              "data": { "label": "k", "componentId": "snk.csv", "properties": { "path": out, "hasHeader": true } } }
        ],
        "edges": [{ "id": "e", "source": "s", "target": "k" }]
    }))
    .unwrap();
    let r = l.engine().execute_pipeline_named(&doc, "rp_read_mssql");
    assert_eq!(r.status, "ok", "reading SQL Server: {:?}", r.error);
    duckdb(&l.bin, &format!("SELECT * FROM read_csv_auto('{}')", q(&out)))
}
