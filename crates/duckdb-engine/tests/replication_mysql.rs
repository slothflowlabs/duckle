//! Duckle Replication from a real MySQL: its binary log read the way a
//! replica reads it.
//!
//! Needs DUCKLE_MYSQL_HOST (with DUCKLE_MYSQL_PORT, _DB, _USER and _PASS, as
//! the MySQL integration job sets them) and DUCKLE_DUCKDB_BIN; without them the
//! tests skip. The server must log row changes with full row images
//! (binlog_format=ROW, binlog_row_image=FULL, as MySQL 8 does by default), and
//! the user needs REPLICATION SLAVE and REPLICATION CLIENT, as root has. For a
//! throwaway server:
//!
//!   docker run -d -p 53306:3306 -e MYSQL_ROOT_PASSWORD=pw -e MYSQL_DATABASE=duckle mysql:8.4
//!   DUCKLE_MYSQL_HOST=127.0.0.1 DUCKLE_MYSQL_PORT=53306 DUCKLE_MYSQL_PASS=pw DUCKLE_MYSQL_DB=duckle
//!
//! Each test owns its tables and task by name and removes them first, so a run
//! that died halfway does not poison the next. They run one at a time, as one
//! test's statements would otherwise land in another's reading of the log.

use duckle_duckdb_engine::replication::{self, CycleReport, Replicator, Task};
use duckle_duckdb_engine::DuckdbEngine;
use mysql_async::prelude::Queryable;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Mutex;

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

struct Live {
    bin: String,
    host: String,
    port: u16,
    user: String,
    pass: String,
    db: String,
}

fn live() -> Option<Live> {
    let bin = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists())?;
    let host = std::env::var("DUCKLE_MYSQL_HOST").ok().filter(|h| !h.trim().is_empty())?;
    let var = |k: &str, d: &str| std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| d.to_string());
    Some(Live {
        bin,
        host,
        port: var("DUCKLE_MYSQL_PORT", "3306").parse().expect("DUCKLE_MYSQL_PORT is a port"),
        user: var("DUCKLE_MYSQL_USER", "root"),
        pass: var("DUCKLE_MYSQL_PASS", ""),
        db: var("DUCKLE_MYSQL_DB", "duckle"),
    })
}

macro_rules! live_or_skip {
    () => {
        match live() {
            Some(l) => l,
            None => {
                eprintln!("skipping: set DUCKLE_DUCKDB_BIN and DUCKLE_MYSQL_HOST to run");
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
    /// The properties a `src.mysql` node takes, as a task's source holds them.
    fn props(&self) -> Value {
        json!({ "host": self.host, "port": self.port, "database": self.db, "username": self.user, "password": self.pass })
    }

    /// Statements in the test database, one after another in one session, so
    /// `BEGIN` ... `COMMIT` makes one transaction of the ones between.
    fn sql(&self, statements: &[&str]) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let opts = mysql_async::OptsBuilder::default()
                .ip_or_hostname(self.host.clone())
                .tcp_port(self.port)
                .user(Some(self.user.clone()))
                .pass(Some(self.pass.clone()))
                .db_name(Some(self.db.clone()));
            let mut conn = mysql_async::Conn::new(opts).await.expect("connect to MySQL");
            for s in statements {
                conn.query_drop(*s).await.unwrap_or_else(|e| panic!("`{s}` failed: {e}"));
            }
            let _ = conn.disconnect().await;
        });
    }

    /// The first column of the first row a query returns, as text.
    fn value(&self, sql: &str) -> String {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let opts = mysql_async::OptsBuilder::default()
                .ip_or_hostname(self.host.clone())
                .tcp_port(self.port)
                .user(Some(self.user.clone()))
                .pass(Some(self.pass.clone()));
            let mut conn = mysql_async::Conn::new(opts).await.expect("connect to MySQL");
            let v: Option<String> = conn.query_first(sql).await.unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
            let _ = conn.disconnect().await;
            v.unwrap_or_default()
        })
    }

    /// Set a server variable for one test, put back as it was however the
    /// test ends.
    fn set_global<'a>(&'a self, name: &'static str, value: &str) -> GlobalVar<'a> {
        let was = self.value(&format!("SELECT @@GLOBAL.{name}"));
        self.sql(&[&format!("SET GLOBAL {name} = '{}'", q(value))]);
        GlobalVar { live: self, name, was }
    }

    /// Remove what an earlier run of a test left: its tables.
    fn reset(&self, tables: &[&str]) {
        for t in tables {
            self.sql(&[&format!("DROP TABLE IF EXISTS {t}")]);
        }
    }

    fn engine(&self) -> DuckdbEngine {
        DuckdbEngine::new(self.bin.clone().into())
    }

    fn task(&self, ws: &Path, def: Value) -> Task {
        let mut def = def;
        def["source"]["componentId"] = json!("src.mysql");
        def["source"]["properties"] = self.props();
        let t: Task = serde_json::from_value(def).expect("a task");
        replication::task::save(ws, &t).expect("saved");
        t
    }

    fn replicator(&self, ws: &Path, name: &str) -> Replicator {
        Replicator::new(self.engine(), ws, name, "test", Box::new(|_: &mut Task| Ok(()))).expect("replicator")
    }
}

struct GlobalVar<'a> {
    live: &'a Live,
    name: &'static str,
    was: String,
}

impl Drop for GlobalVar<'_> {
    fn drop(&mut self) {
        self.live.sql(&[&format!("SET GLOBAL {} = '{}'", self.name, q(&self.was))]);
    }
}

/// A PostgreSQL to replicate into, when DUCKLE_PG_HOST names one.
struct Pg {
    dsn: String,
    props: Value,
}

fn pg() -> Option<Pg> {
    let host = std::env::var("DUCKLE_PG_HOST").ok().filter(|h| !h.trim().is_empty())?;
    let var = |k: &str, d: &str| std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| d.to_string());
    let (port, db, user, pass) =
        (var("DUCKLE_PG_PORT", "5432"), var("DUCKLE_PG_DB", "postgres"), var("DUCKLE_PG_USER", "postgres"), var("DUCKLE_PG_PASS", ""));
    Some(Pg {
        dsn: format!("host={host} port={port} dbname={db} user={user} password={pass}"),
        props: json!({ "host": host, "port": port.parse::<u16>().unwrap_or(5432), "database": db, "user": user, "password": pass }),
    })
}

impl Pg {
    fn exec(&self, bin: &str, sql: &str) {
        duckdb(bin, &format!("LOAD postgres; ATTACH '{}' AS pg (TYPE postgres); CALL postgres_execute('pg', '{}');", q(&self.dsn), q(sql)));
    }

    fn rows(&self, bin: &str, sql: &str) -> Vec<Value> {
        duckdb(
            bin,
            &format!("LOAD postgres; ATTACH '{}' AS pg (TYPE postgres, READ_ONLY); SELECT * FROM postgres_query('pg', '{}');", q(&self.dsn), q(sql)),
        )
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
fn a_mysql_table_is_copied_then_every_change_is_applied_in_order() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_basic"]);
    l.sql(&[
        "CREATE TABLE rm_basic(id int PRIMARY KEY, note varchar(40), amount decimal(10,2), placed datetime(6), ok boolean)",
        "INSERT INTO rm_basic VALUES (1, 'one', 1.50, '2026-01-02 03:04:05', true), (2, 'two', NULL, NULL, false), (3, 'three', 3, NULL, NULL)",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_basic", l.db);
    l.task(
        ws.path(),
        json!({
            "name": "rm-basic",
            "source": { "tables": [table] },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": db.to_string_lossy() } }]
        }),
    );
    let mut r = l.replicator(ws.path(), "rm-basic");
    let first = settle(&mut r);
    let loaded: Vec<_> = first.iter().flat_map(|c| c.loaded.clone()).collect();
    assert_eq!(loaded, vec![("local".to_string(), table.clone(), Some(3))], "{first:?}");
    let all = "SELECT id, note, CAST(amount AS VARCHAR) AS amount, CAST(ok AS BOOLEAN) AS ok FROM rm_basic ORDER BY id";
    assert_eq!(
        ids_and_notes(&target(&l.bin, &db, all)),
        vec![(1, "one".into()), (2, "two".into()), (3, "three".into())]
    );

    l.sql(&[
        "INSERT INTO rm_basic VALUES (4, 'four', 4.25, now(6), true)",
        "UPDATE rm_basic SET note = 'uno', amount = 1.75 WHERE id = 1",
        "DELETE FROM rm_basic WHERE id = 2",
        "UPDATE rm_basic SET id = 30 WHERE id = 3",
    ]);
    let passes = settle(&mut r);
    assert!(passes[0].stored.is_some(), "the changes were captured: {passes:?}");
    let rows = target(&l.bin, &db, all);
    assert_eq!(
        ids_and_notes(&rows),
        vec![(1, "uno".into()), (4, "four".into()), (30, "three".into())],
        "inserted, updated, deleted, moved: {rows:?}"
    );
    assert_eq!(rows[0]["amount"], json!("1.75"), "decimal arrives as a number: {rows:?}");
    assert_eq!(rows[1]["ok"], json!(true), "a boolean arrives true: {rows:?}");

    let status = replication::status(ws.path(), "rm-basic").unwrap();
    let t = &status.targets[0];
    assert_eq!(t.backlog, 0, "{status:?}");
    assert_eq!(t.applied_seq, status.captured_seq);
    let counts = &t.tables[0];
    assert_eq!((counts.inserts, counts.updates, counts.deletes), (1, 2, 1), "{counts:?}");

    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "{cmp:?}");
    assert_eq!(cmp[0].source_rows, Some(3));
}

fn local_target(db: &Path) -> Value {
    json!([{ "name": "local", "componentId": "snk.duckdb", "properties": { "database": db.to_string_lossy() } }])
}

/// A table's first copy waits until its changes are being read: a copy taken
/// while the source could not be read would miss every change made between it
/// and the moment reading began, for good.
#[test]
fn a_table_is_not_copied_before_its_changes_are_being_read() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_gate"]);
    l.sql(&["CREATE TABLE rm_gate(id int NOT NULL, note varchar(20))", "INSERT INTO rm_gate VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_gate", l.db);
    l.task(ws.path(), json!({ "name": "rm-gate", "source": { "tables": [table] }, "targets": local_target(&db) }));
    let mut r = l.replicator(ws.path(), "rm-gate");
    let refused = r.cycle();
    let why = refused.capture_error.clone().unwrap_or_default();
    assert!(why.contains("no primary key"), "a mirror needs a key: {refused:?}");
    assert!(refused.loaded.is_empty(), "copied while its changes were not being read: {refused:?}");

    l.sql(&["INSERT INTO rm_gate VALUES (2, 'b')", "ALTER TABLE rm_gate ADD PRIMARY KEY (id)"]);
    settle(&mut r);
    let rows = target(&l.bin, &db, "SELECT id, note FROM rm_gate ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a".into()), (2, "b".into())], "the row added before reading began");
}

/// Stopped and started again, a task carries on from the last batch it
/// stored: what changed while it was stopped arrives once, nothing twice, and
/// nothing is copied again.
#[test]
fn a_task_started_again_carries_on_from_where_it_stopped() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_resume"]);
    l.sql(&["CREATE TABLE rm_resume(id int PRIMARY KEY, note varchar(20))", "INSERT INTO rm_resume VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_resume", l.db);
    l.task(ws.path(), json!({ "name": "rm-resume", "source": { "tables": [table] }, "targets": local_target(&db) }));
    let mut r = l.replicator(ws.path(), "rm-resume");
    settle(&mut r);
    l.sql(&["INSERT INTO rm_resume VALUES (2, 'b')"]);
    settle(&mut r);
    drop(r);

    l.sql(&[
        "INSERT INTO rm_resume VALUES (3, 'c')",
        "UPDATE rm_resume SET note = 'a2' WHERE id = 1",
        "DELETE FROM rm_resume WHERE id = 2",
    ]);
    let mut r = l.replicator(ws.path(), "rm-resume");
    let passes = settle(&mut r);
    assert!(passes.iter().all(|p| p.loaded.is_empty()), "copied again: {passes:?}");
    let rows = target(&l.bin, &db, "SELECT id, note FROM rm_resume ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a2".into()), (3, "c".into())]);
    let status = replication::status(ws.path(), "rm-resume").unwrap();
    let t = &status.targets[0].tables[0];
    assert_eq!((t.inserts, t.updates, t.deletes), (2, 1, 1), "each change once: {t:?}");
}

/// A TRUNCATE is applied where it happened among the other changes: rows
/// inserted before it are gone, rows inserted after it stay.
#[test]
fn a_truncate_at_the_source_empties_the_target_in_its_place() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_trunc"]);
    l.sql(&["CREATE TABLE rm_trunc(id int PRIMARY KEY, note varchar(20))", "INSERT INTO rm_trunc VALUES (1, 'a'), (2, 'b')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_trunc", l.db);
    l.task(ws.path(), json!({ "name": "rm-trunc", "source": { "tables": [table] }, "targets": local_target(&db) }));
    let mut r = l.replicator(ws.path(), "rm-trunc");
    settle(&mut r);
    l.sql(&["INSERT INTO rm_trunc VALUES (3, 'c')", "TRUNCATE TABLE rm_trunc", "INSERT INTO rm_trunc VALUES (9, 'nine')"]);
    settle(&mut r);
    let rows = target(&l.bin, &db, "SELECT id, note FROM rm_trunc ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(9, "nine".into())]);
    let status = replication::status(ws.path(), "rm-trunc").unwrap();
    assert_eq!(status.targets[0].tables[0].truncates, 1, "{status:?}");

    // One with no row after it, alone in its batch.
    l.sql(&["TRUNCATE TABLE rm_trunc"]);
    settle(&mut r);
    assert_eq!(ids_and_notes(&target(&l.bin, &db, "SELECT id, note FROM rm_trunc ORDER BY id")), vec![], "a truncate alone");
}

/// A transaction is stored whole, even one with more changes than a batch
/// holds: a target never shows half of one.
#[test]
fn a_transaction_is_stored_whole_even_past_the_batch_size() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_txn"]);
    l.sql(&["CREATE TABLE rm_txn(id int PRIMARY KEY, note varchar(20))"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_txn", l.db);
    l.task(
        ws.path(),
        json!({ "name": "rm-txn", "source": { "tables": [table] }, "targets": local_target(&db),
                "options": { "maxBatchChanges": 2 } }),
    );
    let mut r = l.replicator(ws.path(), "rm-txn");
    settle(&mut r);
    l.sql(&[
        "BEGIN",
        "INSERT INTO rm_txn VALUES (1, 'a')",
        "INSERT INTO rm_txn VALUES (2, 'b')",
        "INSERT INTO rm_txn VALUES (3, 'c')",
        "INSERT INTO rm_txn VALUES (4, 'd')",
        "INSERT INTO rm_txn VALUES (5, 'e')",
        "COMMIT",
        "INSERT INTO rm_txn VALUES (6, 'f')",
    ]);
    let first = r.cycle();
    ok(&first);
    assert_eq!(first.stored.map(|s| s.1), Some(5), "the whole transaction in one batch: {first:?}");
    let second = r.cycle();
    ok(&second);
    assert_eq!(second.stored.map(|s| s.1), Some(1), "the next transaction in the next: {second:?}");
    let rows = target(&l.bin, &db, "SELECT count(*)::INT AS n FROM rm_txn");
    assert_eq!(rows[0]["n"], json!(6));
}

/// A task whose place in the log the server no longer keeps is refused, with
/// the way out, instead of carrying on with the changes in between missing;
/// after a reset it copies every table again and carries on.
#[test]
fn a_place_the_server_no_longer_keeps_is_refused_until_reset() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_purged"]);
    l.sql(&["CREATE TABLE rm_purged(id int PRIMARY KEY, note varchar(20))", "INSERT INTO rm_purged VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_purged", l.db);
    let task = l.task(ws.path(), json!({ "name": "rm-purged", "source": { "tables": [table] }, "targets": local_target(&db) }));
    let mut r = l.replicator(ws.path(), "rm-purged");
    settle(&mut r);
    drop(r);
    // As if the server purged the log the task was reading: a file it no
    // longer has.
    let mut cap = replication::state::read_capture(ws.path(), "rm-purged");
    cap.end_lsn = Some("binlog.000000:4".into());
    replication::state::write_capture(ws.path(), "rm-purged", &cap).unwrap();
    l.sql(&["INSERT INTO rm_purged VALUES (2, 'b')"]);

    let mut r = l.replicator(ws.path(), "rm-purged");
    let refused = r.cycle();
    let why = refused.capture_error.clone().unwrap_or_default();
    assert!(why.contains("purged") && why.contains("Reset the task"), "{refused:?}");
    drop(r);

    replication::reset(&l.engine(), ws.path(), &task, "test").unwrap();
    let mut r = l.replicator(ws.path(), "rm-purged");
    let passes = settle(&mut r);
    assert!(passes.iter().any(|p| !p.loaded.is_empty()), "copied again after the reset: {passes:?}");
    let rows = target(&l.bin, &db, "SELECT id, note FROM rm_purged ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a".into()), (2, "b".into())]);
}

/// Wherever a connection fails - the server refusing the password, or no
/// server at all - what the task reports and keeps never holds the password.
#[test]
fn a_failed_connection_never_repeats_the_password() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_secret"]);
    l.sql(&["CREATE TABLE rm_secret(id int PRIMARY KEY)"]);
    let secret = "Wr0ng-Secret-Pw";
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let ws = tempfile::tempdir().unwrap();
    for (name, port) in [("rm-secret-pw", l.port), ("rm-secret-port", closed)] {
        let def = json!({
            "name": name,
            "source": { "componentId": "src.mysql", "tables": [format!("{}.rm_secret", l.db)],
                        "properties": { "host": l.host, "port": port, "database": l.db, "username": l.user, "password": secret } },
            "targets": local_target(&ws.path().join("copy.duckdb"))
        });
        let task: Task = serde_json::from_value(def).unwrap();
        replication::task::save(ws.path(), &task).unwrap();
        let mut r = l.replicator(ws.path(), name);
        let rep = r.cycle();
        assert!(!rep.errors().is_empty(), "{name}: the connection was meant to fail");
        assert!(!format!("{rep:?}").contains(secret), "{name}: {rep:?}");
        let live = replication::validate_live(&l.engine(), &task);
        assert!(!format!("{live:?}").contains(secret), "{name}: {live:?}");
        for entry in walk(&replication::state::runtime_dir(ws.path(), name)) {
            let text = std::fs::read_to_string(&entry).unwrap_or_default();
            assert!(!text.contains(secret), "{name}: {} holds the password", entry.display());
        }
    }
}

fn walk(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p);
        }
    }
    out
}

/// A row reads the same on a target whether it came with the first copy or
/// from the log afterwards, for every kind of MySQL column and for NULLs:
/// otherwise a replica would hold two spellings of one value.
#[test]
fn every_column_type_reads_the_same_copied_or_captured() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    l.reset(&["rm_types"]);
    let values = r#"1, -5, 250, -300, 65000, -70000, 16000000, -2000000000, 4000000000, -9000000000000000000,
        18446744073709551615, 12.34, 12345678901234567890123456789012345678901234.12345, 1.5, 2.25, b'1',
        b'101001011111', '2024-02-29', '2024-02-29 13:45:01.123456', '2024-02-29 13:45:01.123', '-838:59:59',
        '01:02:03.250', 2024, '{"bb": 1, "a": [1, 2.5, "x"], "c": null, "dd": {"e": true}}', 'ab', 'hello',
        'long text', 'b', 'x,y', 0x01020304, 0xCAFE, 0xDEADBEEF, ST_GeomFromText('POINT(1 2)')"#;
    let insert = |id: i64| format!("INSERT INTO rm_types VALUES ({id}, {values})");
    let nulls = |id: i64| format!("INSERT INTO rm_types (id) VALUES ({id})");
    l.sql(&[
        "CREATE TABLE rm_types (id int PRIMARY KEY, b1 tinyint(1), t tinyint, tu tinyint unsigned, s smallint,
            su smallint unsigned, m mediumint, mu mediumint unsigned, i int, iu int unsigned, bi bigint,
            bu bigint unsigned, d decimal(10,2), dw decimal(50,5), f float, dbl double, bit1 bit(1), bit12 bit(12),
            dt date, dtm datetime(6), ts timestamp(3) NULL, tm time, tm3 time(3), y year, j json, c char(3),
            vc varchar(10), tx text, e enum('a','b'), st set('x','y'), bn binary(4), vb varbinary(8), bl blob,
            g geometry)",
        &insert(1),
        &nulls(3),
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_types", l.db);
    l.task(ws.path(), json!({ "name": "rm-types", "source": { "tables": [table] }, "targets": local_target(&db) }));
    let mut r = l.replicator(ws.path(), "rm-types");
    settle(&mut r);
    l.sql(&[&insert(2), &nulls(4)]);
    let passes = settle(&mut r);
    assert!(passes[0].stored.is_some(), "{passes:?}");

    let rows = target(&l.bin, &db, "SELECT * EXCLUDE (id) FROM rm_types ORDER BY id");
    assert_eq!(rows.len(), 4, "{rows:?}");
    for (copied, captured) in [(&rows[0], &rows[1]), (&rows[2], &rows[3])] {
        let differ: Vec<String> = copied
            .as_object()
            .unwrap()
            .iter()
            .filter(|(k, v)| captured.get(k.as_str()) != Some(v))
            .map(|(k, v)| format!("{k}: copied {v}, captured {}", captured.get(k.as_str()).unwrap_or(&Value::Null)))
            .collect();
        assert!(differ.is_empty(), "the same row reads differently:\n{}", differ.join("\n"));
    }
}

/// A TIMESTAMP is read in the server's time zone by a first copy, so a change
/// to one is too: on a server that is not on UTC, both read the same.
#[test]
fn a_timestamp_reads_the_same_copied_or_captured_on_a_server_not_on_utc() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _zone = l.set_global("time_zone", "+05:30");
    l.reset(&["rm_tz"]);
    l.sql(&[
        "CREATE TABLE rm_tz(id int PRIMARY KEY, ts timestamp(3) NULL)",
        "INSERT INTO rm_tz VALUES (1, '2024-02-29 13:45:01.123')",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_tz", l.db);
    l.task(ws.path(), json!({ "name": "rm-tz", "source": { "tables": [table] }, "targets": local_target(&db) }));
    let mut r = l.replicator(ws.path(), "rm-tz");
    settle(&mut r);
    l.sql(&["INSERT INTO rm_tz VALUES (2, '2024-02-29 13:45:01.123')"]);
    settle(&mut r);
    let rows = target(&l.bin, &db, "SELECT id, CAST(ts AS VARCHAR) AS ts FROM rm_tz ORDER BY id");
    assert_eq!(rows[0]["ts"], json!("2024-02-29 13:45:01.123"), "the copy reads the server's wall clock: {rows:?}");
    assert_eq!(rows[1]["ts"], rows[0]["ts"], "{rows:?}");
}

/// The log does not name columns unless binlog_row_metadata is FULL, so rows
/// logged before a column was added cannot be matched to the table as it is
/// now. The task stops and says how to carry on, rather than put a value in
/// the wrong column.
#[test]
fn a_column_added_while_the_task_is_behind_stops_it_with_the_way_out() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _minimal = l.set_global("binlog_row_metadata", "MINIMAL");
    l.reset(&["rm_behind"]);
    l.sql(&["CREATE TABLE rm_behind(id int PRIMARY KEY, note varchar(20))", "INSERT INTO rm_behind VALUES (1, 'a')"]);
    let ws = tempfile::tempdir().unwrap();
    let db = ws.path().join("copy.duckdb");
    let table = format!("{}.rm_behind", l.db);
    l.task(ws.path(), json!({ "name": "rm-behind", "source": { "tables": [table] }, "targets": local_target(&db) }));
    let mut r = l.replicator(ws.path(), "rm-behind");
    settle(&mut r);
    l.sql(&[
        "INSERT INTO rm_behind VALUES (2, 'b')",
        "ALTER TABLE rm_behind ADD COLUMN extra int",
        "INSERT INTO rm_behind VALUES (3, 'c', 7)",
    ]);
    let stopped = r.cycle();
    let why = stopped.capture_error.clone().unwrap_or_default();
    assert!(why.contains("binlog_row_metadata") && why.contains("FULL") && why.contains("reset"), "{stopped:?}");
    assert!(stopped.stored.is_none(), "nothing stored from a log it cannot read safely: {stopped:?}");
}

/// Kept in step in PostgreSQL: copied with its key, then changed, and a column
/// added at the source is added to the replica, typed as the copy would have
/// typed it, even when the task reads the rows logged before it was added -
/// which needs the log to name its columns (binlog_row_metadata = FULL).
#[test]
fn a_mysql_table_is_kept_in_step_in_postgresql_as_columns_are_added() {
    let l = live_or_skip!();
    let Some(p) = pg() else {
        eprintln!("skipping: set DUCKLE_PG_HOST to replicate into PostgreSQL");
        return;
    };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let _full = l.set_global("binlog_row_metadata", "FULL");
    l.reset(&["rm_topg"]);
    p.exec(&l.bin, "DROP SCHEMA IF EXISTS rm_mysql_replica CASCADE");
    p.exec(&l.bin, "CREATE SCHEMA rm_mysql_replica");
    l.sql(&[
        "CREATE TABLE rm_topg(id int PRIMARY KEY, note varchar(20), amount decimal(10,2), flag tinyint(1))",
        "INSERT INTO rm_topg VALUES (1, 'a', 1.50, 1)",
    ]);
    let ws = tempfile::tempdir().unwrap();
    let table = format!("{}.rm_topg", l.db);
    l.task(
        ws.path(),
        json!({ "name": "rm-topg", "source": { "tables": [table] },
                "targets": [{ "name": "pg", "componentId": "snk.postgres", "schema": "rm_mysql_replica", "properties": p.props }] }),
    );
    let mut r = l.replicator(ws.path(), "rm-topg");
    settle(&mut r);
    let pk = p.rows(
        &l.bin,
        "SELECT count(*)::int AS n FROM pg_index WHERE indrelid = 'rm_mysql_replica.rm_topg'::regclass AND indisprimary",
    );
    assert_eq!(pk[0]["n"], json!(1), "the copy has a primary key");

    l.sql(&[
        "UPDATE rm_topg SET note = 'a2' WHERE id = 1",
        "INSERT INTO rm_topg VALUES (2, 'b', NULL, 0)",
        "ALTER TABLE rm_topg ADD COLUMN extra int",
        "INSERT INTO rm_topg VALUES (3, 'c', 3.25, 1, 7)",
    ]);
    settle(&mut r);
    let rows = p.rows(
        &l.bin,
        "SELECT id, note, amount::text AS amount, flag, extra FROM rm_mysql_replica.rm_topg ORDER BY id",
    );
    assert_eq!(
        rows,
        vec![
            json!({"id": 1, "note": "a2", "amount": "1.50", "flag": true, "extra": null}),
            json!({"id": 2, "note": "b", "amount": null, "flag": false, "extra": null}),
            json!({"id": 3, "note": "c", "amount": "3.25", "flag": true, "extra": 7}),
        ]
    );
    let ty = p.rows(
        &l.bin,
        "SELECT data_type FROM information_schema.columns WHERE table_schema = 'rm_mysql_replica' AND table_name = 'rm_topg' AND column_name = 'extra'",
    );
    assert_eq!(ty[0]["data_type"], json!("integer"));
    p.exec(&l.bin, "DROP SCHEMA IF EXISTS rm_mysql_replica CASCADE");
}
