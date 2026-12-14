//! Duckle Replication from a real SQL Server: the change tables its change
//! data capture fills from the transaction log.
//!
//! Needs DUCKLE_MSSQL_HOST (with DUCKLE_MSSQL_PORT, _USER and _PASS, as the
//! other live SQL Server tests) and DUCKLE_DUCKDB_BIN; without them the tests
//! skip. The login must be able to make databases and turn change data capture
//! on, as sa can. The capture job is not relied on: the tests scan the log
//! themselves (sys.sp_cdc_scan), so no SQL Server Agent is needed. For a
//! throwaway server:
//!
//!   docker run -d -p 14330:1433 -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD=Duckle!Passw0rd mcr.microsoft.com/mssql/server:2022-latest
//!   DUCKLE_MSSQL_HOST=127.0.0.1 DUCKLE_MSSQL_PORT=14330 DUCKLE_MSSQL_PASS=Duckle!Passw0rd
//!
//! Each test makes a database of its own, dropping it first, so a run that
//! died halfway does not poison the next. They run one at a time, so no two
//! scans of the log or copies overlap.

use duckle_duckdb_engine::replication::{self, CycleReport, Replicator, Task};
use duckle_duckdb_engine::DuckdbEngine;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Mutex;

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

type Client = tiberius::Client<tokio_util::compat::Compat<tokio::net::TcpStream>>;

struct Live {
    bin: String,
    host: String,
    port: u16,
    user: String,
    pass: String,
}

fn live() -> Option<Live> {
    let bin = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists())?;
    let host = std::env::var("DUCKLE_MSSQL_HOST").ok().filter(|h| !h.trim().is_empty())?;
    let var = |k: &str, d: &str| std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| d.to_string());
    Some(Live {
        bin,
        host,
        port: var("DUCKLE_MSSQL_PORT", "1433").parse().expect("DUCKLE_MSSQL_PORT is a port"),
        user: var("DUCKLE_MSSQL_USER", "sa"),
        pass: var("DUCKLE_MSSQL_PASS", ""),
    })
}

macro_rules! live_or_skip {
    () => {
        match live() {
            Some(l) => l,
            None => {
                eprintln!("skipping: set DUCKLE_DUCKDB_BIN and DUCKLE_MSSQL_HOST to run");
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
    /// The properties a `src.sqlserver` node takes, as a task's source holds them.
    fn props(&self, db: &str) -> Value {
        json!({ "host": self.host, "port": self.port, "database": db, "user": self.user, "password": self.pass, "trustCert": true })
    }

    async fn connect(&self, db: &str) -> Client {
        use tokio_util::compat::TokioAsyncWriteCompatExt;
        let mut config = tiberius::Config::new();
        config.host(&self.host);
        config.port(self.port);
        config.authentication(tiberius::AuthMethod::sql_server(&self.user, &self.pass));
        config.database(db);
        config.trust_cert();
        let tcp = tokio::net::TcpStream::connect(config.get_addr()).await.expect("connect to SQL Server");
        tiberius::Client::connect(config, tcp.compat_write()).await.expect("log in to SQL Server")
    }

    /// T-SQL batches in `db`, one after another in one session.
    fn sql(&self, db: &str, batches: &[&str]) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let mut client = self.connect(db).await;
            for b in batches {
                client
                    .simple_query(*b)
                    .await
                    .unwrap_or_else(|e| panic!("`{b}` failed: {e}"))
                    .into_results()
                    .await
                    .unwrap_or_else(|e| panic!("`{b}` failed: {e}"));
            }
        });
    }

    /// A database of its own, made again from nothing.
    fn fresh_database(&self, db: &str) {
        self.sql(
            "master",
            &[
                &format!("IF DB_ID(N'{db}') IS NOT NULL BEGIN ALTER DATABASE [{db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{db}]; END"),
                &format!("CREATE DATABASE [{db}]"),
            ],
        );
    }

    /// A database of its own with change data capture on, the tables `create`
    /// makes, and the dbo tables named in `captured` captured.
    fn database(&self, db: &str, create: &[&str], captured: &[&str]) {
        self.fresh_database(db);
        self.sql(db, &["EXEC sys.sp_cdc_enable_db"]);
        self.sql(db, create);
        for t in captured {
            self.capture(db, t, None);
        }
    }

    /// Turn change data capture on for dbo.`table`, as a capture instance
    /// named `instance` when one is given.
    fn capture(&self, db: &str, table: &str, instance: Option<&str>) {
        let named = instance.map(|i| format!(", @capture_instance = N'{i}'")).unwrap_or_default();
        self.sql(
            db,
            &[&format!("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'{table}', @role_name = NULL{named}")],
        );
    }

    /// Harvest the log into the change tables now, as the capture job would.
    fn scan(&self, db: &str) {
        self.sql(db, &["EXEC sys.sp_cdc_scan @maxtrans = 500, @maxscans = 10, @continuous = 0, @pollinginterval = 0"]);
    }

    fn engine(&self) -> DuckdbEngine {
        DuckdbEngine::new(self.bin.clone().into())
    }

    fn task(&self, ws: &Path, db: &str, def: Value) -> Task {
        let mut def = def;
        def["source"]["componentId"] = json!("src.sqlserver");
        def["source"]["properties"] = self.props(db);
        let t: Task = serde_json::from_value(def).expect("a task");
        replication::task::save(ws, &t).expect("saved");
        t
    }

    fn replicator(&self, ws: &Path, name: &str) -> Replicator {
        Replicator::new(self.engine(), ws, name, "test", Box::new(|_: &mut Task| Ok(()))).expect("replicator")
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

fn local_target(db: &Path) -> Value {
    json!([{ "name": "local", "componentId": "snk.duckdb", "properties": { "database": db.to_string_lossy() } }])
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
/// update, delete and change of key applied in commit order, with typed
/// values, and nothing applied twice.
#[test]
fn a_sqlserver_table_is_copied_then_every_change_is_applied_in_order() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_basic";
    l.database(
        db,
        &[
            "CREATE TABLE dbo.orders (id int PRIMARY KEY, note nvarchar(40), amount decimal(10,2), placed datetime2(3), ok bit)",
            "INSERT dbo.orders VALUES (1, N'one', 1.50, '2026-01-02 03:04:05', 1), (2, N'two', NULL, NULL, 0), (3, N'three', 3, NULL, NULL)",
        ],
        &["orders"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), db, json!({ "name": "rs-basic", "source": { "tables": ["dbo.orders"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rs-basic");
    let first = settle(&mut r);
    let loaded: Vec<_> = first.iter().flat_map(|c| c.loaded.clone()).collect();
    assert_eq!(loaded, vec![("local".to_string(), "dbo.orders".to_string(), Some(3))], "{first:?}");
    let all = "SELECT id, note, CAST(amount AS VARCHAR) AS amount, ok FROM orders ORDER BY id";
    assert_eq!(ids_and_notes(&target(&l.bin, &copy, all)), vec![(1, "one".into()), (2, "two".into()), (3, "three".into())]);

    l.sql(
        db,
        &[
            "INSERT dbo.orders VALUES (4, N'four', 4.25, SYSDATETIME(), 1)",
            "UPDATE dbo.orders SET note = N'uno', amount = 1.75 WHERE id = 1",
            "DELETE dbo.orders WHERE id = 2",
            "UPDATE dbo.orders SET id = 30 WHERE id = 3",
        ],
    );
    l.scan(db);
    let passes = settle(&mut r);
    assert!(passes[0].stored.is_some(), "the changes were captured: {passes:?}");
    let rows = target(&l.bin, &copy, all);
    assert_eq!(
        ids_and_notes(&rows),
        vec![(1, "uno".into()), (4, "four".into()), (30, "three".into())],
        "inserted, updated, deleted, moved: {rows:?}"
    );
    assert_eq!(rows[0]["amount"], json!("1.75"), "decimal arrives as a number: {rows:?}");
    assert_eq!(rows[1]["ok"], json!(true), "a bit arrives true: {rows:?}");

    let status = replication::status(ws.path(), "rs-basic").unwrap();
    let t = &status.targets[0];
    assert_eq!(t.backlog, 0, "{status:?}");
    assert_eq!(t.applied_seq, status.captured_seq);
    // SQL Server records a change of primary key as a delete and an insert.
    let counts = &t.tables[0];
    assert_eq!((counts.inserts, counts.updates, counts.deletes), (2, 1, 2), "{counts:?}");

    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "{cmp:?}");
    assert_eq!(cmp[0].source_rows, Some(3));
}

/// A table with no primary key is matched on a unique key of NOT NULL
/// columns, and a row whose key an update changes is moved: nothing is left
/// behind under the old key.
#[test]
fn a_row_whose_unique_key_changes_is_moved_on_the_target() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_ukey";
    l.database(
        db,
        &["CREATE TABLE dbo.codes (code varchar(10) NOT NULL, v int, CONSTRAINT uq_codes UNIQUE (code))", "INSERT dbo.codes VALUES ('a', 1), ('c', 3)"],
        &["codes"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), db, json!({ "name": "rs-ukey", "source": { "tables": ["dbo.codes"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rs-ukey");
    settle(&mut r);
    l.sql(db, &["UPDATE dbo.codes SET code = 'b' WHERE code = 'a'", "UPDATE dbo.codes SET v = 4 WHERE code = 'c'"]);
    l.scan(db);
    settle(&mut r);
    let rows = target(&l.bin, &copy, "SELECT code, v FROM codes ORDER BY code");
    assert_eq!(rows, vec![json!({"code": "b", "v": 1}), json!({"code": "c", "v": 4})]);
}

/// A table's first copy waits until its changes are captured: a copy taken
/// before that would miss every change made between it and the moment capture
/// began, for good.
#[test]
fn a_table_is_not_copied_before_its_changes_are_captured() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_gate";
    l.database(
        db,
        &["CREATE TABLE dbo.gate (id int PRIMARY KEY, note nvarchar(20))", "INSERT dbo.gate VALUES (1, N'a')", "CREATE TABLE dbo.other (id int PRIMARY KEY)"],
        &["other"],
    );
    // The log already scanned, as on a server whose capture job runs.
    l.scan(db);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), db, json!({ "name": "rs-gate", "source": { "tables": ["dbo.gate"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rs-gate");
    let refused = r.cycle();
    let why = refused.capture_error.clone().unwrap_or_default();
    assert!(
        why.contains("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'gate'"),
        "says how to capture it: {refused:?}"
    );
    assert!(refused.loaded.is_empty(), "copied while its changes were not captured: {refused:?}");

    // Captured now, and not scanned for yet: until it is, SQL Server reports no
    // oldest change for the instance, which is no reason to refuse it.
    l.sql(db, &["INSERT dbo.gate VALUES (2, N'b')"]);
    l.capture(db, "gate", None);
    settle(&mut r);
    l.sql(db, &["INSERT dbo.gate VALUES (3, N'c')"]);
    l.scan(db);
    settle(&mut r);
    let rows = target(&l.bin, &copy, "SELECT id, note FROM gate ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]);
}

/// Stopped and started again, a task carries on from the last batch it
/// stored: what changed while it was stopped arrives once, nothing twice, and
/// nothing is copied again.
#[test]
fn a_task_started_again_carries_on_from_where_it_stopped() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_resume";
    l.database(db, &["CREATE TABLE dbo.resume (id int PRIMARY KEY, note nvarchar(20))", "INSERT dbo.resume VALUES (1, N'a')"], &["resume"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), db, json!({ "name": "rs-resume", "source": { "tables": ["dbo.resume"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rs-resume");
    settle(&mut r);
    l.sql(db, &["INSERT dbo.resume VALUES (2, N'b')"]);
    l.scan(db);
    settle(&mut r);
    drop(r);

    l.sql(db, &["INSERT dbo.resume VALUES (3, N'c')", "UPDATE dbo.resume SET note = N'a2' WHERE id = 1", "DELETE dbo.resume WHERE id = 2"]);
    l.scan(db);
    let mut r = l.replicator(ws.path(), "rs-resume");
    let passes = settle(&mut r);
    assert!(passes.iter().all(|p| p.loaded.is_empty()), "copied again: {passes:?}");
    let rows = target(&l.bin, &copy, "SELECT id, note FROM resume ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a2".into()), (3, "c".into())]);
    let status = replication::status(ws.path(), "rs-resume").unwrap();
    let t = &status.targets[0].tables[0];
    assert_eq!((t.inserts, t.updates, t.deletes), (2, 1, 1), "each change once: {t:?}");
}

/// A transaction is stored whole, even one with more changes than a batch
/// holds: a target never shows half of one.
#[test]
fn a_transaction_is_stored_whole_even_past_the_batch_size() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_txn";
    l.database(db, &["CREATE TABLE dbo.txn (id int PRIMARY KEY, note nvarchar(20))"], &["txn"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        db,
        json!({ "name": "rs-txn", "source": { "tables": ["dbo.txn"] }, "targets": local_target(&copy),
                "options": { "maxBatchChanges": 2 } }),
    );
    let mut r = l.replicator(ws.path(), "rs-txn");
    settle(&mut r);
    l.sql(
        db,
        &[
            "BEGIN TRAN; INSERT dbo.txn VALUES (1, N'a'); INSERT dbo.txn VALUES (2, N'b'); INSERT dbo.txn VALUES (3, N'c'); \
             INSERT dbo.txn VALUES (4, N'd'); INSERT dbo.txn VALUES (5, N'e'); COMMIT",
            "INSERT dbo.txn VALUES (6, N'f')",
        ],
    );
    l.scan(db);
    let first = r.cycle();
    ok(&first);
    assert_eq!(first.stored.map(|s| s.1), Some(5), "the whole transaction in one batch: {first:?}");
    let second = r.cycle();
    ok(&second);
    assert_eq!(second.stored.map(|s| s.1), Some(1), "the next transaction in the next: {second:?}");
    let rows = target(&l.bin, &copy, "SELECT count(*)::INT AS n FROM txn");
    assert_eq!(rows[0]["n"], json!(6));
}

/// Changes SQL Server's cleanup removed before the task read them are refused,
/// with the way out, instead of carrying on with them missing; after a reset
/// the task copies every table again and carries on.
#[test]
fn changes_cleaned_up_before_they_were_read_are_refused_until_reset() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_gap";
    l.database(db, &["CREATE TABLE dbo.gap (id int PRIMARY KEY, note nvarchar(20))", "INSERT dbo.gap VALUES (1, N'a')"], &["gap"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    let task = l.task(ws.path(), db, json!({ "name": "rs-gap", "source": { "tables": ["dbo.gap"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rs-gap");
    settle(&mut r);
    drop(r);
    l.sql(db, &["INSERT dbo.gap VALUES (2, N'b')", "INSERT dbo.gap VALUES (3, N'c')"]);
    l.scan(db);
    l.sql(
        db,
        &["DECLARE @lsn binary(10) = sys.fn_cdc_get_max_lsn(); \
           EXEC sys.sp_cdc_cleanup_change_table @capture_instance = N'dbo_gap', @low_water_mark = @lsn, @threshold = 5000"],
    );

    let mut r = l.replicator(ws.path(), "rs-gap");
    let refused = r.cycle();
    let why = refused.capture_error.clone().unwrap_or_default();
    assert!(why.contains("cleaned up") && why.contains("Reset the task"), "{refused:?}");
    assert!(refused.stored.is_none(), "{refused:?}");
    drop(r);

    replication::reset(&l.engine(), ws.path(), &task, "test").unwrap();
    let mut r = l.replicator(ws.path(), "rs-gap");
    let passes = settle(&mut r);
    assert!(passes.iter().any(|p| !p.loaded.is_empty()), "copied again after the reset: {passes:?}");
    let rows = target(&l.bin, &copy, "SELECT id, note FROM gap ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]);
}

/// Wherever a connection fails - the server refusing the password, or no
/// server at all - what the task reports and keeps never holds the password.
#[test]
fn a_failed_connection_never_repeats_the_password() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let secret = "Wr0ng-Secret-Pw";
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let ws = tempfile::tempdir().unwrap();
    for (name, port) in [("rs-secret-pw", l.port), ("rs-secret-port", closed)] {
        let def = json!({
            "name": name,
            "source": { "componentId": "src.sqlserver", "tables": ["dbo.secret"],
                        "properties": { "host": l.host, "port": port, "database": "master", "user": l.user,
                                        "password": secret, "trustCert": true } },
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
/// from the change tables afterwards, for every kind of column Duckle reads
/// from SQL Server and for NULLs: otherwise a replica would hold two spellings
/// of one value. A column of a type it cannot read is left out, and said so.
#[test]
fn every_column_type_reads_the_same_copied_or_captured() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_types";
    let values = "1, 250, -300, -2000000000, -9000000000000000000, 1234567890123456789012345678.1234567891, 12345678.12, \
        922337203685477.5807, -214748.3648, 1.5, 2.25, '2024-02-29', '13:45:01.1234567', '2024-02-29 13:45:01.123', \
        '2024-02-29 13:45:01.1234567', '2024-02-29 13:45', '2024-02-29 13:45:01.1234567 +05:30', 'ab', 'hello', \
        N'long text \u{fc}', N'\u{e9}', '6F9619FF-8B86-D011-B42D-00C04FC964FF', 0x01020304, 0xCAFE, '<a b=\"1\">x</a>', \
        geography::Point(1, 2, 4326)";
    let insert = |id: i64| format!("INSERT dbo.types VALUES ({id}, {values})");
    let nulls = |id: i64| format!("INSERT dbo.types (id) VALUES ({id})");
    l.database(
        db,
        &[
            "CREATE TABLE dbo.types (id int PRIMARY KEY, b bit, ti tinyint, si smallint, i int, bi bigint, d decimal(38,10),
                n numeric(10,2), m money, sm smallmoney, r real, f float, dt date, tm time(7), dtm datetime,
                dt2 datetime2(7), sdt smalldatetime, dto datetimeoffset(7), c char(3), vc varchar(10), nvc nvarchar(max),
                nc nchar(2), u uniqueidentifier, bn binary(4), vb varbinary(max), x xml, g geography)",
            &insert(1),
            &nulls(3),
        ],
        &["types"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), db, json!({ "name": "rs-types", "source": { "tables": ["dbo.types"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rs-types");
    settle(&mut r);
    l.sql(db, &[&insert(2), &nulls(4)]);
    l.scan(db);
    let passes = settle(&mut r);
    assert!(passes[0].stored.is_some(), "{passes:?}");

    let rows = target(&l.bin, &copy, "SELECT * EXCLUDE (id) FROM types ORDER BY id");
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert!(rows[0].get("g").is_none(), "a geography column is not replicated: {rows:?}");
    assert_eq!(rows[0]["d"], json!("1234567890123456789012345678.1234567891"), "{rows:?}");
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
    let events = replication::state::read_events(ws.path(), "rs-types", 100);
    assert!(events.iter().any(|e| e.message.contains("g is geography")), "{events:?}");
}

/// A column added at the source is captured once a new capture instance is
/// made for the table. The task reads the old instance up to where the new one
/// starts and the new one from there, adds the column to a PostgreSQL target,
/// typed as a copy would type it, and says what to reload for the values
/// written before. The old instance can be dropped once the task has moved on.
#[test]
fn a_column_added_and_captured_by_a_new_instance_reaches_postgresql() {
    let l = live_or_skip!();
    let Some(p) = pg() else {
        eprintln!("skipping: set DUCKLE_PG_HOST to replicate into PostgreSQL");
        return;
    };
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_topg";
    p.exec(&l.bin, "DROP SCHEMA IF EXISTS rs_sqlserver_replica CASCADE");
    p.exec(&l.bin, "CREATE SCHEMA rs_sqlserver_replica");
    l.database(
        db,
        &["CREATE TABLE dbo.topg (id int PRIMARY KEY, note nvarchar(20), amount decimal(10,2), flag bit)", "INSERT dbo.topg VALUES (1, N'a', 1.50, 1)"],
        &["topg"],
    );
    let ws = tempfile::tempdir().unwrap();
    l.task(
        ws.path(),
        db,
        json!({ "name": "rs-topg", "source": { "tables": ["dbo.topg"] },
                "targets": [{ "name": "pg", "componentId": "snk.postgres", "schema": "rs_sqlserver_replica", "properties": p.props }] }),
    );
    let mut r = l.replicator(ws.path(), "rs-topg");
    settle(&mut r);
    let pk = p.rows(
        &l.bin,
        "SELECT count(*)::int AS n FROM pg_index WHERE indrelid = 'rs_sqlserver_replica.topg'::regclass AND indisprimary",
    );
    assert_eq!(pk[0]["n"], json!(1), "the copy has a primary key");

    l.sql(
        db,
        &["UPDATE dbo.topg SET note = N'a2' WHERE id = 1", "INSERT dbo.topg VALUES (2, N'b', NULL, 0)", "ALTER TABLE dbo.topg ADD extra int, label nvarchar(10)"],
    );
    // Added, and not captured yet: the instance captures the columns it began with.
    l.sql(db, &["INSERT dbo.topg VALUES (3, N'c', 3.25, 1, 7, N'x')"]);
    l.capture(db, "topg", Some("dbo_topg_2"));
    l.sql(db, &["INSERT dbo.topg VALUES (4, N'd', NULL, 0, 8, N'y')"]);
    l.scan(db);
    settle(&mut r);
    let all = "SELECT id, note, amount::text AS amount, flag, extra, label FROM rs_sqlserver_replica.topg ORDER BY id";
    assert_eq!(
        p.rows(&l.bin, all),
        vec![
            json!({"id": 1, "note": "a2", "amount": "1.50", "flag": true, "extra": null, "label": null}),
            json!({"id": 2, "note": "b", "amount": null, "flag": false, "extra": null, "label": null}),
            json!({"id": 3, "note": "c", "amount": "3.25", "flag": true, "extra": null, "label": null}),
            json!({"id": 4, "note": "d", "amount": null, "flag": false, "extra": 8, "label": "y"}),
        ]
    );
    let ty = p.rows(
        &l.bin,
        "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = 'rs_sqlserver_replica' \
         AND table_name = 'topg' AND column_name IN ('extra', 'label') ORDER BY column_name",
    );
    assert_eq!(
        ty,
        vec![json!({"column_name": "extra", "data_type": "integer"}), json!({"column_name": "label", "data_type": "character varying"})]
    );
    // Each change once, though both instances recorded row 4.
    let status = replication::status(ws.path(), "rs-topg").unwrap();
    let t = &status.targets[0].tables[0];
    assert_eq!((t.inserts, t.updates, t.deletes), (3, 1, 0), "{t:?}");
    let events = replication::state::read_events(ws.path(), "rs-topg", 100);
    assert!(events.iter().any(|e| e.message.contains("dbo_topg_2") && e.message.contains("reload dbo.topg")), "{events:?}");

    // The old instance can go: reading carries on from the new one.
    l.sql(db, &["EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'topg', @capture_instance = N'dbo_topg'"]);
    l.sql(db, &["UPDATE dbo.topg SET extra = 9 WHERE id = 4"]);
    l.scan(db);
    settle(&mut r);
    // And a reload brings over what was written before the column was captured.
    replication::request_reload(ws.path(), "rs-topg", "dbo.topg", None, "test").unwrap();
    settle(&mut r);
    let added: Vec<(Value, Value)> = p.rows(&l.bin, all).iter().map(|r| (r["extra"].clone(), r["label"].clone())).collect();
    assert_eq!(added, vec![(json!(null), json!(null)), (json!(null), json!(null)), (json!(7), json!("x")), (json!(9), json!("y"))]);
    let events = replication::state::read_events(ws.path(), "rs-topg", 100);
    let switched = events.iter().filter(|e| e.message.contains("now read from capture instance dbo_topg_2")).count();
    assert_eq!(switched, 1, "said once, when it happened: {events:?}");
    p.exec(&l.bin, "DROP SCHEMA IF EXISTS rs_sqlserver_replica CASCADE");
}

/// A capture instance dropped while the task was behind takes the changes the
/// task had not read with it: the task refuses to carry on without them, with
/// the way out, rather than skip them.
#[test]
fn an_instance_dropped_before_its_changes_were_read_is_refused_until_reset() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_swap";
    l.database(db, &["CREATE TABLE dbo.swap (id int PRIMARY KEY, note nvarchar(20))", "INSERT dbo.swap VALUES (1, N'a')"], &["swap"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    let task = l.task(ws.path(), db, json!({ "name": "rs-swap", "source": { "tables": ["dbo.swap"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rs-swap");
    settle(&mut r);
    drop(r);
    // While it is stopped: a change only the old instance holds, then the old
    // instance swapped for a new one.
    l.sql(db, &["INSERT dbo.swap VALUES (2, N'b')"]);
    l.scan(db);
    l.capture(db, "swap", Some("dbo_swap_2"));
    l.sql(db, &["EXEC sys.sp_cdc_disable_table @source_schema = N'dbo', @source_name = N'swap', @capture_instance = N'dbo_swap'"]);
    l.sql(db, &["INSERT dbo.swap VALUES (3, N'c')"]);
    l.scan(db);

    let mut r = l.replicator(ws.path(), "rs-swap");
    let refused = r.cycle();
    let why = refused.capture_error.clone().unwrap_or_default();
    assert!(why.contains("dbo_swap") && why.contains("dropped") && why.contains("Reset the task"), "{refused:?}");
    drop(r);

    replication::reset(&l.engine(), ws.path(), &task, "test").unwrap();
    let mut r = l.replicator(ws.path(), "rs-swap");
    settle(&mut r);
    let rows = target(&l.bin, &copy, "SELECT id, note FROM swap ORDER BY id");
    assert_eq!(ids_and_notes(&rows), vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]);
}

/// What is not captured is named before anything starts, with the statement
/// that captures it: the database first, then each table.
#[test]
fn what_is_not_captured_is_named_with_the_statement_that_captures_it() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let db = "duckle_rs_off";
    l.fresh_database(db);
    l.sql(db, &["CREATE TABLE dbo.plain (id int PRIMARY KEY, note nvarchar(20))"]);
    let ws = tempfile::tempdir().unwrap();
    let task = l.task(
        ws.path(),
        db,
        json!({ "name": "rs-off", "source": { "tables": ["dbo.plain"] }, "targets": local_target(&ws.path().join("c.duckdb")) }),
    );
    let check = replication::validate_live(&l.engine(), &task).unwrap();
    assert!(check.problems.join(" ").contains("sys.sp_cdc_enable_db"), "{check:?}");

    l.sql(db, &["EXEC sys.sp_cdc_enable_db"]);
    let check = replication::validate_live(&l.engine(), &task).unwrap();
    assert!(
        check.problems.join(" ").contains("EXEC sys.sp_cdc_enable_table @source_schema = N'dbo', @source_name = N'plain'"),
        "{check:?}"
    );

    l.capture(db, "plain", None);
    let check = replication::validate_live(&l.engine(), &task).unwrap();
    assert!(check.problems.is_empty(), "{check:?}");
    assert!(check.summary.contains("SQL Server"), "{check:?}");
}
