//! Duckle Replication from a real Oracle database: its redo, read with
//! LogMiner in the pluggable database the task logs in to.
//!
//! Needs DUCKLE_ORACLE_CONNECT (an Easy Connect string to a pluggable
//! database), DUCKLE_ORACLE_PASS and DUCKLE_DUCKDB_BIN, and an Oracle client
//! on the path; without them the tests skip. DUCKLE_ORACLE_USER (sys unless
//! set) must make users and grant them LogMiner: SYS does, as SYSDBA, which
//! these tests use when the user is sys. The database must be in ARCHIVELOG
//! mode with minimal supplemental logging, as replication requires. For a
//! throwaway database:
//!
//!   docker run -d -p 51521:1521 -e ORACLE_PASSWORD=<pw> gvenzl/oracle-free:23-slim
//!   then, as SYSDBA in the root container: SHUTDOWN IMMEDIATE; STARTUP MOUNT;
//!   ALTER DATABASE ARCHIVELOG; ALTER DATABASE OPEN;
//!   ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
//!   DUCKLE_ORACLE_CONNECT=//127.0.0.1:51521/FREEPDB1 DUCKLE_ORACLE_PASS=<pw>
//!
//! Each test makes a user of its own, with only the grants replication
//! documents, dropping it first, so a run that died halfway does not poison
//! the next. They run one at a time.
#![cfg(feature = "oracle")]

use duckle_duckdb_engine::replication::{self, CycleReport, Replicator, Task};
use duckle_duckdb_engine::{DuckdbEngine, PipelineDoc};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Mutex;

static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

struct Live {
    bin: String,
    connect: String,
    admin: String,
    pass: String,
}

fn live() -> Option<Live> {
    let bin = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists())?;
    let connect = std::env::var("DUCKLE_ORACLE_CONNECT").ok().filter(|c| !c.trim().is_empty())?;
    let pass = std::env::var("DUCKLE_ORACLE_PASS").ok().filter(|p| !p.is_empty())?;
    let admin = std::env::var("DUCKLE_ORACLE_USER").ok().filter(|u| !u.is_empty()).unwrap_or_else(|| "sys".into());
    Some(Live { bin, connect, admin, pass })
}

macro_rules! live_or_skip {
    () => {
        match live() {
            Some(l) => l,
            None => {
                eprintln!("skipping: set DUCKLE_DUCKDB_BIN, DUCKLE_ORACLE_CONNECT and DUCKLE_ORACLE_PASS to run");
                return;
            }
        }
    };
}

fn duckdb(bin: &str, script: &str) -> Vec<Value> {
    let out = std::process::Command::new(bin).args([":memory:", "-json", "-c", script]).output().expect("duckdb runs");
    assert!(out.status.success(), "`{script}` failed: {}", String::from_utf8_lossy(&out.stderr));
    let text = String::from_utf8_lossy(&out.stdout);
    if text.trim().is_empty() {
        return Vec::new();
    }
    serde_json::from_str(text.trim()).unwrap_or_else(|e| panic!("`{script}` printed what is not JSON ({e}): {text}"))
}

fn q(s: &str) -> String {
    s.replace('\'', "''")
}

/// The password each test user is made with: not one a message could hold by chance.
fn password(user: &str) -> String {
    format!("Rt_{}_{}_pw", user.len(), std::process::id())
}

impl Live {
    fn admin(&self) -> oracle::Connection {
        let mut c = oracle::Connector::new(self.admin.as_str(), self.pass.as_str(), self.connect.as_str());
        if self.admin.eq_ignore_ascii_case("sys") {
            c.privilege(oracle::Privilege::Sysdba);
        }
        c.connect().expect("log in to Oracle as its administrator")
    }

    /// Statements as the administrator, committed.
    fn sql(&self, statements: &[&str]) {
        let c = self.admin();
        for s in statements {
            c.execute(s, &[]).unwrap_or_else(|e| panic!("`{s}` failed: {e}"));
        }
        c.commit().unwrap();
    }

    /// Statements as `user`, in one transaction, committed.
    fn as_user(&self, user: &str, statements: &[&str]) {
        let c = self.login(user);
        for s in statements {
            c.execute(s, &[]).unwrap_or_else(|e| panic!("`{s}` failed: {e}"));
        }
        c.commit().unwrap();
    }

    fn login(&self, user: &str) -> oracle::Connection {
        oracle::Connection::connect(user, password(user), &self.connect).expect("log in as the test user")
    }

    /// A user of its own with the grants replication documents, made again from
    /// nothing, owning `create` (its tables, every column logged unless `bare`).
    fn user(&self, user: &str, create: &[&str], logged: &[&str]) {
        let c = self.admin();
        if let Err(e) = c.execute(&format!("DROP USER {user} CASCADE"), &[]) {
            assert!(e.to_string().contains("ORA-01918"), "dropping {user}: {e}");
        }
        for s in [
            format!("CREATE USER {user} IDENTIFIED BY \"{}\" QUOTA UNLIMITED ON users", password(user)),
            format!("GRANT CREATE SESSION, CREATE TABLE, LOGMINING TO {user}"),
            format!("GRANT EXECUTE ON SYS.DBMS_LOGMNR TO {user}"),
            format!("GRANT SELECT ON SYS.V_$DATABASE TO {user}"),
            format!("GRANT SELECT ON SYS.V_$LOGMNR_CONTENTS TO {user}"),
            format!("GRANT SELECT ON SYS.V_$TRANSACTION TO {user}"),
            format!("GRANT SELECT ON SYS.V_$LOG TO {user}"),
            format!("GRANT SELECT ON SYS.V_$ARCHIVED_LOG TO {user}"),
        ] {
            c.execute(&s, &[]).unwrap_or_else(|e| panic!("`{s}` failed: {e}"));
        }
        drop(c);
        let mut all: Vec<String> = create.iter().map(|s| s.to_string()).collect();
        all.extend(logged.iter().map(|t| format!("ALTER TABLE {t} ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")));
        let refs: Vec<&str> = all.iter().map(String::as_str).collect();
        self.as_user(user, &refs);
        self.settle_ddl(user);
    }

    /// Wait until a read-only transaction may read each of `user`'s tables.
    /// For a few seconds after a table's definition changes, Oracle refuses
    /// one (ORA-01466), and the first copy reads in one; a real table is
    /// older than that.
    fn settle_ddl(&self, user: &str) {
        let c = self.login(user);
        let tables: Vec<String> = c.query_as::<String>("SELECT table_name FROM user_tables", &[]).unwrap().map(|t| t.unwrap()).collect();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        for t in tables {
            loop {
                c.execute("SET TRANSACTION READ ONLY", &[]).unwrap();
                let read = c.query_row_as::<i64>(&format!("SELECT COUNT(*) FROM \"{t}\""), &[]);
                c.commit().unwrap();
                match read {
                    Ok(_) => break,
                    Err(e) if e.to_string().contains("ORA-01466") && std::time::Instant::now() < deadline => {
                        std::thread::sleep(std::time::Duration::from_millis(500))
                    }
                    Err(e) => panic!("reading {user}.{t}: {e}"),
                }
            }
        }
    }

    /// The properties a `src.oracle` node takes, as a task's source holds them.
    fn props(&self, user: &str) -> Value {
        json!({ "connect": self.connect, "user": user, "password": password(user) })
    }

    fn engine(&self) -> DuckdbEngine {
        DuckdbEngine::new(self.bin.clone().into())
    }

    fn task(&self, ws: &Path, user: &str, def: Value) -> Task {
        let mut def = def;
        def["source"]["componentId"] = json!("src.oracle");
        def["source"]["properties"] = self.props(user);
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
    duckdb(bin, &format!("SET TimeZone = 'UTC'; ATTACH '{}' AS d (READ_ONLY); USE d; {sql}", q(&path)))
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

const ORDERS: &str = "SELECT id AS id, note AS note, CAST(amount AS VARCHAR) AS amount FROM orders ORDER BY id";

/// The whole contract on one table: every row copied once, then every insert,
/// update, delete and change of key applied in commit order, with typed
/// values, and nothing applied twice.
#[test]
fn an_oracle_table_is_copied_then_every_change_is_applied_in_order() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_BASIC";
    l.user(
        u,
        &[
            "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))",
            "INSERT INTO orders VALUES (1, 'one', 1.5)",
            "INSERT INTO orders VALUES (2, 'two', NULL)",
            "INSERT INTO orders VALUES (3, 'three', 3)",
        ],
        &["orders"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-basic", "source": { "tables": ["RT_BASIC.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-basic");
    let first = settle(&mut r);
    let loaded: Vec<_> = first.iter().flat_map(|c| c.loaded.clone()).collect();
    assert_eq!(loaded, vec![("local".to_string(), "RT_BASIC.ORDERS".to_string(), Some(3))], "{first:?}");
    assert_eq!(ids_and_notes(&target(&l.bin, &copy, ORDERS)), vec![(1, "one".into()), (2, "two".into()), (3, "three".into())]);

    l.as_user(
        u,
        &[
            "INSERT INTO orders VALUES (4, 'four', 4.25)",
            "UPDATE orders SET note = 'uno', amount = 1.75 WHERE id = 1",
            "DELETE FROM orders WHERE id = 2",
            "UPDATE orders SET id = 30 WHERE id = 3",
        ],
    );
    let passes = settle(&mut r);
    assert!(passes[0].stored.is_some(), "the changes were captured: {passes:?}");
    let rows = target(&l.bin, &copy, ORDERS);
    assert_eq!(
        ids_and_notes(&rows),
        vec![(1, "uno".into()), (4, "four".into()), (30, "three".into())],
        "inserted, updated, deleted, moved: {rows:?}"
    );
    assert_eq!(rows[0]["amount"], json!("1.75"), "a NUMBER(10,2) arrives as a decimal: {rows:?}");

    let status = replication::status(ws.path(), "rt-basic").unwrap();
    let t = &status.targets[0];
    assert_eq!(t.backlog, 0, "{status:?}");
    assert_eq!(t.applied_seq, status.captured_seq);
    // Oracle logs a change of key as one update, counted as one, as from
    // MySQL and PostgreSQL; it is applied as a delete of the old key.
    let counts = &t.tables[0];
    assert_eq!((counts.inserts, counts.updates, counts.deletes), (1, 2, 1), "{counts:?}");

    let cmp = replication::compare(&l.engine(), ws.path(), r.task(), None).unwrap();
    assert!(cmp.iter().all(|c| c.matches), "{cmp:?}");
    assert_eq!(cmp[0].source_rows, Some(3));
}

/// LogMiner gives the part of a transaction after where a read starts, so a
/// transaction still open when one pass reads must arrive whole in a later
/// one, its first change included.
#[test]
fn a_transaction_open_across_a_read_arrives_whole() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_OPEN";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-open", "source": { "tables": ["RT_OPEN.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-open");
    settle(&mut r);

    let open = l.login(u);
    open.execute("INSERT INTO orders VALUES (10, 'begun before', NULL)", &[]).unwrap();
    l.as_user(u, &["INSERT INTO orders VALUES (20, 'committed between', NULL)"]);
    settle(&mut r);
    assert_eq!(ids_and_notes(&target(&l.bin, &copy, ORDERS)), vec![(20, "committed between".into())], "only what is committed");

    open.execute("INSERT INTO orders VALUES (11, 'ended after', NULL)", &[]).unwrap();
    open.commit().unwrap();
    settle(&mut r);
    assert_eq!(
        ids_and_notes(&target(&l.bin, &copy, ORDERS)),
        vec![(10, "begun before".into()), (11, "ended after".into()), (20, "committed between".into())],
        "the transaction open across the read arrived whole"
    );
    // Read again from where the open transaction began, what was stored is
    // passed over rather than applied twice.
    let status = replication::status(ws.path(), "rt-open").unwrap();
    let c = &status.targets[0].tables[0];
    assert_eq!((c.inserts, c.updates, c.deletes), (3, 0, 0), "each change applied once: {c:?}");
}

/// Commits that return before their redo is written (`COMMIT WRITE BATCH
/// NOWAIT`) are replicated like any other. Each read first commits to the
/// flush table and waits, so every commit up to where the read stops is on
/// disk; an idle database writes its redo at once, so this passes without
/// that flush too, and does not prove it.
#[test]
fn a_commit_that_returns_before_its_redo_is_written_arrives() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_NOWAIT";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-nowait", "source": { "tables": ["RT_NOWAIT.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-nowait");
    settle(&mut r);
    let c = l.login(u);
    for id in 1..=5 {
        c.execute(&format!("INSERT INTO orders VALUES ({id}, 'lazy', NULL)"), &[]).unwrap();
        // Returns before the redo is written; the log writer gets to it later.
        c.execute("COMMIT WRITE BATCH NOWAIT", &[]).unwrap();
        ok(&r.cycle());
    }
    settle(&mut r);
    let ids: Vec<i64> = ids_and_notes(&target(&l.bin, &copy, ORDERS)).into_iter().map(|(i, _)| i).collect();
    assert_eq!(ids, vec![1, 2, 3, 4, 5], "no commit passed over");
}

/// A batch ends on a transaction's edge: one transaction larger than the batch
/// size is stored whole, and one that began before the batch's last and ended
/// after it is not lost at the cut.
#[test]
fn a_transaction_is_stored_whole_even_past_the_batch_size() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_CUT";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(
        ws.path(),
        u,
        json!({ "name": "rt-cut", "source": { "tables": ["RT_CUT.ORDERS"] }, "targets": local_target(&copy), "options": { "maxBatchChanges": 2 } }),
    );
    let mut r = l.replicator(ws.path(), "rt-cut");
    settle(&mut r);

    let early = l.login(u);
    early.execute("INSERT INTO orders VALUES (90, 'began first', NULL)", &[]).unwrap();
    l.as_user(
        u,
        &[
            "INSERT INTO orders VALUES (1, 'a', NULL)",
            "INSERT INTO orders VALUES (2, 'b', NULL)",
            "INSERT INTO orders VALUES (3, 'c', NULL)",
            "INSERT INTO orders VALUES (4, 'd', NULL)",
            "INSERT INTO orders VALUES (5, 'e', NULL)",
        ],
    );
    early.commit().unwrap();
    l.as_user(u, &["INSERT INTO orders VALUES (6, 'f', NULL)"]);

    let first = r.cycle();
    ok(&first);
    assert_eq!(first.stored.map(|s| s.1), Some(5), "the five-change transaction whole, and nothing after it: {first:?}");
    settle(&mut r);
    let rows = target(&l.bin, &copy, ORDERS);
    let ids: Vec<i64> = ids_and_notes(&rows).into_iter().map(|(i, _)| i).collect();
    assert_eq!(ids, vec![1, 2, 3, 4, 5, 6, 90], "nothing lost at the cut: {rows:?}");
}

/// Stopped and started again, a task reads on from where it stopped: nothing
/// is applied twice and nothing is skipped.
#[test]
fn a_task_started_again_carries_on_from_where_it_stopped() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_AGAIN";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))", "INSERT INTO orders VALUES (1, 'one', NULL)"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-again", "source": { "tables": ["RT_AGAIN.ORDERS"] }, "targets": local_target(&copy) }));
    {
        let mut r = l.replicator(ws.path(), "rt-again");
        settle(&mut r);
        l.as_user(u, &["INSERT INTO orders VALUES (2, 'two', NULL)"]);
        settle(&mut r);
    }
    l.as_user(u, &["UPDATE orders SET note = 'uno' WHERE id = 1", "INSERT INTO orders VALUES (3, 'three', NULL)"]);
    let mut r = l.replicator(ws.path(), "rt-again");
    let passes = settle(&mut r);
    assert!(passes.iter().all(|p| p.loaded.is_empty()), "nothing was copied again: {passes:?}");
    assert_eq!(
        ids_and_notes(&target(&l.bin, &copy, ORDERS)),
        vec![(1, "uno".into()), (2, "two".into()), (3, "three".into())]
    );
    let status = replication::status(ws.path(), "rt-again").unwrap();
    let c = &status.targets[0].tables[0];
    assert_eq!((c.inserts, c.updates, c.deletes), (2, 1, 0), "each change applied once: {c:?}");
}

/// Every column type replication reads from Oracle arrives the same whether
/// the first copy took it or a captured change carried it, NULLs included.
#[test]
fn every_column_type_reads_the_same_copied_or_captured() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_TYPES";
    let values = "1234567890, 1234567890.12, 123456789012345678901234567890, -0.5, 12345, 0.00123, 1.25, \
                  TO_BINARY_FLOAT(0.1), TO_BINARY_DOUBLE(1) / 3, BINARY_DOUBLE_INFINITY, 'x''y', N'नमस्ते', 'ab', N'é', \
                  TO_DATE('2024-02-29 01:02:03', 'YYYY-MM-DD HH24:MI:SS'), TIMESTAMP '2024-02-29 01:02:03.123456789', \
                  TIMESTAMP '2024-02-29 23:59:59.5 +05:30', TIMESTAMP '2024-02-29 12:00:00.25 +00:00', \
                  INTERVAL '1-2' YEAR TO MONTH, INTERVAL '3 04:05:06.7' DAY TO SECOND, HEXTORAW('DEADBEEF'), RPAD('w', 4000, 'w')";
    let cols = "id NUMBER(10) PRIMARY KEY, n10 NUMBER(10), n12_2 NUMBER(12,2), n30 NUMBER(30), n NUMBER, nneg NUMBER(5,-2), \
                nsmall NUMBER(3,5), f FLOAT(126), bf BINARY_FLOAT, bd BINARY_DOUBLE, bdinf BINARY_DOUBLE, v VARCHAR2(20), \
                nv NVARCHAR2(20), c CHAR(3), nc NCHAR(2), d DATE, ts TIMESTAMP(9), tz TIMESTAMP(6) WITH TIME ZONE, \
                ltz TIMESTAMP(6) WITH LOCAL TIME ZONE, ym INTERVAL YEAR(2) TO MONTH, ds INTERVAL DAY(2) TO SECOND(6), \
                r RAW(8), w VARCHAR2(4000)";
    l.user(
        u,
        &[&format!("CREATE TABLE ty ({cols})"), &format!("INSERT INTO ty VALUES (1, {values})"), "INSERT INTO ty (id) VALUES (3)"],
        &["ty"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-types", "source": { "tables": ["RT_TYPES.TY"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-types");
    settle(&mut r);
    l.as_user(u, &[&format!("INSERT INTO ty VALUES (2, {values})"), "INSERT INTO ty (id) VALUES (4)"]);
    let passes = settle(&mut r);
    assert!(passes[0].stored.is_some(), "captured: {passes:?}");

    let row = |id: i64| {
        let rows = target(&l.bin, &copy, &format!("SELECT CAST(COLUMNS(* EXCLUDE (id)) AS VARCHAR) FROM ty WHERE id = {id}"));
        assert_eq!(rows.len(), 1, "row {id}: {rows:?}");
        rows[0].clone()
    };
    assert_eq!(row(1), row(2), "copied (1) and captured (2) read the same");
    assert_eq!(row(3), row(4), "NULLs copied (3) and captured (4) read the same");

    let typed = target(
        &l.bin,
        &copy,
        "SELECT typeof(n10) AS n10, typeof(n12_2) AS n12_2, typeof(n30) AS n30, typeof(n) AS n, CAST(n AS VARCHAR) AS n_text, \
         CAST(nneg AS VARCHAR) AS nneg, typeof(nsmall) AS nsmall_type, nsmall = 0.00123 AS nsmall, typeof(bf) AS bf, bdinf = 'inf'::DOUBLE AS inf, \
         CAST(d AS VARCHAR) AS d, CAST(ts AS VARCHAR) AS ts, CAST(tz AS VARCHAR) AS tz, CAST(ltz AS VARCHAR) AS ltz, \
         ym AS ym, ds AS ds, hex(r) AS r, c AS c, length(w) AS w FROM ty WHERE id = 2",
    );
    let t = &typed[0];
    assert_eq!(t["n10"], json!("BIGINT"), "{t}");
    assert_eq!(t["n12_2"], json!("DECIMAL(12,2)"), "{t}");
    assert_eq!(t["n30"], json!("DECIMAL(30,0)"), "{t}");
    assert_eq!((t["n"].clone(), t["n_text"].clone()), (json!("VARCHAR"), json!("-0.5")), "a NUMBER with no precision stays exact text: {t}");
    assert_eq!(t["nneg"], json!("12300"), "NUMBER(5,-2) rounds to hundreds: {t}");
    assert_eq!((t["nsmall_type"].clone(), t["nsmall"].clone()), (json!("DECIMAL(5,5)"), json!(true)), "NUMBER(3,5) holds fractions under one: {t}");
    assert_eq!(t["bf"], json!("FLOAT"), "{t}");
    assert_eq!(t["inf"], json!(true), "{t}");
    assert_eq!(t["d"], json!("2024-02-29 01:02:03"), "a DATE keeps its time: {t}");
    assert_eq!(t["ts"], json!("2024-02-29 01:02:03.123456"), "{t}");
    assert_eq!(t["tz"], json!("2024-02-29 18:29:59.5+00"), "{t}");
    assert_eq!(t["ltz"], json!("2024-02-29 12:00:00.25+00"), "{t}");
    assert_eq!((t["ym"].clone(), t["ds"].clone()), (json!("+01-02"), json!("+03 04:05:06.700000")), "{t}");
    assert_eq!(t["r"], json!("DEADBEEF"), "{t}");
    assert_eq!(t["c"], json!("ab "), "a CHAR keeps its padding: {t}");
    assert_eq!(t["w"], json!(4000), "{t}");
}

/// LOB columns are left out, with a warning naming them; the rest of the
/// table is replicated, LOB writes and all.
#[test]
fn a_table_with_lob_columns_is_replicated_without_them() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_LOB";
    l.user(
        u,
        &["CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, title VARCHAR2(20), body CLOB, pic BLOB)", "INSERT INTO docs VALUES (1, 'one', 'text', HEXTORAW('AA'))"],
        &["docs"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    let task = l.task(ws.path(), u, json!({ "name": "rt-lob", "source": { "tables": ["RT_LOB.DOCS"] }, "targets": local_target(&copy) }));
    let check = replication::validate_live(&l.engine(), &task).unwrap();
    assert!(check.problems.is_empty(), "{:?}", check.problems);
    assert!(check.warnings.iter().any(|w| w.contains("BODY") && w.contains("PIC")), "{:?}", check.warnings);

    let mut r = l.replicator(ws.path(), "rt-lob");
    settle(&mut r);
    l.as_user(
        u,
        &[
            "DECLARE c CLOB; BEGIN INSERT INTO docs VALUES (2, 'two', EMPTY_CLOB(), EMPTY_BLOB()) RETURNING body INTO c; DBMS_LOB.WRITEAPPEND(c, 8000, RPAD('x', 8000, 'x')); END;",
            "UPDATE docs SET body = 'changed' WHERE id = 1",
            "UPDATE docs SET title = 'uno' WHERE id = 1",
        ],
    );
    settle(&mut r);
    let rows = target(&l.bin, &copy, "SELECT * FROM docs ORDER BY id");
    assert_eq!(rows, vec![json!({"ID": 1, "TITLE": "uno"}), json!({"ID": 2, "TITLE": "two"})], "no LOB column on the target");
}

/// What stops a task is named before anything is copied, with the statement
/// that fixes it: a type LogMiner cannot read, a table that does not log
/// every column, a grant the user lacks.
#[test]
fn what_cannot_be_read_is_named_with_what_fixes_it() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_REFUSE";
    l.user(
        u,
        &[
            "CREATE TABLE flags (id NUMBER(10) PRIMARY KEY, ok BOOLEAN)",
            "CREATE TABLE docs (id NUMBER(10) PRIMARY KEY, j JSON)",
            "CREATE TABLE quiet (id NUMBER(10) PRIMARY KEY, note VARCHAR2(10))",
        ],
        &["flags", "docs"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    let task = l.task(
        ws.path(),
        u,
        json!({ "name": "rt-refuse", "source": { "tables": ["RT_REFUSE.FLAGS", "RT_REFUSE.DOCS", "RT_REFUSE.QUIET", "RT_REFUSE.nope"] }, "targets": local_target(&copy) }),
    );
    let check = replication::validate_live(&l.engine(), &task).unwrap();
    let all = check.problems.join("\n");
    assert!(all.contains("column OK is BOOLEAN"), "{all}");
    assert!(all.contains("column J is JSON"), "{all}");
    assert!(all.contains("ALTER TABLE \"RT_REFUSE\".\"QUIET\" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"), "{all}");
    assert!(all.contains("RT_REFUSE.NOPE"), "a name in lower case is pointed at its capitals: {all}");

    let mut r = l.replicator(ws.path(), "rt-refuse");
    let rep = r.cycle();
    assert!(rep.errors().iter().any(|e| e.contains("BOOLEAN")), "refused before any copy: {rep:?}");
    assert!(rep.loaded.is_empty(), "{rep:?}");

    l.sql(&[&format!("REVOKE LOGMINING FROM {u}"), &format!("REVOKE CREATE TABLE FROM {u}")]);
    let check = replication::validate_live(&l.engine(), &task).unwrap();
    let all = check.problems.join("\n");
    assert!(all.contains("GRANT LOGMINING TO RT_REFUSE"), "{all}");
    assert!(all.contains("GRANT CREATE TABLE TO RT_REFUSE"), "{all}");
}

/// Redo gone before it was read cannot be replaced: the task stops, says so,
/// and carries on only once reset, with every table copied again.
#[test]
fn redo_gone_before_it_was_read_is_refused_until_reset() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_GONE";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))", "INSERT INTO orders VALUES (1, 'one', NULL)"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    let task = l.task(ws.path(), u, json!({ "name": "rt-gone", "source": { "tables": ["RT_GONE.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-gone");
    settle(&mut r);
    drop(r);
    // As if the task had stopped long ago: its place is before every log kept.
    let mut cap = replication::state::read_capture(ws.path(), "rt-gone");
    cap.end_lsn = Some("1000:1000".into());
    replication::state::write_capture(ws.path(), "rt-gone", &cap).unwrap();

    let mut r = l.replicator(ws.path(), "rt-gone");
    for _ in 0..2 {
        let rep = r.cycle();
        assert!(rep.errors().iter().any(|e| e.contains("SCN 1000") && e.contains("reset")), "refused, and again: {rep:?}");
    }
    drop(r);
    replication::reset(&l.engine(), ws.path(), &task, "test").unwrap();
    l.as_user(u, &["INSERT INTO orders VALUES (2, 'two', NULL)"]);
    let mut r = l.replicator(ws.path(), "rt-gone");
    let passes = settle(&mut r);
    assert!(passes.iter().any(|p| !p.loaded.is_empty()), "copied again after the reset: {passes:?}");
    assert_eq!(ids_and_notes(&target(&l.bin, &copy, ORDERS)), vec![(1, "one".into()), (2, "two".into())]);
}

/// TRUNCATE empties the target; a table that stops logging every column, or
/// loses one, stops the task rather than reading changes that cannot be
/// trusted.
#[test]
fn a_truncate_empties_the_target_and_a_dropped_column_stops_the_task() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_DDL";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))", "INSERT INTO orders VALUES (1, 'one', NULL)"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-ddl", "source": { "tables": ["RT_DDL.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-ddl");
    settle(&mut r);
    l.as_user(u, &["TRUNCATE TABLE orders"]);
    l.as_user(u, &["INSERT INTO orders VALUES (2, 'two', NULL)"]);
    settle(&mut r);
    assert_eq!(ids_and_notes(&target(&l.bin, &copy, ORDERS)), vec![(2, "two".into())], "emptied, then the new row");

    // An update would arrive with its unchanged columns missing.
    l.as_user(u, &["ALTER TABLE orders DROP SUPPLEMENTAL LOG DATA (ALL) COLUMNS"]);
    let rep = r.cycle();
    assert!(rep.errors().iter().any(|e| e.contains("ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")), "{rep:?}");
    l.as_user(u, &["ALTER TABLE orders ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS", "UPDATE orders SET note = 'dos' WHERE id = 2"]);
    settle(&mut r);
    assert_eq!(ids_and_notes(&target(&l.bin, &copy, ORDERS)), vec![(2, "dos".into())], "read on once it logs every column again");

    l.as_user(u, &["ALTER TABLE orders DROP COLUMN amount"]);
    let rep = r.cycle();
    assert!(rep.errors().iter().any(|e| e.contains("AMOUNT") && e.contains("reset")), "{rep:?}");
}

/// An Oracle target, whose sink adds a copy's rows to the table there: a
/// reload leaves one copy rather than a second beside the first, and a
/// truncate with no row after it empties the table, as does a reload of a
/// table the source has emptied.
#[test]
fn an_oracle_target_keeps_one_copy_through_reloads_and_truncates() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (u, dst) = ("RT_INTO", "RT_INTO_DST");
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40))", "INSERT INTO orders VALUES (1, 'one')", "INSERT INTO orders VALUES (2, 'two')"], &["orders"]);
    l.user(dst, &[], &[]);
    let ws = tempfile::tempdir().unwrap();
    let targets = json!([{ "name": "ora", "componentId": "snk.oracle", "properties": l.props(dst) }]);
    l.task(ws.path(), u, json!({ "name": "rt-into", "source": { "tables": ["RT_INTO.ORDERS"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rt-into");
    settle(&mut r);
    let held = || -> Vec<(i64, String)> {
        let c = l.login(dst);
        c.query_as::<(i64, String)>("SELECT id, note FROM orders ORDER BY id", &[]).unwrap().map(|r| r.unwrap()).collect()
    };
    assert_eq!(held(), vec![(1, "one".to_string()), (2, "two".to_string())], "the first copy");

    // Changes land by key.
    l.as_user(u, &["INSERT INTO orders VALUES (3, 'three')", "UPDATE orders SET note = 'uno' WHERE id = 1", "DELETE FROM orders WHERE id = 2"]);
    settle(&mut r);
    let now = vec![(1, "uno".to_string()), (3, "three".to_string())];
    assert_eq!(held(), now, "the changes");

    // A row the source never had, then a reload.
    l.as_user(dst, &["INSERT INTO orders VALUES (9, 'stale')"]);
    replication::request_reload(ws.path(), "rt-into", "RT_INTO.ORDERS", None, "test").unwrap();
    settle(&mut r);
    assert_eq!(held(), now, "a reload, once");

    l.as_user(u, &["TRUNCATE TABLE orders"]);
    settle(&mut r);
    assert_eq!(held(), Vec::<(i64, String)>::new(), "a truncate with no row after it");

    l.as_user(dst, &["INSERT INTO orders VALUES (9, 'stale')"]);
    replication::request_reload(ws.path(), "rt-into", "RT_INTO.ORDERS", None, "test").unwrap();
    settle(&mut r);
    assert_eq!(held(), Vec::<(i64, String)>::new(), "a reload of an empty table");
}

/// A table read in the second after DDL on it, a TRUNCATE say, as a copy or a
/// reload may be: Oracle refuses a read-only read begun then (ORA-01466), as
/// it cannot tell which came first, so the read is begun again a moment later
/// rather than failing the copy.
#[test]
fn a_read_right_after_a_truncate_at_the_source_is_not_refused() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_FRESH";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40))"], &[]);
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("orders.parquet").to_string_lossy().replace('\\', "/");
    let mut src = l.props(u);
    src["mode"] = json!("table");
    src["schemaName"] = json!(u);
    src["tableName"] = json!("ORDERS");
    let doc: PipelineDoc = serde_json::from_value(json!({
        "nodes": [
            { "id": "src", "position": { "x": 0, "y": 0 }, "data": { "label": "orders", "componentId": "src.oracle", "properties": src } },
            { "id": "dst", "position": { "x": 200, "y": 0 }, "data": { "label": "out", "componentId": "snk.parquet", "properties": { "path": out } } }
        ],
        "edges": [{ "id": "e1", "source": "src", "target": "dst" }]
    }))
    .unwrap();
    let engine = l.engine();
    // More than once, as the refusal comes only in the second the table changed.
    for n in 1..=5 {
        l.as_user(u, &["TRUNCATE TABLE orders", &format!("INSERT INTO orders VALUES ({n}, 'row {n}')")]);
        let r = engine.execute_pipeline(&doc);
        assert_eq!(r.status, "ok", "read {n}: {:?}", r.error);
        let rows = duckdb(&l.bin, &format!("SELECT CAST(ID AS BIGINT) AS id, NOTE AS note FROM '{}'", q(&out)));
        assert_eq!(ids_and_notes(&rows), vec![(n, format!("row {n}"))], "read {n}");
    }
}

/// An Oracle history target keeps every change through a reload: the fresh
/// copy is added after the history under change ids of its own, and the
/// change after the reload follows it.
#[test]
fn an_oracle_history_target_adds_a_fresh_copy_after_its_history() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let (u, dst) = ("RT_HIST", "RT_HIST_DST");
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40))", "INSERT INTO orders VALUES (1, 'one')"], &["orders"]);
    l.user(dst, &[], &[]);
    let ws = tempfile::tempdir().unwrap();
    let targets = json!([{ "name": "ora", "componentId": "snk.oracle", "mode": "history", "properties": l.props(dst) }]);
    l.task(ws.path(), u, json!({ "name": "rt-hist", "source": { "tables": ["RT_HIST.ORDERS"] }, "targets": targets }));
    let mut r = l.replicator(ws.path(), "rt-hist");
    settle(&mut r);
    l.as_user(u, &["UPDATE orders SET note = 'uno' WHERE id = 1", "INSERT INTO orders VALUES (2, 'two')"]);
    settle(&mut r);
    replication::request_reload(ws.path(), "rt-hist", "RT_HIST.ORDERS", None, "test").unwrap();
    settle(&mut r);
    l.as_user(u, &["INSERT INTO orders VALUES (3, 'three')"]);
    settle(&mut r);
    let c = l.login(dst);
    let got: Vec<(String, i64, String, String)> = c
        .query_as::<(String, i64, Option<String>, String)>(
            "SELECT \"_duckle_op\", id, note, \"_duckle_change_id\" FROM orders \
             ORDER BY \"_duckle_batch\", \"_duckle_seq\", \"_duckle_change_id\"",
            &[],
        )
        .unwrap()
        .map(|r| r.unwrap())
        .map(|(op, id, note, cid)| (op, id, note.unwrap_or_default(), cid))
        .collect();
    let ids: std::collections::BTreeSet<&String> = got.iter().map(|r| &r.3).collect();
    assert_eq!(ids.len(), got.len(), "each row under an id of its own: {got:?}");
    assert_eq!(got.len(), 6, "{got:?}");
    let mut ops: Vec<(String, i64, String)> = got.iter().map(|(op, id, note, _)| (op.clone(), *id, note.clone())).collect();
    // The reload's copy, whose rows have no order of their own.
    ops[3..5].sort_by_key(|r| r.1);
    let row = |op: &str, id: i64, note: &str| (op.to_string(), id, note.to_string());
    assert_eq!(
        ops,
        vec![
            row("snapshot", 1, "one"),
            row("update", 1, "uno"),
            row("insert", 2, "two"),
            row("snapshot", 1, "uno"),
            row("snapshot", 2, "two"),
            row("insert", 3, "three"),
        ],
        "{got:?}"
    );
}

/// A column added at the source comes with the rows written after it: a
/// target other than PostgreSQL is told to add it, and carries on by itself
/// once it has, the rows written before reading it as NULL.
#[test]
fn a_column_added_at_the_source_reaches_the_target() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_ADDCOL";
    l.user(
        u,
        &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))", "INSERT INTO orders VALUES (1, 'one', NULL)"],
        &["orders"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-addcol", "source": { "tables": ["RT_ADDCOL.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-addcol");
    settle(&mut r);
    l.as_user(u, &["ALTER TABLE orders ADD (region VARCHAR2(10))", "INSERT INTO orders VALUES (2, 'two', NULL, 'eu')"]);
    let rep = r.cycle();
    assert!(rep.errors().iter().any(|e| e.contains("REGION")), "the target is told to add it: {rep:?}");
    let path = copy.to_string_lossy().replace('\\', "/");
    duckdb(&l.bin, &format!("ATTACH '{}' AS d; USE d; ALTER TABLE orders ADD COLUMN region VARCHAR", q(&path)));
    // A target that failed is tried again after a wait: two seconds after one failure.
    std::thread::sleep(std::time::Duration::from_millis(2100));
    settle(&mut r);
    l.as_user(u, &["UPDATE orders SET region = 'us' WHERE id = 1"]);
    settle(&mut r);
    assert_eq!(
        target(&l.bin, &copy, "SELECT id AS id, \"REGION\" AS region FROM orders ORDER BY id"),
        vec![json!({ "id": 1, "region": "us" }), json!({ "id": 2, "region": "eu" })]
    );
}

/// Two tables changed in one transaction reach a mirror and a history target
/// alike, the history target typed as the mirror is, its first copy marked
/// as the snapshot and each change kept in commit order.
#[test]
fn two_tables_reach_a_mirror_and_a_history_target() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_TWO";
    l.user(
        u,
        &[
            "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))",
            "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY, name VARCHAR2(40))",
            "INSERT INTO orders VALUES (1, 'one', 1.5)",
            "INSERT INTO customers VALUES (7, 'ada')",
        ],
        &["orders", "customers"],
    );
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    let hist = ws.path().join("hist.duckdb");
    l.task(
        ws.path(),
        u,
        json!({
            "name": "rt-two",
            "source": { "tables": ["RT_TWO.ORDERS", "RT_TWO.CUSTOMERS"] },
            "targets": [
                { "name": "local", "componentId": "snk.duckdb", "properties": { "database": copy.to_string_lossy() } },
                { "name": "audit", "componentId": "snk.duckdb", "mode": "history", "properties": { "database": hist.to_string_lossy() } }
            ]
        }),
    );
    let mut r = l.replicator(ws.path(), "rt-two");
    settle(&mut r);
    l.as_user(
        u,
        &[
            "INSERT INTO customers VALUES (8, 'bo')",
            "UPDATE orders SET amount = 2.25 WHERE id = 1",
            "INSERT INTO orders VALUES (2, 'two', 3)",
            "DELETE FROM customers WHERE id = 7",
        ],
    );
    settle(&mut r);
    assert_eq!(
        target(&l.bin, &copy, "SELECT id AS id, CAST(amount AS VARCHAR) AS amount FROM orders ORDER BY id"),
        vec![json!({ "id": 1, "amount": "2.25" }), json!({ "id": 2, "amount": "3.00" })]
    );
    assert_eq!(target(&l.bin, &copy, "SELECT id AS id, name AS name FROM customers ORDER BY id"), vec![json!({ "id": 8, "name": "bo" })]);
    let order = "ORDER BY _duckle_batch NULLS FIRST, _duckle_seq NULLS FIRST";
    assert_eq!(
        target(&l.bin, &hist, &format!("SELECT id AS id, _duckle_op AS op, typeof(amount) AS ty FROM orders {order}")),
        vec![
            json!({ "id": 1, "op": "snapshot", "ty": "DECIMAL(10,2)" }),
            json!({ "id": 1, "op": "update", "ty": "DECIMAL(10,2)" }),
            json!({ "id": 2, "op": "insert", "ty": "DECIMAL(10,2)" }),
        ]
    );
    assert_eq!(
        target(&l.bin, &hist, &format!("SELECT id AS id, _duckle_op AS op FROM customers {order}")),
        vec![json!({ "id": 7, "op": "snapshot" }), json!({ "id": 8, "op": "insert" }), json!({ "id": 7, "op": "delete" })]
    );
}

/// Rows loaded with a direct-path insert are in the redo of a LOGGING table,
/// and replicated like any other.
#[test]
fn a_direct_path_insert_is_replicated() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_APPEND";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-append", "source": { "tables": ["RT_APPEND.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-append");
    settle(&mut r);
    l.as_user(u, &["INSERT /*+ APPEND */ INTO orders SELECT level, 'bulk ' || level, NULL FROM dual CONNECT BY level <= 3"]);
    settle(&mut r);
    assert_eq!(
        ids_and_notes(&target(&l.bin, &copy, ORDERS)),
        vec![(1, "bulk 1".into()), (2, "bulk 2".into()), (3, "bulk 3".into())]
    );
}

/// Changes on both sides of a log switch arrive, read from the archived log
/// and the new one alike, with no pass failing while the old one is archived.
#[test]
fn changes_across_log_switches_arrive() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_SWITCH";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, note VARCHAR2(40), amount NUMBER(10,2))"], &["orders"]);
    let ws = tempfile::tempdir().unwrap();
    let copy = ws.path().join("copy.duckdb");
    l.task(ws.path(), u, json!({ "name": "rt-switch", "source": { "tables": ["RT_SWITCH.ORDERS"] }, "targets": local_target(&copy) }));
    let mut r = l.replicator(ws.path(), "rt-switch");
    settle(&mut r);
    let open = l.login(u);
    open.execute("INSERT INTO orders VALUES (1, 'before the switches', NULL)", &[]).unwrap();
    for id in 2..=4 {
        l.sql(&["ALTER SESSION SET CONTAINER = CDB$ROOT", "ALTER SYSTEM SWITCH LOGFILE"]);
        l.as_user(u, &[&format!("INSERT INTO orders VALUES ({id}, 'after switch {}', NULL)", id - 1)]);
        // Straight after a switch, while the old log may still be archived.
        ok(&r.cycle());
    }
    open.commit().unwrap();
    settle(&mut r);
    let ids: Vec<i64> = ids_and_notes(&target(&l.bin, &copy, ORDERS)).into_iter().map(|(i, _)| i).collect();
    assert_eq!(ids, vec![1, 2, 3, 4], "the transaction open across every switch arrived whole");
}

/// A wrong password is reported without the password, and nothing the task
/// keeps holds it.
#[test]
fn a_failed_connection_never_repeats_the_password() {
    let l = live_or_skip!();
    let _one = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let u = "RT_PW";
    l.user(u, &["CREATE TABLE orders (id NUMBER(10) PRIMARY KEY)"], &["orders"]);
    let secret = format!("Wrong_{}_zq", std::process::id());
    let ws = tempfile::tempdir().unwrap();
    let def = json!({
        "name": "rt-pw",
        "source": { "componentId": "src.oracle", "tables": ["RT_PW.ORDERS"],
                    "properties": { "connect": l.connect, "user": u, "password": secret } },
        "targets": local_target(&ws.path().join("copy.duckdb"))
    });
    let task: Task = serde_json::from_value(def).unwrap();
    replication::task::save(ws.path(), &task).unwrap();
    let mut r = l.replicator(ws.path(), "rt-pw");
    let rep = r.cycle();
    assert!(!rep.errors().is_empty(), "the login was meant to fail");
    assert!(!format!("{rep:?}").contains(&secret), "{rep:?}");
    let live = replication::validate_live(&l.engine(), &task);
    assert!(live.is_err(), "{live:?}");
    assert!(!format!("{live:?}").contains(&secret), "{live:?}");
    for entry in walk(&replication::state::runtime_dir(ws.path(), "rt-pw")) {
        let text = std::fs::read_to_string(&entry).unwrap_or_default();
        assert!(!text.contains(&secret), "{} holds the password", entry.display());
    }
}

fn walk(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p);
            }
        }
    }
    out
}
