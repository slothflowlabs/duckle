//! src.scaleout against real Quack servers on this machine: the answer one
//! DuckDB reading every file gives, a share moved to another server when its
//! own fails, and a server that does not answer named before any work is sent.
//!
//! Needs DUCKLE_DUCKDB_BIN (DuckDB 2.0 or later). The servers run that same
//! binary, as Quack requires one release line on both ends.

use duckle_duckdb_engine::{DuckdbEngine, PipelineDoc, RunResult};
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const TOKEN: &str = "duckle-scaleout-test";

fn bin() -> Option<String> {
    let bin = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists());
    if bin.is_none() {
        eprintln!("skipping: set DUCKLE_DUCKDB_BIN to run against real Quack servers");
    }
    bin
}

fn query(bin: &str, sql: &str) -> Vec<Value> {
    let out = Command::new(bin)
        .args([":memory:", "-no-init", "-json", "-c", sql])
        .env("DUCKDB_AGENT_MODE", "0")
        .output()
        .expect("duckdb runs");
    serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap_or_default()
}

/// A Quack server: a DuckDB process serving until it is dropped.
struct Server {
    child: Child,
    port: u16,
}

/// The quack extension, installed once before any server starts. The tests run
/// at once, and servers each downloading it into the same cache file lost that
/// race on a fresh CI runner (DuckDB 2.0.1): some never started, and one served
/// without the setting its own init made, which needs the extension too.
fn quack_installed(bin: &str) {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let out = Command::new(bin)
            .args([":memory:", "-no-init", "-c", "INSTALL quack; LOAD quack;"])
            .env("DUCKDB_AGENT_MODE", "0")
            .output()
            .expect("duckdb runs");
        assert!(out.status.success(), "INSTALL quack: {}", String::from_utf8_lossy(&out.stderr));
    });
}

impl Server {
    /// `init` runs before the server starts, in the server's own session.
    fn start(bin: &str, init: &str) -> Server {
        quack_installed(bin);
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        // What the server says goes to a file, so a server that does not start
        // says why rather than only that it did not answer.
        let log = std::env::temp_dir().join(format!("duckle-scaleout-server-{port}.log"));
        let mut child = Command::new(bin)
            .args([":memory:", "-no-init"])
            .env("DUCKDB_AGENT_MODE", "0")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).expect("server log"))
            .spawn()
            .expect("duckdb starts");
        // `.bail on`: an init statement that fails stops the server rather than
        // leaving it serving without what the test set up.
        let sql = format!(
            ".bail on\nSET threads = 2;\n{init}\nCALL quack_serve('quack:localhost:{port}', token := '{TOKEN}');\n"
        );
        // stdin stays open: the server lives as long as the process waits on it.
        child.stdin.as_mut().unwrap().write_all(sql.as_bytes()).unwrap();
        let mut server = Server { child, port };
        let deadline = Instant::now() + Duration::from_secs(90);
        let probe = format!(
            "SELECT * FROM quack_query('quack:localhost:{port}', 'SELECT 1 AS one', token := '{TOKEN}')"
        );
        while query(bin, &probe).is_empty() {
            let said = || std::fs::read_to_string(&log).unwrap_or_default();
            if let Ok(Some(status)) = server.child.try_wait() {
                panic!("the server on port {port} stopped ({status}): {}", said());
            }
            assert!(Instant::now() < deadline, "the server on port {port} never answered: {}", said());
            std::thread::sleep(Duration::from_millis(250));
        }
        server
    }

    fn addr(&self) -> String {
        format!("localhost:{}", self.port)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn slash(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

/// `files` files of `rows` rows each: id, k (40 groups), v (exact decimals), region.
fn write_files(bin: &str, dir: &Path, files: usize, rows: usize, format: &str) {
    let mut sql = String::new();
    for i in 0..files {
        let (lo, hi) = (i * rows, (i + 1) * rows);
        let out = slash(&dir.join(format!("part_{i:02}.{format}")));
        let opts = if format == "csv" { "FORMAT csv, HEADER true" } else { "FORMAT parquet" };
        sql.push_str(&format!(
            "COPY (SELECT i AS id, (hash(i) % 40)::INTEGER AS k, \
             CAST((hash(i * 7) % 100000) / 100.0 AS DECIMAL(12, 2)) AS v, \
             ['north', 'south', 'east', 'west'][1 + (hash(i * 3) % 4)::INTEGER] AS region \
             FROM range({lo}, {hi}) t(i)) TO '{out}' ({opts});"
        ));
    }
    let out = Command::new(bin)
        .args([":memory:", "-no-init", "-c", &sql])
        .env("DUCKDB_AGENT_MODE", "0")
        .output()
        .expect("duckdb runs");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

fn run(bin: &str, scaleout: Value, out: &str) -> RunResult {
    let doc: PipelineDoc = serde_json::from_value(json!({
        "nodes": [
            { "id": "s", "position": { "x": 0, "y": 0 },
              "data": { "label": "s", "componentId": "src.scaleout", "properties": scaleout } },
            { "id": "k", "position": { "x": 0, "y": 0 },
              "data": { "label": "k", "componentId": "snk.duckdb",
                        "properties": { "database": out, "tableName": "out", "mode": "overwrite" } } }
        ],
        "edges": [{ "id": "e", "source": "s", "target": "k" }]
    }))
    .unwrap();
    DuckdbEngine::new(bin.into()).execute_pipeline(&doc)
}

/// Sums are rounded: read from CSV, `v` is a DOUBLE, and a sum of doubles
/// depends on the order it adds them in, across servers as across one
/// DuckDB's own threads. From Parquet it is a DECIMAL and the sums are exact.
const AGGREGATES: &str =
    "count(*) AS n, round(sum(v), 6) AS total, min(v) AS lo, max(v) AS hi, round(avg(v), 6) AS mean";

fn aggregations() -> Value {
    json!([
        { "column": "", "func": "count", "output": "n" },
        { "column": "v", "func": "sum", "output": "total" },
        { "column": "v", "func": "min", "output": "lo" },
        { "column": "v", "func": "max", "output": "hi" },
        { "column": "v", "func": "avg", "output": "mean" }
    ])
}

/// `sql` over the node's rows, which the run wrote to table `o.out` in a
/// DuckDB file: a Parquet file would turn a HUGEINT into a DOUBLE on its own.
fn read_back(bin: &str, out: &str, sql: &str) -> Vec<Value> {
    query(bin, &format!("ATTACH '{out}' AS o (READ_ONLY); {sql}"))
}

/// The node's rows, the same way the reference query is written.
fn grouped(bin: &str, out: &str) -> Vec<Value> {
    read_back(bin, out, "SELECT k, n, round(total, 6) AS total, lo, hi, round(mean, 6) AS mean FROM o.out ORDER BY k")
}

#[test]
fn split_over_two_servers_the_answer_is_one_duckdbs() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 7, 3_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    let (a, b) = (Server::start(&bin, ""), Server::start(&bin, ""));
    let out = slash(&tmp.path().join("out.duckdb"));
    let r = run(&bin, json!({
        "servers": format!("{}\n{}", a.addr(), b.addr()), "token": TOKEN,
        "path": pattern, "filter": "v > 10", "groupBy": ["k"], "aggregations": aggregations()
    }), &out);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let note = r.nodes["s"].note.clone().unwrap_or_default();
    assert!(note.contains("7 file(s) over 2 server(s)"), "{note}");
    assert!(!note.contains(TOKEN), "the token must not reach a note: {note}");

    let want = query(&bin, &format!(
        "SELECT k, {AGGREGATES} FROM read_parquet('{pattern}') WHERE v > 10 GROUP BY k ORDER BY k"
    ));
    assert_eq!(want.len(), 40);
    assert_eq!(grouped(&bin, &out), want);
    // The count stays a BIGINT, as count(*) is, not the HUGEINT its partials sum to.
    let n_type = read_back(&bin, &out, "SELECT column_type FROM (DESCRIBE SELECT n FROM o.out)");
    assert_eq!(n_type[0]["column_type"], "BIGINT");
}

#[test]
fn without_aggregation_every_server_sends_its_rows() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 5, 2_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    let (a, b) = (Server::start(&bin, ""), Server::start(&bin, ""));
    let out = slash(&tmp.path().join("out.duckdb"));
    let r = run(&bin, json!({
        "servers": [a.addr(), b.addr()], "token": TOKEN,
        "path": pattern, "filter": "id % 7 = 3", "columns": ["id", "v"]
    }), &out);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let want = query(&bin, &format!(
        "SELECT id, v FROM read_parquet('{pattern}') WHERE id % 7 = 3 ORDER BY id"
    ));
    assert!(want.len() > 1000);
    assert_eq!(read_back(&bin, &out, "SELECT * FROM o.out ORDER BY id"), want);
}

/// Each server would sniff its own share of a CSV and could settle on other
/// types than one DuckDB reading the whole pattern. Here the first server's
/// share holds only codes like `1.50`, which on their own sniff as numbers and
/// come back as `1.5`; read with the rest they are text. Every server reads with
/// the types the whole pattern gives.
#[test]
fn csv_shares_read_with_the_whole_patterns_types() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    // Dealt in name order: 00 and 02 to the first server, 01 and 03 to the second.
    for (name, body) in [
        ("part_00.csv", "code,v\n1.50,10\n2.50,20\n1.50,5\n"),
        ("part_01.csv", "code,v\nx,1\ny,2\n"),
        ("part_02.csv", "code,v\n2.50,7\n1.50,1\n"),
        ("part_03.csv", "code,v\nx,3\nz,4\n"),
    ] {
        std::fs::write(data.join(name), body).unwrap();
    }
    let pattern = slash(&data.join("*.csv"));
    let (a, b) = (Server::start(&bin, ""), Server::start(&bin, ""));
    let out = slash(&tmp.path().join("out.duckdb"));
    let r = run(&bin, json!({
        "servers": format!("{}, {}", a.addr(), b.addr()), "token": TOKEN, "format": "csv",
        "readOptions": "header = true", "path": pattern, "groupBy": ["code"],
        "aggregations": [{ "column": "", "func": "count", "output": "n" }, { "column": "v", "func": "sum", "output": "total" }]
    }), &out);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let want = query(&bin, &format!(
        "SELECT code, count(*) AS n, sum(v) AS total FROM read_csv('{pattern}', header = true) GROUP BY code ORDER BY code"
    ));
    assert_eq!(want[0]["code"], "1.50", "one DuckDB reads the codes as text: {want:?}");
    assert_eq!(read_back(&bin, &out, "SELECT code, n, total FROM o.out ORDER BY code"), want);
}

/// A server that refuses its share does not fail the run: the share goes to
/// the next server, and the note says where and why.
#[test]
fn a_share_a_server_refuses_moves_to_the_next() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 4, 2_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    // Answers the version check and the listing, refuses to read any file.
    let refuses = Server::start(
        &bin,
        "CREATE MACRO no_reads(sid, q) AS NOT contains(q, 'read_parquet');\n\
         SET GLOBAL quack_authorization_function = 'no_reads';",
    );
    let fine = Server::start(&bin, "");
    let out = slash(&tmp.path().join("out.duckdb"));
    let r = run(&bin, json!({
        "servers": format!("{}\n{}", refuses.addr(), fine.addr()), "token": TOKEN,
        "path": pattern, "groupBy": ["k"], "aggregations": aggregations()
    }), &out);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let note = r.nodes["s"].note.clone().unwrap_or_default();
    assert!(
        note.contains(&format!("share 1 ran on quack:{} after quack:{} failed", fine.addr(), refuses.addr())),
        "{note}"
    );
    let want = query(&bin, &format!(
        "SELECT k, {AGGREGATES} FROM read_parquet('{pattern}') GROUP BY k ORDER BY k"
    ));
    assert_eq!(grouped(&bin, &out), want);
}

/// A share no server will read fails the run, naming what each server said,
/// rather than leaving that share's rows out of the result.
#[test]
fn a_share_every_server_refuses_fails_the_run() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 2, 100, "parquet");
    let no_reads = "CREATE MACRO no_reads(sid, q) AS NOT contains(q, 'read_parquet');\n\
                    SET GLOBAL quack_authorization_function = 'no_reads';";
    let (a, b) = (Server::start(&bin, no_reads), Server::start(&bin, no_reads));
    let out = slash(&tmp.path().join("out.duckdb"));
    let r = run(&bin, json!({
        "servers": [a.addr(), b.addr()], "token": TOKEN, "path": slash(&data.join("*.parquet")),
        "groupBy": ["k"], "aggregations": aggregations()
    }), &out);
    assert_eq!(r.status, "error");
    let err = r.error.unwrap_or_default();
    assert!(err.contains("failed on every server"), "{err}");
    assert!(err.contains(&format!("quack:{} failed", a.addr())) && err.contains(&format!("quack:{} failed", b.addr())), "{err}");
}

/// A sum of integers is a HUGEINT. Kept in Parquet between the servers and the
/// run it came back as a DOUBLE, which cannot hold 27021597764222979 (three
/// times 2^53 + 1) and rounds it.
#[test]
fn a_sum_of_integers_stays_exact_past_two_to_the_53() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    for i in 0..3 {
        let out = slash(&data.join(format!("part_{i}.parquet")));
        let made = query(&bin, &format!(
            "COPY (SELECT 9007199254740993::BIGINT AS v) TO '{out}' (FORMAT parquet); SELECT 1 AS ok"
        ));
        assert_eq!(made.len(), 1, "{out}");
    }
    let (a, b) = (Server::start(&bin, ""), Server::start(&bin, ""));
    let out = slash(&tmp.path().join("out.duckdb"));
    let r = run(&bin, json!({
        "servers": [a.addr(), b.addr()], "token": TOKEN, "path": slash(&data.join("*.parquet")),
        "aggregations": [{ "column": "v", "func": "sum", "output": "total" }]
    }), &out);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let got = read_back(&bin, &out, "SELECT CAST(total AS VARCHAR) AS t, typeof(total) AS ty FROM o.out");
    assert_eq!(got[0]["t"], "27021597764222979", "{got:?}");
}

/// The editor's schema detect runs the node to see its columns. It reads one
/// file on the first server: here the second server does not exist and the
/// last file is not Parquet, and a detect that reached for either would fail.
#[test]
fn a_schema_detect_reads_one_file_on_the_first_server() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 3, 100, "parquet");
    std::fs::write(data.join("part_99.parquet"), b"not parquet").unwrap();
    let a = Server::start(&bin, "");
    let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let seen = DuckdbEngine::new(bin.clone().into())
        .inspect("scaleout", json!({
            "servers": format!("{}\nlocalhost:{gone}", a.addr()), "token": TOKEN,
            "path": slash(&data.join("*.parquet")), "groupBy": ["k"], "aggregations": aggregations()
        }))
        .expect("a detect needs only the first server");
    let names: Vec<&str> = seen.schema.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["k", "n", "total", "lo", "hi", "mean"]);
}

#[test]
fn a_pattern_that_matches_nothing_says_so() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let a = Server::start(&bin, "");
    let out = slash(&tmp.path().join("out.duckdb"));
    let pattern = slash(&tmp.path().join("none").join("*.parquet"));
    let r = run(&bin, json!({ "servers": a.addr(), "token": TOKEN, "path": pattern }), &out);
    assert_eq!(r.status, "error");
    let err = r.error.unwrap_or_default();
    assert!(err.contains(&format!("no file matches {pattern} on quack:{}", a.addr())), "{err}");
}

#[test]
fn a_server_that_does_not_answer_is_named_before_any_work() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 2, 100, "parquet");
    let a = Server::start(&bin, "");
    let gone = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let out = slash(&tmp.path().join("out.duckdb"));
    let r = run(&bin, json!({
        "servers": format!("{}\nlocalhost:{gone}", a.addr()), "token": TOKEN,
        "path": slash(&data.join("*.parquet")), "groupBy": ["k"], "aggregations": aggregations()
    }), &out);
    assert_eq!(r.status, "error");
    let err = r.error.unwrap_or_default();
    assert!(err.contains(&format!("quack:localhost:{gone} did not answer")), "{err}");
    assert!(!Path::new(&out).exists(), "nothing may be written when a server is missing");
}
