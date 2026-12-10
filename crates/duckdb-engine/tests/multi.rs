//! Multi-server mode against real Quack servers on this machine: the answer a
//! single-server run gives, from files split by file and a SQLite table split
//! by key range; a sink written as one part per server; a share moved when its
//! server refuses it; and the source read here when no server answers.
//!
//! Needs DUCKLE_DUCKDB_BIN (DuckDB 2.0 or later). The servers run that same
//! binary, as Quack requires one release line on both ends.

use duckle_duckdb_engine::plan::multi::{config_from, MultiConfig};
use duckle_duckdb_engine::{DuckdbEngine, PipelineDoc, RunResult};
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const TOKEN: &str = "duckle-multi-test";

fn bin() -> Option<String> {
    let bin = std::env::var("DUCKLE_DUCKDB_BIN")
        .ok()
        .filter(|b| Path::new(b).exists());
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

/// The extensions, installed once before any server starts: servers that each
/// download one into the same cache file lose that race on a fresh runner.
fn installed(bin: &str) {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| {
        let out = Command::new(bin)
            .args([
                ":memory:",
                "-no-init",
                "-c",
                "INSTALL quack; LOAD quack; INSTALL sqlite; LOAD sqlite;",
            ])
            .env("DUCKDB_AGENT_MODE", "0")
            .output()
            .expect("duckdb runs");
        assert!(
            out.status.success(),
            "INSTALL: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    });
}

impl Server {
    /// `init` runs before the server starts, in the server's own session.
    fn start(bin: &str, init: &str) -> Server {
        Server::start_with(bin, init, &[])
    }

    /// A server started with these environment variables: how a database
    /// password reaches a server, which Duckle never sends one.
    fn start_with(bin: &str, init: &str, env: &[(&str, &str)]) -> Server {
        installed(bin);
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let log = std::env::temp_dir().join(format!("duckle-multi-server-{port}.log"));
        let mut child = Command::new(bin)
            .args([":memory:", "-no-init"])
            .env("DUCKDB_AGENT_MODE", "0")
            .envs(env.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).expect("server log"))
            .spawn()
            .expect("duckdb starts");
        let sql = format!(
            ".bail on\nSET threads = 2;\n{init}\nCALL quack_serve('quack:localhost:{port}', token := '{TOKEN}');\n"
        );
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(sql.as_bytes())
            .unwrap();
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
            assert!(
                Instant::now() < deadline,
                "the server on port {port} never answered: {}",
                said()
            );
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
        let opts = if format == "csv" {
            "FORMAT csv, HEADER true"
        } else {
            "FORMAT parquet"
        };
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
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn servers(list: &[&Server]) -> Option<MultiConfig> {
    let addrs = list.iter().map(|s| s.addr()).collect::<Vec<_>>().join(",");
    config_from(Some("multi"), Some(&addrs), Some(TOKEN), Some("1")).unwrap()
}

fn node(id: &str, cid: &str, props: Value) -> Value {
    json!({ "id": id, "position": { "x": 0, "y": 0 }, "data": { "label": id, "componentId": cid, "properties": props } })
}

fn chain(nodes: Vec<Value>) -> PipelineDoc {
    let ids: Vec<String> = nodes
        .iter()
        .map(|n| n["id"].as_str().unwrap().to_string())
        .collect();
    let edges: Vec<Value> = ids
        .windows(2)
        .map(|w| {
            json!({ "id": format!("{}{}", w[0], w[1]), "source": w[0], "target": w[1],
                         "data": { "connectionType": "main" } })
        })
        .collect();
    serde_json::from_value(json!({ "nodes": nodes, "edges": edges })).unwrap()
}

fn run(bin: &str, doc: &PipelineDoc, execution: Option<MultiConfig>) -> RunResult {
    DuckdbEngine::new(bin.into())
        .with_execution(execution)
        .execute_pipeline(doc)
}

fn duckdb_sink(out: &str) -> Value {
    node(
        "k",
        "snk.duckdb",
        json!({ "database": out, "tableName": "out", "mode": "overwrite" }),
    )
}

fn read_back(bin: &str, out: &str, sql: &str) -> Vec<Value> {
    query(bin, &format!("ATTACH '{out}' AS o (READ_ONLY); {sql}"))
}

fn note(r: &RunResult, id: &str) -> String {
    r.nodes
        .get(id)
        .and_then(|n| n.note.clone())
        .unwrap_or_default()
}

/// CSV read as DOUBLE sums in any order; rounded, the answers compare.
const GROUPED: &str =
    "SELECT k, n, round(total, 6) AS total, lo, hi, round(mean, 6) AS mean FROM o.out ORDER BY k";

fn aggregate() -> Value {
    node(
        "a",
        "xf.agg",
        json!({ "groupKeys": ["k"], "aggregations": [
            { "column": "", "func": "count", "output": "n" },
            { "column": "v", "func": "sum", "output": "total" },
            { "column": "id", "func": "min", "output": "lo" },
            { "column": "id", "func": "max", "output": "hi" },
            { "column": "v", "func": "avg", "output": "mean" }
        ]}),
    )
}

#[test]
fn csv_filtered_and_aggregated_on_three_servers_is_one_duckdbs_answer() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 7, 2_000, "csv");
    let pattern = slash(&data.join("*.csv"));
    let (a, b, c) = (
        Server::start(&bin, ""),
        Server::start(&bin, ""),
        Server::start(&bin, ""),
    );
    let doc = |out: &str| {
        chain(vec![
            node(
                "s",
                "src.csv",
                json!({ "path": pattern, "hasHeader": true }),
            ),
            node("f", "xf.filter", json!({ "predicate": "region <> 'west'" })),
            aggregate(),
            duckdb_sink(out),
        ])
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    let r = run(&bin, &doc(&one), None);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let many = slash(&tmp.path().join("many.duckdb"));
    let r = run(&bin, &doc(&many), servers(&[&a, &b, &c]));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let s = note(&r, "s");
    assert!(
        s.contains("3 share(s) split by file over 3 server(s)"),
        "{s}"
    );
    assert!(!s.contains(TOKEN), "the token must not reach a note: {s}");
    assert!(
        note(&r, "f").contains("ran on the servers with a"),
        "{}",
        note(&r, "f")
    );
    assert_eq!(r.nodes["a"].rows, Some(40), "{:?}", r.nodes["a"]);
    let want = read_back(&bin, &one, GROUPED);
    assert_eq!(want.len(), 40);
    assert_eq!(read_back(&bin, &many, GROUPED), want);
}

#[test]
fn a_sort_after_the_filter_runs_here_over_the_rows_the_servers_sent() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 4, 1_500, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    let (a, b) = (Server::start(&bin, ""), Server::start(&bin, ""));
    let doc = |out: &str| {
        chain(vec![
            node("s", "src.parquet", json!({ "path": pattern })),
            node("f", "xf.filter", json!({ "predicate": "id % 9 = 4" })),
            node("o", "xf.sort", json!({ "columns": ["id"] })),
            duckdb_sink(out),
        ])
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    assert_eq!(run(&bin, &doc(&one), None).status, "ok");
    let many = slash(&tmp.path().join("many.duckdb"));
    let r = run(&bin, &doc(&many), servers(&[&a, &b]));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    assert!(
        note(&r, "s").contains("split by file over 2 server(s)"),
        "{}",
        note(&r, "s")
    );
    assert!(
        note(&r, "o").is_empty() || !note(&r, "o").contains("multi-server"),
        "the sort ran here"
    );
    let want = read_back(&bin, &one, "SELECT * FROM o.out ORDER BY id");
    assert!(want.len() > 500);
    assert_eq!(
        read_back(&bin, &many, "SELECT * FROM o.out ORDER BY id"),
        want
    );
}

#[test]
fn a_file_sink_is_one_part_per_server_and_a_rerun_replaces_them() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 5, 2_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    let (a, b) = (Server::start(&bin, ""), Server::start(&bin, ""));
    let out = slash(&tmp.path().join("out.parquet"));
    let doc = chain(vec![
        node("s", "src.parquet", json!({ "path": pattern })),
        node("f", "xf.filter", json!({ "predicate": "region = 'east'" })),
        node("k", "snk.parquet", json!({ "path": out })),
    ]);
    let want = query(
        &bin,
        &format!("SELECT count(*) AS n FROM read_parquet('{pattern}') WHERE region = 'east'"),
    );
    let want = want[0]["n"].as_u64().unwrap();
    for _ in 0..2 {
        let r = run(&bin, &doc, servers(&[&a, &b]));
        assert_eq!(r.status, "ok", "{:?}", r.error);
        assert_eq!(r.nodes["k"].rows, Some(want), "{:?}", r.nodes["k"]);
        assert!(note(&r, "k").contains("2 part(s) in"), "{}", note(&r, "k"));
        let mut parts: Vec<String> = std::fs::read_dir(tmp.path().join("out.parquet"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        parts.sort();
        assert_eq!(parts, vec!["part-0.parquet", "part-1.parquet"]);
        let got = query(
            &bin,
            &format!("SELECT count(*) AS n FROM read_parquet('{out}/*.parquet')"),
        );
        assert_eq!(
            got[0]["n"].as_u64(),
            Some(want),
            "a rerun replaces the parts, it does not add to them"
        );
    }
    // One server would write part-0 only and leave part-1 from the run before.
    let r = run(&bin, &doc, servers(&[&a]));
    assert_eq!(r.status, "error");
    let e = r.error.unwrap_or_default();
    assert!(e.contains("part-1.parquet") && e.contains("Append"), "{e}");
}

#[test]
fn a_sqlite_table_is_split_into_key_ranges_null_keys_included() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let db = slash(&tmp.path().join("shop.sqlite"));
    let made = Command::new(&bin)
        .args([":memory:", "-no-init", "-c", &format!(
            "ATTACH '{db}' AS s (TYPE sqlite); \
             CREATE TABLE s.orders AS SELECT i AS id, i % 13 AS k, i * 3 AS v FROM range(1, 3001) t(i); \
             INSERT INTO s.orders VALUES (NULL, 1, 7), (NULL, 2, 9);"
        )])
        .env("DUCKDB_AGENT_MODE", "0")
        .output()
        .unwrap();
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    let (a, b, c) = (
        Server::start(&bin, ""),
        Server::start(&bin, ""),
        Server::start(&bin, ""),
    );
    let doc = |out: &str| {
        chain(vec![
            node(
                "s",
                "src.sqlite",
                json!({ "database": db, "tableName": "orders", "splitColumn": "id" }),
            ),
            node("f", "xf.filter", json!({ "predicate": "v % 2 = 1" })),
            node(
                "a",
                "xf.agg",
                json!({ "groupKeys": ["k"], "aggregations": [
                    { "column": "", "func": "count", "output": "n" },
                    { "column": "v", "func": "sum", "output": "total" }
                ]}),
            ),
            duckdb_sink(out),
        ])
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    assert_eq!(run(&bin, &doc(&one), None).status, "ok");
    let many = slash(&tmp.path().join("many.duckdb"));
    let r = run(&bin, &doc(&many), servers(&[&a, &b, &c]));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    assert!(
        note(&r, "s").contains("split by key range over 3 server(s)"),
        "{}",
        note(&r, "s")
    );
    let sql = "SELECT k, n, total FROM o.out ORDER BY k";
    let want = read_back(&bin, &one, sql);
    assert_eq!(want.len(), 13);
    assert_eq!(
        read_back(&bin, &many, sql),
        want,
        "the NULL-key rows are in the answer too"
    );
}

/// Each server would sniff its own share of a CSV and could settle on other
/// types than one DuckDB reading the whole pattern: the first share holds only
/// codes like `1.50`, which alone sniff as numbers and come back as `1.5`.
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
    let doc = |out: &str| {
        chain(vec![
            node(
                "s",
                "src.csv",
                json!({ "path": pattern, "hasHeader": true }),
            ),
            node("f", "xf.filter", json!({ "predicate": "v > 0" })),
            node(
                "a",
                "xf.agg",
                json!({ "groupKeys": ["code"], "aggregations": [
                    { "column": "", "func": "count", "output": "n" },
                    { "column": "v", "func": "sum", "output": "total" }
                ]}),
            ),
            duckdb_sink(out),
        ])
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    assert_eq!(run(&bin, &doc(&one), None).status, "ok");
    let many = slash(&tmp.path().join("many.duckdb"));
    let r = run(&bin, &doc(&many), servers(&[&a, &b]));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let sql = "SELECT code, n, total FROM o.out ORDER BY code";
    let want = read_back(&bin, &one, sql);
    assert_eq!(
        want[0]["code"], "1.50",
        "one DuckDB reads the codes as text: {want:?}"
    );
    assert_eq!(read_back(&bin, &many, sql), want);
}

#[test]
fn a_share_a_server_refuses_moves_to_the_next() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 4, 1_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    // Answers the version check and the listing, refuses to read any file.
    let refuses = Server::start(
        &bin,
        "CREATE MACRO no_reads(sid, q) AS NOT contains(q, 'read_parquet');\n\
         SET GLOBAL quack_authorization_function = 'no_reads';",
    );
    let fine = Server::start(&bin, "");
    let doc = |out: &str| {
        chain(vec![
            node("s", "src.parquet", json!({ "path": pattern })),
            node("f", "xf.filter", json!({ "predicate": "v > 100" })),
            aggregate(),
            duckdb_sink(out),
        ])
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    assert_eq!(run(&bin, &doc(&one), None).status, "ok");
    let many = slash(&tmp.path().join("many.duckdb"));
    let r = run(&bin, &doc(&many), servers(&[&refuses, &fine]));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let s = note(&r, "s");
    assert!(
        s.contains(&format!(
            "share 1 ran on quack:{} after quack:{} failed",
            fine.addr(),
            refuses.addr()
        )),
        "{s}"
    );
    assert_eq!(
        read_back(&bin, &many, GROUPED),
        read_back(&bin, &one, GROUPED)
    );
}

#[test]
fn with_no_server_answering_the_source_is_read_here() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 3, 1_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    // Nothing listens on this port.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let gone = config_from(
        Some("multi"),
        Some(&format!("localhost:{port}")),
        Some(TOKEN),
        Some("1"),
    )
    .unwrap();
    let doc = |out: &str| {
        chain(vec![
            node("s", "src.parquet", json!({ "path": pattern })),
            node("f", "xf.filter", json!({ "predicate": "v > 100" })),
            aggregate(),
            duckdb_sink(out),
        ])
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    assert_eq!(run(&bin, &doc(&one), None).status, "ok");
    let here = slash(&tmp.path().join("here.duckdb"));
    let r = run(&bin, &doc(&here), gone);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let s = note(&r, "s");
    assert!(
        s.contains("multi-server: read here, no server answered"),
        "{s}"
    );
    assert_eq!(
        read_back(&bin, &here, GROUPED),
        read_back(&bin, &one, GROUPED)
    );
}

/// A server keeps what it is sent, so a fragment whose SQL holds a secret value
/// runs here. A password anywhere in the pipeline makes its value a secret for
/// the whole run, the way an error message is scrubbed of it.
#[test]
fn a_fragment_whose_sql_holds_a_secret_value_runs_here() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 3, 1_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    let a = Server::start(&bin, "");
    let doc = |out: &str| {
        let mut d = chain(vec![
            node("s", "src.parquet", json!({ "path": pattern })),
            node(
                "f",
                "xf.filter",
                json!({ "predicate": "region <> 'hunter2-not-a-region'" }),
            ),
            aggregate(),
            duckdb_sink(out),
        ]);
        d.nodes.push(
            serde_json::from_value(json!({ "id": "x", "position": { "x": 0, "y": 0 }, "data": {
                "label": "x", "componentId": "src.postgres", "disabled": true,
                "properties": { "host": "db", "password": "hunter2-not-a-region", "tableName": "t" } } }))
            .unwrap(),
        );
        d
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    let r = run(&bin, &doc(&one), None);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let here = slash(&tmp.path().join("here.duckdb"));
    let r = run(&bin, &doc(&here), servers(&[&a]));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    assert!(
        !note(&r, "s").contains("multi-server"),
        "no server was sent the filter: {}",
        note(&r, "s")
    );
    assert_eq!(
        read_back(&bin, &here, GROUPED),
        read_back(&bin, &one, GROUPED)
    );
}

/// A gate set to fail, after the step the servers end on, stops the run and is
/// the step that failed - in both modes, with previews (an editor) and without
/// (`duckle-runner`), straight into the sink or through a step between. Found
/// recording a tutorial: in multi-server mode the run panel named the SINK as
/// the failure and showed the gate ok, while a single-server run of the same
/// file named the gate.
#[test]
fn a_failing_gate_after_the_servers_is_the_step_that_failed() {
    let Some(bin) = bin() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).unwrap();
    write_files(&bin, &data, 4, 1_000, "parquet");
    let pattern = slash(&data.join("*.parquet"));
    let (a, b) = (Server::start(&bin, ""), Server::start(&bin, ""));
    let doc = |out: &str, between: bool| {
        let mut nodes = vec![
            node("s", "src.parquet", json!({ "path": pattern })),
            node("f", "xf.filter", json!({ "predicate": "region <> 'west'" })),
            aggregate(),
            // Every group counts at least one row, so none is in range.
            node(
                "g",
                "qa.range",
                json!({ "column": "n", "max": 0, "onFail": "fail" }),
            ),
        ];
        // With a step between, the sink counts that step instead of the gate,
        // so the gate counts itself, and what that count failed with is the
        // evidence. Straight into the sink, nothing ran the gate by itself.
        if between {
            nodes.push(node("v", "xf.filter", json!({ "predicate": "n >= 0" })));
        }
        nodes.push(duckdb_sink(out));
        chain(nodes)
    };
    let cases = [
        ("single", None, true),
        ("single headless", None, false),
        ("multi", servers(&[&a, &b]), true),
        ("multi headless", servers(&[&a, &b]), false),
    ];
    for between in [false, true] {
        for (mode, execution, previews) in &cases {
            let mode = if between { format!("{mode}, a step between") } else { mode.to_string() };
            let out = slash(&tmp.path().join(format!("{}.duckdb", mode.replace([' ', ','], "_"))));
            let engine = DuckdbEngine::new(bin.clone().into()).with_execution(execution.clone());
            let engine = if *previews { engine } else { engine.without_previews() };
            let r = engine.execute_pipeline(&doc(&out, between));
            if execution.is_some() {
                assert!(
                    note(&r, "s").contains("split by file over 2 server(s)"),
                    "the fragment ran on the servers: {}",
                    note(&r, "s")
                );
            }
            assert_eq!(r.status, "error", "{mode}: {:?}", r.nodes);
            assert_eq!(
                r.nodes["g"].status, "error",
                "{mode}: the gate is the step that failed: {:?}",
                r.nodes
            );
            for after in ["v", "k"] {
                assert_ne!(
                    r.nodes.get(after).map(|n| n.status.as_str()),
                    Some("error"),
                    "{mode}: {after} did not fail, it never ran: {:?}",
                    r.nodes
                );
            }
        }
    }
}

/// One database's connection, from the CI job's environment.
struct Db {
    host: String,
    port: String,
    db: String,
    user: String,
    pass: String,
}

fn db_env(prefix: &str) -> Option<Db> {
    let get = |k: &str| {
        std::env::var(format!("{prefix}_{k}"))
            .ok()
            .filter(|v| !v.is_empty())
    };
    let db = Db {
        host: get("HOST")?,
        port: get("PORT")?,
        db: get("DB")?,
        user: get("USER")?,
        pass: get("PASS")?,
    };
    Some(db)
}

/// A table of 3,000 keyed rows and two with no key, made through DuckDB.
fn make_orders(bin: &str, attach: &str, table: &str) {
    let sql = format!(
        "{attach} DROP TABLE IF EXISTS d.{table}; \
         CREATE TABLE d.{table} (id BIGINT, k INTEGER, v BIGINT); \
         INSERT INTO d.{table} SELECT i, i % 13, i * 3 FROM range(1, 3001) t(i); \
         INSERT INTO d.{table} VALUES (NULL, 1, 7), (NULL, 2, 9);"
    );
    let out = Command::new(bin)
        .args([":memory:", "-no-init", "-c", &sql])
        .env("DUCKDB_AGENT_MODE", "0")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// A database source split into key ranges across servers that hold its
/// password themselves, compared with the same pipeline on one server.
fn split_database_source(bin: &str, component: &str, props: Value, servers_env: &[(&str, &str)]) {
    let tmp = tempfile::tempdir().unwrap();
    let a = Server::start_with(bin, "", servers_env);
    let b = Server::start_with(bin, "", servers_env);
    let doc = |out: &str| {
        chain(vec![
            node("s", component, props.clone()),
            node("f", "xf.filter", json!({ "predicate": "v % 2 = 1" })),
            node(
                "a",
                "xf.agg",
                json!({ "groupKeys": ["k"], "aggregations": [
                    { "column": "", "func": "count", "output": "n" },
                    { "column": "v", "func": "sum", "output": "total" }
                ]}),
            ),
            duckdb_sink(out),
        ])
    };
    let one = slash(&tmp.path().join("one.duckdb"));
    let r = run(bin, &doc(&one), None);
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let many = slash(&tmp.path().join("many.duckdb"));
    let r = run(bin, &doc(&many), servers(&[&a, &b]));
    assert_eq!(r.status, "ok", "{:?}", r.error);
    let s = note(&r, "s");
    assert!(
        s.contains("split by key range over 2 server(s)"),
        "the servers opened it with their own password: {s}"
    );
    let sql = "SELECT k, n, CAST(total AS BIGINT) AS total FROM o.out ORDER BY k";
    let want = read_back(bin, &one, sql);
    assert_eq!(want.len(), 13);
    assert_eq!(
        read_back(bin, &many, sql),
        want,
        "the NULL-key rows are in the answer too"
    );
}

/// Runs in the postgres-integration CI job (DUCKLE_PG_*).
#[test]
fn pg_a_postgres_table_is_split_into_key_ranges_by_servers_holding_the_password() {
    let Some(bin) = bin() else { return };
    let Some(pg) = db_env("DUCKLE_PG") else {
        eprintln!("skipping: set DUCKLE_PG_HOST/PORT/DB/USER/PASS");
        return;
    };
    let attach = format!(
        "ATTACH 'host={} port={} dbname={} user={} password={}' AS d (TYPE postgres);",
        pg.host, pg.port, pg.db, pg.user, pg.pass
    );
    make_orders(&bin, &attach, "duckle_multi_orders");
    let props = json!({ "host": pg.host, "port": pg.port.parse::<u64>().unwrap(), "database": pg.db,
                        "user": pg.user, "password": pg.pass, "schemaName": "public",
                        "tableName": "duckle_multi_orders", "splitColumn": "id" });
    split_database_source(
        &bin,
        "src.postgres",
        props,
        &[("PGPASSWORD", pg.pass.as_str())],
    );
}

/// Runs in the mysql-integration CI job (DUCKLE_MYSQL_*): the server reads
/// the password from MYSQL_PWD.
#[test]
fn mysql_a_mysql_table_is_split_into_key_ranges_by_servers_holding_the_password() {
    let Some(bin) = bin() else { return };
    let Some(my) = db_env("DUCKLE_MYSQL") else {
        eprintln!("skipping: set DUCKLE_MYSQL_HOST/PORT/DB/USER/PASS");
        return;
    };
    let attach = format!(
        "ATTACH 'host={} port={} database={} user={} password={}' AS d (TYPE mysql);",
        my.host, my.port, my.db, my.user, my.pass
    );
    make_orders(&bin, &attach, "duckle_multi_orders");
    let props = json!({ "host": my.host, "port": my.port.parse::<u64>().unwrap(), "database": my.db,
                        "user": my.user, "password": my.pass, "tableName": "duckle_multi_orders",
                        "splitColumn": "id" });
    split_database_source(&bin, "src.mysql", props, &[("MYSQL_PWD", my.pass.as_str())]);
}
