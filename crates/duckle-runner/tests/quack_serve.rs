//! `duckle-runner quack-serve`: a server a Scale-out Scan node can reach, that
//! answers only its token, and that stops when the runner stops.
//!
//! Needs DUCKLE_DUCKDB_BIN (DuckDB 2.0 or later).

use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const TOKEN: &str = "runner-quack-test";

fn duckdb() -> Option<String> {
    let bin = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists());
    if bin.is_none() {
        eprintln!("skipping: set DUCKLE_DUCKDB_BIN");
    }
    bin
}

/// The server's DuckDB version, asked with `token`, or None if it refused or
/// is not there.
fn ask(duckdb: &str, port: u16, token: &str) -> Option<String> {
    let mut child = Command::new(duckdb)
        .args([":memory:", "-no-init", "-list", "-noheader"])
        .env("DUCKDB_AGENT_MODE", "0")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let sql = format!(
        "SELECT v FROM quack_query('quack:localhost:{port}', 'SELECT version() AS v', token := '{token}');\n"
    );
    child.stdin.take()?.write_all(sql.as_bytes()).ok()?;
    let out = child.wait_with_output().ok()?;
    let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (out.status.success() && text.starts_with('v')).then_some(text)
}

#[test]
fn a_server_answers_its_token_and_stops_with_the_runner() {
    let Some(duckdb) = duckdb() else { return };
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let mut runner = Command::new(env!("CARGO_BIN_EXE_duckle-runner"))
        .args(["quack-serve", "--listen", &format!("localhost:{port}"), "--threads", "2", "--gpu", "off"])
        .args(["--duckdb", &duckdb])
        .env("DUCKLE_QUACK_TOKEN", TOKEN)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("the runner starts");
    let stdout = runner.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let deadline = Instant::now() + Duration::from_secs(180);
    let ready = loop {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok(line) if line.starts_with("Quack server ready on") => break line,
            Ok(_) => {}
            Err(_) => {
                assert!(runner.try_wait().unwrap().is_none(), "the runner stopped before the server was ready");
                assert!(Instant::now() < deadline, "the server was not ready in 3 minutes");
            }
        }
    };
    assert!(ready.contains(&format!("quack:localhost:{port}")), "{ready}");

    let version = ask(&duckdb, port, TOKEN).expect("the server answers its token");
    assert!(ready.contains(&version), "the ready line names the version it serves: {ready} / {version}");
    assert_eq!(ask(&duckdb, port, "not-the-token"), None, "another token is refused");

    runner.kill().unwrap();
    runner.wait().unwrap();
    // The server's stdin was the runner's to hold: it goes with the runner.
    let deadline = Instant::now() + Duration::from_secs(30);
    while ask(&duckdb, port, TOKEN).is_some() {
        assert!(Instant::now() < deadline, "the server outlived the runner");
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// An --init statement that fails stops the server before it answers, and the
/// runner says so, rather than serving without what --init was to set up.
#[test]
fn a_failing_init_stops_the_server_before_it_serves() {
    let Some(duckdb) = duckdb() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let init = tmp.path().join("init.sql");
    std::fs::write(&init, "SELECT * FROM no_such_table;\n").unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let out = Command::new(env!("CARGO_BIN_EXE_duckle-runner"))
        .args(["quack-serve", "--listen", &format!("localhost:{port}"), "--gpu", "off", "--duckdb", &duckdb])
        .arg("--init")
        .arg(&init)
        .env("DUCKLE_QUACK_TOKEN", TOKEN)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "{}", String::from_utf8_lossy(&out.stdout));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("no_such_table") && err.contains("stopped before it answered"), "{err}");
}

#[test]
fn without_a_token_it_does_not_start() {
    let out = Command::new(env!("CARGO_BIN_EXE_duckle-runner"))
        .args(["quack-serve"])
        .env_remove("DUCKLE_QUACK_TOKEN")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("DUCKLE_QUACK_TOKEN"), "{err}");
}
