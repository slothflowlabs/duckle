//! `duckle-runner replicate`, run as the real binary.

use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

const RUNNER: &str = env!("CARGO_BIN_EXE_duckle-runner");

/// `replicate start` leaves its task running in the background and returns -
/// to a caller that reads its output, too. On Windows a new process is handed
/// every handle its parent may share, and the launcher's standard output and
/// error usually may: they are the pipes its caller reads. A task that kept
/// them made the caller wait for an end of output that came only when the
/// task stopped, so a script, a CI step or an agent that started a task hung.
#[test]
fn start_returns_to_a_caller_reading_its_output() {
    let Some(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| Path::new(b).exists()) else {
        eprintln!("skipping: set DUCKLE_DUCKDB_BIN to run");
        return;
    };
    let ws = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(ws.path().join("replications")).unwrap();
    // A source nobody answers on: the task starts, cannot connect, and keeps
    // trying - running, which is all this needs.
    std::fs::write(
        ws.path().join("replications/held.json"),
        serde_json::json!({
            "name": "held",
            "source": {
                "componentId": "src.postgres",
                "properties": { "host": "127.0.0.1", "port": 9, "database": "x", "user": "x" },
                "tables": ["public.t"]
            },
            "targets": [{ "name": "local", "componentId": "snk.duckdb",
                          "properties": { "database": ws.path().join("copy.duckdb").to_string_lossy() } }]
        })
        .to_string(),
    )
    .unwrap();

    let (tx, rx) = std::sync::mpsc::channel();
    let path = ws.path().to_path_buf();
    let bin = duckdb.clone();
    std::thread::spawn(move || {
        let out = Command::new(RUNNER)
            .args(["replicate", "start", "held", "--workspace"])
            .arg(&path)
            .arg("--duckdb")
            .arg(&bin)
            .output();
        let _ = tx.send(out);
    });
    let returned = rx.recv_timeout(Duration::from_secs(60));

    // Whatever happened, the task must not outlive the test.
    let _ = Command::new(RUNNER).args(["replicate", "stop", "held", "--workspace"]).arg(ws.path()).output();
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        let status = Command::new(RUNNER)
            .args(["replicate", "status", "held", "--json", "--workspace"])
            .arg(ws.path())
            .output()
            .expect("status runs");
        let s: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap_or_default();
        if s["running"] == serde_json::json!(false) {
            break;
        }
        std::thread::sleep(Duration::from_millis(250));
    }

    let out = returned
        .expect("start never returned: the task it left running holds its caller's pipes")
        .expect("the runner starts");
    assert!(
        out.status.success(),
        "start failed: {}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
