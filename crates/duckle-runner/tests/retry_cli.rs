//! `duckle-runner retry`, run as the real binary.

/// A run killed under the CLI left its receipt `running` for good: only a
/// console starting up ever reconciled receipts, so a deployment that runs
/// pipelines from cron and never starts one showed the run in flight forever,
/// never exported its OpenLineage abort, and never let retention prune it.
/// `retry` is where an operator comes for that run, so it reconciles first.
#[test]
fn retry_reclaims_a_run_whose_process_is_gone() {
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path();
    let mut receipt = duckle_duckdb_engine::retry::begin(
        ws,
        "run-killed",
        "manual",
        "orders",
        &ws.join("pipelines").join("orders.json").display().to_string(),
        "hash",
        None,
    );
    // Owned by a pid that is never alive, on either platform.
    receipt.pid = Some(u32::MAX);
    // This test wrote the receipt and is still running, which is not the case it is about.
    duckle_duckdb_engine::runlock::release_started(&receipt.run_id);
    duckle_duckdb_engine::retry::write(ws, &receipt).unwrap();

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_duckle-runner"))
        .arg("retry")
        .arg("run-killed")
        .arg("--workspace")
        .arg(ws)
        .arg("--dry-run")
        .output()
        .expect("the runner starts");

    let state = duckle_duckdb_engine::retry::load(ws, "run-killed").unwrap().state;
    assert_eq!(
        state,
        duckle_duckdb_engine::retry::INTERRUPTED,
        "the killed run is still marked in flight; stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Replay from a step, end to end. A run keeps its outputs; the step after the
/// source is then fixed; the replay reads the rows the source drew in that run
/// instead of drawing new ones, writes the sink after the fixed step, and
/// leaves the sink beside it as the run wrote it.
#[test]
fn a_replay_from_a_fixed_step_reads_what_the_run_kept() {
    let Some(duckdb) = std::env::var("DUCKLE_DUCKDB_BIN").ok().filter(|b| std::path::Path::new(b).exists())
    else {
        eprintln!("skipping: set DUCKLE_DUCKDB_BIN to run");
        return;
    };
    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path();
    let at = |name: &str| ws.join(name).to_string_lossy().replace('\\', "/");
    let pipeline = |factor: u32| {
        let node = |id: &str, label: &str, comp: &str, props: serde_json::Value| {
            serde_json::json!({ "id": id, "position": { "x": 0, "y": 0 },
                                "data": { "label": label, "componentId": comp, "properties": props } })
        };
        let edge = |id: &str, s: &str, t: &str| {
            serde_json::json!({ "id": id, "source": s, "target": t, "data": { "connectionType": "main" } })
        };
        serde_json::json!({
            "nodes": [
                node("s", "Draw", "src.sql",
                     serde_json::json!({ "sql": "SELECT i, (random() * 1e9)::BIGINT AS r FROM range(5) t(i)" })),
                node("m", "Scale", "xf.map", serde_json::json!({ "expressions": [
                    { "key": "i", "value": "i" },
                    { "key": "scaled", "value": format!("r * {factor}") },
                ] })),
                node("out", "Write", "snk.csv", serde_json::json!({ "path": at("out.csv"), "hasHeader": true })),
                node("copy", "Copy", "snk.csv", serde_json::json!({ "path": at("copy.csv"), "hasHeader": true })),
            ],
            "edges": [edge("e1", "s", "m"), edge("e2", "m", "out"), edge("e3", "s", "copy")],
        })
    };
    let file = ws.join("p.json");
    let runner = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_duckle-runner"))
            .args(args)
            .env("DUCKLE_DUCKDB_BIN", &duckdb)
            .output()
            .expect("the runner starts")
    };
    let said = |o: &std::process::Output| {
        format!("{}\n{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr))
    };
    // i -> scaled, from the sink's file.
    let scaled = || -> std::collections::BTreeMap<i64, i64> {
        std::fs::read_to_string(ws.join("out.csv"))
            .unwrap()
            .lines()
            .skip(1)
            .map(|l| {
                let (i, v) = l.split_once(',').unwrap();
                (i.trim().parse().unwrap(), v.trim().parse().unwrap())
            })
            .collect()
    };

    std::fs::write(&file, pipeline(2).to_string()).unwrap();
    let first = runner(&["--pipeline", file.to_str().unwrap(), "--workspace", ws.to_str().unwrap(), "--keep-outputs"]);
    assert!(first.status.success(), "{}", said(&first));
    let stdout = String::from_utf8_lossy(&first.stdout).into_owned();
    let run_id = stdout
        .lines()
        .find_map(|l| l.strip_prefix("run id   : "))
        .expect("the run prints its id")
        .trim()
        .to_string();
    let doubled = scaled();
    assert_eq!(doubled.len(), 5, "{}", said(&first));
    std::fs::write(ws.join("copy.csv"), "left alone\n").unwrap();

    // Fix the step, then replay from it, by its name.
    std::fs::write(&file, pipeline(3).to_string()).unwrap();
    let replay = runner(&["retry", &run_id, "--workspace", ws.to_str().unwrap(), "--from", "Scale", "--rerun-sinks"]);
    assert!(replay.status.success(), "{}", said(&replay));

    let tripled = scaled();
    for (i, two_r) in &doubled {
        assert_eq!(
            tripled.get(i).map(|v| v * 2),
            Some(two_r * 3),
            "row {i}: the replay did not read the rows the run drew\n{}",
            said(&replay)
        );
    }
    assert_eq!(
        std::fs::read_to_string(ws.join("copy.csv")).unwrap(),
        "left alone\n",
        "copy is not after Scale, so it keeps what the run wrote\n{}",
        said(&replay)
    );
}
