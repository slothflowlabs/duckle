//! src.athena and Run in Athena through Duckle's own executor, as far as this
//! machine can take them without an AWS account: AWS's extension installs and
//! loads, the secret and the ATTACH are made, and the request reaches Athena,
//! which refuses keys that do not exist. A refusal from AWS is the pass: every
//! step before the network call worked.
//!
//! Opt-in (DUCKLE_ATHENA_SMOKE=1): it needs DuckDB 2.0.1 or later in
//! DUCKLE_DUCKDB_BIN and the network, and it downloads AWS's extension once.
//! With a real account enabled for Athena's DuckDB engine, set
//! DUCKLE_ATHENA_REGION, DUCKLE_ATHENA_WORKGROUP and the run's AWS identity, and
//! the same pipeline returns a row.

use duckle_duckdb_engine::{DuckdbEngine, PipelineDoc, RunResult};
use serde_json::{json, Value};

fn enabled() -> Option<String> {
    if std::env::var("DUCKLE_ATHENA_SMOKE").ok().as_deref() != Some("1") {
        eprintln!("skipping: set DUCKLE_ATHENA_SMOKE=1 (needs DuckDB 2.0.1 and the network)");
        return None;
    }
    std::env::var("DUCKLE_DUCKDB_BIN").ok()
}

fn run(bin: &str, component: &str, props: Value, out: &str) -> RunResult {
    let mut nodes = vec![json!({ "id": "a", "position": { "x": 0, "y": 0 },
        "data": { "label": "Athena", "componentId": component, "properties": props } })];
    let mut edges = vec![];
    if component == "src.athena" {
        nodes.push(json!({ "id": "k", "position": { "x": 0, "y": 0 },
            "data": { "label": "out", "componentId": "snk.csv", "properties": { "path": out, "hasHeader": true } } }));
        edges.push(json!({ "id": "e", "source": "a", "target": "k" }));
    }
    let doc: PipelineDoc = serde_json::from_value(json!({ "nodes": nodes, "edges": edges })).unwrap();
    DuckdbEngine::new(bin.into()).execute_pipeline(&doc)
}

/// Where Athena runs: a real account when one is given, else keys AWS refuses.
fn place() -> (Value, bool) {
    match std::env::var("DUCKLE_ATHENA_REGION") {
        Ok(region) => (
            json!({ "region": region, "cloudAuth": "environment",
                    "workgroup": std::env::var("DUCKLE_ATHENA_WORKGROUP").unwrap_or_else(|_| "primary".into()) }),
            true,
        ),
        Err(_) => (
            json!({ "region": "us-east-1", "accessKey": "DUCKLESMOKENOTAKEY00",
                    "secretKey": "duckle-smoke-test-secret-that-is-not-real" }),
            false,
        ),
    }
}

/// An error that came back from Athena, not one from Duckle or DuckDB before
/// the request. Measured 2026-12-02: "athena:GetWorkGroup to
/// https://athena.us-east-1.amazonaws.com answered HTTP 400
/// UnrecognizedClientException: The security token included in the request is
/// invalid ... signed with DuckDB secret 'secret_duckle_athena'".
fn from_aws(err: &str) -> bool {
    let e = err.to_ascii_lowercase();
    e.contains("amazonaws.com")
        && ["unrecognizedclientexception", "invalidclienttokenid", "invalidsignatureexception", "accessdeniedexception"]
            .iter()
            .any(|m| e.contains(m))
        && e.contains("secret_duckle_athena")
}

#[test]
fn an_athena_query_reaches_athena() {
    let Some(bin) = enabled() else { return };
    let tmp = tempfile::tempdir().unwrap();
    let out = tmp.path().join("out.csv").to_string_lossy().replace('\\', "/");
    let (mut props, real) = place();
    props["query"] = json!("SELECT 42 AS answer");
    let r = run(&bin, "src.athena", props, &out);
    if real {
        assert_eq!(r.status, "ok", "{:?}", r.error);
        assert!(std::fs::read_to_string(&out).unwrap().contains("42"));
    } else {
        assert_eq!(r.status, "error");
        let err = r.error.unwrap_or_default();
        eprintln!("AWS answered: {err}");
        assert!(from_aws(&err), "the run must get as far as AWS refusing the keys, got: {err}");
        assert!(!err.contains("duckle-smoke-test-secret"), "the secret key must not reach an error: {err}");
    }
}

#[test]
fn run_in_athena_reaches_athena() {
    let Some(bin) = enabled() else { return };
    let (mut props, real) = place();
    props["sql"] = json!("CREATE OR REPLACE VIEW duckle_smoke AS SELECT 1 AS one");
    let r = run(&bin, "snk.athena.execute", props, "");
    if real {
        assert_eq!(r.status, "ok", "{:?}", r.error);
    } else {
        assert_eq!(r.status, "error");
        let err = r.error.unwrap_or_default();
        eprintln!("AWS answered: {err}");
        assert!(from_aws(&err), "the run must get as far as AWS refusing the keys, got: {err}");
        assert!(!err.contains("duckle-smoke-test-secret"), "the secret key must not reach an error: {err}");
    }
}
