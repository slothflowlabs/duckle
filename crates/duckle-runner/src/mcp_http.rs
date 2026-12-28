//! `/api/mcp`: Duckle's MCP tools over Streamable HTTP.
//!
//! For agents that call a URL rather than start a process on this machine:
//! Microsoft Copilot Studio, Microsoft 365 Copilot, the GitHub Copilot cloud
//! agent. Each message is answered by the duckle-mcp installed beside this
//! binary - the server `uvx duckle mcp` starts - so the two cannot drift.
//!
//! Over stdio, whoever starts the server decides what it may touch. Here the
//! caller is whoever the console says they are, so this module decides: the
//! workspace and the DuckDB binary are this server's, every path stays inside
//! the workspace and out of the server's own state, and each tool needs the
//! role its console counterpart needs.
//!
//! Stateless: no session and no stream. A POST carries one message and gets
//! one answer, which is all the 2025-06-18 and 2025-11-25 revisions ask of a
//! server that only answers requests.

use crate::audit;
use crate::console_auth::{Identity, Role};
use crate::serve::Reply;
use duckle_duckdb_engine::pools::Gates;
use serde_json::{json, Map, Value};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

pub const PATH: &str = "/api/mcp";

/// The revisions this endpoint speaks, newest first. Both open with
/// `initialize`. A client offering neither is answered with the newest, and
/// decides for itself whether to go on.
const VERSIONS: [&str; 2] = ["2025-11-25", "2025-06-18"];

/// The server the endpoint is mounted on.
pub struct Mount<'a> {
    pub workspace: &'a Path,
    pub duckdb: &'a Path,
    /// The run pools, so a run started here waits its turn like any other.
    pub gates: &'a Gates,
    /// The role that may hand in pipeline code: what deploying a pipeline
    /// needs on the console, what saving one needs in the editor.
    pub author: Role,
}

/// Answer one request to the endpoint from a caller already signed in.
pub fn serve(method: &str, body: &[u8], who: &Identity, mount: &Mount) -> Reply {
    answer(method, body, who, mount, &|rpc| child(mount, rpc))
}

/// One JSON-RPC message to duckle-mcp, and its answer.
type Call<'a> = dyn Fn(&Value) -> Result<Value, String> + 'a;

fn answer(method: &str, body: &[u8], who: &Identity, mount: &Mount, call: &Call) -> Reply {
    if method != "POST" {
        // No stream to open and no session to end.
        let mut r = reply("405 Method Not Allowed", None);
        r.headers.push("Allow: POST".into());
        return r;
    }
    let msg: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            let e = rpc_error(Value::Null, -32700, &format!("parse error: {e}"));
            return reply("400 Bad Request", Some(&e));
        }
    };
    if msg.is_array() {
        let e = rpc_error(Value::Null, -32600, "send one message per request: batches are not accepted");
        return reply("400 Bad Request", Some(&e));
    }
    let id = msg.get("id").filter(|id| !id.is_null()).cloned();
    let (Some(method), Some(id)) = (msg.get("method").and_then(Value::as_str), id) else {
        // A notification, or an answer to a request this server never makes.
        return reply("202 Accepted", None);
    };
    let params = msg.get("params").cloned().unwrap_or(Value::Null);
    // The stateless 2026-07-28 shape. A 400 that is not one of that revision's
    // errors is how a client speaking both learns to fall back to `initialize`.
    let modern = params
        .get("_meta")
        .and_then(|m| m.get("io.modelcontextprotocol/protocolVersion"))
        .is_some();
    if method == "server/discover" || modern {
        let e = rpc_error(id, -32600, "this server opens with initialize: it speaks MCP 2025-11-25 and 2025-06-18");
        return reply("400 Bad Request", Some(&e));
    }
    let result = match method {
        "initialize" => initialize(&params, call),
        "ping" => Ok(json!({})),
        "tools/list" => list(who.role, mount, call),
        "tools/call" => call_tool(&params, who, mount, call),
        // A fixed catalog and a pipeline-format guide, and a prompt template:
        // nothing read from the workspace.
        "resources/list" | "resources/read" | "prompts/list" | "prompts/get" => {
            forward(call, method, params)
        }
        other => Err((-32601, format!("method not found: {other}"))),
    };
    let body = match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err((code, message)) => rpc_error(id, code, &message),
    };
    reply("200 OK", Some(&body))
}

fn initialize(params: &Value, call: &Call) -> Result<Value, (i64, String)> {
    let mut result = forward(call, "initialize", params.clone())?;
    let asked = params.get("protocolVersion").and_then(Value::as_str);
    let version = VERSIONS.into_iter().find(|v| Some(*v) == asked).unwrap_or(VERSIONS[0]);
    result["protocolVersion"] = json!(version);
    Ok(result)
}

/// The tools this caller may call, each showing only what they may send.
fn list(role: Role, mount: &Mount, call: &Call) -> Result<Value, (i64, String)> {
    let all = forward(call, "tools/list", json!({}))?;
    let author = role.allows(mount.author);
    let mut offered = Vec::new();
    for mut tool in all.get("tools").and_then(Value::as_array).cloned().unwrap_or_default() {
        let Some(spec) = tool.get("name").and_then(Value::as_str).and_then(spec) else {
            continue;
        };
        if !role.allows(spec.role.unwrap_or(mount.author)) {
            continue;
        }
        if let Some(schema) = tool.get_mut("inputSchema").and_then(Value::as_object_mut) {
            // This server's workspace and its pipelines folder are always the
            // ones used, and pipeline code is only for an author.
            let shown = |name: &str| match spec.arg(name) {
                Some(Arg::Workspace | Arg::Pipelines) | None => false,
                Some(Arg::Code) => author,
                Some(_) => true,
            };
            if let Some(props) = schema.get_mut("properties").and_then(Value::as_object_mut) {
                props.retain(|name, _| shown(name));
            }
            if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
                required.retain(|name| name.as_str().is_some_and(shown));
            }
        }
        offered.push(tool);
    }
    Ok(json!({ "tools": offered }))
}

fn call_tool(params: &Value, who: &Identity, mount: &Mount, call: &Call) -> Result<Value, (i64, String)> {
    let name = params.get("name").and_then(Value::as_str).unwrap_or_default();
    let Some(spec) = spec(name) else {
        return Err((-32602, format!("unknown tool: {name}")));
    };
    let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
    let action = format!("mcp.{name}");
    let target = ["path", "pipelineName"]
        .iter()
        .find_map(|k| args.get(*k).and_then(Value::as_str))
        .unwrap_or(PATH);
    let checked = match check(name, &spec, &args, who.role, mount) {
        Ok(checked) => checked,
        Err(why) => {
            audit::record(mount.workspace, Some(who), &action, target, audit::Outcome::Denied);
            // A tool error rather than a protocol one, so the agent can read
            // it, say it, and correct the call.
            return Ok(json!({ "content": [{ "type": "text", "text": why }], "isError": true }));
        }
    };
    // Reads are not recorded, as on the console.
    if checked.need != Role::Viewer {
        audit::record(mount.workspace, Some(who), &action, target, audit::Outcome::Allowed);
    }
    let _permit = checked.pool.as_deref().map(|resource_pool| mount.gates.acquire(resource_pool));
    forward(call, "tools/call", json!({ "name": name, "arguments": checked.args }))
}

/// What a tool argument is, which decides what a caller may put in it.
#[derive(Clone, Copy, PartialEq)]
enum Arg {
    /// Always this server's workspace, whatever was sent.
    Workspace,
    /// Always the workspace's pipelines folder, whatever was sent: a caller
    /// cannot know where that is.
    Pipelines,
    /// A saved pipeline in the workspace.
    Pipeline,
    /// A file or folder in the workspace.
    File,
    /// Files in the workspace.
    Files,
    /// A name that becomes part of a path: one segment, never `..`.
    Name,
    /// Pipeline code - a pipeline, a patch, a connection. Only an author sends it.
    Code,
    /// Anything else the tool reads as data.
    Value,
}

struct Spec {
    /// The least role that may call it. `None` is the role that lands
    /// pipeline code on this server.
    role: Option<Role>,
    /// What a caller may send. Anything else is refused: the DuckDB binary,
    /// Quack servers, a log folder, a build's output path.
    args: &'static [(&'static str, Arg)],
}

impl Spec {
    fn arg(&self, name: &str) -> Option<Arg> {
        self.args.iter().find(|(n, _)| *n == name).map(|(_, kind)| *kind)
    }
}

/// The tools offered here. One missing from this table is not offered at all:
/// build_pipeline writes an artifact to any path it is given, and a tool added
/// to duckle-mcp later waits here until someone decides who may call it.
fn spec(tool: &str) -> Option<Spec> {
    use Arg::*;
    use Role::{Admin, Operator, Viewer};
    let (role, args): (Option<Role>, &'static [(&'static str, Arg)]) = match tool {
        // Reading: what the console shows a viewer.
        "list_components" => (Some(Viewer), &[("kind", Value), ("query", Value), ("workspace", Workspace)]),
        "component_capabilities" => (
            Some(Viewer),
            &[("kind", Value), ("component", Name), ("supports", Value), ("workspace", Workspace)],
        ),
        "get_component_schema" => (Some(Viewer), &[("componentId", Name), ("workspace", Workspace)]),
        "asset_freshness" => (
            Some(Viewer),
            &[("workspace", Workspace), ("asset", Value), ("staleOnly", Value)],
        ),
        "workspace_impact" => (Some(Viewer), &[("workspace", Workspace), ("asset", Value)]),
        "list_workspace_files" => (Some(Viewer), &[("workspace", Workspace), ("limit", Value)]),
        "list_pipelines" => (Some(Viewer), &[("directory", Pipelines)]),
        "read_pipeline" => (Some(Viewer), &[("path", Pipeline)]),
        "validate_pipeline" => (
            Some(Viewer),
            &[("path", Pipeline), ("pipeline", Code), ("workspace", Workspace)],
        ),
        "diff_pipelines" => (
            Some(Viewer),
            &[
                ("beforePath", Pipeline),
                ("afterPath", Pipeline),
                ("before", Code),
                ("after", Code),
                ("workspace", Workspace),
            ],
        ),
        "read_run_logs" => (
            Some(Viewer),
            &[("pipelineName", Name), ("workspace", Workspace), ("tail", Value)],
        ),
        "backfill_list" => (Some(Viewer), &[("workspace", Workspace), ("pipelineName", Name)]),
        "baseline_list" => (Some(Viewer), &[("workspace", Workspace)]),
        "baseline_inspect" => (
            Some(Viewer),
            &[("workspace", Workspace), ("pipelineName", Name), ("nodeId", Name)],
        ),
        // Running saved pipelines, reading their data, moving their state.
        "run_pipeline" => (
            Some(Operator),
            &[
                ("path", Pipeline),
                ("pipeline", Code),
                ("workspace", Workspace),
                ("target", Value),
                ("gpu", Value),
                ("execution", Value),
            ],
        ),
        "run_tests" => (Some(Operator), &[("workspace", Workspace), ("paths", Files)]),
        "backfill" => (
            Some(Operator),
            &[
                ("action", Value),
                ("workspace", Workspace),
                ("path", Pipeline),
                ("from", Value),
                ("to", Value),
                ("maxConcurrent", Value),
                ("dryRun", Value),
                ("id", Name),
                ("partition", Value),
                ("occurrence", Value),
                ("force", Value),
            ],
        ),
        "backfill_set" => (
            Some(Operator),
            &[
                ("workspace", Workspace),
                ("pipelineName", Name),
                ("nodeId", Name),
                ("value", Value),
                ("valueType", Value),
                ("snapshotId", Value),
            ],
        ),
        "backfill_clear" | "baseline_clear" => (
            Some(Operator),
            &[("workspace", Workspace), ("pipelineName", Name), ("nodeId", Name)],
        ),
        "baseline_accept" => (
            Some(Operator),
            &[("workspace", Workspace), ("pipelineName", Name), ("nodeId", Name), ("history", Value)],
        ),
        "inspect_source" => (
            Some(Operator),
            &[
                ("path", File),
                ("format", Value),
                ("workspace", Workspace),
                ("sampleRows", Value),
                ("table", Value),
            ],
        ),
        "pipeline_lineage" | "suggest_contracts" => (Some(Operator), &[("pipeline", Code), ("path", Pipeline)]),
        "verify_pipeline" | "schema_drift" => (
            Some(Operator),
            &[("pipeline", Code), ("path", Pipeline), ("workspace", Workspace)],
        ),
        "check_node_sql" => (Some(Operator), &[("pipeline", Code), ("path", Pipeline), ("node", Value)]),
        "complete_node_sql" => (
            Some(Operator),
            &[
                ("pipeline", Code),
                ("path", Pipeline),
                ("node", Value),
                ("cursor", Value),
                ("limit", Value),
            ],
        ),
        "pipeline_impact" => (
            Some(Operator),
            &[("pipeline", Code), ("path", Pipeline), ("node", Value), ("column", Value)],
        ),
        "trust_report" => (
            Some(Operator),
            &[
                ("pipeline", Code),
                ("path", Pipeline),
                ("checkDrift", Value),
                ("workspace", Workspace),
            ],
        ),
        // Landing pipeline code.
        "create_pipeline" => (
            None,
            &[
                ("workspace", Workspace),
                ("directory", File),
                ("name", Value),
                ("id", Name),
                ("pipeline", Code),
                ("overwrite", Value),
                ("validate", Value),
            ],
        ),
        "update_pipeline" => (
            None,
            &[
                ("workspace", Workspace),
                ("id", Name),
                ("path", Pipeline),
                ("patch", Code),
                ("validate", Value),
            ],
        ),
        // Replication: reading where a task stands, running it, changing it.
        "replication_list" => (Some(Viewer), &[("workspace", Workspace)]),
        "replication_status" => (Some(Viewer), &[("workspace", Workspace), ("task", Name)]),
        "replication_events" => (Some(Viewer), &[("workspace", Workspace), ("task", Name), ("limit", Value)]),
        "replication_validate" | "replication_start" | "replication_stop" => {
            (Some(Operator), &[("workspace", Workspace), ("task", Name)])
        }
        "replication_reload" => (
            Some(Operator),
            &[("workspace", Workspace), ("task", Name), ("table", Value), ("target", Name)],
        ),
        "replication_compare" => (Some(Operator), &[("workspace", Workspace), ("task", Name), ("table", Value)]),
        "replication_verify" => (
            Some(Operator),
            &[("workspace", Workspace), ("task", Name), ("table", Value), ("target", Name), ("wait", Value)],
        ),
        "replication_repair" => (
            Some(Operator),
            &[("workspace", Workspace), ("task", Name), ("table", Value), ("target", Name)],
        ),
        // An admin's on both servers, as on the console and in the editor's own
        // save: a definition decides where a database's rows are sent.
        "replication_save" => (Some(Admin), &[("workspace", Workspace), ("definition", Code)]),
        "replication_reset" => (Some(Admin), &[("workspace", Workspace), ("task", Name), ("confirm", Value)]),
        "replication_remove" => (
            Some(Admin),
            &[("workspace", Workspace), ("task", Name), ("confirm", Value), ("keepDefinition", Value)],
        ),
        // Credentials.
        "list_connections" => (Some(Admin), &[("workspace", Workspace)]),
        "create_connection" => (
            Some(Admin),
            &[("workspace", Workspace), ("name", Name), ("connection", Code)],
        ),
        _ => return None,
    };
    Some(Spec { role, args })
}

/// The arguments to forward, once a call has passed.
struct Checked {
    args: Value,
    /// The pool to wait on, when the call runs a pipeline.
    pool: Option<String>,
    /// The role the call needed.
    need: Role,
}

fn check(tool: &str, spec: &Spec, args: &Value, role: Role, mount: &Mount) -> Result<Checked, String> {
    let Some(given) = args.as_object() else {
        return Err("arguments must be an object".into());
    };
    let mut need = spec.role.unwrap_or(mount.author);
    if given.keys().any(|k| spec.arg(k) == Some(Arg::Code)) && !need.allows(mount.author) {
        need = mount.author;
    }
    if !role.allows(need) {
        return Err(format!(
            "{tool} with these arguments needs the {} role; you have {}",
            need.as_str(),
            role.as_str()
        ));
    }
    let author = role.allows(mount.author);
    let ws = mount.workspace;
    let mut out = Map::new();
    let mut pool = None;
    for (key, value) in given {
        let Some(kind) = spec.arg(key) else {
            return Err(format!("{key} is not something a caller sets on this server"));
        };
        let value = match kind {
            Arg::Workspace | Arg::Pipelines => continue,
            Arg::Pipeline => {
                let (path, its_pool) = saved_pipeline(ws, text(key, value)?)?;
                pool = Some(its_pool);
                Value::from(path)
            }
            Arg::File => Value::from(workspace_file(ws, text(key, value)?)?),
            Arg::Files => {
                let Some(items) = value.as_array() else {
                    return Err(format!("{key} must be a list of paths"));
                };
                let paths = items.iter().map(|item| workspace_file(ws, text(key, item)?));
                Value::Array(paths.map(|p| p.map(Value::from)).collect::<Result<_, _>>()?)
            }
            Arg::Name => Value::from(plain(key, text(key, value)?)?),
            Arg::Code => {
                if let Some(p) = value.get("resourcePool").and_then(Value::as_str) {
                    pool = Some(p.to_string());
                }
                value.clone()
            }
            Arg::Value => value.clone(),
        };
        // A placeholder is resolved from this server's environment when the
        // tool runs, so it would read back a secret the caller cannot see.
        if !author && has_placeholder(&value) {
            return Err(format!(
                "{key}: placeholders such as ${{ENV:...}} need the {} role",
                mount.author.as_str()
            ));
        }
        out.insert(key.clone(), value);
    }
    if spec.args.iter().any(|(_, kind)| *kind == Arg::Workspace) {
        out.insert("workspace".into(), Value::from(ws.to_string_lossy().into_owned()));
    }
    if let Some((key, _)) = spec.args.iter().find(|(_, kind)| *kind == Arg::Pipelines) {
        out.insert((*key).into(), Value::from(ws.join("pipelines").to_string_lossy().into_owned()));
    }
    let pool = runs(tool, args).then(|| pool.unwrap_or_default());
    Ok(Checked { args: Value::Object(out), pool, need })
}

/// Whether a call runs a pipeline: it waits for its pool's permit, and takes
/// as long as the run does.
fn runs(tool: &str, args: &Value) -> bool {
    match tool {
        "run_pipeline" | "run_tests" => true,
        "backfill" => matches!(args.get("action").and_then(Value::as_str), Some("create" | "retry")),
        _ => false,
    }
}

fn text<'v>(key: &str, value: &'v Value) -> Result<&'v str, String> {
    value.as_str().ok_or_else(|| format!("{key} must be a string"))
}

/// One path segment, as duckle-mcp requires of a pipeline id.
fn plain<'v>(key: &str, name: &'v str) -> Result<&'v str, String> {
    let plain = !name.contains(['/', '\\'])
        && Path::new(name).file_name() == Some(std::ffi::OsStr::new(name));
    if plain {
        Ok(name)
    } else {
        Err(format!("{key} {name:?} is not a plain name"))
    }
}

fn has_placeholder(value: &Value) -> bool {
    match value {
        Value::String(s) => s.contains("${"),
        Value::Array(items) => items.iter().any(has_placeholder),
        Value::Object(map) => map.values().any(has_placeholder),
        _ => false,
    }
}

/// A file or folder in the workspace a caller may name, as an absolute path.
///
/// `${workspace}/...` is accepted the way a pipeline writes it. Never the
/// server's own state: `.duckle` holds the accounts and the keys,
/// `connections` and `secrets.env` hold credentials, and `logs` holds the
/// audit log. Those are reached through the tools made for them, at the role
/// made for them.
fn workspace_file(workspace: &Path, given: &str) -> Result<String, String> {
    let expanded = match given.strip_prefix("${workspace}") {
        Some(rest) => workspace.join(rest.trim_start_matches(['/', '\\'])).to_string_lossy().into_owned(),
        None => given.to_string(),
    };
    let path = crate::serve::confine_to_workspace(workspace, &expanded)
        .map_err(|e| format!("{given}: {e}"))?;
    let canon_ws = workspace.canonicalize().unwrap_or_else(|_| workspace.to_path_buf());
    let rel = path
        .strip_prefix(&canon_ws)
        .or_else(|_| path.strip_prefix(workspace))
        .map_err(|_| format!("{given}: give it relative to the workspace"))?;
    let parts: Vec<String> = rel
        .components()
        .map(|c| c.as_os_str().to_string_lossy().to_lowercase())
        .collect();
    let state = parts.iter().any(|p| p.starts_with('.'))
        || parts.first().is_some_and(|p| p == "connections" || p == "logs")
        || matches!(parts.as_slice(), [one] if one == "secrets.env" || one == "secrets.enc");
    if state {
        return Err(format!("{given} holds this server's own state or credentials"));
    }
    Ok(workspace.join(rel).to_string_lossy().into_owned())
}

/// A saved pipeline, and the pool its runs take.
///
/// The console's own rule for showing one: inside the workspace once links are
/// followed, and a pipeline - a thing with `nodes`.
fn saved_pipeline(workspace: &Path, given: &str) -> Result<(String, String), String> {
    let path = workspace_file(workspace, given)?;
    let real = crate::serve::resolve_in_workspace(workspace, &path).map_err(|e| format!("{given}: {e}"))?;
    let doc: Option<Value> = std::fs::read_to_string(real)
        .ok()
        .and_then(|t| serde_json::from_str(t.trim_start_matches('\u{feff}')).ok());
    let Some(doc) = doc.filter(|d| d.get("nodes").is_some_and(Value::is_array)) else {
        return Err(format!("{given} is not a pipeline"));
    };
    let pool = doc.get("resourcePool").and_then(Value::as_str).unwrap_or_default();
    Ok((path, pool.to_string()))
}

/// Ask duckle-mcp, and hand back its result or its error.
fn forward(call: &Call, method: &str, params: Value) -> Result<Value, (i64, String)> {
    let answer = call(&json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }))
        .map_err(|e| (-32603, e))?;
    if let Some(e) = answer.get("error") {
        let code = e.get("code").and_then(Value::as_i64).unwrap_or(-32603);
        let message = e.get("message").and_then(Value::as_str).unwrap_or("duckle-mcp failed");
        return Err((code, message.to_string()));
    }
    answer.get("result").cloned().ok_or((-32603, "duckle-mcp gave no result".to_string()))
}

/// One message to the duckle-mcp beside this binary, run in this workspace
/// with this server's DuckDB.
fn child(mount: &Mount, rpc: &Value) -> Result<Value, String> {
    let server = crate::swarm_relay::server()
        .map_err(|_| "duckle-mcp is not installed beside this server".to_string())?;
    let mut cmd = Command::new(server);
    cmd.current_dir(mount.workspace)
        .env("DUCKLE_WORKSPACE", mount.workspace)
        .env("DUCKLE_DUCKDB_BIN", mount.duckdb)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    let mut proc = cmd.spawn().map_err(|e| format!("starting duckle-mcp: {e}"))?;
    if let Some(mut stdin) = proc.stdin.take() {
        // Closed when it drops, so duckle-mcp answers this one line and exits.
        stdin
            .write_all(format!("{rpc}\n").as_bytes())
            .map_err(|e| format!("writing to duckle-mcp: {e}"))?;
    }
    const MAX_MCP_STDOUT: u64 = 16 * 1024 * 1024;
    let stdout = proc.stdout.take().ok_or("duckle-mcp stdout unavailable")?;
    let reader = std::thread::spawn(move || read_capped(stdout, MAX_MCP_STDOUT));
    let deadline = deadline(rpc).map(|d| std::time::Instant::now() + d);
    loop {
        match proc.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if deadline.is_none_or(|d| std::time::Instant::now() < d) => {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            Ok(None) => {
                let _ = proc.kill();
                let _ = proc.wait();
                return Err("duckle-mcp timed out".to_string());
            }
            Err(e) => return Err(format!("waiting for duckle-mcp: {e}")),
        }
    }
    let (out_bytes, over) = reader.join().map_err(|_| "reading duckle-mcp stdout failed".to_string())?;
    if over {
        return Err(format!("duckle-mcp's answer is over {} MiB", MAX_MCP_STDOUT >> 20));
    }
    let line = out_bytes.split(|b| *b == b'\n').next().unwrap_or_default();
    serde_json::from_slice(line).map_err(|e| format!("reading duckle-mcp's answer: {e}"))
}

const MCP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long duckle-mcp may take to answer this message: a run as long as it
/// takes, anything else a minute.
fn deadline(rpc: &Value) -> Option<std::time::Duration> {
    let params = &rpc["params"];
    let run = rpc["method"] == "tools/call" && runs(params["name"].as_str().unwrap_or_default(), &params["arguments"]);
    (!run).then_some(MCP_TIMEOUT)
}

/// duckle-mcp's answer up to `cap` bytes, and whether it said more.
fn read_capped(mut from: impl std::io::Read, cap: u64) -> (Vec<u8>, bool) {
    let mut buf = Vec::new();
    let _ = std::io::Read::read_to_end(&mut std::io::Read::take(&mut from, cap), &mut buf);
    let more = std::io::copy(&mut from, &mut std::io::sink()).unwrap_or(0);
    (buf, more > 0)
}

fn rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn reply(status: &str, body: Option<&Value>) -> Reply {
    Reply {
        status: status.to_string(),
        content_type: "application/json".to_string(),
        body: body.map(|b| b.to_string().into_bytes()).unwrap_or_default(),
        headers: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    fn who(role: Role) -> Identity {
        Identity { label: "agent".into(), role }
    }

    /// A pool of one, so a run holding it saturates it.
    fn gates() -> Gates {
        let mut limits = BTreeMap::new();
        limits.insert("heavy".to_string(), 1usize);
        Gates::new(duckle_duckdb_engine::pools::Pools::from_limits(limits))
    }

    fn mount<'a>(ws: &'a Path, gates: &'a Gates, author: Role) -> Mount<'a> {
        Mount { workspace: ws, duckdb: Path::new("duckdb"), gates, author }
    }

    /// GHSA-x8hc-gmmf-56gq: names that reach the server's own files without naming them.
    /// logs/ holds the audit log, which is Admin's to read. And Windows opens
    /// the same file for a trailing dot or space, or a stream suffix, which
    /// elsewhere are names of their own.
    #[test]
    fn an_alias_or_the_logs_do_not_reach_the_servers_own_files() {
        let (_tmp, ws) = workspace();
        std::fs::create_dir_all(ws.join("logs")).unwrap();
        std::fs::write(ws.join("logs").join("audit.ndjson"), "{}\n").unwrap();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        let mut paths = vec!["logs/audit.ndjson", "LOGS/audit.ndjson"];
        if cfg!(windows) {
            paths.extend(["secrets.env.", "secrets.env ", "secrets.env::$DATA", "connections./pg.json", "connections /pg.json"]);
        }
        let reached = paths
            .into_iter()
            .filter(|path| {
                let (_, body, seen) = post(&console, Role::Operator, call("inspect_source", json!({ "path": path })));
                body["result"]["isError"] != json!(true) || !tools_called(&seen).is_empty()
            })
            .collect::<Vec<_>>();
        assert!(reached.is_empty(), "reached duckle-mcp: {reached:?}");
    }

    /// A workspace holding a pipeline and some data, beside the server's own
    /// state and the workspace's credentials.
    fn workspace() -> (tempfile::TempDir, std::path::PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let ws = crate::serve::plain_workspace(tmp.path());
        for dir in ["pipelines", "data", ".duckle", "connections"] {
            std::fs::create_dir_all(ws.join(dir)).unwrap();
        }
        let files = [
            ("pipelines/orders.json", r#"{"name":"orders","nodes":[],"edges":[],"resourcePool":"heavy"}"#),
            ("data/orders.csv", "id\n1\n"),
            (".duckle/console-users.json", r#"{"users":[],"nodes":[]}"#),
            ("connections/pg.json", r#"{"password":"hunter2","nodes":[]}"#),
            ("secrets.env", "PG_PASSWORD=hunter2\n"),
        ];
        for (rel, text) in files {
            std::fs::write(ws.join(rel), text).unwrap();
        }
        (tmp, ws)
    }

    /// duckle-mcp as the endpoint sees it.
    fn fake_tools() -> Value {
        json!({ "tools": [
            { "name": "read_pipeline", "inputSchema": { "type": "object",
                "properties": { "path": { "type": "string" } }, "required": ["path"] } },
            { "name": "run_pipeline", "inputSchema": { "type": "object", "properties": {
                "pipeline": { "type": "object" }, "path": { "type": "string" },
                "duckdb": { "type": "string" }, "workspace": { "type": "string" },
                "quackServers": { "type": "string" } } } },
            { "name": "create_pipeline", "inputSchema": { "type": "object", "properties": {
                "workspace": { "type": "string" }, "name": { "type": "string" },
                "pipeline": { "type": "object" } }, "required": ["name", "pipeline"] } },
            { "name": "build_pipeline", "inputSchema": { "type": "object",
                "properties": { "out": { "type": "string" } }, "required": ["out"] } },
            { "name": "asset_freshness", "inputSchema": { "type": "object", "properties": {
                "workspace": { "type": "string" }, "asset": { "type": "string" } },
                "required": ["workspace"] } },
            { "name": "list_pipelines", "inputSchema": { "type": "object", "properties": {
                "directory": { "type": "string" } }, "required": ["directory"] } }
        ]})
    }

    /// POST one message; the status, the body, and every message that
    /// reached duckle-mcp.
    fn post(mount: &Mount, role: Role, msg: Value) -> (String, Value, Vec<Value>) {
        let seen = RefCell::new(Vec::new());
        let call = |rpc: &Value| -> Result<Value, String> {
            seen.borrow_mut().push(rpc.clone());
            let result = match rpc["method"].as_str() {
                Some("tools/list") => fake_tools(),
                Some("initialize") => json!({ "protocolVersion": "2024-11-05",
                    "capabilities": { "tools": {} }, "serverInfo": { "name": "duckle-mcp" } }),
                _ => json!({ "content": [{ "type": "text", "text": "done" }] }),
            };
            Ok(json!({ "jsonrpc": "2.0", "id": rpc["id"], "result": result }))
        };
        let r = answer("POST", msg.to_string().as_bytes(), &who(role), mount, &call);
        let body = serde_json::from_slice(&r.body).unwrap_or(Value::Null);
        (r.status, body, seen.into_inner())
    }

    fn call(name: &str, arguments: Value) -> Value {
        json!({ "jsonrpc": "2.0", "id": "c1", "method": "tools/call",
            "params": { "name": name, "arguments": arguments } })
    }

    fn tools_called(seen: &[Value]) -> Vec<&Value> {
        seen.iter().filter(|m| m["method"] == "tools/call").collect()
    }

    fn offered(mount: &Mount, role: Role) -> Vec<Value> {
        let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" });
        let (_, body, _) = post(mount, role, msg);
        body["result"]["tools"].as_array().cloned().unwrap_or_default()
    }

    fn names(tools: &[Value]) -> Vec<&str> {
        tools.iter().filter_map(|t| t["name"].as_str()).collect()
    }

    fn props<'t>(tools: &'t [Value], name: &str) -> Vec<&'t str> {
        let tool = tools.iter().find(|t| t["name"] == name).unwrap();
        tool["inputSchema"]["properties"].as_object().unwrap().keys().map(String::as_str).collect()
    }

    #[test]
    fn each_role_is_offered_only_what_it_may_call() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);

        let viewer = offered(&console, Role::Viewer);
        assert_eq!(names(&viewer), ["read_pipeline", "asset_freshness", "list_pipelines"]);
        // This server's workspace is used, so it is not asked for.
        let freshness = viewer.iter().find(|t| t["name"] == "asset_freshness").unwrap();
        assert_eq!(freshness["inputSchema"]["required"], json!([]));

        let operator = offered(&console, Role::Operator);
        assert_eq!(names(&operator), ["read_pipeline", "run_pipeline", "asset_freshness", "list_pipelines"]);
        // No DuckDB binary, no Quack servers, and no pipeline code: deploying
        // code is an admin's on the console.
        assert_eq!(props(&operator, "run_pipeline"), ["path"]);

        let admin = offered(&console, Role::Admin);
        assert_eq!(
            names(&admin),
            ["read_pipeline", "run_pipeline", "create_pipeline", "asset_freshness", "list_pipelines"]
        );
        assert_eq!(props(&admin, "run_pipeline"), ["pipeline", "path"]);

        // In the editor, saving a pipeline is an operator's.
        let editor = mount(&ws, &gates, Role::Operator);
        assert_eq!(props(&offered(&editor, Role::Operator), "run_pipeline"), ["pipeline", "path"]);
        assert!(names(&offered(&editor, Role::Operator)).contains(&"create_pipeline"));
    }

    #[test]
    fn a_tool_that_writes_anywhere_is_never_offered() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        assert!(!names(&offered(&console, Role::Admin)).contains(&"build_pipeline"));
        let (_, body, seen) = post(&console, Role::Admin, call("build_pipeline", json!({ "out": "x" })));
        assert_eq!(body["error"]["code"], json!(-32602), "{body}");
        assert!(tools_called(&seen).is_empty());
    }

    #[test]
    fn a_path_stays_in_the_workspace_and_out_of_its_state() {
        let (tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        let outside = tmp.path().parent().unwrap().join("x.json").to_string_lossy().into_owned();

        for path in [
            "../x.json",
            outside.as_str(),
            ".duckle/console-users.json",
            "pipelines/../.duckle/console-users.json",
            "connections/pg.json",
            // Inside, but not a pipeline.
            "data/orders.csv",
        ] {
            let (_, body, seen) = post(&console, Role::Viewer, call("read_pipeline", json!({ "path": path })));
            assert_eq!(body["result"]["isError"], json!(true), "{path}: {body}");
            assert!(tools_called(&seen).is_empty(), "{path} reached duckle-mcp");
        }
        for path in ["secrets.env", "SECRETS.ENV", "connections/pg.json", ".duckle/console-users.json", "../x.csv"] {
            let (_, body, seen) = post(&console, Role::Operator, call("inspect_source", json!({ "path": path })));
            assert_eq!(body["result"]["isError"], json!(true), "{path}: {body}");
            assert!(tools_called(&seen).is_empty(), "{path} reached duckle-mcp");
        }

        // Where a pipeline is, however it is named, arrives as that path.
        let saved = ws.join("pipelines").join("orders.json").to_string_lossy().into_owned();
        for path in ["pipelines/orders.json", "${workspace}/pipelines/orders.json", saved.as_str()] {
            let (_, body, seen) = post(&console, Role::Viewer, call("read_pipeline", json!({ "path": path })));
            assert_eq!(body["result"]["content"][0]["text"], json!("done"), "{path}: {body}");
            assert_eq!(body["id"], json!("c1"));
            assert_eq!(tools_called(&seen)[0]["params"]["arguments"]["path"], json!(saved), "{path}");
        }
    }

    #[test]
    fn the_server_chooses_duckdb_and_the_workspace() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        for arg in ["duckdb", "quackServers"] {
            let args = json!({ "path": "pipelines/orders.json", arg: "elsewhere" });
            let (_, body, seen) = post(&console, Role::Admin, call("run_pipeline", args));
            assert_eq!(body["result"]["isError"], json!(true), "{arg}: {body}");
            assert!(tools_called(&seen).is_empty(), "{arg} reached duckle-mcp");
        }
        let args = json!({ "workspace": "elsewhere", "asset": "orders" });
        let (_, _, seen) = post(&console, Role::Viewer, call("asset_freshness", args));
        let sent = &tools_called(&seen)[0]["params"]["arguments"];
        assert_eq!(sent["workspace"], json!(ws.to_string_lossy()));
    }

    #[test]
    fn the_server_says_where_its_pipelines_are() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        // An agent cannot know where this server keeps them, so it is not asked.
        let viewer = offered(&console, Role::Viewer);
        assert!(props(&viewer, "list_pipelines").is_empty());
        let listing = viewer.iter().find(|t| t["name"] == "list_pipelines").unwrap();
        assert_eq!(listing["inputSchema"]["required"], json!([]));
        for args in [json!({}), json!({ "directory": "." })] {
            let (_, _, seen) = post(&console, Role::Viewer, call("list_pipelines", args.clone()));
            let sent = &tools_called(&seen)[0]["params"]["arguments"];
            assert_eq!(sent["directory"], json!(ws.join("pipelines").to_string_lossy()), "{args}");
        }
    }

    #[test]
    fn pipeline_code_needs_the_role_that_lands_it_there() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        let editor = mount(&ws, &gates, Role::Operator);
        let code = json!({ "pipeline": { "nodes": [], "edges": [] } });

        let (_, body, seen) = post(&console, Role::Operator, call("run_pipeline", code.clone()));
        assert_eq!(body["result"]["isError"], json!(true), "{body}");
        assert!(tools_called(&seen).is_empty());
        let (_, body, _) = post(&console, Role::Operator, call("create_pipeline", json!({ "name": "x" })));
        assert_eq!(body["result"]["isError"], json!(true), "{body}");

        let (_, _, seen) = post(&console, Role::Admin, call("run_pipeline", code.clone()));
        assert_eq!(tools_called(&seen).len(), 1);
        let (_, _, seen) = post(&editor, Role::Operator, call("run_pipeline", code));
        assert_eq!(tools_called(&seen).len(), 1);
    }

    /// A replication definition decides where a database's rows go, so saving
    /// one is an administrator's on both servers: the editor saves a pipeline
    /// for an operator, but its own replication save is an admin's, and this
    /// way in must be no wider.
    #[test]
    fn only_an_administrator_saves_a_replication_definition_on_either_server() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let definition = json!({ "definition": { "name": "orders-eu" } });
        for author in [Role::Admin, Role::Operator] {
            let server = mount(&ws, &gates, author);
            let (_, body, seen) = post(&server, Role::Operator, call("replication_save", definition.clone()));
            assert_eq!(body["result"]["isError"], json!(true), "{body}");
            assert!(tools_called(&seen).is_empty(), "an operator's save reached duckle-mcp");
            let (_, _, seen) = post(&server, Role::Admin, call("replication_save", definition.clone()));
            assert_eq!(tools_called(&seen).len(), 1);
        }
    }

    #[test]
    fn a_placeholder_needs_the_role_that_lands_code() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        let probe = json!({ "path": "data/orders.csv", "table": "${ENV:PG_PASSWORD}" });
        let (_, body, seen) = post(&console, Role::Operator, call("inspect_source", probe.clone()));
        assert_eq!(body["result"]["isError"], json!(true), "{body}");
        assert!(tools_called(&seen).is_empty());
        let (_, _, seen) = post(&console, Role::Admin, call("inspect_source", probe));
        assert_eq!(tools_called(&seen).len(), 1);
        // The way a pipeline names a file is not a placeholder to refuse.
        let args = json!({ "path": "${workspace}/data/orders.csv" });
        let (_, _, seen) = post(&console, Role::Operator, call("inspect_source", args));
        let data = ws.join("data").join("orders.csv").to_string_lossy().into_owned();
        assert_eq!(tools_called(&seen)[0]["params"]["arguments"]["path"], json!(data));
    }

    #[test]
    fn a_name_is_one_segment() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        for name in ["../orders", "a/b", r"a\b", "..", ""] {
            let args = json!({ "pipelineName": name, "nodeId": "n1" });
            let (_, body, seen) = post(&console, Role::Operator, call("backfill_clear", args));
            assert_eq!(body["result"]["isError"], json!(true), "{name:?}: {body}");
            assert!(tools_called(&seen).is_empty(), "{name:?} reached duckle-mcp");
        }
    }

    #[test]
    fn a_run_waits_for_and_holds_its_pools_permit() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        let held = RefCell::new(None);
        let duckle_mcp = |rpc: &Value| -> Result<Value, String> {
            *held.borrow_mut() = Some(gates.is_saturated("heavy"));
            Ok(json!({ "jsonrpc": "2.0", "id": rpc["id"], "result": {} }))
        };
        let msg = call("run_pipeline", json!({ "path": "pipelines/orders.json" }));
        answer("POST", msg.to_string().as_bytes(), &who(Role::Operator), &console, &duckle_mcp);
        assert_eq!(*held.borrow(), Some(true), "the run went ahead without its pool's permit");
        assert!(!gates.is_saturated("heavy"), "the permit outlived the run");
    }

    #[test]
    fn a_refusal_and_a_change_are_audited_and_a_read_is_not() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        post(&console, Role::Viewer, call("read_pipeline", json!({ "path": "pipelines/orders.json" })));
        post(&console, Role::Operator, call("run_pipeline", json!({ "path": "pipelines/orders.json" })));
        post(&console, Role::Operator, call("create_pipeline", json!({ "name": "x" })));
        let log = std::fs::read_to_string(audit::audit_path(&ws)).unwrap_or_default();
        let entries: Vec<(String, String)> = log
            .lines()
            .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            .map(|e| (e["action"].as_str().unwrap().to_string(), e["outcome"].as_str().unwrap().to_string()))
            .collect();
        let expected = [("mcp.run_pipeline", "allowed"), ("mcp.create_pipeline", "denied")];
        let expected: Vec<(String, String)> = expected.iter().map(|(a, o)| (a.to_string(), o.to_string())).collect();
        assert_eq!(entries, expected);
    }

    #[test]
    fn it_speaks_the_handshake_revisions_and_turns_the_rest_away() {
        let (_tmp, ws) = workspace();
        let gates = gates();
        let console = mount(&ws, &gates, Role::Admin);
        let init = |version: &str| json!({ "jsonrpc": "2.0", "id": 0, "method": "initialize",
            "params": { "protocolVersion": version, "capabilities": {}, "clientInfo": { "name": "t" } } });

        let (status, body, _) = post(&console, Role::Viewer, init("2025-06-18"));
        assert_eq!(status, "200 OK");
        assert_eq!(body["result"]["protocolVersion"], json!("2025-06-18"));
        assert_eq!(body["result"]["serverInfo"]["name"], json!("duckle-mcp"));
        let (_, body, _) = post(&console, Role::Viewer, init("2099-01-01"));
        assert_eq!(body["result"]["protocolVersion"], json!("2025-11-25"));

        // A notification is accepted and not answered.
        let note = json!({ "jsonrpc": "2.0", "method": "notifications/initialized" });
        let (status, body, seen) = post(&console, Role::Viewer, note);
        assert_eq!((status.as_str(), body, seen.len()), ("202 Accepted", Value::Null, 0));

        let ping = json!({ "jsonrpc": "2.0", "id": 7, "method": "ping" });
        assert_eq!(post(&console, Role::Viewer, ping).1["result"], json!({}));
        let other = json!({ "jsonrpc": "2.0", "id": 8, "method": "logging/setLevel" });
        assert_eq!(post(&console, Role::Viewer, other).1["error"]["code"], json!(-32601));

        // The stateless revision is refused with a 400 a dual-era client
        // reads as "fall back to initialize".
        let discover = json!({ "jsonrpc": "2.0", "id": 9, "method": "server/discover" });
        assert_eq!(post(&console, Role::Viewer, discover).0, "400 Bad Request");
        let modern = json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {
            "_meta": { "io.modelcontextprotocol/protocolVersion": "2026-07-28" } } });
        assert_eq!(post(&console, Role::Viewer, modern).0, "400 Bad Request");

        let batch = json!([{ "jsonrpc": "2.0", "id": 1, "method": "ping" }]);
        assert_eq!(post(&console, Role::Viewer, batch).0, "400 Bad Request");
        let none = |_: &Value| -> Result<Value, String> { Err("not called".into()) };
        let r = answer("POST", b"not json", &who(Role::Viewer), &console, &none);
        assert_eq!(r.status, "400 Bad Request");
        let r = answer("GET", b"", &who(Role::Viewer), &console, &none);
        assert_eq!((r.status.as_str(), r.headers.as_slice()), ("405 Method Not Allowed", ["Allow: POST".to_string()].as_slice()));
    }

    /// A run takes as long as its pipeline does, so a call that runs one waits
    /// for duckle-mcp without a deadline. Anything else still has one.
    #[test]
    fn only_a_call_that_runs_a_pipeline_waits_without_a_deadline() {
        let runs = [
            call("run_pipeline", json!({ "path": "pipelines/orders.json" })),
            call("run_tests", json!({ "path": "pipelines/orders.json" })),
            call("backfill", json!({ "action": "create" })),
            call("backfill", json!({ "action": "retry" })),
        ];
        for rpc in &runs {
            assert_eq!(deadline(rpc), None, "{rpc}");
        }
        let rest = [
            call("read_pipeline", json!({ "path": "pipelines/orders.json" })),
            call("backfill", json!({ "action": "list" })),
            json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }),
        ];
        for rpc in &rest {
            assert_eq!(deadline(rpc), Some(MCP_TIMEOUT), "{rpc}");
        }
    }

    /// Past the cap the rest is read and thrown away: a child left writing to a
    /// full pipe never exits, and a run has no deadline to end it.
    #[test]
    fn an_answer_past_the_cap_is_drained_and_refused() {
        let mut long = std::io::Cursor::new(vec![b'x'; 100]);
        let (kept, over) = read_capped(&mut long, 10);
        assert_eq!((kept.len(), over, long.position()), (10, true, 100));
        let (kept, over) = read_capped(std::io::Cursor::new(vec![b'x'; 10]), 10);
        assert_eq!((kept.len(), over), (10, false));
    }
}
