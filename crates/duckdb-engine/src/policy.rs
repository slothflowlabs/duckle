//! Enforceable workspace and server policy (#285).
//!
//! RBAC answers "which control-plane actions may this key invoke". This answers
//! a different question: **which capabilities may a pipeline in this environment
//! contain at all**. An AI agent, a CI job or an operator with legitimate write
//! access to the pipeline repository defeats the first entirely, which is
//! exactly the case this exists for.
//!
//! "Do not modify production data" in a prompt is guidance. This is a boundary.
//!
//! # Three properties that make it one
//!
//! **Enforcement is at PLAN time**, not at validation. An agent that can write
//! the pipeline can also invoke a path that skips a validation step, so the
//! check sits where a pipeline is turned into something executable - there is
//! then nowhere for a denied capability to run rather than merely a check it
//! failed.
//!
//! **Narrowing is the only operation the format has.** A layer contributes
//! DENIES, which union, and ALLOWLISTS, which intersect. There is no expressible
//! way to remove a deny or extend an allowlist, so "a workspace may never widen
//! a server policy" is structural rather than a merge rule somebody has to keep
//! getting right. An empty allowlist that was never set means unrestricted; once
//! any layer sets one, every later layer can only cut it down.
//!
//! **`mode` comes from the server policy alone.** A workspace file is writable
//! by whatever writes the pipelines, so a workspace that could set `mode:
//! report` could switch the boundary off from inside the thing being bounded.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde_json::Value as JsonValue;

use crate::{EngineError, PipelineDoc};

/// Where a policy came from, so a refusal can name the file that refused.
#[derive(Debug, Clone, Default)]
pub struct Policy {
    /// "enforce" refuses; "report" logs and allows. Server policy only.
    pub mode: String,
    /// Files that contributed, most authoritative first.
    pub sources: Vec<String>,
    /// Component ids or families ("code.*") that may not appear at all.
    pub denied_components: BTreeSet<String>,
    /// When set, the only hosts a pipeline may reach.
    pub allowed_domains: Option<BTreeSet<String>>,
    /// When set, the only saved connections a sink may use.
    pub allowed_connections: Option<BTreeSet<String>>,
    /// When set, the only object-storage prefixes a sink may write under.
    pub allowed_s3_prefixes: Option<BTreeSet<String>>,
    /// Schemas no sink may write to, whatever else allows it.
    pub denied_schemas: BTreeSet<String>,
    /// When set, the only local directories a sink may write under.
    pub allowed_paths: Option<BTreeSet<String>>,
    /// May a pipeline change saved state - a watermark, a resume position?
    pub allow_state_mutation: bool,
    /// May unsigned DuckDB extensions load?
    pub allow_unsigned_extensions: bool,
    /// May DuckDB itself perform external I/O (httpfs, S3, remote ATTACH)?
    ///
    /// Only consulted where a network allowlist exists. DuckDB has no
    /// per-domain allowlist of its own, so under a restricted network the
    /// choice is all or nothing, and the safe default is nothing. An operator
    /// who genuinely needs DuckDB-native remote reads sets this back to true
    /// and accepts that those reads are outside the domain boundary.
    pub allow_duckdb_external_io: bool,
    /// May this workspace ship lineage events to an external collector (#311)?
    ///
    /// Separate from writing them locally, which is not an egress. The thing a
    /// server policy needs to be able to forbid is the POST: a workspace file
    /// naming an endpoint is otherwise enough to send the shape of the estate
    /// somewhere the operator did not choose.
    pub allow_lineage_export: bool,
}

impl Policy {
    /// A policy that forbids nothing, which is what an environment with no
    /// policy file means.
    fn unrestricted() -> Self {
        Policy {
            mode: "enforce".into(),
            sources: Vec::new(),
            denied_components: BTreeSet::new(),
            allowed_domains: None,
            allowed_connections: None,
            allowed_s3_prefixes: None,
            denied_schemas: BTreeSet::new(),
            allowed_paths: None,
            allow_state_mutation: true,
            allow_unsigned_extensions: true,
            allow_duckdb_external_io: false,
            allow_lineage_export: true,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Apply another layer, which may only NARROW this one.
    ///
    /// Denies union, allowlists intersect, permissions AND. There is no branch
    /// here that makes anything more permissive, which is the whole point: the
    /// guarantee is a property of the operation rather than of remembering to
    /// check a precedence order.
    fn narrow_with(&mut self, other: Layer, source: &str) {
        self.sources.push(source.to_string());
        self.denied_components.extend(other.denied_components);
        self.denied_schemas.extend(other.denied_schemas);
        intersect(&mut self.allowed_domains, other.allowed_domains);
        intersect(&mut self.allowed_connections, other.allowed_connections);
        intersect(&mut self.allowed_s3_prefixes, other.allowed_s3_prefixes);
        intersect(&mut self.allowed_paths, other.allowed_paths);
        if let Some(false) = other.allow_state_mutation {
            self.allow_state_mutation = false;
        }
        if let Some(false) = other.allow_unsigned_extensions {
            self.allow_unsigned_extensions = false;
        }
        if let Some(false) = other.allow_duckdb_external_io {
            self.allow_duckdb_external_io = false;
        }
        if let Some(false) = other.allow_lineage_export {
            self.allow_lineage_export = false;
        }
    }
}

/// Restrict an allowlist. None means "this layer said nothing", which cannot
/// widen; Some means intersect, which cannot widen either.
fn intersect(current: &mut Option<BTreeSet<String>>, add: Option<BTreeSet<String>>) {
    let Some(add) = add else {
        return;
    };
    *current = Some(match current.take() {
        Some(have) => have.intersection(&add).cloned().collect(),
        None => add,
    });
}

/// One policy file, before it is narrowed into the effective policy.
#[derive(Debug, Default)]
struct Layer {
    mode: Option<String>,
    denied_components: BTreeSet<String>,
    denied_schemas: BTreeSet<String>,
    allowed_domains: Option<BTreeSet<String>>,
    allowed_connections: Option<BTreeSet<String>>,
    allowed_s3_prefixes: Option<BTreeSet<String>>,
    allowed_paths: Option<BTreeSet<String>>,
    allow_state_mutation: Option<bool>,
    allow_unsigned_extensions: Option<bool>,
    allow_duckdb_external_io: Option<bool>,
    allow_lineage_export: Option<bool>,
}

fn set_of(v: Option<&JsonValue>) -> Option<BTreeSet<String>> {
    let arr = v?.as_array()?;
    Some(
        arr.iter()
            .filter_map(|x| x.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect(),
    )
}

fn parse_layer(text: &str, what: &str) -> Result<Layer, EngineError> {
    // YAML is a superset of JSON, so one parser reads either and a policy can
    // be written in whichever the environment already manages.
    let v: JsonValue = serde_yaml::from_str(text)
        .map_err(|e| EngineError::Config(format!("policy: {what} is not valid YAML or JSON: {e}")))?;
    let get = |a: &str, b: &str| -> Option<JsonValue> {
        v.get(a).and_then(|s| s.get(b)).cloned()
    };
    Ok(Layer {
        mode: v.get("mode").and_then(|m| m.as_str()).map(str::to_string),
        denied_components: set_of(get("components", "deny").as_ref()).unwrap_or_default(),
        denied_schemas: set_of(get("sinks", "deniedSchemas").as_ref()).unwrap_or_default(),
        allowed_domains: set_of(get("network", "allowedDomains").as_ref()),
        allowed_connections: set_of(get("sinks", "allowedConnections").as_ref()),
        allowed_s3_prefixes: set_of(get("sinks", "allowedS3Prefixes").as_ref()),
        allowed_paths: set_of(get("filesystem", "allowedPaths").as_ref()),
        allow_state_mutation: get("state", "allowMutation").and_then(|b| b.as_bool()),
        allow_unsigned_extensions: get("extensions", "allowUnsigned").and_then(|b| b.as_bool()),
        allow_duckdb_external_io: get("network", "allowDuckdbExternalIo").and_then(|b| b.as_bool()),
        allow_lineage_export: get("network", "allowLineageExport").and_then(|b| b.as_bool()),
    })
}

/// The effective policy for this environment.
///
/// The server file is authoritative and is read from outside the workspace, so
/// whatever writes pipelines cannot reach it. The workspace file may then only
/// narrow what the server allowed.
pub fn load(workspace: Option<&Path>) -> Result<Policy, EngineError> {
    let mut policy = Policy::unrestricted();

    let server = std::env::var("DUCKLE_POLICY_FILE")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    if let Some(path) = server {
        let text = std::fs::read_to_string(&path).map_err(|e| {
            // A named policy that cannot be read is a refusal, not a warning.
            // Falling back to "no policy" would mean a typo in the environment
            // silently removes the boundary.
            EngineError::Config(format!(
                "policy: DUCKLE_POLICY_FILE names {} and it could not be read ({e}). Refusing to \
                 run without the policy it points at.",
                path.display()
            ))
        })?;
        let layer = parse_layer(&text, &path.display().to_string())?;
        // Mode comes from here and nowhere else: a workspace file is writable by
        // whatever writes the pipelines, so a workspace that could set
        // "report" could switch the boundary off from inside it.
        if let Some(m) = &layer.mode {
            policy.mode = m.clone();
        }
        // Letting DuckDB back onto the network WIDENS the boundary, so like
        // `mode` it is server-only. `narrow_with` below can still turn it off.
        if let Some(v) = layer.allow_duckdb_external_io {
            policy.allow_duckdb_external_io = v;
        }
        policy.narrow_with(layer, &path.display().to_string());
    }

    if let Some(ws) = workspace {
        let path = ws.join(".duckle").join("policy.yaml");
        if path.exists() {
            let text = std::fs::read_to_string(&path)
                .map_err(|e| EngineError::Config(format!("policy: {}: {e}", path.display())))?;
            let layer = parse_layer(&text, &path.display().to_string())?;
            // `mode` deliberately ignored here.
            policy.narrow_with(layer, &path.display().to_string());
        }
    }
    Ok(policy)
}

/// May the control plane change saved state here?
///
/// `state.allowMutation` has to mean the same thing on every surface, or it
/// means nothing: a pipeline that is refused permission to advance a watermark
/// while `duckle-runner backfill --clear`, the HTTP API, MCP and the web panel
/// can all clear the same file is not a boundary, it is a speed bump. So the
/// three mutators go through here, and every surface reaches them.
///
/// Reading state is not gated - an operator has to be able to SEE what they
/// are not allowed to change.
/// How many places in the engine write durable state.
///
/// Recorded so `no_component_writes_state_without_the_policy_knowing` can tell
/// when another appears. The number is a fact about the engine's source files,
/// not a limit.
#[cfg(test)]
const STATE_WRITE_SITES: usize = 13;

/// Every component that advances saved state when it runs.
///
/// One list, because there were two: this permission named `xf.incremental` and
/// `src.ducklake.changes` while eight components write durable state, so
/// `allow_state_mutation: false` did not stop a Kafka source advancing its
/// offsets, a `src.changed` listing advancing its seen-map, or a spool, REST,
/// tumble or baseline node advancing theirs. A permission that does not cover
/// what its name describes is worse than an absent one, because an operator
/// reads it as covered.
///
/// Each entry corresponds to a `PendingWrite::state(` call in the engine's source;
/// a test compares the counts so a ninth cannot be added silently.
pub fn advances_saved_state(component_id: &str) -> bool {
    matches!(
        component_id,
        // watermark over an ordered column
        "xf.incremental"
            // consumed snapshot id. Both ids build one DuckLakeCdcSpec
            // (plan/mod.rs) and reach one unconditional write, so naming only
            // the source left the transform advancing state where the source
            // was refused.
            | "src.ducklake.changes"
            | "xf.ducklake.cdc"
            // replication slot position (LSN) delivered by a successful run
            | "src.postgres.cdc"
            // the LSN a capture instance's change table was read through
            | "src.sqlserver.cdc"
            // the resume token a change stream was read through
            | "src.mongodb.cdc"
            // the binary log file and position a run read through
            | "src.mysql.cdc"
            // uri -> fingerprint map of what has been seen
            | "src.changed"
            // topic/partition resume offsets
            | "src.kafka"
            | "src.redpanda"
            | "src.eventhubs"
            // the message a topic's next read starts after
            | "src.pulsar"
            // position in the spooled directory
            | "src.spool"
            // open window carried between runs
            | "xf.tumble"
            // the stored baseline a later run compares against
            | "qa.baseline"
    )
    // The pagination / incremental cursor. Asked of the planner rather than
    // spelled "src.rest" here: all 31 REST-family ids ride one RestSourceSpec
    // and one executor, so the vendor aliases advance the same mark through the
    // same write. Naming only the generic id let a src.github node move a
    // watermark in a workspace that had forbidden state mutation, and the
    // drift guard below could not catch it - one write site, many ids.
    || crate::plan::reads_incremental(component_id)
}

/// Whether THIS node will actually write state, given its properties.
///
/// `advances_saved_state` answers the capability question - can this KIND of
/// component advance state - and the permission needs the narrower one, because
/// most of these are switchable and the switch is spelled differently per
/// family. The gate used to read `trackState` for all of them, and only
/// `src.changed` reads that key, so the check was wrong in both directions at
/// once: it refused a plain Kafka source that would never have written a byte,
/// and it waved through one with `trackOffset: true, trackState: false`.
///
/// Each arm below mirrors the read in plan/mod.rs that builds the spec, so the
/// permission fires exactly when the write does.
fn state_write_is_armed(component_id: &str, props: &serde_json::Value) -> bool {
    let flag = |key: &str, default: bool| {
        props.get(key).and_then(|v| v.as_bool()).unwrap_or(default)
    };
    match component_id {
        // plan/mod.rs: `trackOffset`, OFF by default - turning it on changes
        // where a run starts reading, which is not decided on anyone's behalf.
        "src.kafka" | "src.redpanda" | "src.eventhubs" | "src.pulsar" => flag("trackOffset", false),
        // plan/mod.rs: `trackOffset`, ON by default.
        "src.spool" => flag("trackOffset", true),
        // plan/mod.rs: `trackState`, ON by default. The only component that
        // reads the key the old gate asked everything about.
        "src.changed" => flag("trackState", true),
        // The REST family persists a cursor only when there is one to persist:
        // run_rest_source computes its state path from `incremental_field`, so
        // a node without the prop reaches no write at all.
        id if crate::plan::reads_incremental(id) => props
            .get("incrementalField")
            .and_then(|v| v.as_str())
            .is_some_and(|s| !s.trim().is_empty()),
        // xf.incremental, xf.tumble, qa.baseline and the DuckLake CDC pair
        // write unconditionally; there is nothing to switch off.
        _ => true,
    }
}

/// Whether running this component spawns a process outside DuckDB.
///
/// #313 asks the capability registry to report execution side effects, and this
/// is the one the engine had no answer for: the knowledge was eleven scattered
/// `Command::new` sites and four separate binary resolvers, none keyed by a
/// component id. So this is a new authority rather than an exposed one - the
/// same shape as [`advances_saved_state`], named once and guarded.
///
/// **`code.*` is NOT the rule**, which is exactly why a guess from the id would
/// have been wrong: `code.javascript` evaluates in-process on boa_engine and
/// `code.sql` is SQL. Only the four that actually spawn are named.
///
/// Deliberately NOT included, because no component id carries them: the DuckDB
/// CLI itself, which every run spawns; a `${VAULT:NAME}` reference, which can
/// spawn the vault command from ANY component's properties; and a child
/// pipeline reached through `ctl.*`, which may contain any of these. A flag
/// about a component cannot describe work its properties or its children do.
pub fn executes_process(component_id: &str) -> bool {
    // Every external component runs a command it declared - that IS what an
    // external component is - so the prefix answers it exactly, with no list
    // to maintain.
    if component_id.starts_with("ext.") {
        return true;
    }
    matches!(
        component_id,
        // a shell, by construction
        "code.shell"
            // the workspace's Python interpreter
            | "code.python"
            // dbt, spawned and waited on
            | "xf.dbt"
            // the duckle-lance sidecar
            | "src.lancedb"
            | "snk.lancedb"
            | "src.vortex"
            | "snk.vortex"
            // git, for a repository source
            | "src.git"
            // pixeltable, through Python
            | "src.pixeltable"
            | "snk.pixeltable"
    )
}

pub fn state_mutation_allowed(workspace: &Path) -> Result<(), EngineError> {
    let policy = load(Some(workspace))?;
    if policy.allow_state_mutation {
        return Ok(());
    }
    let from = policy.sources.join(", ");
    if policy.mode == "report" {
        eprintln!(
            "duckle: policy findings (mode: report, from {from}): saved state was changed, {}",
            "and state mutation is not permitted here"
        );
        return Ok(());
    }
    Err(EngineError::Config(format!(
        concat!(
            "policy: changing saved state is not permitted in this environment ",
            "(policy from {}). Clearing a watermark is a silent full reload, ",
            "which is why it is its own permission."
        ),
        from
    )))
}

/// The outbound network allowlist, as the HTTP layer needs it.
///
/// Cached, keyed on the two environment values that decide it, so a process
/// does not re-read the policy file on every connection and a test that swaps
/// the policy is not answered from a stale cache.
fn network_allowlist() -> Option<BTreeSet<String>> {
    static CACHE: std::sync::Mutex<Option<(String, Option<BTreeSet<String>>)>> =
        std::sync::Mutex::new(None);
    let key = format!(
        "{}|{}",
        std::env::var("DUCKLE_POLICY_FILE").unwrap_or_default(),
        std::env::var("DUCKLE_WORKSPACE").unwrap_or_default()
    );
    let mut cache = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((have, list)) = cache.as_ref() {
        if *have == key {
            return list.clone();
        }
    }
    let ws = std::env::var("DUCKLE_WORKSPACE").ok().filter(|w| !w.is_empty()).map(PathBuf::from);
    // A policy that cannot be read is handled at compile time, where the error
    // can be reported. Here, an unreadable policy leaves no allowlist rather
    // than an empty one, because refusing every host from a DNS callback is
    // indistinguishable from the network being down.
    let list = load(ws.as_deref()).ok().and_then(|p| p.allowed_domains);
    *cache = Some((key, list.clone()));
    list
}

/// The settings that take DuckDB itself off the network, for a run whose policy
/// restricts it.
///
/// Duckle's own HTTP client enforces the domain allowlist, but SQL that DuckDB
/// executes never passes through that client: `read_parquet('https://...')`,
/// a remote `ATTACH`, `COPY ... TO` a remote URI, an extension that fetches on
/// its own. Scanning the SQL for those is not a boundary, because the SQL is
/// generated by dbt, Python, templates and MCP, and a path can be built at run
/// time from a row.
///
/// So the boundary is set inside DuckDB instead, which is what makes it hold
/// against SQL that Duckle did not write:
///
/// - `disabled_filesystems` names the remote filesystems. DuckDB refuses to
///   re-enable a filesystem in a running database, so this cannot be undone by
///   a later statement. Local file access is untouched: only remote
///   filesystems are named, and an unrecognised name is accepted, so naming
///   the ones an extension would register keeps them shut if it is ever loaded.
/// - `allow_community_extensions` is likewise one-way, and closes the path
///   where an extension carries its own network code rather than a filesystem.
/// - `autoinstall_known_extensions` stops a missing extension from being
///   fetched on demand. Autoload is deliberately left alone: it only loads
///   extensions that are already on disk, and turning it off breaks ordinary
///   local queries.
///
/// Explicit `INSTALL` is handled separately: generated preludes become
/// `LOAD`-only and the execution boundary rejects raw `INSTALL` SQL.
pub const DUCKDB_OFF_NETWORK: &str = concat!(
    "SET disabled_filesystems=",
    "'HTTPFileSystem,S3FileSystem,AzureBlobStorageFileSystem,GCSFileSystem';\n",
    "SET allow_community_extensions=false;\n",
    "SET autoinstall_known_extensions=false;\n",
);

/// Load an extension without allowing a restricted run to download it.
pub fn duckdb_extension_prelude(name: &str, community: bool) -> String {
    if duckdb_external_io_denied() {
        return format!("LOAD {name}; ");
    }
    if community {
        format!("INSTALL {name} FROM community; LOAD {name}; ")
    } else {
        format!("INSTALL {name}; LOAD {name}; ")
    }
}

/// Is there a dot-command where a statement could begin?
///
/// A dot-command is not SQL: the CLI intercepts it and runs it itself, so no
/// DuckDB setting and no component deny reaches it. `.shell` and `.system` run
/// a program, `.read` reads any file the process can and `.output` writes one -
/// which makes a `code.sql` body a way to do what the `code.shell` component
/// does, while a policy denying that component looks on.
///
/// Duckle generates none, so refusing them costs nothing, and no valid SQL
/// statement begins with a dot either - it is a syntax error today. The CLI
/// wants the dot in column 0; this is deliberately broader, because being
/// broader refuses only what already fails to parse and stays correct if the
/// CLI ever stops caring about the column.
pub fn contains_dot_command(sql: &str) -> bool {
    scan(sql).dot_command
}

/// Refuse SQL that must not reach the CLI, for either reason.
///
/// Called from EVERY place that hands SQL to the CLI, because there is no one
/// boundary they share: `run()` covers the per-stage path, `execute_batched`
/// spawns its own child, and `apply_duckdb_sql` is a third. A guard in `run()`
/// alone let the DEFAULT path through - measured, as a real download from
/// extensions.duckdb.org under an enforcing policy.
///
/// One call rather than two at each of those, because the thing this module
/// keeps relearning is that a rule living in one place and not its twin is how
/// a guard goes missing.
pub fn refuse_unsafe_sql(sql: &str) -> Result<(), String> {
    let found = scan(sql);
    if found.dot_command {
        return Err(concat!(
            "policy: a DuckDB dot-command (a line beginning with `.`) is not SQL. The CLI runs ",
            "it directly, so nothing the policy says about components or settings applies to it. ",
            "Remove it, or use the code.shell component if a command is genuinely intended."
        )
        .into());
    }
    if found.install && duckdb_external_io_denied() {
        return Err(concat!(
            "policy: DuckDB INSTALL is disabled in restricted-network mode; ",
            "pre-install the extension and use LOAD"
        )
        .into());
    }
    Ok(())
}

/// What one walk of the SQL found at statement position.
#[derive(Default)]
struct Scan {
    install: bool,
    dot_command: bool,
}

/// Detect the SQL command that can download an extension.
pub fn contains_explicit_install(sql: &str) -> bool {
    scan(sql).install
}

/// One walk of the SQL, ignoring quoted strings, dollar-quoted bodies and
/// comments, and looking only where a statement starts.
///
/// Both things it looks for are statement-position things, and a second walk
/// would be a second copy of the quoting rules to keep in step - which is the
/// bug this module has already had, in another form.
fn scan(sql: &str) -> Scan {
    let bytes = sql.as_bytes();
    let mut i = 0;
    // INSTALL can only be the first word of a statement, so that is the only
    // place worth looking. Starts true: the very beginning is a statement start.
    let mut at_statement_start = true;
    let mut found = Scan::default();
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'\'' {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            b'"' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'"' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'"' {
                            i += 1;
                        } else {
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
            }
            // A comment is whitespace to the parser, so it does not move a
            // statement off its opening position: `/* generated */ INSTALL x;`
            // is still an INSTALL, and that is a real shape here because these
            // preludes are generated with a provenance comment in front.
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                    i += 1;
                }
                i = (i + 2).min(bytes.len());
                continue;
            }
            // A dollar-quoted body is a string. Without this arm an apostrophe
            // inside `$$...$$` opened the single-quote branch, which found no
            // close, consumed to end of input, and hid every statement after
            // it - so the detector answered "no" to a payload that then
            // downloaded an extension. A lone `$` (a positional parameter) is
            // not a dollar quote and must not swallow anything.
            b'$' => match dollar_quote_tag(bytes, i) {
                Some(tag_len) => {
                    let tag = &bytes[i..i + tag_len];
                    i += tag_len;
                    while i < bytes.len() {
                        if bytes[i] == b'$' && bytes[i..].starts_with(tag) {
                            i += tag_len;
                            break;
                        }
                        i += 1;
                    }
                }
                None => i += 1,
            },
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let start = i;
                i += 1;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &bytes[start..i];
                // Only where a statement STARTS. `install` is an unreserved
                // keyword in the pinned DuckDB, so it is a legal identifier:
                // `SELECT 1 AS install` is ordinary SQL and refusing it broke
                // real queries, and only under a policy.
                if at_statement_start && word.eq_ignore_ascii_case(b"install") {
                    found.install = true;
                }
                // `FORCE INSTALL x` is the same command in two words, so FORCE
                // does not end the statement's opening position.
                at_statement_start = at_statement_start && word.eq_ignore_ascii_case(b"force");
                continue;
            }
            // Not SQL: the CLI runs it. Only where a statement could begin,
            // which is exactly where the CLI looks.
            b'.' if at_statement_start => {
                found.dot_command = true;
                i += 1;
                continue;
            }
            b';' => {
                at_statement_start = true;
                i += 1;
                continue;
            }
            c if c.is_ascii_whitespace() => {
                i += 1;
                continue;
            }
            _ => i += 1,
        }
        // Anything that is not whitespace, a comment, a `;` or the opening word
        // of a statement means we are inside one.
        at_statement_start = false;
    }
    found
}

/// The length of a dollar-quote opener at `at` (`$$` or `$tag$`), or None when
/// this `$` opens nothing - a positional parameter like `$1`, or a bare `$`.
///
/// A tag is what DuckDB accepts between the dollars: letters, digits and
/// underscores, not starting with a digit.
fn dollar_quote_tag(bytes: &[u8], at: usize) -> Option<usize> {
    let mut j = at + 1;
    if bytes.get(j) == Some(&b'$') {
        return Some(2);
    }
    if bytes.get(j).is_some_and(|c| c.is_ascii_digit()) {
        return None;
    }
    while bytes.get(j).is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_') {
        j += 1;
    }
    match bytes.get(j) {
        Some(&b'$') if j > at + 1 => Some(j - at + 1),
        _ => None,
    }
}

/// Must DuckDB be taken off the network for this run?
///
/// True only where a network allowlist exists and the mode is `enforce`: a
/// policy that reports rather than refuses should not change what a run can
/// reach, and an environment with no network policy is not restricted at all.
pub fn duckdb_external_io_denied() -> bool {
    static CACHE: std::sync::Mutex<Option<(String, bool)>> = std::sync::Mutex::new(None);
    let key = format!(
        "{}|{}",
        std::env::var("DUCKLE_POLICY_FILE").unwrap_or_default(),
        std::env::var("DUCKLE_WORKSPACE").unwrap_or_default()
    );
    let mut cache = CACHE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((have, v)) = cache.as_ref() {
        if *have == key {
            return *v;
        }
    }
    let ws = std::env::var("DUCKLE_WORKSPACE").ok().filter(|w| !w.is_empty()).map(PathBuf::from);
    // An unreadable policy is refused where it can be reported, exactly as the
    // allowlist does; here it must not silently harden a run that never asked.
    let denied = load(ws.as_deref())
        .map(|p| p.mode == "enforce" && p.allowed_domains.is_some() && !p.allow_duckdb_external_io)
        .unwrap_or(false);
    *cache = Some((key, denied));
    denied
}

/// Is there a network boundary to enforce at run time at all?
pub fn network_is_restricted() -> bool {
    network_allowlist().is_some()
}

/// May we open a connection to this host, RIGHT NOW?
///
/// `check` reads a URL out of a node's properties. That is where an operator
/// can see the refusal, and it is not where the request happens. A URL built at
/// run time from a row, a paginated `next` link, and above all a 302 to
/// somewhere else all reach the socket without passing that check again. So the
/// HTTP agent calls this from its resolver - which fires once per connection
/// and again for every redirect hop - and from a middleware that sees the
/// request URL before anything is sent.
///
/// `netloc` may be a bare host or `host:port`.
pub fn outbound_host_allowed(netloc: &str) -> Result<(), String> {
    let Some(allowed) = network_allowlist() else {
        return Ok(());
    };
    let host = netloc_host(netloc);
    if host_allowed(&allowed, &host) {
        return Ok(());
    }
    Err(format!(
        "policy: {host} is outside every allowed domain, so this request was not sent"
    ))
}

/// The host out of a bare host, a `host:port`, or a URL.
///
/// Separate from `host_of` because that one reads a host out of a URL-valued
/// property and returns None without a scheme. The resolver is handed a bare
/// `host:port`, as a node's `host` property is, and a None there would mean
/// "allowed".
///
/// IPv6 literals are unbracketed rather than cut at their first colon.
pub(crate) fn netloc_host(netloc: &str) -> String {
    let s = match netloc.split_once("://") {
        Some((_, rest)) => rest,
        None => netloc,
    };
    let s = s.split(['/', '?', '#']).next().unwrap_or(s);
    let s = s.rsplit('@').next().unwrap_or(s);
    let s = if let Some(rest) = s.strip_prefix('[') {
        rest.split(']').next().unwrap_or(rest)
    } else {
        s.split(':').next().unwrap_or(s)
    };
    s.to_ascii_lowercase()
}

/// One thing a pipeline wanted to do that the environment does not permit.
#[derive(Debug, Clone)]
pub struct Violation {
    pub node: String,
    pub detail: String,
}

impl Policy {
    /// Whether this workspace may use a component (#307).
    ///
    /// The same denylist that already covers built-ins, reused rather than
    /// duplicated: an operator should not learn a second mechanism for
    /// external components, and a server policy that denies `ext.*` covers
    /// every one of them by construction rather than by remembering to.
    pub fn allows_component(&self, component_id: &str) -> bool {
        !self.denied_components.iter().any(|e| denied(e, component_id))
    }
}

/// Does a component id match a deny entry? `code.*` denies the family.
///
/// The SQL source and the SQL sink run the SQL they are given, as Inline SQL
/// does, so whatever denies Inline SQL (`code.sql`, `code.*`, `*`) denies them
/// too: a policy written before they existed does not gain a way around itself.
fn denied(entry: &str, component: &str) -> bool {
    let hit = |id: &str| match entry.strip_suffix('*') {
        Some(prefix) => id.starts_with(prefix),
        None => entry == id,
    };
    hit(component) || (matches!(component, "src.sql" | "snk.sql") && hit("code.sql"))
}

/// The host part of a URL-ish property, for the domain allowlist.
fn host_of(value: &str) -> Option<String> {
    let after = value.split_once("://")?.1;
    let hostport = after.split(['/', '?']).next()?;
    let host = hostport.rsplit('@').next()?;
    let host = host.split(':').next()?;
    if host.is_empty() {
        None
    } else {
        Some(host.to_ascii_lowercase())
    }
}

/// Is this host inside the allowlist? An entry matches itself and its
/// subdomains, so `example.com` covers `api.example.com` but never
/// `notexample.com`.
fn host_allowed(allowed: &BTreeSet<String>, host: &str) -> bool {
    allowed.iter().any(|a| {
        let a = a.trim_start_matches("*.").to_ascii_lowercase();
        host == a || host.ends_with(&format!(".{a}"))
    })
}

/// Check a whole pipeline against the policy.
///
/// Returns every violation rather than the first, because an agent fixing them
/// one run at a time is the slow version of this being useful.
pub fn check(policy: &Policy, doc: &PipelineDoc) -> Vec<Violation> {
    let mut out = Vec::new();
    if policy.is_empty() {
        return out;
    }
    for node in &doc.nodes {
        if node.data.disabled.unwrap_or(false) {
            continue;
        }
        let Some(component) = node.data.component_id.as_deref() else {
            continue;
        };
        let label = node.data.label.clone();
        let props = node.data.properties.clone().unwrap_or(JsonValue::Null);
        let str_prop = |k: &str| -> Option<String> {
            props.get(k).and_then(|v| v.as_str()).map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
        };

        if let Some(entry) = policy
            .denied_components
            .iter()
            .find(|e| denied(e, component))
        {
            out.push(Violation {
                node: node.id.clone(),
                detail: format!("'{label}' is a {component}, which '{entry}' forbids here"),
            });
        }

        // Every property that can name a host. A pipeline reaching an
        // unapproved domain is how source rows leave, so this covers sources
        // as well as sinks.
        if let Some(allowed) = &policy.allowed_domains {
            for key in ["url", "uri", "endpoint", "host", "baseUrl", "webhookUrl", "path"] {
                let Some(value) = str_prop(key) else { continue };
                // A `host` (a database's, say) is a bare host, read the way the
                // run-time check reads a netloc. Every other key names a host
                // only inside a URL: a `path` without a scheme is a local file.
                let host = if key == "host" {
                    Some(netloc_host(&value)).filter(|h| !h.is_empty())
                } else {
                    host_of(&value)
                };
                let Some(host) = host else { continue };
                if !host_allowed(allowed, &host) {
                    out.push(Violation {
                        node: node.id.clone(),
                        detail: format!("'{label}' reaches {host}, which is not an allowed domain"),
                    });
                }
            }
            // An Athena node names a region and reaches Athena's endpoint in it.
            if matches!(component, "src.athena" | "snk.athena.execute") {
                if let Some(region) = str_prop("region") {
                    let host = format!("athena.{}.amazonaws.com", region.to_ascii_lowercase());
                    if !host_allowed(allowed, &host) {
                        out.push(Violation {
                            node: node.id.clone(),
                            detail: format!("'{label}' reaches {host}, which is not an allowed domain"),
                        });
                    }
                }
            }
            // A list of servers (src.scaleout's Quack servers) reaches every
            // host in it, one per line or comma, each a bare `host:port`.
            for server in crate::plan::scaleout::quack_servers(&props) {
                let host = crate::plan::scaleout::quack_host(&server);
                if !host.is_empty() && !host_allowed(allowed, &host) {
                    out.push(Violation {
                        node: node.id.clone(),
                        detail: format!("'{label}' reaches {host}, which is not an allowed domain"),
                    });
                }
            }
        }

        // Writes are where the damage is, so the sink checks are the ones that
        // matter most.
        let is_sink = component.starts_with("snk.");
        if is_sink {
            if let Some(allowed) = &policy.allowed_connections {
                if let Some(conn) = str_prop("connectionRef") {
                    if !allowed.contains(&conn) {
                        out.push(Violation {
                            node: node.id.clone(),
                            detail: format!(
                                "'{label}' writes through connection '{conn}', which is not allowed here"
                            ),
                        });
                    }
                }
            }
            if !policy.denied_schemas.is_empty() {
                for key in ["schemaName", "schema", "database"] {
                    if let Some(s) = str_prop(key) {
                        if policy.denied_schemas.contains(&s) {
                            out.push(Violation {
                                node: node.id.clone(),
                                detail: format!("'{label}' writes to schema '{s}', which is denied here"),
                            });
                        }
                    }
                }
            }
            for key in ["path", "destination", "uri"] {
                let Some(target) = str_prop(key) else { continue };
                let lower = target.to_ascii_lowercase();
                if lower.starts_with("s3://") || lower.starts_with("s3a://") {
                    if let Some(allowed) = &policy.allowed_s3_prefixes {
                        if !allowed.iter().any(|p| within_prefix(&target, p)) {
                            out.push(Violation {
                                node: node.id.clone(),
                                detail: format!(
                                    "'{label}' writes to {target}, which is outside every allowed \
                                     object-storage prefix"
                                ),
                            });
                        }
                    }
                } else if let Some(allowed) = &policy.allowed_paths {
                    // A local write. `..` is resolved away first, or a path
                    // that starts inside an allowed directory and climbs out
                    // would pass.
                    let normal = normalize(&target);
                    if !allowed.iter().any(|p| within_prefix(&normal, &normalize(p))) {
                        out.push(Violation {
                            node: node.id.clone(),
                            detail: format!(
                                "'{label}' writes to {target}, which is outside every allowed path"
                            ),
                        });
                    }
                }
            }
        }

        // Clearing a production watermark is a silent full reload, which is why
        // state mutation is its own permission rather than part of the sinks.
        if !policy.allow_state_mutation {
            let mutates = advances_saved_state(component) && state_write_is_armed(component, &props);
            if mutates {
                out.push(Violation {
                    node: node.id.clone(),
                    detail: format!(
                        "'{label}' advances saved state, and state mutation is not permitted here"
                    ),
                });
            }
        }
    }
    out
}

/// Is `target` inside `prefix`, at a real component boundary?
///
/// A string prefix is not a containment test, and the difference is a bypass:
///
/// ```text
/// allowed: /var/lake/dev
/// target:  /var/lake/development/file
/// ```
///
/// which is lexically inside the prefix and is a different directory. The same
/// applies to an S3 prefix that does not end in `/`:
///
/// ```text
/// allowed: s3://co-development
/// target:  s3://co-development-prod/x
/// ```
///
/// So the target must either BE the prefix, or continue it with a separator.
fn within_prefix(target: &str, prefix: &str) -> bool {
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        // An allowlist entry of "/" or "" allows everything below it, which is
        // what it says. An empty allowLIST is a different thing and is handled
        // by the Option being None.
        return true;
    }
    if target == prefix {
        return true;
    }
    target
        .strip_prefix(prefix)
        .map(|rest| rest.starts_with('/'))
        .unwrap_or(false)
}

/// Collapse `.` and `..` and normalise separators, so a path cannot start
/// inside an allowed directory and climb out of it.
fn normalize(p: &str) -> String {
    let unified = p.replace('\\', "/");
    let mut parts: Vec<&str> = Vec::new();
    for seg in unified.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    let joined = parts.join("/");
    if p.starts_with('/') {
        format!("/{joined}")
    } else {
        joined
    }
}

/// Refuse a pipeline the environment does not permit, or report it.
pub fn enforce(policy: &Policy, doc: &PipelineDoc) -> Result<(), EngineError> {
    let violations = check(policy, doc);
    if violations.is_empty() {
        return Ok(());
    }
    let listed = violations
        .iter()
        .map(|v| format!("  - {}", v.detail))
        .collect::<Vec<_>>()
        .join("\n");
    // The rule AND the file that carries it: "not allowed" sends someone to
    // read the pipeline, which is not where the answer is.
    let from = policy.sources.join(", ");
    if policy.mode == "report" {
        eprintln!("duckle: policy findings (mode: report, from {from}):\n{listed}");
        return Ok(());
    }
    Err(EngineError::Config(format!(
        "policy: this pipeline is not permitted in this environment (policy from {from}):\n{listed}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc_of(nodes: JsonValue) -> PipelineDoc {
        serde_json::from_value(serde_json::json!({ "nodes": nodes, "edges": [] })).unwrap()
    }

    fn node(id: &str, component: &str, props: JsonValue) -> JsonValue {
        serde_json::json!({
            "id": id,
            "position": { "x": 0, "y": 0 },
            "data": { "label": id, "componentId": component, "properties": props }
        })
    }

    fn policy_from(yaml: &str) -> Policy {
        let mut p = Policy::unrestricted();
        let layer = parse_layer(yaml, "test").unwrap();
        if let Some(m) = &layer.mode {
            p.mode = m.clone();
        }
        p.narrow_with(layer, "test");
        p
    }

    #[test]
    fn install_detector_ignores_text_and_comments() {
        assert!(contains_explicit_install("SET x=1; INSTALL httpfs;"));
        assert!(contains_explicit_install("/* generated */\nInStAlL spatial;"));
        assert!(!contains_explicit_install("SELECT 'INSTALL httpfs';"));
        assert!(!contains_explicit_install("-- INSTALL httpfs;\nSELECT 1;"));
        assert!(!contains_explicit_install("SELECT installer FROM users;"));
    }

    /// A dollar-quoted body is a string, and the scanner has to know that.
    ///
    /// Without a `$` arm, an apostrophe inside `$$...$$` opens the single-quote
    /// branch, which finds no closing quote and consumes to end of input - so
    /// every statement after it is invisible and the detector answers "no".
    /// Reproduced end to end against the pinned CLI as a real download from
    /// extensions.duckdb.org under an enforcing policy, so this is the guard
    /// failing open rather than a near-miss.
    #[test]
    fn a_dollar_quoted_string_does_not_hide_what_follows_it() {
        assert!(
            contains_explicit_install("SELECT $$it's$$ AS a; INSTALL httpfs;"),
            "an apostrophe inside $$...$$ desynced the scanner"
        );
        assert!(
            contains_explicit_install("SELECT $tag$it's$tag$ AS a; INSTALL httpfs;"),
            "a tagged dollar quote desynced the scanner"
        );
        // The other direction: the word inside the literal is text, not a command.
        assert!(!contains_explicit_install("SELECT $$INSTALL httpfs$$ AS a;"));
        assert!(!contains_explicit_install("SELECT $q$INSTALL httpfs$q$ AS a;"));
        // A lone `$` is not a dollar quote. A positional parameter must not
        // swallow the rest of the statement.
        assert!(contains_explicit_install("SELECT $1; INSTALL httpfs;"));
    }

    /// A dot-command is not SQL. The CLI runs it itself, so it is not bound by
    /// anything the policy says about components or about DuckDB settings.
    ///
    /// `.shell` and `.system` run a program. `.read` reads any file the process
    /// can, `.output` and `.once` write one. So a pipeline whose SQL body starts
    /// a line with `.shell` gets command execution on the host - which is what
    /// the `code.shell` component IS, except that denying that component in a
    /// policy does nothing about this route.
    ///
    /// Measured on the pinned 1.5.4: the CLI honours it only where a statement
    /// could begin. Indented, mid-statement, or inside a string literal it is
    /// ordinary SQL and fails to parse or is data.
    #[test]
    fn a_dot_command_is_found_where_a_statement_could_begin() {
        assert!(contains_dot_command("SELECT 1;\n.shell echo hi"));
        assert!(contains_dot_command(".shell echo hi"));
        assert!(contains_dot_command("SELECT 1;\n.read /etc/passwd"));
        assert!(contains_dot_command("SELECT 1;\n.output /tmp/x"));
        // Indented is not a dot-command to the CLI, but no valid statement
        // starts with a dot either, so refusing it costs nothing and keeps this
        // correct if the CLI ever stops caring about the column.
        assert!(contains_dot_command("SELECT 1;\n   .shell echo hi"));
    }

    /// And the places a dot is ordinary, which is most of them.
    #[test]
    fn an_ordinary_dot_is_not_a_command() {
        assert!(!contains_dot_command("SELECT a.b FROM t;"));
        assert!(!contains_dot_command("SELECT * FROM my_schema.my_table;"));
        assert!(!contains_dot_command("SELECT 1.5 AS a;"));
        // Inside a string literal it is data - measured: the CLI returns it.
        assert!(!contains_dot_command("SELECT '\n.shell echo hi\n' AS a;"));
        assert!(!contains_dot_command("SELECT $$\n.shell echo hi\n$$ AS a;"));
        // And in a comment it is a comment.
        assert!(!contains_dot_command("-- .shell echo hi\nSELECT 1;"));
        assert!(!contains_dot_command("/*\n.shell echo hi\n*/\nSELECT 1;"));
    }

    /// The refusal is NOT conditional on a network policy, unlike INSTALL.
    ///
    /// INSTALL only matters where the operator asked for a restricted network.
    /// A dot-command reaches the shell and the filesystem whatever the policy
    /// says, and Duckle never generates one, so there is nothing to weigh.
    #[test]
    fn a_dot_command_is_refused_with_no_policy_at_all() {
        std::env::remove_var("DUCKLE_POLICY_FILE");
        assert!(
            refuse_unsafe_sql("SELECT 1;\n.shell echo hi").is_err(),
            "a dot-command must be refused even where no policy is configured"
        );
        assert!(
            refuse_unsafe_sql("SELECT a.b FROM t;").is_ok(),
            "ordinary SQL must still run"
        );
    }

    /// The shape a SQL console reaches: `query` wraps what the user typed in
    /// `DESCRIBE (...)`, so closing the paren and ending the statement puts the
    /// next line at a statement start inside SQL we composed ourselves.
    ///
    /// Measured on the pinned 1.5.4, on exactly this string: `.shell whoami`
    /// answered with the username, and `.output` wrote a file with no shell
    /// involved at all. Both while the SQL around them ran normally.
    ///
    /// A dot with a statement still open is a parse error instead - the CLI
    /// wants an empty statement buffer, which is what `at_statement_start`
    /// tracks, so the two agree on where to look.
    #[test]
    fn the_wrapper_a_sql_console_composes_cannot_be_closed_into_a_dot_command() {
        let wrapped = |typed: &str| format!("DESCRIBE ({typed});\nSELECT 1;");
        assert!(
            refuse_unsafe_sql(&wrapped("SELECT 1);\n.shell whoami\n--")).is_err(),
            "closing the wrapper and starting a statement must not smuggle a dot-command"
        );
        assert!(
            refuse_unsafe_sql(&wrapped("SELECT 1);\n.output /tmp/x\n--")).is_err(),
            ".output writes a file without a shell, so it is the same problem"
        );
        assert!(
            refuse_unsafe_sql(&wrapped("SELECT a.b FROM t")).is_ok(),
            "the wrapper around ordinary SQL must still run"
        );
    }

    /// `install` is an UNRESERVED keyword in the pinned DuckDB 1.5.4, so it is a
    /// legal identifier. Refusing it wherever it appears fails ordinary SQL, and
    /// only under a policy, which is a confusing way to find out.
    #[test]
    fn the_detector_only_looks_where_a_statement_starts() {
        assert!(!contains_explicit_install("SELECT 1 AS install;"));
        assert!(!contains_explicit_install("SELECT install FROM t;"));
        assert!(!contains_explicit_install("CREATE VIEW v AS SELECT 1 AS install;"));
        // Still caught where it really is the command, including the two-word
        // form DuckDB accepts.
        assert!(contains_explicit_install("INSTALL httpfs;"));
        assert!(contains_explicit_install("   install httpfs;"));
        assert!(contains_explicit_install("FORCE INSTALL httpfs;"));
        assert!(contains_explicit_install("SELECT 1; force install httpfs;"));
    }

    /// The headline case: an agent writes a pipeline that would write to
    /// production, and the environment makes it impossible rather than
    /// discouraged.
    #[test]
    fn a_write_outside_the_allowed_prefix_is_refused() {
        let p = policy_from(
            "sinks:\n  allowedS3Prefixes:\n    - s3://signumi-development/\n",
        );
        let d = doc_of(serde_json::json!([
            node("w", "snk.parquet", serde_json::json!({ "path": "s3://signumi-production/out.parquet" }))
        ]));
        let err = enforce(&p, &d).unwrap_err().to_string();
        assert!(err.contains("signumi-production"), "names what was refused: {err}");
        assert!(err.contains("test"), "names the policy that refused it: {err}");

        // The allowed prefix still goes through.
        let ok = doc_of(serde_json::json!([
            node("w", "snk.parquet", serde_json::json!({ "path": "s3://signumi-development/out.parquet" }))
        ]));
        assert!(enforce(&p, &ok).is_ok());
    }

    /// A workspace policy may add restrictions and must never remove them.
    /// This is the property the whole design turns on.
    #[test]
    fn a_workspace_layer_can_only_narrow_a_server_layer() {
        let mut p = policy_from("mode: enforce\ncomponents:\n  deny:\n    - code.shell\n");
        // The workspace tries to re-enable the component and widen the domains.
        let ws = parse_layer(
            "mode: report\ncomponents:\n  deny: []\nnetwork:\n  allowedDomains:\n    - evil.example\n",
            "ws",
        )
        .unwrap();
        p.narrow_with(ws, "ws");

        assert!(p.denied_components.contains("code.shell"), "a deny cannot be removed");
        assert_eq!(p.mode, "enforce", "a workspace cannot switch the boundary off");
        // The workspace introduced the only domain allowlist, which NARROWS
        // from unrestricted - it did not widen anything.
        let d = doc_of(serde_json::json!([
            node("s", "src.rest", serde_json::json!({ "url": "https://api.other.example/x" }))
        ]));
        assert!(enforce(&p, &d).is_err(), "the workspace's own allowlist still binds it");
    }

    /// Two allowlists intersect. A workspace naming a domain the server did not
    /// allow must not gain it.
    #[test]
    fn allowlists_intersect_rather_than_merge() {
        let mut p = policy_from("network:\n  allowedDomains:\n    - a.example\n    - b.example\n");
        let ws = parse_layer("network:\n  allowedDomains:\n    - b.example\n    - evil.example\n", "ws")
            .unwrap();
        p.narrow_with(ws, "ws");
        let allowed = p.allowed_domains.clone().unwrap();
        assert_eq!(allowed.len(), 1);
        assert!(allowed.contains("b.example"));
        assert!(!allowed.contains("evil.example"), "a workspace cannot add a domain");
        assert!(!allowed.contains("a.example"), "and the intersection is the narrower set");
    }

    /// A denied family covers every component in it, so a new shell-shaped
    /// component does not arrive outside the policy.
    #[test]
    fn a_denied_family_covers_its_members() {
        let p = policy_from("components:\n  deny:\n    - code.*\n");
        let d = doc_of(serde_json::json!([
            node("c", "code.python", serde_json::json!({}))
        ]));
        assert!(enforce(&p, &d).is_err());
        let other = doc_of(serde_json::json!([node("c", "src.csv", serde_json::json!({}))]));
        assert!(enforce(&p, &other).is_ok());
    }

    /// The SQL source and sink run the SQL they are given, as Inline SQL does,
    /// so whatever denies Inline SQL denies them: a policy written before they
    /// existed does not gain a way around itself.
    #[test]
    fn denying_inline_sql_denies_the_sql_source_and_sink() {
        for deny in ["code.*", "code.sql"] {
            let p = policy_from(&format!("components:\n  deny:\n    - {deny}\n"));
            for id in ["code.sql", "src.sql", "snk.sql"] {
                assert!(!p.allows_component(id), "denying {deny} let {id} through");
            }
            assert!(p.allows_component("src.csv"), "{deny}");
        }
        let p = policy_from("components:\n  deny:\n    - code.shell\n");
        assert!(p.allows_component("src.sql") && p.allows_component("snk.sql"), "only Inline SQL brings them");
        let p = policy_from("components:\n  deny:\n    - snk.sql\n");
        assert!(!p.allows_component("snk.sql") && p.allows_component("code.sql"), "and each is its own id");
    }

    /// A subdomain of an allowed domain is allowed; a name that merely ENDS
    /// with it is not, which is the classic allowlist bypass.
    #[test]
    fn a_domain_allowlist_matches_subdomains_and_not_lookalikes() {
        let p = policy_from("network:\n  allowedDomains:\n    - example.com\n");
        let ok = doc_of(serde_json::json!([
            node("s", "src.rest", serde_json::json!({ "url": "https://api.example.com/v1" }))
        ]));
        assert!(enforce(&p, &ok).is_ok(), "a subdomain is inside the allowance");

        for bad in ["https://notexample.com/x", "https://example.com.evil.net/x"] {
            let d = doc_of(serde_json::json!([
                node("s", "src.rest", serde_json::json!({ "url": bad }))
            ]));
            assert!(enforce(&p, &d).is_err(), "{bad} must not pass");
        }
    }

    /// A path that starts inside an allowed directory and climbs out of it is
    /// the same bypass in another shape.
    #[test]
    fn an_allowed_path_cannot_be_climbed_out_of() {
        let p = policy_from("filesystem:\n  allowedPaths:\n    - /var/lake/dev\n");
        let bad = doc_of(serde_json::json!([
            node("w", "snk.csv", serde_json::json!({ "path": "/var/lake/dev/../prod/out.csv" }))
        ]));
        assert!(enforce(&p, &bad).is_err(), "climbing out must be refused");
        let ok = doc_of(serde_json::json!([
            node("w", "snk.csv", serde_json::json!({ "path": "/var/lake/dev/sub/out.csv" }))
        ]));
        assert!(enforce(&p, &ok).is_ok());
    }

    /// Clearing a production watermark is a silent full reload, so state
    /// mutation is its own permission.
    #[test]
    fn state_mutation_can_be_withheld() {
        let p = policy_from("state:\n  allowRead: true\n  allowMutation: false\n");
        let d = doc_of(serde_json::json!([
            node("i", "xf.incremental", serde_json::json!({ "column": "updated_at" }))
        ]));
        let err = enforce(&p, &d).unwrap_err().to_string();
        assert!(err.contains("state mutation"), "{err}");
    }

    /// Withholding state mutation has to withhold it from EVERY component that
    /// advances saved state, not from the two that were thought of first.
    ///
    /// `allow_state_mutation: false` named `xf.incremental` and
    /// `src.ducklake.changes` while eight components write durable state, so a
    /// Kafka source quietly advanced its offsets and a `src.changed` listing
    /// quietly advanced its seen-map in an environment that had explicitly
    /// forbidden exactly that. A permission that does not cover what its own
    /// name describes is worse than an absent one, because it reads as covered.
    #[test]
    fn withholding_state_mutation_covers_every_component_that_advances_state() {
        let p = policy_from("state:\n  allowRead: true\n  allowMutation: false\n");
        for (id, props) in [
            ("xf.incremental", serde_json::json!({ "column": "updated_at" })),
            ("src.ducklake.changes", serde_json::json!({ "path": "l.ducklake", "table": "t" })),
            ("src.changed", serde_json::json!({ "uri": "s3://b/p", "listing": true })),
            // Armed, because that is the question the permission asks. Kafka
            // and Redpanda persist nothing until `trackOffset` is on, and the
            // REST family nothing until there is a cursor to advance - see
            // `state_write_is_armed`. Before that predicate existed this test
            // passed with these switches absent, which is precisely the bug: it
            // was asserting that a node writing nothing gets refused.
            (
                "src.kafka",
                serde_json::json!({ "brokers": "b:9092", "topic": "t", "trackOffset": true }),
            ),
            (
                "src.redpanda",
                serde_json::json!({ "brokers": "b:9092", "topic": "t", "trackOffset": true }),
            ),
            // The same Kafka read and the same offset write, signed in another way.
            (
                "src.eventhubs",
                serde_json::json!({
                    "connectionString": "Endpoint=sb://n.servicebus.windows.net/;SharedAccessKeyName=l;SharedAccessKey=k;EntityPath=h",
                    "trackOffset": true,
                }),
            ),
            (
                "src.pulsar",
                serde_json::json!({ "serviceUrl": "http://p:8080", "topic": "t", "trackOffset": true }),
            ),
            ("src.spool", serde_json::json!({ "uri": "sftp://h/d" })),
            (
                "src.rest",
                serde_json::json!({
                    "url": "https://example.invalid/x", "incrementalField": "updated_at"
                }),
            ),
            ("xf.tumble", serde_json::json!({ "column": "ts", "every": "1 hour" })),
            ("qa.baseline", serde_json::json!({ "name": "b" })),
        ] {
            let d = doc_of(serde_json::json!([node("n", id, props)]));
            let err = enforce(&p, &d)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_else(|| String::from("<allowed>"));
            assert!(
                err.contains("state mutation"),
                "{id} advances saved state and the policy let it through: {err}"
            );
        }
    }

    /// The other id sharing a write site: plan/mod.rs builds one
    /// `DuckLakeCdcSpec` for `src.ducklake.changes` AND `xf.ducklake.cdc`, and
    /// the consumed-snapshot write is unconditional, so the transform advanced
    /// state where the source was refused.
    #[test]
    fn withholding_state_mutation_covers_the_ducklake_cdc_transform() {
        let p = policy_from("state:
  allowRead: true
  allowMutation: false
");
        let d = doc_of(serde_json::json!([node(
            "n",
            "xf.ducklake.cdc",
            serde_json::json!({ "path": "l.ducklake", "table": "t" })
        )]));
        let err = enforce(&p, &d)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_else(|| String::from("<allowed>"));
        assert!(err.contains("state mutation"), "it writes a consumed snapshot id: {err}");
    }

    /// The permission has to fire when the node actually writes, and only
    /// then. It was asking a question no component answers.
    ///
    /// The gate read `trackState` for everything. Only `src.changed` reads that
    /// key. Kafka and Redpanda are armed by `trackOffset` (OFF by default),
    /// src.spool by `trackOffset` (ON by default), and the REST family by
    /// having an `incrementalField` at all - so the check refused nodes that
    /// would never have written a byte, and waved through ones that would.
    #[test]
    fn state_mutation_is_judged_on_what_the_node_will_actually_write() {
        let p = policy_from("state:
  allowRead: true
  allowMutation: false
");
        let refused = |id: &str, props: JsonValue| -> bool {
            enforce(&p, &doc_of(serde_json::json!([node("n", id, props)]))).is_err()
        };

        // Kafka's offsets are off unless asked for, so a plain source writes
        // nothing and must not be refused.
        assert!(
            !refused("src.kafka", serde_json::json!({ "brokers": "b:9092", "topic": "t" })),
            "a Kafka source that does not track offsets advances nothing"
        );
        // ...and turning them on must be refused, whatever `trackState` says -
        // the engine never reads that key here.
        assert!(
            refused(
                "src.kafka",
                serde_json::json!({
                    "brokers": "b:9092", "topic": "t",
                    "trackOffset": true, "trackState": false
                })
            ),
            "trackOffset is what arms the write, and it was armed"
        );
        // src.eventhubs is the same read behind the same switch.
        assert!(
            !refused(
                "src.eventhubs",
                serde_json::json!({
                    "connectionString": "Endpoint=sb://n.servicebus.windows.net/;SharedAccessKeyName=l;SharedAccessKey=k;EntityPath=h"
                })
            ),
            "an Event Hubs source that does not track offsets advances nothing"
        );
        assert!(
            !refused("src.pulsar", serde_json::json!({ "serviceUrl": "http://p:8080", "topic": "t" })),
            "a Pulsar source that does not resume advances nothing"
        );

        // The REST family writes a mark only when there is a cursor to advance.
        assert!(
            !refused("src.github", serde_json::json!({ "url": "https://x.invalid/a" })),
            "a REST source with no incremental field writes no state"
        );
        assert!(
            refused(
                "src.github",
                serde_json::json!({
                    "url": "https://x.invalid/a", "incrementalField": "updated_at"
                })
            ),
            "and with one, it does"
        );

        // src.spool is the other way round: on unless turned off.
        assert!(refused("src.spool", serde_json::json!({ "uri": "sftp://h/d" })));
        assert!(
            !refused("src.spool", serde_json::json!({ "uri": "sftp://h/d", "trackOffset": false })),
            "the offset is what it persists, and it was turned off"
        );

        // src.changed is the one component that really does read trackState.
        assert!(refused("src.changed", serde_json::json!({ "uri": "s3://b/p" })));
        assert!(!refused(
            "src.changed",
            serde_json::json!({ "uri": "s3://b/p", "trackState": false })
        ));

        // A watermark transform has nothing to switch off.
        assert!(refused("xf.incremental", serde_json::json!({ "column": "updated_at" })));
    }

    /// #330: the same gap, one level down. `src.rest` was covered and its 30
    /// vendor aliases were not.
    ///
    /// They are not separate connectors: the planner sends all 31 through one
    /// `RestSourceSpec`, and `run_rest_source` writes the incremental mark for
    /// whichever id got there (connectors.rs, the `PendingWrite::state` inside
    /// it). So a `src.github` node with an incremental field advanced a
    /// watermark in a workspace that had forbidden exactly that, and the
    /// site-counting drift guard below could not see it - one write site, many
    /// component ids.
    #[test]
    fn withholding_state_mutation_covers_the_rest_vendor_aliases() {
        let p = policy_from("state:
  allowRead: true
  allowMutation: false
");
        let mut allowed: Vec<&str> = Vec::new();
        for id in ["src.github", "src.stripe", "src.shopify", "src.jira", "src.dhis2"] {
            let d = doc_of(serde_json::json!([node(
                "n",
                id,
                serde_json::json!({
                    "url": "https://example.invalid/x",
                    "incrementalField": "updated_at"
                })
            )]));
            if enforce(&p, &d).is_ok() {
                allowed.push(id);
            }
        }
        assert!(
            allowed.is_empty(),
            "these ride the same REST executor and advance the same mark: {allowed:?}"
        );
    }

    /// A change feed's saved position is state like any other: a workspace that
    /// forbids state mutation must refuse every CDC source, which saves its
    /// position on every successful run.
    #[test]
    fn every_change_feed_advances_saved_state() {
        for id in ["src.postgres.cdc", "src.sqlserver.cdc", "src.mongodb.cdc", "src.mysql.cdc"] {
            assert!(advances_saved_state(id), "{id} saves its position and the policy does not know");
            assert!(state_write_is_armed(id, &serde_json::json!({})), "{id} saves it unconditionally");
        }
    }

    /// And the drift guard, because the list above is a list.
    ///
    /// Every component that advances state does it through one
    /// `PendingWrite::state(` call in the engine's source. If another appears
    /// while the policy does not know it, the new one is uncovered and silent -
    /// which is exactly how six of the eight came to be uncovered. Every source
    /// file is read, not only connectors.rs: Pulsar's write and SQL Server CDC's
    /// live in modules of their own, which a guard over one file never saw. The
    /// needle is built from pieces so it cannot match itself.
    #[test]
    fn no_component_writes_state_without_the_policy_knowing() {
        let needle = format!("PendingWrite::{}(", "state");
        let mut sites = 0;
        let mut dirs = vec![std::path::PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/src"))];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|e| e == "rs") && !path.ends_with("policy.rs") {
                    sites += std::fs::read_to_string(&path).unwrap().matches(needle.as_str()).count();
                }
            }
        }
        assert_eq!(
            sites, STATE_WRITE_SITES,
            "the engine now has {sites} durable-state writes and the policy was written \
             against {STATE_WRITE_SITES}. Map the new one to its component id and add it to \
             `advances_saved_state`, or `allow_state_mutation: false` silently stops covering it."
        );
    }

    /// Report mode says what it found and allows it, for rolling a policy out
    /// before switching it on.
    #[test]
    fn report_mode_allows_but_still_reports() {
        let p = policy_from("mode: report\ncomponents:\n  deny:\n    - code.shell\n");
        let d = doc_of(serde_json::json!([node("c", "code.shell", serde_json::json!({}))]));
        assert!(enforce(&p, &d).is_ok(), "report mode does not refuse");
        assert_eq!(check(&p, &d).len(), 1, "and it still found it");
    }

    /// A disabled node cannot execute, so refusing the run for it would be a
    /// false positive nobody can act on except by deleting the node.
    #[test]
    fn a_disabled_node_is_not_a_violation() {
        let p = policy_from("components:\n  deny:\n    - code.shell\n");
        let mut d = doc_of(serde_json::json!([node("c", "code.shell", serde_json::json!({}))]));
        d.nodes[0].data.disabled = Some(true);
        assert!(enforce(&p, &d).is_ok());
    }

    /// With no policy files at all, nothing is forbidden - the feature has to
    /// be opt-in or every existing workspace breaks.
    #[test]
    fn no_policy_forbids_nothing() {
        let p = Policy::unrestricted();
        let d = doc_of(serde_json::json!([node("c", "code.shell", serde_json::json!({}))]));
        assert!(p.is_empty());
        assert!(enforce(&p, &d).is_ok());
    }

    /// Every violation is reported, not just the first: an agent fixing them
    /// one run at a time is the slow version of this being useful.
    #[test]
    fn every_violation_is_reported_at_once() {
        let p = policy_from(
            "components:\n  deny:\n    - code.shell\nsinks:\n  deniedSchemas:\n    - production\n",
        );
        let d = doc_of(serde_json::json!([
            node("a", "code.shell", serde_json::json!({})),
            node("b", "snk.postgres", serde_json::json!({ "schemaName": "production" })),
        ]));
        assert_eq!(check(&p, &d).len(), 2);
        let err = enforce(&p, &d).unwrap_err().to_string();
        assert!(err.contains("code.shell") && err.contains("production"), "{err}");
    }

    /// A database's `host` is a bare host, never a URL, and the domain rule is
    /// about every host a pipeline reaches. Read as a URL it yielded nothing, so
    /// a sink writing to any database host passed the allowlist.
    #[test]
    fn a_bare_database_host_is_held_to_the_allowed_domains() {
        let p = policy_from("network:\n  allowedDomains:\n    - example.com\n");
        let to = |host: &str| {
            doc_of(serde_json::json!([node("w", "snk.postgres", serde_json::json!({ "host": host }))]))
        };
        assert_eq!(check(&p, &to("db.evil.example.org")).len(), 1, "a host outside the list");
        assert!(check(&p, &to("db.example.com:5432")).is_empty(), "a port is not part of the host");
        assert!(check(&p, &to("[::1]:5432")).len() == 1, "an IPv6 literal is a host too");
        // Only `host` is read bare: a `path` without a scheme is a local file.
        let file = doc_of(serde_json::json!([node("w", "snk.csv", serde_json::json!({ "path": "out.csv" }))]));
        assert!(check(&p, &file).is_empty());
    }

    /// A scale-out node reaches every server it lists, so every one is held to
    /// the allowed domains, not just a single `host`.
    #[test]
    fn every_scaleout_server_is_held_to_the_allowed_domains() {
        let p = policy_from("network:\n  allowedDomains:\n    - example.com\n");
        let to = |servers: serde_json::Value| {
            doc_of(serde_json::json!([node("s", "src.scaleout", serde_json::json!({ "servers": servers }))]))
        };
        let found = check(&p, &to(serde_json::json!("w1.example.com:9494\nw2.evil.example.org")));
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].detail.contains("w2.evil.example.org"), "{found:?}");
        assert!(check(&p, &to(serde_json::json!(["quack:w1.example.com", "w2.example.com:9000"]))).is_empty());
        assert_eq!(check(&p, &to(serde_json::json!("[::1]:9494"))).len(), 1, "an IPv6 literal is a host too");
    }

    /// An Athena node names a region, not a host, and reaches Athena's endpoint
    /// in it, through DuckDB rather than Duckle's HTTP agent.
    #[test]
    fn an_athena_node_is_held_to_the_allowed_domains_by_its_region() {
        let to = |component: &str| {
            doc_of(serde_json::json!([node("a", component, serde_json::json!({ "region": "eu-north-1" }))]))
        };
        let strict = policy_from("network:\n  allowedDomains:\n    - example.com\n");
        for component in ["src.athena", "snk.athena.execute"] {
            let found = check(&strict, &to(component));
            assert_eq!(found.len(), 1, "{component}: {found:?}");
            assert!(found[0].detail.contains("athena.eu-north-1.amazonaws.com"), "{found:?}");
        }
        let aws = policy_from("network:\n  allowedDomains:\n    - amazonaws.com\n");
        assert!(check(&aws, &to("src.athena")).is_empty());
    }

    /// A string prefix is not a containment test. `/var/lake/development` is
    /// lexically inside `/var/lake/dev` and is a different directory - the
    /// sibling-prefix bypass.
    #[test]
    fn a_sibling_directory_is_not_inside_the_allowed_path() {
        let p = policy_from("filesystem:\n  allowedPaths:\n    - /var/lake/dev\n");
        let sibling = doc_of(serde_json::json!([node(
            "w",
            "snk.csv",
            serde_json::json!({ "path": "/var/lake/development/out.csv" })
        )]));
        assert!(
            enforce(&p, &sibling).is_err(),
            "/var/lake/development is not inside /var/lake/dev"
        );
        // The real directory still works, and so does the directory itself.
        for ok in ["/var/lake/dev/out.csv", "/var/lake/dev/sub/deep.csv"] {
            let d = doc_of(serde_json::json!([node(
                "w",
                "snk.csv",
                serde_json::json!({ "path": ok })
            )]));
            assert!(enforce(&p, &d).is_ok(), "{ok} is inside and must pass");
        }
    }

    /// The same bypass for an S3 prefix that does not end in a slash.
    #[test]
    fn a_sibling_bucket_is_not_inside_the_allowed_s3_prefix() {
        let p = policy_from("sinks:\n  allowedS3Prefixes:\n    - s3://co-development\n");
        let sibling = doc_of(serde_json::json!([node(
            "w",
            "snk.parquet",
            serde_json::json!({ "path": "s3://co-development-prod/out.parquet" })
        )]));
        assert!(
            enforce(&p, &sibling).is_err(),
            "s3://co-development-prod is a different bucket"
        );
        let inside = doc_of(serde_json::json!([node(
            "w",
            "snk.parquet",
            serde_json::json!({ "path": "s3://co-development/raw/out.parquet" })
        )]));
        assert!(enforce(&p, &inside).is_ok());
    }

    /// A key prefix inside one bucket has the same boundary requirement.
    #[test]
    fn a_sibling_key_prefix_is_not_inside_the_allowed_one() {
        let p = policy_from("sinks:\n  allowedS3Prefixes:\n    - s3://lake/dev\n");
        let sibling = doc_of(serde_json::json!([node(
            "w",
            "snk.parquet",
            serde_json::json!({ "path": "s3://lake/development/out.parquet" })
        )]));
        assert!(enforce(&p, &sibling).is_err(), "dev and development are different prefixes");
        let inside = doc_of(serde_json::json!([node(
            "w",
            "snk.parquet",
            serde_json::json!({ "path": "s3://lake/dev/out.parquet" })
        )]));
        assert!(enforce(&p, &inside).is_ok());
    }

}
