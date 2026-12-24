//! A replication task: one source database, the tables to copy from it, and
//! the targets to keep in step with it. Stored as `replications/<name>.json`
//! in the workspace, beside the pipelines, and meant to be committed: it holds
//! connection references, never credentials.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};
use std::path::{Path, PathBuf};

/// The folder task definitions live in, under the workspace.
pub const DEFINITIONS_DIR: &str = "replications";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub source: SourceSpec,
    pub targets: Vec<TargetSpec>,
    #[serde(default)]
    pub options: Options,
    /// A store every site can reach, for targets applied at another site.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store: Option<StoreSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SourceSpec {
    /// The Duckle source component whose connection properties `properties`
    /// holds: one of [`SOURCES`].
    pub component_id: String,
    /// The same keys the component takes in a pipeline: `connectionRef` for a
    /// saved connection, or host, port and the rest, with `${ENV:...}` for
    /// anything secret.
    #[serde(default)]
    pub properties: Map<String, JsonValue>,
    /// `schema.table`, one per table: a bare name is in `public`. A MySQL
    /// table is `database.table`.
    pub tables: Vec<String>,
    /// The replication slot (PostgreSQL). Defaults to `duckle_<task name>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_name: Option<String>,
    /// The publication. Defaults to the slot's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TargetSpec {
    /// Names this target in status, control and the state folder.
    pub name: String,
    /// The Duckle sink the changes are written through.
    pub component_id: String,
    #[serde(default)]
    pub properties: Map<String, JsonValue>,
    /// The schema the tables go into. Defaults to the source table's schema,
    /// for a sink that has schemas.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<String>,
    #[serde(default)]
    pub mode: Mode,
    #[serde(default)]
    pub initial_load: InitialLoad,
    /// Where this target is applied: by a runner whose
    /// DUCKLE_REPLICATION_SITE names this site, from the batches in the
    /// task's store. None: where the source is read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site: Option<String>,
    /// A mirror target that keeps a row the source deletes: marked deleted,
    /// with when the delete was committed, instead of removed.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub soft_delete: bool,
}

/// Where a task's batches are kept for its other sites: an object store, or
/// a folder every site can reach.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StoreSpec {
    /// `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix`,
    /// or a folder.
    pub url: String,
    /// What the store's client takes, under its own names (`aws_region`,
    /// `aws_access_key_id`, `google_service_account_key`,
    /// `azure_storage_account_name` and the rest), with `${ENV:...}` for
    /// anything secret. One not given is read from the environment, as the
    /// cloud's own tools read it.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub storage_options: Map<String, JsonValue>,
}

impl StoreSpec {
    /// The options as the client takes them: each one text.
    pub(crate) fn options(&self) -> Result<Vec<(String, String)>, String> {
        self.storage_options
            .iter()
            .map(|(k, v)| match v {
                JsonValue::String(s) => Ok((k.clone(), s.clone())),
                JsonValue::Bool(_) | JsonValue::Number(_) => Ok((k.clone(), v.to_string())),
                _ => Err(format!("store.storageOptions.{k} must be text")),
            })
            .collect()
    }
}

/// What is wrong with a store's URL, found without reaching the store.
fn store_problem(url: &str) -> Option<String> {
    let url = url.trim();
    if url.is_empty() {
        return Some("give the store: s3://bucket/prefix, gs://bucket/prefix, az://container/prefix or a folder".into());
    }
    if url.contains("${") {
        return None;
    }
    if !url.contains("://") {
        let whole = Path::new(url).is_absolute();
        return (!whole).then(|| format!("'{url}' is not a whole path: give the folder from its root, as every site reaches it"));
    }
    use object_store::ObjectStoreScheme as S;
    match url::Url::parse(url) {
        Err(e) => Some(format!("'{url}' is not a URL: {e}")),
        Ok(u) if u.scheme() == "file" => None,
        Ok(u) => match S::parse(&u) {
            Ok((S::AmazonS3 | S::GoogleCloudStorage | S::MicrosoftAzure, _)) => None,
            _ => Some(format!("'{url}' is not a store replication can use: give s3://, gs://, az:// or a folder")),
        },
    }
}

/// What a target holds.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub enum Mode {
    /// The same rows as the source: inserts and updates land by key, deletes
    /// remove the row.
    #[default]
    Mirror,
    /// Every change as a row of its own, with what it was and when it was
    /// committed. Nothing is ever deleted. The first copy is batch 0, so
    /// `ORDER BY _duckle_batch, _duckle_seq` reads it all in commit order.
    History,
}

/// How a target table gets its first copy.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub enum InitialLoad {
    /// Create the table from the source's rows, replacing one that is there.
    #[default]
    Overwrite,
    /// Keep the target's own table definition: empty it and load it.
    Truncate,
    /// The target already holds the rows: start from the changes.
    None,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", default)]
pub struct Options {
    /// The most changes read from the source in one batch. A transaction is
    /// never split, so one larger than this arrives whole.
    pub max_batch_changes: u64,
    /// How long to wait after a pass that found nothing new.
    pub idle_ms: u64,
    /// How long applied batches are kept, for audit and for re-applying.
    pub retain_hours: u64,
    /// Report the source as lagging once its log holds this much for the task.
    pub max_lag_mb: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options { max_batch_changes: 50_000, idle_ms: 2_000, retain_hours: 24, max_lag_mb: 4_096 }
    }
}

/// How a sink names its table and schema, and whether it can hold a mirror.
pub(crate) struct TargetKind {
    pub component: &'static str,
    pub table_key: &'static str,
    pub schema_key: Option<&'static str>,
    /// Whether a table lands in the schema of the same name as at the source
    /// when the target names none. Only PostgreSQL to PostgreSQL shares the
    /// idea of `public`; elsewhere the sink's own default schema is used.
    pub schema_from_source: bool,
    /// The DuckDB extension that reaches it, when there is one: what adds the
    /// primary key a first copy needs for the target's own upsert.
    pub attach: Option<(&'static str, u64)>,
}

/// Every sink a task can write to. Each one upserts by key and deletes by a
/// flag column, which is what keeping an exact copy needs; a sink that cannot
/// delete would keep every row the source deleted.
pub(crate) const TARGETS: &[TargetKind] = &[
    TargetKind {
        component: "snk.postgres",
        table_key: "tableName",
        schema_key: Some("schemaName"),
        schema_from_source: true,
        attach: Some(("postgres", 5432)),
    },
    TargetKind {
        component: "snk.mysql",
        table_key: "tableName",
        schema_key: Some("schemaName"),
        schema_from_source: false,
        attach: Some(("mysql", 3306)),
    },
    TargetKind { component: "snk.sqlserver", table_key: "tableName", schema_key: Some("schema"), schema_from_source: false, attach: None },
    TargetKind { component: "snk.oracle", table_key: "tableName", schema_key: Some("schema"), schema_from_source: false, attach: None },
    TargetKind { component: "snk.snowflake", table_key: "tableName", schema_key: Some("schema"), schema_from_source: false, attach: None },
    TargetKind { component: "snk.databricks", table_key: "tableName", schema_key: Some("schema"), schema_from_source: false, attach: None },
    TargetKind { component: "snk.duckdb", table_key: "tableName", schema_key: None, schema_from_source: false, attach: None },
    TargetKind { component: "snk.sqlite", table_key: "tableName", schema_key: None, schema_from_source: false, attach: None },
];

/// The sources with a change reader.
/// The targets that can keep a deleted row, marked: those whose sink sets
/// columns of a row by its key, and that can be read back to mark every row a
/// truncate or a reload leaves behind.
pub(crate) const SOFT_DELETE_TARGETS: &[&str] = &["snk.postgres", "snk.mysql", "snk.sqlserver", "snk.duckdb", "snk.sqlite"];

/// Whether a target can be read back, so a truncate reaches it row by row:
/// every row it holds found by its key and removed through its own sink. The
/// targets that can keep deleted rows, for the same reason.
pub(crate) fn reads_back(component: &str) -> bool {
    SOFT_DELETE_TARGETS.contains(&component)
}

/// Whether a target's sink replaces the table when it writes a copy in
/// "overwrite" mode: drops it and makes it again from the rows, which leaves
/// a copy of no rows empty. The others add the rows to a table already there.
pub(crate) fn replaces(target: &TargetSpec) -> bool {
    match target.component_id.as_str() {
        "snk.postgres" | "snk.mysql" | "snk.duckdb" | "snk.sqlite" => true,
        // Through the mssql extension, as by default; with bulk off, the
        // driver it writes with instead adds the rows.
        "snk.sqlserver" => target.properties.get("bulk").and_then(JsonValue::as_bool).unwrap_or(true),
        _ => false,
    }
}

pub const SOURCES: &[&str] = &["src.postgres", "src.mysql", "src.sqlserver", "src.oracle"];

pub(crate) fn target_kind(component: &str) -> Option<&'static TargetKind> {
    TARGETS.iter().find(|k| k.component == component)
}

/// The component ids a task can write to, for forms and tool schemas.
pub fn target_components() -> Vec<&'static str> {
    TARGETS.iter().map(|k| k.component).collect()
}

/// A source table, split.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TableName {
    pub schema: String,
    pub table: String,
}

impl TableName {
    /// `schema.table`, or a bare table in `public`. Names are taken as written:
    /// PostgreSQL folds an unquoted name to lower case, so `Orders` here is the
    /// table created as `"Orders"`, not `orders`.
    pub fn parse(s: &str) -> Option<TableName> {
        let s = s.trim();
        let (schema, table) = match s.split_once('.') {
            Some((a, b)) => (a.trim(), b.trim()),
            None => ("public", s),
        };
        if schema.is_empty() || table.is_empty() || table.contains('.') {
            return None;
        }
        Some(TableName { schema: schema.to_string(), table: table.to_string() })
    }
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.schema, self.table)
    }
}

impl Task {
    /// Whether the source is MySQL, read from its binary log; otherwise it
    /// is PostgreSQL, read through a slot.
    pub(crate) fn mysql_source(&self) -> bool {
        self.source.component_id == "src.mysql"
    }

    /// Whether the source is SQL Server, read from the change tables its
    /// change data capture fills.
    pub(crate) fn sqlserver_source(&self) -> bool {
        self.source.component_id == "src.sqlserver"
    }

    /// Whether the source is Oracle, read from its redo with LogMiner.
    pub(crate) fn oracle_source(&self) -> bool {
        self.source.component_id == "src.oracle"
    }

    /// Whether the source is PostgreSQL: the one read through a slot and a
    /// publication made at the source, which reset and remove drop.
    pub(crate) fn postgres_source(&self) -> bool {
        !self.mysql_source() && !self.sqlserver_source() && !self.oracle_source()
    }

    pub fn tables(&self) -> Vec<TableName> {
        self.source.tables.iter().filter_map(|t| TableName::parse(t)).collect()
    }

    /// The slot this task reads. Derived from the name when not given, so two
    /// tasks never share one: each would advance it past the other's changes.
    pub fn slot(&self) -> String {
        self.source
            .slot_name
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("duckle_{}", self.name.replace('-', "_")))
    }

    pub fn publication(&self) -> String {
        self.source.publication.clone().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| self.slot())
    }

    pub fn target(&self, name: &str) -> Option<&TargetSpec> {
        self.targets.iter().find(|t| t.name == name)
    }
}

/// Where a target writes one source table: the schema (None for the sink's
/// own default) and the table.
pub(crate) fn target_table(target: &TargetSpec, source: &TableName) -> (Option<String>, String) {
    let schema = target_kind(&target.component_id).filter(|k| k.schema_key.is_some()).and_then(|k| {
        match target.schema.clone().filter(|s| !s.trim().is_empty()) {
            Some(s) => Some(s),
            None if k.schema_from_source => Some(source.schema.clone()),
            None => None,
        }
    });
    (schema, source.table.clone())
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    Error,
    Warning,
}

/// One thing wrong with a definition, said so it can be acted on.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Issue {
    pub severity: Severity,
    /// Where: `source.tables[2]`, `targets[0].componentId`.
    pub field: String,
    pub message: String,
}

/// A name usable in a file name, a slot name and a URL path segment.
pub fn valid_name(name: &str, max: usize) -> bool {
    !name.is_empty()
        && name.len() <= max
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
        && name.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

/// PostgreSQL's rule for a slot or publication name we create.
fn valid_pg_name(n: &str) -> bool {
    !n.is_empty() && n.len() <= 63 && n.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Check a definition without touching any database. Errors stop the task from
/// starting; warnings are shown and do not.
pub fn validate(task: &Task) -> Vec<Issue> {
    let mut out = Vec::new();
    let mut warnings = Vec::new();
    let mut err = |field: &str, message: String| {
        out.push(Issue { severity: Severity::Error, field: field.to_string(), message })
    };
    if !valid_name(&task.name, 48) {
        err(
            "name",
            format!(
                "'{}' is not a usable name: 1-48 lowercase letters, digits, '-' or '_', starting with a letter or digit",
                task.name
            ),
        );
    }
    if !SOURCES.contains(&task.source.component_id.as_str()) {
        err(
            "source.componentId",
            format!(
                "{} has no change reader; replication can read from {}",
                task.source.component_id,
                SOURCES.join(", ")
            ),
        );
    }
    if task.source.tables.is_empty() {
        err("source.tables", "no tables: list at least one, as schema.table".into());
    }
    let mut seen = std::collections::BTreeSet::new();
    for (i, t) in task.source.tables.iter().enumerate() {
        match TableName::parse(t) {
            None => err(&format!("source.tables[{i}]"), format!("'{t}' is not schema.table")),
            // A bare name would be taken as public.t, which MySQL has no idea of.
            Some(_) if task.mysql_source() && !t.contains('.') => {
                err(&format!("source.tables[{i}]"), format!("'{}' needs its database: write it as database.table", t.trim()))
            }
            Some(_) if task.sqlserver_source() && !t.contains('.') => err(
                &format!("source.tables[{i}]"),
                format!("'{0}' needs its schema: write it as schema.table, such as dbo.{0}", t.trim()),
            ),
            Some(_) if task.oracle_source() && !t.contains('.') => err(
                &format!("source.tables[{i}]"),
                format!("'{}' needs its schema (the user that owns it): write it as schema.table, such as HR.{}", t.trim(), t.trim().to_uppercase()),
            ),
            Some(name) => {
                if !seen.insert(name.clone()) {
                    err(&format!("source.tables[{i}]"), format!("{name} is listed twice"));
                }
            }
        }
    }
    let slot = task.slot();
    if !task.postgres_source() {
        let read = if task.mysql_source() {
            "a MySQL source is read from its binary log"
        } else if task.oracle_source() {
            "an Oracle source is read from its redo, with LogMiner"
        } else {
            "a SQL Server source is read from its change data capture tables"
        };
        for (field, set) in [("slotName", &task.source.slot_name), ("publication", &task.source.publication)] {
            if set.as_deref().is_some_and(|s| !s.trim().is_empty()) {
                warnings.push(Issue {
                    severity: Severity::Warning,
                    field: format!("source.{field}"),
                    message: format!("{read}, with no slot or publication; this is not used"),
                });
            }
        }
    } else if !valid_pg_name(&slot) {
        err(
            "source.slotName",
            format!("slot '{slot}' must be 1-63 lowercase letters, digits or underscores, which is what PostgreSQL accepts"),
        );
    }
    let publication = task.publication();
    if task.postgres_source() && !valid_pg_name(&publication) {
        err(
            "source.publication",
            format!("publication '{publication}' must be 1-63 lowercase letters, digits or underscores"),
        );
    }
    if task.targets.is_empty() {
        err("targets", "no targets: add at least one database to replicate into".into());
    }
    let mut names = std::collections::BTreeSet::new();
    for (i, target) in task.targets.iter().enumerate() {
        let at = |f: &str| format!("targets[{i}].{f}");
        if !valid_name(&target.name, 32) {
            err(&at("name"), format!("'{}' is not a usable target name: 1-32 lowercase letters, digits, '-' or '_'", target.name));
        }
        if !names.insert(target.name.clone()) {
            err(&at("name"), format!("target '{}' is named twice", target.name));
        }
        let Some(kind) = target_kind(&target.component_id) else {
            err(
                &at("componentId"),
                format!(
                    "{} cannot hold a replica: it needs to upsert by key and delete by flag. Use one of {}",
                    target.component_id,
                    target_components().join(", ")
                ),
            );
            continue;
        };
        // Without a schema per source schema, tables of the same name in two
        // source schemas would land in one target table and overwrite each
        // other's rows.
        let one_schema = kind.schema_key.is_none()
            || !kind.schema_from_source
            || target.schema.as_deref().is_some_and(|s| !s.trim().is_empty());
        if one_schema {
            let mut by_table = std::collections::BTreeMap::<String, Vec<String>>::new();
            for name in task.tables() {
                by_table.entry(name.table.clone()).or_default().push(name.to_string());
            }
            for (table, sources) in by_table {
                if sources.len() > 1 {
                    err(
                        &at("componentId"),
                        format!(
                            "{} writes every table into one schema here, so {} would all be written to one table '{table}'",
                            target.component_id,
                            sources.join(" and ")
                        ),
                    );
                }
            }
        }
        if let Some(site) = &target.site {
            if !valid_name(site, 32) {
                err(&at("site"), format!("'{site}' is not a usable site name: 1-32 lowercase letters, digits, '-' or '_'"));
            } else if task.store.is_none() {
                err(
                    &at("site"),
                    format!("a target applied at site {site} takes its batches from a store every site reaches: set store.url"),
                );
            }
        }
        if target.soft_delete && target.mode == Mode::History {
            err(
                &at("softDelete"),
                "a history target keeps every change already, each delete among them; keeping deleted rows is for a mirror".into(),
            );
        } else if target.soft_delete && !SOFT_DELETE_TARGETS.contains(&target.component_id.as_str()) {
            err(
                &at("softDelete"),
                format!(
                    "keeping deleted rows is not available on {} yet; it is on {}",
                    target.component_id,
                    SOFT_DELETE_TARGETS.join(", ")
                ),
            );
        }
        if target.mode == Mode::History && target.initial_load == InitialLoad::Truncate {
            err(
                &at("initialLoad"),
                "a history target keeps every change; emptying it for a first copy would throw that away. Use overwrite or none".into(),
            );
        }
        secret_warnings(&target.properties, &at("properties"), &mut out_warn(&mut warnings));
    }
    secret_warnings(&task.source.properties, "source.properties", &mut out_warn(&mut warnings));
    if let Some(store) = &task.store {
        if let Some(problem) = store_problem(&store.url) {
            err("store.url", problem);
        }
        if let Err(e) = store.options() {
            err("store.storageOptions", e);
        }
        secret_warnings(&store.storage_options, "store.storageOptions", &mut out_warn(&mut warnings));
    }
    if task.options.max_batch_changes == 0 {
        err("options.maxBatchChanges", "must be at least 1".into());
    }
    out.extend(warnings);
    out
}

fn out_warn(out: &mut Vec<Issue>) -> impl FnMut(String, String) + '_ {
    move |field, message| out.push(Issue { severity: Severity::Warning, field, message })
}

/// A credential written into the definition is a credential in every copy of
/// the workspace. Said, not refused: a laptop experiment is the user's call.
fn secret_warnings(props: &Map<String, JsonValue>, at: &str, warn: &mut impl FnMut(String, String)) {
    for (key, value) in props {
        let literal = value.as_str().is_some_and(|s| !s.trim().is_empty() && !s.contains("${"));
        if literal && crate::util::is_secret_prop_key(key) {
            warn(
                format!("{at}.{key}"),
                format!(
                    "{key} is written into the task file in plain text. Use a saved connection (connectionRef) or ${{ENV:NAME}}"
                ),
            );
        }
    }
}

impl Task {
    /// `text` with every credential this task holds, and any password a
    /// connection string in it carries, written as `***`. DuckDB quotes the
    /// whole connection string when it cannot connect, password and all, and
    /// an error goes to the events, the status and every caller.
    pub fn scrub(&self, text: &str) -> String {
        let mut secrets: Vec<String> = std::iter::once(&self.source.properties)
            .chain(self.targets.iter().map(|t| &t.properties))
            .chain(self.store.iter().map(|s| &s.storage_options))
            .flat_map(|props| props.iter())
            .filter(|(key, _)| crate::util::is_secret_prop_key(key))
            .filter_map(|(_, value)| value.as_str())
            .filter(|s| !s.trim().is_empty() && !s.trim_start().starts_with("${"))
            .map(str::to_string)
            .collect();
        secrets.extend(crate::util::conn_string_passwords(text).into_iter().map(str::to_string));
        secrets.extend(crate::util::url_passwords(text).into_iter().map(str::to_string));
        // Longest first, so a password that contains another is not half-written.
        secrets.sort_by(|a, b| b.len().cmp(&a.len()));
        secrets.dedup();
        secrets
            .iter()
            .fold(text.to_string(), |out, secret| crate::util::replace_delimited(&out, secret, "***"))
    }
}

/// What a secret written into a definition in plain text is shown as.
pub const MASK: &str = "***";

fn mask(props: &mut Map<String, JsonValue>) {
    for (key, value) in props.iter_mut() {
        let literal = value.as_str().is_some_and(|s| !s.trim().is_empty() && !s.contains("${"));
        if literal && crate::util::is_secret_prop_key(key) {
            *value = JsonValue::from(MASK);
        }
    }
}

/// The definition as it may be shown: a secret written into it in plain text
/// becomes `***`. A `${...}` reference is shown as it is; it holds no secret.
pub fn masked(task: &Task) -> Task {
    let mut t = task.clone();
    mask(&mut t.source.properties);
    for target in &mut t.targets {
        mask(&mut target.properties);
    }
    if let Some(store) = &mut t.store {
        mask(&mut store.storage_options);
    }
    t
}

/// Put back what `masked` hid: a `***` takes the value the saved definition
/// holds under the same key - the source's, or the same-named target's. A
/// `***` with nothing to take is refused rather than saved as a password of
/// three stars.
pub fn unmask(edited: &mut Task, saved: Option<&Task>) -> Result<(), String> {
    fn fill(props: &mut Map<String, JsonValue>, from: Option<&Map<String, JsonValue>>, at: &str) -> Result<(), String> {
        for (key, value) in props.iter_mut() {
            if value.as_str() == Some(MASK) {
                *value = from.and_then(|f| f.get(key)).cloned().ok_or_else(|| {
                    format!("{at}.{key} is {MASK} and the saved definition holds no value for it: type it again, or use a saved connection")
                })?;
            }
        }
        Ok(())
    }
    fill(&mut edited.source.properties, saved.map(|s| &s.source.properties), "source.properties")?;
    for t in &mut edited.targets {
        let from = saved.and_then(|s| s.target(&t.name)).map(|x| &x.properties);
        fill(&mut t.properties, from, &format!("targets.{}.properties", t.name))?;
    }
    if let Some(store) = &mut edited.store {
        let from = saved.and_then(|s| s.store.as_ref()).map(|s| &s.storage_options);
        fill(&mut store.storage_options, from, "store.storageOptions")?;
    }
    Ok(())
}

pub fn errors(issues: &[Issue]) -> Vec<&Issue> {
    issues.iter().filter(|i| i.severity == Severity::Error).collect()
}

pub fn definition_path(workspace: &Path, name: &str) -> PathBuf {
    workspace.join(DEFINITIONS_DIR).join(format!("{name}.json"))
}

/// Read a task by name. The file's own name is the task's name: a definition
/// copied to a new file and not renamed inside would otherwise share the
/// first one's slot and state.
pub fn load(workspace: &Path, name: &str) -> Result<Task, String> {
    if !valid_name(name, 48) {
        return Err(format!("'{name}' is not a replication task name"));
    }
    let path = definition_path(workspace, name);
    let text = std::fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let task: Task = serde_json::from_str(text.trim_start_matches('\u{feff}'))
        .map_err(|e| format!("{} is not a replication task: {e}", path.display()))?;
    if task.name != name {
        return Err(format!(
            "{} names itself '{}'; a task's name must match its file name",
            path.display(),
            task.name
        ));
    }
    Ok(task)
}

/// Write a definition, refusing one with errors. Atomic, so a reader never
/// sees half a file.
pub fn save(workspace: &Path, task: &Task) -> Result<PathBuf, String> {
    let issues = validate(task);
    let errs = errors(&issues);
    if !errs.is_empty() {
        return Err(errs.iter().map(|i| format!("{}: {}", i.field, i.message)).collect::<Vec<_>>().join("; "));
    }
    let path = definition_path(workspace, &task.name);
    let text = serde_json::to_string_pretty(task).map_err(|e| e.to_string())?;
    super::state::write_atomic(&path, &format!("{text}\n"))?;
    Ok(path)
}

/// Every task name in the workspace, sorted.
pub fn list(workspace: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(workspace.join(DEFINITIONS_DIR))
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter_map(|e| {
                    let p = e.path();
                    if p.extension().and_then(|x| x.to_str()) != Some("json") {
                        return None;
                    }
                    let stem = p.file_stem()?.to_str()?.to_string();
                    valid_name(&stem, 48).then_some(stem)
                })
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn task() -> Task {
        serde_json::from_value(json!({
            "name": "orders-eu",
            "source": {
                "componentId": "src.postgres",
                "properties": {"connectionRef": "pg-prod"},
                "tables": ["public.orders", "customers"]
            },
            "targets": [{
                "name": "eu",
                "componentId": "snk.postgres",
                "properties": {"connectionRef": "pg-eu"}
            }]
        }))
        .unwrap()
    }

    #[test]
    fn a_minimal_definition_is_valid_and_fills_its_defaults() {
        let t = task();
        assert!(validate(&t).is_empty(), "{:?}", validate(&t));
        assert_eq!(t.slot(), "duckle_orders_eu");
        assert_eq!(t.publication(), "duckle_orders_eu");
        assert_eq!(t.targets[0].mode, Mode::Mirror);
        assert_eq!(t.targets[0].initial_load, InitialLoad::Overwrite);
        assert_eq!(
            t.tables(),
            vec![
                TableName { schema: "public".into(), table: "orders".into() },
                TableName { schema: "public".into(), table: "customers".into() }
            ]
        );
    }

    /// Keeping deleted rows is a mirror's choice, on a sink that can mark a
    /// row by its key; it is refused where it would do nothing.
    #[test]
    fn soft_delete_is_refused_on_a_history_target_and_a_sink_that_cannot_mark() {
        let mut t = task();
        t.targets[0].soft_delete = true;
        assert!(errors(&validate(&t)).is_empty(), "{:?}", validate(&t));
        assert_eq!(serde_json::to_value(&t).unwrap()["targets"][0]["softDelete"], json!(true));
        assert!(serde_json::to_value(task()).unwrap()["targets"][0].get("softDelete").is_none());

        t.targets[0].mode = Mode::History;
        let issues = validate(&t);
        assert!(issues.iter().any(|i| i.field == "targets[0].softDelete" && i.message.contains("history")), "{issues:?}");

        t.targets[0].mode = Mode::Mirror;
        t.targets[0].component_id = "snk.snowflake".into();
        let issues = validate(&t);
        assert!(issues.iter().any(|i| i.field == "targets[0].softDelete" && i.message.contains("snk.snowflake")), "{issues:?}");
    }

    #[test]
    fn a_sink_that_cannot_delete_is_refused_as_a_target() {
        let mut t = task();
        t.targets[0].component_id = "snk.parquet".into();
        let issues = validate(&t);
        assert!(
            issues.iter().any(|i| i.field == "targets[0].componentId" && i.message.contains("upsert by key")),
            "{issues:?}"
        );
    }

    #[test]
    fn the_same_table_twice_and_a_bad_name_are_refused() {
        let mut t = task();
        t.source.tables.push("public.orders".into());
        t.name = "Orders EU".into();
        let fields: Vec<String> = errors(&validate(&t)).iter().map(|i| i.field.clone()).collect();
        assert!(fields.contains(&"source.tables[2]".to_string()), "{fields:?}");
        assert!(fields.contains(&"name".to_string()), "{fields:?}");
    }

    /// A bare name means public.t to PostgreSQL alone: a MySQL table needs its
    /// database and a SQL Server table its schema, or the task would look for
    /// a table that is not there. Neither source has a slot to name.
    #[test]
    fn a_table_outside_postgresql_names_where_it_lives() {
        for (source, said) in [
            ("src.mysql", "'customers' needs its database"),
            ("src.sqlserver", "'customers' needs its schema: write it as schema.table, such as dbo.customers"),
            ("src.oracle", "'customers' needs its schema (the user that owns it): write it as schema.table, such as HR.CUSTOMERS"),
        ] {
            let mut t = task();
            t.source.component_id = source.into();
            t.source.slot_name = Some("mine".into());
            let issues = validate(&t);
            let bare = errors(&issues).iter().find(|i| i.field == "source.tables[1]").map(|i| i.message.clone());
            assert!(bare.is_some_and(|m| m.contains(said)), "{source}: {issues:?}");
            assert!(!errors(&issues).iter().any(|i| i.field == "source.tables[0]"), "{source}: {issues:?}");
            assert!(issues.iter().any(|i| i.field == "source.slotName" && i.severity == Severity::Warning), "{source}: {issues:?}");
        }
    }

    /// A sink without schemas would put sales.orders and archive.orders into
    /// one table, each overwriting the other's rows by key.
    #[test]
    fn two_schemas_into_a_sink_without_schemas_is_refused() {
        let mut t = task();
        t.source.tables = vec!["sales.orders".into(), "archive.orders".into()];
        t.targets[0].component_id = "snk.duckdb".into();
        let issues = validate(&t);
        assert!(issues.iter().any(|i| i.message.contains("sales.orders and archive.orders")), "{issues:?}");
    }

    #[test]
    fn a_password_in_the_file_is_a_warning_not_an_error() {
        let mut t = task();
        t.source.properties.insert("password".into(), json!("hunter2"));
        t.targets[0].properties.insert("password".into(), json!("${ENV:EU_PASSWORD}"));
        let issues = validate(&t);
        assert_eq!(errors(&issues).len(), 0, "{issues:?}");
        let warned: Vec<&str> = issues.iter().map(|i| i.field.as_str()).collect();
        assert_eq!(warned, vec!["source.properties.password"], "an ${{ENV:}} reference is fine");
    }

    /// What each driver quotes when it cannot connect, scrubbed: the task's
    /// own passwords wherever they appear, and a password any connection
    /// string or URL in the text carries, even one the task does not hold.
    #[test]
    fn an_error_keeps_no_password_in_any_form_a_driver_quotes() {
        let mut t = task();
        t.source.properties.insert("password".into(), json!("pg-Secret-1"));
        t.targets[0].properties.insert("password".into(), json!("eu-Secret-2"));
        let quoted = [
            "IO Error: Unable to connect to Postgres at \"host=a port=5432 dbname=d user=u password=pg-Secret-1\": refused",
            "IO Error: Failed to connect to MySQL database with parameters \"host=a port=3306 database=d user=u password=eu-Secret-2\": refused",
            "ATTACH 'server=a,1433;database=d;user=sa;password=ms-Secret-3;encrypt=true' AS duckle_dst (TYPE mssql)",
            "could not reach postgres://app:url-Secret-4@db.example.com/orders",
            // Quoted with no key in front: only the task's own values catch it.
            "the server refused pg-Secret-1 for eu-Secret-2",
        ];
        for text in quoted {
            let shown = t.scrub(text);
            for secret in ["pg-Secret-1", "eu-Secret-2", "ms-Secret-3", "url-Secret-4"] {
                assert!(!shown.contains(secret), "{secret} survived: {shown}");
            }
            assert!(shown.contains("***"), "{shown}");
        }
        // Only whole values go: a password that is part of a longer word leaves
        // the word alone, and a reference is no secret.
        t.source.properties.insert("password".into(), json!("prod"));
        t.targets[0].properties.insert("password".into(), json!("${ENV:EU_PASSWORD}"));
        assert_eq!(t.scrub("copying production.orders"), "copying production.orders");
        assert_eq!(t.scrub("needs ${ENV:EU_PASSWORD}"), "needs ${ENV:EU_PASSWORD}");
    }

    /// A plain-text secret is never shown, and an edit that sends the mask back
    /// keeps the saved value instead of saving three stars.
    #[test]
    fn a_shown_definition_hides_secrets_and_an_edit_keeps_them() {
        let mut saved = task();
        saved.source.properties.insert("password".into(), json!("hunter2"));
        saved.targets[0].properties.insert("password".into(), json!("${ENV:EU_PASSWORD}"));
        let shown = masked(&saved);
        assert_eq!(shown.source.properties["password"], json!(MASK));
        assert_eq!(shown.targets[0].properties["password"], json!("${ENV:EU_PASSWORD}"), "a reference is no secret");
        assert_eq!(shown.source.properties["connectionRef"], json!("pg-prod"));

        let mut edited = shown.clone();
        edited.description = "edited".into();
        unmask(&mut edited, Some(&saved)).unwrap();
        assert_eq!(edited.source.properties["password"], json!("hunter2"));

        let mut fresh = shown;
        let err = unmask(&mut fresh, None).unwrap_err();
        assert!(err.contains("source.properties.password"), "{err}");
    }

    #[test]
    fn a_definition_whose_name_differs_from_its_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let t = task();
        save(dir.path(), &t).unwrap();
        std::fs::copy(definition_path(dir.path(), "orders-eu"), definition_path(dir.path(), "copy")).unwrap();
        assert!(load(dir.path(), "orders-eu").is_ok());
        let err = load(dir.path(), "copy").expect_err("names itself orders-eu");
        assert!(err.contains("must match its file name"), "{err}");
        assert_eq!(list(dir.path()), vec!["copy".to_string(), "orders-eu".to_string()]);
    }

    #[test]
    fn a_definition_with_errors_is_not_saved() {
        let dir = tempfile::tempdir().unwrap();
        let mut t = task();
        t.targets.clear();
        let err = save(dir.path(), &t).expect_err("no targets");
        assert!(err.contains("targets"), "{err}");
        assert!(!definition_path(dir.path(), "orders-eu").exists());
    }

    fn fields(issues: &[Issue]) -> Vec<&str> {
        errors(issues).iter().map(|i| i.field.as_str()).collect()
    }

    /// A target at another site takes its batches from a store, which must be
    /// one replication can reach from every site.
    #[test]
    fn a_target_at_another_site_needs_a_store_every_site_reaches() {
        let mut t = task();
        t.targets[0].site = Some("eu".into());
        assert_eq!(fields(&validate(&t)), vec!["targets[0].site"], "no store");

        let store = |url: &str| Some(StoreSpec { url: url.into(), storage_options: Map::new() });
        let folder = std::env::temp_dir().join("duckle-store").to_string_lossy().into_owned();
        for good in ["s3://bucket/duckle", "gs://bucket", "az://container/prefix", folder.as_str(), "${ENV:STORE_URL}"] {
            t.store = store(good);
            assert!(errors(&validate(&t)).is_empty(), "{good}: {:?}", validate(&t));
        }
        for bad in ["", "shared/store", "ftp://host/store", "http://"] {
            t.store = store(bad);
            assert_eq!(fields(&validate(&t)), vec!["store.url"], "{bad:?}");
        }

        t.store = store("s3://bucket/duckle");
        t.targets[0].site = Some("EU West".into());
        assert_eq!(fields(&validate(&t)), vec!["targets[0].site"], "not a usable name");
    }

    /// The store's options are its client's own, as text; a literal secret
    /// among them is warned of, hidden when shown, kept through an edit and
    /// scrubbed from errors, as the source's and targets' are.
    #[test]
    fn a_store_secret_is_treated_as_every_other_secret() {
        let mut saved = task();
        let mut opts = Map::new();
        opts.insert("aws_region".into(), json!("eu-west-1"));
        opts.insert("aws_secret_access_key".into(), json!("store-Secret-5"));
        saved.store = Some(StoreSpec { url: "s3://bucket/duckle".into(), storage_options: opts });
        let issues = validate(&saved);
        assert!(errors(&issues).is_empty(), "{issues:?}");
        let warned: Vec<&str> = issues.iter().map(|i| i.field.as_str()).collect();
        assert_eq!(warned, vec!["store.storageOptions.aws_secret_access_key"]);

        let shown = masked(&saved);
        let shown_opts = &shown.store.as_ref().unwrap().storage_options;
        assert_eq!(shown_opts["aws_secret_access_key"], json!(MASK));
        assert_eq!(shown_opts["aws_region"], json!("eu-west-1"));
        let mut edited = shown.clone();
        unmask(&mut edited, Some(&saved)).unwrap();
        assert_eq!(edited.store.unwrap().storage_options["aws_secret_access_key"], json!("store-Secret-5"));
        let err = unmask(&mut shown.clone(), None).unwrap_err();
        assert!(err.contains("store.storageOptions.aws_secret_access_key"), "{err}");

        assert!(!saved.scrub("the store refused store-Secret-5").contains("store-Secret-5"));

        saved.store.as_mut().unwrap().storage_options.insert("aws_region".into(), json!(["eu-west-1"]));
        assert_eq!(fields(&validate(&saved)), vec!["store.storageOptions"], "a list is not text");
    }
}
