//! "Test connection": whether a saved connection reaches its server, and what it
//! can see there.
//!
//! A test runs what a node using the connection runs. The connection is merged
//! onto that node's properties by `duckle_secrets::connection_node_props`, its
//! `${ENV:...}` and `${VAULT:...}` placeholders are resolved as a run resolves
//! them, and the query goes through the source's own reader or driver. So a
//! connection that passes here is one a run can use, and one that fails says
//! what a run would have said.

use crate::{context, plan, sql_escape, DuckdbEngine, EngineError, PipelineDoc};
use serde::Serialize;
use serde_json::{json, Value as JsonValue};

/// Names listed at most. One more is read, to know whether there are more.
const MAX_OBJECTS: usize = 200;

/// What a test found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConnectionTest {
    /// The connection reached its server and signed in.
    pub ok: bool,
    /// One sentence saying so, or why not, with the connection's secrets blanked.
    pub message: String,
    /// Tables and views, or the objects at the top of a bucket, sorted.
    pub objects: Vec<String>,
    /// There are more than `objects` holds.
    pub more: bool,
}

/// #413: one table or view a source node can read, for the editor's Browse button.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceTable {
    pub schema: String,
    pub name: String,
    pub view: bool,
}

/// What Browse found: the tables and views a source node's connection can see.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SourceTables {
    /// The listing ran.
    pub ok: bool,
    /// One sentence saying what was found, or why nothing could be listed,
    /// with the connection's secrets blanked.
    pub message: String,
    /// Sorted by schema, then name.
    pub tables: Vec<SourceTable>,
    /// There are more than `tables` holds.
    pub more: bool,
}

/// How a connection kind is tested.
enum Probe {
    /// A database. `ping` proves the connection works and is asked first, so a
    /// host that never answers costs one connect timeout rather than two; `list`
    /// then names what the login can see as a column called `name`, and a login
    /// that may not read the catalog still tests as connected.
    /// Neither has an ORDER BY: a driver caps the query by wrapping it in a
    /// derived table, where SQL Server refuses one, so the names are sorted here.
    Tables { component: &'static str, list: &'static str, ping: &'static str },
    /// An object store: the objects at the top of its bucket.
    Bucket,
    /// An HTTP API: its URL, requested with the headers and auth a node sends.
    Http,
}

/// The server's own catalog schemas, left out of every listing: Postgres alone
/// has some 70 views there, which sort ahead of `public` and pushed the user's
/// tables off the list. A macro so both queries below say the same.
macro_rules! system_schemas {
    () => {
        "('information_schema', 'pg_catalog', 'mysql', 'performance_schema', 'sys')"
    };
}

/// Tables and views of the catalog an ATTACH source mounts as `duckle_src`,
/// listed by DuckDB, so one query serves every wire family.
const ATTACHED_TABLES: &str = concat!(
    "SELECT schema_name || '.' || table_name AS name FROM duckdb_tables() \
     WHERE database_name = 'duckle_src' AND schema_name NOT IN ",
    system_schemas!(),
    " UNION ALL SELECT schema_name || '.' || view_name AS name \
     FROM duckdb_views() WHERE database_name = 'duckle_src' AND NOT internal AND schema_name NOT IN ",
    system_schemas!()
);

/// #413: the same, a row each with its schema, name and kind, for Browse.
const ATTACHED_TABLE_ROWS: &str = concat!(
    "SELECT schema_name AS schema, table_name AS name, 'table' AS kind FROM duckdb_tables() \
     WHERE database_name = 'duckle_src' AND schema_name NOT IN ",
    system_schemas!(),
    " UNION ALL SELECT schema_name, view_name, 'view' FROM duckdb_views() \
     WHERE database_name = 'duckle_src' AND NOT internal AND schema_name NOT IN ",
    system_schemas!()
);

/// #413: Postgres' and MySQL's scanners list a view among the tables, so for
/// those the server's own information_schema says which are views: the query
/// function that reaches the server, and the query. CockroachDB and Redshift
/// answer through the same scanner, but this is untested against either, so
/// there a view stays unmarked rather than risk the whole listing.
fn server_views(component: &str) -> Option<(&'static str, &'static str)> {
    match component {
        "src.postgres" | "src.pgvector" => Some((
            "postgres_query",
            "SELECT table_schema::text AS table_schema, table_name::text AS table_name FROM information_schema.views",
        )),
        "src.mysql" | "src.mariadb" => Some(("mysql_query", "SELECT table_schema, table_name FROM information_schema.views")),
        _ => None,
    }
}

/// The rows Browse lists for a source mounted as `duckle_src`: ATTACHED_TABLE_ROWS,
/// or, where `server_views` asks the server, the same with its views marked.
fn attached_table_rows(component: &str) -> String {
    let Some((query_fn, views)) = server_views(component) else {
        return ATTACHED_TABLE_ROWS.to_string();
    };
    format!(
        concat!(
            "SELECT t.schema_name AS schema, t.table_name AS name, \
             CASE WHEN v.table_name IS NULL THEN 'table' ELSE 'view' END AS kind \
             FROM duckdb_tables() t LEFT JOIN {}('duckle_src', '{}') v \
             ON v.table_schema = t.schema_name AND v.table_name = t.table_name \
             WHERE t.database_name = 'duckle_src' AND t.schema_name NOT IN ",
            system_schemas!(),
            " UNION ALL SELECT schema_name, view_name, 'view' FROM duckdb_views() \
             WHERE database_name = 'duckle_src' AND NOT internal AND schema_name NOT IN ",
            system_schemas!()
        ),
        query_fn, views
    )
}

/// #413: and through SQL Server's own catalog, for the TDS driver sources.
const TDS_TABLE_ROWS: &str = "SELECT TABLE_SCHEMA AS [schema], TABLE_NAME AS name, \
     CASE WHEN TABLE_TYPE = 'VIEW' THEN 'view' ELSE 'table' END AS kind FROM INFORMATION_SCHEMA.TABLES";

/// Tables and views Browse lists at most; past this it says there are more.
const MAX_TABLES: usize = 5000;

/// How Browse lists a source's tables.
#[derive(Debug, PartialEq)]
enum Listing {
    /// Mounted as `duckle_src` by the source's own prelude.
    Attached,
    /// Through the source's TDS driver.
    Tds,
    /// A SQLite file, which a node reads with `sqlite_scan`, mounted read-only here.
    SqliteFile,
}

fn listing(component: &str) -> Option<Listing> {
    match component.strip_prefix("src.")? {
        "sqlserver" | "synapse" => Some(Listing::Tds),
        "sqlite" => Some(Listing::SqliteFile),
        "duckdb" | "ducklake" => Some(Listing::Attached),
        f if plan::is_attach_relational_format(f) => Some(Listing::Attached),
        _ => None,
    }
}

/// The kinds a test exists for: the ones nodes reference whose connection a
/// test can reach the way a run does.
fn probe(kind: &str) -> Option<Probe> {
    let attached = |component| Some(Probe::Tables { component, list: ATTACHED_TABLES, ping: "SELECT 1 AS ok" });
    match kind {
        "postgres" => attached("src.postgres"),
        "redshift" => attached("src.redshift"),
        "mysql" => attached("src.mysql"),
        "mariadb" => attached("src.mariadb"),
        "sqlserver" => Some(Probe::Tables {
            component: "src.sqlserver",
            list: "SELECT TABLE_SCHEMA + '.' + TABLE_NAME AS name FROM INFORMATION_SCHEMA.TABLES",
            ping: "SELECT 1 AS ok",
        }),
        "s3" => Some(Probe::Bucket),
        "rest" => Some(Probe::Http),
        _ => None,
    }
}

impl DuckdbEngine {
    /// Test `conn`, a connection payload as the Connections editor holds it.
    pub fn test_connection(&self, conn: &JsonValue) -> ConnectionTest {
        let kind = conn.get("kind").and_then(JsonValue::as_str).unwrap_or("");
        let Some(probe) = probe(kind) else {
            return failed(format!(
                "Testing a {kind} connection is not supported yet. Run a node that uses it instead."
            ));
        };
        let component = match &probe {
            Probe::Tables { component, .. } => *component,
            Probe::Bucket => "src.s3",
            Probe::Http => "src.rest",
        };
        let mut props = match duckle_secrets::connection_node_props(component, conn) {
            Ok(p) => p,
            Err(e) => return failed(e),
        };
        resolve_placeholders(component, &mut props);
        // libpq otherwise waits out the operating system's TCP timeout on a host
        // that does not answer, which is minutes on Linux.
        if matches!(kind, "postgres" | "redshift") && props.get("connectTimeout").is_none() {
            props["connectTimeout"] = json!(10);
        }
        let secrets = secret_values(&props);
        match probe {
            Probe::Tables { component, list, ping } => {
                let format = component.trim_start_matches("src.");
                if let Err(e) = self.probe_names(format, &props, ping) {
                    return failed(blank(&e.to_string(), &secrets));
                }
                match self.probe_names(format, &props, list) {
                    Ok(names) => found(names, "table", "visible to this login"),
                    Err(list_err) => ConnectionTest {
                        ok: true,
                        message: blank(
                            &format!("Connected, but the tables could not be listed: {list_err}"),
                            &secrets,
                        ),
                        objects: Vec::new(),
                        more: false,
                    },
                }
            }
            Probe::Bucket => {
                let Some(bucket) = props
                    .get("bucket")
                    .and_then(JsonValue::as_str)
                    .map(str::trim)
                    .filter(|b| !b.is_empty())
                    .map(str::to_string)
                else {
                    return failed("Set a bucket: an S3 connection is tested by listing it.".into());
                };
                let prefix = format!("s3://{bucket}/");
                let sql = format!(
                    "{}SELECT file AS name FROM glob('{}*') LIMIT {};",
                    self.source_prelude("s3", &props),
                    sql_escape(&prefix),
                    MAX_OBJECTS + 1
                );
                match self.run_last_rows(None, &sql) {
                    Ok(rows) => {
                        let names = rows
                            .iter()
                            .filter_map(first_text)
                            .map(|n| n.strip_prefix(&prefix).map(str::to_string).unwrap_or(n))
                            .collect();
                        found(names, "object", &format!("at the top of {bucket}"))
                    }
                    Err(e) => failed(blank(&e.to_string(), &secrets)),
                }
            }
            Probe::Http => match request_url(&props) {
                Ok(r) => ConnectionTest { message: blank(&r.message, &secrets), ..r },
                Err(e) => failed(blank(&e.to_string(), &secrets)),
            },
        }
    }

    /// #413: the tables and views a source node's connection can see, for the
    /// Browse button next to its table name. `props` are the node's own, a saved
    /// connection already merged in, and they reach the server the way a run's do.
    pub fn source_tables(&self, component: &str, props: &JsonValue) -> SourceTables {
        let Some(how) = listing(component) else {
            return no_tables(format!("Browsing tables is not supported for {component}: it has no catalog to list."));
        };
        let format = component.trim_start_matches("src.");
        let mut props = props.clone();
        resolve_placeholders(component, &mut props);
        // What the node reads now has no say in what is listed: its own table or
        // SQL would be read instead of the catalog, and a pushdown would send the
        // catalog query to the server, which has no DuckDB catalog to answer it.
        if let Some(o) = props.as_object_mut() {
            for k in ["tableName", "schemaName", "schema", "sql", "query", "mode", "pushdown"] {
                o.remove(k);
            }
        }
        // A DuckDB file's custom query is `sql`, where every other mounted source
        // also takes `query`, which is the one the probe sets.
        if format == "duckdb" {
            props["sql"] = json!(ATTACHED_TABLE_ROWS);
        }
        let secrets = secret_values(&props);
        let rows = match how {
            Listing::Attached => self.probe_rows(format, &props, &attached_table_rows(component), MAX_TABLES + 1),
            Listing::Tds => self.probe_rows(format, &props, TDS_TABLE_ROWS, MAX_TABLES + 1),
            Listing::SqliteFile => self.sqlite_table_rows(&props, MAX_TABLES + 1),
        };
        match rows {
            Ok(rows) => tables_found(&rows),
            Err(e) => no_tables(blank(&e.to_string(), &secrets)),
        }
    }

    /// A SQLite file's tables and views: mounted read-only, as nothing else mounts it.
    fn sqlite_table_rows(&self, props: &JsonValue, limit: usize) -> Result<Vec<JsonValue>, EngineError> {
        let db = props
            .get("database")
            .and_then(JsonValue::as_str)
            .map(str::trim)
            .filter(|d| !d.is_empty())
            .ok_or_else(|| EngineError::Config("Set the database file first: Browse lists the tables in it.".into()))?;
        self.run_last_rows(
            None,
            &format!(
                "{}{}ATTACH '{}' AS duckle_src (TYPE sqlite, READ_ONLY); SELECT * FROM ({}) LIMIT {};",
                self.source_prelude("sqlite", props),
                crate::policy::duckdb_extension_prelude("sqlite", false),
                sql_escape(db),
                ATTACHED_TABLE_ROWS,
                limit
            ),
        )
    }

    /// Run `query` through `src.<format>` as a node would, and return the `name`
    /// column (or the first column) of at most `MAX_OBJECTS + 1` rows.
    fn probe_names(&self, format: &str, props: &JsonValue, query: &str) -> Result<Vec<String>, EngineError> {
        Ok(self
            .probe_rows(format, props, query, MAX_OBJECTS + 1)?
            .iter()
            .filter_map(first_text)
            .collect())
    }

    /// Run `query` through `src.<format>` as a node would: at most `limit` rows.
    fn probe_rows(&self, format: &str, props: &JsonValue, query: &str, limit: usize) -> Result<Vec<JsonValue>, EngineError> {
        let mut props = props.clone();
        props["query"] = json!(query);
        match plan::source_select_for_format(format, &props) {
            Some(select) => self.run_last_rows(
                None,
                &format!("{}SELECT * FROM {} LIMIT {};", self.source_prelude(format, &props), select, limit),
            ),
            None => {
                let out = self.run_driver_probe(format, &props, limit)?;
                let path = out.to_string_lossy().replace('\\', "/");
                let rows = self.run_rows(
                    None,
                    &format!("SELECT * FROM read_parquet('{}') LIMIT {};", sql_escape(&path), limit),
                );
                let _ = std::fs::remove_file(&out);
                rows
            }
        }
    }
}

/// Request a REST connection's URL the way `src.rest` requests it: the node's
/// headers, its auth, and a token minted from its client credentials when it
/// has them, through the agent every request uses, so the network policy and
/// the timeouts apply. What answered decides: 401 and 403 refused the
/// credentials and 5xx is the server failing, while any other status reached a
/// server that let the request in - a 404 included, since nodes usually add a
/// path to a base URL.
fn request_url(props: &JsonValue) -> Result<ConnectionTest, EngineError> {
    let Some(url) = props.get("url").and_then(JsonValue::as_str).map(str::trim).filter(|u| !u.is_empty()) else {
        return Ok(failed("Set a base URL: a REST connection is tested by requesting it.".into()));
    };
    let mut headers = plan::headers_from_props(props);
    plan::push_rest_auth(&mut headers, props);
    if let Some(o) = plan::rest_oauth_from_props(props, false)? {
        let (token, _) = crate::connectors::mint_oauth_token(&o)?;
        headers.retain(|(k, _)| !k.eq_ignore_ascii_case("authorization"));
        headers.push(("Authorization".into(), format!("Bearer {token}")));
    }
    let mut req = crate::tls::http_agent().get(url);
    for (k, v) in &headers {
        req = req.set(k, v);
    }
    let reached = |code: u16| ConnectionTest {
        ok: true,
        message: if code < 400 {
            format!("Connected. {url} answered HTTP {code}.")
        } else {
            format!("Connected to the server, and {url} itself answered HTTP {code}; fine if nodes add a path to it.")
        },
        objects: Vec::new(),
        more: false,
    };
    Ok(match req.call() {
        Ok(r) => reached(r.status()),
        Err(ureq::Error::Status(code @ (401 | 403), _)) => {
            failed(format!("{url} refused the credentials: HTTP {code}."))
        }
        Err(ureq::Error::Status(code, _)) if code >= 500 => {
            failed(format!("{url} answered with a server error: HTTP {code}."))
        }
        Err(ureq::Error::Status(code, _)) => reached(code),
        Err(e) => failed(format!("{url} could not be reached: {e}")),
    })
}

/// `${ENV:...}` and `${VAULT:...}` in the props, resolved by the passes a run
/// uses, which work on a pipeline: the props ride a one-node pipeline through.
fn resolve_placeholders(component: &str, props: &mut JsonValue) {
    let doc = json!({
        "nodes": [{ "id": "connection_test", "position": { "x": 0, "y": 0 },
                    "data": { "label": "connection_test", "componentId": component,
                              "properties": props.clone() } }],
        "edges": []
    });
    let Ok(mut doc) = serde_json::from_value::<PipelineDoc>(doc) else { return };
    context::apply_env(&mut doc);
    context::apply_vault(&mut doc);
    if let Some(p) = doc.nodes.into_iter().next().and_then(|n| n.data.properties) {
        *props = p;
    }
}

/// The `name` of a row, or its first value, as text.
fn first_text(row: &JsonValue) -> Option<String> {
    let v = row.get("name").or_else(|| row.as_object()?.values().next())?;
    match v {
        JsonValue::String(s) => Some(s.clone()),
        JsonValue::Null => None,
        other => Some(other.to_string()),
    }
}

/// The connection's secret values, to blank from anything a test reports. A
/// driver error can quote the connection string it was given.
fn secret_values(props: &JsonValue) -> Vec<String> {
    ["password", "secretKey", "accountKey", "sessionToken", "authToken", "clientSecret"]
        .iter()
        .filter_map(|k| props.get(*k).and_then(JsonValue::as_str))
        .filter(|s| s.len() >= 3)
        .map(str::to_string)
        .collect()
}

fn blank(message: &str, secrets: &[String]) -> String {
    secrets.iter().fold(message.to_string(), |m, s| m.replace(s.as_str(), "***"))
}

fn failed(message: String) -> ConnectionTest {
    ConnectionTest { ok: false, message, objects: Vec::new(), more: false }
}

fn no_tables(message: String) -> SourceTables {
    SourceTables { ok: false, message, tables: Vec::new(), more: false }
}

/// Browse's answer from rows of `schema`, `name` and `kind`: sorted by schema and
/// then name, cut to `MAX_TABLES` with `more` set when there were more than that.
fn tables_found(rows: &[JsonValue]) -> SourceTables {
    let text = |r: &JsonValue, k: &str| r.get(k).and_then(JsonValue::as_str).unwrap_or("").to_string();
    let mut tables: Vec<SourceTable> = rows
        .iter()
        .filter_map(|r| {
            let name = text(r, "name");
            (!name.is_empty()).then(|| SourceTable { schema: text(r, "schema"), name, view: text(r, "kind") == "view" })
        })
        .collect();
    tables.sort_by(|a, b| (&a.schema, &a.name).cmp(&(&b.schema, &b.name)));
    let more = tables.len() > MAX_TABLES;
    tables.truncate(MAX_TABLES);
    let count = |n: usize, one: &str| format!("{n} {one}{}", if n == 1 { "" } else { "s" });
    let views = tables.iter().filter(|t| t.view).count();
    let message = match (tables.len(), more) {
        (0, _) => "No tables or views found. Check the database (and schema) the connection opens.".into(),
        (n, true) => format!("More than {MAX_TABLES} tables and views; the first {n} are listed."),
        (n, false) => format!("{} and {}.", count(n - views, "table"), count(views, "view")),
    };
    SourceTables { ok: true, message, tables, more }
}

/// A connected result listing `names`: sorted, and cut to `MAX_OBJECTS` with
/// `more` set when there were more than that.
fn found(mut names: Vec<String>, noun: &str, place: &str) -> ConnectionTest {
    names.sort();
    let more = names.len() > MAX_OBJECTS;
    names.truncate(MAX_OBJECTS);
    let message = match (names.len(), more) {
        (0, _) => format!("Connected. No {noun}s {place}."),
        (_, true) => format!("Connected. More than {MAX_OBJECTS} {noun}s {place}; {MAX_OBJECTS} of them are listed."),
        (1, false) => format!("Connected. 1 {noun} {place}."),
        (n, false) => format!("Connected. {n} {noun}s {place}."),
    };
    ConnectionTest { ok: true, message, objects: names, more }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A kind no test exists for says so, and does not claim a result.
    #[test]
    fn a_kind_without_a_test_says_so() {
        let engine = DuckdbEngine::new("no-duckdb-needed".into());
        let r = engine.test_connection(&json!({ "kind": "kafka", "brokers": "b:9092" }));
        assert!(!r.ok);
        assert!(r.message.contains("kafka") && r.message.contains("not supported"), "{}", r.message);
    }

    /// An S3 connection is tested by listing its bucket, so one without a
    /// bucket is refused before anything connects.
    #[test]
    fn an_s3_connection_without_a_bucket_is_refused() {
        let engine = DuckdbEngine::new("no-duckdb-needed".into());
        let r = engine.test_connection(&json!({ "kind": "s3", "accessKey": "a", "secretKey": "b" }));
        assert!(!r.ok);
        assert!(r.message.contains("bucket"), "{}", r.message);
    }

    /// A REST connection is tested by requesting its URL, so one without a URL
    /// is refused before anything is sent.
    #[test]
    fn a_rest_connection_without_a_url_is_refused() {
        let engine = DuckdbEngine::new("no-duckdb-needed".into());
        let r = engine.test_connection(&json!({ "kind": "rest", "authType": "bearer", "authToken": "t0ken" }));
        assert!(!r.ok);
        assert!(r.message.contains("URL"), "{}", r.message);
    }

    #[test]
    fn found_sorts_counts_and_cuts() {
        let r = found(vec!["b".into(), "a".into()], "table", "visible to this login");
        assert_eq!((r.ok, r.objects.clone(), r.more), (true, vec!["a".to_string(), "b".to_string()], false));
        assert_eq!(r.message, "Connected. 2 tables visible to this login.");
        assert_eq!(found(vec![], "object", "at the top of b").message, "Connected. No objects at the top of b.");
        assert_eq!(found(vec!["x".into()], "table", "here").message, "Connected. 1 table here.");
        let many = found((0..=MAX_OBJECTS).map(|i| format!("t{i:04}")).collect(), "table", "here");
        assert!(many.more && many.objects.len() == MAX_OBJECTS, "{}", many.message);
        assert!(many.message.contains("More than 200"), "{}", many.message);
    }

    /// A driver error can quote the connection string; the secret in it is
    /// blanked, and a value too short to be told from ordinary text is not.
    #[test]
    fn secrets_are_blanked_from_a_message() {
        let props = json!({ "password": "hunter22", "secretKey": "s3cr3tKEY", "accessKey": "AKIA", "sessionToken": "x" });
        let secrets = secret_values(&props);
        assert_eq!(
            blank("could not connect: host=h user=u password=hunter22 key s3cr3tKEY", &secrets),
            "could not connect: host=h user=u password=*** key ***"
        );
        assert_eq!(secrets.len(), 2, "the access key id is not a secret, and 'x' is too short: {secrets:?}");
    }

    /// #413: the listing is sorted by schema and then name, a nameless row is
    /// dropped, and the message counts tables and views apart.
    #[test]
    fn tables_found_sorts_counts_and_cuts() {
        let rows = vec![
            json!({ "schema": "sales", "name": "orders", "kind": "table" }),
            json!({ "schema": "main", "name": "top", "kind": "table" }),
            json!({ "schema": "sales", "name": "big_orders", "kind": "view" }),
            json!({ "schema": "x", "name": "" }),
        ];
        let r = tables_found(&rows);
        let got: Vec<(&str, &str, bool)> = r.tables.iter().map(|t| (t.schema.as_str(), t.name.as_str(), t.view)).collect();
        assert_eq!(got, vec![("main", "top", false), ("sales", "big_orders", true), ("sales", "orders", false)]);
        assert_eq!((r.ok, r.more, r.message.as_str()), (true, false, "2 tables and 1 view."));
        assert!(tables_found(&[]).message.starts_with("No tables or views found"));
        let many: Vec<JsonValue> =
            (0..=MAX_TABLES).map(|i| json!({ "schema": "s", "name": format!("t{i:05}"), "kind": "table" })).collect();
        let r = tables_found(&many);
        assert!(r.more && r.tables.len() == MAX_TABLES, "{}", r.message);
        assert!(r.message.starts_with("More than 5000"), "{}", r.message);
    }

    /// Browse lists what has a catalog, and says so for what has none.
    #[test]
    fn browse_knows_which_sources_have_a_catalog() {
        assert_eq!(listing("src.postgres"), Some(Listing::Attached));
        assert_eq!(listing("src.mysql"), Some(Listing::Attached));
        assert_eq!(listing("src.duckdb"), Some(Listing::Attached));
        assert_eq!(listing("src.sqlserver"), Some(Listing::Tds));
        assert_eq!(listing("src.synapse"), Some(Listing::Tds));
        assert_eq!(listing("src.sqlite"), Some(Listing::SqliteFile));
        assert_eq!(listing("src.csv"), None);
        assert_eq!(listing("snk.postgres"), None);
        let engine = DuckdbEngine::new("no-duckdb-needed".into());
        let r = engine.source_tables("src.rest", &json!({ "url": "https://example.com" }));
        assert!(!r.ok && r.message.contains("src.rest"), "{}", r.message);
    }

    /// The connection test's query, now built from the shared list of system
    /// schemas, is the query it always was.
    #[test]
    fn the_connection_tests_query_is_unchanged() {
        assert_eq!(
            ATTACHED_TABLES,
            "SELECT schema_name || '.' || table_name AS name FROM duckdb_tables() WHERE database_name = \
             'duckle_src' AND schema_name NOT IN ('information_schema', 'pg_catalog', 'mysql', \
             'performance_schema', 'sys') UNION ALL SELECT schema_name || '.' || view_name AS name FROM \
             duckdb_views() WHERE database_name = 'duckle_src' AND NOT internal AND schema_name NOT IN \
             ('information_schema', 'pg_catalog', 'mysql', 'performance_schema', 'sys')"
        );
    }

    #[test]
    fn first_text_prefers_name_then_the_first_column() {
        assert_eq!(first_text(&json!({ "ok": 1, "name": "public.t" })).as_deref(), Some("public.t"));
        assert_eq!(first_text(&json!({ "file": "s3://b/x" })).as_deref(), Some("s3://b/x"));
        assert_eq!(first_text(&json!({ "n": 7 })).as_deref(), Some("7"));
        assert_eq!(first_text(&json!({ "name": null })), None);
    }
}
