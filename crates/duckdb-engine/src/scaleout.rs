//! src.scaleout at run time: list the files on a server, deal them out, fetch
//! every share at once, finish the aggregate in the run's database.
//!
//! Every share is fetched by its own DuckDB process, at the same time. One
//! statement cannot do it: `quack_query` runs the remote query while the
//! statement is being bound, and DuckDB binds the branches of a UNION one after
//! another. Measured with three servers on DuckDB 2.0.0 (2026-12-02): DESCRIBE
//! of one share took as long as running it (0.46 s and 0.44 s), a UNION ALL of
//! three shares took the sum of the three, and three processes took the longest
//! of them. `quack_prepare_inline_rows = 0` changed nothing.
//!
//! A server takes whatever SQL its token allows, so nothing here is trusted to
//! a server that Duckle would not run itself: the shares are the node's own
//! filter, columns and aggregates over the node's own files.

use crate::orc::temp_beside;
use crate::*;
use plan::scaleout::{self, QuackAuth, ScaleOutSpec};
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// A path for SQL that quotes it itself: forward slashes, quotes left alone.
pub(crate) fn plain_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

/// Share `i`'s DuckDB file, beside the run database (see `part_alias`).
pub(crate) fn part_file(db: &Path, i: usize, node: &str) -> PathBuf {
    let parquet = temp_beside(db, &format!("scaleout{i}"), node);
    parquet.with_extension("duckdb")
}

/// A DuckDB file and the write-ahead log beside it.
pub(crate) fn remove_db_file(p: &Path) {
    let _ = std::fs::remove_file(p);
    let mut wal = p.as_os_str().to_owned();
    wal.push(".wal");
    let _ = std::fs::remove_file(PathBuf::from(wal));
}

/// The `quack_query` options every call to a server carries.
fn auth(a: &QuackAuth) -> String {
    let mut s = String::new();
    if let Some(t) = &a.token {
        s.push_str(&format!(", token := '{}'", sql_escape(t)));
    }
    if a.disable_ssl {
        s.push_str(", disable_ssl := true");
    }
    s
}

/// `sql` run on `server`, as a table function.
pub(crate) fn remote(a: &QuackAuth, server: &str, sql: &str) -> String {
    format!("quack_query('{}', '{}'{})", sql_escape(server), sql_escape(sql), auth(a))
}

/// The first non-empty line of an error, which is where DuckDB says what went
/// wrong; the rest is the statement it was running.
pub(crate) fn first_line(s: &str) -> &str {
    s.lines().map(str::trim).find(|l| !l.is_empty()).unwrap_or("")
}

/// DuckDB's major.minor (`v2.0.1` -> `v2.0`). Quack's protocol changed between
/// 1.5 and 2.0 in both directions; a patch release has not changed it.
fn release_line(version: &str) -> &str {
    let v = version.trim();
    match v.match_indices('.').nth(1) {
        Some((i, _)) => &v[..i],
        None => v,
    }
}

/// What is wrong when a server answers on another release line than this
/// engine. A patch apart is the same line.
pub(crate) fn release_mismatch(server: &str, mine: &str, theirs: &str) -> Option<String> {
    (release_line(mine) != release_line(theirs)).then(|| {
        format!(
            "{server} runs DuckDB {theirs} and this engine {mine}; Quack needs one release line on \
             both ends (start the server with `duckle-runner quack-serve`)"
        )
    })
}

/// An error with the token taken out: DuckDB can echo a statement, and the
/// token is in every statement that reaches a server.
pub(crate) fn redacted(e: EngineError, a: &QuackAuth) -> EngineError {
    let Some(token) = a.token.as_deref().filter(|t| !t.is_empty()) else {
        return e;
    };
    let clean = |s: String| s.replace(token, "***");
    match e {
        EngineError::Query(m) => EngineError::Query(clean(m)),
        EngineError::Config(m) => EngineError::Config(clean(m)),
        other => other,
    }
}

/// Where a share ran, how long it took there, and every server that failed it
/// first.
struct Ran {
    server: String,
    took: Duration,
    failed: Vec<String>,
}

/// What the first server reports before any share is sent.
struct Listing {
    files: Vec<String>,
    /// Column names and types the whole pattern reads as, for a reader that
    /// sniffs them.
    columns: Vec<(String, String)>,
}

impl DuckdbEngine {
    pub(crate) fn run_scaleout_source(&self, db: &Path, spec: &ScaleOutSpec) -> Result<String, EngineError> {
        self.scaleout(db, spec).map_err(|e| redacted(e, &spec.quack_auth()))
    }

    fn scaleout(&self, db: &Path, spec: &ScaleOutSpec) -> Result<String, EngineError> {
        // A server is reached through DuckDB, not through Duckle's HTTP agent,
        // so the domain policy is asked here as it is for that agent.
        for s in &spec.servers {
            policy::outbound_host_allowed(&scaleout::quack_host(s)).map_err(EngineError::Query)?;
        }
        // Every process below loads the quack extension at once. Where it is
        // not installed yet, each would download it into the same cache file
        // and some lose that race (CI, DuckDB 2.0.1: servers that never started),
        // so one process installs it first.
        self.run(None, &policy::duckdb_extension_prelude("quack", false), false)?;
        // A preview or a schema detect reads one file on one server.
        let servers: Vec<String> = if self.probing {
            spec.servers[..1].to_vec()
        } else {
            spec.servers.clone()
        };
        let local = self.quack_versions(&spec.quack_auth(), &servers, "src.scaleout")?;
        let listing = self.scaleout_listing(spec, &servers[0])?;
        let files: &[String] = if self.probing { &listing.files[..1] } else { &listing.files };
        let shares = scaleout::deal(files, servers.len());
        let partials: Vec<PathBuf> = (0..shares.len()).map(|i| part_file(db, i, &spec.node_id)).collect();
        let fetched = self.scaleout_fetch(spec, &servers, &shares, &listing.columns, &partials);
        let finished = fetched.and_then(|took| {
            let mut sql = String::new();
            for (i, p) in partials.iter().enumerate() {
                sql.push_str(&format!(
                    "ATTACH '{}' AS {} (READ_ONLY); ",
                    sql_escape(&plain_path(p)),
                    scaleout::part_alias(i)
                ));
            }
            sql.push_str(&format!(
                "CREATE OR REPLACE TABLE {} AS {}; ",
                plan::quote_ident(&spec.node_id),
                scaleout::final_sql(spec, partials.len())
            ));
            for i in 0..partials.len() {
                sql.push_str(&format!("DETACH {}; ", scaleout::part_alias(i)));
            }
            self.run(Some(db), &sql, false).map(|_| took)
        });
        for p in &partials {
            remove_db_file(p);
        }
        let ran = finished?;
        let slowest = ran
            .iter()
            .max_by_key(|r| r.took)
            .map(|r| format!("; slowest share {:.1} s on {}", r.took.as_secs_f64(), r.server))
            .unwrap_or_default();
        // A share that had to move is said, with why: a fleet quietly running
        // on fewer servers than it lists is slower than it looks.
        let moved: Vec<String> = ran
            .iter()
            .enumerate()
            .filter(|(_, r)| !r.failed.is_empty())
            .map(|(i, r)| format!("share {} ran on {} after {}", i + 1, r.server, r.failed.join("; ")))
            .collect();
        let moved = if moved.is_empty() { String::new() } else { format!("; {}", moved.join("; ")) };
        Ok(format!(
            "scaleout: {} file(s) over {} server(s) (DuckDB {local}){slowest}{moved}",
            files.len(),
            shares.len()
        ))
    }

    /// Every server answers, on this DuckDB's release line, before any work is
    /// sent. Returns this DuckDB's version. `what` names the caller in the error.
    pub(crate) fn quack_versions(&self, a: &QuackAuth, servers: &[String], what: &str) -> Result<String, EngineError> {
        let answers = self.on_each(servers, |engine, server| {
            let sql = format!(
                "SELECT version() AS local, v AS remote FROM {};",
                remote(a, server, "SELECT version() AS v")
            );
            let rows = engine.run_rows(None, &sql)?;
            let get = |k: &str| {
                rows.first()
                    .and_then(|r| r.get(k))
                    .and_then(JsonValue::as_str)
                    .unwrap_or_default()
                    .to_string()
            };
            Ok::<(String, String), EngineError>((get("local"), get("remote")))
        });
        let mut local = String::new();
        let mut problems = Vec::new();
        for (server, answer) in servers.iter().zip(answers) {
            match answer {
                Ok((mine, theirs)) => {
                    problems.extend(release_mismatch(server, &mine, &theirs));
                    local = mine;
                }
                Err(EngineError::Cancelled) => return Err(EngineError::Cancelled),
                Err(e) => problems.push(format!("{server} did not answer: {e}")),
            }
        }
        if !problems.is_empty() {
            return Err(EngineError::Query(format!("{what}: {}", problems.join("; "))));
        }
        Ok(local)
    }

    /// The files, listed on a server: the servers read them, so they must be
    /// where the servers see them, and Duckle need not see them at all.
    fn scaleout_listing(&self, spec: &ScaleOutSpec, server: &str) -> Result<Listing, EngineError> {
        let glob = format!("SELECT file FROM glob('{}')", sql_escape(&spec.path));
        let mut sql = format!(
            "SELECT list(file ORDER BY file) AS files FROM {};",
            remote(&spec.quack_auth(), server, &glob)
        );
        let sniff = spec.format.sniffs_types() && !scaleout::types_given(spec);
        if sniff {
            // The types one DuckDB reading the whole pattern settles on. Its
            // sniffer looks across the files: `1.50` in one file and `x` in
            // another read as text, where `1.50` alone reads as a number.
            let reader = scaleout::reader_sql(spec, &[spec.path.clone()], &[]);
            let describe = format!("DESCRIBE SELECT * FROM {reader}");
            sql.push_str(&format!(
                "SELECT column_name, column_type FROM {};",
                remote(&spec.quack_auth(), server, &describe)
            ));
        }
        let out = self.run(None, &sql, true)?;
        let arrays = parse_json_arrays_checked(&out).map_err(|(_, reason)| json_bridge_failure(&reason, &out))?;
        let files: Vec<String> = arrays
            .first()
            .and_then(|rows| rows.first())
            .and_then(|r| r.get("files"))
            .and_then(JsonValue::as_array)
            .map(|a| a.iter().filter_map(|f| f.as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        if files.is_empty() {
            return Err(EngineError::Query(format!(
                "src.scaleout: no file matches {} on {server}",
                spec.path
            )));
        }
        let columns = if sniff {
            arrays
                .get(1)
                .map(|rows| {
                    rows.iter()
                        .filter_map(|r| {
                            let n = r.get("column_name")?.as_str()?;
                            let t = r.get("column_type")?.as_str()?;
                            Some((n.to_string(), t.to_string()))
                        })
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        Ok(Listing { files, columns })
    }

    /// Every share at once, each from its own process. A share whose server
    /// fails goes to the next server, then the one after, until each has been
    /// tried: a share only reads, so sending it again is safe.
    fn scaleout_fetch(
        &self,
        spec: &ScaleOutSpec,
        servers: &[String],
        shares: &[Vec<String>],
        columns: &[(String, String)],
        partials: &[PathBuf],
    ) -> Result<Vec<Ran>, EngineError> {
        let jobs: Vec<usize> = (0..shares.len()).collect();
        let results = self.on_each(&jobs, |engine, &i| {
            let share = scaleout::share_sql(spec, &shares[i], columns);
            let mut failures = Vec::new();
            for k in 0..servers.len() {
                let server = &servers[(i + k) % servers.len()];
                // A failed attempt leaves at most an empty file: CREATE TABLE AS
                // is rolled back whole, so the next attempt creates it cleanly.
                let keep = format!(
                    "ATTACH '{}' AS duckle_share; CREATE TABLE duckle_share.share AS SELECT * FROM {}; \
                     DETACH duckle_share;",
                    sql_escape(&plain_path(&partials[i])),
                    remote(&spec.quack_auth(), server, &share)
                );
                let started = Instant::now();
                match engine.run(None, &keep, false) {
                    Ok(_) => {
                        return Ok(Ran { server: server.clone(), took: started.elapsed(), failed: failures })
                    }
                    Err(EngineError::Cancelled) => return Err(EngineError::Cancelled),
                    Err(e) => failures.push(format!("{server} failed: {}", first_line(&e.to_string()))),
                }
            }
            Err(EngineError::Query(format!(
                "src.scaleout: share {} of {} ({} file(s)) failed on every server: {}",
                i + 1,
                shares.len(),
                shares[i].len(),
                failures.join("; ")
            )))
        });
        results.into_iter().collect()
    }

    /// `f` for each item at once, each on its own clone of this engine (they
    /// share the cancel flag), in the items' order.
    pub(crate) fn on_each<I: Sync, T: Send>(&self, items: &[I], f: impl Fn(&DuckdbEngine, &I) -> T + Sync) -> Vec<T> {
        let engines: Vec<DuckdbEngine> = items.iter().map(|_| self.clone()).collect();
        let f = &f;
        std::thread::scope(|scope| {
            let handles: Vec<_> = items
                .iter()
                .zip(&engines)
                .map(|(item, engine)| scope.spawn(move || f(engine, item)))
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("a scale-out worker thread panicked"))
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_patch_release_is_the_same_line() {
        assert_eq!(release_line("v2.0.1"), "v2.0");
        assert_eq!(release_line(" v2.0.0 "), "v2.0");
        assert_ne!(release_line("v1.5.5"), release_line("v2.0.1"));
        assert_eq!(release_line("v2"), "v2");
        assert_eq!(release_mismatch("quack:a:1", "v2.0.1", "v2.0.0"), None);
        let other = release_mismatch("quack:a:1", "v2.0.1", "v2.1.0").expect("another line is refused");
        assert!(other.contains("quack:a:1 runs DuckDB v2.1.0 and this engine v2.0.1"), "{other}");
    }

    #[test]
    fn the_token_never_reaches_an_error() {
        let spec = plan::scaleout::spec_from_props(
            &serde_json::json!({ "servers": "a", "path": "/x", "token": "s3cr3t-tok" }),
            "n",
        )
        .unwrap();
        let e = redacted(
            EngineError::Query("Binder Error near quack_query('quack:a:9494', 'x', token := 's3cr3t-tok')".into()),
            &spec.quack_auth(),
        );
        assert!(!format!("{e}").contains("s3cr3t-tok"), "{e}");
        assert!(format!("{e}").contains("token := '***'"), "{e}");
    }
}
