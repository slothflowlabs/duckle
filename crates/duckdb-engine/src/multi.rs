//! Multi-server mode at run time: one fragment of a pipeline, split across the
//! Quack servers, or its source read here when they cannot take it.
//!
//! Every share is sent by its own DuckDB process, all at once, for the reason
//! `scaleout.rs` measured: `quack_query` runs the remote query while the
//! statement binds, and a statement binds one server after another. A share's
//! rows come back into a DuckDB file of their own, as in src.scaleout, because
//! Parquet has no 128-bit integer for the sum of an integer column.
//!
//! The servers read with credentials of their own and nothing secret is sent:
//! the files they read are theirs to open, and a database is attached on each
//! server without its password, which the server holds (`PGPASSWORD`,
//! `MYSQL_PWD`, `~/.pgpass`, or a secret its `--init` creates).

use crate::scaleout::{first_line, part_file, plain_path, redacted, remote, remove_db_file};
use crate::*;
use plan::multi::{self, DistSpec, FragmentEnd, ServerSink, ShareSource, SinkMode};
use plan::scaleout::QuackAuth;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// A node the servers ran as part of a fragment: what its row on the canvas
/// says, and whether a relation of its own was made here to count and preview.
#[derive(Debug, Clone)]
pub(crate) struct OnServers {
    pub note: String,
    pub rows: Option<u64>,
    pub relation: bool,
}

/// What a run of a fragment leaves for the executor: the source's note, and
/// what every other node it covered reports.
pub(crate) struct Distributed {
    pub note: String,
    /// Empty when the source was read here instead.
    pub covered: HashMap<String, OnServers>,
}

/// Why a fragment runs here: the servers could not take it.
struct Decline(String);

/// Where a share ran, how long it took, and the servers that failed it first.
struct Ran {
    server: String,
    took: Duration,
    failed: Vec<String>,
    /// Rows a server-written sink's part holds.
    written: u64,
}

impl DuckdbEngine {
    /// Run a fragment on the servers, or its source alone here. `sql` is the
    /// source stage's own SQL, as the executor would have run it.
    pub(crate) fn run_distributed(
        &self,
        db: &Path,
        spec: &DistSpec,
        sql: &str,
    ) -> Result<Distributed, EngineError> {
        let auth = spec.config.auth.clone();
        match self.distributed(db, spec).map_err(|e| redacted(e, &auth))? {
            Ok(done) => Ok(done),
            Err(Decline(why)) => {
                match &spec.local {
                    None => self.run(Some(db), sql, false)?,
                    Some(s) => self.run_attach_parquet_source(db, s)?,
                };
                Ok(Distributed {
                    note: format!("multi-server: read here, {why}"),
                    covered: HashMap::new(),
                })
            }
        }
    }

    fn distributed(
        &self,
        db: &Path,
        spec: &DistSpec,
    ) -> Result<Result<Distributed, Decline>, EngineError> {
        let auth = &spec.config.auth;
        // A server is reached through DuckDB, not through Duckle's HTTP agent,
        // so the domain policy is asked here as it is for that agent.
        for s in &spec.config.servers {
            policy::outbound_host_allowed(&plan::scaleout::quack_host(s))
                .map_err(EngineError::Query)?;
        }
        // The processes below load quack at once; where it is not installed
        // yet, each would download it into the same file (see scaleout.rs).
        self.run(
            None,
            &policy::duckdb_extension_prelude("quack", false),
            false,
        )?;
        let (live, version, down) = self.live_servers(auth, &spec.config.servers);
        if live.is_empty() {
            return Ok(Err(Decline(format!(
                "no server answered: {}",
                down.join("; ")
            ))));
        }
        // The number of shares is the number of servers listed, so a sink's
        // parts keep their names from one run to the next.
        let n = spec.config.servers.len();
        let shares = match &spec.source {
            ShareSource::Files(f) => match self.file_shares(auth, &live[0], f, n)? {
                Ok(s) => s,
                Err(d) => return Ok(Err(d)),
            },
            ShareSource::Ranges(r) => match self.range_shares(auth, &live, r, n)? {
                Ok(s) => s,
                Err(d) => return Ok(Err(d)),
            },
        };
        let prepare = match &spec.source {
            ShareSource::Ranges(r) => r.prepare.clone(),
            ShareSource::Files(_) => String::new(),
        };
        let started = Instant::now();
        let (ran, end_note, end_rows, relation) = match &spec.end {
            FragmentEnd::Sink(sink) => {
                if let Err(d) = self.sink_ready(auth, &live[0], sink, n)? {
                    // The folder holds something these parts would leave stale:
                    // nothing is written, and the run says what to do.
                    return Err(EngineError::Query(format!("{}: {}", spec.end_id, d.0)));
                }
                let parts = part_names(sink, n);
                let ran = self.share_copies(spec, &live, &shares, &parts, &prepare)?;
                let rows: u64 = ran.iter().map(|r| r.written).sum();
                (
                    ran,
                    format!("{} part(s) in {}", parts.len(), sink.folder),
                    Some(rows),
                    false,
                )
            }
            _ => {
                let ran = self.share_rows(db, spec, &live, &shares, &prepare)?;
                (ran, "combined here".to_string(), None, true)
            }
        };
        let took = started.elapsed();
        let slowest = ran
            .iter()
            .max_by_key(|r| r.took)
            .map(|r| {
                format!(
                    "; slowest share {:.1} s on {}",
                    r.took.as_secs_f64(),
                    r.server
                )
            })
            .unwrap_or_default();
        let moved: Vec<String> = ran
            .iter()
            .enumerate()
            .filter(|(_, r)| !r.failed.is_empty())
            .map(|(i, r)| {
                format!(
                    "share {} ran on {} after {}",
                    i + 1,
                    r.server,
                    r.failed.join("; ")
                )
            })
            .collect();
        let moved = if moved.is_empty() {
            String::new()
        } else {
            format!("; {}", moved.join("; "))
        };
        let missing = if down.is_empty() {
            String::new()
        } else {
            format!("; not used: {}", down.join("; "))
        };
        let how = match &spec.source {
            ShareSource::Files(_) => "by file",
            ShareSource::Ranges(_) => "by key range",
        };
        let note = format!(
            "multi-server: {} share(s) split {how} over {} server(s) (DuckDB {version}) in {:.1} s, {end_note}{slowest}{moved}{missing}",
            shares.len(),
            live.len(),
            took.as_secs_f64()
        );
        let covered = spec.covered();
        let mut done = HashMap::new();
        for id in covered.iter().skip(1) {
            let at_end = *id == spec.end_id;
            done.insert(
                id.clone(),
                OnServers {
                    note: if at_end {
                        note.clone()
                    } else {
                        format!("multi-server: ran on the servers with {}", spec.end_id)
                    },
                    rows: if at_end { end_rows } else { None },
                    relation: at_end && relation,
                },
            );
        }
        Ok(Ok(Distributed {
            note,
            covered: done,
        }))
    }

    /// The servers that answer on this engine's release line, this engine's
    /// version, and what is wrong with the rest.
    fn live_servers(
        &self,
        auth: &QuackAuth,
        servers: &[String],
    ) -> (Vec<String>, String, Vec<String>) {
        let answers = self.on_each(servers, |engine, server| {
            let sql = format!(
                "SELECT version() AS local, v AS remote FROM {};",
                remote(auth, server, "SELECT version() AS v")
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
        let (mut live, mut down, mut version) = (Vec::new(), Vec::new(), String::new());
        for (server, answer) in servers.iter().zip(answers) {
            match answer {
                Ok((mine, theirs)) => {
                    version = mine.clone();
                    match crate::scaleout::release_mismatch(server, &mine, &theirs) {
                        Some(why) => down.push(why),
                        None => live.push(server.clone()),
                    }
                }
                Err(e) => down.push(format!(
                    "{server} did not answer: {}",
                    first_line(&e.to_string())
                )),
            }
        }
        (live, version, down)
    }

    /// Each share's source SELECT, the files dealt out in name order.
    fn file_shares(
        &self,
        auth: &QuackAuth,
        server: &str,
        f: &multi::FileShares,
        n: usize,
    ) -> Result<Result<Vec<String>, Decline>, EngineError> {
        let pattern = sql_escape(&f.pattern);
        let glob = format!("SELECT file FROM glob('{pattern}')");
        let listed = self.run_rows(
            None,
            &format!(
                "SELECT list(file ORDER BY file) AS files FROM {};",
                remote(auth, server, &glob)
            ),
        );
        let files = match listed {
            Ok(rows) => string_list(rows.first().and_then(|r| r.get("files"))),
            Err(EngineError::Cancelled) => return Err(EngineError::Cancelled),
            Err(e) => {
                return Ok(Err(Decline(format!(
                    "{server} could not list {}: {}",
                    f.pattern,
                    first_line(&e.to_string())
                ))))
            }
        };
        if files.is_empty() {
            return Ok(Err(Decline(format!(
                "{server} sees no file matching {}",
                f.pattern
            ))));
        }
        if f.local {
            // A path on a disk: the servers must see the same files as this
            // machine, or the answer would depend on which machine read them.
            let sizes = format!("SELECT list(filename || ':' || size ORDER BY filename) AS files FROM read_blob('{pattern}')");
            let here = self
                .run_rows(None, &format!("{sizes};"))
                .ok()
                .map(|r| string_list(r.first().and_then(|r| r.get("files"))));
            let there = self
                .run_rows(
                    None,
                    &format!("SELECT * FROM {};", remote(auth, server, &sizes)),
                )
                .ok()
                .map(|r| string_list(r.first().and_then(|r| r.get("files"))));
            if here.is_none() || here != there {
                return Ok(Err(Decline(format!(
                    "the servers do not see the same files as this machine at {}; put them on storage both \
                     reach (object storage, or a share mounted at the same path)",
                    f.pattern
                ))));
            }
        }
        let columns = if f.sniffs {
            let reader = f
                .reader
                .replacen("\u{1}DUCKLE_SHARE\u{1}", &format!("'{pattern}'"), 1);
            let describe = format!("DESCRIBE SELECT * FROM {reader}");
            let rows = self.run_rows(
                None,
                &format!(
                    "SELECT column_name, column_type FROM {};",
                    remote(auth, server, &describe)
                ),
            )?;
            rows.iter()
                .filter_map(|r| {
                    let c = r.get("column_name")?.as_str()?;
                    let t = r.get("column_type")?.as_str()?;
                    Some((c.to_string(), t.to_string()))
                })
                .collect()
        } else {
            Vec::new()
        };
        // Share i takes file i, i + n, ...; a share with no file reads the
        // first file and keeps none of it, so its part still has the columns.
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let mine: Vec<String> = files.iter().skip(i).step_by(n).cloned().collect();
            let select = if mine.is_empty() {
                let one = f.select.replacen(
                    "\u{1}DUCKLE_SHARE\u{1}",
                    &multi::files_arg(&files[..1], &columns),
                    1,
                );
                format!("SELECT * FROM ({one}) LIMIT 0")
            } else {
                f.select.replacen(
                    "\u{1}DUCKLE_SHARE\u{1}",
                    &multi::files_arg(&mine, &columns),
                    1,
                )
            };
            out.push(select);
        }
        Ok(Ok(out))
    }

    /// Each share's source SELECT over its key range. The bounds are read here,
    /// with this run's own connection; each server attaches the database first.
    fn range_shares(
        &self,
        auth: &QuackAuth,
        live: &[String],
        r: &multi::RangeShares,
        n: usize,
    ) -> Result<Result<Vec<String>, Decline>, EngineError> {
        if let Some(file) = &r.local_file {
            let size = format!(
                "SELECT list(size) AS s FROM read_blob('{}')",
                sql_escape(file)
            );
            let here = self.run_rows(None, &format!("{size};")).ok();
            let there = self
                .run_rows(
                    None,
                    &format!("SELECT * FROM {};", remote(auth, &live[0], &size)),
                )
                .ok();
            if here.is_none() || here != there {
                return Ok(Err(Decline(format!(
                    "the servers do not see the same file as this machine at {file}"
                ))));
            }
        }
        // Every server opens the database once, one after another: a server
        // that cannot is named, and none of them races another to install
        // the database's extension.
        if !r.prepare.is_empty() {
            for server in live {
                let check = format!("{} SELECT 1 AS ok", r.prepare);
                if let Err(e) = self.run_rows(
                    None,
                    &format!("SELECT * FROM {};", remote(auth, server, &check)),
                ) {
                    if matches!(e, EngineError::Cancelled) {
                        return Err(e);
                    }
                    return Ok(Err(Decline(format!(
                        "{server} could not open the database ({}); each server needs its password \
                         itself (PGPASSWORD or MYSQL_PWD where quack-serve starts, ~/.pgpass, or a \
                         secret its --init creates)",
                        first_line(&e.to_string())
                    ))));
                }
            }
        }
        let rows = self.run_rows(None, &r.bounds)?;
        let int = |k: &str| -> Result<Option<i64>, String> {
            match rows.first().and_then(|row| row.get(k)) {
                None | Some(JsonValue::Null) => Ok(None),
                Some(JsonValue::Number(v)) => v.as_i64().map(Some).ok_or_else(|| v.to_string()),
                Some(JsonValue::String(s)) => {
                    s.trim().parse::<i64>().map(Some).map_err(|_| s.clone())
                }
                Some(other) => Err(other.to_string()),
            }
        };
        let (lo, hi) = match (int("lo"), int("hi")) {
            (Ok(lo), Ok(hi)) => (lo, hi),
            (Err(v), _) | (_, Err(v)) => {
                return Ok(Err(Decline(format!(
                    "its split column {} holds {v}, not a whole number; name an integer column",
                    r.key
                ))))
            }
        };
        let out = (0..n)
            .map(|i| {
                let predicate = match (lo, hi) {
                    (Some(lo), Some(hi)) => multi::range_predicate(&r.key, lo, hi, i, n),
                    // No key at all: the whole table, NULL keys included, is
                    // the first share's.
                    _ if i == 0 => "TRUE".to_string(),
                    _ => "FALSE".to_string(),
                };
                multi::range_read(r, &predicate)
            })
            .collect();
        Ok(Ok(out))
    }

    /// Every share's rows (or partial aggregates) fetched at once into DuckDB
    /// files of their own, then combined into the fragment's last relation.
    fn share_rows(
        &self,
        db: &Path,
        spec: &DistSpec,
        live: &[String],
        shares: &[String],
        prepare: &str,
    ) -> Result<Vec<Ran>, EngineError> {
        let partials: Vec<PathBuf> = (0..shares.len())
            .map(|i| part_file(db, i, &spec.end_id))
            .collect();
        let fetched = self.on_shares(live, shares.len(), |engine, i, server| {
            let query = format!("{prepare} {}", spec.share_query(&shares[i]));
            let keep = format!(
                "ATTACH '{}' AS duckle_share; CREATE TABLE duckle_share.share AS SELECT * FROM {}; DETACH duckle_share;",
                sql_escape(&plain_path(&partials[i])),
                remote(&spec.config.auth, server, query.trim())
            );
            // A failed attempt leaves at most an empty file: CREATE TABLE AS is
            // rolled back whole, so the next attempt creates it cleanly.
            remove_db_file(&partials[i]);
            engine.run(None, &keep, false).map(|_| 0)
        });
        let finished = fetched.and_then(|ran| {
            let mut sql = String::new();
            for (i, p) in partials.iter().enumerate() {
                sql.push_str(&format!(
                    "ATTACH '{}' AS duckle_multi_part{i} (READ_ONLY); ",
                    sql_escape(&plain_path(p))
                ));
            }
            // BY NAME: shares are separate reads, and one that matched no rows
            // of a column cannot be relied on to give it the same type.
            let from = format!(
                "({})",
                (0..partials.len())
                    .map(|i| format!("SELECT * FROM duckle_multi_part{i}.share"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL BY NAME ")
            );
            sql.push_str(&format!(
                "CREATE OR REPLACE TABLE {} AS {}; ",
                plan::quote_ident(&spec.end_id),
                spec.final_query(&from)
            ));
            for i in 0..partials.len() {
                sql.push_str(&format!("DETACH duckle_multi_part{i}; "));
            }
            self.run(Some(db), &sql, false).map(|_| ran)
        });
        for p in &partials {
            remove_db_file(p);
        }
        finished
    }

    /// Whether the sink's folder can take this run's parts, asked on a server:
    /// the servers write it, so theirs is the view that counts.
    fn sink_ready(
        &self,
        auth: &QuackAuth,
        server: &str,
        sink: &ServerSink,
        n: usize,
    ) -> Result<Result<(), Decline>, EngineError> {
        let folder = sink.folder.trim_end_matches(['/', '\\']);
        if !folder.contains("://") {
            let p = std::path::Path::new(folder);
            if p.is_file() {
                return Ok(Err(Decline(format!(
                    "{folder} is a file (from a single-server run); multi-server writes a folder of parts \
                     there, so move or remove the file first"
                ))));
            }
            // On a share both reach, made here; a server-local disk needs it
            // made on each server, which the write's error then says.
            let _ = std::fs::create_dir_all(p);
        }
        let list = |pattern: &str| -> Result<Vec<String>, EngineError> {
            let glob = format!("SELECT file FROM glob('{}')", sql_escape(pattern));
            let rows = self.run_rows(
                None,
                &format!(
                    "SELECT list(file ORDER BY file) AS files FROM {};",
                    remote(auth, server, &glob)
                ),
            )?;
            Ok(string_list(rows.first().and_then(|r| r.get("files"))))
        };
        if folder.contains("://") && !list(folder)?.is_empty() {
            return Ok(Err(Decline(format!(
                "{folder} is a file (from a single-server run); multi-server writes a folder of parts \
                 there, so move or remove it first"
            ))));
        }
        let existing = list(&format!("{folder}/*"))?;
        let stale: Vec<String> = match sink.mode {
            SinkMode::Append => Vec::new(),
            SinkMode::ErrorIfExists => existing,
            SinkMode::Overwrite => {
                let ours: Vec<String> = part_names(sink, n)
                    .iter()
                    .map(|p| file_name(p).to_string())
                    .collect();
                existing
                    .into_iter()
                    .filter(|f| !ours.iter().any(|o| o == file_name(f)))
                    .collect()
            }
        };
        if stale.is_empty() {
            return Ok(Ok(()));
        }
        let shown: Vec<&str> = stale.iter().take(5).map(String::as_str).collect();
        let more = if stale.len() > 5 {
            format!(" and {} more", stale.len() - 5)
        } else {
            String::new()
        };
        let why = match sink.mode {
            SinkMode::ErrorIfExists => "the write mode is Error if exists",
            _ => {
                "this run would overwrite only its own parts and leave these, and Duckle cannot delete files \
                 in object storage; remove them, or set the write mode to Append"
            }
        };
        Ok(Err(Decline(format!(
            "{folder} already holds {}{more}: {why}",
            shown.join(", ")
        ))))
    }

    /// Every share's part of a server-written sink, written at once.
    fn share_copies(
        &self,
        spec: &DistSpec,
        live: &[String],
        shares: &[String],
        parts: &[String],
        prepare: &str,
    ) -> Result<Vec<Ran>, EngineError> {
        self.on_shares(live, shares.len(), |engine, i, server| {
            let copy = spec.share_copy(&shares[i], &parts[i]).unwrap_or_default();
            let sql = format!(
                "SELECT * FROM {};",
                remote(
                    &spec.config.auth,
                    server,
                    format!("{prepare} {copy}").trim()
                )
            );
            let rows = engine.run_rows(None, &sql)?;
            let count = rows
                .first()
                .and_then(|r| r.get("Count"))
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                })
                .unwrap_or(0);
            Ok(count)
        })
    }

    /// `f` for every share at once, each in its own process; a share whose
    /// server fails goes to the next server until each has been tried. A share
    /// only reads, or writes a part of its own, so sending it again is safe.
    fn on_shares(
        &self,
        live: &[String],
        shares: usize,
        f: impl Fn(&DuckdbEngine, usize, &str) -> Result<u64, EngineError> + Sync,
    ) -> Result<Vec<Ran>, EngineError> {
        let jobs: Vec<usize> = (0..shares).collect();
        let results = self.on_each(&jobs, |engine, &i| {
            let mut failed = Vec::new();
            for k in 0..live.len() {
                let server = &live[(i + k) % live.len()];
                let started = Instant::now();
                match f(engine, i, server) {
                    Ok(written) => {
                        return Ok(Ran {
                            server: server.clone(),
                            took: started.elapsed(),
                            failed,
                            written,
                        })
                    }
                    Err(EngineError::Cancelled) => return Err(EngineError::Cancelled),
                    Err(e) => {
                        failed.push(format!("{server} failed: {}", first_line(&e.to_string())))
                    }
                }
            }
            Err(EngineError::Query(format!(
                "multi-server: share {} of {shares} failed on every server: {}",
                i + 1,
                failed.join("; ")
            )))
        });
        results.into_iter().collect()
    }
}

/// The part each share writes: the same names every run in Overwrite, so a
/// run replaces the last; new names every run in Append.
fn part_names(sink: &ServerSink, n: usize) -> Vec<String> {
    let folder = sink.folder.trim_end_matches(['/', '\\']);
    let run = match sink.mode {
        SinkMode::Append => format!("{}-", now_nanos()),
        _ => String::new(),
    };
    (0..n)
        .map(|i| format!("{folder}/part-{run}{i}.{}", sink.ext))
        .collect()
}

fn file_name(p: &str) -> &str {
    p.rsplit(['/', '\\']).next().unwrap_or(p)
}

fn string_list(v: Option<&JsonValue>) -> Vec<String> {
    v.and_then(JsonValue::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|f| f.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sink(mode: SinkMode) -> ServerSink {
        ServerSink {
            folder: "s3://b/out/orders.parquet/".into(),
            ext: "parquet".into(),
            options: "(FORMAT PARQUET)".into(),
            mode,
        }
    }

    #[test]
    fn overwrite_parts_keep_their_names_and_append_parts_never_repeat() {
        assert_eq!(
            part_names(&sink(SinkMode::Overwrite), 2),
            vec![
                "s3://b/out/orders.parquet/part-0.parquet",
                "s3://b/out/orders.parquet/part-1.parquet"
            ]
        );
        let a = part_names(&sink(SinkMode::Append), 1);
        std::thread::sleep(Duration::from_millis(2));
        let b = part_names(&sink(SinkMode::Append), 1);
        assert_ne!(a, b);
        assert!(
            a[0].starts_with("s3://b/out/orders.parquet/part-") && a[0].ends_with("-0.parquet"),
            "{a:?}"
        );
    }
}
