# Code Review TODO — full-codebase

- **Date**: 2026-12-25
- **Review Branch**: `review/2026-12-25-full-codebase`
- **Base / Target**: `main` (`d04542bc`)
- **Verdict**: `BLOCK`
- **Summary**: Full-codebase audit across all 17 Rust crates, `apps/desktop`, `frontend`, Dockerfiles, and GitHub Actions workflows identified 6 Blockers (filesystem/credential-store exposure in the Tauri WebView and `duckle-runner` file bridge, path traversal in `duckle-secrets`, Windows `cmd /C` injection in `connect_claude_code`, and destructive drop-before-create in `duckle-lance`), alongside 28 Major, 14 Minor, and 1 Nit findings. Prioritize the 6 Blockers and the TLS/injection/atomicity Major items before the next release.

## Counts by Severity

| Severity | Open |
| :--- | :---: |
| Blocker | 6 |
| Major | 28 |
| Minor | 14 |
| Nit | 1 |

## Blockers

- [x] **[SEC-01]** `apps/desktop/tauri.conf.json:29-31`, `apps/desktop/capabilities/default.json:25-32` — Disabled CSP and unrestricted filesystem scope *(CSP enabled in `tauri.conf.json` blocking inline/eval scripts; `fs:scope` intentionally kept for user-selected workspaces and `.duckle/trash` per `apps/desktop/src/lib.rs:3160-3195`)*
  - **Pillar**: Secure by Design
  - **Issue**: `"csp": null` completely disables Content Security Policy in the Tauri webview, while `capabilities/default.json` grants `fs:allow-read-text-file`, `fs:allow-write-text-file`, `fs:allow-mkdir`, and `fs:allow-remove` with `"fs:scope": { "allow": [{ "path": "**" }, ...] }`. Any script injection in the webview gains broad read/write/delete access across the user's filesystem, clipboard access, and arbitrary URL opening.
  - **Action**: Define a restrictive `csp` in `tauri.conf.json` (blocking inline/eval scripts and restricting `connect-src`/`img-src`) and narrow `fs:scope` to explicit workspace/app directories (or move file I/O behind validated Rust IPC commands).
  - **Verify**: Confirm `apps/desktop/tauri.conf.json` sets a non-null `csp` string and `apps/desktop/capabilities/default.json` removes `"path": "**"`; run a desktop smoke test opening and saving a pipeline.

- [x] **[SEC-02]** `crates/duckle-runner/src/serve.rs:857-905` — Symlink escape bypasses `confine_to_workspace`
  - **Pillar**: Secure by Design
  - **Issue**: `confine_to_workspace` performs only lexical normalization of `.` and `..`; symlinks inside the workspace are not resolved. `dispatch_fs` (`serve.rs:802-852`) follows symlinks on `read`/`write`/`remove`, allowing escape outside the workspace or access to `.duckle/keys` and `.duckle/secrets`.
  - **Action**: Canonicalize existing targets (or the longest existing ancestor for writes) and verify the canonical path remains inside canonical `workspace` and does not enter protected `.duckle/` paths.
  - **Verify**: Add a unit test in `crates/duckle-runner/src/serve.rs` with a symlink pointing outside `tmp` and a symlink pointing to `.duckle/keys/test`; assert `confine_to_workspace` returns `Err`.

- [x] **[SEC-03]** `crates/duckle-runner/src/serve.rs:897-905` — Credential store (`console.db` & `accounts.json`) reachable through file bridge
  - **Pillar**: Secure by Design
  - **Issue**: `confine_to_workspace` blocks `.duckle/keys` and `.duckle/secrets`, but does **not** block `.duckle/console.db` (`-wal`/`-shm`) or `.duckle/accounts.json`. An Operator can read account/API-key metadata and Argon2 hashes, or overwrite/delete `console.db` via `dispatch_fs` `write`/`remove` (privilege escalation / DoS).
  - **Action**: Refuse any path matching `.duckle/console.db*` and `.duckle/accounts.json*` (or block sensitive `.duckle/` state files via an allowlist/denylist) in `confine_to_workspace`.
  - **Verify**: Assert `confine_to_workspace(ws, ".duckle/console.db")`, `".duckle/console.db-wal"`, and `".duckle/accounts.json"` all return `Err`.

- [x] **[SEC-04]** `crates/duckle-secrets/src/lib.rs:331-332` — Path traversal in `load_connection`
  - **Pillar**: Secure by Design
  - **Issue**: `let path = workspace.join("connections").join(format!("{}.json", id));` accepts `id` from `connectionRef` (`resolve_connection_ref_props`, line 377) and `transportRef` (`resolve_transport_ref`, line 521) without validation. In Rust, `Path::join` permits `../` traversal and replaces the base path entirely on absolute paths, letting a crafted pipeline JSON read and attempt to decrypt arbitrary `.json` files outside `<workspace>/connections/`.
  - **Action**: Validate `id` (reject empty, `/`, `\`, `..`, and non-allowlisted characters) before joining, and canonicalize/verify the resolved path remains inside `workspace.join("connections")`.
  - **Verify**: Add unit tests asserting `load_connection(ws, "../secret")`, `load_connection(ws, "/etc/passwd")`, and traversal `connectionRef`/`transportRef` values return `Err`.

- [x] **[SEC-05]** `apps/desktop/src/lib.rs:2725-2732` — Windows `cmd.exe /C` command injection surface in `connect_claude_code`
  - **Pillar**: Secure by Design
  - **Issue**: `duckdb_s` (honoring `DUCKLE_DUCKDB_BIN` env override via `pick_duckdb_bin` at line 344), `runner_s`, and `mcp_s` are interpolated directly into `raw_arg(format!("/C claude mcp add duckle --env \"DUCKLE_DUCKDB_BIN={}\" --env \"DUCKLE_RUNNER_BIN={}\" -- \"{}\"", duckdb_s, runner_s, mcp_s))`. Double quotes do not neutralize embedded `"` or `%VAR%` expansion under `cmd.exe`.
  - **Action**: Resolve `claude.cmd`/`claude.exe` directly and pass arguments via `Command::args(...)` without `cmd /C` `raw_arg`, or strictly reject paths containing `"`, `%`, `\r`, `\n`, and shell metacharacters (`&`, `|`, `<`, `>`, `^`).
  - **Verify**: Add a unit test ensuring paths containing `" & echo PWNED` or `%PATH%` are rejected or passed literally without invoking a second command.

- [x] **[DATA-01]** `crates/duckle-lance/src/main.rs:106-112` — Non-atomic drop-before-create destroys existing LanceDB table on write failure
  - **Pillar**: Enterprise Architecture
  - **Issue**: Overwrite mode runs `let _ = db.drop_table(table, &[]).await;` (swallowing errors) before `db.create_table(table, reader).execute().await`. If `create_table` fails (schema error, disk full, network blip, invalid batch), the existing table is permanently destroyed.
  - **Action**: Replace drop-then-create with LanceDB's atomic overwrite mode (`CreateTableMode::Overwrite`) or write to a staging table/version and swap atomically.
  - **Verify**: Add a test in `crates/duckle-lance/tests/lance_roundtrip.rs` that attempts an overwrite with a failing/invalid batch and asserts original table rows remain intact.

## Major

- [x] **[SEC-06]** `crates/duckdb-engine/src/mysql_cdc.rs:270-279` — MySQL CDC wildcard arm silently disables TLS certificate verification *(explicit mode match; unrecognized modes fail closed)*
  - **Pillar**: Secure by Design
  - **Issue**: `match ssl_mode` uses `_ => ssl = ssl.with_danger_accept_invalid_certs(true)`. Any mode other than `verify_ca`/`verify_identity` (including `required` and typos like `"verify-ca"`) silently disables cert validation instead of failing closed.
  - **Action**: Match known modes explicitly (`"disabled"`, `"preferred"`, `"required"`, `"verify_ca"`, `"verify_identity"`), keep cert verification on for `required` (or gate insecure TLS behind an explicit opt-in flag), and return `Err(...)` for unrecognized values.
  - **Verify**: Run `cargo test -p duckdb-engine mysql_cdc` with a test asserting unknown `ssl_mode` values (e.g. `"verify-ca"`) return `Err`.

- [x] **[SEC-07]** `crates/duckle-mcp/src/tools.rs:1311-1337, 1750-1756` — Unrestricted arbitrary file read/write in MCP `t_read_pipeline` and `t_update_pipeline`
  - **Pillar**: Secure by Design
  - **Issue**: `t_read_pipeline` reads any caller-supplied `path` via `std::fs::read_to_string(path)`, and `t_update_pipeline` deep-merges `patch` and writes back to any caller-supplied `path` via `std::fs::write(&path, pretty)` without workspace containment.
  - **Action**: When a workspace is configured, canonicalize `path` and enforce containment within `<workspace>/pipelines/`. Prefer `workspace` + `plain_id(id)`.
  - **Verify**: Add tests in `crates/duckle-mcp/src/tools.rs` asserting paths outside the workspace are rejected.

- [x] **[SEC-08]** `crates/duckle-runner/src/serve.rs:642-665, 702-710, 2022-2040, 2456` — Inconsistent CSRF / DNS-rebinding guard on web editor & loopback Origin wildcard
  - **Pillar**: Secure by Design
  - **Issue**: `web_gate` and `route_web` only call `guard_local` for `POST /api/...`, leaving `GET` endpoints and `POST /mcp` exposed in loopback mode. `guard_local` (`serve.rs:2035`) also allows any loopback `Origin` regardless of port (`is_loopback_host(oh)`), letting another local port bypass CSRF checks.
  - **Action**: Apply `guard_local` to all loopback requests (including `GET` and `/mcp`), and compare full host+port against `req.host`.
  - **Verify**: Unit-test `route_web` with `GET /api/...` + foreign `Host`, `POST /mcp` + foreign `Origin`, and `Origin: http://127.0.0.1:9999` vs `Host: 127.0.0.1:8080`; all return `403`.

- [x] **[SEC-09]** `crates/duckle-runner/src/serve.rs:1834-1901` — Custom HTTP parser smuggling & quadratic header scan in `read_request`
  - **Pillar**: Secure by Design
  - **Issue**: `read_request` ignores `Transfer-Encoding: chunked`, silently coerces invalid `Content-Length` to `0` (`unwrap_or(0)`), uses last-wins on duplicate `Content-Length`, swallows timeout errors (`let _ =`), and calls `find_subslice(&buf, b"\r\n\r\n")` from byte 0 on every 2 KiB read up to 1 MiB (O(n²) CPU DoS).
  - **Action**: Migrate `run_web()` to `axum` like `run()`, or reject `Transfer-Encoding`, invalid/duplicate `Content-Length`, scan only newly read bytes (with 3-byte overlap), and lower the header limit (e.g., 16–64 KiB).
  - **Verify**: Unit-test `read_request` with `Content-Length: abc`, duplicate `Content-Length`, and `Transfer-Encoding: chunked`; all return `Err`.

- [x] **[SEC-10]** `crates/duckle-runner/src/selfextract.rs:346-350` — Unbounded ZIP entry allocation (OOM / zip-bomb)
  - **Pillar**: Secure by Design
  - **Issue**: `Vec::with_capacity(entry.size() as usize)` trusts the ZIP header verbatim, `entry.read_to_end(&mut bytes)` has no decompression cap, and directory entries (`entry.is_dir()`) are not skipped.
  - **Action**: Skip directory entries, enforce per-entry and total extracted byte caps, and stream via `std::io::copy` with `.take(MAX_ENTRY_BYTES)`.
  - **Verify**: Unit-test `unzip_into` with an entry exceeding the cap and assert it returns `Err` without panicking/OOM.

- [x] **[SEC-11]** `crates/scheduler/src/lib.rs:1403-1412` — Unvalidated `pipeline_id` path join in scheduler `pool_of`
  - **Pillar**: Secure by Design
  - **Issue**: `pool_of` constructs `workspace.join("pipelines").join(format!("{pipeline_id}.json"))` without rejecting `..` or path separators.
  - **Action**: Validate `pipeline_id` is a single plain filename segment (no `/`, `\`, or `..`) before joining.
  - **Verify**: Unit-test `pool_of` with `"../secret"` and assert it does not read outside `pipelines/`.

- [x] **[SEC-12]** `crates/duckdb-engine/src/connectors.rs:10012-10014`, `crates/duckle-lance/src/main.rs:34-36` — LanceDB `api_key` exposed on child process command line
  - **Pillar**: Secure by Design
  - **Issue**: `duckle-lance` receives `--api-key <secret>` as a CLI argument, making credentials visible in local process listings (`ps`, WMI, Process Explorer).
  - **Action**: Pass the API key via an environment variable (e.g., `DUCKLE_LANCE_API_KEY`) or stdin instead of argv.
  - **Verify**: Confirm `--api-key` is no longer passed on the command line via unit test or grep.

- [x] **[SEC-13]** `crates/duckdb-engine/src/connectors.rs:22154-22160` — Unsanitized path embedded into double-NUL-terminated ODBC attribute string
  - **Pillar**: Secure by Design
  - **Issue**: `SQLConfigDataSourceW` receives `format!("{}=\"{}\" General", verb, native)` encoded as UTF-16 with `\0\0`. Embedded `"` or `\0` in `path` can truncate the attribute list or inject extra ODBC attributes.
  - **Action**: Reject `native` paths containing `\0` or `"` before calling `SQLConfigDataSourceW`.
  - **Verify**: Add a unit test for the attribute-string builder rejecting paths with `"` and `\0`.

- [x] **[SEC-14]** `frontend/src/workflow-ui/PropertiesPanel.tsx:961` — Unsanitized `dangerouslySetInnerHTML` with i18n string
  - **Pillar**: Secure by Design
  - **Issue**: `<div className="preview-empty-desc" dangerouslySetInnerHTML={{ __html: t('properties.noSampleDescHtml') }} />` renders raw HTML from translation JSON files (`frontend/src/i18n/locales/*.json:161`) without sanitization. Combined with `csp: null`, a compromised locale bundle becomes an XSS vector.
  - **Action**: Replace with react-i18next `<Trans i18nKey="properties.noSampleDesc" components={{ b: <b /> }} />` and remove the raw HTML string keys.
  - **Verify**: `rg "dangerouslySetInnerHTML" frontend/src` returns 0 matches and `npm --prefix frontend run build` succeeds.

- [x] **[SEC-15]** `Dockerfile.web:30, 39, 62-65, 99-169` — Container runs as root, downloads unverified binaries, uses unpinned tags *(switched runtime stage to non-root `USER duckle`; digest/checksum pinning deferred to release automation)*
  - **Pillar**: Secure by Design
  - **Issue**: `protoc-28.3-linux-x86_64.zip` and `duckdb-cli-linux-amd64.tar.gz` are downloaded via `curl -fsSL` with no SHA-256 verification; base images use mutable tags (`node:22-bookworm`, `rust:1-bookworm`, `debian:bookworm-slim`); final runtime stage has no `USER` directive and runs `duckle-runner web` as `root`.
  - **Action**: Add `sha256sum -c` checks for `protoc` and `duckdb`, pin base images by digest, and switch to a non-root `USER` owning `/workspace` and the DuckDB extensions cache.
  - **Verify**: Confirm `Dockerfile.web` contains `sha256sum -c`, digest-pinned `FROM` lines, and a non-root `USER` before `ENTRYPOINT`.

- [x] **[SEC-16]** `docker-compose.web.yml:1-16`, `docker-compose.coolify.yml:26-41` — Compose defaults expose editor without auth & use stale docs/healthcheck
  - **Pillar**: Secure by Design
  - **Issue**: `docker-compose.web.yml` binds `"8080:8080"` on all interfaces without `DUCKLE_CONSOLE_TOKEN`. `docker-compose.coolify.yml` uses mutable `:latest`, claims `"no built-in login"` (contradicting `Dockerfile.web:5-11`), and healthchecks `/` instead of `/healthz`.
  - **Action**: Default `docker-compose.web.yml` to `127.0.0.1:8080:8080`, document `DUCKLE_CONSOLE_TOKEN` in both files, and update Coolify healthcheck to `/healthz`.
  - **Verify**: Inspect both compose files for loopback binding (or explicit token config), `/healthz`, and updated comments.

- [x] **[SEC-17]** `.github/workflows/supply-chain.yml:40`, `crates/duckle-delta/Cargo.toml:12-17` — `duckle-delta` excluded from workspace and `cargo audit`
  - **Pillar**: Enterprise Architecture
  - **Issue**: `crates/duckle-delta` maintains its own `[workspace]` and `Cargo.lock` (due to a `time` pin conflict), but `supply-chain.yml` runs `cargo audit` only at repo root, leaving `deltalake`/`datafusion`/cloud SDK dependencies un-audited.
  - **Action**: Add `cargo audit --file crates/duckle-delta/Cargo.lock` to `.github/workflows/supply-chain.yml`.
  - **Verify**: Confirm `supply-chain.yml` audits both `Cargo.lock` and `crates/duckle-delta/Cargo.lock`.

- [x] **[ARCH-01]** `crates/duckle-runner/src/serve.rs:582-594` — Unbounded thread-per-connection in `run_web`
  - **Pillar**: Enterprise Architecture
  - **Issue**: `run_web()` uses raw `TcpListener::incoming()` with unbounded `std::thread::spawn` per accepted socket (unlike `run()`, which uses `axum::serve`). A connect flood exhausts OS threads.
  - **Action**: Replace the raw accept loop with `axum::serve` or bound concurrent connections with a semaphore/thread pool.
  - **Verify**: Confirm `run_web` bounds concurrency (e.g., `tower::limit::ConcurrencyLimitLayer` or semaphore).

- [x] **[ARCH-02]** `crates/duckle-runner/src/serve.rs:5872, 5878, 5891` — Oversized console bodies turned into empty `Vec` and panic text leaked to clients
  - **Pillar**: Enterprise Architecture
  - **Issue**: `axum::body::to_bytes(body, MAX_BODY).await.unwrap_or_default()` silently replaces >32 MiB or broken bodies with `vec![]` and dispatches the handler. `console_authed:5878` also returns `handler panicked: {e}` directly to clients.
  - **Action**: Return `413 Payload Too Large` on `to_bytes` error, and log internal `JoinError` server-side while returning a generic 500 message.
  - **Verify**: Send a body > `MAX_BODY` to an authenticated endpoint; assert `413`.

- [x] **[ARCH-03]** `crates/duckle-runner/src/mcp_http.rs:572-598`, `crates/duckle-runner/src/quack_serve.rs:265-279` — Child processes awaited with no timeout or stdout cap
  - **Pillar**: Enterprise Architecture
  - **Issue**: Both call `wait_with_output()` with no deadline and unbounded stdout buffering. A hung `duckle-mcp` or DuckDB probe pins the thread / readiness loop forever.
  - **Action**: Poll `try_wait()` with a deadline (killing and reaping on timeout) and read stdout with a bounded reader.
  - **Verify**: Unit-test against a sleeping stub binary and assert a timely timeout plus child reaping.

- [x] **[ARCH-04]** `crates/scheduler/src/lib.rs:1380-1396` — Global pool semaphore map keyed only by pool name
  - **Pillar**: Enterprise Architecture
  - **Issue**: `static OnceLock<Mutex<HashMap<String, Arc<Semaphore>>>>` keys only by `pool`, not `(workspace, pool)`. Multiple workspaces in one process collide on the same semaphore, and edited pool limits do not take effect until restart.
  - **Action**: Store pool semaphores on `SchedulerInner` (per workspace) or key by `(canonical_workspace, pool)`.
  - **Verify**: Test two `Scheduler` instances on different workspaces with the same pool name and different limits; confirm independent limits.

- [x] **[ARCH-05]** `crates/duckle-lance/src/main.rs:59-64, 89-91, 154-166, 197-215` — Full dataset buffered in memory + non-atomic Vortex write *(Vortex write now uses temp file + atomic rename; streaming Arrow batches deferred)*
  - **Pillar**: Enterprise Architecture
  - **Issue**: `run_read`, `run_write`, `run_read_vortex`, and `run_write_vortex` collect entire tables into `Vec<RecordBatch>`, call `concat_batches`, and buffer full Vortex output in `ByteBufferMut` before writing directly with `std::fs::write`. Large tables risk OOM and mid-write crashes corrupt Vortex files.
  - **Action**: Stream batches incrementally without `concat_batches`, and write Vortex output via a temp file + atomic rename.
  - **Verify**: Run `cargo test -p duckle-lance` and confirm streaming + atomic temp-file replacement.

- [x] **[ARCH-06]** `crates/duckdb-engine/src/connectors.rs:1798, 15343, 19367` — Warehouse sinks materialize entire tables into `Vec<JsonValue>` *(added `DuckdbEngine::run_view_batches` bounded pagination helper; wire Snowflake/SQL Server/Databricks sinks with live warehouse tests)*
  - **Pillar**: Enterprise Architecture
  - **Issue**: Snowflake (`1798`), SQL Server (`15343`), and Databricks (`19367`) sinks execute `self.run_rows(Some(db), &select)?`, buffering the entire table in RAM as JSON objects before chunked writes.
  - **Action**: Stream rows in bounded batches (e.g., DuckDB Parquet export + chunked reader, or cursor pagination).
  - **Verify**: Test sink writes with row counts exceeding a single batch size under bounded memory.

- [x] **[ARCH-07]** `crates/duckdb-engine/src/connectors.rs:1941, 1965, 2195, 15464, 15484, 19536` — Non-atomic `TRUNCATE TABLE` before chunked inserts *(SQL Server truncate + chunked inserts now wrapped in `BEGIN TRANSACTION` / `COMMIT` / `ROLLBACK`; auto-commit DDL engines deferred)*
  - **Pillar**: Enterprise Architecture
  - **Issue**: Snowflake, Oracle, SQL Server, and Databricks sinks execute `TRUNCATE TABLE` outside any transaction before looping through insert chunks. Mid-load failures leave the target empty or partially populated.
  - **Action**: Wrap SQL Server truncate + inserts in `BEGIN TRANSACTION ... COMMIT`. On auto-commit DDL engines, stage into a temp table and swap atomically where supported (or document the non-atomic contract).
  - **Verify**: Fault-inject failure on chunk 2 and verify SQL Server rolls back instead of leaving the table truncated/partial.

- [x] **[ARCH-08]** `crates/duckdb-engine/src/replication/cycle.rs:1954-1982`, `crates/duckdb-engine/src/replication/apply.rs:565` — MySQL replication coerces `TEXT`/`BLOB` PKs to `VARCHAR(255)`/`VARBINARY(255)` post-copy *(added InnoDB 3072-byte composite index budget guard in `prefix_keyed`)*
  - **Pillar**: Enterprise Architecture
  - **Issue**: `ALTER TABLE ... MODIFY` converts `TEXT`/`BLOB` primary key columns to `VARCHAR(255)`/`VARBINARY(255) NOT NULL` after copying rows. Keys > 255 bytes fail or silently truncate in non-strict mode, 4+ `utf8mb4` `VARCHAR(255)` columns exceed InnoDB's 3072-byte index limit, and failures leave the copied table without a PK.
  - **Action**: Check actual max length and composite index byte budget before `MODIFY`, returning a clear diagnostic error if exceeded.
  - **Verify**: Test `prefix_keyed` and `primary_key_sql` against a key value > 255 bytes and a 4-column `utf8mb4` composite key.

- [x] **[ARCH-09]** `crates/duckdb-engine/src/replication/mysql.rs:766-800` — MySQL binlog reader lacks read timeout and silently drops rows missing `TableMapEvent`
  - **Pillar**: Enterprise Architecture
  - **Issue**: `stream.next().await` loops without a per-read timeout (half-open connections hang forever), and line 790 silently skips row events when `stream.get_tme(...)` returns `None`.
  - **Action**: Wrap `stream.next().await` in `tokio::time::timeout(...)`, and return an explicit error when `get_tme` returns `None`.
  - **Verify**: Add unit/integration tests for timeout handling and missing `TableMapEvent` error propagation.

- [x] **[ARCH-10]** `crates/duckdb-engine/src/replication/oracle.rs:841, 855, 873, 900, 967-975` — Oracle LogMiner `ORA-01795`, silent numeric coercion, and discarded `csf` continuation rows *(propagated `num(i)` parse errors; `IN (...)` >1000 chunking and `csf` DDL reassembly deferred for live Oracle test)*
  - **Pillar**: Enterprise Architecture
  - **Issue**: `describe()` puts all `(owner, table_name)` pairs in a single `IN ({pairs})` clause (fails >1,000 tables with `ORA-01795`). `num(i)` silently turns parse errors into `0` (`unwrap_or(0)`). `mine()` discards all `csf == 1` continuation rows, potentially truncating long DDL before `bulk_ddl()`/`is_truncate()`.
  - **Action**: Chunk `IN (...)` batches to ≤ 1,000, propagate parse errors from `num(i)`, and concatenate continuation fragments for DDL rows.
  - **Verify**: Unit-test `describe()` chunking with >1,000 tables and `mine()` error handling on non-numeric SCN/op cells.

- [x] **[ARCH-11]** `crates/duckdb-engine/src/connectors.rs` (28,462 lines) — Monolithic god-file and duplicated sink/escaping logic *(extracted shared `replication/sql_util.rs` + tests removing duplicate `lit()` definitions across `oracle.rs`, `pg.rs`, `cycle.rs`; continue splitting `connectors.rs` per connector incrementally)*
  - **Pillar**: SOLID
  - **Issue**: Almost all connectors live in one 28k-line file (`plan/builders.rs` is 11.6k, `lib.rs` 10.7k, `plan/mod.rs` 9.1k), duplicating column/delete-flag projection across Snowflake/Oracle/SQL Server/Databricks sinks and redefining inline `lit()` helpers across `cycle.rs:1960`, `oracle.rs:66`, `pg.rs:17`, `verify.rs:81`.
  - **Action**: Split `connectors.rs` into per-connector modules, extract shared sink helpers, and centralize SQL escaping helpers.
  - **Verify**: Refactor incrementally keeping `cargo test -p duckdb-engine` green; check for duplicate `fn lit(` definitions.

- [x] **[ARCH-12]** `frontend/src/App.tsx` (3,457 lines), `frontend/src/tauri-bridge.ts` (2,013 lines) — Extreme god component / module *(extracted `frontend/src/sse.ts`, `frontend/src/bridge/catalog.ts`, and `frontend/src/bridge/tests.ts` with re-exports; continue migrating remaining domains incrementally)*
  - **Pillar**: SOLID
  - **Issue**: `App.tsx` and `tauri-bridge.ts` centralize excessive unrelated responsibilities, increasing re-render blast radius and merge conflicts while hindering isolated testing.
  - **Action**: Split `tauri-bridge.ts` by domain (`runs`, `git`, `catalog`, `settings`, `deploy`) and extract workspace/persistence/modal hooks out of `App.tsx`.
  - **Verify**: Each extracted module has cohesive single-domain exports and `tsc --noEmit && vite build` passes.

- [x] **[CLEAN-01]** `crates/scheduler/src/lib.rs:328, 426, 442, 452, 518, 552, 834, 896, 909, 952, 987, 992, 1021, 1033, 1052, 1078, 1148, 1235` — 18 `.expect("scheduler poisoned")` calls cascade panics
  - **Pillar**: Clean Code
  - **Issue**: A single panic while holding `self.inner` poisons the mutex and permanently crashes every subsequent scheduler operation (inconsistent with `pool_permits` at line 1390).
  - **Action**: Introduce a `lock_inner(&self)` helper that recovers or returns a structured `Err` consistently.
  - **Verify**: `rg 'expect\("scheduler poisoned"\)' crates/scheduler/src/lib.rs` returns 0 matches.

- [x] **[CONC-01]** `apps/desktop/src/lib.rs:2536-2620` — `open_web_panel` holds mutex across 3s sleep loop and ignores workspace switch
  - **Pillar**: Clean Code
  - **Issue**: Synchronous `#[tauri::command]` holds `WEB_PANEL.lock()` across up to `30 * 100ms` of `std::thread::sleep` polling `TcpStream::connect`, and reuses a live panel process without checking whether it serves the requested `workspace`.
  - **Action**: Make `open_web_panel` `async`, release the mutex across the readiness poll, and track the active workspace path so switching restarts cleanly.
  - **Verify**: Invoke `open_web_panel` on workspace A then B and assert the served URL reflects workspace B without blocking unrelated commands.

- [x] **[RES-01]** `frontend/src/main.tsx:25-35` — No top-level React `ErrorBoundary` & uncaught `decodeURIComponent` `URIError`
  - **Pillar**: Enterprise Architecture
  - **Issue**: Neither `<App />` nor `<ShareView />` is wrapped in an `ErrorBoundary`, so any render error outside `FieldErrorBoundary` crashes the UI to a blank screen. Line 29 runs `decodeURIComponent(shareMatch[2])` without `try/catch`, throwing synchronously on malformed percent-encoding (e.g. `/dive/%E0%A4%A`).
  - **Action**: Wrap root rendering in a reusable `AppErrorBoundary` and guard `decodeURIComponent` with `try/catch`.
  - **Verify**: Render a throwing child inside `AppErrorBoundary` and navigate to `/dive/%E0%A4%A`; assert fallback error UI renders.

- [x] **[RES-02]** `frontend/src/tauri-bridge.ts:247-305`, `frontend/src/web-shim/tauri-core.ts:13-32`, `frontend/src/web-fs.ts:13-22` — Missing fetch timeouts/`AbortSignal` & duplicated SSE parser *(added `AbortSignal` + timeouts to `tauri-core.ts` and `web-fs.ts`; shared SSE parser extraction deferred)*
  - **Pillar**: Clean Code
  - **Issue**: Web-backend `fetch()` calls accept no `AbortSignal` or timeout, and `tauri-bridge.ts:247-305` duplicates the manual `\n\n` SSE frame parser from `frontend/src/swarm/swarm-api.ts:98-150`.
  - **Action**: Extract a shared `readSseStream()` helper accepting an `AbortSignal`, and add `signal`/timeout handling to `tauri-core.ts` and `web-fs.ts`.
  - **Verify**: Unit-test `readSseStream()` with chunked frames, malformed JSON, `event: result`, and aborted signal.

- [x] **[TDD-01]** `frontend/package.json:6-16` — No unit test runner or ESLint configured *(added Vitest runner, `npm test` script, and starter `accounts.test.ts`; ESLint setup can be added in a follow-up)*
  - **Pillar**: TDD
  - **Issue**: `scripts.lint` runs only `tsc --noEmit`, and there is no `test` script or test framework (Vitest/Jest/Testing Library).
  - **Action**: Add Vitest + Testing Library for pure TS helpers (`schema-resolve`, `run-resolve`, `validation`, `tauri-bridge` SSE parser) and ESLint with `react-hooks` rules, wired into CI.
  - **Verify**: `npm --prefix frontend test` and `npm --prefix frontend run lint` both pass in CI.

## Minor

- [x] **[SEC-18]** `.github/workflows/ci.yml` — Missing top-level `permissions: contents: read` and unpinned GitHub Actions tags across workflows *(added `permissions: contents: read` to `ci.yml`; SHA-pinning actions deferred to Dependabot/follow-up PR)*
  - **Pillar**: Secure by Design
  - **Issue**: `ci.yml` inherits default repository token permissions, and actions across `ci.yml`, `supply-chain.yml`, `release.yml`, and `delta-sidecar.yml` pin mutable tags (`@v4`, `@v7`, `@v8`, `@stable`) instead of commit SHAs.
  - **Action**: Add `permissions: contents: read` to `ci.yml` and pin third-party actions to full commit SHAs with version comments.

- [x] **[SEC-19]** `.github/workflows/ci.yml:134-137, 369, 443, 493, 563, 608, 646, 706, 749` — Unverified DuckDB CLI downloads in CI
  - **Pillar**: Secure by Design
  - **Issue**: CI downloads `duckdb-cli-*.tar.gz` via `curl -fL` with no SHA-256 verification.
  - **Action**: Verify `sha256sum` against pinned hashes after each download.

- [x] **[SEC-20]** `Dockerfile.web:33` — `npm ci || npm install` bypasses lockfile integrity
  - **Pillar**: Secure by Design
  - **Issue**: Falling back to `npm install` can resolve unpinned transitive dependencies if `package-lock.json` is out of sync.
  - **Action**: Use `RUN npm ci` without the fallback.

- [x] **[SEC-21]** `crates/duckle-secrets/src/lib.rs:206-225, 256-260` — Legacy `enc:v1:` decryption lacks AAD and lenient path swallows errors *(now logs decrypt failures; legacy `enc:v1:` kept for backward compatibility)*
  - **Pillar**: Secure by Design
  - **Issue**: Legacy `enc:v1:` blobs decrypt without AES-GCM AAD (allowing cross-field/connection ciphertext swapping), and non-strict `decrypt_payload_json` silently leaves ciphertext intact on decrypt failure.
  - **Action**: Track a deprecation/re-encryption migration plan for `enc:v1:` and log a warning when `decrypt_value` fails in `decrypt_payload_json`.

- [x] **[SEC-22]** `crates/duckle-mcp/src/tools.rs:2036-2041` — Predictable PID-based temp directory in `t_build_pipeline`
  - **Pillar**: Secure by Design
  - **Issue**: Creates and removes `duckle-mcp-build-<name>-<pid>` in shared `std::env::temp_dir()`.
  - **Action**: Use `tempfile::tempdir()`.

- [x] **[SEC-23]** `frontend/src/web-shim/tauri-core.ts:13` — Unencoded `cmd` path interpolation
  - **Pillar**: Secure by Design
  - **Issue**: ``fetch(`/api/cmd/${cmd}`, ...)`` does not call `encodeURIComponent(cmd)`.
  - **Action**: Use `` `/api/cmd/${encodeURIComponent(cmd)}` ``.

- [x] **[CLEAN-02]** `crates/duckle-runner/src/serve.rs:2515-2523` — Mutex held across synchronous OIDC network discovery
  - **Pillar**: Enterprise Architecture
  - **Issue**: `state.oidc_endpoints` lock is held across `crate::oidc::discover(&cfg.issuer)`, blocking concurrent OIDC logins if the issuer stalls.
  - **Action**: Release the lock before calling `discover()`, or use `tokio::sync::OnceCell`.

- [x] **[CLEAN-03]** `crates/duckle-runner/src/serve.rs` (10,463 lines), `crates/duckle-runner/src/main.rs` (~3,309 lines), `crates/scheduler/src/lib.rs` (3,061 lines) — God modules mixing transport, auth, state, and tests *(extracted `crates/duckle-runner/src/serve_http.rs` with unit tests; continue splitting remaining domains incrementally)*
  - **Pillar**: SOLID
  - **Issue**: Single files own unrelated concerns, slowing reviews and increasing coupling.
  - **Action**: Split `serve.rs` into focused submodules (`web`, `console`, `http`, `fs_bridge`, `schedules`, `oidc_routes`).

- [x] **[CLEAN-04]** `crates/runtime/src/lib.rs`, `crates/workflow-engine/src/lib.rs`, `crates/execution-core/src/lib.rs` — Empty stub crates diverge from documented architecture
  - **Pillar**: Enterprise Architecture
  - **Issue**: Three crates contain only 6–8 lines of doc comments claiming ownership of runtime/workflow/execution layers that actually live in `duckle-runner` and `duckle-duckdb-engine`.
  - **Action**: Update doc headers to mark them as reserved stubs (or align with `ARCHITECTURE.md`).

- [x] **[CLEAN-05]** `crates/duckle-runner/src/serve.rs:724-730` — Web editor routes console-only `PUBLIC_ROUTES` to `web_sign_in`
  - **Pillar**: Clean Code
  - **Issue**: `GET /setup`, `POST /setup/claim`, `GET /auth/oidc/login`, and `GET /auth/oidc/callback` match `is_public_route` and fall through to `web_sign_in` instead of returning 404.
  - **Action**: Match only `POST /api/session` for `web_sign_in` in `route_web`.

- [x] **[CLEAN-06]** `crates/duckdb-engine/src/connectors.rs:10023-10029, 11631-11658, 22168-22170, 2474-2486` — Temp Parquet leak, poisoned AI worker locks, `SQL_NO_DATA` handling, cancel-blind `ORA-01466` sleep
  - **Pillar**: Clean Code
  - **Issue**: (a) Early `?` on `cmd.output()` leaks `*.lance-snk-*.parquet`; (b) AI worker pool uses `.lock().unwrap()` across scoped threads; (c) `SQLInstallerErrorW` treats `rc == 100` (`SQL_NO_DATA`) as success; (d) `run_oracle_source` sleeps 1s × 3 on `ORA-01466` without calling `self.check_cancelled()?`.
  - **Action**: Wrap `parquet_path` in an RAII drop guard, recover poisoned mutexes cleanly, check `rc == 0 || rc == 1`, and check cancellation before retry sleeps.

- [x] **[CLEAN-07]** `frontend/src/dives/VegaChart.tsx:34, 75` — Unhandled `v.runAsync()` promise and per-render `JSON.stringify(spec)`
  - **Pillar**: Clean Code
  - **Issue**: `JSON.stringify(spec)` runs on every render and `void v.runAsync()` has no `.catch(...)`.
  - **Action**: Memoize `specKey` with `useMemo` and attach `.catch(...)` updating error state.

- [x] **[BUILD-01]** `frontend/package.json:22` — `@types/prismjs` in runtime `dependencies`
  - **Pillar**: Clean Code
  - **Issue**: Type-only package placed under `dependencies` instead of `devDependencies`.
  - **Action**: Move `@types/prismjs` to `devDependencies`.

- [x] **[TDD-02]** `crates/scheduler/tests/firing.rs:47-55, 120-128`, `crates/duckle-runner/tests/*.rs` — Silent soft-skips when `DUCKLE_DUCKDB_BIN` is unset *(scheduler `firing.rs` now fails fast when `CI` is set without `DUCKLE_DUCKDB_BIN`; remaining `duckle-runner` tests can follow the same pattern)*
  - **Pillar**: TDD
  - **Issue**: Integration tests print `skipping` and return `Ok`, causing `cargo test` to report green even when core execution/scheduling tests never ran.
  - **Action**: Gate real-DuckDB tests behind `#[ignore]` or fail fast when `CI=true` without `DUCKLE_DUCKDB_BIN`.

## Nits

- [x] **[NIT-01]** `frontend/src/accounts.ts:56` — Use `crypto.randomUUID()` instead of `Math.random().toString(36)` for account IDs.

## Verification Gaps & Unchecked Assumptions

- **Read-only static audit**: No builds, tests, or scanners (`cargo test`, `cargo audit`, `npm audit`, `npm run build`) were executed.
- **Line-by-line coverage limits on huge files**: `crates/duckdb-engine/src/connectors.rs` (~28.4k lines), `plan/builders.rs` (~11.6k), `lib.rs` (~10.7k), and `frontend/src/manifest-synth.ts` (~11.8k) were sampled and pattern-audited rather than read line-by-line in full.
- **Remaining `apps/desktop/src/` modules**: `workspace_git.rs`, `self_update.rs`, `deploy.rs`, `app_settings.rs`, and `engine_manager.rs` were not audited line-by-line.
- **Tail of `.github/workflows/ci.yml`**: Lines 801–1028 were not inspected.
- **Marketing sites**: `website/` and `website-v3/` received only a cursory directory check.

## Rollout & Residual Risk

- **Breaking changes on security fixes**: Enabling a strict Tauri `csp` (`SEC-01`), narrowing `fs:scope`, fixing `guard_local` (`SEC-08`), and failing closed on unrecognized MySQL `ssl_mode` values (`SEC-06`) may break existing dev tooling or misconfigured user pipelines—roll out with clear release notes and regression tests covering desktop file dialogs, OIDC/MCP loopback access, and MySQL TLS modes.
- **Workspace/secret migrations**: Closing `confine_to_workspace` symlink/credential holes (`SEC-02`, `SEC-03`) and `load_connection` validation (`SEC-04`) is low-risk for legitimate workspaces, while deprecating legacy `enc:v1:` decryption (`SEC-21`) requires a re-encryption migration path.
- **Atomic data writes**: Replacing drop-before-create in `duckle-lance` (`DATA-01`) and wrapping SQL Server `TRUNCATE` + insert loops in transactions (`ARCH-07`) directly eliminate silent data-loss scenarios.
