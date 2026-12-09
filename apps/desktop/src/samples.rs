//! Sample-workspace seeding.
//!
//! Duckle ships a small bundled starter workspace (a handful of sample
//! pipelines plus a DuckDB data generator) embedded into the binary. When a
//! user opens a brand-new / empty workspace folder, we lay the samples down and
//! generate their input files locally - so they have something that runs on the
//! first launch, with no external services or downloads. Every pipeline here is
//! DuckDB / file-only; nothing needs a live database.

use include_dir::{include_dir, Dir};
use std::path::{Path, PathBuf};

// Embedded at compile time from the repo's examples/starter-workspace dir:
// pipelines/<id>.pipeline.json, gen_samples.sql, repository.json, duckle.json.
static STARTER: Dir = include_dir!("$CARGO_MANIFEST_DIR/../../examples/starter-workspace");

/// True if `ws` has not been initialised as a Duckle workspace yet (no
/// metadata file). Mirrors the frontend's loadWorkspace() "fresh folder" check.
pub fn is_fresh(ws: &Path) -> bool {
    !ws.join("duckle.json").exists() && !ws.join("workspace.json").exists()
}

/// Seed the bundled sample pipelines into `ws` and generate their input data via
/// `duckdb_bin`. No-op (returns Ok(false)) if the workspace already looks
/// initialised. Returns Ok(true) when it seeded, so the caller knows to
/// re-hydrate.
///
/// Seeding the pipeline definitions and generating their data are decoupled: the
/// pipelines are laid down FIRST and never depend on DuckDB, so a fresh
/// workspace always gets the sample pipelines (rather than silently reverting to
/// the blank in-memory default) even if data generation later fails - e.g. the
/// engine is not installed yet, or an offline / proxied box cannot INSTALL the
/// sqlite / ducklake extensions the generator needs. A generation failure is
/// recorded in data/_sample_data_error.log instead of aborting the seed.
pub fn seed(ws: &Path, duckdb_bin: &Path) -> Result<bool, String> {
    if !is_fresh(ws) {
        return Ok(false);
    }
    for sub in ["data", "output", "pipelines"] {
        std::fs::create_dir_all(ws.join(sub)).map_err(|e| e.to_string())?;
    }

    // 1) Pipeline files: bundled as <id>.pipeline.json, written as <id>.json
    //    (the on-disk name a workspace expects, keyed by repository.json id).
    if let Some(dir) = STARTER.get_dir("pipelines") {
        for f in dir.files() {
            let name = f
                .path()
                .file_name()
                .and_then(|n| n.to_str())
                .ok_or("bad sample pipeline file name")?;
            let id = name
                .strip_suffix(".pipeline.json")
                .ok_or("sample pipeline must be named <id>.pipeline.json")?;
            std::fs::write(ws.join("pipelines").join(format!("{id}.json")), f.contents())
                .map_err(|e| e.to_string())?;
        }
    }

    // 2) Project tree + metadata, written verbatim.
    for top in ["repository.json", "duckle.json"] {
        if let Some(f) = STARTER.get_file(top) {
            std::fs::write(ws.join(top), f.contents()).map_err(|e| e.to_string())?;
        }
    }

    // 3) Generate the sample input data - best effort. The pipelines are already
    //    on disk, so we keep them (and record why) rather than failing the seed.
    let gen_result = if duckdb_bin.exists() {
        generate_sample_data(ws, duckdb_bin)
    } else {
        Err("DuckDB engine was not installed yet, so sample input data was not \
             generated. Reopen this workspace after engine setup finishes to \
             generate it."
            .to_string())
    };
    if let Err(e) = gen_result {
        let _ = std::fs::write(ws.join("data").join("_sample_data_error.log"), &e);
    }

    Ok(true)
}

/// Run the bundled DuckDB generator script to synthesize the sample input files.
/// The script uses `${workspace}` placeholders; we substitute the real path with
/// forward slashes so the SQL string literals are valid on Windows too.
fn generate_sample_data(ws: &Path, duckdb_bin: &Path) -> Result<(), String> {
    let tmpl = STARTER
        .get_file("gen_samples.sql")
        .and_then(|f| f.contents_utf8())
        .ok_or("missing or non-utf8 gen_samples.sql")?;
    let ws_fwd = ws.to_string_lossy().replace('\\', "/");
    let sql = tmpl.replace("${workspace}", &ws_fwd);
    let gen_path = ws.join(".duckle-gen.sql");
    std::fs::write(&gen_path, &sql).map_err(|e| e.to_string())?;

    // `.read <file>` as a positional command (dot-commands are not honored via
    // -c). CREATE_NO_WINDOW: no console flash on Windows.
    let read_cmd = format!(".read {}", gen_path.to_string_lossy().replace('\\', "/"));
    let mut cmd = std::process::Command::new(duckdb_bin);
    // -no-init: ignore ~/.duckdbrc so a user init file cannot break sample gen.
    cmd.arg("-no-init").arg(":memory:").arg(&read_cmd);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x0800_0000);
    }
    let out = cmd.output().map_err(|e| e.to_string())?;
    let _ = std::fs::remove_file(&gen_path);
    if !out.status.success() {
        return Err(format!(
            "sample data generation failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(())
}

/// [`seed`] a new workspace, then give it a `.mcp.json` naming the app's
/// bundled MCP server, so an agent opened on the folder finds it.
/// `bundled_mcp` stages that server and returns its path; it is called only
/// when the workspace was actually seeded, and None (a build without the
/// server) skips the file. The file is best effort and never fails the seed.
pub fn seed_new_workspace(
    ws: &Path,
    duckdb_bin: &Path,
    bundled_mcp: impl FnOnce() -> Option<PathBuf>,
    homes: &[(&str, PathBuf)],
) -> Result<bool, String> {
    let seeded = seed(ws, duckdb_bin)?;
    if seeded {
        if let Some(mcp) = bundled_mcp() {
            let _ = write_mcp_config(ws, &mcp, duckdb_bin, homes);
        }
    }
    Ok(seeded)
}

/// The environment variables holding this user's home folders, which the
/// readers of `.mcp.json` expand as `${NAME}`.
pub fn home_vars() -> Vec<(&'static str, PathBuf)> {
    let names: &[&'static str] = if cfg!(windows) { &["APPDATA", "USERPROFILE"] } else { &["HOME"] };
    names
        .iter()
        .filter_map(|name| {
            std::env::var_os(name)
                .filter(|v| !v.is_empty())
                .map(|v| (*name, PathBuf::from(v)))
        })
        .collect()
}

/// `path` with the home folder that holds it written as `${NAME}`, so a file
/// naming it carries no account name and still resolves for whoever opens the
/// workspace next. The closest such folder is used; a path under none of them
/// is written as it is.
fn portable_path(path: &Path, homes: &[(&str, PathBuf)]) -> String {
    homes
        .iter()
        .filter_map(|(name, home)| path.strip_prefix(home).ok().map(|rest| (*name, home, rest)))
        .max_by_key(|(_, home, _)| home.components().count())
        .map(|(name, _, rest)| format!("${{{name}}}{}{}", std::path::MAIN_SEPARATOR, rest.display()))
        .unwrap_or_else(|| path.display().to_string())
}

/// Give a new workspace a `.mcp.json`, so an agent opened on the folder (VS
/// Code's Copilot, Copilot CLI, Claude Code) finds the app's own MCP server.
/// A folder that already has one keeps it: that file is the user's own.
/// Returns whether it wrote.
pub fn write_mcp_config(ws: &Path, mcp: &Path, duckdb: &Path, homes: &[(&str, PathBuf)]) -> Result<bool, String> {
    let config = serde_json::json!({
        "mcpServers": {
            "duckle": {
                "type": "stdio",
                "command": portable_path(mcp, homes),
                // Claude Desktop drops an entry that has no args.
                "args": [],
                "env": {
                    // Relative: the server runs in the folder the agent was
                    // opened in, wherever the workspace is checked out.
                    "DUCKLE_WORKSPACE": ".",
                    "DUCKLE_DUCKDB_BIN": portable_path(duckdb, homes)
                }
            }
        }
    });
    let text = serde_json::to_string_pretty(&config).map_err(|e| e.to_string())? + "\n";
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(ws.join(".mcp.json"))
    {
        Ok(mut file) => {
            use std::io::Write as _;
            file.write_all(text.as_bytes()).map_err(|e| e.to_string())?;
            Ok(true)
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
        Err(e) => Err(e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // End-to-end check of the real seeding path: the embedded starter workspace
    // is laid down and its data generated through DuckDB. Skips when
    // DUCKLE_DUCKDB_BIN is unset (mirrors the engine crate's engine_or_skip).
    #[test]
    fn seed_lays_down_pipelines_and_generates_data() {
        let bin = match std::env::var("DUCKLE_DUCKDB_BIN") {
            Ok(b) if !b.is_empty() => std::path::PathBuf::from(b),
            _ => {
                eprintln!("skipping seed test: DUCKLE_DUCKDB_BIN not set");
                return;
            }
        };
        let ws = std::env::temp_dir().join(format!("duckle-seed-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&ws);
        std::fs::create_dir_all(&ws).unwrap();

        let seeded = seed(&ws, &bin).expect("seed should succeed");
        assert!(seeded, "a fresh workspace should report it seeded");

        // Workspace metadata + a representative pipeline from each format.
        for f in [
            "duckle.json",
            "repository.json",
            "pipelines/orders_filter.json",
            "pipelines/ducklake_cdc.json",
            "pipelines/enrich_parallel.json",
            "pipelines/_csv_split_child.json",
        ] {
            assert!(ws.join(f).exists(), "expected seeded file {f}");
        }
        // Generated inputs across the formats the samples read.
        for f in [
            "data/orders.csv",
            "data/orders.parquet",
            "data/customers.csv",
            "data/products.duckdb",
            "data/regions.sqlite",
            "data/cdc.ducklake",
        ] {
            assert!(ws.join(f).exists(), "expected generated data file {f}");
        }
        // The .pipeline.json suffix must be stripped on the way to disk.
        assert!(
            !ws.join("pipelines/orders_filter.pipeline.json").exists(),
            "pipeline files should be written as <id>.json, not <id>.pipeline.json"
        );
        // Idempotent: a second call no-ops because duckle.json now exists.
        assert!(
            !seed(&ws, &bin).expect("second seed should succeed"),
            "seeding an already-initialised workspace should be a no-op"
        );

        let _ = std::fs::remove_dir_all(&ws);
    }

    // The reported bug: when DuckDB is unavailable, seeding must still lay down
    // the sample pipelines (so the workspace shows them rather than reverting to
    // the blank in-memory default) and record why the data is missing. Needs no
    // DuckDB, so it always runs.
    #[test]
    fn seed_without_duckdb_still_lays_down_pipelines() {
        let ws = std::env::temp_dir().join(format!("duckle-seed-nodb-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&ws);
        std::fs::create_dir_all(&ws).unwrap();

        let missing = ws.join("no-such-duckdb.exe");
        let seeded = seed(&ws, &missing).expect("seed should succeed even without DuckDB");
        assert!(seeded, "a fresh workspace must seed even when DuckDB is missing");

        // Pipelines + metadata are present...
        assert!(ws.join("duckle.json").exists());
        assert!(ws.join("pipelines/orders_filter.json").exists());
        assert!(ws.join("pipelines/enrich_parallel.json").exists());
        // ...the generator did not run, so input data is absent and the reason
        // is recorded for the user instead of failing the seed.
        assert!(!ws.join("data/orders.csv").exists());
        assert!(
            ws.join("data/_sample_data_error.log").exists(),
            "a generation failure should be recorded, not swallowed"
        );

        let _ = std::fs::remove_dir_all(&ws);
    }

    fn under(base: &Path, parts: &[&str]) -> PathBuf {
        parts.iter().fold(base.to_path_buf(), |p, part| p.join(part))
    }

    fn fresh_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("duckle-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    // A new workspace gets a .mcp.json, so an agent opened on the folder (VS
    // Code's Copilot, Copilot CLI, Claude Code) finds the app's own MCP server.
    // Workspaces get committed, so the file must not carry the account name:
    // the home folder is written as the variable that holds it, which those
    // readers expand.
    #[test]
    fn a_new_workspace_gets_an_mcp_config_without_the_home_folder_in_it() {
        let ws = fresh_dir("mcp-config");
        let home = PathBuf::from(if cfg!(windows) { r"C:\Users\Some One\AppData\Roaming" } else { "/home/someone" });
        let mcp = under(&home, &["io.duckle.app", "engines", "mcp", "duckle-mcp.exe"]);
        let duckdb = under(&home, &["io.duckle.app", "engines", "duckdb", "duckdb.exe"]);

        assert!(write_mcp_config(&ws, &mcp, &duckdb, &[("APPDATA", home.clone())]).unwrap());

        let text = std::fs::read_to_string(ws.join(".mcp.json")).unwrap();
        assert!(!text.contains("Some One") && !text.contains("someone"), "the home folder leaked: {text}");
        let config: serde_json::Value = serde_json::from_str(&text).unwrap();
        let server = &config["mcpServers"]["duckle"];
        let sep = std::path::MAIN_SEPARATOR;
        assert_eq!(server["command"], format!("${{APPDATA}}{sep}io.duckle.app{sep}engines{sep}mcp{sep}duckle-mcp.exe"));
        assert_eq!(
            server["env"]["DUCKLE_DUCKDB_BIN"],
            format!("${{APPDATA}}{sep}io.duckle.app{sep}engines{sep}duckdb{sep}duckdb.exe")
        );
        // Relative, so it is the folder the agent was opened in, wherever the
        // workspace is checked out.
        assert_eq!(server["env"]["DUCKLE_WORKSPACE"], ".");
        // Claude Desktop drops an entry that has no args.
        assert_eq!(server["args"], serde_json::json!([]));
        let _ = std::fs::remove_dir_all(&ws);
    }

    #[test]
    fn the_workspaces_own_mcp_config_is_never_replaced() {
        let ws = fresh_dir("mcp-config-kept");
        let mine = "{\"mcpServers\": {\"other\": {\"command\": \"other-server\"}}}\n";
        std::fs::write(ws.join(".mcp.json"), mine).unwrap();
        let home = std::env::temp_dir();

        let wrote = write_mcp_config(&ws, &home.join("duckle-mcp"), &home.join("duckdb"), &[("HOME", home.clone())]);

        assert!(!wrote.unwrap());
        assert_eq!(std::fs::read_to_string(ws.join(".mcp.json")).unwrap(), mine);
        let _ = std::fs::remove_dir_all(&ws);
    }

    #[test]
    fn a_seeded_workspace_gets_the_bundled_servers_mcp_config() {
        let ws = fresh_dir("seed-mcp");
        let home = std::env::temp_dir();
        let mcp = home.join("duckle-mcp");

        let seeded = seed_new_workspace(&ws, &ws.join("no-such-duckdb"), || Some(mcp.clone()), &[("HOME", home.clone())]);

        assert!(seeded.unwrap());
        let config: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(ws.join(".mcp.json")).expect(".mcp.json written")).unwrap();
        assert_eq!(config["mcpServers"]["duckle"]["command"], format!("${{HOME}}{}duckle-mcp", std::path::MAIN_SEPARATOR));
        let _ = std::fs::remove_dir_all(&ws);
    }

    // Opening an existing workspace writes nothing into it, and does not
    // stage the server either: staging rewrites a binary an agent may have
    // running.
    #[test]
    fn an_existing_workspace_gets_no_mcp_config_and_stages_nothing() {
        let ws = fresh_dir("seed-mcp-existing");
        std::fs::write(ws.join("duckle.json"), "{}").unwrap();

        let seeded = seed_new_workspace(&ws, &ws.join("no-such-duckdb"), || panic!("staged for an existing workspace"), &[]);

        assert!(!seeded.unwrap());
        assert!(!ws.join(".mcp.json").exists());
        let _ = std::fs::remove_dir_all(&ws);
    }

    // On Windows APPDATA lies inside USERPROFILE. The closest one names the
    // path, so it stays right where the roaming folder is redirected; a path
    // under none of them is written as it is.
    #[test]
    fn the_closest_home_names_the_path_and_any_other_path_is_kept() {
        let outer = PathBuf::from(if cfg!(windows) { r"C:\Users\Some One" } else { "/home/someone" });
        let inner = under(&outer, &["AppData", "Roaming"]);
        let homes = [("USERPROFILE", outer.clone()), ("APPDATA", inner.clone())];
        let sep = std::path::MAIN_SEPARATOR;

        assert_eq!(portable_path(&under(&inner, &["io.duckle.app", "duckle-mcp.exe"]), &homes), format!("${{APPDATA}}{sep}io.duckle.app{sep}duckle-mcp.exe"));
        assert_eq!(portable_path(&under(&outer, &["tools", "duckdb.exe"]), &homes), format!("${{USERPROFILE}}{sep}tools{sep}duckdb.exe"));
        let elsewhere = PathBuf::from(if cfg!(windows) { r"D:\tools\duckdb.exe" } else { "/opt/duckdb" });
        assert_eq!(portable_path(&elsewhere, &homes), elsewhere.display().to_string());
    }
}
