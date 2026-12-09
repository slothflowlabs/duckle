//! `duckle quickstart` leaves a `.mcp.json` in the folder, so an agent opened
//! there (VS Code's Copilot, Copilot CLI, Claude Code) finds Duckle's MCP
//! server without being told about it. A folder that already has a
//! `.mcp.json` keeps it: that file is the user's own.

use std::path::Path;
use std::process::Command;

/// Run the real command in `dir`. Its last step runs the pipeline, which
/// needs DuckDB; the files are written before that, and they are what these
/// tests check, so the exit code is not.
fn quickstart(dir: &Path, force: bool) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_duckle-runner"));
    cmd.arg("quickstart").current_dir(dir);
    if force {
        cmd.arg("--force");
    }
    cmd.output().expect("the runner starts");
}

#[test]
fn quickstart_leaves_an_mcp_config_for_agents() {
    let dir = tempfile::tempdir().unwrap();
    quickstart(dir.path(), false);

    let text = std::fs::read_to_string(dir.path().join(".mcp.json"))
        .expect("quickstart should write .mcp.json");
    let config: serde_json::Value = serde_json::from_str(&text).unwrap();
    let server = &config["mcpServers"]["duckle"];
    // The command the README and the PyPI page give for agents.
    assert_eq!(server["command"], "uvx");
    assert_eq!(server["args"], serde_json::json!(["duckle", "mcp"]));
    // Relative, so the file names no folder on this machine and still points
    // at the workspace the agent was opened in.
    assert_eq!(server["env"]["DUCKLE_WORKSPACE"], ".");
}

#[test]
fn quickstart_never_replaces_the_folders_own_mcp_config() {
    let dir = tempfile::tempdir().unwrap();
    let mine = "{\"mcpServers\": {\"other\": {\"command\": \"other-server\"}}}\n";
    std::fs::write(dir.path().join(".mcp.json"), mine).unwrap();

    // --force overwrites quickstart's own files; it must not reach this one.
    quickstart(dir.path(), true);

    assert_eq!(std::fs::read_to_string(dir.path().join(".mcp.json")).unwrap(), mine);
}
