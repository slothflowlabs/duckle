# MCP server (connect any LLM to Duckle)

`duckle-mcp` is a [Model Context Protocol](https://modelcontextprotocol.io)
server. It lets any MCP client - Claude Desktop, Claude Code, or any other LLM
agent that speaks MCP - drive Duckle directly: browse the component catalog,
generate a pipeline straight into a folder you choose, validate it, run it, read
existing pipelines and their run logs, build a standalone artifact, and manage
saved connections.

It speaks newline-delimited JSON-RPC over stdio and reuses the DuckDB engine
in-process, so there is no GUI and no Node runtime involved at run time.

---

## 1. Build it

```bash
cargo build -p duckle-mcp --release
# binary at target/release/duckle-mcp (.exe on Windows)
```

The server has no network dependencies and embeds the full component catalog at
build time. To run and build pipelines it needs two binaries it locates at run
time:

- **DuckDB CLI** - for `run_pipeline` and `build_pipeline`. Point `DUCKLE_DUCKDB_BIN`
  at it (or pass `duckdb` per call, or have `duckdb` on PATH).
- **duckle-runner** - for `build_pipeline` only. Point `DUCKLE_RUNNER_BIN` at a
  `duckle-runner` binary (or have it on PATH / next to `duckle-mcp`). Use a
  release-profile runner so built artifacts stay small.

---

## 2. Connect a client

**Easiest:** in Duckle, click the **MCP** button (robot icon) in the designer
top bar. The popup bundles the server, fills in the real paths, and offers a
one-click **Connect to Claude Code** plus copy buttons for the command and the
mcpServers config. The steps below are the manual equivalent (or for a server
built from source).

### Claude Code

```bash
claude mcp add duckle -- /path/to/duckle-mcp
```

Set the engine paths in the environment Claude Code launches the server with, or
inline:

```bash
claude mcp add duckle --env DUCKLE_DUCKDB_BIN=/path/to/duckdb --env DUCKLE_RUNNER_BIN=/path/to/duckle-runner -- /path/to/duckle-mcp
```

### Claude Desktop (and other clients using the standard config)

Add to the client's `mcpServers` config:

```json
{
  "mcpServers": {
    "duckle": {
      "command": "/path/to/duckle-mcp",
      "env": {
        "DUCKLE_DUCKDB_BIN": "/path/to/duckdb",
        "DUCKLE_RUNNER_BIN": "/path/to/duckle-runner"
      }
    }
  }
}
```

### GitHub Copilot

These start the server from PyPI with [uv](https://docs.astral.sh/uv/), which
fetches Duckle and the DuckDB engine the first time. There is nothing else to
install.

**VS Code:**
[![Install in VS Code](https://img.shields.io/badge/VS_Code-Install_Server-0098FF?style=flat-square&logo=visualstudiocode&logoColor=white)](https://insiders.vscode.dev/redirect/mcp/install?name=duckle&config=%7B%22command%22%3A%22uvx%22%2C%22args%22%3A%5B%22duckle%22%2C%22mcp%22%5D%7D)
Opened on a Duckle workspace, Copilot also reads the workspace's own
`.mcp.json` ([below](#a-workspaces-own-mcpjson)).

**Copilot CLI:**

```bash
copilot mcp add duckle -- uvx duckle mcp
```

Started inside a Duckle workspace, the CLI also reads its `.mcp.json`.

**Copilot cloud agent** (assign an issue to Copilot and it works in your
repository): its environment has no uv by default, so add
`.github/workflows/copilot-setup-steps.yml`. Copilot runs it before each
session, and only a job named `copilot-setup-steps`:

```yaml
name: Copilot Setup Steps
on:
  workflow_dispatch:
  push:
    paths: [.github/workflows/copilot-setup-steps.yml]
  pull_request:
    paths: [.github/workflows/copilot-setup-steps.yml]
jobs:
  copilot-setup-steps:
    runs-on: ubuntu-latest
    permissions:
      contents: read
    steps:
      - uses: actions/checkout@v7
      - uses: astral-sh/setup-uv@v10.4.2
      - run: uvx duckle --version   # fetch Duckle and DuckDB before the session starts
```

Then open the repository's **Settings**, and under "Code, planning, and
automation" click **Copilot**, then **MCP servers**. Paste this into **MCP
configuration** and click **Save MCP configuration**:

```json
{
  "mcpServers": {
    "duckle": {
      "type": "local",
      "command": "uvx",
      "args": ["duckle", "mcp"],
      "tools": [
        "list_components", "get_component_schema", "list_workspace_files", "inspect_source",
        "list_pipelines", "read_pipeline", "create_pipeline", "update_pipeline",
        "validate_pipeline", "pipeline_lineage"
      ]
    }
  }
}
```

GitHub recommends naming the tools rather than allowing `"*"`. This list lets
the agent find components and data, write pipelines and compile-check them; it
does not run them, build artifacts or save connections. Add `run_pipeline` to
let it run pipelines in its sandbox.

**Visual Studio, JetBrains IDEs, Xcode and Eclipse:** add a local (stdio)
server in Copilot's MCP settings, with the command `uvx` and the arguments
`duckle mcp`.

### A workspace's own .mcp.json

A workspace the desktop app creates gets a `.mcp.json` at its root, naming the
server the app bundles. A folder `duckle quickstart` sets up gets one that
starts `uvx duckle mcp`. An agent opened on the folder (Copilot in VS Code,
Copilot CLI, Claude Code) finds Duckle with nothing to configure; Claude Code
asks before it starts a server a folder brings. The desktop app's file, on
Windows:

```json
{
  "mcpServers": {
    "duckle": {
      "type": "stdio",
      "command": "${APPDATA}\\io.duckle.app\\engines\\mcp\\duckle-mcp.exe",
      "args": [],
      "env": {
        "DUCKLE_WORKSPACE": ".",
        "DUCKLE_DUCKDB_BIN": "${APPDATA}\\io.duckle.app\\engines\\duckdb\\duckdb.exe"
      }
    }
  }
}
```

- A path inside your home folder is written as `${APPDATA}`, `${USERPROFILE}`
  or `${HOME}`, which these clients expand, so the file names no account. It
  holds no secrets.
- `DUCKLE_WORKSPACE` is `.`: the server works in the folder the agent was
  opened in.
- A folder that already has a `.mcp.json` keeps it: Duckle never replaces it.
  To opt out, delete the file or its `duckle` entry.

---

### Over HTTPS: Copilot Studio, Microsoft 365 Copilot and other remote agents

Some agents cannot start a process on your machine: they call a URL. A Duckle server
answers them at `/api/mcp`, on both `duckle-runner serve` (the console) and
`duckle-runner web` (the editor, and the Docker image). It speaks MCP's Streamable HTTP
transport, revisions 2025-11-25 and 2025-06-18, and each call is answered by the
`duckle-mcp` installed beside the runner: the same tools as above.

What changes is who decides. Over stdio, whoever starts the server does. Here the server
does, whatever the agent sends:

* **The caller is a console account or API key**, and each tool needs the role its
  console counterpart needs (below).
* **The workspace and the DuckDB binary are the server's.** An agent cannot pass
  `duckdb`, `quackServers` or a log folder.
* **Every path stays inside the workspace**, and out of the server's own state:
  `.duckle/` (accounts and keys) and any other hidden folder, `connections/`,
  `secrets.env` and `secrets.enc` are refused.
* **A `${...}` placeholder needs the role that lands code**, apart from a path that starts
  with `${workspace}/`. Placeholders are filled from the server's environment, so a lower
  role could read a secret back through one.
* **A run waits for its pool**, like any run the console starts.
* **Every call that needs more than `viewer`, and every refusal, is in the audit log**
  as `mcp.<tool>`.

| Role | Tools |
| --- | --- |
| `viewer` | Read: `list_components`, `component_capabilities`, `get_component_schema`, `list_pipelines`, `read_pipeline`, `validate_pipeline`, `diff_pipelines`, `read_run_logs`, `asset_freshness`, `workspace_impact`, `list_workspace_files`, `backfill_list`, `baseline_list`, `baseline_inspect` |
| `operator` | All of the above, plus run saved pipelines and read their data: `run_pipeline`, `run_tests`, `backfill`, `backfill_set`, `backfill_clear`, `baseline_accept`, `baseline_clear`, `inspect_source`, `pipeline_lineage`, `verify_pipeline`, `check_node_sql`, `complete_node_sql`, `suggest_contracts`, `pipeline_impact`, `trust_report`, `schema_drift` |
| `admin` | All of the above, plus land pipeline code: `create_pipeline`, `update_pipeline` and a pipeline passed inline to any tool; and `list_connections`, `create_connection` |

On `duckle-runner web` the least role is `operator`, as it is for the editor, and an
`operator` may create and update pipelines there, as saving one in the editor allows.
`build_pipeline` is never offered over HTTPS: it writes a file to any path. Each agent
is shown only the tools, and the arguments, its role may use.

#### 1. Put the server on HTTPS

Copilot Studio needs a public `https://` URL. Run the server as in
[Running Duckle on a Server](server-deployment.md), or the Docker image behind a proxy
that terminates HTTPS, as the [Coolify guide](../deploy-coolify.md) does. The endpoint
is then `https://duckle.example.com/api/mcp`.

#### 2. Give the agent a key

Mint an API key for it, at the lowest role that does the job:

```bash
duckle-runner console key-add copilot-studio --role operator --expires-days 90 --workspace /srv/duckle
```

It prints the key once. The agent sends it as `Authorization: Bearer <key>`.

#### 3. Microsoft Copilot Studio

1. Open your agent and turn on generative orchestration: MCP needs it.
2. On the agent's **Tools** page, select **Add a tool**, then **New tool**, then **Model Context Protocol**.
3. Fill in **Server name** (`Duckle`), **Server description** (what the agent should use it for, such as "Runs and inspects the team's data pipelines") and **Server URL** (`https://duckle.example.com/api/mcp`).
4. For authentication choose **API key**, type **Header**, and the header name `Authorization`. Select **Create**.
5. Select **Create a new connection** and enter `Bearer ` followed by the key. Then select **Add to agent**.

Copilot Studio uses MCP tools and resources.

#### 4. Microsoft 365 Copilot

A Copilot Studio agent reaches Microsoft 365 Copilot through its channels:

1. Publish the agent at least once.
2. Select **Channels**, then the **Microsoft 365 and Microsoft Teams** tile.
3. Select **Make agent available in Microsoft Copilot**, then **Add channel**.
4. Select **See agent in Teams**, then **Add**. It installs in Teams and in Microsoft 365 Copilot.

Sharing it beyond yourself is under **Availability options**. Showing it to the whole
organization needs your Microsoft 365 admin's approval.

#### Any other client that speaks Streamable HTTP

Give it the URL and the header. A `.mcp.json`, read by Claude Code and by GitHub Copilot
in VS Code, can take the key from the environment:

```json
{
  "mcpServers": {
    "duckle": {
      "type": "http",
      "url": "https://duckle.example.com/api/mcp",
      "headers": { "Authorization": "Bearer ${DUCKLE_API_KEY}" }
    }
  }
}
```

Or, for Claude Code alone:

```bash
claude mcp add --transport http duckle https://duckle.example.com/api/mcp --header "Authorization: Bearer $DUCKLE_API_KEY"
```

A client that speaks only the stateless 2026-07-28 revision is turned away with
`400 Bad Request`. One that also speaks an earlier revision falls back to it.

## 3. Tools

| Tool | What it does |
|---|---|
| `list_components` | List components, optionally filtered by `kind` (source/transform/sink/control/quality/custom) or a `query` substring. |
| `get_component_schema` | Full property schema (form fields + input/output ports) for one `componentId`. |
| `list_workspace_files` | The data files in a workspace (CSV, Parquet, JSON, Excel, Avro, ORC, Arrow, XML, DuckDB, SQLite, compressed ones too) with their sizes. Duckle's own folders are skipped. |
| `inspect_source` | A data file's columns, their types and a few sample rows, through the same engine read as the editor's Autodetect. Takes `${workspace}/...` paths as a pipeline writes them; a SQLite or DuckDB file needs `table`. |
| `create_pipeline` | Validate a pipeline and write `<name>.json` into a chosen `directory`. Fails without writing if it does not compile (unless `validate:false`). |
| `validate_pipeline` | Compile a pipeline to SQL without running it. Returns per-stage SQL or a structured error. |
| `run_pipeline` | Run a pipeline headlessly. Returns per-node status, row counts, errors and a small result preview. |
| `list_pipelines` | List pipeline `.json` files in a directory with node/edge counts. |
| `read_pipeline` | Read and return a pipeline file. A typed secret is shown as `***` (a URL keeps its login name and host); `create_pipeline` and `update_pipeline` refuse to write `***` back. |
| `read_run_logs` | Read the tail of a pipeline's NDJSON run log (component-level events). |
| `backfill_list` | List the saved state a pipeline resumes from - watermarks, snapshot ids, Kafka offsets, spool positions, tumbling-window buffers. Each says whether it can be set by hand. |
| `backfill_set` | Set a watermark or snapshot id. Refused when the node holds a different kind of state. |
| `backfill_clear` | Remove a node's state so it starts over. Not always a full reload - see the note below. |
| `build_pipeline` | Build a pipeline into ONE self-contained executable for server deployment (see [scheduler.md](scheduler.md)). |
| `list_connections` | List the workspace's saved connections (secret fields masked). |
| `create_connection` | Create a saved connection JSON so pipelines can reference its fields. |

Also exposed: resources `duckle://catalog` (the full catalog) and
`duckle://pipeline-format`, and a `generate_pipeline` prompt.

---

## 4. Pipeline format

A pipeline is JSON with `name`, `nodes`, and `edges`:

```json
{
  "name": "orders to csv",
  "nodes": [
    { "id": "src", "type": "source", "position": {"x": 0, "y": 0},
      "data": { "label": "orders", "componentId": "src.csv",
                "properties": { "path": "orders.csv", "hasHeader": true } } },
    { "id": "snk", "type": "sink", "position": {"x": 300, "y": 0},
      "data": { "label": "out", "componentId": "snk.csv",
                "properties": { "path": "out.csv", "mode": "overwrite" } } }
  ],
  "edges": [
    { "id": "e1", "source": "src", "target": "snk",
      "sourceHandle": "main", "targetHandle": "main",
      "data": { "connectionType": "main" } }
  ]
}
```

Use `list_components` + `get_component_schema` to discover component ids and
their property keys. Transforms add ports beyond `main` (e.g. `reject`,
`lookup_1`, `case_1`, `main_1`); the edge `data.connectionType` mirrors the
handle.

### Credentials

Never inline real secrets. Put a `${ENV:KEY}` placeholder in a property and
provide the value through the environment at run time. The headless runner (and
any built artifact) resolves `${ENV:KEY}` from the process environment first,
then a `secrets.env` file, then an encrypted `secrets.enc`. See
[scheduler.md](scheduler.md) for the build-time secret modes.

---

## 5. Regenerating the catalog

The component catalog the server embeds is exported from the frontend manifest
(the single source of truth) into `crates/duckle-mcp/catalog.json`:

```bash
npm --prefix frontend run export-catalog
```

Re-run this whenever components or their property schemas change, then rebuild
the crate.
