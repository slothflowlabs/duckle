<div align="center">

<img src="docs/assets/duckle-readme.png" alt="Duckle" width="460"/>

<h3>Pipelines you own. Author and deploy to your servers or cloud.</h3>

<p><b>Duckle</b> is an open-source ETL platform for teams who want their pipelines running on their own infrastructure. Author on a canvas, in Python or in SQL, then ship the same file to your own server or cloud account: <code>duckle-runner serve</code> runs it headless on a schedule, in Docker or on a box you own, with a web console, roles and an audit trail. Every pipeline is one file in git, so it outlives whoever wrote it. It compiles to SQL on DuckDB and uses every core you give the box, so a bigger instance is a faster pipeline: <b>96 million rows out of Postgres to Parquet in 39.9s</b>. <b>No vendor cloud. No per-row billing. No lock-in.</b></p>

<p><b>Coming from Talend Open Studio?</b> Duckle imports your jobs, one in the editor or a whole repository at once: <a href="https://duckle.org/docs/migrate-from-talend.html">migration guide</a>.</p>

<p><b>Duckle in 49 seconds.</b> The real app on real data, sound on.</p>

https://github.com/user-attachments/assets/8bfac3fa-3f91-4b43-b5d8-a526716c8ef1

<a href="https://duckle.org/"><img src="website/assets/img/website-hero.gif" alt="Duckle connecting sources and destinations - databases, warehouses, SaaS apps and the DuckDB ecosystem - on DuckDB" width="600"/></a>

<p><sub><i>Duckle is an independent open-source project by SlothFlowLabs. It builds on the DuckDB engine but is not part of, affiliated with, or endorsed by DuckDB Labs or MotherDuck.</i></sub></p>

<p>
<img alt="status" src="https://img.shields.io/badge/status-beta-3b82f6?style=for-the-badge"/>
<a href="https://github.com/slothflowlabs/duckle/releases"><img alt="downloads" src="https://img.shields.io/github/downloads/slothflowlabs/duckle/total?style=for-the-badge&amp;logo=github&amp;logoColor=white&amp;label=DOWNLOADS&amp;color=2b6cb0"/></a>
<img alt="clones" src="https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2Fslothflowlabs%2Fduckle%2Fmain%2F.github%2Fbadges%2Fclones.json&amp;style=for-the-badge&amp;logo=github&amp;logoColor=white"/>
<img alt="stars" src="https://img.shields.io/github/stars/slothflowlabs/duckle?style=for-the-badge&amp;logo=github&amp;logoColor=white&amp;label=STARS&amp;color=f59e0b"/>
<a href="https://discord.com/invite/rUeAStJbWb"><img alt="discord" src="https://img.shields.io/discord/1498599942246109265?style=for-the-badge&amp;logo=discord&amp;logoColor=white&amp;label=DISCORD&amp;color=5865F2"/></a>
<br/>
<img alt="license" src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue?style=for-the-badge"/>
<img alt="platforms" src="https://img.shields.io/badge/platforms-Windows%20%C2%B7%20macOS%20%C2%B7%20Linux-2b6cb0?style=for-the-badge"/>
<img alt="duckdb" src="https://img.shields.io/badge/DuckDB-FFF000?style=for-the-badge&amp;logo=duckdb&amp;logoColor=black"/>
</p>

</div>

<div align="center">

<a href="https://trendshift.io/repositories/54176?utm_source=trendshift-badge&amp;utm_medium=badge&amp;utm_campaign=badge-trendshift-54176" target="_blank" rel="noopener noreferrer"><img src="https://trendshift.io/api/badge/trendshift/repositories/54176/daily?language=Rust" alt="slothflowlabs%2Fduckle | Trendshift" width="250" height="55"/></a>

<a href="https://discord.com/invite/rUeAStJbWb"><img src="docs/assets/discord-cta-v2.svg" alt="Join the Duckle community on Discord" width="340"/></a>

<p><sub><a href="https://github.com/slothflowlabs/duckle/stargazers"><b>Star Duckle</b></a> if it looks useful. It genuinely helps other data engineers find the project.</sub></p>

</div>

---

## Quick links

<table>
<tr>
<td valign="top" width="25%">

**Get started**

- [Where Duckle runs](#where-duckle-runs)
- [What is Duckle?](#what-is-duckle)
- [What's new in v0.9.2](#whats-new-in-v092)
- [What's new in v0.9.1](#whats-new-in-v091)
- [What's new in v0.9.0](#whats-new-in-v090)
- [What's new in v0.8.0](#whats-new-in-v080)
- [What's new in v0.7.4](#whats-new-in-v074)
- [What's new in v0.7.3](#whats-new-in-v073)
- [What's new in v0.7.2](#whats-new-in-v072)
- [What's new in v0.7.1](#whats-new-in-v071)
- [What's new in v0.7.0](#whats-new-in-v070)
- [What's new in v0.6.1](#whats-new-in-v061)
- [What's new in v0.6.0](#whats-new-in-v060)
- [Quickstart (60 s)](#quickstart-60-seconds)
- [Download / Install](#download--install)
- [Build from source](#build-from-source)
- [Run your first pipeline](#run-your-first-pipeline)
- [Swarm mode](#swarm-mode-a-goal-in-a-tested-pipeline-out)

</td>
<td valign="top" width="25%">

**Use the product**

- [Meet Duckie (AI)](#meet-duckie---the-local-ai-pipeline-assistant)
- [How to use Duckle](#how-to-use-duckle)
- [Recipes / examples](#recipes-and-examples)
- [In-app Git (GitHub/GitLab)](#git-integration-github--gitlab)
- [Workspace + Git flow](#workspace-and-git-flow)
- [Schedules](#schedules-and-triggers)
- [Plans](#plans-several-pipelines-in-an-order-you-chose)
- [Replication](#duckle-replication-tables-kept-in-step-across-databases-and-regions-replicate)
- [Server deployment](#server-deployment-build-pipeline)
- [Sign-in and roles](#sign-in-and-roles)
- [How a request is decided](#how-a-request-is-decided)
- [API keys, for machines](#api-keys-for-machines)
- [MCP server: connect Claude, Cursor or any agent](#mcp-server-connect-claude-or-any-llm-to-duckle)
- [Connection management](#connection-management)
- [Context variables](#context-variables)

</td>
<td valign="top" width="25%">

**Reference**

- [Capabilities matrix](#capabilities)
- [Sources](#sources)
- [Transforms](#transforms)
- [Sinks](#sinks)
- [Data quality](#data-quality)
- [Custom code](#custom-code)
- [Control flow](#control-flow)
- [Advanced settings](#advanced-settings-per-node)
- [Engines](#engines)
- [Configuration](#configuration)

</td>
<td valign="top" width="25%">

**Resources**

- [Architecture](#architecture)
- [Clean data for AI](#clean-data-before-it-reaches-your-ai)
- [Performance tips](#performance-tips)
- [FAQ](#faq)
- [Troubleshooting](#troubleshooting)
- [CI / CD](#ci--cd)
- [Status](#status)
- [Roadmap](#roadmap)
- [Contributing](#contributing)
- [Sponsor Duckle](SPONSORS.md)
- [License](#license)
- [Releases](https://github.com/slothflowlabs/duckle/releases)
- [Roadmap doc](docs/roadmap.md)
- [Contributing doc](CONTRIBUTING.md)

</td>
</tr>
</table>

---

## What is Duckle?

An open-source ETL platform you run on your own infrastructure. Drag sources, transforms, validators and sinks onto a canvas, wire them together, and press **Run**. Duckle compiles the graph to SQL and executes it on a real columnar engine, with live previews, the generated SQL visible on every node, and no hidden state.

You build a pipeline on a laptop and deploy that same file to a server, where it runs on a schedule under a web console with roles, alerts and an audit log. Nothing is rewritten in between, and nothing is metered.

In short: a free, open-source alternative to hosted, per-row-priced ETL platforms like Fivetran and Airbyte, built on DuckDB - one pipeline for ingest, transform, and load that runs anywhere, on one server or split across many, and can also run dbt on DuckDB inside the same tool.

Three things set it apart:

1. **An AI assistant that ships in the box.** Describe the pipeline you want in English; Duckie writes the JSON and drops it onto the canvas. The model runs wherever Duckle does - no API key, no telemetry, no vendor round-trip. Point it at your own OpenAI-compatible endpoint instead if you would rather it did not run in-process.
2. **444 components ready at install time.** Files, lakehouses, SQL databases, warehouses, NoSQL, vector DBs, streaming brokers, SaaS REST/GraphQL APIs, even FTP and IMAP - working today, not coming-soon.
3. **A self-contained binary you can audit.** About 120 to 180 MB depending on your platform. Engines install on first launch. Workspaces are plain files in a folder you choose. Diff them, branch them, ship them.

<div align="center">
<img src="docs/assets/flow.svg" alt="Sources flow through 145 transforms into files, databases, object storage, vector stores, and AI" width="100%"/>
</div>

---

## Why Duckle is different

| | |
|---|---|
| **Visual, never opaque** | The canvas compiles to SQL you can read, and every node has a live preview tab. No black box. |
| **An assistant with no API key** | Runs in-process by default, or against your own OpenAI-compatible endpoint. Your prompts and your data stay inside your infrastructure either way. |
| **Single-file binary, no bundled DB** | About 120 to 180 MB depending on platform (it embeds the headless runner + MCP server). DuckDB downloads on first launch with a guided step. AI engine is opt-in. |
| **Native speed** | Execution runs through DuckDB: vectorized, columnar, local. A clean-and-export job that crawls in a spreadsheet finishes in milliseconds. |
| **Git-friendly by design** | Pipelines, connections, contexts, and routines persist as plain files in a folder you pick. Diff them, branch them, review them. |
| **444 components ready today** | Files, databases, warehouses, lakehouses, object stores, SaaS APIs, NoSQL, streaming brokers, vector DBs, FTP, IMAP, SMTP. Each is covered by tests. |
| **Scales with the box** | Runs as a service on hardware you provision and uses every core, so a bigger instance is a faster pipeline with no change to the pipeline. |
| **60 UI languages** | Topbar, palette, chat assistant, properties panel, and common dialogs ship localized. English, Spanish, Chinese (Simplified + Traditional), Hindi, Arabic, Portuguese (Brazil), Bengali, Russian, Japanese, Punjabi, German, Korean, French, Vietnamese, Telugu, Marathi, Turkish, Tamil, Urdu, Persian, Polish, Italian, Ukrainian, Indonesian, Thai, Dutch, Hebrew, Swedish, Greek, Czech, Hungarian, Romanian, Filipino, Malay, Norwegian, Danish, Finnish, Catalan, Bulgarian, Slovak, Croatian, Serbian, Slovenian, Lithuanian, Latvian, Estonian, Khmer, Burmese, Sinhala, Nepali, Swahili, Afrikaans, Welsh, Irish, Icelandic, Albanian, Azerbaijani, Mongolian, Kazakh. RTL (Arabic, Hebrew, Persian, Urdu) supported. Switch languages from the topbar globe. |
| **Open source** | Dual-licensed MIT OR Apache-2.0. Yours to use, fork, and extend. |

---

## Screenshots

Real pipelines, built and run in Duckle - not mockups.

<p align="center">
  <img src="docs/assets/real-life-screenshot/mega-pipeline-join.png" alt="A 5-million-row pipeline joining a CSV, a Parquet file, a DuckDB table, and a SQLite table through the visual Map node" width="100%"/>
  <br/>
  <sub>A 5M-row pipeline: a CSV, a Parquet file, a DuckDB table, and a SQLite table enriched through one visual <b>Map</b> (3-way join), no SQL.</sub>
</p>

<p align="center">
  <img src="docs/assets/real-life-screenshot/visual-mapper.png" alt="The visual Map editor showing a main input, two lookups, per-output expressions, and an inline filter" width="49%"/>
  <img src="docs/assets/real-life-screenshot/parallelize-canvas.png" alt="A Parallelize node fanning out aggregate, window, and top-N branches across the canvas" width="49%"/>
</p>
<p align="center">
  <sub>Left: the visual <b>Map</b> editor - main plus lookups, per-output expressions, an inline filter. Right: <b>Parallelize</b> fanning out aggregate, window, and top-N branches.</sub>
</p>

<p align="center">
  <img src="docs/assets/real-life-screenshot/mega-pipeline-parallelize.png" alt="A run summary showing 16 nodes finishing in roughly three seconds across parallel branches writing to Parquet, CSV, DuckDB, and SQLite" width="100%"/>
  <br/>
  <sub>One run, many branches: 16 nodes finish in a few seconds. Concurrency auto-detects from CPU cores; branches write to Parquet, CSV, DuckDB, and SQLite at once.</sub>
</p>

<p align="center">
  <img src="docs/assets/real-life-screenshot/cdc-ducklake.png" alt="A DuckLake CDC change-feed pipeline mirroring 100k changes into a DuckDB table with upsert and delete propagation" width="49%"/>
  <img src="docs/assets/real-life-screenshot/incremental-load.png" alt="A watermark incremental load reading 5 million rows and appending only new rows" width="49%"/>
</p>
<p align="center">
  <sub>Left: <b>DuckLake CDC</b> change-feed mirrored via <b>upsert + delete propagation</b> (100k rows). Right: <b>watermark incremental load</b> over 5M rows, advancing state only on a fully successful run.</sub>
</p>

---

## Quickstart (60 seconds)

1. **Download** the binary for your OS (see [Download / Install](#download--install) above) - or [build from source](#build-from-source).
2. **Launch it.** First run shows the setup modal:
   - Click **Install** on DuckDB (required, takes ~30 s).
   - Optionally click **Install** on Duckie AI Assistant (~1.1 GB, takes 5-10 min on average broadband).
3. **Pick a workspace folder.** Pipelines, connections, context variables, and routines live there as plain files.
4. **Build a pipeline two ways:**
   - **Drag + wire**: drag a **CSV source** in, point it at [`samples/orders.csv`](samples/orders.csv), hit **Autodetect schema**. Drag a **Filter**, wire it up. Drag a **Parquet sink** with an output path. Press **Run**, watch the nodes light up.
   - **Ask Duckie**: click the **Sparkles** icon (top-right of the toolbar), type *"read orders.csv, filter where status = 'paid', write to paid.parquet"*. When Duckie streams back a pipeline, click **Insert into canvas**.
5. **Inspect.** Click any node for a live row sample in its **Preview** tab. The **Plan** tab, beside **Canvas**, shows the SQL generated for every stage.

That's a real, native ETL pipeline built and run in under a minute. CSV is just the easiest first node; swap in Parquet, JSON, S3, Snowflake, MongoDB, or Stripe the same way.

---

## Download / Install

Pick the binary for your OS from the [latest release](https://github.com/slothflowlabs/duckle/releases/tag/v0.9.2):

| OS | Asset | How to run |
|---|---|---|
| **Windows** | `Duckle-windows-x64.exe` (Arm: `Duckle-windows-arm64.exe`) | Double-click. Unsigned binary - Windows SmartScreen will warn the first time; click "More info" -> "Run anyway". If **Smart App Control** blocks it instead, there is no "Run anyway": Smart App Control has no per-app allow, so the only way through is turning it off (Windows Security -> App & browser control -> Smart App Control settings). Recent Windows 11 updates let you turn it back on later; on older builds it stays off until Windows is reset. |
| **macOS** | `Duckle-macos-arm64` (Apple Silicon), `Duckle-macos-x64` (Intel) | In Terminal: `chmod +x Duckle-macos-arm64 && ./Duckle-macos-arm64`. Unsigned binary - the first time, macOS says it could not verify it. Open **System Settings -> Privacy & Security**, scroll down, click **Open Anyway**, then **Open** when the warning comes back. Or clear the download's quarantine flag before running it: `xattr -d com.apple.quarantine Duckle-macos-arm64`. Right-click -> Open no longer gets past this since macOS 15. |
| **Linux** | `Duckle-linux-x64` (Arm: `Duckle-linux-arm64`) | `chmod +x Duckle-linux-x64 && ./Duckle-linux-x64`. Requires WebKitGTK 4.1 (`libwebkit2gtk-4.1-0` on Debian / Ubuntu) and a desktop session, X11 or Wayland with or without XWayland. On a server with no display, `./Duckle-linux-x64 serve` runs the scheduler and web console without a window. |

**With Scoop** (Windows): `scoop install https://raw.githubusercontent.com/slothflowlabs/duckle/main/packaging/scoop/duckle.json` installs it with a Start menu entry and a `duckle` command, and `scoop update duckle` takes it to each new release.

**[Code signing policy](CODE_SIGNING_POLICY.md):** Free code signing provided by [SignPath.io](https://about.signpath.io), certificate by [SignPath Foundation](https://signpath.org). The Windows downloads are signed from the first release after SignPath Foundation's certificate is issued; the policy says what is signed, who approves it, and what Duckle sends over the network.

The single-file binary above is all you need for **Build Pipeline** too: the headless runner is embedded into the app at build time, and exporting a pipeline produces ONE self-contained executable (the engine, the DuckDB CLI, any needed extensions, and the resolved pipeline are all inside that one file). Copy that single file to your server and run or schedule it - no separate runner download required.

<p align="center"><img src="docs/assets/pypi-demo-install.svg" alt="Terminal: uvx duckle quickstart scaffolds sample data and a pipeline, runs it, and prints the resulting rows" width="660"/></p>

One command, nothing installed: it scaffolds sample data and a pipeline, compiles it to SQL, runs it on DuckDB, and shows you the rows.

```sh
uvx duckle quickstart
```

### Let an agent do it

Paste this into Claude Code, Cursor, or Codex:

> Run `uvx duckle quickstart` to build my first pipeline and run it

Nothing to install first. The agent fetches Duckle and the DuckDB engine on demand, runs a real pipeline, and shows you the rows.

### Swarm mode: a goal in, a tested pipeline out

Press **Swarm** in the top bar, give it a mission, and a crew of agents builds the pipeline in front of you, in six stages:

| Stage | Built-in agent | What it does |
|---|---|---|
| **Discover** | Scout | Reads the workspace's data: files, columns, types, sample values. |
| **Design** | Architect | Plans the pipeline, and the quality gates that will prove it right. |
| **Build** | Builder | Writes it. It appears on the canvas step by step. |
| **Test** | Tester | Runs it, and checks every gate and the output it wrote. |
| **Repair** | Fixer | Fixes what the tests found; Test runs again, up to two rounds. |
| **Review** | Reviewer | Reports back: what it does, where the output is, and the evidence. |

The crew has no fixed size. In the **Crew** tab, add as many agents as you like to any stage, each with its own name and brief, or one click from the specialists offered (Data Profiler, Join Scout, Edge-case Tester, PII Guardian, Performance Critic, Docs Writer). Discover and Review only read, so their agents work side by side, six at a time; in the other stages they take turns, each starting from the notes of every agent before it. Every Test and Review agent must pass for the mission to pass. The one rule: somebody has to be in Build.

Every step is a call to Duckle's own MCP tools, so a swarm can do nothing an agent connected over MCP could not. It writes one new pipeline of its own (`pipelines/swarm_*.json`) and never one you made, and its tools read only the workspace. Its checks are Duckle quality gates (`qa.unique`, `qa.notnull`, `qa.reconcile` and the like), so they stay in the pipeline and run every time it does. The canvas follows along: steps appear as they are written, and each run lights them up with their row counts.

**A replication task instead of a pipeline.** Switch the mission from **Pipeline** to **Replication task**, and the crew works on a [Duckle Replication](#duckle-replication-tables-kept-in-step-across-databases-and-regions-replicate) task: a new one named from the goal (`replications/swarm_*.json`), or one you pick. Discover finds the saved connections and the source tables, Design plans each target, Build saves the definition and validates it against the source, Test starts the task and compares every table with its source row by row, Repair fixes the definition, puts right the rows that differ, copies a table again or restarts the task (and resets it only when nothing else can recover it), and Review reports what it keeps in step, its latency and its backlog. Every tool acts on that one task, whatever name an agent passes: the swarm can list the workspace's other tasks but never change them, and no stage can remove a task. Each change goes into the task's event log under the agent's name (`swarm agent Tester`). In the web editor a swarm of either kind needs the admin role, as saving a pipeline or a task does, and the log also names who launched it (`swarm agent Tester for alice`). When it finishes, one click opens the task in the Replication window.

Any model that can call tools:

- **Claude**, through **your Anthropic account** or an **API key**. The account route uses Anthropic's own sign-in, [`ant auth login`](https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart) (Windows builds on [the releases page](https://github.com/anthropics/anthropic-cli/releases)): no key to paste, and Duckle never sees or stores a credential. Use is billed to your Claude Console organization; Max, Ultra and Team plans include monthly API credits you can claim for it. Claude runs with adaptive thinking, whose summaries stream into the swarm view, and with Anthropic's server-side fallback for a declined turn.
- **OpenAI, Hugging Face** (its router), **OpenRouter**, or **any OpenAI-compatible endpoint**.
- **A local model** through **Ollama** or **LM Studio**: no key, and nothing leaves the machine.

A model that stalls cannot hang a run. An agent whose turn comes back with nothing in it is asked again, in smaller steps, and two such turns in a row end its part; a turn of an OpenAI-compatible model is capped at 16,384 tokens, and three cut off in a row fail the agent. How far a local model gets depends on the model and the machine: qwen3 8B on a 6 GB laptop GPU read the data every time, built the pipeline in one run of four, and finished none.

A key you paste is used for that run only and never saved. A key in the environment (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `HF_TOKEN`, `OPENROUTER_API_KEY` and others) is only ever sent to its own provider, so a custom endpoint needs a key of its own.

The desktop app and the web editor both have it; the work runs in `duckle-mcp swarm`, which the Docker image now ships beside the runner. `ant` is found on `PATH`, in `%LOCALAPPDATA%\Programs\anthropic-cli`, `~/go/bin`, `~/.local/bin` or Homebrew, or wherever `DUCKLE_ANT_BIN` points.

### CLI only (CI, cron, containers)

If you do not want the desktop studio, install just the headless runner. It is about 35 MB rather than 120 MB or more, has no GUI dependency, and is what a build step actually needs.

```sh
pip install duckle
```

That is the whole install. It brings the DuckDB CLI with it (via the [`duckdb-cli`](https://pypi.org/project/duckdb-cli/) package published by the DuckDB Foundation), so there is nothing else to fetch and it works offline. Wheels ship for Linux, macOS and Windows on x86-64 and arm64.

<p align="center"><img src="docs/assets/pypi-demo-pip.svg" alt="Terminal: pip install duckle brings the DuckDB engine, then a job.py using the Python API reads a CSV, filters, derives a column and writes Parquet" width="660"/></p>

It also gives you a Python API, where pipelines are built as code and executed by DuckDB rather than by Python:

```python
import duckle
from duckle import col

(duckle.read_csv("orders.csv")
    .where(col.amount >= 20)
    .derive(total="round(amount * 1.2, 2)")
    .write_parquet("out.parquet")
    .run())
```

Python expressions compile to vectorized SQL at plan time, so no rows pass through the interpreter. The [Python guide](docs/python.md) covers the full API.

The same package provides the `duckle` command-line runner for CI, cron, and containers - it bundles the headless runner and the MCP server per platform:

```sh
pip install duckle          # or run ad hoc, no install: uvx duckle --help
```

Pipelines execute as SQL on the DuckDB CLI, so the runner needs a `duckdb` on PATH or `DUCKLE_DUCKDB_BIN` set (`pip install duckdb-cli` is the quickest route). Validation does not:

```sh
duckle validate                 # compile-check every pipeline under ./pipelines
duckle validate --json          # machine-readable, for a CI step
duckle --pipeline my.json       # run one
```

`validate` opens no source and writes no sink, so it needs no engine, no credentials and no network. Exit codes are stable: `0` clean, `1` a real finding (a pipeline failed or did not compile), `2` the runner could not start (bad usage, unreadable file, missing engine).

The binary is about 120 to 180 MB depending on platform (it embeds the headless runner and the bundled MCP server). On first launch you'll be guided through downloading two engines into your app-data directory:

| Engine | Size | Required? | What it powers |
|---|---|---|---|
| **DuckDB CLI** | ~30 MB + extensions | **Yes** - cannot run pipelines without it | Every source / transform / sink that runs as SQL |
| **Duckie AI Assistant** | ~1.1 GB (llama-server + Qwen 2.5 Coder 1.5B GGUF) | Optional | The chat sidebar that generates pipelines from natural language |

App-data location:
- Windows: `%APPDATA%\io.duckle.app\engines\`
- macOS: `~/Library/Application Support/io.duckle.app/engines/`
- Linux: `~/.config/io.duckle.app/engines/`

Delete the `engines/` folder if you ever want to force a fresh install.

---

## Run your first pipeline

A worked example using the bundled `samples/orders.csv` data.

### 1. Add a source

- Open the **Components** sidebar (left). Click **Sources -> Files -> CSV**.
- Drag it onto the canvas.
- In the right-side Properties panel (double-click a node to open it):
  - **Path**: browse to `samples/orders.csv`
  - Click **Autodetect schema** - the **Schema** tab fills in column types from the file, the **Preview** tab shows the first 20 rows.

### 2. Add a transform

- **Components -> Transforms -> Rows -> Filter**. Drag onto canvas.
- Wire the CSV source's `main` output port to the Filter's `main` input.
- In Properties:
  - **Predicate**: `status = 'paid'` (you can write raw SQL or use the visual builder)
  - Filter has two output ports: `pass` (rows matching) and `reject` (rows that don't).

### 3. Add a sink

- **Components -> Sinks -> Files -> Parquet**.
- Wire Filter's `pass` port to the Parquet sink.
- **Path**: `paid_orders.parquet`. **Write mode**: `overwrite`. **Compression**: `zstd`.

### 4. Run it

- Press **Run** in the toolbar. Nodes light up in execution order, and each shows the rows it produced; hover the count for how long the step took.
- Open the **Output** tab (bottom panel) to see per-stage timing.
- Click any node for sampled rows in its **Preview** tab; the **Plan** tab beside **Canvas** shows the generated SQL for every stage.

### 5. Iterate

- Add a **Group By** before the sink to aggregate. Re-run. Sub-second on small data.
- Right-click the canvas to **Add note** for whoever reads the pipeline next, or turn on **Snap to grid**. Select several nodes and right-click one to align or distribute them.
- Select several nodes and right-click one to **Group** them: a named, coloured frame that moves its steps with it. Drag a group by its header, double-click the label to rename it, and use the arrow to **collapse** it to a card; links into and out of a collapsed group are drawn to the card. Deleting a group keeps its steps. Groups are saved in the pipeline file beside the nodes, and a run never reads them.
- After a run, click a link to see the rows that went down it in the **Output** panel. A link from a step's main output shows that step's rows; a link from a **reject** or switch-case port shows the rows that port sent, which no step's preview holds.
- Right-click a link and **Set breakpoint…** to give it a SQL condition, such as `amount < 0`. A run you start in the editor stops after the link's source step when any row going down the link matches, shows the rows that did, and runs nothing past it. Scheduled, headless and deployed runs ignore breakpoints, so a pipeline can be deployed with them still set.
- Right-click the pipeline in the project tree and choose **Generate documentation…** for one HTML page with every step, setting and column, in the order they run. Credentials are left out, so the page can be shared.
- Deleting a pipeline, folder, connection or other item from the project tree moves it to the **Bin** at the top of the tree, with its file and its place in the tree. **Restore** puts it back, a folder with what was in it; **Delete forever** removes it for good.
- Cancel mid-run with the **Stop** button - the DuckDB process is killed cleanly.
- Save your work: **Cmd/Ctrl-S** writes a JSON pipeline file to your workspace folder.

### Or start from a query you already have

**New pipeline -> From SQL**, then paste a `SELECT`. Each CTE becomes a SQL step
named after it, the final `SELECT` becomes the last one, and each table the
query reads becomes a source node to point at your data. The steps still read
each other by name, so the pipeline computes exactly what the query did (a test
runs both and compares the rows). Files named in the query (`FROM
'orders.csv'`) stay in the SQL. A `WITH RECURSIVE` query is kept as one step,
and the node says why.

---

## Where Duckle runs

You build a pipeline on your laptop. The server runs that same file. Nothing is rewritten, exported or converted in between.

```mermaid
flowchart LR
    D["Duckle Desktop<br/>your machine"] -->|deploy, needs admin| W
    B["Console in a browser<br/>your machine"] -->|turn it on, needs operator| W
    W["Workspace on your server<br/>a new schedule lands OFF"] --> C["Scheduler<br/>every 15s, takes what is due"]
    C --> R["It runs<br/>on that box, unattended"]
    R --> O["Run history, logs, metrics,<br/>alerts, and an audit log"]
    O -->|you watch it here| B
```


| | How | What you get |
|---|---|---|
| **Server** | `duckle-runner serve --workspace /srv/pipelines` | Headless web console, cron scheduler, roles, audit log, alerts |
| **Docker** | `docker compose -f docker-compose.web.yml up -d` | The web editor from the published image, `ghcr.io/slothflowlabs/duckle-web`, behind your own ingress; run `duckle-runner serve` in it for the console and its scheduler ([Docker setup](docs/current/installation.md#4-running-the-web-editor-in-docker)) |
| **CI** | `duckle-runner --pipeline p.json` | Any runner. Exit codes and NDJSON logs, nothing to install |
| **Standalone** | **Build Pipeline** | One self-contained executable. Drop it on a box, run it from cron or systemd |
| **Desktop** | The app | Author, debug and inspect. Optional, and never required to run anything |

Nothing here depends on a person's machine being switched on:

- **Pipelines are plain files in git.** Review them in a pull request, roll them back, and let them outlive whoever wrote them. There is no proprietary repository and no exported binary artifact.
- **The console has roles and an audit log,** so more than one person can operate it and you can see who did what.
- **Secrets are not in the pipeline file.** They resolve from the environment or an encrypted per-workspace store at run time.

Working recipes for **AWS (EC2, ECS, EKS)**, **Azure (VM, Container Apps, AKS)** and **Google Cloud (Compute Engine, GKE)**, with manifests and the mistakes worth avoiding, are at **[duckle.org/deploy](https://duckle.org/deploy.html)**. Three things worth knowing before you start:

- On a non-loopback bind with no credential the console starts **unclaimed**, and for 15 minutes it can be claimed by someone holding the **setup code it prints to its own output** when it starts. Reading that output - the terminal, or `docker logs` - is what distinguishes the operator from anyone who can reach the port; the code is 128 bits, new on every restart, and never written to disk. A refused claim is recorded in the audit log, so guessing is visible rather than silent. Pass `--token`, set `DUCKLE_CONSOLE_TOKEN`, or create accounts with `duckle-runner console add-user` to skip the window entirely. An empty value is refused rather than treated as absent, so an unresolved secret fails loudly instead of opening that window. Who can do what, and [how one request is decided](#how-a-request-is-decided), is set out under [Sign-in and roles](#sign-in-and-roles).
- The **scheduler runs in `serve`**, not in the editor. Start the editor with schedules armed and it now says so rather than leaving you to wonder why nothing fired.
- **`GET /healthz`** needs no credential and answers `ok`, so a Kubernetes probe or a load balancer can check liveness without holding a token. Every other route is authenticated, so pointing a probe anywhere else reports the pod unhealthy forever.

### Deploying a pipeline to a running server

`POST /api/deploy` lands a pipeline on a server from wherever it was authored, with the schedule it should eventually run on:

```bash
curl -X POST https://duckle.internal/api/deploy \
  -H "Authorization: Bearer $DUCKLE_TOKEN" \
  -d '{"name":"orders-load",
       "pipeline": '"$(cat orders-load.json)"',
       "schedule":{"intervalMinutes":30}}'
```

Two things are deliberate. **The schedule arrives disabled**, so a cadence someone set while testing on a laptop cannot start firing the moment it reaches production; enabling it is a separate call. And **deploying needs `admin` while enabling needs `operator`**, because a deployed pipeline runs shell and SQL on that host: shipping the code and starting it are two acts, and the audit log records both with the name of whoever did them.

### API keys, for machines

A person signs in and gets a session. A machine has no browser and nobody to rotate a password, so it gets a key of its own:

```bash
duckle-runner console key-add ci-deployer --role admin --expires-days 90
duckle-runner console key-list      # role, state, and when each was last used
duckle-runner console key-revoke ci-deployer
```

A key carries **its own role**, so a deploy runner can be `admin` while a metrics scraper is `viewer`. It is printed once and stored only as a hash, so a lost key is replaced rather than recovered. `key-list` shows when each was last used, which is the question actually worth answering before revoking one, and **revoking takes effect immediately on a console that is already running** rather than at the next restart. Revoked keys are marked rather than deleted, so a key that turns up in an old log can still be named.

Accounts, sessions and keys live in `.duckle/console.db`. An existing `console-users.json` is carried into it on first start and renamed to `.migrated`, so an upgrade neither locks anyone out nor destroys the only copy of a credential store. For the roles, and a diagram of [how one request is decided](#how-a-request-is-decided), see [Sign-in and roles](#sign-in-and-roles).

### Scaling it

`duckle-runner serve` is an ordinary service. Run it on EC2, EKS, a VM or a container next to everything else you operate, and scale it the way you scale any service:

- **More cores.** The engine is parallel and uses every core on the box by default, so a bigger instance is a faster pipeline with no change to the pipeline. Bound it with `DUCKLE_THREADS` when you would rather it did not take the whole machine.
- **Object storage reads.** On DuckDB 2.0, Parquet, DuckDB files and uncompressed CSV over S3 (and other object storage) are read on DuckDB's own pool of I/O threads, 4 per core by default, which reads ahead within the memory limit. JSON and compressed CSV are still read synchronously. `DUCKLE_THREADS` does not bound that pool: `DUCKLE_ASYNC_THREADS` does, and `DUCKLE_READ_AHEAD_DEPTH` sets how far ahead it reads (`0` turns read-ahead off, `-1` is DuckDB's automatic default). Both need DuckDB 2.0, and a run records them in its manifest. The automatic depth grows with `DUCKLE_THREADS`, about four requests in flight per thread, so a small worker on high-latency storage gains most from raising it. Measured through Duckle on 2 threads, reading 104 MB of a 24M-row Parquet file from an S3 stand-in that answers each request after 50 ms: **6.4 s** on DuckDB 1.5.5, **2.1 s** on 2.0 as it ships, and **1.1 s** with `DUCKLE_ASYNC_THREADS=32` and `DUCKLE_READ_AHEAD_DEPTH=32`. A fixed depth is outside DuckDB's memory budget, so depth times the row-group size has to fit in memory.
- **More RAM.** Set `memoryLimitMb` per stage, or a workspace default, and spill to disk past it.
- **More pipelines at once.** `DUCKLE_MAX_CONCURRENT_RUNS` raises how many run together; it ships at 1 so an unattended server stays predictable until you decide otherwise.
- **More machines.** `duckle-runner work` drains a queued batch from as many workers as you start, on as many hosts as you like, each claiming its items under a lock so nothing runs twice. The hosts need shared storage whose locks work: a worker tests that when it starts and refuses to run where they do not, and `work --check` runs just that test.
- **More than one `serve`.** Several `serve` processes can share a workspace. Each works out for itself that a schedule is due and the first to claim the occurrence runs it, so measured with two replicas every occurrence ran once, with the work split between them. Only one pumps publications to their subscribers at a time, and a run started through one can be followed and cancelled through the other. Keep them on one host for now: the console's accounts are SQLite in WAL mode, which is not safe across machines on network storage, so add hosts with `duckle-runner work`. When a replica dies its locks go with it, the others carry on, and within about a minute they mark what it was doing as interrupted. [docs/design/horizontal-scaling.md](docs/design/horizontal-scaling.md) has the measurements and what is left.
- **One scan over many machines.** The **Scale-out Scan** source (`src.scaleout`) splits a scan of Parquet, CSV or JSON files across several DuckDB servers over the Quack protocol. Each server reads its share of the files, filters it and pre-aggregates it (sum, count, min, max, avg); the run combines the shares, and a share whose server fails moves to the next server. The servers read the files themselves, from object storage or a path mounted on each, with their own credentials, and must run the same DuckDB release as Duckle. Each share is fetched by its own process, at the same time: one query naming every server runs them one after another, because DuckDB contacts a Quack server while it is still planning the query. Measured on one 20-core machine with three local servers of 4 threads each: an aggregate over 120M rows of Parquet took **0.63 s** against **0.88 s** for one 4-thread DuckDB, and over 60M rows of CSV **1.34 s** against **2.18 s**. On one machine the servers share its cores; on separate machines each brings its own. It pays when the servers shrink the data: sending back 10% of the rows as they are took 0.93 s against 0.58 s read locally. A run also has a fixed cost of about half a second (checking each server's DuckDB release, listing the files, finishing), so a scan that one machine finishes in a second or two is faster on one machine. Start a server on each machine with `DUCKLE_QUACK_TOKEN=<token> duckle-runner quack-serve --listen 0.0.0.0:9494 --no-tls` on a private network (or `--tls-cert`/`--tls-key` with a certificate the clients trust); it runs this Duckle's DuckDB, so the release lines match, `--init` runs SQL first (a `CREATE SECRET` for the bucket, say), and on Linux with an NVIDIA GPU it loads Sirius the way a run does (`--gpu`), so each share runs on the GPU where Sirius supports the query.
- **One pipeline over many machines.** Switch a run to **Multi-server** and every source DuckDB servers can read (files and object storage by file, Postgres, MySQL and SQLite tables by a key column) is split across them, with the steps after it that work row by row, the aggregates that combine from partials, and a file sink written as one part per server. Everything else runs here, and the run's log says which is which. See [Multi-server mode](#multi-server-mode).
- **Bigger than any box.** Turn on **pushdown** and the query runs verbatim inside Postgres, Oracle, SQL Server or Snowflake. The warehouse does the scan; Duckle keeps the scheduling, lineage, data quality and alerting.
- **Past what one engine scans: DuckDB Scales.** DuckDB Scales (announced 2026-12-01) runs one DuckDB query over many machines, joins included, and is to be open source in the first half of 2027. Today it runs inside Amazon Athena, whose DuckDB engine is in preview: the **Amazon Athena (DuckDB)** source sends a query in DuckDB's SQL to it and reads the result once, and **Run in Athena** runs an `INSERT` or `CREATE TABLE AS` there, over Iceberg tables in the Glue Data Catalog, so the data never leaves AWS. Both go through AWS's `athena` DuckDB extension, which Duckle installs from AWS's extension repository on first use (DuckDB 2.0.1 or later). The AWS account has to be enabled for Athena's DuckDB engine, and the workgroup has to keep query results. Checked here as far as an account allows: the extension loads and the request reaches Athena, which refused the test keys.

Measured, rather than asserted:

- **96,000,000 rows** out of live Postgres to Parquet in **39.9s** ([details](#96m-rows-postgres-to-parquet))
- **Oracle extract at 65.0s**, against 68.6s for python-oracledb with pyarrow on the same machine ([details](#whats-new-in-v061))

What Duckle splits across machines itself is a scan that shrinks the data: filters, and aggregates that combine from partial results. It does not move rows between servers for a distributed join. When you need that, push the work down into the system that has it, Athena's DuckDB engine included, and let Duckle orchestrate around it.

### Multi-server mode

A switch for the whole run. **Single server (optimised)**, the default, runs
everything on this machine. **Multi-server** sends what DuckDB servers can run
to the Quack servers you list, split across them, and runs the rest here.

Set it in Settings (Multi-server), with `duckle-runner --execution multi
--quack-servers w1:9494,w2:9494`, with MCP `run_pipeline` (`execution`,
`quackServers`), or with `DUCKLE_EXECUTION=multi` and `DUCKLE_QUACK_SERVERS`.
The token is read from `DUCKLE_QUACK_TOKEN` (Settings keeps it encrypted), and
`DUCKLE_QUACK_PLAIN_HTTP=1` is for servers started with `--no-tls` on a private
network. Start a server on each machine with `duckle-runner quack-serve`: it
runs this Duckle's DuckDB, so the release lines match.

| Source | Split across the servers | Then, on the servers |
|---|---|---|
| Parquet, CSV, TSV, JSON and JSON Lines files, on disk or in S3, GCS, Azure Blob, MinIO, R2 or B2, named by a glob pattern | By file: file *i* to server *i mod n*, in name order. CSV and JSON are read with the types the whole pattern gives, not each server's sniff | The row-by-row steps after the source (Filter, Project, Rename, Cast, Add Column, Python Expression, the string, number, date, JSON, text and array functions), then an Aggregate whose functions combine from partials (count, sum, min, max, avg), or a Parquet, CSV or JSON sink |
| A Postgres, CockroachDB, MySQL, MariaDB or SQLite table (or a Postgres or MySQL query) | By ranges of the node's **Split column**, a whole-number key read for its bounds here. Rows with no key go to the last range | The same |

- **Sinks.** A Parquet, CSV or JSON sink after the servers' steps is written by
  every server as its own part, so the rows never come back: the sink's path
  becomes a folder of `part-0.parquet`, `part-1.parquet` and so on, one per
  server. Overwrite replaces those parts by name. A run that would leave older
  parts it does not replace, after the server list shrank, fails and names
  them, because Duckle cannot delete files in object storage; Append adds parts
  named by the run, and Error if exists refuses a folder that holds anything.
- **What runs here.** Joins, sorts, windows, distinct, limits and anything else
  that needs every row in one place; the API, streaming, SaaS, NoSQL, warehouse
  and vector connectors, which Duckle reads itself; and a source whose rows
  nothing after it shrinks, because sending every row back costs more than
  reading it here (10% of 120M Parquet rows back from three servers took 0.93 s
  against 0.58 s read locally). A source whose settings name a run variable
  runs here too, because the value is set while the run goes and no server
  has it. The run's log names every source it read here, and why.
- **No credential leaves this machine.** Quack keeps what a client sets, a
  temporary secret included, for every later client of that server, so none is
  sent. Each server reads files and opens databases with its own credentials:
  an S3 secret in its `--init`, `PGPASSWORD` or `MYSQL_PWD` in the environment it
  starts from, or `~/.pgpass`. A server that cannot open the database, or does
  not see this machine's files at a local path, means that source is read here.
- **Failures.** Every server is asked for its DuckDB release first; one that
  does not answer on this engine's release line is left out and named. A share
  whose server fails moves to the next server. With no server answering, the
  sources are read here, as on a single server.
- **Cost.** Checking the servers and listing the files adds about half a second
  to a run, so a pipeline one machine finishes in a second or two is faster on
  Single server. The splitting is the Scale-out Scan's, measured in
  [docs/design/horizontal-scaling.md](docs/design/horizontal-scaling.md) (E6 to
  E8): on one machine the servers share its cores, and on separate machines
  each brings its own.
- Not split yet: Delta, Iceberg and DuckLake tables, whose deletes live beside
  their data files, so a server reading raw files would bring back deleted rows.

## Server deployment (Build Pipeline)

> Want the studio to publish straight to a running server instead? That is the other
> route: connect a server once, then **Deploy to a server** from the editor. Step by step
> in [docs/current/server-deployment.md](docs/current/server-deployment.md).
>
> Promoting from CI instead, or driving Duckle from Airflow, Dagster or Temporal? See
> [docs/current/ci-and-orchestration.md](docs/current/ci-and-orchestration.md), with
> copyable GitHub Actions and GitLab CI templates in [docs/ci/](docs/ci/).
>
> Want to know exactly what crosses the wire, and where every credential is stored?
> [docs/current/client-server-architecture.md](docs/current/client-server-architecture.md)
> is the diagrammed answer, sharp edges included.

The in-app scheduler runs only while Duckle is open. To run a pipeline on a server with no desktop app, **Build Pipeline** turns it into ONE self-contained executable - the equivalent of a standalone "Job".

Right-click a pipeline (in the project tree or on the canvas) and choose **Build Pipeline**. The output is a single file named after the pipeline (`orders_etl.exe` on Windows, `orders_etl` on macOS / Linux) that embeds everything it needs:

- the headless execution engine,
- the DuckDB CLI,
- only the DuckDB extensions that pipeline's components actually use,
- the resolved pipeline (context variables substituted, routines inlined),
- its secrets (see below).

On first run it self-extracts to a temp cache and uses its **own** embedded DuckDB, so the server needs nothing installed - no Duckle, no DuckDB. There is no folder to copy, no `run.sh`, and no separate runner download. A CSV-to-CSV pipeline builds to about 28 MB; only the extensions a pipeline uses are bundled, so the file stays lean.

```bash
./orders_etl            # or orders_etl.exe on Windows
```

The process exits `0` on success and non-zero on failure, and writes the same NDJSON run logs under `logs/` (Splunk / Dynatrace friendly).

**Build options**

| Option | What it does |
|---|---|
| **Target OS** | Pick **Windows**, **Linux**, or **macOS** in the build dialog. The native OS always builds; a **Linux** server file can be cross-built from any host (the Linux engine is bundled for you), while a macOS file can only be produced on a Mac. Appending the payload makes the file unsigned, so do not codesign / Authenticode-sign it. |
| **Context** | Pick a context at build time; its non-secret variables are baked into the pipeline. |
| **Secrets: Environment** | Each secret becomes a `${ENV:KEY}` placeholder, so nothing sensitive is written into the file. The runner resolves real environment variables first, then a `secrets.env` (KEY=VALUE lines) placed next to the file. |
| **Secrets: Passphrase** | Secrets are encrypted inside the file with AES-256-GCM, decrypted at run time from the `DUCKLE_BUNDLE_PASSPHRASE` environment variable. |

**Schedule it** with whatever the server already has - point the OS scheduler straight at the file:

```cron
# Linux cron - run every day at 02:00
0 2 * * * /opt/duckle/orders_etl >> /var/log/orders_etl.log 2>&1
```

On Windows use **Task Scheduler**; on macOS a **launchd** plist; on Linux a **systemd** timer. Full examples in [docs/current/scheduler.md](docs/current/scheduler.md).

**Run against an existing workspace** - the same embedded headless runner can also execute a pipeline JSON directly, resolving context the way the app does:

```bash
duckle-runner --pipeline /path/to/pipeline.json [--workspace /path/to/workspace] [--duckdb /path/to/duckdb]
```

### Continuous mode (`follow`)

A scheduled pipeline already consumes a stream without gaps: a source that
tracks its position (`src.kafka` with `trackOffset`, `xf.incremental`) resumes
where the last **successful** run stopped. What a schedule cannot give is
latency - the scheduler wakes every 15 seconds, and every run pays process
start, DuckDB resolution and document parsing again.

`follow` keeps the same execution model and removes that per-batch overhead.
The document is read and resolved once, the engine is built once, and the
pipeline then runs in a loop. Each pass is one micro-batch:

```bash
duckle-runner follow /path/to/pipeline.json --idle-ms 500
```

| Flag | Meaning |
|---|---|
| `--idle-ms N` | wait N ms after a pass whose sinks wrote nothing (default 1000) |
| `--max-batches N` | stop after N passes (default: until stopped) |
| `--on-error stop\|continue` | stop on a failed batch (default), or keep going |

**A failed batch never advances the source position.** The position is queued
during the run and written only when the run reaches `ok`, which is after every
sink has written - so a failure anywhere, transform, quality gate or sink,
leaves the position where it was and the next pass re-reads exactly the records
that did not land. Killing the process is safe for the same reason; `Ctrl-C`
finishes the batch in hand first, which only saves you a truncated output file.

That ordering is the difference between a correct micro-batch loop and a lossy
one, so it is covered by a regression test that fails if the position ever
advances past a batch that did not land.

#### Broadcasting rows to WebSocket consumers

The **WebSocket server** sink (`snk.wsserver`) holds a port open and sends each
row a pass produces, as one JSON message, to every consumer connected to
`ws://host:port/path`: a browser dashboard, another service. The follow loop owns
the listener, so the port stays open and consumers stay connected from one pass
to the next; a single run has nobody to send to and refuses the step.

What it promises is stated rather than left to be discovered:

- **A broadcast is not a delivery.** A consumer that connects late, or is
  dropped, misses those rows, and there is no replay. For rows that must arrive,
  publish them somewhere durable.
- **A slow consumer cannot stall the pipeline.** Each consumer has a bounded
  queue (**Queue per consumer**, 1,000 by default), and one that cannot keep up
  loses its oldest queued rows. The pass report says how many. Waiting instead
  would hold the pass, and with it the follower's position, so one slow browser
  could stop ingestion.
- **Nobody connected is a successful pass.** The position moves on either way.

### Masking what you look at, not what you write

A pipeline's sinks can be perfectly governed and its data still be read off a
screen. Previews, profiles, reject rows, error bodies, API responses and the
rows an MCP tool hands an agent are all places production person-data appears
without anyone's permissions being wrong.

Tag the column in the schema:

```json
{ "name": "email",      "type": "string", "tags": ["pii"] }
{ "name": "api_secret", "type": "string", "tags": ["secret"] }
```

| tag | what an inspection surface shows |
|---|---|
| `secret` | `***`, always, whatever else the column is tagged |
| `pii` | a short stable digest, so rows stay distinguishable without the value appearing |
| `mask:null` / `mask:last4` / `mask:redact` / `mask:hash` | picked explicitly |

**It never changes what the pipeline writes.** The sink still receives the real
value, because the sink is governed by policy and the screen is not. Changing
written data is what `qa.mask` is for.

Masking happens as the previews are assembled, so the desktop panel, the CLI,
the console API and MCP are consistent by construction rather than by four
callers remembering. Both execution paths are covered, and there is a test for
each - a masking point wired into only one of them would leak on the other.

Nothing is inferred from a column name. A heuristic that masked `company_name`
because it contains "name" would teach people to distrust the masking, and one
that quietly failed to mask something would be worse.

### Schedules in a named time zone

A cron expression is civil time: `0 3 * * *` means three in the morning as a
person reads a clock. With no zone set that is the machine's clock, which is
what every existing schedule already means. Set one and it stops depending on
where the runner is deployed:

```yaml
timezone: Europe/Brussels
```

A Brussels registry pipeline stays at 03:00 Brussels whether the container runs
on UTC or the operator is watching from another continent. An unknown zone is
**refused when you save it**, not at fire time, so `Europe/Brussel` is a typo
you see rather than a job quietly running on UTC for a quarter.

**Daylight saving is decided, not discovered.** Twice a year a civil time is not
a single instant, so both cases are pinned and tested:

| case | what happens |
|---|---|
| the clock skips it (spring) | the occurrence is **skipped**, and the skip is reported. A job asked to run at 02:30 on a day with no 02:30 has not been missed by the scheduler; the day was short. It is not nudged to 03:30. |
| the clock repeats it (autumn) | it fires **once, at the earlier** of the two instants |

**Intervals are untouched.** `every 24 hours` is an elapsed duration, not "the
same clock time tomorrow", and a zone must not quietly turn one into the other.

Both schedulers - the desktop one and the web console's - now evaluate through
the same code. They disagreed once before, and the way it showed up was one
expression firing at two different times depending on which surface owned it.

**Days a schedule must not fire on** are a small calendar rather than a holiday
provider:

```yaml
exclude:
  weekdays: [sunday]
  dates: [2026-12-25]
```

The dates are civil dates **in the schedule's own zone**, which is why this
belongs with time zones rather than beside them: a schedule at 00:30 Brussels on
the 25th is 23:30 UTC on the 24th, so a UTC-based check would exclude the wrong
day. A skipped occurrence is reported rather than merely not happening, and a
misspelled weekday or date is refused when you save it - "sundy" excludes
nothing, which looks exactly like no exclusion at all until the day arrives.

Real holiday calendars vary by country, region and year; a first version that
tried to know them would be wrong somewhere and confidently so. A date list is
something an operator can check by reading it.

### When a run is still going, or was missed

Each schedule says what becomes of an occurrence that comes due while its previous run is still going:

| `overlap` | what happens |
|---|---|
| `skip` (default) | it is recorded as skipped, with the reason. What every schedule did before. |
| `queue` | it waits, and runs once the previous run ends. One waits at most: a scheduled run is not told which occurrence it is, so a second waiting run would repeat the first with the same inputs. |
| `replace` | the previous run is stopped and this one runs. Only a run a schedule started is stopped: a run a person started finishes, and the occurrence waits for it. |
| `allow` | it runs alongside. Resource pools still apply. |

And of the cron occurrences that came due while nothing was there to run them, the server down or the app closed:

| `misfire` | what happens |
|---|---|
| `skip` (default) | each is recorded as skipped. |
| `latest` | only the newest runs. |
| `all` | each runs, oldest first, within `catchup: { maxCatchupRuns: 31, maxCatchupAgeDays: 45 }`. When there are more, the newest are kept. |

A machine that slept with the scheduler running still runs the occurrence it was waiting for when it wakes; `misfire` decides the ones after it.

Every outcome of a cron schedule goes into the occurrence ledger (`.duckle/occurrences.ndjson`), so "it was skipped" and "nothing happened" are never the same silence. A waiting occurrence is held there too, not in memory, so one that was waiting when the server stopped still runs when it comes back; that is the only record an interval schedule writes, since a sub-minute one would otherwise add a line per tick. The policies are set on the console's Schedules tab, through the schedule API, or in the `schedule` of a deploy. A value that is not one of a policy's names is refused, not read as the default:

```bash
curl -X POST https://duckle.internal/api/schedules \
  -H "Authorization: Bearer $DUCKLE_TOKEN" \
  -d '{"id":"orders-load","enabled":true,"cron":"0 3 * * *","overlap":"queue","misfire":"latest"}'
```

`duckle-runner serve` honours all of them, and so does the desktop app's own scheduler, set in its Schedules dialog. The desktop works out what it missed from the last occurrence that ran or was skipped on the workspace, whichever scheduler decided it, and records each missed one, skipped or run, in the same ledger. A waiting occurrence is kept there as well, so one left waiting when the app closed runs when it starts again.

### Typed pipeline parameters

A pipeline can declare what it takes, and the contract is checked once for every
surface rather than separately by each:

```json
"parameters": {
  "jurisdiction":   { "type": "string",  "enum": ["BE","NL","GB"], "required": true },
  "effective_date": { "type": "date",    "required": true },
  "full_refresh":   { "type": "boolean", "default": "false" },
  "max_companies":  { "type": "integer", "minimum": 1 },
  "api_token":      { "type": "secret",  "required": true }
}
```

Types: `string`, `integer`, `number`, `boolean`, `date`, `datetime`, `secret`.
Constraints: `required`, `default`, `enum`, `minimum`, `maximum`, `pattern`,
`description`.

From the command line, one `--param` per value:

```bash
duckle-runner nightly.json --param jurisdiction=BE --param effective_date=2026-01-31
```

They go through the same check as every other surface, so `--param
jurisdiction=FR` stops before anything runs (`jurisdiction is "FR", which is not
one of the accepted values`). A `--param` without `=`, or the same name twice, is
a usage error rather than a guess at which was meant, and the run record gives
their source as `--param`.

In the editor, desktop or web, **Run** opens a form with a control for each
declared parameter: a list for an `enum`, true / false for a `boolean`, a date
or date-time picker, a number field that knows its `minimum` and `maximum`, and a
masked field for a `secret`, each with its `description`. A blank field sends
nothing, so the declared `default` applies and a `required` one is refused
(`run_date is required`). The values go to the engine rather than being
substituted in the browser, so a run started from the editor is held to the
contract like any other, and the pipeline's `maxRunSeconds` and `resourcePool`
apply to it too. A value a context gives a declared parameter is filled in for
you to keep or change.

A schedule can bind values too: the Schedules dialog shows the same controls
under **Parameters**, and every run the schedule starts is given them, checked
against the contract like any other value, on the desktop scheduler and under
`duckle-runner serve` alike. A blank field uses the pipeline's default. Through
the console's API a schedule takes them as `"params": { "region": "us" }`, and a
save that does not mention `params` keeps the ones the schedule has. A schedule
that runs a plan binds none itself: each pipeline in a plan has its own contract,
so its values live on the plan's steps (see [Plans](#plans-several-pipelines-in-an-order-you-chose)).

**Where a value came from is kept.** When two surfaces bind the same parameter -
a schedule and the run that starts, say - the later one wins, which is a
documented rule and not a clever one. What is not thrown away is that something
was displaced:

```json
{ "name": "jurisdiction", "value": "NL", "source": "run input", "overrode": ["schedule"] }
```

Only a *differing* value counts as an override. Two places binding a parameter
to the same value is a duplicate and harmless; recording both alike would bury
the case that matters in the noise of the one that does not. The record lands on
the run receipt, so "was this deliberately overridden, or bound twice by
accident?" is answerable after the fact rather than only while it happens. A
secret is `***` here for exactly the reason it is elsewhere - a provenance record
must not become the one place a credential is written down.

**Validated at one boundary.** Every surface - desktop, console, CLI, HTTP API,
MCP, scheduler, Plans - reaches substitution through the same function, so the
contract is enforced there. Validating per surface is how the desktop ends up
accepting a value the scheduler refuses, and the bug is then in neither of them.

**Every problem at once**, with a stable code (`param:unknown`, `param:missing`,
`param:type`, `param:enum`, `param:range`, `param:pattern`) and what was wanted.
A form filling in one mistake per round trip is not a contract, it is a
guessing game. An undeclared name is refused rather than ignored, with the near
names suggested - a typo is far more likely than a new parameter, and a silently
ignored one means the run used the default and nobody noticed.

**`secret` is a declared type, not a guess from the name.** A secret value never
reaches run history, and a constraint failure on one never echoes the value into
an error message. In history it is replaced rather than dropped, because a
missing key reads as "never supplied" and "was this run given a token?" is worth
being able to answer.

A pipeline that declares nothing behaves exactly as before: any unresolved
`${name}` is simply prompted for.

### Is this SQL right? (`sql check`)

```bash
duckle-runner sql check pipeline.json [--node q] [--format json|junit|sarif]
```

```text
skip  src                src.csv has no SQL to check
skip  pg                 src.postgres sends its SQL to the remote system, so DuckDB cannot
                         validate it. Checking it here would say nothing true about that dialect.
hint  pg                 more than one statement: a source sends ONE query, wrapped as
                         `SELECT * FROM (...)`, so anything after the first semicolon is a
                         syntax error rather than a second step
FAIL  q                  2:12: Referenced column "amountt" not found in FROM clause!  (did you mean amount?)
skip  out                node "out" is a sink stage, which produces no relation to describe - and
                         running it to find out would perform its writes

4 node(s) checked, 2 problem(s)
```

Every SQL-bearing node is bound against the columns its upstreams actually
produce, **before anything runs**, and the output schema each node infers is
carried forward to the next. Nothing with effects is executed: a sink is refused
rather than run to see what it returns, and only a plain derived view is bound.

**The diagnostics were always there and were being thrown away.** DuckDB already
says which column, where, and what it thinks you meant; all of it was collapsed
into one error string, so the editor could report only that a node did not
resolve. The candidate list is the most useful part and was the first thing lost.

**A wrong position is worse than none.** The position DuckDB reports is an offset
into the SQL Duckle *compiled*, not the SQL you wrote - and DuckDB truncates the
line it echoes for any wide statement, which Duckle's always is. So the position
is recovered by finding the named token in your own SQL, and only when it occurs
exactly once. Twice, and there is no position at all rather than a confident
guess at the first one.

**A source's query is not checked, and says so.** It runs on Postgres or
BigQuery; binding it against DuckDB would either reject valid SQL or accept
invalid SQL, and either way the answer would be about the wrong engine. "Not
checked" and "checked and clean" never read the same.

**But some things are wrong in every dialect.** An unclosed quote, an unbalanced
parenthesis, a second statement where exactly one query is sent, a `DELETE` in a
position that reads rows, a `${placeholder}` nothing substituted. Those are
reported as `hint` on a node that still says it was not validated - the round
trip to the remote system tells you the same thing, slower, in a message about a
token far from the mistake. Nothing here guesses at a dialect: `ARRAY_AGG`,
`QUALIFY`, `LISTAGG`, `toDateTime` and `GENERATE_UUID()` are left alone, because
checking Postgres SQL with anything other than Postgres tells you about the
checker rather than about your query. A test asserts exactly that.

**The editor shows them.** Selecting a node runs the same bind and puts what
DuckDB said above the form - the position in your own SQL, and the column it
suggests instead:

```text
2:12  Referenced column "amountt" not found in FROM clause!  did you mean amount?
```

Cleared as soon as the node binds again, because a stale error under a line the
author has already fixed is worse than no error at all.

**And what could come next.** `complete_node_sql` suggests upstream columns with
their types, the relations the node can read, the pipeline's declared parameters,
DuckDB's functions and keywords - ranked for the position:

```text
SELECT reg          ->  column region (String)   ${region_filter}   regexp_escape(
SELECT * FROM       ->  input   src              (relations only)
WHERE x = ${re      ->  ${region_filter}         (nothing else can be meant)
```

A column beats a function where a column belongs, a prefix beats a substring, and
the list is stable between identical edits - a list that reshuffles between
keystrokes is one nobody builds muscle memory against.

**It never runs your SQL.** The only thing read from DuckDB is its own function
list, cached for the process; the columns come from the caller. That is what lets
it answer on every keystroke when the bind cannot.

**The editor uses it.** A SQL field suggests as you type, with arrow keys, Enter
or Tab to accept, Escape to dismiss and Ctrl-Space to ask at a fresh position. It
is still a plain textarea: swapping it for a code editor to add completion would
change everything about typing in order to change one thing. Requests are
debounced, and a reply for an earlier keystroke is discarded rather than shown -
it describes text that is no longer there.

Same analysis from `duckle-runner sql check`, the MCP tools `check_node_sql` and
`complete_node_sql`, and both editors - one function, so they cannot come to
disagree. SARIF carries a real
`region`, so a code-scanning viewer jumps to the token.

### OpenLineage export

Drop an `openlineage.json` in the workspace and every run emits START and a
terminal event. No file means no events, no local writes and no network.

```json
{ "namespace": "prod-eu", "endpoint": "http://marquez:5000/api/v1/lineage" }
```

```text
START    | prod-eu/nightly | runId 79f0c574-56ee-5025-b0f4-addee7acb28a
COMPLETE | prod-eu/nightly | runId 79f0c574-56ee-5025-b0f4-addee7acb28a
   outputs: file  ${workspace}/data/curated.parquet  rowCount 3  unresolved
```

**Emitted from `retry::begin` and `retry::finish`**, which every execution
surface already goes through - the desktop, the console, the CLI, MCP, the
scheduler and Plans. A feed covering six of eight surfaces is one nobody can
reason about, because the missing runs look like runs that never happened.

**The run id is derived, not random.** OpenLineage requires a UUID and Duckle's
ids are readable strings, so they are mapped by name: START and COMPLETE are
emitted by different calls and must agree, or a collector shows two unrelated
runs and no completed one. The original id travels in a facet.

**`interrupted` is ABORT, not FAIL** - the run stopped being observed, it did
not fail, and a consumer that treats those the same re-runs work that may have
finished.

**A run-time reference is marked, not asserted.** A dataset name still holding a
`${...}` does not address a single dataset, and it is emitted with
`unresolved: true` rather than silently joining to the wrong thing in someone's
graph. Datasets come from the catalog joined to the receipt **by node id**, so a
node the run never reached is not reported as touched: absent is not zero. A run
that finds the catalog missing or out of date builds it, so a new workspace needs
no `catalog build` before its events name anything.

**Telemetry cannot fail a run.** Events are appended to
`logs/openlineage.ndjson` first and only then POSTed, so a collector that is
down costs one short timeout and the events are already durable. Catalog asset
ids are credential-free by construction; query strings are stripped on top of
that, so a signed URL never carries its signature off the machine.
`hashDatasetNames` replaces names with a digest and keeps the namespace, for an
organisation that wants the shape of its graph in a shared tool without the
table names.

### Alerting without scraping the UI (`/metrics`, `/readyz`)

```bash
curl -H "Authorization: Bearer $TOKEN" http://console:8080/metrics
curl http://console:8080/readyz      # no credential; so does /healthz
```

```text
duckle_run_last_status{pipeline="nightly"} 0
duckle_run_last_duration_seconds{pipeline="nightly"} 12.4
duckle_node_last_duration_seconds{pipeline="nightly",node="extract",component="src.rest"} 9.1
duckle_node_last_rows{pipeline="nightly",node="load",component="snk.parquet"} 4200
duckle_runs_window{pipeline="nightly",status="error"} 3
duckle_run_permits_total 4
duckle_run_permits_free 0
duckle_runs_in_flight 4
duckle_scheduler_seconds_since_tick 9
```

The run-history half is rendered by the engine, the same function that writes
`logs/duckle_metrics.prom` for a node_exporter textfile collector - so the
endpoint and the file cannot come to disagree about what a series means. What
the endpoint adds is what a file cannot carry: what this process is doing right
now. `duckle_run_permits_free` at zero for any length of time is runs queueing,
and `duckle_scheduler_seconds_since_tick` growing past a few tick intervals is a
scheduler that has stopped: no schedule is firing.

**Liveness and readiness are separate**, because they fail differently and an
orchestrator acts differently on each: a process that is alive but not ready
should stop receiving traffic, not be restarted. `/readyz` writes and deletes a
probe file under `.duckle/`, so it catches a read-only mount or a full disk - the
states that stop runs being recorded while every read still succeeds. It checks
nothing external: a source being down is not this server being unready. On
`serve` it also checks the scheduler: a scheduler thread that has died or hung
leaves the console answering every request while no schedule fires, which from
outside looks exactly like a quiet night. Five missed ticks, and never under a
minute, answer 503 naming it. The web editor schedules nothing and is not held
to it.

**Both probes are unauthenticated; `/metrics` is not.** A probe says the process
is up and tells an anonymous caller nothing else. Pipeline names are the shape of
someone's business, so a scraper sends the same bearer token any other API client
does.

**Labels are bounded**, and when the budget bites it says so:
`duckle_metrics_pipelines_omitted` above zero means those pipelines are not being
monitored. Nothing prunes `runs/`, so a workspace that has ever run thousands of
pipelines would otherwise emit thousands of label values forever.

### External components

An iXBRL parser, an OCR adapter, a country-specific registry reader - Duckle
should not contain all of those, and they should not have to be escape hatches
either. Drop one in `<workspace>/components/<name>/`:

```json
{ "id": "ext.upper", "version": "1.0.0", "label": "Uppercase (external)",
  "inputs": [{"name": "main"}], "outputs": [{"name": "main"}],
  "properties": { "sections": [ ... ] },
  "runtime": { "command": ["python", "run.py"], "timeoutSecs": 60, "lock": "requirements.txt" } }
```

and use `ext.upper` like any other component. A component reads a JSON control
message on stdin, reads and writes **Parquet**, and answers with JSON:

```python
req = json.load(sys.stdin)
# req["inputs"]["main"], req["output"], req["properties"]
print(json.dumps({"ok": True, "rows": n}))
```

**Bulk data is Arrow IPC or Parquet, never row JSON.** A component says what it
can handle, best first, and the host picks:

```json
"runtime": { "command": ["python", "run.py"], "interchange": ["arrow", "parquet"] }
```

```python
if req["format"] == "arrow":
    with open(req["inputs"]["main"], "rb") as f:
        table = ipc.open_stream(f).read_all()      # the STREAM format, .arrows
```

Arrow IPC needs DuckDB's `arrow` extension, which is a **community** one -
`INSTALL arrow` from the core repository 404s - so it may be unavailable on a
machine with no network. The host probes once and falls back to Parquet rather
than failing a run over an interchange preference. A component that never
mentions `interchange` gets Parquet, exactly as before.

What DuckDB writes is the Arrow IPC **stream** format, so a component reaches for
`open_stream`, not `open_file`; the files are named `.arrows` so the name does
not promise the other one. Control messages stay JSON because they are small and
structured.

**Sources and sinks too, not only transforms.** The ports a component declares
decide what it is: no inputs is a source, no outputs is a sink.

```text
  g   ok (5 rows) - ext.gen: 5 row(s) -> g
  e   ok          - ext.emit: 5 row(s) delivered
```

A sink has delivered its rows somewhere Duckle does not model - an API, a queue,
a file of its own - and has no relation to hand back, so it is not asked for one.
Requiring one failed a sink that had already done its job.

**Rows it cannot handle go to the reject port**, on the same `__reject` contract
every built-in uses, so a downstream edge reads them identically whoever wrote
the component:

```python
con.execute(f"COPY (SELECT * FROM read_parquet(?) WHERE name IS NULL) "
            f"TO '{req['reject']}' (FORMAT PARQUET)", [src])
```

A component that writes no rejects still gets an empty reject relation with the
right columns. Without it, wiring the port to a component that happens never to
reject fails the run with `Table with name v__reject does not exist` - and
"this component rejects nothing" is an ordinary thing for a component to be.

**An external id must start with `ext.`**, so a component can never shadow a
built-in one. A component called `xf.filter` that quietly replaced the real one
would be the worst failure this could have.

**Policy gates them like anything else.** `components.deny: ["ext.*"]` refuses
the family; the existing denylist covers external components by construction
rather than by remembering to.

**Declared, not discovered by running.** Ports, properties and version come from
the manifest, so "what components exist here" never means executing third-party
code. `duckle-runner components external` lists them with their manifest and lock
hashes.

**They appear in the palette.** Opening a workspace loads its external
components into an **External** category - their own, rather than mixed into
Sources and Transforms, because a component Duckle did not write should be
visibly not one Duckle wrote. The property form comes from the component's own
manifest, so a tile you can drop is a tile you can configure. `kind` is derived
from the declared ports: no inputs is a source, no outputs is a sink.

Both editors get the same list from the same endpoint, and MCP's
`list_components` includes them when given a `workspace` - so an agent asking
what it can build with sees what the workspace installed, not only what was
compiled in.

**A component that hangs is killed** at its declared timeout, and a manifest that
does not parse is reported rather than silently missing from the list.

**Does your component behave?**

```bash
duckle-runner components conform ext.upper --workspace .
```

```text
  pass         schema validation    id, version and runtime.command are declared; 1 input, 1 output
  pass         initialize           answered without doing the work
  pass         interchange          declares arrow, parquet; this host would use arrow
  pass         empty typed input    zero rows in, zero rows out, with a readable schema
  pass         large batch          200000 rows in, 200000 out, in 0.9s
  pass         crash cleanup        reported the failure: IO Error: No files found ...
  pass         secret redaction     the request carries property values and paths, no credentials
  pass         cancellation         killed after 60s; the host enforces this bound
  pass         reject output        wrote 2 rejected row(s) the host can read
  pass         artifact lineage     1 artifact(s) exist and hash as declared (29 bytes)
```

Real invocations through the same code the engine uses, so "conforming" means
what the engine will actually do. Against a deliberately broken component it
reports what is wrong and exits 1:

```text
  FAIL  empty typed input   reported success but wrote no output; zero rows is still a table
  FAIL  crash cleanup       reported success on an input that does not exist
```

**A case for something the host cannot do says `unsupported`**, not `pass`. A
green tick for a feature nobody built is the most misleading result a
conformance kit can produce - and it is not a failure either, or every component
would look broken because the host is incomplete.

**A lifecycle, not just a call.** A component may answer an `initialize` - a
configuration check that must not do the work - and may report progress while it
runs:

```python
if req.get("phase") == "initialize":
    emit({"type": "result", "ok": True}); raise SystemExit(0)
emit({"type": "progress", "rows": n, "fraction": 0.5, "message": "stage 2 of 4"})
```

```text
  w ext.slow: 1 row(s), 50%, stage 2 of 4
  w ext.slow: 2 row(s), 75%, stage 3 of 4
```

A component written before progress existed emits one `{"ok": true}` and keeps
working unchanged - a bare object carrying `ok` is still a result. A stray log
line is ignored rather than treated as a malformed one.

**Cancelling stops the process.** A portable in-band cancel would require every
component to read stdin as a live stream while working, which the simple case -
`json.load(sys.stdin)` - cannot do; so the host terminates it and cleans up its
own files. A component that outlives its declared timeout is killed the same way:

```text
error: ext.slow: did not finish within 1s
```

**Files are referenced, not streamed.** A document, a model or a report is a
file: the component writes it into the directory the host provides and names it
back, and the run's provenance records where it is and what it hashed to.

```python
open(os.path.join(req["artifactDir"], "summary.md"), "wb").write(body)
print(json.dumps({"ok": True, "artifacts": [
    {"uri": "summary.md", "hash": hashlib.sha256(body).hexdigest(),
     "mediaType": "text/markdown", "role": "report"}]}))
```

```json
"artifacts": [ { "nodeId": "r", "uri": ".../artifacts/<run>/r/summary.md",
                 "hash": "2c678098…", "mediaType": "text/markdown",
                 "role": "report", "bytes": 29 } ]
```

**A declared hash is verified, never trusted** - a hash a component asserts about
its own output is worth nothing if nobody checks it, and being able to tell later
that the file changed is the whole reason to record one. A component that
declares a file it did not write, or one whose hash does not match, fails the
run. Declare no hash and the host computes it.

**Every run records what it ran against.** The receipt carries each external
component the pipeline names with its manifest and lock hashes:

```json
"components": [ { "id": "ext.upper", "version": "1.0.0",
                  "manifestHash": "56c3b085...", "lockHash": "984849a1..." } ]
```

The hash is the point, not the version: a component edited in place keeps its
version, which is exactly the case worth being able to detect. A component the
pipeline names and the workspace does not have is recorded as `missing` rather
than omitted - an absent entry is indistinguishable from a run that used no
external components at all.

### Chunked, resumable extraction

A single query over a billion-row table holds a snapshot for hours, fails near
the end and restarts from zero. Declare how it should be split:

```json
{ "chunking": { "type": "range", "column": "company_id", "chunkSize": 1000000, "concurrency": 4 } }
```

```bash
duckle-runner source plan    pipelines/big.json --node src
duckle-runner source extract pipelines/big.json --node src
```

```text
strategy    range on company_id
chunks      5          concurrency 4
snapshot    best effort - each chunk reads when it runs
fallback    one query, as today, if chunking is removed

note        chunks are separate queries: a row written while the extract runs is in
            one chunk or none. This source cannot pin a snapshot across them.

  1..1000000       company_id >= 1 AND company_id < 1000001
  4000001..4200000 company_id >= 4000001 AND company_id <= 4200000
```

Range, time and hash strategies. **Refusing is the feature**: a connector that
cannot give stable semantics is told so rather than emulated, a key with NULLs is
refused with the row count it would silently lose, and a column name that is not
a plain identifier is refused rather than escaped, because a pipeline file is not
a trusted source of SQL fragments. Hash bucketing is spelled out per family -
`hashtext`, `ORA_HASH`, `CHECKSUM`, `CRC32` - because getting it wrong does not
error, it silently produces overlapping or empty buckets.

**The extent of the key is asked of the source**, through the same engine the
extract will use, so the probe reaches the source the way the extract does
rather than by a second path that could succeed where the extract then fails.
`--min` / `--max` / `--nulls` override it, and are what to reach for when this
machine cannot see the database. Numbers typed in once are right once: a table
grows, and nothing notices.

**A chunk is a slice, so it is the same ledger.** `source extract` writes one
entry per chunk into the ledger a partitioned backfill uses, and everything
around it comes from there rather than from a second executor: claiming,
bounded concurrency, resource-pool admission, reuse of an identical occurrence,
restart reconciliation, run ids and receipts. `backfill status <id>` shows a
chunked extract, and `backfill retry <id>` resumes one - neither of them knows
it is an extract, which is the point. Only the generator differs: a partition
binds a time window, a chunk binds a predicate.

**"The query finished" is not "the chunk succeeded."**

```text
query completed -> part fsynced, hashed, renamed into place -> slice succeeds
```

A process that dies between the read and the commit would otherwise leave a
chunk marked done whose part is not there, and the retry that exists to fix
exactly that would skip it - silently, after an hour of database time. So the
part is committed before the ledger moves, and the executor refuses to record a
success without one. On a restart, a chunk whose part is gone or the wrong size
goes back to `requested`; `--verify` re-hashes every part, which is the only
thing that catches one edited in place and costs a full read to do.

Assembly is free: the extract IS the parts read together, so a completed extract
prints its `read_parquet([...])` and nothing is merged or copied. A partial one
refuses to print a read at all, because a short extract that looks whole is the
failure the design exists to prevent.

**The predicate goes into the read, not after it.** A filter applied on Duckle's
side would make every chunk fetch the whole table. With `pushdown` on and your
own SQL, the predicate is placed inside the statement that runs on the server;
otherwise the node's read is wrapped and pushdown is turned off, because the
rewritten SQL names the local attach alias and a remote server has never heard
of it.

### Partitioned backfills

Declare how a pipeline is sliced:

```json
{ "name": "accounts",
  "partition": { "type": "time", "cadence": "day", "timezone": "Europe/Brussels" },
  "nodes": [ { "...": "reads ${partition_key}, ${window_start}, ${window_end}" } ] }
```

```bash
duckle-runner backfill create pipelines/accounts.json --from 2020-01-01 --to 2020-01-05                               --max-concurrent 2 [--dry-run]
duckle-runner backfill status <backfill-id>
duckle-runner backfill retry  <backfill-id> [--partition 2020-01-03]
duckle-runner backfill cancel <backfill-id>
```

```text
  2020-01-01   succeeded    run-backfill-accounts-...
  2020-01-03   failed       run-backfill-accounts-...  IO Error: No files found ...
bf-accounts-...: 1 failed, 4 succeeded

# the missing file arrives
retrying 1 partition(s)          -> 5 succeeded, and one new run, not five
```

**Addressable over the server and from MCP**, not only from a CLI:

```bash
GET  /api/backfills            # every plan, or ?id= for one
POST /api/backfills            # {"action":"create"|"retry"|"cancel", ...}
```

Create and retry are accepted and run on a thread, returning the plan id at once
rather than holding a connection open for hours. `dryRun` lists the partitions
and queues nothing - "what would this queue" must not be a question that queues
anything. Reading needs a viewer; creating, retrying or cancelling needs an
operator.

The MCP tool `backfill` takes the same five actions, through the same engine
functions, so an agent and an operator cannot get different behaviour.

**A slice knows what it is, so it is not done twice.** Its identity is
pipeline + partition + release + the schedule occurrence that caused it, hashed
deterministically - so a restart, or the same schedule firing again, finds the
work already done:

```text
first firing    2020-01-01  ok
same occurrence 2020-01-01  already done by bf-accounts-1788359538501
                receipts: 3, not 6
```

The release is part of the identity because the same date against different code
is different work. `--force` runs them anyway, and a retry is always explicit.

**A backfill's own bound is an additional ceiling, not a way around the
machine's.** Each slice still acquires the pool its pipeline asks for, so
`--max-concurrent 4` over a pipeline in a pool of one runs one at a time:

```text
2020-01-01  pool=heavy  queuedMs=0
2020-01-02  pool=heavy  queuedMs=215
2020-01-04  pool=heavy  queuedMs=494
```

**Each slice is an ordinary durable run** - its own receipt, run id, release and
log lines - with the backfill named as its parent, so "which slice produced this
output" is answerable from the receipt alone.

**Boundaries are computed in the partition's own zone.** A Brussels day is 23
hours in March and 25 in October; generating UTC days would silently process an
hour twice and skip another. Each window ends exactly where the next begins.

**The plan is written before anything runs** and updated after every slice, so a
kill halfway through leaves something resumable. Slices still marked `running` on
the next start become `interrupted`, the same reconciliation a run receipt gets.

**Retrying touches only the failures.** A thousand days failing on four costs
four runs to finish, not a thousand.

**Parameters go through the same boundary as everything else**, with `partition`
as the source - so a value that came from the slice is distinguishable from one
you passed.

### Named execution pools

One heavy join should not have to serialise eight cheap HTTP jobs. Name the kinds
of work in `<workspace>/.duckle/pools.json`:

```json
{ "heavy":   { "maxConcurrentRuns": 1 },
  "network": { "maxConcurrentRuns": 8 },
  "ai":      { "maxConcurrentRuns": 16 } }
```

and a pipeline picks one:

```json
{ "name": "registry-parse", "resourcePool": "heavy", "nodes": [ ... ] }
```

**Admission only.** A pool answers *may this run start now*. What a run may then
use - threads, memory, temp disk - is the existing `resources` block and is
untouched; otherwise a pipeline could widen its own memory limit by choosing a
different pool.

**A pipeline may choose a pool, never widen one.** Point `DUCKLE_POOLS_FILE` at a
server-authoritative file and a workspace can select among those pools and ask
for *less*, never more; a name the server does not define falls back to `default`
rather than becoming a new unbounded pool.

**One definition, two gates.** The runner gates with a condvar and the scheduler
with a tokio semaphore because one is sync and the other async - but both read
the same numbers, because two limiters each parsing their own config is how the
two schedulers came to disagree about time zones.

**A run waiting for capacity already exists.** It is written as `queued` with a
`queueReason` before the wait, so an API or MCP caller gets a durable id
immediately instead of holding its request open, and can inspect or cancel it
while it waits - nothing has started, so there is nothing to undo. When the
permit arrives it becomes `running` with `startedAt` and `queueMs`. A queued run
whose process died is reconciled to `interrupted` on the next start, so a restart
does not leave stale capacity behind.

**A Plan takes no workload slot.** It is a supervisor that spends its time
waiting for children, each of which acquires the pool its own pipeline asks for.
Holding a slot while waiting for a child that needs the same pool is a deadlock
the size of the pool.

Every run records `resourcePool` and, where it actually waited, `queueMs` - a
pool that is never saturated and one that queues for ten minutes are otherwise
indistinguishable. `/metrics` carries `duckle_pool_permits_free{pool="..."}`,
because a network pool at 8/8 and an idle heavy pool sum to something that looks
half busy.

**A separate `duckle-runner` invocation is a separate process** and an in-process
semaphore cannot bound it. That path records the pool it belongs to and no queue
time, because it never queued.

### A time limit per run (`maxRunSeconds`)

```json
{ "name": "nightly-load", "maxRunSeconds": 3600, "nodes": [ ... ] }
```

A run still going after that many seconds is stopped and reported as a
**failure** - `the run exceeded its time limit of 3600s` - so failure alerts
fire and its schedule is free for the next occurrence, instead of a hung query
holding it for as long as it hangs. Stopping kills the running DuckDB process,
so it works mid-query, and a Wait node now sleeps in short slices, so a limit
or a person pressing Cancel stops a wait too rather than queueing behind it.

The limit is on the run that was started, on every surface - desktop, CLI,
scheduler, API, MCP - because the engine enforces it where they all meet. A
child pipeline it calls runs under the caller's limit and does not arm its
own.

### Which tested version is running? (`release`)

```bash
duckle-runner release build                              # record the control plane
duckle-runner release diff <from> [<to>]                 # what changed
duckle-runner release activate <id> --environment production
duckle-runner release rollback --environment production
```

```text
release c2cc337f3dd609fb...  2 pipeline(s), format v1
production is now running release 15963a9b750d6492...
  changed   load
production rolled back to release c2cc337f3dd609fb...
```

**A release holds the content, not only its hash.** Every pipeline, plan and
schedule is stored immutably, content-addressed and shared between releases, and
`activate` **materialises** it into the workspace. That is what makes
`activate A` / `activate B` / `rollback` actually execute A, B, A - and what makes
`releaseId: A` on a run mean the run executed A, rather than that A happened to
be the pointer when it started.

Two releases differing in one pipeline cost one extra object, not a second copy
of the workspace. Rebuilding an unchanged workspace produces the same id, so
"has anything changed?" stays a comparison rather than an investigation.

**Activation refuses before it mutates.** Every check runs and every problem is
reported: the release's stored content must be intact and still compile, every
connection a pipeline names must exist, and policy must load. An operator fixing
a production activation should not discover the second problem after fixing the
first. It does *not* require the workspace to already match the release - that
requirement is what would make rollback impossible, since rolling back to A is
exactly the case where the workspace holds B.

**Uncommitted work is named, not discarded.** Activating overwrites the
control-plane files, so if the workspace differs it lists what would be
overwritten or removed and refuses without `--force`.

**The pointer swap is one rename.** Never remove-then-rename: `std::fs::rename`
replaces the destination even while a reader holds it open, so unlinking first
buys nothing and costs exactly the guarantee - a window where the environment
points at nothing.

**Rollback is deliberately not gated** on those checks. It is what an operator
reaches for when the current release is broken, and one that refuses because the
workspace is in a bad state is one that never works when it is needed.

**Every run records the release it ran under**, read when the run starts - so a
run already in flight when someone activates keeps naming the release it began
with, because it did not silently change code halfway through.

**The hashes are the ones already in use.** A pipeline's hash is
`retry::pipeline_hash`, the same one its run receipt records; a second hash would
eventually disagree with the first. Only hashes and declarations are stored -
connection *references* so activation can check them, never their values.

### Sign in through an identity provider (OIDC)

Optional, and off unless `<workspace>/.duckle/oidc.json` exists:

```json
{
  "issuer": "https://idp.example.com",
  "clientId": "duckle-console",
  "clientSecret": "...",
  "redirectUri": "https://console.example.com/auth/oidc/callback",
  "roleMappings": [
    { "claim": "groups", "contains": "data-admins",    "role": "admin" },
    { "claim": "groups", "contains": "data-operators", "role": "operator" }
  ]
}
```

Authorization-code flow with PKCE (S256), `state`, `nonce`, and RS256 ID-token
verification against the provider's JWKS. It adds a protocol and nothing else -
the flow ends by minting the same session a password login mints, and every
request after that is authorised by the same code as before.

**A subject no rule matches is refused**, unless `defaultRole` says otherwise.
An identity provider saying who someone is does not say what they may do here,
and absent means deny because that is the answer that cannot surprise anyone.

**First matching rule wins**, in file order, so the result is a property of the
config rather than of iteration order. A group name matches whole: `contains:
"data-admins"` does not match a group called `not-data-admins-really`.

**The callback is bound to the browser that started the login.** The redirect
sets a short-lived HttpOnly cookie and the callback requires it back, compared in
constant time. Single-use and a five-minute TTL stop a state being replayed; they
do not stop an attacker starting a login, taking the callback URL for their own
identity and getting a victim to visit it - which would sign the victim in as the
attacker.

**Audit names the provider's subject.** A display name is self-service at most
providers, so a session labelled with one lets a user choose their own actor
string - including the label the break-glass admin runs under - and every action
they take afterwards is recorded against it. The actor is `sub (display name)`,
and the part that identifies is the subject.

**Break-glass is untouched.** The `--token` / `DUCKLE_CONSOLE_TOKEN` admin lives
only in the process and never in the store, so it still works when the provider
does not. Scoped API keys are unaffected.

**No reverse-proxy identity headers**, by not implementing them: in any
deployment where the proxy can be bypassed, an `X-Forwarded-User` header is an
admin login. **No provider tokens are stored** - the ID token is verified and
dropped, and only the subject, a display name and the mapped role reach the
session. Audit records the provider's stable `sub`, not the display name, because
a name or an email can be reassigned to a different person.

### Reading GeoParquet

The **Geospatial** source reads GeoParquet as well as GeoJSON, Shapefile,
GeoPackage, KML, GPX and GML.

`ST_Read` is GDAL-backed and the spatial extension DuckDB ships does not carry
GDAL's Parquet driver, so a `.geoparquet` path failed with `Could not open GDAL
dataset` - the file was perfectly readable, just not by that function. Parquet
paths now go through `read_parquet`, which returns a real `GEOMETRY` with its CRS
intact; everything else still goes through `ST_Read`.

### Spatial sort on Parquet export

Name a GEOMETRY column on a Parquet sink and rows are sorted along a Hilbert
curve before writing, so geometries close on the ground land in the same row
group and a spatial filter can skip more of the file.

Measured on 2,000 scattered points written in 40 row groups of 50:

| written            | mean row-group bbox area |
|--------------------|-------------------------:|
| as they arrive     |                  954,575 |
| Hilbert            |                   19,549 |

The curve is scaled to **this dataset's own extent**, which costs one extra pass
to find it - that is the trade the option exists to make. Leave the field empty
and nothing changes: the emitted SQL is byte-for-byte what it was.

One field rather than a checkbox and a column, because a checkbox ticked with no
column chosen is a state the engine would have to guess at, and guessing which
column holds the geometry is how the wrong one gets sorted on.

### GeoParquet file options

The **Geospatial** sink's GeoParquet output takes the Parquet sink's compression,
ZSTD compression level and row group size, read by the same code, plus a
**GeoParquet version**. V1 writes the GeoParquet 1.0 footer most readers
understand; V2 writes GeoParquet 2.0, with geometry stored as Parquet's native
`GEOMETRY` type. The version goes out as `GEOPARQUET_VERSION`: `PARQUET_VERSION`
is the Parquet format version and leaves the footer at 1.0.0. A field left unset
changes nothing, so DuckDB's defaults apply as before: Snappy, row groups of
122,880 rows, GeoParquet 1.0.

### A map of a GEOMETRY column

A preview with a `GEOMETRY` column offers **View on map**: in a node's
**Preview** tab, in the run **Output** panel and in a dive. Points, lines and
polygons are drawn and fitted to their extent; the wheel zooms and a drag pans.
Clicking a shape selects its row in the table and shows that row's values, and
clicking a row selects its shape. The CRS comes from the column's type
(`GEOMETRY('EPSG:4326')`) and is shown when there is one.

By default there is no basemap. Tiles come from a third-party server, and
opening a preview should not reach the network unasked, so the shapes are drawn
on a plain background, with longitude narrowed by the cosine of the latitude so
they keep their shape.

To draw longitude/latitude shapes over a basemap, give an XYZ tile URL under
**Settings -> Map tiles**, for example
`https://tile.openstreetmap.org/{z}/{x}/{y}.png`, and the credit its terms ask
for, which is shown on the map. The shapes are then drawn in Web Mercator, the
projection tiles are cut in, so each sits on the ground the tiles show. The
server sees the area you look at, so use one whose terms allow it. Shapes in a
projected CRS stay on the plain background.

A run keeps 100 rows of each step, which is a sample rather than a map.
**Feature limit** caps how many shapes are drawn (1,000 by default, up to
10,000), and **Load N rows** runs to the step again keeping that many of its
rows. Only that step grows: the steps above it still keep 100, so a bigger map
does not make every preview bigger. A value that is not WKT, such as a masked
one, is counted under the map rather than drawn.

### A watcher is not a run

`follow` polls continuously, and most polls find nothing. A source checked every
ten seconds is unchanged thousands of times between real arrivals, so there are
two identities rather than one:

```text
session   follow-orders-1788270909966   the watcher: is it up, when did it last look?
run       run-follow-orders-1788270910157   one execution: what did it do, can I retry it?
```

A poll that finds nothing updates the session - `lastPollAt`, `pollCount`,
`lastError` - and nothing else. A poll that actually moves rows, or fails, gets a
normal run id from the same primitive every other surface uses, names the session
as its parent, and lands in run history: retryable, comparable and addressable
exactly like a scheduled or manual run.

```json
{ "sessionId": "follow-orders-...", "state": "stopped", "pollCount": 2043, "runCount": 7 }
```

`pollCount - runCount` is how much of the watching was quiet. `lastPollAt` and
`lastEventAt` are separate because "healthy and idle" and "healthy and ingesting"
are different states and one field cannot say which.

**A killed watcher is `interrupted`, not `running` forever.** The session is
written before the loop starts and reconciled on the next start, the same way a
run receipt is - because "the box rebooted" and "it is quietly still polling"
call for opposite responses.

### One id, all the way through

A run's **receipt**, its **history record** and its **log lines** all carry the
same id, so `runs/receipts/<id>.json`, the Runs tab and
`logs/<pipeline>/runtime.log` join up:

```bash
duckle-runner runs logs run-scheduled-nightly-1788203742570
```

The pipeline comes from the run's own receipt, so holding an id from an alert or
an API response is enough - you do not also have to know which pipeline produced
it. Lines are matched on the `run_id` field rather than anywhere in the text, so
a run that merely *mentions* another one is not reported as its log.

The engine used to mint its own `run-{pid}-{nanos}` for the log and persist it
nowhere, so "show me the log for run X" had no answer for any X anyone could
hold. That was the last of the three competing id schemes.

### Why was this run different? (`runs diff`)

```bash
duckle-runner runs diff <run_a> <run_b>
duckle-runner runs diff <run_a> <run_b> --json
```

```text
execution:
  node.out.rows                          3  ->  7
  node.src.durationMs                    61  ->  103
  durationMs                             172  ->  198
output:
  rows                                   3  ->  7

* Identical code, engine and parameters, but the output differs - which points at
  the sources rather than at Duckle.
* A node produced a different number of rows, which is visible from the receipts alone.

not compared:
  source content hashes and data-quality results: not recorded per run yet.
  execution mode: whether a run used several servers is not recorded per run yet.
```

**Grouped by kind, because the grouping is the answer.** Code, runtime,
invocation, inputs, execution, output. "Seventeen things differ" helps nobody;
"the code is identical, the engine is identical, one input has different rows"
is a diagnosis.

**Explanations are rules over recorded facts**, not generated prose. Every line
can be traced back to a difference in the list above it, so a reader who
disagrees can point at the rule. A plausible sentence that cannot be traced is
worse than none, because it gets believed.

**What could not be compared is stated.** A comparison that quietly omits what
it could not see reads as "these are the same".

**Absent is not zero.** A run that failed at its second node has counts for
nothing after it, and calling those zero would report a collapse in volume that
never happened.

**Secrets are compared without being revealed.** A parameter the pipeline
declared secret is recorded as `***`; a parameter in a pipeline that declared
nothing is recorded as a digest of its value, so "this changed" stays answerable
without a credential ever reaching a file. Nothing here reads data - row counts,
hashes and durations only.

### Which format is this file in? (`migrate`)

A workspace outlives the build that wrote it. Every pipeline now carries the
format it is in, and every build says which formats it will accept.

```bash
duckle-runner migrate            # what would change, and why. Writes nothing.
duckle-runner migrate --json     # the same, for CI
duckle-runner migrate --write    # apply, keeping each original as .json.bak
```

```text
pipelines/region_summary.pipeline.json
    k1: renamed snk.csv.hasHeader to writeHeader
    stamped formatVersion 1 (was 0)

nothing written. Pass --write to apply.
```

**A file from a newer build is refused, before anything else happens** -
including before the check that the engine is installed, because "upgrade
Duckle" is the useful answer and upgrading installs the engine too. A newer
format may carry settings this build cannot see, and reading it anyway runs
something other than what the file describes without failing anywhere.

**A file with no marker is version 0, and version 0 runs.** Migration is how a
file stops being ambiguous, not a toll for opening it.

**Migration works on the raw document, never through the engine's struct.** That
struct carries what the engine needs and not, for instance, `name`; round-tripping
through it would silently delete every key the engine happens not to use. There
is a test asserting it still would.

**Stamping a version is a one-line diff.** Re-serializing expands every object
an author wrote inline, which buries the real change under a reformat nobody
asked for. The insertion is only used when re-parsing it yields exactly the
document the migration produced - correctness first, then the diff.

**Renames are deterministic and idempotent.** A property renamed between
versions is still honoured under the old name and reported by `validate` as
deprecated, naming the current one. When both names are present the old one is
dropped rather than moved over the live value, because the builder already reads
the current name and a migration must not change what runs.

### A property nothing reads (`validate`)

A property no builder reads used to change nothing and say nothing: the run took
the default and the numbers looked fine. `validate` now refuses it.

```text
FAIL  typo.json  (3 stages, 2 dead properties)
      unknown_component_property  src.csv does not read hasHeaders. Did you mean hasHeader?
      unknown_component_property  xf.topn does not read limit, so setting it changes nothing
```

Machine-readable under `--format json`: `code`, `node`, `component`, `property`
and a `suggestion` when one is close enough to be worth naming. A wrong guess
sends the reader off to check a name that was never the point, so nothing close
enough gets no suggestion at all.

```bash
duckle-runner components schema        # the accepted names, per component
```

That document is generated from the same map the checker enforces, so what it
promises and what the engine accepts cannot drift apart.

**Strict at `validate`, a warning at run time.** A lint that cannot fail is one
people stop reading, and validate is where a typo should be caught. A pipeline
that has quietly carried a dead property for a year should start telling its
operator, not stop running the day they upgrade - set
`DUCKLE_STRICT_PROPERTIES=1` to refuse there too.

**`x-` keys round-trip untouched**, so a third-party tool can keep its own
metadata in a pipeline file without it ever reaching a builder.

**A component the exported catalog does not list is a catalog gap, not a
pipeline error.** The engine accepts aliases the catalog has no entry for, so
those are reported and never fail anything.

### What does this change reach? (`affected`)

A change to one pipeline is rarely contained to it. Ask which pipelines it
reaches, and why:

```bash
duckle-runner affected --base main                 # against the working tree
duckle-runner affected --base main --head HEAD --json
duckle-runner validate --affected --base main      # validate only what it reaches
```

```text
affected against main (head: working tree)

  produce                      changed
  middle                       produce -> lake/orders.parquet -> middle
  serve                        produce -> lake/orders.parquet -> middle -> lake/canonical.parquet -> serve

run order: produce, middle, serve
```

**Every pipeline carries the chain that reached it**, so a reviewer can point at
the hop they disagree with. A selection with no explanation is not reviewable -
it is trusted completely or ignored completely, and both are wrong.

**Two kinds of edge.** The asset graph is one: a pipeline writes a table,
another reads it. The other is `pipelineRef` - a parent invoking a child - and
it runs the other way, because the child changing is what affects the parent.
Following only the asset graph misses every sub-pipeline edit.

**Deleting a producer is a change too.** It writes nothing now, so the current
graph says it affects nobody; the pipelines that read what it used to write are
listed, and the deleted one is named separately because it cannot be run.

**Dragging a node is not a change.** Canvas geometry is dropped before
comparing. A gate that fires on every drag is one people learn to skip.

**Dynamic dependencies are a result, not a gap.** A path decided at run time
(`${ARRIVAL_DIR}/*.parquet`) gets a confident-looking id from the catalog that
is not what the run will read, so neither its edges nor their absence can be
trusted. Those are always listed; `--include-uncertain` decides only whether
they are also selected.

**Contexts are compared key by key, by hash.** A context holds credentials, so
"did this key change" is answered without the value reaching an output, a log or
a return type - and only the pipelines referencing a changed key are selected.

**Producers run before consumers, children before parents.** Pipelines that
depend on each other are reported as a cycle rather than flushed into the order:
an arbitrary order that looks topological is worse than an admitted one.

Changed files that are neither pipelines nor a modelled shared input are listed
under `unclassified` rather than silently assumed harmless. The JSON carries
`schemaVersion` so CI fails loudly instead of half-parsing a newer document.

### Will this change break something downstream? (`contracts check`)

A pipeline can validate perfectly on its own and still break another one. This
compares each produced asset's declared schema against a git revision, asks the
catalog who reads that asset, and says what would break:

```bash
duckle-runner contracts check --base main --format sarif
```

```text
BREAKING               /lake/orders.parquet removes amt, read by consumer
possibly breaking      /lake/orders.parquet removes note, and nothing in this workspace reads it
```

**Severity depends on the reader, not just the change.** Removing a column is
only breaking if something reads it - the same edit is additive in one workspace
and an outage in another, and only the consumer graph can tell them apart.

**Most sinks declare no schema of their own**: they take their columns from
upstream, and the editor saves them with an empty one. Such an asset is compared
through the node that feeds the sink, the same way in both revisions, so a
declared schema is never set against a fallback. An asset with nothing to
compare on one side is reported as not checked rather than counted as clean.

| change | verdict |
|---|---|
| add a column | compatible - nothing can bind a column that did not exist |
| remove or rename a column something reads | **breaking** |
| remove a column nothing here reads | possibly breaking, never "compatible" |
| widen a type (`int32` to `int64`, anything to text) | compatible |
| narrow a type something reads | **breaking** |
| let a column be null | possibly breaking - it still binds, the answers just go wrong |

**It compares against a git revision rather than a stored contract**, because
the previous schema already exists in the commit you are proposing against. A
separately stored contract is a second copy of the same fact, and the first time
it drifts the check compares against something nobody shipped.

**"Reads it" is deliberately over-broad**: a column counts as referenced if its
name appears as a whole word in a consumer's declared schema or any of its node
properties. A false "breaking" costs someone thirty seconds; a false
"compatible" costs an incident. Uncertain answers are reported as *possibly
breaking* rather than dressed up as either, and `--strict` fails the build on
those too.

**Three tiers, because two would need column lineage Duckle has not got.** A
direct consumer that references the changed column is **breaking**; a direct
consumer that does not is **possibly breaking**; everything further downstream is
listed for **revalidation** and never called broken:

```text
BREAKING  lake/company.parquet removes vat, read by normalized;
          revalidate search_index (downstream, no column lineage to prove it either way)
```

Proving a dropped column propagates through an intervening transform needs
column lineage across it. Asserting it anyway would put a confident wrong claim
in front of a reviewer; leaving the pipeline out entirely would hide it from the
blast radius. Naming it at its own tier is the only honest option, and it does
not fail the gate.

### Run a pipeline when its input is published (`subscriptions.json`)

A consumer that says "after the producer" through a clock is guessing: too early
and it reads yesterday's data, too late and it wastes the gap, and when the
producer is delayed it does both. Every successful publication is recorded, and
a subscription runs a pipeline when one it cares about arrives:

```json
[{ "id": "gold-after-raw", "pipelineId": "build-gold",
   "assets": ["/lake/raw/orders.parquet", "/lake/raw/customers.*"] }]
```

**One event per successful run, not per asset.** A run committing four tables is
one publication, so a subscriber is triggered once rather than four times and
there is no debounce window to tune. A failed run publishes nothing, and neither
does one that stopped at a ceiling - its rows are correct and are not all of
them.

**Three states, not one silence.** The publication, the delivery and the
consumer's run are recorded separately, so "the downstream never ran" and "it
ran and failed" are different answers rather than the same absence. Each
delivery names the run it started, so a failure is one hop away.

**A publication delivered to a subscriber once stays delivered**, however often
the pump looks - and because deliveries are derived rather than queued at
publish time, a subscription added today receives the publications that already
happened. A pipeline cannot subscribe to its own output, which would publish
again and run forever.

The run it creates is an ordinary run: same resource pool, same policy, same
receipt, same logs. Only the trigger is new.

### Freshness that does not wait for a failure (`freshness`)

A dataset goes stale in ways that produce no failed run at all: a schedule
switched off, a server down, a source that stopped publishing, a run that was
never queued. Alerting on failures cannot see any of those, because nothing
failed. So an asset declares how old it may get, on the same `owners.json` rule
that already carries who owns it:

```json
{ "match": "/lake/raw/*", "owner": "data-eng", "maximumAge": "36h" }
```

```bash
duckle-runner freshness --stale --json     # exit 1 when anything is stale
```

```text
asset                                    state    age        limit      owner
/lake/never                              stale    never      1h         ops
/lake/orders                             stale    50h        36h        data-eng
```

**A partial publish does not count as a refresh.** A failed run never did, but an
`incomplete` one used to - a run that stopped at a ceiling has correct rows and
not all of them, and unlike a failure it looks healthy. That was a real bug, and
there is a test that fails without the fix.

**No declared limit means `unknown`, not `fresh`.** "We do not know" and "it is
fine" are different answers and only one of them is reassuring. An asset a rule
names but which has never been written is `stale` rather than missing: the SLA
says it should have been there by now.

**Every surface reads the same verdict.** The catalog carries it, so
`/api/catalog` and the console's Catalog view show a **STALE** badge and the
limit it was measured against; the MCP tool `asset_freshness` answers which
assets are stale, why, and when each was last successfully materialized, in one
record rather than three tools that could disagree. Asking is read-only: an
agent's question must not move the stale/recovered state the alerting depends
on.

**The server checks it on a clock**, once a minute, on its own cadence rather
than the scheduler's - an asset's age does not change between two scheduler
ticks and evaluating reads run history for every asset. It runs off the
scheduler's thread so a slow evaluation delays no schedule, and two evaluations
can never overlap. An SLA that only holds while somebody remembers to run a
command is not one.

**Or relative to the schedule that produces it.** An absolute `maximumAge` has
to be picked loose enough for the longest gap between runs, which makes it slow
to notice a miss on a frequent schedule:

```json
{ "match": "/lake/raw/*", "owner": "data-eng", "expectedAfterSchedule": "4h" }
```

meaning "written within 4h of when it was due". A schedule that is **disabled or
missing makes the asset stale**, because that is one of the failure modes this
exists for and a deadline taken from a schedule nobody is running would excuse
exactly the outage it should catch. An interval or file-watch schedule has no
civil-time occurrence to be late against, so it falls back to `maximumAge`
rather than inventing a deadline.

**`fresh -> stale` alerts, and `stale -> fresh` sends the all-clear.** Both go
through the same alert rules, cooldowns and channels a failing pipeline uses,
with the asset path in the slot the pipeline name takes - so an `alerts.json`
pattern matches an asset the same way. A rule can also route on **who owns** the
asset and **which tags** it carries, because assets are named by path and owned
by team and the two do not line up: one team's datasets live under three
prefixes and one prefix holds two teams'. Tags match on ANY of those listed, a
routing list being the set of things a channel cares about rather than a
condition to satisfy; owner and tags together both apply. The all-clear is never held back by a
cooldown, because suppressing it leaves people believing an outage is still
running. `stale_since` is carried across evaluations, so "how long has this been
broken" does not reset every minute, and `recovered` is reported once rather
than on every evaluation after the recovery.

### The connector matrix, generated (`capabilities`)

A hand-maintained feature table drifts from the code the week after it is
written, and a prose list of 449 components cannot answer "which sources do
incremental?". So it is derived from the same manifests the editor renders forms
from:

```bash
duckle-runner capabilities --kind source
duckle-runner capabilities --json | jq '.components[] | select(.incremental)'
```

```text
component                  kind       sql   incr  push  rej   write modes
src.postgres               source     yes   yes   yes   yes
snk.csv                    sink       -     -     -     yes   overwrite/append
```

Each record carries the ports (reject output, lookup input, artifact I/O),
whether it takes a saved connection or inline credentials, custom SQL,
incremental, pushdown, the write modes its own field offers, whether its output
can be cached, and every declared property key.

**It reports what a component OFFERS, not what the engine does with it.** A
capability is inferred from the declared surface, so where the two disagree the
manifest is wrong - which is what the property-contract test exists to catch.
This registry inherits that accuracy rather than adding to it.


**An agent can ask it too.** The MCP tool `component_capabilities` answers the
questions that were otherwise guesses from a component name - which sources do
chunked extraction, which sinks offer which write modes, which components need a
DuckDB extension - from the same records the command prints. Several
capabilities narrow rather than widen, and a misspelled one matches nothing
rather than returning the whole catalog, because a typo that reads as an answer
is worse than an error.

**Every release publishes `capabilities.json`**, stamped with its tag, so a tool
can target a known Duckle version instead of interrogating a binary it may not
have. It is covered by `SHA256SUMS.txt` like every other asset.

**Execution side effects, from the code that enforces them.** The registry
reports whether a component advances durable state and whether it runs a process
outside DuckDB, read from the same functions the policy uses - so the table
cannot say a component is inert in an environment whose policy refuses to run
it. Two axes rather than seven: for network and filesystem access the engine's
authority is per NODE, decided from a configured property value, so there is no
honest per-component answer and none is invented. Under-reporting a safety
characteristic is the dangerous direction, so a component whose side effect
depends on how it is configured reports nothing rather than "no".

**And the matrices are generated from it.** `--markdown` renders the source,
sink, authentication and runtime-dependency matrices into
[`docs/capability-matrix.md`](docs/capability-matrix.md), regenerated and diffed
in CI. That is the whole of "do not maintain a second independent list": the
document is a projection of the registry, so it cannot state something the
registry does not know, and a component change that is not exported fails the
build rather than quietly making the table wrong.

**External components count.** Given a workspace, the registry includes what is
installed there - a component the engine will run and the palette will show is a
component, and a registry that only knew what was compiled in would answer the
question wrongly for exactly the estates that installed something.
### Bounding what a workspace accumulates (`retention`)

A long-running server grows run history, run logs, receipts and a stage cache,
and nothing the pipelines do bounds any of it:

```bash
duckle-runner retention status --json
duckle-runner retention prune --cache-days 45 --logs-days 30 --receipts-keep 50 --dry-run
duckle-runner retention prune --cache-days 45 --logs-days 30 --receipts-keep 50
```

```text
category          files        bytes  oldest
cache               412   1204338112  61d
logs                 38      1102944  90d
runs                  6        49122  12d
receipts             57        27991  12d
```

**Retention is opt-in per category.** A bare `prune` with no limits removes
nothing, because housekeeping that deletes by default is how a workspace loses
something nobody meant to lose.

**`.duckle/` is never touched, at all.** It holds the workspace encryption key,
saved watermarks and resume positions, known host keys and the accepted XSD
contracts. Losing a watermark does not lose history - it silently re-ingests or
skips data, which is a correctness problem rather than a housekeeping one. The
check runs when the plan is built **and again when it is applied**, so that
"never touches state" is a property of the code rather than of the caller.

The **audit log is never pruned by age**: it is the record of the prune's own
deletions, and every prune appends to it.

**The last publication of an asset with a freshness SLA is kept**, whatever
`--materializations-days` says. Freshness reads the publication log as well as
run history, and run history is a rolling window per pipeline - so for an asset
published less often than that window, the log holds the only record that it was
ever written. Aging that out does not retire a stale fact, it deletes the answer,
and a declared SLA with no known write reads as **stale**. A 30-day horizon would
otherwise report a 90-day SLA as breached 45 days early. Superseded publications
of the same asset still age out, and an asset with no declared SLA is unaffected.

`--dry-run` and a real prune call the same planning function and differ only in
whether the deletion runs, so the two cannot disagree about what would go.

### Reports CI already understands (`--format`)

`validate`, `test`, `review`, `contracts check` and `policy check` emit the
shapes CI systems and agents actually consume, so nothing has to scrape console
text:

```bash
duckle-runner validate --format json    # versioned envelope
duckle-runner validate --format junit   # every CI renders this as a test report
duckle-runner validate --format sarif   # GitHub Code Scanning, and most editors
duckle-runner test     --format junit   # the same three, from the same module
duckle-runner review --before old.json --after new.json --format junit
duckle-runner policy check --format sarif
```

For `review` the gate is the after side: a `--before` version that does not
compile or run is reported as an informational finding, not a failure, because
a broken old version is the ordinary shape of a fix.

`duckle test` names each case by its assertion and the node it asserts on, so a
JUnit report is navigable rather than a list of file names:

```xml
<testcase classname="assert" name="tests/orders.test.json :: a row with no amount is dropped (keep)" />
<testcase classname="assert" name="tests/orders.test.json :: totals match (rollup)">
  <failure message="row 1, id: expected 9 (number), got 1 (number)">...</failure>
</testcase>
```

SARIF puts each finding on the file it is about, with forward-slash URIs so Code
Scanning can match them to repository paths. JUnit keeps the passing checks as
well as the failures, because a report with two failures and no passes cannot be
told from one where only two things ran.

**The exit codes are part of the contract:**

| code | meaning |
|---|---|
| `0` | everything checked passed |
| `1` | a check failed - the thing being checked is wrong |
| `2` | the tool could not run - bad flag, unreadable file, no input |

`1` and `2` are deliberately different. A job usually wants to fail differently
on `2`, because `2` means the gate never actually ran, and treating that as a
pass is how a broken gate goes unnoticed for a month.

For `validate` and `test`, `--json` is unchanged and is the same document as
`--format json`: the versioned envelope carries the old `results` array
alongside the new `findings`, so an existing consumer keeps working and a new
one gets `schemaVersion`. `review` is the exception: its `--json` is the older
review document, while `--format json` emits the shared findings envelope.

### Retry a failed run (`retry`)

Every run writes a small receipt under `<workspace>/runs/receipts/` and prints
its id. `retry` takes that id and says what repeating the run would do, before
doing any of it:

```bash
duckle-runner retry run-daily-1788171319319 --dry-run
duckle-runner retry run-daily-1788171319319 --rerun-sinks
duckle-runner retry run-daily-1788171319319 --json          # for CI and agents
```

```text
  run    extract                  it failed last time
  reuse  parse                    <ws>/cache/daily/parse/9f2c....parquet
  WRITE  publish                  a sink writes outside the run
```

**It refuses more than it reuses, on purpose.** A retry stops before planning
anything when the pipeline has changed since that run, when the engine version
has, when the run being retried actually succeeded, or when it would write again
to a sink. Nothing in the engine can tell a sink that is safe to repeat from one
that is not, so that decision is not made for you: `--rerun-sinks` is how you
say you have checked. `--allow-changed` retries a changed pipeline with reuse
switched off, because the recorded outputs describe work that no longer exists.

**Reuse is verified, not assumed.** A node is only reused when its recorded
output is still on disk, checked by looking. A receipt saying a node succeeded
is not evidence that its output survived, and a cache pruned since is the normal
way it does not.

**Replay from a step.** Start a run with `--keep-outputs` and every step's
output is kept as parquet under `<workspace>/runs/outputs/<run id>/`, hashed and
recorded on the run's receipt, and the steps after each one read what was kept.
`retry <run id> --from <step>` then replays that run from the step, named by its
id or its name: the step and everything after it run again, a step before it is
read from what the run kept, and a sink that is not after it is left as the run
wrote it. A run that succeeded can be replayed, which is most of what a replay
is for:

```bash
duckle-runner --pipeline daily.json --keep-outputs
duckle-runner retry run-daily-1788171319319 --from Normalize --dry-run
duckle-runner retry run-daily-1788171319319 --from Normalize --rerun-sinks
```

```text
  skip   download                 nothing this retry has to produce depends on it
  reuse  parse                    <ws>/runs/outputs/run-daily-1788171319319/parse.parquet ...
  run    normalize                the replay starts here
  WRITE  publish                  it is after normalize, where the replay starts
  skip   audit                    not after normalize, so what it wrote in run run-daily-1788171319319 stands
```

Fix a step, then replay from it. A kept output is read only while the step that
made it, and every step feeding it, is unchanged: edit `normalize` and the
replay still reads `parse` as the run kept it; edit `parse` and it runs again.
What a step is covers its settings and the steps feeding it, not its name or its
place on the canvas, and not a connection, context variable or child pipeline it
names, because a replay reads what the run it replays had. A step that keeps a
watermark (Incremental Load, a change feed) reads from where its mark stands
now, so replay from the step after it. A time placeholder such as `${date}`
resolves to the time of the replay. Keeping outputs runs a step at a time and
writes every step's rows once more, and the files are deleted with the run's
receipt.

**What it does not do yet.** Only runs started by `duckle-runner --pipeline`
write a receipt today, so a run from the API, the scheduler or the desktop app
answers `retry:no-receipt` rather than guessing.

### PostgreSQL change data capture (`src.postgres.cdc`)

Every insert, update and delete from one table, in commit order, read from a
replication slot through PostgreSQL's built-in `pgoutput` plugin. There is no
JVM, no Kafka and nothing to install on the server: `pgoutput` ships with
PostgreSQL 10 and later and with every managed service.

Each change is one row: `_op` (`insert` / `update` / `delete`), `_lsn` (the
transaction's commit LSN), `_xid`, `_commit_ts`, then the row itself, typed as
the table declares it. A delete carries the replica identity (the key, or the
whole old row under `REPLICA IDENTITY FULL`). Wire it into a Merge / Upsert sink
with delete propagation to keep a copy in step.

**Nothing is lost when a run fails.** Changes are peeked, never consumed by the
read. The last commit delivered is saved only when the whole run succeeds, and
the slot is advanced to it at the start of the next run, so a run that fails
after reading hands the same changes to the next one.

**What the server needs.** `wal_level = logical`, and a role allowed to create
publications and replication slots (or create them yourself and turn off
*Create the publication and slot if missing*). A new slot captures changes from
the moment it is made, so load the existing rows once with the PostgreSQL
source first.

**A slot keeps WAL until it is consumed.** The node reports how much on every
run and warns past *maxLagMb*. A pipeline that stops running leaves its slot
holding WAL until the server's disk fills, so drop a slot nothing reads any
more with `SELECT pg_drop_replication_slot('name')`, and consider
`max_slot_wal_keep_size` on the server as a hard cap.

**Large values on updates.** PostgreSQL does not resend a large value an
UPDATE did not touch. Rather than emit it as NULL, which would let a
downstream upsert erase it, the node takes it from the old row image, and
without one it stops with an error asking for `REPLICA IDENTITY FULL` on the
table. Changes recorded before that setting still lack the value, so reload
the table and recreate the slot in that case.

### SQL Server change data capture (`src.sqlserver.cdc`)

Every insert, update and delete SQL Server's change data capture recorded for
one table, in commit order, read from the capture instance's change table
between where the last successful run stopped and the newest change there is.
No JVM, no Kafka, no Debezium: the node reads the change table over TDS, as
Debezium does.

Each change is one row: `_op` (`insert` / `update` / `delete`), `_lsn` and
`_seq` (as hex), `_commit_ts` (in the time zone of the server), then the row
itself, typed as the table declares it. An update is its new values; a delete
carries the values the row had. A run with no new changes is a table of those
columns with no rows.

**Nothing is lost when a run fails.** The LSN read through is saved only when
the whole run succeeds, so a run that fails hands the same changes to the next
one. *Changes per run* caps a run, and a run always ends on a whole
transaction, so one is never split across two.

**What the server needs.** Change data capture on for the database and the
table (`EXEC sys.sp_cdc_enable_db`, then `EXEC sys.sp_cdc_enable_table`), and
SQL Server Agent running the capture job that fills the change tables. CDC
keeps changes for three days by default; changes cleaned up before a run read
them fail that run rather than be skipped, and the error says so. Load the
table again, then clear the node's position with `duckle-runner backfill
clear` or the Backfill panel to start from the oldest change kept.

### MongoDB change streams (`src.mongodb.cdc`)

Every insert, update, replace and delete in one collection, in order, read
through a MongoDB change stream with the driver `src.mongodb` uses. No JVM, no
Kafka, no Debezium.

Each change is one row of the same columns, whatever the documents hold: `_op`,
`_token` (the resume token), `_ts` (the cluster time), `_id` (the document key),
then `document`, `updated` and `removed` as JSON. An update carries the fields
it set and the ones it removed, and by default the whole document as it is in
the collection when the change is read; a delete carries only the key. A
collection has no schema, so the document stays JSON, and a run with no
changes has the columns a run with changes has.

**Nothing is lost when a run fails.** The resume token is saved only when the
whole run succeeds, so a run that fails hands the same changes to the next one.
*Changes per run* caps a run, and the rest arrive on the next.

**What the server needs.** A replica set or a sharded cluster: a standalone
server has no change streams. A change stream starts where it is opened, so the
first run reads what happens from then on; load the existing documents once
with the MongoDB source. Changes older than the oplog keeps cannot be resumed
from: a run whose saved token has fallen out of the oplog fails and says so.
Load the collection again, then clear the node's position with
`duckle-runner backfill clear` or the Backfill panel.

### MySQL change data capture (`src.mysql.cdc`)

Every insert, update and delete of one MySQL or MariaDB table, in commit order,
read from the binary log the way a replica reads it, from where the last
successful run stopped to the end of the log. No JVM, no Kafka, no Debezium.

Each change is one row: `_op` (`insert` / `update` / `delete`), `_file` and
`_pos` (where in the binary log), `_ts`, then the row itself, typed as the table
declares it: unsigned integers as unsigned, `DECIMAL` as declared, `TIMESTAMP`
with its time zone, `TIME` as an interval (it runs to 838 hours), `JSON` as
JSON, `ENUM` and `SET` as their names, bytes as `BLOB`. An update is its new
values; a delete carries the values the row had. A zero date reads as NULL. A
run with no new changes is a table of those columns with no rows.

**Nothing is lost when a run fails.** The position read through is saved only
when the whole run succeeds, so a run that fails hands the same changes to the
next one. *Changes per run* caps a run, and a run always ends on a whole
transaction, so one is never split across two.

**What the server needs.** The binary log on in `ROW` format with `FULL` row
images, as MySQL 8 has it by default, and a user with `REPLICATION SLAVE` and
`REPLICATION CLIENT`. The read registers as a replica with a server id of its
own, made from the pipeline and node unless the node names one: it must differ
from every other replica's. The first run starts at the end of the log, so load
the table once with the MySQL source. A log purged before a run read it fails
that run rather than skip its changes, and the error says so. TLS follows
MySQL's `--ssl-mode`, preferred by default.

### Duckle Replication: tables kept in step across databases and regions (`replicate`)

A replication task keeps tables in other databases, in another region or on
another engine, in step with a PostgreSQL, MySQL, SQL Server or Oracle source,
change by change. It reads the source's change log once, through one
replication slot on PostgreSQL, as a replica reads the binary log on MySQL,
from the change tables SQL Server's change data capture fills, or from
Oracle's redo with LogMiner, stores each batch
of changes in the workspace, and applies every insert, update, delete and
truncate to each target in commit order. Open it from **Home > Operate >
Replication** in the desktop app or in `duckle serve`'s web editor, from the
**Replication** tab of the web console, from the command line, or from an agent
over MCP.

A task is `replications/<task>.json` in the workspace:

```json
{
  "name": "orders-eu",
  "source": {
    "componentId": "src.postgres",
    "properties": { "connectionRef": "pg-prod" },
    "tables": ["public.orders", "public.customers"]
  },
  "targets": [
    { "name": "eu", "componentId": "snk.postgres", "properties": { "connectionRef": "pg-eu" } },
    { "name": "audit", "componentId": "snk.duckdb", "properties": { "database": "/data/orders.duckdb" }, "mode": "history" }
  ]
}
```

```bash
duckle-runner replicate validate orders-eu --workspace ws   # the source, each table and its key; changes nothing
duckle-runner replicate start orders-eu --workspace ws      # runs in the background until stopped
duckle-runner replicate status orders-eu --workspace ws     # each target and table: copied, applied, how far behind
duckle-runner replicate compare orders-eu --workspace ws    # row counts at the source and on each target
duckle-runner replicate verify orders-eu --workspace ws     # every row, by its key: missing, extra, different
duckle-runner replicate repair orders-eu --table public.orders --workspace ws  # put right what verify found
duckle-runner replicate stop orders-eu --workspace ws       # after the batch in flight
```

`reload --table` copies one table again, `reset --yes` forgets what was captured
and copies everything afresh, `remove --yes` drops the slot and the publication
so the source stops keeping log for the task, and `events` lists what happened
and who asked for it. `--json` prints any of them for a script.

**First a copy, then the changes.** The slot is made (on MySQL and SQL Server,
the place in the log is fixed) before a table is first copied, and no table is
copied until it is, so a change made during the copy is applied after it, by
key. A *mirror* target (the default) holds the same rows as the source: an
insert or update lands by primary key, a delete removes the row, a key change
moves it, and a truncate empties the table. A *history* target keeps every
change as a row of its own, with `_duckle_op`, `_duckle_lsn`, `_duckle_xid` and
`_duckle_commit_ts`, and deletes nothing; `ORDER BY _duckle_batch, _duckle_seq`
reads it in commit order, the first copy being batch 0. A reload, or a table
taken out of the definition and added back, keeps that history and adds a
fresh copy after it, as `_duckle_seq` 0 of the batch after every one stored
before the copy, ahead of that batch's changes; two copies with no change
between them share that place, and `_duckle_change_id` puts the later one
last. `initialLoad` is
`overwrite` (the default), `truncate` to keep the target's own table
definition, or `none` when the target already holds the rows. An Oracle,
Snowflake or Databricks target, or a SQL Server one with `bulk` off, keeps its
table definition either way: a copy into it empties the table and loads it, so
a reload never leaves a second copy, and a copy of an empty table leaves it
empty, as does a truncate with no row after it. A PostgreSQL or
MySQL target writes each row by its key, so a table of its own (`truncate` or
`none`) needs a primary key or a unique index on exactly the key, and the
target says so until it has one. A copy into MySQL makes a text or uuid
column TEXT and a bytes one BLOB, which MySQL keys only by a prefix, so a key
column of either is made `VARCHAR(255)` or `VARBINARY(255)`, which holds at
most 255 characters or bytes.

**Keeping deleted rows.** A mirror target with `"softDelete": true` keeps a row
the source deletes, marked instead of removed: `_duckle_deleted` is true and
`_duckle_deleted_at` holds when the delete was committed. The row keeps the
values it last had, even one written and deleted before the target applied
either, and a key written again comes back live. A truncate marks every row
the target held then, at its time. A copy (a reload, or a first copy into a
table that has the two columns already) keeps the marked rows and marks any
row the source no longer has at the time of the copy. `verify` and `compare`
count only live rows, and a repair marks a row the source does not have
instead of deleting it. With `initialLoad` `truncate` or `none` the target's
own table needs the two columns, and the target says which to add until they
are there. It is on PostgreSQL, MySQL, SQL Server, DuckDB and SQLite targets;
a history target keeps every delete already.

**Nothing lost, nothing applied twice.** A batch is written to the workspace
before the source is told it may let go of that part of its log, each target
records the last batch it applied, and applying a batch again changes nothing.
A transaction is never split, however large. A target that fails tries again,
waiting twice as long each time up to five minutes, without holding up the
others, and a source that cannot be reached does not stop the targets catching
up on what is already stored. Applied batches are kept for `retainHours` (24).
A target added later starts from a copy of every table, so it needs none of
the batches already pruned; one with `initialLoad` `none` copies nothing and is
given every batch still kept. A reload copies a table into such a target all
the same, into its own table as `truncate` does; a history target keeps every
change it holds, and the copy is added after them.

**Verify and repair, row by row.** `verify` reads each table at the source as
its first copy does, and the target's copy through DuckDB, joins the two on
the key and counts the rows each target is missing, has extra (or more than
once), or holds different, with a few of their keys. Values are compared as
the target holds them, so a narrower column there is not taken for rows that
differ. While the task runs, a row whose change is still on its way would look
different too: when rows differ, `verify` waits (`--wait`, 60 s) for the task
to finish a pass with nothing left to do, then looks again and counts only the
rows that still differ with neither side changed in between. A task that is
not running cannot be caught up, so what it finds is marked unconfirmed.
`repair --table` puts right the keys the last verify found: the running task,
between batches, rewrites those rows from the source as it is then and deletes
the ones the source no longer has, so no change can land on a row between the
repair reading it and writing it. No other row is written. A stopped task does
it when it next runs. `verify` reads PostgreSQL, MySQL, SQL Server, DuckDB and
SQLite targets.

**What it refuses.** A table PostgreSQL could not identify rows of, with no
primary key or with `REPLICA IDENTITY NOTHING`, is refused before it is added
to the publication, because publishing it would make PostgreSQL reject every
UPDATE and DELETE on it in your application. A table under `REPLICA IDENTITY
FULL` with no key can go to a history target, not a mirror, which matches rows
on a key. A slot that disappeared, dropped or
invalidated by `max_slot_wal_keep_size`, is not silently made again, which
would skip every change in between: the task stops and says so, and `reset`
copies afresh. A column added at the source is added to a PostgreSQL target,
typed as the source declares it; any other target stops and names the column to
add, then carries on by itself once it is there (an Oracle, Snowflake or
Databricks target after a `reload` of the table).

**A MySQL source.** Name `src.mysql` as the source and its tables as
`database.table`. The server must log rows whole (`binlog_format` `ROW` and
`binlog_row_image` `FULL`, as MySQL 8 does by default, and
`binlog_row_value_options` not `PARTIAL_JSON`), and the user needs `REPLICATION
SLAVE` and `REPLICATION CLIENT`. Nothing is made at the source: the task keeps
its own place in the binary log, as `file:position`, and the server keeps its
logs for `binlog_expire_logs_seconds` whether the task has read them or not, so
a task stopped for longer than that is refused, not carried on with changes
missing, and `reset` copies afresh. A mirror needs a primary key, or a unique
key of `NOT NULL` columns. A row reads the same whether it came with the first
copy or from the log afterwards: a `TIMESTAMP` in the server's time zone,
`TIME` and `JSON` as MySQL writes them. A column added while the task is behind
needs the log to name its columns (`binlog_row_metadata` `FULL`); under
`MINIMAL`, MySQL's default, the task stops rather than risk a value landing in
the wrong column, and says to set it to `FULL` and `reset`.

**A SQL Server source.** Name `src.sqlserver` as the source and its tables as
`schema.table` (`dbo.orders`). Change data capture must be on for the database
(`sys.sp_cdc_enable_db`) and for each table (`sys.sp_cdc_enable_table`), and
SQL Server Agent must run its capture job (Azure SQL Database runs it by
itself); `validate` names the statement for whatever is missing. The user needs
to read the tables and the `cdc` schema, as `db_owner` can. Nothing is made at
the source: the task keeps its own place, an LSN, and SQL Server's cleanup job
removes captured changes after its retention (three days by default) whether
the task has read them or not, so a task stopped for longer is refused, not
carried on with changes missing, and `reset` copies afresh. A mirror needs a
primary key, or a unique key of `NOT NULL` columns. A row reads the same
whether it came with the first copy or from the change tables afterwards. Only
the columns a capture instance records are replicated: a column added at the
source is replicated once a second capture instance is made for the table
(`@capture_instance`). The task moves to it where it starts, adds the column to
a PostgreSQL target, and says to `reload` the table for the values written
before. Drop the old instance once the task has read past the new one's start:
dropped sooner, it takes changes the task has not read with it, and the task
refuses to carry on until `reset`. SQL Server refuses `TRUNCATE` on a captured
table, and `geometry`, `geography`, `hierarchyid` and `sql_variant` columns are
not replicated.

**An Oracle source.** Name `src.oracle` as the source, with the settings the
`src.oracle` component takes (`connect`, `user`, `password`, or a saved
connection), and its tables as `OWNER.TABLE` in capitals (`HR.ORDERS`).
Connect to the pluggable database that holds the tables, not the root
container. The task reads the redo with LogMiner, so the database must be in
`ARCHIVELOG` mode with minimal supplemental logging on (`ALTER DATABASE ADD
SUPPLEMENTAL LOG DATA`), and each table must log all its columns (`ALTER TABLE
... ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS`); `validate` names the statement
for whatever is missing. The user needs `LOGMINING`, `EXECUTE` on
`DBMS_LOGMNR`, `SELECT` on `V$DATABASE`, `V$TRANSACTION`, `V$LOG`,
`V$ARCHIVED_LOG` and `V$LOGMNR_CONTENTS`, and `CREATE TABLE` with a quota:
before each read the task commits to a table of its own,
`DUCKLE_REPLICATION_FLUSH`, one row per task, and waits for the write, so no
commit is passed over for its redo not being on disk yet. `remove` deletes the
task's row, and the table once it is empty. A transaction still open when a
read ends is read whole the next time. Oracle keeps archived redo until it is
deleted (by RMAN or a retention policy): a task stopped for longer than that is
refused, not carried on with changes missing, and `reset` copies afresh. A
mirror needs a primary key, or a unique key of `NOT NULL` columns. A row reads
the same whether it came with the first copy or from the redo afterwards:
`NUMBER` with a precision as `BIGINT` or `DECIMAL`, `NUMBER` without one and
`FLOAT` as exact text, `DATE` and `TIMESTAMP` as `TIMESTAMP`, a time zone as
`TIMESTAMPTZ` in UTC, `INTERVAL` as text and `RAW` as `BLOB`. `CLOB`, `NCLOB`
and `BLOB` columns are left out with a warning, as the redo does not carry
their values with the row, and a table with a column of another type
(`BOOLEAN`, `JSON`, `XMLTYPE`, `LONG`, an object type) is refused. `TRUNCATE`
empties the target. A column added at the source comes with the rows written
after it, as from PostgreSQL. A table that stops logging all its columns stops
the task until it logs them again, and a column dropped or changed to another
type stops it until `reset`.

**Running it.** `start` runs a task in a process of its own, so it keeps going
after the window that started it closes. Under `duckle serve`, a task that was
started and whose process is gone, after a restart of the machine or a crash,
is started again within 30 seconds, and one that cannot be started is tried
less and less often, up to every 15 minutes; a stopped task stays stopped. A definition
edited while the task runs is picked up between batches. Status reports each
target's backlog and how far behind it is, and how much log the source holds
for the task (on MySQL, SQL Server and Oracle, how much it has not read yet), with a
warning past `maxLagMb` (4096).

**Targets in other regions.** A target in another region can be applied there,
by a runner of its own, instead of across the network from where the source is
read. Give the target a `site` and the task a `store` every site reaches:

```json
"targets": [
  { "name": "us", "componentId": "snk.postgres", "properties": { "connectionRef": "pg-us" } },
  { "name": "eu", "componentId": "snk.postgres", "site": "eu",
    "properties": { "connectionRef": "pg-eu" } }
],
"store": { "url": "s3://replication-bucket/duckle" }
```

Where the source is read, the runner applies the targets with no site and puts
every batch in the store. In the other region, a runner started with
`DUCKLE_REPLICATION_SITE=eu` and the same definition applies only the `eu`
targets, from the store, and records there how far each one got. The store is
`s3://` (or anything that speaks its API, such as MinIO), `gs://`,
`az://`, or a folder every site can reach. Its credentials and settings go in
`storageOptions` under the store's own names (`aws_region`,
`aws_access_key_id`, `aws_endpoint`, `google_service_account_key`,
`azure_storage_account_name` and the rest), with `${ENV:NAME}` for secrets.
Any not given are read from the environment, as the cloud's own tools read
them (`AWS_*`, `GOOGLE_*`, `AZURE_*`), and a name the store does not take is
refused rather than ignored.

A batch leaves the store once every target at every site has it and
`retainHours` has passed; a site that has not reported yet keeps every batch.
Each batch is checked against its digests where it lands. A second runner that
reads the same source into the same store is refused, and a workspace keeps the
site it first ran the task at. A site's first copy of a table reads the source
directly, so each site needs the source's connection for that copy; every change
after it comes from the store. Status where the source is read shows every
target, those at other sites as it last heard from them (once a minute while it
runs); at another site, it shows that site's own, and a reload is asked for at
the site that applies the target. A reset where the source is read empties the
task's part of the store first, and is refused while the store cannot be
reached, so every other site starts over with it. Reset or remove the task at
another site to clear what it applied there; only where the source is read do
they let go of the source and the store. Anyone who can write to the store can
change what lands on the targets, so give write access only to the sites that
run the task. S3 (on MinIO) and folder stores are run by the test suite; Google
Cloud Storage and Azure go through the same client but have not yet been run
against the real services.

**Sources and targets.** PostgreSQL, MySQL, SQL Server and Oracle sources, and
PostgreSQL, MySQL, SQL Server, Oracle, DuckDB and SQLite targets, each run
against a real database by the test suite. `compare` counts every target but
Oracle, Snowflake and Databricks. Snowflake and Databricks targets go through
the same sinks, tested against stand-ins for their APIs, and have not yet been
run against the real services.

**Who may do what.** Under `duckle serve`, a viewer sees tasks; an operator
starts, stops, checks, compares, verifies, repairs and copies a table again;
only an administrator writes a definition or resets or removes a task, in the
web editor as on the console. Put credentials in a saved connection (`connectionRef`) or
`${ENV:NAME}`: a password written into a definition is saved with a warning and
shown as `***` wherever the definition is shown, and saving `***` back keeps the
saved value.

**From an agent.** The MCP server's `replication_list`, `replication_status`,
`replication_events`, `replication_save`, `replication_validate`,
`replication_start`, `replication_stop`, `replication_reload`,
`replication_compare`, `replication_verify`, `replication_repair`,
`replication_reset` and `replication_remove` tools give
Claude Code, Claude Desktop or any MCP client the same control, and
`duckle serve` offers them at `/api/mcp` under the caller's role.

**From Duckie.** Ask the desktop app's assistant to replicate tables ("Replicate
public.orders from Postgres to MySQL and keep it in step") and it drafts a task.
**Open in Replication** puts the draft in the Replication editor, unsaved: point
each `connectionRef` at a saved connection, save, check and start it yourself.

**From the swarm.** Switch the swarm's mission to **Replication task** and a
crew of agents sets up a new task from the goal, or takes on the one you pick:
it saves and validates the definition, starts the task, compares every table
with its source row by row and repairs what the comparison finds, each change
logged under the agent's name. See [Swarm mode](#swarm-mode-a-goal-in-a-tested-pipeline-out).

### Backfill without the desktop app (`backfill`)

Production deployments are headless, so replaying from an earlier point should
not mean getting at the server's workspace through a GUI:

```bash
duckle-runner backfill list  --pipeline ./pipelines/daily.json
duckle-runner backfill set   --pipeline ./pipelines/daily.json --node inc --value 2026-01-01 --type TIMESTAMP
duckle-runner backfill clear --pipeline ./pipelines/daily.json --node inc
duckle-runner backfill list  --pipeline ./pipelines/daily.json --json      # for CI and agents
```

**One pipeline, one folder.** Every run of a pipeline keeps its state under the
pipeline's file name, `state/daily/` for `pipelines/daily.json`, whether the
editor, the CLI, the console or either scheduler started it. So
`backfill list --pipeline pipelines/daily.json --workspace .` shows what an
editor run saved, and the editor's Backfill panel edits what a scheduled run
reads. Editor runs used to file it under the display name instead, so a
watermark built up in the editor started over the first time anything else ran
the pipeline, and a CDC feed delivered again what the editor had applied. The
first editor run, or Backfill panel, after upgrading moves that state across,
node by node where the file name has none of its own yet.

**Ten node kinds keep state in that folder, and only two resume from a value a
person can write down.** `xf.incremental` (a watermark) and
`src.ducklake.changes` (a snapshot id) can be set; a `src.kafka` resume offset,
a `src.pulsar` message id, a `src.spool` byte position, an `xf.tumble` buffer
pointer, a `src.postgres.cdc` slot position, a `src.sqlserver.cdc` LSN, a
`src.mongodb.cdc` resume token and a `src.mysql.cdc` binlog position are listed and can be cleared, but `set` on
them is **refused**. A replication slot cannot be moved back, and moving one
forward by hand would skip changes nobody received. Writing `{value,type}` over a
tumbling window's state would drop the pointer to the rows it is holding and
delete them on the next run, with nothing to report it.

Clearing is not always a full reload, and the tool says so: a Kafka node with
`startFrom: latest` skips whatever is already in the topic when it has no saved
offset, so clearing it moves PAST that backlog rather than replaying it.

The same three operations are on the console API and MCP, so a replay can be
driven from CI or an agent as well as the CLI:

```
GET    /api/watermarks?file=pipelines/daily.json          viewer
POST   /api/watermarks?file=pipelines/daily.json          operator
DELETE /api/watermarks?file=pipelines/daily.json&node=ID  operator
```

Reading needs a viewer; changing what the next run processes needs an
operator. All four surfaces - desktop panel, CLI, API, MCP - call the same
engine functions, so the kind guard cannot be bypassed by picking a different
one.

### When the rows land and the position does not

A node's position is saved after every sink has written, so a run that fails
before that point leaves it where it was and the next run reads the same rows
again: nothing is lost. A failure in the save itself comes after the rows have
landed. A locked or read-only state file, or a full disk, fails the run with
`the pipeline ran and wrote its output, but its state could not be recorded`,
and starting the next run from the old position would read those rows a second
time, so an appending sink would hold them twice.

So the position that run reached is kept beside the state file, as
`state/<pipeline>/<node>.json.unrecorded`, and goes in place before the next
run reads anything. A retry by hand, the next scheduled run and the next
`follow` pass all carry on from where the rows stopped. While the position
still cannot be put in place, a run refuses to start rather than read them
again. A change made to the position since then - through Backfill,
`backfill set` or `backfill clear`, or by hand - wins, and the kept position
is dropped. To read those rows again on purpose, delete the `.unrecorded` file
first.

When not even that file can be written, nothing stops the next run reading the
rows again, and the error says so. A sink that upserts or merges on a key takes
the repeat without duplicating it; one that appends does not.

### Push sources that do not lose what arrives (`listen` + `src.spool`)

`src.webhook` and `src.websocket` collect INSIDE a pipeline run: they bind or
connect, take N messages or time out, and stop. Right for a one-shot capture,
wrong for anything continuous - between runs the port is closed and arriving
requests are refused. Under `follow` that gap is every batch boundary.

`listen` is the other half. It keeps the listener up and appends what arrives
to an append-only NDJSON spool; a pipeline reads that spool with `src.spool`,
from wherever the last **successful** run stopped:

```bash
duckle-runner listen --port 9000 --spool ./spool/hooks.ndjson --path-filter /hooks
duckle-runner follow ./pipelines/hooks.json --idle-ms 500
```

Arrival is decoupled from processing, so a slow batch, a failed batch or a
restart costs nothing that already arrived. Append-only plus a byte offset is
the whole trick: the reader never deletes and the writer never rewrites, so
there is no race between them.

A record is `{received_at, method, path, headers, json|body}` - a JSON body is
embedded under `json` so the pipeline can address its fields, and anything else
is kept verbatim under `body` rather than dropped for not parsing. The spool is
written and flushed BEFORE the 200 goes out, because a 200 tells the sender its
delivery is safe and webhook senders do not retry those.

### Resource budget (`--memory-limit`, `--threads`, `--max-temp-size`)

A run uses all of the machine it runs on. On a dedicated box that is what
you want; on a shared server one unexpectedly large job should not be able to
take everything else down with it.

```bash
duckle-runner --pipeline ./daily.json   --memory-limit 24GB --threads 8   --temp-dir /data/duckle-tmp --max-temp-size 300GB
```

`--max-temp-size` is the one worth setting deliberately. **DuckDB's own
default is 90% of available disk space**, so without it a single large join or
sort can fill the volume the OS is on - which is an outage, not a slow
pipeline. `--memory-limit` is a spill threshold rather than a hard ceiling:
above it DuckDB writes to the temp directory and keeps going, so the limit
buys predictability, not failure.

Each run spills into its own subdirectory of `--temp-dir`. Pointing several
concurrent runs at one shared directory is what a person does to move spill
onto a bigger disk, and it used to make them unsafe: four concurrent spilling
queries sharing a directory lost 3 of 12 to segfaults and delete failures.

The flags set the same variables the engine reads (`DUCKLE_MEMORY_LIMIT`,
`DUCKLE_THREADS`, `DUCKLE_TEMP_DIR`, `DUCKLE_MAX_TEMP_DIR_SIZE`), so a flag, a
workspace-wide export and a per-stage setting all land in one place, with the
most specific winning. Two more have no flag and need DuckDB 2.0:
`DUCKLE_ASYNC_THREADS` and `DUCKLE_READ_AHEAD_DEPTH`, which bound the pool
DuckDB reads object storage on and how far ahead it reads. `--gpu
auto|on|off` (`DUCKLE_GPU`) chooses GPU acceleration for the run; see
[GPU acceleration (NVIDIA Sirius)](#gpu-acceleration-nvidia-sirius).
`--execution single|multi` (`DUCKLE_EXECUTION`), with `--quack-servers`,
splits what DuckDB servers can run across them; see
[Multi-server mode](#multi-server-mode).

### Poll a remote source without downloading it (`src.changed`)

A pipeline that watches a bulk source should not pay for the object to find
out whether it was needed. `src.changed` compares what a HEAD or an SFTP stat
reports against the last fingerprint it **successfully processed**, and emits
a row only for what moved. `https://`, `s3://` (including MinIO, Backblaze B2,
Cloudflare R2 and other S3-compatible stores, through a saved connection or
credentials on the node) and `sftp://`.

Two shapes, because they are the same question asked of a different number of
objects:

- **object** - one URI replaced periodically. A row when its fingerprint
  differs, nothing when it does not.
- **listing** - an `sftp://` directory or an `s3://` prefix of immutable
  files. Lists it, compares each entry, and emits the new and changed ones as
  ordinary rows for a `ctl.foreach` or an artifact copy downstream. S3 listings
  follow continuation tokens, so a prefix larger than one page is enumerated
  fully rather than silently truncated at the first thousand.

Rows carry `uri`, `name`, `size_bytes`, `modified_at`, `etag`, `fingerprint`
and `status` (`new` / `changed`). `size` carries the same value as
`size_bytes`, under the name earlier versions used.

**The first run is a choice.** A prefix can already hold years of drops, and
`firstRun` says what happens to them: `emit_existing` (the default) emits them
all, which is a backfill; `baseline_existing` lists all of them - not just
`maxEntries` - records them as already there, and emits nothing. Later runs
emit what is added, and anything that was already there once it is replaced.
The baseline is recorded as **observed, not processed**, kept apart from what
the pipeline has actually processed, so state never claims work that was not
done. It needs `trackState` on, and a misspelt mode is refused rather than
read as either one.

**A quiet poll is not a plain success.** When nothing changed the node reports
`unchanged`, so a working poll and a broken one are told apart - a healthy
source can be unchanged hundreds of times between updates, and that has to
stay countable.

**Fingerprints are conservative on purpose.** None of the signals are
guarantees: an ETag can be absent, can weaken under compression, and on S3 is
a digest-of-digests for a multipart upload rather than the object's hash;
Last-Modified has one-second resolution; SFTP offers mtime and size. A missing
or unreadable signal therefore counts as **changed**. Re-reading something
unnecessarily costs compute; skipping something that did change loses data and
reports nothing.

What was processed advances only when the whole run succeeds, and only for
rows that were actually emitted - so a failure downstream re-offers the same
files, and a run capped by `maxEntries` does not mark the remainder as done.
`maxEntries` caps what a run emits, not how far it looks: an S3 listing walks
past what is already processed to reach the rest of the prefix. `include`
and `exclude` take comma-separated globs matched against the path below the
directory or prefix (`*.zip`, `archive/*`), with exclude applied last. `modifiedSince` (inclusive) and `modifiedBefore`
(exclusive) bound it by modification time, in UTC - a bare date is midnight
UTC - and keep a file whose time the server does not report. `orderBy`
decides which files a capped run takes first: `name` (the default) is oldest
first only when the names carry the date, and `modified` goes by each file's
modification time, the name breaking ties.

### Maintain a DuckLake through the same pipelines (`src.ducklake.maintain`)

A lakehouse that is written to continuously eventually needs maintaining as
well as filling: frequent incremental writes leave many small files, snapshots
accumulate, and files stay referenced longer than they need to be. Those
operations used to live outside Duckle.

Each operation is **one DuckLake function**, and its options are that
function's options - compact, rewrite files heavy with deletes, expire
snapshots, clean up files an expired snapshot released, delete orphaned files,
flush inlined data, or read per-table storage statistics. Nothing here invents
storage semantics, so what it does follows the installed DuckLake rather than
anything Duckle decided.

The result comes back as **ordinary rows**, which is what lets a quality check
or an alert read a compaction the way it reads anything else, and the node
reports what changed: `ducklake compact: 1 row(s) - files 4 -> 1, 1.1 KB ->
513 B`.

Three things about deleting, since that is where this gets dangerous:

- The three destructive operations support **dry run**, which lists exactly
  what would go and changes nothing.
- Ticking dry run on an operation DuckLake cannot dry-run is **refused, not
  ignored** - an ignored dry run deletes while the operator believes nothing
  will happen.
- **Snapshot expiry does nothing without an explicit retention boundary.**
  That is DuckLake's own default and it is surfaced rather than replaced, so a
  scheduled job that forgot its boundary does nothing instead of deleting
  history.

Two maintenance runs against one catalog serialise on a lock rather than
racing, so a weekly compaction overlapping a monthly cleanup waits instead of
failing a two-hour job at its commit.

### Never buy the same row twice (item checkpointing)

The failure this exists for:

```
399,999 successful paid calls
request 400,000 fails permanently
rerun repeats all 399,999 calls
```

Tick **Remember completed rows** on `xf.ai.llm`, `xf.ai.classify` or
`xf.ai.embed` and each row's result is stored **as it arrives** - not when the
stage finishes - so a failure on the next row keeps everything already bought. A
rerun reuses them and calls the API only for what is missing.

`xf.ai.embed` needs one extra step, because its billable unit is the **batch**
rather than the row: the rows it already has are taken out first, only what is
left is chunked and sent, and everything goes back in the input order. An
embedding attached to the wrong row would be worse than paying for it twice.

The **output** is stored, not just the fact of success. A success marker without
the output leaves the item unable to run again and unable to be rebuilt, which
is not resumable at all.

Identity is the logical key **and** the whole input row **and** the stage's own
configuration - the model and prompt for `llm`, the model and **category list**
for `classify`, the model for `embed`. Asking a different question of the same
text is different work. All three, because each alone is wrong:

- a business key alone reuses the old answer for a row whose text changed
- an input fingerprint alone misses that the prompt changed underneath it

With no key named, the whole row is the key: a volatile column like a run id
then costs reuse rather than causing a wrong answer, which is the safe
direction.

```bash
duckle-runner checkpoint status                      # what each stage holds
duckle-runner checkpoint prune --retain-days 30      # bound it
```

Pruning is explicit. These entries are results that were already paid for, so
nothing is dropped on a default nobody chose.

### The feed already published its schema (XSD)

A national register hands you a 400-element XSD next to the data. Retyping it
into the Schema tab is repetitive, and a typo in it is a silently mistyped
column rather than an error.

Point `src.xml` at the XSD instead:

```
XSD file : schemas/cbe.xsd
Row path : Root/Enterprises/Enterprise
```

```
@id       bigint      <- xs:long attribute, use="required" so NOT NULL
Number    varchar     <- a named simple type, followed down to xs:string
Employees integer     <- xs:int
Turnover  decimal     <- xs:decimal stays exact; these feeds carry money
StartDate date        <- xs:date
Active    boolean     <- xs:boolean
```

Only read when the Schema tab is empty, so anything you declare by hand wins.

**It is read for types, not as a gate.** Nothing is validated against the XSD at
run time: full-document validation on every production load is expensive and is
not what the schema is wanted for. It is wanted so the bounded Parquet path can
skip per-batch inference and a daily run keeps the same column types.

The derived schema describes what Duckle's reader **produces**, which is not
quite what the XSD describes: attributes arrive as `@name`, a repeated child as
an array and a nested child as an object, so those are declared as text.
Deriving the abstract XSD shape instead would produce casts that fail on every
row.

The **exact schema bytes** are recorded in the signed run manifest, alongside
every other input the run read:

```json
{"role":"input","name":"xsd","uri":"schemas/company.xsd",
 "sha256":"eb1803ae...","sizeBytes":812}
```

A configured path can stay the same while the bytes behind it change, and the
derived column types change with them. The path alone would say nothing about
which schema a given run actually used.

**An `xs:import`, `xs:include` or `xs:redefine` is followed**, under rules that
keep a schema set from becoming a way to read the disk or the network:

- Resolved relative to the document that **named** it, not to the root, so a
  nested set loads the way its author laid it out.
- Confined to the root schema's own directory. `..` is folded *before* the check,
  because checking a path and then normalizing it is how a confinement is walked
  past.
- A **local** schema set may not fetch over the network. A remote one resolves
  through the shared HTTP agent, which is where the workspace network policy
  applies, so an import is subject to the same allowlist as anything else.
- A cycle loads once and stops, and a document shared by two parents is read
  once.
- Ceilings: 64 documents, 16 levels deep, 8 MiB in total.
- Every imported document is hashed into the run manifest alongside the root. A
  change to any of them changes the derived columns just as much.

**The whole set is one parser contract.** A publisher can replace the bytes
behind a URL that never changed, and the next run then parses the feed into
different columns and publishes the result as though nothing happened. The
manifest records what was used, but only after the data is out. So the resolved
set is fingerprinted, and the fingerprint is remembered the first time it is
seen, in `.duckle/xsd_contracts`:

| `xsdChangePolicy` | on a change |
|---|---|
| `warn` (default) | says so once, accepts the new set, run continues |
| `fail` | refuses the run until you accept it with `duckle-runner xsd accept` |
| `allow` | does not look |

Inspect accepted contracts with `duckle-runner xsd list --workspace <dir>`. To
approve the fingerprint printed by a failed run, use
`duckle-runner xsd accept --workspace <dir> --uri <schema-uri> --fingerprint <sha256> --reason <why>`.
The acceptance is written to the audit log with the actor, old and new
fingerprints, and reason.

The fingerprint covers **every** document in the closure, not the root, because
an `xs:include` three levels down decides a column's type just as much - a root
whose bytes never moved is no evidence that anything held. It is canonical, so
a schema that merely reorders its own imports is not a change.

Two things are still refused, because the alternative is a column list that
quietly stops early. An import naming a namespace with **no `schemaLocation`**
has nothing to resolve. And two schemas declaring a *different* type under the
same local name cannot both be honoured, so the run says which name clashed
rather than picking one and changing a column's type silently.

### A fan-out over two million parents

`src.rest` with a **URL per upstream row** turns `/companies` into
`/companies/{id}/officers` - one request per parent, one relation out. At
registry scale three things about that mattered, and none of them were the
requests themselves.

**Memory.** The fan-out used to hold every child row in one list until the stage
ended, so a 2M-parent walk was bounded by RAM rather than by the API. It now
writes as each walk finishes. Memory is the parent list, the walks in flight and
one write batch; the total number of children is no longer in that sum.

**Concurrency.** **Requests in flight** puts N parents in the air at once.
Workers pull the next parent rather than being handed a slice, so one slow
endpoint does not leave the others idle at the end of their share.

```
c  ok (8 rows) - rest: materialized 8 rows (8 page(s)) into c (unordered: 4 requests in flight)
```

Above 1, **the output order is not the upstream order** - rows land as their
requests finish. That is said in the field, in the node's message and here,
rather than left to be discovered when a downstream `LIMIT 10` returns different
rows on a rerun. **Carry upstream column** is what makes a child row traceable
without order, which is why it exists.

**One bad parent.** **When a row request fails** chooses:

| | |
|---|---|
| `Stop the run` | the default, and what it did before |
| `Skip that row` | drop it and carry on |
| `Send it to the reject output` | carry on, and keep the failure as a row |

```
parent_key | url                             | error         | failed_at     | __node_id | __error_code   | __rejected_at
2          | http://.../companies/2/officers | REST HTTP 500 | 2026-08-28... | officers  | request_failed | 2026-08-28 ...
```

One failure in a million requests should not discard the 999,999 that worked,
and a run that half-failed is only operable if the failures are somewhere you
can query rather than only in a log. The reject relation is built even when
empty, so a node wired to it binds on a clean run too.

`_page_number` is now per parent walk. A global counter said 4001 for the first
page of the 4001st company.

### A fan-out that died at row 900,001

Tick **Remember completed rows** on `src.rest` and each upstream row is recorded
as its requests finish. A rerun does not fetch it again:

```
c  ok (3 rows) - rest: materialized 3 rows (0 page(s)) into c,
                 3 parent(s) reused from the checkpoint
```

It is the **same store the AI steps use**, on purpose. A fan-out with its own
record of what succeeded would be a second answer to the same question, and two
records of that kind drift apart. Resume falls out of the execution shape rather
than sitting beside it.

Identity is the carried parent key when there is one and the whole upstream row
otherwise, plus everything that shapes the request - URL, template, method, body,
response path, and the saved incremental cursor. Change any of them and the old
answers are not reused, because they answered a different question.

The destination may be **`s3://`**, using the object-storage connection on the
node, so a raw zone can be the raw zone rather than a local staging step. It is
written before the parse either way, so no parsed row can exist without its
source being durable - which a later copy stage could not promise.

`src.html` takes the same setting. It already fetched once, so the archived page
and the parsed page are the same bytes rather than two requests that might
differ, and its rows carry the same two columns.

Each parsed row carries `_response_uri` naming the artifact it was parsed out
of, so nothing downstream re-derives the destination template - which `{date}`
would not reproduce on a run that crossed midnight anyway. The artifact is
written **before** the parse, so a row can never name a file that does not exist.

### Following pagination a server rendered

Set a **Next-page link** selector on `src.html` and Duckle follows the link the
page names, then the one that page names, until a page names none:

```
Next-page link : a.next
Link attribute : href
Max pages      : 100
```

Relative links resolve the way a browser resolves them - against the page URL,
or a `<base href>` when the document sets one. A bare `?p=2` keeps the path and
replaces the query; `../next` climbs one directory. Getting that wrong does not
error, it silently fetches the wrong page, so each shape has its own test.

A walk that stops EARLY - a page that failed, or the page cap reached with a
link still to follow - reports the run as **incomplete** and stops anything
downstream, the same as a budget stop. Skipping a document in a corpus loses
that document; skipping a page in a chain loses every page after it, because
the link to them was on the page that failed.

Bounded three ways, because the link is written by someone else: a page cap, a
stop when a page names no link, and a stop when a URL **repeats**. That last one
matters most - a next link pointing back at page 1 is a cycle, not a long list.

Every page goes through the same transport, capture and provenance as the first,
so `_response_uri` and `_response_sha256` identify the page a row came from.

Ignored when documents are wired in from upstream: that list already names every
page it wants, and following links out of it would fetch pages nobody asked for.

### Handing a scanned page to your own OCR

Duckle does not do OCR, and will not: rasterising needs a native rendering
engine plus per-language trained data, which would end the self-contained
cross-OS build. What it owes instead is a page you can render **without
guessing** - so a page with no text layer arrives carrying everything an
external stage needs.

```
src.changed  ->  xf.artifact.copy  ->  src.pdf  ->  filter  ->  code.python
                 (localise)            (pages)     (no text)   (your OCR)
```

```sql
SELECT document_uri, page_number, source_sha256
FROM pages
WHERE has_text_layer = false
```

| column | what the OCR stage does with it |
|---|---|
| `document_uri` | opens it |
| `page_number` | renders that page |
| `source_sha256` | pins the bytes, so a re-render is reproducible |

Then, in **your** locked environment - the one `uv.lock` pins, so the render is
the same next month:

```python
import fitz  # PyMuPDF

def process(row):
    page = fitz.open(row["document_uri"])[int(row["page_number"]) - 1]
    row["image_path"] = f"/work/{row['source_sha256']}-{row['page_number']}.png"
    page.get_pixmap(dpi=300).save(row["image_path"])
    return row
```

**Localise before OCR.** That is the one constraint. When `src.pdf` fetches a
remote document it spools, parses and deletes - one document at a time, so the
bound is a document rather than the corpus - and `document_uri` is then the
remote URI, which a Python step cannot open. Re-fetching it would be neither
stable nor reproducible: a URL is a name that can be rebound, so the second
fetch may not be the bytes that were parsed. `xf.artifact.copy` first, and
`document_uri` is a local path.

PyMuPDF, Docling, PaddleOCR and Tesseract all work from that pair, and none of
them become Duckle's problem.

### A cursor that reaches the request

Filtering after the fetch is not incremental for an API. You still pay for the
whole dataset every run, so for a large API it is a full reload with extra
steps. The cursor has to reach the request.

Name an **Incremental field** on `src.rest` and put `{incremental}` wherever the
API takes its cursor - the URL, a query parameter, the body or a header:

```
URL                  : https://api.example.com/changes?since={incremental}
Incremental field    : updated_at
Starting value       : 1970-01-01
```

```
run 1  GET /changes?since=1970-01-01   -> records up to 2026-03-05
run 2  GET /changes?since=2026-03-05   -> only what is new
```

The mark is the **highest value seen**, not the last one received - an API that
returns a page out of order must not move the cursor backwards and re-fetch
what was already taken. Numbers compare numerically and everything else
lexically, which is why ISO-8601 works without a date parser.

**It is saved only when the whole pipeline succeeds**, through the same deferred
queue every other watermark uses. A run that fails after this stage does not
advance the cursor past rows no sink ever received. Nothing REST-specific was
added for that; it is the mechanism `xf.incremental` and the Kafka resume point
already use.

`{incremental}` is a reserved name. When the node is also fanning out over
upstream rows, an upstream column called `incremental` is refused rather than
silently shadowed by the mark.

### A ceiling on the bill, not just on the rate

Rate limiting controls how fast money leaves. It does not control how much. A
prompt template that accidentally embeds a whole document, over a source that
grew tenfold overnight, is a bill nobody approved.

`xf.ai.llm`, `xf.ai.classify` and `xf.ai.embed` take a **Budget**:

```
Max requests                      : 1000000
Max input tokens                  : 500000000
Max output tokens                 : 30000000
Max estimated cost (USD)          : 50
Input price per million tokens    : 0.15
Output price per million tokens   : 0.60
```

Reaching one stops the stage. What happens then is the part worth reading:

```
status     : ok
incomplete : budget:maxRequests - the rows produced are correct and are not all
             of them; nothing downstream ran
  l   ok (5 rows) - ai.llm: stopped at the budget:maxRequests ceiling after
                    2 request(s), 20 input + 10 output token(s)
  k   skipped     - not run: an earlier stage stopped at its budget
```

- **Not a failure.** The rows already bought are correct and paid for. `status`
  stays `ok`, and a Plan step does not fail.
- **Not a plain success either.** `incomplete` sits beside `status` with a
  machine-readable reason, because alerting has to tell "we hit the ceiling"
  apart from "it broke", and a sentence cannot be matched on.
- **Everything downstream is skipped.** This is the point. Stopping is only the
  mechanism; the damage a budget stop prevents is a sink publishing two rows of
  five as if they were the answer.
- **No watermark advances.** An incomplete run read a window and processed part
  of it. Recording the end of that window would make the next run skip
  everything the budget stopped, permanently. This is the one place where "not
  a failure" still has to behave like one.
- **The checkpoint keeps what was bought.** Tick **Remember completed rows** and
  a rerun after raising the ceiling calls the API only for what is missing.

**How exact is it?** The request ceiling is exact: no request past the Nth is
ever issued, and it holds under concurrency (the slot is claimed with a
compare-and-swap, so eight workers cannot all take the same last one). Token and
cost ceilings cannot be, because tokens are only knowable after a reply. The
guarantee is precisely: **no request starts once the recorded totals have
reached the limit**, so the last one may carry the total past it by at most one
request's worth. Anything stronger would need a local tokenizer per model and
would still be an estimate.

A cost ceiling **with no prices does not compile**. It could never be reached,
and a limit that cannot fire is worse than no limit: it is a limit somebody
believes in. `duckle validate` catches it before a run rather than a run
discovering it after the first stage has started spending. Request and token
ceilings need no prices and work against a self-hosted endpoint.

### Extraction should produce columns, not a paragraph containing the answer

`xf.ai.llm` can ask for a shape instead of prose. Pick **A JSON Schema you
define**, paste the schema, and the provider enforces it while it writes
(`strict: true`). Tick **Turn the reply fields into columns** and each top-level
field lands as its own column, ready for a join, rather than a JSON blob a
downstream stage has to unpack.

The reply is checked again locally, and that is the point. An
OpenAI-**compatible** endpoint may accept `response_format` and ignore it, and a
silently unstructured answer is exactly the failure this removes. What is
checked: the reply parses, every `required` field is present, and each declared
top-level field is the type the schema says. Nested schemas are enforced by the
provider during decoding; re-implementing draft 2020-12 here to check them a
second time would be a large dependency for a second opinion, and it is not
claimed.

Three things are refused before a single request is billed:

- a schema that does not parse
- a reply shape of JSON Schema with no schema given
- a schema field with the same name as an incoming column, which expansion would
  silently overwrite

**When a reply does not match** defaults to stopping the run. An extraction that
quietly produced nulls for a tenth of its rows is worse than one that stopped;
the other setting is there for genuinely messy input.

The schema is part of the checkpoint identity, so adding a field to it does not
hand back yesterday's answers, which do not have it.

### Two machines that both look correct (Python environments)

```
machine A    .venv with splink==4.0.0
machine B    .venv with splink==3.9.1
```

Same pipeline, same `uv.lock`, different answers, and nothing anywhere says so.
Duckle now reads the environment as it **is** - the distributions installed in
it - rather than trusting a marker written by whoever created it. A stamp file
records an intention; `*.dist-info` records the fact.

Commit a `uv.lock` and the check turns on. A pipeline with a `code.python` node
is refused before it runs when the workspace `.venv` contradicts the lock:

```
error : python: the workspace .venv is not the environment uv.lock describes,
        so this run would not be the run the lock says it is:
          splink: installed 3.9.1, locked 4.0.0
```

```bash
duckle-runner python check      # exit 1 when it does not match, so CI can gate
duckle-runner python prepare    # rebuild .venv from the lock (uv sync --frozen)
```

**Nothing is installed during a pipeline run.** Resolving dependencies mid-run
would turn a missing package into a download, which an air-gapped box and a
scheduled job cannot have. `prepare` is a provisioning step: run it once, in CI
or at deploy time.

A package the lock names but that is not installed is **reported and does not
fail**. A lock resolves for every platform, so something absent here may simply
not apply here; a package that really is needed and really is missing raises
`ImportError` on the first row, which is already unambiguous. What does fail is
a version that contradicts the lock, or a package the lock never mentions -
those are the two shapes of "someone changed this environment". The workspace's
own project is not compared at all: `uv init` locks it as a virtual package,
which uv never installs.

**A deployed pipeline cannot silently run against an unprepared target.** A
bundle built from a workspace with a `code.python` step carries `uv.lock` and
`pyproject.toml`, so the target has something to verify against. On that target,
a lock with nothing installed in `.venv` is refused before the run starts:

```
error : config: python: /srv/app declares a locked environment (uv.lock) but
        nothing is installed in .venv, so this target is not prepared. Run
        `duckle-runner python prepare` on this machine before the pipeline runs,
        or point DUCKLE_PYTHON_BIN at the interpreter you mean.
```

That gap mattered: "missing packages" alone is deliberately not a failure, so an
absent or never-synced `.venv` produced only Missing entries and the run went
ahead against whatever Python the machine had. The lock is shipped, **not** the
environment - preparing the target stays an explicit step, because resolving
dependencies at run time is what an air-gapped box cannot have. Naming an
interpreter with `DUCKLE_PYTHON_BIN` is a decision, so it is exempt.

`DUCKLE_PYTHON_ALLOW_DRIFT=1` downgrades the refusal to a warning. There is
always a machine where the rule is wrong, and a check with no way past it gets
deleted rather than fixed.

With no `uv.lock`, none of this applies and `code.python` behaves exactly as it
did: `DUCKLE_PYTHON_BIN`, then the workspace `.venv`, then the system Python.

The signed run manifest records the Python version, the platform, the `uv.lock`
SHA-256 and the environment hash - but only for a pipeline that actually has a
Python stage, so an unused interpreter does not become noise in every manifest.

### Do not parse the same 40,000 PDFs twice (output caching)

The checkpoint above remembers each **item** as it is bought. This remembers the
**whole relation a stage produced**, so a stage whose inputs and settings have
not changed does not run at all - the parse, the script, the extraction, none of
it.

Tick **Skip this step when its inputs have not changed** on `src.pdf`,
`src.xml`, `src.html`, `code.python`, `code.javascript` or `code.wasm`. On the
next run the stage's output is served from the workspace cache instead of being
recomputed, and the node says so:

```
j  code.javascript  ok  reused cached output 3f9a1c22b4d0
```

It is off unless you ask for it, and it is deliberately hard to fool:

- The key is the component, the node's settings **and** a checksum of the rows
  arriving from upstream. Change any of them and the stage really runs.
- Secrets are stripped out of the key. A rotated password is not new work.
- **No upstream connection means no caching.** A stage reading the outside world
  has no input this pipeline can checksum, so keying on settings alone would
  hand back last week's parse of a file that has since changed. It is refused
  instead of guessed at.
- **A Python stage is keyed on its environment too**, and refused without one.
  The same script under a different pyarrow is different work; a stage running
  against whatever interpreter the machine happens to have has no identity to
  pin, so it is not cached at all.
- **An engine upgrade invalidates everything.** A stage is deterministic given
  a build: a parser fix makes the same input produce a different, better answer,
  and a cache that survived the upgrade would quietly keep serving the one the
  fix was meant to correct. That costs one slow run, which is the right side to
  err on.
- The list of components is an allowlist, not a denylist. Anything that writes
  somewhere, reads a clock or talks to a queue gives a different answer the
  second time, and reusing the first one would be wrong rather than fast.
- A cache that cannot be read or written is a slower run, never a failed one.

```bash
duckle-runner cache list                    # what is cached, by pipeline and node
duckle-runner cache clear --pipeline daily  # drop it
duckle-runner --pipeline p.json --no-cache  # distrust it for one run
```

`--no-cache` neither reads nor writes, so a run taken to settle whether the
cache is lying does not then overwrite the evidence.

Cached output lives under `<workspace>/cache/<pipeline>/<node>/` and can be
deleted at any time. Unlike the checkpoint above, nothing here was paid for -
it can all be recomputed, which is why clearing it needs no ceremony.

### A JSON column that appears late is not a column you lose

DuckDB decides what a JSON document's columns ARE from the first `sample_size`
records - 20480 by default. On records that do not all carry the same keys, that
**silently drops** every column first appearing later: the read succeeds, the
rows look right, and a field is simply gone. No error, nothing to notice.

`src.json` now scans everything by default (`sampleSize: -1`). That costs an
extra pass over the file, which is the honest price of not losing columns. Set a
number if you know your records are uniform and would rather have the speed.

### Make forbidden things impossible, not discouraged (workspace policy)

Roles answer *which control-plane actions may this key invoke*. A different
question matters once an AI agent or a CI job can write pipelines: **which
capabilities may a pipeline in this environment contain at all**. An agent with
legitimate write access to the repository defeats the first entirely.

"Do not modify production data" in a prompt is guidance. A policy file is a
boundary.

```yaml
mode: enforce
components:
  deny: [code.shell]
network:
  allowedDomains: [api.registry.example]
sinks:
  allowedConnections: [dev_lake]
  allowedS3Prefixes: ["s3://company-development/"]
  deniedSchemas: [production]
filesystem:
  allowedPaths: [/var/lake/dev]
state:
  allowMutation: false
```

`DUCKLE_POLICY_FILE` points at the authoritative one, from outside the
workspace. `.duckle/policy.yaml` may then add restrictions.

The SQL nodes (Inline SQL, the SQL source and the SQL sink) run the SQL they
are given, which no write rule can see into, so denying `code.sql` (or the
whole `code.*` family) denies all three.

Four things make it a boundary rather than a check:

**Enforcement is at plan time, and again at the point of the act.** An agent
that can write the pipeline can also invoke a path that skips a validation step,
so the check sits where a pipeline becomes executable - a denied capability has
nowhere to run, rather than having failed a check somebody can route around.
Nothing is written before the refusal.

Plan time alone is not enough, because a plan-time check reads a URL out of a
node's properties and the request happens somewhere else entirely. So each rule
also holds where it is actually exercised:

| rule | also enforced at |
|---|---|
| `network.allowedDomains` | every connection, every redirect hop, and DuckDB itself |
| `state.allowMutation` | every component that advances saved state - incremental watermarks, DuckLake CDC snapshots, PostgreSQL CDC slot positions, SQL Server CDC positions, MongoDB change stream positions, MySQL CDC binlog positions, Kafka offsets, the `src.changed` seen-map, spool and REST positions, tumble windows and stored baselines - so `duckle-runner backfill`, the API, MCP and the panel all meet the same refusal |
| `extensions.allowUnsigned` | the DuckDB launch, which can withhold `-unsigned` but never grant it |

DuckDB is the reason that last one names two enforcers. Duckle's own HTTP
client checks every host it dials, but SQL that DuckDB runs never passes
through that client: `read_parquet` over https, a remote `ATTACH`, a `COPY` to
a remote URI, an extension that fetches on its own. Scanning the SQL for those
is not a boundary, because the SQL is generated by dbt, Python, templates and
MCP, and a path can be built at run time from a row. So under a restricted
network the run starts with DuckDB's remote filesystems disabled and community
extensions refused, both of which DuckDB will not let a later statement undo.
Local file access is untouched. Where an operator genuinely needs DuckDB-native
remote reads, `network.allowDuckdbExternalIo: true` in the server policy returns
them, along with the boundary they cost.

One thing is refused with or without a policy: a **dot-command**, a line in a SQL
body beginning with `.`. The DuckDB CLI intercepts those and runs them itself, so
no DuckDB setting and no component deny reaches them - `.shell` and `.system` run
a program, `.read` reads any file the process can and `.output` writes one, which
is the `code.shell` capability by another route. Duckle generates none, and no
valid SQL statement begins with a dot, so there is nothing to weigh and they are
refused outright.

**Prefixes match at a boundary, not as strings.** An allowed path of
`/var/lake/dev` does not admit `/var/lake/development`, and an allowed
`s3://co-development` does not admit `s3://co-development-prod`.

**Narrowing is the only operation the format has.** Denies union, allowlists
intersect, permissions AND. There is no expressible way to remove a deny or
extend an allowlist, so "a workspace may never widen a server policy" is
structural rather than a merge rule somebody has to keep getting right.

**`mode` comes from the server policy alone.** The workspace file is writable by
whatever writes the pipelines, so a workspace that could set `mode: report`
could switch the boundary off from inside the thing being bounded.

A policy file that is named and cannot be read **refuses the run**. Falling back
to "no policy" would mean a typo in the environment silently removes the
boundary. With no policy configured at all, nothing else changes.

**Check it in CI before anything runs** (`policy check`). Every pipeline in the
workspace, or the ones you name, is checked against the effective policy the way
a run checks it, with saved connections resolved and sub-flows expanded, and
every violation is listed rather than the first:

```bash
duckle-runner policy check                                  # every pipeline in the workspace
duckle-runner policy check --format sarif pipelines/load.json
```

It exits 1 on a violation, and 2 when there is no policy to check against: a
gate with nothing to check would pass everything. It reports violations under
`mode: report` too, so a policy can be tried in CI before it is enforced. A
database's `host` counts as a domain, so a sink pointed at a server outside
`network.allowedDomains` is refused when its pipeline is planned.

### Catch the run that looks fine and is not (`qa.baseline`)

Absolute rules catch a NULL where one is not allowed. They cannot catch this:

```
Monday       5,120,310 rows
Tuesday      5,131,244 rows
Wednesday    5,129,991 rows
Thursday       842,114 rows
```

Every one of those 842,114 rows can satisfy the schema and every row-level
rule. The pipeline stays green and publishes, which is more dangerous than a
crash - a crash is noticed.

`qa.baseline` profiles the current input, compares it against the **median** of
the last N accepted profiles, and either reports the comparison as rows or
fails the run. Median rather than mean, so one odd day does not drag the
baseline towards itself.

Row count, and per column the null count, null rate, distinct count, min, max
and mean. Rules take limits in either direction, as a percentage or as an
absolute: a null rate going from 0% to 5% is an infinite percentage increase,
so a percentage says nothing about it.

`groupBy` with `requireExistingGroups` catches a partition that stopped
arriving - a country missing from a feed - **even when the total row count is
unchanged**, because the other partitions grew to cover it. A dataset-level
rule cannot see that at all.

Deterministic throughout: rolling summary statistics and explicit thresholds,
no model. Only compact numbers are stored, never copies of the data. And the
new profile is accepted **only if the whole run succeeds**, so a bad day never
teaches the gate that bad is normal.

**Re-basing it when the source really did change.** A retired product line, a
migrated system, a rate that genuinely moved - the accepted history now
describes a world that is gone, and every run fails against it. A gate with no
way to say "this is the new normal" gets deleted, or has its thresholds widened
until it means nothing, which is worse because it still looks like a check.

```bash
duckle-runner baseline list                                    # what has a baseline
duckle-runner baseline inspect --pipeline orders --node qa     # accepted vs last run
duckle-runner baseline accept  --pipeline orders --node qa     # this is the new normal
duckle-runner baseline clear   --pipeline orders --node qa     # start the history over
```

`accept` promotes what the **last run measured**; it never invents a number, so
a node no run has measured has nothing to accept. That works because a refused
run still records its profile - the run an operator most needs to look at is
exactly the one the gate rejected, so that observation is written whatever the
outcome, unlike the accepted history.

Both `accept` and `clear` go through `state.allowMutation` and are written to
the audit log with the value they replaced, because "somebody cleared it" is not
reviewable and the number it held is. The same four operations exist over the
HTTP API and MCP.

### A corpus, not one file (`src.xml` on the artifact contract)

Wire an artifact relation into `src.xml` and it reads every document that
relation names, instead of one configured path - so change detection, an
immutable landing copy and the parser compose instead of each needing its own
notion of "where the file is":

```
src.changed  ->  xf.artifact.copy  ->  src.xml  ->  DuckLake
```

Each document is **streamed straight out of the artifact reader**. The pull
parser never seeks, so spooling every file to disk first would buy nothing and
cost a full local copy of the corpus. Object storage works on this route (it
goes through the signed S3 read), which the configured-path route still cannot
do. A zip is refused with a pointer to `xf.archive.extract`, because a zip
directory is at the END of the file and cannot be streamed.

`carryColumns` copies the business keys - `company_id`, `filing_id` - onto every
row the parser emits, so a row can be joined back to the document it came from
without a second lookup, and `source_sha256` is carried rather than recomputed.

**The corpus list is bounded too**, not just each parse. Reading the artifact
relation into memory before opening the first document would make a million-row
corpus cost memory proportional to the corpus - a fix that looks complete and is
not. The list is materialised once into the run database and read back a batch
at a time, numbered rather than paged with a bare `LIMIT`/`OFFSET`: a view with
no `ORDER BY` can hand back a different order on the next call, and a corpus
that silently repeated or skipped documents is worse than one that would not fit
in memory. `src.pdf`, `src.xml` and `src.html` all go through it.

`src.html` takes the same contract, for the case where the corpus is pages
rather than documents. It reads each page whole rather than streaming, because
a CSS selector needs the DOM built before it can match anything - there is
nothing streaming would save.

One writer serves the whole corpus, so the bounded-parts machinery below bounds
**all** the documents rather than each one: a million small files cannot do what
one huge file already could not. `onError: skip` keeps going past a document
that will not read, and says how many it skipped - a corpus that quietly lost
documents is the failure this contract exists to prevent.

### Bounded materialization for large XML (`src.xml`)

The XML parser is a pull parser, so live memory is one row plus the nesting
depth however big the file is. The intermediate was not bounded the same way:
every parsed row went to one NDJSON file that grew to the size of the whole
result, and NDJSON repeats every property name on every row - so a 30GB
compressed source could put hundreds of gigabytes on the temp volume.

**With a declared schema**, rows are rolled to a compressed Parquet part every
250,000 rows (`batchRows`), the NDJSON only ever holds the tail, and the parts
are read back as one relation. The uncompressed intermediate is bounded by one
part rather than by the result, and the rest is columnar, so the property names
are stored once per part instead of once per row.

The declared schema is what makes this available: each part is typed as it is
written, because two parts inferring different types for the same column would
fail to union at the end. The node reports how many parts it took, so the
bounding is visible rather than assumed.

### Unpack an archive into artifacts (`xf.archive.extract`)

Bulk data is published as archives far more often than as readable files, and
unpacking one used to mean a shell stage. As an **artifact operation** rather
than something built into each parser, a ZIP of CSVs, a TAR of JSON and a GZIP
of NDJSON all land the same way and each member then flows into whichever
parser suits it.

One archive row in, one artifact row per member out: `archive_uri`,
`member_name`, `member_index`, `uri`, `media_type`, `compressed_size`,
`size_bytes` and `sha256`. ZIP, TAR, TAR.GZ and GZIP.

TAR and GZIP are read front to back and stream straight from the source, so an
archive nobody has to hold is an archive whose size does not matter. A ZIP is
spooled one at a time, because its central directory is at the END of the file
and a reader has to seek.

Two things about untrusted input, because an archive from an external publisher
is exactly that. **A member path can never escape the destination**, however the
archive names it. And an archive is a compression format, so a small one can
expand to fill a volume - the expansion limit is applied **while reading**,
which refuses rather than discovering it from a disk-full error.

### Land the bytes somewhere durable (`xf.artifact.copy`)

An artifact is a reference - a uri, a media type, a size, a hash - so a
pipeline can carry one around for nothing. At some point the actual bytes have
to move, and that is this step: between "the feed says there is a new 4GB
bundle" and "it is in our raw zone, hashed, and we can prove which bytes we
parsed".

It reads a `uri` column - whatever `src.changed`, `src.artifact` or a query
produced - and copies from `https://`, `s3://`, `sftp://` or a local path to
an `s3://` prefix or a local directory.

**Streamed and hashed in one pass.** Memory is bounded by the part size rather
than by the object, so a 40GB model file does not become 40GB of RSS, and the
`sha256` recorded is of the bytes that actually transferred. Reading twice -
once to hash, once to upload - would double the transfer off a remote source;
hashing first would mean holding the whole thing.

Naming is `keep` (the source's file name), `path` (its layout preserved under
the prefix) or `hash` (content-addressed, which makes the store immutable and
de-duplicating at the cost of reading each source twice, because the key is
the hash). A source-derived name can never climb out of the destination
prefix.

`ifExists: skip` is the default and is what a raw zone wants: re-running a
feed does not re-upload what already landed. The row still comes out, with
`copied = false`, because downstream still needs to know the artifact exists.

Emits `uri`, `source_uri`, `name`, `media_type`, `size_bytes`, `sha256` and
`copied`.

**Remote artifacts reach the signed run manifest.** `.ducklock` pinned local
file inputs by path, and a remote object has no path - so the boundary that
matters most in a raw-zone pipeline, where the bytes came from, was the one
thing the manifest did not record. Every object a run reads or writes now
appears in it with its uri, size, media type, and either a `sha256` when the
bytes actually passed through the run or an ETag and mtime when they did not.
An object that was merely observed carries no hash, because claiming one would
be a lie. The manifest also records the resource limits the run was given, so
two runs that spilled differently can be told apart from two runs handed
different budgets.

### Tumbling windows that survive between runs (`xf.tumble`)

Aggregating a stream by time needs a window to stay open across batches, and
needs to know when it can be closed. `xf.tumble` assigns each row to a
fixed-size bucket by its EVENT time, holds it until the bucket closes, then
emits it with `window_start` / `window_end` for an ordinary `GROUP BY`
downstream.

Closing is decided by a **watermark** - the greatest event time seen so far,
across runs - not by the wall clock. Replaying last year's data therefore
produces last year's windows, instead of finding every one of them older than
"now" and closing the lot at once. The watermark is compared as an instant, so
one saved by a run in another time zone is read as the moment it was rather
than as its wall-clock text.

`allowedLateness` holds a window open past its end for out-of-order arrivals.
Anything that arrives after its window was already delivered is **dropped and
counted**, not emitted: sending it would hand a downstream consumer a second,
partial copy of a window it already has, with different numbers in it.

The rows in still-open windows and the watermark ride the same deferred flush
as every source position, so a batch that fails downstream leaves them intact
and re-processes rather than losing what it was holding.

### Web panel (remote management console)

To run and monitor pipelines on a server with a browser instead of the desktop app, start the built-in **web panel** - it is part of the same `duckle-runner` binary, so there is nothing extra to install:

```bash
duckle-runner serve --port 8080 --workspace /path/to/workspace
```

Open `http://localhost:8080`. The panel has eight views:

- **Overview** - every pipeline with its last status, duration and next scheduled run, and a Run button.
- **Runs** - run history across every pipeline (status, duration, rows, errors) with expandable per-pipeline run logs and optional auto-refresh.
- **Schedules** - an editable cron or interval schedule per pipeline, showing what is running now and what is due next. An interval runs on the clock rather than from whenever a process started: every 15 minutes means :00, :15, :30 and :45 UTC, and every 24 hours means midnight UTC. That is what lets everything scheduling a workspace agree on what is due, and a restart neither fires early nor pushes the next run back. Each row also says what happens when the last run is still going and to occurrences missed while the server was down (see [When a run is still going, or was missed](#when-a-run-is-still-going-or-was-missed)).
- **Plans** - several pipelines in the order you chose. See [Plans](#plans-several-pipelines-in-an-order-you-chose).
- **Catalog** - everything the workspace reads and writes, who owns it, and what is written but never read. See [Workspace catalog](#workspace-catalog-what-reads-and-writes-what).
- **Batches** - work queued for workers: progress, what is running now, what failed, and a retry for the failures.
- **Backfills** - re-run a partitioned pipeline over a range of dates, slice by slice: preview what would queue before queueing it, then watch the slices, retry the ones that failed, and cancel the ones that have not started. A chunked extract appears here too, because it is the same ledger.
- **People** - the accounts that may sign in and the keys machines use, with the role each one has. Admin only.
- **Audit** - who signed in, what they changed and who was turned away. Admin only, and shown only to admins.

Runs execute in-process through the same engine, are written to the same run history (`<workspace>/runs/`) and logs (`<workspace>/logs/`), and a built-in scheduler triggers any pipeline whose schedule has elapsed - so the server itself runs your schedules, no OS cron needed.

#### Plans: several pipelines, in an order you chose

A schedule runs one pipeline. A **plan** runs several, in steps: everything inside a step goes at once, and the next step waits for it. A step that fails stops the ones after it, so nothing runs against data that was never produced.

That is the shape most nightly loads already have. Without it they get written as three schedules set a few minutes apart and hoped over, which works until the extract takes four minutes instead of two.

Build one wherever you are: the **Plans** tab in the web console, or the **Plans** tile under Operate in the desktop app. Add a step, put pipelines in it, and the card draws the chain it will run.

```
EXTRACT                    PUBLISH
orders.json      -->       export.json
customers.json
```

Worth knowing:

- **Every pipeline keeps its own run history.** A plan does not collapse into one opaque run, because at three in the morning the question is which step broke, not that the nightly load did.
- **A plan can be scheduled like anything else**, from its own card. The same plan runs whether the schedule is fired by `serve` on your server or by the desktop app on a shared workspace - both read `plans.json` and `schedules.json`, and both decide it the same way.
- **It is one file, so it travels.** A plan written in the desktop app opens in the console and the other way round, and it goes to your server with everything else in the workspace.
- **Each pipeline in a step can be given its own parameter values.** The desktop editor shows the controls a pipeline declares under it in the step, and every run of the plan, scheduled or started with Run now, hands that pipeline those values, checked by its own contract - so two pipelines with different parameters can share a step, and a misspelt name is refused rather than dropped. A value the contract refuses is refused when the plan is saved, not at three in the morning. In `plans.json` they sit on the step as `"params": { "pipelines/orders.json": { "region": "us" } }`. The console's form does not show them yet, and keeps them when it saves.

Plans live in `<workspace>/plans.json`, so they are a file in git alongside the pipelines they order.

#### Sign-in and roles

Start from where you actually are.

**Running it on your own machine?** Nothing to do. On `127.0.0.1` with no accounts the console is open, because anyone who can reach it is already sitting at the machine, and asking them for a password would protect against an attacker who has already won.

**Put it on a server and it refused to start?** That is the feature. The console can run any pipeline in the workspace, and a pipeline can run shell and SQL, so reaching it is the same as running code on that host. A bind it cannot authenticate fails rather than serving anyone and printing a warning nobody reads. The shortest way past it:

```bash
DUCKLE_CONSOLE_TOKEN=<secret> duckle-runner serve --host 0.0.0.0 --port 8080
```

**More than one person?** Give each of them their own, so the audit log can name them. The token is printed once and kept only as an Argon2id hash:

```bash
duckle-runner console add-user reporting --role viewer
duckle-runner console add-user ops       --role operator
duckle-runner console list
```

**A machine needs in?** CI, a scraper, or your own laptop deploying: those have no browser and nobody to rotate a password, so they get a key instead of an account. See [API keys](#api-keys-for-machines).

| Role | Can |
|---|---|
| `viewer` | Read the dashboard, run history, logs, schedules and catalog. |
| `operator` | Everything a viewer can, plus run pipelines and change schedules. |
| `admin` | Everything an operator can, plus deploy pipelines, connections, credentials, the audit log and the workspace itself. |

The split follows what an action can destroy, not which screen it lives on. It is why **deploying a pipeline needs `admin` while turning its schedule on needs `operator`**: shipping code to a host and deciding when trusted code runs are different sizes of decision.

The web editor (`duckle-runner web`, the Docker image) draws its line at what the page hands the server. An operator opens pipelines and runs them as they are saved: the server runs the saved file, never the page's copy. Writing the workspace's files, schedules or plans, and anything that runs or connects to what the page sends (an edited pipeline, Autodetect, Browse, a live drift check, an agent swarm, pipeline code over MCP) needs `admin`. On the console, switching a schedule on stays an operator's.

#### How a request is decided

Three ways to prove who you are, one identity, one check, and every outcome recorded:

```mermaid
flowchart LR
    R([Request]) --> C{"Session cookie?"}
    C -->|within 12h| ID["Identity<br/>name + role"]
    C -->|no| B{"Bearer token?"}
    B -->|API key| ID
    B -->|account token| ID
    B -->|nothing| U["401<br/>sign in"]
    ID --> P{"Role enough<br/>for this route?"}
    P -->|yes| OK["It happens"]
    P -->|no| F["403<br/>refused"]
    OK --> A[("audit log<br/>who, what, when")]
    F --> A
    U --> A
```

Two things follow from that shape. **A refusal is recorded as carefully as a success**, so `audit --outcome denied` answers "who is reaching for what they do not have". And **a route with no entry in the permission table needs `admin`**, so a route added later is locked down rather than accidentally left open.

A browser trades its credential for a session cookie, so it never stores the credential itself: the cookie carries a random session id, is `HttpOnly` and `SameSite=Strict`, is marked `Secure` when a proxy tells Duckle the browser is on https, and lasts 12 hours. Sessions survive a restart, so a rolling deploy does not sign your team out.

Accounts, sessions and keys live in `<workspace>/.duckle/console.db`. Nothing in it can be replayed: an account token is an Argon2id hash, and a session id and an API key are both generated with 256 bits of entropy and stored as SHA-256, so a copy of the file or a backup of the workspace admits nobody. An older `console-users.json` is carried in on first start and renamed `.migrated`, so upgrading neither locks anyone out nor destroys the only copy of a credential store. The same accounts, roles and keys cover `duckle-runner web`.

Read it back from the **Audit** view, or from a terminal with no server running:

```bash
duckle-runner audit                                  # newest first, 50 by default
duckle-runner audit --outcome denied                 # who reached for what they do not have
duckle-runner audit --actor ops --action schedule    # one person, one family of actions
duckle-runner audit --limit 500 --json               # for a collector
```

`allowed` means the caller was permitted to proceed, not that the work then succeeded - run history answers that. Reads are not recorded, so a dashboard polling every few seconds does not bury the entries worth seeing. A page says when older entries exist beyond it, and a line that will not parse is counted rather than silently skipped.

Still put it behind a reverse proxy if you need TLS.

### Migrating a repository of legacy jobs

The editor imports one job at a time, which is how you try Duckle. This is how you leave
another tool: point it at a checkout and convert everything.

```bash
duckle-runner import ./legacy-jobs                    # convert the tree into ./imported
duckle-runner import ./legacy-jobs --out ./pipelines  # somewhere else
duckle-runner import ./legacy-jobs --json             # for a migration script
duckle-runner import ./legacy-jobs --strict           # CI gate, exits 1 if anything needs a person
```

The folder layout is mirrored rather than flattened, because two jobs in different folders
routinely share a name and flattening would silently drop one. Files that are not jobs -
routines, contexts, SQL templates - are reported separately rather than counted as
conversions, and no empty pipeline is written for them.

Reusable job bodies convert alongside jobs, and a job's children resolve to the files they
became, so the master/child/joblet graph survives the move rather than arriving as a set of
disconnected pipelines. A loop or iterate body is lifted into its own pipeline that the
parent calls, which is why the file count comes out higher than the job count.

The closing tally is the number to decide on. It says how many jobs came across clean, how
many need a person, and which components have no equivalent yet, sorted by how often they
appear. On a real 125-file corpus that list had a single entry, a site-specific custom
component: coverage is the head of the distribution, so a corpus usually converts far
better than a raw component count suggests.

What remains is credentials and Java. Credentials were never in the job files: encrypted
passwords become `${ENV:...}` placeholders and connections defined outside the job are
named so you can point them at a saved connection. Java is the part that needs a person,
and the report separates it so you can see how much there is:

- A mapper expression is translated when it has one faithful SQL reading: a literal, a
  cast, a character function, a comparison, a choice, arithmetic. Anything whose meaning
  depends on a Java type the job file does not record stays reported, because guessing
  there produces a silently wrong number rather than a failure.
- A Java body is never turned into something that compiles. It imports with no SQL and
  fails, since a pipeline that runs while omitting the rules is worse than one that stops.
  A body whose every statement is a print carries no rules and is called out separately, so
  a long list sorts into what can be deleted and what has to be ported.
- A body whose every statement sets a context value is carried over instead, as one Set
  Run Variable node per value, wired in the order the body set them. All of it or none of
  it: one statement that cannot be read leaves the whole body for a person, because
  carrying half of it over leaves something that looks finished and is not. A body that
  took its values from the row it was given ran once per row, so the last row decided what
  they held, while a node sets them once from the first row - the same thing for a single
  row, which is what these bodies are usually fed, and the report says which nodes it
  applies to rather than leaving you to notice.

A component with no equivalent is imported as a named placeholder and reported. That
includes a job body's input and output ports: a child pipeline runs for its side effects,
so it does not yet take rows from its caller or hand them back.

**A SQL step that changes the database is reported, not converted.** A SQL step returns
rows and compiles into a view, so a step carrying an `UPDATE`, `MERGE` or `CREATE` cannot
become one: it would reach the database wrapped in `CREATE VIEW` and fail there. That is
knowable at import, so it is said at import. On a 125-file corpus, 16 steps.

**How a write writes is carried across.** A warehouse sink records whether it appends rows
or amends the ones already there, and importing that as the default write mode turned an
append into a full-table replace - so on a table several nodes write to, each one erased
the one before it. The write action now comes across, with the key it matches on taken
from the columns the schema marks as keys. An action with no exact equivalent here is
reported rather than widened in silence.

**The order subjobs run in is kept.** Most subjobs are not linked to each other at all;
they run one after another in the order the file lists them at the end, and that order was
being dropped. A job that wrote a table in one subjob and read it in the next then arrived
as two things that could happen in either order. Branches of a parallel fork are the one
part that genuinely does not run in declared order, so they are left out of the chain.

**Intermediate work moves to DuckDB.** A job written against a warehouse uses it as
working storage as well as a destination: it writes a staging table, reads it back, joins
it, writes it again, and every one of those hops is billed for rows that were produced on
this machine in the first place. So a table the imported project both writes and reads is
mirrored into `<workspace>/.duckle/staging.duckdb` as it is written, and the reads are
pointed at the mirror. The warehouse write is left exactly as it was, which is what makes
this safe to do unasked: every table still lands where it landed before, so nothing
downstream of the project can tell the difference. Only the reads move.

A read moves only when the whole of it can. A query that also names a table the project
does not write still needs the warehouse to resolve it, so that read stays - and so does
the staging table it reads, since a mirror would then be serving only half of what the
project asks for. Neither does a read the job could run before its own write: within one
pipeline the write has to lead to the read, by rows or by an ordering link, because a
warehouse table nothing wrote yet holds stale rows while a local one is simply not there.
A mapper's second input is judged by where its mapper sits, since that is when a lookup is
loaded and nothing feeds the lookup itself; where such a read does move it is held until
the mirror has been filled. A mapper that reads a table and produces the write back to it
keeps reading the warehouse, because what the lookup feeds is what changes the table.
Anything else, including a query assembled at run time, is mapped as it was.

### Workspace catalog (what reads and writes what)

Every other lineage view in Duckle answers about **one** pipeline. The catalog answers about the whole workspace, by joining pipelines through the assets they name: two pipelines that read and write the same table are connected whether or not anyone drew a line between them.

```bash
duckle-runner catalog lint                                        # CI gate, exits 1 on findings
duckle-runner catalog diff main                                   # what this branch does to the graph
duckle-runner catalog build                                       # scan every pipeline
duckle-runner catalog assets                                      # every table, file, topic and endpoint
duckle-runner catalog impact postgres://db:5432/sales.public.orders
duckle-runner catalog orphans                                     # written here, read by nobody
duckle-runner catalog owners                                      # what nobody has claimed
```

`impact` is the blast radius: the pipelines that read an asset, the assets they write, everything downstream of those, and how many hops away each is. Assets that could not be named are **counted on every answer** rather than dropped, so a partial graph never looks complete. An asset name nothing in the workspace uses exits non-zero, including under `--json`, so a mistyped name in a CI gate fails instead of reporting an empty blast radius.

`build` walks the whole workspace, skipping Duckle's own folders (`runs`, `logs`, `connections`, `.duckle`), so pipelines kept in subfolders are included. The saved graph records what it was built from, so it knows when the pipelines have moved on: the CLI rebuilds on read rather than answering from a stale graph, and the console says "pipelines have changed since this was built" instead of quietly presenting an old blast radius as current. The console reports it rather than rebuilding, because reading the catalog is a viewer action and rebuilding writes a file - **Rescan** is the operator's button. The check is `stat` only, so it costs nothing to make on every read; a same-length edit inside the same millisecond would slip through, which is the price of not hashing every pipeline on every read. Asset names never carry a credential: a `mongodb://user:pass@host` uri or an ODBC connection string is reduced to the address before it becomes a name, which also keeps the name stable when the password is rotated.

Add `<workspace>/owners.json` and it also tells you who to notify. Rules are globs and the **first match wins**, so a narrow rule above a broad one carves out an exception:

```json
{
  "assets": [
    { "match": "/lake/raw/pii_*", "owner": "Privacy Office", "contact": "privacy@example.com",
      "description": "Landing zone for regulated source tables.", "tags": ["raw", "pii"] },
    { "match": "/lake/raw/*",     "owner": "Data Platform",  "contact": "data@example.com" }
  ],
  "pipelines": [{ "match": "*-ingest-*", "owner": "Ingest Squad" }],
  "terms": { "active customer": "Ordered in the last 90 days." }
}
```

The same file carries the human half of the catalog: an optional `description`
and `tags` per rule, and a workspace `terms` glossary for the words three teams
would otherwise each define differently. Every one of those is optional, so an
`owners.json` written before they existed still loads unchanged. They live here
rather than in a file of their own because they are authored, reviewed and
committed alongside ownership, and a second file would drift from this one.

Every run records **which assets it read and wrote**, with row counts, under the
same names the graph uses - so the catalog can answer the first question anyone
actually asks of an entry: *is this current?* A table nobody has written for
three weeks is the interesting one, and no amount of structure reveals that.
Only successful runs count towards freshness: a failed run may have written
nothing, or half of something, and showing either as the last write would make
a broken load look like a fresh table.

Assets also carry the **columns** the pipelines declare, unioned across every
node that touches them - a pipeline reading three columns of a table another
writes twenty to does not make the table three columns wide. They come from the
schema a node already carries, so building the graph still opens no source and
needs no credentials. No declared columns means none are *known*, which the
catalog does not confuse with the asset having none.

In the desktop app this is the **Data Catalog** screen (Home -> Govern): search
every asset by name, owner, tag or column; see who writes it, who reads it, what
columns are declared and when it was last written; and set the owner,
description and tags without leaving the app. Saving writes a rule for that
exact name **above** any wildcard covering it, so describing one file never
re-describes its neighbours. **Read live schema** opens the source on demand
through a node that already reads it, so it authenticates the way the pipeline
does - it is never done just because a screen was opened.

`catalog lint` is the gate for a CI job: it exits 1 when it finds something.
It reports ownership rules that match nothing - almost always a typo or a
renamed asset, and a failure that is otherwise silent, because the team the
rule names simply never gets told about anything - patterns that will not
compile (they own nothing, safely and invisibly), and nodes the graph could not
name. Unowned assets are reported but only fail under `--strict`: most
workspaces have a long tail nobody will ever claim, and failing CI over it on
day one is how a useful check gets deleted from the pipeline instead of acted
on.

`catalog diff <rev>` answers what a change does to the graph, which is the
question a review of a data platform actually asks: which assets appear, which
disappear, and - the one that matters most - which are still there but have
lost every pipeline that **wrote** them. A deleted asset is loud, because
something errors. An asset nothing writes any more is silent: no error, no
missing file, the table simply stops moving and whoever reads it finds out
weeks later. The revision is read straight from git's object store, so nothing
is checked out and it is safe to run on a dirty worktree.

The console's Catalog view now shows the same facts as the desktop screen -
description, tags, columns and freshness - because both are assembled by one
function in the engine rather than two that would drift. The same answers are
available over MCP as `workspace_impact`.

### Alerting (tell someone when a run fails)

`snk.email` and `snk.rest` are pipeline *nodes* - they need wiring into every pipeline and cannot fire when a pipeline dies before reaching them. `<workspace>/alerts.json` watches the runs themselves, for both the desktop scheduler and the server:

```json
{
  "rules": [
    { "match": "nightly-*", "channel": "webhook", "url": "${ENV:SLACK_WEBHOOK}", "cooldownMinutes": 15 },
    { "match": "*", "channel": "email", "smtpHost": "smtp.example.com",
      "from": "duckle@example.com", "to": ["oncall@example.com"] },
    { "match": "prod-*", "channel": "pagerduty", "routingKey": "${ENV:PAGERDUTY_ROUTING_KEY}" }
  ]
}
```

The webhook payload carries a `text` field as well as structured fields, so Slack, Teams and Discord render it directly. Three behaviours are deliberate:

- **Repeat suppression.** A five-minute schedule that starts failing would otherwise send 288 messages a day. `cooldownMinutes` (default 15) bounds it per pipeline and event.
- **The all-clear.** A success after a failure is its own `recovery` event and **ignores the cooldown**, so nobody is left thinking an outage is still running. Ordinary successes are silent unless you add `"on": ["success"]`.
- **It never breaks a run.** Delivery happens after the run is recorded, is time-bounded, and an unreachable channel is logged rather than raised.

A schedule whose pipeline file has been renamed or deleted also raises an alert, instead of silently doing nothing.

**PagerDuty** (Events API v2) holds incidents rather than messages, so a failure opens one and its `recovery` resolves the **same** incident, matched by a dedup key naming the pipeline: a recovered outage closes itself instead of waiting for someone to close it by hand. A stale asset opens its own incident at warning severity, resolved when the asset is written again. The routing key is a credential, so it takes `${ENV:...}` and never appears in the saved cooldown state or in a logged error. `endpoint` points elsewhere, for the EU service region (`https://events.eu.pagerduty.com/v2/enqueue`). A PagerDuty rule that asks for `success` is refused when the rules load, because a page for every success is never what anyone wants and quietly dropping it would be a rule that says one thing and does another.

---

## Schedules and triggers

Pipelines can run on cron, fixed interval, or file-watch triggers. Configure these in the **Schedule panel** (toolbar -> Schedule icon), not as graph nodes.

| Trigger type | Config | Example |
|---|---|---|
| **Cron** | Standard 5-field cron expression with optional timezone | `0 2 * * *` (every day at 2 AM) |
| **Interval** | `every N {seconds, minutes, hours, days}` | `every 15 minutes` |
| **File watch** | Watch a directory for new/changed files matching a glob | `/inbox/*.csv` |
| **Manual** | Run-on-demand only (the default) | - |

Schedules persist to `workspace/schedules.json` and execute via the in-process scheduler crate. They survive app restarts but require Duckle to be running.

For headless / always-on schedules that run when Duckle is closed, build the pipeline into a standalone file and let the operating system's own scheduler run it - see [Server deployment](#server-deployment-build-pipeline) below.

---

## Meet Duckie - the local AI pipeline assistant

> Describe what you need. Duckie writes the pipeline.

<p align="center">
<img src="docs/assets/real-life-screenshot/duckie.png" alt="Duckie AI Assistant panel open beside a real pipeline on the canvas, showing example prompts and a LOCAL badge" width="100%"/>
</p>

The sidebar on the right is **Duckie AI Assistant** - powered by **Qwen 2.5 Coder 1.5B** running through **llama.cpp**, downloaded once (~1.1 GB) and then run entirely on your CPU. Ask in plain English; Duckie streams back a valid Duckle pipeline definition. One click drops it onto the canvas, ready to inspect, tweak, and run.

| | |
|---|---|
| **Truly local** | The Qwen model runs as a `llama-server` subprocess on `127.0.0.1`. No API keys. No network calls. Disconnect your wifi and it keeps working. |
| **Streamed responses** | Tokens arrive as they're generated, with a blinking caret in the bubble. No "wait 20 seconds for the spinner to vanish" UX. |
| **One-click insert** | When Duckie produces a JSON pipeline, an **Insert into canvas** button appears. The graph populates with positioned nodes, wired edges, and the props the model chose. |
| **Bring-your-own-model option** | The chat plumbing is the same OpenAI-compatible HTTP interface used by `xf.ai.llm` / `xf.ai.embed` connectors. Point `baseUrl` at Ollama, llama.cpp, Cohere, OpenAI, Voyage - anything that speaks the OpenAI shape. |
| **Sandboxed** | The model has no fs / net / tool access. It can only emit text - your pipeline JSON. |

---

## Benchmark

### 20M-row CSV into DuckDB

The most common job in data engineering: load a **20M-row CSV into DuckDB**. One identical 2.49 GB file (20M rows of TPC-H lineitem, 16 typed columns), every tool measured at its best configuration, wall-clock time to land the data as a table.

<p align="center">
  <a href="https://duckle.org/"><img src="docs/assets/ingest-seconds-benchmark.png" alt="Benchmark: loading a 20M-row CSV into DuckDB at each tool's best config. Duckle 15.69s, dlt 40.68s, Talend bulk 90s, Informatica bulk 100s, ingestr 411s, Airbyte about 1150s." width="820"/></a>
</p>

**How it was measured**

- **Machine:** Intel Core i7-13650HX (14C / 20T), 24 GB RAM, NVMe SSD, Windows 11, DuckDB 1.5.4. Duckle, dlt and ingestr ran here.
- **Best config per tool:** dlt used the Arrow plus parquet loader path; Talend and Informatica used their bulk output connectors at max config (their default row-by-row sinks were 5-7x slower). Nothing was left on a slow default to pad the gap.
- **Talend and Informatica** ran on a separate 8 GB VPS, so per-tool peak RAM was not captured for those two.
- **Airbyte** (source-file to destination-duckdb) is scaled from measured 2M and 5M runs at a steady ~18k rows/s, and it also needs an always-on ~8 GB platform just to start.
- Wall-clock time, peak working-set of the whole process tree.

**Why Duckle is this fast:** its 15.69s sits right on top of raw DuckDB's own load floor (~16s to fully parse and write all 20M typed rows into an on-disk table). Duckle wraps the engine with pipelines, connectors, and a UI, then gets out of its way. That is the entire design goal. A read-only scan or aggregate over the same CSV is far faster still; this benchmark measures the heavier "materialize it as a table" job that every ETL tool here performs.

### 96M rows, Postgres to Parquet

A second, harder job against a live database: full-refresh extract of **95,988,640 rows** of TPC-H `lineitem` (14 GB in Postgres 16) out to Parquet.

<p align="center">
  <img src="docs/assets/pg-to-parquet-benchmark.png" alt="Benchmark: 96M rows Postgres to Parquet. Duckle 39.9s, raw DuckDB postgres_scanner floor 44.2s, ingestr 120.8s, dlt 493.6s, sling 1897s." width="880"/>
</p>

**Run it yourself.** The harness is in this repo at [`benchmarks/pg-to-parquet`](benchmarks/pg-to-parquet). `./bench.sh all` brings up Postgres, generates the data at any scale factor, and times every tool you have installed. No timing is recorded until the output has been reopened and checked for the right row count and the right `sum(l_orderkey)`, so a tool that writes a fast but wrong file gets a failure rather than a number.

**Read it with these caveats**

- **The DuckDB floor is not a competitor.** It is raw `postgres_scanner` plus `COPY TO`: no scheduling, no typing, no incremental state, no UI. It is there to show how much of the clock is the machine reading Postgres. Duckle landing 11% under it is the honest framing, not "Duckle beats DuckDB".
- **ingestr has no Parquet destination** and writes a DuckDB file, so its output size is not like-for-like. Its time is.
- **Compression is not normalised.** Duckle wrote zstd, the others snappy.
- **Airbyte and Meltano are absent.** Airbyte has no local Parquet destination and has only run against an earlier synthetic dataset; Meltano was not wired up. Neither is claimed here.

Hardware, per-run numbers and the two measurement traps that produced wrong figures on the first attempt are written up in [`RESULTS.md`](benchmarks/pg-to-parquet/RESULTS.md).

---

## Status

Duckle is in **public beta**. The visual designer, the DuckDB execution engine, the scheduler, the cloud connectors, and the Duckie AI assistant all work today and are covered by 170+ integration tests across Linux, macOS, and Windows. The catalog is still growing and APIs may evolve before 1.0, but the day-to-day surface is stable enough for real work.

**Scope, stated plainly:** Duckle runs as a service on hardware you provision, and uses all of it. What it does not do is split one query across a cluster, so when a job outgrows the largest instance you want to pay for, push the work down into the source system or point the output at a warehouse, object store or lakehouse. It will not pretend to be a cluster.

The component palette ships **449 components** so the roadmap is visible in the product itself:

- **444 available** runs on the DuckDB engine today
- **5 planned** is reserved in the palette but not yet executable - see [`docs/roadmap.md`](docs/roadmap.md)

---

## Capabilities

Duckle is not a CSV tool with extras. It reads a broad set of formats and sources, ships a deep transform library, and writes to files, databases, object storage, vector DBs, message buses, and email.

### Sources

**148 sources available today.**

| Group | Connectors | Status |
|---|---|---|
| **Files** | CSV, TSV, Parquet, JSON, JSONL / NDJSON, Excel (.xlsx), YAML, TOML, Fixed-width (mainframe / banking positional dumps), XML (slash-separated rowPath), Apache Avro (.avro / .ocf, pure-Rust, every column typed as the file's schema declares, decimals, dates and timestamps included), Apache ORC (.orc, pure-Rust `orc-rust`: every ORC type typed, lists, structs and maps included, timestamps to the microsecond; a pattern such as `sales/*.orc` reads every file it matches as one table), Arrow IPC / Feather (.arrow / .feather files and .arrows streams, as pandas, Polars and R write them, compressed or not: every Arrow type typed, decimals, zoned timestamps, lists and categorical columns included; a pattern reads several as one table), EDI (X12 and EDIFACT interchanges, a row a segment under its interchange, group and message control numbers, its elements as lists of components; the delimiters read from each ISA or UNA, a release character resolved, Latin-1 read as UNOC has it, and an interchange cut short before its trailer refused) | Available |
| **Geospatial files** | GeoJSON, Shapefile, GeoPackage, KML, GPX, GML via the `spatial` extension | Available (lazy-loaded) |
| **File Geodatabase** | Esri File Geodatabase (`.gdb`) feature classes via `ST_Read` with a per-layer selector | Available (lazy-loaded) |
| **Hugging Face** | Hugging Face Hub datasets over `hf://` (Parquet / CSV / JSON, globs, revisions); token for private or gated datasets | Available |
| **Geospatial** | Read GeoJSON / Shapefile / GeoPackage / KML / GPX / Esri File Geodatabase; write those plus **GeoParquet**; CRS-aware measurement, reprojection, spatial joins and predicates | Available |
| **Lakehouse table formats** | Apache Iceberg (a table directory, or a table in an **Iceberg REST catalog** - Polaris, Lakekeeper, Nessie, Gravitino - with OAuth2 client credentials or a bearer token, and S3 credentials for the data files when the catalog does not vend them), Delta Lake (read as of a table version or a point in time), DuckLake (catalog in a local file or a `postgres:` / `mysql:` / `sqlite:` DSN, with the catalog schema and `META_*` parameters - including `META_SECRET` - settable on the node) | Available |
| **Embedded databases** | SQLite (read tables), DuckDB (read tables or run a query) | Available |
| **Microsoft Access** | `.accdb` / `.mdb`: a table, or on Windows a query in Access SQL. Windows reads through the Microsoft Access ODBC driver (Office, or the free Access Database Engine) with each column's own type and a database password if set; Linux and macOS read a table through mdbtools, which reads a zero-length text as NULL | Available |
| **Network relational DBs** | PostgreSQL, MySQL, MariaDB, CockroachDB | Available (live CI for PG + MySQL) |
| **Change data capture** | PostgreSQL log-based CDC (`src.postgres.cdc`): inserts, updates and deletes from a replication slot through the built-in `pgoutput` plugin, no JVM or Kafka; the position is saved only on a successful run, and the slot's WAL retention is reported on every run; SQL Server CDC (`src.sqlserver.cdc`): the change table of a capture instance read over TDS, no JVM or Debezium, a run ending on a whole transaction, and changes cleaned up before a run read them failing it rather than skipped; MongoDB change streams (`src.mongodb.cdc`): a collection's inserts, updates, replaces and deletes with the document as JSON, resumed after the saved token; MySQL / MariaDB binlog CDC (`src.mysql.cdc`): a table's inserts, updates and deletes read from the binary log as a replica reads it, typed as the table declares them, ending each run on a whole transaction | Available |
| **Network relational DBs** | SQL Server (TDS), Oracle (Instant Client at runtime), ClickHouse (HTTP API), **Apache Druid** (SQL API; columns typed from the SQL types Druid reports), **InfluxDB** (HTTP API with an API token: SQL on InfluxDB 3 answered as Parquet, so every column keeps the type InfluxDB has for it, or InfluxQL on 1.x, 2.x and 3, numbers as DOUBLE; a result the server cut short is refused), **Trino / Starburst / Presto** (the client REST protocol, every page followed; columns typed from the types the coordinator reports, decimals, zoned timestamps, binary and UUIDs included; password or bearer-token sign-in), **IBM DB2** (IBM Data Server ODBC driver), **Turso / libSQL** (HTTP pipeline API - no driver install; `libsql://` URLs accepted) | Available |
| **Network relational DBs** | generic JDBC | Planned |
| **Object storage** | Amazon S3, Google Cloud Storage, Azure Blob, HTTP(S), MinIO, Cloudflare R2, Backblaze B2 | Available (live CI for MinIO) |
| **Cloud warehouses** | MotherDuck, Snowflake (SQL API + PAT/JWT), BigQuery, Redshift (postgres ATTACH), Databricks SQL (Statement Execution + chunk follow), Azure Synapse (TDS), **Teradata** (ODBC, Windows / Linux), **DuckDB Quack** (May 2026 remote protocol - HTTP on :9494, SECRET-based token auth) | Available |
| **Scale-out (Quack)** | One scan of Parquet, CSV or JSON files split across several DuckDB servers (`src.scaleout`): each server filters and pre-aggregates its share (sum, count, min, max, avg), the run combines the shares, and a share whose server fails moves to the next. See [Scaling it](#scaling-it) | Available |
| **DuckDB Scales (Amazon Athena)** | Amazon Athena on its DuckDB engine (`src.athena`, an AWS preview) through AWS's `athena` DuckDB extension: a query in DuckDB's SQL runs in Athena, which spreads a large one over many workers, and the result is read once per run. Signs in with access keys or the run's AWS identity. See [Scaling it](#scaling-it) | Available (AWS preview) |
| **Streaming** | Apache Kafka / Redpanda (pure-Rust `rskafka`), NATS JetStream, GCP Pub/Sub (REST + auto-ack), RabbitMQ (`lapin` AMQP), AWS Kinesis (HTTP + SigV4 - no AWS SDK), Azure Event Hubs (its namespace's Kafka endpoint, signed in with the connection string), WebSocket (`ws://` / `wss://`, optional subscribe frame), Apache Pulsar (its WebSocket API, served on the broker's HTTP port, so no client library or `protoc`; from the oldest or newest message, Resume keeping the place), Amazon SQS (HTTP + SigV4 - no AWS SDK; messages stay hidden while the run works and are deleted only once it succeeds, so a failed run leaves them to be delivered again), Azure Service Bus (queues and topic subscriptions over REST, signed with a SAS token from the connection string - no Azure SDK; messages taken under a peek-lock and completed only once the run succeeds, or removed as read), MQTT 3.1.1 (any 3.1.1 broker, tested against Mosquitto, through Duckle's own small client - no MQTT library; topic filters with + and #, each message a row with its topic, payload, QoS and retained flag; a kept session holds QoS 1 messages between runs; TLS for mqtts://) | Available |
| **APIs and SaaS (REST)** | Salesforce, HubSpot, Pipedrive, Zendesk, Intercom, Stripe, QuickBooks, Xero, Shopify, Notion, Airtable, Asana, Trello, ClickUp, Monday.com, GitHub, GitLab, Linear, Jira, Slack, Discord, Telegram, Twilio, Mailchimp, SendGrid, Segment - thin pre-configured wrappers over `src.rest` / `src.graphql`. `src.rest` takes a configurable API-key auth header name and offset pagination that stops on a body `total_count`, and its offset and page styles can follow the API's own more-pages flag instead (a true/false at a JSON pointer such as `/data/pagination/hasMore`), which also reads an API that caps its page below the size asked for to the end. The page style also stops at the API's own page count (a JSON pointer such as `/pagination/total_pages`), and fails at once, naming the parameter, when a page comes back the same as the one before, which is what an API that does not read the page parameter does. **Read only the first N pages** keeps the first pages on purpose, where Max pages fails a run it stops short. An API that takes the page in its POST body is paged there: write `{offset}`, `{page}` or `{page_size}` in Request body, and each request fills them in instead of adding a query parameter. A page that comes back without the more-pages flag fails the node naming the page, the request and the start of what came back, and when the records pointer finds no list in the first response, the node's note says what it found there. `src.graphql`, and the Linear and Monday.com tiles on it, read a paged connection to the end: name where a response gives the next cursor (such as `pageInfo.endCursor`) and it goes into a query variable, `after` unless another is named, for the next request, until `pageInfo.hasNextPage` (when named) is false or the cursor runs out, under Max pages. `src.gsheets` reads a range of a Google Sheet as rows through the Sheets API, values as they are rather than as displayed, signed in with a service account key (the sheet shared with its email) or with an API key for a sheet anyone with the link can view. `src.excel-online` reads a workbook in OneDrive or SharePoint Online through Microsoft Graph, signed in as an app registration with the Files.Read.All application permission. Graph's workbook API takes no app-only token, so the workbook is downloaded and read as `src.excel` reads one, its sheets, range and header row alike. **Salesforce Bulk** (`src.salesforce.bulk`) - Bulk API 2.0 query source for migration-scale reads: SOQL as an async query job (query / queryAll), paged CSV result sets streamed to disk via `Sforce-Locator`, typed empty relations on 0 records | Available |
| **SharePoint Server** | On premises (2016 / 2019 / Subscription Edition), signed in with Windows authentication (NTLM, as `DOMAIN\user` or `user@domain`): a list's items as rows, every page followed, with optional `$select` / `$filter` done by SharePoint; or a file in a document library read by its format (CSV, TSV, Parquet, JSON, Excel). Not supported: Kerberos-only farms and IIS Extended Protection (channel binding) set to Required | Available |
| **APIs (protocols)** | OData v4 (follows `@odata.nextLink`), SOAP / generic XML APIs (XML response parsing with namespace local-name match), gRPC (one method through the server's reflection, so no .proto file or protoc: the request as JSON, each response a row, a server stream read up to Max messages) | Available |
| **Health data (DHIS2)** | `src.dhis2` reads the DHIS2 Web API: aggregate `dataValueSets`, paged metadata lists, tracker exports, and `analytics/dataValueSet.json`. `snk.dhis2` imports back: chunked requests, `importStrategy` (CREATE_AND_UPDATE is DHIS2's upsert), `dryRun`, and real import-summary parsing, so conflicts and a non-zero `ignored` count fail the run instead of passing as a green HTTP 200. Auth via personal access token or HTTP Basic. Raw `/api/analytics` (columnar `headers[]` + `rows[][]`) is not supported | Available |
| **NoSQL and search** | **Neo4j** (Cypher over the HTTP Query API - self-hosted or Aura, no Bolt driver; optional `$parameters`), MongoDB (official driver), Cassandra / ScyllaDB (CQL), Elasticsearch / OpenSearch (from+size + search_after), **Manticore Search** (HTTP JSON `/search`; `table` + limit/offset, and a window past the default 1000 best-ranked matches raises `max_matches` to suit), Redis (SCAN + GET), CouchDB (`_all_docs`), DynamoDB (HTTP + SigV4 - no AWS SDK; auto-unwraps typed attributes) | Available |
| **Vector / AI databases** | pgvector (postgres ATTACH), Qdrant (`/points/scroll`), Weaviate (`/v1/objects`), Milvus (`/v1/vector/query`), Chroma (HTTP API v2 `/get` by page, on your own server or Chroma Cloud; a collection longer than its pages fails the run rather than reading part of it), Pinecone (a serverless index's namespace: `/vectors/list` a page of ids at a time, then `/vectors/fetch`) | Available |
| **Vector / AI databases** | LanceDB | Preview |
| **File transfer** | FTP / FTPS (pure-Rust `suppaftp`) and SFTP (SSH, pure-Rust `russh` + `russh-sftp` on the ring backend; password or private-key auth) - one File Transfer component, pick the protocol. Glob filter, base64 content per file. **Host keys are verified**: pin a SHA256 fingerprint to accept only that key, or leave it empty and the first key seen for a host is recorded in `<workspace>/.duckle/known_hosts`, after which a different key is refused. A host that presents an OpenSSH certificate is accepted only when it certifies the key you pinned. `DUCKLE_SFTP_HOST_KEY_POLICY=accept-any` opts out for a host whose key changes per connection | Available |
| **Mailbox** | IMAP (`mail-parser`) over Duckle's own TLS, so it trusts what the HTTP connectors trust, `DUCKLE_CA_CERT` included. TLS from the start on port 993, STARTTLS on any other, and a server that offers no STARTTLS is refused before the password is sent. Signed in with a password, or with OAuth2 (XOAUTH2) as Gmail and Microsoft 365 take it: a refresh token traded for an access token each run, or, for Microsoft 365, an app's client credentials | Available |
| **Directory** | LDAP and Active Directory (`ldap3`) over Duckle's own TLS, so it trusts what the HTTP connectors trust, `DUCKLE_CA_CERT` included: ldaps:// or StartTLS. A simple bind with a DN and password, or anonymous. A search pages through its results with the paged results control and leaves referrals out. Each entry is a row: its DN and the attributes listed, each a list of its values, or every attribute as one JSON column. Values that are not text come as base64; objectGUID and objectSid come as Windows shows them. An attribute Active Directory sends in ranges fails the run rather than reading short | Available |
| **Webhook listener** | Binds `127.0.0.1:port`, collects N inbound HTTP requests with a timeout, parses JSON-object / JSON-array bodies into rows | Available |
| **Desktop** | System clipboard (pure-Rust `arboard`, auto-detects JSON-array shape) | Available |
| **Repos** | Git (commit log or file tree from a local working copy; shells out to system `git` CLI) | Available |
| **Generated data** | `src.generate` makes believable fake rows with nothing to connect to: people, emails, addresses, companies, numbers, dates, picks from a list and patterns, in 14 locales, using the lists of the `fake` library (the Rust port of Faker). It compiles to SQL, so 10 million rows take seconds and a preview is instant however large the node is. The same seed gives the same rows on every run and machine, and adding a column leaves the others as they were, so a test can rely on them. One row's email belongs to that row's person, and every address is at a domain reserved for examples, so nothing generated can reach a real mailbox | Available |
| **SQL query** | `src.sql`: the rows a DuckDB query of your own returns - `read_csv`, `read_json`, `read_xlsx`, `read_text`, or a reader from an extension named in **Load extensions**, where one the core repository does not serve (`opendal`, `h3`, ...) installs from the community repository | Available |

For CSV / TSV sources, the **Schema** panel accepts an optional per-column **Format** (a `strptime` token string such as `%d/%m/%Y`) on Date and Timestamp columns. Several date columns can each parse a different layout in one read - the column is read as text and re-parsed with its own format, working around DuckDB's single global date format. A value that does not match its format becomes null rather than failing the run. Set a Date or Timestamp column's Format to `excel` to convert Excel day-serials correctly. CSV sources also surface `ignoreErrors` (skip unparseable rows) and `nullPadding` (pad short rows with nulls) toggles in the GUI.

For JSON sources, a **Format** selector picks how the file is read (auto / array / JSON Lines / object), and a **skip malformed records** toggle drops records that fail to parse instead of failing the run.

### Transforms

**145 transforms available today.**

| Group | Operations |
|---|---|
| **Fields** | Map (visual mapper: joins a main input to up to 3 lookup inputs with inner / left joins and per-output expressions + filter), Project / Select, Cast (to `variant` too: JSON text parsed into DuckDB 2.0's VARIANT, which Parquet stores shredded), Rename, Add / Drop / Reorder Column, Coalesce, UUID v4 |
| **Rows** | Filter (visual or raw SQL, with reject port), Distinct, Sample, Top N / Limit, Sort, Skip, Top N per Group, Forward Fill, Backward Fill, Constant Fill |
| **Aggregate** | Group By, Rollup, Cube, Count, Window Aggregate, Cumulative, Approx Quantile (t-digest), Approx Count Distinct (HyperLogLog) |
| **Join** | Inner, Left, Right, Full Outer, Cross, Lookup, Semi, Anti, Nearest Join (each row paired with its k closest lookup rows by vector: cosine, inner product or euclidean, exact or approximate - DuckDB 2.0's NEAREST join), Spatial Join (Intersects, Contains, Within, Touches, Crosses, Overlaps, Equals, Covers, Covered by; fails naming both systems when the two geometry columns use different CRS, rather than returning zero rows) |
| **Set operations** | Union, Union All, Intersect, Except / Minus |
| **Window** | Row Number, Rank, Dense Rank, Lead, Lag, First Value, Last Value, NTile |
| **Strings** | Regex Replace, Regex Extract, Regex Match, Split, Concat, Trim, Case Change, Length, Substring, Format, Hash (md5 / sha1 / sha256), IP Parse, URL Parse, Text Similarity (Levenshtein / Jaro-Winkler / Jaccard), Base64, Pad, Text Match |
| **Date / Time** | Parse, Format, Extract Part, Date Diff / Add, Truncate, Timezone Convert, Time Bin, Current Timestamp, Epoch Convert |
| **Numeric** | Round, Modulo, Absolute, Logarithm, Power, Square Root, Bucketize, Z-Score, Clamp, Sign |
| **JSON / nested** | Parse, Stringify, Flatten, JSONPath Extract, Merge Objects, Array Aggregate, jq Filter (a jq program per row over a JSON column, run in-process by the pure-Rust jaq engine - no external jq, no subprocess) |
| **Array** | Explode / Unnest, Collect List, Element At, Contains, Distinct, Length, Zip Arrays to Table (headings + row-arrays -> one column per heading) |
| **Pivot / shape** | Pivot, Unpivot, Denormalize, Normalize, Transpose |
| **Quality gate** | Every check offers On failure: **reject** (route the bad rows to the reject port, the default), **warn**, or **fail** (stop the run). `fail` raises where the rows are counted, so a gate asked to stop a load stops it. A rejected row keeps its own columns and gains `__node_id`, `__error_code` and `__rejected_at`, so rejects can be grouped, routed or retried by code with ordinary components. The codes: `not_null`, `missing_value`, `out_of_range`, `pattern_mismatch`, `duplicate_key`, `orphan_key`, `outlier`, `parse_error` (a CSV/TSV row that does not fit its declared types) and `request_failed` (a REST-family parent request). A filter's or a join's reject is the data taking the other branch, not an error, and stays the bare row. Every check also says on its node how many rows it rejected, and when nothing is connected to its reject port it says those rows were dropped, as a warning - they used to vanish from a run that reported ok |
| **CDC / SCD** | Incremental Load (watermark column; saves the high-water mark to workspace state and advances only on a fully successful run), Diff Detect, SCD Type 1, SCD Type 2 (valid_from / valid_to / is_current), Merge / Upsert (universal across embedded, network, warehouse and Mongo sinks, with optional delete propagation driven by a CDC change-type column), DuckLake CDC change-feed reader, Row Hash (md5 / sha1 / sha256 fingerprint), Audit Stamp (`_loaded_at` / `_loaded_date` / `_source` / `_batch_id`) |
| **AI / Search** | **Vector Similarity Search** (cosine / L2 / inner product over FLOAT[N] via `vss`), **Full-Text Search** (BM25 via `fts`), **Embeddings** (OpenAI-compatible `/v1/embeddings`), **LLM Transform** (per-row chat completion with `{column}` templates), **Classify** (LLM-backed, normalizes to UNKNOWN; or a typed choice from the Jev or self-hosted Kev decision model, with its probability), **Text Chunker** (RAG-ready, pure local), **PII Redact** (regex - emails / phones / SSNs / cards), **Semantic Dedupe** (cosine over precomputed embeddings) |
| **Geospatial** | Spatial Distance, Length, Perimeter, Area (each auto-picks the planar or spheroidal function from the geometry CRS, and rejects geometry with no CRS), Spatial Buffer (ST_Buffer), Spatial Intersects (ST_Intersects), Flip Coordinates (ST_FlipCoordinates - fix lat,lon vs lon,lat order), Define Projection (ST_SetCRS - stamp a CRS without moving coordinates), Reproject Geometry (ST_Transform between CRS, target CRS preserved on the output), Create Geometry (from X/Y, WKT, or WKB), Clip Geometry and Erase Geometry (two-layer overlays; the second layer is dissolved with ST_Union_Agg so a feature spanning several polygons is not duplicated, and both refuse to run when the two layers carry different CRS) |
| **Debug** | Log Rows, Assert (hard-fail on SQL predicate violation) |

> **All 6 AI transforms ship today.** Three need a model API (LLM, Classify, Embeddings) and ride the apiKey-in-props pattern; three are pure-local (Chunk, PII Redact, Dedupe).

### Data quality

**30 validators available today.**

Validators split their input: passing rows continue on the main port, failures route to a **reject** port you can sink, count, or inspect.

| Component | Behavior |
|---|---|
| **Not-Null Check** | Pass rows with no nulls in the chosen columns |
| **Range Check** | Pass rows inside a numeric range (inclusive or exclusive) |
| **Regex Match** | Pass rows whose column fully matches a pattern |
| **Uniqueness Check** | Pass the first row per key; route duplicates to reject |
| **Schema Validate** | Reject rows where any expected column is null |
| **Column Profile** | Per-column stats (count, null %, distinct, min / max, quartiles) via `SUMMARIZE` |
| **Describe** | Column names + types of the input |
| **Histogram** | Value frequencies for one column, most-frequent first |
| **Standardize** | Trim + case-normalize + collapse inner whitespace, in place |
| **Fuzzy Deduplicate** | Keep the first row per near-duplicate cluster |
| **Record Match** | Self-join: emit pairs of rows above a similarity threshold |
| **Expectation Suite** | A reusable suite of rules plus a data-quality scorecard, so one node carries the whole expectation set |
| **Data Contract** | Enforcement gate holding the same rule suite, failing the run when the contract is broken |
| **Assert** | A condition the rows must meet, checked in the run, with the rows passing through unchanged. With an aggregate it is one statement about all the rows (`sum(amount) = 1200`); without one, every row has to meet it, and NULL does not. A failure stops the run, or is recorded and the run carries on; **Run Events** collects every check as rows for a sink, which is what a Talend job's `tAssert` and `tAssertCatcher` do, and a Talend import maps them there. `duckle test` fails a case on any failed assertion, including one the run was told to carry on past |
| **Freshness / SLA** | Age is now minus the newest value in a column, checked against a maximum you set |
| **Outlier Detection** | Statistical outlier detection; inliers continue, outliers route to reject |
| **Referential Integrity** | Orphan check across two inputs: rows whose key is absent from the reference route to reject |
| **Reconciliation** | Source-versus-target report, for proving a load matches what it came from |
| **Record Linkage** | Fuzzy linkage across two inputs, matching records that are not identical |
| **Match Grouping** | Turns matched record pairs into stable clusters, so a chain of matches becomes one group |
| **Survivorship** | Collapses duplicates sharing a group key into a single surviving record |
| **Mask / Anonymize** | Irreversibly masks or anonymizes selected columns in place |
| **Column Classification** | Heuristic column classification and PII tagging. No LLM, no data leaves the machine |
| **Advanced Column Profile** | A richer single-column profile than Describe |
| **Reproducible Sample** | A repeatable random sample of the upstream rows |
| **Validate Geometry** | Flags invalid geometries with `ST_IsValid` |
| **Repair Geometry** | Replaces the geometry column in place with a repaired one |
| **Check Empty Geometry** | Flags empty geometries with `ST_IsEmpty` |
| **Address Cleanse** | Address parsing / normalization (planned - needs external lib) |

### Custom code

**8 ways to drop into code available today.**

| Capability | What it does |
|---|---|
| **Inline SQL** | Write a `SELECT`; the upstream node is exposed as `input`, result runs as a real materialized stage. A **raw SQL** mode runs verbatim SQL (a leading `WITH` / multiple CTEs / UNIONs) with no input-CTE wrapper, and takes any number of wired inputs, each named by its node id. **Load extensions** installs and loads DuckDB extensions before the SQL runs, a community one (`h3`, `a5`, `opendal`, ...) from the community repository. A statement where a query belongs (`COPY`, `INSTALL`, `INSERT` ...) is refused with what to use instead: the SQL sink, Load extensions, or **Pure SQL** mode, which runs statements as written |
| **SQL Template** | Parameterized SQL with `${context.var}` substitution |
| **SQL Routines** | Reusable, named SQL saved in the workspace |
| **dbt** | Run a dbt project (or one inline model) as a node, against the pipeline's DuckDB. Wire several upstream sources in and the project reads them all via dbt `sources`, so one project models across Postgres, MySQL, files, and lakes at once. Powered by the dbt Fusion engine, fetched free at first launch (Apache dbt-core fallback); no Python setup. |
| **Shell** | Run any shell command; emits `{stdout, stderr, exit_code, duration_ms}`. Platform-aware default shell. Optional `timeoutMs` kills the child. |
| **WebAssembly UDF** | Per-row WASM transform via pure-Rust `wasmi`. Sandboxed (no fs / net / env). Works with any WASM toolchain (Rust, AssemblyScript, C, TinyGo). |
| **JavaScript UDF** | Per-row JS transform via pure-Rust `boa` interpreter. Sandboxed. Define a `transform(row)` function. |
| **Python UDF** | A real Python 3 interpreter, packages included (`code.python`). Define `process(row)` to work a row at a time, `transform(table)` to be handed the whole table as a pyarrow Table (polars, pandas, ML), or `transform_batches(batch)` to stream it a RecordBatch at a time when it is larger than memory. Needs Python 3 on PATH or `DUCKLE_PYTHON_BIN` |
| **Rust UDF** | Planned |

### Sinks

**91 sinks available today.**

| Group | Connectors | Status |
|---|---|---|
| **Files** | CSV, TSV, Parquet (ZSTD), JSON, JSONL / NDJSON, Excel (.xlsx), YAML, TOML, XML (configurable wrappers), Avro (schema inferred from first row), ORC (Snappy, ZSTD, ZLIB or LZ4; booleans, integers, floats, text, binary, dates and timestamps, and a DECIMAL, TIME or nested column is refused by name before anything is written), Arrow IPC / Feather (a Feather v2 file or a stream, uncompressed, LZ4 or ZSTD; types kept, lists and structs included, a HUGEINT as a 38-digit decimal rather than a DOUBLE). Parquet + CSV support Hive-partitioned writes. CSV and TSV take a **Quote character** (double, single or None) and an **Escape character** (the quote repeated, or a backslash); with None every value is written exactly as it is, a tab or a line break included. **Raw text** (`snk.text`) writes one column as plain lines, each value as it is: no header, no quoting, no escaping. TSV and JSON write gzip or zstd when **Compression** says so, whatever the file is called; with None, a name ending `.gz` or `.zst` still compresses it. CSV, TSV, JSON Lines and JSON (not the array format) can **append**: the run's rows are written to a staging file, then added to the end of the destination, so a failed run leaves it as it was. The header is written only when the append makes the file, and rows whose header is not the file's are refused rather than added under the wrong columns. A compressed, partitioned or remote path cannot be appended to, and neither can Parquet, whose files cannot be added to in place: write one file per run and read the directory with a glob | Available |
| **SQL statements** | `snk.sql` runs your own statements with the upstream rows as `input`: `COPY ... TO` in any format DuckDB writes, `INSERT` into a database you `ATTACH`, several statements in a row; **Load extensions** as in Inline SQL | Available |
| **Geospatial files** | GeoJSON, GeoPackage, Shapefile, KML, GPX via GDAL | Available (lazy-loaded) |
| **Lakehouse** | Apache Iceberg (full table layout, or into an **Iceberg REST catalog**: the namespace and table are created when missing, **append** matches columns by name and **overwrite** drops and recreates, as two catalog commits because the catalog cannot replace a table in one; DuckDB 1.5.5's iceberg extension leaves an empty `data` folder in the working directory after such a write, which is harmless and upstream), DuckLake - modes: **overwrite**, **append**, **truncate**, **upsert** (set-based delete-by-key + re-insert), **merge** (partial-column `MERGE INTO` that preserves columns the source omits) with optional CDC delete propagation, plus **publish groups** - several DuckLake sinks sharing a group name commit as one snapshot, so readers see all of their tables update together or none of them, and a run that cannot honour the group is refused rather than publishing part of it | Available |
| **Delta Lake** | Append, upsert, update or delete by key in a Delta table (`snk.delta`), local or on OneLake and ADLS (`abfss://`), Azure Blob (`az://`), S3 or GCS. A missing table is created from the input's columns and types (naive timestamps under the `timestampNtz` feature), partitioned by the columns you name. Upsert, update and delete commit as one Delta MERGE through the bundled `duckle-delta` sidecar (delta-rs), because the DuckDB extension can only insert; a delete flag column applies a change feed as it arrives and is never written. Columns are matched by name, and a column missing on either side is refused by name rather than dropped or written as NULL. Credentials come from the runner's `AZURE_*`, `AWS_*` and `GOOGLE_*` environment or the node's storage options. No overwrite mode. Remote writes are tested against S3-compatible (MinIO) and Azure Blob (Azurite) storage; OneLake itself has not yet been run against a live Fabric workspace | Available |
| **Microsoft Access** | `.accdb` / `.mdb`, Windows only (Microsoft Access ODBC driver): the file and the table are created when missing; **append** or **overwrite** in one transaction, so a failed load leaves the table as it was; an upstream that produced no rows leaves the table alone; values are bound as typed parameters, so accents, quotes and the machine's decimal separator cannot change what lands | Available |
| **Embedded databases** | SQLite, DuckDB - modes: **overwrite**, **append**, **upsert** (set-based delete-by-key + re-insert, no PK required), **merge** (partial-column `MERGE INTO` that preserves columns the source omits) with optional CDC delete propagation | Available |
| **Network relational DBs** | PostgreSQL, MySQL, MariaDB, CockroachDB - modes: **overwrite**, **append**, **truncate**, **upsert** (ON CONFLICT / ON DUPLICATE KEY) with optional CDC delete propagation | Available (live CI for PG + MySQL) |
| **Network relational DBs** | SQL Server / Azure Synapse (TDS, multi-row VALUES batched; auto-creates the table if absent; **upsert** via MERGE), Oracle (Instant Client; INSERT ALL, batched per statement; auto-creates the table if absent; **upsert** via MERGE), ClickHouse (HTTP JSONEachRow; upsert by pointing at a ReplacingMergeTree target table), **Apache Druid** (a native batch ingestion task carrying the rows inline, followed until it succeeds; append, or replace the time chunks the rows cover), **InfluxDB** (line protocol through /api/v2/write, which InfluxDB 2, 3 and 1.8+ take: a measurement fixed or from a column, tag and field columns, field types from the column types, a time column in ns, us, ms or s; every line built before the first write, so a row that cannot be one sends nothing), **IBM DB2** (ODBC; auto-creates the table, booleans as SMALLINT 1/0 so DB2 for z/OS also accepts them), **Turso / libSQL** (HTTP pipeline API; auto-creates the table, values sent as bound parameters) - every MERGE sink supports **CDC delete propagation** (a delete-flag column removes matched rows) | Available (SQL Server + Oracle + MySQL upsert and delete propagation verified live in Docker) |
| **Network relational DBs** | generic JDBC | Planned |
| **Object storage** | S3, GCS, Azure Blob via DuckDB `httpfs` (MinIO / R2 / B2 via endpoint) | Available |
| **Hugging Face** | Push to a Hugging Face Hub dataset repo (`snk.huggingface`): the upstream is materialized to Parquet and committed over the Hub API (create-repo → preupload → git-LFS → commit); write token required, repo auto-created (public or private) | Available |
| **Cloud warehouses** | MotherDuck, Snowflake (PAT or JWT RS256; **upsert** + delete propagation via MERGE, truncate + insert), BigQuery, Redshift, Databricks SQL (**upsert** + delete propagation via MERGE, truncate + insert), Azure Synapse, **Teradata** (ODBC), **DuckDB Quack** (concurrent writers to remote DuckDB via the May 2026 protocol) | Available (Snowflake MERGE verified live against the SQL-API emulator) |
| **Run in Athena** | One DuckDB SQL statement run in Amazon Athena on its DuckDB engine (`snk.athena.execute`): an `INSERT` or `CREATE TABLE AS` over Iceberg tables in the Glue Data Catalog, spread over Athena's workers, with nothing coming back to Duckle. Self-contained, like Execute in Source | Available (AWS preview) |
| **HTTP APIs** | REST (POST/PUT/PATCH batched JSON-array; configurable API-key auth header name), Webhook (one POST per row), GraphQL mutations | Available |
| **SharePoint Server** | On premises, NTLM sign-in: each row added as a list item (numbers as numbers, date/times as ISO 8601), or the output uploaded as a document library file (CSV, TSV, Parquet, JSON, Excel), replacing an existing one or refusing to. An upstream with no rows changes nothing | Available |
| **SaaS / CRM** | Salesforce (`snk.salesforce`) - sObject Collections API: **insert / update / upsert (by external Id) / delete**, ≤200 records/request, Bearer token or OAuth 2.0 client-credentials (fresh token minted per run, same auth as `src.salesforce`). **Salesforce Bulk** (`snk.salesforce.bulk`) - Bulk API 2.0 for migration-scale loads: **insert / update / upsert / delete / hardDelete**, DuckDB streams to CSV and each ≤90 MB part runs as an async job | Available |
| **Google Sheets** | `snk.gsheets` - rows into a sheet through the Sheets API: replace a range (cleared, then a header and the rows) or append below the table already there. Values go as they are, so one that looks like a formula stays text, a null is an empty cell, and calls stay under 2 MiB. A service account key, the sheet shared with its email as an editor | Available |
| **Email (SMTP)** | Per-row SMTP send via pure-Rust `lettre` + rustls. Plain text v1; HTML + attachments follow. | Available |
| **NoSQL** | **Neo4j** (rows as nodes over the HTTP Query API; one `UNWIND $rows` round trip per batch, `mergeKeys` switches CREATE to MERGE so re-runs update rather than duplicate), MongoDB (insert_many batched; **upsert** via replace_one on a key, plus delete propagation via delete_one), Cassandra / ScyllaDB (CQL), Elasticsearch / OpenSearch (`_bulk` NDJSON), **Manticore Search** (HTTP JSON `/bulk`; the doc rides inside the action line, insert or replace, and a batch the server rejects at HTTP 200 fails the run), Redis (pipelined SET) | Available |
| **NoSQL** | DynamoDB | Planned |
| **Streaming** | Kafka / Redpanda (`rskafka`), NATS JetStream, GCP Pub/Sub (REST + OAuth2), RabbitMQ (`lapin`), AWS Kinesis (PutRecords over HTTP + SigV4; records a shard refuses are sent again), WebSocket (`ws://` / `wss://`), WebSocket server (broadcast under `duckle-runner follow`), Apache Pulsar (its WebSocket API; every message acknowledged before the run succeeds), Amazon SQS (SendMessageBatch over HTTP + SigV4, the row as JSON or one column as the body, a FIFO queue's group and deduplication id from columns; what SQS fails on its side is sent again), Azure Service Bus (REST batches of up to 256 KiB, the row as JSON or one column as the body, message and session ids from columns; a busy namespace is asked again), MQTT (one message a row, to a fixed topic or to one from a column, retained if asked; at QoS 1 the broker acknowledges every message before the run succeeds) | Available |
| **Vector / AI databases** | pgvector, Pinecone (`/vectors/upsert`), Qdrant (`/points` PUT), Weaviate (`/v1/batch/objects`), Milvus (`/v1/vector/insert`), Chroma (`/upsert` of id, embedding and document, the other columns as metadata; the collection made if it is not there) | Available |
| **Vector / AI databases** | LanceDB | Preview (need vendor SDK) |

Database sinks support an optional **dead-letter (validate-before-insert)** step: rows that do not match the declared column types are split off to a dead-letter file (parquet / csv / json) and only the clean rows are inserted.

**A NULL in a key column.** An upsert or merge that runs as a `MERGE` (the SQL Server, Oracle, Snowflake and Databricks upserts, and the merge mode of the DuckDB, SQLite, MotherDuck and DuckLake sinks) matches a NULL in a key column to the same NULL. A row whose key holds a NULL is updated, not inserted again on every run. SQL Server's own unique keys treat a NULL the same way. Two input rows whose keys are equal, NULLs included, are two rows for one key: deduplicate before the sink.

### Control flow

**24 control-flow components available today.**

| Component | What it does |
|---|---|
| **Replicate / Tee** | Send the same data to multiple downstream outputs |
| **Merge Streams** | Concatenate multiple input streams (UNION ALL) |
| **Switch / Conditional Split** | Route rows to `case_1..N` outputs by boolean (first match wins); `default` for unmatched |
| **Wait / Delay** | Sleep `N ms / s / min / h` before passing rows through |
| **Throttle** | Inter-stage delay derived from a rows-per-second target |
| **Set Run Variable** | Work out a value while the run is under way and let later steps read it as `${name}` (`ctl.setvar`), in this pipeline and in the jobs it goes on to run. Wired to rows the expression is read against them and the first row decides, so use an aggregate to read the whole input; wired to nothing it stands on its own. The value is held in the run's own database, so it survives whichever way the engine executes the stages. A REST or HTTP step reads it in its URL, percent-encoded so a value stays one piece of the address, and in its headers, a Bearer or API key token among them, so the token a login request returns can authorize the requests after it. Wire the step that sets it into the step that reads it, so it runs first. A setting that cannot take one, such as a request body, says so rather than sending the placeholder; in a text body, `${name}` is still a column of the row being sent |
| **Checkpoint** | Pass rows through and also write a parquet snapshot to a path |
| **File Operation** | Copy, move or delete one file, such as staging a file between a landing area and a working area, the same way on every platform (`ctl.file`) |
| **Dead Letter Queue** | Terminal sink for rejected rows (JSON / CSV / Parquet) |
| **Run Pipeline** | Inline-execute another pipeline file (`ctl.runpipeline`) |
| **Trigger Pipeline** | The same as Run Pipeline, under the name other ETL tools give it (`ctl.trigger`) |
| **Run Job** | Call a child pipeline (picked from the workspace) passing parent context variables; chain several to build a Master Job (`ctl.runjob`). The child runs in its own temporary database. It can take the caller's input rows (**Pass this node's input rows**, read in the child as `${DUCKLE_INPUT}`, for example by a Parquet source) and hand rows back (**Take the rows the child returns**, written by the child to `${DUCKLE_RETURN}`). With both on, a child is a reusable block that several pipelines call |
| **Sub-flow** | Run another pipeline as one step of this one, its rows passing through it: a reusable piece several pipelines share, like a Talend joblet. Its ways in and out are the sub-flow's **Sub-flow input** and **Sub-flow output** nodes, which become this node's ports by name. Before the run is planned, the sub-flow's steps take the node's place, so the plan, previews and masking see every step, and a sub-flow can call another (`ctl.subflow`) |
| **Sub-flow input** | A sub-flow's way in: the rows a calling pipeline wires to its port. Run on its own, the sub-flow reads the sample file set here instead, so it can be previewed and tested by itself (`ctl.subflow.in`) |
| **Sub-flow output** | A sub-flow's way out: the rows a calling pipeline takes from its port (`ctl.subflow.out`) |
| **Parallelize** | Run the downstream branches wired to its outputs concurrently; branches are unlimited (`ctl.parallelize`) |
| **Sequence Anchor** | Does no work itself: ordering links attach to it, to say what runs after it or what must finish first. It never joins the data flow (`ctl.anchor`) |
| **Iterate** | Run a sub-pipeline N times with `${ITER_INDEX}` substitution |
| **For Each** | Run a sub-pipeline once per input row with `${ITER_ITEM_<FIELD>}` substitution; an optional item key column names each run so per-row watermarks stay separate, and settings from columns fill the child's settings, lists included, so one child serves many table shapes |
| **Try / Catch** | Install a fallback sub-pipeline if the wrapped stage fails |
| **Retry** | Per-stage retry policy (configure on Advanced tab) |
| **Log Message** | Emit an info log line (`{rows}` = upstream count), pass rows through (`ctl.log`) |
| **Warn** | Emit a warning log line, pass rows through (`ctl.warn`) |
| **Die / Fail** | Stop the run with a message: always, only when the input has rows, or only when empty (`ctl.die`). The message takes `{rows}` for the input's row count and `{column}` for that column of the first input row, so it can say why the run stopped (`identity check failed: {reason}`); a name that is not a column stays as typed |
| **Schedule** | Cron / interval / file-watch triggers via the orchestration crate |

A run variable is read as a value wherever the SQL of a later step names it: on its
own, as a whole string literal (`'${name}'`, the usual way to write a value into a
`WHERE` clause, where the quotes come off with it), or inside a longer literal, which
is joined around it. A name a node sets this way is left for the run to fill in, so a
static context entry of the same name does not pre-empt it.
The same goes for SQL a step runs once into a file: a database or catalog source
copied once to a local file, and a step materialized to disk or to a DuckDB file. A
setting a step reads as written, such as a YAML sink's output path, cannot take one:
naming a run variable there fails the check before the run starts, instead of
writing a file named after the placeholder.

It also travels into whatever the pipeline runs. A Run Job, an Iterate or a For Each
started after the value was worked out hands it to the child as `${name}`, and on again
to whatever that child runs, so a value settled in a master job reaches a body several
levels down. A value named on the call itself still wins, since naming one there is how
a parent says which value to run the child with. A name whose value came out NULL is
not passed: it has no value, and an unset `${...}` is left as it is rather than arriving
as the word NULL.

A **sub-flow** is a pipeline made to be one step of others. Inside it, a **Sub-flow
input** node stands for the rows a caller wires in and a **Sub-flow output** node for
the rows it hands back, each named by its port (`main` unless set). In the caller, a
**Sub-flow** node picks the pipeline and shows one port per input and output, by those
names. Before the run is planned, the sub-flow's steps take the node's place, so they
run as steps of the caller, named `<node>__<step>` in its previews and run log, and the
plan, its SQL and masking see every one. A sub-flow can call another; one that calls
itself, directly or through others, is refused. Its file is read the way a Run Job's
child is, so the workspace's context variables, `${workspace}` and whatever the caller
was handed (a For Each item's variables, say) all reach its steps. To make one from
steps you already have, select them, right-click and choose **Save as a sub-flow**:
they move into a new pipeline beside this one, wired through inputs and outputs, and a
Sub-flow node takes their place. Give a Sub-flow input a sample file to preview and test
the sub-flow on its own.

A sub-pipeline runs under its own name, so its run log lands in
`logs/<child>/` and an `xf.incremental` watermark inside it is saved to
`state/<child>/<node>.json`. Two different children driven by the same For Each
therefore keep separate marks.

Set **For Each -> Item key column** to separate the ITERATIONS too. The child
then runs as `<child>@<value>`, so loading 400 tables through one sub-pipeline
keeps 400 watermarks in `state/<child>@<table>/<node>.json` instead of one.
Leave it blank and every row shares a single mark, which silently skips rows
when each row is a different table. It is never inferred from the row's
position, because that would move every watermark the moment the driving query
is reordered.

A row's `${ITER_ITEM_<COLUMN>}` goes into the child by where it lands, and so
does any value from data a child is filled with: a run variable, a Run Job's
variables, a batch item. In SQL that DuckDB reads (a SQL step, a SQL or DuckDB
source's query, a SQL sink's statements, a filter's SQL, a HAVING, an assertion,
a stage's SQL override, and the query of a PostgreSQL, MySQL, MariaDB,
CockroachDB, Redshift, BigQuery, MotherDuck, DuckLake, pgvector or Quack source
unless pushdown hands it to the database), a value between single quotes goes in
as text with any quote in it doubled, so `WHERE name = '${ITER_ITEM_NAME}'`
matches `O'Brien`, and a value between double quotes goes in as one name.
Outside quotes, and in a setting whose language is not known (a query that
pushdown hands to the database as written, a Python expression, a command), a
value goes in as it is, and one holding a quote, `;`, `(`, `)`, `|`, `$`, a
backtick, a bracket, `#`, a backslash, a comment marker or a control character
is refused before the child runs, as is one that would join the text beside it
into a comment or start a line with a dot; a command also refuses `&`, `<`, `>`,
`{` and `}`. The error names the step, the setting and the variable, never the
value. A path in a reader or writer that only opens the file goes in as it is,
so a row naming `C:\in\O'Brien (1).xml` reads that file. The workspace's own
context variables go in as written, as they always have, and each value goes in
once: one that holds `${...}` is not filled again.

Set **For Each -> Settings from columns** to fill the child's settings from each
row, so one child pipeline loads tables of different shapes. Each pair is
`<step>.<setting>`, the step's id or its name in the child, and the column that
fills it. The value goes in as the column holds it: a `LIST` fills a list setting
such as the columns a projection keeps, a `STRUCT` an object, text text. A
`${ITER_ITEM_<COLUMN>}` placeholder can only put text in, so a list setting
could not be driven from metadata before. Build the lists in the query that
feeds the For Each, from a mapping kept as one row per column:

```sql
SELECT table_name,
       list(column_name ORDER BY position) AS keep_columns,
       'out/' || table_name || '.parquet'  AS target
FROM read_csv('mapping.csv')
GROUP BY table_name
```

and pair `keep.columns` with `keep_columns` and `write.path` with `target`. A
setting that names no step, a step the child does not have, a name two steps
share, or a column the rows lack fails the run before any child runs. It needs
Dispatch set to *Run here*, because a queued item carries text for a worker to
put in.

Set **For Each -> Dispatch** to *Queue for workers* and the rows are written to
`batches/<id>.ndjson` instead of being run, one JSON line per row carrying the
child reference and that row's substitutions. Nothing runs until a worker picks
the batch up, so the run that queued it reports how many items are waiting
rather than pretending they loaded. A batch is a file in the workspace like
everything else here: no queue server, no database, no network service.

Queueing also reports whether the items are actually safe to spread out. Both
"400 items each loading their own table" and "400 items appending to one file"
look identical on the canvas - one sink node with a variable in the path - and
only the first survives being run at once. So each item's variables are put
into the child and the resulting targets are named with the same function that
builds the workspace catalog, before anything picks the batch up:

```
duckle: 400 item(s) write to targets nothing else in the batch writes, so they
        are safe to run at the same time
duckle: heads up - 1 target(s) are written by more than one item (400 items
        write /lake/everything.parquet). Workers run items at the same time, so
        these will collide unless the sink is an upsert or the target is
        append-safe
```

It warns rather than refuses: appending many items into one table is a real
thing to want, and only you know whether that sink is safe for it. Items whose
child cannot be read are counted and reported, so a partial check never reads
as a clean one.

Then run workers against it:

```bash
duckle-runner work --workspace /path/to/workspace     # drain every batch
duckle-runner work --batch fe-20260816T101112123      # just this one
duckle-runner work --once                             # one item, then exit

duckle-runner work status                             # what is stuck, and why
duckle-runner work retry --dead                       # start the stuck ones over
```

Start it on several machines pointed at one workspace and they share the batch.
Each item is claimed with the same OS lock a pipeline run uses, so no two
workers take the same one, and a worker that is killed mid-item leaves nothing
to clean up: the kernel drops the lock and the item becomes claimable again.
There is no lease, no heartbeat and no timeout, because there is nothing to
expire. Progress is appended to `batches/<id>.ledger.ndjson`, so re-running a
worker resumes rather than repeats.

**Retries are bounded.** A failed item stays claimable and is tried again on a
later pass, which is right for a timeout and wrong for a 404 that will always be
a 404: without a limit that item takes a worker slot on every pass forever. Set
**Max attempts per item** on the For Each node, with a fixed or exponential
backoff, and an item that uses them up is left alone and reported as dead rather
than chased. `work status` lists what is waiting out a backoff and what is dead,
with the last error; `work retry --dead` starts the dead ones over. A retry
appends a reset marker rather than rewriting the ledger, so the failures stay
readable - an item that died four times before someone fixed the source still
says so. Leave max attempts at 0 and behaviour is exactly what it was.

Items run **at least once, not exactly once.** The ledger is written after an
item succeeds, so a worker that finishes an item and then dies leaves it
looking undone and another worker repeats it. That is the honest trade for
having no transactional store - the alternative loses items instead of
repeating them, and a lost load is worse. Make the child idempotent (an upsert
sink rather than an append) and a repeat costs time, not correctness. A failed
item stays claimable and is retried on a later pass, with the failure kept in
the ledger.

The console has a **Batches** view: progress per batch, how many items are
running right now, how many failed, and the recent attempts with the worker
that ran each one. "Running" is answered by asking the run lock rather than by
trusting a heartbeat, so a worker that died is not counted as running and there
is no lease that could have gone stale. **Retry failed** clears the recorded
failures so those items are claimable again, keeping the successes so a retry
never repeats finished work.

Before running anything, a worker **proves the lock actually excludes on that
filesystem**: it takes a lock and asks a second process whether it can take the
same one. Some shared filesystems tell every caller it has the lock - NFS with
no lock daemon is the classic case - and on one of those every worker would
claim every item and each item would run once per worker, silently, with no
error anywhere. A worker refuses to start there. Check it yourself with
`duckle-runner work --check`; `--no-check` overrides, knowing the above. A test
that could not be *run* is only a warning, because failing to prove exclusion
is not the same as having disproved it.

Measured on one machine: three workers against a twelve-item batch took four
items each, with no item run twice. **Several machines against one shared
filesystem is the design intent and is not yet measured**, so treat it as
untested until it is. `scripts/measure-multi-host-batch.sh` is the measurement:
point it at a shared workspace and two or more hosts and it counts duplicate
executions, failing if there are any.

### Advanced settings (per-node)

Every node has an **Advanced** tab with fields the engine honours at run time:

| Field | What it does |
|---|---|
| **Retry attempts** | Total tries on failure (1 = no retry). Sleeps `backoff * attempt` ms between attempts. |
| **Retry backoff (ms)** | Inter-attempt sleep, linearly scaled by attempt index. |
| **Memory limit (MB)** | `SET memory_limit` applied to this stage only. |
| **Log row count** | When the run finishes, add a line with this node's final row count to the run's messages and its NDJSON log, on either execution path. |

### Orchestration and workspace

| Capability | What it does |
|---|---|
| **Run feedback** | Streaming run events light nodes up stage by stage, with per-node row counts, real mid-query cancel, and run history. |
| **Error traceback** | A failed stage reports the exact compiled SQL plus the underlying DuckDB message, in both the Run view and the NDJSON run log, so any component's failure is debuggable. |
| **Column lineage** | A top-bar **Lineage** button shows, per node, each output column traced back to the source column(s) it derives from. |
| **Dives + dashboards** | Live-querying, shareable data views that run where your data already is, stitched into multi-chart dashboards. Generate a chart from a plain-language question, export a dive to a self-contained HTML file, open standalone `/dive/<id>` and `/dash/<id>` share pages, and find everything in the top-bar **Dives** gallery. |
| **Artifacts** | `src.artifact` gives one row per file described the way a pipeline can reason about it - `uri`, `name`, `media_type`, `size_bytes`, `sha256`, `modified_at` - for PDFs, images, archives, OCR output and model binaries. An artifact is a reference, not the bytes, so it joins, filters and iterates like any other table. Hashing is off by default because it reads every byte |
| **Python, row or table** | `code.python` takes `process(row)` for a row at a time, or `transform(table)` to be handed the whole table as a pyarrow Table - for polars/pandas work, OCR, entity resolution or ML. The table path goes through Parquet rather than JSON: measured 2.11s -> 0.74s on 200k rows, and it keeps types, where the row path turns every timestamp into a string. Needs pyarrow only when `transform` is used |
| **A workspace's own Python** | A Python stage is only reproducible if the packages it needs travel with the pipeline rather than being whatever the machine happens to have. Put a virtual environment at `.venv` in the workspace - `uv venv && uv pip install pyarrow polars`, or the stdlib `python -m venv` - and `code.python` uses that interpreter on every machine, laptop, CI and headless runner alike. Nothing is installed at run time, so an air-gapped box stays air-gapped, and `DUCKLE_PYTHON_BIN` still overrides everything |
| **Batch inference that survives a rate limit** | `xf.ai.llm`, `xf.ai.classify` and `xf.ai.embed` take *Parallel requests* and *Retries on rate limit*. A 429 or 5xx is now retried per request, honouring `Retry-After`, instead of failing the stage: before this, one rate limit at row 400,000 threw away the 399,999 rows already paid for, because the only retry in the engine re-runs a whole stage from row 0. Requests run up to *Parallel requests* in flight and results are written back by index, so the output row order is still the input row order. Both default to today's behaviour (1 in flight, 3 retries). `xf.ai.llm` also finally sends *Max tokens*, a field the panel has offered since v0.5.4 while the request never carried it |
| **Blocking for entity resolution** | Every fuzzy match compares pairs, and comparing all of them grows with the product of the row counts, so linking 100k records against 100k is 10 billion comparisons. `qa.block` proposes only the pairs worth comparing: named rules of columns that must be equal (same postcode, same surname initial), each one pass, a pair caught by several rules still emitted once. One input dedupes within a table, the lookup port links two. It emits `id_a`, `id_b`, `blocking_rule` and `a_<col>`/`b_<col>` for carried columns, which is exactly what `qa.matchgroup` reads by default, so blocking, comparison with `xf.addcol`, banding with `ctl.switch` and clustering chain up out of components that already exist |
| **One REST node per parent row** | Real APIs are rarely one endpoint: `/companies` gives you ids, and the data you want is at `/companies/{id}/officers`. Give `src.rest` a *URL per upstream row* and wire a parent into its input, and it makes one request per row, substituting `{column}` from that row, unioning every result into its one output table. Its headers, its token and a JSON body take `{column}` too, so a key can differ from row to row: a header gets the value as it stands, and a JSON body gets it escaped for the string it lands in, or as a JSON value outside one. The shared connection, the single OAuth mint, the auth headers and all five pagination strategies are reused per request rather than re-done. *Carry upstream column* stamps the parent's key onto each child row so the two can be joined back together, and chaining three nodes main-to-main gives three real relations rather than one opaque loop. Unwired, the node is the plain source it has always been |
| **Runs that outlive the request** | A backfill can run for hours, and a synchronous HTTP call is the wrong place to keep it: clients, proxies and load balancers all time out while the pipeline is still legitimately working. `POST /api/run/async` answers `202` with a `runId` straight away; `GET /api/run/status?runId=` reports `queued`, `running` or `finished` with the pipeline's own status; `DELETE /api/run?runId=` cancels, which is polled at every stage boundary and kills the active DuckDB child so even a long query stops promptly. Every run record now carries the id it was accepted under, so a console that restarted mid-run can still answer for it. `POST /api/run` is unchanged for anything that wants to wait |
| **HTML as a source** | A great deal of public data is published only as HTML: registries, filing pages, results tables. `src.html` reads a local file or an http(s) URL and turns it into rows by CSS selector. Name a column per sub-selector (`a@href` reads an attribute), or leave the columns empty and let a table be a table: the `th` cells name the columns and each `tr` is a row. Parsed with a tolerant HTML parser, so the unclosed tags and unquoted attributes real pages carry - and that the strict XML reader rejects outright - are fine. A selector that does not parse fails the run naming it, rather than quietly producing a table of nulls |
| **HTTP transport, set once** | Proxies, timeouts and a User-Agent are transport, not credentials, and every HTTP-backed component wants the same ones. A saved **HTTP transport** connection carries a proxy, a read timeout, a connect timeout, a User-Agent, a request pace and cookie keeping, and `src.rest` and `src.html` reference it alongside their auth connection, so a corporate proxy or an API's rate limit is one edit rather than one per node. What a node sets itself still wins. Every HTTP source waits out a 429 or a 503 as the server asks (`Retry-After`) and sends the request again, up to five times; any other error is never sent twice, since the server may have acted on it. **Max requests per second** spaces a node's requests across its pages and its parallel requests, and **Keep cookies** sends back the cookies the server sets, for that node's run only. Every request in the engine also now has deadlines: a connect timeout of 30s and a read timeout of 300s, both overridable with `DUCKLE_HTTP_CONNECT_TIMEOUT` and `DUCKLE_HTTP_READ_TIMEOUT`. They are per-read, not per-transfer, so streaming a large file is unaffected while a dead socket can no longer park a stage indefinitely - which matters more now that AI stages keep several requests in flight |
| **Server-sent events** | An endpoint that answers with `text/event-stream` - a JSON-RPC or MCP-style API, or a feed of records - is read by `src.rest` as events: each event's `data:` lines are one JSON document, and **Response path** is walked in each, so a feed gives a row per event and a JSON-RPC call gives the event that carries its `result`. A response the server labels `text/event-stream` is read this way without being asked; **Response format: Server-sent events** reads a server that labels it otherwise. An event whose data is not JSON (such as `[DONE]`) fails the run and names the event rather than being dropped. The response has to end: a stream that stays open for ever is a streaming source, not a request |
| **PDF pages as rows** | A great deal of data engineering starts from documents, not tables: filings, annual accounts, invoices, regulatory publications. `src.pdf` gives one row per page - `document_id`, `page_number`, `text`, `has_text_layer`, `width`, `height` and the document's own metadata - from a file or a whole folder, using the text layer the PDF already carries. `document_id` is the same value `src.artifact` puts in `uri`, so a file listing and its pages join without translation. **Wire an artifact relation into it** and the documents are whatever those rows name rather than a configured path, so `src.changed -> Copy Artifact -> PDF pages` is one pipeline: each page carries `document_uri` and the `source_sha256` carried from the row, which is what makes the raw bytes and the parsed rows the same provenance chain. A remote document is fetched to a temporary file because a PDF reader seeks - its cross-reference table is at the end - one document at a time, removed as soon as it has been parsed, so the bound is one document rather than the corpus. With nothing wired in it reads its path exactly as before. There is no OCR, deliberately: rasterising a scanned page needs a native rendering engine and per-language trained data, which would end the self-contained cross-OS build. A scanned page arrives with `has_text_layer` false instead, which is what lets you filter those pages out and route them to whatever OCR you already run |
| **Model cards, not a model store** | Once a pipeline can train a model it needs to answer which model produced this output, and where it lives. `snk.model` records a card - the artifact URI your training script wrote, plus whatever metrics, framework and hashes it reported - to `<folder>/<name>/<version>.json`, with a `latest.json` pointer beside it; `src.model` reads one back as a row, addressed as `name@version` or `name@latest`. The engine never touches the model bytes and never loads a model: the row carries the URI and your Python stage does the rest. What it does add is the part a convention cannot - the card is written only if the whole run succeeded, so a training pipeline that fails afterwards never registers a model and a failed retrain never moves the pointer off the model that still works |
| **Kafka security that is actually applied** | The Kafka form has offered a security protocol, a SASL mechanism, a username and a password since the connector shipped, and the engine read none of them: a node configured for SASL_SSL connected in plaintext, unauthenticated, and said nothing about it. All four are now honoured - TLS reuses the same merged OS-plus-bundled trust store every other connection uses, and PLAIN, SCRAM-SHA-256 and SCRAM-SHA-512 are supported. A mechanism outside that set fails the run naming what is available, rather than quietly downgrading to an unauthenticated connection. *Consumer group* has been removed: the Kafka client Duckle uses implements no consumer groups, so it could never have done anything - use *Resume where the last run stopped* instead, which is the job it looked like it was doing |
| **Kafka that resumes** | Tick *Resume where the last run stopped* on a Kafka source and it remembers the offset it reached, carrying on from there next run. That is what turns a schedule into a stream: without it, *Earliest* re-reads the whole backlog every run and *Latest* skips everything that arrived in between, so repeated runs could never be stitched together. The position is written only when the **whole run succeeded**, so a failure after the read re-delivers those records rather than losing them - at-least-once, deliberately, since the alternative is committing an offset for rows no sink ever wrote. A saved position records the topic and partition it belongs to and is ignored if either changes |
| **Response provenance** | Tick *Add response metadata* on a REST source and every row carries `_http_url` (the exact URL fetched, per page), `_http_status` and `_fetched_at`, so you can tell whether a result changed because the source changed or because the parser did |
| **Reuse a stage's output** | Tick *Reuse this stage's output* on an expensive deterministic stage and it writes its rows once, then reads them back while its SQL, everything above it, and the size/modified time of any local file it reads are unchanged. Off by default and per stage: a cache that guesses when it is still valid serves stale rows silently. `rm -r .duckle/duckle_cache` clears it |
| **Pipeline tests** | The **Tests** tab of the editor, in the desktop app and the web editor alike, writes test cases for the open pipeline: which node to check, what each source reads (the real source, text you write, or generated dummy data shaped from the source's columns), and what must come out. Right-click a node and choose **Create test** to start from it. Cases are saved to `tests/<pipeline>.test.json`, the file `duckle test` runs in CI, through the same harness, so the two cannot disagree. A source in a case can be `{"generate": {"rowCount": 1000, "columns": [...]}}` for generated rows, `--case <name>` runs one case, and `--workspace <dir>` names the workspace when the pipelines live in a folder of their own. `duckle test` runs a pipeline against a fixed input and asserts the rows out of one node. `validate` catches what will not compile; this catches a transform that compiles and computes the wrong thing. The node's WHOLE output is compared, not a sample of it. Comparison is strict: `5` and `"5"` are different, and so are `null`, a missing field and `""` - a case can opt back into text with `"compareAs": "text"`. An expectation can also assert column TYPES with `"schema": {"day": "DATE", "n": "BIGINT"}` - a rendered-value comparison cannot see DATE becoming VARCHAR or BIGINT becoming DECIMAL, since both render identically, and precision is not compared. A type name it does not recognise fails the case rather than quietly meaning VARCHAR. Spell out the precision - `"DECIMAL(18,2)"` - and precision is compared too, because `DECIMAL(18,3)` becoming `DECIMAL(10,2)` rounds and eventually overflows while still reading as the same broad type; a bare `"DECIMAL"` still means the family. SQL without an ORDER BY has no guaranteed order, so `"orderBy": ["id"]` sorts both sides before comparing and `"unordered": true` compares as a bag - neither is on by default, so a case asserting the pipeline own ORDER BY still does. Beyond rows, an expectation takes `rowCount`, `unique`, `notNull`, `tolerance` for float noise, and `sql` for anything else (`SELECT max(amt) < 100 FROM {rows}`) - and with one of those present it need not list rows at all. A source that reads no file (S3 behind a connection, REST, DuckLake) is replaced by a reader for the fixture, so a pipeline can be tested without production credentials. `--json` for CI and agents, and the MCP server exposes the same thing as `run_tests` so a coding agent can run the suite without shell access. Exit 1 on a failed assertion. `--update-golden` rewrites each case's `rows` with what the node actually produced, typed, so a deliberate change is recorded by reviewing a diff rather than retyping rows; it is the only way `test` ever writes, it touches only cases that list rows and leaves every other key in place, and a case whose run fails keeps what it had and still fails |
| **Run to a node** | `duckle-runner --target <node>` stops at that node and prints its rows; the MCP `run_pipeline` tool takes the same `target`. Nothing downstream runs, so no sink past it writes - the run-from-here the desktop preview uses, for checking one step without executing the rest |
| **Run logs** | Every run writes component-level NDJSON to `<workspace>/logs/<pipeline name>/runtime.log` (start/finish per stage, row counts, durations, `ctl.log` / `ctl.warn` / `ctl.die` messages). Tail it straight into Splunk or Dynatrace. |
| **Schedules** | Cron, fixed-interval, and file-watch triggers, driven by an in-process scheduler. |
| **Context variables** | Per-environment variables; bind any field to one via a Manual / Context dropdown, or reference `${var}` inline. Resolved at run time. |
| **Workspace-relative paths** | Built-in `${workspace}` (alias `${projectroot}`) resolves to the active workspace root, so source / sink paths can be written relative to it and a workspace folder stays portable when copied or moved. No context needed; works in the canvas, schema autodetect, and headless runs. |
| **Run-time path placeholders** | Built-in `${date}`, `${time}`, `${datetime}`, `${timestamp}`, and `${now}` (UTC) stamp the current run time into any path. They resolve fresh on every run (canvas, schedule, headless runner, built bundle), and a sink's parent folder is created automatically, so a path like `${workspace}/exports/${date}/orders.parquet` lands in a new dated folder each day. No context needed. |
| **Cloud credentials** | Saved S3 / GCS / Azure connections become DuckDB SECRETs; cloud reads / writes go through `httpfs`. S3-compatible endpoints (MinIO / R2 / B2) supported via `ENDPOINT` + `URL_STYLE`. |
| **Workspace** | Pipelines, connections, contexts, documents, and routines persist as plain JSON and Markdown files in a folder you choose. |

---

## Clean data before it reaches your AI

Models inherit the quality of their inputs. RAG indexes, embedding stores, and training sets quietly accumulate duplicates, nulls, malformed rows, mixed encodings, and inconsistent schemas. Duckle is built to scrub that data before it lands in a vector store:

- **Deduplicate** with exact Distinct, Uniqueness, and **Fuzzy Deduplicate** (Jaro-Winkler / Levenshtein); use **Record Match** to find near-duplicate pairs with a similarity score
- **Semantic dedupe** with `xf.ai.dedupe` over a precomputed embedding column
- **Profile + describe** every column up front (Column Profile, Describe, Histogram) so issues surface before they reach a model
- **Validate and filter** malformed, empty, or out-of-range records and route failures to a reject port
- **Normalize** types, encodings, casing, and null handling across messy sources (Standardize, Cast, regex / string transforms)
- **Redact PII** (emails, phones, SSNs, credit cards) via `xf.ai.pii` before embedding
- **Chunk + embed** long text via `xf.ai.chunk` -> `xf.ai.embed` for RAG indexing
- **Classify** rows with an LLM (`xf.ai.classify` constrains the model to one of N user-supplied categories)
- **Retrieve with both halves of hybrid search**, locally, no model API required: **Vector Similarity Search** (cosine / L2 / inner product) and **Full-Text Search** (BM25)
- **Land it in your store** - pgvector ships, and **Pinecone**, **Qdrant**, **Weaviate**, **Milvus** all have working sinks that POST batches through each vendor's HTTP API

---

## Engines

Duckle ships a thin shell and installs its engines on first launch. When a
release pins a newer DuckDB, the desktop upgrades it before it opens; a DuckDB
you chose through `DUCKLE_DUCKDB_BIN` is left as it is.

| Engine | Role | Status |
|---|---|---|
| **DuckDB** | Default execution engine: analytics, file formats, cloud reads, SQL pushdown. Tracking **v2.0.1** (LTS, latest stable). A lock-free single-SELECT read (`Engine::query`) powers dives. | Working |
| **Duckie AI Assistant** | Local chat assistant via **llama.cpp** + **Qwen 2.5 Coder 1.5B GGUF**. Downloads ~1.1 GB and needs no network once installed, or point it at your own OpenAI-compatible endpoint and skip the download entirely. Managed as a `llama-server` subprocess exposing an OpenAI-compatible API on `127.0.0.1`. | Installable |
| **SlothDB** | Alternate embedded analytical engine ([SouravRoy-ETL/slothdb](https://github.com/SouravRoy-ETL/slothdb)), installed the same way and selectable per pipeline. | Installable |
| **Native** | In-process Rust streaming / incremental engine. | Planned |

### First-launch extension pre-fetch

When the installer downloads the DuckDB CLI it also pre-fetches the extensions Duckle uses, with per-extension progress, so the first time you touch a Postgres source or an Iceberg table there is no surprise network hop mid-pipeline:

`httpfs` (S3 / GCS / HTTP), `azure` (Azure Blob native), `sqlite`, `postgres`, `mysql`, `excel`, `iceberg`, `delta`, `ducklake`, `vss`, `fts`.

### Pinned downloads, and installing offline

Everything the installer downloads to run is pinned to a SHA-256 by its exact URL: the DuckDB CLI for each platform, SlothDB, llama.cpp, uv, dbt Fusion and every Duckie model. A download that does not match its pin is deleted and refused, and so is one with no pin at all. A test walks every URL each supported platform can request, so a version bump without its checksums fails in CI rather than on your machine. Each URL names a fixed version or revision (uv 0.13.8, dbt Fusion v2.0.11, a Hugging Face commit per model), since a checksum against `latest` would only turn a swapped file into a failed install.

For a machine with no internet, put the files in a folder and point `DUCKLE_ARTIFACT_DIR` at it. Each is found by the name it is published under, checked against the same pin, and nothing is fetched. `DUCKLE_OFFLINE=1` forbids downloads outright, including the extension pre-fetch above: an install that needs a file the folder does not have says which one, and where it is published.

### GPU acceleration (NVIDIA Sirius)

DuckDB 2.0.1 ships Sirius, the GPU engine NVIDIA builds for DuckDB, as a core extension. With GPU acceleration on, every DuckDB process a run starts loads it, and Sirius runs the queries it supports on the GPU and leaves the rest on DuckDB's CPU engine.

| | |
|---|---|
| **Where** | Linux on x86-64 or arm64 (glibc) with a Turing or newer NVIDIA GPU and a driver for CUDA 12.8 or newer. DuckDB builds no Sirius for Windows, macOS or musl, so runs there use the CPU, and Settings says why. |
| **Setting** | **Auto** (the default) loads Sirius wherever it starts; **On** fails a run that cannot use the GPU; **Off** never loads it. On the desktop it is in Settings, Power mode; for the runner `--gpu auto\|on\|off`; for MCP, `run_pipeline`'s `gpu`; everywhere, `DUCKLE_GPU`. The web editor does not offer it, and `duckle-runner web` starts with it off. |
| **First use** | Before a process's first run on a machine with an NVIDIA driver, Duckle checks once that Sirius starts, which downloads its GPU backend the first time: about 0.7 GB for a CUDA 13 driver, 1.2 GB for CUDA 12. Where it cannot start, runs use the CPU (under On they fail) and the run log says why. `DUCKLE_OFFLINE=1` or a network policy stops the download, so install the backend beforehand on such a machine: `duckle-runner gpu` makes the check, downloads what it needs, and prints what it found. |
| **Cost** | Loading Sirius adds about 1.2 s to each DuckDB process that loads it (0.04 s without), measured on an RTX 4050 Laptop. A run that executes stage by stage pays it once per stage. |
| **Memory** | Sirius claims most of the GPU when it starts, so one run at a time has it, machine-wide: a run that starts while another has it uses the CPU, or under On fails saying so. Duckle gives Sirius a config of its own with fixed sizes, 80% of the GPU's memory and a quarter of RAM for pinned buffers, because Sirius sizes its defaults from the NUMA node and does not start at all on WSL2 and many VMs and containers. A `sirius.yaml` of your own (`SIRIUS_CONFIG_FILE`, the working folder, or `~/.sirius/`) replaces it. |
| **Containers** | Start the container with the GPU (`--gpus all`) and allow `io_uring`, which Sirius needs and Docker's default seccomp profile blocks (`io_uring_setup`, `io_uring_enter`, `io_uring_register`). |

**Today Sirius runs nothing on the GPU through the DuckDB CLI.** Measured with DuckDB 2.0.1 and the Sirius backend DuckDB distributes for it (RTX 4050 Laptop, CUDA 13.1): it starts, but declines every scan, of DuckDB tables and Parquet alike ("Table function 'seq_scan' is not supported in Sirius (unverified callbacks, overload or bind data)"), so each query falls back to the CPU and a run pays only the start-up cost. Sirius checks DuckDB's scan functions against the symbols of the program it is loaded into, and its fix for the official CLI ([sirius-db/sirius#2174](https://github.com/sirius-db/sirius/issues/2174)) does not yet cover the 2.0.1 CLI Duckle runs. Duckle's check includes a trial query that has to run on the GPU, and the run log and Settings report its refusal, so they show the day an update fixes it. Until then, Off skips the start-up cost.

### Moving to DuckDB 2.0

Duckle pins DuckDB 2.0.1 (LTS). Most of what changes is invisible, but these you may notice, each measured against 1.5.5:

| What | On DuckDB 2.0 |
|---|---|
| A `.duckdb` file Duckle creates | Unchanged: still written in the 1.5 storage format, so DuckDB 1.5 and newer open it. DuckDB 2.0 on its own writes a format no 1.x can open; Duckle starts the CLI at storage version 1.5. A file that already exists keeps its format. |
| A **DuckLake** whose catalog is a DuckDB file | The first write upgrades the catalog file, and DuckDB 1.x can no longer attach the lake. Reading it changes nothing. A catalog in PostgreSQL, SQLite or MySQL is not a DuckDB file, so this does not apply to it. Moving the catalog to DuckLake 1.1 stays opt-in: add `AUTOMATIC_MIGRATION` = `true` under Catalog parameters. |
| The **merge** write mode | Two input rows for one key are refused, and the error names the key ("more than one input row has the key id=1"), whether or not that key is already in the table. Duckle checks this itself: DuckDB 1.5 kept the first row silently, 2.0.0 refused only a key already in the table, and 2.0.1 refuses neither, so which row's values land is not defined. A NULL in a key matches the same NULL in the table, so two input rows with the same NULL key are refused like any other pair. Deduplicate before the sink. |
| A **Quack** server still on DuckDB 1.5 | Not reachable: the protocol changed in both directions (a 2.0 client gets HTTP 500 from a 1.5 server, and a 1.5 client cannot read a 2.0 server's reply). Upgrade the server along with Duckle. Against a 2.0 server, reading, writing and token checks work as before. |
| A **PostgreSQL** server that does not answer | The extension tries to connect twice before it gives up, so a failure takes two connect timeouts. |
| An **Intel Mac** | DuckDB 2.0 builds no community extensions for Intel Macs, where 1.5.5 did. The SQL Server sink's Bulk write loads one (`mssql`), so on an Intel Mac untick Bulk write, which writes through Duckle's own SQL Server driver instead; a SQL node's `loadExtensions` cannot name one there either. Every core extension is still published for it. |
| **Your own SQL** (SQL nodes, custom SQL) | `x -> x + 1` lambdas are refused: write `lambda x: x + 1`. `~` and `!~` match anywhere in the string; use `regexp_full_match` for a whole-string match. `//` and `%` by zero raise an error. An untyped `NULL` column keeps the `"NULL"` type. A `NEAREST` join in a SQL node needs Materialize set to Memory (or another option that reads once): Duckle keeps its run database in the 1.5 format, where DuckDB 2.0 cannot store one as a view (the Nearest Join node does this itself). On 2.0.1, a `MERGE` or `UPDATE ... FROM` whose target row matches several source rows runs again where 2.0.0 refused the `MERGE`, and which source row's values land is not defined: deduplicate the source. |

The CLI's new "agent mode", which changes its output when an AI agent runs it, is turned off for Duckle's own runs, so nothing changes when Duckle itself runs under one.

`spatial` is lazy-loaded (~50 MB GDAL bundle) - it installs on first use of a geospatial source/sink to keep the initial download small.

---

## How to use Duckle

A wider tour of the workflow.

| Step | What you do | Where to look |
|---|---|---|
| **1. Sources** | Drag a source, point it at a file / DB / cloud URL / SaaS endpoint. Click **Autodetect schema** to read columns + a sample. | [Sources reference](#sources) |
| **2. Transforms** | Wire transforms to source output ports. Configure in the Properties panel. **Preview** tab shows live rows; **Plan** tab shows generated SQL. | [Transforms reference](#transforms) |
| **3. Data quality** | Drop in a validator (Not-Null, Range, Regex, Uniqueness). Passing rows continue on the main port; failures route to the **reject** port. | [Data quality reference](#data-quality) |
| **4. Sinks** | Finish with a sink (file, DB, cloud, vector DB, message bus, email). Set write mode (overwrite, append, truncate, upsert). | [Sinks reference](#sinks) |
| **5. Run** | Press **Run** to execute on DuckDB. Nodes light up stage by stage; **Output** + **Console** show row counts, timing, errors. Stop button kills mid-run. | [Run feedback](#orchestration-and-workspace) |
| **6. Ask Duckie** | For anything you can describe in English, the AI assistant can sketch a pipeline. Iterate by editing the graph or asking follow-ups. | [Meet Duckie](#meet-duckie---the-local-ai-pipeline-assistant) |
| **7. Reuse** | Save Connections, Context variables, and SQL Routines in the workspace; reference `${context.var}` in any field. Everything persists as plain files. | [Workspace and Git flow](#workspace-and-git-flow) |
| **8. Schedule** | Attach a cron, interval, or file-watch trigger to run a pipeline automatically. | [Schedules and triggers](#schedules-and-triggers) |

---

## Recipes and examples

Ready-to-adapt patterns. Each one is a few nodes you wire on the canvas (or ask Duckie to sketch).

### CSV cleanup

> "Read orders.csv, drop nulls, deduplicate by order_id, write to orders_clean.parquet"

```
src.csv -> qa.not_null -> qa.uniqueness -> snk.parquet
```

Set `qa.not_null` to the columns that must be present; set `qa.uniqueness` to `order_id`. Rejected rows go to a `snk.csv` on the `reject` port for inspection.

### Postgres -> Snowflake nightly load

> "Read all rows from Postgres `events`, upsert into Snowflake table `analytics.events` on `event_id`"

```
src.postgres -> snk.snowflake (mode=upsert, conflict=event_id)
```

Attach a `ctl.schedule` with cron `0 2 * * *` to run nightly at 02:00.

### S3 -> partitioned Parquet

> "Read all .json.gz files in `s3://logs/2026/*/*.json.gz`, parse, write Hive-partitioned by `event_date`"

```
src.s3 (glob, autodetect json.gz)
  -> xf.derive (event_date = CAST(ts AS DATE))
  -> snk.parquet (path=out/, partitionBy=event_date, mode=overwrite_or_ignore)
```

### RAG ingestion

> "Chunk our docs, embed with OpenAI, dedupe near-identicals, store in pgvector"

```
src.s3 (markdown files)
  -> xf.ai.chunk (chunkSize=1500, overlap=150)
  -> xf.ai.pii (redact)
  -> xf.ai.embed (model=text-embedding-3-small, baseUrl=https://api.openai.com)
  -> xf.ai.dedupe (threshold=0.95)
  -> snk.pgvector (table=docs)
```

### Slack channel digest

> "Pull yesterday's Slack messages from #support, classify by sentiment, email a summary"

```
src.slack (channels.history with oldest=yesterday)
  -> xf.ai.classify (categories=positive,negative,neutral)
  -> xf.aggregate (group by sentiment, count)
  -> snk.email (to=oncall@..., subject=Daily Support Digest)
```

### Webhook -> S3 archive

> "Receive 100 webhooks, archive each one as JSON in S3"

```
src.webhook (port=8080, maxRequests=100, timeoutMs=300000)
  -> snk.s3 (path=s3://archive/events/, format=jsonl, partitionBy=event_date)
```

### Git commit-log analytics

> "Build a dashboard of who's been committing what in the last 30 days"

```
src.git (mode=log, maxRows=10000)
  -> xf.filter (date > current_date - INTERVAL '30 days')
  -> xf.aggregate (group by author_email, count)
  -> snk.csv (path=author-stats.csv)
```

More examples live in [`samples/`](samples) - drop the pipeline files into a workspace and open them. Runnable example workspaces exercised in CI live in [`examples/`](examples) - `starter-workspace` covers the basics (its input data is generated by `gen_samples.sql`, not committed), `flow-control` covers the `ctl.*` components against the committed `data/orders.csv`, and `use-cases` runs the use cases from [duckle.org/use-cases](https://duckle.org/use-cases.html): four systems joined in one visual Map, a change feed mirrored with upserts and deletes and checked by a quality gate, a million-row rollup, and a paged REST API to Parquet, with `duckle test` cases for the change feed.

---

## Git integration (GitHub + GitLab)

> Push, pull, branch, and watch CI from inside Duckle. No terminal required.

Click the **Git icon** in the topbar to open the workspace Git panel. Built-in integration with GitHub and GitLab, on the system `git` CLI (no FFI, no embedded git library):

| Feature | What it does |
|---|---|
| **Status snapshot** | Current branch, ahead/behind counts, list of modified / staged / untracked / conflicted files |
| **Stage all + commit** | One-click `git add -A && git commit -m "..."` with your message |
| **Push / Pull** | `git push` and `git pull --ff-only` against `origin`. The button stays disabled when there's nothing to push |
| **Branch list, switch, create** | Lists local branches; click to switch; create new branches inline |
| **Remote URL config** | Add or change `origin` URL from inside the panel - auto-detects GitHub vs GitLab from the host |
| **PAT-prompt fallback** | First tries `git push` using your system credential helper (GitHub CLI, osxkeychain, manager-core). On a 401, prompts for a Personal Access Token, saves it AES-encrypted in `<workspace>/.duckle/secrets/git.json` (auto-gitignored), retries with the token injected into the HTTPS URL |
| **CI build badge in topbar** | Polls GitHub Actions or GitLab CI every 30 s for the latest pipeline on your current branch. Shows green / red / yellow / gray. Click to open the build in your browser |

**Workflow.** Workspaces are plain folders (see [Workspace and Git flow](#workspace-and-git-flow)) - any standard Git workflow works:

```
Create / clone -> open in Duckle -> edit pipelines -> commit + push -> 
PR / MR -> CI runs your pipeline tests -> merge -> pull
```

You can do the entire push / pull / merge loop without leaving Duckle. Heavy operations (interactive rebase, conflict resolution, log archaeology) still live in your terminal or external Git tool - the panel is designed for the everyday flow, not as a full Git replacement.

**Provider detection.** The remote URL host determines which CI API the badge polls:

| Provider | CI source | API |
|---|---|---|
| `github.com` | GitHub Actions | `GET /repos/{owner}/{repo}/actions/runs` |
| `gitlab.com` or self-hosted GitLab | GitLab CI | `GET /api/v4/projects/{id}/pipelines` |
| Other / bitbucket | (no CI badge for now) | - |

The badge uses the same PAT you saved for pushes - no separate auth step.

---

## Workspace and Git flow

A workspace is a folder you pick on first launch. Everything you build lives there as plain text:

```
my-workspace/
  pipelines/
    orders_etl.pipeline.json     # the node graph
    nightly_load.pipeline.json
  connections/
    prod-postgres.connection.json # saved DB credentials (encrypted)
    snowflake-analytics.connection.json
  contexts/
    dev.context.json              # variables for dev environment
    prod.context.json
  routines/
    cleanse-addresses.sql         # reusable SQL snippets
  documents/
    runbook.md                    # plain-Markdown docs
  schedules.json                  # all scheduled runs in this workspace
  run-history/
    orders_etl/                   # one folder per pipeline
      2026-05-25T14-30-00.json    # one file per run
```

**Git-friendly by design.** Every file is human-readable JSON or Markdown. Standard workflows work:

```bash
git init my-workspace && cd my-workspace
git add . && git commit -m "Initial pipelines"

# Pull a teammate's update
git pull --rebase

# Push your changes
git push

# Branch for a risky migration
git checkout -b feature/upsert-mode
# ...edit pipelines in Duckle...
git diff       # readable JSON diffs
git push -u origin feature/upsert-mode
# open PR / MR
```

**Sensitive values** in connections get encrypted with a workspace-local key (`workspace/.duckle/keys/`). Don't commit that file - add `**/.duckle/keys/` to `.gitignore`. The connection JSON files themselves only hold the ciphertext, which is safe.

---

## MCP server (connect Claude or any LLM to Duckle)

<p align="center"><img src="docs/assets/mcp-claude-banner.svg" alt="Connect Duckle to Claude via MCP" width="92%"/></p>

Duckle ships its own [Model Context Protocol](https://modelcontextprotocol.io)
server, so Claude (or any MCP client - Claude Desktop, Claude Code, Cursor, or
any other LLM agent) can drive Duckle directly: browse the full component catalog
and per-component property schemas, **generate a pipeline straight into a working
directory you choose**, validate it (compile without running), run it headlessly,
read existing pipelines and their run logs, build a standalone artifact, and
manage saved connections.

### Connect with nothing installed

If you have [uv](https://docs.astral.sh/uv/), one line connects any MCP client. Nothing is installed, no engine to configure: uv fetches the package and the DuckDB engine into a throwaway environment and the server finds it there.

```sh
claude mcp add duckle -- uvx duckle mcp
```

For Claude Desktop, Cursor, or any other client, the same thing as config:

```json
{ "mcpServers": { "duckle": { "command": "uvx", "args": ["duckle", "mcp"] } } }
```

`uvx duckle mcp` works because the package and the command are both named `duckle`, so there is no `--from` to remember. If you would rather install it, `pip install duckle` puts `duckle` on PATH and the same `duckle mcp` command applies.

For **GitHub Copilot** in VS Code: [![Install in VS Code](https://img.shields.io/badge/VS_Code-Install_Server-0098FF?style=flat-square&logo=visualstudiocode&logoColor=white)](https://insiders.vscode.dev/redirect/mcp/install?name=duckle&config=%7B%22command%22%3A%22uvx%22%2C%22args%22%3A%5B%22duckle%22%2C%22mcp%22%5D%7D) In Copilot CLI, `copilot mcp add duckle -- uvx duckle mcp`. The [MCP guide](docs/current/mcp.md#github-copilot) also sets it up for the Copilot cloud agent, Visual Studio and JetBrains.

A workspace the desktop app creates, and a folder `uvx duckle quickstart` makes, carries a `.mcp.json` naming Duckle's server, so Copilot in VS Code, Copilot CLI and Claude Code opened there find it with nothing to set up. A `.mcp.json` already in the folder is never replaced.

Then ask the agent something like *"use duckle to list the available components"*. It can discover a real connector rather than guess one, compile-check a pipeline with `validate_pipeline` **before anything executes**, run it, and hand back column-level lineage. What it produces is the same JSON the canvas opens, so you can see what it built.

### Connect in one click

The MCP server is also **bundled inside the app** - there is nothing extra to install.
In the designer, click **Connect to Claude** in the top bar to open the connector
popup, then pick your client:

- **Connect to Claude Code** - registers the `duckle` server for you (runs
  `claude mcp add` under the hood).
- **Add to Claude Desktop** / **Add to Cursor** - writes the `duckle` entry into
  that client's config, with the resolved engine paths filled in (both the
  Microsoft Store / MSIX and standalone Claude Desktop layouts are handled).
- Or copy the command / config for any other MCP client.

Restart the AI client, then try *"Use duckle to list the available components"*
to confirm the connection.

### Connect a remote agent over HTTPS

Microsoft Copilot Studio, Microsoft 365 Copilot and other agents that call a URL, rather than start a process, can use the same tools from a Duckle server: `duckle-runner serve` and `duckle-runner web` (the Docker image) answer MCP at `/api/mcp`. The agent signs in with a console API key, and each tool needs the role its console counterpart needs: a `viewer` key reads, an `operator` key also runs saved pipelines, and landing pipeline code takes what deploying one takes: `admin`, in the web editor as on the console. Paths stay inside the server's workspace, and the server picks the DuckDB binary. Setup, with the Copilot Studio and Microsoft 365 steps, is in the [MCP guide](docs/current/mcp.md#over-https-copilot-studio-microsoft-365-copilot-and-other-remote-agents).

### Manual / headless

For a build-from-source or server setup, point any client at the `duckle-mcp`
binary directly. It speaks JSON-RPC over stdio and reuses the DuckDB engine
in-process (no GUI, no Node runtime).

```bash
cargo build -p duckle-mcp --release      # target/release/duckle-mcp
claude mcp add duckle -- /path/to/duckle-mcp
```

For Claude Desktop and other clients, add it to `mcpServers`:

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

Tools: `list_components`, `get_component_schema`, `list_workspace_files`,
`inspect_source`, `create_pipeline`,
`validate_pipeline`, `run_pipeline`, `list_pipelines`, `read_pipeline`,
`read_run_logs`, `build_pipeline`, `list_connections`, `create_connection`, `backfill_list`, `backfill_set`, `backfill_clear`.
`run_pipeline` / `build_pipeline` need a DuckDB binary (`DUCKLE_DUCKDB_BIN`);
`build_pipeline` also needs `duckle-runner` (`DUCKLE_RUNNER_BIN`). Full guide:
[docs/current/mcp.md](docs/current/mcp.md).

---

## Connection management

Saved connections become DuckDB secrets at runtime so credentials never leak into the pipeline JSON.

| Type | Stored fields | Used by |
|---|---|---|
| **PostgreSQL / MySQL / etc.** | host, port, user, password, database, ssl mode | `src.postgres`, `snk.postgres`, ... |
| **Snowflake** | account, user, role, warehouse, PAT or JWT private key | `src.snowflake`, `snk.snowflake` |
| **S3 / GCS / Azure** | access key, secret, region (or service-account JSON) | All cloud sources/sinks via `httpfs` |
| **MotherDuck / Databricks / BigQuery** | token, workspace URL | Respective sources/sinks |
| **Generic REST / SaaS** | base URL, headers, auth scheme (Bearer / Basic) and token | All REST aliases |

Connections live in `workspace/connections/` as JSON. The token/password field is encrypted with the workspace key; the rest is plain text.

To use a connection in a pipeline, the Properties panel of any compatible source/sink shows a **Connection** dropdown - pick one and the fields auto-fill. The list is filtered to connections of a matching kind, so a REST connection is not offered on a JDBC node.

A **REST** connection is the exception to auto-fill, because it exists to be shared by many nodes that each send a different request: put the vendor's headers and token on the connection once, and rotating a key is a single edit. Headers are merged per key at run time, and the node wins on a key it sets itself; the node's own `url` and request body are never overwritten. A node with no URL of its own inherits the connection's.

### Test connection

**Test connection** in the connection editor connects with the settings on screen, saved or not, and says whether they work and what they can see: the tables and views a database login can read, or the objects at the top of an S3 bucket (MinIO, R2 and B2 included). It runs what a node using the connection runs - the same merge onto the node, the same `${ENV:...}` and `${VAULT:...}` resolution, the same reader or driver - so a connection that passes is one a run can use. A login that may connect but not read the catalog still tests as connected, and says the list could not be read. A wrong password fails with the server's reason, with the password blanked out of it; a host that never answers gives up after 10 seconds unless the connection sets its own connect timeout. A REST connection is tested by requesting its base URL with the headers and auth a node sends, a token minted from its client credentials included: 401 or 403 means the credentials were refused and a 5xx is the server failing, while any other answer, a 404 included, reached a server that let the request in. Available for PostgreSQL, Redshift, MySQL, MariaDB, SQL Server, S3 and REST; other kinds show the button disabled. In `duckle serve`'s web editor it needs the admin role, like every other connection command. A SQL Server connection can also carry **Encrypt connection** and **Trust server certificate**, so a server with a self-signed certificate works through its connection rather than through a setting on every node.

The **Copy SQL** / **Export SQL** output is display-only and never executed. Secret values (passwords, tokens, keys, connection strings) are replaced with named placeholders such as `${DUCKLE_PASSWORD}`, so the exported script stays valid and is safe to share - substitute the real value at run time. To emit the real credentials instead (so the script runs unchanged), set the environment variable `DUCKLE_EXPORT_INCLUDE_SECRETS=1`; the output then contains live secrets and should be handled accordingly.

### Browse tables

A database source's **Table** field has a **Browse** button next to it. It lists the tables and views the node's own connection can see, grouped by schema and filterable, and a click fills the table name and the source's schema field. The listing goes through the source the way a run does, a saved connection included, and the node's current table, SQL and pushdown are set aside, so a node already pointed at one table still lists them all. Refresh lists again after a schema change; up to 5,000 are shown. Available on PostgreSQL, CockroachDB, Redshift, pgvector, MySQL, MariaDB, MotherDuck, BigQuery, Quack, DuckLake, DuckDB files, SQLite, SQL Server and Azure Synapse. In `duckle serve`'s web editor it needs the admin role: it connects with whatever the node says now, saved or not, and running an edited node is an administrator's.

### Cloud storage with no key at all

The safest credential is the one that is not in the pipeline. On S3, MinIO, R2,
B2 and Azure Blob, set **Sign in with** to the environment and the run uses the
identity it already has where it runs:

- **S3 family:** an instance or container role, IRSA on Kubernetes, SSO, an AWS
  profile or `AWS_*` variables (DuckDB's AWS credential chain). A run with no
  identity stops before it reads anything, not with a 403 halfway through.
- **Azure Blob:** a managed or workload identity, an Azure CLI login or
  `AZURE_*` variables. Name the storage account; there is no key to give.

GCS stays on HMAC keys: DuckDB 2.0.0 has no Google credential chain.

The S3 path is tested live: the same node fails with no identity in the
environment and reads the object once one is there. The Azure path is checked
as far as the secret DuckDB accepts; signing in needs a real Azure identity.

---

## Context variables

Bind any field to a context variable that resolves at run time. Useful for `dev` vs `prod`, per-environment paths, secrets injected from CI, etc.

In a context file (`workspace/contexts/prod.context.json`):

```json
{
  "name": "prod",
  "vars": {
    "DB_HOST": "db.internal.acme.com",
    "S3_BUCKET": "acme-prod-data",
    "BATCH_SIZE": "10000"
  }
}
```

In the Properties panel of any node, switch a field from **Manual** to **Context** and pick `DB_HOST`. Or inline-reference one with `${DB_HOST}` in a string field.

Pick the active context from the topbar's **Context** dropdown. Switch contexts and re-run without editing the pipeline.

---

## Build from source

**Prerequisites**

- [Rust](https://rustup.rs/) (stable)
- [Node.js](https://nodejs.org/) 18+ and npm
- [`cargo-tauri`](https://tauri.app/) CLI: `cargo install tauri-cli --version "^2"`
- Platform webview dependencies per the [Tauri prerequisites](https://tauri.app/start/prerequisites/). WebView2 is preinstalled on Windows 10 and 11.

**Clone and install**

```bash
git clone https://github.com/slothflowlabs/duckle
cd duckle
npm --prefix frontend install
```

**Run in development** (hot-reloading frontend plus the native shell):

```bash
cargo tauri dev
```

**Build a release binary:**

```bash
# The --features custom-protocol flag is required: without it, tauri-codegen
# embeds the dev URL instead of the bundled frontend.
cargo build --release --manifest-path apps/desktop/Cargo.toml --features custom-protocol
```

Outputs land in `target/release/duckle` (or `duckle.exe`). The engine is not statically linked: DuckDB downloads at first launch, which is why the build is fast and the binary is tiny.

**Run the tests:**

```bash
cargo test                                                          # workspace unit + plan tests
DUCKLE_DUCKDB_BIN=/path/to/duckdb cargo test -p duckle-duckdb-engine # full integration suite
```

---

## Architecture

```
duckle/
  apps/desktop/         Tauri 2 shell: Tauri commands, engine installer, llama runtime, window
  frontend/             React 19 + Vite + TypeScript: the designer UI + chat panel
  crates/
    duckdb-engine/      Compiles the node graph to SQL and drives the DuckDB CLI
    slothdb-engine/     SlothDB adapter
    scheduler/          Cron / interval / file-watch triggers
    metadata/           Schema and type model
    plugin-sdk/         Connector / inspector traits
    connectors/         Source and sink connectors
    runtime, workflow-engine, transform-engine, stream-engine, execution-core
```

- The **frontend** (React with [@xyflow/react](https://reactflow.dev/)) is the visual designer; it talks to the Rust core over Tauri commands.
- **duckdb-engine** topologically sorts the graph, lowers each node into SQL, and executes by shelling out to the downloaded DuckDB CLI. Non-sink nodes materialize as tables so later stages can reference them; sinks become `COPY ... TO` statements; cancel kills the process. No statically linked database, so the binary stays small.
- **Duckie** is a `llama-server` subprocess on `127.0.0.1` exposing an OpenAI-compatible chat-completions API. The chat panel streams from it via SSE. The model is sandboxed: no fs, no net, no tools - it can only emit text.
- **Everything persists** to the workspace folder you choose, as plain JSON and Markdown files.

---

## Configuration

A few knobs you can set without touching code.

| Setting | Where | Effect |
|---|---|---|
| **Theme** | Topbar sun/moon toggle | Light / dark, persisted to `localStorage` |
| **Workspace** | Topbar workspace pill -> Switch | Change the folder Duckle reads/writes to |
| **Active engine** | Topbar engine selector | DuckDB (default) or SlothDB - per-pipeline |
| **Active context** | Topbar context dropdown | Switches which context variables resolve at run time |
| **AI Assistant baseURL** | `xf.ai.llm` / `xf.ai.embed` / `xf.ai.classify` props | Point at any OpenAI-compatible endpoint (default: Duckie's local llama-server) |
| **Per-stage retry** | Properties panel -> Advanced tab | Total attempts + linear-scaled backoff per stage |
| **Per-stage memory cap** | Properties panel -> Advanced tab | `SET memory_limit` applied just to that stage |
| **Per-stage materialize** | Properties panel -> Basic tab | `auto`, `view` (lazy), `memory` (read once, table in RAM), or `disk` (read once, streamed via a temp Parquet file for huge intermediates) |
| **DuckDB extensions** | Pre-fetched at install; lazy-loaded for `spatial` | See [First-launch extension pre-fetch](#first-launch-extension-pre-fetch) |
| **Env var `RUST_LOG`** | Before launching the binary | `RUST_LOG=debug duckle.exe` to see verbose engine logs |
| **Env var `DUCKLE_DUCKDB_BIN`** | Before running engine tests | Points the integration test suite at a DuckDB CLI |
| **Env var `DUCKLE_CA_CERT`** | Before launching the binary | Path to a PEM bundle of extra CA certificates to trust (corporate proxy / private CA), added on top of the OS trust store and bundled roots |
| **Env var `DUCKLE_HTTPS_PROXY`** (or standard `HTTPS_PROXY` / `HTTP_PROXY` / `ALL_PROXY`) | Before launching the binary | Routes REST / cloud-API connectors and the in-app updater through an HTTP proxy, e.g. `http://user:pass@proxy:8080`. Use the standard vars to also cover engine / model downloads |

---

## Performance tips

A few patterns that consistently produce sub-second runs at small / medium data scale, and tractable runs at warehouse scale.

| Tip | Why |
|---|---|
| **Use Parquet, not CSV, for intermediate steps** | Columnar + compressed; DuckDB reads only the columns the next stage needs. CSV is fine for source / sink at the edges. |
| **Push filters as early as possible** | `xf.filter` early in the graph compiles to a `WHERE` that runs at scan time, not a post-scan filter. |
| **Use the `vss` + `fts` indexes** | Vector + full-text search hit DuckDB extensions directly. Faster than the alternative of pulling data out and indexing in Python. |
| **Avoid per-row API calls when batch APIs exist** | `xf.ai.embed` batches up to 100 inputs per request; `snk.rest` defaults to one batched request. Per-row patterns (`xf.ai.llm`, `snk.webhook`) are slower by design - use them when you actually need per-row behavior. |
| **Cap heavy aggregates with the per-stage memory limit** | Properties panel -> Advanced -> Memory limit (MB) prevents one big GROUP BY from blowing through all of RAM. |
| **Use `ctl.checkpoint` for long-running pipelines** | A checkpoint stage writes a Parquet snapshot to a path you choose, so a future run can resume from there with `src.parquet`. |
| **Disable `xf.debug.log` in prod** | Logging rows is per-row I/O; fine for dev, costly at scale. |
| **Sort once at the end, not in the middle** | `xf.sort` is a global sort; doing it once before the sink avoids re-sorting downstream. |
| **Put an `xf.dbt` node behind its upstream, not first** | When a dbt node has upstream stages, Duckle warms dbt's project parse in the background while those stages run, so `dbt run` reuses a warm cache instead of paying a cold parse. Set `DUCKLE_DBT_PREWARM=0` to disable. |

---

## FAQ

<details>
<summary><b>Is Duckle free? What's the license?</b></summary>

Yes, free + open source. Dual-licensed **MIT OR Apache-2.0**. You can use it commercially, fork it, sell what you build with it. No usage limits, no telemetry.

</details>

<details>
<summary><b>Is Duckle an open-source alternative to Fivetran or Airbyte?</b></summary>

It covers similar ground - moving data across 239 sources and destinations - on infrastructure you own, with no per-row, per-connector, or per-seat billing. Pipelines are built visually or from plain English and compile to readable DuckDB SQL that runs wherever you deploy it: a laptop, a server, CI or a container. The trade-off is scope: Duckle does not split one query across a cluster, so for warehouse-scale replication you push the work down into the source system or point the output at the system that scales.

</details>

<details>
<summary><b>Can I run ETL pipelines without the cloud or a data warehouse?</b></summary>

Yes. Duckle executes on the embedded DuckDB engine, so there is no vendor warehouse to buy, no vendor platform to sign up to, and no account. You run it where you choose: a server or VM you own, a container in your own AWS, Azure or GCP account, or a workstation. It needs no outbound network of its own, which suits air-gapped, on-premise and compliance-sensitive work. Pipelines still read from and write to cloud systems whenever you point them at one.

</details>

<details>
<summary><b>How is Duckle different from Airbyte, dbt, or Talend?</b></summary>

Airbyte focuses on hosted extract-and-load connectors; dbt focuses on SQL transformation; Talend is a heavyweight GUI suite (its free Open Studio edition reached end of life on 31 January 2024). Duckle is a single open engine that does extract, transform, and load together - write it in Python, wire it from connectors, or draw it on a canvas - compiles to DuckDB SQL, and can also run dbt on DuckDB inside the same tool. One format, one engine, running on your own infrastructure rather than a vendor's, with no per-row billing.

</details>

<details>
<summary><b>Does Duckle send my data anywhere?</b></summary>

No. Duckle makes no outbound calls of its own from wherever you run it, laptop or server. The engines (DuckDB, llama.cpp) are downloaded from official upstream releases on first launch and then run in place. The only network calls Duckle makes on your behalf are the ones your pipelines explicitly do (e.g. a `src.s3` reading from your S3 bucket, or `xf.ai.embed` if you configure it to hit OpenAI).

Duckie needs no network once its model is downloaded - and if you would rather it did not run in-process at all, point it at your own OpenAI-compatible endpoint.

</details>

<details>
<summary><b>How big are pipelines this works well on?</b></summary>

Bigger than people assume, because the ceiling is the instance you provision rather than the laptop you develop on. The engine is parallel and uses every core available, so the same pipeline that you debug against a sample on a laptop runs against the full set on a large server without changing. For reference, 96M rows come out of live Postgres to Parquet in 39.9s.

Past whatever instance you are willing to pay for, you have two routes that do not involve rewriting anything: turn on pushdown so the query executes inside the source database, or point the output at a warehouse or lakehouse that scales horizontally. What Duckle will not do is spread a single query across a cluster.

</details>

<details>
<summary><b>Do I need DuckDB installed first?</b></summary>

No - Duckle downloads it for you on first launch. The download is ~30 MB and includes the most-used extensions (httpfs, postgres, mysql, iceberg, delta, vss, fts, etc.) so the first time you touch a Postgres source there's no mid-pipeline network pause.

</details>

<details>
<summary><b>How big is the binary, exactly?</b></summary>

73 to 110 MB, depending on platform. As of v0.7.0: macOS 73 (x64) to 88 (arm64), Linux 74 (arm64) to 100 (x64), Windows 98 (arm64) to 110 (x64). It embeds the headless runner and the MCP server, and the headless runner on its own is 27 MB. The engines aren't statically linked - DuckDB (~50 MB with extensions) and the Duckie LLM (~1.1 GB for the Qwen GGUF) both download on first launch with a guided installer into your app-data folder, so they update independently of the app.

</details>

<details>
<summary><b>Can I use OpenAI / Cohere / Voyage instead of the local Duckie?</b></summary>

Yes. The AI transforms (`xf.ai.embed`, `xf.ai.llm`, `xf.ai.classify`) accept a `baseUrl` prop. Point it at any OpenAI-compatible `/v1/...` endpoint and an `apiKey` and Duckle uses that instead. The local Duckie chat panel is hardwired to localhost; the pipeline AI transforms are configurable.

</details>

<details>
<summary><b>Where does my pipeline data live?</b></summary>

In the workspace folder you pick on first launch (see [Workspace and Git flow](#workspace-and-git-flow)). Pipelines are plain JSON files you can commit to Git, diff, branch, and review.

</details>

<details>
<summary><b>Can multiple people collaborate on the same workspace?</b></summary>

Via Git, yes - check the workspace into a repo and use standard branch/PR flows, and deploy the result to a shared server where the console has roles and an audit log. What there is not is a real-time multiplayer canvas: two people editing the same pipeline at the same moment is a merge, not a live session.

</details>

<details>
<summary><b>Can I run pipelines headlessly / from CI?</b></summary>

Yes. **Build Pipeline** (right-click a pipeline) produces a single self-contained executable that runs anywhere with nothing installed - drop it on a server or CI runner and execute it, or schedule it with cron / systemd / Task Scheduler. The embedded `duckle-runner` can also run a workspace pipeline JSON directly (`duckle-runner --pipeline pipeline.json`). See [Server deployment](#server-deployment-build-pipeline). You can also import the engine crate (`duckle-duckdb-engine`) into your own Rust binary.

</details>

<details>
<summary><b>Is the Duckie AI assistant any good?</b></summary>

For 90% of common pipelines (read source -> simple transforms -> sink), yes - the Qwen 2.5 Coder model is tuned for structured-JSON generation. For long, complex pipelines you'll likely want to iterate: describe the first half, click insert, then ask for the next half. You can also swap the model: point `xf.ai.llm`'s `baseUrl` at GPT-4 or Claude for more capable pipeline drafting.

</details>

<details>
<summary><b>Does the Duckie panel need internet after install?</b></summary>

No. Once `llama-server` and the Qwen GGUF are downloaded into your app-data directory, Duckie needs no network at all. Nor does it have to run in-process: point it at your own OpenAI-compatible endpoint and it uses that instead. Tested by killing wifi and asking it for a pipeline - works fine.

</details>

<details>
<summary><b>Why DuckDB and not Polars / Apache Spark / X?</b></summary>

DuckDB's SQL surface is wide enough to express most ETL work, it's vectorized and fast on a laptop, it has first-class Iceberg/Delta/Parquet readers, and its extension model lets us add vector + full-text + Postgres ATTACH without code changes. Polars is great but doesn't ship the cloud/format/extension breadth we need; Spark is a great cluster but overkill for the local-first niche we're in.

</details>

<details>
<summary><b>How do I contribute a new connector?</b></summary>

See the [Contributing](#contributing) section and `crates/duckdb-engine/src/plan.rs` (planner branch) + `crates/duckdb-engine/src/lib.rs` (executor). The shortest path: copy an existing connector with similar shape (e.g. `src.rabbit` for a streaming source, `src.dynamodb` for an HTTP+auth API), adapt, add a test, flip the palette tile.

</details>

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| **Window opens but content shows "localhost refused to connect"** | Release binary built without `--features custom-protocol` (the v0.0.7 bug) | Rebuild with `cargo build --release --features custom-protocol` per [Build from source](#build-from-source). The release workflow already passes this flag. |
| **"DuckDB CLI not found"** on Run | First-launch installer was skipped or interrupted | Open the engine setup modal from the toolbar; click Install on DuckDB |
| **"Couldn't download Duckie AI Assistant (HTTP 404)"** | Pinned llama.cpp build temporarily unavailable from upstream | Bump `LLAMACPP_BUILD` in `apps/desktop/src/engine_manager.rs` to a recent stable, rebuild |
| **Linux: app won't launch, missing libwebkit** | WebKitGTK 4.1 isn't installed | `sudo apt install libwebkit2gtk-4.1-0` (Debian/Ubuntu) or your distro's equivalent |
| **macOS: "App can't be opened because Apple cannot check it", or "could not verify" it** | Gatekeeper, unsigned binary | After that first try: **System Settings -> Privacy & Security**, scroll down, **Open Anyway**, then **Open**. Or `xattr -d com.apple.quarantine Duckle-macos-arm64` before running it. Right-click -> Open no longer gets past it since macOS 15 |
| **Windows: Smart App Control blocks the app, with no "Run anyway"** | Smart App Control, unsigned binary. It has no per-app allow | Windows Security -> App & browser control -> Smart App Control settings -> Off. Recent Windows 11 updates let you turn it back on later; on older builds it stays off until Windows is reset |
| **REST: "the server redirects to ..."** | The URL answers with a redirect, and a request that carries a body (or a REST sink's rows) is not sent on through one, since the body would be dropped on the way. A 303 is still followed, with a GET, as it asks | Set the node's URL to the address the message names |
| **REST: the server answers as if the request body were empty** | The node's **Method** is GET, which the form starts on, and many servers ignore a GET's body | Set **Method** to POST (or PUT). The error says when a GET carried a body |
| **REST: "the run variable `x` has no value when this step runs"** | The Set Run Variable step that sets it ran after the REST step, or worked its value out as NULL | Wire the Set Run Variable step into the REST step's input so it runs first, and check that its expression gives a value |
| **Pipeline runs but a connector errors with "extension not loaded"** | Lazy-loaded extension (e.g. `spatial`) downloaded mid-run and failed | Run `duckdb :memory: -c "INSTALL spatial; LOAD spatial;"` from a terminal to pre-install; relaunch Duckle |
| **Chat panel says "AI engine not registered"** | Old version of Duckle before AI shipped (pre-v0.0.10) | Update to latest release |
| **Duckie generates a pipeline but Insert doesn't put anything on the canvas** | Active pipeline tab has been closed; nothing to insert into | Open a pipeline (or create a new one) before clicking Insert |
| **MotherDuck / Snowflake auth fails** | Token expired, or PAT lacks the role you're trying to use | Regenerate in the vendor UI; paste into the Connection in Duckle |
| **Postgres `ATTACH` says "could not connect"** | Local SSL mode mismatch | Connection -> Advanced -> set SSL mode to `disable` for localhost / `require` for production |
| **AI tests skip with no failure** | `DUCKLE_DUCKDB_BIN` isn't set | `export DUCKLE_DUCKDB_BIN=/path/to/duckdb` before `cargo test` |
| **TLS "UnknownIssuer" / "invalid peer certificate" behind a corporate proxy** | A TLS-inspecting proxy (Zscaler, Netskope, ...) re-signs traffic with its own CA | Duckle trusts your OS certificate store on top of its bundled roots, so the proxy CA in the Windows / macOS / Linux store is honoured automatically. If the CA isn't in the store, point `DUCKLE_CA_CERT` at a PEM file containing it. Note: DuckDB's own extension fetch (`extensions.duckdb.org`) and cloud reads (S3 / GCS / Azure) run inside the DuckDB engine with its own TLS, so also allow / exempt `extensions.duckdb.org` from inspection. |
| **REST / cloud calls fail with "Connection Failed" / timeout (os error 10060)** behind a proxy | The network requires an HTTP proxy to reach the internet, and Duckle is connecting directly | Set `HTTPS_PROXY` (and `HTTP_PROXY`) to your proxy URL, e.g. `http://user:pass@proxy:8080`, before launching Duckle - REST / cloud connectors and the updater now route through it. Use `DUCKLE_HTTPS_PROXY` if you want a Duckle-only proxy without changing global env. |

If you see something not listed, please [open an issue](https://github.com/slothflowlabs/duckle/issues) with steps to reproduce + the relevant log line.

---

## CI / CD

Duckle's CI pipeline runs on **both GitHub and GitLab** - the project mirrors to both. Push / pull-request / merge-request / tag events all trigger builds.

| Trigger | GitHub Actions | GitLab CI |
|---|---|---|
| **Push to main or feature branch** | `.github/workflows/ci.yml` | `.gitlab-ci.yml` (`test` + `desktop-build` stages) |
| **Pull request / merge request** | `.github/workflows/ci.yml` | `.gitlab-ci.yml` (same stages, `rules:` gate on MR events) |
| **Tag `v*`** | `.github/workflows/release.yml` | `.gitlab-ci.yml` (`release` stage; uploads binaries to GitLab Releases) |

What each pipeline does:

1. **Frontend** - `npm ci` + `npm run build` (type-check + bundle)
2. **Rust test matrix** - `cargo test --workspace` on Linux + macOS + Windows
3. **Live-service integration tests** - PostgreSQL + MySQL + MinIO services spun up via Docker, real connector code runs against them
4. **Desktop release-build smoke check** - `cargo build --release --features custom-protocol` then grep the binary for the embedded frontend JS chunk (catches the v0.0.7-class "binary loads devUrl" bug at PR time)
5. **Format + clippy** - informational (does not block merge)
6. **On tag**: build the Duckle binary on all three OSes, upload as release assets

See [`.github/workflows/`](.github/workflows/) and [`.gitlab-ci.yml`](.gitlab-ci.yml) for the exact steps. The two pipelines are kept feature-equivalent so contributors can fork to either platform.

### Releasing a new version

Nothing regenerates this README, the hero / flow SVGs, or the download
links automatically - they are hand-maintained, so they drift unless each
release updates them. Treat the README as a release artifact: walk this
checklist every time before tagging.

```bash
# 0. Update the README in the SAME commit as the version bump:
#    - bump every vX.Y.Z reference (the Download / Install link, badges)
#    - refresh capability tables for any new sources/transforms/sinks
#    - add/replace screenshots in docs/assets for shipped features
#    - re-check the hero/flow SVG wording if positioning changed
# 1. Bump version in apps/desktop/tauri.conf.json
# 2. Commit (README + version together)
git commit -am "Release: bump to vX.Y.Z"
# 3. Tag + push
git tag vX.Y.Z
git push origin main vX.Y.Z
# Both GitHub Actions and GitLab CI pick up the tag and build the
# release artifacts automatically. Once green, the draft release on
# GitHub gets the binaries uploaded; un-draft + mark Latest with:
gh release edit vX.Y.Z --draft=false --latest
```

---

## What's new in v0.9.2

**Multi-server mode**: one switch splits what DuckDB servers can run of any
pipeline across Quack servers. Also **DuckDB Scales through Amazon Athena**,
upsert keys that hold a NULL (#414), and REST page-number paging that stops at
the API's page count (#412). Read *Before you upgrade* first.

- **Before you upgrade.** An upsert into SQL Server, Oracle, Snowflake or
  Databricks, and the merge mode of the DuckDB, SQLite, MotherDuck and
  DuckLake sinks, now match a NULL in a key column to the same NULL in the
  table (#414). Such a row used to be inserted again on every run. Rows that
  earlier runs inserted twice stay in the table and the next run updates
  every copy, so delete the extras once by hand. In the merge mode, two input
  rows with the same NULL key are now refused like any other pair, and the
  error names the key (`id=NULL`), where both used to be inserted;
  deduplicate before the sink. The Python Expression node computes `int()`
  and `%` the way Python does (#411, thanks to @jayhemnani9910): `int(3.7)`
  is 3, not 4, and `-7 % 3` is 2, not -1, so a pipeline that relied on the
  old numbers writes different ones.
- **Multi-server mode.** A switch for the run: Single server (optimised),
  the default, or Multi-server, in Settings, `duckle-runner --execution
  multi --quack-servers ...`, MCP `run_pipeline` or `DUCKLE_EXECUTION`. In
  Multi-server, every source DuckDB servers can read is split across them:
  Parquet, CSV and JSON files on disk or in object storage by file, and
  Postgres, CockroachDB, MySQL, MariaDB and SQLite tables by ranges of a new
  **Split column** field. The row-by-row steps after the source run there
  too, then an aggregate that combines from partials or a file sink each
  server writes its own part of. Joins, sorts, windows and the API,
  streaming and warehouse connectors run here, and the run's log says which
  is which. No credential is sent: each server uses its own. See
  [Multi-server mode](#multi-server-mode).
- **One scan over many machines (Scale-out Scan).** A new source,
  `src.scaleout`, splits a scan of Parquet, CSV or JSON files across several
  DuckDB servers over the Quack protocol. Each server filters its share and
  pre-aggregates it (sum, count, min, max, avg), the run combines the shares,
  and a share whose server fails moves to the next server. An aggregate that
  does not combine from partial results is refused when the pipeline
  compiles. Measured on one 20-core machine with three local servers of 4
  threads each: 120M rows of Parquet aggregated in **0.63 s** against
  **0.88 s** on one 4-thread DuckDB, and 60M rows of CSV in **1.34 s**
  against **2.18 s**. It pays when the servers shrink the data, and a run
  costs about half a second more, so a scan one machine finishes in a second
  or two stays faster there. See [Scaling it](#scaling-it).
- **`duckle-runner quack-serve`** starts such a server on this Duckle's own
  DuckDB, so the release lines match, and stops with the runner. It takes its
  token from `DUCKLE_QUACK_TOKEN`, runs `--init` SQL first (a `CREATE SECRET`
  for the bucket, say) and stops if that fails, and serves other machines
  only once you choose `--no-tls` or `--tls-cert`/`--tls-key`. On Linux with
  an NVIDIA GPU it loads Sirius the way a run does.
- **DuckDB Scales, through Amazon Athena.** DuckDB Scales runs one DuckDB
  query over many machines; today it runs inside Amazon Athena's DuckDB
  engine, an AWS preview. The **Amazon Athena (DuckDB)** source (`src.athena`)
  sends a query in DuckDB's SQL there and reads the result once per run, as
  Athena bills each query. **Run in Athena** (`snk.athena.execute`) runs one
  statement there, an `INSERT` or `CREATE TABLE AS` between Iceberg tables,
  say, so the data stays in AWS. Both use AWS's `athena` DuckDB extension,
  which Duckle installs from AWS's extension repository on first use, and
  sign in with access keys or the run's AWS identity; a workspace's allowed
  domains hold them to `athena.<region>.amazonaws.com`. Checked as far as an
  account allows: the extension loads and the request reaches Athena, which
  refused the test keys.
- **REST paging (#412).** A Total-pages JSON pointer (such as
  `/pagination/total_pages`) ends page-number paging on the last page, where
  it asked for one page past it. With nothing else to stop on, a page that
  comes back the same as the one before fails there, naming the page
  parameter, instead of repeating until Max pages. **Read only the first N
  pages** keeps the first pages on purpose, on any paging style.
- **Also fixed.** `curve25519-dalek` moves to 5.1.0 (RUSTSEC-2026-0620).

---

## What's new in v0.9.1

**Swarm mode**, **DuckDB 2.0.1**, **GPU acceleration through NVIDIA Sirius** on
Linux, and fixes for a desktop app that never offered its DuckDB an upgrade
(#410), a run that could write its rows twice (#406), REST APIs that take
their page in a POST body (#407), and editors that blanked the app (#408).
Read *Before you upgrade* first.

- **Swarm mode.** Give it a mission, and a crew of agents builds the pipeline
  on the canvas in front of you, in six stages: Discover reads the data,
  Design plans the pipeline and the quality gates that will prove it, Build
  writes it, Test runs it and checks every gate, Repair fixes what failed, and
  Review reports back. The crew has no fixed size: add any number of agents
  to any stage, and the reading stages run theirs side by side. Claude
  through your Anthropic account or an API key, Hugging Face, OpenAI,
  OpenRouter, any OpenAI-compatible endpoint, or a local model through Ollama
  or LM Studio. Desktop and web editor. See
  [Swarm mode](#swarm-mode-a-goal-in-a-tested-pipeline-out). MCP gains the two
  tools it reads data with: `list_workspace_files` and `inspect_source`. A
  model that stalls cannot hang a run.
- **Before you upgrade.** Duckle now runs DuckDB 2.0.1, and so does the pip
  package, which had stayed on 1.5.5 (its macOS wheels need macOS 12 or
  newer). On the desktop, an older DuckDB now has to be upgraded before the
  app opens. From v0.8.0 none was offered the upgrade: the app took its own
  DuckDB for one you had chosen yourself, so an install kept the DuckDB it
  first downloaded, 1.5 included, and loaded that version's extensions
  (#410). Offline, put the 2.0.1 archive in `DUCKLE_ARTIFACT_DIR` first; a
  DuckDB you chose through `DUCKLE_DUCKDB_BIN` is left as it is. The merge
  write mode refuses two input rows for one key, now also when the key is new
  to the table: DuckDB 2.0.1 stopped refusing them, and which row's values
  landed was not defined. A `MERGE` or `UPDATE ... FROM` in your own SQL
  changed the same way, so deduplicate its source. GPU acceleration is on by
  default where it can be: on Linux with an NVIDIA driver, the first run
  downloads Sirius's GPU backend (0.7 to 1.2 GB), and each DuckDB process a
  run starts takes about 1.2 s longer. Set it to Off in Settings, with
  `--gpu off`, or with `DUCKLE_GPU=off` to skip both.
- **GPU acceleration (NVIDIA Sirius).** DuckDB 2.0.1 ships Sirius, NVIDIA's GPU
  engine for DuckDB, and on Linux (x86-64 or arm64) with an NVIDIA GPU a run
  can load it: Auto wherever it starts, On fails a run that cannot use the
  GPU, Off never. It is in Settings (Power mode), `duckle-runner --gpu`, MCP
  `run_pipeline` and `DUCKLE_GPU`, and `duckle-runner gpu` shows what a run
  would find. DuckDB builds no Sirius for Windows or macOS, where runs use the
  CPU and Settings says why. **Today it runs nothing on the GPU through the
  DuckDB CLI**: measured on an RTX 4050 with DuckDB 2.0.1, Sirius declines
  every scan and each query falls back to the CPU, and the run log and
  Settings say so until an update fixes it. See
  [GPU acceleration (NVIDIA Sirius)](#gpu-acceleration-nvidia-sirius).
- **A failed save no longer means rows twice (#406).** A run that wrote its
  output but could not save its position left the next run to read those rows
  again, and a sink that appends held them twice. The position it reached is
  now kept beside the state file and put in place before the next run reads
  anything; while that cannot be done, the run does not start.
- **REST.** An API that takes its page in the POST body is paged there: write
  `{offset}`, `{page}` or `{page_size}` in Request body (#407). A missing
  more-pages flag names the page, the request and the start of what came
  back, and a records pointer that finds no list says what it found (#405).
- **Also fixed.** Opening a routine or a document no longer blanks the app
  (#408). A SQL node loads DuckDB 2.0.1's new core extensions (`glue`,
  `legacy_parser`, `sirius`) from the core repository. `url` moves to 2.5.9
  (RUSTSEC-2026-0592) and `cookie` to 0.18.3 (RUSTSEC-2026-0594).

---

## What's new in v0.9.0

82 commits. **38 more components run today**, change data capture from MySQL,
SQL Server and MongoDB among them, and **a pipeline can be one step of
others**. Read *Before you upgrade* first: the desktop scheduler now catches up
the runs it missed, and a policy's domain allowlist now covers database hosts.

- **Before you upgrade.** The desktop app now follows each cron schedule's
  misfire policy, as `duckle serve` does: opened after being closed, or woken
  from sleep, it runs what `latest` or `all` says it missed, and records what
  `skip` passed over. A policy's `network.allowedDomains` now holds a
  database's host to the list as well, so a pipeline whose database is not on
  it is refused when it is planned. Every file the desktop downloads (the
  DuckDB CLI, uv, dbt Fusion, the Duckie models) is pinned to a SHA-256, and
  one without a pin is refused instead of installed with a warning;
  `DUCKLE_ARTIFACT_DIR` installs from a folder, offline. A TSV sink now writes
  with the quote character its form shows, so one saved with None writes its
  values unquoted.
- **New connectors.** Change data capture from MySQL and MariaDB (the binary
  log), SQL Server (its CDC tables) and MongoDB (change streams). MQTT, Azure
  Service Bus, Amazon SQS and Pulsar, read and write; Azure Event Hubs; every
  partition of a Kafka topic and every shard of a Kinesis stream, and a Kinesis
  sink. LDAP and Active Directory. InfluxDB (SQL or InfluxQL in, line protocol
  out), Trino, Starburst and Presto, and Apache Druid (#23). Google Sheets read
  and write, Excel Online, Chroma, Pinecone, gRPC through the server's
  reflection, and IMAP signed in with OAuth2. ORC and Arrow IPC / Feather files
  read and write, and EDI interchanges (X12 and EDIFACT) read. The Delta sink
  upserts, updates and deletes by key, on object storage too (#390). A
  WebSocket server sink broadcasts the rows of a follow loop (#292).
- **Raw text and SQL of your own.** A Raw text sink writes one column as plain
  lines, each value as it is. A SQL statements sink runs your own statements
  on the upstream rows, named `input`: a `COPY ... TO` in any format DuckDB
  writes, an `INSERT` into an attached database. A SQL query source reads what
  a query returns. CSV and TSV sinks take a quote character (double, single or
  None) and an escape character. **Load extensions** installs a community
  extension (h3, a5, opendal) from the community repository, and a `COPY` or an
  `INSTALL` in Inline SQL is answered with what to use instead.
- **Sub-flows.** A Sub-flow node runs another pipeline in place, its rows
  passing through it, the way a Talend joblet does. Sub-flow input and output
  nodes name its ports, and the run panel names its steps.
- **The editor.** Group steps into named frames that move and collapse
  together. After a run, click a link to see the rows that went down it, and
  stop an editor run at a breakpoint. A GEOMETRY column draws on a map, over
  tiles from a server you name (#372). Deleting a pipeline, folder or
  connection moves it to a recycle bin, its secrets still encrypted. All 59
  interface languages are complete (#378).
- **Scheduling.** A schedule says what becomes of an occurrence that comes due
  while its last run is still going: skip (the default, and what every schedule
  did), queue, replace or allow, on `duckle serve` and the desktop alike. The
  console's Run button takes the run lock a scheduled run takes.
- **HTTP sources.** A 429 or a 503 is sent again after the wait the server asks
  for, requests can be paced and keep cookies, an API's own more-pages flag is
  followed (#399), a redirect never drops a request body (#398), and the
  GraphQL sources read a paged connection to the end.
- **Security.** The SQLite behind the serve console's accounts, sessions and
  API keys moves to 3.54.1 (RUSTSEC-2026-0459), on Linux too, where a build
  flag had linked the system's older SQLite in its place. lettre moves past
  six SMTP advisories for the email sink. A credential typed into a header or
  another key-value field is treated as one: refused on deploy, scrubbed from
  logs, masked by MCP. `duckle-runner policy check` checks every pipeline
  against the effective policy, and a policy denying `code.sql` denies the SQL
  source and sink too.
- **Also fixed.** Typing in a Settings field keeps going (#400). A source's
  preview shows its run columns once its schema is out of date (#364). The
  console keeps a Schedules row's unsaved edits through its refresh. The
  canvas's steps no longer show through the other tabs. `xf.cdc.diff`'s
  deletes reach the sinks and count in the Diff Summary. The Data Generator's
  columns no longer move in lockstep. Druid arrays and nested columns arrive as
  their own types, and MQTT on macOS names the rows a broker left
  unacknowledged.

## What's new in v0.8.0

111 commits. **DuckDB 2.0 runs underneath now, and interval schedules run on
the clock**, so read *Before you upgrade* first. Beyond that: several servers can
share a workspace, a Data Generator and a Tests tab, a canvas that shows row
counts and takes notes, Kev as a Classify engine, and a fix for an FTP or SFTP
upload that could send another run's rows under a green status.

- **Before you upgrade.** Interval schedules now run on the clock in UTC: every
  15 minutes means :00, :15, :30 and :45, and every 24 hours means midnight, so
  every interval schedule fires at a new time, on one server as much as on
  several. DuckDB moves to 2.0.0. A `.duckdb` file Duckle creates still opens in
  DuckDB 1.5, but your own SQL may need changes (`x -> x + 1` lambdas are
  refused, `~` matches anywhere in the string, division by zero raises an
  error), a merge sink fails on two source rows for one key instead of keeping
  the first, the first write to a DuckLake whose catalog is a DuckDB file
  upgrades it past what DuckDB 1.x can attach, and a Quack server still on 1.5
  cannot be reached. [Moving to DuckDB 2.0](#moving-to-duckdb-20) lists every
  difference, each measured.
- **Several servers on one workspace.** Each schedule occurrence is claimed
  before it runs, by `serve` and by the desktop scheduler alike, so it runs once
  however many are looking. A run accepted by one server can be followed and
  cancelled through another, and what a dead replica was running is marked
  interrupted within about a minute instead of reading as running until a
  restart. The servers have to share one host for now.
- **Test a pipeline where you build it.** A Data Generator node
  (`src.generate`) makes believable fake rows (names, emails, addresses,
  companies, phone numbers, network values, numbers and dates), the same rows
  for the same seed, so a pipeline can run without what it connects to. The
  Tests tab, in the desktop app and the web editor, writes test cases from any
  node and runs them through the same harness as `duckle test`. `qa.assert`
  states a condition the rows must meet.
- **The canvas.** After a run each node shows the rows it produced. Right-click
  the canvas for a note kept beside the nodes. Align selected nodes and snap
  them to a grid. Double-click a node to open its editor, or the visual mapper
  for a Map. *Generate documentation* saves a pipeline as one self-contained
  HTML page with nothing secret in it. Undo right after opening no longer
  writes the starter pipeline over your file.
- **New nodes and options.** Kev, a Jev-like decision model you run on your own
  machine, is a third engine on Classify: no API key for a local server, an
  answer that is always one of your labels, and its probability beside it.
  Nearest Join, DuckDB 2.0's `NEAREST` as a node. Cast to VARIANT. Delta time
  travel (`asOfVersion` / `asOfTimestamp`) and partitioned Delta tables. CSV,
  TSV and JSON Lines sinks append (#367). A REST source reads server-sent
  events (#365). A CSV source can detect whether its first row is a header.
  `src.changed` chooses what a first run does with files already there, filters
  by glob and modification time, takes a capped listing oldest first, and no
  longer strands everything past `maxEntries` on S3 (#324). Run parameters bind
  to a schedule and to each pipeline in a plan step, and editor runs check them
  like every other surface (#317). A connection can be tested from its editor.
- **Green runs that were wrong.** When two ran at once in one process, an FTP,
  FTPS or SFTP upload could send the other run's rows under a green status,
  two upserts with one upstream node id could corrupt each other's staging
  table, and two runs of one Access read or dbt node shared temp files. Each
  now has its own. A `.gz` or `.zst` file sink published plain text under the
  compressed name, a regression in 0.7.4.
- **Security.** Backfill and batch ids in the serve console are confined to
  their store folders. A run parameter an operator supplies can no longer carry
  SQL expression syntax. `connString` and a password written into a URL are
  treated as credentials everywhere, and MCP's `read_pipeline` shows a typed
  secret as `***` and refuses to write `***` back. Dependency advisories fixed
  in russh, hickory, quinn-proto, rustls, zip, pageant, zstd and others.
- **Also fixed.** Delete removes the item's file (#371). SQL Server autodetect
  works in the desktop app (#375). The first-run screen honours
  `DUCKLE_DUCKDB_BIN` (#373). ClickHouse strings through ADBC arrive as text
  (#364). A `ctl.die` message names the offending row's columns (#366). A zoned
  timestamp and a saved watermark no longer depend on the host's time zone
  (#359). A DuckDB found on `PATH` starts. `duckle-runner --version` reports
  the release.

## What's new in v0.7.4

152 commits. **It carries the fix for a published advisory**: the serve console
built its buttons' click handlers with HTML escaping alone, and the browser
decodes that before the handler runs, so a pipeline id containing a quote ran as
script when its row was clicked (GHSA-6xvv-58mg-4gxx, medium). Upgrade before
running a console whose pipeline files someone else can name.

- **New connectors.** Microsoft Access as a source and a sink: ODBC on Windows,
  read-only through mdbtools on Linux and macOS. SharePoint Server lists and
  document libraries as a source and a sink, signing in with NTLM.
  Log-based change data capture from PostgreSQL through its built-in pgoutput
  plugin, with nothing to install on the server. A Delta Lake sink that appends
  to a local table and creates it on first use. The Iceberg source and sink
  attach a REST catalog (Polaris, Lakekeeper, Nessie, Gravitino) by URI and
  warehouse.
- **New ways to build and run.** Paste a SELECT and get a pipeline, one step per
  CTE. `duckle-runner nightly.json --param name=value` supplies a pipeline's
  typed parameters from the command line, through the same check as every other
  surface. A child job can take its caller's rows as well as hand rows back, so
  a child pipeline is a reusable rows-in, rows-out block. `maxRunSeconds` stops a
  hung run and reports it as a failure. `duckle-runner test --update-golden`
  records what a node produced as its new expected rows. S3 and Azure can read
  with the identity the run already has, no key (`cloudAuth: environment`).
- **Operations.** A PagerDuty alert rule triggers an incident on a failure and
  resolves the same incident on the all-clear. `/readyz` and `/metrics` report a
  stalled scheduler, which used to look exactly like a night with nothing due.
  Run history records each node's duration and rows. Every error-type reject
  carries a machine-readable envelope naming the node and the reason, and a
  quality check says how many rows it rejected even when its reject port is not
  wired. `duckle-runner review` speaks json, junit and sarif like the other
  gates.
- **Green runs that lost data.** A truncate-mode database sink emptied its
  target when nothing arrived, and a MongoDB replace dropped the collection and
  its indexes; an empty input now leaves the target alone. A single-file sink
  publishes by rename, so a glob downstream no longer reads a killed run's
  half-written staging file (measured at 10.5M rows where 8M existed). Two runs
  of one pipeline finishing together could replace its whole history with one
  record; the append is locked now.
- **SQL Server.** Date and time columns keep the type SQL Server reports (#362).
  A saved connection reaches every surface, Plan and Autodetect included (#363).
  An upsert goes through MERGE instead of failing with "requires a table with a
  primary key" on the default bulk path.
- **Also fixed.** ClickHouse through ADBC shows dates, UUIDs, enums and wide
  integers as what they are rather than numbers and bytes (#364). The desktop
  window opens on Wayland without XWayland (#361). A `passphrase` typed on a node
  is now redacted from a `duckle-runner build` bundle, which had shipped it as
  typed. DuckDB moves to 1.5.5, which fixes an intermittent "Overflow in
  timestamp subtraction" on HTTP sources. "Log row count" does what it says. In
  the web editor, Stop, Schedules, History, Backfill and the Data Catalog work
  against the server.

## What's new in v0.7.3

61 commits. **A security release: it carries the fixes for six published
advisories, one of them critical.** Upgrade before running a console anywhere
but loopback, and before extracting an archive from a source you do not
control.

- **The six advisories, all patched here.** An official-container console could
  be claimed by whoever asked first, so claiming now needs the code it printed
  (critical). A self-extracting artifact trusted a predictable cache path, which
  is now per user and checked before reuse (high). A ZIP member could escape the
  destination on Windows, because a backslash is a separator there and the
  filter only split on `/` (high). A run parameter was pasted into SQL
  unescaped; it is a value now, in SQL and in a shell alike (medium). The
  console's rebinding guard covered writes and not reads, so `GET /api` walked
  past it (medium). A secret was redacted by where it landed rather than where
  it came from, so a context secret reached authenticated viewers (medium).
- **The DuckDB boundary closes two more routes.** A dot-command is not SQL - the
  CLI runs `.shell`, `.read` and `.output` itself, so nothing a policy says
  about components reaches them - and is now refused outright. An `INSTALL` in a
  batched pure-SQL body downloaded an extension under an enforcing policy; both
  execution paths are guarded, not just the one. Credentials no longer travel in
  the per-stage executor's argv, where any local process could read them. rustls
  moves to 0.23.45 for RUSTSEC-2026-0285.
- **Stores that lost writes when two things wrote at once.** Accepting an XSD
  contract, recording a delivery, and running a backfill each read a file,
  changed it and wrote it back with nothing holding it still. Measured at eight
  concurrent writers: seven acceptances reported success and one survived; six
  deliveries were recorded and one was in the ledger. A backfill was worse than
  a lost update - the executor never re-read the plan, so **cancelling a running
  backfill did nothing**, silently, which is the only time anyone cancels one.
  All three go through the workspace store lock now.
- **A prune says what it did, and cannot be undone by the recovery.** The ledger
  prune reported what it had PLANNED, so a prune that wrote nothing still said
  "removed N" and audited it - and with `--json`, the mode a cron reads, the
  result never reached the operator at all. Separately, the reconciler that
  rebuilds a publication event whose append failed had no caller, so the warning
  naming it promised a recovery that never came; it runs at startup now, bounded
  by how far a prune has swept, so it restores a real gap without putting back
  something retention deliberately removed. Deciding what to prune also got
  ~9x faster by asking whether an asset declares freshness once per asset
  instead of once per asset per event.
- **New connectors and transforms.** Manticore Search as a source and a sink.
  Explode and Flatten expand nested objects. The Geospatial sink can sort
  spatially and offers Parquet in its file dialog. `duckle-runner xsd accept`
  records an audited acceptance of a changed schema contract, and a full
  snapshot opens a new epoch so an ordered chain recovers from a broken delta.
- **Correctness.** A run that panics still reports an outcome; the scheduler tick
  stays responsive and clears its busy marks on a panic; drift reads the real
  source rather than a placeholder; the Visual Mapper casts each output to the
  type it declares; `${workspace}` resolves for a run started over MCP; a
  backfill slice resolves env, vault and saved connection references; `duckle
  test` resolves a pipeline the way a run does; a retry refuses to repeat a file
  operation or a shell command; and a schema path containing a space no longer
  stops `fail` mode refusing anything.

## What's new in v0.7.2

185 commits.

- **Settings the engine honoured, that the form never offered.** CSV offers the malformed-row handling and a typable
  delimiter of any length plus the full encoding list; Excel reads every sheet
  or a named set and honours the cell range; cloud sources expose the read
  options they already applied; GraphQL takes its query; Synapse draws the
  connection it actually makes; sort takes more than one column. A REST source
  with no upstream is no longer reported as broken.
- **Options that ran and did something else.** A quality gate set to "keep the
  row" dropped it; `onFail: fail` did not fail the run; the four set operations
  ignored their column-match setting; a join family advertised a reject port
  nothing filled; `INITCAP` does not exist in DuckDB; date arithmetic offered
  units it could not add; the IP parser offered fields DuckDB cannot compute.
  Each was found by running the option, not by reading it.
- **A node that is not configured says so.** A quality gate with no columns
  evaluated to `TRUE` and passed every row while reporting success. A SQLite
  source with no table asked DuckDB for a table named `""` and got an internal
  assertion (#335); the DuckDB source returned a placeholder and wrote a file
  whose only column was named `placeholder`; the file list globbed the
  filesystem root. All four now refuse, and `duckle-runner validate` catches
  them before anything is opened.
- **Scheduling that can be held to account.** A schedule records every
  occurrence it was due for, catches up what it missed by policy, and honours
  its zone and exclusion calendar at fire time. A retry replays the parameters
  the run was given and reuses a verified durable output instead of re-running
  upstream. Operational ledgers prune without losing what is kept.
- **Publications, subscriptions and ordered chains.** A durable log of every
  successful publication, a pipeline that runs when the data it reads is
  published, a failed delivery that is visible and retryable, and a
  subscription that refuses to close a trigger loop. An ordered delta chain
  blocks a slice whose predecessor has not landed, and a feed that republishes a
  full snapshot recovers from a permanently broken delta by opening a new epoch
  on it rather than needing state edited by hand.
- **One capability registry, and the engine answers it.** Which components run
  a process, which advance durable state, which do incremental reads - reported
  from the registry rather than asserted in a document, reachable over MCP, and
  the connector matrices are generated from it.
- **Security, ending in checks rather than prose.** The console enforces MFA by
  requiring the `acr` and `amr` claims back, and a missing claim is refused
  rather than waived. `${VAULT:NAME}` stopped being offered as a run parameter,
  which had made the editor prompt the author for the credential and then
  substitute it client-side, so the vault was never consulted. `tokenUrl`
  matched the `token` needle and was treated as a secret, which blocked deploy
  and rewrote a public OAuth endpoint to `${ENV:TOKENURL}` in built bundles. A
  `src.git` revision could carry a `-` and be read as a git option. Credential
  inputs are masked centrally rather than on 46 declarations, one of which had
  the flag.
- **Supply chain.** Dependency scanning on every push and weekly, a CycloneDX
  SBOM, and keyless build provenance over every release artifact - so a
  download can be bound to the commit and workflow that produced it, which a
  checksum cannot do. Every accepted advisory carries a reachability analysis
  and a review date.
- **New checks that fail the build.** A field gated on a value its dropdown
  cannot produce; a credential shown in the clear; the capability matrix, the
  component catalog and the site index out of step with the manifests.
- **Arch Linux packaging**, built and linted in a real Arch container on every
  change, including a clean-install test that runs a pipeline - which is how
  the runner package was found to install cleanly and be unable to run
  anything.

---

## What's new in v0.7.1

Ten days and 220 commits. A legacy Talend estate that imports and runs, a REST
fan-out that survives millions of parent rows and resumes where it died, a
ceiling on the AI bill, and boundaries that hold where the act happens rather
than where it was planned.

- **A Talend estate imports and runs, not just parses.** 57 commits of it, and most are a specific reading that turned a working step into a broken one. Mapper expressions translate (the character helpers, dates, counters, conditions, the shipped routines, arithmetic written with signs, a comma inside a literal that is not an argument separator), mapper semantics survive (outputs kept apart, the condition deciding which rows reach an output, a lookup joined rather than dropped and travelling with the loop it feeds, declared types including exact decimals), and job structure survives (a loop body becomes a pipeline the loop can name, a reusable body is spliced into its caller keeping its boundary ports, ordering links order the run without becoming data edges and never close a loop). Context references resolve from the job's own context, and a Java body that only sets context values is carried over to nodes. What cannot be translated **refuses to compile** rather than silently doing nothing, and the report says which Java bodies carry no rules.
- **A REST fan-out that survives two million parents.** One request per row of an upstream table, with the response stamped onto the rows it produced. Parent rows are streamed rather than held in memory. A fan-out that died at row 900,001 resumes: each successful parent is recorded as it completes and replayed on rerun without reissuing the request. The incremental cursor reaches the request, and does **not** advance past a parent that failed under `skip` or `reject`, because advancing past rows that were never fetched loses them for good. The original response is kept, named by its own content, and can be archived to object storage.
- **A ceiling on the AI bill, and a run that admits it stopped.** Request, token and cost budgets, enforced with a compare-and-swap so the ceiling is exact under concurrency, and a stop is not counted as a purchase. Hitting a budget marks the run **incomplete** rather than reporting a truncated dataset as a clean success, and that marker reaches the run history rather than only the CLI. Structured output asks for a shape and checks the reply is that shape, refusing a field that would collide with, or overwrite, an upstream column.
- **A stage whose inputs did not change does not run again.** An opt-in reuse cache keyed on the stage config, its input fingerprint and the engine version, so an engine upgrade invalidates it. Inspect, drop and distrust it from the CLI.
- **Python runs in the environment you declared.** The workspace's own virtual environment is used, and a run whose `.venv` is not what `uv.lock` describes is refused rather than run against the wrong packages. A script can be handed the whole table through Parquet, or streamed.
- **Read the schema the feed already published.** Point `src.xml` at an XSD and the columns come from it, with the exact schema bytes recorded in the signed run manifest. XML, HTML and PDF can all read a corpus an upstream relation names rather than one configured path. HTML reads rows by CSS selector and follows the pagination a server rendered; a walk cut short by a failed page reports as incomplete instead of as a clean run. PDF gives one row per page. Archives unpack into artifacts.
- **Continuous runs.** `follow` for pipelines that track their position, `listen` and `src.spool` so a push source stops losing what arrives, `src.changed` to poll a remote source (including S3) without downloading it, and `xf.tumble` for event-time windows that survive between runs. Kafka resumes where the last successful run stopped, decodes Confluent-framed Avro, and applies the security settings the form has always offered.
- **`duckle test`: assert what a pipeline produces from a fixed input.** Row count, uniqueness, not-null, a SQL predicate, numeric tolerance, column **types** rather than only rendered values, DECIMAL precision where the expectation spells it out, and deterministic ordering for a case that never promised one. An agent can run the suite over MCP without a shell.
- **Boundaries that hold where the act happens.** The policy is enforced at the point of the act, not only at plan time, so a URL built from a row or a redirect hop meets the same refusal. DuckDB is now inside that boundary: under `mode: enforce` with a domain allowlist, a run starts with DuckDB's remote filesystems disabled and community extensions refused, both of which DuckDB will not let a later statement undo. `${VAULT:NAME}` fetches a credential at run time and now resolves on **every** way of running a pipeline, including the MCP server, which had been handing the connector the literal placeholder. SFTP remembers host keys, so an unpinned connection notices a change.
- **Neo4j, Turso/libSQL and IBM DB2**, GeoParquet from the Geospatial sink, a Snowflake `writeMode` that replaces rather than appends, and DuckLake maintenance and multi-table snapshots through the same pipelines that fill the lake.
- **Server and backfill.** Accept a run, answer for it later, and cancel it. Headless backfill across the console API, MCP and the web editor, without a backfill set destroying other state. A resource budget so one job cannot take the machine down.
- **Silent-data fixes.** Describing a node in the editor used to run that node's SQL, which for a sink meant executing its `COPY ... TO` against an empty stub and truncating the real output file on a click. A JSON column that appears late is no longer lost, Flatten actually flattens, a headerless CSV takes its names from its declared schema, GCS carries the bucket's region into the secret, a model is registered only when the run succeeded, and XML entities stopped being dropped.
- **21 dependency commits**, including axum 0.8, aes-gcm 0.11, ed25519-dalek 3, quick-xml 0.42, odbc-api 29, the arrow family onto one major, TypeScript 7 and Vite 8, with advisories reaching the shipped binary patched. The encrypted-secret format was **proved** to survive the crypto majors rather than assumed to.

**Upgrade note.** If your policy sets `network.allowedDomains` with `mode: enforce`, DuckDB itself is now off the network, so a pipeline that relied on DuckDB reading `https://` or `s3://` directly fails closed instead of quietly bypassing the allowlist. Route the read through a Duckle connector, or set `network.allowDuckdbExternalIo: true` in the server policy. Local file access is untouched.

---

## What's new in v0.7.0

A server somebody can set up in a browser, an ordered plan of pipelines, a
catalog of the whole workspace, and a run that stopped reading the source
three times to answer one question.

- **Set a server up without a terminal.** The console used to assume whoever deployed it would also configure it over SSH. It now answers a first visit with a setup page: pick where the server runs, claim it, and the administrator token is shown once. Claiming is the whole setup. A liveness probe at `/healthz` means an orchestrator can tell a starting server from a wedged one, and a schedule that stops working now says so instead of failing quietly.
- **Sign-in, roles and an audit log.** Accounts and machine credentials live in SQLite rather than a file two processes could erase for each other. People are managed from a **People** tab instead of a deployment task, machines get their own API keys, and sessions survive a restart, expire, and travel marked. Roles are enforced in one place per surface, so a route cannot be reached by forgetting to check it at the call site. The audit log records who did what, including refusals, and can be read back from the console.
- **Plans: several pipelines, in an order somebody chose.** A plan is a list of pipelines that run in sequence. Plans are authored in the desktop app and in the console, share one `plans.json`, and can be scheduled like a single pipeline. A plan whose pipelines failed no longer reports that it worked.
- **A Data Catalog across pipelines, not inside one.** The workspace graph now spans pipelines: which asset feeds which, what is orphaned, who owns it, and how fresh it is, because every run records what it touched. Columns, descriptions, tags and a glossary are editable in a **Data Catalog** screen, exposed to the console and to agents through MCP, and a saved graph can tell you when the pipelines have moved on.
- **Queued work, and a worker that claims it.** A ForEach can dispatch its items as a batch rather than running them here. A worker claims queued items, the console shows what is queued and lets you retry what failed, and the queue says whether items can safely run at once. Each sub-pipeline runs under its own name and keeps its own watermark.
- **Runs stopped scanning the source three times.** Every node's row count was a separate `SELECT COUNT(*)`, and since nodes are views, each one re-ran the whole chain. A source to filter to sink pipeline read a 96M-row Postgres table three times to do one pass of work. Each relation is now counted once, and a sink takes its count from the Parquet footer of the file it just wrote, which is a metadata read: 0.06s against 16.7s for the equivalent count over the source. Measured on that pipeline, baseline against this release, interleaved on one machine: 56.3s to 18.8s, and 288,159,946 tuples scanned down to 96,011,803. That puts it level with a hand-written DuckDB `COPY` doing the same work, at 1.02x. A remote XML stream over SFTP was reading 8 KiB per round trip and now reads 256 KiB: 75 MB and 700,000 rows went from 17.0s to 10.0s.
- **Security fixes, two of them serious.** The streaming run route accepted work without authentication, and the in-app updater pointed at a GitHub organisation nobody had registered, so whoever claimed the name could have served the next update. Both are closed. Beyond those: connection secrets are bound to the field and connection they belong to, so a ciphertext cannot be moved between fields; bundle keys are derived with Argon2id and a per-bundle salt instead of an unsalted hash; downloaded engines and models run through a checksum gate that fails closed on a mismatch, though the digests themselves are not yet pinned, so today it warns and proceeds (see `UNPINNED` in `engine_manager.rs`, and issue #288); run parameters can no longer redefine builtins, inject shell syntax, or carry SQL syntax into the statement they are substituted into (a value with a quote, semicolon or comment marker is refused unless the pipeline's author declared that parameter with an `enum` or `pattern` allowing it - authoring needs admin, supplying a run parameter needs only operator); sidecars stage in a private directory instead of shared temp; decrypted connection secrets stay out of browser storage; a cached git token is re-encrypted and never written world-readable; and a deploy refuses to send a pipeline carrying a credential in plain text.
- **Saved connections are a reference, not a copy.** Picking a saved connection used to copy its values onto the node, so the credential was duplicated into the pipeline file and a later edit to the connection did not reach it. The node now stores only the reference and resolves it at run time. The editor shows what the connection will supply rather than the manifest's default, so a node pointing at a connection on a non-standard port stops displaying the standard one, and a secret says only that it is covered.
- **Home is a launcher, and the tour goes first.** The app opens on three tiles rather than dropping you into a canvas, modules are one level in, and a first run walks every capability once instead of showing the tour and Home at the same time. Settings can ask again.
- **Deploying is documented, including the uncomfortable parts.** A deployment guide for AWS, Azure and Google Cloud, the client and server architecture, promoting from CI, driving Duckle from another orchestrator, and a walkthrough of the whole server flow. The docs now say plainly that a failed run still answers 200, before somebody trusts it.

---

## What's new in v0.6.1

Talend jobs import straight into the canvas, and credentials are masked more
carefully in exported SQL.

- **Import a Talend job from the editor.** A **Talend** button sits in the project sidebar next to New Pipeline and New Folder, and the same action is in the editor's **⋯** menu as **Import Talend job...**. Either one picks a `.item` job, translates it, and opens it as a new pipeline tab, laid out on the canvas at the coordinates the job was drawn with. Measured on a real 44-job corpus: all 44 parse and 211 of 216 nodes map, the only refusal being a site-specific custom component. Nothing is written to your workspace until you save, so a job that translates badly costs a closed tab.
- **The import report says what still needs a person.** A node count on its own would suggest a working pipeline, so the report leads with how many components actually translated, then lists everything unresolved. Encrypted Studio passwords arrive as `${ENV:...}` placeholders instead of guesses. Connections stored outside the job file are named, so you can fill them in or point the node at a saved connection. tMap outputs computed by Java are listed column by column with the expression to rewrite as SQL. A component with no Duckle equivalent is imported as a labelled placeholder, so the shape of the job survives rather than quietly losing a step.
- **Convert a whole repository at once, from the terminal.** Importing through a file dialog is the right shape for trying Duckle and the wrong shape for leaving another tool, because nobody has one job - they have several hundred in a checkout. `duckle-runner import <dir>` walks the tree, converts every job it finds, and mirrors the folder layout under `--out` so two jobs that share a name cannot overwrite each other. Measured on a real 125-file corpus: 42 files hold a job and 83 do not (routines, contexts and SQL templates share the extension), all 42 convert with none failing, and exactly one component across the whole corpus has no equivalent - a site-specific custom one. Everything else still to resolve is credentials that were never in the job files to begin with: 119 encrypted passwords and 75 connections defined outside the job. The closing tally lists unmapped components by how often they appear, which is both the answer to "is this migration viable" and the shortest path to finishing it. `--json` for a script, `--strict` to fail a CI job.
- **A file that was never a job is skipped, not counted.** The extension is shared by routines, contexts and SQL pattern templates. Parsing those yields an empty pipeline, and counting an empty pipeline as a converted job inflates the only number anyone reads - on the corpus above it turned 42 real conversions into a reported 82. They are now reported separately and no empty pipeline is written. The same rule applies in the other direction: a routine is Java source whose javadoc breaks any XML reader, so it is skipped rather than reported as a failed job, while a file that declares itself a job and then will not parse is still a failure.
- **Credentials are masked on token boundaries in exported SQL.** Redaction replaced a credential value wherever it appeared, so a password that was also a substring of an ordinary identifier corrupted the statement around it: a password of `prod` rewrote `production_report.parquet` as `${DUCKLE_PASSWORD}uction_report.parquet`. The secret itself was always protected; the damage was to everything else, and it mattered most when reading the Plan or SQL view to debug. Matching is now delimiter-aware, so `LOAD postgres` is left intact while a one-character password is still masked in `password=p'`. Deliberately no minimum length: a short password is still a password.

---

## What's new in v0.6.0

A multimodal AI data store, an importer for legacy visual ETL jobs, a chat
model you choose, and two geometry transforms that finally have the second
input they always needed.

- **Pixeltable, read and write (#223).** `src.pixeltable` reads a table, optionally filtered by a Pixeltable expression, a column subset and a limit; `snk.pixeltable` inserts into an existing table or creates one from the incoming rows. Versioned reads work by passing `myapp.media:3`. The exchange runs over Parquet on both legs - Pixeltable exports, Duckle ingests with `read_parquet`, and on the way back Duckle writes Parquet that `Table.insert` takes directly - so no rows are serialised one at a time. Pixeltable is a Python library, so the desktop app provisions a private Python for it with uv on first use; nothing is installed into your own environment.
- **Clip and Erase can now be wired up (#217, #218).** Both shipped in v0.5.9 as two-layer overlays, and the engine required the second layer, but the palette declared only one input - so the node could be placed and configured and never run. Both now offer a second input labelled **clip layer** / **erase layer**, like Spatial Join. Behaviour is unchanged: the second layer is still dissolved with `ST_Union_Agg` before the operation, attributes of the input layer are preserved, and features left with nothing are dropped. Thanks to @OmarMustaafa for reporting it twice with screenshots. A test now pins this contract for every component whose builder needs a second input, checked by removing a port and confirming it fails.
- **Choose the assistant's model, from 14 (#223 adjacent).** The setup step installed one hardcoded 1.5B model, which is right on a laptop and wrong on a workstation with a GPU. The catalogue now spans 469 MB to 9.9 GB - Qwen2.5 Coder 0.5B through 14B, Qwen3, Llama 3.2, Phi-3.5 Mini, Mistral 7B, Gemma 2 9B and DeepSeek Coder V2 Lite - each with its real download size and an honest note on what it needs. Every entry was checked to resolve before being offered, so the picker cannot hand you a file that 404s halfway through a multi-gigabyte download.
- **Import jobs from legacy visual ETL tools.** Reads the XML those jobs are stored as and produces a Duckle pipeline. Measured on a real 44-job corpus: all 44 parse and 211 of 216 nodes map, the only refusal being a site-specific custom component. Encrypted passwords become `${ENV:...}` placeholders rather than guesses, connections that live outside the job file are reported rather than silently half-imported, and anything with no equivalent is imported as a labelled placeholder so the shape of the job survives instead of quietly losing a step.
- **CI for your pipeline repo.** `duckle-runner` is now published as a release asset, and there are ready workflows for GitHub Actions and GitLab CI under `docs/ci/`. They gate every push on `duckle-runner validate`, which compiles pipelines to SQL without opening a source, writing a sink, or needing credentials or a network. This is the check that catches a column renamed in one commit and still referenced by another - they merge cleanly, and nothing else notices.
- **Node ids no longer collide.** Adding a folder or duplicating an item minted an id from the clock alone, so two of the same kind created in the same millisecond could share one. Both now use the same timestamp-plus-random scheme as everything else, which is what makes pipeline JSON safe to merge across branches.

Full notes: see the [v0.6.0 release](https://github.com/slothflowlabs/duckle/releases/tag/v0.6.0).

---

## What's new in v0.5.10

Power mode, context layering, and an Oracle extract that is now faster than
python-oracledb with pyarrow on the same table.

- **Power mode (Settings -> Power mode).** Two throughput settings per workspace. **Pipelines at once** caps how many run together; the placeholder shows the machine's core count. **Spill folder** points DuckDB's spill files at a bigger or faster disk. Only the lever with a measurement behind it is offered: independent pipelines scaled about 3.8x across 8 concurrent processes on a 20-core box, while splitting a single pipeline across processes measured *slower* (72ms to 123ms at 8-way), so there is deliberately no option for it. Each concurrent run gets its own memory limit and its own DuckDB process, so N at once needs roughly N times the memory, and the panel says so.
- **Scheduled runs have a ceiling.** Every schedule that came due in the same tick fired at once, so ten due at midnight meant ten pipelines each sized for the whole machine. They are now bounded, by power mode where it is set and by a sane default otherwise. The headless `duckle serve` honours the same setting, so desktop and server agree.
- **Contexts can be layered (#204).** A context can declare a **Layer**; higher layers override lower ones. A shared base plus a per-environment override is now expressible directly: give the base layer 0 and the environment a higher number, and the override applies quietly. Previously all contexts merged flat in repo order, so every intended override looked like a collision and had to be resolved by hand. Only two contexts on the *same* layer defining the same name are still reported, because nothing there says which should win. Workspaces that set no layers merge exactly as before.
- **Oracle extracts beat python-oracledb (#221).** Three changes, each measured on a 1,466,723-row x 236-column table with the same query and SNAPPY on both sides:
  - Unconstrained `NUMBER` columns are now **measured before the write instead of typed after it**. Those columns have no declared width, so they used to travel as text and be typed by a pass over the finished Parquet - which is exactly the pass a direct write skips, meaning one such column forced a whole second pass over every column. The ambiguous columns are now read on their own first (about 2s for 4 of 236), their real widths pin the schema, and the file is written once. Both reads share one snapshot via a read-only transaction, so they cannot disagree.
  - The driver no longer rebuilds an owned row per fetch. `ResultSet<Row>` reconstructs every value in the row; on this table that was 346 million reconstructions, measured at 11.5s of a 42.7s fetch against a 31.2s floor.
  - Scaled `NUMBER` values no longer allocate a string per cell while being rescaled - 88 million allocations per run on this shape.

  Together: **100.7s to 65.0s** in the shape reported on #221, against **68.6s** for python-oracledb with pyarrow doing the same job on the same machine. With column types already pinned it is about 56.7s. Output was verified against pyarrow's: identical row counts, and equal sums, hashes, ranges and null counts across every column type. Worth noting that python-oracledb maps an unconstrained `NUMBER` to `DOUBLE`, which cannot hold the 24 significant digits one test column carries; Duckle types it exactly, so the comparison is not quite like for like and not in our favour.
- **A direct Parquet write no longer produces string columns (#221).** With **Write directly from the source** enabled on a table containing any bare `NUMBER`, those columns were written as text while the run reported success. The source now declines the shortcut when a column cannot be typed before the write, and says so in the run log. Anyone who enabled that toggle on v0.5.9 against such a table should re-check the output.
- **Concurrent runs no longer fight over spill files.** DuckDB's default spill location is already per-run, but setting a shared spill folder made every run share one - which reads as a flaky run rather than a bug: across three trials of four concurrent spilling queries, a shared folder lost 3 of 12 runs to a segfault or a delete failure, private folders lost 0 of 12. Each run now spills into its own subfolder.

Full notes: see the [v0.5.10 release](https://github.com/slothflowlabs/duckle/releases/tag/v0.5.10).

---

## Roadmap

A complete planned-component breakdown lives in [`docs/roadmap.md`](docs/roadmap.md). Highlights:

- [x] **Multi-shard Kinesis** (shipped - "Read every shard" reads them all in turn)
- [x] **Pulsar** streaming (shipped - over Pulsar's WebSocket API, so no `protoc`)
- [x] **Apache ORC** read / write (shipped - `orc-rust` is on the engine's own Arrow version now)
- [x] **Arrow IPC / Feather** read / write (shipped - files and streams through the arrow crates the engine already carries)
- [x] **SFTP** source (shipped - `russh` + `russh-sftp` on the ring backend, password / key auth, host-fingerprint pin)
- [ ] **OAuth-heavy SaaS** (full Salesforce OAuth)
- [ ] **Embedded Python / Rust** code stages (current code.* family: SQL, Shell, JavaScript, WebAssembly all ship)
- [ ] **Hosted documentation site**
- [ ] **Plugin marketplace** via the connector SDK
- [ ] **In-process Native engine** - a Rust streaming / incremental executor as an alternative to shelling out to the DuckDB CLI

---

## Contributing

Contributions, issues, and ideas are welcome. Duckle is young and there is a lot of green field. Open an issue to discuss a change before a large PR, match the existing code style, and keep changes focused. Run `cargo test` and `npm --prefix frontend run build` before submitting. See [CONTRIBUTING.md](CONTRIBUTING.md).

---

## Contributors

Thanks goes to these wonderful people who contribute to Duckle ([emoji key](https://allcontributors.org/docs/en/emoji-key)):

<!-- ALL-CONTRIBUTORS-LIST:START - Do not remove or modify this section -->
<!-- prettier-ignore-start -->
<!-- markdownlint-disable -->
<table>
  <tbody>
    <tr>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/mitslabo"><img src="https://avatars.githubusercontent.com/u/176633224?v=4?s=100" width="100px;" alt="mits"/><br /><sub><b>mits</b></sub></a><br /><a href="#infra-mitslabo" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=mitslabo" title="Tests">⚠️</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/ABChristian"><img src="https://avatars.githubusercontent.com/u/4749931?v=4?s=100" width="100px;" alt="Christian"/><br /><sub><b>Christian</b></sub></a><br /><a href="#ideas-ABChristian" title="Ideas, Planning, & Feedback">🤔</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=ABChristian" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=ABChristian" title="Code">💻</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/gmacc00"><img src="https://avatars.githubusercontent.com/u/46499110?v=4?s=100" width="100px;" alt="gmacc00"/><br /><sub><b>gmacc00</b></sub></a><br /><a href="#infra-gmacc00" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=gmacc00" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=gmacc00" title="Code">💻</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/stephaneheckel"><img src="https://avatars.githubusercontent.com/u/206326846?v=4?s=100" width="100px;" alt="Stéphane Heckel"/><br /><sub><b>Stéphane Heckel</b></sub></a><br /><a href="#infra-stephaneheckel" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=stephaneheckel" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=stephaneheckel" title="Code">💻</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/ssnowball"><img src="https://avatars.githubusercontent.com/u/10828099?v=4?s=100" width="100px;" alt="Steven Snowball"/><br /><sub><b>Steven Snowball</b></sub></a><br /><a href="#infra-ssnowball" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=ssnowball" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=ssnowball" title="Code">💻</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/Pian0610"><img src="https://avatars.githubusercontent.com/u/107343201?v=4?s=100" width="100px;" alt="Suffian0610"/><br /><sub><b>Suffian0610</b></sub></a><br /><a href="#infra-Pian0610" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=Pian0610" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=Pian0610" title="Code">💻</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/add944"><img src="https://avatars.githubusercontent.com/u/288381564?v=4?s=100" width="100px;" alt="add944"/><br /><sub><b>add944</b></sub></a><br /><a href="#infra-add944" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=add944" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=add944" title="Code">💻</a></td>
    </tr>
    <tr>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/KNP-BI"><img src="https://avatars.githubusercontent.com/u/73139861?v=4?s=100" width="100px;" alt="KNP-BI"/><br /><sub><b>KNP-BI</b></sub></a><br /><a href="#infra-KNP-BI" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=KNP-BI" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=KNP-BI" title="Code">💻</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://www.linkedin.com/in/riwesley/"><img src="https://avatars.githubusercontent.com/u/13156216?v=4?s=100" width="100px;" alt="Richard Wesley"/><br /><sub><b>Richard Wesley</b></sub></a><br /><a href="#infra-hawkfish" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=hawkfish" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=hawkfish" title="Code">💻</a></td>
      <td align="center" valign="top" width="14.28%"><a href="https://github.com/micha9ski"><img src="https://avatars.githubusercontent.com/u/200447708?v=4?s=100" width="100px;" alt="micha9ski"/><br /><sub><b>micha9ski</b></sub></a><br /><a href="#infra-micha9ski" title="Infrastructure (Hosting, Build-Tools, etc)">🚇</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=micha9ski" title="Tests">⚠️</a> <a href="https://github.com/slothflowlabs/duckle/commits?author=micha9ski" title="Code">💻</a></td>
    </tr>
  </tbody>
</table>

<!-- markdownlint-restore -->
<!-- prettier-ignore-end -->

<!-- ALL-CONTRIBUTORS-LIST:END -->

This project follows the [all-contributors](https://github.com/all-contributors/all-contributors) specification. Contributions of any kind - code, docs, design, bug reports, ideas - are welcome and recognized here. Comment on any issue or PR with `@all-contributors please add @name for code, doc` and the bot opens a PR adding them.

---

## License

Licensed under either of **MIT** or **Apache-2.0** at your option.

---

<div align="center">
<sub>Built with Rust, Tauri, React, and DuckDB by <a href="https://github.com/slothflowlabs">SlothFlowLabs</a></sub>
</div>

<!-- GitHub topics, as actually set on the repo. local-first and desktop-app were deliberately removed: they framed Duckle as a laptop tool, which is the read this copy exists to avoid. Keep this list in step with the repo settings.
     cdc, change-data-capture, connectors, data-engineering, data-integration, data-orchestration, data-pipeline, data-quality, data-transformation, dataops, dbt, duckdb, elt, etl, etl-pipeline, lakehouse, low-code, no-code, parquet, reverse-etl -->
