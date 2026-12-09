# Duckle for Python

`pip install duckle` gives you three things:

- **a Python API** for building and running pipelines as code (`import duckle`),
- **the `duckle` command**, the headless runner for CI, cron and containers,
- **an MCP server** (`duckle mcp`) so an AI agent can author, check and run pipelines.

A pipeline written in Python is the same JSON file the Duckle desktop app opens. Draw a pipeline on the canvas and run it from Python, or write one in Python and open it on the canvas to see it, debug it and trace its lineage.

**Python builds the plan; DuckDB moves the rows.** No data passes through the interpreter.

## Contents

- [Install](#install)
- [A first pipeline](#a-first-pipeline)
- [How it works](#how-it-works)
- [Sources](#sources)
- [Transforms](#transforms)
- [Sinks](#sinks)
- [Every other component](#every-other-component)
- [Expressions](#expressions)
- [Checking and running](#checking-and-running)
- [Workspaces, connections and secrets](#workspaces-connections-and-secrets)
- [Working with the desktop app](#working-with-the-desktop-app)
- [Errors and warnings](#errors-and-warnings)
- [The `duckle` command](#the-duckle-command)
- [AI agents (MCP)](#ai-agents-mcp)
- [API reference](#api-reference)

## Install

```sh
pip install duckle
```

- **Python 3.8 or newer.** Wheels ship for Linux, macOS and Windows on x86-64 and arm64. Each wheel carries a compiled Rust binary, so it is tagged per platform (`py3-none-<platform>`), not per Python version.
- **The engine comes with it.** `duckle` depends on [`duckdb-cli`](https://pypi.org/project/duckdb-cli/), published by the DuckDB Foundation, pinned to the DuckDB version the rest of Duckle is tested on. Nothing is downloaded at run time, so it works offline.
- **To use your own DuckDB build**, set `DUCKLE_DUCKDB_BIN` to its path. An explicit setting always wins.
- **To try it without installing**, `uvx duckle quickstart` scaffolds sample data and a pipeline, runs it and prints the rows.

```python
import duckle
print(duckle.__version__)
```

## A first pipeline

```python
import duckle
from duckle import col

p = (duckle.read_csv("orders.csv")
        .where((col.amount >= 20) & col.region.isin(["EU", "UK"]))
        .derive(total="round(amount * 1.2, 2)", label="f'{region}-{id}'")
        .write_parquet("out/orders.parquet"))

p.validate()                       # compile-check: no engine, no data touched
p.explain()                        # print the SQL each stage compiles to
p.run()                            # DuckDB executes it
p.save("pipelines/orders.json")    # open it in the desktop app
```

`where` keeps the rows that match, `derive` adds columns, and both take Python expressions that compile to SQL before the run starts.

## How it works

- **Each method appends a node.** Nothing executes until `run()`. Every builder method returns the pipeline, so chains read top to bottom in the order the data flows.
- **`run()` hands the whole graph to the engine.** The pipeline is written to a temporary JSON file and passed to the bundled `duckle` runner, which compiles each stage to SQL and executes it inside DuckDB. A large job costs what the SQL costs. There is no `to_pandas()` that quietly pulls rows into memory.
- **It is the desktop app's file format.** `save()` writes the JSON the canvas reads, and `from_json()` loads one the canvas wrote.
- **The fluent API builds one chain.** Each step reads the step before it. A sink has no output, so a step after a sink reads what the sink read: `.write_csv("a.csv").write_parquet("b.parquet")` writes the same rows twice. A join or a branch needs a node with two inputs or two outputs, so draw that pipeline in the desktop app and load it with `from_json()`.

## Sources

Each `read_*` function starts a new pipeline. The same methods exist on a `Pipeline` you created yourself.

| Call | Component | Reads |
|---|---|---|
| `duckle.read_csv(path, **opts)` | `src.csv` | A CSV file. Options include `hasHeader`, `delimiter`, `quoteChar`, `encoding`, `skipLines`, `nullValue`, `ignoreErrors`. |
| `duckle.read_parquet(path, **opts)` | `src.parquet` | A Parquet file. |
| `duckle.read_json(path, **opts)` | `src.json` | A JSON file. |
| `duckle.read_postgres(table, **opts)` | `src.postgres` | A Postgres table. Pass a saved connection's id as `connectionRef`, or `host`, `port`, `database`, `username`, `password`. |
| `duckle.read_duckdb(path, table, **opts)` | `src.duckdb` | A table in a DuckDB database file. |
| `pipeline.source(component, **props)` | any source | Any source component by id, for example `pipeline.source("src.mysql", ...)`. |

Options are the component's own settings, passed as keyword arguments. `duckle.describe("src.csv")` lists them. These methods pass settings through as given; only the component calls in [Every other component](#every-other-component) check them.

```python
orders = duckle.read_postgres(
    "public.orders",
    host="db.internal", database="sales", username="etl",
    password="${ENV:PGPASSWORD}",          # read from the environment at run time
)
```

## Transforms

| Method | Component | Does |
|---|---|---|
| `.where(expr)` | `xf.filter` | Keeps the rows where `expr` is true. `.filter(expr)` is the same method. |
| `.derive(**columns)` | `xf.pyexpr` | Adds a column per keyword. A name that already exists is replaced, and moves to the end. |
| `.select(*columns)` | `xf.project` | Keeps only the named columns, in that order. |
| `.rename(**mapping)` | `xf.rename` | Renames columns: `.rename(old_name="new_name")`. A renamed column moves to the end. |
| `.sort(*columns, desc=False)` | `xf.sort` | Sorts by the columns, all in one direction. |
| `.limit(n)` | `xf.limit` | Keeps the first `n` rows. |
| `.dedupe(*columns)` | `xf.distinct` | With no columns, drops rows that repeat in full. With columns, keeps one row per key, chosen deterministically. |
| `.transform(component, **props)` | any transform | Any transform component by id. |

```python
(duckle.read_csv("orders.csv")
    .where("status == 'paid' and amount is not None")
    .derive(band="'high' if amount > 50 else 'low'", amount=col.amount.round(2))
    .select("id", "region", "amount", "band")
    .rename(region="market")
    .sort("amount", desc=True)
    .limit(100)
    .write_csv("top_orders.csv")
    .run())
```

## Sinks

| Method | Component | Writes |
|---|---|---|
| `.write_csv(path, **opts)` | `snk.csv` | A CSV file. |
| `.write_parquet(path, **opts)` | `snk.parquet` | A Parquet file. Options include `mode`, `compression`, `compressionLevel`, `partitionBy`, `rowGroupSize`. |
| `.write_json(path, **opts)` | `snk.json` | A JSON file. |
| `.sink(component, **props)` | any sink | Any sink component by id. |

## Every other component

Every component Duckle can run is reachable from Python. A component id maps onto an attribute path:

| Component id | Python |
|---|---|
| `src.salesforce` | `duckle.src.salesforce(...)` |
| `xf.geo.reproject` | `duckle.xf.geo.reproject(...)` |
| `snk.salesforce.bulk` | `duckle.snk.salesforce.bulk(...)` |

Called from `duckle`, a component starts a new pipeline. Called on a pipeline, it appends to that chain:

```python
(duckle.src.salesforce.bulk(connectionRef="salesforce",
                            query="SELECT Id, Name FROM Account")
    .qa.unique(columns=["Id"])
    .write_parquet("accounts.parquet")
    .run())
```

`connectionRef="salesforce"` uses the connection saved in the workspace as `connections/salesforce.json`, for example one created in the desktop app, so no credential appears in the code.

The top-level groups are `src` (sources), `xf` (transforms), `snk` (sinks), `qa` (quality checks), `ctl` (control flow) and `code` (custom code).

Settings are keyword arguments, named as in the component's form. To find a component and its settings:

```python
duckle.component_ids(kind="source", contains="sales")    # ids, filtered
print(duckle.describe("snk.salesforce.bulk"))             # summary and settings
print(duckle.snk.salesforce.bulk.help)                    # the same, from the attribute
dir(duckle.xf)                                            # what is under a group
```

`kind` is one of `source`, `transform`, `sink`, `quality`, `control` or `custom`.

Called this way, a component checks its settings: one the catalog does not list raises a **`UserWarning`**, with a did-you-mean when a listed name is close, and is still passed through. It is not an error because the catalog does not describe every setting a component reads. The warning matters because a mistyped setting does not fail at run time: the engine falls back to a default, so `condition=` instead of `predicate=` gives a filter that passes every row. `source()`, `transform()` and `sink()` take any component id too, but do not check settings.

## Expressions

`where()` and `derive()` take an expression, written either as a **string of Python** or with the **`col` builder**. Both compile to the same DuckDB SQL at plan time. Nothing is evaluated row by row in Python.

### As a string

```python
.where("amount >= 20 and region in ('EU', 'UK')")
.derive(total="round(amount * 1.2, 2)",
        label="f'{region}-{id}'",
        band="'high' if amount > 50 else 'low'")
```

A string supports everything below, including `and`, `or`, `not`, the conditional expression and f-strings, which the `col` builder cannot express with operators.

| Supported | Compiles to |
|---|---|
| Column names: `amount`, `region` | `"amount"`, `"region"` |
| A name that is not an identifier, in backticks: `` `order id` ``, `` `2024 sales` `` | `"order id"`, `"2024 sales"` |
| Numbers, strings, `True`, `False`, `None` | literals; `None` is `NULL` |
| `+ - * / // % **` | arithmetic; `//` and `%` keep Python's rounding and sign rules |
| `== != < <= > >=` | comparisons |
| `and`, `or`, `not` | `AND`, `OR`, `NOT` |
| `a if cond else b` | `CASE WHEN ... END` |
| `x in (...)`, `x not in (...)` | `IN`, `NOT IN` |
| `x is None`, `x is not None` | `IS NULL`, `IS NOT NULL` |
| f-strings: `f'{first} {last}'` | `concat(...)` |
| `len`, `abs`, `round` | `length`, `abs`, `round` |
| `int`, `float`, `str`, `bool` | casts; a value that cannot convert becomes `NULL`, and `int` truncates toward zero as Python does |
| `min(a, b, ...)`, `max(a, b, ...)` | `least`, `greatest` |
| `.upper()`, `.lower()`, `.strip()`, `.lstrip()`, `.rstrip()`, `.title()` | string functions |
| `.replace(a, b)`, `.startswith(s)`, `.endswith(s)`, `.zfill(n)`, `.split(sep)` | string functions |

Anything without an exact SQL equivalent is **refused, with the construct named**, rather than run some slower way: `lambda`, comprehensions, attribute access, indexing, assignment, `str.format` (use an f-string), f-string format specifiers, `sum`/`any`/`all`/`sorted`/`list`/`set` (use an aggregate component), and `open`, `eval`, `exec`, `__import__`, `input`.

In a backticked name, write a literal backtick twice: `` `say ``hi``` ``.

### With `col`

```python
from duckle import col, lit, when

eu_only = col.region.isin(["EU", "UK"])        # name a fragment once
p.where(eu_only & (col.amount >= 20))           # reuse it anywhere
p.derive(band=when(col.amount > 50, "high", "low"))
p.where(col["order id"] > 1000)                 # a name with a space
```

`col.name` or `col["any name"]` is a column. Python cannot overload `and`, `or` and `not`, so `col` uses **`&`, `|` and `~`**, and because those bind tighter than comparisons, **parenthesise each side**: `(col.a > 1) & (col.b < 2)`. Using `and`/`or`/`not` on a `col` expression raises a `TypeError` that says so.

| `col` expression | Meaning |
|---|---|
| `+ - * / // % **`, unary `-` | arithmetic |
| `== != < <= > >=` | comparisons |
| `&`, `\|`, `~` | and, or, not |
| `.is_null()`, `.is_not_null()` | `is None`, `is not None` |
| `.isin(values)`, `.not_in(values)` | membership; needs at least one value |
| `.round(digits=0)`, `.abs()` | numbers |
| `.upper()`, `.lower()`, `.strip()`, `.title()`, `.length()` | strings |
| `.replace(old, new)`, `.startswith(s)`, `.endswith(s)`, `.zfill(width)` | strings |
| `.as_int()`, `.as_float()`, `.as_str()` | casts |
| `lit(value)` | a literal, where a bare value would be ambiguous |
| `when(condition, then, otherwise)` | the conditional expression |

`str(expr)` shows the expression text that will be compiled. To see the SQL, call `explain()` on the pipeline.

## Checking and running

| Method | Does |
|---|---|
| `.validate()` | Compiles every stage without opening a source or writing a sink, so it needs no engine, no credentials and no network. Raises `DuckleError` naming what failed. It does not yet catch every missing required setting, so a clean `validate()` is not proof that a run will succeed. |
| `.sql()` | Returns the compiled SQL, one entry per stage. Compiles only. |
| `.explain()` | Prints that SQL, one block per stage. |
| `.run(quiet=False)` | Executes the pipeline in DuckDB and prints the runner's per-stage report. Raises `DuckleError`, with the runner's output, if it fails. |
| `.save(path)` | Writes the pipeline JSON. |
| `.to_dict()`, `.to_json(indent=2)` | The pipeline as a dict or a JSON string. |

Every one of these returns the pipeline, except `sql()`, `to_dict()` and `to_json()`, so they chain: `p.validate().run()`.

## Workspaces, connections and secrets

A **workspace** is the folder that holds a project: pipelines under `pipelines/`, saved connections, incremental-load state, and run logs under `logs/`. `${workspace}` in a setting resolves to it.

- A `Pipeline` uses **the current directory** unless you pass `workspace=`. It is passed to the runner explicitly, so incremental watermarks are kept between runs rather than written somewhere temporary.
- `from_json(path)` finds the workspace that **owns the file**: it walks up from the file to the folder holding `duckle.json` or `repository.json`. Pass `workspace=` to override.
- **Saved connections** are used by id: `connectionRef="warehouse"` reads `connections/warehouse.json` from the workspace, so credentials stay there rather than in your code. Encrypted fields are decrypted with the workspace's key.
- **Secrets** go in as `${ENV:NAME}` and are filled in when the pipeline runs, so they never reach the JSON file. Each name is looked up in the environment first, then in the workspace's `secrets.env`, then in its encrypted `secrets.enc`. A name found nowhere is left as written, and the runner says so. `${VAULT:...}` reads from the command set in `DUCKLE_VAULT_COMMAND`.
- **Resources:** `DUCKLE_THREADS` sets DuckDB's thread count, `DUCKLE_MEMORY_LIMIT` (for example `24GB`) its memory limit, and `DUCKLE_TEMP_DIR` where it spills to disk. Set them in the environment before `run()`.

## Working with the desktop app

The desktop app is where you design, debug and inspect a pipeline; Python is for code-first work and automation. They share one file format, so a pipeline moves between them unchanged.

```python
p.save("my-workspace/pipelines/orders.json")      # listed in the app's project tree
duckle.from_json("my-workspace/pipelines/orders.json").run()
```

The desktop app lists every pipeline file in a workspace, so a pipeline saved inside one shows up there. `from_json()` loads every node and edge, including joins and branches you drew on the canvas. Methods you call afterwards continue from the last node in the file that is not a sink.

## Errors and warnings

| What | When |
|---|---|
| `duckle.DuckleError` (a `RuntimeError`) | A pipeline did not compile, a run failed, or the runner could not start. The message carries the engine's own explanation. |
| `UserWarning` | A component called through its attribute path, such as `duckle.xf.filter(...)`, got a setting its catalog entry does not list. See [Every other component](#every-other-component). |
| `AttributeError` | No component has that id, for example `duckle.src.salesforc`. The message suggests the nearest ids. |
| `TypeError` | `and`, `or`, `not` or `if` was used on a `col` expression. Use `&`, `\|`, `~` or `when()`. |
| `ValueError` | `isin()` or `not_in()` got an empty list. |

## The `duckle` command

The same package puts a `duckle` command on your PATH: the headless runner, the one that runs pipelines in CI, cron and containers.

```sh
duckle --pipeline pipelines/orders.json     # run one pipeline
duckle validate                             # compile-check every pipeline under ./pipelines
duckle validate --json                      # machine-readable, for a build step
duckle quickstart                           # sample data, a pipeline, a run
duckle --help                               # everything else
```

Exit codes are stable and safe to gate CI on: `0` success, `1` a real finding (a pipeline failed or did not compile), `2` the runner could not start (bad usage, unreadable file, missing engine).

## AI agents (MCP)

The package is also an MCP server, so an agent can discover components, create a pipeline that compiles, run it, and get column-level lineage back:

```json
{ "mcpServers": { "duckle": { "command": "uvx", "args": ["duckle", "mcp"] } } }
```

With the package installed, `"command": "duckle-mcp"` with no arguments works the same way.

`duckle quickstart` also leaves a `.mcp.json` in its folder, so Copilot in VS Code, Copilot CLI and Claude Code opened there find the server. The [MCP guide](current/mcp.md#github-copilot) sets it up for GitHub Copilot, the cloud agent included.

## API reference

### Starting a pipeline

| Function | Returns |
|---|---|
| `duckle.read_csv(path, **opts)` | A new `Pipeline` reading a CSV file. |
| `duckle.read_parquet(path, **opts)` | A new `Pipeline` reading a Parquet file. |
| `duckle.read_json(path, **opts)` | A new `Pipeline` reading a JSON file. |
| `duckle.read_postgres(table, **opts)` | A new `Pipeline` reading a Postgres table. |
| `duckle.read_duckdb(path, table, **opts)` | A new `Pipeline` reading a table from a DuckDB file. |
| `duckle.from_json(path_or_dict, workspace=None)` | A `Pipeline` loaded from a pipeline file or dict. |
| `duckle.<group>.<component>(**props)` | A new `Pipeline` starting with that component. |

### `duckle.Pipeline(name="pipeline", workspace=None)`

| Member | Description |
|---|---|
| `name` | The pipeline's name, written into the JSON. |
| `workspace` | The workspace folder; the current directory by default. |
| `read_csv`, `read_parquet`, `read_json`, `read_postgres`, `read_duckdb`, `source` | Append a source. See [Sources](#sources). |
| `where` / `filter`, `derive`, `select`, `rename`, `sort`, `limit`, `dedupe`, `transform` | Append a transform. See [Transforms](#transforms). |
| `write_csv`, `write_parquet`, `write_json`, `sink` | Append a sink. See [Sinks](#sinks). |
| `src`, `xf`, `snk`, `qa`, `ctl`, `code` | Component groups bound to this pipeline: a component called through them appends to the chain. |
| `validate()`, `sql()`, `explain()`, `run(quiet=False)` | Check and run. See [Checking and running](#checking-and-running). |
| `save(path)`, `to_dict()`, `to_json(indent=2)` | Write or export the pipeline JSON. |

### Expressions

| Name | Description |
|---|---|
| `duckle.col` | `col.name` or `col["name"]` gives a column as an `Expr`. |
| `duckle.lit(value)` | A literal `Expr`: a number, string, bool, `None`, or a list or tuple of those. |
| `duckle.when(condition, then, otherwise)` | The conditional expression as an `Expr`. |
| `duckle.Expr` | An expression. Combine with operators; `str()` gives its source text. |

### Discovery

| Function | Returns |
|---|---|
| `duckle.component_ids(kind=None, contains=None)` | Sorted component ids, optionally filtered by kind or by a substring of the id. |
| `duckle.describe(component_id)` | A readable summary of a component and its settings, or the nearest ids if there is no such component. |

### Other

| Name | Description |
|---|---|
| `duckle.DuckleError` | Raised when a pipeline does not compile, a run fails, or the runner cannot start. |
| `duckle.__version__` | The package version. |
