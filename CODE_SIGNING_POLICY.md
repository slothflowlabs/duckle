# Code signing policy

Free code signing provided by [SignPath.io](https://about.signpath.io), certificate by [SignPath Foundation](https://signpath.org).

## What is signed

The Windows downloads on the [releases page](https://github.com/slothflowlabs/duckle/releases): `Duckle-windows-x64.exe` and `Duckle-windows-arm64.exe`. Signing starts with the first release after SignPath Foundation's certificate is issued; earlier releases are unsigned.

They are built from this repository's source by GitHub Actions ([`release.yml`](.github/workflows/release.yml)) on GitHub-hosted runners, and signed in the same workflow run that built them, so each signature traces back to the commit and the run that produced the file. Every release's signing request is approved by hand.

Not signed: the macOS and Linux binaries (Authenticode is a Windows signature), and the helper programs the desktop app carries inside it and extracts when it runs (`duckle-runner`, `duckle-mcp`, `duckle-lance`, `duckle-delta`).

## Team roles

- **Committers and reviewers:** [Sourav Roy](https://github.com/SouravRoy-ETL). Changes from anyone else arrive as pull requests and are reviewed before they are merged.
- **Approvers:** [Sourav Roy](https://github.com/SouravRoy-ETL)

## Privacy policy

Duckle has no telemetry and no analytics. This program will not transfer any information to other networked systems unless specifically requested by the user or the person installing or operating it, with one exception, the update check:

- **Update check.** About three seconds after the desktop app starts, it asks GitHub's API (`api.github.com`) for the list of Duckle releases, so it can tell you when a newer version is out. The request carries nothing about you, your machine or your work beyond what any web request carries: your IP address, and the user agent `duckle-app`.

Everything else happens because you asked for it:

- Updating from the app downloads the new release and its `SHA256SUMS.txt` from GitHub.
- Installing an engine downloads it from its publisher: DuckDB, llama.cpp, and uv (for dbt) from their GitHub releases, and the local assistant's model from Hugging Face.
- Building a pipeline for Linux on Windows or macOS downloads DuckDB for Linux from DuckDB's GitHub releases.
- A pipeline that needs a DuckDB extension downloads it from DuckDB's extension repository the first time.
- A workspace with a git remote shows that remote's CI status in the top bar, read from GitHub or GitLab.
- A pipeline, connection or setting reaches the systems it names: your databases, APIs, cloud storage, AI providers and servers.
