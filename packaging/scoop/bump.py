#!/usr/bin/env python3
"""Point the Scoop manifest at a released version, hashes included.

Run from the repository root:

    python packaging/scoop/bump.py 0.9.3          # rewrite in place
    python packaging/scoop/bump.py 0.9.3 --check  # report, change nothing

The hashes come from the release's own SHA256SUMS.txt, as the Arch bump's do,
so the manifest carries the value the release publishes. Scoop checks every
download against them, and installs from this file's URL update from it, so a
release is not installable through Scoop until this has run.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "packaging" / "scoop" / "duckle.json"
REPO = "slothflowlabs/duckle"
# Scoop's architecture -> the release asset it installs.
ASSETS = {"64bit": "Duckle-windows-x64.exe", "arm64": "Duckle-windows-arm64.exe"}


def published_sums(version: str) -> dict[str, str]:
    """The release's own SHA256SUMS.txt, as {asset: sha256}."""
    url = f"https://github.com/{REPO}/releases/download/v{version}/SHA256SUMS.txt"
    try:
        with urllib.request.urlopen(url, timeout=120) as r:
            body = r.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            raise SystemExit(
                f"no SHA256SUMS.txt at v{version}. Is the release published "
                f"rather than still a draft?"
            ) from None
        raise SystemExit(f"fetching SHA256SUMS.txt for v{version}: {e}") from None
    sums: dict[str, str] = {}
    for line in body.splitlines():
        parts = line.split()
        if len(parts) == 2:
            sums[parts[1].lstrip("*")] = parts[0]
    return sums


def bumped(manifest: dict, version: str, sums: dict[str, str]) -> dict:
    out = json.loads(json.dumps(manifest))
    out["version"] = version
    for arch, asset in ASSETS.items():
        if asset not in sums:
            raise SystemExit(f"SHA256SUMS.txt at v{version} does not list {asset}")
        # Saved as duckle.exe whatever the asset is called, so the command,
        # the shim and the shortcut have one name on every architecture.
        out["architecture"][arch] = {
            "url": f"https://github.com/{REPO}/releases/download/v{version}/{asset}#/duckle.exe",
            "hash": sums[asset],
        }
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Point the Scoop manifest at a release.")
    ap.add_argument("version", help="the released version, e.g. 0.9.3")
    ap.add_argument("--check", action="store_true", help="report a difference, change nothing")
    args = ap.parse_args()
    version = args.version.removeprefix("v")
    current = json.loads(MANIFEST.read_text(encoding="utf-8"))
    new = bumped(current, version, published_sums(version))
    if new == current:
        print(f"packaging/scoop/duckle.json is at {version}, with the release's hashes")
        return 0
    if args.check:
        print(f"packaging/scoop/duckle.json differs from release v{version}")
        return 1
    MANIFEST.write_text(json.dumps(new, indent=4) + "\n", encoding="utf-8", newline="\n")
    print(f"packaging/scoop/duckle.json -> {version}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
