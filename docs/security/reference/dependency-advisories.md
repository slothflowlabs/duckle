# Dependency advisories

Every known advisory affecting a crate or an npm package in Duckle's dependency
tree, what it can and cannot reach in this codebase, and what would let the entry
be removed.

Scanning runs on every push and pull request (`supply-chain` job in
`.github/workflows/ci.yml`) and on a weekly schedule, so an advisory published
against an existing dependency is found without anyone re-running anything. A
new advisory fails the build. The entries below are the only ones that do not,
and each is listed with a pointer here: a crate's in `.cargo/audit.toml`, an npm
package's in `frontend/scripts/audit-gate.mjs`.

**Review date: 2026-12-07.** The list is re-checked then whether or not anything
has changed upstream, because "no fix yet" ages badly without a date on it.

---

## Why anything is accepted at all

An advisory with a fix available is not accepted; it is fixed. Everything below
has no upgrade to take - in each case the crate that pulls it in is already at
its newest published version. The alternative to an accounted-for exception list
is a scanner that is permanently red, which is a scanner nobody reads.

Two questions decide each entry:

1. **Is there a fix?** If yes, take it. None of the below has one.
2. **Is the vulnerable code path reachable from Duckle?** This is not a way of
   talking the risk down - where the answer is "yes, narrowly", it says so.

---

## RUSTSEC-2023-0071 - `rsa` 0.9.10, Marvin timing sidechannel

**Severity as published:** medium (5.9). **Fix available:** 0.10.0, which
Duckle's own use is on. The 0.9.10 copy left has no upgrade to take yet.

A timing sidechannel in RSA private-key operations that can, given enough
chosen-ciphertext decryptions and timing measurements, recover the key.

**Duckle's own use is fixed.** The Snowflake key-pair path in
`crates/duckdb-engine/src/lib.rs`, the `jsonwebtoken` signing behind it and the
SFTP client's `russh` are on `rsa` 0.10, which is constant-time. Before it,
`jsonwebtoken` signed the Snowflake JWT with `rsa` 0.9 as well.

**What is left: the optional `duckle-lance` sidecar.** `rsa` 0.9.10 comes in
through `lance-io` and `opendal`, whose `reqsign` 3 signs the sidecar's own
credential requests to Google and Azure.

**Reachability: not reachable.** It signs claims the sidecar builds itself, on
the machine it runs on. Nothing an attacker sends is decrypted or signed, and
recovering the key needs many operations on input the attacker chooses.
`duckle-lance` is a separate sidecar binary and is not part of the engine, the
runner or the desktop app.

**Removed when:** `lancedb` takes a `lance-io` release on `reqsign` 4, which no
longer uses `rsa`. `opendal` 0.60 has moved; `lance-io` 15 has not.

---

## RUSTSEC-2026-0194, -0195 - `quick-xml` 0.40.1

**Severity as published:** denial of service. **Fix available:** 0.41.0+, and
Duckle's direct dependency is already past it.

Quadratic run time checking a start tag for duplicate attributes, and unbounded
namespace-declaration allocation in `NsReader`.

**Reachability: not from pipeline input.** Duckle's own XML reading - the
streaming XML source, the XML sink, SQL Server XML columns - is on `quick-xml`
0.42, which contains both fixes. The vulnerable copy comes only through the
optional `duckle-lance` sidecar: `quick-xml` 0.40.1, via `lance-namespace-impls`
under `lancedb` 0.40, where it parses the responses of Azure's own credential
endpoint (`credentials/azure.rs`, the Azure credential vendor) - not a document
a pipeline was pointed at. `duckle-lance` is a separate sidecar binary and is not
part of the engine, the runner or the desktop app.

`lancedb` 0.38 also carried 0.39.4, via `object_store` under `datafusion`; the
move to 0.40 removed that copy.

**Removed when:** `lancedb` takes a `lance-namespace-impls` release built on
`quick-xml` 0.41+.

---

## RUSTSEC-2026-0387 - `crypto-bigint` 0.5.5, timing variability

**Is there a fix?** On 0.7.6, which `crypto-bigint`'s other copy here is already on.
This copy is pinned by `jsonwebtoken` 11.1.0, the newest release, through `p256` and
`p384` 0.13.

**Is it reachable?** No. The flaw leaks through operations on secret integers, and
`p256` and `p384` serve the ES256 and ES384 algorithms. Duckle uses RS256 only:
Snowflake key-pair auth signs with it, and OIDC verification refuses any other
algorithm (`crates/duckle-runner/src/oidc.rs`). RSA goes through the `rsa` crate.

**Remove when:** `jsonwebtoken` moves to `p256` and `p384` releases on `crypto-bigint`
0.7.6 or later.

---

## RUSTSEC-2026-0391 - `zstd` 0.13.3, abandoned stream on a reused context

**Is there a fix?** On 0.14.3, which Duckle's own use of `zstd` is on, and `zip` since
9.0.5. This copy is pinned by `parquet`, `arrow-ipc`, `rskafka` and `orc-rust`, and by
`lance-encoding` and `vortex-zstd` in the optional `duckle-lance` sidecar.

**Is it reachable?** No. The flaw is in the `with_context` constructors of the stream
encoders and decoders, which reuse a context a previous stream may have left dirty. No
dependency calls one. `parquet` and `arrow-ipc` reuse a context through `zstd::bulk`,
which the advisory does not cover, and `orc-rust` compresses through it too; `rskafka`
builds a fresh `Decoder::new` for each stream, and `orc-rust` one for each ORC block.

**Remove when:** the crates above reach `zstd` 0.14.3 or later.

---

## RUSTSEC-2026-0403 - `zstd-safe` 7.2.1, stale memory after a failed legacy frame

**Is there a fix?** On 8.2.0. This copy is the one `zstd` 0.13.3 requires, so it goes
when that does.

**Is it reachable?** No. The memory reaches a caller only through
`zstd::stream::write::Decoder`, and the advisory itself clears `stream::read::Decoder`,
`decode_all` and the bulk API. No dependency uses the write decoder: `rskafka`, `orc-rust`
and `parquet`'s command-line tools read through `Decoder::new`, and the rest use the bulk API.

**Remove when:** `zstd` 0.13.3 leaves the tree, as above.

---

## RUSTSEC-2026-0620 - `curve25519-dalek` 4.1.3, scalar multiplication in the AVX-512 backend

**Is there a fix?** On 5.1.0, and Duckle's 5.x copy took it: 5.0.0, through `ed25519-dalek` 3
in `russh` (SFTP and SSH) and the runner, is now 5.1.0. This copy, 4.1.3, is what
`ed25519-dalek` 2.2.0 requires, and 4.x has no patched release. It comes through `nkeys`
0.4.5, which `async-nats` requires (its newest release, 0.53.0, still asks for `nkeys` ^0.4),
and through `jsonwebtoken` 11.1.0. `jsonwebtoken` 12.0.0 has moved to `ed25519-dalek` 3, but
it is a major release, and the `nkeys` path keeps 4.1.3 in the tree either way.

**Is it reachable?** No. The flawed code is the AVX-512 IFMA backend, which 4.1.3 selects
only under `cfg(all(curve25519_dalek_backend = "simd", nightly))`, and its build script sets
`nightly` only when the compiler is a nightly rustc. Every Duckle build is on stable:
`rust-toolchain.toml` pins `stable`, and CI and the release use
`dtolnay/rust-toolchain@stable`. The 5.x line enables the backend on a stable rustc from
1.89, which is why that copy was upgraded instead.

**Remove when:** `async-nats` takes `nkeys` 0.6 and `jsonwebtoken` moves to 12, both on
`ed25519-dalek` 3. The entry is wrong at once if Duckle ever builds with a nightly rustc.

---

## GHSA-fc5q-39xc-vjpf - `picomatch` 4.0.7, ReDoS through repeated extglobs

**Is there a fix?** No. The advisory covers every release up to 4.0.7, which is the
newest, and names no patched version. `vite` requires it, directly and through
`tinyglobby` and `fdir`, and the newest `vite` (8.3.8) still requires `picomatch`
^4.0.7. npm's only way round it is going back to `vite` 6.2.7, a major version
down, which is not a fix.

**Is it reachable?** Not from anything Duckle ships. `picomatch` turns glob patterns
into regular expressions for `vite`, which builds the frontend and serves it in
development. It is in neither built bundle, the desktop's or the web edition's, no
frontend source imports it, and `frontend/vite.config.ts` has no extglob pattern.
A pattern that slowed it down would slow a developer's build, nothing more.

**Remove when:** `picomatch` publishes a fix. The skip ends by itself then:
`frontend/scripts/audit-gate.mjs` fails again as soon as `npm audit fix` can fix
the advisory without a major version, and running it, then dropping the skip, is
the next step. The skip lives in that script because npm audit keeps no ignore
list of its own.

---

## Informational warnings

`cargo audit` also reports unmaintained, unsound and yanked crates. These do not
fail the build, because "the author stopped publishing" is not by itself a
vulnerability and treating it as one trains people to skip the output. They are
reviewed on the same date as the list above. The current set is dominated by the
`unic-*` family (transitive, via the Unicode identifier tables) and `glib` 0.18
(transitive, via the Linux desktop toolchain).

---

## Related

* [Supply chain assurance](../explanation/supply-chain-assurance.md) - SBOM,
  provenance, and how a release is built
* [Vulnerability reporting and patching](../how-to/vulnerability-reporting-patching.md)
* [Trust boundary and threat model](../explanation/trust-boundary-and-threat-model.md)
