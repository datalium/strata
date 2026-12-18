# Stability and support

What Datalium Strata promises from `1.0.0` on: what a release may change, how we retire an API, which formats every 1.x version keeps reading, what we support and where to get help.

It covers the NuGet packages `Datalium.Strata*`, the crates `datalium-strata*` and the `strata` CLI. They share one version and are released together.

## The promise

**From `1.0.0`, no 1.x release breaks the public API, a wire format or a settings key.** A minor version adds; a patch version fixes. Anything that has to break waits for 2.0.

| Version | What it may do |
|:--|:--|
| Patch (`1.0.1`) | Fix bugs and security issues. No new API. |
| Minor (`1.1.0`) | Add API, settings, Cargo features and wire-format versions; deprecate what it replaces; raise the minimum Rust version (below). Nothing breaks. |
| Major (`2.0.0`) | Remove what was deprecated, and make the breaking changes that waited for it. |
| Pre-release (`1.1.0-rc.1`) | The same as the version it previews. It may still change before that version ships. |

**`1.0.0` is the one exception.** `0.9.0` promised no breaking change, and `1.0.0` breaks the API once, on purpose: a review of every public item in both engines, so that 1.x can grow without breaking you. Every break is in the [changelog](CHANGELOG.md)'s "Upgrading" section, with its fix. The review is [design/52](design/52-API-Review-1.0.md).

### What it covers

- **The public API** of every package and crate: every public type, member, function, trait and constant, in both languages, at its documented path.
- **The extension points you implement:** the checkpoint, history, memory and blob store traits and interfaces, run observers, tools and tool middleware, `ChatClient` and `Embedder`. A method added to one in 1.x comes with a default that keeps the old behaviour (or says the store doesn't support it), so your implementation keeps compiling.
- **The store author kit:** the helpers a store of your own uses to refuse and report exactly as Strata's stores do (Rust's `store` and `memory` functions; .NET's `ThreadLeases`, `CheckpointTimestamps` and `MemoryRecords`), and their messages, which the shared fixtures in `schema/fixtures/` pin.
- **Cargo features:** the names and defaults of `datalium-strata-ai`'s `openai` and `anthropic`, and `datalium-strata-mcp`'s `stdio` and `http`. 1.x only adds features.
- **The wire formats** in [schema/](schema/README.md): checkpoints, graph definitions, history records and memory records, specified by [STRATA-SPEC-005](design/Arch-Specs/STRATA-SPEC-005.md). See "Wire formats" below. The flow file and the node-type manifest ([STRATA-SPEC-007](design/Arch-Specs/STRATA-SPEC-007.md)) are in `schema/` too, but no 1.0 engine reads them. They join this promise in the release that ships the flows layer.
- **Settings keys:** every `Strata:*` configuration key in .NET and every settings field in Rust, and what each value means ([design/35](design/35-Hosting-Integration.md), "Settings keys").
- **Telemetry names:** metric names, span names and run-event kinds. A dashboard or an alert built on them keeps working. New ones are added in minor versions.
- **The `strata` CLI:** its commands, its flags and its `--json` output.

### What it doesn't cover

- **Anything hidden from the docs:** a Rust item marked `#[doc(hidden)]`, and the old paths kept for code written before 1.0 (for example `datalium_strata::checkpoint::CheckpointStore`; use `store::CheckpointStore`). 2.0 removes those paths.
- **`internal` .NET members and the Rust `test-hooks` feature,** which are for Strata's own tests.
- **The database layout beyond what the schema specifies:** table and index names, scripts and SQL are the stores' to change. A store migrates its own database forward (below).
- **Text meant for people:** error and log messages (except the store author kit's, above), `Debug` / `ToString` output, and the CLI's human-readable output. Match on error types and codes, not on text.
- **Behaviour that was a bug.** Fixing it isn't a break, even if code relied on it. The changelog says what changed.
- **Performance.** Releases aim to get faster, and [benchmarks/RESULTS.md](benchmarks/RESULTS.md) records each full run, but numbers aren't promised.

### Other libraries in the API

Some public signatures use another library's types. Each one ties Strata 1.x to that library's major version, so the list is short and fixed for 1.x:

- **Rust:** `serde` 1, `serde_json` 1, `tokio` 1, `futures-core` 0.3, `tokio-util` 0.7 (`CancellationToken`), `chrono` 0.4, `tracing` 0.1, `tokio_postgres::Client` in the Postgres stores' `from_client`, and `deadpool_postgres::Pool` 0.14 in the deprecated `PostgresMemoryStore::from_pool`, until 2.0 removes it.
- **.NET:** the BCL, the `Microsoft.Extensions.*` abstractions, `Microsoft.Extensions.AI.Abstractions` 10.x, and the connection types the stores accept from you: Npgsql's `NpgsqlDataSource`, and StackExchange.Redis's `IDatabase`, `IConnectionMultiplexer` and `ConfigurationOptions`.

A new major version of one of these is a Strata 2.0, not a 1.x break. No other library's type is added to the public API in 1.x.

Rust's metrics go through the `metrics` crate's global facade, at version 0.24. A recorder you install, such as a Prometheus exporter, receives Strata's metrics only if it uses `metrics` 0.24 too, so that version is part of the API as well. Strata 1.x stays on it. If it ever moves, it moves in a minor version, never a patch, and the changelog says so.

## How we retire an API

1. **Deprecate it first.** It's marked `#[deprecated]` (Rust) or `[Obsolete]` (.NET), with a note naming what to use instead, so your compiler tells you.
2. **Keep it working for the rest of 1.x.** A deprecated item still compiles and still behaves as documented.
3. **Remove it only in 2.0,** and only if it was deprecated in a released 1.x version first.

The changelog lists every deprecation in its "Deprecated" section, and every break of a major version in "Upgrading", each with what to change.

A rename works the same way. In Rust the old name stays as a deprecated alias. In .NET a rename is a break, so 1.x adds the new name beside the old one, deprecated.

## Wire formats

A thread outlives a deployment: a checkpoint written today may be resumed by next year's version. So:

- **Every 1.x version reads everything an earlier version wrote,** from `0.9.0-preview.1` on: every checkpoint, graph definition, history record and memory record version, and every database at an older schema version. Dropping a format version is a 2.0 change.
- **A version writes the lowest format version that can say what it has to say.** A graph that uses nothing new writes what it always wrote.
- **A version refuses what it doesn't know.** A checkpoint, definition or database newer than the build is an error, never a guess.
- **Databases move forward only.** A store migrates an older database when it opens it (unless you tell it not to, or open it read-only), one recorded step at a time. Redis has no migrations: every process writing to a prefix must run a current version.
- **Either engine reads what the other wrote.** A cross-engine test checks it on every change.

**Upgrade every reader before any writer uses something new:** deploy the new version everywhere a thread is read (workers, APIs, the CLI), then turn on the feature that writes a new format version. Each changelog entry lists the highest versions that release writes and reads. The rules in full are in [schema/README.md](schema/README.md), "Compatibility".

## What's supported

| | Supported | Notes |
|:--|:--|:--|
| **.NET** | .NET 10 | 1.x keeps .NET 10 for as long as Microsoft supports it. A later 1.x may also target a newer .NET. |
| **Rust** | 1.88 or later (edition 2024) | With Cargo's Rust-version-aware resolver (`resolver = "3"`, the default for an edition 2024 project), which picks dependency versions your Rust supports. With an older resolver, a dependency's newest version may need a newer Rust. CI compiles every crate and the CLI with the minimum version on every change. A minor version may raise the minimum Rust version, with a note in the changelog. A patch version never does. |
| **PostgreSQL** | 16 | The version CI tests against. The memory store needs the `pgvector` extension. |
| **Redis** | 8 | The version CI tests against. The memory store needs Redis's query engine. |
| **SQLite** | Bundled | Both engines ship their own SQLite, so nothing needs installing. |
| **The `strata` CLI** | Linux x86-64 and ARM64, macOS x86-64 and ARM64, Windows x86-64 | Built for each release, each binary statically linked. Other platforms can build it from source. |

**Fixes go to the latest 1.x minor version,** as a patch release. Security fixes also go to the minor version before it, for 3 months after the next one is released. [SECURITY.md](SECURITY.md) says how to report a vulnerability.

A pre-release (`-rc.N`, `-preview.N`) gets no fixes once the version it previews is out: upgrade to the release.

## Getting help

- **Community support:** [GitHub issues](https://github.com/datalium/strata/issues) for bugs and feature requests, and [discussions](https://github.com/datalium/strata/discussions) for questions. We read both, with no promised response time.
- **Security issues:** never in a public issue. See [SECURITY.md](SECURITY.md).
- **Paid support:** Datalium offers support contracts with response times, help taking Strata to production, and architecture reviews. See [strata.datalium.ai](https://strata.datalium.ai).
