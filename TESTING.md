# Testing

How Datalium Strata is tested: the kinds of test, how to run each, what CI runs on every change, and what a change has to come with. [CONTRIBUTING.md](CONTRIBUTING.md) has the quick start; this page has the rest.

Strata is two engines, Rust and .NET, that must behave the same and read each other's data. Most of what follows exists to prove that: the same test in both engines, fixtures both engines read, and a test in which each engine continues what the other wrote.

## The kinds of test

### Unit and integration tests, per engine

- **Rust:** unit tests next to the code (`#[cfg(test)]` in `src/`), integration tests in each crate's `tests/`, and doc tests. The workspace is `rust/`: `datalium-strata` (`rust/strata-core`), `-memory`, `-cloud`, `-host`, `-ai`, `-mcp` and `-macros`.
- **.NET:** one xUnit project, `dotnet/tests/Datalium.Strata.Tests`, with a folder per package (`Backends/`, `Cloud/`, `Hosting/`, `AI/`, `Mcp/`, `Memory/`, `Scheduling/`, `Tools/`) and the engine's tests at its root. `dotnet/tests/PackageSmoke` is an app that uses Strata only as packages (see "Packaging checks").
- **The examples:** `examples/rust-agent` and `examples/dotnet-agent.tests` each test their agent.

### Parity: the same test in both engines

Every behaviour is built in both engines, so every test of a behaviour has a twin in the other engine.

- **Files** have the same words: `rust/strata-core/tests/durable_execution.rs` and `dotnet/tests/Datalium.Strata.Tests/DurableExecutionTests.cs`, `end_thread.rs` and `EndThreadTests.cs`, `nested_interrupts.rs` and `NestedInterruptTests.cs`.
- **Tests** have the same sentence for a name: `snake_case` in Rust, the same words in `Pascal_Snake_Case` in .NET.

  | Rust | .NET |
  |:--|:--|
  | `a_crash_mid_run_is_recovered_and_the_node_in_flight_runs_again_with_the_same_key` | `A_Crash_Mid_Run_Is_Recovered_And_The_Node_In_Flight_Runs_Again_With_The_Same_Key` |
  | `ending_an_interrupted_thread_writes_an_ended_checkpoint_where_it_stood` | `Ending_An_Interrupted_Thread_Writes_An_Ended_Checkpoint_Where_It_Stood` |
  | `first_success_reduces_as_soon_as_one_branch_succeeds_and_cancels_the_rest` | `First_Success_Reduces_As_Soon_As_One_Branch_Succeeds_And_Cancels_The_Rest` |

- **Where the languages differ, the words do too,** and the test says so: a Rust panic is a .NET exception (`a_panic_out_of_a_node_…` and `An_Exception_Out_Of_A_Node_…`), and a Rust-only API has a Rust-only test.

A change to one engine's test comes with the same change to its twin, in the same pull request. [STRATA-SPEC-006](design/Arch-Specs/STRATA-SPEC-006.md), "Conformance", maps the engine's rules to their twin tests and lists the rules tested in one engine only.

### Shared fixtures

`schema/fixtures/` holds JSON that both engines' tests read directly, so one file pins one behaviour for both. They are tests both engines pass, not a format Strata writes. The kinds:

| Fixtures | What they pin | Read by |
|:--|:--|:--|
| `*.sample.json`, `checkpoint-lifecycle/` | Each record's bytes: a round trip reproduces the file exactly, and a run writes the checkpoint a lifecycle fixture holds, one for each checkpoint version | the engines' schema and run tests, the CLI |
| `checkpoint-log/`, `checkpoint-query/`, `history-log/` | The stores: tables and columns, encoded rows (deltas, offloaded values), schema versions, listing and read-only refusals | each store's tests, the CLI |
| `graph-validation/`, `graph-export/` | What validation reports, and what a graph exports | both validators, `strata graph validate` |
| `idempotency-key/` | Which node a recovery runs, under which key | `durable_execution.rs`, `DurableExecutionTests.cs` |
| `scheduler/` | Admission, priorities, reservations, tenant limits, shedding | `scheduler.rs`, `RunSchedulerTests.cs` |
| `memory/`, `ai/`, `tools/`, `mcp/`, `cloud/` | Long-term memory, agents and model routes, tool argument errors, the MCP client, the Cloud store's wire | the matching tests in each crate and folder |
| `cross-engine/` | The cross-engine test's scenario (below) | `cross_engine.rs` (memory crate and CLI), `CrossEngineTests.cs` |
| `flows/` | Flow files ([STRATA-SPEC-007](design/Arch-Specs/STRATA-SPEC-007.md)): what the checks report, what a built flow exports, expressions and the JSON Schema subset | Nothing yet. The flows layer isn't built; its tests will run every one in both engines |

**A new wire version comes with a fixture.** A new field in a record gets a new minor `schema_version`, a new fixture, and the same change in both engines in the same pull request, and both engines must read the new version explicitly ([STRATA-SPEC-005](design/Arch-Specs/STRATA-SPEC-005.md), "Versioning Rules"; [schema/README.md](schema/README.md), "Adding or changing a record"). If it changes what a store leaves in a database, it also gets a case in `cross-engine/scenario.json`.

### The cross-engine test

The fixtures show that each engine reads and writes the same bytes. The cross-engine test shows that each engine continues what the other actually left in a real database ([STRATA-SPEC-005](design/Arch-Specs/STRATA-SPEC-005.md), section 9). Each engine writes SQLite and Postgres databases, an older one and a current one, and SQLite history files; then the other engine migrates them, reads every checkpoint, and resumes or recovers threads to completion; then the CLI reads both engines' databases.

It runs as its own workflow, `cross-engine-ci.yml`, in steps: Rust writes, .NET writes, the CLI reads the older databases before any engine migrates them (`read-older`), then Rust, .NET and the CLI read. To run it locally:

```bash
docker compose up -d --wait
export STRATA_INTEROP_DIR=$PWD/cross-engine STRATA_TEST_POSTGRES_URL=postgres://strata:strata@localhost:5432/strata
STRATA_INTEROP_STEP=write sh -c '(cd rust && cargo test -p datalium-strata-memory --test cross_engine) && dotnet test dotnet/tests/Datalium.Strata.Tests --filter "FullyQualifiedName~CrossEngineTests"'
STRATA_INTEROP_STEP=read-older sh -c '(cd cli && cargo test --test cross_engine)'
STRATA_INTEROP_STEP=read sh -c '(cd rust && cargo test -p datalium-strata-memory --test cross_engine) && dotnet test dotnet/tests/Datalium.Strata.Tests --filter "FullyQualifiedName~CrossEngineTests" && (cd cli && cargo test --test cross_engine)'
```

Without `STRATA_INTEROP_DIR`, each engine's test writes into a directory of its own and reads it back, so the code runs in every ordinary test run. The CLI's step passes without doing anything outside the workflow.

### CLI tests

`cli/tests/` runs the built `strata` binary end to end: `graph validate` and `graph view` against the validation fixtures, `thread list` / `inspect` and `checkpoint log` / `diff` / `replay` against SQLite, Postgres and Redis (TLS URLs included), logs written by the Rust runtime and by both engines through the shared fixtures, every store opened read-only, and `--version` against the three manifests. `cli/` is a Cargo project of its own.

## Running the tests

These are the commands CI runs. The Rust code is four Cargo projects, each tested on its own: `rust/`, `cli/`, `examples/rust-agent/` and `examples/docs-snippets/rust/`.

```bash
# Rust, in each of the four projects
cargo fmt --all
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features             # plain `cargo test` in the two examples

# .NET: every project, the examples and the docs samples included
dotnet restore dotnet/Datalium.Strata.sln
dotnet format dotnet/Datalium.Strata.sln --verify-no-changes
dotnet build dotnet/Datalium.Strata.sln --configuration Release --no-restore
dotnet test dotnet/Datalium.Strata.sln --configuration Release --no-build
```

## Live-store tests

The Postgres and Redis store tests need a database. `docker-compose.yml` starts both: Postgres 16 with pgvector on port 5432, and Redis 8 on 6379, neither keeping data.

```bash
docker compose up -d --wait
export STRATA_TEST_POSTGRES_URL=postgres://strata:strata@localhost:5432/strata
export STRATA_TEST_REDIS_URL=redis://localhost:6379
(cd rust && cargo test --all-features) && dotnet test dotnet/Datalium.Strata.sln
docker compose down
```

- **Without the variables, these tests skip.** In .NET they are reported skipped (`PostgresFact`, `PostgresTheory` and the like, in `Backends/TestBackends.cs`). Rust can't mark a test skipped while it runs, so a Rust test prints `SKIPPED: … is not set` and passes (`backend_url()` in `rust/strata-memory/tests/common/mod.rs`, copied in the other crates that need it).
- **`STRATA_REQUIRE_BACKENDS=1` makes a missing variable fail the test** instead. CI sets it, so a store test can't quietly stop running there.
- **Each test uses a Postgres schema or a Redis key prefix of its own** and removes it afterwards, so tests run in parallel against one server.

**The TLS tests** (`design/34-Storage-Hardening.md`, "TLS") need a Postgres and a Redis that accept only TLS, with throwaway certificates. `.github/scripts/tls-certs.sh` writes a test CA, a server certificate for `localhost`, a client certificate, and one signed by a CA the servers don't trust, into `.tls/` (ignored by git). The servers are `docker-compose.yml`'s `postgres-tls` (port 5433) and `redis-tls` (port 6380), in the `tls` profile:

```bash
.github/scripts/tls-certs.sh
docker compose up -d --wait postgres-tls redis-tls
export STRATA_TEST_POSTGRES_TLS_URL=postgres://strata:strata@localhost:5433/strata
export STRATA_TEST_REDIS_TLS_URL=rediss://localhost:6380
export STRATA_TEST_TLS_DIR=$PWD/.tls
docker compose --profile tls down
```

They skip without these variables too. CI starts both servers in a step of its own in `rust-ci.yml` and `dotnet-ci.yml`, after it writes the certificates, since a service container starts before any step runs.

**Live models.** `rust/strata-ai/tests/live.rs` and `AI/ModelLiveTests.cs` call real OpenAI and Anthropic models when `STRATA_TEST_OPENAI_*` or `STRATA_TEST_ANTHROPIC_*` is set. CI never sets them.

## The docs samples are tests

Every code sample on [strata.datalium.dev](https://strata.datalium.dev) is a region inside a test in `examples/docs-snippets/` ([its README](examples/docs-snippets/README.md)), so CI compiles and runs every sample. The docs site copies the regions from a release tag, and its build fails on a missing region.

- `examples/docs-snippets/dotnet/` is an xUnit project in the solution: `dotnet test examples/docs-snippets/dotnet`.
- `examples/docs-snippets/rust/` is a crate of tests: `cd examples/docs-snippets/rust && cargo test`.
- A region runs from `// docs:begin <page>/<name>` to `// docs:end`. The C# and Rust samples for one place on a page share a name, and the files follow the site's pages.

**An API change that breaks a sample fixes it in the same pull request,** and says which page text no longer fits.

## Packaging checks

Run these if you changed a project file, a `Cargo.toml` or the version. CI runs them on every change.

```bash
.github/scripts/versions.sh                                     # every manifest has the one version
.github/scripts/pack-smoke.sh                                   # packs the NuGet packages and runs an app built on them alone
(cd rust && cargo package --workspace --exclude strata-bench)   # each crate builds from its package
```

- **`versions.sh`** fails unless `dotnet/Directory.Build.props`, `rust/Cargo.toml` and `cli/Cargo.toml` have one version and every Strata crate dependency is pinned to it. On a tag it also checks the tag. `cli/tests/version.rs` checks the same.
- **`pack-smoke.sh`** packs the six NuGet packages and checks each one: its symbols, README, documentation, license, version and description, its dependency on `Datalium.Strata` at the same version, and the source generator inside the engine package. Then it runs `dotnet/tests/PackageSmoke`, an app that references only the packages.
- **`cargo package`** builds each published crate from the package it would upload.

## API-compatibility checks

Each engine's public API is compared with the last release, the baseline (`<StrataApiBaseline>` in `dotnet/Directory.Build.props`, printed by `versions.sh --baseline`). See [STABILITY.md](STABILITY.md) for what is promised and [design/36](design/36-Packaging-And-Versioning.md), "Checking API compatibility", for how it is checked.

| Engine | How | When it fails |
|:--|:--|:--|
| .NET | Package validation, run by `dotnet pack` inside `pack-smoke.sh`, against each package's baseline on nuget.org | Always, on any break. A break made on purpose is listed in the project's `CompatibilitySuppressions.xml`, so its pull request shows it. |
| Rust | `cargo-semver-checks`, in `rust-ci.yml`'s "Rust API Compatibility" job, against each crate's baseline on crates.io, holding the change to what a minor release may do | It writes every break to the job summary. With `STRATA_API_BREAKS: report`, as now, a break is a warning and the job passes; with `fail` it fails. It moves to `fail` once `1.0.0` is on crates.io. |

The MCP package and crate aren't on the registries yet, so they are compared from `1.0.0` on. `cargo-semver-checks` leaves out proc-macro crates, so `datalium-strata-macros` isn't compared.

## Benchmarks

The benchmarks ([benchmarks/README.md](benchmarks/README.md), [design/37](design/37-Benchmarks.md)) measure nothing in CI. A shared runner is too noisy for a timing to fail a build, so CI runs each benchmark once, with small counts, to show it still works:

```bash
(cd rust && cargo test -p strata-bench --benches && cargo run -p strata-bench -- --quick)
dotnet run --no-build -c Release --project dotnet/benchmarks/Datalium.Strata.Benchmarks -- profile --quick
dotnet run --no-build -c Release --project dotnet/benchmarks/Datalium.Strata.Benchmarks -- --filter '*' --job Dry
```

**A full run** is made by hand, on a quiet machine, with Postgres and Redis running, and its numbers go into [benchmarks/RESULTS.md](benchmarks/RESULTS.md). The README has the commands.

**Allocation counts are tests:** a count is the same on every machine, so a regression fails `cargo test -p strata-bench --test allocations` and the .NET `AllocationTests`.

## Mutation checks

**A fix comes with a test that is shown to fail when the fix is broken.** Before you send it, break the fix on purpose (remove it, invert the condition, drop the field), run the tests, see the new test fail, and restore the fix. Do it in each engine. Say what you broke and which tests failed in the pull request, and in the design doc's "Implementation Status" ("Checked by breaking it, then restoring it", or a "Mutation checks" list with the number of tests that failed in each engine).

A test nobody has seen fail may not test anything. A mutation check is how a reviewer knows it does. It is done by hand; no mutation tool is used. A test added for a rule that had none is checked the same way: break the behaviour it pins, in each engine, and see it fail.

**A twin test that shows the engines disagree** is not made to pass by changing the engine in the same pull request, unless that is its purpose. It is recorded as a difference in the spec's section 19, and checked in ignored in Rust (`#[ignore = "STRATA-SPEC-<n> D<n>: …"]`) or skipped in .NET (`Skip = "…"`), naming the difference, until the difference is decided; the fix that follows turns it on. STRATA-SPEC-006's D13 and D14 went this way.

## The chaos suite

Strata's failure handling is also tested from outside, by the chaos suite of StrataOps, an application built on Strata (not public yet). It runs StrataOps' real worker processes on Strata's Postgres checkpoint store, with leases and per-thread recovery, and injects faults while they work: a process killed between nodes, while waiting for an approval and in the middle of an external write; Postgres connections dropped; the message broker restarted; a worker stopped while another waits. Every run must end with no work lost and none done twice, and it records how long recovery took. Six runs go with every StrataOps change and the full suite runs nightly; across its recorded runs, the last on `0.9.0-preview.3`, no work was lost or duplicated. It is how bugs that only show under real faults and load were found, and it is a release criterion for StrataOps, not a Strata CI job.

## What CI runs on each change

Three workflows, in `.github/workflows/`. Each runs on a pull request to `main`, on a push to `main` or a `v*` tag, and by hand (`workflow_dispatch`).

**`rust-ci.yml` (Rust and the CLI)**

| Job | What it does | Services |
|:--|:--|:--|
| Code Quality and Tests | `versions.sh`; `cargo fmt --check` and `clippy -D warnings` in the four Cargo projects; `cargo test` in each; each benchmark once; `cargo package` | Postgres (pgvector, pg16), Redis 8, and the TLS servers, with `STRATA_REQUIRE_BACKENDS=1` |
| Rust API Compatibility | `cargo-semver-checks` against the baseline (above) | none |
| Builds on the Minimum Rust Version | `cargo check --all-targets --all-features` in `rust/` and `cli/` with the `rust-version` their manifests declare (1.88), so an API or a dependency that needs a newer Rust fails here rather than on a user's machine. `rust/` resolves its dependencies Rust-version-aware (`CARGO_RESOLVER_INCOMPATIBLE_RUST_VERSIONS=fallback`), as a user's edition 2024 project does; `cli/` uses its lockfile. The CLI binaries, and so a release, wait for it | none |
| Decide Whether to Build the CLI | Whether this run builds the CLI: yes on a tag and by hand; on a pull request, only if it changes `cli/`, `rust/` or `rust-ci.yml` | none |
| Build Cross-Platform CLI | On tags, by hand, and on pull requests that change `cli/`, `rust/` or `rust-ci.yml`: the statically linked `strata` binary for Linux x64 and ARM64 (musl), macOS x64 and ARM64, and Windows x64, each run (`--version`, and an empty SQLite file it must refuse) and checked for what it links on its own runner (`design/05.Strata-CLI.md`, "Implementation Status: release targets") | none |
| Publish to Crates.io & GitHub Releases | Tags only: publishes the crates and the GitHub release | none |

**`dotnet-ci.yml` (.NET)**

| Job | What it does | Services |
|:--|:--|:--|
| .NET Verification & Testing | `versions.sh`; `dotnet format --verify-no-changes`; build and test the solution (the examples and the docs samples included); each benchmark once; `pack-smoke.sh` (which runs the API check) | as in `rust-ci.yml` |
| Package and Push to NuGet | Tags only: packs again, checks, and pushes the packages | none |

**`cross-engine-ci.yml`**

| Job | What it does | Services |
|:--|:--|:--|
| One Engine Reads What the Other Wrote | The cross-engine test's steps (above), against one SQLite directory and one Postgres | Postgres (pgvector, pg16) |

**Two more checks aren't workflow files here:**

- **CodeQL** runs as GitHub's default code-scanning setup for this repository: the default query suite, for GitHub Actions, C# and Rust, on every pull request and push and weekly. Its checks are "Analyze (actions)", "Analyze (csharp)", "Analyze (rust)" and "CodeQL".
- **DCO** is the [DCO GitHub App](https://github.com/apps/dco). It fails a pull request with a commit that isn't signed off (`git commit -s`; [CONTRIBUTING.md](CONTRIBUTING.md), "Sign off your commits").

Every check must pass before a pull request is merged.

## What a change comes with

- **A test in each engine,** twins by name, for each behaviour it adds or changes.
- **For a bug fix, a test that fails without the fix,** shown by a mutation check.
- **For a wire-format change, a fixture,** read by both engines, and a cross-engine case if it changes what a store leaves in a database.
- **For an API change, the docs samples it breaks, fixed,** and a passing API-compatibility check, or the break listed in `CHANGELOG.md`'s "Upgrading" and suppressed on purpose.

## How many tests

For scale, not as a target. On 2026-11-30, before 1.0: `rust/` 1,373 tests, `cli/` 98, the .NET test project 1,658, and the docs samples 132 in each engine. They grow with every feature.
