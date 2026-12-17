# Datalium Strata: Packaging and Versioning

Nobody can install Strata. An application that uses it references a sibling checkout by path and pins a commit. That works for one team on one machine, and it has four costs:

- **Nothing is versioned.** No project sets a version. The Rust crates say `0.1.0`; `dotnet pack` falls back to **`1.0.0`**. There are no tags and no changelog, so "which Strata is this application on" is a commit hash.
- **The release jobs would publish the wrong thing.** Both workflows publish on a `v*` tag. The .NET one packs only `Datalium.Strata`, at `1.0.0`, without its source generator, and pushes to a URL that isn't NuGet's. The Rust one publishes three of the five crates, in an order that can't work (the storage crate before the engine it depends on), from manifests whose path dependencies have no version, which crates.io refuses.
- **The source generator isn't in the package.** `[StrataTool]` needs `Datalium.Strata.SourceGenerators` at compile time. It is wired into `Datalium.Strata` as an analyzer for that project's own build, and nothing carries it to a consumer: every consuming project references the generator project itself (`Datalium.Strata.csproj` says so in a comment).
- **Nothing says what a version promises.** The wire formats have careful rules (`schema/README.md`, "Versioning"), but no document says which package version reads what, or in what order runtimes can be upgraded.

This document closes the gap in the engine: **SG-29**. The SG numbers refer to the gap log of StrataOps (not public yet). The gap names NuGet; under strict parity (StrataOps ADR 0003) the Rust crates get the same treatment, or a stated reason where they differ.

It is written as a blueprint before implementation. "Review decisions" lists the questions for review with the recommendation the build follows, and "Implementation Status" at the end records where the build diverged.

**What this document does not do is publish anything.** It makes the repository able to: a tag then publishes. Pushing a tag is the maintainer's act.

> **Amended 2026-10-28, for the first public release:** previews now publish to nuget.org and crates.io, like releases, and nothing goes to GitHub Packages. The decisions table, "Usage", "What a tag does" and the note on testing in "Implementation Status" say so. The review decisions and the rest of "Implementation Status" still describe the build of 2026-10-11. The AI packages were added after it (`design/44`), so there are now **five** NuGet packages (`Datalium.Strata.AI`) and **six** crates (`datalium-strata-ai`), where this document says four and five. The MCP client (`design/50`) adds a sixth package (`Datalium.Strata.Mcp`) and a seventh crate (`datalium-strata-mcp`).

> **Amended 2026-11-25, for `0.9.0`:** the gates that "Semantics" says `0.9.0` waits for are met. The benchmarks are in `benchmarks/RESULTS.md` (`design/37`), and every preview since `0.9.0-preview.1` was published on both registries. So are the launch plan's other three: the wire-format spec STRATA-SPEC-005 with a cross-engine migration test, StrataOps' load report, and StrataOps building from the packages. The version is `0.9.0`. Nothing in the release path changed: `versions.sh` accepts the tag `v0.9.0` once the manifests say `0.9.0`, and the GitHub release is a pre-release only for a tag with a `-`. `0.9.0` is a stable release, and it changes "Semantics": from `0.9.0`, no release removes or breaks a public API. An API we replace is marked deprecated first, with what to use instead, and is removed only in a later major version. That replaces the rule that a `0.x` minor version may break the API.

> **Amended 2026-11-29, for the 1.0 API review (STR-128):** CI checks the public API against the last published version, in both languages. "Checking API compatibility", under "Semantics", says how; "Implementation Status" ends with what was built and what the checks found on their first run. It was in "Not built".

> **Amended 2026-12-09, for `1.0.0`:** there is no `1.0.0-rc.1`. The version after `0.9.0` is `1.0.0`, released directly. A release candidate would have protected almost nothing, since `STABILITY.md` froze the API from it on, and it would have added another "not yet" label to a version people ask about. Where this document and the other design docs said `1.0.0-rc.1`, they now say `1.0.0`. The two 1.0 gates that depended on others (a team outside Datalium in production, an independent reproduction of the benchmarks) are now goals after 1.0; the third, a checkpoint schema stable through a release, is met. The release path is unchanged: the tag `v1.0.0` has no `-`, so its GitHub release isn't marked pre-release.

---

## Decisions at a glance

| Question | Decision |
|---|---|
| The version | **One version for every package, crate and the CLI: `0.9.0-preview.1`.** Semantic versioning. `0.x` says the API can still break; `preview` says it is a pre-release. It is a preview of 0.9.0 because two of the evaluation's four gates for 0.9 are met and two remain (below). |
| Where it lives | **In the repository, in three manifests:** `dotnet/Directory.Build.props`, `rust/Cargo.toml` (`[workspace.package]`) and the CLI's own `cli/Cargo.toml`. A script checks they agree, and that a release tag is `v<version>`. Cargo can't take a version from the command line, so the tag can't be the source. |
| What is packaged (.NET) | **Four packages:** `Datalium.Strata`, `Datalium.Strata.Storage`, `Datalium.Strata.Cloud`, `Datalium.Strata.Hosting`. Nothing else in the solution is packable. |
| The source generator | **Inside `Datalium.Strata`**, under `analyzers/dotnet/cs`, and flowing to anything that depends on it, so a project that references only `Datalium.Strata.Hosting` can still write `[StrataTool]`. `Datalium.Strata.SourceGenerators` is not a package. |
| What is packaged (Rust) | **Five crates:** `datalium-strata-macros`, `datalium-strata`, `datalium-strata-memory`, `datalium-strata-cloud`, `datalium-strata-host`, each with the metadata crates.io requires and versioned dependencies on its siblings. The CLI is a binary on the GitHub release, not a crate. |
| Package contents | **XML docs, symbols (`.snupkg`) and Source Link** in the .NET packages; a short readme in each package and crate; the Apache-2.0 licence expression. |
| Previews | **A pre-release tag (`v0.9.0-preview.1`) publishes the NuGet packages to nuget.org and the crates to crates.io**, in dependency order, and makes a GitHub release with the CLI binaries, marked pre-release. *(Amended 2026-10-28. It was GitHub Packages only.)* |
| Releases | **A release tag (`v0.9.0`) publishes the same way**, with a GitHub release that isn't marked pre-release. Not before the maintainer decides to; nothing here creates one. |
| Rust previews | **On crates.io, like a release.** An application pins the exact preview: `datalium-strata = "=0.9.0-preview.1"`. A crates.io version can't be removed, only yanked. *(Amended 2026-10-28. It was the git tag.)* |
| Proving a package works | **CI packs on every pull request and uses the result:** a small project that references only the packed `Datalium.Strata.Hosting`, declares a `[StrataTool]`, and runs a graph; `cargo package --workspace`, which builds each crate from its packaged form. |
| Changelog | **`CHANGELOG.md`** at the root, newest first, one entry per version, written for someone upgrading: what breaks, what the wire formats need. |
| Compatibility | **A written policy** (below, and in `schema/README.md`): what a version may change, what every runtime reads, and the order to upgrade in. |
| Wire format | **None.** |

---

## Usage

```xml
<!-- An application, from nuget.org (or: dotnet add package Datalium.Strata.Hosting --prerelease) -->
<PackageReference Include="Datalium.Strata.Hosting" Version="0.9.0-preview.1" />
```

One reference is enough: the hosting package depends on the engine, the stores, the Cloud client and the AI package, and the engine's source generator comes with it.

```toml
# Cargo.toml, a preview, from crates.io. Pin it exactly: a preview promises nothing between previews.
datalium-strata = "=0.9.0-preview.1"
datalium-strata-memory = "=0.9.0-preview.1"

# a release
datalium-strata = "0.9"
```

Releasing, for the maintainer:

```bash
.github/scripts/versions.sh                 # prints the version; fails if the manifests disagree
# update the dependencies (below), edit the version in the three manifests (and the crates' pins in
# rust/Cargo.toml), add the CHANGELOG entry, merge
git tag v0.9.0-preview.1 && git push origin v0.9.0-preview.1
```

**Dependencies are updated by hand, before each release** (decided 2026-12-10). Dependabot's weekly version updates are off: they opened about six pull requests a week, each running the whole CI, and some needed a judgement against the 1.x promise that a routine merge skips. Dependabot alerts and security updates stay on in the repository's settings, which don't need a `dependabot.yml`, so a vulnerable dependency still gets its own pull request. In the release PR, or one just before it:

- **The committed lockfiles:** `cargo update` in `cli/`, whose lockfile is what the released binaries are built from, and in `examples/rust-agent/` and `examples/docs-snippets/rust/`.
- **The crates' version ranges** in `rust/`: raise one only for a fix or a feature Strata needs. Users resolve Strata's dependencies in their own lockfiles, within these ranges, so a raised minimum mostly takes a choice away from them.
- **The NuGet references:** `dotnet list dotnet/Datalium.Strata.sln package --outdated`. A `PackageReference` is the minimum a user's application gets, and the version CI tests.
- **What stays where it is:** a new major of a library on the accepted list ("What the promise covers", below); `deadpool-postgres` 0.14 and `metrics` 0.24 (and `metrics-util` 0.20, which follows it) for all of 1.x; and `rusqlite` below 0.41, which needs Rust 1.89, while the crates declare 1.88.

---

## Semantics

### One version

Every package, every crate and the CLI carry the same version, and move together. A change to one package is a new version of all of them. That is simpler to reason about than a matrix, and the packages are not independent: the stores implement the engine's ports, and the wire formats are shared.

The version is `MAJOR.MINOR.PATCH`, with a pre-release label for previews (`-preview.N`):

- **`0.x`:** a minor version may break the API. The changelog says what. A patch version doesn't.
- **A preview** promises nothing between previews.
- **`0.9.0`** itself, without the label, waits for the evaluation's two remaining gates for it: benchmarks (SG-27), and a pre-release published on both registries. The second matters for where previews go (review question 3): a preview that only ever reaches GitHub Packages doesn't meet it.
- **`1.0.0`** is the stability promise the 2026-09-21 evaluation describes, and is not this document's.

### The version check

`.github/scripts/versions.sh` reads the version from `dotnet/Directory.Build.props`, from `rust/Cargo.toml` and from `cli/Cargo.toml`, and fails if they differ. Given `--tag <tag>` it also fails unless the tag is `v` followed by that version. Both workflows run it: on every pull request without a tag, on a tag with it. So a tag that doesn't match the manifests publishes nothing.

### The generator in the package

`Datalium.Strata.SourceGenerators.dll` is packed into `Datalium.Strata` under `analyzers/dotnet/cs`, where the compiler looks. A project with a `PackageReference` to `Datalium.Strata` gets the generator with no other reference.

NuGet doesn't pass a dependency's analyzers on by default: a package that depends on `Datalium.Strata` would hide the generator from its own consumers. `Datalium.Strata.Storage`, `.Cloud` and `.Hosting` therefore declare their dependency on the engine so that analyzers flow through, and an application that references only the hosting package can still write `[StrataTool]`.

Inside this repository nothing changes: projects reference each other by path, and a path reference doesn't carry analyzers, so the tests and the example keep their explicit analyzer reference.

### What a tag does

| Tag | NuGet packages | Crates | CLI binaries |
|---|---|---|---|
| `v0.9.0-preview.1` (has a `-`) | nuget.org | crates.io, in dependency order | GitHub release, marked pre-release |
| `v0.9.0` | nuget.org | crates.io, in dependency order | GitHub release |

*(Amended 2026-10-28. A preview tag used to publish to GitHub Packages only, and a release tag to GitHub Packages as well.)*

Before either, the version check runs with the tag, and the test jobs must pass.

### A new package's first version

*(Added 2026-11-26, before `1.0.0`, the first release with new packages since `0.9.0-preview.1`. Updated 2026-12-17: the crates.io owners are `nicknaddaf` and the team `github:datalium:strata`. The `datalium-release` account, which published `datalium-strata-mcp`'s first version, no longer owns any crate.)*

A tag publishes only packages that already exist on the registry, because both publish jobs log in through trusted publishing. A new package's first version needs a few steps by hand, **after** the tag, not before it:

- **crates.io.** A trusted-publishing token can publish only crates that exist. A new crate can't go up before the tag either: it pins its siblings at exactly the tag's version (`datalium-strata = "=1.0.0"`), and crates.io refuses a crate whose dependencies aren't published yet. So a new crate goes **last** in `rust-ci.yml`'s publish list, and on its first tag:
  1. Push the tag. The job publishes the existing crates in dependency order, then fails on the new one. The GitHub release step after it doesn't run yet.
  2. A user owner of the crates (`nicknaddaf`) publishes the new crate by hand, from a clean checkout of the tag (`cargo publish -p <crate>`). It uses a short-lived token scoped to that crate (`publish-new`), revoked afterwards.
  3. On the crate's crates.io settings page, the same owner adds the trusted publisher (`datalium/strata`, `rust-ci.yml`, environment `release`) and ticks **Require trusted publishing for all new versions**, then adds the team `github:datalium:strata` as an owner, as for the other crates.
  4. Re-run the failed job. The publish step skips each crate already at the version, and the job goes on to the GitHub release.
- **nuget.org.** The push uses `--skip-duplicate`, so a package already at the version is skipped. Whether the short-lived key may push a new package ID depends on the scope of the trusted publishing policy, which nuget.org's documentation doesn't spell out. If the policy allows new packages, the tag pushes the new one with the rest. If not, upload it by hand after the tag: take it from the tag's `pack-smoke.sh` output, set the owner to `Datalium`, and re-run the job if a package pushed after it was missed. Not before the tag: it would depend on a version of `Datalium.Strata` that isn't on nuget.org yet.

The first packages that need this are `datalium-strata-mcp` and `Datalium.Strata.Mcp`, in `1.0.0` (`design/50`).

### Proving a package works

Packing can break without any test noticing: a missing file, a dependency that didn't make it into the manifest, a generator that isn't where the compiler looks. So every pull request:

- **packs the four packages** into a folder and builds **`dotnet/tests/PackageSmoke`** against that folder as its only source of Strata. The project references `Datalium.Strata.Hosting` and nothing else of Strata's, declares a `[StrataTool]` (which only compiles if the generator arrived), registers Strata with `AddStrata()`, runs a graph and dispatches the tool. It exits non-zero on any surprise. It is not in the solution.
- runs **`cargo package --workspace`** in `rust/`, which packages each crate and builds it from the package, resolving its siblings from the packages just made.

### Compatibility

What a version may change, and what it may not:

1. **A record's `schema_version` changes only when its content needs it.** A writer writes the lowest version that can say what it has to say. A graph that uses nothing new writes what it always wrote, byte for byte.
2. **Every schema version is a superset of the one before.** A runtime that reads version N reads every version below it.
3. **A runtime refuses what it doesn't know.** A checkpoint, a definition or a database newer than the build is an error, never a guess.
4. **A package version reads everything every earlier version wrote.** Removing support for a schema version is a major version of the packages.
5. **Databases move forward only**, one recorded step at a time (`strata_schema_version`, `design/34`). A store migrates an older database when it opens it, or refuses it if told not to migrate.
6. **Redis has no migrations:** every writer to a prefix must be current, because the scripts that keep the index are part of the writer.

From which the upgrade order follows: **upgrade every reader before any writer starts using something new.** In practice, deploy the new version everywhere (workers, the API, the CLI) and only then turn on the feature that writes a new schema version (`EveryNode`, a graph identity, a wait).

The changelog's entry for a version lists the highest schema versions that version writes and reads, and the database versions it expects.

### Checking API compatibility

From `0.9.0`, no release breaks a public API. CI checks that, so the promise doesn't rest on review alone. Both checks compare the code with the last published version, the **baseline**: `StrataApiBaseline` in `dotnet/Directory.Build.props`, which `versions.sh --baseline` prints for the Rust job. There is one baseline, as there is one version.

| | .NET | Rust |
|:--|:--|:--|
| **Tool** | Package validation (`EnablePackageValidation` in `dotnet/src/Package.props`), part of `dotnet pack`, so `pack-smoke.sh` runs it | `cargo-semver-checks`, a pinned release, in its own job of `rust-ci.yml` |
| **Compared with** | Each package at the baseline on nuget.org | Each crate at the baseline on crates.io, with all features |
| **What it counts as a break** | ApiCompat's rules: a removed or changed member, a type made sealed or abstract, an enum member whose number changed | `--release-type minor`: anything a minor release may not change |
| **A break made on purpose** | Listed in the project's `CompatibilitySuppressions.xml` (written by packing with `-p:ApiCompatGenerateSuppressionFile=true`), so its pull request shows it | The tool can't suppress one item. The break is listed in the CHANGELOG's "Upgrading" |
| **Fails the build** | Always | From `1.0.0` (`STRATA_API_BREAKS: fail`). Until then it reports in the job summary |

- **Why Rust only reports until `1.0.0`:** the 1.0 API review (STR-128) breaks the API on purpose until then, and the tool can't accept one break and refuse the next. `--release-type minor` stays on for good: without it, a version of `1.0.0` would count as a major release and allow anything.
- **A package or crate not on the registry at the baseline** is not compared. That was `Datalium.Strata.Mcp` and `datalium-strata-mcp` until the baseline moved to `1.0.0`, their first version; from then every package and crate is compared, and the Rust check fails the build.
- **After a release is published,** the next pull request moves the baseline to it and deletes the suppression files, which only describe breaks against the old baseline.
- **What neither tool sees:** a changed behaviour or default, and the wire formats. Review and the CHANGELOG cover the first two, and the shared fixtures in `schema/` the formats.

**What the promise covers** (the 1.0 API review, `design/52`, R2, R3 and R5). The public promise is [`STABILITY.md`](../STABILITY.md), which says this for users, with the deprecation policy, the supported versions and the support statement; where the two differ, `STABILITY.md` is what users were told:

- **Not API:** an item marked `#[doc(hidden)]`, which `cargo-semver-checks` treats as outside the API too; the paths that are hidden for code written before 1.0, which 2.0 removes (`checkpoint::CheckpointStore`, `datalium_strata_memory::postgres_store::…`); `datalium-strata-memory`'s `test-hooks` Cargo feature and what it makes public, which is for Strata's own tests; and the internals of the store author kit. The kit itself, the helpers a third-party store uses to refuse and report as Strata's do, is API, and so are its messages, which the shared fixtures pin (`design/19`, `design/45`).
- **Extension points grow with defaults:** a method added in 1.x to a trait or interface users implement (the checkpoint, history, memory and blob store ports, `RunObserver`, the tool trait and `ToolRegistry` middleware, `ChatClient` and `Embedder`) gets a default, a Rust default method or a C# default interface member, that keeps the old behaviour or returns the "unsupported" error, as the lease methods do.
- **.NET interfaces Strata implements and users consume** (`IStreamContext`, `IStrataBuilder`, `IStrataDriverStatus`) gain members only as default interface members, since a test double or a wrapper may implement them. Their XML docs say so.
- **Everything else is sealed:** a Rust extension trait on a Strata type (`StateGraphAiExt`, `McpRegistryExt`) has a private supertrait, so 1.x can add methods to it.
- **Cargo features are API** (`design/52`, R6, AR-AI-17): the names and the defaults of `datalium-strata-ai`'s `openai` and `anthropic` and `datalium-strata-mcp`'s `stdio` and `http`, all on by default. Renaming or removing one, turning a default off, or moving an existing item behind a new feature breaks someone's `Cargo.toml` or `default-features = false` build, so 1.x only adds features. `test-hooks` is not API (above). `cargo-semver-checks` runs with all features, so it can't see a gating mistake; a `cargo clippy -p datalium-strata-ai --no-default-features` (and `-mcp`) can, and is run by hand for now: CI builds with all features only.
- **Other libraries' types: a short accepted list** (`design/52`, R6, Decision 3). Each library type in a public signature ties Strata 1.x to that library's major, and neither check sees it, so the list is a rule of review:
  - **Rust:** `serde` 1 and `serde_json` 1 (state is JSON), `tokio` 1, `futures-core` 0.3 (`Stream`), and three crates before their 1.0, each the point of its API: `tokio-util` 0.7 (`CancellationToken`, re-exported, not wrapped), `chrono` 0.4 (timestamps, and the `Clock`) and `tracing` 0.1 (`NodeContext::span`). And `tokio_postgres::Client` in the Postgres stores' `from_client`, the way to bring a connection of your own.
  - **.NET:** the BCL, the `Microsoft.Extensions.*` abstractions, and `Microsoft.Extensions.AI.Abstractions` 10.x as the model abstraction for all of 1.x (NuGet resolves it as a minimum, so an application may run a later one). And, as Rust's `tokio_postgres::Client` is, the drivers' own connection types in the store constructors that take a connection of your own: Npgsql's `NpgsqlDataSource`, and StackExchange.Redis's `IDatabase`, `IConnectionMultiplexer` and `ConfigurationOptions` (`design/52`, AR-ST-9).
  - **A new major of any of them is a Strata 2.0** (or, for MEAI, a package side by side), never a 1.x break.
  - **Two more versions are held for all of 1.x** (decided 2026-12-10, on Dependabot's `metrics` 0.25 and `deadpool-postgres` 0.15). `deadpool-postgres` stays on 0.14, because the deprecated `PostgresMemoryStore::from_pool` takes its `Pool`, until 2.0 removes it. `metrics` stays on 0.24: no signature has its types, but it is a global facade, and an application's recorder sees only the metrics sent through its own version, so a move would silently drop Strata's metrics for every application on the old one. `tracing` 0.1 is the same kind of facade, and is on the list above for `NodeContext::span` too. A move of `metrics` comes only in a minor version, with a changelog entry, never a patch. The release's dependency update ("Releasing", above) leaves both where they are, and `metrics-util` with `metrics`.
  - **Nothing else appears in a public signature,** and a new type from another library needs a decision of its own. `reqwest::Client` was removed before 1.0 (`StrataCloudOptions::with_client`, MCP's `HttpServer::client`): a setting a user needs (a proxy, root certificates) comes as an option of Strata's own. `PostgresMemoryStore::from_pool` (`deadpool_postgres::Pool`) is deprecated. The stores' TLS option takes a Strata type, `StoreTls` (FR-MP-09, `design/34`, "TLS"), never `rustls`' or `native_tls`'; TLS is always compiled in, with no Cargo feature to name.
- **.NET `InternalsVisibleTo` between packages is an internal contract that only grows.** `Datalium.Strata.AI` calls the engine's internal `Observability.ModelRouteScope` (`design/52`, R5). NuGet resolves the AI package's dependency on the engine as a minimum version, so an application may run AI 1.0 on engine 1.1: in 1.x a member of what the AI package calls is added, never changed or removed, and the type's XML doc and the `InternalsVisibleTo` item in `Datalium.Strata.csproj` say so. Rust pins the engine with `=`, so the hidden `observability::ModelRouteScope` always meets its own version. There is no packaging change: the AI package isn't pinned to one engine version.

---

## Wire format

Unchanged.

---

## Migration

**This repository:** every project gets a version; `dotnet pack` on the solution makes four packages instead of failing on the generator project. The Rust crates take their version and metadata from the workspace.

**StrataOps:** replace the `ProjectReference`s to the sibling checkout, and the per-project analyzer reference, with `PackageReference`s at the preview version, from nuget.org. Its pin becomes a version.

**The release workflows** change what a tag does. No tag exists yet, so nothing that was published changes.

---

## Tests

- **`versions.sh`:** agrees on the checked-in manifests; fails when one is changed; accepts the matching tag and refuses another.
- **The packages:** each of the four is produced at the version, with its licence, readme, XML docs and symbols; `Datalium.Strata` contains the generator under `analyzers/dotnet/cs`; the others depend on `Datalium.Strata` at the same version with analyzers flowing; nothing else in the solution packs.
- **The smoke project** builds and runs against the packed packages alone.
- **`cargo package --workspace`** succeeds, and each crate's manifest has a description, a licence and a repository.
- **The CLI** reports the version.

---

## Review decisions

Not yet reviewed. The build follows each recommendation below; a different answer from review changes the build before merge.

1. **Which version?** **`0.9.0-preview.1`.** The 2026-09-21 evaluation's ladder put September's state at 0.3.0, before any of the work StrataOps drove. Its gate for 0.5.0 has been met since: a real application has run on a real model and on Postgres, its findings were fixed, and retry backoff, parallel group controls and the loop circuit breaker are built. Its gate for 0.9.x has four parts. Two are met: crash-durable checkpointing (`design/33`) and storage hardening (`design/34`). Two are not: benchmarks (SG-27), and a pre-release published on both registries. So this is a preview of 0.9.0, and 0.9.0 itself waits for those two.
2. **One version or one per package?** **One.**
3. **Where do previews go?** **GitHub Packages for NuGet, the git tag for Rust.** The gap says a GitHub Packages feed is enough. nuget.org and crates.io keep what they are given, so they get releases. This is the answer to change if the evaluation's "a published pre-release on both registries" is to be met by a preview: a pre-release tag would then also push to nuget.org and crates.io, which accept pre-release versions.
4. **Publish on a tag, or on every merge to `main`?** **On a tag.** A version per merge would need a version nobody chose, and a feed full of packages nobody asked for. StrataOps can still pin a commit between previews.
5. **The generator flowing through dependent packages.** **Yes.** Otherwise `[StrataTool]` compiles or doesn't depending on which Strata package an application happened to reference.
6. **XML docs in the packages.** **Yes,** with missing-comment warnings off: the public API is documented, and IntelliSense is where a consumer reads it.
7. **Does the README change?** **Only to say what this is:** a preview, at which version, and where to get it. The README is the project's own voice; this document doesn't rewrite it.

---

## Implementation Status

Built 2026-10-11, as specified above. Nothing was published: no tag was pushed and no package uploaded. The review questions are still open: the build follows each recommendation, and a different answer changes it before merge.

**What could not be tested here.** The pushes themselves: to GitHub Packages, to nuget.org and to crates.io, and the GitHub release. Everything up to the push runs on every pull request (the version check, packing, the package checks, the application built on the packages, `cargo package`). The push steps are a few lines each, and the first tag is their first run. Since the 2026-10-28 amendment a pre-release tag publishes to nuget.org and crates.io too, which keep what they get (a version can only be unlisted or yanked), so check everything before the first tag.

**Where it diverged, or filled a gap, and why:**

- **The version is in three files, not two.** The CLI is a Cargo project of its own, outside the Rust workspace, so it states the version itself. The script and a CLI test compare all three.
- **The check is also a test.** `cli/tests/version.rs` compares the three manifests and the crates' pins under `cargo test`, so a version changed in one place fails on a developer's machine, not only in the workflow. It also checks `strata --version`.
- **The crates pin each other exactly** (`=0.9.0-preview.1`), and the script checks the pins. The crates are released together, and a pre-release version only satisfies a requirement that names it.
- **Two more documentation warnings are off** in the packages besides the missing-comment one: `CS1573` (some parameters of a member described and not others) and `CS0419` (a reference to a method that has overloads). Turning XML docs on surfaced several dozen of those two, all of them correct to a reader. The three references that resolved to nothing were fixed, and such a reference is still a warning.
- **The packages' readme is one shared file** (`dotnet/src/PACKAGE.md`), and the crates' is `rust/README.md`: what each package is, and that this is a preview.
- **The smoke application unpacks its packages under its own `obj/`.** NuGet's machine-wide cache would otherwise keep serving the first build of a version after it has been packed again, and the check would pass on a stale package.
- **GitHub Packages gets no symbol packages.** It has no symbol server. nuget.org gets the `.snupkg` files with a release.
- **`cargo package` warns about a yanked crate** in the lock file (`yoke-derive`, through a dependency of a dependency). It doesn't fail the packaging, and `cargo update` is its own change.
- **The README gained a "Status" section** at the top (the version, where previews are, the changelog) and nothing else changed in it: it had no "production-grade" claim to soften.
- **The old release steps were wrong in ways that had never run:** the NuGet job packed one project at the default version `1.0.0` and pushed to `https://nuget.org`, which isn't the push endpoint; the crates job published the storage crate before the engine it depends on, and left two crates out.

**How it was built:**

- **Version and metadata:** `dotnet/Directory.Build.props` (the version, authors, licence, repository; `IsPackable=false` by default), `dotnet/src/Package.props` (what makes a project a package: docs, symbols, readme), imported by the four library projects, each with a `Description`. `rust/Cargo.toml`: `[workspace.package]` and `[workspace.dependencies]`; each crate inherits (`version.workspace = true`, …) and takes its siblings from the workspace. `cli/Cargo.toml`: the version, `publish = false`.
- **The generator in the package:** a packed `None` item in `Datalium.Strata.csproj`; `PrivateAssets="contentfiles;build"` on the engine reference in the other three, and on the hosting package's references to the stores and the Cloud client.
- **Scripts:** `.github/scripts/versions.sh` and `.github/scripts/pack-smoke.sh`. `dotnet/tests/PackageSmoke/` (project, `nuget.config`, `Program.cs`).
- **Workflows:** both check the version on every run (with the tag, on a tag). `dotnet-ci.yml` runs `pack-smoke.sh` in the test job, and on every `v*` tag, preview or not, pushes what it packed to nuget.org. `rust-ci.yml` runs `cargo package --workspace` in the test job, and on every `v*` tag publishes the crates in order (seven since `datalium-strata-mcp`; a new crate's first version is in "A new package's first version"), then creates the GitHub release with the CLI binaries and `SHA256SUMS.txt` (a pre-release for a preview tag). Both publish jobs run in the `release` environment and use trusted publishing: no registry key or token is stored.
- **Documents:** `CHANGELOG.md`; `schema/README.md`, "Compatibility"; the README's "Status".

**Tests:**

- **`versions.sh`** on the checked-in manifests prints `0.9.0-preview.1`; it accepts the tag `v0.9.0-preview.1`, refuses `v0.9.0`, and says the version is a pre-release.
- **`pack-smoke.sh`:** four packages and four symbol packages at the version; each has its nuspec, readme, assembly and XML docs, states its licence and has a description; the three dependents depend on the engine at the same version without hiding its analyzers; the engine's package contains the generator; the smoke application builds on the packages alone, runs a graph through `AddStrata()` and dispatches a generated tool.
- **`cargo package --workspace`:** the five crates package and each builds from its package.
- **CLI:** `cli/tests/version.rs` (2).
- **Totals when this landed:** .NET 833, with Postgres and Redis running, and 2 skipped (the opt-in Cloud live tests), plus the example's 1. `rust/` 768 and `cli/` 80, with `STRATA_REQUIRE_BACKENDS=1` against live Postgres and Redis, and `examples/rust-agent` 1. `cargo fmt`, `clippy -D warnings` and `dotnet format --verify-no-changes` are clean.
- **Mutation checks** (each broken, the script run, then restored). All five fail with a message that names the fault:
  - The generator left out of the engine's package: `pack-smoke` says the package doesn't contain it.
  - A dependent package that hides the generator: `pack-smoke` names the package.
  - A fifth packable project: `pack-smoke` lists what the solution made against what it should.
  - A CLI at another version: `versions` names the two manifests that differ.
  - A crate pinned to another version of its sibling: `versions` quotes the line.

**API compatibility (2026-11-29, STR-128).** Built as "Checking API compatibility" says, against the baseline `0.9.0`.

- **How it was built:**
  - `StrataApiBaseline` in `dotnet/Directory.Build.props`, and `versions.sh --baseline` to print it.
  - `EnablePackageValidation` and `PackageValidationBaselineVersion` in `dotnet/src/Package.props`, with no baseline for `Datalium.Strata.Mcp`.
  - The `api-compatibility` job in `rust-ci.yml`. It installs the `cargo-semver-checks` 0.51.0 release binary, checked against its SHA-256, rather than building the tool on every run. The CLI's release build waits for it, so once it fails on a break, a break can't be released.
- **What the first run found:** one mistake in `ValidationErrorKind`'s new `InvalidName` (#72), the same in both engines. It had been inserted in the middle, so every kind after it changed number. In .NET that is a binary break (CP0011): code compiled against `0.9.0` would have read `WaitInMap` as `BoundaryInMap`. In Rust it changes what `as` gives. `InvalidName` now goes last in both, with a comment saying a new kind goes last. Nothing is suppressed in .NET. In Rust the one break left is the planned one, `ValidationErrorKind` made `#[non_exhaustive]`, which the CHANGELOG's "Upgrading" explains.
- **Where it diverged:**
  - **`datalium-strata-macros` isn't checked.** `cargo-semver-checks` skips proc-macro crates without saying so. Its API is the attribute syntax and the `datalium-strata` items the generated code calls. Its tests and the 1.0 API review cover them.
  - **The local runs used Rust 1.99.** `cargo-semver-checks` 0.51 needs Rust 1.93 or later. CI's stable toolchain is newer than that.
- **Tests (each run locally):**
  - Packing with validation fails on the inserted enum member and passes once it goes last. The detailed build log shows validation running for each of the six packages.
  - `cargo-semver-checks` on the five crates reports the two `ValidationErrorKind` breaks before the fix, and only the `#[non_exhaustive]` one after.
  - The job's script, run in both modes, warns and passes in `report` mode and fails in `fail` mode.
  - `versions.sh --baseline` prints `0.9.0`, and fails with a message when `StrataApiBaseline` is missing.
- **The first breaks made on purpose in .NET** (the 1.0 API review's fix PR 3, `design/52`, 2026-11-29): `CompatibilitySuppressions.xml` in `Datalium.Strata`, `Datalium.Strata.Storage` and `Datalium.Strata.Cloud`, each listing exactly the breaks the CHANGELOG's "Upgrading" explains. Two breaks are invisible to package validation, so no file lists them: a default interface member made abstract (`IStrataToolProvider`'s four-argument `DispatchToolAsync`) and a renamed parameter (`IHistoryStore`'s `cancellationToken`).
- **`cargo-semver-checks` 0.51 reports some traits as newly sealed that aren't** (`SyncCheckpointStore`, `BlobStore`, `StrataTool`). Its sealing analysis (`trustfall-rustdoc-adapter` 61, `sealed_trait.rs`) counts a trait as sealed in the public API when the trait, or a type in a required method's signature, is reachable at any `#[doc(hidden)]` path, even when it is public at another, and it treats a required method returning the `BoxFuture` alias the same way. A hidden path kept for 0.9 code is exactly that, so the report lists them with the real breaks. All three stay open to implement; `design/52`'s Implementation Status lists them.
- **The public promise** (2026-11-30): [`STABILITY.md`](../STABILITY.md) at the repository root, linked from the README. It turns the rules above into what users are promised: what a patch, minor and major version may do, what is and isn't covered (telemetry names and settings keys are; text meant for people isn't), the deprecation policy (deprecated in 1.x, removed only in 2.0), the wire formats every 1.x reads, the supported .NET, Rust, PostgreSQL, Redis and CLI platforms, which versions get fixes, and where to get help.

## Not built (deliberately out of scope)

- **Publishing.** No tag is pushed and no package is uploaded by this change.
- **Signing** the packages, and a `SECURITY.md` and support statement (the evaluation's 1.0 gate).
- **A package per merge** (a CI feed).
- **A NuGet package or a crate for the CLI** (`dotnet tool`, `cargo install`): it stays a binary on the release.
- **Checked-in API listings** (`PublicAPI.Shipped.txt`, `cargo public-api` snapshots), which would show every API change in a pull request's diff, not only the breaks. The 1.0 API review (STR-128) decides them. API-compatibility checking itself was built on 2026-11-29 (above).
- **Trimming and AOT annotations** on the packages.
- **Changelog generation** from commits: it is written by hand, for a reader.
