# Datalium Strata: The 1.0 API Review

From `1.0.0-rc.1`, no 1.x release may break a public API. Anything in the public API that will need to change has to change now, or wait for a 2.0. This review lists the public surface of every `datalium-strata*` crate and `Datalium.Strata.*` package, checks the two engines against each other, and decides each item: keep, rename, hide, deprecate, or change its shape so that 1.x can grow it.

It is STR-128 (Jira), under the `1.0.0-rc.1` epic STR-126. It takes the decisions of STR-130 as given (core brief v1.21, OI-012), and feeds STR-129, the stability promise.

Two parts:

- **Part 1** (this part): what was reviewed, the rules for 1.0 that settle most findings at once, the specific changes, the decisions that are the maintainer's, and the order the fixes land in.
- **Part 2:** the five area reviews, finding by finding (AR-EX, AR-DM, AR-ST, AR-AI, AR-CH), with the evidence. Where Part 2 and Part 1 disagree, Part 1 decides.

It was written against `main` at `55b364b` (2026-11-29), after the API-compatibility checks of `design/36` ("Checking API compatibility") were merged.

---

## Decisions at a glance

| | Rule or change | Findings | When |
|:--|:--|:--|:--|
| R1 | A Rust enum or struct that will grow is `#[non_exhaustive]`, and gets constructors where users build it | AR-EX-2–6, AR-DM-1–5, AR-ST-12, AR-AI-1–4, AR-CH-1–6 | Before rc.1 |
| R2 | One documented path per Rust item. Other paths are `#[doc(hidden)]`, not removed | AR-EX-1, AR-DM-17, AR-ST-6, AR-AI-9 | Before rc.1 |
| R3 | Extension points stay open, and every method added in 1.x has a default. Everything else is sealed | AR-DM-7–9, AR-ST-13, AR-AI-5–6, AR-CH-18 | Before rc.1 (the flips); a rule after |
| R4 | Errors carry their cause: no public `String` errors, a store failure keeps its source | AR-DM-6, AR-EX-11, AR-CH-6, AR-CH-11, AR-AI-15 | Before rc.1 |
| R5 | Implementation details are not API: DDL, scripts, test hooks, plumbing become internal | AR-ST-3/4/7/8, AR-EX-7/8, AR-DM-10/11, AR-AI-7/8, AR-CH-9/10 | Before rc.1 |
| R6 | A short list of other libraries' types is accepted as public; the rest come out | AR-EX-12, AR-DM-19, AR-ST-9, AR-AI-10/11/17, AR-CH-7/8 | Before rc.1 (removals); policy in design/36 |
| R7 | Renames for parity: free in Rust (deprecated aliases), only where needed in .NET | AR-EX-13, AR-DM-15/16/18, AR-ST-10/11, AR-AI-12/14, AR-CH-12/15 | Rust: any time. .NET: before rc.1 or never |
| S1 | The SQLite history store gets one layout in both engines | AR-ST-1, AR-DM-14 | Before rc.1 |
| S2 | The .NET SQLite stores stop exposing EF Core | AR-ST-2 | Before rc.1 |
| S3 | `GraphExecutionResult` can gain a field in Rust | AR-EX-3 | Before rc.1 |
| S4 | A streaming run returns a named type, chunks first, in both engines | AR-EX-10 | Before rc.1 |
| S5 | `HumanSignal`: `reviewer`, not `reviewer_token`; `field_overrides` deprecated | AR-EX-6, AR-DM-3, AR-DM-21 | Before rc.1 |
| S6 | `#[strata_tool]`: generated code is hygienic, and the tool's error reaches the model | AR-DM-12, AR-DM-13 | Before rc.1 |
| S7 | The state codec: where field-level encryption and AOT will hook in | AR-EX-9, AR-ST-15, AR-DM-21 | Designed now; built after 1.0 |
| S8 | Settings keys: one documented map across the engines | AR-CH-13, AR-CH-14 | Before rc.1 (the typed fields); docs |
| S9 | Removals: `ExecutionContext` and its .NET siblings | AR-EX-15, AR-DM-20 | Before rc.1 or never |
| S10 | MCP, unpublished, takes every change it needs before its first publish | AR-AI-4, 8, 11, 12, 13, 15 | Before rc.1 |

Six questions were the maintainer's, and were decided as recommended on 2026-11-29 ("Decisions for the maintainer", below). Everything else follows a recommendation that no reviewer disputed, or one this part settles where two reviewers differed.

## What was reviewed

**The inventory.** Every public item, listed by tools, not by reading:

- **Rust:** `cargo public-api` 0.52.0 (rustdoc JSON, nightly 2026-11-25), each crate with all features, blanket and auto-trait impls left out. It lists each item at every path it can be reached by, so a type re-exported at the crate root appears twice.
- **.NET:** the public and protected types and members of each built assembly, read from metadata with `System.Reflection.MetadataLoadContext` (nothing loaded or run), with the attributes that matter (`Obsolete`, `EditorBrowsable`, `Experimental`, trimming).
- **Across the engines:** a script matched the two lists by normalized name (case, `_`, the `I` of an interface, Rust's `with_`, .NET's `Async`), and listed for each matched type the members on one side only, the types on one side only, the names defined twice in one engine, and every Rust struct with public fields.

| Crate | Structs | Enums | Traits | Aliases | Public modules | Functions and methods |
|:--|--:|--:|--:|--:|--:|--:|
| `datalium-strata` | 88 | 29 | 18 | 13 | 21 | 1075 |
| `datalium-strata-memory` | 39 | 3 | 2 | 1 | 15 | 443 |
| `datalium-strata-ai` | 20 | 10 | 3 | 8 | 2 | 348 |
| `datalium-strata-host` | 22 | 1 | 0 | 0 | 1 | 167 |
| `datalium-strata-mcp` | 9 | 0 | 1 | 3 | 1 | 84 |
| `datalium-strata-cloud` | 9 | 2 | 0 | 1 | 2 | 78 |
| `datalium-strata-macros` | two macros: `#[strata_tool]`, `#[derive(StrataSchema)]` | | | | | |

The Rust counts count an item once per path, and the function count includes trait-impl methods.

| Assembly | Types | Classes | Records | Interfaces | Enums | Members |
|:--|--:|--:|--:|--:|--:|--:|
| `Datalium.Strata` | 164 | 42 | 85 | 11 | 24 | 1067 |
| `Datalium.Strata.Storage` | 50 | 22 | 25 | 1 | 2 | 443 |
| `Datalium.Strata.AI` | 33 | 15 | 15 | 1 | 2 | 180 |
| `Datalium.Strata.Hosting` | 32 | 28 | 1 | 2 | 1 | 155 |
| `Datalium.Strata.Cloud` | 16 | 9 | 5 | 0 | 2 | 92 |
| `Datalium.Strata.Mcp` | 14 | 3 | 10 | 0 | 1 | 88 |

Matched by name: 118 type names in both engines, 116 in Rust only, 184 in .NET only. Most one-sided names are idioms (a Rust module of free functions against a .NET static class, .NET exceptions against Rust error values, .NET's `Strata*` prefixes where a BCL or Microsoft.Extensions.AI name would collide). The rest are findings.

**The review.** Five areas, each pairing a Rust crate with its .NET package, against one written brief: what to look for (the seven kinds below), the earlier decisions to keep, and one format per finding (items in both engines, kind, recommendation, evidence as `path:line`, whether doing it now breaks against `0.9.0`, whether it can wait, confidence).

| Area | Rust | .NET | Findings |
|:--|:--|:--|--:|
| Engine execution (AR-EX) | `datalium-strata`: graph, run, resume, recovery, waits, scheduler, streaming, validation | `Datalium.Strata`: Graph, Scheduling, Streaming, Validation, the run side of Interruption | 16 |
| Data model, store ports, observability, tools (AR-DM) | `datalium-strata`: schema, store, history, memory, observability, tools; `datalium-strata-macros` | `Datalium.Strata`: Interruption, Memory, Observability, Tools; the source generator | 21 |
| Storage (AR-ST) | `datalium-strata-memory` | `Datalium.Strata.Storage` | 15 |
| AI and MCP (AR-AI) | `datalium-strata-ai`, `datalium-strata-mcp` | `Datalium.Strata.AI`, `Datalium.Strata.Mcp` | 17 |
| Cloud and hosting (AR-CH) | `datalium-strata-cloud`, `datalium-strata-host` | `Datalium.Strata.Cloud`, `Datalium.Strata.Hosting` | 20 |

89 findings in all. The claims most of the changes rest on were checked again against the source while writing this part: the public DDL constants (`EfCoreCheckpointStore.cs:74`), the dropped tool error and the unqualified `Result`/`Box::pin` in `#[strata_tool]`'s output (`strata-macros/src/lib.rs:186-226`), `StrataCloudOptions::with_client(reqwest::Client)` (`strata-cloud/src/options.rs:88`) and `HttpServer::client(reqwest::Client)` (`strata-mcp/src/http.rs:76`), the duration settings (Rust reads a bare number as seconds, `strata-host/src/duration.rs:10`; .NET binds a `TimeSpan`, which reads `"30"` as 30 days), and the `MessageRole` duplicates.

**Breaks are counted against `0.9.0`.** Everything in the AI, Cloud, hosting, storage and engine APIs shipped in `0.9.0`, so a change to it breaks someone. MCP and the read-only store openers are new since `0.9.0` and not published: changing them breaks nobody.

---

## The rules for 1.0

### R1. What will grow is open to growth

**Rust.** A public enum whose set will grow is `#[non_exhaustive]`: every error, outcome, reason, status and kind, and every enum that mirrors a wire value set (the wire formats only grow, `schema/README.md`). So is every struct that will gain a field: results, reports, events, wire records, options with public fields. Only a true closed set stays exhaustive: a binary (`LeaseAttempt`, `LeasedSave`), or a partition the user should match in full (`BranchStatus`).

- A struct-like **variant** that will gain a field is marked too (`RunEventKind`'s variants, `Content::ToolCall`, `CloudError`'s variants, `StoreHealth`'s), and a unit variant that may gain one becomes an empty struct variant.
- Where users **build** a value, it gets a constructor first, because `#[non_exhaustive]` forbids struct literals and `..Default::default()` outside the crate: `Checkpoint::new` and `with_*`, `ChatMessage::new`, `ChatResponse::new`, `StreamChunk::new`, `Backoff::new`, `ThreadLease::new`, `LatestCheckpoint::new`, `CheckpointLogEntry::new`, `ThreadPage::new`, `MemoryMatch::new`, the `Content` and `ChatUpdate` constructors, `BreakerOptions::new`.
- **Settings structs** (`datalium-strata-host`) are serde shapes, read and set field by field: `#[non_exhaustive]` keeps that working and only forbids literals. Their fields stay public.
- **Overturned from the first list** in STR-128's comment: of the enums it called "likely closed", `PartialResults`, `Jitter`, `CheckpointPolicy`, `MessageRole`, `MemoryIndex`, `Role`, `ToolFailures`, `MaxTokensField` and `ModelHealthState` become non-exhaustive too. Each has a plausible next value (OpenAI's `developer` role is one), and users mostly pass them rather than match them. `BranchStatus`, `LeaseAttempt` and `LeasedSave` stay exhaustive.

The full verdicts, enum by enum and struct by struct, are in AR-EX-2, AR-DM-5, AR-AI-1–3 and AR-CH-1–5.

**.NET.** An enum can gain a member only at the end (the lesson of `ValidationErrorKind`, `design/36`). A closed record hierarchy (`RunEvent`, `GraphExecutionResult`, `MemoryIndex`) keeps its private base constructor, so a new case is possible, and 1.x adds new failures only as subclasses of an existing case (as `NodeFailed`, `HopLimitExceeded` and `NotAdmitted` subclass `Failed`). A record gains a property only as an `init` property, never as a new positional parameter, and no type a user creates gains a `required` member.

### R2. One documented path per Rust item

Each path is API for all of 1.x, and Rust can't deprecate a `pub use`. Today 100 names are reachable at two paths.

- **`datalium-strata`:** an item's path is the module that defines it (`store::CheckpointStore`, `wait::EventSignal`, `lease::LeaseOptions`). The crate's modules are real namespaces that the samples import from. `BoxFuture` moves to the root (its 150 uses), `StrataError` stays there, and `serde_json` stays at the root, hidden, for the macros. The prelude's contents are fixed now, because a name added to a glob later can collide with a user's glob: the tool items it has, plus `StateGraph`, `CompiledGraph`, `CompileOptions`, `RunOptions`, `GraphExecutionResult`, `HumanSignal`, `NodeContext`, `NodeError`, `RecoveryPolicy` and `store::CheckpointStore`.
- **The other crates:** flat at the crate root. Their modules are file splits. Every store, options type, trait and kept constant is re-exported at the root (today only some are), and `datalium-strata-memory` gets one public `metrics` module for its metric names, which are a dashboard contract.
- **The other paths are hidden, not removed.** The `checkpoint::` re-exports of `store` items, `recovery::SkippedThread`, `store::BoxFuture`, the leaf crates' modules and `datalium_strata_ai::route` get `#[doc(hidden)]`. Code written for 0.9 keeps compiling, the docs show one path, `cargo-semver-checks` treats hidden items as outside the API, and 2.0 removes them. (AR-EX-1 proposed deleting them; AR-DM-17 showed that deletion breaks 116 files in this repository alone, for no gain a hidden path doesn't give.)
- `design/36` records that `#[doc(hidden)]` items are outside the 1.x promise, which STR-129 carries into the public promise.

### R3. Extension points stay open; everything else is sealed

**Open, and every method added in 1.x gets a default** (a Rust default method, a C# default interface member) that keeps the old behaviour or returns the "unsupported" error, as the lease methods already do: the checkpoint, history and memory store ports (`CheckpointStore`, `CheckpointQuery`, `CheckpointRetention`, `HistoryStore`, `MemoryStore`, `MemoryRetention`, the blob store), `RunObserver`, the tool trait and `ToolRegistry` middleware, `ChatClient` and `Embedder`, and in .NET `IStreamContext` and the interfaces `IStrataBuilder` and `IStrataDriverStatus` (consumed, not implemented, but libraries may wrap them). Six of these have no default method today, so their next method is the test of the rule.

Fixed now, because they can't be fixed later:

- **The tool traits call the wrong way round** (AR-DM-7). In both engines the call without a context is the required one, and the one the registry uses is the default. Flip them: Rust `execute_with` required, `execute` defaulted; .NET the four-argument `DispatchToolAsync` abstract. The macro and the generator already implement both, so only hand-written tools change (`strata-mcp`). `name() -> &'static str` stays (STR-92).
- **.NET `ICheckpointStore` requires the synchronous `Save` and `Load`** (AR-DM-8). Give each pair a default that calls the other, as `Stream` does, so a store implements either. `IHistoryStore` returns `ValueTask` and names its token `cancellationToken`, like the other ports.
- **.NET blob stores** get a default `CheckReadableAsync`, so a custom one can fail a read-only open early, as in Rust (AR-ST-13).
- **Sealed:** Rust's two extension traits on `StateGraph` in `datalium-strata-ai` get the sealed-trait pattern (AR-AI-5), so 1.x can add `add_agent_node_with` and the like.

### R4. Errors carry their cause

- **The store errors stop being a public `String`** (AR-DM-6, AR-CH-6). Rust `CheckpointStoreError`, `HistoryStoreError`, `MemoryStoreError` and `HostError` become opaque structs: `new(message)`, `message()`, `with_source(error)` (kept in an `Arc`, so `Clone` stays) and `Error::source()`. `Display` stays the message, and `PartialEq` compares messages, so tests that compare errors keep working. That leaves room for a `#[non_exhaustive]` `kind()` (transient, conflict, refused input) in 1.x, which is what lets the Cloud store's `is_unavailable`/`is_unauthorized`/`is_entitlement_exceeded` stop matching message prefixes (AR-CH-11).
- **A run's store failure keeps the store error** (AR-EX-11). Rust gets `StrataError::Store(CheckpointStoreError)` in place of about ten `ExecutionAborted("failed to persist state …: {err}")` strings, matching .NET, where the store's exception propagates. This is a semantic break for code that matched `ExecutionAborted`, which is why it goes in now.
- **`StrataError` and `NodeError` implement `Display` and `std::error::Error`.** Today `?` into `anyhow` or `Box<dyn Error>` doesn't work. Additive.
- **A tool failure can say it is transient** (AR-AI-15). `StrataError::ToolCallFailed` gains `transient` and `retry_after` (its variant marked `#[non_exhaustive]`), so an MCP transport fault is retried by default in Rust, as it is in .NET, and `mcp_fault_classifier`, which matches message prefixes, never ships.
- Typed refusals (`ThreadNotFound`, `NotResumable`, `GraphMismatch`) can come in 1.x as new variants and new `Failed` subclasses, once R1 has made `StrataError` non-exhaustive.

### R5. Implementation details are not API

Made `internal` / `pub(crate)` now:

- **.NET storage:** the SQL DDL, Lua scripts and schema-version constants (`CheckpointLogDdl`, `SaveScript`, `StoreSchemaVersions.*` and the rest, AR-ST-3). A public `const` is compiled into the caller, so a caller built against 1.0 would keep 1.0's DDL and versions after an upgrade. The contract is `schema/README.md`, its fixtures and STRATA-SPEC-005. The `Storage.Schema` records that duplicate the engine's (`Checkpoint`, `CheckpointStatus`, `Decision`, `Wait`, `HistoryRecord`, `MessageRole`), which only tests use (AR-ST-4). The records that stay public are sealed.
- **Rust storage:** the same constants, `postgres_store::connect`, `config_from_url`, `is_transient_sqlstate` and `is_transient_reply` (AR-ST-8), and `mod schema`. Test hooks move behind a non-default `test-hooks` feature (AR-ST-7): one of them, `execute_unguarded`, can switch off a read-only store's `PRAGMA query_only`.
- **The engine:** Rust `CompiledGraph::definition` (a public, writable field next to `to_definition()`), and .NET `CompiledGraph.Topology` next to `ToTopology()` (AR-EX-7). Eight closure type aliases that no signature uses, and `mod subgraph` with them (AR-EX-8).
- **Engine-to-AI plumbing** (AR-DM-10): model-route instrumentation (`ModelRouteScope` and the breaker-transition function) becomes `internal` with `InternalsVisibleTo("Datalium.Strata.AI")` in .NET, `#[doc(hidden)]` in Rust. `ModelCallScope` stays public: it is the documented hook for an application's own model client.
- **AI, MCP and Cloud:** the providers' `body()` test methods (`#[doc(hidden)]`, AR-AI-7), MCP's protocol version constants (AR-AI-8), the Cloud wire headers (AR-CH-9; the four error codes stay public, as `static readonly` in .NET so a changed value isn't compiled into callers), and two host helpers public only for tests (AR-CH-10).
- **Kept public, on purpose, as a "store author kit"** (AR-DM-11): the helpers a third-party store needs to refuse and report exactly as Strata's own do (Rust's free `store::`/`memory::` functions; .NET `ThreadLeases`, `CheckpointTimestamps`, `MemoryRecords`). Their messages are pinned by the shared fixtures, so they are documented as one group, with that said. Only .NET `MemoryRecords.Truncate`, `ByteOrder` and `NoMetadata` are hidden.
- **What the macros and the generator call** stays at its path and signature (AR-DM-12): it is public in practice. `__schema` can stay hidden and change, because the core pins the macros with `=`.

### R6. Other libraries' types: a short accepted list

Each library type in a public signature ties Strata 1.x to that library's major version. `cargo-semver-checks` doesn't see it, so it is a written policy in `design/36`:

- **Accepted (Rust):** `serde` 1 and `serde_json` 1 (state is JSON by design), `tokio` 1, `futures-core` 0.3 (`Stream`), and three pre-1.0 crates, each the point of its API: `tokio-util` 0.7 (`CancellationToken`, not wrapped: a newtype would re-pin the same version and make users convert the tokens they have), `chrono` 0.4 (timestamps) and `tracing` 0.1 (`NodeContext::span`). A major of any of them is a Strata 2.0. `tokio_postgres::Client` in `from_client` is accepted too, as the way to bring your own connection.
- **Accepted (.NET):** the BCL, `Microsoft.Extensions.*` abstractions, and `Microsoft.Extensions.AI.Abstractions` 10.x as the model abstraction for all of 1.x (AR-AI-10): NuGet resolves it as a minimum, so an app may run a later one, and a binary-breaking MEAI major would be answered with a Strata 2.0 or a side-by-side package, not a 1.x break.
- **Removed before rc.1:** `reqwest::Client` from public signatures: `StrataCloudOptions::with_client` (AR-CH-7) and MCP's `HttpServer::client` (AR-AI-11). The reqwest 0.12 → 0.13 move already broke the Cloud one once, in `0.9.0-preview.3`. Specific options (a proxy, root certificates, timeouts) come when users ask; `datalium-strata-ai` already builds its own client and exposes none.
- **Deprecated:** `PostgresMemoryStore::from_pool(deadpool_postgres::Pool)` (AR-ST-9), the only `deadpool` type in the API, on one store of three.
- **A Strata-owned TLS type** (AR-ST-9): when STR-158 adds `with_tls`, its parameter is a Strata type (mode, CA path, optional client certificate and key), never `rustls::ClientConfig` or `native_tls::TlsConnector`, and it goes on the memory stores' options too.
- **Cargo features are part of the promise** (AR-AI-17): the names and defaults of `openai`, `anthropic`, `stdio` and `http`. `reqwest` becomes optional in `datalium-strata-ai`, behind the two provider features, which is additive.

### R7. Renames for parity

The parity rule asks for the same names where each language allows. A Rust type can be renamed in 1.x without a break (`#[deprecated] pub type Old = New;`), so Rust takes the .NET name wherever the Rust one is the outlier; a .NET rename is a hard break and is made only where the .NET name is wrong, not just different.

- **Rust, with deprecated aliases** (any time, best before rc.1 so the 1.0 docs show one name): `RunConfig` → `RunOptions`; `Jitter` → `BackoffJitter`, `Backoff` → `RetryBackoff`, `Join` → `JoinPolicy`, `SchedulerOptions` → `RunSchedulerOptions`; `with_config` → `with_run`; the six `*Def` → `*Definition`; `Deltas` → `DeltaOptions`, `GroupCommit` → `GroupCommitOptions`, `Offload` → `OffloadOptions`, `StoreRetry` → `StoreRetryPolicy`, `BlobStore` → `CheckpointBlobStore`; `Decisions` → `StrataCloudDecisions`, `DecisionPage` → `CloudDecisionPage`, `DecisionQuery` → `CloudDecisionQuery`, `RetryPolicy` → `StrataCloudRetryPolicy`; builder setters to `with_*` everywhere (AR-AI-12, AR-DM-18); one `Clock` alias instead of three (AR-CH-8, AR-ST-11).
- **.NET, before rc.1:** `CheckpointRetention` (the static class) → `PurgeStates`, freeing the name (AR-DM-15); `RetentionOptions` → `RetentionDriverOptions` and `MemoryRetentionOptions` → `MemoryRetentionDriverOptions` (AR-CH-15; users meet them only as inferred lambda parameters); the SQLite stores (S2). `CompilationOptions` → `CompileOptions` is Decision 5.
- **Store construction:** "files `Open`, servers `Connect`" in both engines (AR-ST-10). .NET Postgres stores gain `ConnectAsync` and mark `OpenAsync` `[Obsolete]`. `PostgresCheckpointStore.OpenReadOnlyAsync` becomes `ConnectReadOnlyAsync` now, which is free: it is new since 0.9.0. The prefix-only overloads are deprecated (AR-ST-14).
- **Recorded, not renamed:** where a .NET name avoids a collision (`StrataMemory` and `System.Memory<T>`, `StrataChat` beside MEAI's types, `CheckpointThreadState` and `System.Threading.ThreadState`) or follows its engine's model (`ToolProvider` / `tool_set`, `Admission` / `RunSlot`). A cross-engine name map goes into design/44's and design/50's Implementation Status (AR-AI-14).

---

## Specific changes

### S1. The SQLite history store gets one layout (AR-ST-1, AR-DM-14)

A SQLite history file written by one engine can't be read by the other: .NET writes table `HistoryRecords` with roles `"User"`, Rust `history_records` with `"user"`. It breaks the one-wire-format rule, and the public Known limitations page lists it.

- **.NET** writes Rust's layout, `history_records (session_id, sequence, role, content, timestamp)` with lowercase roles, which its Postgres history store already writes. When it opens a file it copies any `HistoryRecords` rows into `history_records` (with `lower(Role)`) in one transaction and drops the old table, and it reads roles case-insensitively.
- **Both engines** record the history component's version in `strata_schema_version`, a columns fixture pins the layout, and the cross-engine test gains a history step.
- **One `MessageRole` per engine:** Rust's `history::MessageRole` gets serde (snake_case), `as_str` and `parse`, and `schema::MessageRole` goes (R5); .NET's `Storage.Schema.MessageRole` goes, and `Memory.MessageRole` is written by its lowercase wire name everywhere. Both are non-exhaustive (R1).
- **Wire:** `schema/README.md` and the CHANGELOG record the SQLite history layout and its version. Older .NET files migrate forward, as every store does (`design/34`).

### S2. The .NET SQLite stores stop exposing EF Core (AR-ST-2)

Today a .NET app can't open a SQLite checkpoint or history file without building EF Core options by hand, and the two `DbContext`s and their entities are public.

- `EfCoreCheckpointStore` and `EfCoreHistoryStore` become `SqliteCheckpointStore` and `SqliteHistoryStore`, in `Datalium.Strata.Storage.Sqlite` beside `SqliteMemoryStore`, with `SqliteStoreOptions`.
- They take the shape `SqliteMemoryStore` has: `OpenAsync(path, options)`, `CreateInMemory(options)` and, for checkpoints, `OpenReadOnlyAsync(path)`. The clock moves into `SqliteStoreOptions.TimeProvider`.
- The `DbContext`s, the entities and the `DbContext`/`SqliteConnection` constructors become internal.
- This breaks every .NET SQLite user once, with a one-line migration, and it is what lets S1 change the layout. The old names don't stay as `[Obsolete]` forwards: their constructors take EF Core types, which is what is being hidden.

### S3. `GraphExecutionResult` can gain a field in Rust (AR-EX-3)

STR-130 requires that a run's result can carry per-run token totals after 1.0. .NET's records already can. Rust's tuple variants can't: `Completed(S)` can never gain a field.

- The enum and each variant become `#[non_exhaustive]`, and the tuple variants become struct variants: `Completed { state }`, `Failed { error }`.
- Accessors so most code needs no pattern: `state()`, `into_state()`, `error()`, `thread_id()`, `is_completed()`. Constructors `completed(s)` and `failed(e)` for crates and tests that build results.
- `Debug` where `S: Debug` and `Clone` where `S: Clone` (AR-EX-16).
- This is Decision 1: every `Completed(s)` / `Failed(e)` pattern changes (about 100 in this repository).

### S4. A streaming run returns a named type (AR-EX-10)

Rust returns `(JoinHandle, Receiver)`, .NET `(Reader, Completion)`: a tuple can't gain a member (a run id, an event channel, a cancel handle), and the two engines put the pair in opposite orders. Both return `StreamingRun<S>` / `StreamingRun<TState>`, chunks first, then the result: Rust with `chunks`, the result handle and `into_parts()`; .NET a sealed class with `Chunks`, `Completion` and a `Deconstruct`, so `var (reader, done) = …` still compiles. The `tokio` types then leave the signature.

### S5. `HumanSignal` (AR-EX-6, AR-DM-3, AR-DM-21)

- `reviewer_token` / `ReviewerToken` becomes `reviewer` / `Reviewer` in both engines. The doc says the value is "never a credential", the decision it records already calls it `reviewer`, and "token" invites a credential into a field that is persisted and shown to every observer.
- `field_overrides` / `FieldOverrides` and `with_field_override` are deprecated: `with_override(key, "text")` writes the same JSON string.
- Rust `HumanSignal` and `EventSignal` become `#[non_exhaustive]`, built with `approve`, `reject` and `with_override`, which is how most code already builds them. .NET `HumanSignal` becomes a non-positional record with `init` properties and `IReadOnlyDictionary` overrides, keeping its factories.

### S6. `#[strata_tool]` (AR-DM-12, AR-DM-13)

- **Hygiene:** the generated code writes `Result`, `Box::pin`, `Send`, `Ok` and `drop` unqualified (`strata-macros/src/lib.rs:160`, `:186-228`), so a tool fails to compile in a module that declares `type Result<T> = …`. Qualify them. Breaks nothing.
- **The tool's error reaches the model:** today the generated code maps any error to `ToolExecutionFailure(name)` and drops it (`lib.rs:225`), so a Rust model is told only that the tool failed, while .NET passes the exception's message. Route the error through a hidden helper: a `StrataError` passes through (so a tool can return `ToolCallDenied`), a `Display` error becomes `ToolCallFailed` with its message, anything else keeps today's mapping. Adding a `Display` bound later would be a break, so it is now or never. This is a behaviour change: what the model reads after a failed tool call (Decision 4).

### S7. The state codec: where field-level encryption will hook in (AR-EX-9, AR-ST-15)

NFR-SEC-01 (field-level encryption) and AOT (FR-TC-04) were planned for after 1.0 on the condition that the API leaves room for them (core brief v1.21). It does, on the compile options, in two layers:

1. **Type to JSON, per graph (.NET only):** `CompilationOptions.StateJsonOptions` (`JsonSerializerOptions`). A source-generated `JsonSerializerContext` as its resolver makes it AOT-safe. It replaces the default-options `JsonSerializer.SerializeToNode(state)` and `Deserialize<TState>()` calls in `CompiledGraph.*.cs` (13 sites). Rust needs nothing: serde is static.
2. **JSON to stored JSON, for encryption (both):** Rust `CompileOptions::with_state_codec(Arc<dyn StateCodec>)`, .NET `CompilationOptions.StateCodec` (`IStateCodec`): `encode` / `decode` on the state's JSON with a `StateScope` (thread id, level path, graph identity, run metadata; non-exhaustive), enough for a per-tenant key. It runs after every `serde_json::to_value(state)` and before every `from_value` in `checkpoint.rs` (13 sites).

It belongs on the compile options, not the run options: it must be the same for every run, resume, signal, end, recovery and wake of a thread, and the drivers hold the compiled graph, so they inherit it. Signal overrides merge on plain JSON, between `decode` and deserialization. The stores get no option: they already receive JSON (AR-ST-15), and design/41 will record that an encrypted field gains nothing from deltas or offload deduplication. Both options are additive, so nothing changes now; a design doc of its own comes with NFR-SEC-01. **The one fix now:** .NET `RunOptions.Metadata` and `Checkpoint.Metadata` become `IReadOnlyDictionary`, like every other metadata parameter (AR-EX-9, AR-DM-21).

### S8. Settings keys: one documented map (AR-CH-13, AR-CH-14)

The configuration keys are a public contract. One document configuring both engines isn't the goal; a documented one-to-one map is: PascalCase for .NET, snake_case for Rust, with the listed exceptions (`url` against `ConnectionString`, Rust-only `pool_size`, no Cloud section in Rust yet). Two fixes:

- **Durations:** Rust reads a bare number as seconds, .NET's `TimeSpan` binding reads it as days: `"30"` is a factor of 86,400 apart. Rust also accepts .NET's `[d.]hh:mm:ss` form (additive), and both engines' docs say a bare number differs.
- **Typed fields:** Rust's retention states and memory-index kind become enums, read case-insensitively, so an unknown name fails when settings are read, not when the host runs. A Rust `StrataCloudSettings` can wait until after 1.0, given R1 on the settings structs.

### S9. Removals (AR-EX-15, AR-DM-20)

`ExecutionContext` (Rust, with `NodeContext::execution_context()`) and `StrataExecutionContext` (.NET) predate `NodeContext`, which now carries the thread id, history and metadata itself. Nothing in the engines, the other crates or the samples takes one. Rust's public fields block growth for a type nobody consumes. This is the only window to remove them (Decision 6).

### S10. MCP before its first publish (AR-AI-4, 8, 11, 12, 13, 15)

`datalium-strata-mcp` and `Datalium.Strata.Mcp` are published for the first time in `1.0.0-rc.1`, so every change is free now and a break after: the struct variants of `McpError` and `TraceContext` marked non-exhaustive (with `TraceContext::new`), the protocol constants hidden (`[&str; 4]` would make a new version a break), `HttpServer::client(reqwest::Client)` removed, the builders renamed to `with_*`, `ToText()` split so the same name means the same in both engines, and `mcp_fault_classifier` dropped in favour of R4's transient tool failure.

---

## Decisions for the maintainer

**Decided 2026-11-29: all six as recommended** (1 yes, 2 yes, 3 yes, 4 yes, 5 no, 6 yes). The rest of Part 1 is written to them.

1. **Break the Rust API broadly in `1.0.0-rc.1`, as the one exception to the `0.9.0` promise?** R1, R4, S3 and the rest touch most Rust users: an exhaustive `match` needs `_`, a struct literal becomes a constructor, `Completed(s)` becomes `Completed { state, .. }` or `result.state()`. The alternative is to keep each type as it is and give up growing it in 1.x. **Recommendation: yes.** Each break is mechanical (the compiler names the fix), goes in the CHANGELOG's one "Upgrading" section with `ValidationErrorKind`'s, and avoids a 2.0 for each type that grows. STR-129 then says rc.1 was the exception.
2. **Fix the SQLite history layout (S1) and rename the .NET SQLite stores (S2) in `1.0.0-rc.1`?** It breaks every .NET SQLite user once. The alternative is to ship 1.0 with two layouts and say so. **Recommendation: yes.** It is the one place the wire-format rule is broken today, and S2's rename is what lets S1 change the layout safely.
3. **Accept R6's dependency list?** It makes `tokio-util` 0.7, `chrono` 0.4 and `tracing` 0.1 (pre-1.0 crates) part of the promise: their next major is a Strata 2.0. And it removes the two `reqwest::Client` options. **Recommendation: yes.** Wrapping them would cost the interop users want, and the reqwest options have already broken once.
4. **Let a Rust tool's error reach the model (S6)?** Today Rust says only "the tool returned an error"; .NET passes the message. After the change a Rust model reads the error's `Display` text, which may say more than a tool author meant to show. **Recommendation: yes,** for parity, documented as "what your error's `Display` says, the model reads". Now or never: it needs a bound on the tool's error type.
5. **Rename .NET `CompilationOptions` to `CompileOptions`?** Rust and the docs say "compile", and Roslyn has its own `CompilationOptions`. It is a hard break for every .NET user who compiles a graph with options. **Recommendation: no.** The name is different, not wrong. Record it in the name map, and leave the hard .NET breaks for what is wrong (S2, R5).
6. **Remove `ExecutionContext` (Rust) and `StrataExecutionContext` (.NET) now (S9)?** Nothing uses them, and this is the only window. .NET's `IExecutionContext` stays: `NodeContext` implements it, and tests use it as a seam. **Recommendation: yes,** with their removal in "Upgrading".

---

## Order of the work

**Before `1.0.0-rc.1` (2026-12-14): everything that would be a break later.** One PR per kind of change, each in both engines, each adding its lines to the CHANGELOG's "Upgrading" and fixing the docs samples it breaks:

1. **Exhaustiveness and constructors (R1, S3, S5's Rust part).** The largest diff, mostly mechanical: the attributes, the constructors, the samples and every exhaustive match in the repository.
2. **Errors (R4).** The opaque store errors, `StrataError::Store`, the `Error` impls, the transient tool failure.
3. **Hiding and sealing (R2, R3's flips, R5, S9).** Paths, `#[doc(hidden)]`, `internal`, the test-hooks feature, the tool-trait flip, the .NET store defaults, the removals.
4. **Storage (S1, S2, R7's store construction names).** The SQLite layout and its migration, the renamed .NET SQLite stores, `ConnectAsync`, the cross-engine step.
5. **Shapes and names (S4, S5's .NET part, S6, R6's removals, R7's renames, S8's typed fields, S10).** The streaming type, the macro, the reqwest removals, the renames with aliases, MCP.

Each fix PR runs the checks from `design/36`: the .NET suppression file lists exactly the intended breaks, and the Rust report lists exactly the "Upgrading" entries.

**After 1.0, in 1.x (additive):** the state codec and the .NET serializer options (S7, with NFR-SEC-01 and FR-TC-04), typed refusals, the Rust `StrataCloudSettings`, `with_deadline_at` and a clock option, the smaller parity gaps in Part 2, and the cross-engine name map's remaining additions.

**Scope against the date.** The five fix PRs are larger than any one change since `0.9.0`, and they share the two weeks before rc.1 with STR-158, STR-159 and STR-160. If they don't all fit, the order above is also the order of importance: 1 to 3 can't move past rc.1, while most of 5's renames are free in Rust at any time. **Decided 2026-11-29:** if the work doesn't fit, STR-159 (the CLI's macOS ARM64 and static binaries) and STR-160 (the dispatch benchmark) move past rc.1, since neither touches the API. The fix PRs and STR-158 (TLS, which adds Rust API) come first.

---

## Implementation Status

Review written 2026-11-29, and its six decisions taken the same day. The fixes land in the PRs above, and each records itself here.

**Fix PR 1, exhaustiveness and constructors (R1, S3, S5's Rust part), 2026-11-29.** Rust only, as R1 says.

- **Marked `#[non_exhaustive]`:** every enum and struct R1 lists, every `RunEventKind` variant (its two unit variants became empty struct variants), `GraphExecutionResult` and its variants (`Completed { state }`, `Failed { error }`), and MCP's `McpError` variants and `TraceContext`. `datalium-strata-cloud`'s `RetryPolicy` got private fields and a builder instead.
- **Constructors added where code outside the crate builds a value:** for example `Checkpoint::new` and its `with_*`, `CheckpointWait::{human, event, timer}`, `HumanSignal::new`, `ChatMessage::new`, `StreamChunk::new`, `Backoff::new`, the store result types' `new`, `ChatResponse::new`, `Content`/`ChatUpdate` constructors, `ResponseFormat::json_schema`, `BreakerOptions::new`, `RetryPolicy::new` and `MemoryIndex::hnsw_with`.
- **Where it diverged:**
  - `GraphExecutionResult::state()` and `into_state()` return a completed run's state only, so `state().is_some()` means "completed", as .NET's `Completed.State`. An interrupted or cancelled run's state stays in its variant's fields.
  - Host settings with `kind: hnsw` go through `MemoryIndex::hnsw_with`, so an out-of-range `m` or `ef_construction` now fails at start, not when pgvector creates the index. The CHANGELOG says so.
  - The design docs' older Rust snippets (design/03 to design/40, SPEC-001 and SPEC-002) still show the 0.9 literals and patterns. They are records of their time; the docs samples and README are updated.
- **Checks:** fmt, clippy `-D warnings` and the tests pass in all four Cargo projects, with Postgres and Redis (`rust/` 1,265 tests, `cli/` 95, `examples/rust-agent` 1, `examples/docs-snippets/rust` 130). `cargo-semver-checks` against `0.9.0` reports only breaks the CHANGELOG's "Upgrading" lists.

**Fix PR 2, errors (R4), 2026-11-29.** Rust only; .NET already behaves this way.

- **Opaque store errors:** `CheckpointStoreError`, `HistoryStoreError`, `MemoryStoreError` (one private macro in `datalium-strata`) and `HostError` (written out in `datalium-strata-host`) have `new`, `message()`, `with_source()` and `Error::source()`, the source in an `Arc`, and `PartialEq` on the message. The stores attach the driver's error where they had it: `tokio_postgres`, `redis` (through `strata-memory`'s retry `Failure`, which now carries the source), `rusqlite`, `serde_json`, I/O, chrono's parse error, and the Cloud store's `CloudError`. No message changed.
- **`StrataError::Store(CheckpointStoreError)`** replaces every `ExecutionAborted(err.0)` in `checkpoint.rs` (runs, resumes, ends, recoveries, timeouts, the lease checks) and `strata-cloud`'s worker, and `recover_stale`'s and `wake_due_with`'s listing failure. None of those added context to the store's message, so `Store` is the bare store error and its `Display` is the old message: no `context` string was needed. The `failed to persist state after …` messages are serde failures, not store failures, and stay `ExecutionAborted`.
- **`StrataError::InvalidOptions(String)`** for `RunScheduler::new`, and also `recover_stale`'s and `wake_due_with`'s refused options, where .NET throws `ArgumentException` too. A run's own refused config stays `Failed { error: ExecutionAborted }`: it is a run's result, not a refused call.
- **`Display` and `Error`** for `StrataError` (through `observability::error_message`, which gained the two new variants) and `NodeError` (its message). `source()` is the store error for `Store`.
- **The Cloud helpers** downcast `StrataError::Store`'s source to `CloudError::{EntitlementExceeded, Unavailable, Unauthorized}`.
- **`ToolCallFailed`** is `#[non_exhaustive]` with `transient` and `retry_after`, built with `StrataError::tool_call_failed` and `tool_call_failed_transient(tool, message, retry_after)`. MCP marks a failure transient exactly where `McpError::is_transient()` is (what `mcp_fault_classifier` matched), and the classifier is gone. The agent asks its fault classifier first, then makes a transient `ToolCallFailed` a transient `NodeError` (`TransientAfter` with a hint), as .NET's `StrataAgent` asks its classifier before `ModelFaults`' defaults.
- **Where it diverged:**
  - The source is held in a private wrapper that implements `UnwindSafe` and `RefUnwindSafe`, as `anyhow::Error` does. A bare `Arc<dyn Error + Send + Sync>` would have taken both auto traits away from the store errors and, through them, from `StrataError`, `GraphExecutionResult` and the recovery and wake reports: a break `cargo-semver-checks` found.
  - `with_source` keeps an `Arc<dyn Error + Send + Sync>` it is given as it is, so a cause handed from one error to another isn't wrapped twice and still downcasts.
  - The MCP HTTP transport reads no `Retry-After`, as in .NET, so MCP's `retry_after` is always `None`.
  - `strata-host`'s driver failure kind, taken from the error's `Debug` name, says `Store` for a store failure while listing, where it said `ExecutionAborted`.
  - The docs samples drop `.map_err(|e| e.0)` (the errors convert with `?`); the timeout middleware sample's failure is transient, as .NET's `TimeoutException` is.
- **Parity, read not changed:** .NET's run rethrows a store's exception (`CompiledGraph.Interruption.cs`), and its MCP transport faults are `IOException` / `HttpRequestException` / `TimeoutException`, which `ModelFaults.Classify` makes transient. One difference was found and closed: .NET made an HTTP `408` or `409` transient (`IsTransientStatus`) and Rust's `McpError::is_transient` didn't. It now uses the rule both engines' model calls use (`datalium_strata_ai::is_transient_status`), written out in `strata-mcp`, which doesn't depend on the AI crate.
- **Checks:** fmt, clippy `-D warnings` and the tests in all four Cargo projects, with Postgres and Redis (`rust/` 1,272 tests, of which `strata-host`'s `postgres_settings_open_a_memory_store_that_is_migrated_or_only_checked` fails locally with `type "vector" does not exist`, as on `main`; `cli/` 95, `examples/rust-agent` 1, `examples/docs-snippets/rust` 130). `cargo-semver-checks` against `0.9.0` reports only breaks the CHANGELOG's "Upgrading" lists. The .NET MCP tests (197) pass unchanged.

**Fix PR 3, hiding and sealing (R2, R3's flips, R5, S9), 2026-11-29.** Both engines: the first fix PR that breaks .NET.

- **R2, one documented path per Rust item.** Nothing was removed, so 0.9 code keeps compiling through the hidden paths.
  - `datalium-strata`: the `checkpoint::` re-exports of the `store`, `wait` and `lease` items, `recovery::SkippedThread`, `store::BoxFuture` (`BoxFuture` is defined at the root now) and the root's `serde_json` are `#[doc(hidden)]`. The prelude's contents are fixed: the tool items, `StateGraph`, `CompiledGraph`, `CompileOptions`, `RunConfig` (`RunOptions` after fix PR 5, a comment says), `GraphExecutionResult`, `HumanSignal`, `NodeContext`, `NodeError`, `RecoveryPolicy` and `store::CheckpointStore`. No in-repo glob import became ambiguous.
  - The leaf crates are flat. `datalium-strata-memory` re-exports every store, options type and kept constant at the root, and its modules are hidden; its metric names moved to one public `metrics` module, with hidden re-exports at their 0.9 paths. `datalium-strata-ai` re-exports the six `route`-only items at the root and hides `route`; `datalium-strata-cloud` the four error codes, hiding `wire`. `-host` and `-mcp` had no public modules.
  - The docs samples (24 Rust regions), `examples/rust-agent`, `cli/src` and `strata-bench` import from the documented paths. The in-repo tests keep the old ones, which shows they still compile.
- **R3's flips.** Rust `StrataTool::execute_with` is required and `execute` the default; the MCP tool and the hand-written test tools implement `execute_with`. .NET `IStrataToolProvider`'s four-argument `DispatchToolAsync` is abstract and the two-argument one the default. .NET `ICheckpointStore.Save`/`Load` default to waiting for `SaveAsync`/`LoadAsync` (the XML docs say that implementing neither recurses), and the engine's internal observed store dropped its throwing stubs. .NET `IHistoryStore.AppendAsync` returns `ValueTask` and both members take `cancellationToken`. .NET `ICheckpointBlobStore.CheckReadableAsync` is a default member that `ReadOnlyStores.CheckBlobsAsync` calls; `FileSystemCheckpointBlobStore` implements it. `StateGraphAiExt` and `McpRegistryExt` are sealed.
- **R5, implementation details.** Rust: the memory crate's DDL, scripts, `schema_versions`, `schema`, `deltas` versions and helpers are `pub(crate)`, its test hooks behind the non-default `test-hooks` feature; `CompiledGraph::definition`, the eight closure aliases and `mod subgraph` are crate-private; `ModelRouteScope`, `model_breaker_transition` and the providers' `body()` are `#[doc(hidden)]`; the Cloud headers, the host's `wait_after` and `MAX_BACKOFF`, and MCP's protocol versions are crate-private. .NET: the storage DDL, scripts and `StoreSchemaVersions` are `internal`, the `Storage.Schema` duplicates `internal` and the public `Schema` records `sealed`; `CompiledGraph.Topology` is `internal` and `Identity`/`Checkpointing` have `internal init`; `ModelRouteScope` is `internal`, with `InternalsVisibleTo("Datalium.Strata.AI")`; `MemoryRecords.Truncate`, `ByteOrder` and `NoMetadata` are `internal`; the Cloud headers are `internal` and its codes `static readonly`. The store author kit is documented as one group in both engines (design/19, design/45).
- **S9.** Rust `ExecutionContext` and `NodeContext::execution_context()`, and .NET `StrataExecutionContext`, are removed. `IExecutionContext` stays.
- **design/36** records what the promise doesn't cover, the default-member rule for extension points, and the consumed .NET interfaces (whose XML docs say so too).
- **Where it diverged:**
  - **`DEFAULT_TABLE` isn't at the memory crate's root:** `postgres_memory` and `sqlite_memory` each have one (both `"memory_records"`), and the root can hold one name. Both stay, at their now hidden module paths. A shared root `DEFAULT_TABLE`, or two names, is a decision for a later PR. No other name clashed.
  - **`mod schema` is `#[cfg(test)]`, not `pub(crate)`.** Only its own fixture test used it, and a crate-private module of unused items fails `clippy -D warnings`. Its `SCHEMA_VERSION`, used by nothing, is gone. `NodeFn` and `StreamingNodeFn`, which nothing used once private, are deleted for the same reason.
  - **Two kinds of test hook.** What the crate uses itself (the DDL the tests read, `schema_versions`, `FaultHook`, `SchemaStep`, the Postgres listing fragments, `is_transient_sqlstate`, `is_transient_reply`) is `pub` and hidden with `test-hooks` and `pub(crate)` without, through one macro (`test_hook!`); what only tests call (`connect`, `config_from_url`, `CHECKPOINTS_VERSION` and the store methods) exists only with the feature.
  - **Who enables `test-hooks`:** the memory crate's own integration tests through a path-only dev-dependency on itself (which `cargo package` drops; plain `cargo test -p datalium-strata-memory` runs them), `strata-host`'s and the CLI's dev-dependencies, the docs samples' (their `group_commits()` checks are outside the shown lines), and `strata-bench`, which isn't published, as a normal dependency for its Postgres sandbox's `connect`. No published non-test code needed a hidden item.
  - **.NET `MemoryRecords`' three internals:** `Datalium.Strata.Storage` used `ByteOrder` and `Datalium.Strata.AI` `NoMetadata`. Rather than give the stores the engine's internals, the storage package keeps its own copy of the byte order (`MemoryByteOrder`) and the AI package its own empty map. The engine grants internals to `Datalium.Strata.AI` (for `ModelRouteScope`) and the tests only. The AI package depends on the engine at a minimum version, as every package does, so an application that took a newer engine than its AI package could meet a changed internal at run time; Rust pins the engine with `=`, .NET doesn't pin.
  - **The executor's own edges are checked in unit tests now:** two integration tests (Rust core, CLI) read `CompiledGraph::definition`. They build the routing-only view from `to_definition()` without the `on_failure` edge, and two unit tests in `graph.rs` check the field itself.
  - **Throwing sync stubs kept where removing them changes behaviour:** `StrataCloudCheckpointStore`'s public `Save` and `Load` (a public member removed, and a sync call would block on HTTP instead of throwing), and the forwarding stores in the decision worker and the hosting package.
  - **The Rust test of `check_readable` the brief cites didn't exist:** a test of a blob store of one's own that fails it was added in both engines.
  - **`cargo-semver-checks` reports three traits as newly sealed that aren't:** `SyncCheckpointStore` and `BlobStore`, which are also reachable at a hidden path, and `StrataTool`, whose required `execute_with` returns the `BoxFuture` alias. It is the tool's analysis (`design/36`, "Implementation Status"); each stays open to implement, and the CHANGELOG doesn't list them.
- **Parity:** Rust's hidden paths compile and .NET's internal members don't: a .NET namespace has one path per type, so R2 has no .NET part. Rust gates its test hooks behind a Cargo feature where .NET uses `InternalsVisibleTo`. The memory stores' `DEFAULT_TABLE` stays Rust-only, as before.
- **Checks:** fmt, clippy `-D warnings` and the tests in all four Cargo projects, with Postgres and Redis (`rust/` 1,273 passed and 1 ignored, with `strata-host`'s `postgres_settings_open_a_memory_store_that_is_migrated_or_only_checked` failing locally with `type "vector" does not exist`, as on `main`; `cli/` 95, `examples/rust-agent` 1, `examples/docs-snippets/rust` 130), and plain `cargo test -p datalium-strata-memory` (345, through the self dev-dependency). `cargo package --workspace --exclude strata-bench` and `versions.sh` pass. .NET: `dotnet format --verify-no-changes`, the Release build, and the tests with Postgres and Redis (`Datalium.Strata.Tests` 1,592 passed and 13 skipped, the docs samples 132 and 3 skipped, the example 1), and `pack-smoke.sh`, whose package validation accepts the three suppression files. `cargo-semver-checks` against `0.9.0` reports the breaks "Upgrading" lists, the hidden 0.9 paths (`*_now_doc_hidden`, which still compile) and the three false sealings above.

**Fix PR 4, storage (S1, S2, R7's store construction names), 2026-11-30.** Both engines.

- **S1, one SQLite history layout.**
  - **.NET writes Rust's table:** `SqliteHistoryStore` creates `history_records (session_id TEXT, sequence INTEGER, role TEXT, content TEXT, timestamp TEXT, PRIMARY KEY (session_id, sequence))`, the literal DDL of `strata-memory`'s (now named) `SQLITE_HISTORY_DDL`, pinned by the new `schema/fixtures/history-log/sqlite-columns.json`, which both engines' tests and the cross-engine test read. Timestamps are written as the Postgres store writes them (UTC, `O`).
  - **One role mapping per engine.** Rust: `history::MessageRole` has serde (`snake_case`), `as_str()` and `parse(&str) -> Option<MessageRole>`; the three copies of `role_to_str`/`role_from_str` in `strata-memory` became `as_str()` and one `support::parse_role`, which turns `None` into the stores' `unknown role '…' in history store`, the message .NET throws (`InvalidOperationException`). The test-only `schema::HistoryRecord` uses the core enum. .NET: `Storage.Schema.MessageRole` is deleted; an internal `HistoryRoles` (`ToWire`, `Parse`) is the one mapping, used by the SQLite, Postgres and Redis history stores and by `Schema.HistoryRecord`'s JSON converter, and `Parse` ignores case.
  - **Migration on open, in one immediate transaction:** read the `history` component (no row: 0); refuse a newer file, changing nothing; at 0 create `history_records`; if the file has `"HistoryRecords"`, copy its rows with `lower("Role")`, each session's after the rows it already has (`"Sequence"` plus that session's `MAX(sequence) + 1`, or 0), and drop it; record version 1. Opening a current file reads two rows and changes nothing.
  - **The version is `history` = 1**, the existing `HISTORY_VERSION` / `HistoryVersion` the Postgres history stores record: it is the same table, so the SQLite baseline is the same step. A Rust file from before has the table and no row, and reaches 1 unchanged.
  - **The cross-engine test** gained a history step (`scenario.json`'s `history`): each engine writes `{engine}-history.sqlite` with its store and `{engine}-history-legacy.sqlite` with the old DDL and rows (roles `"User"`, `O` timestamps with an offset) and no store; the reader checks the version, the columns and that every role is a wire name, reads each session (timestamps as instants), appends one message, then opens the legacy file, which migrates, and reads it as `expected`. The CLI step needed nothing.
- **S2, the .NET SQLite stores.** `SqliteCheckpointStore` and `SqliteHistoryStore` in `Datalium.Strata.Storage.Sqlite`, with `SqliteStoreOptions` (which gained `TimeProvider`, as `PostgresStoreOptions` and `RedisStoreOptions` have it): `OpenAsync(dataSource, options = null, cancellationToken = default)` and `CreateInMemory(options = null)` on both, and `OpenReadOnlyAsync(path, options, cancellationToken)` on the checkpoint store. `CheckpointDbContext` and `CheckpointRecordEntity` are internal, and the constructors over a connection are internal and the tests' seam. `InMemoryHistoryStore` is in `Datalium.Strata.Storage`; nothing is left in `Datalium.Strata.Storage.Memory`, which is gone. Hosting, the benchmarks, the tests, the docs samples (seven files) and the cross-engine test use the new API; `examples/dotnet-agent` and `PackageSmoke` used none of it.
- **R7 and R6, construction names, by addition and deprecation:**
  - .NET Postgres: `ConnectAsync` on the three stores, `OpenAsync` `[Obsolete]` and forwarding; `PostgresCheckpointStore.OpenReadOnlyAsync` renamed `ConnectReadOnlyAsync` with no alias (`git show v0.9.0:` has no read-only open on either store).
  - .NET Redis: `ConnectAsync(string url, RedisStoreOptions? options = null, CancellationToken cancellationToken = default)` on the checkpoint and history stores. The `0.9.0` `ConnectAsync(url, options = null)` keeps its signature, loses its default so a call with only a URL isn't ambiguous, and forwards. `Connect(url, prefix)` and the `(IDatabase, string prefix)` constructors are `[Obsolete]`; the prefix constructors lost their default and the `(IDatabase, RedisStoreOptions)` ones gained `= null`, so `new RedisCheckpointStore(database)` still compiles with no warning.
  - Rust: `RedisCheckpointStore::connect_with_prefix` and `RedisHistoryStore::connect_with_prefix` are `#[deprecated(since = "1.0.0-rc.1", note = "use connect_with(url, RedisStoreOptions::new().with_prefix(prefix))")]`, and `PostgresMemoryStore::from_pool` is `#[deprecated]`, pointing at `connect` and `from_client`.
  - In-repo callers moved (16 Rust test sites and `strata-bench`, the .NET tests, benchmarks and docs samples). One test per engine keeps the deprecated items, under `#[allow(deprecated)]` / `#pragma warning disable CS0618`: the Redis prefix overloads in both, and .NET's three `OpenAsync`s. `from_pool` had no caller and no test.
- **Where it diverged:**
  - **Rust folds the legacy table too.** Part 1 (S1) and AR-ST-1 put the migration in .NET only. A `0.9.0` .NET file opened first by a current Rust store would otherwise be recorded at version 1 with its messages still in `"HistoryRecords"`; with the same SQL in both engines either engine opens either engine's file. The cross-engine step proves it both ways.
  - **The fold runs whenever the legacy table is there, not only at version 0.** A `0.9.0` .NET build that opens a migrated file makes `"HistoryRecords"` again (its constructor runs `CREATE TABLE IF NOT EXISTS`), sees an empty history and writes there; the next current open appends those messages to their sessions. The same rule covers a file with both tables at 0 (two engines on one file before they shared a layout) and an empty legacy table. Rule 1 of STRATA-SPEC-005 section 6 is unchanged: the version still moves only 0 → 1.
  - **`OpenAsync`'s first parameter is `dataSource`,** a path, `:memory:` or a connection string, as `SqliteMemoryStore.OpenAsync` has it (one internal `SqliteFiles` now opens all three stores' files), not `path`. A connection string from the old `UseSqlite(...)` call still works. `OpenReadOnlyAsync` keeps `path`.
  - **EF Core stays under the checkpoint store** (26 calls go through `DbContext.Database`; rewriting them over ADO would change nothing a user sees) and **is gone from the history store,** which is plain Microsoft.Data.Sqlite: its new table and migration were simpler as SQL than mapped. So `HistoryDbContext` and `HistoryRecordEntity` are deleted, not internal. The package still references `Microsoft.EntityFrameworkCore.Sqlite`.
  - **Each store keeps one connection for its life,** unpooled for a path, as the memory store and the read-only open do. Before, EF opened and closed a pooled connection per call on whatever connection string the application passed.
  - **Hosting waits for `OpenAsync`** in its (synchronous) service factories. The migration inside is synchronous, as the old constructor's was, so it blocks no more than before; no `InternalsVisibleTo` was added for a synchronous seam.
  - **The read-only SQLite open uses `SqliteStoreOptions.TimeProvider`** for leases, now that there is one (design/51 said it read the system clock for want of one).
- **Parity:**
  - **History options:** .NET's `SqliteHistoryStore.OpenAsync` and `CreateInMemory` take `SqliteStoreOptions`, none of which applies to a history store yet; Rust's `SqliteHistoryStore::open(path)` and `open_in_memory()` take none. Left so, as the brief says: no Rust API was added.
  - **The clock:** .NET's is an option (`SqliteStoreOptions.TimeProvider`); Rust's is the store's `with_clock`, after any of `open`, `open_with`, `open_in_memory_with` or `open_read_only`. Both reach every open.
  - **Parsing roles:** .NET reads a role in any case (a value an older .NET build wrote); Rust's `parse` and serde take the wire names only. Rust never wrote another case, and the migration lowercases what .NET did.
  - **Opening:** Rust's SQLite stores open synchronously (`open`), .NET's asynchronously (`OpenAsync`); each engine's idiom, and both migrate before returning. Rust has no SQLite path for a connection string.
- **Checks:** fmt, clippy `-D warnings` and the tests in all four Cargo projects, with Postgres and Redis (`rust/` 1,281 passed and 1 ignored, with `strata-host`'s `postgres_settings_open_a_memory_store_that_is_migrated_or_only_checked` failing locally with `type "vector" does not exist`, as on `main`; `cli/` 95, `examples/rust-agent` 1, `examples/docs-snippets/rust` 130), and plain `cargo test -p datalium-strata-memory` (352). `cargo package --workspace --exclude strata-bench` and `versions.sh` pass. .NET: `dotnet format --verify-no-changes`, the Release build, and the tests with Postgres and Redis (`Datalium.Strata.Tests` 1,599 passed and 13 skipped, the docs samples 132 and 3 skipped, the example 1), and `pack-smoke.sh`, whose package validation accepts the three suppression files. The cross-engine steps ran locally in order (`write` in both engines, the CLI's `read-older`, then `read` in both engines and the CLI), all passing; both legacy history files ended at `history` 1 with no `"HistoryRecords"`. `Datalium.Strata.Storage`'s suppression file lists fix PR 3's breaks and eight new `CP0001`s, the removed types of `Datalium.Strata.Storage.Memory` (`EfCoreCheckpointStore`, `EfCoreHistoryStore`, `CheckpointDbContext`, `CheckpointRecordEntity`, `HistoryDbContext`, `HistoryRecordEntity`, `InMemoryHistoryStore`, `SqliteStoreOptions`), which replace fix PR 3's eight member-level entries on three of them (the two EF stores' DDL constants and the two history stores' `AppendAsync`); the engine's and Cloud's files are unchanged. Package validation flags nothing for the Postgres and Redis additions, the obsolete members or the moved default values. `cargo-semver-checks` against `0.9.0` reports only the breaks of fix PRs 1 to 3, which "Upgrading" lists; nothing in it comes from this PR (the deprecations aren't breaks, and `MessageRole`'s serde, `as_str` and `parse` are additions).

**Fix PR 5a, Rust names and MCP (R6, R7's Rust renames, S6, S10), 2026-11-30.** Fix PR 5 was split in two (the maintainer's decision, 2026-11-30): this is its first half, the Rust names, the macro, the reqwest removals and MCP. **Fix PR 5b** holds the rest of "Order of the work"'s step 5: S4's `StreamingRun`, S5's .NET `HumanSignal`, S7's metadata fix, S8's settings and R7's .NET renames.

- **R7, Rust takes .NET's names**, each old one kept: a type as `#[deprecated(since = "1.0.0-rc.1")] pub type Old = New;` (a generic one with its parameters), a method as a deprecated forward, the one trait as a `#[doc(hidden)] pub use New as Old;`. Each old name stays at the path it had, hidden paths included; nothing was removed.
  - `datalium-strata`: `RunConfig` → `RunOptions` (and in the prelude, without fix PR 3's comment; the alias isn't in it), `Jitter` → `BackoffJitter`, `Backoff` → `RetryBackoff`, `Join` → `JoinPolicy`, `SchedulerOptions` → `RunSchedulerOptions`, `RecoverOptions::with_config` and `WakeOptions::with_config` → `with_run`, the six `schema::*Def` → `*Definition`, `ModelCallInfo::with_route_candidate` → `with_candidate`.
  - **One clock:** `datalium_strata::Clock` at the engine's root, beside `BoxFuture`. `memory::MemoryClock` is a deprecated alias of it, and `datalium_strata_memory::Clock` a plain re-export (the `support` module's definition is gone). `Host::with_clock` and every store's `with_clock` take the same type as before.
  - **Builder setters are `with_*`:** `MemoryQuery::{tenant, limit, cursor}`, `MemorySearch::{tenant, limit, min_similarity, exclude}`, `MemoryPurge::{namespace, tenant, limit}`, `ThreadQuery::{updated_after, updated_before, due_by}`, `RecallOptions::{tenant, limit, min_similarity, exclude}` and `ModelRoute::{candidate, on_routed}` each gained the `with_*` and kept the bare name as a deprecated forward. None of those types had a `with_*` sibling already, and no bare name was also a getter: their fields are public, and `ModelRoute`'s getter is `candidates()`.
  - `datalium-strata-memory`: `Deltas` → `DeltaOptions`, `GroupCommit` → `GroupCommitOptions`, `Offload` → `OffloadOptions`, `StoreRetry` → `StoreRetryPolicy`, `BlobStore` → `CheckpointBlobStore`, `FileSystemBlobStore` → `FileSystemCheckpointBlobStore`, `InMemoryBlobStore` → `InMemoryCheckpointBlobStore`, the aliases in the hidden modules and re-exported at the root under `#[allow(deprecated)]`. **`DEFAULT_MEMORY_TABLE`** (the maintainer's decision) is one constant at the root; `postgres_memory::DEFAULT_TABLE` and `sqlite_memory::DEFAULT_TABLE` stay at their hidden paths, deprecated and defined as it. .NET has none: a literal default on each options type.
  - `datalium-strata-cloud`: `Decisions` → `StrataCloudDecisions`, `DecisionPage` → `CloudDecisionPage`, `DecisionQuery` → `CloudDecisionQuery`, `RetryPolicy` → `StrataCloudRetryPolicy`, the aliases at the root (the modules are private).
  - **Every in-repo use moved** (crates, tests, `cli/`, `strata-bench`, the examples, the docs samples, `schema/README.md` and `checkpoint.schema.json`'s description, rustdoc), so `clippy -D warnings` holds. One test file per crate keeps the old names under a per-test `#[allow(deprecated)]` (`names_before_1_0.rs` in `strata-core`, `-memory`, `-ai` and `-cloud`). The design docs' older snippets keep the old names; their Implementation Status says what each became (17, 20, 22, 25, 26, 29, 30, 32, 33, 34, 40, 41, 43, 44, 45, 46, 50).
- **S6, `#[strata_tool]`.**
  - **Hygiene:** the generated code names everything by its absolute path (`::core::result::Result`, `::std::boxed::Box::pin`, `::core::pin::Pin`, `::core::future::Future`, `::core::marker::Send`, `::core::mem::drop`, `::std::string::String`, `::core::default::Default`, `::std::string::ToString`), and the argument failure is a `match`, not `map_err` and `?`. `#[derive(StrataSchema)]`'s two `to_string()` calls became `::std::string::ToString::to_string`. Test: a tool in a module with its own `type Result<T>`, `Ok`, `Err`, `Box`, `String`, `Vec`, `Option`, `drop`, `Send`, `Default` and `ToString` compiles and runs.
  - **The error reaches the caller:** the hidden `tools::__tool` maps it by autoref specialization (`(&&&Probe::of(&error)).tool_error(name, error)`): `ViaStrataError` for a `StrataError` (unchanged), `ViaDisplay` for a `Display` error (`StrataError::tool_call_failed(tool, error.to_string())`, not transient), `ViaFallback` for anything else (`ToolExecutionFailure(name)`). Tests for all three, a `String` and a `Box<dyn Error>` among the `Display` ones.
  - **The agent** already said `tool '<name>' failed: <message>` for a `ToolCallFailed`, .NET's text (`StrataAgent.cs`), so a `Display` error now reads as .NET's exception message does. Another `StrataError` a tool returns is described by its `Display` now, not its `Debug`. Test with `ToolFailures::ReturnToModel`: one tool's `Display` error, and one error that isn't `Display` ("the tool returned an error").
  - Documented on the macro and in design/20: "what your error's `Display` says, the model reads".
- **R6, other libraries' types.** `StrataCloudOptions::with_client` and MCP's `HttpServer::client` are removed, with nothing in their place; no test, sample or example called either. `reqwest` is optional in `datalium-strata-ai` (`openai = ["dep:reqwest"]`, `anthropic = ["dep:reqwest"]`, both still default), and `http.rs` and `faults::retry_after_of` are built only with one of them: `cargo check -p datalium-strata-ai --no-default-features` passes and `cargo tree … -e normal` has no `reqwest` or `rustls`. `datalium-strata-mcp` already had `reqwest` optional behind `http`: the same check finds none, so nothing changed there. design/36 has the policy: the accepted list, a new major of any of them is a Strata 2.0, and the four Cargo features' names and defaults are API.
- **S10, MCP before its first publish** (both engines). Rust's `McpToolOptions::{with_prefix, with_include}`, `HttpServer::{with_header, with_access_token}`, `StdioServer::{with_shutdown_timeout, with_inherit_env}`, renamed with no aliases. .NET's `McpToolResult.ToText()` is the unwrapped text and `ToToolText()` the wrapped one, as Rust's `text()` and `tool_text()`; the tool provider and the shared fixture test use `ToToolText()`, and a .NET test checks both on an error and a success (Rust's tests already covered both). Rust's `McpImplementation::version` is an `Option<String>`. .NET's `McpServer` closes its kinds with an internal abstract member (below); a test copies each of the three kinds with `with`. The cross-engine name map is in design/44's and design/50's Implementation Status.
- **The .NET `ModelRouteScope` note** (the maintainer's decision): an internal contract with `Datalium.Strata.AI` that only grows in 1.x, said in its XML doc, beside the `InternalsVisibleTo` item and in design/36. No packaging change.
- **Where it diverged:**
  - **`McpServer` is closed by an internal abstract member, not a `private protected` copy constructor.** C# refuses a copy constructor that isn't `public` or `protected` on a record that isn't sealed (CS8878). `internal abstract McpChannel Open(McpClientOptions)`, implemented by the three kinds, does what was asked: a record of another assembly can't implement it, so it can't derive a usable server. `McpClient` opens through it, so its `switch` over the kinds and the branch for a foreign one are gone.
  - **The hosting drivers follow the options.** `WakeDriver::with_config` and `RecoveryDriver::with_config` (`datalium-strata-host`) take the runs' `RunOptions` too, so they became `with_run` in review, with `with_config` deprecated, though .NET's hosting has no driver type with a `Run` (its drivers take a `RunOptions` factory). Neither `RecoverOptions` nor `WakeOptions` had a getter named `config` (the field is crate-private), so there was no getter to rename. `RunSettings::config()` keeps its name and returns `RunOptions`.
  - **`ModelCallInfo`'s field stays `route_candidate`:** renaming a public field is a break with no alias, so only the builder took .NET's name.
  - **The define-tools docs sample changed** to read a tool's message, as the .NET sample does (`the tool failed: only 7 x AB-12 in stock`), and its tool no longer prints its own error to stderr, which it did only because the error was lost.
  - **`checkpoint.schema.json`'s description** names `RunOptions::with_metadata`; the schema itself is unchanged.
  - **design/36's accepted list names the .NET stores' driver types too:** `NpgsqlDataSource` and StackExchange.Redis's `IDatabase`, `IConnectionMultiplexer` and `ConfigurationOptions`, which AR-ST-9 keeps in the store constructors as Rust keeps `tokio_postgres::Client`, and which R6's .NET list leaves out. Without them the list would say that nothing else is in a .NET signature, which isn't so.
- **Parity:**
  - **A tool's error:** both engines now tell the model `tool '<name>' failed: <message>`. Rust's message is the error's `Display`; .NET's the exception's `Message`. A Rust error that isn't `Display` says "the tool returned an error"; .NET has no such case. A Rust tool can return a `StrataError` to choose its own failure (a denial, a transient failure); a .NET tool throws.
  - **MCP's text:** `text` / `ToText()` and `tool_text` / `ToToolText()` mean the same in both; `McpImplementation`'s version is `None` / `null` when the server sends none or not a string, in both.
- **Checks:** fmt, clippy `-D warnings` and the tests in all four Cargo projects, with Postgres and Redis (`rust/` 1,300 passed and 1 ignored, `strata-host`'s pgvector test passing too, on the worktree's fresh database; `cli/` 95, `examples/rust-agent` 1, `examples/docs-snippets/rust` 130), plain `cargo test -p datalium-strata-memory` (356), and `cargo clippy -p datalium-strata-ai --no-default-features -- -D warnings` and the same for `-mcp`. New tests: `tool_errors.rs` (5) and `names_before_1_0.rs` (5) in `strata-core`, `names_before_1_0.rs` in `-memory` (4), `-ai` (2) and `-cloud` (1), and one agent test. `cargo package --workspace --exclude strata-bench` and `versions.sh` pass. .NET: `dotnet format --verify-no-changes`, the Release build, the tests with Postgres and Redis (`Datalium.Strata.Tests` 1,600 passed and 13 skipped, the docs samples 132 and 3 skipped, the example 1), and `pack-smoke.sh` (run with `-m:4`); no suppression file changed: MCP is validated on its own, and the engine's change is a comment and an XML doc. `cargo-semver-checks` against `0.9.0`, compared with its report on `main` (c031cfd): the breaks of fix PRs 1 to 3 again, under the new names where a type was renamed (`BackoffJitter`, `RetryBackoff`, the six `*Definition`s, `CloudDecisionPage`, `CloudDecisionQuery`, `StrataCloudRetryPolicy`), and two new entries. `StrataCloudOptions::with_client` removed (`inherent_method_missing`), which "Upgrading" lists. The memory crate's root `BlobStore`, now a hidden `pub use` (`trait_now_doc_hidden`, reported under `CheckpointBlobStore`), which still compiles, as fix PR 3's hidden paths do; "Deprecated" says so. `main`'s false `trait_newly_sealed` for `BlobStore` no longer appears, nor do the `*_now_doc_hidden` entries for the memory crate's old option names and `DEFAULT_TABLE`. The behaviour change of S6 is one no tool sees; "Upgrading" has it.

**Fix PR 5b, shapes (S4, S5, S7's metadata fix, S8, R7's .NET renames), 2026-11-30.** Both engines: the second half of fix PR 5, and the last fix PR.

- **S4, a streaming run is a `StreamingRun`, chunks first.**
  - **Rust:** `checkpoint::StreamingRun<S>`, returned by `run_streaming`, `resume_streaming`, `recover_streaming` and their `_with` forms (nothing else returned the pair). Private fields and `#[must_use]`, so 1.x can add a run id or a cancel handle. `recv(&mut self) -> Option<StreamChunk>` receives the next chunk; `result(self) -> GraphExecutionResult<S>` awaits the run; `into_parts(self) -> (Receiver<StreamChunk>, JoinHandle<GraphExecutionResult<S>>)` hands out tokio's two, chunks first. It is defined in `checkpoint`, beside the methods (R2), and isn't in the prelude, whose contents are fixed.
  - **.NET:** `Graph.StreamingRun<TState>`, a sealed class with an internal constructor, `Chunks` (`ChannelReader<StreamChunk>`), `Completion` (`Task<GraphExecutionResult<TState>>`) and `Deconstruct(out chunks, out completion)`. Generic because `Completion`'s result is.
  - Every in-repo caller moved: 26 Rust files of tests and benchmarks, 8 Rust docs-sample files, and the .NET tests (the .NET samples deconstruct, which compiles unchanged). Tests in both engines: `streaming_run.rs` (5) and `StreamingRunTests` (3): chunks then the result, taking it apart, a resume and a recovery; Rust also tests that `result()` reads past unread chunks and that a node's panic resumes where it is awaited.
- **S5, `HumanSignal`.**
  - **Both engines:** `reviewer_token` / `ReviewerToken` is `reviewer` / `Reviewer`. Rust's is a public field, renamed outright, with no accessor (the type has none). `field_overrides` / `with_field_override` (Rust) and `FieldOverrides` (.NET) are `#[deprecated(since = "1.0.0-rc.1")]` / `[Obsolete]`, pointing at `with_override(key, "text")`; the engine still applies them. In-repo callers use `with_override`; the one test per engine that keeps the string map, under a scoped allow, is "a key in both maps is refused before the stamp".
  - **.NET `HumanSignal`** is a non-positional `sealed record`: `IsApproved`, `Reviewer` (empty by default), `FieldOverrides` (`IReadOnlyDictionary<string, string>?`, obsolete) and `Overrides` (`IReadOnlyDictionary<string, JsonNode?>?`, unchanged), all `init`, with `Approve`, `Reject` and `WithOverride`. No `required` member (R1). A test builds one with an initializer.
  - **On the wire:** the engines never serialize a `HumanSignal`. What a checkpoint, a decision and a run event carry is `HumanDecision.reviewer`, unchanged. The one wire that carries a signal is Strata Cloud's decisions API (`schema/fixtures/cloud/decisions-*.json`), which is Cloud's contract, not Strata's: it keeps `reviewer_token` and `field_overrides`, and both clients read `reviewer_token` into `reviewer` and keep the string overrides in the deprecated map, under a scoped allow, so a decision resumes as before. The CLI reads no signal. `checkpoint.schema.json`'s description of `decision.reviewer` names the renamed field; the schema is unchanged.
- **S7's one fix now:** .NET `RunOptions.Metadata` is an `IReadOnlyDictionary<string, string>` (empty by default) and `Checkpoint.Metadata` an `IReadOnlyDictionary<string, string>?`. A checkpoint copies the map it is given into an internal read-only dictionary (kept as it is when it is one already), so a map the caller still holds, or one a store or the in-memory store hands out, can't change a stored checkpoint, and a cast to `IDictionary` throws on a write. `RunMetadata.Snapshot` and the two places the engine extended a checkpoint's map take the read-only type. Test: `Neither_The_Run_Options_Nor_A_Stored_Checkpoint_Hand_Out_A_Map_That_Changes_It`.
- **S8, settings.**
  - **Durations (Rust, additive):** `duration::parse` reads `[d.]hh:mm:ss[.fffffff]` when the string has a colon. Days up to eight digits, hours 0 to 23, minutes and seconds 0 to 59 in one or two digits, a fraction of one to seven digits; nothing negative. Tests: the forms, the boundaries (`23:59:59.9999999`, `00:00:00.0000001`, `30.00:00:00`) and fourteen malformed ones, and a bare number staying seconds.
  - **The bare number** is documented as seconds in Rust and days in .NET: `StrataSettings`' rustdoc and the crate's docs, a `<remarks>` on each of the 14 `TimeSpan` options properties in `Datalium.Strata.Hosting`, design/35 and the CHANGELOG.
  - **Typed fields (Rust):** `RetentionDriver::states: Vec<ThreadState>`, `MemoryIndexSettings::kind: MemoryIndexKind`, read case-insensitively through `deserialize_with` helpers (`strata-host/src/named.rs`), refusing an unknown name with the field and the names it takes.
  - **The key map** is design/35's "Settings keys", checked against both engines' options and settings types, with the type names' map.
- **R7, the .NET renames, outright:** `Interruption.CheckpointRetention` (static) → `PurgeStates`; `Hosting.RetentionOptions` → `RetentionDriverOptions`; `MemoryRetentionOptions` → `MemoryRetentionDriverOptions`. No public type is named `CheckpointRetention` now; `ICheckpointRetention` is the port. **Rust, with deprecated aliases:** `ReservationSettings` → `SlotReservationSettings`; `checkpoint::{END_REASON_KEY, ENDED_BY_KEY, END_REQUESTED, END_TIMED_OUT}` → `ThreadEnd::{REASON_KEY, ENDED_BY_KEY, REQUESTED, TIMED_OUT}`. `names_before_1_0.rs` in `strata-core` and `strata-host` checks the old names.
- **Where it diverged:**
  - **Rust receives with `recv()`, not `chunks()`.** A `chunks(&mut self) -> &mut Receiver` would have put tokio back in the signature, which S4 takes out; `recv()` reads as the receiver did (`chunks.recv()` became `run.recv()`), and an `impl Stream` can be added in 1.x.
  - **Rust's `result()` returns the `GraphExecutionResult`, not a `Result` with a `JoinError` or a `StrataError`.** A panic in the run resumes on the caller, as from `run`'s own `await` and as awaiting a faulted `Completion` throws in .NET; a task the runtime cancelled is `Failed` with `ExecutionAborted("the runtime shut down while the run was running")`, as `on_blocking_pool` reports a node the runtime cut short. `into_parts()` still gives the `JoinError` to code that wants it.
  - **`result()` reads and drops the chunks not yet received** before it awaits the run. Keeping the receiver unread would stall a run that fills the channel; dropping it would fail the run's next emit with `ChannelClosed`. Tests that relied on a receiver held but unread, or dropped, use `into_parts()`.
  - **`ThreadEnd`'s constants drop the `END_` prefix** (`REASON_KEY`, `REQUESTED`, `TIMED_OUT`; `ENDED_BY_KEY` kept), to match .NET's `ReasonKey`, `Requested` and `TimedOut` inside the type that already says "end". The brief's `ThreadEnd::ENDED_BY_KEY, …` named only the first.
  - **`MemoryIndexKind` is in `datalium-strata-host`** and has no serde of its own: the memory crate's `MemoryIndex` carries HNSW's parameters, so it is an index, not a kind, and the helper that reads the field names it in its error.
  - **Rust's duration grammar is the `"c"` format, not all of `TimeSpan.Parse`:** `"00:30"` (no seconds) and `"24:00:00"` are refused, where `TimeSpan.Parse` reads them as 30 minutes and 24 days. Both are refused with the expected form in the message, so a value is either read the same in both engines or refused in Rust.
  - **The typed-human-signals "refused" docs sample lost its both-maps case** in both languages: the docs shouldn't teach a deprecated map. The strata.datalium.dev page's text about it goes with it.
  - **The Cloud fixture tests keep reading `field_overrides`,** under a scoped allow in each engine, beside the one test per engine: they check what the client does with the wire Cloud sends.
- **Parity:**
  - Rust's `StreamingRun` has `recv`, `result` and `into_parts`; .NET's has `Chunks`, `Completion` and `Deconstruct`. Each engine's idiom, same order and same meaning. A panic or exception in the run surfaces where the result is awaited, in both.
  - .NET `Checkpoint.Metadata` is copied into a read-only map; Rust's `metadata` is an owned `HashMap` in a value the caller owns, so nothing is shared to begin with.
  - A Rust duration may be written `"30s"`, which .NET refuses; a bare number differs in meaning (documented, not changed: changing it would break Rust settings files).
- **Decided in review (2026-11-30): `HumanDecision.Overrides` stays `JsonElement`** in .NET, where the signals' overrides are `JsonNode` (AR-DM-21's "pick one"). A signal is input a caller builds and edits, so `JsonNode`; a decision is a record of what was applied, shared by concurrent branches and persisted, so the immutable `JsonElement`. Its XML docs say so. A `JsonNode` view of it would be additive in 1.x.
- **Checks:** fmt, clippy `-D warnings` and the tests in all four Cargo projects, with Postgres and Redis (`rust/` 1,313 passed and 1 ignored: `strata-host`'s `postgres_settings_open_a_memory_store_that_is_migrated_or_only_checked` passed on the worktree's fresh database and failed on a second run with `type "vector" does not exist`, as on `main`; `cli/` 95, `examples/rust-agent` 1, `examples/docs-snippets/rust` 130), and plain `cargo test -p datalium-strata-memory` (356). `cargo package --workspace --exclude strata-bench` and `versions.sh` pass. .NET: `dotnet format --verify-no-changes`, the Release build, the tests with Postgres and Redis (`Datalium.Strata.Tests` 1,605 passed and 13 skipped, the docs samples 132 and 3 skipped, the example 1), and `pack-smoke.sh` (with `-m:4`). The cross-engine steps ran locally in order (`write` in both engines, the CLI's `read-older`, then `read` in both and the CLI), all passing.
  - **Package validation:** `Datalium.Strata`'s suppression file keeps fix PR 3's entries and gains 16: `CP0001` for `Interruption.CheckpointRetention`; `CP0002` for the eight `RunStreaming` / `ResumeStreaming` / `RecoverStreaming` overloads (their return type), `RunOptions.get_Metadata` and `Checkpoint.get_Metadata`, and `HumanSignal`'s positional constructor, `Deconstruct`, `get_ReviewerToken`, `set_ReviewerToken` and `get_FieldOverrides`. `Datalium.Strata.Hosting` has a suppression file for the first time: `CP0001` for `RetentionOptions` and `MemoryRetentionOptions`, and `CP0002` for `AddRetention` and `AddMemoryRetention`, whose parameter types changed. The Cloud and Storage files are unchanged. Breaks validation can't see, which "Upgrading" names: `Metadata = { … }` initializers, the tuple's `.Reader`, and a checkpoint keeping a copy of its metadata.
  - **`cargo-semver-checks` against `0.9.0`,** compared with its report on `main` (f1ec535): two differences. `struct_pub_field_missing` for `HumanSignal::reviewer_token`, in "Upgrading", and `struct_marked_non_exhaustive` reported for `SlotReservationSettings` instead of `ReservationSettings`, fix PR 1's break under the new name. It doesn't check return or field types, so `StreamingRun`, `states` and `kind` don't appear; "Upgrading" lists them. The deprecations aren't breaks.

- **The checks from `design/36`** ran on this review's base: .NET has no break against `0.9.0`; Rust has one, the planned `ValidationErrorKind`.
- **The inventory and parity tools** (the .NET metadata lister and the matching script) were run from a scratch directory, not committed. Whether to commit the listings (`PublicAPI.Shipped.txt`, `cargo public-api` snapshots) so every API change shows in a diff is still open ("Not built", `design/36`).
- **For STR-129:** the stability promise should cover the Cargo feature names, say that `#[doc(hidden)]` items and the "store author kit"'s internals are outside it (R2, R5), name the accepted dependencies (R6), and say that `1.0.0-rc.1` is the one release after `0.9.0` that breaks the API.

**After fix PR 5b, every item of Part 1 that "Order of the work" puts before `1.0.0-rc.1` is done:** R1 to R7 (R7's store construction names in fix PR 4, the Rust renames in 5a, the .NET ones here), S1 to S6, S7's one fix now, S8's typed fields and documented map, S9 and S10. Two pieces of Part 1 land outside the fix PRs, as planned: R6's Strata-owned TLS type comes with STR-158's `with_tls`, and STR-129 carries design/36's promise (the feature names, the hidden items, the accepted dependencies, rc.1 as the one breaking release) into the public stability promise. **Left for 1.x, all additive:** the state codec and the .NET serializer options (S7, with NFR-SEC-01 and FR-TC-04), typed refusals (`ThreadNotFound`, `NotResumable`, `GraphMismatch`), a Rust `StrataCloudSettings` and .NET's Cloud `Retry` and `GzipThresholdBytes` keys, `with_deadline_at` and a clock option, the smaller parity gaps in Part 2, the cross-engine name map's remaining additions, and a `JsonNode` view of `HumanDecision.Overrides` if one is asked for. Still open in design/36: whether to commit the API listings so every API change shows in a diff.

**R6's TLS type, with TLS for the Rust stores (FR-MP-09), 2026-11-30.** As AR-ST-9 recommended: `StoreTls` (a mode, a CA file, a client certificate and key; private fields, a builder, getters) and `TlsMode` (`Require`, `VerifyCa`, `VerifyFull`, `#[non_exhaustive]`), at `datalium-strata-memory`'s root, taken by `with_tls` on `PostgresStoreOptions`, `PostgresMemoryOptions`, `RedisStoreOptions` and `RedisMemoryOptions`. No `rustls`, `tokio_rustls`, `native_tls` or `redis` TLS type is in a signature, and TLS is always compiled in, so there is no new Cargo feature name to promise (design/36). `from_client` keeps `tokio_postgres::Client` for a connection of your own; the deprecated `from_pool` doesn't take TLS. The `test-hooks` `postgres_store::connect` (AR-ST-8) now honours the URL's TLS parameters instead of always using `NoTls`. Additive in the Rust API. In .NET there is no new type: the URL converters read the same TLS parameters. The design, the URL rules and the tests are in `design/34-Storage-Hardening.md`, "TLS".

---

# Part 2: The area reviews

Each area review below was written against the same brief: the seven kinds of finding in Part 1's "What was reviewed", the earlier decisions to keep (STR-130), and one format per finding. They are kept as written, as the record of what was found and why, with evidence as `path:line` at `55b364b`.

- **"The brief"** is that shared brief. **"parity.md"** is the cross-engine matching described in Part 1. **"The core reviewer"** and the like are the other areas.
- **Each review's own "Decisions for the maintainer" is folded into Part 1's six decisions** and left out here. Where two reviews disagreed (the duplicate Rust paths, `ExecutionContext`, `HumanSignal`'s fields), Part 1 says which recommendation stands.
- **"Breaks against 0.9.0 if done now"** is each review's own assessment. The fix PRs confirm it with the `design/36` checks.

## Engine execution (AR-EX)

**Looked at:** about 1,300 public items, roughly 650 per engine with members counted. Rust: `datalium-strata` root, `prelude`, `graph`, `context`, `checkpoint` (run API, signals, results), `subgraph`, `parallel`, `map`, `wait`, `recovery`, `lease`, `scheduler`, `streaming`, `validate`. .NET: `Datalium.Strata.Graph`, `.Scheduling`, `.Streaming`, `.Validation`, and the run-facing part of `.Interruption`.
**Findings:** 16 (AR-EX-1 to AR-EX-16), plus a verdict table for 13 enums from the known list.
**Needing a decision:** 5 (see the end). AR-EX-1 sets the canonical-path policy the other reviewers follow.

Everything in this area already shipped in 0.9.0. The CHANGELOG's "Unreleased" section adds no engine API, so every change below breaks against 0.9.0 unless it says otherwise.

### Policy

#### AR-EX-1: Canonical paths in the Rust core crate (the policy for the other reviewers)
- **Items:** Rust (datalium-strata):
  - `checkpoint::{BlockingCheckpointStore, CheckpointLogEntry, CheckpointLogPage, CheckpointQuery, CheckpointRetention, CheckpointStore, CheckpointStoreError, LatestCheckpoint, LeaseAttempt, MAX_PAGE_SIZE, PurgeStates, SyncCheckpointStore, ThreadCursor, ThreadLease, ThreadPage, ThreadQuery, ThreadState, ThreadSummary}`, which re-export `store::*`
  - `checkpoint::{EventSignal, WakeReason}`, which re-export `wait::*`
  - `checkpoint::LeaseOptions`, which re-exports `lease::LeaseOptions`
  - `recovery::SkippedThread`, which re-exports `wait::SkippedThread`
  - `BoxFuture` at both the root and `store::BoxFuture`
  - `prelude::*`, a second path for `StrataError` and four `tools` items
  - root `serde_json` and `CancellationToken`

  .NET: none (a namespace has one path per type).
- **Kind:** leak
- **Recommendation (the rule):** every public item has exactly one path, plus the `prelude` as the only deliberate alias. The rule applies per crate:
  - **Core crate (`datalium-strata`):** the modules stay public, and an item's canonical path is the module that defines it. The core crate's modules are real namespaces (`schema`, `store`, `observability`, `tools`, `graph`) that users already import from: 69 sample imports use `checkpoint::`, 61 `graph::` and 34 `context::`.
    - Delete the `pub use` lines at `checkpoint.rs:55-63` and `recovery.rs:16`.
    - Move the `BoxFuture` definition from `store.rs:50` to `lib.rs` and drop `store::BoxFuture`. The root path has 150 uses in the repo and `store::BoxFuture` has none. Since it is the return type of every store, history, memory and middleware trait, the root is the right home.
    - Root items: `StrataError`, `BoxFuture`, `CancellationToken` (a re-export, see AR-EX-13) and `serde_json`, marked `#[doc(hidden)]` because macro-generated code calls it (`strata-macros` emits `::datalium_strata::serde_json::…`).
    - Decide the `prelude` contents now. Adding a name to a glob-imported prelude later can collide with a user's own glob. Recommended: today's tool items plus `StateGraph`, `CompiledGraph`, `CompileOptions`, `RunConfig` (or its new name), `GraphExecutionResult`, `HumanSignal`, `NodeContext`, `NodeError`, `RecoveryPolicy` and `store::CheckpointStore`.
    - Make `subgraph` private (AR-EX-8 empties it).
  - **Leaf crates (memory, ai, host, cloud, mcp):** flat at the crate root, with private modules. This agrees with AR-ST-6. Their modules are file splits, not namespaces.
- **Why:** each path stays API for all of 1.x, and Rust can't deprecate a `pub use` (`#[deprecated]` has no effect on a re-export). Two paths mean two spellings in docs and samples forever: `examples/` imports `checkpoint::CheckpointStore` 11 times next to `store::` imports. `checkpoint` re-exporting `store` mirrors .NET's `Interruption` namespace, but Rust users get both paths, not one.
- **Breaks against 0.9.0 if done now:** yes. Imports through the removed paths stop compiling, mainly `checkpoint::CheckpointStore`/`ThreadQuery`/`ThreadState` and `checkpoint::EventSignal`. rustc names the new path, so the fix is mechanical. The docs samples change in the same PR.
- **Can it wait until after 1.0 without a break:** no. A path can be added later, never removed.
- **Confidence:** high on "one path per item"; medium on module-canonical rather than flat for core (see Decision 2).

### Exhaustiveness

#### AR-EX-2: Verdicts on the known-list enums in this area
- **Items:** see the table · .NET: the C# enums can already gain members (append last).
- **Kind:** exhaustiveness
- **Recommendation:** add `#[non_exhaustive]` to every enum marked "yes". The rule behind the table: an outcome, reason or error enum, or any enum that mirrors a wire value set (the wire formats only grow, `schema/README.md`), is non-exhaustive. Only a true binary or a closed partition the user must match stays exhaustive.

| Enum (Rust) | Verdict | Reason |
|---|---|---|
| `StrataError` (`lib.rs:47`) | **yes** | Errors. Typed refusals are wanted later (AR-EX-11). Variants stay constructible from other crates: `strata-macros` builds `ToolArgumentParseFailure`/`ToolExecutionFailure`, and `strata-cloud/src/worker.rs:380` builds `ExecutionAborted`. So put the attribute on the enum, not on those variants. |
| `NodeError` (`graph.rs:71`) | **yes** | Users construct it; only the engine and fallbacks match it. A variant carrying a source error, or an interrupt-from-a-node, is plausible. |
| `GraphExecutionResult` (`checkpoint.rs:487`) | **yes, plus its variants** | See AR-EX-3. |
| `CancelReason` (`checkpoint.rs:535`) | **yes** | A host-shutdown or token-budget reason is the natural follow-on to per-run token totals. |
| `WakeReason` (`wait.rs:32`) | **yes** | Wire (`Resumed.wake`, `as_str`). A recovery wake reason is plausible. |
| `NotAdmittedReason` (`scheduler.rs:26`) | **yes** | Reasons. A rate-limit or tenant-quota reason is plausible. |
| `StreamChunkType` (`streaming.rs:26`) | **yes** | It already grew `Retry`. Tool-call, reasoning-token and custom chunks are likely. |
| `JoinKind` (`parallel.rs:263`) | **yes** | Wire (`graph-definition.schema.json` join `policy`). |
| `PartialResults` (`parallel.rs:250`) | **yes** (overturns "likely closed") | Wire (join `partial`). Users pass it and almost never match it, so the attribute costs nothing. |
| `Jitter` (`graph.rs:161`) | **yes** (overturns "likely closed") | "Decorrelated" jitter is a well-known fourth strategy. Users pass it and never match it. |
| `CheckpointPolicy` (`graph.rs:1804`) | **yes** (overturns "likely closed"), medium confidence | A policy between `Boundaries` and `EveryNode` (every N nodes, or groups only) is plausible, and users only pass it. |
| `BranchStatus` (`parallel.rs:481`) | **keep** | A closed partition that reducers should match exhaustively. `Cancelled` already covers "never started". |
| `LeaseAttempt` (`store.rs:187`) | **keep** | A true binary, `Acquired` or `Held`. |

- **Why:** `ValidationErrorKind` had to break in this cycle for exactly this reason (CHANGELOG "Upgrading"). Not covered here: `RunMode`, `RunOutcome`, `NodeResult`, `BranchResult` and `BranchEndReason` are observability's, and `WaitKind`, `CheckpointStatus` and `GraphNodeKind` belong to the schema reviewer.
- **Breaks against 0.9.0 if done now:** yes. An exhaustive `match` on any of these without `_` stops compiling.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high, except `CheckpointPolicy` (medium).

#### AR-EX-3: `GraphExecutionResult` can't gain a field in Rust (per-run token totals)
- **Items:** Rust `datalium_strata::checkpoint::GraphExecutionResult::{Completed(S), Failed(StrataError), Interrupted{..}, Cancelled{..}}` · .NET `Datalium.Strata.Interruption.GraphExecutionResult<TState>` and its cases (Datalium.Strata).
- **Kind:** exhaustiveness
- **Recommendation:**
  - **Rust:**
    - Mark the enum and each variant `#[non_exhaustive]`, and turn the tuple variants into struct variants: `Completed { state }` and `Failed { error }`. Patterns become `Completed { state, .. }`, and a `usage` field (or anything else) can then be added to every variant in 1.x.
    - Add accessors so most code needs no pattern: `state()`, `into_state()`, `error()`, `thread_id()`, `is_completed()`.
    - Add constructors `GraphExecutionResult::completed(s)` and `::failed(e)`, for crates and tests that build results, `strata-cloud/src/worker.rs:380` among them.
    - Derive `Debug` where `S: Debug` (AR-EX-16).
  - **.NET:**
    - Keep the closed hierarchy. The private base constructor (`GraphExecutionResult.cs:13`) already prevents subclassing the base.
    - Totals come later as an `init` property on the base record, which is not a break.
    - Document a 1.x rule: new failures are only ever subclasses of `Failed` (as `NodeFailed`, `HopLimitExceeded` and `NotAdmitted` are), so `case Failed` keeps catching them.
    - A new top-level case would turn every `switch` expression without `_` into a runtime `SwitchExpressionException`, so tell users to keep a `_` arm.
    - `Failed` stays unsealed with a public constructor (users can subclass it). That is harmless. Keep it for tests.
- **Why:**
  - STR-130 requires that the run result types can gain a field. A tuple variant (`Completed(S)`) can never gain one, and a struct variant that isn't `#[non_exhaustive]` breaks every pattern that lists its fields.
  - .NET's records can gain properties freely, so this is the only result type in either engine that blocks the feature.
  - The pattern is everywhere: `GraphExecutionResult::Completed(` appears 56 times and `Failed(` 47 times in examples and other crates.
- **Breaks against 0.9.0 if done now:** yes, Rust. Every `Completed(s)` and `Failed(e)` pattern, and every `Interrupted { .. }` or `Cancelled { .. }` pattern that lists all fields without `..`. .NET: no.
- **Can it wait until after 1.0 without a break:** no (Rust).
- **Confidence:** high. The alternative is Decision 1.

#### AR-EX-4: Rust report and result structs with all-public fields
- **Items:** Rust (datalium-strata):
  - `recovery::{RecoveredThread, RecoveryReport}` (`recovery.rs:180,192`)
  - `wait::{WokenThread, WakeReport, SkippedThread}` (`wait.rs:304-321`)
  - `wait::EventSignal` (`wait.rs:65`)
  - `scheduler::{NotAdmitted, SchedulerSnapshot, TenantUsage}` (`scheduler.rs:72,296,311`)
  - `streaming::StreamChunk` (`streaming.rs:40`)
  - `validate::{ValidationError, ValidationResult}` (`validate.rs:62,71`)

  .NET: the positional records can gain `init` properties, so nothing is needed there.
- **Kind:** exhaustiveness
- **Recommendation (Rust):**
  - Mark each one `#[non_exhaustive]` and keep the fields public for reading.
  - Add `StreamChunk::new(type, node, content)` and `EventSignal`'s existing `new` + `with_override` for the two that users build, in tests (StreamChunk) or for real (EventSignal).
  - Report types and validation results are produced only by the engine and need no constructor.
- **Why:**
  - These are run results and reports. Each has an obvious next field: per-thread duration or totals on recovered and woken threads, a skip `kind` next to the free-text `reason`, reserved slots in the snapshot, `node_path` or a sequence number on a chunk, an event id for deduplication on `EventSignal`, a `severity` on validation errors.
  - The non-exhaustive structs in this crate (`NodeFailure`, `BranchOutcome`, `ThreadEnd`) already follow this pattern.
- **Breaks against 0.9.0 if done now:** yes, struct literals and exhaustive struct patterns. A repo search finds one `ValidationError {` literal and no other literals of these types.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

#### AR-EX-5: `RecoveryPolicy` and `Backoff` are public-field structs
- **Items:** Rust `graph::RecoveryPolicy { max_retries, fallback, backoff }` (`graph.rs:123`) and `graph::Backoff { initial, max, jitter }` (`graph.rs:177`) · .NET `Graph.RecoveryPolicy(int MaxRetries = 0, string Fallback = null)` (a positional record with `Deconstruct`) and `Graph.RetryBackoff` (Datalium.Strata).
- **Kind:** exhaustiveness / builder
- **Recommendation:**
  - **Rust:** mark both `#[non_exhaustive]` and keep the builders (`RecoveryPolicy::retry(n).with_fallback(..).with_backoff(..)`). Add `Backoff::new(initial, max, jitter)` to mirror `.NET RetryBackoff`'s constructor.
  - **.NET:** keep it. New options arrive as `init` properties or `With*` methods, never as new positional parameters.
- **Why:** a retry policy is a classic growth point: a retry-on filter, a total time budget, a backoff multiplier. Users build `Backoff { .. }` by hand (2 literals in the repo), and FRU (`..Default::default()`) is forbidden on non-exhaustive structs, so the constructor is needed.
- **Breaks against 0.9.0 if done now:** yes, for Rust struct literals (2 found). .NET: no.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** medium.

#### AR-EX-6: `HumanSignal`, extending the known finding
- **Items:** Rust `checkpoint::HumanSignal { is_approved, reviewer_token, field_overrides, overrides }` (`checkpoint.rs:86`) · .NET `Interruption.HumanSignal(bool IsApproved, string ReviewerToken, Dictionary<string,string> FieldOverrides = null)` (`HumanSignal.cs:28`).
- **Kind:** exhaustiveness / naming / obsolete
- **Recommendation:**
  - **Rust:** make the fields private, with accessors `is_approved()`, `reviewer()` and `overrides()`. Keep `approve`, `reject` and `with_override`, which is how 34 of the 46 constructions in the repo already build it.
  - **Both engines, renaming:** rename `reviewer_token` / `ReviewerToken` to `reviewer` / `Reviewer`. The doc says it is "never a credential" (`checkpoint.rs:91`), the decision it records names the same value `reviewer` (`HumanDecision.reviewer`), and "token" invites someone to put a credential in a value that is persisted and shown to every observer.
  - **Both engines, deprecating:** mark `field_overrides` / `FieldOverrides` and `with_field_override` `#[deprecated]` / `[Obsolete]`. `with_override(key, "text")` writes the same JSON string (`impl Into<Value>` for `&str`), so the string-only map is redundant since design 21.
  - **.NET:** make `HumanSignal` a non-positional record, with `IsApproved` and `Reviewer` as `init` properties and the factories kept. The mutable `Dictionary` is part of today's positional constructor and `Deconstruct`.
- **Why:** this is the known all-public-fields finding, plus a misleading name and a redundant field that can only be fixed in this window.
- **Breaks against 0.9.0 if done now:** yes. Rust `HumanSignal { .. }` literals (12) and field reads (`reviewer_token`: 18). .NET `new HumanSignal(…)` (4), `ReviewerToken` (8) and positional deconstruction.
- **Can it wait until after 1.0 without a break:** no for the fields and the rename. Yes for the deprecation alone.
- **Confidence:** high on the fields; medium on the rename (Decision 4).

### Leaked implementation

#### AR-EX-7: `CompiledGraph`'s raw definition is public and writable in Rust, and doubled in .NET
- **Items:** Rust `graph::CompiledGraph::definition: GraphDefinition` (a pub field, `graph.rs:1644`) next to `to_definition()` (`graph.rs:2024`) · .NET `Graph.CompiledGraph<TState>.Topology { get; }` next to `ToTopology()`, and `Identity { get; init; }` / `Checkpointing { get; init; }` (`CompiledGraph.cs:8,21,27`) (Datalium.Strata).
- **Kind:** leak
- **Recommendation:**
  - **Rust:** make `definition` `pub(crate)`. `to_definition()` is the one accessor. Internal users are `map.rs:285` and `subgraph.rs:153`.
  - **.NET:** make `Topology` `internal` (only tests and one doc comment use it) and keep `ToTopology()`. Change `Identity` and `Checkpointing` to `{ get; internal init; }`.
- **Why:**
  - Both docs tell users to prefer the method. The field and property hold only the executor's routing edges, so a fallback-only node looks like an orphan (`graph.rs:2018-2023`, `CompiledGraph.cs:72-78`).
  - The Rust field is writable: a caller can edit `definition` after compiling and make it disagree with `identity()`, the executor's edges and `to_definition()`. A public field also can't later become computed.
  - The .NET `init` accessors can't be used by anyone (there's no public constructor), but they are public members whose later removal would be a binary break.
- **Breaks against 0.9.0 if done now:** yes, for Rust readers of `.definition` (tests only in this repo; use `to_definition()`). .NET: binary only for `Topology` readers. The `init` change breaks no source.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

#### AR-EX-8: Eight public closure type aliases that no public signature uses
- **Items:** Rust `graph::{NodeFn, StreamingNodeFn, EdgeCondition}`, `parallel::{BranchFn, StreamingBranchFn, ReducerFn}` and `subgraph::{SubgraphInputFn, SubgraphOutputFn}` (datalium-strata) · .NET —
- **Kind:** leak
- **Recommendation (Rust):** make all eight `pub(crate)`, and make `mod subgraph` private, since they are all it exports.
- **Why:** each appears in the inventory only at its own definition. Every `add_*` method takes a generic `F`, and no other crate, example or sample names them. They pin the engine's internal boxing (`Box` vs `Arc`, `&S` vs `S`) as API.
- **Breaks against 0.9.0 if done now:** yes, in theory (a user who named an alias). None found.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

### Options and builders

#### AR-EX-9: Run and compile options can grow. Where the state serializer goes
- **Items:** Rust `context::RunConfig`, `graph::CompileOptions` · .NET `Graph.RunOptions`, `Graph.CompilationOptions` (Datalium.Strata).
- **Kind:** builder
- **Recommendation:**
  - **Confirmed:** all four can gain options without a break. Rust has private fields with `with_*` and `Default`, and the one `pub(crate)` field is `queued_for`. .NET has sealed classes with `init` properties. Two rules for 1.x:
    - .NET never adds a `required` member to these, or to `NodeContext`.
    - Rust option values must stay `Clone`, because both types derive it.
  - **One fix now (.NET):** `RunOptions.Metadata` is a mutable `Dictionary<string,string>` (`RunOptions.cs:39`), while `RecoverOptions.Metadata`, `WakeOptions.Metadata` and every `metadata:` parameter take `IReadOnlyDictionary`. Change it to `IReadOnlyDictionary<string,string>`.
  - **State serializer (NFR-SEC-01 and AOT): put it on the compile options, in two layers.**
    1. **Type to JSON, per graph.** .NET: `CompilationOptions.StateJsonOptions` (`JsonSerializerOptions`). A source-generated `JsonSerializerContext` as its `TypeInfoResolver` makes it AOT-safe, and `Compile` should resolve `GetTypeInfo(typeof(TState))` once and fail fast if it's missing. It replaces the 9 `JsonSerializer.SerializeToNode(state)` calls in `Graph/CompiledGraph.Interruption.cs` (92, 1090, 1124, 1288, 1323, 1361, 1536, 1575, 1601) and the 4 `Deserialize<TState>()` calls (`CompiledGraph.End.cs:93`, `CompiledGraph.Interruption.cs:534,750`, `CompiledGraph.Waits.cs:244`). Rust needs no equivalent: serde is static and AOT is not an issue.
    2. **Plain JSON to stored JSON, for field-level encryption.** Rust: `CompileOptions::with_state_codec(Arc<dyn StateCodec>)`, a trait with `encode`/`decode(&self, Value, &StateScope) -> Result<Value, _>`. .NET: `CompilationOptions.StateCodec` (`IStateCodec`). It applies after every `serde_json::to_value(state)` and before every `from_value` in `checkpoint.rs` (1191, 1609, 1959, 2265, 2332, 2385, 2512, 2737, 2811, 2879, 2929, 3134, 3947). `StateScope` is a non-exhaustive struct: thread id, level path, graph identity, run metadata. That is enough for a per-tenant key.
  - **Ordering and scope rules:**
    - `HumanSignal` and `EventSignal` overrides must merge between `decode` and deserialization, on plain JSON (today `apply_overrides` runs on the stored `Value`, `checkpoint.rs:478`).
    - The outermost graph's codec applies at every nested level, as `CheckpointPolicy` does. Each child keeps its own type serializer for its `TChild`.
- **Why compile options, not run options:** the serializer must be identical for every run, resume, signal, end, recovery and wake of a thread. A run option forgotten on one resume reads ciphertext as state. The drivers (`recover_stale`, `wake_due`, the decision worker, the hosted drivers) hold the `CompiledGraph`, so they inherit it with no new parameter. Nothing in the run API changes, so this needs no break now. The wire impact (a marker saying a level is encoded) goes to the schema reviewer.
- **Breaks against 0.9.0 if done now:** the `Metadata` type is a binary break (source too, for `Metadata = { [..] = .. }` initializers). The serializer is additive.
- **Can it wait until after 1.0 without a break:** the serializer, yes. The `Metadata` type, no.
- **Confidence:** high on growth; medium on the serializer design (it needs its own design doc).

#### AR-EX-10: Streaming runs return a bare tuple, in opposite orders in the two engines
- **Items:**
  - Rust `CompiledGraph::{run,resume,recover}_streaming[_with]` return `(JoinHandle<GraphExecutionResult<S>>, mpsc::Receiver<StreamChunk>)` (`checkpoint.rs:2014`). `StreamContext::channel*` returns `(Self, Receiver)`.
  - .NET `CompiledGraph.{Run,Resume,Recover}Streaming` return `(ChannelReader<StreamChunk> Reader, Task<GraphExecutionResult> Completion)` (`CompiledGraph.Interruption.cs:809`).
- **Kind:** builder / parity
- **Recommendation:**
  - Return a named type in both engines: Rust `StreamingRun<S>`, with `chunks`, a `result` future or handle, and `into_parts()`; .NET `StreamingRun<TState>`, a sealed class with `Chunks`, `Completion` and `Deconstruct(out reader, out completion)`, so `var (reader, done) = …` still compiles.
  - Use one order: chunks first, then the result.
- **Why:** a tuple can never gain a member, and the obvious next ones are the run id, a run-event channel, or a cancel handle for that run. The two engines also put the same pair in opposite orders, which breaks the "same names and shapes" rule for the most-used streaming API.
- **Breaks against 0.9.0 if done now:** yes. Rust `let (handle, rx) = …` destructuring. .NET: binary break, and source-compatible if the `Deconstruct` is added.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** medium (Decision 3).

### Errors

#### AR-EX-11: Run errors: no `Error` impl, and a string catch-all that loses the store error
- **Items:** Rust `StrataError` (`lib.rs:47`), `graph::NodeError` (`graph.rs:71`) · .NET `GraphExecutionResult.Failed(string Message)` (Datalium.Strata).
- **Kind:** other / parity
- **Recommendation:**
  - **Rust, now:**
    - `impl Display + std::error::Error` for `StrataError` and `NodeError`. The text already exists as `observability::error_message` (`observability.rs:2567`). Without the impls, `?` into `anyhow` or `Box<dyn Error>` doesn't work.
    - Add `StrataError::Store(CheckpointStoreError)` for store failures, which are today stringified into `ExecutionAborted("failed to persist state …: {err}")` in about 10 places in `checkpoint.rs`.
    - Add a variant for options refused when they are built. `RunScheduler::new` reports invalid options as `ExecutionAborted` (`scheduler.rs:404`).
  - **Both engines, after the non-exhaustive change:** add typed refusals, `ThreadNotFound`, `NotResumable { status }` and `GraphMismatch`, in place of strings. Rust: as variants. .NET: as `Failed` subclasses, alongside `NodeFailed`.
- **Why:**
  - `ExecutionAborted(String)` carries about 55 distinct failures in `checkpoint.rs`. A caller can't tell a retryable store outage from "no checkpoint found" or "already resumed", which an HTTP front end needs as 503, 404 and 409.
  - .NET already differs here: a store exception propagates out of `RunAsync` (`CompiledGraph.Interruption.cs:144-150`), while Rust turns it into a string inside `Failed`. A `Store` variant keeps the original error in Rust as .NET does.
- **Breaks against 0.9.0 if done now:** no for the trait impls. Yes, semantically, for `Store`: code that matched `ExecutionAborted` for store failures stops seeing them. That is why it should go in now rather than after 1.0.
- **Can it wait until after 1.0 without a break:** the impls and the typed refusals, yes (given AR-EX-2). Moving store failures out of `ExecutionAborted`, no.
- **Confidence:** high on the impls; medium on the variant set.

### Other libraries' types

#### AR-EX-12: Public dependency types in the run API
- **Items:** Rust (datalium-strata):
  - `tokio::task::JoinHandle` and `tokio::sync::mpsc::Receiver` (streaming returns, `StreamContext::channel`)
  - `tokio_util::sync::CancellationToken` (re-exported at the root, plus `RunConfig::with_cancellation`, `NodeContext::cancellation`, `RecoverOptions`/`WakeOptions::with_stop`, `AdmissionRequest`)
  - `chrono::DateTime<Utc>` (`wake_due`, `recover_stale`, `LevelSignals::due_at`)
  - `tracing::Span` (`NodeContext::span`/`with_span`)
  - `serde_json::Value` (overrides)

  .NET: only BCL types (`ChannelReader`, `Activity`, `TimeProvider`, `System.Text.Json.Nodes`).
- **Kind:** dependency-type
- **Recommendation:**
  - **Keep** `serde_json` (1.x, and state is JSON by design) and `tokio` (1.x, with a stability commitment).
  - The `JoinHandle` and `Receiver` disappear behind AR-EX-10's `StreamingRun` if that is accepted.
  - **Keep, and document as a 1.x pin:** `tokio-util` 0.7, `chrono` 0.4 and `tracing` 0.1. All three are pre-1.0, so a major bump of any of them would be a Strata 2.0.
  - **Don't wrap `CancellationToken`.** A newtype with `From<tokio_util::…>` re-pins the same version and makes users convert the tokens they already have.
  - Optionally, accept `std::time::SystemTime` next to `chrono` in the three `now` parameters later. That is additive.
- **Why:** `cargo-semver-checks` won't flag a dependency bump that changes these types' identity. The pin has to be a policy written down in `design/36`.
- **Breaks against 0.9.0 if done now:** no (documentation only).
- **Can it wait until after 1.0 without a break:** yes.
- **Confidence:** high.

### Names and parity

#### AR-EX-13: Same concept, different names across the engines
- **Items, Rust ↔ .NET:**
  - `context::RunConfig` ↔ `Graph.RunOptions`
  - `graph::CompileOptions` ↔ `Graph.CompilationOptions`
  - `recovery::RecoverOptions::with_config` / `wait::WakeOptions::with_config` ↔ `RecoverOptions.Run` / `WakeOptions.Run`
  - `CompileOptions::with_migration` ↔ `CompilationOptions.Migrate`
  - `graph::Jitter` ↔ `BackoffJitter`
  - `graph::Backoff` ↔ `RetryBackoff`
  - `parallel::Join<S>` ↔ `JoinPolicy<TState>`
  - `scheduler::SchedulerOptions` ↔ `RunSchedulerOptions`
  - `scheduler::RunSlot` ↔ `Admission`
  - `StreamChunk::{chunk_type, content}` ↔ `StreamChunk.{Type, Payload}`
  - `to_definition()` / `GraphDefinition` ↔ `ToTopology()` / `GraphTopology`
- **Kind:** naming / parity
- **Recommendation:**
  - **Rust:**
    - Rename `RunConfig` to `RunOptions`. It is the only `*Config` among eleven `*Options` types in the crate.
    - Rename `Jitter` to `BackoffJitter`, `Backoff` to `RetryBackoff` and `Join` to `JoinPolicy`. A bare `Jitter` or `Join` reads poorly in `use` lists.
    - Rename `SchedulerOptions` to `RunSchedulerOptions`.
    - Each rename keeps a `#[deprecated] pub type Old = New;` alias. A type alias can be deprecated, so this is not a break.
    - Rename `with_config` to `with_run`, keeping `with_config` deprecated.
  - **.NET:** rename `CompilationOptions` to `CompileOptions`. Roslyn's `Microsoft.CodeAnalysis.CompilationOptions` already uses the name, and Rust and the docs say "compile". The cost is a hard break.
  - **Keep:** `RunSlot`/`Admission` (different shapes, each idiomatic), `Migrate`/`with_migration` (idiom), and the `StreamChunk` field names, which STRATA-SPEC-001 uses on both sides. The definition-vs-topology naming belongs to the schema reviewer.
- **Why:** the parity rule says same names where the language allows, and every pair listed for renaming is a free choice, not a language constraint. Rust can rename without a break, even after 1.0, but doing it now means the 1.0 docs show one name.
- **Breaks against 0.9.0 if done now:** Rust: no (deprecation warnings only). .NET `CompilationOptions`: yes. Every `Compile(new CompilationOptions { … })` call changes.
- **Can it wait until after 1.0 without a break:** Rust, yes. .NET, no.
- **Confidence:** high on Rust; medium on the .NET rename (Decision 5).

#### AR-EX-14: Smaller parity gaps in the run API (no break needed)
- **Items:**
  - Rust `RunConfig::with_deadline(std::time::Instant)` / `AdmissionRequest::with_deadline(Instant)` ↔ .NET `RunOptions.Deadline` / `AdmissionRequest.Deadline` (`DateTimeOffset?`)
  - Rust `wake_due(store, now)` / `recover_stale(store, now, options)` / `LevelSignals::due_at(now)` ↔ .NET `RunOptions.TimeProvider` / `AdmissionRequest.TimeProvider`
- **Kind:** parity
- **Recommendation:**
  - Document that a Rust deadline is monotonic and in-process, while a .NET deadline is wall-clock and can be persisted. `RunConfig`'s doc says one deadline "can cover a run, its freeze and its resume" (`context.rs:85-87`), and with an `Instant` that only holds within one process.
  - Later, add Rust `with_deadline_at(DateTime<Utc>)` and a `with_clock` option, so leases, timers and deadlines can be faked as .NET's `TimeProvider` allows. Both are additive.
- **Why:** these are behavioural differences under the same option name, and are cheap to fix additively.
- **Breaks against 0.9.0 if done now:** no.
- **Can it wait until after 1.0 without a break:** yes.
- **Confidence:** medium.

### Extension points, obsolete items and common traits

#### AR-EX-15: `ExecutionContext` is vestigial, and .NET's stream interface needs a default-member rule
- **Items:**
  - Rust `datalium_strata::ExecutionContext { pub thread_id, pub metadata }` (`lib.rs:141`) and `context::NodeContext::execution_context()`
  - .NET `Memory.IExecutionContext`, `Memory.StrataExecutionContext`, and `Streaming.IStreamContext`, which users implement as test fakes
- **Kind:** obsolete / extension-point
- **Recommendation:**
  - **`ExecutionContext`:** remove it now in both engines: Rust's `ExecutionContext` and `execution_context()`, and .NET's `IExecutionContext` and `StrataExecutionContext`, with `NodeContext` dropping the interface. If a hard break is unwelcome, mark them `#[deprecated]` / `[Obsolete]` instead.
    - In any case, Rust's public fields can't stay: they block growth for a type nobody consumes.
  - **`IStreamContext`:** record the 1.x rule that new members get default interface implementations.
    - Rust's `StreamContext` is a concrete struct, so nothing applies there.
- **Why:**
  - Nothing in the engines, the other crates or the samples takes an `ExecutionContext` or an `IExecutionContext` (repo search). Its only producer is `NodeContext`, which already exposes the thread id, history and metadata itself.
  - The type predates `NodeContext` (the "Phase 6" handle, `examples/rust-agent/src/lib.rs:5`).
- **Breaks against 0.9.0 if done now:** yes, for removal. Deprecation doesn't break.
- **Can it wait until after 1.0 without a break:** deprecation, yes. Removal or making the fields private, no.
- **Confidence:** medium (`IExecutionContext` may be owned by the history reviewer. This is the run-side view).

#### AR-EX-16: Rust run types are missing `Debug` (and `GraphExecutionResult` `Clone`); .NET `ValidationResult` is mutable
- **Items:**
  - Rust, no `Debug`: `GraphExecutionResult`, `RecoveryReport`, `RecoveredThread`, `WakeReport`, `WokenThread`, `RunConfig`, `RecoverOptions`, `WakeOptions`, `NodeContext`, `CompiledGraph`, `StateGraph`
  - Rust, no `Clone`: `GraphExecutionResult`
  - .NET `Validation.ValidationResult`: public constructor, and `List<ValidationError> Errors { get; }` (`ValidationResult.cs:5`)
- **Kind:** other
- **Recommendation:**
  - **Rust:** derive or implement `Debug` (bounded on `S: Debug`) on all of them, with manual impls that skip closures, and `Clone` for `GraphExecutionResult` where `S: Clone`.
  - **.NET:** make `Errors` an `IReadOnlyList<ValidationError>` and make the constructor `internal`. `GraphValidator.Validate` is the producer.
- **Why:**
  - Without `Debug`, `result.unwrap_err()`, `assert!(matches!(…), "{result:?}")` and `tracing` field capture don't compile on the type users handle most. (Rust API guidelines, C-COMMON-TRAITS.)
  - A mutable error list on a result object lets a caller edit what `GraphCompilationException.Result` reports.
- **Breaks against 0.9.0 if done now:** Rust, no (adding impls). .NET, yes: binary for `Errors`, and source for code that calls `new ValidationResult()` or `.Errors.Add`.
- **Can it wait until after 1.0 without a break:** Rust, yes. .NET, no.
- **Confidence:** high.

---

## Data model, store ports, observability and tools (AR-DM)

- **Looked at:** about 1,080 public Rust items (`datalium-strata` modules `schema`, `store`, `checkpoint` re-exports, `history`, `memory`, `observability`, `tools`, `prelude`, the root, and what `datalium-strata-macros` generates) and about 660 public .NET members (`Datalium.Strata.Interruption`, `.Memory`, `.Observability`, `.Tools`, and what the source generator emits).
- **Findings:** 21, plus a verdict table for the 17 known-list enums in this area.
- **Need a decision:** 5 (end of file). Everything here already existed in `0.9.0`, so every Rust change below breaks against `0.9.0` unless it says otherwise.

### Exhaustiveness

#### AR-DM-1: The wire-format structs in `schema` can't gain a field, though the wire rule says they will
- **Items:** Rust `datalium_strata::schema::{Checkpoint, CheckpointWait, HumanDecision, GraphIdentity, GraphDefinition, GraphNodeDef, GraphEdgeDef, GraphJoinDef, GraphWaitDef, GraphInterruptDef, GraphBranchDef}` (datalium-strata) · .NET `Datalium.Strata.Interruption.{Checkpoint, CheckpointWait, HumanDecision, GraphIdentity}` (Datalium.Strata), and the `Storage.Schema` graph records (AR-ST-4/5).
- **Kind:** exhaustiveness
- **Recommendation:**
  - **Rust:** `#[non_exhaustive]` on all eleven. Add what code outside the crate needs to build them: `Checkpoint::new(thread_id, status, frozen_state, created_at)` plus `with_*` for the optional fields (`schema_version` stays engine-set, with a `with_schema_version` for stores that rebuild a stored row); `CheckpointWait::{human, event, timer}(…)`; `GraphIdentity::new` exists; `Default` already exists on three `*Def`s. `HumanDecision` needs no constructor (only the engine builds one).
  - **.NET:** keep. A sealed record gains an optional `init` property without a break. Rule for 1.x: never add a `required` member or a positional parameter to these records.
- **Why:**
  - CLAUDE.md "One wire format": a new field gets a new minor `schema_version`. `Checkpoint` already went through 1.0.0 to 1.7.0 and graph definitions through 1.0.0 to 1.6.0 (`schema.rs:13-57`, `:348-374`), each adding a field. Without `#[non_exhaustive]`, the next one is a Rust major.
  - Struct literals exist outside the crate today: `strata-memory/src/checkpoint.rs:1215` (the SQLite store rebuilds a `Checkpoint` from columns), `strata-cloud/src/store.rs`, `strata-cloud/src/worker.rs`, `cli/tests/thread_and_checkpoint_commands.rs`, `strata-core/tests/{boundary_definitions,graph_export,event_waits}.rs`.
  - **A trade-off for column-mapping stores** (see Decision 1): with `#[non_exhaustive]`, a third-party store that maps fields to columns keeps compiling when a field is added, and silently drops it. Without it, the store fails to compile, which is the safer failure, but no field can ever be added. Document that a store must persist the whole checkpoint (serde, as the Postgres and Redis stores do) or track `schema_version`.
- **Breaks against 0.9.0 if done now:** yes. Every literal and every exhaustive destructure of these types outside the crate stops compiling.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high

#### AR-DM-2: Store result types that store authors build can't gain a field
- **Items:** Rust `store::{ThreadLease, LatestCheckpoint, CheckpointLogEntry, CheckpointLogPage, ThreadPage}`, `memory::{MemoryMatch, MemoryPage, Embedding}` (datalium-strata) · .NET positional records of the same names in `Interruption` / `Memory`.
- **Kind:** exhaustiveness
- **Recommendation:**
  - **Rust:** `#[non_exhaustive]` on all eight, with a plain constructor for each: `ThreadLease::new(thread_id, owner, token, expires_at)`, `LatestCheckpoint::new(checkpoint, Option<i64>)`, `CheckpointLogEntry::new(sequence, checkpoint)`, `ThreadPage::new(threads, next_cursor)`, `MemoryMatch::new(record, similarity)`. `CheckpointLogPage::new`, `MemoryPage::of` and `Embedding::new` exist.
  - **Keep closed:** `ThreadCursor` (its encoding is pinned in `schema/README.md`, "Thread listing cursor") and `MemoryKey` (the (namespace, tenant, id) triple is the identity).
  - **.NET:** keep (init properties can be added).
- **Why:** These are what a `CheckpointStore`/`CheckpointQuery`/`MemoryStore` implementation returns, so third-party stores construct them. In-repo literals: `strata-memory/src/{checkpoint,postgres_store,redis_store,support}.rs`, `strata-cloud/src/store.rs`, `strata-memory/src/{postgres,redis,sqlite}_memory.rs` (`MemoryMatch`). Likely growth: a page total or `has_more`, a lease's `acquired_at`, a log entry's `written_at`, a match's raw distance, a sparse or quantized embedding.
- **Breaks against 0.9.0 if done now:** yes. Literals outside the crate stop compiling (all in-repo ones are in this repo's own crates).
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** medium-high

#### AR-DM-3: `ChatMessage` is built with a struct literal in the docs and will need more fields
- **Items:** Rust `history::ChatMessage` (datalium-strata); `checkpoint::HumanSignal` (the known finding, confirmed) · .NET `Datalium.Strata.Memory.ChatMessage` (record struct).
- **Kind:** exhaustiveness
- **Recommendation:**
  - **Rust:** `#[non_exhaustive]` on `ChatMessage`, with `ChatMessage::new(role, content)` (timestamp = now) and `with_timestamp`. Update `examples/docs-snippets/rust/src/guides/persistence/{choose_a_store,postgres}.rs`, `tutorials/support_ticket_agent/{program,step7,step8}.rs` and `examples/rust-agent/src/lib.rs:108`.
  - **`HumanSignal`:** `#[non_exhaustive]` too. `approve`/`reject`/`with_override`/`with_field_override` cover every in-repo use. `examples/rust-agent/src/lib.rs:171` and `strata-cloud/src/decisions.rs:261` use literals. Add `HumanSignal::new(is_approved, reviewer)` for the Cloud case.
  - **.NET:** keep (record struct; add optional `init` properties).
- **Why:** A `Tool` message without the tool-call id it answers (and an assistant message without its tool calls) can't be replayed to a model, so `ChatMessage` will plausibly grow `tool_call_id`, `name` or metadata. That is also a history wire change (`schema/history-record.schema.json`, a new minor). `history.rs:36` has three public fields and no constructor, so the docs teach the literal.
- **Breaks against 0.9.0 if done now:** yes, for every literal (docs, samples and users who copied them).
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high

#### AR-DM-4: Run-event variants and `ModelUsage` can't gain a field (the enum and `RunEvent` already can)
- **Items:** Rust `observability::RunEventKind`'s 17 struct-like variants and its unit variants `NodeStarted` and `BranchStarted`; `observability::ModelUsage` (datalium-strata) · .NET `Datalium.Strata.Observability.*` event records and `ModelUsage`.
- **Kind:** exhaustiveness
- **Recommendation:**
  - **Rust:**
    - Put `#[non_exhaustive]` on every struct-like variant of `RunEventKind`, so a pattern needs `..`.
    - Turn the two unit variants into empty struct variants (`NodeStarted {}`), also marked, so one can gain a field later.
    - Mark `ModelUsage` `#[non_exhaustive]` (keep `new` and `Copy`).
  - **.NET:** keep. `RunEvent`'s constructor is `private protected` (`Observability/RunEvent.cs:15`), so the hierarchy is closed. A new event record, or a new `init` property on one, breaks nobody. Rule for 1.x: never add positional parameters to an event record.
- **Why:**
  - **The variants have already grown several times:** `Resumed` gained `wake`, `event_type` and `timed_out_to`, `ModelCallCompleted` gained `route` and `operation`, and `RunStarted` gained `graph` and `queued_for` (`observability.rs:286-450`). The `#[non_exhaustive]` on the enum (`:277`) only covers new variants.
  - **The fix costs little:** of 137 out-of-crate pattern lines over the variants, 91 already use `..`, so the docs snippets are unaffected (`model_routes.rs:183`, `:560`).
  - **`ModelUsage` will grow:** OpenTelemetry GenAI defines cached-input and reasoning token counts, and STR-130 wants per-run token totals after 1.0. `ModelUsage { .. }` literals appear nowhere outside the crate.
- **Breaks against 0.9.0 if done now:** yes, for patterns without `..` and for matches on `NodeStarted` / `BranchStarted` as unit variants.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high

#### AR-DM-5: Verdicts on the known-list enums in this area
- **Kind:** exhaustiveness
- **Breaks against 0.9.0 if done now:** yes, for every Rust enum marked below: an exhaustive `match` outside the crate needs `_`. The CLI (`cli/src`) needs `_` arms on `CheckpointStatus`.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high, except `MessageRole` (medium).

| Enum (Rust path) | Verdict | Reason |
|---|---|---|
| `schema::CheckpointStatus` | **non_exhaustive** | Grew `Cancelled`, `Ended` and `Running` already. On the wire, a new status is gated by `schema_version`. |
| `schema::GraphNodeKind` | **non_exhaustive** | Grew `Map` and `Wait`. |
| `schema::WaitKind` | **non_exhaustive** | A new wake source (webhook, schedule) is plausible. |
| `observability::RunMode` | **non_exhaustive** | Grew `End` and `Recover`. |
| `observability::RunOutcome` | **non_exhaustive** | Mirrors `GraphExecutionResult`'s kinds, which can grow. |
| `observability::NodeResult` | **non_exhaustive** | Outcomes grow (a skipped or timed-out node). |
| `observability::BranchResult` | **non_exhaustive** | `BranchStatus` already has `TimedOut`, which `BranchResult` doesn't. |
| `observability::BranchEndReason` | **non_exhaustive** | A reason. |
| `observability::ToolCallResult` | **non_exhaustive** | Outcome (`Refused` was added). |
| `observability::ModelCallResult` | **non_exhaustive** | Outcome. |
| `observability::ModelRouteOutcome` | **non_exhaustive** | Ten variants and still growing. |
| `checkpoint::CancelReason` (shared with the core reviewer) | **non_exhaustive** | Grew `Ended` and `LeaseLost`. |
| `wait::WakeReason` (shared) | **non_exhaustive** | Follows `WaitKind`. |
| `parallel::JoinKind` (shared, used by `GraphJoinDef`) | **non_exhaustive** | Join policies grow. |
| `store::LeaseAttempt` | keep closed | Two answers to "did I get it" (acquired or held). Errors travel separately. |
| `store::LeasedSave` | keep closed | Saved, not latest or lease lost is a complete compare-and-set answer. Stores build it, and only the engine matches it. |
| `history::MessageRole` | **overturn: non_exhaustive** | OpenAI added a `developer` role in 2024. A new role is a history wire minor in any case (see AR-DM-14). |

- **.NET:** the enums are fine if new members go last (design/36 already says so). `GraphExecutionResult<T>.Failed` (`Interruption/GraphExecutionResult.cs:40`) is an unsealed `record` with a public constructor, so users can derive from it, although the type's doc says the hierarchy is closed. Give it a `private protected` constructor, plus a public factory if tests need one. The core reviewer owns `GraphExecutionResult`.

### Extension points

#### AR-DM-6: The three store error types are a bare public `String`
- **Items:** Rust `store::CheckpointStoreError(pub String)`, `history::HistoryStoreError(pub String)`, `memory::MemoryStoreError(pub String)` (datalium-strata) · .NET: stores throw ordinary exceptions; `Memory.MemoryStoreException(string, Exception)`.
- **Kind:** extension-point
- **Recommendation:**
  - **Rust:** make each one an opaque struct: `new(impl Into<String>)`, `message() -> &str`, `with_source(impl Error + Send + Sync + 'static)` (stored as an `Arc`, so `Clone` stays), and `Error::source()`.
    - Keep `Display` as the message, and compare by message in `PartialEq`, so existing tests that compare errors keep working.
    - This leaves room for a `#[non_exhaustive]` `kind()` (transient, conflict, refused input) in 1.x.
  - **.NET:** keep the exceptions as they are.
- **Why:**
  - **The `.0` field is the whole API:** 62 in-repo constructions use it.
  - **The cause is lost:** `strata-memory/src/retry.rs:137-151` knows whether a failure was transient, then flattens it into the `String` (`CheckpointStoreError(failure.message)`), so nothing above the store can decide to retry. .NET keeps the inner exception.
  - **Third-party stores implement these traits,** so the error shape is fixed for every adapter.
  - The `HistoryStoreError` part is the known finding; this extends it to all three error types.
- **Breaks against 0.9.0 if done now:** yes. `X(msg)` construction and `.0` access stop compiling. The fix is `X::new(msg)` and `.message()`.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high

#### AR-DM-7: In the tool traits, the context-free call is the required one, and its default runs the wrong way
- **Items:** Rust `tools::StrataTool::{execute (required), execute_with (default)}`, `StrataTool::name() -> &'static str` · .NET `Tools.IStrataToolProvider.{DispatchToolAsync(string, string) (required), DispatchToolAsync(…, ToolCallContext, CancellationToken) (default)}`, `GetToolsManifest() -> string`.
- **Kind:** extension-point
- **Recommendation:**
  - **Rust:** make `execute_with` the required method, and default `execute` to `self.execute_with(args, ToolCallContext::default())`. The macro already implements both (`strata-macros/src/lib.rs:183-230`). Hand-written tools (`strata-mcp`) rename their method.
  - **.NET:** the same: make the four-argument `DispatchToolAsync` abstract, and default the two-argument one to `ToolCallContext.None, default`.
  - **Keep `name() -> &'static str`.** STR-92 decided it, and the CHANGELOG records it. This is the last chance to change it, since the registry's `names()` and its index are built on `'static`.
  - **.NET:** `GetToolsManifest()` returns JSON text, while `ToolRegistry.Tools` already gives `ToolDescriptor`s. Consider adding `IReadOnlyList<ToolDescriptor> Tools { get; }` to the interface as a default member that parses the text. That is additive and can wait.
- **Why:**
  - **The default runs backwards:** a new tool written by hand must implement the legacy call and then override the one the registry actually uses (`tools.rs:285-304`, `Tools/IStrataToolProvider.cs`). The default exists only "for tools written before it existed". In 1.0 it should run the other way.
  - **The tool unit differs by engine:** one tool per Rust trait object, one provider of many tools per .NET class. That is an accepted language idiom; record it in AR-AI-14's name map.
- **Breaks against 0.9.0 if done now:** yes, for hand-written tools and providers (macro- and generator-made ones are unaffected).
- **Can it wait until after 1.0 without a break:** no. Moving a method from required to default is fine later, but the reverse isn't.
- **Confidence:** medium

#### AR-DM-8: .NET `ICheckpointStore` requires the synchronous members; `IHistoryStore` breaks the interface conventions
- **Items:** .NET `Interruption.ICheckpointStore.{Save, Load}` (required), `Memory.IHistoryStore.AppendAsync(…, CancellationToken ct)` returning `Task` · Rust `store::CheckpointStore` (async `save`/`load` required), `SyncCheckpointStore` and `BlockingCheckpointStore`.
- **Kind:** extension-point
- **Recommendation (.NET):**
  - **`ICheckpointStore`:** give `Save`/`Load` default bodies that call `SaveAsync`/`LoadAsync`, which keep their defaults that call `Save`/`Load`. This is `Stream`'s Read/ReadAsync pattern: implement either pair, and document that implementing neither recurses.
  - **`IHistoryStore`:** rename `ct` to `cancellationToken` and return `ValueTask` from `AppendAsync`, like every other store port.
- **Rust:** keep (the sync/async split is already done through `SyncCheckpointStore`).
- **Why:** An async-first .NET store must write throwing sync stubs today (`Observability/RunTelemetry.cs:571-573`, the class doc in `ICheckpointStore.cs:13-14`), while Rust requires exactly the async pair. `ct` and `Task` appear in no other port (`ICheckpointQuery`, `IMemoryStore` and `ICheckpointRetention` take `ValueTask` and `cancellationToken`). The parameter name is API for named-argument callers.
- **Breaks against 0.9.0 if done now:** the defaults: no. `ValueTask`: yes, for implementers. The rename: only for callers who pass `ct:` by name.
- **Can it wait until after 1.0 without a break:** the defaults, yes. `Task` to `ValueTask` and the rename, no.
- **Confidence:** medium

#### AR-DM-9: The extension-point inventory, and the rule for adding methods in 1.x
- **Items:**
  - **Rust traits users implement:** `CheckpointStore`, `SyncCheckpointStore`, `CheckpointQuery`, `CheckpointRetention`, `HistoryStore`, `SyncHistoryStore`, `MemoryStore`, `MemoryRetention`, `RunObserver`, `StrataTool`, `StrataSchema`, `ToolMiddleware`.
  - **.NET interfaces users implement:** `ICheckpointStore`, `ICheckpointQuery`, `ICheckpointRetention`, `IHistoryStore`, `IMemoryStore`, `IMemoryRetention`, `IRunObserver`, `IStrataToolProvider`, `IToolMiddleware`.
- **Kind:** extension-point
- **Recommendation:** keep all open, and seal none: each one is meant to be implemented.
  - **Add a design/36 rule:** a method added in 1.x to any of these has a default (a Rust default method or a C# default interface member) that either keeps the old behaviour or returns the "unsupported" error, as the lease methods do (`store.rs:110-167`, `NO_LEASES`).
  - **Watch these six:** `CheckpointQuery`, `CheckpointRetention`, `MemoryStore`, `MemoryRetention`, `HistoryStore` and `RunObserver` have no default methods today, so every addition to them is new ground. The `HistoryStore` streaming read (STR-130) is the first.
  - **The only traits not meant to be implemented** are `tools::__schema::{ViaSchema, ViaFallback}`, and they are already `#[doc(hidden)]` (AR-DM-12).
- **Why:** The brief asks which interfaces users implement. None of these needs sealing.
- **Breaks against 0.9.0 if done now:** no.
- **Can it wait until after 1.0 without a break:** yes. It's a rule, not a change.
- **Confidence:** high

### Leaks

#### AR-DM-10: Model-route instrumentation is engine-to-AI plumbing, public and undocumented
- **Items:** Rust `observability::ModelRouteScope` (`start`, `attempt`, `failover`, `hedged`, `finish`, `call_id`, `span`), `observability::model_breaker_transition` · .NET `Observability.ModelRouteScope` (incl. static `BreakerTransition`).
- **Kind:** leak
- **Recommendation:**
  - **Rust:** `#[doc(hidden)]` on both, with "not API: for `datalium-strata-ai`" (the AI crate is pinned `=`, like the macros).
  - **.NET:** make them `internal`, with `InternalsVisibleTo("Datalium.Strata.AI")`.
  - **Keep `ModelCallScope` public:** it is documented as the hook for an application's own model client (`observability.rs:1995-2003`).
- **Why:**
  - **Only the AI packages use them:** `strata-ai/src/route.rs`, `.NET AI/RouteCall.cs` and `AI/ModelHealth.cs`.
  - **They are stringly typed, and the engines don't match:** `finish(outcome: &str, model, attempts, hedges, duration, error: Option<(&str, &str)>)` against .NET `Completed(string outcome, string answered, string model, …)`, and `failover(&str)` against `FailedOver(ModelRouteOutcome)` (`observability.rs:2437`, `:2460`). The Rust type has no doc comment at all (`:2343`).
- **Breaks against 0.9.0 if done now:** .NET yes (public types become internal). Rust no (`#[doc(hidden)]` compiles the same).
- **Can it wait until after 1.0 without a break:** no for .NET. Rust could add `doc(hidden)` later, but by then semver tooling and users already treat the items as API.
- **Confidence:** medium-high

#### AR-DM-11: The store-author helpers are public in both engines, unlabelled
- **Items:**
  - **Rust `store::`:** `check_lease`, `check_lease_ttl`, `check_lease_thread`, `check_limit`, `is_due`, `lease_millis`, `timestamp_text`, `parse_timestamp`, `updated_at_text`. Also `ThreadQuery::{validate, matches, *_text}` and `PurgeStates::{takes, names}`.
  - **Rust `memory::`:** `encode_cursor`, `decode_cursor`, `metadata_matches`, `validate_metadata`, `validate_scope`, `cosine_similarity`. Also `MemorySearch::validate_filters` and `MemoryPurge::older_than_text`.
  - **.NET:** `Interruption.ThreadLeases`, `CheckpointTimestamps`, `ThreadQuery.{CheckLimit, IsDue}`, `CheckpointRetention.Takes`, and `Memory.MemoryRecords` (`Check*`, `ToJson`/`FromJson`, `Truncate`, `ByteOrder`, `NoMetadata`, `ParseTimestamp`, `TimestampText`).
- **Kind:** leak
- **Recommendation:** keep them public, as a deliberate "store author kit", because third-party stores need the same refusals and messages the shared fixtures pin (`memory.rs:14-19`, `schema/fixtures/memory/search-cases.json`).
  - **Document them as one group** in each engine: a module doc section in Rust, and a `<remarks>` "for store implementers" in .NET. List them in design/19 and design/45.
  - **State that their messages are fixture-pinned API.**
  - **Hide what isn't needed** to write a store: .NET `MemoryRecords.Truncate`, `ByteOrder` and `NoMetadata` become `internal`.
  - **See Decision 2.**
- **Why:** They are API forever whether or not anyone meant them to be. The storage reviewer is hiding the strata-memory internals (AR-ST-3, AR-ST-8). These in the core are different: they exist so stores outside the crate can be written.
- **Breaks against 0.9.0 if done now:** only the three .NET members.
- **Can it wait until after 1.0 without a break:** documenting them, yes. Hiding any of them, no.
- **Confidence:** medium

#### AR-DM-12: What macro- and generator-emitted code depends on (public in practice), and a hygiene bug
- **Items:**
  - **Rust, called by generated code:** `tools::StrataTool` (all four signatures), `tools::StrataSchema::json_schema`, `tools::ToolCallContext::default`, `tools::argument_problems`, `StrataError::{ToolArgumentParseFailure, ToolExecutionFailure}`, `datalium_strata::serde_json` (`json!`, `Value`, `Map`, `from_str`), and `#[doc(hidden)] tools::__schema::{Probe, ViaSchema, ViaFallback}`.
  - **.NET, called by generated code:** `Tools.IStrataToolProvider`, `ToolCallContext.None`, `ToolArgumentsException(string, string)`, `ToolArgumentsException.From`, `ToolNotFoundException(string)`.
- **Kind:** leak
- **Recommendation:**
  - **Keep all of these at their current paths and signatures.** `__schema` can stay `#[doc(hidden)]` and change freely: the core pins the macros with `=` (`rust/Cargo.toml:23`), so a generated call always meets its own version. Keep the `tools` module public for that reason.
  - **Fix the hygiene bug.** The generated code spells `Result<String, …>`, `Box::pin`, `Send`, `Ok` and `drop` unqualified (`strata-macros/src/lib.rs:160`, `:186-228`). In a module that declares `type Result<T> = std::result::Result<T, MyError>;` (common), `#[strata_tool]` doesn't compile. Use `::core::result::Result`, `::std::boxed::Box::pin`, `::core::marker::Send` and the others.
- **Why:** The brief asks which items generated code uses: they are public in practice.
- **Breaks against 0.9.0 if done now:** no (the fix only makes more code compile).
- **Can it wait until after 1.0 without a break:** yes.
- **Confidence:** high

### Parity and behaviour

#### AR-DM-13: A Rust `#[strata_tool]` drops its function's error, so the model never learns why the tool failed (.NET passes the message)
- **Items:** Rust `#[strata_tool]` output (`strata-macros/src/lib.rs:225`: `.map_err(|_| StrataError::ToolExecutionFailure(tool_name))`), `StrataError::ToolExecutionFailure(String)` · .NET generated providers (exceptions propagate), `AI/StrataAgent.cs:379-383` (`tool '{name}' failed: {ex.Message}`).
- **Kind:** parity
- **Recommendation:**
  - **Rust:** map the error through a `#[doc(hidden)]` helper in `tools::__tool`, using autoref specialization like `__schema`:
    - a `StrataError` passes through unchanged, so a tool can return `ToolCallDenied`;
    - a `Display` error becomes `ToolCallFailed { tool, message }`;
    - anything else keeps today's mapping.
  - Then `strata-ai` (`agent.rs:555`, "the tool returned an error") reports the message, as .NET does.
  - **See Decision 4.**
- **Why:**
  - **The engines behave differently:** with `ToolFailures::ReturnToModel`, a .NET model sees the tool's reason, and a Rust model sees only that the tool failed.
  - **The mapping can't be fixed later as written:** the error type `E` is unconstrained today, so adding a `Display` bound in 1.x would break code. Routing through a hidden helper now keeps today's behaviour for every `E` and frees 1.x to improve it.
- **Breaks against 0.9.0 if done now:** behaviour only. A tool returning `Err(StrataError::…)` now surfaces that error instead of `ToolExecutionFailure`.
- **Can it wait until after 1.0 without a break:** no. Changing what a tool's error becomes is a behaviour break once 1.0 documents it.
- **Confidence:** medium

#### AR-DM-14: `MessageRole`, confirmed and extended: three Rust role enums, no wire mapping on the core one
- **Items:** Rust `history::MessageRole` (no serde), `datalium_strata_memory::schema::MessageRole` (serde snake_case), `datalium_strata_ai::Role`; `role_to_str`/`role_from_str`, copied in `strata-memory/src/history.rs:149`, `postgres_store.rs:2983` and `redis_store.rs:2017` · .NET `Memory.MessageRole`, `Storage.Schema.MessageRole`.
- **Kind:** parity
- **Recommendation:**
  - **Rust:** give `history::MessageRole` `Serialize`/`Deserialize` (snake_case) plus `as_str`/`parse`. Make `HistoryRecord.role` use it, and delete `schema::MessageRole` (or `pub use` it for one release). Mark it `#[non_exhaustive]` (AR-DM-5). Leave `ai::Role` to the AI reviewer, but have `From` conversions both ways.
  - **.NET:** delete `Storage.Schema.MessageRole`. Write `Memory.MessageRole` with its lowercase wire name everywhere, which is the fix for AR-ST-1's `"User"` vs `"user"`.
- **Why:** There is one concept and one wire enum (`schema/history-record.schema.json`), but three mappings in Rust and two enums in .NET. The SQLite history mismatch (AR-ST-1) comes from exactly this.
- **Breaks against 0.9.0 if done now:** yes, for code naming the removed types.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high

#### AR-DM-15: The same names mean different things across the engines in the store API
- **Items:** Rust `store::CheckpointRetention` (the trait) vs .NET `Interruption.CheckpointRetention` (a static class holding `Finished` and `Takes`; the trait is `ICheckpointRetention`) · Rust `store::PurgeStates` vs .NET `IReadOnlySet<CheckpointThreadState>` · Rust `ThreadState` / `as_str` vs .NET `CheckpointThreadState` / `Name()` · Rust free consts `checkpoint::{ENDED_BY_KEY, END_REASON_KEY, END_REQUESTED, END_TIMED_OUT}` vs .NET `ThreadEnd.{EndedByKey, ReasonKey, Requested, TimedOut}` · Rust `NO_LEASES` vs .NET `ThreadLeases.NotSupported`.
- **Kind:** naming
- **Recommendation:**
  - **.NET:** rename the static class `CheckpointRetention` to `PurgeStates`, keeping `Finished` and `Takes`. That frees the name and matches Rust.
  - **Rust:** move the four `END_*` consts into associated consts on `ThreadEnd` (`ThreadEnd::ENDED_BY_KEY`), keeping the free ones as `#[deprecated]` aliases.
  - **Keep:** `CheckpointThreadState` (.NET can't use `ThreadState` because of `System.Threading.ThreadState`), recorded in the cross-engine name map (AR-AI-14).
- **Why:** In parity.md, `CheckpointRetention` matches a Rust trait to a .NET static class: the same name with a different meaning.
- **Breaks against 0.9.0 if done now:** the .NET rename, yes. The Rust consts, no (the aliases stay).
- **Can it wait until after 1.0 without a break:** the .NET rename, no. The Rust consts, yes.
- **Confidence:** medium

#### AR-DM-16: Graph-definition type names are inconsistent inside Rust and against .NET
- **Items:** Rust `schema::{GraphNodeDef, GraphEdgeDef, GraphJoinDef, GraphWaitDef, GraphInterruptDef, GraphBranchDef}` beside `schema::GraphDefinition` · .NET `Storage.Schema.{GraphNodeDefinition, GraphEdgeDefinition, …}` and `Storage.Schema.Identity`/`Wait`/`Decision` vs `Interruption.GraphIdentity`/`CheckpointWait`/`HumanDecision`.
- **Kind:** naming
- **Recommendation:**
  - **Rust:** rename the six `*Def` types to `*Definition` (`GraphNodeDefinition` and so on), matching `GraphDefinition` and .NET. Keep `#[deprecated] pub type GraphNodeDef = GraphNodeDefinition;` aliases through 1.x.
  - **.NET:** follows from AR-ST-4/5. If the `Storage.Schema` records stay public, at least rename `Identity`/`Wait`/`Decision` to the engine's names.
- **Why:** One crate uses `Definition` for the whole and `Def` for the parts. parity.md lists all six as Rust-only only because of the name.
- **Breaks against 0.9.0 if done now:** no, with the aliases.
- **Can it wait until after 1.0 without a break:** yes (aliases), but deprecations are noisier after 1.0. Do it with AR-DM-1.
- **Confidence:** medium

#### AR-DM-17: Two paths for every store item, plus `EventSignal`, `WakeReason` and `LeaseOptions`
- **Items:** Rust `checkpoint::{BlockingCheckpointStore, CheckpointLogEntry, CheckpointLogPage, CheckpointQuery, CheckpointRetention, CheckpointStore, CheckpointStoreError, LatestCheckpoint, LeaseAttempt, MAX_PAGE_SIZE, PurgeStates, SyncCheckpointStore, ThreadCursor, ThreadLease, ThreadPage, ThreadQuery, ThreadState, ThreadSummary, EventSignal, WakeReason, LeaseOptions}` re-exported from `store::`, `wait::` and `lease::` (`checkpoint.rs:55-64`); `BoxFuture` at the root and at `store::` · .NET: none.
- **Kind:** naming
- **Recommendation (Rust):** make `store::` (and `wait::`, `lease::`) canonical; the docs snippets already import from `store::` (`concepts/threads_and_checkpoints.rs:17`). Then choose one of two options:
  - **(a) remove** the `checkpoint::` re-exports now;
  - **(b) keep** them with `#[doc(no_inline)]` under a "kept for 0.9 code" comment.
  - **Recommended: (b).** Re-exports cost nothing to keep, while removing them breaks 116 in-repo files and most 0.9 users. Keep `BoxFuture` at both paths (the root one is the documented one).
  - **See Decision 5.**
- **Why:** parity.md counts 21 duplicate paths in this crate from this module alone. It is the same pattern the storage reviewer flags for strata-memory (AR-ST-6).
- **Breaks against 0.9.0 if done now:** (a) yes, (b) no.
- **Can it wait until after 1.0 without a break:** (b) yes. (a) is possible only now.
- **Confidence:** medium

#### AR-DM-18: Rust builder names and duplicate aliases in this area
- **Items:**
  - **Rust bare-name setters:** `memory::MemoryQuery::{tenant, limit, cursor}`, `MemorySearch::{tenant, limit, min_similarity, exclude}`, `MemoryPurge::{namespace, tenant, limit}` and `store::ThreadQuery::{updated_after, updated_before, due_by}`. Each type also has `with_*` siblings.
  - **Duplicate clock aliases:** `memory::MemoryClock` vs `datalium_strata_memory::Clock` (`memory.rs:617`, `support.rs:38`), the same type.
  - **Rust** `ModelCallInfo::with_route_candidate` vs **.NET** `ModelCallInfo.Candidate`.
- **Kind:** naming
- **Recommendation (Rust):**
  - **Setters:** use `with_*` everywhere, which is the crate's convention and the one AR-AI-12 recommends. Keep the bare names as `#[deprecated]` forwards.
  - **Clock:** define one alias, `datalium_strata::Clock` (or `store::Clock`), and make the other two aliases of it.
  - **Candidate:** rename .NET `Candidate` to `RouteCandidate`, or Rust's method to `with_candidate`. Pick one.
- **Why:** The same type mixes `limit(…)` and `with_metadata(…)`, and `ThreadQuery::with_limit` sits beside `MemoryQuery::limit`.
- **Breaks against 0.9.0 if done now:** no, with deprecated forwards. The `Candidate` rename breaks one engine.
- **Can it wait until after 1.0 without a break:** yes, except the `Candidate` rename.
- **Confidence:** medium

### Dependency types

#### AR-DM-19: Pre-1.0 crates in this area's signatures
- **Items:**
  - **Rust `chrono 0.4` `DateTime<Utc>`:** `ThreadLease.expires_at`, `RunEvent.timestamp`, `RunEventKind::LeaseAcquired.expires_at`, `ThreadQuery` / `ThreadSummary`, `MemoryRecord` / `MemoryPurge`, `MemoryClock`, `ChatMessage.timestamp`, `CheckpointRetention::purge`.
  - **Rust `tokio_util 0.7` `CancellationToken`:** re-exported at the crate root, and in `ToolCallContext::{cancellation, with_cancellation}`.
  - **Rust `tracing 0.1` `Span`:** `ToolCallContext::{span, with_span}`, `ModelCallScope::span`.
  - **Rust `tokio 1` `mpsc::UnboundedReceiver`:** `RunEventChannel::new`.
  - **Rust `serde_json 1`:** `Value` and `Map` everywhere, plus `pub use serde_json` at the root.
  - **.NET:** only BCL types (`JsonNode`, `JsonElement`, `Activity`, `ChannelReader`, `IServiceProvider`).
- **Kind:** dependency-type
- **Recommendation:** keep them all. Each is the point of its API: a timestamp, the ecosystem's cancellation token, the span a tool runs in, and JSON state. The `serde_json` re-export is what the macros use (`lib.rs:1-6`).
  - **Write the policy into design/36:** these five crates are public dependencies, and a major bump of any of them is a Strata major.
  - **tokio-util and tracing aren't at 1.0** (and tracing 0.2 is in development), so this is a real commitment. See Decision 3.
- **Why:** The brief asks for every third-party type in the API, with whether it stays.
- **Breaks against 0.9.0 if done now:** no.
- **Can it wait until after 1.0 without a break:** the policy, yes. Wrapping any of the types, no.
- **Confidence:** medium

### Obsolete and other

#### AR-DM-20: `ExecutionContext` / `StrataExecutionContext` are left over from before `NodeContext` carried the history store
- **Items:** Rust `datalium_strata::ExecutionContext` (public fields `thread_id` and `metadata`, not `#[non_exhaustive]`), `context::NodeContext::execution_context` (`context.rs:515`) · .NET `Memory.IExecutionContext` (implemented by `NodeContext`), `Memory.StrataExecutionContext`.
- **Kind:** obsolete
- **Recommendation:**
  - **Rust:** remove `ExecutionContext` and `NodeContext::execution_context`, since `NodeContext::history()` replaces them. If removal is too much, make the fields private with accessors.
  - **.NET:** keep `IExecutionContext` (it is a cheap seam for tests), and remove `StrataExecutionContext`.
- **Why:** Nothing in the docs, samples or other crates uses them; the only uses are `lib.rs` itself and `strata-core/tests/node_context.rs`. The Rust struct's public fields can never grow, and its doc still cites "CLAUDE.md item 6" (`lib.rs:149-157`).
- **Breaks against 0.9.0 if done now:** yes, for anyone calling them.
- **Can it wait until after 1.0 without a break:** no for removal. Deprecating them is possible later.
- **Confidence:** medium

#### AR-DM-21: .NET data records expose mutable or mixed collection types; the encryption hook as seen from the data model
- **Items:** .NET `Interruption.Checkpoint.Metadata` (`Dictionary<string,string>`, `Checkpoint.cs:184`), `HumanSignal.FieldOverrides` (`Dictionary`), `HumanDecision.Overrides` (`IReadOnlyDictionary<string, JsonElement>`) vs `HumanSignal.Overrides` / `EventSignal.Overrides` (`JsonNode`) · Rust `schema::Checkpoint.frozen_state: Value`, `HumanDecision.overrides`.
- **Kind:** other
- **Recommendation:**
  - **.NET:** type `Checkpoint.Metadata` and `HumanSignal.FieldOverrides` as `IReadOnlyDictionary`, like `ThreadQuery`/`ThreadSummary`. Pick one JSON type for overrides: `JsonNode` everywhere, or `JsonElement` for the read-only `HumanDecision` with that choice documented.
  - **Encryption (NFR-SEC-01):** nothing in this area changes. `frozen_state` stays JSON, and the hook sits at the executor's `to_value`/`SerializeToNode` call sites (about 12 in `checkpoint.rs`, 10 in `CompiledGraph.*.cs`), as AR-ST-15 says.
    - **Overrides:** a resume's overrides are merged into `frozen_state` before it is deserialized, so the hook must decrypt, merge and re-encrypt.
    - **New fields:** if the design records a key id, that is a new `Checkpoint` field, which is one more reason for AR-DM-1.
- **Why:** A mutable `Dictionary` on a record that stores hand back lets callers change a stored checkpoint's metadata in place. Changing the type after 1.0 is a break.
- **Breaks against 0.9.0 if done now:** yes, for code that mutates or passes `Dictionary` there.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** medium

---

## Storage (AR-ST)

**Looked at:** about 990 public items. That is `datalium-strata-memory` (~490 items counted at every path: 15 modules, 22 types, ~60 constants, ~330 fns) and `Datalium.Strata.Storage` (50 types, 453 members).
**Findings:** 15 (1 wire, 6 leak, 1 dependency-type, 3 naming/parity, 1 exhaustiveness, 1 extension-point, 1 obsolete, 1 other).
**Need a maintainer decision:** 5 (below). The other findings have a technical answer.

Paths: Rust files are under `rust/strata-memory/src/`, .NET files under `dotnet/src/Datalium.Strata.Storage/`.

### Wire

#### AR-ST-1: The SQLite history store has a different layout in each engine
- **Items:** Rust `datalium_strata_memory::history::SqliteHistoryStore` (table `history_records`, roles `"user"`) · .NET `Datalium.Strata.Storage.Memory.EfCoreHistoryStore`, `.HistoryTableDdl`, `HistoryDbContext.HistoryRecords`, `HistoryRecordEntity` (table `"HistoryRecords"`, PascalCase columns, roles `"User"`).
- **Kind:** wire
- **Recommendation:** Fix this before rc.1, in .NET only.
  - **.NET:** the SQLite history store writes Rust's layout: `history_records (session_id, sequence, role, content, timestamp)` with lowercase roles. It can reuse `PostgresHistoryStore.RoleToString`, which already writes that layout. When it opens a file, in one immediate transaction it copies any legacy `"HistoryRecords"` rows into `history_records` with `lower(Role)`, then drops the old table. It reads roles without regard to case.
  - **Both engines:** the SQLite history store records `history` = 1 in `strata_schema_version`, as the Postgres one does.
  - **Shared:** add `schema/fixtures/history-log/sqlite-columns.json`, and a history step in `scenario.json` so the cross-engine test covers SQLite history.
  - **Docs:** delete the exception in `schema/README.md:734` and `design/03-Architecture.md:166`, and the line on the Known limitations page.
- **Why:** Today each engine writes a SQLite history table the other can't read.
  - .NET writes `"HistoryRecords"` (`Memory/EfCoreHistoryStore.cs:24`) and `message.Role.ToString()`, which gives `"User"` (`:79`). It reads with a case-sensitive `Enum.Parse` (`:116`).
  - Rust writes `history_records` and `"user"` (`history.rs:111`, `:149`).
  - SPEC-005 makes `schema/` normative for "the history stores" (`STRATA-SPEC-005.md:57`), and CLAUDE.md's "one wire format" rule has no exception for SQLite.
  - The .NET Postgres and Redis history stores already match Rust, so only one .NET store changes. The data migration is a few lines, because the columns map one to one.
- **Breaks against 0.9.0 if done now:**
  - **Data:** no break for .NET apps, because their files are migrated when opened.
  - **Downgrade:** a 0.9.0 build that opens a migrated file sees empty history.
  - **API:** `HistoryDbContext.HistoryRecords` and `HistoryRecordEntity` map the old table. Hiding them (AR-ST-2) is what lets the layout change.
- **Can it wait until after 1.0 without a break:** In part.
  - **The layout:** could change in a 1.x release as a numbered `history` migration, but only if AR-ST-2 hides the EF types now.
  - **The rule:** shipping 1.0 while saying one wire format, with a known exception, is the product cost.
- **Confidence:** high

### Leak

#### AR-ST-2: The .NET SQLite stores expose EF Core, and their names and namespace don't match the rest
- **Items:**
  - .NET `Datalium.Strata.Storage.Memory`: `EfCoreCheckpointStore` (its ctor `(CheckpointDbContext, SqliteConnection?, TimeProvider?, SqliteStoreOptions?)`, `CreateInMemory`, `OpenReadOnlyAsync`), `EfCoreHistoryStore` (its ctor `(HistoryDbContext, SqliteConnection?)`, `CreateInMemory`), `CheckpointDbContext`, `CheckpointRecordEntity`, `HistoryDbContext`, `HistoryRecordEntity`, `SqliteStoreOptions`, `InMemoryHistoryStore`.
  - Rust `checkpoint::SqliteCheckpointStore::{open, open_with, open_in_memory, open_in_memory_with, open_read_only}`, `history::SqliteHistoryStore::{open, open_in_memory}`.
- **Kind:** leak
- **Recommendation:**
  - **.NET:**
    - Rename the stores to `SqliteCheckpointStore` and `SqliteHistoryStore`, in `Datalium.Strata.Storage.Sqlite`, next to `SqliteMemoryStore`. Move `SqliteStoreOptions` there too.
    - Give each store the shape `SqliteMemoryStore` already has: `static Task<…> OpenAsync(string path, SqliteStoreOptions? options = null, CancellationToken ct = default)`, `CreateInMemory(options)`, and, for checkpoints, `OpenReadOnlyAsync`.
    - Move the clock into `SqliteStoreOptions.TimeProvider`, as the Postgres and Redis options have it.
    - Make the two `DbContext`s, the two entities and the `DbContext` constructors `internal`. Whether to keep EF Core under the hood then becomes an internal choice.
    - Move `InMemoryHistoryStore` to `Datalium.Strata.Storage`, where `InMemoryCheckpointStore` is.
  - **Rust:** keep.
- **Why:**
  - **No path-based way in:** .NET has no way to open a SQLite checkpoint or history file by path. Every docs sample builds EF Core options by hand (`examples/docs-snippets/dotnet/Guides/Persistence/ChooseAStore.cs:47-52`, and the same in `PauseForApproval.cs:88` and `TypedHumanSignals.cs:97`). That ties every .NET SQLite user to EF Core's `DbContextOptionsBuilder` and to `Microsoft.Data.Sqlite.SqliteConnection`.
  - **EF Core does no real work:** the store mostly runs raw SQL through `_db.Database` (`Memory/EfCoreCheckpointStore.cs:273-373`, `:546`, `:1117`).
  - **Misleading namespace:** `Storage.Memory` holds SQLite stores, while the engine's memory namespace `Datalium.Strata.Memory` means something else.
  - **Hosting already uses the right name:** it calls these `AddSqliteCheckpoints` and `AddSqliteHistory` (`Datalium.Strata.Hosting/StrataStoreExtensions.cs:43`, `:134`). Rust calls them `SqliteCheckpointStore` and `SqliteHistoryStore`.
- **Breaks against 0.9.0 if done now:**
  - Yes, for every .NET SQLite user: the type names, the namespace and the `DbContext` constructor all change.
  - `OpenReadOnlyAsync` is new since 0.9.0, so moving it breaks nothing.
  - C# can't forward a type across namespaces. Old-name `[Obsolete]` wrapper classes could soften the break, but they would cost a second set of types forever.
- **Can it wait until after 1.0 without a break:** No.
- **Confidence:** high

#### AR-ST-3: SQL DDL, Lua scripts and schema-version constants are public
- **Items:**
  - **.NET:**
    - `EfCoreCheckpointStore.{CheckpointLogDdl, CheckpointThreadsDdl, CheckpointThreadsBackfill, CheckpointLeasesDdl, CheckpointBlobsDdl}`
    - `EfCoreHistoryStore.HistoryTableDdl`
    - `PostgresCheckpointStore.{CheckpointLogDdl, CheckpointLogMigration, CheckpointThreadsDdl, CheckpointThreadsMigration, CheckpointThreadsBackfill, CheckpointLeasesDdl, CheckpointBlobsDdl}`
    - `PostgresHistoryStore.HistoryLogDdl`
    - `RedisCheckpointStore.{SaveScript, SaveIfLatestScript, SaveUnderLeaseScript, AcquireLeaseScript, RenewLeaseScript, ReleaseLeaseScript, GetLeaseScript, IndexScript, PurgeScript, CandidatesScript}`
    - `RedisMemoryStore.{UpsertScript, DeleteScript}`
    - `StoreSchemaVersions.*` (`Checkpoints`, `CheckpointsVersion`, `History`, `HistoryVersion`, `Memory`, `MemoryVersion`, `SqliteDdl`, `PostgresDdl`, `Table`, `Behind`, `Newer`)
  - **Rust:**
    - `checkpoint::{CHECKPOINT_LOG_DDL, CHECKPOINT_THREADS_DDL, CHECKPOINT_THREADS_BACKFILL, CHECKPOINT_LEASES_DDL, CHECKPOINT_BLOBS_DDL}`
    - `postgres_store::POSTGRES_*` (8 constants)
    - `redis_store::{*_SCRIPT (10), NO_WRITES_FLAG}`
    - `redis_memory::{UPSERT_SCRIPT, DELETE_SCRIPT, QUERY_ENGINE_MISSING, MAX_CANDIDATES}`
    - `sqlite_memory::MEMORY_SETTINGS_DDL`
    - `deltas::{DELTA_CHECKPOINT_SCHEMA_VERSION, OFFLOAD_CHECKPOINT_SCHEMA_VERSION}`
    - the whole `schema_versions` module (9 constants, `behind`, `newer`)
- **Kind:** leak
- **Recommendation:**
  - **.NET:** make all of them `internal`. The test project already has `InternalsVisibleTo` (`Datalium.Strata.Storage.csproj:30`).
  - **Rust:** make them `pub(crate)`. Give the integration tests and the CLI tests what they use behind a non-default `test-hooks` feature (AR-ST-7). They use `CHECKPOINT_LOG_DDL`, `CHECKPOINT_THREADS_DDL`, `POSTGRES_CHECKPOINT_LOG_DDL` and `schema_versions::{CHECKPOINTS, CHECKPOINTS_VERSION, HISTORY_VERSION, TABLE}`.
  - **Keep public:** `redis_store::DEFAULT_PREFIX` / `RedisConnection.DefaultPrefix`, `postgres_store::DEFAULT_POOL_SIZE` (used by `strata-host/src/settings.rs:229`), `MAX_HNSW_DIMENSIONS` / `MemoryIndex.MaxHnswDimensions`, and the `DEFAULT_TABLE` constants.
- **Why:**
  - **The contract is elsewhere:** the layout is defined by `schema/README.md`, its fixtures and SPEC-005, not by these strings. Each one is a migration or script whose text must be free to change in 1.x.
  - **.NET inlines constants:** in .NET, `public const` is compiled into the caller. A consumer built against 1.0 keeps `CheckpointsVersion = 2` (`StoreRetry.cs:284`) and the 1.0 DDL after the package is upgraded, so exposing them invites silently stale copies.
  - **No outside users:** nothing outside the stores and their tests uses them, in either engine, the CLI or `examples/`.
  - **No deploy-time need:** an operator who runs migrations at deploy time already has `MigrateAsync` / `migrate` with `AutoMigrate` off.
- **Breaks against 0.9.0 if done now:** Yes. All of them were public in 0.9.0 (`git grep v0.9.0`). Only code that copied the SQL or the scripts is affected.
- **Can it wait until after 1.0 without a break:** No.
- **Confidence:** high, but see Decision 5 if Strata Desktop or another repo reads them.

#### AR-ST-4: The `Storage.Schema` record types duplicate the engine's types and only tests use them
- **Items:**
  - .NET `Datalium.Strata.Storage.Schema.{Checkpoint, CheckpointStatus, Decision, Wait, HistoryRecord, MessageRole}`
  - Rust `datalium_strata_memory::schema::{HistoryRecord, MessageRole, SCHEMA_VERSION}`
  - Related: `Schema.Identity` and the `Graph*Definition` records are unsealed `record`s.
- **Kind:** leak
- **Recommendation:**
  - **.NET:** make `Checkpoint`, `CheckpointStatus`, `Decision`, `Wait`, `HistoryRecord` and `MessageRole` `internal`; they stay as fixture-round-trip DTOs for the tests. Keep `Identity` public, because `GraphDefinition.Identity` uses it. Seal every record that stays public (`GraphDefinition`, `GraphNodeDefinition`, `GraphEdgeDefinition`, `GraphBranchDefinition`, `GraphJoinDefinition`, `GraphWaitDefinition`, `GraphInterruptDefinition`, `Identity`).
  - **Rust:** make `mod schema` private, or `#[cfg(test)]`.
  - **Result:** `MessageRole` and `Checkpoint`/`CheckpointStatus` are each defined once per engine, in the engine (`datalium_strata::history::MessageRole`, `Datalium.Strata.Memory.MessageRole`, `Datalium.Strata.Interruption.Checkpoint`).
- **Why:**
  - **Nothing in `src/` uses them.** Grepping `dotnet/src` finds the Schema checkpoint, history and role types only in doc comments (`Datalium.Strata/Interruption/Checkpoint.cs:164`, `Datalium.Strata/Memory/MessageRole.cs:5`). Grepping `rust/` finds `HistoryRecord` only in its own test (`schema.rs:43`).
  - **The stores don't use them.** They read and write `Interruption.Checkpoint` and `ChatMessage`.
  - **They break exhaustive `switch`es.** Two public `CheckpointStatus` and `MessageRole` enums with the same members invite the wrong `using`, and a new status would have to be added to both.
  - **Users can subclass them.** The unsealed records let users derive from wire DTOs, which then can't gain members safely.
- **Breaks against 0.9.0 if done now:** Yes, for code that uses those types. Only the shared fixtures do, in tests.
- **Can it wait until after 1.0 without a break:** No.
- **Confidence:** high

#### AR-ST-5: .NET's graph definition lives in the storage package, but Rust's is in the engine
- **Items:** .NET `Datalium.Strata.Storage.Schema.{GraphDefinition, GraphNodeDefinition, GraphEdgeDefinition, GraphBranchDefinition, GraphJoinDefinition, GraphWaitDefinition, GraphInterruptDefinition, Identity, GraphDefinitionExport}` · Rust `datalium_strata::schema::GraphDefinition` (core crate).
- **Kind:** parity
- **Recommendation:**
  - **.NET:** move these types into the engine assembly `Datalium.Strata`, in `Datalium.Strata.Schema` or `Datalium.Strata.Graph`, so that exporting a graph needs no storage package. The `GraphDefinitionExport.ToDefinition`/`ToTopology` extensions move with them.
  - **Rust:** keep.
- **Why:**
  - **No storage is involved:** `ToDefinition(this StateGraph<TState>)` and `ToDefinition(this CompiledGraph<TState>)` (`Schema/GraphDefinitionExport.cs`) export a graph. Users reach them from the docs (`examples/docs-snippets/dotnet/Guides/Graphs/Subgraphs.cs:6`).
  - **Rust puts the same type in core,** and `schema/README.md:1003-1010` explains the split only as history.
  - **The engine already carries its own copy,** `GraphTopology` (`Datalium.Strata/Graph/GraphTopology.cs:8`).
- **Breaks against 0.9.0 if done now:** Yes, for `using Datalium.Strata.Storage.Schema` with graph definitions. A type forward can't change a namespace.
- **Can it wait until after 1.0 without a break:** No. Leaving it is harmless, only odd. See Decision 4.
- **Confidence:** medium

#### AR-ST-6: Rust reaches each item at two paths, and the crate root re-exports only some of them
- **Items:**
  - **The 14 `pub mod`s of `datalium_strata_memory`:** `checkpoint`, `deltas`, `group_commit`, `history`, `memory`, `offload`, `postgres_memory`, `postgres_store`, `redis_memory`, `redis_store`, `retry`, `schema`, `schema_versions`, `sqlite_memory`.
  - **Re-exported at the root:** the options types, the memory stores, `BlobStore`, `Offload`, `StoreRetry`, `MemoryIndex` and `Clock` (`lib.rs:18-29`).
  - **Not re-exported:** `InMemoryCheckpointStore`, `SqliteCheckpointStore`, `Postgres*Store`, `Redis*Store` and both history stores.
- **Kind:** naming
- **Recommendation (Rust):** choose one canonical path per item now. Recommended: **flat at the crate root**.
  - **Re-export at the root:** every store, options type, trait and kept constant, as `datalium_strata_memory::SqliteCheckpointStore`, `::PostgresHistoryStore`, `::DEFAULT_REDIS_PREFIX` and so on.
  - **Make the modules private.**
  - **Metric-name constants:** keep them, because they are the dashboard contract and .NET emits the same names (`StoreRetry.cs:164-176`). Move them to one public `metrics` module. Today they sit in `group_commit` (including the checkpoint-size and blob metrics, which aren't about group commit), in `retry` and in `memory`.
  - **Fallback:** if the maintainer prefers modules, name them by backend (`sqlite`, `postgres`, `redis`, `in_memory`) to mirror .NET's `Storage.Sqlite`, `Storage.Postgres` and `Storage.Redis`, and drop the root duplicates.
- **Why:**
  - **The current module names hide the backend:** `checkpoint` holds both the SQLite and the in-memory checkpoint stores, `history` holds both SQLite and in-memory, `memory` holds an index enum plus metrics, and `postgres_store` sits beside `postgres_memory`.
  - **Users get two path styles at once:** the docs import `datalium_strata_memory::checkpoint::SqliteCheckpointStore` next to `datalium_strata_memory::SqliteStoreOptions`.
  - **Every duplicate path is API forever.** parity.md lists 18 such duplicates in this crate.
- **Breaks against 0.9.0 if done now:** Yes, for every module-path import. Updating the CLI (`cli/src/store.rs:28-31`), `strata-host/src/settings.rs:18-26`, the benches and the docs snippets is mechanical.
- **Can it wait until after 1.0 without a break:** No. One more re-export can be added later, but a path can't be removed. See Decision 3.
- **Confidence:** medium. The direction is clear; the break volume is a product call.

#### AR-ST-7: Rust test hooks are `#[doc(hidden)] pub`, and one of them bypasses read-only mode
- **Items:**
  - `SqliteCheckpointStore::{execute_unguarded, group_commits, writes_deltas, offloads, open_with_steps}`
  - `SqliteStoreOptions::with_fault`, `PostgresStoreOptions::{with_fault, with_later_steps}`, `RedisStoreOptions::with_fault`
  - `PostgresCheckpointStore::{execute_unguarded, group_commits}`
  - `postgres_store::{POSTGRES_THREAD_LISTING_FROM, POSTGRES_HELD_BY_LIVE_LEASE}`
  - `retry::FaultHook`
  - `schema_versions::SchemaStep`, which has public fields
- **Kind:** leak
- **Recommendation (Rust):** put them behind a non-default Cargo feature, for example `test-hooks` (`#[cfg(any(test, feature = "test-hooks"))]`). Enable it for the crate's own integration tests with a dev-dependency on itself, and for `cli/tests`. In .NET the equivalents are `internal` with `InternalsVisibleTo` already (the internal `SqliteStoreOptions.Fault`, for example).
- **Why:** `execute_unguarded` runs arbitrary SQL "past every check of the store's" (`checkpoint.rs:700-704`). On a store opened read-only, it can switch `PRAGMA query_only` off. Hidden doesn't mean unreachable, and a crate of public test seams makes 1.x refactors look like breaks to `cargo-semver-checks` users.
- **Breaks against 0.9.0 if done now:** No. Doc-hidden items fall outside the semver promise by convention, and `cargo-semver-checks` ignores them.
- **Can it wait until after 1.0 without a break:** Yes. It is still best done in this window.
- **Confidence:** high

#### AR-ST-8: Rust exposes helper functions that .NET keeps internal
- **Items:** Rust `postgres_store::connect(&str) -> Result<tokio_postgres::Client, String>`, `postgres_store::config_from_url(&str) -> Result<tokio_postgres::Config, String>`, `postgres_store::is_transient_sqlstate`, `redis_store::is_transient_reply` · .NET: the equivalents (`PostgresFaults`, the Redis fault check in `RedisConnection.cs:53`) are internal.
- **Kind:** leak
- **Recommendation (Rust):** make all four `pub(crate)`. `strata-bench` is the only outside user of `connect` (`strata-bench/src/main.rs:456`); it can parse the URL itself or use the feature from AR-ST-7.
  - **.NET:** keep `PostgresConnection.ToConnectionString` and `RedisConnection.{Connect, ConnectAsync, ToConfigurationOptions}`. Docs use them (`LongTermMemory.cs:69`, `:141`), and they are the documented way to share one URL across engines.
- **Why:**
  - **`connect` is hard-wired to plain TCP.** It always connects with `NoTls` (`postgres_store.rs:536-552`), so once STR-158 adds TLS it becomes a trap: a public helper that silently skips the store's TLS option.
  - **Two of them expose third-party types:** `tokio_postgres::Config` and `Client`, with `String` errors.
  - **The transient classifiers are retry internals,** and .NET doesn't expose its own.
- **Breaks against 0.9.0 if done now:** Yes. All four were public in 0.9.0.
- **Can it wait until after 1.0 without a break:** No.
- **Confidence:** medium-high

### Dependency types

#### AR-ST-9: Third-party types in store signatures
- **Items and verdicts:**

| Engine | Type | Where | Verdict |
|---|---|---|---|
| Rust | `tokio_postgres::Client` (0.7) | `PostgresCheckpointStore::{from_client, from_client_with}`, `PostgresHistoryStore::{from_client, from_client_with}`, `PostgresMemoryStore::from_client` | **Keep.** It is the point: until STR-158 it is the only way to get TLS or custom settings. |
| Rust | `deadpool_postgres::Pool` (0.14) | `PostgresMemoryStore::from_pool` only (`postgres_memory.rs:343`) | **Deprecate now, remove at 2.0**, or make it `pub(crate)` now. It is a pre-1.0 crate with frequent breaking minors, on one store of three. If shared pools matter, add a Strata-owned way later. |
| Rust | `tokio_postgres::Config` | `config_from_url` | **Hide** (AR-ST-8). |
| Rust | `chrono::DateTime<Utc>` | `Clock` alias, `purge` (core trait) | Keep. This is the core's decision (`datalium_strata::memory::MemoryClock` is the same alias, see AR-ST-11). |
| Rust | redis, rusqlite, sqlite-vec | none in signatures | Good. Keep it that way. |
| .NET | `NpgsqlDataSource` | ctors of the three Postgres stores | **Keep.** It is the TLS and search-path route (`Postgres/PostgresCheckpointStore.cs:222`). |
| .NET | `IDatabase`, `IConnectionMultiplexer`, `ConnectionMultiplexer`, `ConfigurationOptions` | Redis store ctors, `RedisConnection` | **Keep.** Sharing a multiplexer is the point, and StackExchange.Redis 2.x has been stable for years. |
| .NET | `DbContext`, `DbContextOptions<T>`, `DbSet<T>`, `ModelBuilder`, `Microsoft.Data.Sqlite.SqliteConnection` | the SQLite stores | **Hide** (AR-ST-2). |

- **Kind:** dependency-type
- **Recommendation (STR-158, TLS):**
  - **Parameter type:** the Rust options are builders with private fields, so `with_tls` can be added later without a break. Make its parameter a Strata-owned type, such as a `StoreTls` with a mode, a CA path and an optional client cert and key, not `rustls::ClientConfig` or `native_tls::TlsConnector`. Otherwise each TLS crate's major version becomes Strata's.
  - **Memory stores too:** add it to `PostgresMemoryOptions` and `RedisMemoryOptions` as well. They are separate types and would otherwise be left plain-TCP; `PostgresMemoryStore::connect` connects with `NoTls` too.
  - **.NET:** needs no new option for Postgres (connection string `SSL Mode`, or the data source). `RedisConnection.ToConfigurationOptions` doesn't accept `rediss://` (it only matches `redis://`, `Redis/RedisConnection.cs:110`), so fix that alongside STR-158.
- **Why:** See the table.
- **Breaks against 0.9.0 if done now:** Only `from_pool` (deprecating it doesn't break).
- **Can it wait until after 1.0 without a break:** Yes for `from_pool` (deprecate) and for `with_tls`.
- **Confidence:** medium

### Naming and parity

#### AR-ST-10: Store construction names differ inside each engine and between the engines
- **Items:** how each store is opened today:

| Store | Rust | .NET |
|---|---|---|
| SQLite checkpoints | `open`, `open_with`, `open_in_memory`, `open_in_memory_with`, `open_read_only` | ctor(`DbContext`…), `CreateInMemory`, `OpenReadOnlyAsync` (no path open) |
| SQLite history | `open`, `open_in_memory` | ctor(`DbContext`…), `CreateInMemory` |
| SQLite memory | `open(path, o)`, `open_in_memory(o)` | ctor, `OpenAsync`, `CreateInMemory` |
| Postgres checkpoints | `connect`, `connect_with`, `from_client`, `from_client_with`, `connect_read_only` | ctor(cs), ctor(`NpgsqlDataSource`, o, **bool**), `OpenAsync`, `OpenReadOnlyAsync` |
| Postgres history | `connect`, `connect_with`, `from_client`, `from_client_with` | ctor, ctor, `OpenAsync` |
| Postgres memory | `connect(url, o)`, `from_client`, `from_pool` | ctor, ctor, `OpenAsync` |
| Redis checkpoints | `connect`, `connect_with_prefix`, `connect_with`, `connect_read_only` | ctor(`IDatabase`, prefix), ctor(`IDatabase`, o), `Connect(url, prefix)` (sync), `ConnectAsync(url, o)` (**no CT**), `ConnectReadOnlyAsync(url, o, ct)` |
| Redis history | `connect`, `connect_with_prefix`, `connect_with` | ctor, ctor, `Connect` (sync), `ConnectAsync` (no CT) |
| Redis memory | `connect(url, o)` | ctor(multiplexer), ctor(`IDatabase`), `ConnectAsync(url, o, ct)` |

- **Kind:** naming
- **Recommendation:** use one rule: **files `Open`, servers `Connect`**, as Rust already does.
  - **.NET Postgres:** add `ConnectAsync` to the three Postgres stores and mark `OpenAsync` `[Obsolete]`, forwarding to it. Rename `PostgresCheckpointStore.OpenReadOnlyAsync` to `ConnectReadOnlyAsync` now; it is new since 0.9.0, so this is free.
  - **.NET SQLite:** `OpenAsync`, `OpenReadOnlyAsync` and `CreateInMemory`, per AR-ST-2.
  - **.NET Redis:**
    - Add `ConnectAsync(string url, RedisStoreOptions? options, CancellationToken ct)` overloads for the checkpoint and history stores (`Redis/RedisCheckpointStore.cs:506`, `Redis/RedisHistoryStore.cs:58`).
    - Mark the sync `Connect(url, prefix)` methods `[Obsolete]`; they block a thread on network I/O, and Rust has no equivalent.
    - Mark the `(IDatabase, string prefix)` ctors `[Obsolete]`; the `(IDatabase, RedisStoreOptions)` ones cover them.
  - **Rust:** mark `RedisCheckpointStore::connect_with_prefix` and `RedisHistoryStore::connect_with_prefix` `#[deprecated]` in favour of `connect_with(url, RedisStoreOptions::new().with_prefix(p))`.
  - **Keep:**
    - The Rust `_with` pairs are idiomatic.
    - The .NET lazy `(string)` ctors coexist with the eager `ConnectAsync`, which is documented.
    - The `bool ownsDataSource` parameter is defaulted, and ownership is a fact about the argument.
- **Why:**
  - **.NET has no rule today:** it says `OpenAsync` for Postgres and SQLite memory but `ConnectAsync` for Redis, and its SQLite checkpoint store can't be opened at all without EF Core.
  - **Adding a `CancellationToken` later would break binaries.** Every other async factory takes one.
- **Breaks against 0.9.0 if done now:** No, if done as additions plus `[Obsolete]`/`#[deprecated]`. The `OpenReadOnlyAsync` rename is new API.
- **Can it wait until after 1.0 without a break:** Mostly yes, except `OpenReadOnlyAsync`, which ships in rc.1 under its name.
- **Confidence:** high

#### AR-ST-11: The shared storage types have different names in each engine
- **Items:**

| Concept | Rust (now) | .NET (now) | Proposed (both) |
|---|---|---|---|
| delta options | `Deltas` | `DeltaOptions` | `DeltaOptions` |
| group commit options | `GroupCommit` | `GroupCommitOptions` | `GroupCommitOptions` |
| offload options | `Offload` | `OffloadOptions` | `OffloadOptions` |
| store retry | `StoreRetry` | `StoreRetryPolicy` | `StoreRetryPolicy` |
| blob store port | `BlobStore` | `ICheckpointBlobStore` | `CheckpointBlobStore` / `ICheckpointBlobStore` |
| blob stores | `FileSystemBlobStore`, `InMemoryBlobStore` | `FileSystemCheckpointBlobStore`, `InMemoryCheckpointBlobStore` | the .NET names |
| clock | `datalium_strata_memory::Clock` | `TimeProvider` | one alias, defined in core (`datalium_strata::memory::MemoryClock` is the same type) |
| HNSW limit | `postgres_memory::MAX_HNSW_DIMENSIONS` | `MemoryIndex.MaxHnswDimensions` | Rust: an associated const `MemoryIndex::MAX_HNSW_DIMENSIONS` |

- **Kind:** parity
- **Recommendation:**
  - **Rust renames:** rename the Rust side, because Rust can do it without a break. Add the new name and keep the old one as `#[deprecated] pub type Deltas = DeltaOptions;` (deprecation works on type aliases). For the trait, keep the old name with `pub use CheckpointBlobStore as BlobStore` (doc-hidden).
  - **Clock:** make `datalium_strata_memory::Clock` a re-export of the core alias, not a second definition.
  - **Rust options getters:** a minor gap to fill in the same pass. Add `retry()`, `auto_migrate()`, `prefix()`, `finished_thread_ttl()` and `pool_size()` where they are missing on `PostgresStoreOptions`, `RedisStoreOptions` and `PostgresMemoryOptions`. These are additive.
- **Why:** CLAUDE.md requires the same names wherever the language allows, and nothing in either language forces these differences. The hosting layer adds a third spelling (Rust `DeltaSettings` and .NET `StoreDeltaOptions`; that is the hosting reviewer's area).
- **Breaks against 0.9.0 if done now:** No, with the deprecated aliases. Code that calls the old names gets warnings.
- **Can it wait until after 1.0 without a break:** Yes, because the aliases make it additive. Doing it now means 1.0's docs show one name.
- **Confidence:** medium

### Exhaustiveness

#### AR-ST-12: `MemoryIndex` can gain index kinds, and Rust doesn't validate its parameters
- **Items:** Rust `datalium_strata_memory::MemoryIndex::{None, Hnsw { m, ef_construction }}`, `MemoryIndex::hnsw()` · .NET `Datalium.Strata.Storage.MemoryIndex` (abstract record, private ctor, `None`, `Hnsw(m, efConstruction)`).
- **Kind:** exhaustiveness
- **Recommendation:**
  - **Rust:** mark the enum and the `Hnsw` variant `#[non_exhaustive]`. Add a validating `MemoryIndex::hnsw_with(m: u32, ef_construction: u32) -> Result<Self, MemoryStoreError>` with .NET's bounds: m from 2 to 100, and ef_construction from 2·m to 1000 (`MemoryIndex.cs`).
  - **.NET:** keep. The private ctor already closes the hierarchy, so a new case can be added; a `switch` over it already needs a discard.
- **Why:**
  - **More kinds are coming:** pgvector has `ivfflat`, and Redis has `FLAT` and newer kinds, so the enum will plausibly grow.
  - **The variant can gain a field:** `ef_search` is a likely one.
  - **Rust doesn't validate:** a user builds `Hnsw { m: 1, .. }` directly, Rust never checks it, and pgvector fails at DDL time. .NET rejects it up front (parity of behaviour). The only Rust check is the dimension limit (`postgres_memory.rs:176`).
- **Breaks against 0.9.0 if done now:** Yes, for Rust code that builds `MemoryIndex::Hnsw { … }` literally or matches the enum without a `_` arm. `hnsw()` keeps working.
- **Can it wait until after 1.0 without a break:** No.
- **Confidence:** high

**Verdicts on the known-list enums in this area:**

| Enum | Verdict | Reason |
|---|---|---|
| Rust `MemoryIndex` | **non-exhaustive** (overturns "likely closed") | AR-ST-12 |
| Rust `datalium_strata_memory::schema::MessageRole` | **hide** (module private) | a duplicate, used only by its own test (AR-ST-4). The core's `history::MessageRole` is the core reviewer's: system, user, assistant and tool look closed, but a `developer` role is plausible. |
| .NET `Storage.Schema.MessageRole`, `Storage.Schema.CheckpointStatus` | **internal** | duplicates (AR-ST-4) |
| .NET `Storage.MemoryIndex` | keep | closed hierarchy with a private ctor |

No other public enums exist in `datalium-strata-memory`. Every options struct and store struct has private fields, which meets the STR-130 constraint. The only Rust struct with public fields in this crate is `schema::HistoryRecord` (and the doc-hidden `SchemaStep`), both covered above.

### Extension points

#### AR-ST-13: The blob store port is meant for users to implement, and only Rust can check a custom one
- **Items:** Rust trait `BlobStore::{put, get, delete_thread, check_readable (default)}` · .NET `ICheckpointBlobStore::{PutAsync, GetAsync, DeleteThreadAsync}`.
- **Kind:** extension-point
- **Recommendation:**
  - **Both:** keep the port open. It is meant for user implementations (S3, Azure Blob). Every future method gets a default: a Rust default method, a C# default interface member.
  - **.NET:** add a default member `ValueTask CheckReadableAsync(CancellationToken ct = default) => ValueTask.CompletedTask`, and call it from `ReadOnlyStores.CheckBlobs`. Today that only type-tests `FileSystemCheckpointBlobStore` (`ReadOnlyStores.cs:81`), so a custom .NET blob store can't fail a read-only open early the way it can in Rust.
  - **Stores:** the stores themselves are `sealed` (.NET) and structs (Rust), so 1.x can add members to them. Keep.
- **Why:** Behaviour parity for a feature that is new since 0.9.0 (read-only open).
- **Breaks against 0.9.0 if done now:** No.
- **Can it wait until after 1.0 without a break:** Yes.
- **Confidence:** high

### Obsolete

#### AR-ST-14: Overloads that only take a key prefix are superseded
- **Items:** Rust `RedisCheckpointStore::connect_with_prefix`, `RedisHistoryStore::connect_with_prefix` (`redis_store.rs:665`, `:1923`) · .NET `RedisCheckpointStore(IDatabase, string prefix)`, `RedisHistoryStore(IDatabase, string prefix)`, `RedisCheckpointStore.Connect(string, string prefix)`, `RedisHistoryStore.Connect(string, string prefix)`.
- **Kind:** obsolete
- **Recommendation:** mark them `#[deprecated]` / `[Obsolete]` before rc.1, pointing to the options overloads. Remove them at 2.0. These are the same items as in AR-ST-10; they are listed separately so the CHANGELOG can carry one "Deprecated" line.
- **Why:** They predate `RedisStoreOptions`. Each new option, such as TLS, would otherwise invite a `connect_with_prefix_and_*`.
- **Breaks against 0.9.0 if done now:** No.
- **Can it wait until after 1.0 without a break:** Yes. Deprecating in 1.0 is cleaner for the docs.
- **Confidence:** high

### Other

#### AR-ST-15: Where field-level encryption would hook in, and how it affects the stores
- **Items:** the store write path: Rust `deltas.rs` (`CheckpointWriter`), .NET `DeltaCheckpoints.cs` and `ValueOffload.cs`, and every store's `save`.
- **Kind:** other
- **Recommendation:**
  - **No store option:** don't add an encryption or serializer option to the store options. The state reaches every store as JSON already (`schema::Checkpoint.frozen_state`, or `JsonNode` in .NET). The hook belongs where the core turns state into JSON (`serde_json::to_value`, `JsonSerializer.SerializeToNode`), as a state-serializer option on `CompileOptions`/`RunConfig`; that is the core reviewer's area.
  - **Document the cost** in design/41 when the hook is designed. Deltas compare top-level values with the previous row, and offload addresses each value by its SHA-256:
    - a field encrypted with a random nonce looks changed on every save, so deltas never skip it;
    - it never dedups in offload;
    - deterministic encryption would leak equality through the blob hash.
- **Why:** Keeps the stores codec-agnostic and the options types unchanged.
- **Breaks against 0.9.0 if done now:** No.
- **Can it wait until after 1.0 without a break:** Yes, for the stores.
- **Confidence:** medium

---

## AI and MCP (AR-AI)

**Looked at:** 124 top-level public items (Rust `datalium-strata-ai` 54 + its `route::` second paths, `datalium-strata-mcp` 23; .NET `Datalium.Strata.AI` 33 types, `Datalium.Strata.Mcp` 14 types), about 1,000 member lines, plus the source behind them.
**Findings:** 17 (AR-AI-1 to AR-AI-17), and a verdict table for the 8 known-list enums in this area plus 3 related ones.
**Need a decision before rc.1:** 10 must be decided now or never: 1, 2, 3, 4, 5, 8, 10, 11, 13, 15. Four of them (4, 8, 11, 13) touch only MCP, which is unpublished, so they break nobody. The other 7 can wait.

Context that applies throughout:
- **The Rust AI crate and the .NET AI package are unchanged since `v0.9.0`.** `git diff v0.9.0 HEAD -- rust/strata-ai dotnet/src/Datalium.Strata.AI` shows only a csproj version bump. So every change to them breaks against 0.9.0.
- **The MCP API is new since 0.9.0 and not published** (CHANGELOG "Unreleased"; design/36 leaves `datalium-strata-mcp` out of semver-checks until rc.1). Every MCP change below breaks no published user.
- **Field-level encryption hook:** the state-serialization path isn't in this area. One note for whoever designs it: `Memory` / `StrataMemory` write `MemoryEntry.text` / `content` to the memory store without going through the state serializer (`rust/strata-ai/src/memory.rs:114`). If NFR-SEC-01 covers memory records, the option belongs on the memory store options, not here.

### Exhaustiveness

#### Verdicts on the known-list enums in this area

| Enum (Rust, `datalium_strata_ai::`) | Known-list guess | Verdict | Why |
|:--|:--|:--|:--|
| `Content` | candidate | **non-exhaustive**, plus variant-level (AR-AI-1) | Multimodal parts (image, audio, file, URI), refusals, citations and Anthropic server-tool blocks are all plausible in 1.x. `ToolResult { call_id, content: String }` can't carry an MCP image or an `is_error` flag (`types.rs:105`). |
| `ChatUpdate` | candidate | **non-exhaustive**, plus variant-level (AR-AI-1) | It grows with `Content`. `Meta { model, id }` will want `created_at` and the like (`types.rs:340`). |
| `Role` | likely closed | **overturn: non-exhaustive** | OpenAI added a `developer` role, and MEAI's `ChatRole` is an open string struct. The set isn't closed (`types.rs:85`). |
| `ChatErrorKind` | candidate | **non-exhaustive** | It is binary today, matching .NET's `ModelFault.IsTransient` bool. A `Cancelled` kind (lost hedges, `route.rs` cancels losers) or a "fail over but don't retry" kind are plausible, and users match it in `RouteFaultClassifier` (`route.rs:60`). Adding `_` costs little; being wrong costs a 2.0. |
| `ModelHealthState` | likely closed | **overturn: non-exhaustive** | A manual "disabled" or "drained" state for an operator is plausible. Snapshot readers are display code that can take a `_` arm, and `as_str()` exists (`route.rs:107`). |
| `ResponseFormat` | candidate | **non-exhaustive**, plus variant-level on `JsonSchema` (AR-AI-2) | Grammar or regex formats (vLLM, OpenAI CFG) are plausible. OpenAI's `json_schema` also has a `description` the variant can't take (`types.rs:216`). |
| `ToolChoice` | candidate | **non-exhaustive** (AR-AI-2) | OpenAI has `allowed_tools`, and Anthropic has `disable_parallel_tool_use` (`types.rs:199`). |
| `MaxTokensField` | likely closed | **overturn: non-exhaustive** (AR-AI-2) | Users only construct it and only `OpenAiChatClient` matches it, so `#[non_exhaustive]` costs nothing. A third field name (`max_output_tokens`) is plausible (`openai.rs:23`). |
| `ToolFailures` | likely closed | **non-exhaustive** (AR-AI-2) | Construct-only config, so it's free (`agent.rs:28`). |
| `ToolCallResult` (core, re-exported) | candidate | non-exhaustive (core's call) | An outcome enum. |
| `ModelRouteOutcome` (core, re-exported) | candidate | non-exhaustive (core's call) | An outcome enum with seven reasons, and more are plausible. |

.NET: `ModelHealthState`, `ToolFailures` and `McpLogLevel` are C# enums that can gain members appended last. Keep them.

#### AR-AI-1: Make the enums users match non-exhaustive, with variant-level marks and constructors on the struct-like variants
- **Items:** Rust `datalium_strata_ai::{Content, ChatUpdate, Role, ChatErrorKind, ModelHealthState}` (datalium-strata-ai) · .NET — (MEAI's `AIContent` and `ChatRole` are already open).
- **Kind:** exhaustiveness
- **Recommendation:** Rust: `#[non_exhaustive]` on all five enums. On `Content::{ToolCall, ToolResult, Reasoning}` and `ChatUpdate::{Reasoning, ToolCall, Meta}`, also put `#[non_exhaustive]` on each variant, and add constructors, because `ChatClient` implementors build them: `Content::tool_call(id, name, arguments)`, `Content::tool_result(call_id, content)`, `Content::reasoning(text, signature)`, `ChatUpdate::tool_call(index, id, name, arguments)`, `ChatUpdate::meta(model, id)`. Keep `Content::Text` and `ChatUpdate::{Text, Usage, Finish}` as tuple variants. .NET: keep.
- **Why:** Without variant-level marks, `ToolResult` can't later gain `is_error` or structured content (MCP returns both, `rust/strata-mcp/src/result.rs:36`), and `ToolCall` can't gain a provider signature (as with Gemini). Both of those are plausible in 1.x. All of these enums are matched by user code: `ChatClient` implementors, `apply` closures, health dashboards.
- **Breaks against 0.9.0 if done now:** yes. Exhaustive `match` on any of the five needs `_`, and a user's `ChatClient` that writes `Content::ToolCall { id, name, arguments }` must call the constructor.
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** high for `Content` / `ChatUpdate` / `Role`, medium for `ChatErrorKind` / `ModelHealthState`

#### AR-AI-2: Make the enums users only construct non-exhaustive (free)
- **Items:** Rust `datalium_strata_ai::{ResponseFormat, ToolChoice, MaxTokensField, ToolFailures}` · .NET — (MEAI's `ChatResponseFormat` and `ChatToolMode` are classes. `Datalium.Strata.AI.ToolFailures` can append.)
- **Kind:** exhaustiveness
- **Recommendation:** Rust: `#[non_exhaustive]` on all four. Also mark `ResponseFormat::JsonSchema` non-exhaustive, and add `ResponseFormat::json_schema(name, schema)` with `.strict(bool)`, or a 3-argument form, so the variant can gain `description`.
- **Why:** User code builds these and passes them to `ChatRequest::with_*` / `AgentOptions::with_tool_failures`. Only Strata's clients match them (`openai.rs`, `anthropic.rs`), so the mark costs users nothing except for a literal `ResponseFormat::JsonSchema { .. }`.
- **Breaks against 0.9.0 if done now:** yes, but only for code that builds `ResponseFormat::JsonSchema { … }` literally or matches these enums exhaustively, such as a custom `ChatClient`.
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** medium-high

#### AR-AI-3: Make the all-public AI structs non-exhaustive, and give `ChatResponse` a constructor
- **Items:** Rust `datalium_strata_ai::{ChatResponse, ChatError, Message, ToolDeclaration, AgentResult, AgentToolCall}`, `datalium_strata_ai::route::BreakerOptions`, and, re-exported here though core owns it, `datalium_strata::observability::ModelUsage` · .NET — (positional records can gain init properties).
- **Kind:** exhaustiveness
- **Recommendation:** Rust: `#[non_exhaustive]` on each. Add `ChatResponse::new(message)` with `with_finish_reason` / `with_model` / `with_id` / `with_usage`, and `BreakerOptions::new(failures, open_for)`. `ChatError`, `Message`, `ToolDeclaration` and `ModelUsage` already have constructors. `AgentResult` / `AgentToolCall` are engine-built and need none, or add `AgentResult::new(output)` for tests. Update `examples/docs-snippets/rust/src/guides/ai/model_routes.rs:709`, which builds `ChatResponse { … }` literally, in the same PR.
- **Why:** Each one plausibly grows:
  - `ChatResponse`: `created_at`, a provider `extra` map to mirror `ChatRequest.extra`.
  - `ChatError`: a source or a response body.
  - `Message`: a participant `name`, provider metadata.
  - `ToolDeclaration`: a `strict` flag, an output schema.
  - `AgentResult` / `AgentToolCall`: per-run token totals (the constraint says run results must be able to gain a field), call arguments, durations.
  - `BreakerOptions`: a failure window, a half-open probe count.
  - `ModelUsage` (`rust/strata-core/src/observability.rs:230`, `Copy` with 2 pub fields): cached-input and reasoning tokens. MEAI's `UsageDetails` already has them, and cost accounting under prompt caching needs them.

  `ChatResponse` has no constructor today, so every user `ChatClient` builds it literally.
- **Breaks against 0.9.0 if done now:** yes. Struct literals and exhaustive destructuring of these types stop compiling, most visibly in a user `ChatClient`'s `ChatResponse { … }`.
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** high

#### AR-AI-4: In the MCP error and trace types, mark the struct variants and give `TraceContext` room to grow
- **Items:** Rust `datalium_strata_mcp::McpError::{Http, Protocol, Timeout}`, `datalium_strata_mcp::TraceContext` (datalium-strata-mcp) · .NET `Datalium.Strata.Mcp.McpException` (Datalium.Strata.Mcp)
- **Kind:** exhaustiveness
- **Recommendation:** Rust:
  - Put `#[non_exhaustive]` on the `Http`, `Protocol` and `Timeout` variants. The enum already has it. Users only match `McpError`, so this costs nothing.
  - Consider adding `retry_after: Option<Duration>` to `Http` now (a 429's `Retry-After`).
  - Make `TraceContext` `#[non_exhaustive]`, with `TraceContext::new(traceparent)` and `.with_tracestate(..)`. That leaves room for `baggage`, which the OpenTelemetry MCP conventions also carry in `_meta`.

  .NET: keep `McpException`.
- **Why:** `McpError::Http { status, message }` can't gain the retry hint later without breaking patterns that don't use `..` (`rust/strata-mcp/src/error.rs:28`). `TraceContext` has 2 pub fields, and users build it in their hook (`options.rs:36`).
- **Breaks against 0.9.0 if done now:** no. MCP is new since 0.9.0.
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** medium

### Extension points

#### AR-AI-5: Seal the two extension traits
- **Items:** Rust `datalium_strata_ai::StateGraphAiExt`, `datalium_strata_mcp::McpRegistryExt` · .NET — (extension methods are static).
- **Kind:** extension-point
- **Recommendation:** Rust: use the sealed-trait pattern (a private supertrait) on both, so 1.x can add methods to them, such as `add_agent_node_with`.
- **Why:** Both exist only to put methods on `StateGraph` / `ToolRegistry` (`node.rs:58`, `rust/strata-mcp/src/tool.rs:226`). Nobody should implement them, but anyone can, and a new required method would break that implementor.
- **Breaks against 0.9.0 if done now:** `StateGraphAiExt` technically yes, since cargo-semver-checks reports "trait sealed", but only for someone who implemented it on their own type, which is implausible. `McpRegistryExt` no, since it is new.
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** high

#### AR-AI-6: Keep `ChatClient` / `Embedder` open, and remove the route special case's dependence on the concrete type
- **Items:** Rust `datalium_strata_ai::ChatClient::{stream, as_route}`, `datalium_strata_ai::Embedder` · .NET `Datalium.Strata.AI.StrataChat.GetResponseAsync` (its `client is ModelRoute` test), `Datalium.Strata.AI.IModelFaultClassifier`, `Datalium.Strata.Mcp.McpServer`
- **Kind:** extension-point
- **Recommendation:**
  - **Rust:** keep both traits open. Users implement them, as the docs and tests do. Every method added in 1.x gets a default. Give `stream` a default now or later that wraps `complete` into updates, so a non-streaming client doesn't have to fail `stream` (as the docs sample does, `model_routes.rs:720`). Mark `as_route` `#[doc(hidden)]` and document that a wrapping client must forward it.
  - **.NET:** detect a route with `client.GetService<ModelRoute>()` instead of `client is ModelRoute` (`StrataChat.cs:53`). A route wrapped in MEAI's `UseOpenTelemetry()` / `UseLogging()` is then still observed per attempt. `GetService` already returns the route (`ModelRoute.cs:263`).
  - **.NET:** keep `IModelFaultClassifier`. It is single-method and user-implemented, and a new member needs a default.
  - **.NET:** `McpServer`'s parameterless ctor is `private protected` (good), but the record's synthesized copy ctor is `protected`, so a user record can still derive through `base(original)`. Add a `private protected McpServer(McpServer original)` to close the set.
- **Why:** Wrapping a client is the normal MEAI pattern. Today a wrapped route silently loses per-attempt `ModelCallStarted`/`Completed` and is recorded as one model call. Fixing it later is a behaviour change.
- **Breaks against 0.9.0 if done now:** no. A default method and `doc(hidden)` are additive. The .NET detection change alters only what is observed for wrapped routes.
- **Can it wait until after 1.0 without a break:** yes, but the .NET detection change shifts telemetry for some users, so it's better now
- **Confidence:** high (wrapping), medium (`McpServer` copy ctor)

### Leaked implementation

#### AR-AI-7: Provider `body()` methods are public "for tests"
- **Items:** Rust `datalium_strata_ai::OpenAiChatClient::body`, `AnthropicChatClient::body`, `OpenAiEmbedder::body` (datalium-strata-ai) · .NET —
- **Kind:** leak
- **Recommendation:** Rust: `#[doc(hidden)]` on all three, with a line in design/36 that `#[doc(hidden)]` items are outside the 1.x promise. Removing them now would break 0.9.0. Keep `ANTHROPIC_VERSION`: it is harmless, and changing its value isn't a compile break.
- **Why:** The doc says "public for tests and for anyone checking what goes over the wire" (`openai.rs:161`, `openai_embed.rs:54`). As public API, the exact request body becomes something users can depend on. The only callers are the crate's integration tests (`tests/providers.rs:292,331,512,563,570`).
- **Breaks against 0.9.0 if done now:** no (`doc(hidden)` only)
- **Can it wait until after 1.0 without a break:** yes, but declaring it out of the promise only works if that is done before 1.0
- **Confidence:** medium

#### AR-AI-8: MCP protocol constants, with an array length in the type
- **Items:** Rust `datalium_strata_mcp::LEGACY_VERSIONS: [&str; 4]`, `MODERN_VERSION`, `OPERATION_DURATION` · .NET `Datalium.Strata.Mcp.McpTelemetry.Name` (`McpProtocol` is internal)
- **Kind:** leak
- **Recommendation:**
  - **Rust:** make `LEGACY_VERSIONS` and `MODERN_VERSION` `pub(crate)`, as .NET keeps them. If they stay public, use `&[&str]`: adding a version changes `[&str; 4]` to `[&str; 5]`, which is a break.
  - **Telemetry names, both engines:** expose the same pair: the meter or tracing target name, and the `mcp.client.operation.duration` metric name. Rust has only the metric (`telemetry.rs:18`), and .NET has only the source/meter name (`McpTelemetry.cs:18`).
- **Why:** The version list will change in 1.x as MCP versions come and go (`protocol.rs:16`). `McpClient::protocol_version()` already tells a caller what was negotiated.
- **Breaks against 0.9.0 if done now:** no (MCP unpublished)
- **Can it wait until after 1.0 without a break:** no for `[&str; 4]`, yes for the telemetry constants
- **Confidence:** high

#### AR-AI-9: Route items sit at two paths, and half of them only at `route::`
- **Items:** Rust `datalium_strata_ai::route` (a pub module). `ModelCandidate`, `ModelHealth`, `ModelHealthEntry`, `ModelHealthOptions`, `ModelHealthState`, `ModelRoute`, `ModelRouteResult` and `ModelRouteAttempt`/`ModelRouteOutcome` (which are also in core) are at both the root and `route::`. `BreakerOptions`, `MAX_COOLDOWN`, `Accept`, `Eligible`, `OnRouted` and `RouteFaultClassifier` are only at `route::`. · .NET — (one namespace).
- **Kind:** leak
- **Recommendation:** Rust: re-export the six `route::`-only items at the crate root, which is how every other module of the crate is exposed (`lib.rs:28-38` are all private), and document the root as the canonical path. Keep `pub mod route`, since removing it breaks 0.9.0.
- **Why:** Users have to learn which half lives where. A single canonical path keeps docs and samples consistent.
- **Breaks against 0.9.0 if done now:** no (additive)
- **Can it wait until after 1.0 without a break:** yes
- **Confidence:** high

### Other libraries' types

#### AR-AI-10: Which model abstraction each engine exposes, and what that ties 1.x to
- **Items:** .NET (Datalium.Strata.AI):
  - From `Microsoft.Extensions.AI.Abstractions` 10.11.1: `IChatClient`, `ChatMessage`, `ChatOptions`, `ChatResponse`, `ChatResponseUpdate`, `ChatResponseFormat`, `AITool` (`ToolDeclarations.Tools`), `UsageDetails` (`StrataChat.Usage`), `IEmbeddingGenerator<string, Embedding<float>>`, `GeneratedEmbeddings`, `EmbeddingGenerationOptions`.
  - From `System.ClientModel` 1.17: `ClientResultException` (`RetryAfter.From`).
  - From `System.Net.Http`: `HttpResponseMessage`, `DelegatingHandler`.

  Rust (datalium-strata-ai):
  - Strata's own `ChatClient` and `Embedder` traits.
  - `futures_core::Stream` in `ChatStream`.
  - `serde_json::Value` / `Map`.
  - `tokio::time::Instant` in `ModelHealthState`.
  - `chrono::DateTime<Utc>` in `parse_retry_after`. Core already exposes chrono (35 items).
- **Kind:** dependency-type
- **Recommendation:** Keep everything listed. .NET: state in design/36 that Strata 1.x is built on MEAI.Abstractions 10.x. NuGet resolves it as a minimum version, so an app may run a later MEAI. A MEAI major that breaks binary compatibility would need a Strata 2.0, or a parallel package. Rust: keep. Only `futures_core` is new to this crate, and it is the de facto `Stream`. Note one difference: `ModelHealthState`'s `until` is a monotonic tokio `Instant` in Rust and a wall-clock `DateTimeOffset` in .NET (`ModelHealthEntry.Until`), so a Rust dashboard can't show it as a time.
- **Why:** The .NET design is "any `IChatClient` works unchanged" (`Datalium.Strata.AI.csproj` comment, design/44 line 7). That is the point of the package, and every agent and route type carries MEAI types. Rust deliberately depends on no AI library, so it is tied to nothing third-party beyond tokio 1 and futures-core 0.3. `Microsoft.Extensions.Logging.Abstractions` is referenced but appears in no public signature.
- **Breaks against 0.9.0 if done now:** no (documentation only)
- **Can it wait until after 1.0 without a break:** the decision itself can't. MEAI is baked into the 1.x .NET API.
- **Confidence:** high

#### AR-AI-11: `reqwest::Client` in the MCP HTTP server builder
- **Items:** Rust `datalium_strata_mcp::HttpServer::client(reqwest::Client)` (datalium-strata-mcp) · .NET `Datalium.Strata.Mcp.HttpMcpServer.HttpClient` (BCL, fine)
- **Kind:** dependency-type
- **Recommendation:** Rust: remove `client(reqwest::Client)` before the first publish. Add specific knobs as people ask for them (timeouts, a proxy, extra root certificates), and keep the one the crate builds itself, as `datalium-strata-ai` does: it exposes no reqwest type. If sharing a client is a must, gate it behind a feature named for the version (`reqwest-0_13`), so a later reqwest gets a new feature and method rather than a break.
- **Why:** reqwest is 0.x (0.12 in design/44's dependency list, 0.13 now). As written, Strata 1.x is pinned to reqwest 0.13 for its whole life (`rust/strata-mcp/src/http.rs`, inventory line 48). This is the only reqwest type in either crate's API.
- **Breaks against 0.9.0 if done now:** no (MCP unpublished)
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** high

### Names and parity

#### AR-AI-12: Rust builder names break the crates' `with_` setter / bare getter convention
- **Items:** Rust:
  - `datalium_strata_ai::RecallOptions::{tenant, limit, min_similarity, exclude}`
  - `datalium_strata_ai::ModelRoute::{candidate, on_routed}`
  - `datalium_strata_mcp::McpToolOptions::{prefix, include}`
  - `datalium_strata_mcp::HttpServer::{header, client, access_token}`
  - `datalium_strata_mcp::StdioServer::{shutdown_timeout, inherit_env}`
  - The optional-context parameter: `complete_with(.., ctx: Option<&NodeContext>, ..)` vs `Memory::remember(.., ctx: impl Into<Option<&NodeContext>>)` vs `complete(.., ctx: &NodeContext)`

  · .NET — (init properties)
- **Kind:** naming
- **Recommendation:** Rust:
  - **AI (published):** add `with_tenant`, `with_limit`, `with_min_similarity`, `with_exclude`, `with_candidate` and `with_on_routed`, and `#[deprecated]` the old names.
  - **MCP (unpublished):** rename to `with_prefix`, `with_include`, `with_header`, `with_access_token`, `with_shutdown_timeout` and `with_inherit_env`. `client` goes away with AR-AI-11. Keep `StdioServer::{arg, args, env, env_remove, current_dir}`, which mirror `std::process::Command`.
  - **Optional context:** pick one form, `impl Into<Option<&NodeContext>>`, for new APIs.
- **Why:** Core and the stores use `with_x` for setters and bare `x()` for getters (`RunConfig::with_priority` / `priority`, `SqliteStoreOptions::with_deltas` / `deltas`). `RecallOptions::limit(5)` reads as a getter by that convention (`memory.rs:324-345`), and `with_metadata` in the same type already follows it.
- **Breaks against 0.9.0 if done now:** no (deprecate and add, renames only in MCP)
- **Can it wait until after 1.0 without a break:** yes for AI (the deprecation works any time), no for MCP (renaming is free only now)
- **Confidence:** high

#### AR-AI-13: `McpToolResult` text: the same name means different things
- **Items:** Rust `datalium_strata_mcp::McpToolResult::{text, tool_text}` · .NET `Datalium.Strata.Mcp.McpToolResult.ToText()`
- **Kind:** parity
- **Recommendation:** .NET: rename `ToText()` to `ToToolText()`, which wraps an error as `{"error": …}` as Rust's `tool_text` does, and add `ToText()` without the wrapper, as Rust's `text` does. Or rename both engines to one agreed pair. Also align `McpImplementation.Version`: it is nullable in .NET (`McpTypes.cs:72`) and a `String` in Rust (`options.rs`). Pick one, `Option<String>` being the tolerant choice.
- **Why:** .NET `ToText()` returns the error-wrapped form (`McpResults.cs:33-42`), but Rust's `text()` is the unwrapped one (`result.rs:39`). A user porting code between the engines gets different strings from the "same" call.
- **Breaks against 0.9.0 if done now:** no (MCP unpublished)
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** high

#### AR-AI-14: Cross-engine name map: record it, don't rename
- **Items:**

  | Rust | .NET |
  |:--|:--|
  | `Agent` / `AgentOptions` | `StrataAgent` / `StrataAgentOptions` |
  | `Memory` | `StrataMemory` |
  | `complete` / `complete_with` + `CallOptions` | `StrataChat.GetResponseAsync` + `StrataChatOptions` |
  | `embed` / `embed_with` | `StrataEmbeddings.GenerateAsync` |
  | `ChatError` | `ModelCallException` / `ModelFault` / `ModelRouteException` |
  | `route::BreakerOptions` | `ModelBreaker` |
  | `McpClient::tool_set` + `register_mcp` | `ToolProvider` + `Register` |
  | `OPERATION_DURATION` | `McpTelemetry.Name` |

- **Kind:** naming
- **Recommendation:** Keep these, and add the table to design/44's and design/50's Implementation Status. Most are idioms:
  - `StrataMemory` avoids `System.Memory<T>`.
  - `StrataChat` / `StrataChatOptions` sit beside MEAI's `ChatOptions` / `ChatResponse`.
  - .NET's exceptions match Rust's error values.
  - `ToolProvider` and `tool_set` follow each core's registration model.

  Rename only if the maintainer wants exact parity (see Decisions). Two small parity gaps worth adding, both additive:
  - .NET `ModelRouteResult` has no `CallId`, which Rust has (`route.rs:429`).
  - .NET `ModelCallException` has no `ErrorType`, which `ModelRouteException` and Rust's `ChatError.error_type` have.
- **Why:** Renaming published AI types in either engine breaks 0.9.0 users for little gain. .NET's prefix is partly forced, and the inconsistency is inside .NET itself (`AgentResult` and `AgentTurn` aren't prefixed, `StrataAgent` is).
- **Breaks against 0.9.0 if done now:** no (keep). The two gaps are additive.
- **Can it wait until after 1.0 without a break:** yes
- **Confidence:** medium

#### AR-AI-15: An MCP transport failure is transient by default in .NET, and only by opt-in string matching in Rust
- **Items:** Rust `datalium_strata_mcp::mcp_fault_classifier`, and core's `datalium_strata::StrataError::ToolCallFailed { tool, message }` · .NET the default `ModelFaults.Classify` (IOException / HttpRequestException / TimeoutException → transient)
- **Kind:** parity
- **Recommendation:**
  - **Core (raise with the core reviewer):** make `StrataError::ToolCallFailed` able to say it is transient. Give it a variant-level `#[non_exhaustive]` and add `transient: bool` and `retry_after: Option<Duration>`, or carry a `NodeError`. Then the agent's default classifier can read it.
  - **MCP:** set those fields, and drop `mcp_fault_classifier` before the first publish.
  - **If core can't change:** keep the function, but have it read a private marker rather than the `Display` prefix.
- **Why:** design/50 line 378 records the difference. In .NET an agent retries an MCP 5xx or a lost process by default. In Rust it fails the node fatally unless the user knows to pass `with_fault_classifier(mcp_fault_classifier)`. That function matches the message prefixes `mcp transport error:` and `… timed out after` (`error.rs:116-122`), so rewording an error message in 1.x would silently change retry behaviour.
- **Breaks against 0.9.0 if done now:** the core variant change, yes: patterns on `ToolCallFailed { tool, message }` without `..` break. Dropping the MCP function, no.
- **Can it wait until after 1.0 without a break:** no
- **Confidence:** medium-high

### Builders and options

#### AR-AI-16: Agent and model nodes: one options object in both engines, and the model node's full request template in Rust
- **Items:** Rust `StateGraphAiExt::add_agent_node(name, agent, prompt, apply)`, `datalium_strata_ai::ModelNodeOptions { model, max_tokens, temperature, metadata }` · .NET `AgentNodes.AddAgentNode(…, IReadOnlyDictionary<string,string>? metadata = null)`, `ModelNodeOptions { Chat, FaultClassifier, Metadata }`
- **Kind:** builder / parity
- **Recommendation:**
  - **Agent node, both engines:** introduce `AgentNodeOptions` (Metadata for now). Rust `add_agent_node(name, agent, prompt, apply, AgentNodeOptions)`, as `add_model_node` already takes `ModelNodeOptions`. .NET adds an overload taking `AgentNodeOptions? options` and marks the `metadata` overload `[Obsolete]`.
  - **Model node, Rust:** add `ModelNodeOptions::with_request(ChatRequest)` (`tool_choice`, `response_format`, `extra`), so it matches .NET's `Chat` and Rust's own `AgentOptions::with_request`. Ideally the three fields move into `request`, with `with_model` etc. writing into it, as `AgentOptions` does (`agent.rs:106-124`).
- **Why:**
  - Rust's agent node can't carry node metadata, and .NET's can.
  - Adding a parameter later is a break in both engines: a Rust trait method signature, and a .NET optional parameter, which is binary-breaking.
  - Rust's model node can't set `tool_choice` or a response format at all (`node.rs:21-27`).
- **Breaks against 0.9.0 if done now:**
  - Rust `add_agent_node`'s signature: yes, since every call gains an argument. Alternative: add `add_agent_node_with(…, AgentNodeOptions)` and keep the old one, with no break.
  - .NET: no (overload plus `[Obsolete]`).
  - Moving `ModelNodeOptions`' pub fields: yes, for code that reads or assigns them. Adding `with_request` alone: no.
- **Can it wait until after 1.0 without a break:** yes, with the `_with` overload and the additive `with_request`. Deciding the shape now avoids a deprecated twin in 1.0.
- **Confidence:** high

### Feature flags

#### AR-AI-17: The Cargo feature names are part of the promise, and the AI features don't drop reqwest
- **Items:** Rust `datalium-strata-ai` features `openai`, `anthropic` (default on; they gate `OpenAiChatClient`, `OpenAiOptions`, `MaxTokensField`, `OpenAiEmbedder`, `AnthropicChatClient`, `AnthropicOptions`, `ANTHROPIC_VERSION`). `datalium-strata-mcp` features `stdio`, `http` (default on; they gate `StdioServer`, `McpServer::stdio`, `HttpServer`, `AccessTokenHook`, `McpServer::http`). · .NET — (packages, not features)
- **Kind:** other
- **Recommendation:**
  - **Promise:** keep the four names and their defaults, and list them in design/36 as part of the 1.x promise. Renaming or removing a feature, or moving an existing item behind a new feature, breaks a `Cargo.toml` or a `default-features = false` build.
  - **AI crate:** make `reqwest` optional (`openai = ["dep:reqwest"]`, `anthropic = ["dep:reqwest"]`) and put `http.rs` and `faults::retry_after_of` behind `cfg(any(feature = "openai", feature = "anthropic"))`. A build that only routes over its own `ChatClient` then skips reqwest and rustls, which is what the manifest comment and design/44 line 20 say the features do.
  - **Future additions:** a TLS-backend choice (`native-tls`) can be added later as a new feature.
- **Why:** Today `reqwest` is unconditional in `rust/strata-ai/Cargo.toml`, so `default-features = false` still compiles HTTP and TLS. The features only hide two modules. semver-checks runs "with all features" (design/36 line 152), so it won't catch a feature-gating mistake that only shows up under default features.
- **Breaks against 0.9.0 if done now:** no. No reqwest type is public in the AI crate, so making it optional is additive.
- **Can it wait until after 1.0 without a break:** yes
- **Confidence:** high

---

## Strata Cloud client and hosting (AR-CH)

**Looked at:** about 320 Rust items in `datalium-strata-cloud` and `datalium-strata-host` (types, fields, functions and constants; derived trait impls not counted), and about 290 .NET members on 48 types in `Datalium.Strata.Cloud` and `Datalium.Strata.Hosting`, plus every configuration key either engine reads.
**Findings:** 20 (AR-CH-1 to AR-CH-20). Every item in all four inventories already shipped in `0.9.0`, so every change below breaks something against `0.9.0`. Most of the breaks are small: a struct literal, or a `match` with no `_` arm.
**Need a decision:** 5 (see "Decisions for the maintainer"). The other 15 are technical calls with a recommendation.

Scope note: neither crate defines a trait, and there's no axum, tower or Microsoft.Extensions type in a Rust signature. Nothing in this area is on the state-serialization path. The Cloud store gets a `Checkpoint` whose `frozen_state` the engine already serialized, and `equivalent()` compares the stored JSON, so ciphertext compares like any other string. What field encryption needs from hosting is room in the settings for a future option, such as a serializer or key settings. AR-CH-5 provides that room.

### Verdicts on the known-list enums in this area (plus the other public enums here)

| Enum | Engine | Today | Verdict | Why |
|---|---|---|---|---|
| `DecisionOutcome` | Rust | exhaustive, `Copy + Ord + Hash` | **`#[non_exhaustive]`** (AR-CH-1) | Cloud is in private beta. Plausible new outcomes include `Expired`, `Superseded` (a decision for an older sequence, now folded into `AlreadyHandled`) and `Deferred`. |
| `DecisionOutcome` | .NET | enum | keep | It can gain a member if the member is appended last. Document that new values may come. |
| `SaveOutcome` | Rust only | exhaustive | **`#[non_exhaustive]`** (AR-CH-1) | It can grow: `200` "already latest" vs `201` "appended", or `LeaseLost` if `save_checkpoint` gains a lease. |
| `StoreHealth` | Rust only | exhaustive, struct variants | **`#[non_exhaustive]` on the enum and both variants** (AR-CH-2) | A `Degraded` or `ReadOnly` value is plausible now that read-only stores exist. So are a failure `kind` and a store name as fields. |
| `CloudError` | Rust | enum is `#[non_exhaustive]`, variants are not | **also mark each struct variant `#[non_exhaustive]`** (AR-CH-1) | A `request_id` or trace id field on `Unavailable` or `Rejected` is the likely first addition. |
| `StrataCloudErrorKind` | .NET | enum | keep, append only | It has no `Config` value; .NET throws `ArgumentException` for bad options instead. That's the .NET idiom. |
| `MemoryIndexKind` | .NET (Hosting) | enum `None, Hnsw` | keep | Rust's counterpart is a `String` (AR-CH-14). |

### Exhaustiveness

#### AR-CH-1: Cloud outcome enums and `CloudError`'s variants can't grow
- **Items:** Rust `datalium_strata_cloud::DecisionOutcome`, `datalium_strata_cloud::SaveOutcome`, and the struct variants of `datalium_strata_cloud::CloudError` (`Unauthorized`, `EntitlementExceeded`, `Rejected`, `Unavailable`, `InvalidResponse`) (datalium-strata-cloud) · .NET `Datalium.Strata.Cloud.DecisionOutcome`, `StrataCloudErrorKind` (Datalium.Strata.Cloud)
- **Kind:** exhaustiveness
- **Recommendation:**
  - Rust: add `#[non_exhaustive]` to `DecisionOutcome` and `SaveOutcome`, keeping the derives (`Ord` and `Hash` stay valid). Add `#[non_exhaustive]` to each struct variant of `CloudError`, so fields like `request_id` can be added. Users match with `{ status, .. }` and never build these values. `Config(String)` can stay a tuple variant.
  - .NET: keep, and document "values may be added".
- **Why:** Strata Cloud is in private beta and its contract is v1 and private (`rust/strata-cloud/src/wire.rs:1-2`), so the outcomes it reports will grow. `DecisionOutcome` (`rust/strata-cloud/src/worker.rs:30-31`) and `SaveOutcome` (`rust/strata-cloud/src/store.rs:28-29`) have no `#[non_exhaustive]`. `CloudError`'s variants carry public named fields (`rust/strata-cloud/src/error.rs:101-136`), so a new field breaks every exhaustive pattern and every construction.
- **Breaks against 0.9.0 if done now:** yes. An exhaustive `match` on the two enums, or a `CloudError::Rejected { status, code, attempts }` pattern without `..`, stops compiling.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

#### AR-CH-2: `StoreHealth` is a closed enum with closed variants
- **Items:** Rust `datalium_strata_host::StoreHealth` (`Healthy { latency }`, `Unhealthy { error }`) (datalium-strata-host) · .NET — (`HealthCheckResult`)
- **Kind:** exhaustiveness
- **Recommendation:**
  - Rust: add `#[non_exhaustive]` to the enum and to both variants. Keep `is_healthy()` as the stable way to read it.
  - .NET: none.
- **Why:**
  - `rust/strata-host/src/health.rs:57-65`. .NET's check has three outcomes: healthy, unhealthy, and `Degraded` for drivers. It describes a failure by the exception's type and attaches the exception (`dotnet/src/Datalium.Strata.Hosting/StrataHostExtensions.cs:101-108`). Rust's `Unhealthy { error }` carries the store's raw message, which the docs warn can hold a connection string (`health.rs:61-63`).
  - Making the variants non-exhaustive lets Rust later add a `kind` field (the error's variant, as `DriverState.last_failure` already does) without a break, and so match .NET's "describe by type".
- **Breaks against 0.9.0 if done now:** yes. Exhaustive matches, and patterns without `..`.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

#### AR-CH-3: The Cloud data structs have all-public fields, and one has already broken struct literals
- **Items:** Rust `datalium_strata_cloud::CloudDecision` (8 fields), `DecisionPage` (2), `DecisionQuery` (4), `HandledDecision<S>` (3) (datalium-strata-cloud) · .NET `CloudDecision`, `CloudDecisionPage`, `HandledDecision<TState>` (positional records)
- **Kind:** exhaustiveness
- **Recommendation:**
  - Rust: add `#[non_exhaustive]` to all four. Users read `CloudDecision`, `DecisionPage` and `HandledDecision`, and never build them in production. Tests that fake the `with_owns` closures can get a value from the emulated Cloud. `DecisionQuery` already has `new()` and `with_*`, so a literal is never needed.
  - .NET: keep. New fields arrive as `init` properties outside the primary constructor, which is how SG-38 added three without a break. Don't add positional parameters later; a new parameter changes the constructor and `Deconstruct`.
- **Why:**
  - SG-38 (`design/30-Strata-Cloud-Store.md:496`) added `decided_by`, `decided_by_email` and `notes` to `CloudDecision`. The design doc says it outright: "a struct literal of it needs them". The Rust struct has already broken once, and the beta Cloud will add more fields: a graph id, reviewer roles, a decision id.
  - `DecisionQuery` will gain filters (`rust/strata-cloud/src/decisions.rs:57-68`).
  - `HandledDecision` is a natural home for the per-run token totals that the run result types must be able to carry after 1.0.
- **Breaks against 0.9.0 if done now:** yes. Struct literals and exhaustive destructuring of the four.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

#### AR-CH-4: `RetryPolicy` is a `Copy` struct with public fields
- **Items:** Rust `datalium_strata_cloud::RetryPolicy` (`max_attempts`, `backoff`, `max_retry_after`) (datalium-strata-cloud) · .NET `Datalium.Strata.Cloud.StrataCloudRetryPolicy` (record with `init` properties)
- **Kind:** builder
- **Recommendation:**
  - Rust: make the fields private. Add `new()` (the contract §8 defaults), `with_max_attempts`, `with_backoff` and `with_max_retry_after`, plus getters, as `datalium_strata_memory::StoreRetry` already has. Rename it as AR-CH-12 says.
  - .NET: keep.
- **Why:**
  - It's an options type, and STR-130 requires every store options type to be a builder with private fields. Its sibling `StrataCloudOptions` already is one (`rust/strata-cloud/src/options.rs:294-304`), but `RetryPolicy` isn't (`options.rs:402-412`).
  - Candidates for later fields: whether a save retries on `409`, which is hard-coded today (`options.rs:399-401`), and a jitter source. Either one would break `RetryPolicy { max_attempts: 6, ..Default::default() }`.
- **Breaks against 0.9.0 if done now:** yes. Struct literals and field access.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

#### AR-CH-5: The host's settings and driver structs can't gain a field
- **Items:**
  - Rust (datalium-strata-host): `StrataSettings`, `PostgresSettings`, `RedisSettings`, `SqliteSettings`, `RetrySettings`, `GroupCommitSettings`, `DeltaSettings`, `OffloadSettings`, `MemorySettings`, `MemoryIndexSettings`, `RunSettings`, `LeaseSettings`, `SchedulerSettings`, `ReservationSettings`, `WakeDriver`, `RecoveryDriver`, `RetentionDriver`, `MemoryRetentionDriver` and `DriverState`, all with public fields.
  - .NET: the `Strata*Options` and `Store*Options` classes are fine (mutable `{ get; set; }` classes can gain properties). `DriverState` is a positional record.
- **Kind:** exhaustiveness
- **Recommendation:**
  - Rust: add `#[non_exhaustive]` to all 19. Field access, `Default` followed by assignment, the `with_*` builders on the drivers, and serde deserialization all keep working. Only struct literals break.
  - Private fields would be the wrong tool here. These are serde shapes for configuration, and reading and setting fields is the point. `non_exhaustive` meets STR-130's goal ("1.x can add options") without forcing getters.
  - .NET: make `DriverState`'s constructor `internal`. Users read it and never build it. Alternatively, commit to adding new fields only as `init` properties.
- **Why:**
  - Every new store or driver option will need a new field. Examples already visible: TLS on the Rust stores, a state serializer or encryption section for NFR-SEC-01, and a `cloud` section (AR-CH-13). `StrataSettings` (`rust/strata-host/src/settings.rs:38-55`) is the root every one of those lands in.
  - `DriverState` (`rust/strata-host/src/host.rs:474-488`, `dotnet/src/Datalium.Strata.Hosting/StrataDriver.cs:48`) will plausibly gain a last-success time or a duration.
- **Breaks against 0.9.0 if done now:** yes. Rust struct literals such as `PostgresSettings { url: Some(..), ..Default::default() }`, and a .NET caller of `new DriverState(...)`.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

#### AR-CH-6: `HostError(pub String)` is a public tuple field
- **Items:** Rust `datalium_strata_host::HostError` (datalium-strata-host) · .NET — (the host's start fails with `InvalidOperationException`)
- **Kind:** exhaustiveness
- **Recommendation:**
  - Rust: make the field private and add `message(&self) -> &str`. If one hasn't been decided for the engine's string errors yet, use the same shape as `HistoryStoreError`, so both are fixed together.
  - .NET: none.
- **Why:** this is the same pattern as the known `HistoryStoreError(pub String)`. A public tuple field rules out ever adding which driver refused, or a kind (`rust/strata-host/src/host.rs:59-61`).
- **Breaks against 0.9.0 if done now:** yes. `HostError(msg)` construction and `.0` access.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** high.

### Other libraries' types in the public API

#### AR-CH-7: `StrataCloudOptions::with_client(reqwest::Client)` ties Strata 1.x to reqwest 0.13
- **Items:** Rust `datalium_strata_cloud::StrataCloudOptions::with_client` (datalium-strata-cloud) · .NET `StrataCloudCheckpointStore(…, HttpClient?)`, `StrataCloudDecisions(…, HttpClient?)` (a BCL type, fine)
- **Kind:** dependency-type
- **Recommendation:**
  - Rust: remove `with_client` before rc.1. Add specific options instead when a user asks for one: a proxy, extra root certificates, a user agent.
  - If a user-built client must stay, put it behind an opt-in feature such as `reqwest-client`, and document that feature as outside the semver promise.
  - Coordinate with the AI reviewer: `datalium-strata-ai` has the same seam.
  - .NET: keep.
- **Why:** reqwest is pre-1.0. The 0.12 to 0.13 move has already broken this method once, in `0.9.0-preview.3` (`CHANGELOG.md:117`, `:130`). No Strata test, example or doc snippet calls `with_client`; only the design doc lists it (`design/30-Strata-Cloud-Store.md:205`).
- **Breaks against 0.9.0 if done now:** yes, for callers of `with_client` only.
- **Can it wait until after 1.0 without a break:** no. The next reqwest major would break 1.x.
- **Confidence:** high on the risk; the remedy is a product call (Decision 1).

#### AR-CH-8: Other third-party and cross-crate types in signatures
- **Items:**
  - Rust: `chrono::DateTime<Utc>` (`CloudDecision.decided_at`, `DriverState.last_round_at`); `tokio_util::CancellationToken` through `datalium_strata::CancellationToken` (`DecisionWorker::run`, `Host::run`, `Host::task`); `serde::Deserialize` impls on every settings struct; `datalium_strata_memory::Clock` (`Host::with_clock`); `datalium_strata_cloud::Sleep` (`Arc<dyn Fn(Duration) -> BoxFuture>`).
  - .NET: `IServiceCollection` (`IStrataBuilder.Services`), `IOptions<StrataRunOptions>` (`StrataRunner` constructor), `HttpClient` and `TimeProvider`.
- **Kind:** dependency-type
- **Recommendation:**
  - Keep `chrono` 0.4 (the core already exposes it 35 times), `CancellationToken` (a decision for the core), `serde` 1, and every .NET type listed: `Microsoft.Extensions.*` abstractions are stable across majors, and the rest is BCL.
  - Rust: Strata has three time seams: core `MemoryClock`, memory `Clock` (which `Host::with_clock` takes) and cloud `Sleep`. Ask the core and memory reviewers to settle on one `Clock` type. `Host::with_clock` would then take the core's type, and `Sleep` would stay as it is.
- **Why:**
  - `rust/strata-host/src/host.rs:23`, `:614` and `rust/strata-cloud/src/options.rs:281`.
  - OpenTelemetry and HealthChecks types appear in no public signature (`StrataHostExtensions.cs` keeps them internal), which is right.
- **Breaks against 0.9.0 if done now:** yes, only if the `Clock` type changes.
- **Can it wait until after 1.0 without a break:** no for the `Clock` choice; yes for the rest (keep).
- **Confidence:** medium.

### Leaked implementation

#### AR-CH-9: The Cloud wire header constants are public, though the contract they belong to is private
- **Items:**
  - Rust (datalium-strata-cloud): `datalium_strata_cloud::wire::{SEQUENCE_HEADER, IF_SEQUENCE_HEADER, LEASE_TOKEN_HEADER, IDEMPOTENCY_KEY_HEADER}`, and `wire::{LEASE_LOST_CODE, ENTITLEMENT_EXCEEDED_CODE, THREAD_NOT_FOUND_CODE, PRECONDITION_FAILED_CODE}`.
  - .NET: `Datalium.Strata.Cloud.StrataCloudWire` (the same eight `public const`s).
- **Kind:** leak
- **Recommendation:**
  - Both engines: hide the four headers (`pub(crate)`, `internal`). Keep the four error codes public: users compare `CloudError::code()` / `StrataCloudException.Code` against them.
  - .NET: change the kept constants from `public const` to `public static readonly string`, so a value Cloud changes isn't compiled into callers.
- **Why:**
  - Both files say the contract is "contract v1, not public" (`rust/strata-cloud/src/wire.rs:1-2`, `dotnet/src/Datalium.Strata.Cloud/StrataCloudWire.cs:4`), yet every header is API forever.
  - The two engines already give the same constants different values: `"strata-sequence"` (`wire.rs:9`) against `"Strata-Sequence"` (`StrataCloudWire.cs:14`). That's harmless on the wire but confusing as API.
- **Breaks against 0.9.0 if done now:** yes, for code that reads the header constants (unlikely outside tests).
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** medium (Decision 4).

#### AR-CH-10: Rust host helpers that are public only for its own tests
- **Items:** Rust `datalium_strata_host::wait_after`, `datalium_strata_host::MAX_BACKOFF` (datalium-strata-host) · .NET: the equivalents are internal (`StrataDriver.WaitAfter`)
- **Kind:** leak
- **Recommendation:**
  - Rust: make both `pub(crate)`, and move the two assertions in `tests/drivers.rs:750` to a unit test.
  - Keep `PROBE_THREAD_ID` (it tells an operator which thread id the probe touches), `ROUNDS_METRIC` and `THREADS_METRIC` (the metric names are a telemetry contract).
  - .NET: optionally expose `ProbeThreadId` (`StrataStoreExtensions.cs:31`, internal today) for parity. That addition can wait.
- **Why:** nothing outside the crate's own tests uses `wait_after` or `MAX_BACKOFF`. .NET keeps both internal, and they fix a back-off policy as API.
- **Breaks against 0.9.0 if done now:** yes, for code that uses them (none known).
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** medium.

#### AR-CH-11: The Rust `is_*` helpers make `CloudError`'s `Display` text an API
- **Items:** Rust `datalium_strata_cloud::{is_entitlement_exceeded, is_unavailable, is_unauthorized}` (datalium-strata-cloud) · .NET —: the typed `StrataCloudException` propagates through the engine
- **Kind:** other (stringly coupling)
- **Recommendation:**
  - Rust: keep the three functions, which users need today.
  - Raise this with the core reviewer: `CheckpointStoreError` should carry an optional `source: Arc<dyn Error + Send + Sync>`, or a kind, so these helpers can downcast instead of matching message prefixes. Until then, document the three prefixes as frozen and pin them with a test.
  - .NET: none.
- **Why:** each helper matches `StrataError::ExecutionAborted(message)` on a fixed prefix such as `"strata cloud: refused (HTTP 403 "` (`rust/strata-cloud/src/error.rs:249-267`). Rewording a `Display` impl is then a silent behaviour break, and the worker relies on these helpers (`design/30-Strata-Cloud-Store.md:474`). The root cause is the core's `CheckpointStoreError(String)`.
- **Breaks against 0.9.0 if done now:** no (keep, document, test). The core change is the core reviewer's call.
- **Can it wait until after 1.0 without a break:** yes, if `CheckpointStoreError` can gain a source without a break, which needs it to be non-exhaustive or opaque.
- **Confidence:** medium.

### Names and parity

#### AR-CH-12: The Cloud client's types have different names in each engine
- **Items:** Rust → .NET:
  - `Decisions` → `StrataCloudDecisions`
  - `DecisionPage` → `CloudDecisionPage`
  - `RetryPolicy` → `StrataCloudRetryPolicy`
  - `equivalent` → `StrataCloudCheckpoints.AreEquivalent`
  - `DecisionQuery` → — (parameters on `GetAsync`; see AR-CH-16)
- **Kind:** naming
- **Recommendation:**
  - Rust: rename `Decisions` to `StrataCloudDecisions`, `DecisionPage` to `CloudDecisionPage` and `RetryPolicy` to `StrataCloudRetryPolicy`. Keep each old name as a `#[deprecated] pub type` alias for 1.x, which costs nothing.
  - Keep `equivalent`, the free-function idiom, but consider `checkpoints_equivalent`: a bare `equivalent` at the crate root reads as generic.
  - .NET: keep.
- **Why:**
  - CLAUDE.md requires "the same names where each language allows". Nothing in Rust prevents these names.
  - A bare `datalium_strata_cloud::RetryPolicy` is easily confused with the core's retry concepts (`graph::Backoff`) and with memory's `StoreRetry`.
  - `Decisions` beside `CloudDecision` reads as a collection, not a client.
- **Breaks against 0.9.0 if done now:** no, with the deprecated aliases (only warnings).
- **Can it wait until after 1.0 without a break:** yes, with aliases. It's cheaper to do it now, while the docs pages are being reworked anyway (Decision 3).
- **Confidence:** medium.

#### AR-CH-13: The configuration keys, a public contract, differ across engines
- **Items:** every key under .NET `Strata:*` (bound by `ConfigurationBinder`, PascalCase, case-insensitive) and every Rust `StrataSettings` field (serde, exact `snake_case`). The full map:

| .NET key (`Strata:` + …) | Rust field | Status |
|---|---|---|
| `Postgres:ConnectionString` | `postgres.url` | **name differs** |
| `Postgres:ConnectionStringName` (default `strata`), `DataSourceKey`, `UseRegisteredDataSource` | — | .NET only (comes from the container); fine |
| — | `postgres.pool_size` | **Rust only** (.NET sets the pool in the Npgsql connection string) |
| `Postgres:AutoMigrate`, `Retry:{MaxAttempts,InitialDelay,MaxDelay}`, `GroupCommit:{Enabled,MaxBatch,MaxConcurrentFlushes}`, `Deltas:{Enabled,FullEvery,CachedThreads}`, `Offload:{Enabled,Threshold,Path}` | same, snake_case | match |
| `Redis:ConnectionString` | `redis.url` | **name differs** |
| `Redis:ConnectionStringName` (default `strata-redis`), `UseRegisteredMultiplexer` | — | .NET only; fine |
| `Redis:Prefix`, `FinishedThreadTtl`, `Retry`, `Deltas`, `Offload` | same | match |
| `Sqlite:Path`, `GroupCommit`, `Deltas`, `Offload` | same | match |
| `Cloud:{BaseUrl,ApiKey,ConnectTimeout,RequestTimeout}` | — | **Rust has no `cloud` section** |
| — (not bindable) | — | **neither binds** the Cloud `Retry` or `GzipThresholdBytes` |
| `Runs:Lease:{Owner,Ttl}` | `runs.lease.{owner,ttl}` | match |
| `Scheduler:{Name,MaxConcurrent,MaxQueued,MaxQueueTime,Reservations[]:{MinPriority,Slots},TenantKey,TenantLimit,TenantLimits,TenantMaxQueued}` | same | match. Rust turns the scheduler on when the section is present; .NET when `AddScheduler` is called |
| `Wake:{Interval,BatchSize,Metadata,MatchGraph,Priority}` | same | match (.NET `Priority` defaults to 0; Rust's `None` means "the config's") |
| `Recovery:{…,StaleAfter,MaxRecoveries,MaxConcurrency}` | same | match |
| `Retention:{Interval,BatchSize,OlderThan,States}` | same | **values differ:** .NET accepts `Completed` or `completed`; Rust only `completed` (`ThreadState::parse`, `strata-core/src/store.rs:621`) |
| `Memory:{Dimensions,Index:{Kind,M,EfConstruction},Table,Prefix}` | same | match (`kind` is case-insensitive in both) |
| `Memory:{Extension,Model,TenantKey}` | — | .NET only; documented (`settings.rs:458-466`) |
| `Memory:Retention:{Interval,BatchSize,OlderThan,Namespace,Tenant}` | `memory.retention.*` | match |

- **Kind:** wire
- **Recommendation:**
  - **Durations.** Rust: also accept .NET's `[d.]hh:mm:ss[.fffffff]` form (additive). Document that a bare number means seconds in Rust and **days** in .NET. A `TimeSpan` binds `"30"` as 30 days, a silent factor of 86,400.
  - **Retention states.** Rust: parse `retention.states` case-insensitively, as `memory.index.kind` already is (AR-CH-14).
  - **Cloud section.** Rust: add a Cloud settings struct (`base_url`, `api_key`, `connect_timeout`, `request_timeout`) as `StrataCloudSettings` in `datalium-strata-cloud` with `options()`. `strata-host` deliberately doesn't depend on Cloud (Decision 5).
  - **Cloud retry and gzip.** .NET: add `Retry` and `GzipThresholdBytes` to `StrataCloudHostOptions` (additive). Rust's new struct gets `retry` and `gzip_threshold`.
  - **Docs.** Publish this table on the settings page, and keep `url` / `ConnectionString` as the idiomatic names.
- **Why:**
  - `design/35-Hosting-Integration.md:24` presents the Rust settings as "the same configuration", but the key names, the casing and the duration grammar all differ.
  - The Rust duration grammar is in `rust/strata-host/src/duration.rs:9-34`, and .NET's `"00:00:30"` is in `design/35:61-66`. A .NET-style duration fails loudly in Rust, and a Rust-style `"30s"` fails loudly in .NET. Only the bare number is silently wrong.
  - Every key in the table is a public contract: renaming one breaks deployments, not compilation.
- **Breaks against 0.9.0 if done now:** no. Each change is additive (accepting more forms, or new keys).
- **Can it wait until after 1.0 without a break:** yes, provided AR-CH-5 makes the structs non-exhaustive. The meaning of a bare number can't change later, so it has to be documented now.
- **Confidence:** high.

#### AR-CH-14: Rust settings fields typed as strings where .NET uses enums
- **Items:** Rust `datalium_strata_host::RetentionDriver::states: Vec<String>`, `datalium_strata_host::MemoryIndexSettings::kind: String` (datalium-strata-host) · .NET `RetentionOptions.States: List<CheckpointThreadState>`, `StoreMemoryIndexOptions.Kind: MemoryIndexKind`
- **Kind:** parity
- **Recommendation:**
  - Rust: change the fields to `Vec<ThreadState>` and to a new `#[non_exhaustive] MemoryIndexKind { None, Hnsw }`, deserialized case-insensitively with `deserialize_with` helpers. That avoids putting serde on the core's `ThreadState`.
  - An unknown name then fails when the settings are read, not when the host runs.
  - .NET: keep.
- **Why:**
  - `rust/strata-host/src/host.rs:332-334` stores names and parses them only in `purge_states` (`host.rs:375-391`), which is case-sensitive, unlike .NET. `with_states` already takes `ThreadState`.
  - `rust/strata-host/src/settings.rs:515-516` holds `kind` as a `String`.
  - A public field's type can't change after 1.0, even with `#[non_exhaustive]`.
- **Breaks against 0.9.0 if done now:** yes, for code that reads or assigns `states` or `kind` directly. Configuration files are unaffected.
- **Can it wait until after 1.0 without a break:** no.
- **Confidence:** medium.

#### AR-CH-15: Hosting options names that don't follow either engine's pattern
- **Items:**
  - .NET `RetentionOptions`, `MemoryRetentionOptions`, `StrataSlotReservation` (Datalium.Strata.Hosting).
  - Rust `ReservationSettings` (datalium-strata-host).
  - The engines map Rust `XSettings` / `XDriver` to .NET `StrataXOptions` / `StoreXOptions` / `XDriverOptions`.
- **Kind:** naming
- **Recommendation:**
  - .NET: rename `RetentionOptions` to `RetentionDriverOptions` and `MemoryRetentionOptions` to `MemoryRetentionDriverOptions`, to match `WakeDriverOptions` and `RecoveryDriverOptions`. Do it as new types, with the old ones `[Obsolete]`, or rename outright now: users meet these types only as `Action<T>` lambda parameters, whose type is inferred. A bare `RetentionOptions` also reads like a storage type.
  - Rust: rename `ReservationSettings` to `SlotReservationSettings`, matching `StrataSlotReservation` and the engine's `SlotReservation`, with a deprecated alias.
  - Document the mapping between the remaining names (Rust `RetrySettings` to .NET `StoreRetryOptions`, `MemorySettings` to `StrataMemoryHostOptions`, and so on) on the settings page, with AR-CH-13's table.
- **Why:** `dotnet/src/Datalium.Strata.Hosting/StrataDrivers.cs:12,33,71` and `StrataMemoryHostOptions.cs:77`. Two of the four driver option classes lack "Driver".
- **Breaks against 0.9.0 if done now:** .NET: binary yes, source almost never (lambdas). Rust: no, with the alias.
- **Can it wait until after 1.0 without a break:** yes, with `[Obsolete]` and aliases, but every doc page would then show the old names for the whole of 1.x.
- **Confidence:** medium.

#### AR-CH-16: .NET `StrataCloudDecisions.GetAsync` takes the query as optional parameters
- **Items:** .NET `Datalium.Strata.Cloud.StrataCloudDecisions.GetAsync(string? threadId, int? limit, string? cursor, TimeSpan? wait, CancellationToken)` · Rust `Decisions::get(&DecisionQuery)`
- **Kind:** builder / parity
- **Recommendation:**
  - .NET: add `sealed record CloudDecisionQuery { ThreadId, Limit, Cursor, Wait }` and `GetAsync(CloudDecisionQuery query, CancellationToken)`. Mark the parameter overload `[Obsolete]`, or keep it without ever adding a parameter to it.
  - Rust: keep `DecisionQuery`, made non-exhaustive by AR-CH-3. After AR-CH-12 it would be `CloudDecisionQuery` too.
- **Why:** in C#, a new optional parameter is a binary break, and the beta feed will gain filters (a graph id, a time window). Rust already has a query object (`rust/strata-cloud/src/decisions.rs:57-68`). The .NET method is at `dotnet/src/Datalium.Strata.Cloud/StrataCloudDecisions.cs:77`.
- **Breaks against 0.9.0 if done now:** no (an additive overload).
- **Can it wait until after 1.0 without a break:** yes, but once the first filter is added it will need an overload.
- **Confidence:** high.

#### AR-CH-17: Hosted drivers and health probes: what matches and what differs
- **Items:** Rust `Host::{wake, recover, retain, retain_memory, task, close_on_shutdown, status, run}`, `check_store`, `DriverStatus` · .NET `AddWakeDriver`, `AddRecoveryDriver`, `AddRetention`, `AddMemoryRetention`, `AddDecisionWorker`, `AddScheduler`, `AddHealthChecks` (`strata-checkpoints`, `strata-drivers`), `IStrataDriverStatus`
- **Kind:** parity
- **Recommendation:** keep the shape. It matches across engines: the same loops, back-off, stop semantics, defaults (5 s / 30 s / 1 h, batches of 100 / 100 / 1000, concurrency 8), probe thread `strata.health` and driver state. The documented differences (no container in Rust, the Cloud worker through `Host::task`, `HostError` instead of a failed start) are language idioms. What remains:
  - **The failure description.** Rust `check_store` returns the store's raw message, where .NET describes a failure by its type. After AR-CH-2, add a kind field to Rust's `Unhealthy`.
  - **The drivers check.** .NET's `strata-drivers` check is "degraded while a driver's last round failed". Rust exposes `DriverStatus::failing()`, which is enough, so keep it.
  - **Restarts of the decision worker** already match. Both engines build a new worker after an error, and the new worker starts with an empty list of handled approval ids: .NET in `DecisionDriver.RoundAsync` (`dotnet/src/Datalium.Strata.Hosting/StrataDrivers.cs:405-418`), Rust in the docs snippet (`examples/docs-snippets/rust/src/guides/persistence/strata_cloud.rs:208-217`).
- **Why:** `design/35-Hosting-Integration.md:242-262`, `rust/strata-host/src/lib.rs:21-25`.
- **Breaks against 0.9.0 if done now:** no.
- **Can it wait until after 1.0 without a break:** yes.
- **Confidence:** medium.

### Extension points and builders

#### AR-CH-18: Interfaces users aren't meant to implement
- **Items:** .NET `Datalium.Strata.Hosting.IStrataBuilder`, `Datalium.Strata.Hosting.IStrataDriverStatus` · Rust —: `DriverStatus` is a struct, and the crates define no traits
- **Kind:** extension-point
- **Recommendation:**
  - .NET: keep both as interfaces. `IStrataBuilder` follows the `IHealthChecksBuilder` pattern, and libraries may wrap it.
  - Document that both are for consumption, and add any future member, such as `IStrataDriverStatus.Failing`, as a default interface member.
  - Rust: none.
- **Why:** a new abstract member breaks anyone who implements the interface. A test double of `IStrataDriverStatus` is plausible. `dotnet/src/Datalium.Strata.Hosting/StrataBuilder.cs:15-19`, `StrataDriver.cs:51`.
- **Breaks against 0.9.0 if done now:** no.
- **Can it wait until after 1.0 without a break:** yes.
- **Confidence:** high.

#### AR-CH-19: `StrataRunner.CreateOptions` has five optional parameters and will want more
- **Items:** .NET `Datalium.Strata.Hosting.StrataRunner<TState>.CreateOptions(metadata, runId, deadline, observer, priority)` · Rust `RunSettings::config()` / `config_with()`, which return a `RunConfig` the caller keeps building
- **Kind:** builder
- **Recommendation:**
  - .NET: freeze this overload. Add `CreateOptions(Func<RunOptions, RunOptions>? customize)`, or ask the core reviewer to make `RunOptions` copyable (a `record`, or a `With()` copy). `runner.CreateOptions() with { MaxNodeHops = 5 }` would then cover every present and future option.
  - Rust: keep; the builder already handles growth.
- **Why:**
  - `dotnet/src/Datalium.Strata.Hosting/StrataRunner.cs:75-93`. `RunOptions` is a `sealed class` with `init` properties (`dotnet/src/Datalium.Strata/Graph/RunOptions.cs:13`), so a caller can't take the host's defaults and change one more option, such as `MaxNodeHops`, a `ValidationGuard` or `TimeProvider`.
  - Each new parameter is a binary break, and `priority` was already the fifth.
- **Breaks against 0.9.0 if done now:** no (additive).
- **Can it wait until after 1.0 without a break:** yes, but every new run option will need an overload until it's done.
- **Confidence:** medium.

#### AR-CH-20: The `StrataCloudOptions::new(base_url, api_key)` and `StrataCloudException` constructors
- **Items:** Rust `datalium_strata_cloud::StrataCloudOptions::new(impl Into<String>, impl Into<String>)` · .NET `StrataCloudException(kind, message, statusCode?, code?, retryAfter?, attempts = 1, innerException?)`
- **Kind:** builder
- **Recommendation:**
  - Rust: keep. Two same-typed positional strings invite a swap, but `validate()` (`rust/strata-cloud/src/options.rs:367-383`) refuses a key in the URL slot, because it fails URL parsing. A swap fails loudly.
  - .NET: keep the public constructor (users throw it from fakes). Never add an optional parameter to it; add overloads instead.
- **Why:** these are the two constructors in this area whose signatures a later field would want to change.
- **Breaks against 0.9.0 if done now:** no.
- **Can it wait until after 1.0 without a break:** yes.
- **Confidence:** medium.

**Obsolete:** nothing in this area is superseded. `DecisionQuery::new()` and `Default` are the same thing, as is usual in Rust, so keep both.

---
