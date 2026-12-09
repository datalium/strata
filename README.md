# Datalium Strata

[![Stable](https://img.shields.io/badge/status-stable-brightgreen)](#what-100-means)
[![NuGet](https://img.shields.io/nuget/v/Datalium.Strata?label=nuget)](https://www.nuget.org/packages/Datalium.Strata.Hosting)
[![crates.io](https://img.shields.io/crates/v/datalium-strata?label=crates.io)](https://crates.io/crates/datalium-strata)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

Datalium Strata is a type-safe, compiled, open-source, high-performance, and native agentic AI orchestration framework targeting the Rust and .NET/C# ecosystems, built for high-concurrency production workloads.

The current version is `1.0.0`: **ready and stable**, with a reviewed API that every 1.x release keeps, and supported. Read [What 1.0.0 means](#what-100-means) and the [Known limitations](https://strata.datalium.dev/reference/known-limitations/) before you build on it.

**Documentation:** [strata.datalium.dev](https://strata.datalium.dev) · **Quickstart:** [strata.datalium.dev/start-here/quickstart](https://strata.datalium.dev/start-here/quickstart/)

## What it does

- **Your graph is checked before it runs.** An unreachable node or an unguarded cycle fails `Compile()`, so it fails your tests and CI, not a run in production. The graph structure and state types are checked; the LLM is still free to be wrong.
- **It survives a crash.** Strata can checkpoint after every node. Kill the process mid-run, restart it, and the thread carries on from the last node it committed.
- **Human approval that survives restarts and costs nothing while it waits.** A paused thread is saved to the store and holds nothing in your process until it resumes ([measured](benchmarks/RESULTS.md) with the SQLite store).
- **Agents and model calls built in.** In .NET on any `IChatClient` from Microsoft.Extensions.AI; in Rust with clients for OpenAI-compatible servers and Anthropic.
- **No Python sidecar.** A NuGet package or a crate in the service you already run.
- **Tool schemas generated from your code at compile time,** with `[StrataTool]` in C# and `#[strata_tool]` in Rust.
- **One wire format and one CLI for both languages.** Either engine reads what the other wrote, and `strata` inspects, diffs and replays checkpoints from both.

Performance: method, hardware and raw data are in [benchmarks/RESULTS.md](benchmarks/RESULTS.md).

## Install

**.NET** (.NET 10):

```bash
dotnet add package Datalium.Strata.Hosting
```

`Datalium.Strata.Hosting` brings the engine, the stores, the Strata Cloud client and the AI package.

**Rust** (1.88 or later, with tokio):

```bash
cargo add datalium-strata datalium-strata-memory
```

**The `strata` CLI:** download the binary for your platform from the [latest release](https://github.com/datalium/strata/releases) (`strata-linux-x64`, `strata-linux-arm64`, `strata-macos-x64`, `strata-macos-arm64` or `strata-windows-x64.exe`) and check it against `SHA256SUMS.txt`. Each is one statically linked file with nothing to install beside it: the Linux binaries are built with musl and need no glibc, so they run on any distribution, Alpine included; the Windows binary needs no Visual C++ runtime; the macOS binaries link only the system's own libraries.

The [Installation](https://strata.datalium.dev/start-here/installation/) page lists every package and crate.

## A first graph

Two nodes joined by one edge, compiled, run and read back.

**C#** (`Program.cs`):

```csharp
using Datalium.Strata.Graph;
using Datalium.Strata.Interruption;
using Datalium.Strata.Storage;

var graph = new StateGraph<Greeting>()
    .AddNode("Compose", state => state with { Message = $"Hello, {state.Name}" })
    .AddNode("Punctuate", state => state with { Message = state.Message + "!" })
    .AddEdge("Compose", "Punctuate")
    .Compile(); // checks the graph before anything runs

var store = new InMemoryCheckpointStore();
var result = await graph.RunAsync("greeting-1", new Greeting("Ada", ""), store);

if (result is GraphExecutionResult<Greeting>.Completed completed)
{
    Console.WriteLine(completed.State.Message); // Hello, Ada!
}

public sealed record Greeting(string Name, string Message);
```

**Rust** (`src/main.rs`, with `serde` and `tokio` as dependencies):

```rust
use std::sync::Arc;

use datalium_strata::checkpoint::GraphExecutionResult;
use datalium_strata::graph::StateGraph;
use datalium_strata_memory::checkpoint::InMemoryCheckpointStore;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Greeting {
    name: String,
    message: String,
}

#[tokio::main]
async fn main() {
    let graph = StateGraph::<Greeting>::new()
        .add_node("Compose", |s: Greeting| Greeting { message: format!("Hello, {}", s.name), ..s })
        .add_node("Punctuate", |s: Greeting| Greeting { message: format!("{}!", s.message), ..s })
        .add_edge("Compose", "Punctuate")
        .compile() // checks the graph before anything runs
        .expect("the graph is valid");

    let store = Arc::new(InMemoryCheckpointStore::new());
    let initial = Greeting { name: "Ada".into(), message: String::new() };

    if let GraphExecutionResult::Completed { state, .. } = graph.run("greeting-1", initial, store).await {
        println!("{}", state.message); // Hello, Ada!
    }
}
```

Delete the `AddEdge` / `add_edge` line and compiling fails in both languages with the same error:

```text
[STRATA_ERR_ORPHAN] Node 'Punctuate' is isolated and unreachable from the entry point 'Compose'.
```

The [Quickstart](https://strata.datalium.dev/start-here/quickstart/) explains each line. The [support ticket agent tutorial](https://strata.datalium.dev/tutorials/support-ticket-agent/) adds a tool call and a pause for approval.

## Demos

29 demos in each language, each a small runnable project: tools, approvals, durable execution, agents, model routes, long-term memory, hosting and cross-language checkpoints.

- .NET: [datalium/strata-demos-dotnet](https://github.com/datalium/strata-demos-dotnet)
- Rust: [datalium/strata-demos-rust](https://github.com/datalium/strata-demos-rust)

Most run without an API key. The ones that need a model say so at the top of their README.

## What 1.0.0 means

`1.0.0` is ready and stable: the API is reviewed, a written promise keeps it through 1.x, and it is supported. What it adds to `0.9.0`:

- **The API is reviewed, and it's the 1.x API.** Every public item in both engines was reviewed ([design/52](design/52-API-Review-1.0.md)), and checks in CI catch a breaking change in both languages.
- **A written promise:** from `1.0.0`, no 1.x release breaks the public API, a wire format or a settings key. An API we replace is marked deprecated first, with what to use instead, and is removed only in 2.0. [STABILITY.md](STABILITY.md) says what is covered, what isn't, and what is supported.
- **An MCP client** in both engines: an MCP server's tools as Strata tools. **Read-only store opening**, which the `strata` CLI now uses for every store. **TLS** in Rust's Postgres and Redis stores and the CLI. **CLI binaries for five targets**, each statically linked.

**It breaks the API once.** `0.9.0` promised no breaking change, and `1.0.0` is the one exception: the review made what will grow open to growth, so that 1.x can add to it without breaking you. The [changelog](CHANGELOG.md)'s "Upgrading" lists every break with its fix.

**The wire formats:** one change from `0.9.0`, the .NET SQLite history file, which now has Rust's layout and is migrated when a store opens it. Checkpoints are unchanged.

**What 1.0 no longer waits for.** We had planned 1.0 for once a team outside Datalium runs Strata in production, someone outside Datalium has reproduced the [benchmarks](benchmarks/RESULTS.md), and the checkpoint schema has stayed stable through a release. The third is met: `0.9.0` to `1.0.0` changes no checkpoint format. The first two are now goals after 1.0, and we'll say when each is met. 1.0 doesn't wait for Strata Cloud either.

The [Known limitations](https://strata.datalium.dev/reference/known-limitations/) page lists what isn't built yet, and what to do in the meantime.

## Repository layout

| Folder | What it holds |
|---|---|
| `dotnet/` | The .NET engine, stores, hosting, Strata Cloud client and AI package, with their tests |
| `rust/` | The Rust crates, with their tests and benchmarks |
| `cli/` | The `strata` CLI |
| `schema/` | The JSON Schemas and fixtures both engines are tested against |
| `examples/` | A small agent in each language |
| `benchmarks/` | How to run the benchmarks, and the last full results |
| `design/` | One design doc per feature |

## Get involved

- **Questions and ideas:** [GitHub Discussions](https://github.com/datalium/strata/discussions)
- **Bugs and feature requests:** [GitHub Issues](https://github.com/datalium/strata/issues)
- **Contributing:** [CONTRIBUTING.md](CONTRIBUTING.md). Every commit is signed off under the DCO
- **Stability and support:** [STABILITY.md](STABILITY.md): what 1.x promises, how an API is retired, what's supported, and paid support
- **Testing:** [TESTING.md](TESTING.md): how both engines are tested, and what CI runs on each change
- **Security issues:** [SECURITY.md](SECURITY.md). Please don't open a public issue
- **Code of conduct:** [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)

## License

Apache License 2.0. See [LICENSE](LICENSE). Strata is open source under Apache 2.0, and it stays that way.

Datalium Strata · [strata.datalium.ai](https://strata.datalium.ai)
