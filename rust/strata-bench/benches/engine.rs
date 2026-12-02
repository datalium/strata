//! The engine's microbenchmarks (`design/37-Benchmarks.md`, SG-27): what a
//! run costs when the handlers do nothing and the store costs nothing, so the
//! time is the engine's. The .NET twin is
//! `dotnet/benchmarks/Datalium.Strata.Benchmarks/EngineBenchmarks.cs` — keep
//! the two in step.
//!
//!   cargo bench -p strata-bench                 # every benchmark
//!   cargo bench -p strata-bench -- traversal    # one group
//!   cargo bench -p strata-bench -- --test       # run each once, measure nothing (CI)

use std::hint::black_box;
use std::sync::Arc;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use datalium_strata::checkpoint::HumanSignal;
use datalium_strata::graph::CompileOptions;
use datalium_strata::store::CheckpointStore;
use datalium_strata::tools::StrataTool;
use strata_bench::tools::{
    ADD_JSON, AddArgs, AddTool, QUOTE_JSON, QuoteArgs, QuoteTool, SHAPES, add, quote, registry,
    registry_with_middleware,
};
use strata_bench::{
    Handler, LatestOnlyStore, PAYLOAD_BYTES, RUN_NODES, approval, completed, durable, group,
    interrupted, linear, map, streamer, work,
};
use tokio::runtime::Runtime;

/// The runtime an application has: multi-threaded, with the default workers.
fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

fn store() -> Arc<dyn CheckpointStore> {
    LatestOnlyStore::new()
}

/// A run of a line of no-op nodes: the per-node cost is the time over the
/// node count (criterion reports it as elements per second).
fn traversal(c: &mut Criterion) {
    let (rt, store) = (runtime(), store());
    let mut benchmarks = c.benchmark_group("traversal");
    for handler in Handler::ALL {
        for nodes in [1, 10, 100] {
            let graph = linear(nodes, handler, CompileOptions::new());
            benchmarks.throughput(Throughput::Elements(nodes as u64));
            benchmarks.bench_function(BenchmarkId::new(handler.name(), nodes), |b| {
                b.to_async(&rt).iter(|| async {
                    black_box(completed(graph.run("bench", work(0), store.clone()).await))
                });
            });
        }
    }
    benchmarks.finish();
}

/// The same ten-node run with an empty state and a 16 KiB one: what a state's
/// size costs a run that doesn't checkpoint. A run takes its state by value, so
/// each iteration clones the one built outside it.
fn state_size(c: &mut Criterion) {
    let (rt, store) = (runtime(), store());
    let graph = linear(RUN_NODES, Handler::Async, CompileOptions::new());
    let mut benchmarks = c.benchmark_group("state_size");
    for bytes in [0, 16 * 1024] {
        let start = work(bytes);
        benchmarks.bench_function(BenchmarkId::new("async", bytes), |b| {
            b.to_async(&rt).iter(|| async {
                black_box(completed(
                    graph.run("bench", start.clone(), store.clone()).await,
                ))
            });
        });
    }
    benchmarks.finish();
}

/// A parallel group of no-op branches, and a map over no-op children.
fn fan_out(c: &mut Criterion) {
    let (rt, store) = (runtime(), store());
    let mut benchmarks = c.benchmark_group("fan_out");
    for branches in [2, 8, 32] {
        let graph = group(branches);
        benchmarks.throughput(Throughput::Elements(branches as u64));
        benchmarks.bench_function(BenchmarkId::new("group", branches), |b| {
            b.to_async(&rt).iter(|| async {
                black_box(completed(graph.run("bench", work(0), store.clone()).await))
            });
        });
    }
    for items in [8, 64] {
        let graph = map(items);
        benchmarks.throughput(Throughput::Elements(items as u64));
        benchmarks.bench_function(BenchmarkId::new("map", items), |b| {
            b.to_async(&rt).iter(|| async {
                black_box(completed(graph.run("bench", work(0), store.clone()).await))
            });
        });
    }
    benchmarks.finish();
}

/// A run to an interrupt boundary and the resume that finishes it: freeze,
/// flush, evict, rehydrate, with a 1 KiB state.
fn interrupt(c: &mut Criterion) {
    let (rt, store) = (runtime(), store());
    let graph = approval();
    let start = work(PAYLOAD_BYTES);
    c.benchmark_group("interrupt")
        .bench_function("round_trip", |b| {
            b.to_async(&rt).iter(|| async {
                interrupted(graph.run("bench", start.clone(), store.clone()).await);
                black_box(completed(
                    graph
                        .resume("bench", HumanSignal::approve("bench"), store.clone())
                        .await,
                ))
            });
        });
}

/// The ten-node run with a checkpoint at boundaries only (none here) and
/// after every node: what `EveryNode` costs the engine before any store's I/O.
fn checkpointing(c: &mut Criterion) {
    let (rt, store) = (runtime(), store());
    let mut benchmarks = c.benchmark_group("checkpointing");
    let start = work(PAYLOAD_BYTES);
    let boundaries = linear(RUN_NODES, Handler::Async, CompileOptions::new());
    benchmarks.bench_function("boundaries", |b| {
        b.to_async(&rt).iter(|| async {
            black_box(completed(
                boundaries.run("bench", start.clone(), store.clone()).await,
            ))
        });
    });
    let every_node = durable();
    benchmarks.bench_function("every_node", |b| {
        b.to_async(&rt).iter(|| async {
            black_box(completed(
                every_node.run("bench", start.clone(), store.clone()).await,
            ))
        });
    });
    benchmarks.finish();
}

/// One node emitting a thousand tokens to a reader that drains them.
fn streaming(c: &mut Criterion) {
    const TOKENS: usize = 1000;
    let (rt, store) = (runtime(), store());
    let graph = Arc::new(streamer(TOKENS));
    let mut benchmarks = c.benchmark_group("streaming");
    benchmarks.throughput(Throughput::Elements(TOKENS as u64));
    benchmarks.bench_function(BenchmarkId::new("tokens", TOKENS), |b| {
        b.to_async(&rt).iter(|| async {
            let mut run = graph.clone().run_streaming("bench", work(0), store.clone());
            let mut seen = 0usize;
            while run.recv().await.is_some() {
                seen += 1;
            }
            assert!(seen >= TOKENS);
            black_box(completed(run.result().await))
        });
    });
    benchmarks.finish();
}

/// A tool call at five levels, for each of the two shapes (`add`, `quote`;
/// `strata_bench::tools`), from the function alone to a registry with a
/// middleware. Nothing listens: no tracing subscriber, no metrics recorder.
///
/// - `direct`: the function, awaited. `add` gets its two numbers; `quote` a
///   clone of arguments built outside the loop, since it takes them by value
///   (the clone is in the time: two strings and an optional third).
/// - `bind`: the JSON read into the arguments struct, alone.
/// - `generated`: the `#[strata_tool]` handle's `execute`, with no registry:
///   an empty `ToolCallContext`, the binding, the call, its boxed future.
/// - `registry`: `ToolRegistry::dispatch`: the lookup, a call id, the
///   `strata.tool` span and metrics, the chain, then the tool.
/// - `registry_middleware`: the same with a pass-through middleware.
fn tool_dispatch(c: &mut Criterion) {
    let rt = runtime();
    let (plain, layered) = (registry(), registry_with_middleware());
    let quote_args: QuoteArgs = serde_json::from_str(QUOTE_JSON).expect("quote's arguments");
    let mut benchmarks = c.benchmark_group("tool_dispatch");

    benchmarks.bench_function(BenchmarkId::new("direct", "add"), |b| {
        b.to_async(&rt).iter(|| async {
            black_box(
                add(AddArgs {
                    a: black_box(2.5),
                    b: black_box(4.25),
                })
                .await,
            )
        });
    });
    benchmarks.bench_function(BenchmarkId::new("direct", "quote"), |b| {
        b.to_async(&rt)
            .iter(|| async { black_box(quote(black_box(&quote_args).clone()).await) });
    });

    benchmarks.bench_function(BenchmarkId::new("bind", "add"), |b| {
        b.iter(|| black_box(serde_json::from_str::<AddArgs>(black_box(ADD_JSON)).unwrap()));
    });
    benchmarks.bench_function(BenchmarkId::new("bind", "quote"), |b| {
        b.iter(|| black_box(serde_json::from_str::<QuoteArgs>(black_box(QUOTE_JSON)).unwrap()));
    });

    benchmarks.bench_function(BenchmarkId::new("generated", "add"), |b| {
        b.to_async(&rt)
            .iter(|| async { black_box(AddTool.execute(black_box(ADD_JSON)).await.unwrap()) });
    });
    benchmarks.bench_function(BenchmarkId::new("generated", "quote"), |b| {
        b.to_async(&rt)
            .iter(|| async { black_box(QuoteTool.execute(black_box(QUOTE_JSON)).await.unwrap()) });
    });

    for (level, registry) in [("registry", &plain), ("registry_middleware", &layered)] {
        for (name, json) in SHAPES {
            benchmarks.bench_function(BenchmarkId::new(level, name), |b| {
                b.to_async(&rt).iter(|| async {
                    black_box(registry.dispatch(name, black_box(json)).await.unwrap())
                });
            });
        }
    }
    benchmarks.finish();
}

criterion_group!(
    engine,
    traversal,
    state_size,
    fan_out,
    interrupt,
    checkpointing,
    streaming,
    tool_dispatch
);
criterion_main!(engine);
