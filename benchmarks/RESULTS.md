# Benchmark results

The suite in `design/37-Benchmarks.md`, measured on one machine. How to run it and how to read it: [`README.md`](README.md).

## Measured on

- **When:** 2026-12-02, one run of the four commands in `README.md`, on `main` at `7a02531`, the code of `1.0.0-rc.1`. The profiles print `0.9.0` in their headings: the manifests had not been bumped yet. The same afternoon, `v0.9.0` and `7a02531` were measured again alternately, pinned the same way (finding 5): the Rust microbenchmarks twice each, the .NET profile's throughput twice each, and the .NET checkpointing microbenchmarks once each. The .NET throughput was also measured twice unpinned on `7a02531` (finding 6).
- **Version:** `1.0.0-rc.1`.
- **Machine:** Intel Core i9-12900KF (8 performance and 8 efficiency cores, 24 logical), Windows 11 Pro (build 26300), the Balanced power plan.
- **Pinned to the performance cores.** Each process ran with its affinity set to logical processors 0–15, from Git Bash: `cmd //c "start /affinity FFFF /wait /b <command>"`; cargo's and dotnet's children inherit it. The run before this one (2026-11-19) was not pinned, so its figures are not comparable one for one; finding 6 says what pinning changes.
- **Runtimes:** .NET 10.0.15 (SDK 10.0.204, x64 RyuJIT, server GC), BenchmarkDotNet 0.15.8, its default job; Rust 1.91.1, `--release`, tokio's multi-threaded runtime, criterion's defaults (3 s warm-up, 5 s of samples).
- **Stores:** SQLite as a file on the local disk. Postgres 16 (`pgvector/pgvector:pg16`, on `tmpfs`) and Redis 8 from the repository's `docker-compose.yml`, in Docker Desktop on the same machine.
- **A quiet machine, nearly.** Other applications were closed; only VS Code, with a Claude Code session in it, was running. The slowest percentiles and the maxima still carry some noise.

Timers on Windows tick every 100 ns.

## What it shows

1. **The engine's share of a node is about 0.4 µs in both engines.** The median gap between one async handler returning and the next starting is 0.4 µs in .NET (P99.9 2.1 µs) and 0.4 µs in Rust (P99.9 1.4 µs).
2. **Traversals are sub-millisecond at every size measured.** A hundred async nodes take 39 µs in .NET and 42 µs in Rust. The slowest case, a hundred sync nodes in Rust, takes 0.62 ms.
3. **Rust is level with .NET on a line of async nodes and behind it elsewhere.** Where it is behind, the cost is outside the per-node path:
   - A run's own setup is about 0.9 µs in Rust and 0.2 µs in .NET, which is the whole difference on a one-node run (1.33 µs against 0.59 µs).
   - A branch of a parallel group costs about 1.1 µs in Rust and 0.25 µs in .NET, and a map's item 1.8 µs and 0.6 µs: each is a task of its own.
   - A streamed token costs 407 ns in Rust and 85 ns in .NET, nearly all of it the channel.
   - Rust clones the state into every async handler, so a 16 KiB state adds 51% to a ten-node run; in .NET it adds nothing.
4. **A sync handler in Rust costs a thread hand-off each way, and the hand-off varies with whether a thread was asleep.** A sync node cost about 5.4 µs between handlers here and 6.2 µs a node in the microbenchmark. Sync throughput is bimodal on this machine: a run lands near one of two levels, whichever version it is (issue #53, closed as not a regression). This run measured 497,000 to 550,000 transitions a second with 16 and 64 runs going; the unpinned run of 2026-11-19 measured about 300,000. On days when both threads stayed awake between nodes, a sync node has measured about 1.1 µs. The same wake-up shows in the Rust sync rows of the microbenchmarks, which moved by up to 24% between two runs of the same build. A Rust sync node on Linux, in Docker on this machine, measured about 36 µs; a Linux machine that isn't a WSL2 virtual machine hasn't been measured. Inline and async nodes don't pay any of this.
5. **Against `v0.9.0`, measured alternately the same afternoon, nothing changed.** The Rust microbenchmarks were within 2% of `v0.9.0` on most rows; the rows that differed more (a group of 32 branches, a map of 8 items, a 16 KiB state, the sync rows) moved as much between two runs of the same version. The .NET throughput, pinned, was the same on both. A .NET ten-node run under `EveryNode` allocates 32.53 KB on both; the 2026-11-19 run reported 29.78 KB on the same engine code and the same runtime, which this run did not explain.
6. **Pinning holds .NET's throughput back, not Rust's.** Pinned to 16 logical processors, .NET async throughput with 16 and 64 runs at once is 21.6 to 24.4 million transitions a second; unpinned, on all 24, it is 25.2 to 28.7 million. Rust's async throughput was 10.2 million here, and 10.5 million unpinned on 2026-11-19. The latency figures and the microbenchmarks run one thing at a time and aren't held back.
7. **Async throughput reaches about 10.2 million transitions a second in Rust and 21.6 million in .NET** (pinned) with 64 runs at once. .NET sync handlers reach 8.3 million.
8. **A suspended thread holds nothing in the process.** Against SQLite, ten thousand frozen threads grew the heap by 0 bytes each in Rust and by nothing measurable in .NET, and took 1.6 KB each on disk. The in-memory store holds 1.7 KB (.NET) or 3.6 KB (Rust) each, which is its copy of a 1.25 KB checkpoint.
9. **A checkpoint per node costs a store round trip per node.** A ten-node run under `EveryNode` (eleven saves) takes 3 ms on Redis, 13 to 14 ms on Postgres and 30 ms on SQLite, against 20 µs (.NET) or 26 µs (Rust) when the store costs nothing.
10. **Without group commit, SQLite saves are bound by the disk** (about 2.5 ms each, one sync per save, about 350 to 390 a second however many write) **and Postgres stops scaling at about 7,000 saves a second.**
11. **Group commit multiplies what many writers save.** With 64 writers: SQLite 15 times in Rust (5,426 a second against 353) and 12 in .NET (4,285 against 368), Postgres 3.8 times in Rust (24,539 against 6,439) and 2.2 in .NET (16,790 against 7,531). With 256 writers Postgres reaches 28,144 a second in Rust and 26,686 in .NET. 64 durable ten-node runs at once write 22,400 checkpoints a second to Postgres in Rust (7,098 without) and 17,583 in .NET (7,051). A writer alone gains nothing and pays a little: 954 saves a second against 1,003 in Rust.
12. **Group commit with many writers varies from run to run.** On 2026-11-19, Rust Postgres with 256 writers measured 9,397 a second, below its own 64-writer figure; this run measured 28,144. When `design/41-Checkpoint-Efficiency.md` was built, six .NET runs gave 5,900 to 16,200 saves a second with 64 writers and 5,100 to 20,800 with 256, and four Rust runs 17,900 to 21,600 and 26,400 to 36,000; the cause isn't known.
13. **Deltas store a large state's unchanged payload once in sixteen rows.** A running checkpoint with a 64 KiB payload that never changes stores about 100 bytes as a delta against 65.6 KB whole; over a thread of twenty such rows (two of them whole: the first, and the sixteenth) a save stores 6.6 KB on average, a tenth. SQLite saves gain 3 to 6% (its rate is the disk's sync), Postgres and Redis 8 to 10 times, but there the whole rows are slow for a reason of this machine's (see the section). Loading a row fifteen deltas from a whole one costs 3% (.NET) to 36% (Rust) more than a whole one in Postgres, 1.4 to 1.7 times in Redis, where it is a second read, and 1.7 to 2.5 times in SQLite.
14. **Offload stores a large unchanged value once per thread, and Postgres and Redis save faster for it.** With the 64 KiB payload offloaded, a save stores 3.4 to 3.7 KB on average over twenty rows, against 6.6 KB as deltas and 65.6 KB whole. Postgres saves 285 to 309 a second and Redis 368 to 404, against 178 to 216 with deltas and 22 whole, because only the first save of a thread carries a 64 KB command. A load reads the blob too: about 0.9 ms in Postgres against 0.4 to 0.7 ms whole, and about 0.6 ms in Redis against 0.37 to 0.48 ms.
15. **A tool call through a registry costs about 0.5 µs in both engines.** The registry adds about 0.31 µs over the generated tool in Rust and 0.18 µs in .NET; binding the arguments is most of what the generated tool adds over the function; a middleware adds about 0.1 µs in Rust and 50 ns in .NET. A model's tool call takes a thousand times longer. See [Tool dispatch](#tool-dispatch).

## Microbenchmarks

The mean time of one run. Every benchmark uses a store that costs nothing. The .NET column on the right is the managed memory one run allocates. `inline` runs a sync handler on the engine's own task, and exists in Rust only.

| Benchmark | Rust | .NET | .NET allocated |
|---|---:|---:|---:|
| Traversal, async, 1 node | 1.33 µs | 0.59 µs | 1.84 KB |
| Traversal, async, 10 nodes | 5.30 µs | 2.97 µs | 8.31 KB |
| Traversal, async, 100 nodes | 42.4 µs | 38.9 µs | 73.00 KB |
| Traversal, sync, 1 node | 6.24 µs | 1.86 µs | 3.15 KB |
| Traversal, sync, 10 nodes | 84.8 µs | 19.3 µs | 15.21 KB |
| Traversal, sync, 100 nodes | 623 µs | 129 µs | 134.61 KB |
| Traversal, inline, 1 node | 1.32 µs | | |
| Traversal, inline, 10 nodes | 5.28 µs | | |
| Traversal, inline, 100 nodes | 41.9 µs | | |
| State size, 10 async nodes, empty state | 5.36 µs | 2.98 µs | 8.31 KB |
| State size, 10 async nodes, 16 KiB state | 8.10 µs | 3.01 µs | |
| Parallel group, 2 branches | 10.4 µs | 1.64 µs | 5.02 KB |
| Parallel group, 8 branches | 14.3 µs | 3.24 µs | 8.80 KB |
| Parallel group, 32 branches | 40.0 µs | 9.52 µs | 24.24 KB |
| Map, 8 items | 28.1 µs | 6.02 µs | 17.01 KB |
| Map, 64 items | 131 µs | 40.6 µs | 106.46 KB |
| Interrupt and resume, 1 KiB state | 7.73 µs | 4.16 µs | 12.52 KB |
| 10 nodes, 1 KiB state, `Boundaries` | 5.52 µs | 2.93 µs | 8.31 KB |
| 10 nodes, 1 KiB state, `EveryNode` | 20.8 µs | 11.1 µs | 32.53 KB |
| Streaming, per token (1,000 tokens) | 407 ns | 84.7 ns | 66 B |

The Rust sync rows and the Rust groups of 2 and 8 branches carry a thread's wake-up (finding 4): the sync rows measured 56 to 67 µs (10 nodes) and 499 to 739 µs (100 nodes) in the four later runs of finding 5. BenchmarkDotNet reported no allocation for the 16 KiB state: under the server GC it does that when a gen1 or gen2 collection falls inside its memory iteration. The empty state's row allocates 8.31 KB, and a larger state adds nothing in .NET.

Per node, an async traversal costs about 0.4 µs in both engines; a sync one costs 1.3 µs in .NET and 6.2 µs in Rust here. Per branch, a group costs about 1.1 µs in Rust and 0.25 µs in .NET; per item, a map costs about 1.8 µs and 0.6 µs.

Rust allocates on the heap only what it is told to, and `rust/strata-bench/tests/allocations.rs` counts it: one allocation for an async or inline node, two for a sync one, ten for a run besides its nodes', and seven for an async branch of a group.

## Profile

### Transition latency

The gap between one handler returning and the next starting, 198,000 transitions.

| Handler | Engine | P50 | P90 | P99 | P99.9 | Max |
|---|---|---:|---:|---:|---:|---:|
| async | Rust | 0.40 µs | 0.50 µs | 0.50 µs | 1.40 µs | 27.5 µs |
| async | .NET | 0.40 µs | 0.60 µs | 1.20 µs | 2.10 µs | 342 µs |
| inline | Rust | 0.40 µs | 0.50 µs | 0.60 µs | 0.80 µs | 174 µs |
| sync | Rust | 5.40 µs | 6.20 µs | 13.3 µs | 19.4 µs | 170 µs |
| sync | .NET | 1.20 µs | 1.90 µs | 3.30 µs | 11.4 µs | 16.4 ms |

### Run latency

A whole ten-node run: 100,000 async and inline runs, 20,000 sync.

| Handler | Engine | P50 | P90 | P99 | P99.9 | Max |
|---|---|---:|---:|---:|---:|---:|
| async | Rust | 4.90 µs | 5.10 µs | 6.00 µs | 12.0 µs | 154 µs |
| async | .NET | 3.00 µs | 3.50 µs | 5.30 µs | 24.6 µs | 583 µs |
| inline | Rust | 4.90 µs | 5.10 µs | 7.60 µs | 24.9 µs | 184 µs |
| sync | Rust | 52.7 µs | 69.5 µs | 120 µs | 195 µs | 299 µs |
| sync | .NET | 11.7 µs | 13.6 µs | 21.9 µs | 244 µs | 14.5 ms |

### Throughput

Transitions a second with that many ten-node runs going at once, for two seconds. Pinned to the performance cores, which holds .NET back with 16 and 64 runs (finding 6).

| Handler | Engine | 1 | 4 | 16 | 64 |
|---|---|---:|---:|---:|---:|
| async | Rust | 1,965,000 | 5,564,000 | 10,074,000 | 10,211,000 |
| async | .NET | 3,087,000 | 11,323,000 | 22,346,000 | 21,642,000 |
| inline | Rust | 1,862,000 | 5,035,000 | 10,428,000 | 10,451,000 |
| sync | Rust | 94,000 | 350,000 | 550,000 | 497,000 |
| sync | .NET | 792,000 | 2,410,000 | 8,626,000 | 8,311,000 |

The Rust sync row is bimodal (finding 4).

### Memory per suspended thread

Ten thousand threads frozen at an interrupt boundary with a 1 KiB state. The checkpoint is 1,251 bytes of JSON.

| Store | Engine | Heap per thread | Disk per thread |
|---|---|---:|---:|
| in-memory | Rust | 3,608 B | |
| in-memory | .NET | 1,695 B | |
| SQLite | Rust | 0 B | 1,596 B |
| SQLite | .NET | −4 B | 1,596 B |

The −4 is the measurement's noise: the managed heap after a full collection, before and after.

### Stores

Saves and loads of a 1 KiB checkpoint, a thread each, without group commit. 20,000 operations against the in-memory store, 2,000 against the others; with 64 and 256 writers, at least 32 saves each.

| Store | Engine | Saves/s, 1 writer | Save P50 | Save P99 | 16 writers | 64 writers | 256 writers | Loads/s | Load P50 | Load P99 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| in-memory | Rust | 1,802,000 | 0.2 µs | 0.5 µs | 1,019,000 | 861,000 | 904,000 | 1,329,000 | 0.7 µs | 1.2 µs |
| in-memory | .NET | 4,229,000 | 0.1 µs | 0.6 µs | 4,227,000 | 3,316,000 | 14,138,000 | 5,707,000 | 0.2 µs | 0.6 µs |
| SQLite | Rust | 376 | 2.55 ms | 3.95 ms | 354 | 353 | 373 | 14,044 | 60 µs | 150 µs |
| SQLite | .NET | 385 | 2.53 ms | 3.65 ms | 364 | 368 | 376 | 9,791 | 77 µs | 300 µs |
| Postgres | Rust | 1,003 | 976 µs | 1.35 ms | 7,028 | 6,439 | 7,064 | 3,215 | 297 µs | 533 µs |
| Postgres | .NET | 845 | 1.14 ms | 1.75 ms | 6,609 | 7,531 | 4,347 | 2,011 | 487 µs | 705 µs |
| Redis | Rust | 4,079 | 234 µs | 360 µs | 38,367 | 58,767 | 52,706 | 4,086 | 246 µs | 375 µs |
| Redis | .NET | 3,379 | 286 µs | 459 µs | 31,534 | 65,959 | 57,459 | 4,212 | 230 µs | 374 µs |

The .NET in-memory figures with many writers are the machine's scheduling more than the store's: 3.3 million a second with 64 writers and 14.1 million with 256, from one dictionary.

### Group commit

The same saves through a store with group commit on (`design/41`, defaults: up to 256 saves a flush, 4 flushes at once in Postgres, 1 in SQLite). Redis has none: built and measured, it was no faster than the store without it (`design/41`, "Implementation Status").

| Store | Engine | 1 writer | 16 writers | 64 writers | 256 writers |
|---|---|---:|---:|---:|---:|
| SQLite | Rust | 373 | 1,953 | 5,426 | 6,575 |
| SQLite | .NET | 378 | 1,817 | 4,285 | 4,742 |
| Postgres | Rust | 954 | 9,117 | 24,539 | 28,144 |
| Postgres | .NET | 928 | 9,585 | 16,790 | 26,686 |

### A durable run

The ten-node line with a 1 KiB state under `EveryNode`: eleven checkpoints a run. 2,000 runs against the in-memory store, 200 against the others.

| Store | Engine | Mean | P50 | P99 |
|---|---|---:|---:|---:|
| in-memory | Rust | 25.6 µs | 20.3 µs | 86.8 µs |
| in-memory | .NET | 19.9 µs | 12.8 µs | 23.2 µs |
| SQLite | Rust | 30.0 ms | 29.2 ms | 39.7 ms |
| SQLite | .NET | 29.7 ms | 28.9 ms | 50.3 ms |
| Postgres | Rust | 13.0 ms | 12.4 ms | 24.0 ms |
| Postgres | .NET | 13.8 ms | 13.7 ms | 16.4 ms |
| Redis | Rust | 3.07 ms | 3.07 ms | 4.00 ms |
| Redis | .NET | 3.02 ms | 2.97 ms | 3.83 ms |

### Concurrent durable runs

64 workers each running that durable line one run after another: checkpoints written a second, without and with group commit.

| Store | Engine | Without | With group commit |
|---|---|---:|---:|
| in-memory | Rust | 850,829 | |
| in-memory | .NET | 765,041 | |
| SQLite | Rust | 395 | 4,947 |
| SQLite | .NET | 386 | 4,323 |
| Postgres | Rust | 7,098 | 22,400 |
| Postgres | .NET | 7,051 | 17,583 |
| Redis | Rust | 50,621 | |
| Redis | .NET | 65,986 | |

### A large state: whole, as deltas, offloaded

`design/41`, parts 2 and 3. A running checkpoint whose state has a 64 KiB payload that never changes and a step that does, saved as a durable run would: one writer, twenty rows to a thread. Four stores of each kind:

- **whole:** no deltas, no offload.
- **delta:** deltas, with a whole row every 16, so a thread's first and sixteenth rows are whole.
- **offload:** the payload (a value of 64 KiB or more) is offloaded to the store's own database. The payload's blob is written by a thread's first save and by no other.
- **delta + offload:** both.

400 saves and 500 loads against SQLite, 200 and 200 against Postgres and Redis. The loads read the latest row of a thread of sixteen: whole, or fifteen deltas from a whole row.

Stored bytes are the mean JSON a save stored, the blobs it wrote included (`strata.store.checkpoint.size` and `strata.store.blob.size`). They are the same in both engines: the encoded form is the same JSON, and the blob is the payload's canonical JSON.

| Store | Whole | Delta | Offload | Delta + offload |
|---|---:|---:|---:|---:|
| SQLite, Postgres | 65,579 B | 6,650 B | 3,489 B | 3,390 B |
| Redis | 65,774 B | 6,845 B | 3,686 B | 3,593 B |

A delta row here is about 100 bytes (the envelope, the step, the hop count), and an offloaded row about 150 (the same and the blob's reference); the means are the whole rows, or the blob, spread over twenty.

Saves a second:

| Store | Engine | Whole | Delta | Offload | Delta + offload |
|---|---|---:|---:|---:|---:|
| SQLite | Rust | 357 | 367 | 397 | 395 |
| SQLite | .NET | 345 | 364 | 407 | 384 |
| Postgres | Rust | 22 | 181 | 306 | 309 |
| Postgres | .NET | 22 | 178 | 285 | 289 |
| Redis | Rust | 23 | 216 | 404 | 400 |
| Redis | .NET | 22 | 203 | 368 | 375 |

Load P50:

| Store | Engine | Whole | 15 deltas | Offloaded | 15 deltas, offloaded |
|---|---|---:|---:|---:|---:|
| SQLite | Rust | 102 µs | 253 µs | 167 µs | 216 µs |
| SQLite | .NET | 155 µs | 262 µs | 197 µs | 261 µs |
| Postgres | Rust | 382 µs | 520 µs | 944 µs | 966 µs |
| Postgres | .NET | 660 µs | 678 µs | 894 µs | 952 µs |
| Redis | Rust | 371 µs | 619 µs | 603 µs | 921 µs |
| Redis | .NET | 480 µs | 656 µs | 634 µs | 825 µs |

**The whole rows against Postgres and Redis measure the machine, not the store.** A save of 64 KB to either container takes about 45 ms, however small the rest of the save: the large-command latency of Docker Desktop's port forwarding with TCP's delayed acknowledgement (`design/41`, "Implementation Status"). The delta rates are then mostly the two whole rows of each twenty (2 × 45 ms against 18 × about 1 ms), and offload is faster again because a thread's first save is the only one that sends 64 KB. On a network without that delay the three would be closer, and closer to SQLite's, whose rate is the disk's sync.

**A load of an offloaded row reads the blob as well as the row**: one more query in Postgres, one more command in Redis, and the SHA-256 of 64 KiB to check it. In SQLite, in process, it costs little. The load takes the blob's hash as the value's fingerprint, so it doesn't hash the payload a second time for the cache.

Several loads' P99 against Postgres and Redis reached 9 to 15 ms, a few slow commands among 200; the medians are steady.

## Tool dispatch

The tool-dispatch benchmarks (`tool_dispatch`, `ToolDispatch`; `design/37`, "Tool dispatch"). One call. Rust is criterion's mean; .NET is BenchmarkDotNet's mean, and the bytes it allocates.

| Level | Rust `add` | Rust `quote` | .NET `add` | .NET `quote` | .NET `add` allocated | .NET `quote` allocated |
|---|---:|---:|---:|---:|---:|---:|
| `direct` | 74.1 ns | 163 ns | 43.4 ns | 44.2 ns | 104 B | 104 B |
| `bind` | 39.1 ns | 187 ns | 305 ns | 497 ns | 280 B | 472 B |
| `generated` | 223 ns | 536 ns | 362 ns | 576 ns | 456 B | 648 B |
| `registry` | 538 ns | 728 ns | 540 ns | 760 ns | 776 B | 968 B |
| `registry_middleware` | 642 ns | 824 ns | 590 ns | 801 ns | 1,000 B | 1,192 B |

Rust counts allocations instead (`rust/strata-bench/tests/allocations.rs`): a call of `add` through its generated handle makes 3, through a registry 4, and through a registry with the middleware 6.

**Two kinds of noise.** The Rust rows for `quote` that allocate most move between processes: in the two later runs of finding 5, `bind` for `quote` measured 327 to 331 ns and `generated` 376 to 383 ns, against 187 and 536 here. A .NET launch runs in one of two modes, about 100 to 130 ns apart on the registry rows, and stays in it. BenchmarkDotNet reported 6,100 bytes for `add` through the middleware, a gen2 collection inside its memory iteration; the table has the precise figure from `AllocationTests`. For `direct`, which it reported as allocating nothing here, the table has the 104 B of the 2026-12-01 run.

### Method

- **The tools.** `add` takes two numbers and returns their sum as text. `quote` takes six flat fields (`customer` and `sku`, strings; `quantity`, an integer; `unitPrice`, a double; `express`, a bool; `note`, an optional string, given) and returns the line's price as text. Both are async and finish at once. Both engines read the same JSON text: `{"a":2.5,"b":4.25}` and `{"customer":"ACME Corp","sku":"A-100","quantity":3,"unitPrice":12.5,"express":true,"note":"leave it at the back door"}`.
- **`direct`:** the function, awaited. Rust's `quote` takes its arguments by value, so each call clones ones built outside the loop (two strings and the note); .NET passes the fields of a record read once.
- **`bind`:** the JSON into the arguments, alone. Rust: `serde_json::from_str` into the struct. .NET: `JsonSerializer.Deserialize` into a twin of the generator's private record, with its options, **and** `JsonSerializer.Serialize(new { result })`, because the generated code does both; a Rust tool returns its text, so its binding has nothing to write.
- **`generated`:** the entry point the macro or the source generator makes, with no registry: Rust's `<Tool>.execute(json)` (an empty context, the binding, the call, its boxed future); .NET's `DispatchToolAsync(name, json)` (a `switch` on the name, the binding, the call, the result written).
- **`registry`:** `ToolRegistry` dispatch: the name's lookup, a call id (a UUID v7), the `strata.tool` span or activity, the two metrics, then the tool.
- **`registry_middleware`:** the same with one middleware that only runs the rest of the chain.
- **Nothing listens:** no tracing subscriber and no metrics recorder in Rust, no `ActivityListener` and no `MeterListener` in .NET, so no span is recorded and no metric reaches anything. With a listener, each costs what the listener does.
- **No graph, no node, no store.** A call from a node also carries the node's context, and records two run events when the run is observed.

### What it shows

1. **The registry adds about 0.31 µs over the generated tool in Rust and 0.18 µs in .NET**, for either shape (Rust 223 to 538 ns for `add`; .NET 362 to 540 and 576 to 760). It is fixed: the call id, the span or activity, the metrics and the lookup, not the arguments. Before the cuts of `1.0.0-rc.1` (`design/20-Tool-Dispatch-And-Registry.md`, "Implementation Status") it was 0.74 µs in Rust and 0.23 µs in .NET, and a Rust registry dispatch of `add` made 16 allocations.
2. **Binding is most of what a generated tool adds over the function, and it grows with the arguments.** In .NET, binding and writing `{"result":…}` costs 305 and 497 ns, seven and eleven times the direct call, and is most of the generated entry point (362 and 576 ns). In Rust, binding `add` costs 39 ns and `quote` 187 to 331 ns; for `add` the rest of the generated entry point (the empty context's token, the boxed future) weighs more, about 0.1 µs. So compile-time dispatch adds a measurable cost over a direct call: about 0.15 to 0.53 µs at the generated entry point and 0.5 to 0.7 µs through a registry, for these shapes. A model's tool call takes a thousand times longer.
3. **A middleware chain costs about 0.1 µs in Rust and 50 ns in .NET** (Rust 538 to 642 ns; .NET 540 to 590 ns, and 224 bytes): the call a middleware sees (in Rust, with a copy of its arguments) and the chain's end, which a registry with no middleware skips. The middleware itself, which only passes the call on, costs next to nothing.
