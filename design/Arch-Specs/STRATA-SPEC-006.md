## 📋 Architectural Spec: The StateGraph Execution Engine

**Component ID:** STRATA-SPEC-006  
**Status:** IMPLEMENTED  
**Relates to:** FR-SG-01 to FR-SG-13 (states them normatively), FR-CV-04 (the end of a run), OI-006 (resolves it)  
**Introduces:** none

This spec says what a conforming engine **must** and **must not** do when it compiles and runs a graph: how a node is dispatched, how a run routes, counts and stops, which checkpoint it writes when, and what each result guarantees. It is written from what both engines do today (`rust/strata-core`, `dotnet/src/Datalium.Strata`), not from what the design docs first planned. Where the two engines differed when it was written, section 19 records the difference and what was decided: a fix in both engines, or an allowed difference. "Must", "must not" and "may" are used as in RFC 2119.

The wire formats, the crash contract and the idempotency key are STRATA-SPEC-005's (its sections 4 to 6 and 10); validation is STRATA-SPEC-004's; streaming chunks are STRATA-SPEC-001's; the interrupt boundary's Freeze, Flush and Evict is STRATA-SPEC-002's. This spec points to them and doesn't restate them.

Names are the 1.0 names (`design/52-API-Review-1.0.md`, R7). Where the engines' names differ, both are given, Rust first. The two option types keep different names on purpose: Rust `CompileOptions`, .NET `CompilationOptions` (`design/52`, decision 5). Rust's run options are `RunOptions`, as in .NET; `RunConfig` is a deprecated alias.

---

### 1. System Overview

Strata runs a typed state graph: nodes that take the state and return a new one, edges that say where the run goes next, and a store that keeps checkpoints so a run can stop and continue. Each engine has one loop that every run, resume, recovery, subgraph child and map item ends up in (Rust `execute_from`, .NET `ExecuteFromAsync`). A thread one engine starts may be resumed or recovered by the other, so the loop's decisions (which node runs, when it stops, what it writes) have to be the same in both.

Until this spec, the loop was described only across the design docs, each written for one feature. OI-006 (the core brief) records the gap and asks for the relationship between `ValidationResult` and `GraphExecutionResult` in particular. This spec closes it.

---

### 2. The Life of a Run

```text
 StateGraph ── compile ──► CompiledGraph ── run / resume / recover / signal / wake / end ──► GraphExecutionResult
     │            │                                │
     │            ├─ refuses a structural error    ├─ refuses bad run options (nothing starts)
     │            │  (ValidationResult)            ├─ waits for a scheduler slot (NotAdmitted: nothing written)
     │            └─ refuses a bad configuration   ├─ loads, checks and claims a thread (a resume, a recovery)
     │                                             ├─ takes the thread's lease
     │                                             └─ the loop, per node:
     │                                                  cancelled? ─► cancelled checkpoint
     │                                                  hop limit?  ─► failed checkpoint (hop_limit)
     │                                                  run the node: attempts, retries, timeout, fallback
     │                                                  boundary or wait? ─► interrupted checkpoint
     │                                                  route: next edge, or the end (completed)
     │                                                  durable? ─► running checkpoint, then the next node
```

---

### 3. Compilation and Its Outputs

Only a compiled graph runs (FR-SG-04), and it can't be changed (FR-SG-05). `compile()` / `Compile()` (with options: Rust `compile_with(CompileOptions)`, .NET `Compile(CompilationOptions)`) either returns a `CompiledGraph` or refuses the graph. A refusal never reaches a run, and a run never reports a structural error.

1. **Validation is STRATA-SPEC-004's.** `compile` must run the shared validator over the graph as it exports it (`to_definition()` / `ToTopology()`), which adds each recovery-policy fallback, reject route and timeout route as a guarded edge. If the `ValidationResult` holds any error, `compile` must refuse with all of them: Rust `Err(StrataError::GraphInvalid(ValidationResult))`, .NET `GraphCompilationException`, whose `Result` is the `ValidationResult`. `strata graph validate` runs the same validator over a definition file and reports the same errors.
2. **Configuration is checked at compile, outside the validator.** `compile` must also refuse, before it validates:
   - a recovery policy on a node that isn't fallible, or whose fallback isn't a node;
   - a timeout on a node that doesn't exist (and, in Rust, on an inline node);
   - a parallel group with no branches, or two branches of one name;
   - a map whose child graph has an interrupt boundary or a wait at any depth;
   - a name that is both a wait node and an interrupt boundary, and a timeout route without a timeout;
   - node or branch metadata for a name that doesn't exist, with an empty key, or with a key starting `strata.`;
   - an identity that is blank, or a version or a migration without an id (section 12).

   Rust returns `Err(StrataError::CompilationFailed(message))`. .NET throws `InvalidOperationException`, or `ArgumentException` for the identity and for a timeout route without a timeout, which it refuses when the route is added.
3. **Option values.** A hop limit below 1, a zero timeout, delay or branch timeout, a `max_concurrency` / `MaxConcurrency` of 0 and a map's `max_items` / `MaxItems` of 0 must be refused. Rust refuses them at `compile` (`CompilationFailed`); .NET throws `ArgumentOutOfRangeException` when the value is set, or at `Compile` for `MaxNodeHops`. This is a language difference (section 17), not a gap.
4. **Only the first configuration error is reported.** Which kind of check comes first when a graph has errors of several kinds is not specified. Within one kind, the engine must check parallel groups, recovery policies and timeouts in node declaration order, then any name that isn't a node in ordinal order, so the same graph always names the same error; and a duplicate branch is named where it first repeats in declaration order (for branches `a, b, b, a`, `'b'`). Validation errors are all reported, in STRATA-SPEC-004's order.
5. **What the compiled graph routes over** is the ordinary edges only. A fallback, a reject route and a timeout route are taken only by a failure, a resume or a wake, never by routing (section 5).
6. **The entry point** is the one set with `set_entry_point` / `SetEntryPoint`, or the first node added (FR-SG-03).

**`ValidationResult` and `GraphExecutionResult` never meet.** A `ValidationResult` describes a graph that can't run, and comes only from `compile` (or from `strata graph validate`). A `GraphExecutionResult` describes one run of a graph that compiled. What validation proves is structural: every node can reach an end (FR-CV-04). Whether a run does depends on its state, so a routing gap (`NoMatchingEdge`) and a loop that never takes its exit are run-time outcomes: a failed run and the hop limit (section 6).

**Run options are checked when the run is called, before anything starts:** a reserved metadata key, an empty run id, a hop limit below 1, lease options without an owner or with a ttl under 1 ms. Rust returns `Failed { error: StrataError::ExecutionAborted(..) }`, or `InvalidOptions` for `recover_stale` and `wake_due_with` options; .NET throws `ArgumentException`. Nothing is loaded or written either way.

---

### 4. Node Dispatch

#### 4.1 Kinds of node

| Kind | Rust | .NET | Can fail under a policy |
|:--|:--|:--|:--|
| Plain | `add_node`, `add_async_node` | `AddNode` (sync or async overloads) | No: only a timeout fails it |
| Fallible | `add_fallible_node`, `add_async_fallible_node` | `AddFallibleNode` | Yes: `NodeError` / `NodeException` |
| Streaming | `add_streaming_node`, `add_async_streaming_node` | `AddStreamingNode` | No |
| Inline (Rust only, `design/39`) | `add_inline_node`, `add_inline_fallible_node` | none | As plain or fallible |
| Parallel group | `add_parallel_group*` | `AddParallelGroup*` | Yes (section 8) |
| Map | `add_map*` | `AddMap*` | Yes (section 8) |
| Subgraph | `add_subgraph` | `AddSubgraph` | Yes (section 9) |
| Wait | `add_wait_for_event*`, `add_timer*` | `AddWaitForEvent`, `AddTimer` | No: it passes its state through |

1. **A sync handler must not hold up the executor.** It runs on a pool thread (Rust's blocking pool, .NET's thread pool). An async handler is awaited. A Rust inline handler runs on the executor and must not block; nothing can abandon it, so `compile` refuses a timeout on it, and a cancellation that arrives while it runs takes effect when it returns.
2. **Every attempt gets the state the node started with,** the last committed state. A failed attempt must not leak changes into the next attempt, the fallback or the `failed` checkpoint. Rust clones it per attempt; .NET passes the same instance, and not changing it is the handler's part.
3. **A node's result is committed only when its attempt succeeds.** Committed, it is the state the next node, the next checkpoint and the result see.
4. **A plain run refuses a node that needs a stream** (a streaming node, a group with a streaming branch, a subgraph or map whose child streams) before running it, and fails the run. A resume into a subgraph without a stream is let through; the child fails at its own streaming node if it reaches one.

#### 4.2 The node context

An async handler receives a `NodeContext` (FR-SG-08). Both engines give it: the outermost thread id at every depth, the node's name and its path (`<subgraph>/<node>`, `<group>/<branch>`, `<map>/<key>/<node>`), the attempt (from 1), the stream when the run streams, the history store and services from the run options, the run id and the run's metadata, the span, the level's `decision` (`design/21`), `last_failure` / `LastFailure` in a fallback (`design/25`), the idempotency key and `is_recovery()` / `IsRecovery` (STRATA-SPEC-005, section 10).

- **Cancellation** is Rust's `NodeContext::cancellation()` and .NET's separate `CancellationToken` parameter. The token fires when the run is cancelled, when its deadline passes, when the node's timeout elapses, and for a branch when the group gives up on it.
- **The deadline** reaches a node only through that token. The context carries no deadline of its own (section 20, FR-SG-08).

#### 4.3 Attempts, retries and timeouts

1. **A timeout** (`set_timeout` / `SetTimeout`) applies per attempt: each retry gets a fresh one. An attempt that runs over must be stopped and is a transient failure, `node '<name>' timed out after <n> ms`, for any kind of node. On a group it covers the whole group; on a subgraph or a map, the whole child.
2. **The engine must not wait for a handler it gave up on.** It stops waiting the moment the attempt's token fires. A Rust async handler's future is dropped; a .NET one is told through its token and abandoned; a sync handler runs on and its result is discarded. A subgraph and a map are awaited instead, because they wind down by themselves (sections 8 and 9).
3. **The recovery policy** (`RecoveryPolicy`: retries, `RetryBackoff`, fallback; `design/04`, `design/25`) decides what a failure does:
   - a transient failure (`Transient`, `TransientAfter` with a retry hint, or a timeout) is retried up to `max_retries` / `MaxRetries` more times, from the same committed state;
   - before a retry the engine waits the backoff: `initial × 2^(n−1)`, capped at `max` and jittered (`BackoffJitter::Full` by default), or the failure's hint, capped at `max` and not jittered. Without a backoff, retries start at once. The wait ends early when the level's token fires;
   - a fatal failure, or a transient one out of retries, goes to the fallback if the policy has one. The fallback runs with the state from before the failed node, and its context's `last_failure` says why. It is a node of its own: a hop, and a node that can fail in turn;
   - with no fallback, the engine must save a `failed` checkpoint (section 7) and return `NodeFailed` (section 15).
4. **A cancellation is not a failure.** If the run's token fires, the outcome is a cancellation even if the node's timeout also elapsed. No policy sees it: nothing is retried and no fallback runs.
5. **A bug is not a failure either.** A Rust panic, or a .NET exception that isn't a `NodeException` from a fallible node, must propagate out of the run, unretried. Before it does, the node and the run are completed in the run's events, and a durable run saves `failed` (section 7).

---

### 5. Edges and Routing

1. **After a node commits, its outgoing edges are tried in the order they were added.** The first unconditional edge, or the first conditional edge whose predicate returns true for the committed state, is taken (FR-SG-02). An unconditional edge added after conditional ones is the "else". An edge added after an unconditional one is never taken, and no predicate after the edge taken is asked.
2. **A node with no outgoing edge ends the run.** The run is completed with the committed state.
3. **A node whose edges all fail to match fails the run**, with the message `no outgoing edge condition matched for node '<name>'`. Rust returns `Failed { error: StrataError::NoMatchingEdge(node) }`; .NET returns `NoMatchingEdge(Node)`, which refines `Failed` (section 15). No checkpoint records it in a run that isn't durable; a durable run saves `failed` in place of its last `running` checkpoint (section 7).
4. **A boundary or a wait routes when it freezes,** after its node commits, with the same rules: the edge found is the checkpoint's `next_node`, none gives a `next_node` of null (`""` in the result), and no match fails the run before anything is frozen.
5. **Routes that aren't edges.** A recovery-policy fallback is taken only when a node gives up. A boundary's reject route is taken only by a resume that rejects it, and a timeout route only by a wake that times it out (section 10). Validation counts all three as guarded edges (section 3).

---

### 6. The Hop Limit (FR-SG-07)

1. **A hop is a node started at a level** (`design/24`, "What counts"). A retry is not a hop. A fallback is one. A parallel group, a map and a subgraph node are one each at their level; a subgraph's child and each map item count their own from 0.
2. **The limit** is `CompileOptions::with_max_node_hops` / `CompilationOptions.MaxNodeHops`, for every level of that graph. A run may replace the outermost graph's with `RunOptions::with_max_node_hops` / `RunOptions.MaxNodeHops`; a child keeps its own compiled limit.
3. **There is no default: unset means unlimited.** A conforming engine must not apply a limit the caller didn't set. This was decided for 1.0, and no 1.x release may add a default, because it would stop runs that work today.
4. **The limit trips before the node that would exceed it starts.** Nothing of that node runs: no attempt, no `NodeStart`, no `NodeStarted`. The engine must save a `failed` checkpoint at that node, holding the last committed state, with `error_kind` `hop_limit` and no `attempts`, and return `HopLimitExceeded` (Rust `Failed { error: StrataError::HopLimitExceeded { node, hops, limit } }`, .NET `HopLimitExceeded(Node, Hops, Limit)`, both refining `Failed`), with the message `hop limit of <limit> reached: node '<node>' would be hop <hops + 1>`. No recovery policy sees it.
5. **The count is persisted** as the checkpoint metadata key `strata.hops`: the hops the level made before the checkpoint's next node. A level writes it when it has a limit or is checkpointed every node; otherwise its checkpoints carry no hop count. A resume, a recovery and a re-entered subgraph level count on from it, so the count survives interrupts, cancellations and resumes. A checkpoint frozen at a boundary counts the boundary. A value that isn't a decimal integer must refuse the resume before anything is written.
6. **A cancellation wins over the limit:** the token is checked first.
7. A subgraph's child that trips its own limit fails the subgraph node fatally (section 9).

---

### 7. The Checkpoint Policy

`CheckpointPolicy` (`CompileOptions::with_checkpointing` / `CompilationOptions.Checkpointing`) says when a run writes checkpoints. The outermost graph's policy is the run's, at every depth.

- **`Boundaries`** (the default) writes only where a run stops: an interrupted, failed, cancelled or ended checkpoint. A run that completes writes nothing, and a process that dies mid-run leaves nothing to continue.
- **`EveryNode`** makes the run **durable**: it also writes a `running` checkpoint before the first node and after each node that commits and leads on, and a `completed` one when the run ends. STRATA-SPEC-005 section 10 is the crash contract for a durable run, and gives the idempotency key's format; this section doesn't restate them.

What the loop writes, relative to the node:

| Status | Written | `suspended_node` → `next_node` | State | Metadata the engine adds |
|:--|:--|:--|:--|:--|
| `running` | Durable only: after the lease, before the first node; after a node commits and an edge leads on; as a durable resume's or recovery's claim | null → entry point; node → edge's target | the state the next node starts with | `strata.hops`; `strata.recoveries` on a recovery's claim |
| `interrupted` | After a boundary or wait node commits (section 10) | node → routed next node | the committed state | `strata.hops` when counted; `wait` when it has one |
| `interrupted`, nesting | When a subgraph's child freezes (section 9) | subgraph node → subgraph node | the state the subgraph node started with | as above |
| `completed` | Durable only, at the outermost level, when the run reaches a node with no outgoing edge | last node → null | the final state | `strata.hops` |
| `failed` | A node gives up with no fallback | node → node | the state before the node | `error`, `error_kind` (`transient` or `fatal`), `attempts`, `strata.retry_after_ms` for a hinted failure |
| `failed` | The hop limit trips | node → node | the last committed state | `error`, `error_kind` `hop_limit` |
| `failed` | A durable run returns `Failed` or panics or throws with a `running` checkpoint last | the `running` one's next node at every level | that checkpoint's | `error`, `error_kind` `fatal` |
| `cancelled` | The run's token fires before or during a node | node → node | the state before the node | `cancel_reason`: `requested`, `deadline`; `timeout` on a child its subgraph node stopped |
| `ended` | `end` / `EndAsync`, or a wait that timed out with no route (section 11) | where it stood → null | as it stood | `strata.end_reason`, `strata.ended_by` |

1. **Every checkpoint the loop writes carries** the level's `decision`, the graph's identity (section 12), the run's metadata, and the lowest `schema_version` that can say what it holds (STRATA-SPEC-005, section 4).
2. **A checkpoint is saved before the result that reports it is returned.** A save is never raced against the run's token: a cancelled run still writes its `cancelled` checkpoint.
3. **A store failure** ends the run: Rust returns `Failed { error: StrataError::Store(..) }`, and in .NET the store's exception propagates (`design/52`, R4). A durable run then tries once to save `failed` in place of its last `running` checkpoint; if that fails too, the thread is left `running`, for a recovery.
4. **Only the outermost level saves to the caller's store.** A subgraph's child saves to a store of its own that its node reads (section 9), and a map item saves nothing.
5. **A live process never leaves a durable thread `running`** (STRATA-SPEC-005, section 10.1, rule 3).
6. **A parallel group and a map are one node:** nothing is saved while their branches or items run.

---

### 8. Parallel Groups, Joins and Maps

The rules are `design/14`, `design/26` and `design/27`; one runner in each engine runs both a group's branches and a map's items (Rust `run_fan_out`, .NET `FanOutRunner`).

1. **A group and a map are one fallible node to their graph:** ordinary edges, a recovery policy (a retry runs every branch or item again; a map reads its items again), a timeout, metadata, and they may be a boundary.
2. **Every branch receives the state as it was when the group started,** never a sibling's.
3. **Concurrency.** A group runs every branch at once unless `max_concurrency` / `MaxConcurrency` limits it; a map runs at most 8 items at once unless told otherwise. Waiting branches start in declaration order (list order for a map) as running ones settle. Once the join is decided, nothing more starts, and a branch that never started is reported `Cancelled`.
4. **Joins** (`JoinPolicy`: `All`, `FirstSuccess`, `FirstMatching`, `Quorum(n)`; the default is `All`). The number of successes needed is every branch for `All`, `n` for `Quorum`, and 1 for the others. A success counts if the join has no predicate or its predicate is true; the predicate is asked once per success, only until the join is decided, and never about a success after that. The join is met when the counted successes reach the number needed, and can't be met when the successes counted, the branches in flight and those not started can no longer reach it.
5. **Once the join is met,** the branches still running are cancelled (reported `Cancelled`, reason `LostRace`) and the group reduces without waiting for them. A map waits for its items to wind down first. Whenever a group gives up (here, or under rule 6), the branches that had already settled but weren't yet seen count as what they were, and are recorded in declaration order whatever order they settled in.
6. **Once it can't be met:** under `PartialResults::FailGroup` (the default) with `cancel_siblings_on_failure` / `CancelSiblingsOnFailure` true (the default), the group fails at once and cancels the rest (reason `SiblingFailed`); with it false, it starts nothing more and fails once the running ones settle. Under `KeepSucceeded`, every branch runs, and the group reduces if any succeeded.
7. **The reducer** receives the states in declaration order (list order for a map), never completion order: the deciding branches' when the join was met (every branch for `All`), otherwise every succeeded branch's. The outcomes reducer (`*_with_outcomes` / `*WithOutcomes`) sees every branch's `BranchOutcome` (name, status, state, error), `JoinMet` and `Deciding`.
8. **A per-branch timeout** (`with_branch_timeout` / `BranchTimeout`; for a map `with_item_timeout` / `ItemTimeout`) starts when the branch does and fails only that branch, transiently. A map item is waited for once its timeout fires: if its child completed, the item counts as succeeded and its state reaches the reducer; if it stopped any other way, it timed out (or was cancelled, if its siblings were told to stop too).
9. **The group's failure** names each failed or timed-out branch in declaration order (`branch '<name>': <message>`, joined with `; `), after a prefix for an unmet `FirstMatching` or `Quorum`. It is fatal when the branches that didn't fail fatally can't meet the join, and transient otherwise, with the longest retry hint among the failures.
10. **Maps.** The engine reads the items when the map starts, then must fail the map fatally, before any item starts, for more items than `max_items` / `MaxItems`, an empty key, a key containing `/`, or two items with one key. Then it records `MapExpanded` with the keys, and runs each item's child at a level of its own (its own hop count, no decision, node paths `<map>/<key>/<node>`). An item's child failure fails the item as a subgraph's failure fails its node (section 9).
11. **Events.** Each branch that starts gets `BranchStarted` and exactly one `BranchCompleted`. A join other than `All` records `JoinDecided` once per attempt. A streaming branch's chunks are named `<group>/<branch>`.
12. **A bug ends the group** (section 4.3, rule 5): a branch's, or the join predicate's (a Rust panic, a .NET exception that isn't a `NodeException`), including a branch that had settled as the group gave up after its join was decided. Before it propagates, every branch that started is completed: the ones that had settled as what they were (a bug's branch as failed), the rest as cancelled with no reason; the predicate isn't asked again. Of two bugs found at once, the first in declaration order propagates. A `NodeException` from a .NET predicate ends the group the same way, as the group's failure (section 17).

---

### 9. Subgraphs

The rules are `design/15` and `design/16`.

1. **A subgraph node runs a compiled child graph as one node.** On a fresh entry it calls `input` once, runs the child from its entry point, and on completion calls `output` with the state the node started with and the child's final state.
2. **The child is a level of its own:** its edges, policies, timeouts and hop limit apply; its hop count starts from 0; its decision starts empty; its nodes' paths are `<subgraph>/<node>`; and its token is the subgraph node's attempt token, so a cancellation reaches every depth.
3. **Checkpoints are built from the outside in.** The child's thread id is the subgraph node's name, and it saves to a store of its own whose last checkpoint the node keeps. When the child freezes, the parent must save one `interrupted` checkpoint suspended at the subgraph node, with `next_node` the subgraph node, the state the node started with, and the child's checkpoint in `nested`. A durable child hands its `running` checkpoints up to be nested the same way (STRATA-SPEC-005, section 10.1).
4. **A child that freezes is not a failure.** No policy sees it, and the subgraph node gets no `NodeEnd`.
5. **A child failure fails the node:** transiently, with the child's retry hint, if the child's own recovery ran out on a transient error; fatally otherwise, and always for a child that hit its hop limit or a routing gap. The parent's `failed` checkpoint nests the child's `failed` one, so a resume re-enters the child at the node that failed. A child failure that isn't a node failure (a routing gap, a refusal, a store's failure) fails the node with the child's message after the subgraph's name, `subgraph '<name>': <message>`; a map item's is the message alone, which the map names with the item (`item '<key>': <message>`). The message is the parent's `failed` checkpoint's `error`.
6. **The parent's policy applies to the child as a whole:** a retry runs the child again from its entry point, or, if the node was resumed into, from the same nested checkpoint; a fallback runs on the state from before the subgraph node.
7. **A timeout on the subgraph node** stops the child, which hands back a `cancelled` checkpoint; the node fails transiently, and its `failed` checkpoint nests the child's `cancelled` one. A cancelled run instead saves a `cancelled` checkpoint nesting the child's.
8. **A checkpoint that nests a child under a node that isn't a subgraph** must be refused on resume: `checkpoint nests a child graph under '<node>', which is not a subgraph node`.

---

### 10. Interrupts, Waits and Resume

The rules are STRATA-SPEC-002 and `design/16`, `21`, `29` and `42`.

#### 10.1 Freezing

1. **A boundary freezes after its node runs and commits,** not before. The node gets its `NodeEnd`, the engine routes (section 5, rule 4), and saves an `interrupted` checkpoint. A wait node (an event, a timer) freezes the same way, and a boundary with a timeout or a wait records what it waits for in `wait` (kind `human`, `event` or `timer`, and `wake_at`, rounded up to a whole second).
2. **`Interrupted` carries** the thread id, `suspended_node` and `frozen_state` (the outermost level's), `next_node`, `waiting_at` (one node per level, outermost first, ending where the thread actually waits) and `wait` (the innermost level's, when it waits for more than a human with no timeout).
3. Once `Interrupted` is returned, nothing of the run is still awaited (STRATA-SPEC-002's Evict).

#### 10.2 Resuming

`resume` / `ResumeAsync` (and the streaming forms) takes a `HumanSignal`, or `LevelSignals` to address several levels.

1. **Everything that can refuse a resume must be checked before anything is written,** so a refused resume leaves the thread as it was. In order: the run options; admission (section 14); the load; no checkpoint; an unsupported `schema_version`; a `running` thread (`thread '<id>' is running: only a waiting, failed or cancelled thread can be resumed`); an `ended` one; a `completed` one; one already resumed; a wake the thread isn't due for; the graph's identity (section 12); the signals' levels; then every level's own check (a nested level's version, its `strata.hops`, what answers its wait, a route to start at, the overrides fitting the level's state).
2. **Resumable** are `interrupted`, `failed` and `cancelled` checkpoints, each once.
3. **A resume claims the checkpoint it loaded, conditionally.** A run that isn't durable saves it again stamped `resumed_at`; a durable one saves a `running` claim in its place. Either is saved only if the thread's latest sequence is still the one loaded (`save_if_latest`), so of two callers only one resumes, and a thread ended meanwhile stays ended. The loser fails: `checkpoint for thread '<id>' changed before it could be resumed: another resume or end got there first`.
4. **Where it continues.** A level that answers its own boundary takes the reject route on a rejection and the timeout route on a timeout, when it has one, and otherwise `next_node`. A failed or cancelled checkpoint re-enters the node that failed or was stopped, with the state from before it, as attempt 1 and with the same hop number.
5. **Overrides** apply to the innermost level's state, the one a human reviewed; a signal addressed to an outer level applies there.
6. **The decision.** A level that answers its own boundary with a human signal records a `decision` (boundary, approval, reviewer, overrides, `decided_at`), which every node of the level sees until another boundary of the level is answered. Every other resume keeps the decision the checkpoint carries.
7. **Waits.** `signal` / `SignalAsync` answers an event wait of that type; `wake_due` / `WakeDueAsync` wakes timers and times out the waits that are due; `LevelSignals::due` / `LevelSignals.Due` and `event` / `Event` do the same through a resume (`design/42`). A timeout with no route ends the thread with `strata.end_reason` `timed_out` (section 11).

---

### 11. Cancellation and Ending a Thread

The rules are `design/17` and `design/28`.

1. **A run is cancelled** through its token (Rust `RunOptions::with_cancellation`, .NET the `CancellationToken` argument) or when its deadline passes (`with_deadline` / `RunOptions.Deadline`). The engine checks the token before each node and races each attempt against it.
2. **A cancelled run ends `Cancelled`** at the node that was running or about to start, with the state before it, after saving a `cancelled` checkpoint whose `next_node` is that node, so a resume re-enters it. A run started already cancelled runs nothing and writes that checkpoint at the node it would have run. Dropping the Rust future is not a cancellation: it persists nothing.
3. **`CancelReason`:** `Requested` (the token), `Deadline`, `Ended` (`end` returned it) and `LeaseLost` (section 13). `LeaseLost` wins over the others.
4. **`end` / `EndAsync`** ends a thread where it stands. An `interrupted`, `failed`, `cancelled` or `running` thread gets an `ended` checkpoint at every level (`next_node` null, `wait` null, the state, decision and identity kept, `strata.end_reason` `requested` and `strata.ended_by` when given), saved conditionally; on a race it reloads and tries again, up to three times. It returns `Cancelled` with `Ended`. An `ended` thread is ended again with nothing written. A `completed` thread and one resumed and maybe still running are refused, as is a `running` one whose live lease another run holds. An ended thread can't be resumed.

---

### 12. Graph Identity

The rules are `design/31`.

1. **A graph compiled with an id** (`with_graph_id` / `GraphId`, and optionally `with_graph_version` / `GraphVersion`) must write its identity on every checkpoint level it writes. A child graph writes its own.
2. **A thread written by another graph must be refused** by resume, signal, wake, recovery and end, at every level, before anything is written: another id, or another version unless the graph has a migration (`with_migration` / `Migrate`). A level with no identity is taken by any graph.
3. **A migration** sees the level as stored and returns the level to continue, or refuses it. The engine gives the result this graph's identity and keeps its thread id. It runs before anything is written, and must be pure.
4. `owns` / `Owns` says whether a graph takes a thread, by its outermost level.

---

### 13. Leases and Recovery

The rules are `design/32`, `33` and `43`, and STRATA-SPEC-005 section 10.

1. **A run with a lease** (`RunOptions::with_lease(LeaseOptions)` / `RunOptions.Lease`) must take the thread's lease at the outermost level before its first save: a fresh run after `RunStarted`, a resume, recovery or end after every refusal and before its claim. A lease another owner holds refuses the run with `Failed`, `thread '<id>' is held by '<owner>' until <time>`, and nothing is written.
2. **Every save is made under the lease,** which is renewed every third of its ttl. If another owner takes the thread, or no renewal succeeds for a whole ttl, the run's token is cancelled, nothing more is written, and the run ends `Cancelled` with `LeaseLost`.
3. **The lease is released when the run returns,** however it ends.
4. **Recovery** (`recover` / `RecoverAsync`, and `recover_stale` / `RecoverStaleAsync` for many threads) continues a durable thread whose run died. It must refuse a graph that isn't durable, a thread that isn't `running`, and a thread whose live lease another run holds. It claims the thread with the loaded checkpoint saved again, `strata.recoveries` one higher, only if the thread's latest sequence is still the one it loaded, and then runs the node in flight again (STRATA-SPEC-005, section 10.1). A thread another version wrote is migrated once (section 12): `recover_stale` hands the recovery the level as migrated, with the sequence it loaded, so the run starts at the migrated level's node with its metadata.

---

### 14. The Scheduler

The rules are `design/40` and `design/49`.

1. **A run with a scheduler** (`RunOptions::with_scheduler` / `RunOptions.Scheduler`, `RunSchedulerOptions`) must wait for a slot after its options are checked and before anything else: no load, no write, no `RunStarted`, no span.
2. **Slots go by priority** (`with_priority` / `Priority`, higher first, first come first served within one), within the reserved slots (`with_reservation` / `Reservations`) and per-tenant limits. The queue is bounded, and a full queue sheds its lowest-ranked run.
3. **A run it doesn't admit ends `NotAdmitted`** (Rust `Failed { error: StrataError::NotAdmitted { reason, waited } }`, .NET `NotAdmitted(Reason, Waited) : Failed`) with `QueueFull`, `Shed`, `QueueTimeout`, `Cancelled`, `Deadline` or `Closed`, and the message `run not admitted: <why>`. **Nothing was loaded or written,** so the call can be made again.
4. **The slot is held until the run returns.** `end` takes no slot.

---

### 15. Results

`GraphExecutionResult` (FR-SG-06) is a closed set in both engines: a Rust `#[non_exhaustive]` enum with struct variants, a .NET record hierarchy whose refinements derive from `Failed`.

| Result | Rust | .NET | Persisted when it is returned |
|:--|:--|:--|:--|
| Completed | `Completed { state }` | `Completed(State)` | Durable: a `completed` checkpoint. Otherwise nothing. |
| Interrupted | `Interrupted { thread_id, suspended_node, next_node, frozen_state, waiting_at, wait }` | `Interrupted(ThreadId, SuspendedNode, NextNode, FrozenState, WaitingAt) { Wait }` | An `interrupted` checkpoint. |
| Node failed | `Failed { error: StrataError::NodeFailed { node, attempts, message } }` | `NodeFailed(Node, Attempts, Message) : Failed` | A `failed` checkpoint at the node. |
| Hop limit | `Failed { error: StrataError::HopLimitExceeded { node, hops, limit } }` | `HopLimitExceeded(Node, Hops, Limit) : Failed` | A `failed` checkpoint, `error_kind` `hop_limit`. |
| Not admitted | `Failed { error: StrataError::NotAdmitted { reason, waited } }` | `NotAdmitted(Reason, Waited) : Failed` | Nothing, and nothing was loaded. |
| Routing gap | `Failed { error: StrataError::NoMatchingEdge(node) }` | `NoMatchingEdge(Node) : Failed` | Nothing, or in a durable run `failed` in place of the last `running`. |
| Other failure | `Failed { error }`: `ExecutionAborted`, `NodeNotFound`, `Store`, `InvalidOptions` | `Failed(Message)`; a store's exception propagates | A refusal: nothing. A thread with no checkpoint is one, for a resume, an end and a recovery alike: Rust `ExecutionAborted`, .NET `Failed`, both `no checkpoint found for thread '<id>'`. A node the run can't execute (`NodeNotFound`): nothing, or in a durable run `failed` in place of the last `running`. |
| Cancelled, `Requested` or `Deadline` | `Cancelled { thread_id, node, reason, state, stopped_at }` | `Cancelled(ThreadId, Node, Reason, State, StoppedAt)` | A `cancelled` checkpoint. |
| Cancelled, `Ended` | as above | as above | An `ended` checkpoint, or nothing for a thread already ended. |
| Cancelled, `LeaseLost` | as above | as above | Nothing: the thread is another owner's. |

1. **`Cancelled` is not a `Failed`.** A cancellation is not a failure (section 4.3).
2. **`Interrupted.waiting_at` and `Cancelled.stopped_at`** name one node per level, from the outermost in.
3. **A Rust panic and a .NET exception that isn't a node failure** propagate instead of returning a result (section 4.3, rule 5).
4. Rust's `GraphExecutionResult` has the accessors `state()`, `into_state()`, `error()`, `thread_id()` and `is_completed()`; `state()` is a completed run's final state only, as .NET's `Completed.State` is.

---

### 16. Events and Streaming

Run events, spans and metrics are `design/18`'s; stream chunks are STRATA-SPEC-001's. This section says only where the loop emits them relative to its checkpoints.

1. **Every `NodeStarted` gets exactly one `NodeCompleted`,** however the node ends: committed, failed, cancelled, interrupted (its child froze), or a bug.
2. **The order within a run:** `RunStarted`; `LeaseAcquired` when the run has a lease; for each node `NodeStarted`, a `RetryScheduled` before each retry, then `NodeCompleted`; then any `CheckpointSaved` that node's outcome writes; for a fallback, the fallback's own `NodeStarted`. A resume records `CheckpointSaved` for its stamp or claim and then `Resumed`; a recovery, `Recovered`. A frozen run ends `CheckpointSaved`, `Interrupted`, `RunCompleted`; every run ends with `RunCompleted`.
3. **A failure is recorded before its checkpoint:** `NodeCompleted` (failed), then `CheckpointSaved`. The hop limit's `HopLimitExceeded` comes between the last node's `NodeCompleted` and the `failed` checkpoint, and the refused node has no `NodeStarted`.
4. **Stream chunks:** `NodeStart` before a node runs (none for a node the hop limit refused); `NodeEnd` after it commits (none for a node that failed, was cancelled, or whose child froze); `Retry` before each retry and `Error` when a node gives up. The engine's own chunks wait for room in a full channel only until the level's token fires. The stream closes when the run ends, however it ends.
5. **A refused run** (bad options, not admitted) records nothing. A `NotAdmitted` run has no span.

---

### 17. Cross-Language Edge Cases & Mitigations

- **One loop, two languages.** Each engine has one execution loop for every way a run starts, and the same per-node steps in the same order (sections 2 and 4). The engines' tests are twins (section 18), and a thread written by one is resumed and recovered by the other in the cross-engine test (STRATA-SPEC-005, section 9).
- **Messages.** The engines write the same message for each failure they share, and a message that reaches a checkpoint (`error`) is part of what the other engine and the CLI read back. Where one doesn't match, section 19 lists it.
- **Clocks.** `created_at`, `resumed_at` and `decided_at` are wall-clock RFC 3339 strings in both. A .NET run's waits, timeouts and `wake_at` use its `TimeProvider`; Rust's use tokio's clock and the `now` its drivers are given.

**Differences already decided.** These follow each language's idiom, were recorded where they were built, and are allowed. A conforming engine may differ from the other in these ways and no other:

| Difference | Rust | .NET | Recorded in |
|:--|:--|:--|:--|
| Refused options | `Failed` (`ExecutionAborted`) or `Err(InvalidOptions)` | `ArgumentException` at the call | `design/52`, R4 |
| When option values are checked | at `compile` | when the value is set | `design/17`, Implementation Status |
| A store's failure during a run | `Failed { error: StrataError::Store(..) }` | the store's exception propagates | `design/52`, R4 |
| A failure no policy manages (a bug) | a panic | an exception that isn't a `NodeException` | `design/04`, `design/17` |
| What can fail in a callback (`items`, `key`, `input`, a join predicate) | only a panic | a `NodeException` too: from `items` or `key` it fails the map, from `input` the item | `design/27` |
| An abandoned async handler or branch | its future is dropped | told through its token, and abandoned | `design/17`, `design/26` |
| A queued sync branch when its group gives up | may never start | starts, and its result is discarded | `design/17` |
| Inline nodes | `add_inline_node`, `add_inline_fallible_node` | none | `design/39` |
| The deadline and the clock | `Instant`; drivers take `now` | `DateTimeOffset`; `RunOptions.TimeProvider` | `design/52`, AR-EX-14 |
| Refusals that name the API | `use run_streaming instead of run` | `use RunStreaming instead of RunAsync` | `design/21` |
| Option names | `CompileOptions`, `with_migration`, `RunSlot` | `CompilationOptions`, `Migrate`, `Admission` | `design/52`, AR-EX-13 |
| A state that can't be serialized when the loop saves it (D4) | `Failed` (`ExecutionAborted`) | the serializer's exception propagates | this spec, section 19 |
| A store failure for one thread during `wake_due` / `recover_stale` (D5) | the thread is skipped, with the reason, and the sweep goes on | the store's exception ends the sweep | `design/29`, `design/33`; this spec, section 19 |
| Which key an override clash names; the type `strata.recoveries` is read as (D12) | the smallest key; `u32` | the first key added; `int` | this spec, section 19 |

---

### 18. Conformance

Three kinds of test show an engine conforms. All run in CI on every pull request (`TESTING.md`).

**Twin tests.** Each rule is pinned by a test in each engine, with the same name: Rust `snake_case` in `rust/strata-core/tests/<file>.rs` (or a unit test in `src/`), .NET the same words in `Pascal_Snake_Case` in `dotnet/tests/Datalium.Strata.Tests/<File>.cs`. The table names each test once, by its Rust name, with both files; where the .NET name differs, it is given.

**Shared fixtures** (`schema/fixtures/`), read by both engines' tests:

- `graph-validation/` pins what `compile` refuses (section 3), with `strata graph validate` (STRATA-SPEC-004);
- `checkpoint-lifecycle/` pins the checkpoint each status is written as (section 7): `interrupted`, `failed`, `cancelled`, `ended`, `running`, nested at every level, with a `decision`, a `wait` and a `graph`;
- `idempotency-key/` pins which node a recovery runs, under which key, with which `IsRecovery` (STRATA-SPEC-005, section 10);
- `scheduler/cases.json` pins admission, priorities, reservations, tenant limits and shedding (section 14).

**The cross-engine test** (STRATA-SPEC-005, section 9) resumes and recovers in one engine the threads the other wrote.

| Rule | Rust | .NET | Tests |
|:--|:--|:--|:--|
| §3 Validation refuses at compile | `src/graph.rs`, `src/validate.rs`, `tests/graph_structure.rs` | `StateGraphTests.cs`, `GraphValidationParityTests.cs`, `GraphStructureTests.cs` | `missing_entry_point_is_rejected`, `orphan_node_is_rejected`, `unguarded_cycle_is_rejected`, `a_guarded_loop_with_no_way_out_is_rejected`, `a_blank_node_or_branch_name_is_rejected_at_every_level`, `a_blank_node_or_branch_name_is_refused_before_the_graph_runs` (Rust at compile, .NET when the name is added); fixtures `graph-validation/` |
| §3 Configuration refused at compile | `src/checkpoint.rs`, `tests/parallel_groups.rs`, `tests/map.rs`, `tests/graph_structure.rs` | `StateGraphRecoveryTests.cs`, `ParallelGroupTests.cs`, `MapTests.cs`, `GraphStructureTests.cs` | `compile_rejects_a_recovery_policy_on_a_node_that_is_not_fallible`, `compile_rejects_a_fallback_that_names_a_missing_node`, `a_child_with_an_interrupt_boundary_is_refused_at_compile_time`, `a_repeated_branch_is_named_where_it_first_repeats`, `of_two_errors_of_one_kind_compile_names_the_first_declared_every_time` |
| §3 Routes are guarded edges, not routing | `src/checkpoint.rs` | `StateGraphRecoveryTests.cs` | `a_fallback_only_node_is_reachable_only_through_the_recovery_policy` |
| §4.1 A plain run refuses a streaming node | `src/checkpoint.rs`, `tests/async_execution.rs` | `StateGraphInterruptionTests.cs` (`Plain_RunAsync_Of_A_Graph_With_A_Streaming_Node_Fails_At_That_Node`), `AsyncExecutionTests.cs` | `plain_run_of_a_graph_with_a_streaming_node_fails_at_that_node`, `a_plain_run_refuses_an_async_streaming_node_before_running_it` |
| §4.2 The node context | `tests/node_context.rs` | `NodeContextTests.cs` | `a_node_sees_the_thread_its_own_name_and_path`, `the_attempt_counts_retries_from_one`, `paths_qualify_subgraph_nodes_and_branches_and_the_thread_is_the_outermost`, `the_idempotency_key_is_the_nodes_even_when_it_is_asked_for_late` |
| §4.3 Retries and fallback | `src/checkpoint.rs` | `StateGraphRecoveryTests.cs` | `a_transient_failure_is_retried_until_it_succeeds`, `exhausted_retries_route_to_the_fallback_with_the_pre_failure_state`, `a_fatal_error_skips_retries_and_goes_straight_to_the_fallback`, `terminal_failure_without_a_fallback_persists_a_failed_checkpoint`, `a_fallible_node_with_the_default_policy_fails_on_the_first_error` |
| §4.3 Backoff and the fallback's `last_failure` | `tests/retry_backoff.rs` | `RetryBackoffTests.cs` | `delays_double_from_initial_and_stop_at_max`, `without_backoff_retries_start_at_once_hint_or_not`, `cancelling_the_run_stops_the_wait`, `the_fallback_sees_why_a_transient_failure_ran_out_of_retries`, `a_failed_checkpoint_records_the_hint_at_every_level` |
| §4.3 Timeouts | `tests/cancellation.rs` | `CancellationTests.cs` | `a_timeout_is_a_transient_failure_that_is_retried`, `an_exhausted_timeout_fails_even_a_plain_node_with_a_failed_checkpoint`, `a_timeout_routes_to_the_fallback_with_the_pre_failure_state`, `a_timeout_abandons_a_sync_node` |
| §4.3 A cancellation is not a failure | `tests/cancellation.rs` | `CancellationTests.cs` | `cancellation_is_not_a_failure_nothing_is_retried_and_no_fallback_runs` |
| §4.3 A bug propagates | `tests/durable_execution.rs` | `DurableExecutionTests.cs` (`An_Exception_Out_Of_A_Node_Leaves_A_Failed_Checkpoint_And_Still_Propagates`) | `a_panic_out_of_a_node_leaves_a_failed_checkpoint_and_still_propagates` |
| §5 Edges, "else", routing gap | `src/checkpoint.rs`, `tests/durable_execution.rs` | `StateGraphInterruptionTests.cs`, `DurableExecutionTests.cs` | `conditional_edge_routes_based_on_runtime_state`, `no_matching_conditional_edge_fails_at_runtime`, `a_routing_gap_at_a_boundary_or_a_wait_fails_before_anything_is_frozen`, `guarded_cycle_terminates_via_its_condition`, `a_routing_gap_leaves_a_failed_checkpoint_that_can_be_resumed` |
| §5 Edge order | `src/checkpoint.rs` | `StateGraphInterruptionTests.cs` | `of_two_matching_edges_the_first_added_is_taken_and_an_edge_after_an_unconditional_one_never_is` |
| §5, §10 Routing at a freeze | `src/checkpoint.rs` | `StateGraphInterruptionTests.cs` | `a_boundary_or_a_wait_routes_as_it_freezes_and_the_resume_goes_where_it_routed`; `a_boundary_or_a_wait_with_no_outgoing_edge_refuses_its_resume_and_writes_nothing` (D14) |
| §6 The hop limit | `tests/hop_limit.rs` | `HopLimitTests.cs` | every test in both files, among them `without_a_limit_a_long_loop_completes_and_checkpoints_carry_no_hop_count`, `a_loop_that_never_exits_is_stopped_before_hop_n_plus_one`, `retries_are_not_hops`, `a_fallback_node_is_a_hop`, `a_parallel_group_and_a_subgraph_are_one_hop_each`, `a_per_run_limit_replaces_the_compiled_one_at_the_outermost_graph_only`, `cancellation_wins_and_a_cancelled_checkpoint_counts_the_hops_before_its_node`, `a_malformed_hop_count_refuses_the_resume_before_anything_is_stamped` |
| §7 The checkpoint policy | `tests/durable_execution.rs` | `DurableExecutionTests.cs` | `a_durable_run_writes_a_checkpoint_before_each_node_and_completes`, `a_run_without_the_policy_writes_nothing_between_nodes`, `a_boundary_writes_an_interrupted_checkpoint_and_no_running_one_after_it`, `a_failed_node_a_cancellation_and_a_hop_limit_leave_their_own_checkpoint`, `fifteen_nodes_write_sixteen_rows_and_none_without_the_policy`, `a_durable_run_writes_what_the_shared_fixtures_hold`; fixtures `checkpoint-lifecycle/` |
| §8 Groups and joins | `tests/parallel_groups.rs`, `tests/group_controls.rs`, `tests/group_joins.rs` | `ParallelGroupTests.cs`, `GroupControlsTests.cs`, `GroupJoinTests.cs` | every test in the three pairs, among them `first_success_reduces_as_soon_as_one_branch_succeeds_and_cancels_the_rest` |
| §8 The predicate, and a bug ending a group | `tests/group_joins.rs` | `GroupJoinTests.cs` | `the_predicate_is_asked_once_per_success_until_the_join_is_decided_and_never_after`, `a_predicate_that_fails_as_a_bug_propagates_after_every_branch_completes`, `a_bug_in_a_branch_that_settled_as_the_group_gave_up_propagates_after_every_branch_completes`, `branches_that_settled_as_the_group_gave_up_are_reported_in_declaration_order` |
| §8 Maps | `tests/map.rs` | `MapTests.cs` | every test in both files, among them `a_retried_map_reruns_every_item`, `the_default_concurrency_limit_is_eight`, `an_item_whose_child_fails_other_than_at_a_node_is_named_with_the_childs_message` |
| §8 A map item's timeout | `tests/map.rs` | `MapTests.cs` | `an_item_timeout_times_out_only_that_item`, `an_item_whose_child_succeeds_as_its_timeout_fires_counts_as_succeeded`, `an_item_whose_child_winds_down_cancelled_after_its_timeout_times_out` |
| §8 A map as a node | `tests/map.rs` | `MapTests.cs` | `a_maps_own_timeout_winds_its_items_down_and_fails_it_transiently`, `a_map_that_is_an_interrupt_boundary_freezes_after_its_items_and_resumes_past_them`, `a_map_that_fails_goes_to_its_fallback_with_the_state_from_before_it`, `a_quorum_above_the_item_count_is_decided_before_any_item_starts`, `first_matching_on_a_map_is_decided_by_the_first_item_that_matches_and_winds_the_rest_down`, `without_cancelling_siblings_a_failed_map_lets_its_running_items_finish_and_starts_no_more` |
| §8 A group and a map are one checkpoint | `tests/durable_execution.rs` | `DurableExecutionTests.cs` | `a_parallel_group_and_a_map_are_one_checkpoint_each`, `a_crash_inside_a_group_or_a_map_runs_every_branch_and_item_again` |
| §9 Subgraphs | `tests/subgraphs.rs`, `tests/nested_interrupts.rs`, `tests/subgraph_streaming.rs` | `SubgraphTests.cs`, `NestedInterruptTests.cs`, `SubgraphStreamingTests.cs` | every test in the first two pairs, among them `the_output_mapper_receives_the_state_the_node_started_with`, `a_transient_child_failure_is_transient_to_the_parent_and_a_retry_reruns_the_whole_child`, `a_child_routing_gap_is_a_fatal_failure`, `a_checkpoint_nesting_a_child_under_a_node_that_is_not_a_subgraph_is_refused`; and `a_resume_that_reaches_a_streaming_child_node_fails_there_like_a_flat_graph` (a child failure that isn't a node failure, in full) |
| §9 A subgraph's timeout and cancellation | `tests/cancellation.rs` | `CancellationTests.cs` | `a_subgraph_nodes_timeout_fails_it_and_nests_where_the_child_stopped`, `cancelled_inside_a_subgraph_nests_the_childs_checkpoint_and_resumes_there` |
| §10 Freezing and resuming | `src/checkpoint.rs`, `tests/nested_interrupts.rs`, `tests/human_signals.rs` | `StateGraphInterruptionTests.cs`, `StateGraphRecoveryTests.cs`, `NestedInterruptTests.cs`, `HumanSignalTests.cs` | `run_freezes_at_the_interrupt_boundary_and_flushes_to_the_store`, `resume_injects_field_overrides_and_completes_the_graph`, `resume_without_a_checkpoint_fails`, `resume_of_an_already_resumed_checkpoint_fails` (its message in full), `a_completed_checkpoint_cannot_be_resumed`, `a_failed_checkpoint_can_only_be_resumed_once_per_failure`, `a_rejection_continues_at_the_reject_route`, `a_signal_built_with_an_initializer_records_its_reviewer` (Rust's initializer is `HumanSignal::new`) |
| §10 Waits, signals and wakes | `tests/event_waits.rs`, `tests/wake_through_resume.rs` | `EventWaitTests.cs`, `WakeThroughResumeTests.cs` | every test in both pairs, among them `the_wrong_answer_to_a_wait_is_refused_and_writes_nothing` (every refusal in full) and `a_timed_out_end_that_loses_its_race_writes_nothing` |
| §11 Cancellation | `tests/cancellation.rs` | `CancellationTests.cs` | `cancelling_during_a_node_persists_a_cancelled_checkpoint_at_that_node`, `a_run_started_already_cancelled_runs_nothing`, `the_deadline_ends_the_run_as_cancelled_with_reason_deadline`, `a_cancelled_thread_resumes_once_at_the_node_it_stopped`; fixtures `checkpoint-lifecycle/cancelled*.json` |
| §11 Ending a thread | `tests/end_thread.rs` | `EndThreadTests.cs` | every test in both files, among them `an_end_that_loses_three_races_in_a_row_gives_up_and_writes_nothing` |
| §12 Graph identity | `tests/graph_identity.rs` | `GraphIdentityTests.cs` | every test in both files |
| §12, §13 Identity and migration on the durable paths | `tests/durable_execution.rs` | `DurableExecutionTests.cs` | `a_durable_graph_writes_its_identity_on_running_completed_and_claim_checkpoints`, `a_migration_through_recover_stale_runs_once_and_the_recovery_starts_at_the_migrated_level`, `a_migration_through_recover_or_end_runs_once_and_writes_the_new_identity` (.NET `A_Migration_Through_RecoverStaleAsync_…`, `A_Migration_Through_RecoverAsync_Or_EndAsync_…`) |
| §13 Leases | `tests/thread_leases.rs` | `ThreadLeaseTests.cs` | every test in both files, among them `a_run_that_fails_releases_its_lease_and_so_does_one_whose_bug_propagates` and `bad_lease_options_are_refused_before_the_run_starts` (each refusal's text) |
| §13 Recovery | `tests/durable_execution.rs` | `DurableExecutionTests.cs` | `a_crash_mid_run_is_recovered_and_the_node_in_flight_runs_again_with_the_same_key`, `a_recovery_is_refused_without_the_policy_for_another_graphs_thread_and_for_no_thread`, `a_live_lease_refuses_a_recovery_with_or_without_a_lease_of_its_own`, `of_two_recoveries_one_runs`, `the_driver_refuses_a_graph_without_the_policy_and_a_recovery_limit_of_zero`, `every_idempotency_key_fixture_holds` (.NET `An_Idempotency_Key_Fixture_Holds`); fixtures `idempotency-key/` |
| §14 The scheduler | `tests/scheduler.rs`, `tests/scheduler_engine.rs` | `Scheduling/RunSchedulerTests.cs`, `Scheduling/SchedulerEngineTests.cs` | `every_shared_case` (.NET `Shared_case`), and every test in `scheduler_engine.rs`, among them `a_run_not_admitted_reads_as_its_refusal` (D13); fixtures `scheduler/` |
| §14 The six refusal messages | `src/scheduler.rs` | `Scheduling/RunSchedulerTests.cs` | `a_refusal_reads_the_same_in_both_engines` |
| §15 A thread with no checkpoint | `src/checkpoint.rs`, `tests/end_thread.rs`, `tests/durable_execution.rs`, `tests/run_events.rs` | `StateGraphInterruptionTests.cs`, `EndThreadTests.cs`, `DurableExecutionTests.cs`, `RunEventsTests.cs` | `resume_without_a_checkpoint_fails`, `an_unknown_thread_is_refused`, `a_recovery_is_refused_without_the_policy_for_another_graphs_thread_and_for_no_thread`, `a_thread_with_no_checkpoint_is_refused_with_its_message_once_by_resume_end_and_recover` |
| §16 Events | `tests/run_events.rs`, `tests/hop_limit.rs` | `RunEventsTests.cs`, `HopLimitTests.cs` | `a_flat_run_with_a_retry_and_a_boundary_emits_the_documented_sequence`, `a_subgraph_boundary_and_its_resume_emit_the_documented_sequence`, `a_refused_streaming_node_is_started_and_completed_as_failed`, `the_trip_is_a_run_event_between_the_last_node_and_the_checkpoint`, `a_streaming_run_sends_nothing_for_the_refused_node` |
| §14, §16 A run not admitted has no span | `tests/telemetry.rs` | `TelemetryTests.cs` | `every_run_mode_not_admitted_makes_no_span` |
| §16 Streaming | `src/checkpoint.rs`, `tests/cancellation.rs` | `StateGraphInterruptionTests.cs`, `StateGraphRecoveryTests.cs`, `CancellationTests.cs` | `run_streaming_emits_tokens_and_lifecycle_chunks_and_completes`, `run_streaming_emits_an_error_chunk_when_a_fallible_node_gives_up`, `a_cancelled_stream_ends_with_no_node_end_for_the_stopped_node` (.NET `RunStreaming_Emits_Tokens_And_Lifecycle_Chunks_And_Completes`, `RunStreaming_Emits_An_Error_Chunk_When_A_Fallible_Node_Gives_Up`, `A_Cancelled_Stream_Ends_With_No_NodeEnd_For_The_Stopped_Node`) |

A rule changed in one engine must come with its twin test changed in the other, in the same pull request. A rule pinned in one engine only, or in neither, is listed in section 19.

---

### 19. Differences Found, and the Decisions

Writing this spec found the differences and test gaps below. None changes a wire format. Each was decided on 2026-11-30: D1–D3 and D6–D11 are fixed in both engines before `1.0.0-rc.1`, each fix bringing the tests for its own gaps; D4, D5 and D12 are allowed differences, now in section 17's table; the remaining test gaps get their tests in one pull request before `1.0.0-rc.1`. A fix that lands updates this section and the rule it changes: D1, D2, D3, D6, D7, D8, D9, D10 and D11 are fixed, and every test gap, T1 to T11, is closed. The tests that closed them found two more differences, D13 and D14, decided and fixed in the same pull request. Line numbers are at `0e592d6`, and D13's and D14's at `55252dc`. "Run" means confirmed by a throwaway program run against both engines; "read" means confirmed by reading both code paths.

#### Behaviour that differs between the engines

**D1. A routing gap is a typed error in Rust only.** FR-SG-02 says no match fails the run with `NoMatchingEdge`.
- Rust: `StrataError::NoMatchingEdge(node)` (`rust/strata-core/src/checkpoint.rs:3219`, `lib.rs:214`).
- .NET: a plain `Failed("no outgoing edge condition matched for node '<node>'")` (`dotnet/src/Datalium.Strata/Graph/CompiledGraph.Interruption.cs:1525` and `:1592`), so a caller can only match the message. The message is the same in both. (Run.)
- Options: (a) add `GraphExecutionResult<TState>.NoMatchingEdge(string Node) : Failed` in .NET, as `NodeFailed` is; (b) record it as an allowed difference.
- **Recommendation: (a).** It is additive (code matching `Failed` still catches it), so it can land before rc.1 or in a 1.x.
- **Fixed** (this pull request): .NET returns `GraphExecutionResult<TState>.NoMatchingEdge(Node) : Failed` from both sites, after a node commits and at a boundary or wait as it freezes, with the same message; a subgraph child's routing gap still fails its node fatally with that message (sections 5 and 15).

**D2. A resume, end or recovery of a thread with no checkpoint.**
- Rust: `StrataError::NodeNotFound("no checkpoint found for thread '<id>'")` (`checkpoint.rs:1608`, `:3320`, `:3545`). Its `Display`, which the run event, the span and the logs carry, wraps the message again: `node 'no checkpoint found for thread '<id>'' not found` (`observability.rs:2621`).
- .NET: `Failed("no checkpoint found for thread '<id>'")` (`CompiledGraph.Interruption.cs:367`, `CompiledGraph.End.cs:71`, `CompiledGraph.Recovery.cs:102`). (Run.)
- Options: (a) Rust returns `ExecutionAborted` with the .NET message, as for its other refusals; (b) keep `NodeNotFound` but give it the plain message; (c) record it.
- **Recommendation: (a), before rc.1:** it changes what a Rust caller matches, which rc.1 is the last chance to do. The doubled text is a defect either way.
- **Fixed** (this pull request): Rust returns `ExecutionAborted("no checkpoint found for thread '<id>'")` from all three paths, the text .NET's `Failed` has, and the run event and span carry it once. `NodeNotFound` is left for a node the run can't find (section 15).

**D3. A subgraph's child that fails for a reason other than a node failure.** The message goes into the parent's `failed` checkpoint (`error`), so the other engine and the CLI read it.
- Rust: `subgraph '<name>' failed: <Debug of the error>`, e.g. `subgraph 'Work' failed: ExecutionAborted("node 'Talk' is a streaming node …")` (`rust/strata-core/src/subgraph.rs:260`).
- .NET: `subgraph '<name>': <message>`, e.g. `subgraph 'Work': node 'Talk' is a streaming node …` (`dotnet/src/Datalium.Strata/Graph/Subgraph.cs:164-165`). A map item's failure (no subgraph name) differs the same way. (Run.)
- Options: (a) Rust uses the error's message (`observability::error_message`) and .NET's form; (b) record it.
- **Recommendation: (a).** The tests check only substrings (`subgraph_streaming.rs`, `SubgraphStreamingTests.cs`), which is why it survived; the fix pins the full text in both.
- **Fixed** (this pull request): Rust uses the error's message in .NET's form, `subgraph '<name>': <message>`, and a map item's is the message alone; the tests pin the full text in both engines (section 9, rule 5).

**D4. A state that can't be serialized when the loop saves it** (before a durable run's first node, after a node, at a freeze, a failure, a cancellation, a subgraph's progress).
- Rust: `Failed { error: ExecutionAborted("failed to persist state …" / "failed to freeze state …") }` (`checkpoint.rs:1415`, `:2488`, `:2555`, `:2605`, `:2731`, `:2956`, `:3028`, `:3097`, `:3147`), then a durable run's `failed` in place of its `running`.
- .NET: `JsonSerializer.SerializeToNode` throws out of the run (`CompiledGraph.Interruption.cs:92`, `:1124`, `:1288`, `:1323`, `:1536`, `:1575`, `:1601`). (Read.)
- Options: (a) .NET catches it and returns `Failed`; (b) record it as an allowed difference, as `design/52` R4 did for a store's failure.
- **Recommendation: (b).** It is a failure outside the graph, which is what .NET reports with an exception.
- **Decided: recorded as an allowed difference (section 17).**

**D5. A store failure for one thread during a sweep** (`wake_due` / `WakeDueAsync`, `recover_stale` / `RecoverStaleAsync`).
- Rust skips the thread and goes on: `its checkpoint can't be loaded: …` (`checkpoint.rs:4053-4058`, `:3772`), `its lease can't be read: …` (`:3757`), and a store failure inside a recovered run is that thread's `Failed { Store }` in the report.
- .NET lets the exception out of the sweep (`CompiledGraph.Waits.cs:146`, `CompiledGraph.Recovery.cs:338-358`), and a recovered run's store exception stops the sweep once the runs in flight finish (`:240-250`, `:315`). `design/33` documents this for `recover_stale`; nothing does for `wake_due`. (Read.)
- Options: (a) .NET skips the thread as Rust does; (b) record it, and say it in `design/29` as `design/33` does.
- **Recommendation: (b),** for the same reason as D4, unless operators need a sweep to survive one bad thread, in which case (a).
- **Decided: recorded as an allowed difference (section 17).**

**D6. `recover_stale` with a migration.**
- Rust passes the migrated checkpoint into the recovery (`checkpoint.rs:3796-3817`).
- .NET migrates to check the thread (`CompiledGraph.Recovery.cs:388`) but passes the stored one (`:401`), so the recovery migrates it again (`CompiledGraph.Interruption.cs:470`): the migration runs twice per thread, and `RunStarted`'s node and the adopted run metadata are the stored level's, not the migrated one's. .NET's own wake driver passes the migrated one (`CompiledGraph.Waits.cs:174`). (Read.)
- Options: (a) .NET passes the migrated checkpoint; (b) record it.
- **Recommendation: (a).** A migration must be pure, so the outcome is the same today, but the events differ and the fix is one line. No test covers a migration through a recovery in either engine (T10).
- **Decided: fix before `1.0.0-rc.1`, as recommended.**
- **Fixed** (this pull request): .NET's `RecoverStaleAsync` hands the recovery the migrated checkpoint with the sequence it loaded, so the migration runs once per thread and `RunStarted`'s node and the adopted metadata are the migrated level's; the claim is still conditional on that sequence (section 13, rule 4). Twin tests now cover a migration through `recover_stale`, `recover` and `end`, and the identity on `running`, `completed` and claim checkpoints.

**D7. A `FirstMatching` join's predicate.**
- Rust calls it for every success it records, also after the join is decided (`rust/strata-core/src/parallel.rs:883-890`); .NET only before (`dotnet/src/Datalium.Strata/Graph/FanOutRunner.cs:274`).
- A predicate that fails: in Rust only a panic, which unwinds and completes every branch's events; in .NET a `NodeException` from it becomes the group's recovery-managed failure, and another exception leaves the other branches without `BranchCompleted` (`FanOutRunner.cs:176`; `Observability/RunTelemetry.cs` has no fallback for an unfinished branch). (Read.)
- Options: (a) both call the predicate only before the join is decided, and treat a throwing predicate as a bug that still completes every branch; (b) record it.
- **Recommendation: (a)** for the call count and the events; the `NodeException` case can be recorded as .NET idiom.
- **Decided: fix before `1.0.0-rc.1`, as recommended.**
- **Fixed** (this pull request): Rust asks the predicate only until the join is decided, as .NET did. A predicate that fails as a bug ends the group as a branch's bug does (section 8, rule 12): every branch that started is completed, then it propagates; in Rust the panic is caught and re-raised that way, in .NET the exception is rethrown. A `NodeException` from a .NET predicate still fails the group (section 17), now after completing every branch too.

**D8. Branches that had already settled when a group gives up.**
- A branch that panicked or threw a bug just before the give-up: Rust re-raises it (`parallel.rs:995-1006`), so the run panics although the join was met; .NET drops it, unreported, and that branch gets no `BranchCompleted` (`FanOutRunner.cs:341-364`, `:372`).
- The order such branches are reported in: .NET declaration order (`FanOutRunner.cs:356`), as `design/26` says; Rust the order they settled in (`parallel.rs:996`). (Read.) Both need two branches to settle in the same instant.
- Options: (a) both re-raise the bug and report in declaration order; (b) record it.
- **Recommendation: (a).** A bug should never be swallowed, and event order is cheap to make the same.
- **Decided: fix before `1.0.0-rc.1`, as recommended.**
- **Fixed** (this pull request): .NET reports such a branch as failed and rethrows its bug once every branch that started is completed, as Rust re-raised it; Rust records the settled branches in declaration order, as .NET did, so their `BranchCompleted` events come in the same order (section 8, rules 5 and 12).

**D9. A map item that succeeds as its own `item_timeout` / `ItemTimeout` fires.**
- Rust reports it `TimedOut` whatever its child returned (`parallel.rs:838-842`).
- .NET reports it `Succeeded` (`FanOutRunner.cs:465`, `:481`), as `design/27` says. (Read.)
- Options: (a) Rust counts a success as a success; (b) record it.
- **Recommendation: (a).** The work is done and its result is in hand.
- **Decided: fix before `1.0.0-rc.1`, as recommended.**
- **Fixed** (this pull request): Rust counts an item whose child completed as its timeout fired as succeeded, and its state reaches the reducer; a child that stopped any other way is timed out, or cancelled if its siblings were told to stop too, as .NET decides it (section 8, rule 8).

**D10. A blank node or branch name.**
- .NET refuses a null, empty or whitespace name when it is added (`StateGraph.cs:90` and every `Add*`; `ParallelBranches.cs:60`).
- Rust accepts it (`graph.rs:398-412`, `parallel.rs:114-120`): a node named `""` compiles and runs, and a branch named `""` runs at path `G/` with the key `t/G/#1`, which STRATA-SPEC-005's key grammar (a segment of one or more characters) doesn't allow. The validator checks neither, so `strata graph validate` accepts both. (Run.)
- Options: (a) the shared validator reports a blank node or branch name as `STRATA_ERR_INVALID_NAME`, with a fixture in `graph-validation/`, so both engines and the CLI refuse it; (b) only Rust's builder refuses it; (c) record it.
- **Recommendation: (a), before rc.1.** It is a refusal that could break a graph that compiles today, which is rc.1's to make.
- **Fixed** (this pull request): both validators report a node or branch name that is empty or only whitespace as `STRATA_ERR_INVALID_NAME`, beside the `/` check, with one text in both engines; the fixture `graph-validation/blank-name.json` is read by both engines and the CLI. .NET's builder still refuses one when it is added (STRATA-SPEC-004, "Implementation Status").

**D11. Which configuration error `compile` reports first.**
- A duplicate branch name: Rust names the first repeat (`graph.rs:1057-1063`), .NET the first name that has a duplicate (`StateGraph.cs:866-870`): for branches `a, b, b, a`, `'b'` against `'a'`.
- Rust walks groups in `HashMap` order (`graph.rs:1050`), so with two bad groups which one it names can change from run to run. The order of the categories differs too (`graph.rs:1043-1149`, `StateGraph.cs:850-911`). (Read.)
- Options: (a) both check in node order and name the first repeat; (b) record that the first error is unspecified.
- **Recommendation: (a) for Rust's `HashMap` order,** which isn't deterministic; (b) for the rest.
- **Fixed** (this pull request): both engines check groups, recovery policies and timeouts in node declaration order, then names that aren't nodes in ordinal order, and name a duplicate branch where it first repeats; the order of the kinds of check stays unspecified (section 3, rule 4).

**D12. Smaller differences.**
- An override given as both a string and a typed value: Rust names the smallest such key (`checkpoint.rs:177-184`), .NET the first in insertion order (`dotnet/src/Datalium.Strata/Interruption/HumanSignal.cs:87-91`).
- `strata.recoveries` is read as a `u32` in Rust (`recovery.rs:35-43`) and an `int` in .NET (`dotnet/src/Datalium.Strata/Graph/Recovery.cs:101-107`), so a value above 2³¹−1 reads differently.
- **Recommendation: record both.** Neither is reachable in practice.
- **Decided: recorded as an allowed difference (section 17).**

**D13. A Rust run's `NotAdmitted` error doesn't read as its refusal.** Found by the tests of the pull request that closed T1 to T11.
- Rust: `StrataError::NotAdmitted { reason, waited }` (`rust/strata-core/src/lib.rs:246`) has no arm in `observability::error_message` (`observability.rs:2645`), so its `Display`, which a caller reads from `result.error()` and logs, is the `Debug` form: `NotAdmitted { reason: QueueFull, waited: 3.4µs }`. The variant's doc comment points to `scheduler::NotAdmitted`, whose `Display` is the message (`scheduler.rs:79-83`); the drivers' skip reasons use that one, so they read right.
- .NET: `NotAdmitted(Reason, Waited) : Failed(MessageFor(Reason))` (`dotnet/src/Datalium.Strata/Interruption/GraphExecutionResult.cs:78-88`): the run's `Message` is `run not admitted: the scheduler's queue is full`, as section 14, rule 3 says. (Run: `a_run_not_admitted_reads_as_its_refusal`, which passed in .NET and failed in Rust.)
- No run event or span carries it, since a run not admitted makes neither (section 16, rule 5); it reaches a caller and their logs.
- Options: (a) `error_message` gives `NotAdmitted` the refusal's message, `run not admitted: <why>`, as it does `HopLimitExceeded`'s; (b) record it.
- **Recommendation: (a).** It is one arm, it changes no API and no wire format, and the `Debug` form carries a duration that differs from run to run. It can land before rc.1 or in a 1.x.
- **Decided** (2026-11-30): (a).
- **Fixed** (this pull request): Rust's `error_message` reads `StrataError::NotAdmitted` as `scheduler::NotAdmitted`'s message, `run not admitted: <why>`, the text .NET's `NotAdmitted.Message` has (section 14, rule 3); the twin test runs in both engines.

**D14. The text that refuses a resume with no node to start at.** Found by the same tests.
- A boundary or a wait with no outgoing edge freezes with no `next_node` (section 5, rule 4), and a resume of it is refused in both engines before anything is written (section 10.2, rule 1, "a route to start at"), with different texts:
- Rust: `checkpoint for thread '<id>' has no next_node to resume from` (`rust/strata-core/src/checkpoint.rs:2165`).
- .NET: `checkpoint for thread '<id>' has no next node to resume from` (`dotnet/src/Datalium.Strata/Graph/CompiledGraph.Interruption.cs:735`). (Run: `a_boundary_or_a_wait_with_no_outgoing_edge_refuses_its_resume_and_writes_nothing`, which passed in Rust and failed in .NET.)
- Options: (a) one text in both, `next_node`, the checkpoint's field, as the refusals beside it name `schema_version` and `strata.hops`; (b) one text in both, `next node`; (c) record it.
- **Recommendation: (a),** which changes .NET's text by one character. That such a resume is refused at all was decided by `design/21` ("A boundary with no outgoing edge"): an approval is refused, and a rejection with a route continues at it.
- **Decided** (2026-11-30): (a).
- **Fixed** (this pull request): .NET refuses it with Rust's text, `checkpoint for thread '<id>' has no next_node to resume from`, which supersedes `design/21`'s "error wording stays each engine's own" (its Implementation Status); the twin test runs in both engines, and `a_boundary_with_no_outgoing_edge_refuses_an_approval_and_routes_a_rejection` asserts the full text in both.

#### Rules pinned in one engine only, or in neither

None remain. T1 to T11 are closed, each by twin tests in both engines (section 18): T7 and T10 with the fixes for D6 to D9, the others by a pull request of tests alone, which changed no behaviour (Implementation Status).

---

### 20. Requirement Changes

| ID | Change |
|:---|:-------|
| FR-SG-01 to FR-SG-13 | None. This spec states them normatively, from what both engines do |
| FR-SG-02 | None. .NET gained a `NoMatchingEdge` result before `1.0.0-rc.1` (D1, fixed) |
| FR-SG-07 | None. No default hop limit, and no 1.x release may add one (section 6) |
| FR-SG-08 | Wording: a `NodeContext` has no deadline of its own. The deadline reaches a node through its cancellation token (section 4.2) |
| OI-006 | Resolved. The open decisions (section 19) are decided one by one |
| OI-007 | Resolved by `TESTING.md` |

---

## ✅ Implementation Status (2026-11-30)

Written after the build, from both engines' code at `0e592d6`. It changes no behaviour, no API and no wire format.

**How it was written:** each rule was read in both engines' code paths, not taken from a design doc, and each difference found was checked against the other engine's code. D1, D2, D3 and D10 were confirmed by a throwaway program run against each engine's sources, outside the repository; the rest by reading. The conformance table's tests were matched to their twins by name.

**Design docs corrected with it** (their wording only; nothing they describe changed):

- `design/14`: a branch failure fails the group at once only under the default join and options.
- `design/15`: a child failure's checkpoint nests the child's, and a resume re-enters it; a retry of a resumed child re-enters the same checkpoint.
- `design/16`: a durable resume claims with a `running` checkpoint; a checkpoint's version is the lowest that can say what it holds; the resume functions' names.
- `design/21`: `RouteFor` / `route_for`, not `RejectRouteFor` / `reject_route_for`.
- `design/26`: the predicate's call count, the order of the branches reported at a give-up, and the runner's name.
- `design/27`: what a `NodeException` from `items`, `key` or `input` does in .NET, and the item-timeout race.
- `design/28`: an ended checkpoint's version is `1.4.0` or higher.
- `design/49`: the Rust twin of the .NET cancelled-run test exists.
- STRATA-SPEC-002: the checkpoint store is asynchronous.

**Changed 2026-11-30, for `1.0.0-rc.1`: D1, D2, D3, D10 and D11 fixed** in both engines, each with twin tests (section 19). What changed:

- **D1:** .NET's `GraphExecutionResult<TState>.NoMatchingEdge(Node)`, a `Failed`, for a routing gap (sections 5 and 15). Additive.
- **D2:** Rust's resume, end and recovery of a thread with no checkpoint return `ExecutionAborted` with .NET's message, not `NodeNotFound`, whose `Display` doubled it (section 15). A Rust caller that matched `NodeNotFound` for it must match `ExecutionAborted`.
- **D3:** Rust's subgraph child failure that isn't a node failure reads `subgraph '<name>': <message>`, and a map item's is the message alone, as in .NET (section 9). The text goes into the parent's `failed` checkpoint; no wire format changes.
- **D10:** both validators refuse a blank node or branch name, `STRATA_ERR_INVALID_NAME`, with a shared fixture (STRATA-SPEC-004). A Rust graph with one no longer compiles.
- **D11:** both engines check configuration in node declaration order and name the first repeated branch (section 3, rule 4).

**Mutation checks** (break the fix, run the tests, restore it), with the number of tests that failed:

| Fix | Broken how | Rust | .NET |
|:--|:--|:--|:--|
| D1 | .NET's two sites return a plain `Failed`; Rust's `NoMatchingEdge` replaced by `ExecutionAborted` with the same text | 3 | 4 |
| D2 | Rust's three sites back to `NodeNotFound`; .NET's three messages changed to the doubled text | 5 | 7 |
| D3 | Rust back to `subgraph '<name>' failed: <Debug>`; .NET changed to the same form | 3 | 3 |
| D10 | The blank check removed from each validator | 2 | 1 |
| D11 | Rust back to hash order; .NET back to dictionary order and the first duplicated name | 1 | 2 |

**Changed 2026-11-30, for `1.0.0-rc.1`: D6, D7, D8 and D9 fixed, and the test gaps T7 and T10 closed,** in both engines, with twin tests (section 19). What changed:

- **D6:** .NET's `RecoverStaleAsync` continues the migrated checkpoint: one migration per thread, and the run starts at the migrated level (section 13, rule 4).
- **D7:** Rust asks a `FirstMatching` predicate only until the join is decided; a .NET predicate that throws completes every branch before its exception propagates (section 8, rules 4 and 12).
- **D8:** .NET rethrows a bug from a branch that had settled as its group gave up, where it dropped it; Rust records such branches in declaration order (section 8, rules 5 and 12).
- **D9:** a Rust map item whose child completed as its timeout fired counts as succeeded (section 8, rule 8).
- **T7:** maps at run time (a map's own timeout, a boundary, a fallback, a quorum above the item count, `FirstMatching`, `cancel_siblings_on_failure` false). The engines agree on all six.
- **T10:** identity and migration on the durable paths.

The race tests (D7, D8, D9) settle their branches with gates and tokio's paused clock or a `FakeTimeProvider`, not sleeps; each ran 30 times in a loop in each engine with no failure.

| Fix | Broken how | Rust | .NET |
|:--|:--|:--|:--|
| D6 | .NET passes the stored checkpoint again; Rust's `recover_stale` passes the stored one | 1 | 1 |
| D7 | Each engine asks the predicate after the decision too; .NET's predicate exception no longer completes the branches; Rust's branch scopes don't complete when dropped | 1 + 1 | 1 + 1 |
| D8 | Each engine's sort of the settled branches removed; the settled bug dropped | 1 + 1 | 1 + 1 |
| D9 | Rust reports `TimedOut` again; .NET reports a success after its timer fired as stopped | 1 | 1 |

**Changed 2026-11-30, for `1.0.0-rc.1`: the test gaps T1 to T6, T8, T9 and T11 closed,** with twin tests in both engines and no change to either engine's behaviour (section 19). What the tests pin:

- **T1:** the six `NotAdmitted` messages in full, in both engines (`a_refusal_reads_the_same_in_both_engines`, which was Rust's `a_refusal_reads_like_the_dotnet_engines`).
- **T2:** each refused lease option's text in .NET too: Rust's sentence, with the parameter's name that an `ArgumentException` adds (section 17, refused options), and no lease taken.
- **T3:** Rust builds `HumanSignal::new`, its initializer, and pins the default reviewer, as .NET did.
- **T4:** every refusal of the wrong answer to a wait in full, in both engines.
- **T5:** of two matching edges the first added is taken, an edge after an unconditional one never is, and no predicate after the edge taken is asked (section 5, rule 1, which now says so).
- **T6:** a boundary and a wait route as they freeze, and the resume goes where they routed even when an override would route elsewhere now. A checkpoint frozen with no outgoing edge has no `next_node`; its resume is refused, with one text in both engines since D14.
- **T8:** an end gives up after three races lost in a row, and ends the thread on its third try after losing two; a timed-out end that loses its race writes nothing, and the wake driver and a due resume each say why.
- **T9:** `checkpoint for thread '<id>' was already resumed` in full, wherever a test checked part of it. Both engines' Strata Cloud decision workers match this text exactly to tell a decision someone else handled (`rust/strata-cloud/src/worker.rs:460`, `dotnet/src/Datalium.Strata.Cloud/DecisionWorker.cs:323`), so it is now pinned at both ends.
- **T11:** a lease is released after a run that fails and after one whose bug propagates; no run mode that isn't admitted makes a span; `recover_stale` / `RecoverStaleAsync` refuses a graph that doesn't checkpoint every node, and refuses a recovery limit of 0 as an option. A Rust run's `NotAdmitted` error now reads as its message (D13).

The race tests (T8) force the race with a store that saves the thread again just before a conditional save, not with timing. They and the lease, span and recovery tests of T11 ran 20 times in a loop in each engine with no failure.

**Mutation checks** (break the behaviour the new test pins, run every test, restore it), with the number of tests that failed. The Rust counts are `datalium-strata`'s tests, and for T9 `datalium-strata-cloud`'s too; the .NET counts are the whole test project's. "a + b" are separate breaks.

| Gap | Broken how | Rust | .NET |
|:--|:--|:--|:--|
| T1 | The `Shed` message's text changed | 1 | 1 |
| T2 | The lease owner refusal's text changed | 1 | 1 |
| T3 | Rust's `HumanSignal::new` drops the reviewer; .NET's default reviewer isn't empty | 1 | 2 |
| T4 | The timer refusal's ending changed | 1 | 1 |
| T5 | Every predicate asked, the first match still taken; edges tried last added first | 1 + 23 | 1 + 23 |
| T6 | A freeze stores its last outgoing edge, whatever matched | 2 | 2 |
| T8 | Two tries instead of three; four; a timed-out end that loses its race returns the thread ended | 1 + 1 + 1 | 1 + 1 + 1 |
| T9 | `was already resumed` reworded | 7 | 7 |
| T11 | The lease kept after a failure or a bug; a span made for a run not admitted; the durable check removed from `recover_stale`; the recovery-limit check removed | 1 + 2 + 1 + 1 | 1 + 1 + 1 + 1 |

**Changed 2026-11-30, for `1.0.0-rc.1`: D13 and D14 fixed,** the two differences the tests above found, decided the same day (section 19):

- **D13:** a Rust run not admitted reads `run not admitted: <why>` from `result.error().to_string()`, as .NET's `Message` does (section 14, rule 3), where it read as the error's `Debug` form.
- **D14:** .NET refuses a resume with no node to start at with Rust's text, `has no next_node to resume from`, where it said `next node`.

| Fix | Broken how | Rust | .NET |
|:--|:--|:--|:--|
| D13 | Rust's new arm's text changed | 1 | n/a (already .NET's text) |
| D14 | Each engine's text changed to the other wording | 2 | 2 |


**Not covered:** the CLI, which runs no graph (FR-CLI-10 and FR-CLI-11 are deprecated), the AI package's agents, and the hosting drivers, which call the entry points above.
