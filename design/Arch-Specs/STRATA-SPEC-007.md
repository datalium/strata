# 📋 Architectural Spec: Definition-Driven Graphs (Flows)

| | |
|:--|:--|
| **Component ID** | STRATA-SPEC-007 |
| **Status** | `Accepted` 2026-12-01. Not built: its requirements are in the core brief, v1.26, each `Not built` ([Implementation Status](#implementation-status)) |
| **Written** | 2026-11-30, while Strata finished `1.0.0` |
| **Last revised** | 2026-12-17 ([Revision history](#revision-history)) |
| **Introduces** | FR-SG-14, FR-SG-15, FR-SG-16, FR-CV-09, FR-XL-05, FR-XL-06, FR-CLI-12, NFR-P-06 (§12), in the core brief since v1.26 |
| **Schemas and fixtures** | [`schema/flow.schema.json`](../../schema/flow.schema.json), [`schema/node-type-manifest.schema.json`](../../schema/node-type-manifest.schema.json), [`schema/fixtures/flows/`](../../schema/fixtures/flows/README.md) |

**Relates to:**

| Requirement | How |
|:------------|:----|
| FR-XL-04 | Builds on it: a flow builds a graph whose exported definition is the usual one |
| FR-XL-01, FR-XL-02, STRATA-SPEC-005 | The flow file is a new wire format under the same rules |
| FR-CV-01–08 | Extends them: the flow checks run before them |
| FR-SG-13 | Uses it: a flow's id and version are the graph identity |
| FR-TC-06, FR-TC-07 | Uses them: every registered tool can be a node |
| FR-HITL-01–06 | Uses them: approvals and overrides on a JSON state |
| FR-AI-01–04, FR-MP-11 | Uses them: the built-in model, agent and memory nodes |
| FR-ER-01–06 | Uses them: retries, fallbacks and recovery apply unchanged |

---

## Table of Contents

- [1. System Overview & The Definition Challenge](#1-system-overview--the-definition-challenge)
- [2. Flow Lifecycle](#2-flow-lifecycle)
- [3. The Flow File](#3-the-flow-file)
- [4. Checks Before a Flow Runs](#4-checks-before-a-flow-runs)
- [5. C# Design (Datalium.Strata.Flows)](#5-c-design-dataliumstrataflows)
- [6. Rust Design (datalium-strata-flows)](#6-rust-design-datalium-strata-flows)
- [7. Cross-Language Edge Cases & Mitigations](#7-cross-language-edge-cases--mitigations)
- [8. Testing and Benchmarks](#8-testing-and-benchmarks)
- [9. Where This Lands, and When](#9-where-this-lands-and-when)
- [10. Open Questions](#10-open-questions)
- [11. Non-Goals](#11-non-goals)
- [12. Requirement Changes](#12-requirement-changes)
- [Implementation Status](#implementation-status)
- [Revision history](#revision-history)

---

## 1. System Overview & The Definition Challenge

**Today a Strata graph exists only as code.** A developer writes nodes as C# or Rust closures over a typed state (`StateGraph<TState>`, `StateGraph<S>`), adds edges with predicates, and compiles. `ToDefinition` / `to_definition` exports the graph's *shape* (FR-XL-04) for the CLI and tools to validate and draw. It is an export only: it holds no node behaviour, no state schema, and a guard's condition only as a description. Nothing can be built back from it.

That leaves three things impossible:

| Need | What breaks today |
|:-----|:------------------|
| **Store a flow as data** | Every change to a flow is a code change, a build and a redeploy. A team can't keep twenty variants of a flow in a database, or switch one per tenant |
| **Build a flow with a tool** | A visual editor, a generator, or a model that drafts flows has to emit source code and compile it. Nothing can check its output before that |
| **Check a flow's data, not only its shape** | `.Compile()` checks topology (orphans, dangling edges, unguarded cycles, no terminal, FR-CV-01–08). It can't check that a node gets the data it needs, because data flows through closures it can't see. A missing field is found when a run fails |

**This spec adds definition-driven graphs ("flows").** A **flow file** (JSON) holds everything needed to build the graph: a JSON Schema for the state, the nodes with their type, configuration and data bindings, the edges with their conditions as expressions, and the structure the engine already knows (parallel groups, maps, sub-flows, waits, approvals). A **flows package** in each engine reads the file, checks it, and calls the **existing public builder** to produce an ordinary `StateGraph`. From there, everything is unchanged: compile, run, checkpoint, recover, resume.

**The design rule: no engine change.** A flow is a client of the builder, like hand-written code. Every guarantee the engine gives a coded graph (durable execution, recovery, leases, waits, versions, the scheduler) holds for a flow because it *is* a coded graph by the time it runs. The two facts that make this possible were checked against `datalium/strata` @ `0e592d6`, and again @ `d4bce88` after the 1.0 API review's fix PRs (§9):

- .NET's `StateGraph<TState>` puts no constraint on `TState`, and serializes it with `System.Text.Json`'s defaults, which honour a type's own converter. Rust's `StateGraph<S>` needs `S: Clone + Send + Sync + 'static`, and a run with a store adds `Serialize + DeserializeOwned`. A JSON-backed state type satisfies both.
- Both engines route by trying a node's outgoing edges in the order they were added and taking the first whose condition matches; an unconditional edge matches always, so adding it last makes it the "else" (`AddConditionalEdge` / `add_conditional_edge`). A flow's ordered `when` conditions map onto that directly.

---

## 2. Flow Lifecycle

```text
 flow file (JSON)                       node catalog
 schema_version · id · version ·        built-in node types (strata.*)
 state schema · nodes · edges           + tools as nodes + custom node types
        │                                        │
        ▼                                        │
 ┌──────────────────────────────┐                │
 │ 1. Parse                      │ STRATA_ERR_FLOW_SCHEMA
 │    flow.schema.json, version, │                │
 │    no duplicate keys          │                │
 └──────────────┬───────────────┘                │
                ▼                                │
 ┌──────────────────────────────┐◄───────────────┘
 │ 2. Check (all errors at once) │ node types and config, state schema subset,
 │    FR-CV-09                   │ binding paths and types, expressions,
 │                               │ output conflicts → diagnostics with
 └──────────────┬───────────────┘ JSON Pointer locations
                ▼
 ┌──────────────────────────────┐
 │ 3. Build                      │ StateGraph<FlowState> through the public
 │    FR-SG-14                   │ builder: AddFallibleNode, AddConditionalEdge,
 │                               │ AddParallelGroup, AddMap, AddSubgraph,
 │                               │ AddInterruptBoundary, AddWaitForEvent, AddTimer,
 │                               │ SetRecoveryPolicy, SetTimeout, SetNodeMetadata
 └──────────────┬───────────────┘
                ▼
 ┌──────────────────────────────┐
 │ 4. Compile (unchanged)        │ FR-CV-01–08 topology checks;
 │    GraphId = flow id,         │ errors mapped back to JSON Pointers
 │    GraphVersion = flow version│
 └──────────────┬───────────────┘
                ▼
 ┌──────────────────────────────┐
 │ 5. Run (unchanged engine)     │ each flow node: read inputs from FlowState →
 │                               │ check against the node's input schema → invoke →
 │                               │ check output → evaluate its outgoing `when`s
 │                               │ (§3.5) → write at its output path →
 │                               │ checkpoint (EveryNode or Boundaries)
 └──────────────────────────────┘
        │ crash, wait, approval
        ▼
   recover / resume: the host rebuilds the graph from the SAME flow
   version (FR-SG-13 refuses any other) and the engine carries on
```

---

## 3. The Flow File

A new wire format, `schema/flow.schema.json`, version `1.0.0`, under STRATA-SPEC-005's rules (FR-XL-05). It is **source**: what a person or tool writes. The graph definition (`graph-definition.schema.json`) stays the **compiled shape**: building a flow and calling `ToDefinition` gives a definition whose topology matches the flow (tested, §8). There is one difference: a default edge out of a parallel group, map, sub-flow or wait is exported as guarded (§3.5).

**What a built flow exports.** `ToDefinition` / `to_definition` writes what the engine writes for the builder calls the flow becomes. These are the flows layer's choices:
- **Every level has an `identity`.** It is the flow's `id` and `version` (`null` without one), an inline flow's derived identity (§3.3), or, for a `ref`, the resolved flow's own. So every level is `schema_version` `1.5.0`, or `1.6.0` when it has an approval.
- **Nodes** are in the flow's order. The `entry_point` is the flow's, or its first node.
- **Metadata.** A node's and a branch's `metadata` are as written, `{}` included, and `null` without one. The flow's own `metadata` isn't exported: a definition has none at its top.
- **Edges.** First the flow's edges, in order. Each is guarded when it has a `when`, or when it is a default edge out of a composite node (§3.5). Then the engine's routes: every `on_failure`, then every `on_reject`, then every `on_timeout`, each in node order.
- **Joins.** A `join` is written only when it isn't `all` with `fail_group`. A `first_matching` join's `condition` is its `when`, as written.
- **Not exported,** as for code: retries, timeouts, concurrency and the other group and map options.

The build fixtures pin all of this (§8).

### 3.1 An example

```json
{
  "schema_version": "1.0.0",
  "id": "contract-review",
  "version": "3",
  "state": {
    "type": "object",
    "required": ["contract_text"],
    "properties": {
      "contract_text": { "type": "string" },
      "extraction": {
        "type": "object",
        "properties": {
          "party": { "type": "string" },
          "risk": { "type": "string", "enum": ["low", "medium", "high"] },
          "value_usd": { "type": "number" }
        }
      },
      "notified": { "type": "boolean" }
    }
  },
  "entry_point": "extract",
  "nodes": [
    {
      "name": "extract",
      "type": "strata.agent",
      "config": {
        "model": "default",
        "instructions": "Extract the party, the risk level and the contract value.",
        "max_turns": 4,
        "output_schema": { "$ref": "#/state/properties/extraction" }
      },
      "inputs": { "prompt": { "template": "Contract:\n{{ state.contract_text }}" } },
      "output": "extraction",
      "retry": { "max_attempts": 3, "backoff": { "initial_ms": 500, "max_ms": 8000, "jitter": "full" } },
      "timeout_ms": 60000,
      "fallback": "manual_review"
    },
    {
      "name": "legal_review",
      "type": "strata.pass",
      "interrupt": {
        "timeout_ms": 604800000,
        "on_reject": "rejected",
        "on_timeout": "manual_review",
        "form": { "type": "object", "properties": { "extraction": { "$ref": "#/state/properties/extraction" } } }
      }
    },
    {
      "name": "notify",
      "type": "strata.tool",
      "config": { "tool": "send_webhook" },
      "inputs": {
        "url": { "value": "https://example.com/hooks/contracts" },
        "body": { "path": "extraction" }
      },
      "output": "notified"
    },
    { "name": "manual_review", "type": "strata.pass" },
    { "name": "rejected", "type": "strata.pass" }
  ],
  "edges": [
    { "from": "extract", "to": "legal_review", "when": "state.extraction.risk == 'high'" },
    { "from": "extract", "to": "notify" },
    { "from": "legal_review", "to": "notify" }
  ]
}
```

### 3.2 Top level

| Key | Required | Meaning |
|:----|:---------|:--------|
| `schema_version` | Yes | `1.0.0`. A reader refuses a version it doesn't know (STRATA-SPEC-005) |
| `id` | Yes | The flow's id. Becomes the graph identity's `GraphId` (FR-SG-13). No `/`: inline flows inside it take `<id>/<node name>` (§3.3) |
| `version` | No | Free text, compared exactly. Becomes `GraphVersion`. A run pinned to a version can only be resumed by a graph built from that version |
| `state` | Yes | A JSON Schema (the supported subset, §4.2) for the flow's state. Its root is an object |
| `entry_point` | No | The first node. Defaults to the first node listed, as the builder does |
| `nodes` | Yes | Nodes, in order. Order matters only for the default entry point |
| `edges` | Yes | Edges. Order matters: a node's outgoing edges are tried in order (§3.5) |
| `metadata` | No | String-to-string, description only, as node metadata today (FR-XL-04). Keys starting with `strata.` are reserved |
| `$defs` | No | Named schemas the flow's other schemas share, as `{ "$ref": "#/$defs/<name>" }` (§4.2) |

### 3.3 Nodes

Every node has a `name` (unique at its level; no `/`, STRATA_ERR_INVALID_NAME as today) and one of these shapes:

| Shape | Keys | Builds |
|:------|:-----|:-------|
| **Typed node** | `type`; optional `config` (default `{}`), `inputs`, `output`, `retry`, `timeout_ms`, `fallback`, `interrupt`, `metadata` | The async fallible adder (`AddFallibleNode` / `add_async_fallible_node`) with a handler that runs the node type, for every node type, streaming or not (§3.6); `SetRecoveryPolicy`, `SetTimeout`, `AddInterruptBoundary`, `SetNodeMetadata` |
| **Parallel group** | `kind: "parallel_group"`, `branches` (each a typed node with only `name`, `type`, `config`, `inputs`, `output`, `metadata`: no edges, retry, timeout, fallback or interrupt of its own); optional `join`, `concurrency`, `branch_timeout_ms`, `cancel_siblings_on_failure`, and the group's own `timeout_ms`, `retry`, `fallback`, `metadata` | `AddParallelGroup` with each branch's handler and a reducer that writes each branch's output at its own path. The options map onto `ParallelGroupOptions` |
| **Map (for each)** | `kind: "map"`, `items` (a `path` binding to an array), `flow` (the template: an inline flow), `output` (the path for the array of results); optional `inputs` (static bindings, below), `result`, `join`, `concurrency` (default 8, the engine's), `max_items`, `item_timeout_ms`, `cancel_siblings_on_failure`, and the map's own `timeout_ms`, `retry`, `fallback`, `metadata` | `AddMap`. An item's state is `{ "item": <the item>, "index": <int> }` plus its `inputs`. The template's state schema must not declare `item` or `index`: the check adds both, as required properties, with the `items` array's item schema and `integer`. In the template, a path reads them as `item.domain` and an expression as `state.item.domain`. Its result is its final state's value at `result`, or the whole final state. **Each item's key is its index, as text.** The items come from the committed state, so the index is stable across a resume. A key from the item (`item_key`) is not in 1.0, because the engine's key callback can't fail (Q8) |
| **Sub-flow** | `kind: "subflow"`, `flow` (inline, or `{ "ref": { "id", "version" } }`); optional `inputs` (static bindings into the child's initial state), `output` (where the result is written), `result` (the path in the child's final state; default the whole state; needs `output`), and the node's own `timeout_ms`, `retry`, `fallback`, `metadata` | `AddSubgraph`. The child is built from its own flow, with its own identity. A `ref` must name a `version`. If it could take "the latest", a parent rebuilt for recovery could get a newer child, whose identity wouldn't match the child's checkpoints (FR-SG-13), and the run couldn't resume. A tool that stores flows can fill in the version when a flow is published |
| **Wait** | `kind: "wait"`, `wait`: `{ "event_type", "timeout_ms"?, "on_timeout"? }` or `{ "delay_ms" }`; optional `metadata` | `AddWaitForEvent` or `AddTimer`. A timer due at a time read from the state (`wake_at`) is not in 1.0: turning a state value into a time can fail, and the engine's due-time callback can't (Q8) |

The shapes mirror the graph definition's `kind`s (`parallel_group`, `subgraph`, `map`, `wait`) so the two formats read alike. `subflow` is named for what a person draws; it builds a `subgraph`.

**Inline flows.** A map's template and an inline sub-flow are flows without `schema_version`, `id`, `version` or `$defs`. They have `state`, `entry_point`, `nodes`, `edges` and `metadata`. Their identity is derived: id `<parent id>/<node name>`, so a flow's `id` may not contain `/`, and the parent's `version`.

**Static bindings.** A map's and a sub-flow's `inputs`, and a map's `items`, are read by engine callbacks that can't fail (Q8). So they take only bindings that can't fail at run time:
- a `value`; or
- a `path` whose every step is a property the schema `required`s and doesn't allow to be `null`.

The state is checked on every write (FR-SG-16), so such a path always resolves. Check 7 (§4.1) enforces this.

**`retry`** is `{ "max_attempts", "backoff"? }`. `max_attempts` counts the first attempt, so the engine's `max_retries` is one less. `backoff` is `{ "initial_ms", "max_ms", "jitter"? }`, where `jitter` is `"full"` (the default), `"equal"` or `"none"`, as the engine's `BackoffJitter`. **`join`** is `{ "policy", "count"?, "when"?, "partial"? }`:
- `policy` is `all`, `first_success`, `first_matching` or `quorum`;
- `count` is for `quorum` only;
- `when` is for `first_matching` only. It is an expression on a branch's or item's resulting state, and an error counts as false;
- `partial` is `fail_group` (the default) or `keep_succeeded`.

The schema (`flow.schema.json`) has every key, type and default.

**Approvals are typed nodes with `interrupt`.** Any typed node may be an interrupt boundary, as in code (FR-HITL-01): the run freezes after it until a person answers. `strata.pass` (does nothing) is the usual node for a pure approval step. `interrupt.form` is an optional JSON Schema for the part of the state the reviewer may change. It is checked at build time against the state schema, and the overrides a signal carries are checked against it at resume (§5.4). `on_reject` and `on_timeout` become the boundary's guarded reject and timeout routes, as `AddInterruptBoundary` makes them today.

### 3.4 Bindings: how data reaches a node

A node's `inputs` maps each input name to a **binding**. There are four kinds, and they are explicit objects, so no string is ever guessed to be code:

| Binding | Example | Type known at build time? |
|:--------|:--------|:--------------------------|
| `path` | `{ "path": "extraction.risk" }` | **Yes**, from the state schema |
| `value` | `{ "value": 20 }` | **Yes**, from the literal |
| `template` | `{ "template": "Contract:\n{{ state.contract_text }}" }` | **Yes**: always a string. Each `{{ … }}` is an expression (FR-XL-06), its result turned into text |
| `expr` | `{ "expr": "state.rows.filter(r, r.amount > 1000)" }` | **Not in 1.0** (`dyn`). Checked at run time against the input's schema (§4.3) |

A node's `output` is a **state path**: dot-separated property names (`extraction`, `extraction.party`), no array indexes. The node's result is written there, replacing what was there. A node without `output` writes nothing (a `strata.pass`, or a tool called for its effect).

Paths are relative to the state, without a `state.` prefix. Expressions name the state as `state` (`state.extraction.risk`). In an inline flow, both refer to that flow's own state: in a map's template, that is the item's state, so `item.domain` as a path and `state.item.domain` in an expression (§3.3).

### 3.5 Edges

`{ "from", "to", "when"? }`. `when` is an expression that must be boolean, evaluated against the state the `from` node produced. A node's outgoing edges are tried in the order listed; the first whose `when` is true is taken; an edge without `when` always matches, so listing it last makes it the default. This is exactly the engine's rule today, and the flow becomes `AddConditionalEdge` / `AddEdge` calls in the same order.

An edge with `when` is guarded, so it may close a cycle (FR-CV, STRATA_ERR_UNGUARDED_CYCLE as today). A node with outgoing edges where none matches fails the run at that node, as a coded graph does. The check warns (not errors) when a node's outgoing edges all have `when` and none is a default.

**A `when` that fails to evaluate never picks a route** (Q8). The engines' edge conditions can't fail (§4.3), so the flows layer makes sure an expression error ends the run instead of choosing an edge:

| `from` node | What happens |
|:------------|:-------------|
| A typed node | Its handler evaluates its outgoing `when`s after its output is ready, against the state it will commit. An error is a **fatal** node error with the expression's message, so the node's `fallback` applies (FR-ER-01). Expressions are pure (§7), so the engine's own call of each condition afterwards gets the same, error-free answer |
| A parallel group, map, sub-flow or wait (no flows handler) | A `when` that errors counts as `false`. The **default edge is taken only if every earlier `when` evaluated without error**. An error therefore leaves no edge matching, and the engine fails the run at that node (`NoMatchingEdge`, STRATA-SPEC-006 §5, rule 3). The flows layer logs the expression's error, the node path and the edge where it happens, in the trace that is current when the engine routes |

The cost of the second row: the run's error says "no outgoing edge condition matched", and the expression's own message is in the trace, not in the result. Also, the default edge out of such a node, an edge with no `when` listed after one with a `when`, is built as a guarded edge (its condition checks the earlier `when`s), so the exported graph definition marks it guarded where the flow file has no `when`. An edge with no `when` before it is built plain. Both go away when the engine gets fallible conditions (STR-162); the flow file doesn't change.

Recovery fallbacks (`fallback`), reject and timeout routes are not listed under `edges`. They come from the node's own keys, and the engine adds its synthetic `on_failure`, `on_reject` and `on_timeout` edges as it does for code.

### 3.6 Node types and the catalog

A typed node's `type` names a **node type** in the **node catalog** (FR-SG-15). A node type has:

| Part | What it is |
|:-----|:-----------|
| `type` | A name: lowercase, at least two segments separated by dots, each segment starting with a letter or digit and then letters, digits, `_` or `-`. `strata.*` is reserved for built-in types. Others use a reverse-domain or package prefix (`acme.crm.lookup`) |
| `config_schema` | JSON Schema for its `config`. Checked at build |
| `signature(config)` | The input schemas (by input name) and the output schema, which may depend on the config (an agent's output is its `output_schema`). Used by the binding check |
| `streams` | Whether it streams tokens when the run streams (FR-AI-01). It emits through the node context's stream, which both engines give every node on a streaming run. The builder still uses the fallible adder, because Rust's streaming adders can't fail: a streaming node keeps its retries and fallback |
| `invoke` | The code: gets the resolved inputs (JSON), the config, and the node context (thread id, node path, attempt, idempotency key, services, stream); returns the output (JSON) or a failure, classified transient or fatal as today (FR-ER-01) |

A node type can be **described without its code** by a manifest (`schema/node-type-manifest.schema.json`). A manifest holds:
- `type`, `config_schema` and `streams`;
- a static signature: `inputs`, `required_inputs` and `output`;
- optionally `title`, `description` and `metadata`.

`output` is a schema, `null` for `dyn`, or `{ "from_config": "<property>", "otherwise"?: <schema> }` when the output schema is a config property's value. That is how `strata.model`, `strata.agent` and `strata.tool` take theirs from `config.output_schema`. Without that property, the output is `otherwise`, or `dyn` when there is no `otherwise`. The CLI checks a flow's custom node types against manifests, and the built-in types against their own signatures (FR-CLI-12). A visual editor shows nodes from manifests.

**Built-in node types (1.0 of this feature):**

| Type | Does | Basis |
|:-----|:-----|:------|
| `strata.pass` | Nothing, and returns `null`, so with an `output` it writes `null` there. For approval steps, joins and branch points | — |
| `strata.transform` | Builds a JSON object from expressions: `config.fields` maps each output field to an expression on the state. Its output is `dyn` in 1.0, as an `expr` binding's type is (Q5) | FR-XL-06 |
| `strata.model` | One model call through a named model or model route, with the prompt as an input. With `output_schema`, a structured answer; without it, text | FR-AI-01, FR-AI-03 |
| `strata.agent` | The model ↔ tool loop with named tools, bounded turns and a typed, schema-checked answer. Without `output_schema`, its answer is text | FR-AI-02 |
| `strata.tool` | Calls one registered tool by name. Its inputs are its tool's parameters, and its output is `dyn` unless `config.output_schema` gives it (below) | FR-TC-06, FR-TC-07; MCP tools (FR-TC-09) are registered tools too |
| `strata.http` | One HTTP request, with the URL, headers and body as inputs and secret headers named in `config`. A 2xx response is the output, `{ status, headers, body }`. A 408, a 429, a 5xx or a failed connection is a transient failure, so the node's `retry` applies. Any other status is a fatal failure | FR-ER-01 |
| `strata.memory.recall` / `strata.memory.store` | Recall the records most similar to a text from a namespace of the memory store, or store one, in the run's tenant | FR-MP-11, FR-AI-04 |

Each built-in's config, inputs and output are exactly those of its manifest in `schema/fixtures/flows/manifests/`. The engines' built-in types must match them. The one exception is `strata.tool`'s inputs, which come from its tool. The built-ins' maps are maps of strings (§4.2, "Maps"): `strata.transform`'s `fields`, `strata.http`'s `secret_headers` (each value not empty) and `headers`, and `strata.memory.recall`'s and `strata.memory.store`'s `metadata`. So a config value that isn't a string fails check 4 at that value, as any value that breaks a `config_schema` does.

**Every registered tool is a node.** Since a tool already has a name, a description, a JSON Schema for its arguments and compile-time dispatch (`[StrataTool]`, `#[strata_tool]`, FR-TC-01–03), `strata.tool` makes any tool usable in a flow with no extra code. A team that needs more (its own config, a typed output, streaming) implements a node type (§5.3, §6.3).

**How `strata.tool` uses its tool:**
- **The tool.** `config.tool` names a tool in the catalog (`AddTools` / `add_tools`). A name the catalog doesn't have fails check 4, at `config/tool`. So does each name in a `strata.agent`'s `config.tools` that the catalog doesn't have, at its place in the list.
- **Inputs.** The node's inputs are the properties of the tool's `parameters` schema, each with its own schema (a `$ref` resolves within `parameters`). The required inputs are `parameters.required`. Nothing else in `parameters` makes an input.
- **Parameters outside the subset.** If the tool's `parameters` leave the subset (§4.2), they can't be a signature. Check 2 reports it at the node's `type`, and the node has no signature. An agent can still use the tool. A map argument is in the subset: Rust's `StrataSchema` describes a `HashMap` or `BTreeMap` with string keys as an object whose `additionalProperties` is the value's schema (§4.2, "Maps").
- **The call.** The bound inputs, as one JSON object, are the tool's arguments. An input that isn't bound is left out.
- **The result.** The tool returns text. Strata parses it as JSON, with §3.7's number rule, and a key used twice is a fatal node error (§4.2). Text that isn't JSON is the output as a string. With `output_schema`, the output must match it, or the node fails fatally. Without it, the output is `dyn`.

**Tools for the CLI.** The CLI has no tool registry, so `strata flow validate --tools <file>` reads tools from a file (FR-CLI-12). The file is a JSON array in the shape `GetToolsManifest()` / `manifest()` already writes: `{ "name", "description", "parameters" }` for each tool. The CLI reads `name` and `parameters`.

**Names, not secrets.** A flow names models, tools, memory namespaces and secrets. The host supplies them as services on the run's options (`RunOptions.Services` / `RunOptions::with_service`), which both engines hand to every node in its context, at every depth. A flow file never holds a key or a token.

### 3.7 Expressions: the CEL subset

Expressions appear in a `when`, an `expr` binding, each `{{ … }}` of a `template`, and `strata.transform`'s fields. They are a **subset of CEL** ([cel.dev](https://cel.dev), the language specification). Strata implements it in both engines itself, with no CEL library (Q1, decided 2026-12-01).

**The rule: the subset only removes, never changes.** Every expression the subset accepts gives the value that the CEL specification gives, or an error. It is an error where CEL gives one, and also where the subset leaves out something only the run can see: an overload such as `string(double)`, or a string that `int` or `double` doesn't read (below). A later release can therefore add more of CEL, or switch to a full CEL library, and every value an existing flow computes stays the same. At most, an error becomes a value. Where this section pins something, the reason is that the CEL specification leaves it to the implementation, or that the two engines' standard libraries would answer it differently.

**Variables.** Only `state`: the state of the flow the expression is in. In a map's template, that is the item's state, so the item is `state.item` and its position `state.index` (§3.3). No other name is defined.

**Values.** A JSON value becomes a CEL value like this:

| JSON | CEL type | Note |
|:-----|:---------|:-----|
| `null` | `null_type` | |
| `true`, `false` | `bool` | |
| A number with no `.`, `e` or `E`, within signed 64-bit range | `int` | `3` is an `int`, `3.0` is a `double`, by how the number is written (§7, "Numbers") |
| Any other number | `double` | Including a number written without `.`, `e` or `E` but outside the 64-bit range, as serde_json reads it (§7, "Numbers") |
| A string | `string` | |
| An array | `list` | |
| An object | `map` with `string` keys | |

`uint`, `bytes`, `timestamp`, `duration`, `type` values and protobuf messages aren't in the subset.

This mapping is Strata's binding of JSON to CEL, not part of the language. CEL's protobuf binding (`google.protobuf.Value`) makes every JSON number a `double`. Strata keeps integers as `int`, as the state does (§7), so that `state.count + 1` works. A full CEL library adopted later must be given the same values.

**Syntax.**

| Kept | Not in 1.0 |
|:-----|:-----------|
| `int` literals, decimal and `0x` hex; `double` literals (`1.5`, `1e3`); `true`, `false`, `null` | `uint` literals (`1u`), bytes literals (`b"…"`) |
| Strings in `'…'` or `"…"`, with the escapes `\\` `\'` `\"` `\n` `\r` `\t` `\uXXXX`. A character outside the Basic Multilingual Plane is written as itself | Raw strings (`r"…"`), triple-quoted strings, and CEL's other escapes: octal, `\x`, `\U`, `\a`, `\b`, `\f`, `\v`, `\?` and `` \` `` |
| List literals `[1, 2]`; map literals with string keys `{"a": 1}` | Map keys of any other type; message construction |
| Field access `state.a.b`; index `list[0]`, `map["first-name"]`. A list index is an `int`, or a `double` with no fractional part, as in CEL | |
| `?:`, `\|\|`, `&&`, `!`, `==` `!=` `<` `<=` `>` `>=`, `in`, `+` `-` `*` `/` `%`, unary `-` | |

Operators bind as in CEL, loosest first: `?:`, then `||`, `&&`, the comparisons and `in`, `+` `-`, `*` `/` `%`, unary `!` `-`, and member, index and call.

**Functions and macros.** Only these, each with CEL's overloads restricted to the subset's types:

| Group | Kept |
|:------|:-----|
| Macros | `has(e.f)`, `e.all(x, p)`, `e.exists(x, p)`, `e.exists_one(x, p)`, `e.map(x, t)`, `e.map(x, p, t)`, `e.filter(x, p)` |
| Size | `size(x)` and `x.size()` for a string, list or map |
| Strings | `s.contains(t)`, `s.startsWith(t)`, `s.endsWith(t)` |
| Conversions | `int(x)` from an int, a double (truncated toward zero) or a string; `double(x)` from an int, a double or a string; `string(x)` from an int, a string or a bool |

**Not in 1.0:**
- `matches`. No regular expressions in 1.0, here or in schemas (Q2, §4.2).
- `string(double)`, because the two engines format doubles differently.
- `type()` and `dyn()`.
- The extension libraries (`lowerAscii`, `split` and the like).
- Custom functions.

The check refuses a function or macro it doesn't know with `STRATA_ERR_EXPRESSION` (§4.1, check 8). `string(double)` can only be seen at run time, so it fails there, with `no_matching_overload`.

**What the check refuses.** The check reads an expression's syntax and names, never its types: 1.0 has no static types (Q5). The one exception is a `when` (an edge's or a join's) that is known not to be boolean, from its outermost node alone, ignoring parentheses and a dropped run of `!` or `-`. Those nodes are:
- a literal other than `true` and `false`, or a list or map literal;
- an arithmetic operator (`+`, `-`, `*`, `/`, `%`, unary `-`);
- `size`, `int`, `double`, `string`, `map` or `filter`;
- a `?:` whose two branches are both known not to be boolean.

So `1`, `!!1`, `state.n + 1` and `size(state.rows)` are refused as a `when`, while `state.flag`, `!1` and `state.a ? true : 1` pass the check and are checked when they run.

The check refuses, with `STRATA_ERR_EXPRESSION`:
- text that doesn't parse;
- a name that isn't `state` or an iteration variable in scope;
- a function or macro not kept above, a kept one with the wrong number of arguments, or one called the other way (`contains(s, t)`, `state.n.int()`);
- `has()` whose argument isn't a field selection (`has(state)`, `has(state["a"])`);
- a literal outside the subset: `uint`, bytes, raw and triple-quoted strings, an escape not kept above, a `\u` escape naming a surrogate (`\ud83d`), an `int` literal outside the signed 64-bit range, a `double` literal too large to be finite (`1e400`);
- a map literal key written as a literal of another type than string (`{1: "a"}`). A computed key that isn't a string at run time is `no_matching_overload`;
- message construction (`Msg{a: 1}`) and a qualified or leading-dot name (`.state`, `a.b` where `a` is not a variable);
- an iteration variable named `state`. An inner macro may reuse an outer one's variable name, which then hides the outer one, as in CEL;
- an expression past the length or depth limit (below).

Everything else that goes wrong is a run-time error, of one of the kinds below.

**Semantics, pinned.** Each line is in CEL's specification or follows from it. The fixtures (§8) cover each one in both engines:

- **Missing and null.** `state.x` where `x` is absent is an error (`no_such_key`), and so is `m["x"]`. `has(state.x)` is `true` when the key exists, even with a `null` value. Selecting a field of `null`, or of anything else that isn't a map, is `no_matching_overload`, in `has()` too.
- **Indexes.** `list[i]` with `i` negative or past the end is `index_out_of_range`. A `double` index with a fractional part is `invalid_argument`. An index of another type, or an index into anything that isn't a list or a map, is `no_matching_overload`.
- **Map literals.** A key given twice (`{"a": 1, "a": 2}`) is `invalid_argument`, as CEL's specification says. A key that isn't a string is `no_matching_overload`.
- **Repeated `!` and `-`.** As CEL's parser does, an even run of `!` or of `-` is dropped, and an odd run is one operator. So `!!x` is `x` and `--x` is `x`, whatever `x` is: `!!1` is `1`. A run of one `-` right before a number literal is part of the literal (`-1`, `- 1`, `-9223372036854775808`). Otherwise an odd run negates its operand: `---1` is `-(1)`.
- **`&&` and `||` absorb errors, as in CEL.** Evaluate the left side. If it decides the result (`false` for `&&`, `true` for `||`), stop. Otherwise evaluate the right side. If either side decides the result, that's the result. Otherwise any error is the result, the left one first. So `has(state.x) && state.x > 1` is `false` when `x` is missing, and so is `state.x > 1 && false`. The same rule applies inside `all` and `exists`. `?:` evaluates only the branch it takes.
- **Numbers.** There is no implicit conversion in arithmetic: `1 + 1.5` is an error (`no_matching_overload`), and `double(1) + 1.5` is `2.5`. Comparisons and equality do work across `int` and `double` (CEL's heterogeneous comparison): `1 == 1.0` and `2 < 2.5` are true. The `int` is converted to the nearest `double` first, as CEL does (cel-spec conformance test `not_lt_dyn_int_big_lossy_double`), so `9007199254740993 == 9007199254740992.0` is true.
- **Integer arithmetic** is checked. `x / 0` and `x % 0` are `division_by_zero`. Overflow is `overflow`, and that includes `-9223372036854775808 / -1` and `-9223372036854775808 % -1`. `/` truncates toward zero, and `%` takes the dividend's sign (`-7 % 3` is `-1`).
- **Double arithmetic** follows IEEE 754, so `1.0 / 0.0` is `+Infinity`. A non-finite number can't be written to the state (§7), so a node writing one fails its output check.
- **Equality** across types is `false`, not an error (`"1" == 1` is `false`). Lists and maps compare by contents. Ordering across non-numeric types is an error.
- **Strings are sequences of Unicode code points.**
  - `size("é😀")` is `2`. That is neither .NET's UTF-16 length nor Rust's byte length.
  - Strings order by code point, which is the order of their UTF-8 bytes. .NET's ordinal comparison of UTF-16 units differs for characters outside the Basic Multilingual Plane, so .NET compares by code point.
  - `contains`, `startsWith` and `endsWith` are ordinal, with no culture.
- **`in`**: `x in list` is true when an element equals `x`; `k in map` when `k` is a key.
- **Map order.** A macro over a map iterates its keys in ascending code-point order, so `map` and `filter` give the same list in both engines, whatever order the JSON object had.
- **Conversions.** Each reads one fixed form, never a culture's:
  - `int(string)` reads an optional `+` or `-`, then one or more ASCII digits, and nothing else: `int("12")` and `int("+12")` are `12`. Any other string (`"1.5"`, `" 1"`, `"0x10"`, `"1_000"`) is `invalid_argument`. A number outside 64 bits is `overflow`.
  - `double(string)` reads an optional sign, then a decimal number written as CEL writes a `double` or `int` literal: `"1.5"`, `".5"`, `"3"`, `"1e3"`, `"1.5E-3"`. It rounds to the nearest `double`, so `"1e-400"` is `0.0`. Any other string (`"NaN"`, `"Infinity"`, `"1."`, `"0x1p-2"`, `" 1"`) is `invalid_argument`. A number too large to be finite (`"1e400"`) is `overflow`.
  - `int(double)` truncates toward zero. The result must lie strictly between −2^63 and 2^63, as CEL's specification says. So `int(-9223372036854775808.0)`, `int(1e19)` and an infinity are `overflow`. `int` of NaN is `invalid_argument`.
  - `double(int)` rounds to the nearest `double`, ties to even. `string(int)` writes the decimal, and `string(bool)` writes `true` or `false`.

**Templates.** A template is text with expressions in it:
- Each `{{` starts an expression, which ends at the first `}}` that isn't inside a string literal. Spaces around the expression are ignored. An expression that needs `}}` itself, such as a map inside a map, writes it as `} }`.
- Outside an expression, everything is text, including a lone `}}`. To write `{{` as text, write `{{ '{{' }}`.
- A `{{` with no closing `}}`, or with only spaces inside, is refused by the check (`STRATA_ERR_EXPRESSION`). Each expression is checked, and limited, on its own.

Each expression is evaluated and turned into text:
- a string as it is;
- an `int` in decimal;
- a `double` as ECMAScript's `Number::toString` writes it, the form RFC 8785 uses: `12.5`, `3` for `3.0`, `0` for `-0.0`, `1e+21`, `1e-7`. One that isn't finite is written `NaN`, `Infinity` or `-Infinity`;
- a `bool` as `true` or `false`; `null` as `null`;
- a list or map as compact JSON, with no spaces:
  - strings escaped as RFC 8785 does: `\"`, `\\`, `\b`, `\f`, `\n`, `\r`, `\t`, any other control character as `\u` and four lowercase hex digits, and every other character as itself;
  - keys in ascending code-point order. RFC 8785 sorts by UTF-16 code units instead, which differs for keys outside the Basic Multilingual Plane;
  - numbers written as above. A `double` that isn't finite has no JSON form, so it is an `invalid_argument` error.

The expressions are evaluated from left to right, and the first error is the template's error. An error fails the node (§4.3).

**Limits**, so an expression written in an editor can't run away. They are counted the same way in both engines, so an expression at the edge passes or fails in both:

| Limit | Value | Error |
|:------|:------|:------|
| Expression length | 4,096 code points | `STRATA_ERR_EXPRESSION` at check time |
| Depth of the parsed expression | 50 nodes | `STRATA_ERR_EXPRESSION` at check time |
| Evaluation cost: one unit each time a node is evaluated | 100,000 per evaluation | `cost_limit` at run time |
| A string or list an expression builds | 1,048,576 code points or elements | `size_limit` at run time |

**Nodes.** Depth and cost count the nodes of the parsed expression, as CEL's parser builds it:
- A literal is one node, including a number with its leading `-` (`-1`). An even run of `!` or `-` is no node, and an odd run is one ("Repeated `!` and `-`", above).
- An identifier is one node: `state` or an iteration variable.
- Each field selection, index, operator and function call is one node. So `state.a.b` is three nodes, and `x.size()` and `size(x)` are two each.
- A list literal and a map literal are one node each. Their elements, keys and values count as nodes, their entries don't.
- A macro call is one node. Its iteration variable's name isn't a node. `has(e.f)` is one node plus the nodes of `e`.
- Parentheses aren't nodes.

**Depth** is the number of nodes on the longest path from the root to a leaf. `1` has depth 1, `state.a + 1` has depth 3, and a macro's depth is one more than the deepest of its target and its arguments.

**Cost** is one unit for each node, each time it is evaluated. A node that `&&`, `||` or `?:` skips isn't evaluated. A macro evaluates its target once, then its arguments once per element it visits. `all` stops at the first `false` and `exists` at the first `true`, as CEL's loops do. `exists_one`, `map` and `filter` visit every element.

A limit's value is allowed and one more isn't: an expression of 4,096 code points passes, and an evaluation fails with `cost_limit` at its 100,001st unit. A string or list the state already holds counts toward no limit; only one the expression builds does.

**Run-time errors** have a kind, which the fixtures pin; the message is free text. The kinds are `no_such_key`, `no_matching_overload`, `division_by_zero`, `overflow`, `index_out_of_range`, `invalid_argument`, `cost_limit` and `size_limit`. Where the error lands is §4.3 and Q8.

---

## 4. Checks Before a Flow Runs

### 4.1 What is checked, and when

`FlowBuilder.Check` / `flows::check` runs every check below and returns **all** diagnostics at once, each with a code, a message, the node path, and a **JSON Pointer** (RFC 6901) into the flow file (`/nodes/0/inputs/prompt`), so an editor can mark the exact field. `Build` runs `Check` first and refuses to build with any error. `.Compile()` then runs the existing topology checks, whose errors are mapped back to pointers.

**Diagnostics come in one order in both engines:**
1. By pointer, compared segment by segment. Array indexes compare as numbers and keys by code point, and a pointer comes before the pointers inside it (`/nodes/1` before `/nodes/1/inputs` before `/nodes/10`).
2. Then by check number (the table below).
3. Then by code, then by message.

The order of the file's keys plays no part, because a reader isn't required to keep it (serde_json's default map sorts its keys).

| # | Check | Code |
|:--|:------|:-----|
| 1 | The file matches `flow.schema.json`, at a known `schema_version`, with no duplicate key (§4.2). The pointer is the precise place: an unknown key's own location (`/nodes/0/fallbak`), a wrong value's location, or the object that lacks a required key or matches none of its shapes (a binding, a join). A generic validator reports some of these at the enclosing node; Strata's check reports them where the fixtures say | `STRATA_ERR_FLOW_SCHEMA` |
| 2 | The schemas written in the flow file use only the supported JSON Schema subset (§4.2): every `state`, every `$defs` entry, every `interrupt.form`, and a `config` value the node type takes as a schema (`output_schema`). A node type's own schemas (`config_schema`, its signature) are checked when it joins the catalog, which refuses one outside the subset. A signature that a node type's code builds from a config, and that leaves the subset, is reported at the node's `type` | `STRATA_ERR_SCHEMA_UNSUPPORTED` |
| 3 | Every `type` is in the catalog | `STRATA_ERR_UNKNOWN_NODE_TYPE` |
| 4 | Every `config` matches its type's `config_schema`. A built-in's config also passes its own rule (§3.6): every tool it names is in the catalog | `STRATA_ERR_NODE_CONFIG` |
| 5 | Every input the type requires is bound; no binding names an input the type doesn't have | `STRATA_ERR_BINDING_MISSING` |
| 6 | Every `path` (in bindings, `output`, `items`, `result`) resolves: each step names a property the schema has, or a key of a map (below). A path is read against the state of the flow it is written in: in an inline flow, that flow's state schema (with `item` and `index` in a map's template, §3.3); a map's or sub-flow's `inputs` and `items`, against the parent's; `result`, against the child's | `STRATA_ERR_BINDING_PATH` |
| 7 | Every `path`, `value` and `template` binding's type fits the input's schema; every node's output schema fits the schema at its `output` path; a map's `items` is a `path` binding to an array (an `expr` binding there is refused in 1.0, Q8). Every static binding (§3.3: a map's `items` and `inputs`, a sub-flow's `inputs`) is a `value`, or a `path` whose every step is required and non-null. A map's or sub-flow's `inputs` fit the child's state schema: each one fits the child's schema for that key (§4.2, "Maps"), and they cover every property the child requires (besides a map item's `item` and `index`). A sub-flow's or map's result (the child's state, or its schema at `result`) fits the parent's schema at `output`; for a map, that schema is an array and the result fits its `items`. A map's template doesn't declare `item` or `index` in its state, and the map's `inputs` don't bind them. Each property an `interrupt.form` declares is a top-level key of the state, and fits the state's schema for that key | `STRATA_ERR_BINDING_TYPE` |
| 8 | Every expression is in the subset (§3.7, "What the check refuses"): it parses, names no variable but `state`, and uses only supported functions. That includes each field of a `strata.transform` whose config passes check 4. A `when`, an edge's or a join's, isn't known not to be boolean (§3.7) | `STRATA_ERR_EXPRESSION` |
| 9 | No two branches of a parallel group write the same path, or one path inside another | `STRATA_ERR_OUTPUT_CONFLICT` |
| 10 | Every sub-flow `ref` resolves through the host's flow resolver, to a flow that passes its own check with the same catalog and resolver. A child with an error, or a chain of `ref`s that comes back to a flow on it, is reported once, at the `ref`, and the message gives the child's first error | `STRATA_ERR_UNRESOLVED_FLOW` |
| 11 | Every `fallback`, `on_reject`, `on_timeout` and edge end names a node at its level | `STRATA_ERR_DANGLING_EDGE` (existing) |
| 12 | Everything `.Compile()` checks today, on each level of the flow as the engine's validation does (FR-CV-01–08): a missing entry point, orphans, unguarded cycles, no terminal, an empty group, quorum, a wait or boundary inside a map, and names. The engine doesn't refuse a node name used twice (its builder replaces the earlier node), so the flows layer reports every repeat with `STRATA_ERR_INVALID_NAME`. A branch name used twice in a group is `STRATA_ERR_DUPLICATE_BRANCH` | FR-CV-01–08 (existing codes) |

`Check` runs checks 11 and 12 itself, on the flow file, so their diagnostics come with the rest. `Build` refuses a flow with any error, check 12's included, so `.Compile()`'s own validation then finds nothing new.

**Where each check reports.** The pointer is the most precise place in the flow file:

| # | Pointer |
|:--|:--------|
| 2 | The refused keyword, as §4.2's "Where a refusal is reported" says |
| 3 | The node's `type` |
| 4 | The node's `config`, then each instance pointer that fails (§4.2): `/nodes/0/config/region`. One diagnostic per instance pointer, its message listing the keywords that fail there. A built-in's own rule reports at the name: `/nodes/0/config/tool`, `/nodes/0/config/tools/1`. A node with no `config` key is checked as `{}`, and its pointers still start with `/nodes/0/config` |
| 5 | A missing input at its own place in `inputs` (`/nodes/0/inputs/prompt`), even when the node has no `inputs` key. An input the type doesn't have, at its binding |
| 6 | The string that holds the path: `/nodes/0/inputs/x/path`, `/nodes/0/output`, `/nodes/0/items/path`, `/nodes/0/result`. Once per path, whichever step fails |
| 7 | The binding (`/nodes/0/inputs/x`, `/nodes/0/items`), the `output`, or the form's property. Child properties that no binding covers are reported once, listing them, at the node's `inputs`, or at the node when it has no `inputs` key. A template that declares `item` or `index`, at that declaration (`/nodes/0/flow/state/properties/item`) |
| 8 | The string that holds the expression: the `when`, the `expr`, the whole `template`, or a `strata.transform` field (`/nodes/0/config/fields/total`). Once per string, the message listing each refused `{{ … }}` of a template |
| 9 | Every branch `output` that conflicts with another branch's |
| 10 | The `ref` |
| 11 | The name that dangles: `/edges/0/to`, `/edges/0/from`, `/nodes/0/fallback`, `/nodes/0/interrupt/on_reject`, `/nodes/0/interrupt/on_timeout`, `/nodes/0/wait/on_timeout`. An edge with both ends dangling gets two diagnostics |
| 12 | `STRATA_ERR_MISSING_ENTRY` at the level's `entry_point`, or at its `nodes` when it has no `entry_point`. `STRATA_ERR_ORPHAN` and `STRATA_ERR_NO_TERMINAL` at the node. `STRATA_ERR_UNGUARDED_CYCLE` at each edge that closes a cycle, as the engine's Tarjan walk finds them: from each node in order, following each node's unguarded edges in order, an edge to a node still on the walk's stack closes one. `STRATA_ERR_EMPTY_GROUP` at `branches`. `STRATA_ERR_INVALID_QUORUM` at the join's `count`. `STRATA_ERR_INVALID_NAME` and `STRATA_ERR_DUPLICATE_BRANCH` at the `name` of each repeat after the first. `STRATA_ERR_WAIT_IN_MAP` at the wait node, and `STRATA_ERR_BOUNDARY_IN_MAP` at its `interrupt`, at any depth inside a map's template |

No two diagnostics share a pointer, a check and a code, so the free wording of a message never decides the order.

**Levels and edges, for checks 11 and 12.** A level is the flow file's top level, an inline sub-flow or a map's template. A flow behind a `ref` is checked on its own (check 10). An edge with a `when` is guarded. An edge with no `when` is guarded too when it leaves a parallel group, map, sub-flow or wait after an edge with a `when` (§3.5). `fallback`, `on_reject` and `on_timeout` are guarded routes. Every other edge is unguarded.

**When a check can't run**, it is skipped where its input is missing, so one mistake doesn't cascade into many diagnostics:
1. If check 1 fails, no other check runs: the file isn't a flow.
2. If check 2 refuses anything in the file, checks 6 and 7 don't run.
3. A node whose `type` isn't in the catalog (check 3), whose `config` fails check 4, or whose tool's `parameters` check 2 refuses (§3.6), has no signature. Checks 5 and 7 skip its inputs and output. Its paths still get check 6.
4. Check 7 skips a binding that names an input the type doesn't have (check 5), and a path that fails check 6. If a map's `items` path fails check 6, or doesn't name an array, `item` is `dyn` in its template.
5. A `ref` that doesn't resolve (check 10) has no child, so checks 6 and 7 skip the `result` and the fit of the `inputs` and the result.
6. Checks 11 and 12 skip as the engine does. A level whose entry point is missing gets no other check-11 or check-12 diagnostic, and nor do the levels inside it. A route or edge with a dangling end is left out of the rest of check 12. A node whose name repeats an earlier one's at its level is left out of check 12, as the builder would merge them.

**How a path resolves (check 6).** Each step must be a key that the schema, after its `$ref`, has a schema for (§4.2, "Maps"): a property it declares in `properties`, or else any key of a map, which resolves to the map's schema. A nullable object is fine. A step into a `dyn` schema (one with none of `type`, `enum` and `const`, §4.3) resolves to `dyn`, and so does every step after it. Any other step fails: a property an object without a map schema doesn't declare, even when the object is open, or a step into a schema that isn't an object. A static path (check 7) can step into a map only at a key the map's `required` names. An inline flow with no `state` has the state `{ "type": "object" }`, plus `item` and `index` in a map's template. A static path (check 7) can't pass through a `dyn` step, since `dyn` may be `null`.

**Warnings** don't stop a build. They have codes and pointers, and they sort with the errors:

| Warning | Code | Check | Pointer |
|:--------|:-----|:------|:--------|
| A node whose outgoing edges all have a `when` (no default, §3.5) | `STRATA_WARN_NO_DEFAULT_EDGE` | 11 | The node |
| An `expr` binding: its type is only checked at run time | `STRATA_WARN_UNTYPED_BINDING` | 7 | The binding |
| A `path` binding that reads what a node with a `dyn` output writes at its `output`, the same path or one inside the other, in the same flow: a tool without an output schema, a `strata.transform`, or a manifest whose `output` is `null` | `STRATA_WARN_UNTYPED_OUTPUT` | 7 | The binding |

The two check-7 warnings are skipped wherever check 7 is.

### 4.2 The supported JSON Schema subset

A flow's schemas use a subset of JSON Schema 2020-12 that is enough for structured data and that both engines check the same way. This applies to the state schema, every `config_schema`, every node signature and manifest, and every `interrupt.form`. **Strata checks it itself, in both engines,** with no JSON Schema library (Q2, decided 2026-12-01).

**The rule, as for expressions (§3.7): the subset only removes, never changes.** For every schema the subset accepts, a value is valid exactly when JSON Schema 2020-12 says it is, within the integer-range, duplicate-key and depth limits below. The one addition is a write rule for integers (below), which changes what is written, not what is valid.

**Keywords:**

| Kind | Keywords |
|:-----|:---------|
| Checked | `type` (one type, or one type and `"null"`), `properties`, `required`, `additionalProperties` (`true`, `false` or a schema), `items` (one schema, for every item), `enum`, `const`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `minLength`, `maxLength`, `minItems`, `maxItems` |
| References | `$ref` (local only, see below) and `$defs` |
| Accepted, never checked | `title`, `description`, `default`, `examples`, `format`, `$comment` |
| `$schema` | Accepted only as `https://json-schema.org/draft/2020-12/schema`, and only at a schema's root |

Every schema is an object. `true` and `false` are accepted only as `additionalProperties`'s value. `type` names one of `null`, `boolean`, `integer`, `number`, `string`, `array` and `object`, or is a list of one of them and `"null"`, in either order.

**Refused in 1.0** (`STRATA_ERR_SCHEMA_UNSUPPORTED`):
- **Regular expressions:** `pattern` and `patternProperties`. Regex dialects differ. `\d` matches any Unicode digit in .NET and in Rust's `regex`, but only ASCII digits in RE2, the dialect CEL specifies. .NET also accepts lookaround and backreferences, which the other two refuse. CEL's `matches` is out of §3.7 for the same reason.
- **Combinators:** `oneOf`, `anyOf`, `allOf`, `not`, `if` / `then` / `else`, `dependentSchemas`, `dependentRequired`.
- **Further array and object keywords:** `prefixItems`, `contains`, `uniqueItems`, `minProperties`, `maxProperties`, `propertyNames`, `unevaluatedProperties`, `unevaluatedItems`, `multipleOf`.
- **Identifiers and remote references:** `$id`, `$anchor`, `$dynamicRef`, and any remote `$ref`.
- **Any keyword not listed above.** JSON Schema ignores keywords it doesn't know. Strata refuses them, so a misspelt `maxLenght` is caught, and a keyword added in a later release can't change what an existing file means.
- **A keyword with a value JSON Schema 2020-12 doesn't allow:** `"minLength": -1`, `"type": "text"`, `"required": "a"`, the older `"exclusiveMinimum": true`, an empty `enum`. A number JSON Schema calls an integer is accepted where an integer is needed, so `"minLength": 1.0` is `1`.
- **A `$ref` that doesn't resolve**, or that isn't a local JSON Pointer (`#` or `#/…`).

**Where a refusal is reported.** At the refused keyword's own location in the file, with one exception each for `$ref`:
- a keyword beside a `$ref` that isn't an annotation is reported at that keyword, not at the `$ref`;
- a cycle is reported at every `$ref` on it.

A schema nested too deep is reported at each schema that sits at level 33, at the place in the file where it is written. A schema with a `$ref` cycle, or with a `$ref` that doesn't resolve, has no depth to count. Other refusals don't stop depth being counted, and a keyword refusal and a cycle are both reported.

Each of these makes "does this fit?" hard to answer statically, or is answered differently by different validators. Any of them can be added later without breaking a 1.0 file.

**Pinned points.** The fixtures (§8) cover each of these in both engines:

- **Maps.** When `additionalProperties` is a schema, each property that `properties` doesn't declare is checked against it, as JSON Schema 2020-12 says. An object whose `additionalProperties` is a schema that isn't `dyn` (it has one of `type`, `enum` and `const`, §4.3) is a **map**, and that schema is its **map schema**. `{ "type": "object", "additionalProperties": { "type": "string" } }` is a map of strings, and Rust's `StrataSchema` writes a `HashMap<String, T>` that way. A `dyn` one, such as `{}`, still checks values, but counts as `true` for paths and fit.
  - An object's **schema for a key** is its `properties` entry for that key, or else its map schema. A key with neither has no schema: the object is open (`true`, no `additionalProperties`, or a `dyn` one) or closed (`false`). Paths (§4.1), check 7 and the fit rules (§4.3) use it.
  - A schema under `additionalProperties` counts as one level below its object for depth, and a `$ref` cycle through it is refused, as through `properties` and `items`.
- **Integers.** As JSON Schema 2020-12 says, a number with no fractional part is an `integer`, so `1.0` is valid against `"type": "integer"`. **Write rule:** a value checked against `integer` is written to the state as an integer (`1.0` becomes `1`), so expressions see an `int` (§3.7). **Range limit:** a value checked against `integer` must be within the signed 64-bit range. `1e30` has no fractional part, so JSON Schema calls it an integer, but no engine could write it as one, so it is refused.
- **Numbers compare by exact value.** `minimum`, `maximum`, `enum` and `const` compare numbers mathematically. A large integer is never rounded to a double first, which matters near ±2^53.
- **Lengths count Unicode code points,** as JSON Schema says and as §3.7 does: `"é😀"` has length 2.
- **Equality** (`enum`, `const`): numbers by value (`1` equals `1.0`), strings by code points with no Unicode normalisation, arrays in order, objects regardless of key order.
- **`default` is never written into the state.** It is used in one place: a node input bound to a missing or `null` value gets its input schema's `default` (§4.3's nullable rule).
- **`format` doesn't check in 1.0.** Checking it later would refuse values that pass today, so it can only come as an opt-in (a new keyword, or a new `schema_version`), never silently.
- **`$ref` in a flow file** is a JSON Pointer into the flow file: `#/state/...`, or `#/$defs/...` for the flow's top-level `$defs` (§3.2). A schema that comes from a node type's code or manifest resolves its `$ref` within that schema, as JSON Schema does.
  - A `$ref` cycle is refused, so every schema is finite. That includes a schema that contains itself through `properties`, `items` or `additionalProperties`, such as a tree node whose child is a tree node.
  - Beside a `$ref`, only the annotation keywords, `$defs` and `$schema` are accepted.
  - Every schema written in a file is checked for its keywords and for cycles, whether or not anything refers to it.
- **No duplicate keys.** System.Text.Json's `JsonElement` keeps both copies of a key and serde_json's `Value` keeps the last, so without a rule the engines would read the same text differently. A duplicate can only be seen while the JSON is still text, or in a `JsonElement`, so the rule is pinned there:
  - **JSON text that Strata parses is refused if it has a key twice.** That covers a flow file (`FlowDocument.Parse(string)`, `FlowDocument::from_json`: `STRATA_ERR_FLOW_SCHEMA`), a manifest, and every response body a built-in node type parses (`strata.http`, `strata.model`, `strata.agent`, `strata.tool`: a fatal node error).
  - **A value the host or a node type gives already parsed is taken as it is.** A serde_json `Value` can't hold a duplicate. A .NET `JsonElement` can. So .NET refuses a `JsonElement` with a key twice wherever it takes one: `FlowDocument.Parse(JsonElement)`, `FlowState.FromJson`, and a node type's output. That way .NET never takes a value Rust couldn't have.
- **Depth.** A JSON value (state, input, output) nests at most 64 levels. A top-level array or object is level 1, each array or object inside it one more, and a scalar adds none, as System.Text.Json counts by default. A schema nests at most 32 levels after its `$ref`s are resolved: the root is level 1, and a schema under `properties`, `items` or `additionalProperties` is one level below its parent. Only the schemas the root reaches count.
- **Numbers too large.** JSON text with a number too large to be a finite `double` (`1e400`) is refused when parsed, as serde_json does. Neither engine can hold it.

**What a failed check reports.** Every failure is reported as an instance pointer (JSON Pointer into the value), the keyword that failed, and a schema pointer: the keyword's own location, in the referenced schema when it was reached through a `$ref`. As in JSON Schema, a keyword checks only values of its own kind, so `minLength` passes a number. One value can fail several keywords, and each failure is listed:
- `type`, `enum`, `const` and the bounds and lengths fail at the value itself. A value outside the 64-bit range fails `type` when the schema says `integer`.
- `required` fails once for each missing property, at the missing property's own location (`/a`), so that each failure has its own pointer.
- `additionalProperties: false` fails once for each property it forbids, at that property.
- `properties`, `items`, `$ref` and an `additionalProperties` schema never fail themselves. The schemas they lead to do, at each value they check: a map of strings with `{ "a": 1 }` fails `type` at `/a`, with the schema pointer `/additionalProperties/type`.

Failures are sorted by instance pointer, compared segment by segment as diagnostics are (§4.1), then by keyword in code-point order, so both engines list them alike. A node error's message lists them, and the schema fixtures pin the list. The message's wording is free.

### 4.3 The type check

"Fits" is decided on the subset, statically, after both schemas' `$ref`s are resolved:

- Same `type`, or `integer` into `number`. A nullable source into a non-nullable target is an error unless the target has a `default`.
- An `enum` or `const` source fits a target of the same base type whose `enum` (if any) includes every value.
- An object fits when every property the target **requires** exists in the source and fits, and the source has no property the target forbids (`additionalProperties: false`). A map's values must fit what the other side expects for each key, and a map never fits a closed target.
- An array fits when its `items` fit.
- A `template` is a `string`. A `value` has the type of its literal.
- `dyn` (an `expr` binding, a tool output without a schema) fits anything **at build time**, and is checked at run time instead.

These rules, exactly:
1. **`dyn`.** A source schema with none of `type`, `enum` and `const` is `dyn`, so it fits. A target with none of them takes anything.
2. **A schema's type** is its `type`. Without one, it comes from its `enum` or `const` values: their one JSON type, where whole numbers alone count as `integer` and any other number makes them all `number`, and `null` only makes it nullable. Values of several types make the schema `dyn`.
3. **Nullable** means `type` includes `"null"`, or `enum` or `const` holds `null`. A nullable source fits only a nullable target. A non-nullable target with a `default` also takes it, but only at the top of a node input: the input gets the `default` instead of `null`. Inside an object or array, or where a value is written into the state, there is no exception, because `default` is never written (§4.2).
4. **Base types** must be the same, or `integer` into `number`. A source that is only `"null"` fits any nullable target.
5. **`enum` and `const`.** When the target has either, the source must have one too, and every source value must equal one of the target's, by §4.2's equality.
6. **Objects.** Each side's schema for a key is as §4.2 ("Maps") defines it: its `properties` entry, or else its map schema. A key the source requires but has no schema for is `dyn` in the source.
   - Every property the target requires, the source must also require, and it must fit. A map requires none of its keys unless its `required` names them.
   - For every key that either side declares or the target requires, when both sides have a schema for it, the source's must fit the target's. So a property both declare must fit, required or not. A property only the source declares must fit the target's map schema. For a property only the target declares, the source's map schema must fit it.
   - When both are maps, the source's map schema must fit the target's.
   - When the target has `additionalProperties: false`, the source may declare no property the target doesn't, and must not be a map. A map's keys are open by design, so it is refused here rather than left to run time.
   - Whether the source itself is open (`true`, or no `additionalProperties`) is not checked at build time, against a closed target or a map. The run-time check finds a property that doesn't fit.
7. **Arrays.** The source's `items` must fit the target's. A missing `items` is `dyn`.

Constraints that aren't about type (`minimum`, `maximum`, lengths, item counts, `format`) are not part of "fits". They are checked at run time.

**At run time**, a flow node checks its resolved inputs against its input schema before invoking, and its output against its output schema and against the state schema at its `output` path before writing it. A failure is a **fatal** node error (not retried, FR-ER-01): the run takes the node's `fallback`, or writes a `failed` checkpoint as today (FR-ER-03).

**Where a run-time check can run.** Only a node's handler can fail. Every other callback the builder takes can't, in either engine: edge conditions (`Func<TState, bool>` / `Fn(&S) -> bool`), a map's items, key and input, reducers, a sub-graph's input and output, and a timer's due time. So a check of a typed node's own inputs and output runs in its handler, as above. A failure outside a handler has no way to become a node error. Q8 (decided) handles each case so that no such failure can go unnoticed:
- **A `when`:** see §3.5.
- **A map's `items`:** it must be a `path` binding, whose type is checked at build time (§4.1, check 7).
- **Reducers:** they only write each branch's or item's output at its own path, which that branch's or item's handler has already checked.

Making the engines' callbacks fallible is tracked for the framework as STR-162.

---

## 5. C# Design (Datalium.Strata.Flows)

A new package, `Datalium.Strata.Flows`, depending on `Datalium.Strata` and `Datalium.Strata.AI` (for the model and agent node types). It adds no type to the engine packages.

### 5.1 Core types

```csharp
namespace Datalium.Strata.Flows;

/// The state of every flow: an immutable JSON object. Serializes as the plain object,
/// so a checkpoint's state is exactly the flow's state, readable by the CLI and Desktop.
[JsonConverter(typeof(FlowStateConverter))]
public sealed class FlowState
{
    public static FlowState FromJson(JsonElement root);          // root must be an object
    public JsonElement Root { get; }
    public bool TryGet(string path, out JsonElement value);      // "extraction.risk"
    public FlowState With(string path, JsonElement value);       // copy-on-write
}

/// A parsed flow file. Holds no code.
public sealed class FlowDocument
{
    public static FlowDocument Parse(string json);               // throws FlowFormatException, also on a duplicate key
    public static FlowDocument Parse(JsonElement json);          // refuses a JsonElement with a duplicate key (§4.2)
    public string Id { get; }
    public string? Version { get; }
    public string SchemaVersion { get; }
}

/// What a node type declares, given its config. Not positional, so a member can be
/// added in 1.x without breaking a caller (design/52 R1, as HumanSignal).
public sealed record NodeSignature
{
    public required IReadOnlyDictionary<string, JsonElement> Inputs { get; init; }   // input name → JSON Schema
    public IReadOnlySet<string> RequiredInputs { get; init; } = new HashSet<string>();
    public JsonElement? Output { get; init; }                                         // null → dyn
    public bool Streams { get; init; }
}

/// A node type: an extension point (open; members added in 1.x have defaults, design/52 R3).
public interface IFlowNodeType
{
    string Type { get; }
    JsonElement ConfigSchema { get; }
    NodeSignature Describe(JsonElement config);

    /// Fails by throwing the engine's NodeException(NodeFailureKind, message, inner):
    /// Transient is retried by the node's policy, Fatal goes to its fallback (FR-ER-01).
    /// Any other exception propagates, as from a coded node: a bug, like a panic in Rust.
    ValueTask<JsonElement?> InvokeAsync(FlowNodeCall call, CancellationToken cancellationToken);
}

/// One call of a node: resolved inputs, its config, and the engine's node context
/// (thread id, node path, attempt, idempotency key, services, stream).
public sealed class FlowNodeCall
{
    public IReadOnlyDictionary<string, JsonElement> Inputs { get; }
    public JsonElement Config { get; }
    public NodeContext Context { get; }
}

public sealed class FlowNodeCatalog
{
    public static FlowNodeCatalog CreateDefault();                // the strata.* types
    public FlowNodeCatalog Add(IFlowNodeType nodeType);
    public FlowNodeCatalog AddTools(ToolRegistry tools);          // each tool usable by strata.tool
    public IReadOnlyCollection<NodeTypeManifest> Manifests { get; }
}

public sealed record FlowDiagnostic                              // not positional, as NodeSignature
{
    public required string Code { get; init; }
    public required string Message { get; init; }
    public required string Pointer { get; init; }
    public string? NodePath { get; init; }
    public FlowDiagnosticSeverity Severity { get; init; }
}

public sealed class FlowCheckResult
{
    public bool IsValid { get; }                                  // no errors (warnings allowed)
    public IReadOnlyList<FlowDiagnostic> Diagnostics { get; }
}

public sealed class FlowBuildOptions
{
    public IFlowResolver? Resolver { get; init; }                // resolves sub-flow refs
    public CheckpointPolicy Checkpointing { get; init; }          // passed to CompilationOptions; engine default (Boundaries) unless set
    // No services here: models, memory and secrets come with each run (RunOptions.Services), as for a coded graph.
}

public static class FlowBuilder
{
    public static FlowCheckResult Check(FlowDocument flow, FlowNodeCatalog catalog, FlowBuildOptions? options = null);

    /// Checks, then builds the graph through the public StateGraph API.
    /// Throws FlowCheckException (carrying the diagnostics) when Check finds an error.
    public static BuiltFlow Build(FlowDocument flow, FlowNodeCatalog catalog, FlowBuildOptions? options = null);
}

public sealed class BuiltFlow
{
    public StateGraph<FlowState> Graph { get; }                  // ordinary builder, still editable
    public CompilationOptions CompilationOptions { get; }         // GraphId / GraphVersion set from the flow
    public CompiledFlow Compile();                                // Graph.Compile(CompilationOptions), errors mapped to pointers
}

/// A compiled flow. Starting, resuming and signalling a run go through it, because it
/// checks what the engine can't: the initial state, and a signal's overrides (FR-SG-16).
/// Each method has the engine's overloads (with or without RunOptions) and returns what
/// the engine's method returns.
public sealed class CompiledFlow
{
    public CompiledGraph<FlowState> Graph { get; }                // the engine's graph, for everything else

    // Check the initial state against the state schema, then call the engine.
    public Task<GraphExecutionResult<FlowState>> RunAsync(
        string threadId, FlowState initialState, ICheckpointStore store, RunOptions options, CancellationToken cancellationToken = default);
    public StreamingRun<FlowState> RunStreaming(
        string threadId, FlowState initialState, ICheckpointStore store, RunOptions options, CancellationToken cancellationToken = default);

    // Check the overrides against the boundary's form and the state schema (§5.4), then call the engine.
    public Task<GraphExecutionResult<FlowState>> ResumeAsync(
        string threadId, HumanSignal signal, ICheckpointStore store, RunOptions options, CancellationToken cancellationToken = default);
    public StreamingRun<FlowState> ResumeStreaming(
        string threadId, HumanSignal signal, ICheckpointStore store, RunOptions options, CancellationToken cancellationToken = default);
    public Task<GraphExecutionResult<FlowState>> SignalAsync(
        string threadId, EventSignal signal, ICheckpointStore store, RunOptions options, CancellationToken cancellationToken = default);
}
```

A failed check refuses the call: the engine isn't called, nothing is written, and the result is a failed result that lists the check's failures, as when the engine itself refuses a resume.

### 5.2 Running a flow

```csharp
var flow    = FlowDocument.Parse(File.ReadAllText("contract-review.flow.json"));
var catalog = FlowNodeCatalog.CreateDefault().AddTools(tools);

var check = FlowBuilder.Check(flow, catalog);
if (!check.IsValid) { /* show check.Diagnostics: code, message, pointer */ }

CompiledFlow compiled = FlowBuilder
    .Build(flow, catalog, new() { Checkpointing = CheckpointPolicy.EveryNode })
    .Compile();

var input  = FlowState.FromJson(JsonDocument.Parse("""{ "contract_text": "…" }""").RootElement);
var result = await compiled.RunAsync(threadId, input, store, new RunOptions { Services = services });
```

`compiled.RunAsync` checks the initial state against the state schema, then calls the engine's `RunAsync`. `CompiledFlow.Graph` is the ordinary `CompiledGraph<FlowState>`: waking, recovering, the scheduler and the rest are the engine's own APIs, unchanged. A run started on `Graph` directly skips the initial-state check, so hosts start flows through `CompiledFlow`.

### 5.3 A custom node type

```csharp
public sealed class CrmLookup : IFlowNodeType
{
    public string Type => "acme.crm.lookup";
    public JsonElement ConfigSchema => Schemas.Parse("""{ "type": "object", "properties": { "region": { "type": "string" } } }""");

    public NodeSignature Describe(JsonElement config) => new()
    {
        Inputs = new Dictionary<string, JsonElement> { ["customer_id"] = Schemas.Parse("""{ "type": "string" }""") },
        RequiredInputs = new HashSet<string> { "customer_id" },
        Output = Schemas.Parse("""{ "type": "object", "properties": { "tier": { "type": "string" } } }"""),
    };

    public async ValueTask<JsonElement?> InvokeAsync(FlowNodeCall call, CancellationToken ct)
    {
        var crm = call.Context.Services!.GetRequiredService<ICrmClient>();   // the run's services
        Customer customer;
        try { customer = await crm.GetAsync(call.Inputs["customer_id"].GetString()!, ct); }
        catch (HttpRequestException e) { throw new NodeException(NodeFailureKind.Transient, e.Message, e); }
        return JsonSerializer.SerializeToElement(new { tier = customer.Tier });
    }
}
```

### 5.4 Resuming an approval

The engine's resume is unchanged (`ResumeAsync(threadId, signal, store, …)`, FR-HITL-05). A `HumanSignal`'s overrides already carry JSON values (`Overrides`, design/52's decision that signals' overrides are `JsonNode`), applied by the state's top-level keys. For a flow that means: a reviewer can replace any top-level property of the state.

`CompiledFlow.ResumeAsync` wraps the engine's call and first checks the overrides: each key must be allowed by the boundary's `interrupt.form`, and the state after the overrides must still fit the state schema. A failing override is refused before anything is written. The check is needed: both engines merge overrides into the state's JSON object by key and add a key the state doesn't have (checked @ `d4bce88`). So a host resumes a flow through `CompiledFlow`, and the same goes for `SignalAsync` with an event's overrides. The engine's own calls on `CompiledFlow.Graph` still work, but skip the check. This is the flow-level part of FR-SG-16; the engine-level `ValidationGuard` (FR-HITL-07, after 1.0) is not needed for it.

---

## 6. Rust Design (datalium-strata-flows)

A new crate, `datalium-strata-flows`, depending on `datalium-strata` and `datalium-strata-ai`. Same model, Rust idiom. Enums and structs that will grow are `#[non_exhaustive]` with constructors, and the node-type trait's later methods have defaults (design/52 R1, R3). No other library's type is in a public signature (design/52 R6): the expression engine and the schema validator stay private.

### 6.1 Core types

```rust
/// The state of every flow: a JSON object, cloned on write.
/// Serializes as the plain object (serde transparent), so checkpoints hold exactly the flow's state.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct FlowState(serde_json::Map<String, serde_json::Value>);

impl FlowState {
    pub fn from_value(value: serde_json::Value) -> Result<Self, FlowError>;   // must be an object
    pub fn get(&self, path: &str) -> Option<&serde_json::Value>;           // "extraction.risk"
    pub fn with(&self, path: &str, value: serde_json::Value) -> Result<Self, FlowError>;
    pub fn as_map(&self) -> &serde_json::Map<String, serde_json::Value>;
}

pub struct FlowDocument { /* private */ }
impl FlowDocument {
    pub fn from_json(json: &str) -> Result<Self, FlowError>;                 // refuses a duplicate key
    pub fn from_value(value: serde_json::Value) -> Result<Self, FlowError>;  // already parsed: duplicates are gone (§4.2)
    pub fn id(&self) -> &str;
    pub fn version(&self) -> Option<&str>;
}

#[non_exhaustive]
pub struct NodeSignature {
    pub inputs: BTreeMap<String, serde_json::Value>,   // input name → JSON Schema
    pub required_inputs: BTreeSet<String>,
    pub output: Option<serde_json::Value>,             // None → dyn
    pub streams: bool,
}

/// A node type: an extension point. Its async method returns the engine's `BoxFuture`,
/// as `StrataTool::execute_with` does, so no macro crate is part of the API (design/52 R6),
/// and it fails with the engine's `NodeError` (Transient, Fatal, TransientAfter), so the
/// node's retry policy classifies the failure as for a coded node (FR-ER-01).
pub trait FlowNodeType: Send + Sync + 'static {
    fn type_name(&self) -> &str;
    fn config_schema(&self) -> &serde_json::Value;
    fn describe(&self, config: &serde_json::Value) -> Result<NodeSignature, FlowError>;
    fn invoke<'a>(&'a self, call: FlowNodeCall<'a>)
        -> BoxFuture<'a, Result<Option<serde_json::Value>, NodeError>>;
}

pub struct FlowNodeCall<'a> { /* inputs, config, node context: accessors */ }

pub struct NodeCatalog { /* private */ }
impl NodeCatalog {
    pub fn with_defaults() -> Self;                       // the strata.* types
    pub fn add(self, node_type: impl FlowNodeType) -> Self;
    pub fn add_tools(self, tools: &ToolRegistry) -> Self;
    pub fn manifests(&self) -> Vec<NodeTypeManifest>;
}

#[non_exhaustive]
pub struct FlowDiagnostic { pub code: String, pub message: String, pub pointer: String,
                            pub node_path: Option<String>, pub severity: Severity }

pub fn check(flow: &FlowDocument, catalog: &NodeCatalog, options: &BuildOptions) -> CheckReport;
pub fn build(flow: &FlowDocument, catalog: &NodeCatalog, options: BuildOptions)
    -> Result<BuiltFlow, CheckReport>;

pub struct BuiltFlow { /* private */ }
impl BuiltFlow {
    pub fn graph(self) -> StateGraph<FlowState>;          // ordinary builder
    pub fn compile_options(&self) -> CompileOptions;      // graph id and version from the flow
    pub fn compile(self) -> Result<CompiledFlow, CheckReport>;
}

/// A compiled flow (§5.1): it checks the initial state, and a signal's overrides,
/// before calling the engine. Each method also comes without options (`run`, `resume`,
/// `signal`, `run_streaming`), as the engine's do, and returns what the engine's returns.
pub struct CompiledFlow { /* private */ }
impl CompiledFlow {
    pub fn graph(&self) -> &Arc<CompiledGraph<FlowState>>; // the engine's graph, for everything else
    pub async fn run_with(&self, thread_id: impl Into<String>, initial_state: FlowState,
        store: Arc<dyn CheckpointStore>, options: RunOptions) -> GraphExecutionResult<FlowState>;
    pub fn run_streaming_with(&self, thread_id: impl Into<String>, initial_state: FlowState,
        store: Arc<dyn CheckpointStore>, options: RunOptions) -> StreamingRun<FlowState>;
    pub async fn resume_with(&self, thread_id: impl Into<String>, signal: impl Into<LevelSignals>,
        store: Arc<dyn CheckpointStore>, options: RunOptions) -> GraphExecutionResult<FlowState>;
    pub async fn signal_with(&self, thread_id: impl Into<String>, signal: EventSignal,
        store: Arc<dyn CheckpointStore>, options: RunOptions) -> GraphExecutionResult<FlowState>;
}
```

### 6.2 Running a flow

```rust
let flow = FlowDocument::from_json(&std::fs::read_to_string("contract-review.flow.json")?)?;
let catalog = NodeCatalog::with_defaults().add_tools(&tools);

let options = BuildOptions::new()
    .with_checkpointing(CheckpointPolicy::EveryNode);       // passed to CompileOptions::with_checkpointing
let compiled = flows::build(&flow, &catalog, options)
    .map_err(report_diagnostics)?
    .compile()
    .map_err(report_diagnostics)?;

let input = FlowState::from_value(serde_json::json!({ "contract_text": "…" }))?;
let run = RunOptions::new().with_service(crm.clone());     // services come with the run, as for a coded graph
let result = compiled.run_with(thread_id, input, store.clone(), run).await;  // checks the state, then runs
```

`FlowState` is `Serialize + DeserializeOwned`, which a run with a store needs, as well as the builder's `Clone + Send + Sync + 'static`.

### 6.3 A custom node type

```rust
struct CrmLookup { config_schema: serde_json::Value }

impl FlowNodeType for CrmLookup {
    fn type_name(&self) -> &str { "acme.crm.lookup" }
    fn config_schema(&self) -> &serde_json::Value { &self.config_schema }
    fn describe(&self, _config: &serde_json::Value) -> Result<NodeSignature, FlowError> {
        Ok(NodeSignature::new()
            .with_input("customer_id", json!({ "type": "string" }), true)
            .with_output(json!({ "type": "object", "properties": { "tier": { "type": "string" } } })))
    }
    fn invoke<'a>(&'a self, call: FlowNodeCall<'a>)
        -> BoxFuture<'a, Result<Option<serde_json::Value>, NodeError>> {
        Box::pin(async move {
            let crm = call.context().service::<CrmClient>()          // the run's services
                .ok_or_else(|| NodeError::Fatal("no CrmClient on this run".into()))?;
            let customer = crm.get(call.input_str("customer_id")?).await
                .map_err(|e| NodeError::Transient(e.to_string()))?;
            Ok(Some(json!({ "tier": customer.tier })))
        })
    }
}
```

The API names in §5 and §6 are a sketch for review. They follow the engines' current naming (`RunOptions`, `CompilationOptions` / `CompileOptions`, `NodeContext`) and will be settled against the 1.0 API as released.

---

## 7. Cross-Language Edge Cases & Mitigations

- **Schema and serialization.** The flow file is a new wire format, `flow.schema.json` `1.0.0`, and the node-type manifest a second, `node-type-manifest.schema.json` `1.0.0`. Both follow STRATA-SPEC-005: versioned, only growing, a reader refuses an unknown version, fixtures in `schema/fixtures/`. **No existing wire format changes:** a flow's checkpoints are ordinary checkpoints whose `state` is the flow's JSON object, and its exported graph definition is an ordinary definition.
- **Numbers.** JSON numbers cross engines through `System.Text.Json` and `serde_json`. A number written without `.`, `e` or `E` and within the signed 64-bit range is kept as a 64-bit integer. Every other number is an IEEE double, including an integer written out in full but too large for 64 bits: that is how serde_json reads one, and the .NET flows layer reads it the same way. A value checked against `integer` must be within the 64-bit range (§4.2), and a non-finite number can't be written to the state. Fixtures pin the round trip and the edges (§8).
- **Tools that read flow files in JavaScript.** A browser canvas, an editor plug-in or a script that reads a flow file with `JSON.parse` changes it without saying so. Every number becomes a double, so an integer above 2^53 loses digits and `1.0` becomes `1`, which this spec reads as an integer. A duplicate key keeps its last copy, where §4.2 refuses the file. Keys that look like integers (`"2"`, `"10"`) move to the front of their object: that changes only the text, since key order has no meaning (§4.1), but it makes a noisy diff. A tool that writes a flow file back should edit the text, change only what was edited, and leave an unedited file byte for byte as it was. This is guidance, not a requirement: the engines read the file, and nothing here changes what they accept.
- **The same file builds the same graph.** Given one flow file and the same node types, both engines build graphs whose exported definitions are equal, and report the same diagnostics, in the same order, with the same pointers (fixtures, §8).
- **Expressions give the same result in both engines.** This is the hardest parity point. FR-XL-06 pins a **CEL subset** (§3.7), and Strata implements it in both engines itself (Q1). §3.7 also pins what the CEL specification leaves open, or what the engines' standard libraries would answer differently: strings as code points, string order, map key order, how numbers become text, the limits. Every case in the shared expression fixtures must pass in both engines, and the check refuses anything outside the subset.
- **Expressions are pure.** No clock, no randomness, no I/O. A `when` evaluated again after a crash gives the same route. No expression reads "now", so nothing a flow computes depends on when it runs.
- **Timing and state drift.** A flow inherits SPEC-002's time-gap problem (state frozen for days at an approval). The override check (§5.4) refuses an override that breaks the schema. Business-level staleness ("the price changed since") is still the flow's job: a node after the boundary can re-check. The engine's `ValidationGuard` (FR-HITL-07, after 1.0) will cover it generally.
- **Versions and recovery.** A run resumes only on a graph built from the same flow `id` and `version` (FR-SG-13). **A host must keep every flow version it still has runs for** and rebuild from it on recovery and resume. Rebuilding from an edited file under the same version string is the one way to break this. Hosts that store flows should treat a published version as immutable, and should key the stored file by a hash as well as the version.
- **Cross-engine resume.** A run started by one engine can be resumed by the other when every node type it uses exists in both with the same behaviour: the built-in types, by this spec. This extends the cross-engine migration test of STRATA-SPEC-005 to flows (§8). Custom node types give no such promise unless their author implements both.
- **CLI.** New `strata flow validate <file> [--catalog <manifest.json>…] [--tools <tools.json>…] [--format text|json]` (FR-CLI-12): parses and checks a flow against the built-in node types, any given manifests and any given tools (§3.6), with no code, and prints the diagnostics (exit code 1 on an error). `strata graph validate` is unchanged. Flow runs' checkpoints need nothing new: the CLI and Desktop read them as any checkpoint, and their state is plain JSON.
- **Failure and rollback.** A node type's failure is classified as today (transient: retried with the node's policy; fatal: straight to the fallback or a `failed` checkpoint). Input, output and state-schema failures are fatal (§4.3), and so is a `when` out of a typed node that fails to evaluate (§3.5). A failure while checking or building creates nothing; the flow isn't built. Nothing new is added to the error-recovery layer.

---

## 8. Testing and Benchmarks

| Test | What it pins | Where |
|:-----|:-------------|:------|
| **Build fixtures** | Flows that pass the check, warnings allowed, and the graph definition each engine must export from them (§3): topology, kinds, edge order, guarded edges, including the guarded default out of a composite node (§3.5), routes, joins, metadata and identity at every level. Both engines must produce equal definitions | `schema/fixtures/flows/build/` |
| **Diagnostic fixtures** | Flows and the exact diagnostics: codes, pointers, order. Every code and warning in §4.1, what a failed check makes the others skip, the order, and one flow with errors at every level | `schema/fixtures/flows/invalid/` |
| **Expression fixtures** | An expression, a state, and the result or the error. Covers every operator, function and macro in the subset, each pinned point of §3.7 (error absorption, code points, string and map order, number text, the limits), every run-time error kind, null and missing fields, and numbers at the edges | `schema/fixtures/flows/expressions/` |
| **Schema-fit fixtures** | Pairs of schemas and whether one fits the other (§4.3). Values, whether they match a schema, and the sorted list of failures (§4.2). Covers every kept keyword, each refused one, and each pinned point: integers and the write rule, exact number comparison, code-point lengths, equality, `default`, `$ref` and cycles, duplicate keys, depth | `schema/fixtures/flows/schemas/` |
| **Durability** | A flow killed mid-run resumes from its last committed node, in each engine; an approval answered after a restart continues; a map killed mid-way processes no item twice | Each engine's test suite, with SQLite and PostgreSQL |
| **Cross-engine resume** | A flow using only built-in types, started in one engine and interrupted, is resumed and completed by the other | The cross-engine CI workflow, extended |
| **Override check** | An override outside the form, or one that breaks the state schema, is refused before anything is written | Each engine |

**Benchmark (NFR-P-06).** The flows layer adds work a coded graph doesn't do: JSON state, path lookups, schema checks and expressions. It is measured before anyone claims a number: per-node overhead of a `strata.pass` and a `strata.transform` node against an equivalent coded node, and a 10,000-item map, in both engines, with the method and raw data in `benchmarks/RESULTS.md` (NFR-P-05). Until then, no performance claim is made about flows.

---

## 9. Where This Lands, and When

| Step | Where | When |
|:-----|:------|:-----|
| Draft and review this spec | Outside this repository, while Strata finished `1.0.0` | **Done 2026-11-30** |
| **One check against the 1.0 API, before rc.1** | The 1.0 API review (STR-128, `design/52`) | **Done 2026-12-01, against `d4bce88`, after all five of the review's fix PRs. Nothing in rc.1 blocks flows, and nothing needs to change before rc.1.** See "The rc.1 check" below |
| `Accepted` | The core brief, v1.26 | **Done 2026-12-01**. The requirements are folded into the core brief, v1.26, each as `Not built` and planned for a 1.x release |
| The design moves to the framework | `datalium/strata`: this spec, as `design/Arch-Specs/STRATA-SPEC-007.md`; `schema/flow.schema.json`, `schema/node-type-manifest.schema.json` and the fixtures in `schema/fixtures/flows/`, unchanged from their drafts | **Done 2026-12-17**, on `main`, released in `1.1.0`. No engine reads them yet |
| Build: Rust first, then .NET, then the CLI command | `datalium/strata` | Q1 2027, shipped in a 1.x minor release |

**The rc.1 check (2026-12-01).** Checked in both engines' source at `d4bce88`, after the 1.0 API review's fix PRs 1 to 5b and STRATA-SPEC-006's parity PRs. *(Since 2026-12-09 there is no rc: what was to be rc.1 ships as `1.0.0` on 2026-12-10. The check was against the 1.0 API, which is what ships, so it holds for `1.0.0`.)*

| What flows need | Rust | .NET | Result |
|:----------------|:-----|:-----|:-------|
| A JSON state type | `StateGraph<S>` needs `Clone + Send + Sync + 'static`; a sub-graph or map child adds `Serialize + DeserializeOwned` | No constraint on `TState`. State goes through `JsonSerializer`'s default options, which honour a `[JsonConverter]` on the type. `CompilationOptions.StateJsonOptions` (S7) comes after 1.0 and is additive | Holds |
| Every adder §3.3 uses, public | `add_async_fallible_node`, `add_conditional_edge`, `add_parallel_group_with`, `add_map_with`, `add_subgraph`, `add_interrupt_boundary_with` (`BoundaryOptions`), `add_wait_for_event_with`, `add_timer`, `set_recovery_policy`, `set_timeout`, `set_node_metadata` | The same, as `Add…` / `Set…` methods | Holds. (A timer due at a time from the state, `add_timer_until` and .NET's due-time `AddTimer`, is also public, but flows don't use it in 1.0, §3.3.) Fix PR 3 made `CompiledGraph::definition`, the closure aliases and `mod subgraph` private in Rust. Flows use none of them, and `to_definition()` stays public |
| Graph identity from the flow | `CompileOptions::with_graph_id`, `with_graph_version` | `CompilationOptions` `GraphId`, `GraphVersion` | Holds |
| Services in a node's context | Typed, per run: `RunOptions::with_service`, read with `NodeContext::service::<T>()` | Per run: `RunOptions.Services`, read from `NodeContext.Services` | Holds. The sketches in §5 and §6 took services at build time; corrected to per run |
| Streaming with retries | The streaming adders can't fail, but every node's context carries the stream on a streaming run | `NodeContext.Stream` is set on every node of a streaming run | Holds. Flows use the fallible adder for every node type (§3.6) |
| Overrides on an object state by key | `HumanSignal::with_override(key, Value)`. The engine merges into the JSON object by key | `HumanSignal.Overrides` is `IReadOnlyDictionary<string, JsonNode?>`. Merged by key, the same way | Holds. A key the state lacks is added, so the flow-level check in §5.4 is required |
| Rust names | Fix PR 5a renamed `RunConfig` → `RunOptions`, `Backoff` → `RetryBackoff`, `Join` → `JoinPolicy`, `*Def` → `*Definition` | — | This spec already uses the new names |

Three corrections to this spec came out of it, all in the flows layer and none in the engine:
- services come per run, not at build time;
- every typed node uses the fallible adder;
- the Rust node-type trait returns the engine's `BoxFuture` and `NodeError`, not `async_trait` and `StrataError`.

One gap was found: callbacks other than a node's handler can't fail (§4.3, Q8). Flows work around it (§3.5). The framework fix, fallible conditional edges in both engines and fallible map callbacks in Rust, is additive and is tracked as **STR-162** for a 1.x release. Flows don't depend on it.

New packages in a 1.x release don't break anything, so this needs no 2.0. Whether `Datalium.Strata.Flows` and `datalium-strata-flows` first ship with a preview suffix while their API settles is open question Q4.

---

## 10. Open Questions

| # | Question | Lean |
|:--|:---------|:-----|
| Q1 | **Which CEL implementation in each engine.** Rust has the `cel` crate (cel-rust). .NET has several independent, unofficial packages (`Cel`, `Cel.Core`, `Celly`, `Cel.NET` and others), none official. Parity matters more than features | **Decided 2026-12-01: Strata writes the subset itself, in both engines,** with no CEL library. The subset is small, both engines then run the same design against the same fixtures, and no library's type, release cycle or bugs enter the API (design/52 R6). §3.7 defines it. "The subset only removes, never changes" keeps a later switch to a full CEL library open |
| Q2 | **JSON Schema validation.** Use a library in each engine, or implement the subset (§4.2) | **Decided 2026-12-01: Strata checks the subset itself, in both engines,** with no JSON Schema library. It is small, both engines then check alike, and no library's types enter the API. §4.2 defines it. **No regular expressions in 1.0:** `pattern`, `patternProperties` and CEL's `matches` are refused, because the dialects differ (§4.2). If they come later, they come with one pinned syntax for both engines. A file that is valid today stays valid |
| Q3 | **Path syntax.** Dot paths (`extraction.risk`), or JSON Pointer (`/extraction/risk`) | **Decided 2026-12-01: dot paths** in the flow file (what people write and CEL uses), as `flow.schema.json` enforces. JSON Pointer only for diagnostics' locations in the file |
| Q4 | **Package maturity.** Ship the flows packages under the 1.x stability promise at once, or with a preview suffix first | A preview suffix for one or two minor releases, so the API can still change; the flow file format is stable from its `1.0.0` either way |
| Q5 | **`expr` bindings' types.** Infer CEL types statically in 1.0, or check them only at run time | Run time only in 1.0 (§3.4), with a warning; the common case (picked paths) is fully checked. Static inference later: with our own implementation (Q1), a type checker over the parsed expression and the state schema is ours to add |
| Q6 | **Parallel branches with more than one node.** The engine's branches are single handlers (design/22, "not built") | 1.0 of flows matches the engine: one typed node per branch. **Confirmed 2026-12-01:** neither engine takes a sub-graph as a branch; a branch is a handler (`Branch`, `StreamingBranch` / `branch`, `async_branch` and their streaming forms). A branch with several steps needs an additive engine method in 1.x. Until then, a flow runs the steps after the group, or uses a map |
| Q7 | **Code export** (a flow as C# or Rust source) | Not in this spec. It needs the format to settle first |
| Q8 | **Run-time failures outside a handler** (§4.3): a `when` that fails to evaluate, a map's `items` that isn't an array, a reducer's result that doesn't fit the state schema. The engines' callbacks for these can't fail | **Decided 2026-12-01, no engine change.** **A `when`** (§3.5): out of a typed node, the node's handler evaluates it first, and an error is a fatal node error, so its `fallback` applies. Out of a group, map, sub-flow or wait, an error counts as `false`, and the default edge is taken only if every earlier `when` evaluated cleanly, so the run fails with `NoMatchingEdge` and never takes a wrong route. The expression's error goes to the trace. **`items`:** a `path` binding only in 1.0, checked at build time. **Reducers:** write only outputs their handlers already checked. **The framework fix**, fallible conditional edges in both engines and fallible map callbacks in Rust, is **STR-162** (1.x, additive). When it lands, flows use it internally and the flow file doesn't change |

---

## 11. Non-Goals

- **No change to the engine.** No new node kind, no change to routing, checkpoints, recovery or the graph definition format.
- **No visual editor**, and nothing about how one stores, versions or shows flows.
- **No inline code** in a flow: no JavaScript or Python steps. Logic is an expression or a node type in C# or Rust.
- **No code generation** from a flow (Q7).
- **No new transport.** Serving a flow over HTTP or as an app is the host's job, as it is for a coded graph (core brief §8).
- **No secrets in flow files.** Ever.

---

## 12. Requirement Changes

Folded into the core brief in v1.26 (2026-12-01), when this spec was `Accepted`, each as `Not built`, planned for a 1.x release (§9).

| ID | Change |
|:---|:-------|
| FR-SG-14 | **New.** A graph can be built from a flow file in both engines, through the public builder with no engine special case: typed nodes, parallel groups, maps, sub-flows, waits, timers, approvals, retries, timeouts and fallbacks, with ordered conditional edges whose conditions are expressions. The flow's `id` and `version` are the graph identity (FR-SG-13), and building a flow then exporting it gives a definition whose topology matches, except that a default edge out of a composite node is exported as guarded (§3.5) |
| FR-SG-15 | **New.** A node catalog maps node type names to implementations, each with a config schema, an input and output signature, and whether it streams. Built-in types (`strata.pass`, `.transform`, `.model`, `.agent`, `.tool`, `.http`, `.memory.recall`, `.memory.store`); every registered tool usable as a node; custom node types in C# and Rust; node types describable by a manifest without code |
| FR-SG-16 | **New.** A flow's state is a JSON object checked against the flow's state schema, using the JSON Schema subset of §4.2, which Strata implements in both engines: the initial state before a run, each node's inputs and output at run time, and a signal's overrides before a resume (against the boundary's form and the state schema). A failing check is a fatal node error, or a refused resume |
| FR-CV-09 | **New.** Before building, a flow is checked as a whole: the file format, node types and config, the JSON Schema subset, bindings (missing, unknown paths, type fit), expressions, parallel output conflicts and sub-flow references, then the existing FR-CV checks. All diagnostics are reported at once, each with a code and a JSON Pointer into the file. New codes: `STRATA_ERR_FLOW_SCHEMA`, `STRATA_ERR_SCHEMA_UNSUPPORTED`, `STRATA_ERR_UNKNOWN_NODE_TYPE`, `STRATA_ERR_NODE_CONFIG`, `STRATA_ERR_BINDING_MISSING`, `STRATA_ERR_BINDING_PATH`, `STRATA_ERR_BINDING_TYPE`, `STRATA_ERR_EXPRESSION`, `STRATA_ERR_OUTPUT_CONFLICT`, `STRATA_ERR_UNRESOLVED_FLOW` |
| FR-XL-05 | **New.** The flow file (`schema/flow.schema.json`) and the node-type manifest (`schema/node-type-manifest.schema.json`) are versioned wire formats under STRATA-SPEC-005. The same flow file, with the same node types, builds equal graphs and the same diagnostics in both engines; a flow run using only built-in node types can be resumed by either engine. Shared fixtures in `schema/fixtures/flows/` |
| FR-XL-06 | **New.** Flow expressions are a pinned subset of CEL (§3.7), implemented by Strata in both engines. They are pure (no clock, randomness or I/O) and bounded in length, depth, cost and size. They give the same result or error kind in both engines for every case in the shared expression fixtures |
| FR-CLI-12 | **New.** `strata flow validate <file> [--catalog <manifest.json>…] [--tools <tools.json>…] [--format text\|json]` checks a flow file against the built-in node types, any given node-type manifests and any given tools (each file a tool registry's manifest array), with no code, and prints the diagnostics; exit code 1 on any error. *(Tools added in core brief v1.28)* |
| NFR-P-06 | **New.** The flows layer's overhead is benchmarked in both engines before any public claim: per-node overhead against an equivalent coded node, and a 10,000-item map, in `benchmarks/RESULTS.md` |

No existing requirement is amended. FR-XL-04 keeps its meaning: a graph definition remains an export, and a flow file is a separate source format.

---

## Implementation Status

**Not built (2026-12-17).** The spec, the two schemas and the fixtures are in this repository; nothing that reads them is:

| Part | Status |
|:-----|:-------|
| `schema/flow.schema.json`, `schema/node-type-manifest.schema.json` | In `schema/`, version `1.0.0` of each format. No engine reads or writes them in 1.0 |
| `schema/fixtures/flows/` | Diagnostic, build, expression and schema fixtures, and the built-in types' manifests. Run by no test yet: the flows layer's tests will run every one in both engines (§8) |
| `Datalium.Strata.Flows`, `datalium-strata-flows` | Not built. Rust first, then .NET (§9) |
| `strata flow validate` (FR-CLI-12) | Not built |
| The flows benchmark (NFR-P-06) | Not run |

---

## Revision history

| Date | Change |
|:-----|:-------|
| 2026-11-30 | First draft |
| 2026-12-01 | The rc.1 check (§9): nothing in rc.1 blocks flows. The C# and Rust sketches corrected to the 1.0 API. Q6 answered; Q8 added |
| 2026-12-01 | Q1 decided: Strata writes the CEL subset itself. §3.7 defines it |
| 2026-12-01 | Q2 decided: Strata checks the JSON Schema subset itself, with no regular expressions in 1.0. §4.2 defines it |
| 2026-12-01 | Q8 decided: a failing `when` never picks a route (§3.5). The framework fix is STR-162 |
| 2026-12-01 | The flow file's and the node-type manifest's JSON Schemas, and the first fixtures, drafted beside the spec. That settled §3.3's gaps: static bindings, inline flows' identity, the `retry` and `join` keys, and no `item_key` or `wake_at` in 1.0 |
| 2026-12-01 | Read-through before acceptance. Map templates read `state.item` and `state.index`. Numbers: an integer too large for 64 bits is read as a double, and an `integer` outside 64 bits is refused. `CompiledFlow` defined, so the initial state is always checked. Diagnostics have a defined order. Duplicate keys pinned where they can be seen. A sub-flow `ref` needs a `version`. Q3 decided. Smaller fixes: the guarded default edge in the topology promise, node type names, checks 6 and 7, non-positional .NET records, how a .NET node type fails, §9's wording |
| 2026-12-01 | **`Accepted`.** Its requirements folded into the core brief, v1.26, each `Not built` |
| 2026-12-01 | §3.7 pinned further while writing the expression fixtures, and checked against CEL's conformance tests. The rule now allows an error where CEL gives a value, but never a different value. Also added: what the check refuses (syntax and names, not types); how nodes are counted for depth and cost; template syntax and JSON output; index, map literal, `!!`/`--`, int-vs-double comparison and conversion rules, each with its error kind. The expression length limit is in code points, and only §3.7 checks it: `flow.schema.json` dropped its `maxLength`. No requirement changes |
| 2026-12-01 | §4.2 and §4.3 pinned further while writing the schema fixtures. Added: malformed keywords and boolean schemas are refused; where a refusal is reported; how depth is counted; numbers too large are refused when parsed; where each failure is reported, and failures sorted segment by segment as diagnostics are; the fit rules stated exactly. No requirement changes |
| 2026-12-01 | §4.1 pinned further while writing the diagnostic fixtures. Added: where each check reports, what a failed check makes the others skip, how a path resolves, and codes and pointers for the three warnings. Check 2 covers the schemas written in the flow file; a node type's own schemas are checked when it joins the catalog. Check 7 adds a map's `output` as an array, `item` and `index`, and `interrupt.form` against the state. Check 8's boolean rule is stated from a `when`'s outermost node (§3.7). Check 10 checks a resolved child. Check 12 follows the engine's validation, including its skips, and reports a node name used twice, which the engine's builder doesn't refuse. §3.5: a default edge is one after a `when`. §3.6: `strata.pass` returns `null`. §4.2: when depth is counted. No requirement changes |
| 2026-12-01 | Build fixtures written, in `fixtures/flows/build/` rather than `valid/`. §3 says what a built flow exports, from the engines' export code: an identity at every level, edge and route order, metadata, and joins (a `first_matching` join's `condition` is its `when`). `flow.schema.json` refuses an empty metadata key, which the engines' `SetNodeMetadata` refuses. No requirement changes |
| 2026-12-01 | The built-in types pinned (§3.6). Each one's config, inputs and output are its manifest's, now in the fixtures for all eight. `strata.tool` takes its inputs from its tool's `parameters`, check 4 refuses a tool name the catalog doesn't have, and a tool whose parameters leave the subset is check 2 at the node's `type`. The tool's text result is parsed as JSON, or kept as a string. `strata.model` and `strata.agent` without `output_schema` answer with a string: a manifest's `from_config` takes an `otherwise`. `strata.transform`'s output is `dyn`, and its fields get check 8. `strata.http`'s config, inputs, output and failures defined. The CLI checks built-in types against their own signatures and reads tools with `--tools`: **FR-CLI-12 amended** (core brief v1.28) |
| 2026-12-02 | Maps in the subset, before the schemas move to `datalium/strata`: `additionalProperties` may be a schema (§4.2, "Maps"), so a tool with a map argument can be a `strata.tool` node. A path steps into a map's keys (§4.1). Fit rules for maps (§4.3): a map never fits a closed target. The built-ins' maps are maps of strings in their manifests, which replaces check 4's rule for them. No requirement changes |
| 2026-12-02 | §7: a warning for tools that read flow files in JavaScript (numbers, duplicate keys, key order) and write them back. Guidance only. No requirement changes |
| 2026-12-09 | No framework rc: `1.0.0` ships on 2026-12-10. §9 follows: the spec and its schemas move to `datalium/strata` after `1.0.0`, and the rc.1 check holds for `1.0.0`, since it was made against the 1.0 API. No requirement changes |
| 2026-12-17 | Moved to `datalium/strata` as `design/Arch-Specs/STRATA-SPEC-007.md`, with its schemas and fixtures in `schema/`, unchanged. Its §0, on planning, is left out, and the other sections keep their numbers. §9 and the front matter say where the files are, and Implementation Status is added. No requirement changes |

---

*End of Spec*
