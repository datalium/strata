# STRATA-SPEC-007 schemas and fixtures

The wire schemas and fixtures for [STRATA-SPEC-007](../../../design/Arch-Specs/STRATA-SPEC-007.md) (definition-driven graphs, "flows"). The flow file and the node-type manifest are versioned wire formats under [STRATA-SPEC-005](../../../design/Arch-Specs/STRATA-SPEC-005.md) (FR-XL-05).

**Not built yet.** No engine reads these files in 1.0: the flows layer, `Datalium.Strata.Flows` and `datalium-strata-flows`, comes in a 1.x minor release (SPEC-007 §9). Its tests will run every fixture here in both engines. Until then, the files pin the format, so tools can read and write flow files against them.

Paths are under `schema/`.

| File | What it is |
|:-----|:-----------|
| `flow.schema.json` | The flow file, version `1.0.0` (SPEC-007 §3). It checks structure only (`STRATA_ERR_FLOW_SCHEMA`). The flows layer checks the rest (§4.1) |
| `node-type-manifest.schema.json` | A node type described without its code, version `1.0.0` (§3.6) |
| `fixtures/flows/valid/` | Flows that must pass the structure check |
| `fixtures/flows/invalid/` | Flows and every diagnostic the check gives them, in order (§4.1). See "Diagnostic fixtures" below |
| `fixtures/flows/build/` | Flows and the graph definition each engine must export after building them (§3, §8). See "Build fixtures" below |
| `fixtures/flows/manifests/` | Manifests that must pass the manifest schema: the eight built-in types, and test node types (`acme.*`) |
| `fixtures/flows/tools/` | Tools for the catalogs, each file an array as a tool registry's manifest is (§3.6, "Tools for the CLI") |
| `fixtures/flows/expressions/` | Expression cases for the CEL subset (§3.7), one file per area. Both engines must pass every case. See "Expression fixtures" below |
| `fixtures/flows/schemas/` | JSON Schema subset cases (§4.2) and schema-fit pairs (§4.3). See "Schema fixtures" below |

## Diagnostic fixtures

`fixtures/flows/invalid/` holds one flow per file, with every diagnostic the check gives it:

| Key | Required | Meaning |
|:----|:---------|:--------|
| `description` | Yes | What the fixture pins, for people |
| `catalog` | Unless check 1 fails | The node types the check knows: file names in `manifests/`, without `.json`. Nothing else is in the catalog, not even the built-in types. A runner builds the catalog from these manifests |
| `tools` | No | The tools in the catalog, for `strata.tool` and `strata.agent`: file names in `tools/`, without `.json`. Without it, the catalog has no tools |
| `resolver` | No | The flows the host's resolver returns, each a whole flow file, found by its `id` and `version` (check 10). Without it, no `ref` resolves |
| `flow` | Yes | The flow |
| `diagnostics` | Yes | Every diagnostic, `{ "code", "pointer" }`, in the order of §4.1. Warnings are in the list too: their codes start with `STRATA_WARN_` |

A runner compares codes and pointers, in order. The message and the node path are free text and aren't compared. No two diagnostics share a pointer, a check and a code (§4.1), so the order never depends on a message.

**Check 1.** The fixtures whose one diagnostic is `STRATA_ERR_FLOW_SCHEMA` have no `catalog`: when check 1 fails, no other check runs (`check-1-stops-the-rest`). Their pointers are where Strata's own check reports the error:
- an unknown key's own location;
- a wrong value's location;
- or the object that lacks a required key or matches none of its shapes.

A generic JSON Schema validator reports some of these at the enclosing node instead. That's expected: Strata checks flows itself, in both engines (Q2).

**Checks 2 to 12.** Every other fixture's flow passes `flow.schema.json`. Between them they give every code of §4.1 and every warning:

| Check | Fixtures |
|:------|:---------|
| 2 Schema subset | `schema-unsupported-state`, `schema-unsupported-places`, `tool-schema-unsupported` |
| 3 Node types | `unknown-node-type` |
| 4 Config | `node-config`, `tool-node`, `built-in-types` |
| 5 Inputs bound | `binding-missing`, `tool-node`, `built-in-types` |
| 6 Paths | `binding-path`, `binding-path-map`, `binding-path-into-map` |
| 7 Types | `binding-type`, `binding-type-static`, `binding-type-child`, `interrupt-form`, `tool-node`, `tool-map-argument`, `binding-path-into-map`, `built-in-types` |
| 8 Expressions | `expression`, `expression-when-type`, `built-in-types` |
| 9 Output conflicts | `output-conflict` |
| 10 Sub-flow refs | `unresolved-flow` |
| 11 Dangling names | `dangling-edge` |
| 12 Topology and names | `missing-entry`, `missing-entry-nested`, `orphan-and-no-terminal`, `unguarded-cycle`, `groups-and-names`, `wait-and-boundary-in-map` |
| Warnings | `warnings`, plus some in `expression`, `orphan-and-no-terminal`, `order` and `built-in-types` |
| Order | `order`; `errors-at-every-level` has errors at each level of nesting |

Several fixtures also pin what a check skips after another fails (§4.1, "When a check can't run"): `schema-unsupported-state`, `unknown-node-type`, `node-config`, `binding-path-map`, `unresolved-flow`, `missing-entry`, `groups-and-names`, `tool-node` and `tool-schema-unsupported`.

**The manifests.** The eight `strata.*` manifests describe the built-in types (§3.6): the engines' built-ins must take the same config and have the same inputs and output. The exception is `strata.tool`'s inputs, which are its tool's parameters, so its manifest lists none. The `acme.*` manifests are test node types.

## Build fixtures

`fixtures/flows/build/` holds one flow per file, with the graph definition both engines must export once they have built it (SPEC-007 §3, "What a built flow exports"):

| Key | Required | Meaning |
|:----|:---------|:--------|
| `description` | Yes | What the fixture pins, for people |
| `catalog` | Yes | As for the diagnostic fixtures |
| `tools` | No | As for the diagnostic fixtures |
| `resolver` | No | As for the diagnostic fixtures |
| `flow` | Yes | The flow |
| `diagnostics` | Yes | What the check gives the flow, compared as for the diagnostic fixtures: warnings only, or `[]`. A warning doesn't stop the build |
| `definition` | Yes | What `ToDefinition` / `to_definition` writes for the built and compiled graph |

A runner checks the flow, builds and compiles it, and compares the export with `definition` as JSON: arrays in order, object keys in any order.

| Fixture | Pins |
|:--------|:-----|
| `minimal` | The smallest flow. A flow without a version has a `null` identity version |
| `edges` | Edge order. An edge with a `when` is guarded; a typed node's default edge stays plain. An explicit entry point. Metadata as written, `{}` included; the flow's own metadata isn't exported. A warning doesn't stop the build |
| `composite-default-edges` | The guarded default edge out of a parallel group, a map, a sub-flow and both kinds of wait (§3.5). An edge with no `when` before it stays plain |
| `routes` | `on_failure`, then `on_reject`, then `on_timeout` edges after the flow's edges, each in node order. Approvals with and without a timeout, one inside a sub-flow |
| `joins` | Branch order and metadata. A join is exported only when it isn't the default. A `first_matching` join's `condition` is its `when`. Group and map options aren't exported |
| `identity` | Derived identities at every depth, in a map's template too. A `ref` keeps its own identity |
| `contract-review` | The spec's example (§3.1), with a `strata.tool` node checked against its tool |
| `batch-enrichment` | A flow with warnings, a map with a join, a `ref`, and a wait's timeout route |

## Expression fixtures

`fixtures/flows/expressions/` holds one file per area of the CEL subset (§3.7). A file is `{ "description", "cases": [ … ] }`. Each case has:

| Key | Required | Meaning |
|:----|:---------|:--------|
| `name` | Yes | Kebab-case, unique in its file. A runner names the test `<file>/<name>` |
| `expr` or `template` | One of them | The expression, or a template (§3.7 "Templates") |
| `state` | No | The value of `state`. Defaults to `{}` |
| `result` | One of these three | The value the expression gives |
| `error` | | The run-time error kind: `no_such_key`, `no_matching_overload`, `division_by_zero`, `overflow`, `index_out_of_range`, `invalid_argument`, `cost_limit` or `size_limit` |
| `refused` | | The check refuses the expression. Always `STRATA_ERR_EXPRESSION` |
| `note` | No | Why the case is there, for people |

**Reading the numbers.** `state` and `result` are read with §3.7's rule, as the engines read a state: a number written without `.`, `e` or `E` and within 64 bits is an `int`, and any other number is a `double`. So `"result": 3` and `"result": 3.0` are different results.

**Comparing a result.** A result matches when it has the same CEL type and the same value: `1` doesn't match `1.0`. List order counts, map key order doesn't. A `double` that isn't finite can't be written in JSON, so those cases compare inside the expression instead (`1.0 / 0.0 > 1.7976931348623157e308`).

**An error** matches on its kind only. The message is free text.

**Large states.** In `limits.json` only, a value inside `state` may be `{ "$repeat": <string or array>, "times": n }`. It stands for the string or array repeated `n` times, so a test of the 1,048,576 size limit needs no megabyte of JSON. A runner expands it before it reads the state.

**Where each part of §3.7 is covered** (654 cases):

| Part of §3.7 | File: cases |
|:-------------|:------------|
| Literals and escapes | `literals.json`; outside the subset in `refused.json` (`escape-*`, `*-literal*`) |
| JSON values to CEL, number kinds, 64-bit edges | `values.json` |
| Field selection, index, missing vs `null` | `access.json`, `has.json` |
| `&&` / `\|\|` error absorption, `!`, `?:`, `!!x` | `logic.json` |
| Equality across types, int vs `double` | `equality.json` |
| Ordering, strings by code point | `ordering.json` (`string-bmp-top-before-astral`) |
| Checked integer arithmetic, `/` and `%` | `arithmetic-int.json` |
| IEEE 754 doubles, no implicit conversion | `arithmetic-double.json` |
| Code-point `size`, ordinal string functions | `strings.json` |
| `+` on lists, `in`, `size` | `lists-maps.json` |
| Macros, map key order, errors in macros, scope | `macros.json` (`map-keys-code-point-order`, `all-error-then-false`, `shadowing`) |
| `int`, `double`, `string` and their string forms | `conversions.json` |
| Template syntax, number text, JSON of lists and maps | `templates.json` |
| Length, depth, cost, size | `limits.json` |
| What the check refuses | `refused.json`, plus a few in `macros.json`, `templates.json` and `limits.json` |

| Error kind | Example case |
|:-----------|:-------------|
| `no_such_key` | `access.json` `select-missing` |
| `no_matching_overload` | `arithmetic-int.json` `int-plus-double` |
| `division_by_zero` | `arithmetic-int.json` `divide-by-zero` |
| `overflow` | `arithmetic-int.json` `add-overflow` |
| `index_out_of_range` | `access.json` `index-out-of-range` |
| `invalid_argument` | `conversions.json` `int-from-string-fraction` |
| `cost_limit` | `limits.json` `cost-past-limit` |
| `size_limit` | `limits.json` `size-string-past-limit` |

**Where CEL is the reference.** Where CEL's specification decides a case, the case follows it, checked against CEL's conformance tests (`cel-expr/cel-conformance`, `tests/simple/testdata`). Where it doesn't, the case follows a pin in §3.7. Some cases are errors where CEL gives a value, as §3.7's rule allows: `string(1.5)`, `double("NaN")`, `double("1.")`.

## Schema fixtures

`fixtures/flows/schemas/` holds one file per area, each `{ "description", "cases": [ … ] }`. A case is one of three kinds.

**A value against a schema** (`validate-*.json`, `limits.json`):

| Key | Required | Meaning |
|:----|:---------|:--------|
| `name` | Yes | Kebab-case, unique in its file |
| `schema` | Yes | The schema. Its `$ref`s resolve within it |
| `value` or `value_text` | One of them | The value, or JSON text a runner parses as Strata does. `value_text` holds what a parsed fixture can't: a duplicate key, more than 64 levels, a number too large, an exponent |
| `failures` | One of these two | The sorted failure list (§4.2), each `{ "instance", "keyword", "schema" }`. `[]` means valid |
| `rejected` | | The value is refused before the check: `duplicate_key`, `too_deep` or `number_out_of_range` |
| `written` | No | With `failures: []`: the value as written to the state, after the integer write rule. Compared as an expression result is: `1` doesn't match `1.0` |
| `note` | No | For people |

**A refused schema** (`unsupported.json`, `limits.json`): `{ "name", "schema", "unsupported": [ … ] }`, where `unsupported` lists the pointers into the schema that the check reports with `STRATA_ERR_SCHEMA_UNSUPPORTED`, in diagnostic order (§4.1). The pointers follow §4.2's "Where a refusal is reported".

**A fit pair** (`fit.json`): `{ "name", "source", "target", "into"?, "fits" }`. `fits` says whether `source` fits `target` at build time (§4.3). `into` is `"input"` when the target is the top of a node input, where a `default` takes a `null`; without it, the target is a place in the state. Each schema's `$ref`s resolve within that schema.

Numbers are read as for expressions: `3` is an integer and `3.0` isn't, and an integer written past 64 bits is a double. So `-9223372036854775809` is the double −2^63, which is in range (`validate-types.json` `integer-past-min-rounds-in`).

| File | Covers |
|:-----|:-------|
| `validate-types.json` | `type`, nullable types, integers, the 64-bit range, the write rule |
| `validate-numbers.json` | The four bounds, compared by exact value |
| `validate-strings.json` | Lengths in code points; `format` and the annotations never check |
| `validate-arrays.json` | `items`, `minItems`, `maxItems` |
| `validate-objects.json` | `properties`, `required`, `additionalProperties` (closed, and maps), escaped and unusual keys |
| `validate-equality.json` | `enum` and `const` |
| `validate-refs.json` | `$ref`, `$defs`, `default` never written |
| `validate-failures.json` | The order of a long failure list |
| `limits.json` | Value depth, schema depth, duplicate keys, numbers too large |
| `unsupported.json` | Every refused keyword, malformed keywords, bad and cyclic `$ref`s |
| `fit.json` | The fit rules of §4.3 one by one, maps included |

**Checking these files.** Every valid fixture and manifest must pass its schema. An invalid fixture's `flow` must fail `flow.schema.json` when its diagnostic is `STRATA_ERR_FLOW_SCHEMA`, and pass it otherwise, as must its `resolver` flows. A build fixture's `flow` and `resolver` flows must pass `flow.schema.json`, and its `definition` must pass `graph-definition.schema.json`. Every name in a `catalog` must be a file in `manifests/`, and every name in `tools` a file in `tools/`. A tools file is an array of `{ "name", "description", "parameters" }` with no name twice. Both schemas must be valid JSON Schema 2020-12. Every expression case must have the keys above, with exactly one of `result`, `error` and `refused`. Any 2020-12 validator can run this, for example Python's `jsonschema` 4.18 or later.
