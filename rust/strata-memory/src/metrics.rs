//! The names of the metrics the stores record, through the `metrics` facade:
//! a dashboard's contract, the same names the .NET stores emit
//! (`design/34-Storage-Hardening.md`, `design/41-Checkpoint-Efficiency.md`,
//! `design/45-Long-Term-Memory.md`).

/// The counter of store calls repeated after a transient failure, by
/// [`STORE_LABEL`] (`postgres`, `redis`) and [`OPERATION_LABEL`] (`save`,
/// `load`, `list`, `lease`, `migrate`, `purge`, `append`, and `memory` for
/// every call of a memory store).
pub const RETRIES_METRIC: &str = "strata.store.retries";

/// The label naming the store a call was made in.
pub const STORE_LABEL: &str = "strata.store";

/// The label naming the call that was repeated.
pub const OPERATION_LABEL: &str = "strata.store.operation";

/// The histogram of saves per flush, by [`STORE_LABEL`].
pub const FLUSH_SIZE_METRIC: &str = "strata.store.flush.size";

/// The histogram of how long a save waited for its flush to start, in
/// seconds, by [`STORE_LABEL`].
pub const FLUSH_WAIT_METRIC: &str = "strata.store.flush.wait";

/// The histogram of the JSON a store wrote for each saved checkpoint, in
/// bytes, by [`STORE_LABEL`] and [`ENCODING_LABEL`].
pub const CHECKPOINT_SIZE_METRIC: &str = "strata.store.checkpoint.size";

/// The label naming how a checkpoint was stored: `plain` until deltas and
/// offload exist.
pub const ENCODING_LABEL: &str = "strata.store.encoding";

/// Counter, `{blob}`: values a store offloaded to its blob store
/// (`design/41-Checkpoint-Efficiency.md`, "Telemetry"), by [`STORE_LABEL`]; a
/// blob it already had isn't counted.
pub const BLOBS_METRIC: &str = "strata.store.blobs";

/// Histogram, bytes: the JSON of each value a store offloaded, by
/// [`STORE_LABEL`].
pub const BLOB_SIZE_METRIC: &str = "strata.store.blob.size";

/// Counter, `{operation}`: calls a memory store made, by [`STORE_LABEL`]
/// (`postgres`, `sqlite`, `redis`) and [`MEMORY_OPERATION_LABEL`]. The
/// in-memory store records none. A call refused for bad input isn't counted.
pub const MEMORY_OPERATIONS_METRIC: &str = "strata.memory.operations";

/// Histogram, seconds: how long a memory store's call took, retries included,
/// by [`STORE_LABEL`] and [`MEMORY_OPERATION_LABEL`].
pub const MEMORY_OPERATION_DURATION_METRIC: &str = "strata.memory.operation.duration";

/// Histogram, `{match}`: how many matches a search returned, by
/// [`STORE_LABEL`].
pub const MEMORY_SEARCH_RESULTS_METRIC: &str = "strata.memory.search.results";

/// The label naming a memory store's call: `upsert` (one record or many),
/// `get`, `delete`, `search`, `list` or `purge`.
pub const MEMORY_OPERATION_LABEL: &str = "strata.memory.operation";
