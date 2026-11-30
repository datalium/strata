//! The checkpoint, history and memory stores for Datalium Strata: in memory,
//! SQLite, Postgres and Redis.
//!
//! Every store, its options and the constants worth knowing are at the crate
//! root, which is their one documented path; [`metrics`] names the metrics
//! the stores record. The crate's other modules are file splits: they stay
//! reachable, hidden, for code written before 1.0
//! (`design/52-API-Review-1.0.md`, R2).
//!
//! # The `test-hooks` feature
//!
//! For Strata's own tests: not API, outside the 1.x promise. It makes public,
//! and hidden, what the tests of this crate and of the crates beside it reach
//! for: fault injection, the stores' DDL, the schema-version table's names, a
//! raw connection. Never enable it in an application.

/// An item Strata's own tests reach from outside the crate: `pub` (and
/// hidden) with the `test-hooks` feature, `pub(crate)` without it
/// (`design/52-API-Review-1.0.md`, R5).
macro_rules! test_hook {
    ($(#[$meta:meta])* pub $($item:tt)*) => {
        #[cfg(any(test, feature = "test-hooks"))]
        #[doc(hidden)]
        $(#[$meta])*
        pub $($item)*

        #[cfg(not(any(test, feature = "test-hooks")))]
        $(#[$meta])*
        pub(crate) $($item)*
    };
}

#[doc(hidden)]
pub mod checkpoint;
#[doc(hidden)]
pub mod deltas;
#[doc(hidden)]
pub mod group_commit;
#[doc(hidden)]
pub mod history;
#[doc(hidden)]
pub mod memory;
pub mod metrics;
#[doc(hidden)]
pub mod offload;
#[doc(hidden)]
pub mod postgres_memory;
#[doc(hidden)]
pub mod postgres_store;
mod read_only;
#[doc(hidden)]
pub mod redis_memory;
#[doc(hidden)]
pub mod redis_store;
#[doc(hidden)]
pub mod retry;
#[cfg(test)]
mod schema;
test_hook! {
    pub mod schema_versions;
}
#[doc(hidden)]
pub mod sqlite_memory;
mod support;

pub use checkpoint::{InMemoryCheckpointStore, SqliteCheckpointStore, SqliteStoreOptions};
pub use deltas::Deltas;
pub use group_commit::GroupCommit;
pub use history::{InMemoryHistoryStore, SqliteHistoryStore};
pub use memory::MemoryIndex;
pub use offload::{BlobStore, FileSystemBlobStore, InMemoryBlobStore, Offload};
pub use postgres_memory::{MAX_HNSW_DIMENSIONS, PostgresMemoryOptions, PostgresMemoryStore};
pub use postgres_store::{
    DEFAULT_POOL_SIZE, PostgresCheckpointStore, PostgresHistoryStore, PostgresStoreOptions,
};
pub use redis_memory::{RedisMemoryOptions, RedisMemoryStore};
pub use redis_store::{DEFAULT_PREFIX, RedisCheckpointStore, RedisHistoryStore, RedisStoreOptions};
pub use retry::StoreRetry;
pub use sqlite_memory::{SqliteMemoryOptions, SqliteMemoryStore};
pub use support::Clock;
