//! The names `datalium-strata-memory` had before 1.0 still compile,
//! deprecated, at the root and at the (hidden) module paths they had
//! (`design/52-API-Review-1.0.md`, R7 and AR-ST-11). Each test allows
//! `deprecated` for itself only; everything else uses the new names.

use std::sync::Arc;

use datalium_strata::BoxFuture;
use datalium_strata::store::CheckpointStoreError;
use datalium_strata_memory::{
    CheckpointBlobStore, DEFAULT_MEMORY_TABLE, DeltaOptions, FileSystemCheckpointBlobStore,
    GroupCommitOptions, InMemoryCheckpointBlobStore, OffloadOptions, StoreRetryPolicy,
};

#[test]
#[allow(deprecated)]
fn the_option_names() {
    use datalium_strata_memory::{Deltas, GroupCommit, Offload, StoreRetry};

    let deltas: DeltaOptions = Deltas::new().with_full_every(8);
    assert_eq!(deltas, DeltaOptions::new().with_full_every(8));
    let _: datalium_strata_memory::deltas::Deltas = deltas;

    let group: GroupCommitOptions = GroupCommit::new().with_max_batch(32);
    assert_eq!(group.max_batch(), 32);
    let _: datalium_strata_memory::group_commit::GroupCommit = group;

    let offload: OffloadOptions = Offload::new().with_threshold(1024);
    assert_eq!(offload.threshold(), 1024);
    let _: datalium_strata_memory::offload::Offload = offload;

    let retry: StoreRetryPolicy = StoreRetry::none();
    assert_eq!(retry.max_attempts(), 1);
    let _: datalium_strata_memory::retry::StoreRetry = retry;
}

/// A blob store written against the trait's old name.
struct Nothing;

impl datalium_strata_memory::BlobStore for Nothing {
    fn put<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
        _: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), CheckpointStoreError>> {
        Box::pin(async { Ok(()) })
    }

    fn get<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, CheckpointStoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn delete_thread<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), CheckpointStoreError>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
#[allow(deprecated)]
async fn the_blob_store_names() {
    use datalium_strata_memory::{BlobStore, FileSystemBlobStore, InMemoryBlobStore};

    // The trait is one trait under two names.
    let old: Arc<dyn BlobStore> = Arc::new(Nothing);
    let new: Arc<dyn CheckpointBlobStore> = old;
    let _ = OffloadOptions::new().with_blobs(new);
    let _: Arc<dyn datalium_strata_memory::offload::BlobStore> = Arc::new(Nothing);

    let memory: InMemoryCheckpointBlobStore = InMemoryBlobStore::new();
    memory.put("t", "h", b"x".to_vec()).await.unwrap();
    assert_eq!(memory.get("t", "h").await.unwrap(), Some(b"x".to_vec()));
    let _: FileSystemCheckpointBlobStore = FileSystemBlobStore::new("blobs");
}

#[test]
#[allow(deprecated)]
fn the_memory_tables_default_is_one_constant() {
    assert_eq!(DEFAULT_MEMORY_TABLE, "memory_records");
    assert_eq!(
        datalium_strata_memory::postgres_memory::DEFAULT_TABLE,
        DEFAULT_MEMORY_TABLE
    );
    assert_eq!(
        datalium_strata_memory::sqlite_memory::DEFAULT_TABLE,
        DEFAULT_MEMORY_TABLE
    );
}

#[test]
fn the_clock_is_the_engines() {
    let clock: datalium_strata_memory::Clock = Arc::new(chrono::Utc::now);
    let _: datalium_strata::Clock = clock;
}
