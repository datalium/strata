//! The Redis stores choose rustls's provider (`design/34-Storage-Hardening.md`,
//! "TLS"). The `redis` crate builds its TLS configuration with rustls's
//! process default, and rustls panics when two providers are compiled in and
//! nobody has picked one. This test build has both, `ring` (a dev-dependency)
//! and `aws-lc-rs`, as an application can. A file of its own, so its process
//! starts with no default and no other test sets one first.

mod common;

use common::{REDIS_TLS_VAR, TLS_DIR_VAR, backend_url};
use datalium_strata_memory::{RedisCheckpointStore, RedisStoreOptions, StoreTls};
use rustls::crypto::CryptoProvider;

#[tokio::test]
async fn a_redis_store_over_tls_picks_a_provider_when_two_are_compiled_in() {
    // Both are in the build. rustls 0.23.48 deprecates `ring`'s provider (it has
    // no post-quantum key exchange), but the point here is only that it is
    // compiled in; the stores themselves pick `aws-lc-rs`.
    #[allow(deprecated)]
    let _ = (
        rustls::crypto::ring::default_provider(),
        rustls::crypto::aws_lc_rs::default_provider(),
    );
    let Some(url) = backend_url(REDIS_TLS_VAR) else {
        return;
    };
    let Some(dir) = backend_url(TLS_DIR_VAR) else {
        return;
    };
    assert!(CryptoProvider::get_default().is_none());
    let store = RedisCheckpointStore::connect_with(
        &url,
        RedisStoreOptions::new()
            .with_prefix(common::unique_name("tls_provider"))
            .with_tls(StoreTls::new().with_ca_file(std::path::Path::new(&dir).join("ca.crt"))),
    )
    .await
    .unwrap();
    drop(store);
    assert!(CryptoProvider::get_default().is_some());
}
