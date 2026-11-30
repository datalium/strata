//! TLS for the Postgres and Redis stores (FR-MP-09,
//! `design/34-Storage-Hardening.md`, "TLS"), against servers that take only
//! TLS: `docker-compose.yml`'s `postgres-tls` and `redis-tls`, with the
//! certificates `.github/scripts/tls-certs.sh` writes. The tests read
//! `STRATA_TEST_POSTGRES_TLS_URL`, `STRATA_TEST_REDIS_TLS_URL` and
//! `STRATA_TEST_TLS_DIR`, and skip without them (fail, with
//! `STRATA_REQUIRE_BACKENDS=1`).
//!
//! The test CA is in no operating system's store, so a connection that
//! verifies against the system's roots fails: a test that connects without
//! the CA file and succeeds proves that nothing was checked.
//!
//! Every raw Redis connection here comes after a store's: the stores choose
//! rustls's provider for the `redis` crate, and this build has two
//! (`tls_provider.rs`).

mod common;

use std::path::{Path, PathBuf};

use common::{
    POSTGRES_TLS_VAR, POSTGRES_VAR, REDIS_TLS_VAR, TLS_DIR_VAR, backend_url, unique_name,
};
use datalium_strata::checkpoint::{CheckpointStore, CheckpointStoreError};
use datalium_strata::history::{ChatMessage, HistoryStore, MessageRole};
use datalium_strata::memory::{Embedding, MemoryKey, MemoryRecord, MemoryStore};
use datalium_strata::schema::{Checkpoint, CheckpointStatus};
use datalium_strata_memory::postgres_store::{self, config_from_url};
use datalium_strata_memory::{
    PostgresCheckpointStore, PostgresHistoryStore, PostgresMemoryOptions, PostgresMemoryStore,
    PostgresStoreOptions, RedisCheckpointStore, RedisHistoryStore, RedisMemoryOptions,
    RedisMemoryStore, RedisStoreOptions, StoreRetryPolicy, StoreTls, TlsMode,
};
use serde_json::json;

/// The certificates' directory.
struct Certificates(PathBuf);

impl Certificates {
    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// The test CA, which signed the servers' and the client's certificates.
    fn ca(&self) -> PathBuf {
        self.path("ca.crt")
    }

    /// A CA that signed nothing the servers have.
    fn other_ca(&self) -> PathBuf {
        self.path("other-ca.crt")
    }

    /// Verified against the test CA.
    fn tls(&self) -> StoreTls {
        StoreTls::new().with_ca_file(self.ca())
    }
}

fn certificates() -> Option<Certificates> {
    let dir = backend_url(TLS_DIR_VAR)?;
    Some(Certificates(PathBuf::from(dir)))
}

/// The TLS Postgres's URL and the certificates, or `None` to skip.
fn postgres() -> Option<(String, Certificates)> {
    let url = backend_url(POSTGRES_TLS_VAR)?;
    Some((url, certificates()?))
}

/// The TLS Redis's `rediss://` URL and the certificates, or `None` to skip.
fn redis() -> Option<(String, Certificates)> {
    let url = backend_url(REDIS_TLS_VAR)?;
    Some((url, certificates()?))
}

/// `path` as a URL parameter's value.
fn encoded(path: &Path) -> String {
    let mut text = String::new();
    for byte in path.to_string_lossy().bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/\\:".contains(&byte) {
            text.push(byte as char);
        } else {
            text.push_str(&format!("%{byte:02X}"));
        }
    }
    text
}

/// `url` with `parameters` added to its query.
fn with_query(url: &str, parameters: &str) -> String {
    let separator = if url.contains('?') { '&' } else { '?' };
    format!("{url}{separator}{parameters}")
}

/// `url`, verified against the test CA by its own parameters.
fn verified_url(url: &str, certificates: &Certificates) -> String {
    with_query(
        url,
        &format!(
            "sslmode=verify-full&sslrootcert={}",
            encoded(&certificates.ca())
        ),
    )
}

/// A schema of its own on the TLS Postgres, made over a URL-only TLS
/// connection, with pgvector in `public`. Its URL searches it, then `public`.
async fn schema(url: &str, certificates: &Certificates, label: &str) -> (String, String) {
    let name = unique_name(label);
    let admin = postgres_store::connect(&verified_url(url, certificates))
        .await
        .unwrap();
    // Two tests installing it at once can collide: one of them is enough.
    let _ = admin
        .batch_execute("CREATE EXTENSION IF NOT EXISTS vector SCHEMA public")
        .await;
    admin
        .batch_execute(&format!("CREATE SCHEMA {name}"))
        .await
        .unwrap();
    let scoped = with_query(url, &format!("options=-c%20search_path%3D{name}%2Cpublic"));
    (name, scoped)
}

async fn drop_schema(url: &str, certificates: &Certificates, name: &str) {
    let admin = postgres_store::connect(&verified_url(url, certificates))
        .await
        .unwrap();
    admin
        .batch_execute(&format!("DROP SCHEMA {name} CASCADE"))
        .await
        .unwrap();
}

fn checkpoint(thread_id: &str) -> Checkpoint {
    Checkpoint::new(
        thread_id,
        CheckpointStatus::Interrupted,
        json!({ "step": 1 }),
        "2026-11-30T10:00:00Z",
    )
    .with_suspended_node("Approve")
}

/// Saves a checkpoint and loads it back.
async fn round_trip(store: &dyn CheckpointStore) {
    store.save(checkpoint("tls-thread")).await.unwrap();
    let loaded = store.load("tls-thread").await.unwrap().unwrap();
    assert_eq!(loaded.frozen_state, json!({ "step": 1 }));
}

/// Appends a message and reads it back.
async fn history_round_trip(store: &dyn HistoryStore) {
    store
        .append(
            "tls-session",
            ChatMessage::new(MessageRole::User, "over TLS"),
        )
        .await
        .unwrap();
    let history = store.get_history("tls-session", 10).await.unwrap();
    assert_eq!(history.last().unwrap().content.as_ref(), "over TLS");
}

/// Upserts a record and reads it back.
async fn memory_round_trip(store: &dyn MemoryStore) {
    store
        .upsert(MemoryRecord::new(
            "n",
            "",
            "a",
            Embedding::new("m", vec![1.0, 0.0, 0.0]),
        ))
        .await
        .unwrap();
    let found = store
        .get(&MemoryKey::new("n", "", "a"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found.embedding.vector, vec![1.0, 0.0, 0.0]);
}

/// The message of a store that failed to open.
fn refusal<T>(result: Result<T, CheckpointStoreError>) -> String {
    match result {
        Ok(_) => panic!("the store opened, and should have been refused"),
        Err(err) => err.to_string(),
    }
}

/// No retries: a refusal is the first attempt's.
fn once() -> PostgresStoreOptions {
    PostgresStoreOptions::new().with_retry(StoreRetryPolicy::none())
}

// --- Postgres ---

#[tokio::test]
async fn the_postgres_stores_round_trip_over_tls_verified_against_a_ca_file() {
    let Some((url, certificates)) = postgres() else {
        return;
    };
    let (name, scoped) = schema(&url, &certificates, "tls_stores").await;
    let options = PostgresStoreOptions::new().with_tls(certificates.tls());

    let checkpoints = PostgresCheckpointStore::connect_with(&scoped, options.clone())
        .await
        .unwrap();
    round_trip(&checkpoints).await;
    let history = PostgresHistoryStore::connect_with(&scoped, options.clone())
        .await
        .unwrap();
    history_round_trip(&history).await;
    let memory = PostgresMemoryStore::connect(
        &scoped,
        PostgresMemoryOptions::new(3).with_tls(certificates.tls()),
    )
    .await
    .unwrap();
    memory_round_trip(&memory).await;

    // The read-only open the CLI uses honours it too.
    let reader = PostgresCheckpointStore::connect_read_only(&scoped, options)
        .await
        .unwrap();
    let loaded = reader.load("tls-thread").await.unwrap().unwrap();
    assert_eq!(loaded.suspended_node.as_deref(), Some("Approve"));
    drop((checkpoints, history, memory, reader));
    drop_schema(&url, &certificates, &name).await;
}

#[tokio::test]
async fn a_postgres_url_alone_connects_over_tls() {
    let Some((url, certificates)) = postgres() else {
        return;
    };
    let (name, scoped) = schema(&url, &certificates, "tls_url").await;
    let verified = verified_url(&scoped, &certificates);

    let store = PostgresCheckpointStore::connect(&verified).await.unwrap();
    round_trip(&store).await;
    let reader = PostgresCheckpointStore::connect_read_only(&verified, PostgresStoreOptions::new())
        .await
        .unwrap();
    assert!(reader.load("tls-thread").await.unwrap().is_some());

    // The session is encrypted, and its client says so.
    let client = postgres_store::connect(&verified).await.unwrap();
    let row = client
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0));
    // SCRAM's channel binding (SCRAM-SHA-256-PLUS) works over it: the
    // certificate's hash the client sends is the server's.
    let bound = postgres_store::connect(&with_query(&verified, "channel_binding=require"))
        .await
        .unwrap();
    bound.batch_execute("SELECT 1").await.unwrap();
    drop((store, reader, client, bound));
    drop_schema(&url, &certificates, &name).await;
}

#[tokio::test]
async fn verify_full_refuses_a_ca_it_does_not_trust() {
    let Some((url, certificates)) = postgres() else {
        return;
    };
    // Another CA's file, and the operating system's roots: neither has the test CA.
    for tls in [
        StoreTls::new().with_ca_file(certificates.other_ca()),
        StoreTls::new(),
        StoreTls::new()
            .with_mode(TlsMode::VerifyCa)
            .with_ca_file(certificates.other_ca()),
    ] {
        let message = refusal(
            PostgresCheckpointStore::connect_with(&url, once().with_tls(tls.clone())).await,
        );
        assert!(
            message.contains("invalid peer certificate") && message.contains("UnknownIssuer"),
            "{tls:?}: {message}"
        );
    }
    let message =
        refusal(PostgresCheckpointStore::connect(&with_query(&url, "sslmode=verify-full")).await);
    assert!(message.contains("UnknownIssuer"), "{message}");
}

/// A `key=value` connection string that reaches the TLS server at 127.0.0.1
/// by the name `wrong.invalid`, which its certificate isn't for.
fn wrong_host(url: &str, sslmode: &str, certificates: &Certificates) -> String {
    let config = config_from_url(url).unwrap();
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let user = config.get_user().unwrap();
    let password = String::from_utf8(config.get_password().unwrap().to_vec()).unwrap();
    let dbname = config.get_dbname().unwrap();
    format!(
        "host=wrong.invalid hostaddr=127.0.0.1 port={port} user={user} password={password} dbname={dbname} sslmode={sslmode} sslrootcert='{}'",
        certificates
            .ca()
            .display()
            .to_string()
            .replace('\\', "\\\\")
    )
}

#[tokio::test]
async fn verify_full_refuses_a_certificate_for_another_host_and_verify_ca_does_not() {
    let Some((url, certificates)) = postgres() else {
        return;
    };
    let message = refusal(
        PostgresCheckpointStore::connect_with(
            &wrong_host(&url, "verify-full", &certificates),
            once(),
        )
        .await,
    );
    assert!(
        message.contains("invalid peer certificate") && message.contains("wrong.invalid"),
        "{message}"
    );
    // The chain is the test CA's, so verify-ca takes it.
    let client = postgres_store::connect(&wrong_host(&url, "verify-ca", &certificates))
        .await
        .unwrap();
    client.batch_execute("SELECT 1").await.unwrap();
}

#[tokio::test]
async fn require_and_prefer_take_a_certificate_they_cannot_verify() {
    let Some((url, certificates)) = postgres() else {
        return;
    };
    let client = postgres_store::connect(&with_query(&url, "sslmode=require"))
        .await
        .unwrap();
    client.batch_execute("SELECT 1").await.unwrap();
    // No sslmode is prefer: the server takes only TLS, so it negotiated TLS,
    // and checked nothing (the test CA is in no system store).
    let client = postgres_store::connect(&url).await.unwrap();
    let row = client
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .unwrap();
    assert!(row.get::<_, bool>(0));
    // with_tls's require.
    let (name, scoped) = schema(&url, &certificates, "tls_require").await;
    let store = PostgresHistoryStore::connect_with(
        &scoped,
        PostgresStoreOptions::new().with_tls(StoreTls::new().with_mode(TlsMode::Require)),
    )
    .await
    .unwrap();
    history_round_trip(&store).await;
    drop(store);
    drop_schema(&url, &certificates, &name).await;
}

/// The TLS server's URL for `strata_cert`, who logs in by a client
/// certificate alone (`cert` in its `pg_hba.conf`).
fn certificate_user(url: &str) -> String {
    let config = config_from_url(url).unwrap();
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let dbname = config.get_dbname().unwrap();
    format!("postgres://strata_cert@localhost:{port}/{dbname}")
}

#[tokio::test]
async fn a_client_certificate_logs_in_to_postgres() {
    let Some((url, certificates)) = postgres() else {
        return;
    };
    let url = certificate_user(&url);
    let with_certificate = certificates.tls().with_client_certificate(
        certificates.path("client.crt"),
        certificates.path("client.key"),
    );
    // Its tables go in its own schema, strata_cert (`"$user"`).
    let store = PostgresHistoryStore::connect_with(
        &url,
        PostgresStoreOptions::new().with_tls(with_certificate),
    )
    .await
    .unwrap();
    history_round_trip(&store).await;
    // The URL's sslcert and sslkey do the same.
    let client = postgres_store::connect(&with_query(
        &verified_url(&url, &certificates),
        &format!(
            "sslcert={}&sslkey={}",
            encoded(&certificates.path("client.crt")),
            encoded(&certificates.path("client.key"))
        ),
    ))
    .await
    .unwrap();
    client.batch_execute("SELECT 1").await.unwrap();

    // Without one, or with one the server's CA didn't sign, it can't log in.
    let message = refusal(
        PostgresCheckpointStore::connect_with(&url, once().with_tls(certificates.tls())).await,
    );
    assert!(
        message.contains("requires a valid client certificate"),
        "{message}"
    );
    let untrusted = certificates.tls().with_client_certificate(
        certificates.path("other-client.crt"),
        certificates.path("other-client.key"),
    );
    refusal(PostgresCheckpointStore::connect_with(&url, once().with_tls(untrusted)).await);
}

#[tokio::test]
async fn sslmode_disable_with_tls_options_is_refused() {
    // Refused before anything connects: no server needed.
    let message = refusal(
        PostgresCheckpointStore::connect_with(
            "postgres://strata:strata@localhost:1/strata?sslmode=disable",
            once().with_tls(StoreTls::new()),
        )
        .await,
    );
    assert!(message.contains("sslmode=disable"), "{message}");
    let message = refusal(
        PostgresCheckpointStore::connect(
            "postgres://strata:strata@localhost:1/strata?sslmode=allow",
        )
        .await,
    );
    assert!(message.contains("sslmode 'allow'"), "{message}");
}

#[tokio::test]
async fn a_plain_url_still_connects_to_a_server_without_tls() {
    let Some(url) = backend_url(POSTGRES_VAR) else {
        return;
    };
    // No sslmode is prefer: the server has no TLS, so the session is plain.
    let client = postgres_store::connect(&url).await.unwrap();
    let row = client
        .query_one(
            "SELECT coalesce((SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()), false)",
            &[],
        )
        .await
        .unwrap();
    assert!(!row.get::<_, bool>(0));
    // And a URL that requires TLS is refused by it.
    let message = refusal(
        PostgresCheckpointStore::connect_with(&with_query(&url, "sslmode=require"), once()).await,
    );
    assert!(message.contains("TLS"), "{message}");
}

// --- Redis ---

/// A Redis key prefix of its own, its keys deleted by [`clear_prefix`].
fn prefix(label: &str) -> String {
    unique_name(label)
}

/// Deletes `prefix`'s keys, over a connection that checks nothing.
async fn clear_prefix(url: &str, prefix: &str) {
    let client = redis::Client::open(format!("{url}#insecure")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg(format!("{prefix}:*"))
        .query_async(&mut conn)
        .await
        .unwrap();
    if !keys.is_empty() {
        let _: i64 = redis::cmd("DEL")
            .arg(keys)
            .query_async(&mut conn)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn the_redis_stores_round_trip_over_tls_verified_against_a_ca_file() {
    let Some((url, certificates)) = redis() else {
        return;
    };
    let prefix = prefix("tls_stores");
    let options = RedisStoreOptions::new()
        .with_prefix(&prefix)
        .with_tls(certificates.tls());

    let checkpoints = RedisCheckpointStore::connect_with(&url, options.clone())
        .await
        .unwrap();
    round_trip(&checkpoints).await;
    let history = RedisHistoryStore::connect_with(&url, options.clone())
        .await
        .unwrap();
    history_round_trip(&history).await;
    let memory = RedisMemoryStore::connect(
        &url,
        RedisMemoryOptions::new(3)
            .with_prefix(&prefix)
            .with_tls(certificates.tls()),
    )
    .await
    .unwrap();
    memory_round_trip(&memory).await;

    let reader = RedisCheckpointStore::connect_read_only(&url, options)
        .await
        .unwrap();
    assert!(reader.load("tls-thread").await.unwrap().is_some());
    clear_prefix(&url, &prefix).await;
}

#[tokio::test]
async fn with_tls_turns_tls_on_for_a_redis_url() {
    let Some((url, certificates)) = redis() else {
        return;
    };
    let prefix = prefix("tls_redis_scheme");
    let plain_scheme = url.replacen("rediss://", "redis://", 1);
    let store = RedisCheckpointStore::connect_with(
        &plain_scheme,
        RedisStoreOptions::new()
            .with_prefix(&prefix)
            .with_tls(certificates.tls()),
    )
    .await
    .unwrap();
    round_trip(&store).await;
    clear_prefix(&url, &prefix).await;
}

#[tokio::test]
async fn a_redis_url_alone_verifies_unless_it_says_insecure() {
    let Some((url, _)) = redis() else {
        return;
    };
    // `rediss://` verifies against the system's roots, which lack the test CA.
    let message = refusal(
        RedisCheckpointStore::connect_with(
            &url,
            RedisStoreOptions::new().with_retry(StoreRetryPolicy::none()),
        )
        .await,
    );
    assert!(message.contains("UnknownIssuer"), "{message}");
    // `#insecure` checks nothing, as with_tls's require.
    let prefix = prefix("tls_redis_insecure");
    let store = RedisCheckpointStore::connect_with(
        &format!("{url}#insecure"),
        RedisStoreOptions::new().with_prefix(&prefix),
    )
    .await
    .unwrap();
    round_trip(&store).await;
    let store = RedisHistoryStore::connect_with(
        &url,
        RedisStoreOptions::new()
            .with_prefix(&prefix)
            .with_tls(StoreTls::new().with_mode(TlsMode::Require)),
    )
    .await
    .unwrap();
    history_round_trip(&store).await;
    clear_prefix(&url, &prefix).await;
}

#[tokio::test]
async fn redis_verify_full_refuses_a_ca_it_does_not_trust_and_verify_ca_is_refused() {
    let Some((url, certificates)) = redis() else {
        return;
    };
    let message = refusal(
        RedisCheckpointStore::connect_with(
            &url,
            RedisStoreOptions::new()
                .with_retry(StoreRetryPolicy::none())
                .with_tls(StoreTls::new().with_ca_file(certificates.other_ca())),
        )
        .await,
    );
    assert!(message.contains("UnknownIssuer"), "{message}");
    let message = refusal(
        RedisCheckpointStore::connect_with(
            &url,
            RedisStoreOptions::new().with_tls(
                StoreTls::new()
                    .with_mode(TlsMode::VerifyCa)
                    .with_ca_file(certificates.ca()),
            ),
        )
        .await,
    );
    assert!(
        message.contains("verify-ca isn't available for Redis"),
        "{message}"
    );
}

#[tokio::test]
async fn redis_sends_a_client_certificate() {
    let Some((url, certificates)) = redis() else {
        return;
    };
    let prefix = prefix("tls_redis_client");
    let store = RedisCheckpointStore::connect_with(
        &url,
        RedisStoreOptions::new().with_prefix(&prefix).with_tls(
            certificates.tls().with_client_certificate(
                certificates.path("client.crt"),
                certificates.path("client.key"),
            ),
        ),
    )
    .await
    .unwrap();
    round_trip(&store).await;
    // The server checks a certificate it is sent: one another CA signed is
    // refused, which shows the certificate goes out.
    refusal(
        RedisCheckpointStore::connect_with(
            &url,
            RedisStoreOptions::new()
                .with_retry(StoreRetryPolicy::none())
                .with_tls(certificates.tls().with_client_certificate(
                    certificates.path("other-client.crt"),
                    certificates.path("other-client.key"),
                )),
        )
        .await,
    );
    let message = refusal(
        RedisCheckpointStore::connect_with(
            &url,
            RedisStoreOptions::new().with_tls(
                certificates
                    .tls()
                    .with_client_certificate(certificates.path("client.crt"), "no/such.key"),
            ),
        )
        .await,
    );
    assert!(message.contains("no/such.key"), "{message}");
    clear_prefix(&url, &prefix).await;
}
