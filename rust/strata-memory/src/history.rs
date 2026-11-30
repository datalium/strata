//! `HistoryStore` adapters (`design/03-Architecture.md` / Phase 6): an
//! in-memory adapter first, then SQLite, per the same ring-buffer-first
//! progression `checkpoint.rs` followed for `CheckpointStore`.
//!
//! The Postgres and Redis adapters (built as a follow-on, after initial
//! parity) live in [`crate::postgres_store`] and
//! [`crate::redis_store`]. Nothing about [`HistoryStore`]'s shape assumes a
//! particular backend: adding them touched neither the trait nor either
//! adapter in this module.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use datalium_strata::BoxFuture;
use datalium_strata::history::{ChatMessage, HistoryStore, HistoryStoreError};
use rusqlite::{OptionalExtension, TransactionBehavior};

use crate::schema_versions;
use crate::support::blocking;

/// A plain `Vec` per session behind a `Mutex` — the "in-memory ring buffer"
/// tier from `design/03-Architecture.md`'s memory blueprint. `get_history`
/// clones the returned `ChatMessage`s, but `ChatMessage::content` is an
/// `Arc<str>`, so that clone is a refcount bump, not a string copy (see
/// `tests::get_history_shares_the_same_arc_allocation_not_a_fresh_copy`
/// below).
#[derive(Default)]
pub struct InMemoryHistoryStore {
    sessions: Mutex<HashMap<String, Vec<ChatMessage>>>,
}

impl InMemoryHistoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

fn lock_poisoned(store_name: &str) -> HistoryStoreError {
    HistoryStoreError::new(format!("{store_name} lock poisoned"))
}

impl InMemoryHistoryStore {
    fn append_now(&self, session_id: &str, message: ChatMessage) -> Result<(), HistoryStoreError> {
        let mut guard = self
            .sessions
            .lock()
            .map_err(|_| lock_poisoned("in-memory history store"))?;
        guard
            .entry(session_id.to_string())
            .or_default()
            .push(message);
        Ok(())
    }

    fn history_now(
        &self,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ChatMessage>, HistoryStoreError> {
        let guard = self
            .sessions
            .lock()
            .map_err(|_| lock_poisoned("in-memory history store"))?;
        let Some(messages) = guard.get(session_id) else {
            return Ok(Vec::new());
        };
        let start = messages.len().saturating_sub(limit);
        Ok(messages[start..].to_vec())
    }
}

impl HistoryStore for InMemoryHistoryStore {
    fn append<'a>(
        &'a self,
        session_id: &'a str,
        message: ChatMessage,
    ) -> BoxFuture<'a, Result<(), HistoryStoreError>> {
        Box::pin(std::future::ready(self.append_now(session_id, message)))
    }

    fn get_history<'a>(
        &'a self,
        session_id: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<ChatMessage>, HistoryStoreError>> {
        Box::pin(std::future::ready(self.history_now(session_id, limit)))
    }
}

/// The "embedded" tier from `design/03-Architecture.md`'s memory blueprint,
/// backed by `rusqlite` (`bundled` feature — no system SQLite install
/// required). Each call runs on tokio's blocking pool, since rusqlite has no
/// async API (`design/19-Async-Queryable-Store.md`).
///
/// The table is `history_records`, with roles by their wire name
/// (`schema/README.md`, "SQLite history log"), the layout the .NET
/// `SqliteHistoryStore` writes too, so either engine reads a file the other
/// wrote. Opening a file brings its `history` component up to date
/// ([`migrate`]): it records version 1 in `strata_schema_version`, refuses a
/// file newer than this build, and folds in the rows of the table a .NET
/// build before `1.0.0-rc.1` wrote (`"HistoryRecords"`, roles `"User"`).
pub struct SqliteHistoryStore {
    conn: Arc<Mutex<rusqlite::Connection>>,
}

/// The SQLite `history_records` table. Identical to the .NET
/// `SqliteHistoryStore.HistoryLogDdl`; pinned by
/// `schema/fixtures/history-log/sqlite-columns.json`.
pub(crate) const SQLITE_HISTORY_DDL: &str = "CREATE TABLE IF NOT EXISTS history_records (
    session_id TEXT NOT NULL,
    sequence   INTEGER NOT NULL,
    role       TEXT NOT NULL,
    content    TEXT NOT NULL,
    timestamp  TEXT NOT NULL,
    PRIMARY KEY (session_id, sequence)
)";

/// The table a .NET SQLite history store wrote before `1.0.0-rc.1`, through
/// EF Core: PascalCase columns, roles by their .NET name (`"User"`).
const LEGACY_HISTORY_TABLE: &str = "HistoryRecords";

/// Copies the legacy table's rows into `history_records`, each session's after
/// any rows it already has there and in their order, with the role lowercased.
/// Identical to the .NET `SqliteHistoryStore.LegacyHistoryCopy`.
const LEGACY_HISTORY_COPY: &str = r#"INSERT INTO history_records (session_id, sequence, role, content, timestamp)
SELECT l."SessionId",
       l."Sequence" + COALESCE(
           (SELECT MAX(h.sequence) + 1 FROM history_records h WHERE h.session_id = l."SessionId"), 0),
       lower(l."Role"), l."Content", l."Timestamp"
FROM "HistoryRecords" l"#;

impl SqliteHistoryStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, HistoryStoreError> {
        let conn = rusqlite::Connection::open(path).map_err(sqlite_err)?;
        Self::from_connection(conn)
    }

    pub fn open_in_memory() -> Result<Self, HistoryStoreError> {
        let conn = rusqlite::Connection::open_in_memory().map_err(sqlite_err)?;
        Self::from_connection(conn)
    }

    fn from_connection(mut conn: rusqlite::Connection) -> Result<Self, HistoryStoreError> {
        migrate(&mut conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Runs `work` against the connection on the blocking pool.
    fn with_conn<R: Send + 'static>(
        &self,
        work: impl FnOnce(&rusqlite::Connection) -> Result<R, HistoryStoreError> + Send + 'static,
    ) -> BoxFuture<'static, Result<R, HistoryStoreError>> {
        let conn = self.conn.clone();
        Box::pin(blocking(
            move || {
                work(
                    &*conn
                        .lock()
                        .map_err(|_| lock_poisoned("sqlite history store"))?,
                )
            },
            HistoryStoreError::new,
        ))
    }
}

/// Brings the history component up to date in one immediate transaction, so
/// concurrent first opens can't interleave (`design/34-Storage-Hardening.md`,
/// "Migrations"): reads its version from `strata_schema_version` (no row: 0,
/// a file from before this table or an empty one), refuses a file newer than
/// this build, at 0 creates `history_records` (version 1, the baseline), then
/// folds in a legacy `"HistoryRecords"` table if the file has one, whatever
/// its version (a .NET build from before `1.0.0-rc.1` that opened it since
/// would have made one again), and drops it. A no-op on a current file.
fn migrate(conn: &mut rusqlite::Connection) -> Result<(), HistoryStoreError> {
    let known = schema_versions::HISTORY_VERSION;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sqlite_err)?;
    tx.execute_batch(schema_versions::SCHEMA_VERSION_DDL)
        .map_err(sqlite_err)?;
    let found: i64 = tx
        .query_row(
            "SELECT version FROM strata_schema_version WHERE component = ?1",
            [schema_versions::HISTORY],
            |row| row.get(0),
        )
        .optional()
        .map_err(sqlite_err)?
        .unwrap_or(0);
    if found > known {
        return Err(HistoryStoreError::new(schema_versions::newer(
            schema_versions::HISTORY,
            found,
            known,
        )));
    }
    if found < known {
        tx.execute_batch(SQLITE_HISTORY_DDL).map_err(sqlite_err)?;
    }
    let legacy: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [LEGACY_HISTORY_TABLE],
            |row| row.get(0),
        )
        .map_err(sqlite_err)?;
    if legacy > 0 {
        tx.execute_batch(LEGACY_HISTORY_COPY).map_err(sqlite_err)?;
        tx.execute_batch(r#"DROP TABLE "HistoryRecords""#)
            .map_err(sqlite_err)?;
    }
    if found < known {
        tx.execute(
            "INSERT INTO strata_schema_version (component, version) VALUES (?1, ?2)
             ON CONFLICT (component) DO UPDATE SET version = excluded.version",
            rusqlite::params![schema_versions::HISTORY, known],
        )
        .map_err(sqlite_err)?;
    }
    tx.commit().map_err(sqlite_err)
}

fn sqlite_err(err: rusqlite::Error) -> HistoryStoreError {
    HistoryStoreError::new(err.to_string()).with_source(err)
}

fn append_row(
    conn: &rusqlite::Connection,
    session_id: &str,
    message: &ChatMessage,
) -> Result<(), HistoryStoreError> {
    let next_sequence: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(sequence), -1) + 1 FROM history_records WHERE session_id = ?1",
            [session_id],
            |row| row.get(0),
        )
        .map_err(sqlite_err)?;

    conn.execute(
        "INSERT INTO history_records (session_id, sequence, role, content, timestamp)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        rusqlite::params![
            session_id,
            next_sequence,
            message.role.as_str(),
            message.content.as_ref(),
            message.timestamp.to_rfc3339(),
        ],
    )
    .map_err(sqlite_err)?;
    Ok(())
}

fn history_rows(
    conn: &rusqlite::Connection,
    session_id: &str,
    limit: usize,
) -> Result<Vec<ChatMessage>, HistoryStoreError> {
    let mut stmt = conn
        .prepare(
            "SELECT role, content, timestamp FROM history_records
                 WHERE session_id = ?1 ORDER BY sequence DESC LIMIT ?2",
        )
        .map_err(sqlite_err)?;

    let mut rows = stmt
        .query(rusqlite::params![session_id, limit as i64])
        .map_err(sqlite_err)?;

    let mut messages = Vec::new();
    while let Some(row) = rows.next().map_err(sqlite_err)? {
        let role_str: String = row.get(0).map_err(sqlite_err)?;
        let content: String = row.get(1).map_err(sqlite_err)?;
        let timestamp_str: String = row.get(2).map_err(sqlite_err)?;
        let timestamp: DateTime<Utc> = DateTime::parse_from_rfc3339(&timestamp_str)
            .map_err(|e| HistoryStoreError::new(e.to_string()).with_source(e))?
            .with_timezone(&Utc);
        messages.push(
            ChatMessage::new(crate::support::parse_role(&role_str)?, content.as_str())
                .with_timestamp(timestamp),
        );
    }
    // Queried DESC (to LIMIT to the most recent rows); callers want
    // chronological order back.
    messages.reverse();
    Ok(messages)
}

impl HistoryStore for SqliteHistoryStore {
    fn append<'a>(
        &'a self,
        session_id: &'a str,
        message: ChatMessage,
    ) -> BoxFuture<'a, Result<(), HistoryStoreError>> {
        let session_id = session_id.to_string();
        self.with_conn(move |conn| append_row(conn, &session_id, &message))
    }

    fn get_history<'a>(
        &'a self,
        session_id: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<ChatMessage>, HistoryStoreError>> {
        let session_id = session_id.to_string();
        self.with_conn(move |conn| history_rows(conn, &session_id, limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datalium_strata::history::MessageRole;
    use serde_json::json;
    use std::path::PathBuf;

    /// The table a .NET build before `1.0.0-rc.1` made, as EF Core emitted it.
    const LEGACY_DDL: &str = r#"CREATE TABLE "HistoryRecords" (
        "SessionId" TEXT NOT NULL,
        "Sequence" INTEGER NOT NULL,
        "Role" TEXT NOT NULL,
        "Content" TEXT NOT NULL,
        "Timestamp" TEXT NOT NULL,
        CONSTRAINT "PK_HistoryRecords" PRIMARY KEY ("SessionId", "Sequence")
    )"#;

    fn temp_db(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "strata-history-{name}-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    fn history_version(path: &Path) -> Option<i64> {
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT version FROM strata_schema_version WHERE component = 'history'",
                [],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
    }

    fn has_table(path: &Path, table: &str) -> bool {
        rusqlite::Connection::open(path)
            .unwrap()
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
                [table],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
            == 1
    }

    /// The roles and contents of `session_id`'s messages, oldest first.
    async fn read(store: &SqliteHistoryStore, session_id: &str) -> Vec<(MessageRole, String)> {
        store
            .get_history(session_id, 100)
            .await
            .unwrap()
            .into_iter()
            .map(|message| (message.role, message.content.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn the_sqlite_table_is_the_shared_layout_and_records_the_history_version() {
        let path = temp_db("layout");
        drop(SqliteHistoryStore::open(&path).unwrap());

        let conn = rusqlite::Connection::open(&path).unwrap();
        let mut stmt = conn.prepare("PRAGMA table_info(history_records)").unwrap();
        let columns: Vec<serde_json::Value> = stmt
            .query_map([], |row| {
                Ok(json!({
                    "name": row.get::<_, String>(1)?,
                    "type": row.get::<_, String>(2)?,
                    "notnull": row.get::<_, i64>(3)? != 0,
                    "pk": row.get::<_, i64>(5)?,
                }))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../schema/fixtures/history-log/sqlite-columns.json");
        let expected: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(fixture).unwrap()).unwrap();
        assert_eq!(json!(columns), expected);
        drop(stmt);
        drop(conn);

        assert_eq!(
            history_version(&path),
            Some(schema_versions::HISTORY_VERSION)
        );
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_file_from_before_the_version_table_migrates_and_keeps_its_rows() {
        let path = temp_db("unversioned");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(SQLITE_HISTORY_DDL).unwrap();
            conn.execute(
                "INSERT INTO history_records VALUES ('s1', 0, 'user', 'hi', '2026-11-29T10:00:00+00:00')",
                [],
            )
            .unwrap();
        }
        let store = SqliteHistoryStore::open(&path).unwrap();
        assert_eq!(
            read(&store, "s1").await,
            [(MessageRole::User, "hi".to_string())]
        );
        assert_eq!(history_version(&path), Some(1));
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_file_at_a_newer_history_version_is_refused_unchanged() {
        let path = temp_db("newer");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(schema_versions::SCHEMA_VERSION_DDL)
                .unwrap();
            conn.execute(
                "INSERT INTO strata_schema_version (component, version) VALUES ('history', 2)",
                [],
            )
            .unwrap();
        }
        let err = SqliteHistoryStore::open(&path).err().unwrap();
        assert_eq!(
            err.message(),
            "database is at history schema version 2, and this build knows 1: upgrade the runtime"
        );
        assert!(!has_table(&path, "history_records"));
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_legacy_dotnet_table_is_copied_with_lowercase_roles_and_dropped() {
        let path = temp_db("legacy");
        {
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(LEGACY_DDL).unwrap();
            for (session, sequence, role, content) in [
                ("s1", 0, "System", "be brief"),
                ("s1", 1, "User", "hi"),
                ("s1", 2, "Assistant", "hello"),
                ("s2", 0, "Tool", "42"),
            ] {
                conn.execute(
                    r#"INSERT INTO "HistoryRecords" VALUES (?1, ?2, ?3, ?4, '2026-11-29T11:00:00.0000000+01:00')"#,
                    rusqlite::params![session, sequence, role, content],
                )
                .unwrap();
            }
        }

        let store = SqliteHistoryStore::open(&path).unwrap();
        assert_eq!(
            read(&store, "s1").await,
            [
                (MessageRole::System, "be brief".to_string()),
                (MessageRole::User, "hi".to_string()),
                (MessageRole::Assistant, "hello".to_string()),
            ]
        );
        assert_eq!(
            read(&store, "s2").await,
            [(MessageRole::Tool, "42".to_string())]
        );
        let history = store.get_history("s2", 1).await.unwrap();
        assert_eq!(
            history[0].timestamp,
            "2026-11-29T10:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert!(!has_table(&path, "HistoryRecords"));
        assert_eq!(history_version(&path), Some(1));

        // Opening it again changes nothing.
        store
            .append("s2", ChatMessage::new(MessageRole::User, "more"))
            .await
            .unwrap();
        drop(store);
        let again = SqliteHistoryStore::open(&path).unwrap();
        assert_eq!(
            read(&again, "s2").await,
            [
                (MessageRole::Tool, "42".to_string()),
                (MessageRole::User, "more".to_string()),
            ]
        );
        drop(again);
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_legacy_table_beside_the_current_one_is_appended_after_its_rows() {
        // A file with both tables: a .NET build from before 1.0.0-rc.1 opened
        // a migrated file and made its table again, or the two engines shared
        // a file before they shared a layout. An empty legacy table is just
        // dropped.
        for (name, empty_legacy) in [("both", false), ("empty-legacy", true)] {
            let path = temp_db(name);
            drop(SqliteHistoryStore::open(&path).unwrap());
            {
                let conn = rusqlite::Connection::open(&path).unwrap();
                conn.execute(
                    "INSERT INTO history_records VALUES ('s1', 0, 'user', 'first', '2026-11-29T10:00:00+00:00')",
                    [],
                )
                .unwrap();
                conn.execute_batch(LEGACY_DDL).unwrap();
                if !empty_legacy {
                    conn.execute(
                        r#"INSERT INTO "HistoryRecords" VALUES ('s1', 0, 'Assistant', 'second', '2026-11-29T10:01:00+00:00')"#,
                        [],
                    )
                    .unwrap();
                }
            }

            let store = SqliteHistoryStore::open(&path).unwrap();
            let mut expected = vec![(MessageRole::User, "first".to_string())];
            if !empty_legacy {
                expected.push((MessageRole::Assistant, "second".to_string()));
            }
            assert_eq!(read(&store, "s1").await, expected, "{name}");
            assert!(!has_table(&path, "HistoryRecords"), "{name}");
            drop(store);
            let _ = std::fs::remove_file(&path);
        }
    }

    #[tokio::test]
    async fn an_unknown_role_is_refused_by_name() {
        let store = SqliteHistoryStore::open_in_memory().unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO history_records VALUES ('s1', 0, 'developer', 'x', '2026-11-29T10:00:00+00:00')",
                    [],
                )
                .map_err(sqlite_err)
            })
            .await
            .unwrap();
        let err = store.get_history("s1", 10).await.err().unwrap();
        assert_eq!(err.message(), "unknown role 'developer' in history store");
    }

    #[tokio::test]
    async fn get_history_shares_the_same_arc_allocation_not_a_fresh_copy() {
        let store = InMemoryHistoryStore::new();
        let content: Arc<str> = Arc::from("hello world");
        store
            .append(
                "s1",
                ChatMessage::new(MessageRole::User, Arc::clone(&content)),
            )
            .await
            .unwrap();

        let history = store.get_history("s1", 10).await.unwrap();
        assert_eq!(history.len(), 1);
        assert!(
            Arc::ptr_eq(&history[0].content, &content),
            "get_history must hand back the same Arc<str> allocation, not a copy"
        );
    }

    #[tokio::test]
    async fn sqlite_store_round_trips_role_and_timestamp() {
        let store = SqliteHistoryStore::open_in_memory().unwrap();
        let timestamp = Utc::now();
        store
            .append(
                "s1",
                ChatMessage::new(MessageRole::Tool, "42").with_timestamp(timestamp),
            )
            .await
            .unwrap();

        let history = store.get_history("s1", 10).await.unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].role, MessageRole::Tool);
        assert_eq!(history[0].content.as_ref(), "42");
        // SQLite round-trips through an RFC3339 string column; assert
        // second-level equality rather than exact struct equality, since
        // `DateTime<Utc>`'s sub-second precision isn't guaranteed to survive
        // the RFC3339 text round trip bit-for-bit.
        assert_eq!(history[0].timestamp.timestamp(), timestamp.timestamp());
    }
}
