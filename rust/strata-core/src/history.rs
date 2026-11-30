//! Pluggable chat/session history persistence (`design/03-Architecture.md`,
//! `CLAUDE.md` item 6 — Memory & Persistence). [`HistoryStore`] is the port;
//! concrete adapters (starting with an in-memory store, then SQLite, per the
//! same ring-buffer-first progression `checkpoint.rs` documents for
//! [`crate::store::CheckpointStore`]) live in `strata-memory`, which
//! depends on this crate for the trait — not the other way around.
//!
//! `ChatMessage::content` is `Arc<str>`, not `String`: per design/03's
//! "Zero-Copy Advantage", a store handing back messages it already holds
//! only needs to bump a refcount, not perform a fresh heap allocation per
//! message. See `strata-memory`'s `history::tests` for a test that proves
//! this (not just asserts it by type signature) via `Arc::ptr_eq`.
//!
//! This is deliberately a distinct type from `strata-memory`'s
//! `schema::HistoryRecord` (the Phase 1 interop wire shape) — the same
//! core-local-type/interop-type split `checkpoint.rs`'s module doc and the
//! Phase 4 evaluation document for `Checkpoint`. `ChatMessage` is never
//! itself serialized to JSON; only a store adapter that needs an on-disk
//! representation (e.g. the SQLite adapter) converts to and from columns.

use std::sync::Arc;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::store::{BoxFuture, on_blocking_pool};

/// Who wrote a [`ChatMessage`]. Its wire name, the one every history store
/// writes and `schema/history-record.schema.json` names, is the lowercase
/// variant name ([`as_str`](Self::as_str)); serde writes and reads the same
/// names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum MessageRole {
    System,
    User,
    Assistant,
    Tool,
}

impl MessageRole {
    /// The role's wire name: `"system"`, `"user"`, `"assistant"` or `"tool"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }

    /// The role whose wire name is `name`, exactly as [`as_str`](Self::as_str)
    /// writes it, or `None` for a name this build doesn't know. A history
    /// store refuses such a row with `unknown role '…' in history store`.
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "system" => Some(Self::System),
            "user" => Some(Self::User),
            "assistant" => Some(Self::Assistant),
            "tool" => Some(Self::Tool),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ChatMessage {
    pub role: MessageRole,
    pub content: Arc<str>,
    pub timestamp: DateTime<Utc>,
}

impl ChatMessage {
    /// A message from `role`, timestamped now.
    pub fn new(role: MessageRole, content: impl Into<Arc<str>>) -> Self {
        Self {
            role,
            content: content.into(),
            timestamp: Utc::now(),
        }
    }

    /// This message with `timestamp` instead (a store rebuilding a stored
    /// message, a test that needs a fixed time).
    pub fn with_timestamp(mut self, timestamp: DateTime<Utc>) -> Self {
        self.timestamp = timestamp;
        self
    }
}

/// The persistence port for chat/session history.
///
/// `get_history`'s `limit` returns at most the `limit` *most recent*
/// messages for `session_id`, but always in chronological (oldest-first)
/// order — the shape a caller needs to feed straight into an LLM context
/// window, matching `design/03-Architecture.md`'s `ctx.history().get_history(...)`
/// usage.
///
/// Async like [`crate::store::CheckpointStore`]
/// (`design/19-Async-Queryable-Store.md`): an async handler awaits it directly.
/// A store built on a blocking client implements [`SyncHistoryStore`] and is
/// wrapped in a [`BlockingHistoryStore`].
pub trait HistoryStore: Send + Sync {
    fn append<'a>(
        &'a self,
        session_id: &'a str,
        message: ChatMessage,
    ) -> BoxFuture<'a, Result<(), HistoryStoreError>>;

    fn get_history<'a>(
        &'a self,
        session_id: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<ChatMessage>, HistoryStoreError>>;
}

opaque_error! {
    /// A history store's failure: a message, and the error beneath it when
    /// there was one, which [`std::error::Error::source`] returns. Built with
    /// [`Self::new`] and [`Self::with_source`].
    HistoryStoreError
}

/// A history store with a blocking API: the shape [`HistoryStore`] had before
/// SG-11. Wrap one in [`BlockingHistoryStore`] to use it as a [`HistoryStore`].
pub trait SyncHistoryStore: Send + Sync + 'static {
    fn append(&self, session_id: &str, message: ChatMessage) -> Result<(), HistoryStoreError>;
    fn get_history(
        &self,
        session_id: &str,
        limit: usize,
    ) -> Result<Vec<ChatMessage>, HistoryStoreError>;
}

/// Adapts a [`SyncHistoryStore`] to [`HistoryStore`] by running each call on
/// tokio's blocking pool.
pub struct BlockingHistoryStore<T>(Arc<T>);

impl<T: SyncHistoryStore> BlockingHistoryStore<T> {
    pub fn new(store: T) -> Self {
        Self(Arc::new(store))
    }

    /// Wraps a store the caller keeps a handle to.
    pub fn from_arc(store: Arc<T>) -> Self {
        Self(store)
    }

    /// The wrapped store.
    pub fn inner(&self) -> &Arc<T> {
        &self.0
    }
}

fn runtime_shut_down() -> HistoryStoreError {
    HistoryStoreError::new("the runtime shut down during a history store call".to_string())
}

impl<T: SyncHistoryStore> HistoryStore for BlockingHistoryStore<T> {
    fn append<'a>(
        &'a self,
        session_id: &'a str,
        message: ChatMessage,
    ) -> BoxFuture<'a, Result<(), HistoryStoreError>> {
        let (store, session_id) = (self.0.clone(), session_id.to_string());
        Box::pin(on_blocking_pool(
            move || store.append(&session_id, message),
            runtime_shut_down,
        ))
    }

    fn get_history<'a>(
        &'a self,
        session_id: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<ChatMessage>, HistoryStoreError>> {
        let (store, session_id) = (self.0.clone(), session_id.to_string());
        Box::pin(on_blocking_pool(
            move || store.get_history(&session_id, limit),
            runtime_shut_down,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::MessageRole;

    #[test]
    fn a_role_is_written_and_read_by_its_lowercase_wire_name() {
        for (role, name) in [
            (MessageRole::System, "system"),
            (MessageRole::User, "user"),
            (MessageRole::Assistant, "assistant"),
            (MessageRole::Tool, "tool"),
        ] {
            assert_eq!(role.as_str(), name);
            assert_eq!(MessageRole::parse(name), Some(role));
            assert_eq!(serde_json::to_value(role).unwrap(), name);
            assert_eq!(
                serde_json::from_value::<MessageRole>(name.into()).unwrap(),
                role
            );
        }
        assert_eq!(MessageRole::parse("User"), None);
        assert_eq!(MessageRole::parse("developer"), None);
    }
}
