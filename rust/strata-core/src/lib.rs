use std::collections::HashMap;
use std::sync::Arc;

// Re-exported so macro-generated code (see `datalium_strata_macros`) can reference
// `::datalium_strata::serde_json::...` without requiring every crate that defines
// `#[strata_tool]` functions to also declare its own direct `serde_json` dependency.
pub use serde_json;

/// The cause an opaque error keeps: shared, so the error stays `Clone`.
type SharedSource = Arc<dyn std::error::Error + Send + Sync>;

/// The cause as an opaque error holds it. Unwind-safe, as `anyhow::Error`
/// is: the cause is never changed once kept, so an error (and a
/// `StrataError` or a run's result that holds one) stays `UnwindSafe` and
/// `RefUnwindSafe` whatever its cause's type.
#[derive(Debug, Clone)]
struct Source(SharedSource);

impl std::panic::UnwindSafe for Source {}
impl std::panic::RefUnwindSafe for Source {}

impl Source {
    /// `source`, kept. One that already is a [`SharedSource`] (another
    /// error's cause, handed on) is kept as it is rather than wrapped again,
    /// so downcasting it still finds the original error.
    fn new<E: std::error::Error + Send + Sync + 'static>(source: E) -> Self {
        let mut source = Some(source);
        if let Some(shared) =
            (&mut source as &mut dyn std::any::Any).downcast_mut::<Option<SharedSource>>()
        {
            return Self(shared.take().expect("the source is there"));
        }
        Self(Arc::new(source.expect("the source is there")))
    }

    fn get(&self) -> &(dyn std::error::Error + 'static) {
        &*self.0
    }
}

/// The one shape of the store errors (`design/52-API-Review-1.0.md`, R4): a
/// message, and the error beneath it when there was one. `Display` is the
/// message; two errors are equal when their messages are.
macro_rules! opaque_error {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone)]
        pub struct $name {
            message: String,
            source: Option<$crate::Source>,
        }

        impl $name {
            /// An error that says `message`, with no source.
            pub fn new(message: impl Into<String>) -> Self {
                Self {
                    message: message.into(),
                    source: None,
                }
            }

            /// What went wrong: the error's `Display`.
            pub fn message(&self) -> &str {
                &self.message
            }

            /// The error with `source` as its cause, which
            /// [`std::error::Error::source`] returns: the database driver's
            /// error, an I/O error, a remote service's. The message stays as
            /// it is.
            pub fn with_source(
                mut self,
                source: impl std::error::Error + Send + Sync + 'static,
            ) -> Self {
                self.source = Some($crate::Source::new(source));
                self
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                self.message == other.message
            }
        }

        impl Eq for $name {}

        impl std::fmt::Display for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(&self.message)
            }
        }

        impl std::error::Error for $name {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                self.source.as_ref().map($crate::Source::get)
            }
        }
    };
}

pub mod checkpoint;
pub mod context;
pub mod graph;
pub mod history;
pub mod lease;
pub mod map;
pub mod memory;
mod node;
pub mod observability;
pub mod parallel;
pub mod recovery;
pub mod scheduler;
pub mod schema;
pub mod store;
pub mod streaming;
pub mod subgraph;
pub mod tools;
pub mod validate;
pub mod wait;

use history::HistoryStore;

/// The boxed future every store method returns (`design/19-Async-Queryable-Store.md`).
pub use store::BoxFuture;

/// Re-exported so callers can cancel a run (`context::RunConfig::with_cancellation`)
/// without depending on `tokio-util` themselves.
pub use tokio_util::sync::CancellationToken;

/// Re-exports the pieces needed to define and register `#[strata_tool]` functions,
/// matching STRATA-SPEC-003's `use datalium_strata::prelude::*;` developer interface.
pub mod prelude {
    pub use crate::StrataError;
    pub use crate::tools::{StrataSchema, StrataTool, ToolCallContext, ToolRegistry};
    pub use datalium_strata_macros::{StrataSchema, strata_tool};
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum StrataError {
    NodeNotFound(String),
    CompilationFailed(String),
    ExecutionAborted(String),
    ChannelClosed,
    /// `.compile()` rejected the graph. Carries every structural error found
    /// (missing entry point, orphan node, unguarded cycle) — see
    /// `validate::ValidationErrorKind`.
    GraphInvalid(validate::ValidationResult),
    /// `ToolRegistry::dispatch()` was asked to invoke a tool name that no
    /// `#[strata_tool]`-generated handle was registered under.
    ToolNotFound(String),
    /// Raw JSON tool-call arguments failed to deserialize into the target
    /// `#[derive(StrataSchema)]` argument struct. Holds what is wrong, as
    /// [`tools::argument_problems`] says it (`argument 'sku' is missing`), or
    /// serde's message when that explains nothing.
    ToolArgumentParseFailure(String),
    /// The underlying tool function returned `Err(_)`.
    ToolExecutionFailure(String),
    /// `ToolRegistry::try_register()` was given a tool whose name is already
    /// registered (`register()` panics instead). Carries the name.
    DuplicateTool(String),
    /// A `ToolRegistry` subset was asked for a tool its parent has but the
    /// subset left out (`design/20-Tool-Dispatch-And-Registry.md`). Carries the name.
    ToolNotPermitted(String),
    /// A tool call's token was cancelled before it started, or the tool
    /// failed after the token fired. Carries the tool name.
    ToolCancelled(String),
    /// A tool middleware refused the call (`design/23-Tool-Middleware.md`):
    /// the tool exists and the caller may use it, but a policy refused this
    /// call. Reported as a refused call with the error type `denied`.
    ToolCallDenied {
        tool: String,
        reason: String,
    },
    /// A tool call failed for a reason with a message: a middleware's own
    /// (a timeout, an unreachable policy backend, `design/23-Tool-Middleware.md`),
    /// or a tool that knows why it failed (an MCP server's protocol or
    /// transport failure, `design/50-MCP-Client.md`).
    ///
    /// `transient` says asking again may succeed (a lost connection, a
    /// server that is busy), and `retry_after` when the cause said when (a
    /// 429's `Retry-After`): an agent's default fault classifier retries such
    /// a failure (`datalium-strata-ai`, `design/25-Retry-Backoff.md`). Built
    /// with [`StrataError::tool_call_failed`] or
    /// [`StrataError::tool_call_failed_transient`].
    #[non_exhaustive]
    ToolCallFailed {
        tool: String,
        message: String,
        transient: bool,
        retry_after: Option<std::time::Duration>,
    },
    /// A node had one or more outgoing conditional edges, but none of
    /// their predicates matched the state at runtime — a graph author's
    /// routing gap that `.compile()` can't catch since it depends on
    /// runtime state, not just structure. Carries the node name.
    NoMatchingEdge(String),
    /// A fallible node (see `graph::StateGraph::add_fallible_node`) failed
    /// and its recovery policy had nothing left to try: retries were
    /// exhausted (or the error was `Fatal`) and no fallback node was
    /// configured. A `CheckpointStatus::Failed` checkpoint holding the last
    /// committed state was persisted before this was returned.
    NodeFailed {
        node: String,
        /// Total attempts made, including the first (so `max_retries + 1` if
        /// every attempt was `Transient`, or `1` for an immediate `Fatal`).
        attempts: u32,
        message: String,
    },
    /// The loop circuit breaker tripped (`design/24-Loop-Circuit-Breaker.md`):
    /// the graph was about to start `node`, which would have been hop
    /// `hops + 1` with a limit of `limit`. The node never started. A
    /// `CheckpointStatus::Failed` checkpoint at `node`, with `error_kind`
    /// `hop_limit` and the last committed state, was persisted before this was
    /// returned; resuming it trips again unless the resume raises the limit
    /// (`RunConfig::with_max_node_hops`). No recovery policy sees it.
    HopLimitExceeded {
        node: String,
        /// The hops the level had made.
        hops: u32,
        /// The limit in effect.
        limit: u32,
    },
    /// The run's scheduler (`RunConfig::with_scheduler`) gave it no slot
    /// (`design/40-Run-Scheduler.md`): `reason` says why, after `waited`. The
    /// run never started: nothing was loaded or written and no run event or
    /// span was made, so the thread is as it was and the call can be made
    /// again. [`scheduler::NotAdmitted`]'s `Display` is its message.
    NotAdmitted {
        reason: scheduler::NotAdmittedReason,
        waited: std::time::Duration,
    },
    /// A checkpoint store call failed during a run: a save, a load, a lease,
    /// a listing. Carries the store's error, with the cause it kept
    /// ([`std::error::Error::source`]); its `Display` is the store's message.
    /// In .NET the store's exception propagates out of the run.
    Store(store::CheckpointStoreError),
    /// Options refused when they were built or handed to the engine (a
    /// [`scheduler::RunScheduler`]'s, a recovery's or a wake's): the message
    /// says which value and why. Nothing ran. .NET throws an
    /// `ArgumentException` for the same options.
    InvalidOptions(String),
}

impl StrataError {
    /// [`StrataError::ToolCallFailed`] for a failure asking again won't fix.
    pub fn tool_call_failed(tool: impl Into<String>, message: impl Into<String>) -> Self {
        Self::ToolCallFailed {
            tool: tool.into(),
            message: message.into(),
            transient: false,
            retry_after: None,
        }
    }

    /// [`StrataError::ToolCallFailed`] for a failure asking again may fix (a
    /// lost connection, a timeout, a busy server), after `retry_after` when
    /// the cause said when.
    pub fn tool_call_failed_transient(
        tool: impl Into<String>,
        message: impl Into<String>,
        retry_after: Option<std::time::Duration>,
    ) -> Self {
        Self::ToolCallFailed {
            tool: tool.into(),
            message: message.into(),
            transient: true,
            retry_after,
        }
    }
}

/// The run event's and the span's error message
/// (`observability::error_message`), so the two never differ.
impl std::fmt::Display for StrataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&observability::error_message(self))
    }
}

impl std::error::Error for StrataError {
    /// The store's error for [`StrataError::Store`].
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StrataError::Store(error) => Some(error),
            _ => None,
        }
    }
}

/// Represents the global context configuration accessible by all running nodes.
///
/// Per `CLAUDE.md` item 6: "Graph nodes access history via `IExecutionContext`
/// handles, never by carrying full chat history in state payloads." Every
/// async node handler gets a [`context::NodeContext`], which carries the
/// history store passed in [`context::RunConfig::with_history`] and can hand
/// out one of these ([`context::NodeContext::execution_context`]) for code that
/// takes it (`design/17-Async-Execution.md`). Sync handlers get no context;
/// this remains a standalone handle a caller can construct themselves.
pub struct ExecutionContext {
    pub thread_id: String,
    pub metadata: HashMap<String, String>,
    history: Arc<dyn HistoryStore>,
}

impl ExecutionContext {
    pub fn new(thread_id: impl Into<String>, history: Arc<dyn HistoryStore>) -> Self {
        Self {
            thread_id: thread_id.into(),
            metadata: HashMap::new(),
            history,
        }
    }

    pub fn history(&self) -> &dyn HistoryStore {
        self.history.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::{ChatMessage, HistoryStoreError, MessageRole};

    /// A minimal `HistoryStore` test double — same reasoning as
    /// `checkpoint::tests::TestStore`: this crate can't depend on
    /// `strata-memory` (the dependency runs the other way), so a unit test
    /// of `ExecutionContext::history()` itself needs its own tiny stand-in.
    /// The real adapters are exercised by `strata-memory`'s contract suite.
    #[derive(Default)]
    struct TestHistoryStore;

    impl HistoryStore for TestHistoryStore {
        fn append<'a>(
            &'a self,
            _session_id: &'a str,
            _message: ChatMessage,
        ) -> BoxFuture<'a, Result<(), HistoryStoreError>> {
            Box::pin(async { Ok(()) })
        }

        fn get_history<'a>(
            &'a self,
            _session_id: &'a str,
            _limit: usize,
        ) -> BoxFuture<'a, Result<Vec<ChatMessage>, HistoryStoreError>> {
            Box::pin(async {
                Ok(vec![ChatMessage {
                    role: MessageRole::User,
                    content: Arc::from("from the context handle"),
                    timestamp: chrono::Utc::now(),
                }])
            })
        }
    }

    #[tokio::test]
    async fn execution_context_exposes_the_history_store_it_was_built_with() {
        let ctx = ExecutionContext::new("thread_1", Arc::new(TestHistoryStore));
        assert_eq!(ctx.thread_id, "thread_1");

        let history = ctx.history().get_history("thread_1", 10).await.unwrap();
        assert_eq!(history[0].content.as_ref(), "from the context handle");
    }

    #[test]
    fn a_store_error_keeps_its_message_and_its_source() {
        use crate::store::CheckpointStoreError;
        use std::error::Error;

        let io = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset");
        let error = CheckpointStoreError::new("the save failed").with_source(io);
        assert_eq!(error.message(), "the save failed");
        assert_eq!(error.to_string(), "the save failed");
        let source = error.source().expect("the source is kept");
        assert_eq!(
            source.downcast_ref::<std::io::Error>().map(|io| io.kind()),
            Some(std::io::ErrorKind::ConnectionReset)
        );
        // A clone shares it; equality is the message's.
        assert!(error.clone().source().is_some());
        assert_eq!(error, CheckpointStoreError::new("the save failed"));
        assert!(CheckpointStoreError::new("x").source().is_none());

        // Unwind-safe whatever the source, as before it had one.
        fn unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
        unwind_safe::<CheckpointStoreError>();
        unwind_safe::<StrataError>();
        unwind_safe::<crate::checkpoint::GraphExecutionResult<String>>();

        // A shared source handed on is kept as it is, not wrapped again.
        let shared: SharedSource = Arc::new(std::io::Error::other("lost"));
        let handed = HistoryStoreError::new("lost").with_source(shared);
        assert!(
            handed
                .source()
                .and_then(|source| source.downcast_ref::<std::io::Error>())
                .is_some()
        );
    }

    #[test]
    fn a_run_error_displays_its_message_and_a_store_failure_has_the_store_error_as_its_source() {
        use crate::store::CheckpointStoreError;
        use std::error::Error;

        let store = StrataError::Store(
            CheckpointStoreError::new("the database is down")
                .with_source(std::io::Error::other("refused")),
        );
        assert_eq!(store.to_string(), "the database is down");
        assert_eq!(store.to_string(), observability::error_message(&store));
        let source = store.source().expect("the store error");
        assert!(source.downcast_ref::<CheckpointStoreError>().is_some());
        assert!(source.source().is_some());

        let tool = StrataError::tool_call_failed("lookup", "busy");
        assert_eq!(tool.to_string(), "tool 'lookup' failed: busy");
        assert!(matches!(
            tool,
            StrataError::ToolCallFailed {
                transient: false,
                retry_after: None,
                ..
            }
        ));
        let again = StrataError::tool_call_failed_transient(
            "lookup",
            "busy",
            Some(std::time::Duration::from_secs(2)),
        );
        assert!(matches!(
            again,
            StrataError::ToolCallFailed { transient: true, retry_after: Some(after), .. }
                if after == std::time::Duration::from_secs(2)
        ));
        assert_eq!(
            StrataError::InvalidOptions("max_concurrent must be at least 1".into()).to_string(),
            "max_concurrent must be at least 1"
        );
        assert!(
            StrataError::ExecutionAborted("no".into())
                .source()
                .is_none()
        );

        // Into the usual error boxes.
        let boxed: Box<dyn Error + Send + Sync> = store.into();
        assert_eq!(boxed.to_string(), "the database is down");
        let node: Box<dyn Error> = crate::graph::NodeError::Fatal("bad input".into()).into();
        assert_eq!(node.to_string(), "bad input");
    }
}
