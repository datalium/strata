//! The Strata Cloud checkpoint store, decisions client and decision worker
//! (`design/30-Strata-Cloud-Store.md`, SG-18).
//!
//! - [`StrataCloudCheckpointStore`] is a drop-in
//!   [`CheckpointStore`](datalium_strata::store::CheckpointStore) over Strata
//!   Cloud's SDK wire contract v1:
//!   saves, loads, retries as the contract says, and the conditional save
//!   when Cloud reports sequences.
//! - [`StrataCloudDecisions`] reads the feed of decisions reviewers made in the Strata
//!   Cloud console, each an engine
//!   [`HumanSignal`](datalium_strata::checkpoint::HumanSignal).
//! - [`DecisionWorker`] resumes the decided threads, one at a time.
//!
//! HTTP and TLS live in this crate (`reqwest` with `rustls`), so they reach
//! only the hosts that use Strata Cloud. The .NET adapter is
//! `Datalium.Strata.Cloud`, under strict parity.
//!
//! Telemetry: a `strata.cloud.request` span per HTTP attempt (target
//! `datalium_strata_cloud`), a `strata.cloud.retries` counter and a
//! `strata.cloud.request.duration` histogram through the `metrics` facade. No
//! key, state, metadata value or override value is ever recorded.

mod decisions;
mod equivalence;
mod error;
mod options;
mod store;
mod transport;
// Its kept constants' one documented path is the crate root; the module stays,
// hidden, for code written before 1.0 (`design/52-API-Review-1.0.md`, R2).
#[doc(hidden)]
pub mod wire;
mod worker;

pub use decisions::{CloudDecision, CloudDecisionPage, CloudDecisionQuery, StrataCloudDecisions};
pub use equivalence::equivalent;
pub use error::{CloudError, is_entitlement_exceeded, is_unauthorized, is_unavailable};
pub use options::{Sleep, StrataCloudOptions, StrataCloudRetryPolicy, tokio_sleep};
pub use store::{SaveOutcome, StrataCloudCheckpointStore};
pub use wire::{
    ENTITLEMENT_EXCEEDED_CODE, LEASE_LOST_CODE, PRECONDITION_FAILED_CODE, THREAD_NOT_FOUND_CODE,
};
pub use worker::{DecisionOutcome, DecisionWorker, HandledDecision};

// The names the client's types had before 1.0, kept for code written against
// them: .NET's names, which they now have, say which client they belong to.

/// The name [`StrataCloudDecisions`] had before 1.0.
#[deprecated(since = "1.0.0-rc.1", note = "renamed to `StrataCloudDecisions`")]
pub type Decisions = StrataCloudDecisions;

/// The name [`CloudDecisionPage`] had before 1.0.
#[deprecated(since = "1.0.0-rc.1", note = "renamed to `CloudDecisionPage`")]
pub type DecisionPage = CloudDecisionPage;

/// The name [`CloudDecisionQuery`] had before 1.0.
#[deprecated(since = "1.0.0-rc.1", note = "renamed to `CloudDecisionQuery`")]
pub type DecisionQuery = CloudDecisionQuery;

/// The name [`StrataCloudRetryPolicy`] had before 1.0.
#[deprecated(since = "1.0.0-rc.1", note = "renamed to `StrataCloudRetryPolicy`")]
pub type RetryPolicy = StrataCloudRetryPolicy;
