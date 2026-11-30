//! The setter names `datalium-strata-ai` had before 1.0 still compile,
//! deprecated, as forwards of their `with_*` names
//! (`design/52-API-Review-1.0.md`, R7 and AR-AI-12). Each test allows
//! `deprecated` for itself only; everything else uses the new names.

mod common;

use common::ScriptedChatClient;
use datalium_strata_ai::{ModelCandidate, ModelRoute, RecallOptions};

#[test]
#[allow(deprecated)]
fn recall_options_bare_setters() {
    assert_eq!(
        RecallOptions::new()
            .tenant("acme")
            .limit(3)
            .min_similarity(0.25)
            .exclude("a"),
        RecallOptions::new()
            .with_tenant("acme")
            .with_limit(3)
            .with_min_similarity(0.25)
            .with_exclude("a")
    );
}

#[test]
#[allow(deprecated)]
fn model_route_bare_setters() {
    let route = ModelRoute::new("rca")
        .candidate(ModelCandidate::new("a", ScriptedChatClient::new(vec![])))
        .on_routed(|_| {});
    let again = ModelRoute::new("rca")
        .with_candidate(ModelCandidate::new("a", ScriptedChatClient::new(vec![])))
        .with_on_routed(|_| {});
    assert_eq!(route.candidates().len(), again.candidates().len());
    assert_eq!(route.candidates()[0].name(), "a");
}
