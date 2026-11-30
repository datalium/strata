//! The names `datalium-strata` had before 1.0 still compile, deprecated, as
//! aliases and forwards of the names they became
//! (`design/52-API-Review-1.0.md`, R7). Each test allows `deprecated` for
//! itself only; everything else in the repository uses the new names.

use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use datalium_strata::Clock;
use datalium_strata::context::RunOptions;
use datalium_strata::graph::{BackoffJitter, RetryBackoff, StateGraph};
use datalium_strata::memory::{
    Embedding, InMemoryMemoryStore, MemoryPurge, MemoryQuery, MemorySearch,
};
use datalium_strata::observability::ModelCallInfo;
use datalium_strata::parallel::JoinPolicy;
use datalium_strata::recovery::RecoverOptions;
use datalium_strata::scheduler::RunSchedulerOptions;
use datalium_strata::schema::{
    GraphBranchDefinition, GraphEdgeDefinition, GraphInterruptDefinition, GraphJoinDefinition,
    GraphNodeDefinition, GraphWaitDefinition,
};
use datalium_strata::store::ThreadQuery;
use datalium_strata::wait::WakeOptions;

#[test]
#[allow(deprecated)]
fn the_run_retry_join_and_scheduler_names() {
    use datalium_strata::context::RunConfig;
    use datalium_strata::graph::{Backoff, Jitter};
    use datalium_strata::parallel::Join;
    use datalium_strata::scheduler::SchedulerOptions;

    let options: RunOptions = RunConfig::new().with_priority(3);
    assert_eq!(options.priority(), 3);
    let _: RunConfig = RunOptions::new();

    let backoff: Backoff = Backoff::new(
        Duration::from_millis(10),
        Duration::from_secs(1),
        Jitter::Equal,
    );
    assert_eq!(
        backoff,
        RetryBackoff::new(
            Duration::from_millis(10),
            Duration::from_secs(1),
            BackoffJitter::Equal
        )
    );
    assert!(matches!(Jitter::default(), BackoffJitter::Full));

    let join: JoinPolicy<u32> = Join::quorum(2);
    let _: Join<u32> = join;

    let scheduler: RunSchedulerOptions = SchedulerOptions::new(4).with_max_queued(8);
    let _: SchedulerOptions = scheduler;
}

#[test]
#[allow(deprecated)]
fn with_config_is_with_run() {
    // Both build the options a recovery's or a wake's runs start with; the
    // engine's own tests check what `with_run` does with them.
    let _: RecoverOptions = RecoverOptions::new().with_config(RunOptions::new());
    let _: WakeOptions = WakeOptions::new().with_config(RunOptions::new());
}

#[test]
#[allow(deprecated)]
fn the_definition_parts_were_defs() {
    use datalium_strata::schema::{
        GraphBranchDef, GraphEdgeDef, GraphInterruptDef, GraphJoinDef, GraphNodeDef, GraphWaitDef,
    };

    let definition = StateGraph::<i32>::new()
        .add_node("only", |s: i32| s)
        .to_definition();
    let nodes: &Vec<GraphNodeDef> = &definition.nodes;
    let _: &Vec<GraphEdgeDef> = &definition.edges;
    let node: &GraphNodeDefinition = &nodes[0];
    let _: Option<&GraphJoinDef> = node.join.as_ref();
    let _: Option<&GraphWaitDef> = node.wait.as_ref();
    let _: Option<&GraphInterruptDef> = node.interrupt.as_ref();
    let _: Option<&Vec<GraphBranchDef>> = node.branches.as_ref();

    // The old names are the new types: a value of one is a value of the other.
    fn same<T>(_: Option<&T>, _: Option<&T>) {}
    same::<GraphJoinDefinition>(node.join.as_ref(), None::<&GraphJoinDef>);
    same::<GraphWaitDefinition>(node.wait.as_ref(), None::<&GraphWaitDef>);
    same::<GraphInterruptDefinition>(node.interrupt.as_ref(), None::<&GraphInterruptDef>);
    same::<GraphBranchDefinition>(None, None::<&GraphBranchDef>);
    same::<GraphEdgeDefinition>(definition.edges.first(), None::<&GraphEdgeDef>);
}

#[test]
#[allow(deprecated)]
fn the_bare_setters_are_the_with_setters() {
    let embedding = Embedding::new("m", vec![1.0, 0.0]);
    assert_eq!(
        MemorySearch::new("notes", embedding.clone())
            .tenant("acme")
            .limit(3)
            .min_similarity(0.5)
            .exclude("a"),
        MemorySearch::new("notes", embedding)
            .with_tenant("acme")
            .with_limit(3)
            .with_min_similarity(0.5)
            .with_exclude("a")
    );
    assert_eq!(
        MemoryQuery::new("notes")
            .tenant("acme")
            .limit(5)
            .cursor("c"),
        MemoryQuery::new("notes")
            .with_tenant("acme")
            .with_limit(5)
            .with_cursor("c")
    );
    let at = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    assert_eq!(
        MemoryPurge::new(at)
            .namespace("notes")
            .tenant("acme")
            .limit(7),
        MemoryPurge::new(at)
            .with_namespace("notes")
            .with_tenant("acme")
            .with_limit(7)
    );
    let old = ThreadQuery::default()
        .updated_after(at)
        .updated_before(at)
        .due_by(at);
    let new = ThreadQuery::default()
        .with_updated_after(at)
        .with_updated_before(at)
        .with_due_by(at);
    assert_eq!(
        (old.updated_after, old.updated_before, old.due_by),
        (new.updated_after, new.updated_before, new.due_by)
    );
    assert_eq!(
        ModelCallInfo::new("m")
            .with_route_candidate("primary")
            .route_candidate,
        ModelCallInfo::new("m")
            .with_candidate("primary")
            .route_candidate
    );
}

#[test]
#[allow(deprecated)]
fn memory_clock_is_the_clock() {
    use datalium_strata::memory::MemoryClock;

    let clock: MemoryClock = Arc::new(Utc::now);
    let one: Clock = clock;
    let _ = InMemoryMemoryStore::new(2).with_clock(one);
}

#[test]
#[allow(deprecated)]
fn the_free_end_constants_are_thread_end_s() {
    use datalium_strata::checkpoint::{
        END_REASON_KEY, END_REQUESTED, END_TIMED_OUT, ENDED_BY_KEY, ThreadEnd,
    };
    assert_eq!(END_REASON_KEY, ThreadEnd::REASON_KEY);
    assert_eq!(ENDED_BY_KEY, ThreadEnd::ENDED_BY_KEY);
    assert_eq!(END_REQUESTED, ThreadEnd::REQUESTED);
    assert_eq!(END_TIMED_OUT, ThreadEnd::TIMED_OUT);
}
