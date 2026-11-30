//! A streaming run, resume or recovery returns a `StreamingRun`: chunks
//! first, then the result, read through its methods or taken apart with
//! `into_parts` (`design/52-API-Review-1.0.md`, S4). Mirrors
//! `dotnet/tests/Datalium.Strata.Tests/StreamingRunTests.cs`. Keep the two in
//! step.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datalium_strata::BoxFuture;
use datalium_strata::checkpoint::{
    CheckpointStore, CheckpointStoreError, GraphExecutionResult, HumanSignal, StreamingRun,
};
use datalium_strata::graph::{CompiledGraph, StateGraph};
use datalium_strata::schema::Checkpoint;
use datalium_strata::streaming::StreamChunkType;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Doc {
    text: String,
}

fn doc() -> Doc {
    Doc {
        text: String::new(),
    }
}

#[derive(Default)]
struct TestStore {
    checkpoints: Mutex<HashMap<String, Checkpoint>>,
}

impl CheckpointStore for TestStore {
    fn save(&self, checkpoint: Checkpoint) -> BoxFuture<'_, Result<(), CheckpointStoreError>> {
        self.checkpoints
            .lock()
            .unwrap()
            .insert(checkpoint.thread_id.clone(), checkpoint);
        Box::pin(std::future::ready(Ok(())))
    }

    fn load<'a>(
        &'a self,
        thread_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<Checkpoint>, CheckpointStoreError>> {
        let found = self.checkpoints.lock().unwrap().get(thread_id).cloned();
        Box::pin(std::future::ready(Ok(found)))
    }
}

fn greeting() -> Arc<CompiledGraph<Doc>> {
    Arc::new(
        StateGraph::<Doc>::new()
            .add_async_streaming_node("Greet", |mut doc: Doc, ctx| async move {
                ctx.stream().unwrap().emit_token("hello").await.unwrap();
                doc.text = "hello".to_string();
                doc
            })
            .compile()
            .unwrap(),
    )
}

async fn tokens<S>(run: &mut StreamingRun<S>) -> Vec<String> {
    let mut tokens = Vec::new();
    while let Some(chunk) = run.recv().await {
        if chunk.chunk_type == StreamChunkType::Token {
            tokens.push(chunk.content.to_string());
        }
    }
    tokens
}

#[tokio::test]
async fn a_streaming_run_gives_its_chunks_then_its_result() {
    let mut run = greeting().run_streaming("t", doc(), Arc::new(TestStore::default()));

    assert_eq!(tokens(&mut run).await, ["hello"]);
    let result = run.result().await;
    assert_eq!(result.state().map(|doc| doc.text.as_str()), Some("hello"));
}

#[tokio::test]
async fn a_streaming_run_comes_apart_chunks_first() {
    let (mut chunks, handle) = greeting()
        .run_streaming("t", doc(), Arc::new(TestStore::default()))
        .into_parts();

    let mut types = Vec::new();
    while let Some(chunk) = chunks.recv().await {
        types.push(chunk.chunk_type);
    }

    assert_eq!(
        types,
        [
            StreamChunkType::NodeStart,
            StreamChunkType::Token,
            StreamChunkType::NodeEnd
        ]
    );
    assert!(handle.await.unwrap().is_completed());
}

#[tokio::test]
async fn the_result_reads_past_the_chunks_nobody_received() {
    let run = greeting().run_streaming("t", doc(), Arc::new(TestStore::default()));

    assert!(run.result().await.is_completed());
}

#[tokio::test]
async fn a_streaming_resume_and_recovery_return_the_same_shape() {
    let graph = Arc::new(
        StateGraph::<Doc>::new()
            .add_node("Ask", |doc: Doc| doc)
            .add_async_streaming_node("Greet", |mut doc: Doc, ctx| async move {
                ctx.stream().unwrap().emit_token("hello").await.unwrap();
                doc.text = "hello".to_string();
                doc
            })
            .add_edge("Ask", "Greet")
            .add_interrupt_boundary("Ask")
            .compile()
            .unwrap(),
    );
    let store: Arc<dyn CheckpointStore> = Arc::new(TestStore::default());
    assert!(matches!(
        graph.run("t", doc(), store.clone()).await,
        GraphExecutionResult::Interrupted { .. }
    ));

    let mut resumed: StreamingRun<Doc> =
        graph
            .clone()
            .resume_streaming("t", HumanSignal::approve("alice"), store.clone());
    assert_eq!(tokens(&mut resumed).await, ["hello"]);
    assert!(resumed.result().await.is_completed());

    // Nothing to recover: the stream ends with no chunks, and the result says why.
    let mut recovered: StreamingRun<Doc> = graph.recover_streaming("t", store);
    assert!(tokens(&mut recovered).await.is_empty());
    assert!(matches!(
        recovered.result().await,
        GraphExecutionResult::Failed { .. }
    ));
}

#[tokio::test]
async fn a_panic_in_the_run_resumes_where_the_result_is_awaited() {
    let graph = Arc::new(
        StateGraph::<Doc>::new()
            .add_async_streaming_node("Greet", |doc: Doc, _ctx| async move {
                if doc.text.is_empty() {
                    panic!("the node broke");
                }
                doc
            })
            .compile()
            .unwrap(),
    );
    let run = graph.run_streaming("t", doc(), Arc::new(TestStore::default()));

    let awaited = tokio::spawn(run.result()).await;
    let panic = awaited.unwrap_err().into_panic();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"the node broke"));
}
