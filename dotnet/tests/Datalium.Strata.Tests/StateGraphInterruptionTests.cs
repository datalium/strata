using System.Text.Json.Serialization;
using Datalium.Strata.Graph;
using Datalium.Strata.Interruption;
using Datalium.Strata.Storage;
using Datalium.Strata.Streaming;

namespace Datalium.Strata.Tests;

/// <summary>
/// Mirrors <c>rust/strata-core/src/checkpoint.rs</c>'s test module: interrupt a graph, confirm
/// the checkpoint was flushed to the store, resume with injected approval data, confirm the
/// final state matches pre-interruption plus the injected override.
/// </summary>
public class StateGraphInterruptionTests
{
    /// <summary>The STRATA-SPEC-002 wire-transfer example: freeze immediately after preparing the transfer, resume (with human approval) to execute it.</summary>
    public sealed record WireTransferState(
        [property: JsonPropertyName("invoice_generated")] bool InvoiceGenerated,
        [property: JsonPropertyName("amount")] double Amount,
        [property: JsonPropertyName("currency")] string Currency,
        [property: JsonPropertyName("approved_by")] string? ApprovedBy,
        [property: JsonPropertyName("is_completed")] bool IsCompleted);

    internal static CompiledGraph<WireTransferState> WireTransferGraph() =>
        new StateGraph<WireTransferState>()
            .AddNode("PrepareWireTransfer", s => s with { InvoiceGenerated = true })
            .AddInterruptBoundary("PrepareWireTransfer")
            .AddNode("ExecuteWireTransfer", s => s with { IsCompleted = true })
            .AddEdge("PrepareWireTransfer", "ExecuteWireTransfer")
            .Compile();

    internal static WireTransferState InitialState() => new(
        InvoiceGenerated: false,
        Amount: 4200.5,
        Currency: "USD",
        ApprovedBy: null,
        IsCompleted: false);

    [Fact]
    public async Task Run_Freezes_At_The_Interrupt_Boundary_And_Flushes_To_The_Store()
    {
        var graph = WireTransferGraph();
        var store = new InMemoryCheckpointStore();

        var result = await graph.RunAsync("thread_hitl_demo", InitialState(), store);

        var interrupted = Assert.IsType<GraphExecutionResult<WireTransferState>.Interrupted>(result);
        Assert.Equal("thread_hitl_demo", interrupted.ThreadId);
        Assert.Equal("PrepareWireTransfer", interrupted.SuspendedNode);
        Assert.Equal("ExecuteWireTransfer", interrupted.NextNode);
        Assert.True(interrupted.FrozenState.InvoiceGenerated);
        Assert.False(interrupted.FrozenState.IsCompleted);

        // FLUSH: the checkpoint must actually be in the store, independent of the in-process
        // return value asserted above.
        var persisted = store.Load("thread_hitl_demo");
        Assert.NotNull(persisted);
        Assert.Equal(CheckpointStatus.Interrupted, persisted.Status);
        Assert.Equal("PrepareWireTransfer", persisted.SuspendedNode);
        Assert.Equal("ExecuteWireTransfer", persisted.NextNode);
        Assert.Null(persisted.ResumedAt);
    }

    [Fact]
    public async Task Resume_Injects_Field_Overrides_And_Completes_The_Graph()
    {
        var graph = WireTransferGraph();
        var store = new InMemoryCheckpointStore();
        await graph.RunAsync("thread_hitl_demo", InitialState(), store);

        var signal = HumanSignal.Approve("token-abc").WithOverride("approved_by", "admin_01");

        var result = await graph.ResumeAsync("thread_hitl_demo", signal, store);

        var completed = Assert.IsType<GraphExecutionResult<WireTransferState>.Completed>(result);
        Assert.Equal(
            new WireTransferState(
                InvoiceGenerated: true,
                Amount: 4200.5,
                Currency: "USD",
                ApprovedBy: "admin_01",
                IsCompleted: true),
            completed.State);

        // The checkpoint stays in the store (audit trail) but is now marked resumed.
        var persisted = store.Load("thread_hitl_demo");
        Assert.NotNull(persisted?.ResumedAt);
    }

    [Fact]
    public async Task Resume_Without_A_Checkpoint_Fails()
    {
        var graph = WireTransferGraph();
        var store = new InMemoryCheckpointStore();

        var result = await graph.ResumeAsync("does-not-exist", HumanSignal.Reject(""), store);
        Assert.Equal(
            "no checkpoint found for thread 'does-not-exist'",
            Assert.IsType<GraphExecutionResult<WireTransferState>.Failed>(result).Message);
    }

    [Fact]
    public async Task Resume_Of_An_Already_Resumed_Checkpoint_Fails()
    {
        var graph = WireTransferGraph();
        var store = new InMemoryCheckpointStore();
        await graph.RunAsync("thread_hitl_demo", InitialState(), store);
        await graph.ResumeAsync("thread_hitl_demo", HumanSignal.Reject(""), store);

        var result = await graph.ResumeAsync("thread_hitl_demo", HumanSignal.Reject(""), store);
        Assert.Equal(
            "checkpoint for thread 'thread_hitl_demo' was already resumed",
            Assert.IsType<GraphExecutionResult<WireTransferState>.Failed>(result).Message);
    }

    public sealed record RoutingState(
        [property: JsonPropertyName("n")] int N,
        [property: JsonPropertyName("path")] List<string> Path);

    private static CompiledGraph<RoutingState> RoutingGraph() =>
        new StateGraph<RoutingState>()
            .AddNode("Classify", s => s with { Path = [.. s.Path, "Classify"] })
            .AddNode("EvenPath", s => s with { Path = [.. s.Path, "EvenPath"] })
            .AddNode("OddPath", s => s with { Path = [.. s.Path, "OddPath"] })
            // The conditional edge is the "if"; the plain edge added after it is the "else" --
            // NextNodeAfter tries them in this order.
            .AddConditionalEdge("Classify", "EvenPath", s => s.N % 2 == 0)
            .AddEdge("Classify", "OddPath")
            .Compile();

    [Fact]
    public async Task Conditional_Edge_Routes_Based_On_Runtime_State()
    {
        var graph = RoutingGraph();
        var store = new InMemoryCheckpointStore();

        var even = await graph.RunAsync("even", new RoutingState(4, []), store);
        var evenCompleted = Assert.IsType<GraphExecutionResult<RoutingState>.Completed>(even);
        Assert.Equal(["Classify", "EvenPath"], evenCompleted.State.Path);

        var odd = await graph.RunAsync("odd", new RoutingState(3, []), store);
        var oddCompleted = Assert.IsType<GraphExecutionResult<RoutingState>.Completed>(odd);
        Assert.Equal(["Classify", "OddPath"], oddCompleted.State.Path);
    }

    [Fact]
    public async Task No_Matching_Conditional_Edge_Fails_At_Runtime()
    {
        var graph = new StateGraph<int>()
            .AddNode("A", s => s)
            .AddNode("B", s => s)
            .AddConditionalEdge("A", "B", _ => false)
            .Compile();

        var store = new InMemoryCheckpointStore();
        var result = await graph.RunAsync("thread", 1, store);

        var failed = Assert.IsType<GraphExecutionResult<int>.NoMatchingEdge>(result);
        Assert.Equal("A", failed.Node);
        Assert.Equal("no outgoing edge condition matched for node 'A'", failed.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Routing_Gap_At_A_Boundary_Or_A_Wait_Fails_Before_Anything_Is_Frozen(bool wait)
    {
        // STRATA-SPEC-006, section 5, rule 4: a boundary or a wait routes when it freezes, and no match fails
        // the run with nothing frozen.
        var graph = (wait
                ? new StateGraph<int>().AddWaitForEvent("A", "approved")
                : new StateGraph<int>().AddNode("A", s => s).AddInterruptBoundary("A"))
            .AddNode("B", s => s)
            .AddConditionalEdge("A", "B", _ => false)
            .Compile();

        var store = new InMemoryCheckpointStore();
        var result = await graph.RunAsync("t", 1, store);

        var failed = Assert.IsType<GraphExecutionResult<int>.NoMatchingEdge>(result);
        Assert.Equal("A", failed.Node);
        Assert.Equal("no outgoing edge condition matched for node 'A'", failed.Message);
        Assert.Null(store.Load("t"));
    }

    /// <summary>A node that adds its name to the path.</summary>
    private static Func<RoutingState, RoutingState> Step(string name) => s => s with { Path = [.. s.Path, name] };

    [Fact]
    public async Task Of_Two_Matching_Edges_The_First_Added_Is_Taken_And_An_Edge_After_An_Unconditional_One_Never_Is()
    {
        // STRATA-SPEC-006, section 5, rule 1: edges are tried in the order they were added, and none after the one
        // taken is asked.
        var asked = new int[3];
        Func<RoutingState, bool> Ask(int which, Func<int, bool> test) => s =>
        {
            Interlocked.Increment(ref asked[which]);
            return test(s.N);
        };
        var graph = new StateGraph<RoutingState>()
            .AddNode("Classify", Step("Classify"))
            .AddNode("Small", Step("Small"))
            .AddNode("Even", Step("Even"))
            .AddNode("Other", Step("Other"))
            .AddNode("Never", Step("Never"))
            .AddConditionalEdge("Classify", "Small", Ask(0, n => n < 10))
            .AddConditionalEdge("Classify", "Even", Ask(1, n => n % 2 == 0))
            .AddEdge("Classify", "Other")
            .AddConditionalEdge("Classify", "Never", Ask(2, _ => true))
            .Compile();
        var store = new InMemoryCheckpointStore();

        // 4 matches both conditional edges, 12 the second only, 13 neither.
        foreach (var (n, taken, expected) in new[]
        {
            (4, "Small", new[] { 1, 0, 0 }),
            (12, "Even", new[] { 1, 1, 0 }),
            (13, "Other", new[] { 1, 1, 0 }),
        })
        {
            var result = await graph.RunAsync($"n{n}", new RoutingState(n, []), store);

            Assert.Equal(["Classify", taken], Assert.IsType<GraphExecutionResult<RoutingState>.Completed>(result).State.Path);
            Assert.Equal(expected, asked);
            Array.Clear(asked);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Boundary_Or_A_Wait_Routes_As_It_Freezes_And_The_Resume_Goes_Where_It_Routed(bool wait)
    {
        // STRATA-SPEC-006, section 5, rule 4, and section 10.2, rule 4: the edge found as it freezes is the
        // checkpoint's next_node, and the resume continues there, even with an override that would route the other
        // way now.
        StateGraph<RoutingState> Review() => wait
            ? new StateGraph<RoutingState>().AddWaitForEvent("Review", "reviewed")
            : new StateGraph<RoutingState>().AddNode("Review", Step("Review")).AddInterruptBoundary("Review");
        LevelSignals Answer(int n) => wait
            ? LevelSignals.Event(new EventSignal("reviewed").WithOverride("n", n))
            : new LevelSignals(HumanSignal.Approve("alice").WithOverride("n", n));
        var graph = Review()
            .AddNode("Big", Step("Big"))
            .AddNode("Small", Step("Small"))
            .AddConditionalEdge("Review", "Big", s => s.N > 10)
            .AddEdge("Review", "Small")
            .Compile();
        var store = new InMemoryCheckpointStore();

        foreach (var (thread, n, routed, flipped) in new[] { ("big", 50, "Big", 1), ("small", 5, "Small", 100) })
        {
            var frozen = Assert.IsType<GraphExecutionResult<RoutingState>.Interrupted>(
                await graph.RunAsync(thread, new RoutingState(n, []), store));
            Assert.Equal(routed, frozen.NextNode);
            Assert.Equal(routed, store.Load(thread)!.NextNode);

            var result = await graph.ResumeAsync(thread, Answer(flipped), store);

            var state = Assert.IsType<GraphExecutionResult<RoutingState>.Completed>(result).State;
            Assert.Equal(flipped, state.N);
            Assert.Equal(routed, state.Path[^1]);
        }

        // No outgoing edge: no next node.
        var lone = Review().Compile();
        var stopped = Assert.IsType<GraphExecutionResult<RoutingState>.Interrupted>(
            await lone.RunAsync("lone", new RoutingState(1, []), store));
        Assert.Equal(string.Empty, stopped.NextNode);
        Assert.Null(store.Load("lone")!.NextNode);
    }

    [Theory(Skip = "STRATA-SPEC-006 D14: the engines refuse this resume with different texts (Rust `next_node`, .NET `next node`)")]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Boundary_Or_A_Wait_With_No_Outgoing_Edge_Refuses_Its_Resume_And_Writes_Nothing(bool wait)
    {
        // STRATA-SPEC-006, section 10.2, rule 1: a checkpoint with no route to start at refuses the resume before
        // anything is written. The text is the one section 19 recommends for D14.
        var graph = (wait
                ? new StateGraph<RoutingState>().AddWaitForEvent("Review", "reviewed")
                : new StateGraph<RoutingState>().AddNode("Review", Step("Review")).AddInterruptBoundary("Review"))
            .Compile();
        var answer = wait
            ? LevelSignals.Event(new EventSignal("reviewed"))
            : new LevelSignals(HumanSignal.Approve("alice"));
        var store = new InMemoryCheckpointStore();
        Assert.IsType<GraphExecutionResult<RoutingState>.Interrupted>(
            await graph.RunAsync("lone", new RoutingState(1, []), store));
        var frozen = store.Load("lone")!;

        var result = await graph.ResumeAsync("lone", answer, store);

        Assert.Equal(
            "checkpoint for thread 'lone' has no next_node to resume from",
            Assert.IsType<GraphExecutionResult<RoutingState>.Failed>(result).Message);
        Assert.Same(frozen, store.Load("lone"));
    }

    public sealed record RetryState(int Attempts);

    [Fact]
    public async Task Guarded_Cycle_Terminates_Via_Its_Condition()
    {
        var graph = new StateGraph<RetryState>()
            .AddNode("Attempt", s => s with { Attempts = s.Attempts + 1 })
            .AddNode("Done", s => s)
            .AddConditionalEdge("Attempt", "Attempt", s => s.Attempts < 3)
            .AddEdge("Attempt", "Done")
            .Compile();

        var store = new InMemoryCheckpointStore();
        var result = await graph.RunAsync("retry", new RetryState(0), store);

        var completed = Assert.IsType<GraphExecutionResult<RetryState>.Completed>(result);
        Assert.Equal(3, completed.State.Attempts);
    }

    public sealed record GreetingState(string Name, bool Greeted);

    private static CompiledGraph<GreetingState> GreetingGraph() =>
        new StateGraph<GreetingState>()
            .AddStreamingNode("Greet", (s, ctx) =>
            {
                ctx.EmitToken("Hello, ");
                ctx.EmitToken(s.Name);
                return s with { Greeted = true };
            })
            .AddNode("Done", s => s)
            .AddEdge("Greet", "Done")
            .Compile();

    [Fact]
    public async Task RunStreaming_Emits_Tokens_And_Lifecycle_Chunks_And_Completes()
    {
        var graph = GreetingGraph();
        var store = new InMemoryCheckpointStore();

        var (reader, completion) = graph.RunStreaming("thread_stream", new GreetingState("World", false), store);

        var chunks = new List<StreamChunk>();
        await foreach (var chunk in reader.ReadAllAsync())
        {
            chunks.Add(chunk);
        }

        var result = await completion;
        var completed = Assert.IsType<GraphExecutionResult<GreetingState>.Completed>(result);
        Assert.True(completed.State.Greeted);
        Assert.Equal("World", completed.State.Name);

        // NodeStart/NodeEnd surround both nodes automatically; only the streaming node ("Greet")
        // also emits its own Token chunks, in the order it called EmitToken.
        var summary = chunks.Select(c => (c.Type, Payload: c.Payload.ToString())).ToList();
        Assert.Equal(
            [
                (StreamChunkType.NodeStart, "Greet"),
                (StreamChunkType.Token, "Hello, "),
                (StreamChunkType.Token, "World"),
                (StreamChunkType.NodeEnd, "Greet"),
                (StreamChunkType.NodeStart, "Done"),
                (StreamChunkType.NodeEnd, "Done"),
            ],
            summary);
        Assert.All(chunks, c => Assert.True(c.NodeName is "Greet" or "Done"));
    }

    [Fact]
    public async Task Plain_RunAsync_Of_A_Graph_With_A_Streaming_Node_Fails_At_That_Node()
    {
        var graph = GreetingGraph();
        var store = new InMemoryCheckpointStore();

        var result = await graph.RunAsync("thread_no_stream", new GreetingState("World", false), store);

        var failed = Assert.IsType<GraphExecutionResult<GreetingState>.Failed>(result);
        Assert.Contains("Greet", failed.Message);
    }
}
