using System.Text.Json.Serialization;
using Datalium.Strata.Graph;
using Datalium.Strata.Interruption;
using Datalium.Strata.Storage;
using Datalium.Strata.Streaming;

namespace Datalium.Strata.Tests;

/// <summary>
/// Mirrors <c>rust/strata-core/tests/streaming_run.rs</c> (<c>design/52-API-Review-1.0.md</c>, S4): a
/// streaming run, resume or recovery returns a <see cref="StreamingRun{TState}"/>, chunks first, then the
/// result, read through its members or deconstructed. Keep the two in step.
/// </summary>
public class StreamingRunTests
{
    public sealed record Doc([property: JsonPropertyName("text")] string Text);

    private static CompiledGraph<Doc> Greeting() =>
        new StateGraph<Doc>()
            .AddStreamingNode("Greet", async (doc, ctx, ct) =>
            {
                await ctx.Stream!.EmitTokenAsync("hello", ct);
                return doc with { Text = "hello" };
            })
            .Compile();

    private static async Task<List<string>> Tokens(StreamingRun<Doc> run)
    {
        var tokens = new List<string>();
        await foreach (var chunk in run.Chunks.ReadAllAsync())
        {
            if (chunk.Type == StreamChunkType.Token)
            {
                tokens.Add(chunk.Payload.ToString()!);
            }
        }

        return tokens;
    }

    [Fact]
    public async Task A_Streaming_Run_Gives_Its_Chunks_Then_Its_Result()
    {
        var run = Greeting().RunStreaming("t", new Doc(""), new InMemoryCheckpointStore());

        Assert.Equal(["hello"], await Tokens(run));
        var result = await run.Completion;
        Assert.Equal("hello", Assert.IsType<GraphExecutionResult<Doc>.Completed>(result).State.Text);
    }

    [Fact]
    public async Task A_Streaming_Run_Deconstructs_Chunks_First()
    {
        var (chunks, completion) = Greeting().RunStreaming("t", new Doc(""), new InMemoryCheckpointStore());

        var types = new List<StreamChunkType>();
        await foreach (var chunk in chunks.ReadAllAsync())
        {
            types.Add(chunk.Type);
        }

        Assert.Equal([StreamChunkType.NodeStart, StreamChunkType.Token, StreamChunkType.NodeEnd], types);
        Assert.IsType<GraphExecutionResult<Doc>.Completed>(await completion);
    }

    [Fact]
    public async Task A_Streaming_Resume_And_Recovery_Return_The_Same_Shape()
    {
        var graph = new StateGraph<Doc>()
            .AddNode("Ask", doc => doc)
            .AddStreamingNode("Greet", async (doc, ctx, ct) =>
            {
                await ctx.Stream!.EmitTokenAsync("hello", ct);
                return doc with { Text = "hello" };
            })
            .AddEdge("Ask", "Greet")
            .AddInterruptBoundary("Ask")
            .Compile();
        var store = new InMemoryCheckpointStore();
        Assert.IsType<GraphExecutionResult<Doc>.Interrupted>(await graph.RunAsync("t", new Doc(""), store));

        StreamingRun<Doc> resumed = graph.ResumeStreaming("t", HumanSignal.Approve("alice"), store);
        Assert.Equal(["hello"], await Tokens(resumed));
        Assert.IsType<GraphExecutionResult<Doc>.Completed>(await resumed.Completion);

        // Nothing to recover: the stream ends with no chunks, and the result says why.
        StreamingRun<Doc> recovered = graph.RecoverStreaming("t", store);
        Assert.Empty(await Tokens(recovered));
        Assert.IsAssignableFrom<GraphExecutionResult<Doc>.Failed>(await recovered.Completion);
    }
}
