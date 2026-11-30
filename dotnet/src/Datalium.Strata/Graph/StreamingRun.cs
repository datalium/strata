using System.Threading.Channels;
using Datalium.Strata.Interruption;
using Datalium.Strata.Streaming;

namespace Datalium.Strata.Graph;

/// <summary>
/// A run driven on a background task that streams its chunks as it goes: what
/// <see cref="CompiledGraph{TState}.RunStreaming(string, TState, ICheckpointStore, CancellationToken)"/>,
/// <c>ResumeStreaming</c> and <c>RecoverStreaming</c> return. Read <see cref="Chunks"/> until it
/// completes, which it does however the run ends, then await <see cref="Completion"/> for the result.
/// Rust's <c>StreamingRun</c> has the same two parts, in the same order.
///
/// It deconstructs, chunks first, so <c>var (chunks, completion) = graph.RunStreaming(…);</c> works. It is
/// a class, not a tuple, so a later 1.x can give it more (the run's id, a way to cancel only this run)
/// without a break (<c>design/52-API-Review-1.0.md</c>, S4).
/// </summary>
/// <typeparam name="TState">The graph's state: the type of <see cref="Completion"/>'s result.</typeparam>
public sealed class StreamingRun<TState>
{
    internal StreamingRun(ChannelReader<StreamChunk> chunks, Task<GraphExecutionResult<TState>> completion)
    {
        Chunks = chunks;
        Completion = completion;
    }

    /// <summary>
    /// The run's chunks, in the order the run emitted them. The channel completes when the run ends,
    /// whatever the outcome, so <c>await foreach (var chunk in run.Chunks.ReadAllAsync())</c> ends too.
    /// </summary>
    public ChannelReader<StreamChunk> Chunks { get; }

    /// <summary>
    /// The run's result, once it ends. An exception the run throws, such as a store's failure, faults it,
    /// where <c>RunAsync</c> would throw it.
    /// </summary>
    public Task<GraphExecutionResult<TState>> Completion { get; }

    /// <summary>The two parts, chunks first: <c>var (chunks, completion) = run;</c>.</summary>
    public void Deconstruct(out ChannelReader<StreamChunk> chunks, out Task<GraphExecutionResult<TState>> completion)
    {
        chunks = Chunks;
        completion = Completion;
    }
}
