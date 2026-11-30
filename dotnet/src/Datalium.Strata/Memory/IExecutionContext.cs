namespace Datalium.Strata.Memory;

/// <summary>
/// Per CLAUDE.md item 6: "Graph nodes access history via <c>IExecutionContext</c> handles,
/// never by carrying full chat history in state payloads." Every async node handler receives one:
/// <see cref="Graph.NodeContext"/> implements this interface, with the history store passed in
/// <see cref="Graph.RunOptions.History"/> (<c>design/17-Async-Execution.md</c>). Code that takes one can be
/// handed a test double of its own.
/// </summary>
public interface IExecutionContext
{
    string ThreadId { get; }

    IHistoryStore History { get; }
}
