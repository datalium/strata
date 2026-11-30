using System.Text.Json.Nodes;
using Datalium.Strata.Interruption;
using Datalium.Strata.Memory;
using Datalium.Strata.Storage.Sqlite;

namespace Datalium.Strata.Tests.Memory;

/// <summary>
/// <see cref="SqliteCheckpointStore"/> and <see cref="SqliteHistoryStore"/> on one SQLite file, which is what
/// <c>strata-memory</c>'s two SQLite stores already supported and what demo 12 does, in either order of opening.
/// </summary>
public sealed class SqliteSharedFileTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"strata-shared-file-{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        try
        {
            File.Delete(_path);
        }
        catch (IOException)
        {
            // Best-effort cleanup of a temp file.
        }
    }

    private SqliteCheckpointStore OpenCheckpoints() => SqliteCheckpointStore.OpenAsync(_path).GetAwaiter().GetResult();

    private SqliteHistoryStore OpenHistory() => SqliteHistoryStore.OpenAsync(_path).GetAwaiter().GetResult();

    private static Checkpoint Sample() => new()
    {
        SchemaVersion = "1.0.0",
        ThreadId = "thread-1",
        Status = CheckpointStatus.Interrupted,
        SuspendedNode = "A",
        NextNode = "B",
        FrozenState = JsonNode.Parse("""{"x":1}"""),
        CreatedAt = "2026-09-20T00:00:00Z",
    };

    private static async Task<string?> OnlyMessageAsync(IHistoryStore history)
    {
        var contents = new List<string>();
        await foreach (var message in history.GetHistoryAsync("s1"))
        {
            contents.Add(message.Content.ToString());
        }

        return contents.SingleOrDefault();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BothStoresWorkOnOneFileInEitherOpenOrder(bool checkpointsFirst)
    {
        var (checkpoints, history) = checkpointsFirst
            ? (OpenCheckpoints(), OpenHistory())
            : SwapOrder();

        using (checkpoints)
        using (history)
        {
            checkpoints.Save(Sample());
            await history.AppendAsync("s1", new ChatMessage(MessageRole.User, "hello".AsMemory(), DateTimeOffset.UtcNow));

            Assert.Equal("thread-1", checkpoints.Load("thread-1")?.ThreadId);
            Assert.Equal("hello", await OnlyMessageAsync(history));
        }

        // ... and a brand-new pair of instances (a restarted process) sees both.
        using var checkpointsAgain = OpenCheckpoints();
        using var historyAgain = OpenHistory();
        Assert.NotNull(checkpointsAgain.Load("thread-1"));
        Assert.Equal("hello", await OnlyMessageAsync(historyAgain));

        (SqliteCheckpointStore, SqliteHistoryStore) SwapOrder()
        {
            var h = OpenHistory();
            return (OpenCheckpoints(), h);
        }
    }
}
