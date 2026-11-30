using System.Text.Json.Nodes;
using Datalium.Strata.Memory;
using Datalium.Strata.Storage.Sqlite;
using Datalium.Strata.Tests.Backends;
using Microsoft.Data.Sqlite;

namespace Datalium.Strata.Tests.Memory;

/// <summary>
/// The SQLite history file (<c>schema/README.md</c>, "SQLite history log"): the table both engines write, pinned by
/// <c>schema/fixtures/history-log/sqlite-columns.json</c>, the <c>history</c> component's version, and the migration of
/// the table a .NET build before <c>1.0.0-rc.1</c> wrote. Mirrors the tests of <c>strata-memory</c>'s
/// <c>history.rs</c>; the cross-engine test reads each engine's files with the other.
/// </summary>
public sealed class SqliteHistoryStoreTests : IDisposable
{
    /// <summary>The table a .NET build before <c>1.0.0-rc.1</c> made, as EF Core emitted it for its model.</summary>
    private const string LegacyDdl = """
        CREATE TABLE "HistoryRecords" (
            "SessionId" TEXT NOT NULL,
            "Sequence" INTEGER NOT NULL,
            "Role" TEXT NOT NULL,
            "Content" TEXT NOT NULL,
            "Timestamp" TEXT NOT NULL,
            CONSTRAINT "PK_HistoryRecords" PRIMARY KEY ("SessionId", "Sequence")
        )
        """;

    private readonly string _path = Path.Combine(Path.GetTempPath(), $"strata-history-{Guid.NewGuid():N}.db");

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

    private void Execute(string sql, params (string Name, object Value)[] parameters)
    {
        using var connection = new SqliteConnection($"Data Source={_path};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        command.ExecuteNonQuery();
    }

    private object? Scalar(string sql)
    {
        using var connection = new SqliteConnection($"Data Source={_path};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }

    private long? HistoryVersion() =>
        (long)Scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'strata_schema_version'")! == 0
            ? null
            : Scalar("SELECT version FROM strata_schema_version WHERE component = 'history'") as long?;

    private bool HasTable(string table) =>
        (long)Scalar($"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = '{table}'")! == 1;

    private static async Task<List<(MessageRole Role, string Content)>> ReadAsync(IHistoryStore store, string sessionId)
    {
        var messages = new List<(MessageRole, string)>();
        await foreach (var message in store.GetHistoryAsync(sessionId, 100))
        {
            messages.Add((message.Role, message.Content.ToString()));
        }

        return messages;
    }

    private static ChatMessage Message(MessageRole role, string content) => new(role, content.AsMemory(), DateTimeOffset.UtcNow);

    [Fact]
    public async Task The_Table_Is_The_Shared_Layout_With_Wire_Roles_And_Records_The_History_Version()
    {
        using (var store = await SqliteHistoryStore.OpenAsync(_path))
        {
            await store.AppendAsync("s1", Message(MessageRole.Assistant, "hi"));
        }

        var columns = new JsonArray();
        using (var connection = new SqliteConnection($"Data Source={_path};Pooling=False"))
        {
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "PRAGMA table_info(history_records)";
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                columns.Add(new JsonObject
                {
                    ["name"] = reader.GetString(1),
                    ["type"] = reader.GetString(2),
                    ["notnull"] = reader.GetInt64(3) != 0,
                    ["pk"] = reader.GetInt64(5),
                });
            }
        }

        Assert.True(
            JsonNode.DeepEquals(CheckpointQueryContractTests.Fixture(Path.Combine("history-log", "sqlite-columns.json")), columns),
            columns.ToJsonString());
        Assert.Equal("assistant", Scalar("SELECT role FROM history_records"));
        Assert.Equal(1L, HistoryVersion());
    }

    [Fact]
    public async Task A_File_From_Before_The_Version_Table_Migrates_And_Keeps_Its_Rows()
    {
        Execute(SqliteHistoryStore.HistoryLogDdl);
        Execute("INSERT INTO history_records VALUES ('s1', 0, 'user', 'hi', '2026-11-29T10:00:00+00:00')");

        using var store = await SqliteHistoryStore.OpenAsync(_path);
        Assert.Equal([(MessageRole.User, "hi")], await ReadAsync(store, "s1"));
        Assert.Equal(1L, HistoryVersion());
    }

    [Fact]
    public async Task A_File_At_A_Newer_History_Version_Is_Refused_Unchanged()
    {
        Execute("CREATE TABLE strata_schema_version (component TEXT NOT NULL PRIMARY KEY, version INTEGER NOT NULL)");
        Execute("INSERT INTO strata_schema_version (component, version) VALUES ('history', 2)");

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => SqliteHistoryStore.OpenAsync(_path));
        Assert.Equal("database is at history schema version 2, and this build knows 1: upgrade the runtime", refused.Message);
        Assert.False(HasTable("history_records"));
    }

    [Fact]
    public async Task A_Legacy_Table_Is_Copied_With_Lowercase_Roles_And_Dropped_And_Opening_Again_Changes_Nothing()
    {
        // As a 0.9 build left it: EF Core's table, roles by their .NET name, timestamps in .NET's "O" format.
        Execute(LegacyDdl);
        foreach (var (session, sequence, role, content) in new[]
                 {
                     ("s1", 0L, "System", "be brief"), ("s1", 1L, "User", "hi"), ("s1", 2L, "Assistant", "hello"), ("s2", 0L, "Tool", "42"),
                 })
        {
            Execute(
                """INSERT INTO "HistoryRecords" VALUES ($s, $n, $r, $c, '2026-11-29T11:00:00.0000000+01:00')""",
                ("$s", session),
                ("$n", sequence),
                ("$r", role),
                ("$c", content));
        }

        using (var store = await SqliteHistoryStore.OpenAsync(_path))
        {
            Assert.Equal(
                [(MessageRole.System, "be brief"), (MessageRole.User, "hi"), (MessageRole.Assistant, "hello")],
                await ReadAsync(store, "s1"));
            Assert.Equal([(MessageRole.Tool, "42")], await ReadAsync(store, "s2"));
            await foreach (var message in store.GetHistoryAsync("s2"))
            {
                Assert.Equal(new DateTimeOffset(2026, 11, 29, 10, 0, 0, TimeSpan.Zero), message.Timestamp);
            }

            Assert.False(HasTable("HistoryRecords"));
            Assert.Equal(1L, HistoryVersion());
            Assert.Equal("system,user,assistant,tool", string.Join(",", RolesInOrder()));
            await store.AppendAsync("s2", Message(MessageRole.User, "more"));
        }

        using var again = await SqliteHistoryStore.OpenAsync(_path);
        Assert.Equal([(MessageRole.Tool, "42"), (MessageRole.User, "more")], await ReadAsync(again, "s2"));
        Assert.Equal(5L, Scalar("SELECT COUNT(*) FROM history_records"));
    }

    private List<string> RolesInOrder()
    {
        var roles = new List<string>();
        using var connection = new SqliteConnection($"Data Source={_path};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT role FROM history_records ORDER BY session_id, sequence";
        using var reader = command.ExecuteReader();
        while (reader.Read())
        {
            roles.Add(reader.GetString(0));
        }

        return roles;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Legacy_Table_Beside_The_Current_One_Is_Appended_After_Its_Rows(bool emptyLegacy)
    {
        // A file with both tables: a 0.9 build opened a migrated file and made its table again, or the two engines
        // shared a file before they shared a layout. An empty legacy table is just dropped.
        using (await SqliteHistoryStore.OpenAsync(_path))
        {
        }

        Execute("INSERT INTO history_records VALUES ('s1', 0, 'user', 'first', '2026-11-29T10:00:00+00:00')");
        Execute(LegacyDdl);
        if (!emptyLegacy)
        {
            Execute("""INSERT INTO "HistoryRecords" VALUES ('s1', 0, 'Assistant', 'second', '2026-11-29T10:01:00+00:00')""");
        }

        using var store = await SqliteHistoryStore.OpenAsync(_path);
        List<(MessageRole, string)> expected = emptyLegacy
            ? [(MessageRole.User, "first")]
            : [(MessageRole.User, "first"), (MessageRole.Assistant, "second")];
        Assert.Equal(expected, await ReadAsync(store, "s1"));
        Assert.False(HasTable("HistoryRecords"));
    }

    [Fact]
    public async Task Roles_Are_Read_In_Any_Case_And_An_Unknown_One_Is_Refused_By_Name()
    {
        using (await SqliteHistoryStore.OpenAsync(_path))
        {
        }

        Execute("INSERT INTO history_records VALUES ('s1', 0, 'User', 'hi', '2026-11-29T10:00:00+00:00')");
        Execute("INSERT INTO history_records VALUES ('s2', 0, 'developer', 'x', '2026-11-29T10:00:00+00:00')");

        using var store = await SqliteHistoryStore.OpenAsync(_path);
        Assert.Equal([(MessageRole.User, "hi")], await ReadAsync(store, "s1"));
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => ReadAsync(store, "s2"));
        Assert.Equal("unknown role 'developer' in history store", refused.Message);
    }
}
