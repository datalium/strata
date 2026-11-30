using System.Globalization;
using System.Runtime.CompilerServices;
using Datalium.Strata.Memory;
using Microsoft.Data.Sqlite;

namespace Datalium.Strata.Storage.Sqlite;

/// <summary>
/// The "embedded" tier from design/03-Architecture.md's memory blueprint: one <c>history_records</c> row per
/// message, ordered by a per-session <c>sequence</c>, with the role by its wire name (<c>"user"</c>) and an
/// RFC 3339 timestamp (<c>schema/README.md</c>, "SQLite history log"). It is the table <c>strata-memory</c>'s
/// <c>SqliteHistoryStore</c> makes, so either engine reads a file the other wrote, and a file may be shared with
/// the SQLite checkpoint store.
///
/// Opening a file brings its <c>history</c> component up to date in one immediate transaction
/// (<c>design/34-Storage-Hardening.md</c>, "Migrations"): it records version 1 in <c>strata_schema_version</c>,
/// refuses a file newer than this build, and folds in the table a .NET build before <c>1.0.0-rc.1</c> wrote
/// (<c>"HistoryRecords"</c>, roles <c>"User"</c>): its rows are copied, each session's after any it already has,
/// with the role lowercased, and the old table is dropped. A SQLite store always migrates.
///
/// The store keeps one connection for its life, and runs its calls on it one at a time.
/// </summary>
public sealed class SqliteHistoryStore : IHistoryStore, IDisposable
{
    /// <summary>
    /// The SQLite <c>history_records</c> table. Identical to <c>strata-memory</c>'s <c>SQLITE_HISTORY_DDL</c>; pinned
    /// by <c>schema/fixtures/history-log/sqlite-columns.json</c>.
    /// </summary>
    internal const string HistoryLogDdl = """
        CREATE TABLE IF NOT EXISTS history_records (
            session_id TEXT NOT NULL,
            sequence   INTEGER NOT NULL,
            role       TEXT NOT NULL,
            content    TEXT NOT NULL,
            timestamp  TEXT NOT NULL,
            PRIMARY KEY (session_id, sequence)
        )
        """;

    /// <summary>The table a .NET SQLite history store wrote before <c>1.0.0-rc.1</c>, through EF Core.</summary>
    internal const string LegacyTable = "HistoryRecords";

    /// <summary>
    /// Copies the legacy table's rows into <c>history_records</c>, each session's after any rows it already has there
    /// and in their order, with the role lowercased. Identical to <c>strata-memory</c>'s <c>LEGACY_HISTORY_COPY</c>.
    /// </summary>
    internal const string LegacyHistoryCopy = """
        INSERT INTO history_records (session_id, sequence, role, content, timestamp)
        SELECT l."SessionId",
               l."Sequence" + COALESCE(
                   (SELECT MAX(h.sequence) + 1 FROM history_records h WHERE h.session_id = l."SessionId"), 0),
               lower(l."Role"), l."Content", l."Timestamp"
        FROM "HistoryRecords" l
        """;

    private readonly SqliteConnection _connection;
    private readonly SemaphoreSlim _gate = new(1, 1);

    /// <summary>A store over <paramref name="connection"/>, opened, which it owns from here on; migrated before this returns.</summary>
    private SqliteHistoryStore(SqliteConnection connection)
    {
        try
        {
            Migrate(connection);
        }
        catch
        {
            connection.Dispose();
            throw;
        }

        _connection = connection;
    }

    /// <summary>
    /// Opens the SQLite database <paramref name="dataSource"/> and brings its history table up to date: creates it in
    /// a new file, migrates an older one (a .NET file from before <c>1.0.0-rc.1</c> included), and refuses one newer
    /// than this build. The store keeps the connection until it is disposed.
    /// </summary>
    /// <param name="dataSource">
    /// A file path, <c>:memory:</c> (a database that lives as long as the store), or a Microsoft.Data.Sqlite
    /// connection string (one that names <c>Data Source</c> or <c>Filename</c>). A path is opened without connection
    /// pooling, so disposing the store releases the file.
    /// </param>
    /// <param name="options">The SQLite stores' options, none of which applies to a history store yet.</param>
    /// <param name="cancellationToken">Cancels opening the file.</param>
    /// <exception cref="InvalidOperationException">The file is newer than this build.</exception>
    public static async Task<SqliteHistoryStore> OpenAsync(
        string dataSource, SqliteStoreOptions? options = null, CancellationToken cancellationToken = default)
    {
        var connection = await SqliteFiles.OpenAsync(dataSource, cancellationToken).ConfigureAwait(false);
        return new SqliteHistoryStore(connection);
    }

    /// <summary>A store over a database in memory that lives as long as the store: for tests and development.</summary>
    /// <param name="options">The SQLite stores' options, none of which applies to a history store yet.</param>
    public static SqliteHistoryStore CreateInMemory(SqliteStoreOptions? options = null) =>
        new(SqliteFiles.Open(":memory:"));

    /// <summary>
    /// Brings the history component up to date in one immediate transaction, so concurrent first opens can't
    /// interleave: reads its version (no row: 0), refuses a file newer than this build, at 0 creates
    /// <c>history_records</c> (version 1, the baseline), then folds in a legacy <c>"HistoryRecords"</c> table if the
    /// file has one, whatever its version (a .NET build from before <c>1.0.0-rc.1</c> that opened it since would have
    /// made one again), and drops it. A no-op on a current file.
    /// </summary>
    private static void Migrate(SqliteConnection connection)
    {
        // Microsoft.Data.Sqlite begins a non-deferred transaction with BEGIN IMMEDIATE.
        using var transaction = connection.BeginTransaction();
        Execute(connection, transaction, StoreSchemaVersions.SqliteDdl);
        long found;
        using (var read = Command(connection, transaction, "SELECT version FROM strata_schema_version WHERE component = $component"))
        {
            read.Parameters.AddWithValue("$component", StoreSchemaVersions.History);
            found = read.ExecuteScalar() is long version ? version : 0;
        }

        var known = StoreSchemaVersions.HistoryVersion;
        if (found > known)
        {
            throw new InvalidOperationException(StoreSchemaVersions.Newer(StoreSchemaVersions.History, found, known));
        }

        if (found < known)
        {
            Execute(connection, transaction, HistoryLogDdl);
        }

        using (var legacy = Command(connection, transaction, "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = $table"))
        {
            legacy.Parameters.AddWithValue("$table", LegacyTable);
            if ((long)legacy.ExecuteScalar()! > 0)
            {
                Execute(connection, transaction, LegacyHistoryCopy);
                Execute(connection, transaction, """DROP TABLE "HistoryRecords" """);
            }
        }

        if (found < known)
        {
            using var record = Command(
                connection,
                transaction,
                "INSERT INTO strata_schema_version (component, version) VALUES ($component, $version) " +
                "ON CONFLICT (component) DO UPDATE SET version = excluded.version");
            record.Parameters.AddWithValue("$component", StoreSchemaVersions.History);
            record.Parameters.AddWithValue("$version", known);
            record.ExecuteNonQuery();
        }

        transaction.Commit();
    }

    private static SqliteCommand Command(SqliteConnection connection, SqliteTransaction transaction, string sql)
    {
        var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = sql;
        return command;
    }

    private static void Execute(SqliteConnection connection, SqliteTransaction transaction, string sql)
    {
        using var command = Command(connection, transaction, sql);
        command.ExecuteNonQuery();
    }

    public async ValueTask AppendAsync(string sessionId, ChatMessage message, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sessionId);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await using var insert = _connection.CreateCommand();
            insert.CommandText = """
                INSERT INTO history_records (session_id, sequence, role, content, timestamp)
                VALUES (
                    $session_id,
                    (SELECT COALESCE(MAX(sequence), -1) + 1 FROM history_records WHERE session_id = $session_id),
                    $role, $content, $timestamp)
                """;
            insert.Parameters.AddWithValue("$session_id", sessionId);
            insert.Parameters.AddWithValue("$role", HistoryRoles.ToWire(message.Role));
            insert.Parameters.AddWithValue("$content", message.Content.ToString());
            insert.Parameters.AddWithValue(
                "$timestamp", message.Timestamp.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
            await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async IAsyncEnumerable<ChatMessage> GetHistoryAsync(
        string sessionId,
        int limit = 50,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (limit <= 0)
        {
            yield break;
        }

        var rows = new List<(string Role, string Content, string Timestamp)>();
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = """
                SELECT role, content, timestamp FROM history_records
                WHERE session_id = $session_id ORDER BY sequence DESC LIMIT $limit
                """;
            command.Parameters.AddWithValue("$session_id", sessionId);
            command.Parameters.AddWithValue("$limit", (long)limit);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                rows.Add((reader.GetString(0), reader.GetString(1), reader.GetString(2)));
            }
        }
        finally
        {
            _gate.Release();
        }

        // Queried DESC (to LIMIT to the most recent rows); callers want chronological order back.
        rows.Reverse();
        foreach (var (role, content, timestamp) in rows)
        {
            yield return new ChatMessage(
                HistoryRoles.Parse(role),
                content.AsMemory(),
                DateTimeOffset.Parse(timestamp, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
        }
    }

    public void Dispose()
    {
        _connection.Dispose();
        _gate.Dispose();
    }
}
