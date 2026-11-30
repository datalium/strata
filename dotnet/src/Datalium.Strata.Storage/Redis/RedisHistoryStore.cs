using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;
using Datalium.Strata.Memory;
using StackExchange.Redis;

namespace Datalium.Strata.Storage.Redis;

/// <summary>
/// Redis <see cref="IHistoryStore"/> adapter. Each session is one Redis <c>LIST</c> at
/// <c>{prefix}:history:{session_id}</c>; <see cref="AppendAsync"/> <c>RPUSH</c>es one JSON
/// <c>{"role","content","timestamp"}</c> element and <see cref="GetHistoryAsync"/> is
/// <c>LRANGE key -limit -1</c> -- the "latest N, oldest first" the interface asks for, with no sort. A
/// message's sequence is its position in the list, so it is not stored. Same keys and JSON as
/// <c>strata-memory</c>'s <c>RedisHistoryStore</c>, so either runtime reads what the other wrote.
///
/// A read is repeated after a transient failure (<c>design/34-Storage-Hardening.md</c>); an append only when
/// it never reached the server, since the store can't tell a message that was written from one that wasn't.
///
/// Not built: expiry/eviction (a list grows until you delete it), Redis Cluster/Sentinel, and TLS beyond a
/// <c>rediss://</c> URL and what StackExchange.Redis offers through your own <see cref="IDatabase"/>.
/// </summary>
public sealed class RedisHistoryStore : IHistoryStore, IDisposable
{
    private readonly IDatabase _database;
    private readonly string _prefix;
    private readonly StoreRetrier _retry;
    private readonly ConnectionMultiplexer? _ownedConnection;

    /// <param name="database">An existing database handle, e.g. from your application's shared multiplexer.</param>
    /// <param name="prefix">Key namespace; keys are <c>{prefix}:history:…</c>.</param>
    [Obsolete("Use the constructor that takes RedisStoreOptions: new RedisStoreOptions { Prefix = prefix } (design/52, AR-ST-14). Removed at 2.0.")]
    public RedisHistoryStore(IDatabase database, string prefix)
        : this(database, new RedisStoreOptions { Prefix = prefix })
    {
    }

    /// <summary>
    /// A store over <paramref name="database"/> with <paramref name="options"/>' prefix and retries (the defaults, and
    /// the prefix <see cref="RedisConnection.DefaultPrefix"/>, when not given).
    /// </summary>
    public RedisHistoryStore(IDatabase database, RedisStoreOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(database);
        options ??= new RedisStoreOptions();
        _database = database;
        _prefix = options.Prefix;
        _retry = new StoreRetrier(options.Retry, options.TimeProvider, "redis", RedisFaults.IsTransient);
    }

    private RedisHistoryStore(ConnectionMultiplexer connection, RedisStoreOptions options)
        : this(connection.GetDatabase(), options)
    {
        _ownedConnection = connection;
    }

    /// <summary>Connects to <paramref name="url"/> (see <see cref="RedisConnection.Connect"/>) and owns the connection.</summary>
    [Obsolete("Use ConnectAsync(url, new RedisStoreOptions { Prefix = prefix }, cancellationToken): Connect blocks a thread on the network (design/52, AR-ST-14). Removed at 2.0.")]
    public static RedisHistoryStore Connect(string url, string prefix = RedisConnection.DefaultPrefix) =>
        new(RedisConnection.Connect(url), new RedisStoreOptions { Prefix = prefix });

    /// <summary><see cref="ConnectAsync(string, RedisStoreOptions?, CancellationToken)"/> without a cancellation token.</summary>
    public static Task<RedisHistoryStore> ConnectAsync(string url, RedisStoreOptions? options) =>
        ConnectAsync(url, options, CancellationToken.None);

    /// <summary>
    /// Connects to <paramref name="url"/> (see <see cref="RedisConnection.Connect"/>), with <paramref name="options"/>
    /// (the defaults when not given), and owns the connection. Fails after 5 s rather than hanging on an unreachable
    /// server.
    /// </summary>
    public static async Task<RedisHistoryStore> ConnectAsync(
        string url, RedisStoreOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(url);
        cancellationToken.ThrowIfCancellationRequested();
        return new(await RedisConnection.ConnectAsync(url).ConfigureAwait(false), options ?? new RedisStoreOptions());
    }

    private RedisKey Key(string sessionId) => $"{_prefix}:history:{sessionId}";

    public async ValueTask AppendAsync(string sessionId, ChatMessage message, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var json = new JsonObject
        {
            ["role"] = HistoryRoles.ToWire(message.Role),
            ["content"] = message.Content.ToString(),
            ["timestamp"] = message.Timestamp.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
        }.ToJsonString();

        await _retry.RunAsync(
                "append",
                (_, _) => new ValueTask<long>(_database.ListRightPushAsync(Key(sessionId), json)),
                cancellationToken,
                unless: failure => !RedisFaults.NeverSent(failure))
            .ConfigureAwait(false);
    }

    public async IAsyncEnumerable<ChatMessage> GetHistoryAsync(
        string sessionId,
        int limit = 50,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        // `LRANGE key -0 -1` would be the whole list, not nothing.
        if (limit <= 0)
        {
            yield break;
        }

        cancellationToken.ThrowIfCancellationRequested();
        var elements = await _retry.RunAsync(
                "load", (_, _) => new ValueTask<RedisValue[]>(_database.ListRangeAsync(Key(sessionId), -limit, -1)), cancellationToken)
            .ConfigureAwait(false);
        foreach (var element in elements)
        {
            var json = JsonNode.Parse((string)element!)!;
            yield return new ChatMessage(
                HistoryRoles.Parse(json["role"]!.GetValue<string>()),
                json["content"]!.GetValue<string>().AsMemory(),
                DateTimeOffset.Parse(
                    json["timestamp"]!.GetValue<string>(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
        }
    }

    public void Dispose() => _ownedConnection?.Dispose();
}
