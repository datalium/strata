using System.Net;
using System.Text.Json.Nodes;
using Datalium.Strata.Interruption;
using Datalium.Strata.Storage.Postgres;
using Datalium.Strata.Storage.Redis;
using Npgsql;
using StackExchange.Redis;

namespace Datalium.Strata.Tests.Backends;

/// <summary>
/// TLS from a URL (<c>design/34-Storage-Hardening.md</c>, "TLS"): the <c>postgres://</c> URL's
/// <c>sslmode</c>, <c>sslrootcert</c>, <c>sslcert</c> and <c>sslkey</c>, and <c>rediss://</c>, mean what they mean
/// to the Rust stores (<c>rust/strata-memory/tests/tls_stores.rs</c>). The live tests run against
/// <c>docker-compose.yml</c>'s <c>postgres-tls</c> and <c>redis-tls</c>, which take only TLS, with the certificates
/// <c>.github/scripts/tls-certs.sh</c> writes. The test CA is in no machine's store, so a connection that verifies
/// without it fails.
/// </summary>
public sealed class TlsTests
{
    [Fact]
    public void PostgresUrlTlsParametersBecomeNpgsqlSettings()
    {
        var builder = new NpgsqlConnectionStringBuilder(PostgresConnection.ToConnectionString(
            "postgres://ann@db.example/orders?sslmode=verify-full&sslrootcert=%2Fetc%2Fstrata%2Fca.pem&sslcert=client.pem&sslkey=client.key"));
        Assert.Equal(SslMode.VerifyFull, builder.SslMode);
        Assert.Equal("/etc/strata/ca.pem", builder.RootCertificate);
        Assert.Equal("client.pem", builder.SslCertificate);
        Assert.Equal("client.key", builder.SslKey);

        foreach (var (name, mode) in new[]
        {
            ("disable", SslMode.Disable), ("prefer", SslMode.Prefer), ("require", SslMode.Require),
            ("verify-ca", SslMode.VerifyCA), ("VERIFY-FULL", SslMode.VerifyFull),
        })
        {
            var parsed = new NpgsqlConnectionStringBuilder(PostgresConnection.ToConnectionString($"postgres://db/d?sslmode={name}"));
            Assert.Equal(mode, parsed.SslMode);
        }

        // The values the Rust stores refuse, .NET refuses too.
        var allow = Assert.Throws<ArgumentException>(() => PostgresConnection.ToConnectionString("postgres://db/d?sslmode=allow"));
        Assert.Contains("sslmode 'allow'", allow.Message, StringComparison.Ordinal);
        Assert.Throws<ArgumentException>(() => PostgresConnection.ToConnectionString("postgres://db/d?sslmode=verifyfull"));
        var half = Assert.Throws<ArgumentException>(() => PostgresConnection.ToConnectionString("postgres://db/d?sslcert=c.pem"));
        Assert.Contains("needs both", half.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ARedissUrlTurnsTlsOn()
    {
        var options = RedisConnection.ToConfigurationOptions("rediss://ann:p%40ss@cache.example:6380/2");
        var endPoint = Assert.IsType<DnsEndPoint>(options.EndPoints.Single());
        Assert.Equal(("cache.example", 6380), (endPoint.Host, endPoint.Port));
        Assert.True(options.Ssl);
        Assert.Equal("cache.example", options.SslHost);
        Assert.Equal("ann", options.User);
        Assert.Equal("p@ss", options.Password);
        Assert.Equal(2, options.DefaultDatabase);

        var defaults = RedisConnection.ToConfigurationOptions("REDISS://cache.example");
        Assert.Equal(6379, Assert.IsType<DnsEndPoint>(defaults.EndPoints.Single()).Port);
        Assert.True(defaults.Ssl);

        Assert.False(RedisConnection.ToConfigurationOptions("redis://cache.example").Ssl);
        Assert.Throws<ArgumentException>(() => RedisConnection.ToConfigurationOptions("rediss://cache.example#other"));
    }

    [PostgresTlsFact]
    public async Task PostgresUrlTlsParametersReachTheServerAsInRust()
    {
        var url = TestBackends.Url(TestBackends.PostgresTlsVar);
        string With(string parameters) => $"{url}{(url.Contains('?', StringComparison.Ordinal) ? '&' : '?')}{parameters}";
        string File(string name) => Uri.EscapeDataString(TestBackends.TlsFile(name));

        // verify-full against the test CA.
        Assert.True(await EncryptedAsync(With($"sslmode=verify-full&sslrootcert={File("ca.crt")}")));
        // require checks nothing, even with a root certificate that didn't sign the server's: as in Rust (and
        // Npgsql; libpq would check the chain).
        Assert.True(await EncryptedAsync(With($"sslmode=require&sslrootcert={File("other-ca.crt")}")));
        // No sslmode is prefer: the server takes only TLS, so it is TLS, checked against nothing.
        Assert.True(await EncryptedAsync(url));
        // verify-full refuses a CA that didn't sign the server's certificate.
        await Assert.ThrowsAnyAsync<Exception>(() => EncryptedAsync(With($"sslmode=verify-full&sslrootcert={File("other-ca.crt")}")));

        // A client certificate logs strata_cert in, as in Rust.
        var certificateUser = new NpgsqlConnectionStringBuilder(PostgresConnection.ToConnectionString(url));
        var asCertificateUser = $"postgres://strata_cert@{certificateUser.Host}:{certificateUser.Port}/{certificateUser.Database}"
            + $"?sslmode=verify-full&sslrootcert={File("ca.crt")}&sslcert={File("client.crt")}&sslkey={File("client.key")}";
        Assert.True(await EncryptedAsync(asCertificateUser));
    }

    private static async Task<bool> EncryptedAsync(string url)
    {
        await using var dataSource = PostgresConnection.CreateDataSource(url);
        await using var command = dataSource.CreateCommand("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()");
        return (bool)(await command.ExecuteScalarAsync())!;
    }

    [RedisTlsFact]
    public async Task ARedissUrlConnectsOverTlsAsInRust()
    {
        var url = TestBackends.Url(TestBackends.RedisTlsVar);
        var prefix = $"strata_test_{Environment.ProcessId}_{Guid.NewGuid():N}_tls";

        // rediss:// with the test CA trusted: a store round-trips over it.
        var trusted = RedisConnection.ToConfigurationOptions(url);
        trusted.TrustIssuer(TestBackends.TlsFile("ca.crt"));
        await using (var redis = await Connect(trusted))
        {
            var store = new RedisCheckpointStore(redis.GetDatabase(), new RedisStoreOptions { Prefix = prefix });
            store.Save(new Checkpoint
            {
                SchemaVersion = "1.0.0",
                ThreadId = "tls-thread",
                Status = CheckpointStatus.Interrupted,
                SuspendedNode = "Approve",
                FrozenState = new JsonObject { ["step"] = 1 },
                CreatedAt = "2026-11-30T10:00:00Z",
            });
            Assert.Equal(1, (int)store.Load("tls-thread")!.FrozenState!["step"]!);
            var server = redis.GetServer(redis.GetEndPoints()[0]);
            await redis.GetDatabase().KeyDeleteAsync(server.Keys(pattern: $"{prefix}:*").ToArray());
        }

        // #insecure encrypts and checks nothing, as in Rust.
        await using (var insecure = await Connect(RedisConnection.ToConfigurationOptions($"{url}#insecure")))
        {
            await insecure.GetDatabase().PingAsync();
        }

        // Without the CA, rediss:// verifies against the machine's roots, which lack the test CA.
        await Assert.ThrowsAsync<RedisConnectionException>(() => Connect(RedisConnection.ToConfigurationOptions(url)));
    }

    private static async Task<ConnectionMultiplexer> Connect(ConfigurationOptions options)
    {
        options.ConnectTimeout = 5_000;
        options.AbortOnConnectFail = true;
        return await ConnectionMultiplexer.ConnectAsync(options);
    }
}
