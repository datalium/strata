using System.Globalization;
using Npgsql;

namespace Datalium.Strata.Storage.Postgres;

/// <summary>
/// Connection-string handling for the Postgres stores. They accept a native Npgsql connection string
/// (<c>Host=localhost;Username=strata;…</c>) or the <c>postgres://user:password@host:port/database</c>
/// URL the Rust adapters take, so one <c>STRATA_TEST_POSTGRES_URL</c> works for both runtimes.
/// </summary>
public static class PostgresConnection
{
    /// <summary>
    /// Returns <paramref name="urlOrConnectionString"/> as an Npgsql connection string, converting a
    /// <c>postgres://</c> or <c>postgresql://</c> URL and passing anything else through untouched. The TLS query
    /// parameters the Rust stores take are honoured (<c>design/34-Storage-Hardening.md</c>, "TLS"):
    /// <c>sslmode</c> (<c>disable</c>, <c>prefer</c>, <c>require</c>, <c>verify-ca</c> or <c>verify-full</c>, as
    /// Npgsql's <see cref="SslMode"/>), <c>sslrootcert</c> (<c>Root Certificate</c>), and <c>sslcert</c> and
    /// <c>sslkey</c> (<c>SSL Certificate</c>, <c>SSL Key</c>), which go together. Other query parameters are
    /// rejected rather than silently ignored.
    /// </summary>
    public static string ToConnectionString(string urlOrConnectionString)
    {
        if (!urlOrConnectionString.StartsWith("postgres://", StringComparison.OrdinalIgnoreCase)
            && !urlOrConnectionString.StartsWith("postgresql://", StringComparison.OrdinalIgnoreCase))
        {
            return urlOrConnectionString;
        }

        var uri = new Uri(urlOrConnectionString);
        var builder = new NpgsqlConnectionStringBuilder
        {
            Host = uri.Host,
            Timeout = 5,
        };
        if (!uri.IsDefaultPort)
        {
            builder.Port = uri.Port;
        }

        if (!string.IsNullOrEmpty(uri.UserInfo))
        {
            var separator = uri.UserInfo.IndexOf(':');
            builder.Username = Uri.UnescapeDataString(separator < 0 ? uri.UserInfo : uri.UserInfo[..separator]);
            if (separator >= 0)
            {
                builder.Password = Uri.UnescapeDataString(uri.UserInfo[(separator + 1)..]);
            }
        }

        var database = uri.AbsolutePath.Trim('/');
        if (database.Length > 0)
        {
            builder.Database = Uri.UnescapeDataString(database);
        }

        foreach (var pair in uri.Query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            var parts = pair.Split('=', 2);
            var name = Uri.UnescapeDataString(parts[0]);
            var value = parts.Length > 1 ? Uri.UnescapeDataString(parts[1]) : string.Empty;
            switch (name.ToLowerInvariant())
            {
                case "sslmode":
                    builder.SslMode = ToSslMode(value, nameof(urlOrConnectionString));
                    break;
                case "sslrootcert":
                    builder.RootCertificate = value;
                    break;
                case "sslcert":
                    builder.SslCertificate = value;
                    break;
                case "sslkey":
                    builder.SslKey = value;
                    break;
                default:
                    throw new ArgumentException(
                        $"Unsupported query parameter '{name}' in the postgres URL; use an Npgsql connection string instead.",
                        nameof(urlOrConnectionString));
            }
        }

        if (string.IsNullOrEmpty(builder.SslCertificate) != string.IsNullOrEmpty(builder.SslKey))
        {
            throw new ArgumentException(
                "The postgres URL gives one of sslcert and sslkey: a client certificate needs both.",
                nameof(urlOrConnectionString));
        }

        return builder.ConnectionString;
    }

    /// <summary>
    /// The <see cref="SslMode"/> a URL's <c>sslmode</c> names: the values the Rust stores take, in any case.
    /// <c>allow</c> isn't one of them (the Rust driver can't try a plain connection first); an Npgsql connection
    /// string still takes it.
    /// </summary>
    private static SslMode ToSslMode(string value, string parameter) => value.Trim().ToLowerInvariant() switch
    {
        "disable" => SslMode.Disable,
        "prefer" => SslMode.Prefer,
        "require" => SslMode.Require,
        "verify-ca" => SslMode.VerifyCA,
        "verify-full" => SslMode.VerifyFull,
        _ => throw new ArgumentException(
            $"The postgres URL's sslmode '{value}' isn't one the stores take: use disable, prefer, require, verify-ca or verify-full.",
            parameter),
    };

    internal static NpgsqlDataSource CreateDataSource(string urlOrConnectionString) =>
        NpgsqlDataSource.Create(ToConnectionString(urlOrConnectionString));
}
