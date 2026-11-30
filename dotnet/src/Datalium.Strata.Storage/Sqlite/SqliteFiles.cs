using Microsoft.Data.Sqlite;

namespace Datalium.Strata.Storage.Sqlite;

/// <summary>How the SQLite stores open what they are given: a path, <c>:memory:</c> or a connection string.</summary>
internal static class SqliteFiles
{
    /// <summary>
    /// <paramref name="dataSource"/> as a connection string: as it is when it is one, else a file (or
    /// <c>:memory:</c>) opened without pooling, so disposing the store closes the file.
    /// </summary>
    public static string ConnectionString(string dataSource)
    {
        if (dataSource.Contains("data source=", StringComparison.OrdinalIgnoreCase)
            || dataSource.Contains("datasource=", StringComparison.OrdinalIgnoreCase)
            || dataSource.Contains("filename=", StringComparison.OrdinalIgnoreCase))
        {
            return dataSource;
        }

        return new SqliteConnectionStringBuilder { DataSource = dataSource, Pooling = false }.ToString();
    }

    /// <summary>A connection to <paramref name="dataSource"/>, opened.</summary>
    public static SqliteConnection Open(string dataSource)
    {
        ArgumentException.ThrowIfNullOrEmpty(dataSource);
        var connection = new SqliteConnection(ConnectionString(dataSource));
        try
        {
            connection.Open();
            return connection;
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    /// <summary>A connection to <paramref name="dataSource"/>, opened.</summary>
    public static async Task<SqliteConnection> OpenAsync(string dataSource, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(dataSource);
        var connection = new SqliteConnection(ConnectionString(dataSource));
        try
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }
}
