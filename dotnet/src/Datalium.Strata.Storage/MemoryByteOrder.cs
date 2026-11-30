namespace Datalium.Strata.Storage;

/// <summary>
/// Strings in the order of their UTF-8 bytes, which is Unicode code point order: what every memory store orders ids,
/// metadata keys and listings by (SQLite's <c>BINARY</c> collation, Redis's <c>ZRANGEBYLEX</c>, Postgres's
/// <c>COLLATE "C"</c>, Rust's <c>str</c>). <see cref="StringComparer.Ordinal"/> differs from it only between a surrogate
/// pair and a character from U+E000 to U+FFFF. The same order as the engine's in-memory store, which keeps its own.
/// </summary>
internal sealed class MemoryByteOrder : IComparer<string>
{
    public static MemoryByteOrder Instance { get; } = new();

    public int Compare(string? x, string? y)
    {
        if (x is null || y is null)
        {
            return x is null ? (y is null ? 0 : -1) : 1;
        }

        var length = Math.Min(x.Length, y.Length);
        for (var i = 0; i < length; i++)
        {
            if (x[i] != y[i])
            {
                return Rank(x[i]) - Rank(y[i]);
            }
        }

        return x.Length - y.Length;
    }

    /// <summary>A UTF-16 code unit moved so that surrogates sort after every other character, as their code points do.</summary>
    private static int Rank(char c) => c switch
    {
        >= '\uD800' and <= '\uDFFF' => c + 0x2000,
        >= '' => c - 0x800,
        _ => c,
    };
}
