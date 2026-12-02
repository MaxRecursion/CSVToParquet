using System.Security.Cryptography;
using Microsoft.Extensions.Options;

namespace CsvToParquet.Api;

/// <summary>
/// The column types last written for each CSV header, so the next upload with the same header can be converted with
/// them while it arrives (the native libraries' expected schema).
/// </summary>
/// <remarks>
/// A guess never changes the output: the libraries keep what they built only when inference over every value gives
/// the same types, and otherwise convert again with the inferred ones. A right guess makes the conversion finish within
/// moments of the last upload byte; a wrong one costs the work done while the upload arrived. Entries are keyed by the
/// header record's exact bytes and the delimiter, and the least recently used ones are dropped beyond
/// <see cref="ConversionOptions.SchemaCacheEntries"/>. The cache lives in memory, per process.
/// </remarks>
internal sealed class SchemaCache(IOptions<ConversionOptions> options)
{
    /// <summary>Headers longer than this are not remembered.</summary>
    public const int MaxHeaderBytes = 1024 * 1024;

    private readonly int _capacity = options.Value.SchemaCacheEntries;
    private readonly Dictionary<string, LinkedListNode<(string Key, NativeColumn[] Columns)>> _entries = new(StringComparer.Ordinal);
    private readonly LinkedList<(string Key, NativeColumn[] Columns)> _order = new();

    public bool Enabled => _capacity > 0;

    public IReadOnlyList<NativeColumn>? Get(string key)
    {
        lock (_entries)
        {
            if (!_entries.TryGetValue(key, out var node)) return null;
            _order.Remove(node);
            _order.AddFirst(node);
            return node.Value.Columns;
        }
    }

    public void Set(string key, IReadOnlyList<NativeColumn> columns)
    {
        if (!Enabled) return;
        lock (_entries)
        {
            if (_entries.Remove(key, out var old)) _order.Remove(old);
            _entries[key] = _order.AddFirst((key, columns.ToArray()));
            while (_entries.Count > _capacity)
            {
                _entries.Remove(_order.Last!.Value.Key);
                _order.RemoveLast();
            }
        }
    }

    /// <summary>The cache key of a CSV from its first bytes: the header record, as the libraries find it.</summary>
    /// <param name="prefix">The upload's first bytes.</param>
    /// <param name="complete">Whether that is the whole upload.</param>
    /// <param name="needMore">Set when the header may continue past <paramref name="prefix"/>.</param>
    /// <returns>The key, or null when there is none (yet).</returns>
    public static string? KeyOf(ReadOnlySpan<byte> prefix, char delimiter, bool complete, out bool needMore)
    {
        needMore = false;
        var data = prefix.StartsWith("\xEF\xBB\xBF"u8) ? prefix[3..] : prefix;
        var start = 0;
        while (start < data.Length) // blank lines before the header, which the parsers skip
        {
            if (data[start] == '\n') start++;
            else if (data[start] == '\r' && start + 1 < data.Length && data[start + 1] == '\n') start += 2;
            else break;
        }

        var odd = false;
        var end = -1;
        for (var i = start; i < data.Length && i - start <= MaxHeaderBytes; i++)
        {
            if (data[i] == '"') odd = !odd;
            else if (data[i] == '\n' && !odd)
            {
                end = i;
                break;
            }
        }

        if (end < 0)
        {
            if (data.Length - start > MaxHeaderBytes) return null;
            if (!complete)
            {
                needMore = true;
                return null;
            }

            end = data.Length;
        }

        var header = data[start..end];
        if (header.Length == 0) return null;
        Span<byte> hash = stackalloc byte[32];
        using var sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        sha.AppendData([(byte)delimiter]);
        sha.AppendData(header.EndsWith("\r"u8) ? header[..^1] : header);
        sha.GetHashAndReset(hash);
        return Convert.ToHexStringLower(hash);
    }
}
