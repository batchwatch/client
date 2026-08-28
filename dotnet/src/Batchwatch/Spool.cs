using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;

namespace Batchwatch;

/// <summary>
/// On-disk spool for measurements that could not be delivered.
/// </summary>
/// <remarks>
/// <para>
/// A measurement is worth the most precisely when the network is
/// misbehaving, so that is the worst possible moment to drop one.
/// Undeliverable <em>completed</em> measurements are appended to a JSONL
/// file and replayed later through <c>POST /v1/calls/complete</c>.
/// </para>
/// <para>
/// One JSON object per line, in exactly the shape <c>/v1/calls/complete</c>
/// accepts. The same format as the Python and TypeScript clients use, so a
/// file written by one can be flushed by another. Lines are kept as raw
/// text: we never need to look inside a spooled record, only to hand it
/// back to the server unchanged.
/// </para>
/// <para>
/// Replay requires an API key - <c>/v1/calls/complete</c> takes the
/// caller's own timestamps and is closed to anonymous callers for that
/// reason. A client without a token therefore does not spool at all: a file
/// nobody can ever send is just a disk leak.
/// </para>
/// </remarks>
public sealed class Spool
{
    /// <summary>The server's cap on one POST /v1/calls/complete.</summary>
    public const int MaxBatch = 500;

    /// <summary>Default cap on the spool file: 5 MB.</summary>
    public const long DefaultMaxBytes = 5L * 1024 * 1024;

    // Measurements are completed from background tasks, and "find the end of
    // the file, write" is not atomic. Without the lock two concurrent
    // completions lose one of them - seen in the Python client, where three
    // concurrent writes produced two lines.
    private readonly object _lock = new();

    /// <summary>Path to the spool file.</summary>
    public string Path { get; }

    /// <summary>Path to the in-flight file used while flushing.</summary>
    public string Pending { get; }

    /// <summary>Cap on the spool file size in bytes.</summary>
    public long MaxBytes { get; }

    /// <summary>Called on every swallowed error. Wire it to your logger at debug level.</summary>
    public Action<Exception> OnError { get; set; } = _ => { };

    /// <summary>Create a spool backed by <paramref name="path"/>.</summary>
    public Spool(string path, long maxBytes = DefaultMaxBytes)
    {
        Path = path;
        Pending = path + ".pending";
        MaxBytes = maxBytes;
    }

    /// <summary>
    /// Store one completed measurement. Returns true if it was stored.
    /// Never throws: failing to spool must not be worse than the network
    /// failure that caused the spooling.
    /// </summary>
    public bool Append(IReadOnlyDictionary<string, object?> record)
    {
        try
        {
            lock (_lock)
            {
                var file = new FileInfo(Path);
                if (file.Exists && file.Length >= MaxBytes)
                {
                    return false;
                }

                var dir = System.IO.Path.GetDirectoryName(Path);
                if (!string.IsNullOrEmpty(dir) && !Directory.Exists(dir))
                {
                    Directory.CreateDirectory(dir);
                }

                var line = JsonSerializer.Serialize(record, JsonOpts.Default);
                using var s = new FileStream(Path, FileMode.OpenOrCreate,
                                             FileAccess.ReadWrite, FileShare.Read);
                var prefix = string.Empty;
                if (s.Length > 0)
                {
                    // If the file ends mid-line after a crash, the next
                    // measurement must not be glued onto it - otherwise we
                    // lose not just the half line but the whole one too.
                    s.Seek(-1, SeekOrigin.End);
                    if (s.ReadByte() != '\n')
                    {
                        prefix = "\n";
                    }
                }
                s.Seek(0, SeekOrigin.End);
                var bytes = Encoding.UTF8.GetBytes(prefix + line + "\n");
                // ONE write: if it is split, another writer can slip in
                // between the two halves.
                s.Write(bytes, 0, bytes.Length);
                return true;
            }
        }
        catch (Exception e)
        {
            OnError(e);
            return false;
        }
    }

    /// <summary>
    /// Move everything spooled into the pending file and return the raw
    /// JSON lines. An empty list means there is nothing to send - including
    /// when the spool could not be read at all.
    /// </summary>
    public IReadOnlyList<string> Take()
    {
        try
        {
            lock (_lock)
            {
                var lines = new List<string>();
                lines.AddRange(ReadLines(Pending));
                lines.AddRange(ReadLines(Path));
                if (lines.Count == 0)
                {
                    return Array.Empty<string>();
                }

                // The order is deliberate: write pending BEFORE the source is
                // removed. A crash in between must produce duplicates, not
                // loss - a duplicate can be seen and filtered out, a lost
                // measurement does not exist.
                WriteLines(Pending, lines);
                if (File.Exists(Path))
                {
                    File.Delete(Path);
                }
                return lines;
            }
        }
        catch (Exception e)
        {
            OnError(e);
            return Array.Empty<string>();
        }
    }

    /// <summary>Put records back after a partial or failed flush.</summary>
    public void Keep(IReadOnlyList<string> remaining)
    {
        try
        {
            lock (_lock)
            {
                if (remaining.Count > 0)
                {
                    WriteLines(Pending, remaining);
                }
                else if (File.Exists(Pending))
                {
                    File.Delete(Pending);
                }
            }
        }
        catch (Exception e)
        {
            OnError(e);
        }
    }

    /// <summary>Number of records waiting on disk. Best effort, never throws.</summary>
    public int Size()
    {
        try
        {
            lock (_lock)
            {
                return ReadLines(Pending).Count + ReadLines(Path).Count;
            }
        }
        catch (Exception e)
        {
            OnError(e);
            return 0;
        }
    }

    private static List<string> ReadLines(string path)
    {
        var result = new List<string>();
        if (!File.Exists(path))
        {
            return result;
        }

        foreach (var line in File.ReadAllLines(path, Encoding.UTF8))
        {
            if (string.IsNullOrWhiteSpace(line))
            {
                continue;
            }
            if (!IsValidJson(line))
            {
                // A half-written line after a crash. Skip it rather than
                // losing the rest of the file.
                continue;
            }
            result.Add(line);
        }
        return result;
    }

    private static bool IsValidJson(string line)
    {
        try
        {
            using var d = JsonDocument.Parse(line);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static void WriteLines(string path, IReadOnlyList<string> lines)
    {
        var sb = new StringBuilder();
        foreach (var l in lines)
        {
            sb.Append(l).Append('\n');
        }
        File.WriteAllText(path, sb.ToString(), new UTF8Encoding(false));
    }
}

internal static class JsonOpts
{
    /// <summary>
    /// Null MUST stay in the JSON. That is the whole point of output_tokens:
    /// absence is an answer, and the server treats "do not know" differently
    /// from zero.
    /// </summary>
    public static readonly JsonSerializerOptions Default = new()
    {
        DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.Never,
        WriteIndented = false,
    };

    public static string Iso(DateTimeOffset t) =>
        t.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}
