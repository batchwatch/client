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

    // Maalingerne afsluttes fra baggrundsopgaver, og "find enden af filen,
    // skriv" er ikke atomart. Uden laasen taber to samtidige afslutninger
    // den ene - set i Python-klienten, hvor tre samtidige gav to linjer.
    private readonly object _laas = new();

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
            lock (_laas)
            {
                var fil = new FileInfo(Path);
                if (fil.Exists && fil.Length >= MaxBytes)
                {
                    return false;
                }

                var mappe = System.IO.Path.GetDirectoryName(Path);
                if (!string.IsNullOrEmpty(mappe) && !Directory.Exists(mappe))
                {
                    Directory.CreateDirectory(mappe);
                }

                var linje = JsonSerializer.Serialize(record, JsonOpts.Default);
                using var s = new FileStream(Path, FileMode.OpenOrCreate,
                                             FileAccess.ReadWrite, FileShare.Read);
                var foran = string.Empty;
                if (s.Length > 0)
                {
                    // Slutter filen midt i en linje efter et nedbrud, maa
                    // den naeste maaling ikke limes fast paa den - saa
                    // taber vi ikke bare den halve linje, men ogsaa den
                    // hele.
                    s.Seek(-1, SeekOrigin.End);
                    if (s.ReadByte() != '\n')
                    {
                        foran = "\n";
                    }
                }
                s.Seek(0, SeekOrigin.End);
                var bytes = Encoding.UTF8.GetBytes(foran + linje + "\n");
                // EEN skrivning: deles den op, kan en anden skriver komme
                // imellem de to halvdele.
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
            lock (_laas)
            {
                var linjer = new List<string>();
                linjer.AddRange(Laes(Pending));
                linjer.AddRange(Laes(Path));
                if (linjer.Count == 0)
                {
                    return Array.Empty<string>();
                }

                // Raekkefoelgen er med vilje: skriv pending FOER kilden
                // fjernes. Et nedbrud midt imellem skal give dubletter,
                // ikke tab - en dublet kan ses og filtreres fra, en tabt
                // maaling findes ikke.
                Skriv(Pending, linjer);
                if (File.Exists(Path))
                {
                    File.Delete(Path);
                }
                return linjer;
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
            lock (_laas)
            {
                if (remaining.Count > 0)
                {
                    Skriv(Pending, remaining);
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
            lock (_laas)
            {
                return Laes(Pending).Count + Laes(Path).Count;
            }
        }
        catch (Exception e)
        {
            OnError(e);
            return 0;
        }
    }

    private static List<string> Laes(string sti)
    {
        var ud = new List<string>();
        if (!File.Exists(sti))
        {
            return ud;
        }

        foreach (var linje in File.ReadAllLines(sti, Encoding.UTF8))
        {
            if (string.IsNullOrWhiteSpace(linje))
            {
                continue;
            }
            if (!ErGyldigJson(linje))
            {
                // En halvskreven linje efter et nedbrud. Spring den over i
                // stedet for at tabe resten af filen.
                continue;
            }
            ud.Add(linje);
        }
        return ud;
    }

    private static bool ErGyldigJson(string linje)
    {
        try
        {
            using var d = JsonDocument.Parse(linje);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static void Skriv(string sti, IReadOnlyList<string> linjer)
    {
        var sb = new StringBuilder();
        foreach (var l in linjer)
        {
            sb.Append(l).Append('\n');
        }
        File.WriteAllText(sti, sb.ToString(), new UTF8Encoding(false));
    }
}

internal static class JsonOpts
{
    /// <summary>
    /// Null skal MED i JSON'en. Det er hele pointen med output_tokens:
    /// fravaer er et svar, og serveren behandler "ved det ikke" anderledes
    /// end nul.
    /// </summary>
    public static readonly JsonSerializerOptions Default = new()
    {
        DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.Never,
        WriteIndented = false,
    };

    public static string Iso(DateTimeOffset t) =>
        t.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
}
