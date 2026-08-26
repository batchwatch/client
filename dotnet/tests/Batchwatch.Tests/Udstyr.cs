using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace Batchwatch.Tests;

/// <summary>
/// En optagende HTTP-handler. Den fanger requesten paa vej ud - metode,
/// sti, headere og den serialiserede krop - og svarer med det vi beder om.
///
/// Python- og TypeScript-klienterne testes mod en rigtig loopback-server.
/// Her gaar vi et lag laengere ind, fordi .NET's HttpListener kraever en
/// URL-ACL paa Windows og derfor ikke kan koere som almindelig bruger. Det
/// er en aerlig forskel: kroppen er den samme, men vi ser den lige foer
/// sockeltten i stedet for lige efter.
/// </summary>
public sealed class OptagendeHandler : HttpMessageHandler
{
    public sealed class Kald
    {
        public string Method { get; init; } = "";
        public string Path { get; init; } = "";
        public string Body { get; init; } = "";
        public Dictionary<string, string> Headers { get; init; } = new();
    }

    private readonly object _laas = new();
    private readonly List<Kald> _kald = new();

    /// <summary>Sti-praefiks til svarkrop.</summary>
    public Dictionary<string, string> Svar { get; } = new();

    /// <summary>Sti-praefiks til statuskode.</summary>
    public Dictionary<string, HttpStatusCode> Status { get; } = new();

    public IReadOnlyList<Kald> Kaldene
    {
        get { lock (_laas) { return new List<Kald>(_kald); } }
    }

    public IReadOnlyList<Kald> KaldTil(string praefiks, string? metode = null)
    {
        var ud = new List<Kald>();
        foreach (var k in Kaldene)
        {
            if (k.Path.StartsWith(praefiks, StringComparison.Ordinal)
                && (metode is null || k.Method == metode))
            {
                ud.Add(k);
            }
        }
        return ud;
    }

    /// <summary>Alt vi modtog: stier, headere og kroppe, som een streng.</summary>
    public string AltViModtog()
    {
        var sb = new StringBuilder();
        foreach (var k in Kaldene)
        {
            sb.AppendLine(k.Path);
            foreach (var h in k.Headers)
            {
                sb.Append(h.Key).Append(": ").AppendLine(h.Value);
            }
            sb.AppendLine(k.Body);
        }
        return sb.ToString();
    }

    protected override async Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var krop = request.Content is null
            ? ""
            : await request.Content.ReadAsStringAsync().ConfigureAwait(false);
        var sti = request.RequestUri?.PathAndQuery ?? "";
        var headere = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var h in request.Headers)
        {
            headere[h.Key.ToLowerInvariant()] = string.Join(",", h.Value);
        }

        lock (_laas)
        {
            _kald.Add(new Kald
            {
                Method = request.Method.Method,
                Path = sti,
                Body = krop,
                Headers = headere,
            });
        }

        var rensetSti = sti.Split('?')[0];
        var (svarKrop, kode) = SvarFor(rensetSti, request.Method.Method, krop);
        return new HttpResponseMessage(kode)
        {
            Content = new StringContent(svarKrop, Encoding.UTF8, "application/json"),
        };
    }

    private (string, HttpStatusCode) SvarFor(string sti, string metode, string krop)
    {
        foreach (var kv in Svar)
        {
            if (sti.StartsWith(kv.Key, StringComparison.Ordinal))
            {
                return (kv.Value, Status.TryGetValue(kv.Key, out var k) ? k : HttpStatusCode.OK);
            }
        }
        if (sti.StartsWith("/v1/calls/complete", StringComparison.Ordinal))
        {
            var antal = AntalPoster(krop);
            return ($"{{\"accepted\":{antal},\"rejected\":0,\"ids\":[],\"errors\":[]}}",
                    HttpStatusCode.Created);
        }
        if (sti == "/v1/calls" && metode == "POST")
        {
            return ("{\"id\":\"c_test0000000000000001\",\"recorded_at\":0}", HttpStatusCode.Created);
        }
        if (sti.StartsWith("/v1/calls/", StringComparison.Ordinal))
        {
            return ("{\"duration_s\":1,\"status\":\"completed\"}", HttpStatusCode.OK);
        }
        return ("{\"verdict\":\"run_batch\"}", HttpStatusCode.OK);
    }

    private static int AntalPoster(string krop)
    {
        try
        {
            using var d = System.Text.Json.JsonDocument.Parse(krop);
            return d.RootElement.ValueKind == System.Text.Json.JsonValueKind.Array
                ? d.RootElement.GetArrayLength()
                : 1;
        }
        catch (System.Text.Json.JsonException)
        {
            return 0;
        }
    }
}

/// <summary>
/// Lytter, men svarer aldrig. Til at bevise at timeouten holder.
///
/// En lukket port giver connection refused med det samme og tester dermed
/// kun fejlhaandteringen, ikke timeouten.
/// </summary>
public sealed class SortHul : IDisposable
{
    private readonly TcpListener _lytter;
    private readonly List<TcpClient> _sokler = new();
    private readonly CancellationTokenSource _stop = new();

    public string Url { get; }

    public SortHul()
    {
        _lytter = new TcpListener(IPAddress.Loopback, 0);
        _lytter.Start();
        Url = "http://127.0.0.1:" + ((IPEndPoint)_lytter.LocalEndpoint).Port;
        _ = Task.Run(async () =>
        {
            try
            {
                while (!_stop.IsCancellationRequested)
                {
                    var s = await _lytter.AcceptTcpClientAsync().ConfigureAwait(false);
                    lock (_sokler)
                    {
                        _sokler.Add(s);          // og saa sker der ikke mere
                    }
                }
            }
            catch (Exception)
            {
                // Lytteren er lukket. Det er saadan vi stopper.
            }
        });
    }

    public void Dispose()
    {
        _stop.Cancel();
        lock (_sokler)
        {
            foreach (var s in _sokler)
            {
                s.Dispose();
            }
        }
        _lytter.Stop();
        _stop.Dispose();
    }
}

public static class Udstyr
{
    /// <summary>En port ingen lytter paa. Giver oejeblikkelig connection refused.</summary>
    public static string LukketPort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        return "http://127.0.0.1:" + port;
    }

    /// <summary>En tom mappe kun til denne test.</summary>
    public static string TempSti(string navn = "spool.jsonl")
    {
        var d = Path.Combine(Path.GetTempPath(), "batchwatch-test-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(d);
        return Path.Combine(d, navn);
    }

    public static List<System.Text.Json.JsonDocument> Linjer(string sti)
    {
        var ud = new List<System.Text.Json.JsonDocument>();
        if (!File.Exists(sti))
        {
            return ud;
        }
        foreach (var l in File.ReadAllLines(sti))
        {
            if (!string.IsNullOrWhiteSpace(l))
            {
                ud.Add(System.Text.Json.JsonDocument.Parse(l));
            }
        }
        return ud;
    }
}
