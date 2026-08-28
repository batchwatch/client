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
/// A recording HTTP handler. It captures the request on its way out - method,
/// path, headers and the serialized body - and answers with what we ask it to.
///
/// The Python and TypeScript clients are tested against a real loopback
/// server. Here we go one layer further in, because .NET's HttpListener needs
/// a URL ACL on Windows and therefore cannot run as an ordinary user. That is
/// an honest difference: the body is the same, but we see it just before the
/// socket rather than just after.
/// </summary>
public sealed class RecordingHandler : HttpMessageHandler
{
    public sealed class Call
    {
        public string Method { get; init; } = "";
        public string Path { get; init; } = "";
        public string Body { get; init; } = "";
        public Dictionary<string, string> Headers { get; init; } = new();
    }

    private readonly object _lock = new();
    private readonly List<Call> _calls = new();

    /// <summary>Path prefix to response body.</summary>
    public Dictionary<string, string> Responses { get; } = new();

    /// <summary>Path prefix to status code.</summary>
    public Dictionary<string, HttpStatusCode> Status { get; } = new();

    public IReadOnlyList<Call> Calls
    {
        get { lock (_lock) { return new List<Call>(_calls); } }
    }

    public IReadOnlyList<Call> CallsTo(string prefix, string? method = null)
    {
        var result = new List<Call>();
        foreach (var c in Calls)
        {
            if (c.Path.StartsWith(prefix, StringComparison.Ordinal)
                && (method is null || c.Method == method))
            {
                result.Add(c);
            }
        }
        return result;
    }

    /// <summary>Everything we received: paths, headers and bodies, as one string.</summary>
    public string EverythingWeReceived()
    {
        var sb = new StringBuilder();
        foreach (var c in Calls)
        {
            sb.AppendLine(c.Path);
            foreach (var h in c.Headers)
            {
                sb.Append(h.Key).Append(": ").AppendLine(h.Value);
            }
            sb.AppendLine(c.Body);
        }
        return sb.ToString();
    }

    protected override async Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request, CancellationToken cancellationToken)
    {
        var body = request.Content is null
            ? ""
            : await request.Content.ReadAsStringAsync().ConfigureAwait(false);
        var path = request.RequestUri?.PathAndQuery ?? "";
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var h in request.Headers)
        {
            headers[h.Key.ToLowerInvariant()] = string.Join(",", h.Value);
        }

        lock (_lock)
        {
            _calls.Add(new Call
            {
                Method = request.Method.Method,
                Path = path,
                Body = body,
                Headers = headers,
            });
        }

        var cleanPath = path.Split('?')[0];
        var (responseBody, status) = ResponseFor(cleanPath, request.Method.Method, body);
        return new HttpResponseMessage(status)
        {
            Content = new StringContent(responseBody, Encoding.UTF8, "application/json"),
        };
    }

    private (string, HttpStatusCode) ResponseFor(string path, string method, string body)
    {
        foreach (var kv in Responses)
        {
            if (path.StartsWith(kv.Key, StringComparison.Ordinal))
            {
                return (kv.Value, Status.TryGetValue(kv.Key, out var s) ? s : HttpStatusCode.OK);
            }
        }
        if (path.StartsWith("/v1/calls/complete", StringComparison.Ordinal))
        {
            var count = RecordCount(body);
            return ($"{{\"accepted\":{count},\"rejected\":0,\"ids\":[],\"errors\":[]}}",
                    HttpStatusCode.Created);
        }
        if (path == "/v1/calls" && method == "POST")
        {
            return ("{\"id\":\"c_test0000000000000001\",\"recorded_at\":0}", HttpStatusCode.Created);
        }
        if (path.StartsWith("/v1/calls/", StringComparison.Ordinal))
        {
            return ("{\"duration_s\":1,\"status\":\"completed\"}", HttpStatusCode.OK);
        }
        return ("{\"verdict\":\"run_batch\"}", HttpStatusCode.OK);
    }

    private static int RecordCount(string body)
    {
        try
        {
            using var d = System.Text.Json.JsonDocument.Parse(body);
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
/// Listens, but never answers. Used to prove that the timeout holds.
///
/// A closed port gives connection refused immediately and therefore tests
/// only the error handling, not the timeout.
/// </summary>
public sealed class BlackHole : IDisposable
{
    private readonly TcpListener _listener;
    private readonly List<TcpClient> _sockets = new();
    private readonly CancellationTokenSource _stop = new();

    public string Url { get; }

    public BlackHole()
    {
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        Url = "http://127.0.0.1:" + ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = Task.Run(async () =>
        {
            try
            {
                while (!_stop.IsCancellationRequested)
                {
                    var s = await _listener.AcceptTcpClientAsync().ConfigureAwait(false);
                    lock (_sockets)
                    {
                        _sockets.Add(s);          // and then nothing more happens
                    }
                }
            }
            catch (Exception)
            {
                // The listener is closed. That is how we stop.
            }
        });
    }

    public void Dispose()
    {
        _stop.Cancel();
        lock (_sockets)
        {
            foreach (var s in _sockets)
            {
                s.Dispose();
            }
        }
        _listener.Stop();
        _stop.Dispose();
    }
}

public static class Harness
{
    /// <summary>A port nobody listens on. Gives an immediate connection refused.</summary>
    public static string ClosedPort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        return "http://127.0.0.1:" + port;
    }

    /// <summary>An empty directory for this test only.</summary>
    public static string TempPath(string name = "spool.jsonl")
    {
        var d = Path.Combine(Path.GetTempPath(), "batchwatch-test-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(d);
        return Path.Combine(d, name);
    }

    public static List<System.Text.Json.JsonDocument> Lines(string path)
    {
        var result = new List<System.Text.Json.JsonDocument>();
        if (!File.Exists(path))
        {
            return result;
        }
        foreach (var l in File.ReadAllLines(path))
        {
            if (!string.IsNullOrWhiteSpace(l))
            {
                result.Add(System.Text.Json.JsonDocument.Parse(l));
            }
        }
        return result;
    }
}
