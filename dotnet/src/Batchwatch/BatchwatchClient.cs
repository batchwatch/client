using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Batchwatch;

/// <summary>Configuration for <see cref="BatchwatchClient"/>.</summary>
public sealed class BatchwatchOptions
{
    /// <summary>API key. Falls back to <c>$BATCHWATCH_TOKEN</c>. Optional for
    /// measuring, required for replaying a spool.</summary>
    public string? Token { get; set; }

    /// <summary>Defaults to <c>$BATCHWATCH_URL</c> or https://batchwatch.dev</summary>
    public string? BaseUrl { get; set; }

    /// <summary>Per-call timeout. Defaults to <c>$BATCHWATCH_TIMEOUT</c>
    /// seconds, or two seconds.</summary>
    public TimeSpan? Timeout { get; set; }

    /// <summary><c>false</c> turns every network call into a no-op.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>Spool file path, or <c>null</c> to disable. Defaults to
    /// <c>$BATCHWATCH_SPOOL</c> or a file in the temp directory.</summary>
    public string? SpoolPath { get; set; }

    /// <summary>Set to false to disable spooling regardless of path.</summary>
    public bool SpoolEnabled { get; set; } = true;

    /// <summary>Called on every swallowed error. Wire it to your logger at
    /// debug level; nothing is written otherwise.</summary>
    public Action<Exception> OnError { get; set; } = _ => { };

    /// <summary>Handler used for HTTP. Injected by the tests; leave null in
    /// production and the client makes its own.</summary>
    public HttpMessageHandler? Handler { get; set; }
}

/// <summary>Options for the "should I batch?" verdict.</summary>
public sealed class AdviceOptions
{
    /// <summary>How long you can wait, e.g. "15m" or "2h".</summary>
    public string? MaxWait { get; set; }

    public string Provider { get; set; } = "openai";

    public long? InputTokens { get; set; }

    /// <summary>Almost always unknown before the model answers - leave it out.</summary>
    public long? OutputTokens { get; set; }

    /// <summary>A ceiling you control. The saving then comes back labelled
    /// as a ceiling.</summary>
    public long? MaxTokens { get; set; }

    public string Risk { get; set; } = "p90";

    /// <summary>What <see cref="BatchwatchClient.ShouldBatchAsync"/> returns
    /// when we cannot answer. Never a guess.</summary>
    public bool Fallback { get; set; }
}

/// <summary>
/// batchwatch client. Crowdsourced measurement of queue time on LLM batch
/// APIs - see https://batchwatch.dev.
/// </summary>
/// <remarks>
/// <para>
/// <b>It never fails upwards.</b> If batchwatch is down, slow or broken, the
/// caller's batch job must not notice. Submissions run on background tasks
/// with a short timeout, and every error is swallowed and handed to
/// <see cref="BatchwatchOptions.OnError"/>. The only exception that ever
/// leaves this class is the caller's own.
/// </para>
/// <para>
/// <b>It never sends content.</b> Prompts, responses, system prompts, tool
/// calls, file names - none of it. The payload is built from a fixed
/// allowlist of fields. There is no field to put text in, by construction.
/// </para>
/// <example>
/// <code>
/// var bw = new BatchwatchClient(new BatchwatchOptions { Token = "tk_..." });
///
/// if (await bw.ShouldBatchAsync("gpt-5.6-sol", new AdviceOptions { MaxWait = "15m" }))
/// {
///     var job = await openai.Batches.CreateAsync(...);
/// }
///
/// using var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
/// var result = await WaitFor(job);
/// t.Done(outputTokens: result.Usage.CompletionTokens);
/// </code>
/// </example>
/// </remarks>
public sealed class BatchwatchClient : IDisposable
{
    /// <summary>Client version, sent as the user agent.</summary>
    public const string Version = "0.1.0";

    /* Feltnavne der maa forlade maskinen. Alt andet findes ikke i kroppen.
     * NoContentTests holder listen fast. */
    internal static readonly HashSet<string> TilladteFelter = new(StringComparer.Ordinal)
    {
        "provider", "model", "mode", "endpoint", "requests",
        "input_tokens", "output_tokens", "started_at", "ended_at",
        "status", "ttfb_ms", "source",
    };

    private static readonly TimeSpan SpoolInterval = TimeSpan.FromSeconds(60);

    private readonly HttpClient _http;
    private readonly bool _ejerHttp;
    private readonly ConcurrentDictionary<Task, byte> _ivente = new();
    private long _spoolSidstTicks;
    private int _spoolKoerer;

    /// <summary>The API key in use, or null when anonymous.</summary>
    public string? Token { get; }

    /// <summary>Base URL without a trailing slash.</summary>
    public string BaseUrl { get; }

    /// <summary>Whether any network call happens at all.</summary>
    public bool Enabled { get; }

    /// <summary>The spool, or null when spooling is off.</summary>
    public Spool? Spool { get; }

    /// <summary>Called on every swallowed error.</summary>
    public Action<Exception> OnError { get; }

    /// <summary>Create a client. All arguments are optional.</summary>
    public BatchwatchClient(BatchwatchOptions? options = null)
    {
        var o = options ?? new BatchwatchOptions();
        Token = o.Token ?? Env("BATCHWATCH_TOKEN");
        BaseUrl = (o.BaseUrl ?? Env("BATCHWATCH_URL") ?? "https://batchwatch.dev")
            .TrimEnd('/');
        Enabled = o.Enabled;
        OnError = o.OnError;

        var timeout = o.Timeout ?? StandardTimeout();
        var handler = o.Handler;
        _ejerHttp = handler is null;
        _http = handler is null ? new HttpClient() : new HttpClient(handler, false);
        _http.Timeout = timeout;

        var sti = o.SpoolPath ?? StandardSpool();
        /* Uden noegle kan /v1/calls/complete ikke tage imod, saa en
         * spoolfil ville aldrig kunne sendes. Saa lader vi vaere med at
         * skrive den. */
        Spool = o.SpoolEnabled && !string.IsNullOrEmpty(sti) && !string.IsNullOrEmpty(Token)
            ? new Spool(sti!) { OnError = OnError }
            : null;
    }

    private static string? Env(string navn) => Environment.GetEnvironmentVariable(navn);

    private static TimeSpan StandardTimeout()
    {
        var v = Env("BATCHWATCH_TIMEOUT");
        if (v is not null && double.TryParse(v, NumberStyles.Float,
                                             CultureInfo.InvariantCulture, out var s))
        {
            return TimeSpan.FromSeconds(s);
        }
        return TimeSpan.FromSeconds(2);
    }

    private static string StandardSpool()
    {
        var v = Env("BATCHWATCH_SPOOL");
        if (v is not null)
        {
            return v;                       // tom streng slaar spoolen fra
        }
        return System.IO.Path.Combine(System.IO.Path.GetTempPath(), "batchwatch-spool.jsonl");
    }

    /* --------------------------------------------------------------- kerne */

    /// <summary>
    /// One HTTP call. Throws on failure - only the public methods swallow.
    /// </summary>
    internal async Task<JsonDocument?> KaldAsync(string sti, HttpMethod metode,
                                                 string? krop = null,
                                                 CancellationToken ct = default)
    {
        using var req = new HttpRequestMessage(metode, BaseUrl + sti);
        req.Headers.TryAddWithoutValidation("user-agent", "batchwatch-dotnet/" + Version);
        if (!string.IsNullOrEmpty(Token))
        {
            req.Headers.TryAddWithoutValidation("authorization", "Bearer " + Token);
        }
        if (krop is not null)
        {
            req.Content = new StringContent(krop, Encoding.UTF8, "application/json");
        }

        using var svar = await _http.SendAsync(req, ct).ConfigureAwait(false);
        svar.EnsureSuccessStatusCode();
        var raa = await svar.Content.ReadAsStringAsync().ConfigureAwait(false);
        return string.IsNullOrWhiteSpace(raa) ? null : JsonDocument.Parse(raa);
    }

    /// <summary>Fire and forget. Errors never reach the caller.</summary>
    internal void Baggrund(Func<Task> fn)
    {
        if (!Enabled)
        {
            return;
        }

        var t = Task.Run(async () =>
        {
            try
            {
                await fn().ConfigureAwait(false);
            }
            catch (Exception e)
            {
                OnError(e);
            }
        });
        _ivente[t] = 0;
        _ = t.ContinueWith(x => _ivente.TryRemove(x, out _), TaskScheduler.Default);
    }

    /// <summary>
    /// Wait for outstanding submissions. Call before the process exits.
    /// </summary>
    public async Task FlushAsync()
    {
        while (!_ivente.IsEmpty)
        {
            var udestaaende = new List<Task>(_ivente.Keys);
            try
            {
                await Task.WhenAll(udestaaende).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                // Baggrunden sluger selv, saa vi burde aldrig komme her.
                OnError(e);
            }
            foreach (var t in udestaaende)
            {
                _ivente.TryRemove(t, out _);
            }
        }
    }

    /* ---------------------------------------------------------- beslutning */

    /// <summary>What the queue is doing right now, or null if we cannot say.</summary>
    public async Task<JsonDocument?> WaitNowAsync(string model, string provider = "openai",
                                                  string mode = "batch")
    {
        try
        {
            var q = $"/v1/wait?provider={Uri.EscapeDataString(provider)}"
                  + $"&model={Uri.EscapeDataString(model)}"
                  + $"&mode={Uri.EscapeDataString(mode)}";
            var r = await KaldAsync(q, HttpMethod.Get).ConfigureAwait(false);
            if (r is null)
            {
                return null;
            }
            if (r.RootElement.TryGetProperty("verdict", out var v)
                && v.GetString() == "insufficient_data")
            {
                r.Dispose();
                return null;
            }
            return r;
        }
        catch (Exception e)
        {
            OnError(e);
            return null;
        }
    }

    /// <summary>
    /// The whole verdict. Returns null if we cannot answer.
    /// </summary>
    /// <remarks>
    /// <c>OutputTokens</c> is usually UNKNOWN at this point - the model
    /// decides them - so it is left out unless you pass it. Sending zero
    /// would make the server compute the saving on zero output, and output
    /// costs five to six times as much as input: the answer would be
    /// systematically too low, with nobody able to see it. If you know a
    /// ceiling, send <c>MaxTokens</c> instead.
    /// </remarks>
    public async Task<JsonDocument?> AdviceAsync(string model, AdviceOptions? options = null)
    {
        var o = options ?? new AdviceOptions();
        var sb = new StringBuilder("/v1/should-i-batch?provider=")
            .Append(Uri.EscapeDataString(o.Provider))
            .Append("&model=").Append(Uri.EscapeDataString(model))
            .Append("&risk=").Append(Uri.EscapeDataString(o.Risk));
        if (o.InputTokens.HasValue)
        {
            sb.Append("&input_tokens=").Append(o.InputTokens.Value.ToString(CultureInfo.InvariantCulture));
        }
        if (o.OutputTokens.HasValue)
        {
            sb.Append("&output_tokens=").Append(o.OutputTokens.Value.ToString(CultureInfo.InvariantCulture));
        }
        if (o.MaxTokens.HasValue)
        {
            sb.Append("&max_tokens=").Append(o.MaxTokens.Value.ToString(CultureInfo.InvariantCulture));
        }
        if (!string.IsNullOrEmpty(o.MaxWait))
        {
            sb.Append("&max_wait=").Append(Uri.EscapeDataString(o.MaxWait!));
        }

        try
        {
            return await KaldAsync(sb.ToString(), HttpMethod.Get).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            OnError(e);
            return null;
        }
    }

    /// <summary>
    /// true/false. On any doubt you get <see cref="AdviceOptions.Fallback"/>
    /// back.
    /// </summary>
    /// <remarks>
    /// We never guess on the caller's behalf. The default is false - "run it
    /// synchronously" - which is the safe way to be wrong: a synchronous
    /// call merely costs more, while an unexpected eight-hour queue can take
    /// down a product.
    /// </remarks>
    public async Task<bool> ShouldBatchAsync(string model, AdviceOptions? options = null)
    {
        var fallback = options?.Fallback ?? false;
        using var r = await AdviceAsync(model, options).ConfigureAwait(false);
        if (r is null)
        {
            return fallback;
        }
        if (!r.RootElement.TryGetProperty("verdict", out var v))
        {
            return fallback;
        }
        return v.GetString() switch
        {
            "run_batch" => true,
            "run_sync" => false,
            "batch_at" => false,
            _ => fallback,
        };
    }

    /* ------------------------------------------------------------- maaling */

    /// <summary>
    /// Measure one call. Returns immediately - the submission is in flight
    /// in the background. Close it with <see cref="Tracking.Done"/>, or let
    /// <c>using</c> do it for you.
    /// </summary>
    public Tracking Track(string model, string provider = "openai", string mode = "batch",
                          int requests = 1, long? inputTokens = null, string? endpoint = null)
        => new(this, model, provider, mode, requests, inputTokens, endpoint);

    /// <summary>
    /// Measure whatever <paramref name="fn"/> does. The measurement is
    /// closed for you, as <c>failed</c> if it throws - and the exception is
    /// re-thrown untouched.
    /// </summary>
    public async Task<T> MeasureAsync<T>(string model, Func<Tracking, Task<T>> fn,
                                         string provider = "openai", string mode = "batch",
                                         int requests = 1, long? inputTokens = null,
                                         string? endpoint = null)
    {
        var t = Track(model, provider, mode, requests, inputTokens, endpoint);
        try
        {
            var r = await fn(t).ConfigureAwait(false);
            t.Done();
            return r;
        }
        catch
        {
            t.Done(status: "failed");
            throw;
        }
    }

    /* --------------------------------------------------------------- spool */

    /// <summary>
    /// Send everything waiting on disk. Returns the number accepted. Never
    /// throws. Records the server rejects as invalid are dropped - they will
    /// never become valid.
    /// </summary>
    public async Task<int> FlushSpoolAsync()
    {
        if (Spool is null || !Enabled)
        {
            return 0;
        }

        var poster = Spool.Take();
        if (poster.Count == 0)
        {
            return 0;
        }

        var sendt = 0;
        var rest = new List<string>(poster);
        while (rest.Count > 0)
        {
            var antal = Math.Min(global::Batchwatch.Spool.MaxBatch, rest.Count);
            var gruppe = rest.GetRange(0, antal);
            var tilbage = rest.GetRange(antal, rest.Count - antal);
            var krop = "[" + string.Join(",", gruppe) + "]";
            try
            {
                using var r = await KaldAsync("/v1/calls/complete", HttpMethod.Post, krop)
                    .ConfigureAwait(false);
                if (r is not null && r.RootElement.TryGetProperty("accepted", out var a))
                {
                    sendt += a.GetInt32();
                }
            }
            catch (Exception e)
            {
                OnError(e);
                // Gruppen der fejlede bliver liggende sammen med resten.
                var alt = new List<string>(gruppe);
                alt.AddRange(tilbage);
                Spool.Keep(alt);
                return sendt;
            }
            rest = tilbage;
        }
        Spool.Keep(Array.Empty<string>());
        return sendt;
    }

    /// <summary>
    /// Kaldes EFTER et vellykket kald - saa ved vi at netvaerket er oppe
    /// lige nu, og vi undgaar at hamre paa en server der alligevel ikke
    /// svarer.
    /// </summary>
    internal async Task MaaskeToemSpoolAsync()
    {
        if (Spool is null)
        {
            return;
        }
        var nu = DateTimeOffset.UtcNow.Ticks;
        var sidst = Interlocked.Read(ref _spoolSidstTicks);
        if (nu - sidst < SpoolInterval.Ticks)
        {
            return;
        }
        if (Interlocked.CompareExchange(ref _spoolKoerer, 1, 0) != 0)
        {
            return;
        }
        Interlocked.Exchange(ref _spoolSidstTicks, nu);
        try
        {
            await FlushSpoolAsync().ConfigureAwait(false);
        }
        catch (Exception e)
        {
            OnError(e);
        }
        finally
        {
            Interlocked.Exchange(ref _spoolKoerer, 0);
        }
    }

    /// <summary>Gem en FAERDIG maaling der ikke kunne afleveres.</summary>
    internal void SpoolMaaling(IReadOnlyDictionary<string, object?> krop)
    {
        Spool?.Append(krop);
    }

    /// <summary>
    /// Drop everything that is not on the allowlist.
    /// </summary>
    /// <remarks>
    /// Sidste stop foer netvaerket. Selv om ingen offentlig metode tager
    /// imod fritekst, skal DENNE metode vaere det sted man peger paa naar
    /// nogen spoerger hvordan vi ved at en prompt ikke kan slippe ud.
    /// </remarks>
    internal static Dictionary<string, object?> Rens(IReadOnlyDictionary<string, object?> krop)
    {
        var ud = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var kv in krop)
        {
            if (TilladteFelter.Contains(kv.Key))
            {
                ud[kv.Key] = kv.Value;
            }
        }
        return ud;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_ejerHttp)
        {
            _http.Dispose();
        }
    }
}
