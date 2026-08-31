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

/// <summary>
/// Thrown when a per-key route is called with no key. The measurement path
/// fails open - a missing key there must never break the caller's job - but a
/// read of your OWN calls or key is an EXPLICIT authorized action: a silent
/// no-op would be a lie, so we say it out loud instead.
/// </summary>
public sealed class BatchwatchAuthError : Exception
{
    /// <summary>Create the error with a message naming the action that needs a key.</summary>
    public BatchwatchAuthError(string message) : base(message) { }
}

/// <summary>The advice we gave for one model, kept for the later completion
/// (#101).</summary>
internal sealed record AdviceRecord(bool ActedVerdict, double? DeadlineS, double? QuotedP50S, double? QuotedP90S)
{
    /// <summary>
    /// The fields that may be attached to a completion (#101). Only non-null
    /// values are included: if a percentile or a deadline is missing, the
    /// field is DROPPED entirely - we never invent a zero (rule #30).
    /// </summary>
    public Dictionary<string, object?> OutcomeFields()
    {
        var outFields = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["acted_verdict"] = ActedVerdict,
        };
        if (DeadlineS.HasValue)
        {
            outFields["deadline_s"] = DeadlineS.Value;
        }
        if (QuotedP50S.HasValue)
        {
            outFields["quoted_p50_s"] = QuotedP50S.Value;
        }
        if (QuotedP90S.HasValue)
        {
            outFields["quoted_p90_s"] = QuotedP90S.Value;
        }
        return outFields;
    }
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
/// var bw = new BatchwatchClient(new BatchwatchOptions { Token = "bw_..." });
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
    /* This is the SECOND place the .NET client declares its version - the
       other is <Version> in Batchwatch.csproj, which is what NuGet publishes.
       Two declarations of one number drift, and the one that drifts is the
       one in the User-Agent, so a support question arrives with a version
       that was never released. Bump both, or better: make the csproj the
       only home the day someone is in this file with time to spare. */
    public const string Version = "0.2.2";

    /* Field names that may leave the machine. Nothing else exists in the body.
     * NoContentTests pins the list.
     *
     * The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s)
     * are the verdict-accuracy measurement (#101): the advice we gave
     * ourselves, attached to the later completion so the SERVER can compare
     * its own measured duration with what we promised. All numbers and a
     * decision we made ourselves - no new PII. */
    internal static readonly HashSet<string> AllowedFields = new(StringComparer.Ordinal)
    {
        "provider", "model", "mode", "endpoint", "requests",
        "input_tokens", "output_tokens", "started_at", "ended_at",
        "status", "ttfb_ms", "source",
        "acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s",
    };

    private static readonly TimeSpan SpoolInterval = TimeSpan.FromSeconds(60);

    private readonly HttpClient _http;
    private readonly bool _ownsHttp;
    private readonly ConcurrentDictionary<Task, byte> _inFlight = new();
    private long _spoolLastTicks;
    private int _spoolRunning;

    /* Last advice per model (#101). When ShouldBatchAsync answers we store
     * here what we recommended plus the quoted percentiles, so the NEXT
     * completion for the same model can attach them. The correlation is a
     * documented approximation: last-advice-per-model, not per-job. */
    private readonly ConcurrentDictionary<string, AdviceRecord> _advice = new(StringComparer.Ordinal);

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

        var timeout = o.Timeout ?? DefaultTimeout();
        var handler = o.Handler;
        _ownsHttp = handler is null;
        _http = handler is null ? new HttpClient() : new HttpClient(handler, false);
        _http.Timeout = timeout;

        var path = o.SpoolPath ?? DefaultSpoolPath();
        /* Without a key /v1/calls/complete cannot accept anything, so a spool
         * file could never be sent. In that case we do not write one. */
        Spool = o.SpoolEnabled && !string.IsNullOrEmpty(path) && !string.IsNullOrEmpty(Token)
            ? new Spool(path!) { OnError = OnError }
            : null;
    }

    private static string? Env(string name) => Environment.GetEnvironmentVariable(name);

    private static TimeSpan DefaultTimeout()
    {
        var v = Env("BATCHWATCH_TIMEOUT");
        if (v is not null && double.TryParse(v, NumberStyles.Float,
                                             CultureInfo.InvariantCulture, out var s))
        {
            return TimeSpan.FromSeconds(s);
        }
        return TimeSpan.FromSeconds(2);
    }

    private static string DefaultSpoolPath()
    {
        var v = Env("BATCHWATCH_SPOOL");
        if (v is not null)
        {
            return v;                       // an empty string turns the spool off
        }
        return System.IO.Path.Combine(System.IO.Path.GetTempPath(), "batchwatch-spool.jsonl");
    }

    /* ---------------------------------------------------------------- core */

    /// <summary>
    /// One HTTP call. Throws on failure - only the public methods swallow.
    /// </summary>
    /// <param name="idem">
    /// Optional Idempotency-Key. On the write routes (/v1/calls and
    /// /v1/calls/complete) it lets the server dedup a resend: the same body
    /// plus the same key writes the measurement once, however many times a
    /// die-and-reflush sends it (#30). The key is derived from the record, so
    /// the replay carries byte-for-byte the same key as the first attempt.
    /// Null means no header.
    /// </param>
    internal async Task<JsonDocument?> CallAsync(string path, HttpMethod method,
                                                 string? body = null,
                                                 string? idem = null,
                                                 CancellationToken ct = default)
    {
        using var req = new HttpRequestMessage(method, BaseUrl + path);
        req.Headers.TryAddWithoutValidation("user-agent", "batchwatch-dotnet/" + Version);
        if (!string.IsNullOrEmpty(Token))
        {
            req.Headers.TryAddWithoutValidation("authorization", "Bearer " + Token);
        }
        if (!string.IsNullOrEmpty(idem))
        {
            req.Headers.TryAddWithoutValidation("idempotency-key", idem);
        }
        if (body is not null)
        {
            req.Content = new StringContent(body, Encoding.UTF8, "application/json");
        }

        using var response = await _http.SendAsync(req, ct).ConfigureAwait(false);
        response.EnsureSuccessStatusCode();
        var raw = await response.Content.ReadAsStringAsync().ConfigureAwait(false);
        return string.IsNullOrWhiteSpace(raw) ? null : JsonDocument.Parse(raw);
    }

    /// <summary>Fire and forget. Errors never reach the caller.</summary>
    internal void Background(Func<Task> fn)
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
        _inFlight[t] = 0;
        _ = t.ContinueWith(x => _inFlight.TryRemove(x, out _), TaskScheduler.Default);
    }

    /// <summary>
    /// Wait for outstanding submissions. Call before the process exits.
    /// </summary>
    public async Task FlushAsync()
    {
        while (!_inFlight.IsEmpty)
        {
            var outstanding = new List<Task>(_inFlight.Keys);
            try
            {
                await Task.WhenAll(outstanding).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                // The background wrapper swallows, so we should never get here.
                OnError(e);
            }
            foreach (var t in outstanding)
            {
                _inFlight.TryRemove(t, out _);
            }
        }
    }

    /* ------------------------------------------------------------ decision */

    /// <summary>What the queue is doing right now, or null if we cannot say.</summary>
    public async Task<JsonDocument?> WaitNowAsync(string model, string provider = "openai",
                                                  string mode = "batch")
    {
        try
        {
            var q = $"/v1/wait?provider={Uri.EscapeDataString(provider)}"
                  + $"&model={Uri.EscapeDataString(model)}"
                  + $"&mode={Uri.EscapeDataString(mode)}";
            var r = await CallAsync(q, HttpMethod.Get).ConfigureAwait(false);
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
            return await CallAsync(sb.ToString(), HttpMethod.Get).ConfigureAwait(false);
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
        var answer = fallback;
        if (r.RootElement.TryGetProperty("verdict", out var v))
        {
            answer = v.GetString() switch
            {
                "run_batch" => true,
                "run_sync" => false,
                "batch_at" => false,
                _ => fallback,
            };
        }
        RememberAdvice(model, answer, options?.MaxWait, r);
        return answer;
    }

    /// <summary>
    /// Store the advice we just gave for THIS model (#101). Only numbers and
    /// our own decision end up here - no user data. The quoted percentiles are
    /// taken from the server response; if one of them is missing we store null
    /// and simply do not attach it (rule #30: no invented zero).
    /// </summary>
    private void RememberAdvice(string model, bool actedVerdict, string? maxWait, JsonDocument answer)
    {
        _advice[model] = new AdviceRecord(
            actedVerdict,
            Seconds(maxWait),
            ReadNumber(answer, "p50_s"),
            ReadNumber(answer, "p90_s"));
    }

    private static double? ReadNumber(JsonDocument answer, string name)
    {
        if (answer.RootElement.TryGetProperty(name, out var e)
            && e.ValueKind == JsonValueKind.Number
            && e.TryGetDouble(out var d))
        {
            return d;
        }
        return null;
    }

    /// <summary>The most recent advice for a model, or null. The approximation
    /// is last-advice-per-model: the newest ShouldBatchAsync attaches to the
    /// next completion of the same model.</summary>
    internal AdviceRecord? GetAdvice(string model)
        => _advice.TryGetValue(model, out var r) ? r : null;

    /// <summary>
    /// Translate a max_wait into seconds, or null if we cannot read it. The
    /// caller typically writes "15m", "1h", "30s" or "2d" - the same language
    /// /v1/should-i-batch itself accepts. A bare number is read as seconds. If
    /// we cannot read it we send null rather than a guess (rule #30).
    /// </summary>
    internal static double? Seconds(string? maxWait)
    {
        if (string.IsNullOrWhiteSpace(maxWait))
        {
            return null;
        }
        var s = maxWait!.Trim().ToLowerInvariant();
        var unit = s[^1];
        double mult = unit switch
        {
            's' => 1,
            'm' => 60,
            'h' => 3600,
            'd' => 86400,
            _ => 0,
        };
        var number = mult > 0 ? s[..^1] : s;
        if (mult == 0)
        {
            mult = 1;
        }
        return double.TryParse(number.Trim(), NumberStyles.Float,
                               CultureInfo.InvariantCulture, out var n)
            ? n * mult
            : (double?)null;
    }

    /* ----------------------------------------------------------- measuring */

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

    /* ------------------------------------------------------- read your own */

    /// <summary>
    /// The measurements THIS key has contributed. Requires a key.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <c>GET /v1/calls/mine</c> returns everything the service holds that came
    /// from your key - the only readback there is: there is no route to a
    /// single call by id, and none to anyone else's rows. Use it to verify a
    /// measurement landed after <see cref="Track"/> / <see cref="FlushSpoolAsync"/>.
    /// </para>
    /// <para>
    /// Returns the server's row verbatim: <c>{"label", "count", "next",
    /// "calls": [...], "note"}</c>. <c>next</c> is a ready-made relative URL for
    /// the following page (<c>null</c> on the last), keyed on
    /// <c>started_server</c> so a walk cannot skip a row that arrives mid-walk.
    /// </para>
    /// <para>
    /// Unlike the measurement path this does NOT fail open: the route is
    /// per-key, so with no key we throw <see cref="BatchwatchAuthError"/> rather
    /// than pretend.
    /// </para>
    /// </remarks>
    /// <param name="after">
    /// Unix seconds; only rows whose <c>started_server</c> is strictly greater
    /// come back. Leave null for the first page.
    /// </param>
    /// <param name="limit">
    /// Rows per page, clamped server-side to 1-1000 (default 500). Leave null
    /// to take the server default.
    /// </param>
    public async Task<JsonDocument?> MyCallsAsync(long? after = null, int? limit = null)
    {
        RequireKey("MyCallsAsync");
        var sb = new StringBuilder("/v1/calls/mine");
        var sep = '?';
        if (after.HasValue)
        {
            sb.Append(sep).Append("after=").Append(after.Value.ToString(CultureInfo.InvariantCulture));
            sep = '&';
        }
        if (limit.HasValue)
        {
            sb.Append(sep).Append("limit=").Append(limit.Value.ToString(CultureInfo.InvariantCulture));
        }
        return await CallAsync(sb.ToString(), HttpMethod.Get).ConfigureAwait(false);
    }

    /// <summary>
    /// THIS key's tier, contribution status and quota. Requires a key.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <c>GET /v1/keys/current</c> returns the row verbatim: <c>{"label",
    /// "tier", "contributing", "recent_measurements", "required", "window_days",
    /// "delayed_by_s", "live", "quota": {...}}</c>, where <c>quota</c> is
    /// <c>{"calls_used", "calls_limit", "calls_left", "window"}</c>. <c>tier</c>
    /// is the <i>effective</i> tier derived from your measurements.
    /// </para>
    /// <para>
    /// Like <see cref="MyCallsAsync"/> this does NOT fail open: with no key
    /// there is no key to describe, so we throw <see cref="BatchwatchAuthError"/>.
    /// </para>
    /// </remarks>
    public async Task<JsonDocument?> KeyStatusAsync()
    {
        RequireKey("KeyStatusAsync");
        return await CallAsync("/v1/keys/current", HttpMethod.Get).ConfigureAwait(false);
    }

    /// <summary>
    /// Throw clearly when there is no key. The read-own routes are per-key -
    /// without one there is no one whose calls to read - so we reject before we
    /// ever touch the network rather than failing open like the measurement
    /// path.
    /// </summary>
    private void RequireKey(string action)
    {
        if (string.IsNullOrEmpty(Token))
        {
            throw new BatchwatchAuthError(
                "batchwatch: " + action + " requires a key - set Token or $BATCHWATCH_TOKEN");
        }
    }

    /* --------------------------------------------------------- subscription */

    /// <summary>
    /// Subscribe to outcome alerts for THIS key. Returns the created row.
    /// </summary>
    /// <remarks>
    /// <para>
    /// <paramref name="channel"/> is "webhook" or "slack", <paramref name="target"/>
    /// an https-URL. <paramref name="secret"/> applies only to webhook: if you omit
    /// it, the server makes one itself and returns the plaintext ONCE in
    /// <c>secret</c> - read it here and configure your receiver, it never comes
    /// again. <paramref name="providers"/> and <paramref name="models"/> are
    /// comma-strings (or omit = all); <paramref name="minSeverity"/> is "degraded"
    /// or "severe". The body is built ONLY from the fields you actually pass.
    /// </para>
    /// <para>
    /// Unlike the measurement path, this one does NOT fail open: subscribing is an
    /// explicit action against an authorized route, so with no key we throw
    /// <see cref="BatchwatchAuthError"/> rather than silently pretend - exactly
    /// like <see cref="MyCallsAsync"/>.
    /// </para>
    /// </remarks>
    public async Task<JsonDocument?> SubscribeAsync(string channel, string target,
                                                    string? secret = null,
                                                    string? providers = null,
                                                    string? models = null,
                                                    string? minSeverity = null)
    {
        RequireKey("SubscribeAsync");
        var body = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["channel"] = channel,
            ["target"] = target,
        };
        if (secret is not null)
        {
            body["secret"] = secret;
        }
        if (providers is not null)
        {
            body["providers"] = providers;
        }
        if (models is not null)
        {
            body["models"] = models;
        }
        if (minSeverity is not null)
        {
            body["min_severity"] = minSeverity;
        }
        return await CallAsync("/v1/subscriptions", HttpMethod.Post,
            JsonSerializer.Serialize(body, JsonOpts.Default)).ConfigureAwait(false);
    }

    /// <summary>
    /// THIS key's active subscriptions, as a list. Never the secret. Requires a
    /// key; like <see cref="SubscribeAsync"/> it does NOT fail open.
    /// </summary>
    /// <remarks>
    /// <c>GET /v1/subscriptions</c> returns <c>{"subscriptions": [...]}</c>; this
    /// unwraps the envelope and returns the list itself. An empty or missing list
    /// comes back as an empty array.
    /// </remarks>
    public async Task<List<JsonElement>> SubscriptionsAsync()
    {
        RequireKey("SubscriptionsAsync");
        using var r = await CallAsync("/v1/subscriptions", HttpMethod.Get).ConfigureAwait(false);
        var list = new List<JsonElement>();
        if (r is not null
            && r.RootElement.TryGetProperty("subscriptions", out var subs)
            && subs.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in subs.EnumerateArray())
            {
                // Clone so the element survives the JsonDocument being disposed.
                list.Add(item.Clone());
            }
        }
        return list;
    }

    /// <summary>
    /// Revoke one of your OWN subscriptions by numeric id. Returns the response.
    /// Requires a key; like <see cref="SubscribeAsync"/> it does NOT fail open.
    /// </summary>
    public async Task<JsonDocument?> UnsubscribeAsync(long id)
    {
        RequireKey("UnsubscribeAsync");
        return await CallAsync(
            "/v1/subscriptions/" + id.ToString(CultureInfo.InvariantCulture),
            HttpMethod.Delete).ConfigureAwait(false);
    }

    /* --------------------------------------------------------------- job */

    /// <summary>
    /// A high-level batch job: deadline guard (#178) + poll loop (#179) + partial
    /// completion (#180).
    /// </summary>
    /// <remarks>
    /// <para>
    /// The epic's promise: <i>we take the callable, never the payload</i>. You give
    /// us the two callables - the batch-create and the synchronous fallback - and
    /// we run them, watch the deadline, poll the batch, and hand back a result. We
    /// never see or construct the provider payload, exactly as with
    /// <see cref="Track"/>.
    /// </para>
    /// <example>
    /// <code>
    /// var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
    /// {
    ///     Deadline = "15m",
    ///     OnDeadline = () => openai.Chat.Completions.Create(...),
    /// });
    /// job.Submit(() => openai.Batches.Create(...));
    /// var result = await job.ResultAsync();
    /// </code>
    /// </example>
    /// <para>
    /// If the batch finishes before the deadline you get its result. If the
    /// deadline arrives first we cancel the batch (best-effort), run
    /// <c>OnDeadline</c> and return that instead. Every fallback is reported down
    /// the existing #101 accuracy path (<c>acted_verdict=false</c> on a completion)
    /// so the server can score the prediction; nothing new is sent. See
    /// <see cref="BatchJob"/> for the full contract.
    /// </para>
    /// </remarks>
    public BatchJob Batch(string model, BatchJobOptions? options = null)
        => new(this, model, options);

    /// <summary>
    /// Report a deadline-guard outcome down the existing #101 path.
    /// </summary>
    /// <remarks>
    /// The deadline guard is a ShouldBatch-style prediction carried out: when it
    /// falls back, the outcome is the server's run_sync case. #101 already carries
    /// exactly that - a completion measurement bearing <c>acted_verdict</c> and
    /// <c>deadline_s</c>. So we seed the same per-model advice slot ShouldBatch
    /// writes and emit a completion through the SAME <see cref="Track"/> path - no
    /// second reporter, no new route. A completion in time carries
    /// <c>acted_verdict=true</c>; a fallback carries false. Percentiles are omitted,
    /// not invented as zero (rule #30): the guard did not quote a p90.
    /// </remarks>
    internal void RecordJobOutcome(string model, string provider, bool actedVerdict,
                                   double? deadlineS)
    {
        _advice[model] = new AdviceRecord(actedVerdict, deadlineS, null, null);
        var t = Track(model, provider: provider, mode: "batch");
        t.Done();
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

        var records = Spool.Take();
        if (records.Count == 0)
        {
            return 0;
        }

        var sent = 0;
        var rest = new List<string>(records);
        while (rest.Count > 0)
        {
            var count = Math.Min(global::Batchwatch.Spool.MaxBatch, rest.Count);
            var group = rest.GetRange(0, count);
            var remaining = rest.GetRange(count, rest.Count - count);
            var body = "[" + string.Join(",", group) + "]";
            try
            {
                // The key is derived from the group: a replay after a crash
                // re-chunks the records identically (the spool preserves order),
                // so the key is the same and the server dedups the double write.
                using var r = await CallAsync("/v1/calls/complete", HttpMethod.Post, body,
                        IdemComplete(group))
                    .ConfigureAwait(false);
                if (r is not null && r.RootElement.TryGetProperty("accepted", out var a))
                {
                    sent += a.GetInt32();
                }
            }
            catch (Exception e)
            {
                OnError(e);
                // The group that failed stays on disk together with the rest.
                var all = new List<string>(group);
                all.AddRange(remaining);
                Spool.Keep(all);
                return sent;
            }
            rest = remaining;
        }
        Spool.Keep(Array.Empty<string>());
        return sent;
    }

    /// <summary>
    /// Called AFTER a successful call - so we know the network is up right
    /// now, and we avoid hammering a server that is not answering anyway.
    /// </summary>
    internal async Task MaybeDrainSpoolAsync()
    {
        if (Spool is null)
        {
            return;
        }
        var now = DateTimeOffset.UtcNow.Ticks;
        var last = Interlocked.Read(ref _spoolLastTicks);
        if (now - last < SpoolInterval.Ticks)
        {
            return;
        }
        if (Interlocked.CompareExchange(ref _spoolRunning, 1, 0) != 0)
        {
            return;
        }
        Interlocked.Exchange(ref _spoolLastTicks, now);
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
            Interlocked.Exchange(ref _spoolRunning, 0);
        }
    }

    /// <summary>Store a FINISHED measurement that could not be delivered.</summary>
    internal void SpoolMeasurement(IReadOnlyDictionary<string, object?> body)
    {
        Spool?.Append(body);
    }

    /// <summary>
    /// Drop everything that is not on the allowlist.
    /// </summary>
    /// <remarks>
    /// The last stop before the network. Even though no public method accepts
    /// free text, THIS method is the place to point at when someone asks how
    /// we know a prompt cannot escape.
    /// </remarks>
    internal static Dictionary<string, object?> Scrub(IReadOnlyDictionary<string, object?> body)
    {
        var outBody = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var kv in body)
        {
            if (AllowedFields.Contains(kv.Key))
            {
                outBody[kv.Key] = kv.Value;
            }
        }
        return outBody;
    }

    /* ---------------------------------------------------------- idempotency */
    //
    // The die-and-reflush problem: the process dies with a finished measurement
    // on disk, starts again and replays it. If the first attempt already
    // reached the server, the replay must NOT count the same job twice - a
    // duplicate row drags the percentiles (the whole product) toward the slow
    // tail, because the slow calls are exactly the ones that time out and get
    // resent.
    //
    // The fix is an Idempotency-Key the server dedups on. The rule that makes
    // it work: the key is DERIVED FROM THE MEASUREMENT, deterministically, so
    // the replay reconstructs exactly the same key as the first attempt. A
    // fresh key at send time (a UUID per call) would give the replay a
    // DIFFERENT key, and nothing would be deduped. The key is a pure function
    // of the measurement's content - the record IS its own stored key material.
    //
    // The scheme follows backfill.py's send(): a readable, named string built
    // from the identifying fields; printable ASCII with no control characters.

    private static string IdemField(IReadOnlyDictionary<string, object?> body, string name)
        => body.TryGetValue(name, out var v) && v is not null ? v.ToString() ?? string.Empty : string.Empty;

    private static string IdemField(JsonElement e, string name)
        => e.TryGetProperty(name, out var v) && v.ValueKind == JsonValueKind.String
            ? v.GetString() ?? string.Empty
            : string.Empty;

    /// <summary>
    /// A short, stable content hash of a record. Hex SHA-256 (first 16 bytes) of
    /// the record's canonical JSON, which the client serialises in a fixed field
    /// order - so the same record hashes to the same value every time, on every
    /// run, and a replay reconstructs it exactly. Printable ASCII, no control
    /// characters, well within the server's 255-char key limit.
    /// </summary>
    private static string ContentHash(IReadOnlyDictionary<string, object?> body)
    {
        var json = JsonSerializer.Serialize(body, JsonOpts.Default);
        var digest = System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes(json));
        return Convert.ToHexString(digest, 0, 16).ToLowerInvariant();
    }

    /// <summary>
    /// Per-record key for POST /v1/calls (the start call). Keeps the readable
    /// provider/model prefix for logs, then a content hash of the full start
    /// body. started_at is second-resolution, so two DISTINCT measurements of
    /// the same provider+model within one second would otherwise share a key -
    /// and the server refuses a reused key that carries a different body (409
    /// body_differs), silently dropping the second measurement. Hashing the
    /// whole body keeps distinct measurements apart; an identical body (a retry
    /// or a die-and-reflush replay) still hashes the same and dedups, so #30
    /// holds. This key is only ever computed live at the start POST, never
    /// reconstructed from a spool line, so it does not affect the cross-client
    /// spool-replay key format.
    /// </summary>
    internal static string IdemStart(IReadOnlyDictionary<string, object?> body)
        => "bw-start-" + IdemField(body, "provider") + "-" + IdemField(body, "model")
            + "-" + ContentHash(body);

    /// <summary>
    /// Per-request key for POST /v1/calls/complete from a single record dict
    /// (the completion fallback). A single record is a group of one.
    /// </summary>
    internal static string IdemComplete(IReadOnlyDictionary<string, object?> record)
        => "bw-complete-" + IdemField(record, "provider") + "-" + IdemField(record, "started_at")
            + "-1-" + IdemField(record, "ended_at");

    /// <summary>
    /// Per-request key for POST /v1/calls/complete from a group of raw JSON
    /// lines (the spool replay). Derived from the group exactly like
    /// backfill.py: a reflush of the SAME records re-chunks them identically
    /// (the spool preserves order), so the same request carries the same key.
    /// </summary>
    internal static string? IdemComplete(IReadOnlyList<string> group)
    {
        if (group.Count == 0)
        {
            return null;
        }
        using var first = JsonDocument.Parse(group[0]);
        using var last = JsonDocument.Parse(group[group.Count - 1]);
        return "bw-complete-" + IdemField(first.RootElement, "provider")
            + "-" + IdemField(first.RootElement, "started_at")
            + "-" + group.Count.ToString(CultureInfo.InvariantCulture)
            + "-" + IdemField(last.RootElement, "ended_at");
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_ownsHttp)
        {
            _http.Dispose();
        }
    }
}
