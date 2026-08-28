using System;
using System.Collections.Generic;
using System.Net.Http;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace Batchwatch;

/// <summary>
/// Handle for one measurement in flight. Returned by
/// <see cref="BatchwatchClient.Track"/>.
/// </summary>
/// <remarks>
/// Implements <see cref="IDisposable"/> so <c>using var t = bw.Track(...)</c>
/// closes the measurement at the end of the block. Disposing twice, or
/// disposing after an explicit <see cref="Done"/>, does nothing.
/// </remarks>
public sealed class Tracking : IDisposable
{
    private readonly BatchwatchClient _bw;
    private readonly Dictionary<string, object?> _body;
    private readonly DateTimeOffset _t0 = DateTimeOffset.UtcNow;
    private readonly Task<string?> _started;
    private long? _inputTokens;
    private int _finished;

    internal Tracking(BatchwatchClient bw, string model, string provider, string mode,
                      int requests, long? inputTokens, string? endpoint)
    {
        _bw = bw;
        _inputTokens = inputTokens;
        _body = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["provider"] = provider,
            ["model"] = model,
            ["mode"] = mode,
            ["requests"] = requests,
            ["endpoint"] = endpoint,
        };

        if (!bw.Enabled)
        {
            _started = Task.FromResult<string?>(null);
            return;
        }

        var start = new Dictionary<string, object?>(_body, StringComparer.Ordinal)
        {
            ["input_tokens"] = inputTokens,
            ["started_at"] = JsonOpts.Iso(_t0),
        };
        _started = StartAsync(BatchwatchClient.Scrub(start));
        // Register it so FlushAsync also waits for the start call.
        bw.Background(async () => await _started.ConfigureAwait(false));
    }

    private async Task<string?> StartAsync(Dictionary<string, object?> body)
    {
        try
        {
            using var r = await _bw.CallAsync("/v1/calls", HttpMethod.Post,
                JsonSerializer.Serialize(body, JsonOpts.Default),
                BatchwatchClient.IdemStart(body)).ConfigureAwait(false);
            await _bw.MaybeDrainSpoolAsync().ConfigureAwait(false);
            if (r is not null && r.RootElement.TryGetProperty("id", out var id))
            {
                return id.GetString();
            }
            return null;
        }
        catch (Exception e)
        {
            _bw.OnError(e);
            return null;
        }
    }

    /// <summary>Update the token count when it is only known after submission.</summary>
    public void Started(long inputTokens) => _inputTokens = inputTokens;

    /// <summary>
    /// Close the measurement.
    /// </summary>
    /// <param name="outputTokens">
    /// Leave it null when you do not know it. It is never defaulted to
    /// zero: zero is a measurement, absence is not, and the server prices
    /// them differently on purpose.
    /// </param>
    /// <param name="status">
    /// One of completed, failed, expired, cancelled, abandoned.
    /// </param>
    /// <param name="ttfbMs">Time to first byte, when it means anything.</param>
    public void Done(long? outputTokens = null, string status = "completed",
                     int? ttfbMs = null)
    {
        if (Interlocked.Exchange(ref _finished, 1) == 1)
        {
            return;
        }

        var end = DateTimeOffset.UtcNow;

        /* The verdict-accuracy measurement (#101): the latest advice for THIS
         * model, attached to the completion. No advice -> empty -> the fields
         * are dropped entirely. */
        var model = _body.TryGetValue("model", out var m) ? m as string : null;
        var advice = model is not null ? _bw.GetAdvice(model)?.OutcomeFields() : null;
        advice ??= new Dictionary<string, object?>(StringComparer.Ordinal);

        var full = new Dictionary<string, object?>(_body, StringComparer.Ordinal)
        {
            ["input_tokens"] = _inputTokens,
            ["output_tokens"] = outputTokens,
            ["status"] = status,
            ["ttfb_ms"] = ttfbMs,
            ["started_at"] = JsonOpts.Iso(_t0),
            ["ended_at"] = JsonOpts.Iso(end),
        };
        foreach (var kv in advice)
        {
            full[kv.Key] = kv.Value;
        }
        var scrubbed = BatchwatchClient.Scrub(full);

        _bw.Background(async () =>
        {
            var id = await _started.ConfigureAwait(false);
            if (id is not null)
            {
                var patchDict = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["status"] = status,
                    ["output_tokens"] = outputTokens,
                    ["ttfb_ms"] = ttfbMs,
                    ["ended_at"] = JsonOpts.Iso(end),
                };
                foreach (var kv in advice)
                {
                    patchDict[kv.Key] = kv.Value;
                }
                var patch = BatchwatchClient.Scrub(patchDict);
                try
                {
                    using var response = await _bw.CallAsync("/v1/calls/" + id, new HttpMethod("PATCH"),
                        JsonSerializer.Serialize(patch, JsonOpts.Default)).ConfigureAwait(false);
                    return;
                }
                catch (Exception e)
                {
                    /* The server already has the start. A spooled resend can
                     * therefore produce a duplicate if the PATCH did reach the
                     * server after all - chosen on purpose: a duplicate can be
                     * seen in the dataset, a lost measurement cannot. */
                    _bw.OnError(e);
                    _bw.SpoolMeasurement(scrubbed);
                    return;
                }
            }

            // The start call never reached the server. Send the whole
            // measurement in one go rather than losing it. The key is derived
            // from the measurement, so a later spool replay of exactly this
            // record carries the SAME key and is deduped (#30).
            try
            {
                using var response = await _bw.CallAsync("/v1/calls/complete", HttpMethod.Post,
                    JsonSerializer.Serialize(scrubbed, JsonOpts.Default),
                    BatchwatchClient.IdemComplete(scrubbed)).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                _bw.OnError(e);
                _bw.SpoolMeasurement(scrubbed);
            }
        });
    }

    /// <summary>
    /// Record the job as not completed. An unfinished wait is not a wait.
    /// </summary>
    public void Failed(string status = "failed") => Done(status: status);

    /// <inheritdoc/>
    public void Dispose() => Done();
}
