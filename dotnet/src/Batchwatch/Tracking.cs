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
    private readonly Dictionary<string, object?> _krop;
    private readonly DateTimeOffset _t0 = DateTimeOffset.UtcNow;
    private readonly Task<string?> _startet;
    private long? _inputTokens;
    private int _afsluttet;

    internal Tracking(BatchwatchClient bw, string model, string provider, string mode,
                      int requests, long? inputTokens, string? endpoint)
    {
        _bw = bw;
        _inputTokens = inputTokens;
        _krop = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["provider"] = provider,
            ["model"] = model,
            ["mode"] = mode,
            ["requests"] = requests,
            ["endpoint"] = endpoint,
        };

        if (!bw.Enabled)
        {
            _startet = Task.FromResult<string?>(null);
            return;
        }

        var start = new Dictionary<string, object?>(_krop, StringComparer.Ordinal)
        {
            ["input_tokens"] = inputTokens,
            ["started_at"] = JsonOpts.Iso(_t0),
        };
        _startet = StartAsync(BatchwatchClient.Rens(start));
        // Registrer den, saa FlushAsync ogsaa venter paa start-kaldet.
        bw.Baggrund(async () => await _startet.ConfigureAwait(false));
    }

    private async Task<string?> StartAsync(Dictionary<string, object?> krop)
    {
        try
        {
            using var r = await _bw.KaldAsync("/v1/calls", HttpMethod.Post,
                JsonSerializer.Serialize(krop, JsonOpts.Default)).ConfigureAwait(false);
            await _bw.MaaskeToemSpoolAsync().ConfigureAwait(false);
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
        if (Interlocked.Exchange(ref _afsluttet, 1) == 1)
        {
            return;
        }

        var slut = DateTimeOffset.UtcNow;
        var fuld = new Dictionary<string, object?>(_krop, StringComparer.Ordinal)
        {
            ["input_tokens"] = _inputTokens,
            ["output_tokens"] = outputTokens,
            ["status"] = status,
            ["ttfb_ms"] = ttfbMs,
            ["started_at"] = JsonOpts.Iso(_t0),
            ["ended_at"] = JsonOpts.Iso(slut),
        };
        var renset = BatchwatchClient.Rens(fuld);

        _bw.Baggrund(async () =>
        {
            var id = await _startet.ConfigureAwait(false);
            if (id is not null)
            {
                var patch = BatchwatchClient.Rens(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["status"] = status,
                    ["output_tokens"] = outputTokens,
                    ["ttfb_ms"] = ttfbMs,
                    ["ended_at"] = JsonOpts.Iso(slut),
                });
                try
                {
                    using var svar = await _bw.KaldAsync("/v1/calls/" + id, new HttpMethod("PATCH"),
                        JsonSerializer.Serialize(patch, JsonOpts.Default)).ConfigureAwait(false);
                    return;
                }
                catch (Exception e)
                {
                    /* Serveren har allerede starten. En spoolet
                     * genindsendelse kan derfor give en dublet hvis
                     * PATCH'en naaede frem alligevel - valgt med vilje: en
                     * dublet kan ses i datasaettet, en tabt maaling kan
                     * ikke. */
                    _bw.OnError(e);
                    _bw.SpoolMaaling(renset);
                    return;
                }
            }

            // Start-kaldet naaede aldrig frem. Send hele maalingen paa een
            // gang i stedet for at tabe den.
            try
            {
                using var svar = await _bw.KaldAsync("/v1/calls/complete", HttpMethod.Post,
                    JsonSerializer.Serialize(renset, JsonOpts.Default)).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                _bw.OnError(e);
                _bw.SpoolMaaling(renset);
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
