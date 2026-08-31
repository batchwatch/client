using System;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// Reading back the caller's OWN contributions from the client.
///
/// <c>GET /v1/calls/mine</c> and <c>GET /v1/keys/current</c> are both per-key
/// routes: they carry the caller's Bearer token, and with no key there is no
/// one whose calls to read. So - unlike the measurement path, which fails open -
/// they do NOT fail open: with no key they throw <see cref="BatchwatchAuthError"/>
/// and never touch the network. The server's row comes back verbatim; keys are
/// never renamed.
/// </summary>
public class ReadOwnTests
{
    /* The server's reply shapes, taken verbatim from the documented contract.
     * /v1/calls/mine returns { label, count, next, calls, note } with a full
     * measurement row per entry; /v1/keys/current returns the tier/quota row. */
    private const string MineRow = """
        {
          "label": "prod-pipeline",
          "count": 2,
          "next": "/v1/calls/mine?after=1787666964&limit=2",
          "calls": [
            {
              "id": "c_0000000000000000000000001", "mode": "batch", "provider": "openai",
              "model": "gpt-5.6-sol", "endpoint": null, "requests": 1,
              "input_tokens": 9720, "output_tokens": 512,
              "started_client": "2026-08-01T00:00:00Z", "ended_client": "2026-08-01T00:05:00Z",
              "started_server": 1787666900, "ended_server": 1787667200,
              "status": "completed", "ttfb_ms": null, "region": "us", "source": "client",
              "excluded": false, "clock_skew_s": 0, "provider_job_id": null,
              "started_at": "2026-08-01T00:00:00Z", "ended_at": "2026-08-01T00:05:00Z",
              "duration_s": 300
            }
          ],
          "note": "your own contributed measurements; there is no per-id route"
        }
        """;

    private const string KeyRow = """
        {
          "label": "prod-pipeline", "tier": "contributor", "contributing": true,
          "recent_measurements": 42, "required": 10, "window_days": 7, "delayed_by_s": 0,
          "live": true,
          "quota": { "calls_used": 42, "calls_limit": 1000, "calls_left": 958, "window": "1h" }
        }
        """;

    private static (BatchwatchClient, RecordingHandler) Client(string? token = "tk_test")
    {
        var h = new RecordingHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, Token = token, SpoolEnabled = false,
        });
        return (bw, h);
    }

    [Fact]
    public async Task MyCalls_gets_calls_mine_with_bearer_auth_and_returns_the_row_verbatim()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/calls/mine"] = MineRow;
            using var r = await bw.MyCallsAsync();

            // The row comes back untouched - keys are never renamed.
            Assert.NotNull(r);
            var root = r!.RootElement;
            Assert.Equal("prod-pipeline", root.GetProperty("label").GetString());
            Assert.Equal(2, root.GetProperty("count").GetInt32());
            Assert.Equal("/v1/calls/mine?after=1787666964&limit=2",
                         root.GetProperty("next").GetString());
            var call0 = root.GetProperty("calls")[0];
            Assert.Equal("c_0000000000000000000000001", call0.GetProperty("id").GetString());
            Assert.Equal(9720, call0.GetProperty("input_tokens").GetInt64());
            Assert.Equal(300, call0.GetProperty("duration_s").GetInt32());
            Assert.Equal("your own contributed measurements; there is no per-id route",
                         root.GetProperty("note").GetString());

            var calls = h.CallsTo("/v1/calls/mine", "GET");
            Assert.Single(calls);                       // exactly one GET was sent
            Assert.Equal("/v1/calls/mine", calls[0].Path);   // no query when unset
            Assert.Equal("Bearer tk_test", calls[0].Headers["authorization"]);
        }
    }

    [Fact]
    public async Task MyCalls_turns_after_and_limit_into_query_params_and_omits_them_otherwise()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/calls/mine"] = MineRow;

            // No args - no query string at all.
            (await bw.MyCallsAsync())?.Dispose();
            // Both args present - both become query params, in order.
            (await bw.MyCallsAsync(after: 1787666964, limit: 2))?.Dispose();
            // limit alone leads with '?', not '&'.
            (await bw.MyCallsAsync(limit: 50))?.Dispose();

            var calls = h.CallsTo("/v1/calls/mine", "GET");
            Assert.Equal(3, calls.Count);
            Assert.Equal("/v1/calls/mine", calls[0].Path);
            Assert.Equal("/v1/calls/mine?after=1787666964&limit=2", calls[1].Path);
            Assert.Equal("/v1/calls/mine?limit=50", calls[2].Path);
        }
    }

    [Fact]
    public async Task KeyStatus_gets_keys_current_with_bearer_auth_and_returns_the_row_verbatim()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/keys/current"] = KeyRow;
            using var r = await bw.KeyStatusAsync();

            Assert.NotNull(r);
            var root = r!.RootElement;
            Assert.Equal("contributor", root.GetProperty("tier").GetString());
            Assert.True(root.GetProperty("contributing").GetBoolean());
            Assert.Equal(42, root.GetProperty("recent_measurements").GetInt32());
            Assert.Equal(958, root.GetProperty("quota").GetProperty("calls_left").GetInt32());
            Assert.Equal("1h", root.GetProperty("quota").GetProperty("window").GetString());

            var calls = h.CallsTo("/v1/keys/current", "GET");
            Assert.Single(calls);
            Assert.Equal("/v1/keys/current", calls[0].Path);
            Assert.Equal("Bearer tk_test", calls[0].Headers["authorization"]);
        }
    }

    [Fact]
    public async Task Without_a_token_both_throw_and_nothing_is_called()
    {
        // No silent no-op: reading your own calls is an authed action, so with
        // no key we say it out loud rather than returning an empty answer - and
        // the throw comes BEFORE the network is ever touched.
        var (bw, h) = Client(token: null);
        using (bw)
        {
            Assert.Null(bw.Token);

            await Assert.ThrowsAsync<BatchwatchAuthError>(() => bw.MyCallsAsync());
            await Assert.ThrowsAsync<BatchwatchAuthError>(() => bw.MyCallsAsync(after: 1, limit: 2));
            await Assert.ThrowsAsync<BatchwatchAuthError>(() => bw.KeyStatusAsync());

            Assert.Empty(h.Calls);
        }
    }
}
