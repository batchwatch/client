using System;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// Subscribing to outcome alerts from the client.
///
/// The server route is per-key: all three calls carry the caller's Bearer token,
/// and with no key there is no one to bind the subscription to. That is why THESE
/// methods do NOT fail open like the measurement path - they throw a clear error,
/// so a user who thinks he subscribed is not left silently without one. The
/// server's row comes back verbatim; keys are never renamed.
/// </summary>
public class SubscriptionTests
{
    /* The server's response shapes, taken verbatim from the documented contract
     * on /v1/subscriptions: POST returns the created row (with a plaintext secret
     * ONLY when the server made it up itself), GET wraps the list in
     * {"subscriptions": [...]}, DELETE answers {id, revoked}. */
    private const string GeneratedSecret = "whsec_the_server_made_this_one_up_once";

    private const string CreatedWebhookRow = """
        {
          "id": 5, "channel": "webhook", "target": "https://example.com/hook",
          "providers": ["openai"], "models": null, "min_severity": "severe",
          "created_at": 111, "has_secret": true,
          "secret": "whsec_the_server_made_this_one_up_once",
          "secret_note": "stored encrypted; shown only here and never again"
        }
        """;

    private const string CreatedSlackRow = """
        {
          "id": 6, "channel": "slack", "target": "https://hooks.slack.com/x",
          "providers": null, "models": null, "min_severity": null,
          "created_at": 222, "has_secret": false
        }
        """;

    private const string ListRow = """
        {
          "subscriptions": [
            { "id": 1, "channel": "webhook", "target": "https://a.example/h",
              "providers": null, "models": null, "min_severity": null,
              "created_at": 1, "last_ok_at": null, "fail_streak": 0, "has_secret": true },
            { "id": 2, "channel": "slack", "target": "https://hooks.slack.com/y",
              "providers": ["openai"], "models": null, "min_severity": "degraded",
              "created_at": 2, "last_ok_at": 9, "fail_streak": 0, "has_secret": false }
          ]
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
    public async Task Subscribe_posts_the_path_and_body_and_returns_the_row()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/subscriptions"] = CreatedWebhookRow;
            using var r = await bw.SubscribeAsync("webhook", "https://example.com/hook",
                                                  providers: "openai", minSeverity: "severe");

            // We got the row back - including the one-time secret the server generated.
            Assert.NotNull(r);
            Assert.Equal(5, r!.RootElement.GetProperty("id").GetInt32());
            Assert.Equal(GeneratedSecret, r.RootElement.GetProperty("secret").GetString());

            var calls = h.CallsTo("/v1/subscriptions", "POST");
            Assert.Single(calls);                       // exactly one POST was sent
            Assert.Equal("/v1/subscriptions", calls[0].Path);
            Assert.Equal("Bearer tk_test", calls[0].Headers["authorization"]);

            // The body is built ONLY from the fields that are not null.
            using var body = JsonDocument.Parse(calls[0].Body);
            var root = body.RootElement;
            Assert.Equal("webhook", root.GetProperty("channel").GetString());
            Assert.Equal("https://example.com/hook", root.GetProperty("target").GetString());
            Assert.Equal("openai", root.GetProperty("providers").GetString());
            Assert.Equal("severe", root.GetProperty("min_severity").GetString());
            Assert.False(root.TryGetProperty("secret", out _), "sent a secret we were not given");
            Assert.False(root.TryGetProperty("models", out _), "sent an omitted field");
        }
    }

    [Fact]
    public async Task Subscribe_slack_without_secret_omits_the_field()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/subscriptions"] = CreatedSlackRow;
            using var r = await bw.SubscribeAsync("slack", "https://hooks.slack.com/x");

            Assert.NotNull(r);
            Assert.Equal("slack", r!.RootElement.GetProperty("channel").GetString());
            Assert.False(r.RootElement.GetProperty("has_secret").GetBoolean());

            // Slack never gets a secret - and we do not send the field either.
            var calls = h.CallsTo("/v1/subscriptions", "POST");
            using var body = JsonDocument.Parse(calls[^1].Body);
            var root = body.RootElement;
            Assert.Equal("slack", root.GetProperty("channel").GetString());
            Assert.Equal("https://hooks.slack.com/x", root.GetProperty("target").GetString());
            Assert.False(root.TryGetProperty("secret", out _));
            Assert.False(root.TryGetProperty("providers", out _));
            Assert.False(root.TryGetProperty("models", out _));
            Assert.False(root.TryGetProperty("min_severity", out _));
        }
    }

    [Fact]
    public async Task Subscriptions_unwraps_the_list()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/subscriptions"] = ListRow;
            var subs = await bw.SubscriptionsAsync();

            // The method unwraps {"subscriptions": [...]} and returns the list itself.
            Assert.Equal(2, subs.Count);
            Assert.Equal(new[] { 1, 2 }, subs.Select(s => s.GetProperty("id").GetInt32()).ToArray());

            var calls = h.CallsTo("/v1/subscriptions", "GET");
            Assert.Single(calls);
            Assert.Equal("Bearer tk_test", calls[0].Headers["authorization"]);
        }
    }

    [Fact]
    public async Task Subscriptions_is_empty_when_none_exist()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/subscriptions"] = "{\"subscriptions\":[]}";
            var subs = await bw.SubscriptionsAsync();
            Assert.Empty(subs);
        }
    }

    [Fact]
    public async Task Unsubscribe_deletes_by_id()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/subscriptions/7"] = "{\"id\":7,\"revoked\":true}";
            using var r = await bw.UnsubscribeAsync(7);

            Assert.NotNull(r);
            Assert.Equal(7, r!.RootElement.GetProperty("id").GetInt32());
            Assert.True(r.RootElement.GetProperty("revoked").GetBoolean());

            var calls = h.CallsTo("/v1/subscriptions/7", "DELETE");
            Assert.Single(calls);                       // exactly one DELETE was sent
            Assert.Equal("/v1/subscriptions/7", calls[0].Path);
            Assert.Equal("Bearer tk_test", calls[0].Headers["authorization"]);
        }
    }

    [Fact]
    public async Task Without_a_token_all_three_throw_and_nothing_is_called()
    {
        // No silent no-op: subscribing is an authed action, so with no key we say
        // it out loud rather than pretending - and the throw comes BEFORE the
        // network is ever touched.
        var (bw, h) = Client(token: null);
        using (bw)
        {
            Assert.Null(bw.Token);

            await Assert.ThrowsAsync<BatchwatchAuthError>(
                () => bw.SubscribeAsync("webhook", "https://example.com/hook"));
            await Assert.ThrowsAsync<BatchwatchAuthError>(() => bw.SubscriptionsAsync());
            await Assert.ThrowsAsync<BatchwatchAuthError>(() => bw.UnsubscribeAsync(7));

            Assert.Empty(h.Calls);
        }
    }
}
