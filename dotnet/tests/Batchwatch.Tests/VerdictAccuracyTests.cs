using System;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// Verdict-accuracy measurement (#101): the advice we gave is attached to the
/// later completion.
///
/// So the server can later show "our p90 held X% of the time", the client has
/// to remember what it recommended - and attach it to the completion of the
/// SAME job. The correlation is a documented approximation:
/// last-advice-per-model.
///
/// No new PII: only the model, the times we already send, and the numbers we
/// got back from the server. If we have no advice we attach nothing - and
/// certainly not an invented zero.
/// </summary>
public class VerdictAccuracyTests
{
    // should-i-batch response with real percentiles to quote.
    private const string AdviceResponse =
        "{\"verdict\":\"run_batch\",\"p50_s\":1234.0,\"p90_s\":5678.0,\"p95_s\":9000.0}";

    private static (BatchwatchClient, RecordingHandler) Client()
    {
        var h = new RecordingHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, SpoolEnabled = false,
        });
        return (bw, h);
    }

    private static JsonElement LastCompletion(RecordingHandler h)
    {
        var calls = h.CallsTo("/v1/calls/c_", "PATCH");
        Assert.NotEmpty(calls);                    // otherwise the test proves nothing
        return JsonDocument.Parse(calls[^1].Body).RootElement;
    }

    [Fact]
    public async Task The_completion_carries_the_advice_after_ShouldBatch()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/should-i-batch"] = AdviceResponse;
            Assert.True(await bw.ShouldBatchAsync("gpt-5.6-sol", new AdviceOptions { MaxWait = "15m" }));

            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();

            var body = LastCompletion(h);
            Assert.True(body.GetProperty("acted_verdict").GetBoolean());
            Assert.Equal(900.0, body.GetProperty("deadline_s").GetDouble());   // 15m -> 900 s
            Assert.Equal(5678.0, body.GetProperty("quoted_p90_s").GetDouble());
            Assert.Equal(1234.0, body.GetProperty("quoted_p50_s").GetDouble()); // optional, but sent
        }
    }

    [Fact]
    public async Task A_completion_without_prior_advice_carries_nothing()
    {
        var (bw, h) = Client();
        using (bw)
        {
            // No ShouldBatch for this model first.
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();

            var body = LastCompletion(h);
            foreach (var field in new[] { "acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s" })
            {
                Assert.False(body.TryGetProperty(field, out _), $"attached {field} with no advice");
            }
        }
    }

    [Fact]
    public async Task The_advice_is_per_model()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/should-i-batch"] = AdviceResponse;
            await bw.ShouldBatchAsync("gpt-5.6-sol", new AdviceOptions { MaxWait = "15m" });

            // Complete a COMPLETELY different model - it has no advice.
            var t = bw.Track("claude-4-haiku", inputTokens: 100);
            t.Done(outputTokens: 50);
            await bw.FlushAsync();

            var body = LastCompletion(h);
            Assert.False(body.TryGetProperty("acted_verdict", out _), "advice leaked across models");
        }
    }

    [Fact]
    public async Task Run_sync_gives_acted_verdict_false()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/should-i-batch"] = "{\"verdict\":\"run_sync\",\"p50_s\":12.0,\"p90_s\":34.0}";
            Assert.False(await bw.ShouldBatchAsync("gpt-5.6-sol", new AdviceOptions { MaxWait = "5m" }));

            var t = bw.Track("gpt-5.6-sol", inputTokens: 10);
            t.Done(outputTokens: 5);
            await bw.FlushAsync();

            var body = LastCompletion(h);
            Assert.False(body.GetProperty("acted_verdict").GetBoolean());
            Assert.Equal(300.0, body.GetProperty("deadline_s").GetDouble());
            Assert.Equal(34.0, body.GetProperty("quoted_p90_s").GetDouble());
        }
    }

    [Fact]
    public async Task A_missing_percentile_is_dropped_not_invented()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/should-i-batch"] = "{\"verdict\":\"run_batch\",\"p50_s\":7.0}";
            await bw.ShouldBatchAsync("gpt-5.6-sol", new AdviceOptions { MaxWait = "15m" });

            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();

            var body = LastCompletion(h);
            Assert.True(body.GetProperty("acted_verdict").GetBoolean());
            Assert.Equal(7.0, body.GetProperty("quoted_p50_s").GetDouble());
            Assert.False(body.TryGetProperty("quoted_p90_s", out _), "invented a missing p90");
        }
    }

    [Theory]
    [InlineData("15m", 900.0)]
    [InlineData("1h", 3600.0)]
    [InlineData("30s", 30.0)]
    [InlineData("2d", 172800.0)]
    [InlineData("45", 45.0)]        // bare number = seconds
    public void Seconds_reads_the_units(string input, double expected)
    {
        Assert.Equal(expected, BatchwatchClient.Seconds(input));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("garbage")]         // unreadable -> null, not a guess
    public void Seconds_returns_null_on_the_unreadable(string? input)
    {
        Assert.Null(BatchwatchClient.Seconds(input));
    }

    [Fact]
    public void The_advice_fields_are_on_the_allowlist()
    {
        foreach (var field in new[] { "acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s" })
        {
            Assert.Contains(field, BatchwatchClient.AllowedFields);
        }
    }
}
