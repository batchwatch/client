using System;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// The client sends times and token counts. Never a prompt, never a response.
///
/// And: output_tokens defaults to null, NEVER 0. Zero is a measurement,
/// absence is not, and the server prices them differently on purpose - output
/// costs five to six times as much as input, so a default of zero gives a
/// systematically too-low saving that nobody can see.
/// </summary>
public class NoContentTests
{
    private const string SecretPrompt = "SECRET-PROMPT-customer-record-ssn-0101781234";
    private const string SecretCompletion = "SECRET-COMPLETION-the-diagnosis-is-confidential";

    private static (BatchwatchClient, RecordingHandler) Client()
    {
        var h = new RecordingHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, SpoolEnabled = false,
        });
        return (bw, h);
    }

    [Fact]
    public async Task No_prompt_or_response_leaves_the_machine()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var prompt = SecretPrompt;            // the user's data, in their own code
            var completion = SecretCompletion;
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: completion.Split('-').Length);
            await bw.FlushAsync();

            var all = h.EverythingWeReceived();
            Assert.DoesNotContain(SecretPrompt, all, StringComparison.Ordinal);
            Assert.DoesNotContain(SecretCompletion, all, StringComparison.Ordinal);
            Assert.DoesNotContain(prompt, all, StringComparison.Ordinal);

            // Positive control: the recorder WORKS. Without this the test above
            // would also pass if the client had sent nothing at all.
            Assert.Contains("gpt-5.6-sol", all, StringComparison.Ordinal);
            Assert.Contains("9720", all, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task The_body_contains_only_allowed_fields()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720,
                             endpoint: "/v1/chat/completions");
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();

            var calls = h.CallsTo("/v1/calls");
            Assert.NotEmpty(calls);               // otherwise the test proves nothing
            foreach (var c in calls)
            {
                using var d = JsonDocument.Parse(c.Body);
                foreach (var field in d.RootElement.EnumerateObject())
                {
                    Assert.True(BatchwatchClientAccess.IsAllowed(field.Name),
                                "unknown field sent: " + field.Name);
                }
            }
        }
    }

    [Fact]
    public async Task The_start_request_carries_the_measured_values()
    {
        // "Builds a correct request": the start POST /v1/calls must carry
        // exactly the values the caller passed to Track(), in the shape the
        // server expects.
        var (bw, h) = Client();
        using (bw)
        {
            var t = bw.Track("gpt-5.6-sol", provider: "anthropic", mode: "batch",
                             requests: 3, inputTokens: 9720,
                             endpoint: "/v1/chat/completions");
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();

            var start = h.CallsTo("/v1/calls", "POST");
            Assert.NotEmpty(start);
            using var d = JsonDocument.Parse(start[0].Body);
            var root = d.RootElement;
            Assert.Equal("gpt-5.6-sol", root.GetProperty("model").GetString());
            Assert.Equal("anthropic", root.GetProperty("provider").GetString());
            Assert.Equal("batch", root.GetProperty("mode").GetString());
            Assert.Equal(3, root.GetProperty("requests").GetInt32());
            Assert.Equal(9720, root.GetProperty("input_tokens").GetInt64());
            Assert.Equal("/v1/chat/completions", root.GetProperty("endpoint").GetString());
            Assert.EndsWith("Z", root.GetProperty("started_at").GetString());
        }
    }

    [Fact]
    public async Task Output_tokens_is_null_when_it_is_unknown()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done();                              // we do not know them
            await bw.FlushAsync();

            var patch = h.CallsTo("/v1/calls/c_", "PATCH");
            Assert.NotEmpty(patch);
            using var d = JsonDocument.Parse(patch[patch.Count - 1].Body);
            Assert.True(d.RootElement.TryGetProperty("output_tokens", out var v),
                        "the field was dropped entirely");
            Assert.Equal(JsonValueKind.Null, v.ValueKind);
        }
    }

    [Fact]
    public async Task Output_tokens_zero_is_sent_as_zero()
    {
        // Zero is a valid measured number. We must not turn it into absence.
        var (bw, h) = Client();
        using (bw)
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: 0);
            await bw.FlushAsync();

            var patch = h.CallsTo("/v1/calls/c_", "PATCH");
            using var d = JsonDocument.Parse(patch[patch.Count - 1].Body);
            Assert.Equal(0, d.RootElement.GetProperty("output_tokens").GetInt64());
        }
    }

    [Fact]
    public async Task Advice_omits_output_tokens_when_they_are_not_given()
    {
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/should-i-batch"] = "{\"verdict\":\"run_batch\"}";
            Assert.True(await bw.ShouldBatchAsync("gpt-5.6-sol",
                new AdviceOptions { MaxWait = "15m" }));

            var path = h.CallsTo("/v1/should-i-batch")[0].Path;
            Assert.DoesNotContain("output_tokens", path, StringComparison.Ordinal);
            Assert.Contains("max_wait=15m", path, StringComparison.Ordinal);

            // Positive control on the query building itself.
            (await bw.AdviceAsync("gpt-5.6-sol", new AdviceOptions { OutputTokens = 4519 }))?.Dispose();
            var everything = h.CallsTo("/v1/should-i-batch");
            Assert.Contains("output_tokens=4519", everything[everything.Count - 1].Path,
                            StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task A_spooled_measurement_also_keeps_null()
    {
        // The null must also survive the trip to disk.
        var path = Harness.TempPath();
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = Harness.ClosedPort(),
            Token = "tk_test",
            Timeout = TimeSpan.FromMilliseconds(500),
            SpoolPath = path,
        });
        var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
        t.Done();
        await bw.FlushAsync();

        var records = Harness.Lines(path);
        Assert.Single(records);
        Assert.Equal(JsonValueKind.Null,
                     records[0].RootElement.GetProperty("output_tokens").ValueKind);
    }
}

/// <summary>
/// The list of allowed fields is internal. The test needs to see it without
/// it becoming part of the public API.
/// </summary>
internal static class BatchwatchClientAccess
{
    public static bool IsAllowed(string field) => BatchwatchClient.AllowedFields.Contains(field);
}
