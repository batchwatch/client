using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// The spool: measurements are not lost because the network was down.
///
/// A measurement is exactly the most interesting when things are failing, so
/// that is also exactly where a client without a spool loses what you would
/// have wanted to know.
/// </summary>
public class SpoolTests
{
    private static BatchwatchClient Down(string path) => new(new BatchwatchOptions
    {
        BaseUrl = Harness.ClosedPort(),
        Token = "tk_test",
        Timeout = TimeSpan.FromMilliseconds(500),
        SpoolPath = path,
    });

    [Fact]
    public async Task The_measurement_lands_on_disk_when_the_server_is_down()
    {
        var path = Harness.TempPath();
        using (var bw = Down(path))
        {
            var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
            t.Done(outputTokens: 4519);
            await bw.FlushAsync();
        }

        var records = Harness.Lines(path);
        Assert.Single(records);
        var p = records[0].RootElement;
        // The whole measurement must be there - otherwise /v1/calls/complete
        // cannot accept it later.
        Assert.Equal("gpt-5.6-sol", p.GetProperty("model").GetString());
        Assert.Equal("openai", p.GetProperty("provider").GetString());
        Assert.Equal("batch", p.GetProperty("mode").GetString());
        Assert.Equal(9720, p.GetProperty("input_tokens").GetInt64());
        Assert.Equal(4519, p.GetProperty("output_tokens").GetInt64());
        Assert.Equal("completed", p.GetProperty("status").GetString());
        Assert.EndsWith("Z", p.GetProperty("started_at").GetString());
        Assert.EndsWith("Z", p.GetProperty("ended_at").GetString());
    }

    [Fact]
    public async Task The_spooled_records_are_sent_later()
    {
        var path = Harness.TempPath();
        using (var down = Down(path))
        {
            for (var i = 0; i < 3; i++)
            {
                var t = down.Track("gpt-5.6-sol", inputTokens: 100);
                t.Done(outputTokens: 40);
            }
            await down.FlushAsync();
        }
        Assert.Equal(3, Harness.Lines(path).Count);

        var h = new RecordingHandler();
        using var up = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, Token = "tk_test",
            SpoolPath = path,
        });
        Assert.Equal(3, await up.FlushSpoolAsync());

        var calls = h.CallsTo("/v1/calls/complete", "POST");
        Assert.Single(calls);
        using var d = JsonDocument.Parse(calls[0].Body);
        Assert.Equal(JsonValueKind.Array, d.RootElement.ValueKind);
        Assert.Equal(3, d.RootElement.GetArrayLength());
        Assert.Equal("Bearer tk_test", calls[0].Headers["authorization"]);
        Assert.False(File.Exists(path));
        Assert.False(File.Exists(path + ".pending"));
    }

    [Fact]
    public async Task A_failed_send_loses_nothing()
    {
        var path = Harness.TempPath();
        var s = new Spool(path);
        s.Append(new Dictionary<string, object?> { ["model"] = "m", ["input_tokens"] = 1 });
        s.Append(new Dictionary<string, object?> { ["model"] = "m", ["input_tokens"] = 2 });

        using var bw = Down(path);
        Assert.Equal(0, await bw.FlushSpoolAsync());
        Assert.Equal(2, Harness.Lines(path + ".pending").Count);
        // ... and the next attempt picks them up again.
        Assert.Equal(2, new Spool(path).Size());
    }

    [Fact]
    public async Task Without_a_token_nothing_is_spooled()
    {
        // /v1/calls/complete needs a key. A file we can never send is not data
        // safety, it is a disk leak - so we leave it alone.
        var path = Harness.TempPath();
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = Harness.ClosedPort(),
            Timeout = TimeSpan.FromMilliseconds(500),
            SpoolPath = path,
        });
        Assert.Null(bw.Spool);
        var t = bw.Track("gpt-5.6-sol", inputTokens: 10);
        t.Done(outputTokens: 5);
        await bw.FlushAsync();
        Assert.False(File.Exists(path));
    }

    [Fact]
    public void The_spool_has_a_ceiling()
    {
        // A week-long outage must not fill the user's disk.
        var path = Harness.TempPath();
        var s = new Spool(path, maxBytes: 100);
        Assert.True(s.Append(new Dictionary<string, object?> { ["model"] = new string('m', 150) }));
        Assert.False(s.Append(new Dictionary<string, object?> { ["model"] = "one more" }));
        Assert.Single(Harness.Lines(path));
    }

    [Fact]
    public void A_half_line_after_a_crash_does_not_cost_the_rest()
    {
        var path = Harness.TempPath();
        var s = new Spool(path);
        s.Append(new Dictionary<string, object?> { ["model"] = "a" });
        File.AppendAllText(path, "{\"model\": \"b\", \"inp");     // crash mid-write
        s.Append(new Dictionary<string, object?> { ["model"] = "c" });

        var records = s.Take();
        Assert.Equal(2, records.Count);
        Assert.Contains("\"a\"", records[0], StringComparison.Ordinal);
        Assert.Contains("\"c\"", records[1], StringComparison.Ordinal);
    }

    [Fact]
    public void Concurrent_completions_do_not_lose_measurements()
    {
        /* Regression test for a bug that was there - found in the Python
         * client, where three concurrent completions produced two lines:
         * "find the end of the file, write" is not atomic. */
        var path = Harness.TempPath();
        var s = new Spool(path);
        Parallel.For(0, 40, i =>
            s.Append(new Dictionary<string, object?>
            {
                ["model"] = "gpt-5.6-sol", ["input_tokens"] = i,
            }));

        var records = Harness.Lines(path);
        Assert.Equal(40, records.Count);
        var set = new HashSet<long>();
        foreach (var p in records)
        {
            set.Add(p.RootElement.GetProperty("input_tokens").GetInt64());
        }
        Assert.Equal(40, set.Count);
    }

    [Fact]
    public async Task It_drains_itself_when_the_network_comes_back()
    {
        /* The user who never calls FlushSpoolAsync must also get their data
         * sent. We try right after a successful call - because that is when we
         * KNOW the network is up. */
        var path = Harness.TempPath();
        new Spool(path).Append(new Dictionary<string, object?>
        {
            ["provider"] = "openai", ["model"] = "gpt-5.6-sol", ["mode"] = "batch",
            ["input_tokens"] = 100, ["output_tokens"] = null, ["status"] = "completed",
            ["started_at"] = "2026-08-25T10:00:00Z", ["ended_at"] = "2026-08-25T10:04:00Z",
        });

        var h = new RecordingHandler();
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, Token = "tk_test",
            SpoolPath = path,
        });
        var t = bw.Track("gpt-5.6-sol", inputTokens: 10);
        t.Done(outputTokens: 5);
        await bw.FlushAsync();

        Assert.NotEmpty(h.CallsTo("/v1/calls/complete", "POST"));
        Assert.False(File.Exists(path));
    }

    [Fact]
    public void Scrub_drops_everything_off_the_list()
    {
        // The unit test on the barrier itself. Scrub is the place to point at
        // when someone asks how we know a prompt cannot escape.
        var outBody = BatchwatchClient.Scrub(new Dictionary<string, object?>
        {
            ["model"] = "m",
            ["prompt"] = "SECRET-PROMPT",
            ["messages"] = "SECRET-COMPLETION",
            ["input_tokens"] = 5,
        });
        Assert.Equal(2, outBody.Count);
        Assert.Equal("m", outBody["model"]);
        Assert.Equal(5, outBody["input_tokens"]);
    }
}
