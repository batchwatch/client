using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// The idempotency key on submission (#30).
///
/// WHAT IS TESTED: the dataset does not count the same job twice because a
/// client dies and replays its spool.
///
/// The server dedups on an Idempotency-Key. The guard works ONLY if the replay
/// carries the SAME key as the first attempt. A fresh key per send would give
/// two different keys -> no dedup -> the bug is not fixed. So: (a) the key is
/// SET on the write, and (b) it is the SAME when the record is sent again from
/// the spool.
/// </summary>
public class IdempotencyTests
{
    private static string? Key(RecordingHandler.Call call)
        => call.Headers.TryGetValue("idempotency-key", out var v) ? v : null;

    [Fact]
    public async Task Start_call_carries_an_idempotency_key()
    {
        var h = new RecordingHandler();
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h,
        });
        var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
        t.Done(outputTokens: 4519);
        await bw.FlushAsync();

        var start = h.CallsTo("/v1/calls", "POST");
        Assert.NotEmpty(start);
        var key = Key(start[^1]);
        Assert.NotNull(key);
        Assert.StartsWith("bw-start-", key);
    }

    [Fact]
    public async Task Complete_fallback_carries_a_key()
    {
        // No "id" in the /v1/calls response -> the client falls back to complete.
        var h = new RecordingHandler();
        h.Responses["/v1/calls"] = "{}";
        using var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h,
        });
        var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
        t.Done(outputTokens: 4519);
        await bw.FlushAsync();

        var comp = h.CallsTo("/v1/calls/complete", "POST");
        Assert.NotEmpty(comp);
        var key = Key(comp[^1]);
        Assert.NotNull(key);
        Assert.StartsWith("bw-complete-", key);
    }

    [Fact]
    public async Task Replay_from_spool_carries_the_same_key()
    {
        // The core of #30. A record that sits in the spool and is sent twice
        // must carry the SAME key both times, or the server does not dedup.
        var path = Harness.TempPath();
        using (var down = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = Harness.ClosedPort(), Token = "tk_test",
            Timeout = TimeSpan.FromMilliseconds(500), SpoolPath = path,
        }))
        {
            var t = down.Track("gpt-5.6-sol", inputTokens: 100);
            t.Done(outputTokens: 40);
            await down.FlushAsync();
        }
        Assert.Single(Harness.Lines(path));

        // Capture the RAW spool line before the first flush empties the file, so
        // the second client can replay EXACTLY the same fields.
        var rawLine = File.ReadAllText(path).Trim();
        var expected = BatchwatchClient.IdemComplete(new[] { rawLine });
        Assert.NotNull(expected);
        Assert.StartsWith("bw-complete-", expected);

        var h = new RecordingHandler();
        using var up = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, Token = "tk_test",
            SpoolPath = path,
        });
        Assert.Equal(1, await up.FlushSpoolAsync());
        var key1 = Key(h.CallsTo("/v1/calls/complete", "POST")[^1]);
        Assert.Equal(expected, key1);

        // ANOTHER client replays the SAME record (the first response was lost,
        // so the record is still there). The key must be identical.
        var path2 = Harness.TempPath("spool2.jsonl");
        File.WriteAllText(path2, rawLine + "\n");
        var h2 = new RecordingHandler();
        using var again = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h2, Token = "tk_test",
            SpoolPath = path2,
        });
        Assert.Equal(1, await again.FlushSpoolAsync());
        var key2 = Key(h2.CallsTo("/v1/calls/complete", "POST")[^1]);
        Assert.Equal(key1, key2);
    }

    [Fact]
    public void Distinct_same_second_measurements_get_different_start_keys()
    {
        // Regression for the live 409 body_differs collision: started_at is
        // second-resolution, so two DISTINCT same-second measurements of the
        // same provider+model must NOT share a start key, or the server refuses
        // the second write and it is lost. Same key + different body is exactly
        // what the server rejects.
        Dictionary<string, object?> Rec(long inputTokens) => new()
        {
            ["provider"] = "openai", ["model"] = "gpt-5.6-sol", ["mode"] = "batch",
            ["started_at"] = "2026-08-25T10:00:00Z", ["input_tokens"] = inputTokens,
        };

        var ka = BatchwatchClient.IdemStart(Rec(100));
        var kb = BatchwatchClient.IdemStart(Rec(999));

        Assert.StartsWith("bw-start-", ka);
        Assert.StartsWith("bw-start-", kb);
        Assert.NotEqual(ka, kb);

        // An identical body still hashes to the same key (retry / replay dedup).
        Assert.Equal(ka, BatchwatchClient.IdemStart(Rec(100)));
    }

    [Fact]
    public void The_key_is_deterministic_and_server_safe()
    {
        var rec = new Dictionary<string, object?>
        {
            ["provider"] = "openai", ["model"] = "gpt-5.6-sol", ["mode"] = "batch",
            ["started_at"] = "2026-08-25T10:00:00Z", ["ended_at"] = "2026-08-25T10:04:00Z",
            ["status"] = "completed",
        };
        Assert.Equal(BatchwatchClient.IdemStart(rec), BatchwatchClient.IdemStart(rec));
        Assert.Equal(BatchwatchClient.IdemComplete(rec), BatchwatchClient.IdemComplete(rec));

        var line = JsonSerializer.Serialize(rec);
        Assert.Equal(BatchwatchClient.IdemComplete(new[] { line }),
                     BatchwatchClient.IdemComplete(new[] { line }));

        foreach (var k in new[]
                 {
                     BatchwatchClient.IdemStart(rec),
                     BatchwatchClient.IdemComplete(rec),
                     BatchwatchClient.IdemComplete(new[] { line })!,
                 })
        {
            Assert.True(k.Length > 0 && k.Length <= 255);
            foreach (var c in k)
            {
                Assert.True(c >= 0x20 && c != 0x7f, "the key has a control character");
            }
        }
    }
}
