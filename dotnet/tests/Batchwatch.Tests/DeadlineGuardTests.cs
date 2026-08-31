using System;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// The deadline guard (#178): shift a job to sync when it hits the deadline.
///
/// The high-level <c>bw.Batch(...)</c> job takes two callables - the batch-create
/// and the synchronous fallback - and runs them itself. If the batch does not
/// finish by the deadline, the guard cancels it, runs the fallback, returns that
/// result, and reports the outcome down the existing #101 accuracy path. The
/// tests use a FAKE batch handle we control, plus a fake clock/sleep so no real
/// time passes. The outcome report lands on the recording handler as a PATCH to
/// /v1/calls/&lt;id&gt;, so we assert it on the bytes the client actually sent.
/// </summary>
public class DeadlineGuardTests
{
    private static (BatchwatchClient, RecordingHandler) Client()
    {
        var h = new RecordingHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, SpoolEnabled = false,
        });
        return (bw, h);
    }

    /// <summary>The last completion measurement the client sent, or null. The
    /// completion is a PATCH to /v1/calls/&lt;id&gt;.</summary>
    private static JsonElement? Outcome(RecordingHandler h)
    {
        var patches = h.CallsTo("/v1/calls/c_", "PATCH");
        return patches.Count == 0 ? null : JsonDocument.Parse(patches[^1].Body).RootElement;
    }

    // --------------------------------------------------------- duration parse

    [Theory]
    [InlineData("15m", 900.0)]
    [InlineData("6h", 21600.0)]
    [InlineData("30s", 30.0)]
    [InlineData("2d", 172800.0)]
    [InlineData("45", 45.0)]        // a bare number is seconds
    public void Deadline_parses_duration_strings(string input, double expected)
    {
        // The job reuses the client's ONE seconds parser (no second parser).
        Assert.Equal(expected, BatchwatchClient.Seconds(input));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("fifteen minutes")]     // unreadable -> no guard, not a guess (rule #30)
    public void An_unparseable_deadline_is_no_guard(string? input)
    {
        Assert.Null(BatchwatchClient.Seconds(input));
    }

    // ------------------------------------------------------- completes in time

    [Fact]
    public async Task Completes_in_time_returns_the_batch_result_no_fallback()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var batch = new SteppingBatch(doneAfter: 1);       // done on the first poll
            var fallbackRan = 0;
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "15m",
                // Drive terminality by poll-count: SteppingBatch only advances in
                // Poll(), so we MUST wire the poll hook to it. The default hook reads
                // .Status via reflection WITHOUT stepping, so it would read
                // "in_progress" forever and the loop would poll until the real 15m
                // deadline - a hang, not a test. (This is why the fake-clock tests
                // below, whose deadline fires in fake time, never needed it, and why
                // the first real-clock test to run hung the whole suite.)
                Poll = _ => batch.Poll(),
                OnDeadline = () => { fallbackRan++; return "SYNC RESULT"; },
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            var result = await job.ResultAsync();

            Assert.Same(batch, result);                        // the completed handle
            Assert.Equal(0, fallbackRan);                      // the fallback never ran
            Assert.False(batch.Cancelled);                     // and nothing was cancelled
            Assert.False(job.FellBack);
        }
    }

    [Fact]
    public async Task Completes_in_time_reports_a_run_batch_hit()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var batch = new SteppingBatch(doneAfter: 1);
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "15m",
                Poll = _ => batch.Poll(),          // step the fake; the default hook does not
                OnDeadline = () => "SYNC",
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            await job.ResultAsync();
            await bw.FlushAsync();

            var body = Outcome(h);
            Assert.NotNull(body);                              // otherwise the test proves nothing
            Assert.True(body!.Value.GetProperty("acted_verdict").GetBoolean());
            Assert.Equal(900.0, body.Value.GetProperty("deadline_s").GetDouble());
        }
    }

    // --------------------------------------------------------------- deadline

    [Fact]
    public async Task Deadline_fires_cancels_runs_fallback_returns_its_result()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: int.MaxValue);   // never completes
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "0.2s",
                OnDeadline = () => "SYNC FALLBACK RESULT",
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                PollBase = 0.05, PollFloor = 0.05, PollJitter = 0.0,
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            var result = await job.ResultAsync();

            Assert.Equal("SYNC FALLBACK RESULT", result);
            Assert.True(batch.Cancelled, "the batch was not cancelled on fallback");
            Assert.True(job.FellBack);
        }
    }

    [Fact]
    public async Task Deadline_fallback_reports_a_run_sync_outcome()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: int.MaxValue);
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "0.2s",
                OnDeadline = () => "SYNC",
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                PollBase = 0.05, PollFloor = 0.05, PollJitter = 0.0,
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            await job.ResultAsync();
            await bw.FlushAsync();

            var body = Outcome(h);
            Assert.NotNull(body);
            Assert.False(body!.Value.GetProperty("acted_verdict").GetBoolean(),
                         "a fallback is a run_sync outcome");
            Assert.Equal(0.2, body.Value.GetProperty("deadline_s").GetDouble());
        }
    }

    [Fact]
    public async Task A_failed_batch_falls_back_too()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var batch = new SteppingBatch(doneAfter: 1, finalStatus: "failed");
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "15m",
                Poll = _ => batch.Poll(),          // step the fake to terminal (failed)
                OnDeadline = () => "SYNC AFTER FAIL",
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            var result = await job.ResultAsync();

            Assert.Equal("SYNC AFTER FAIL", result);
            Assert.True(job.FellBack);
        }
    }

    // ------------------------------------------------------------ async fallback

    [Fact]
    public async Task An_async_fallback_is_awaited()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var batch = new SteppingBatch(doneAfter: 1, finalStatus: "failed");
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "15m",
                Poll = _ => batch.Poll(),          // step the fake to terminal (failed)
                OnDeadlineAsync = async () =>
                {
                    await Task.Yield();
                    return "ASYNC SYNC RESULT";
                },
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            var result = await job.ResultAsync();

            Assert.Equal("ASYNC SYNC RESULT", result);
            Assert.True(job.FellBack);
        }
    }

    // --------------------------------------------------------------- misuse

    [Fact]
    public async Task Result_before_submit_is_a_loud_error()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "15m", OnDeadline = () => "X",
            });
            await Assert.ThrowsAsync<BatchJobError>(() => job.ResultAsync());
        }
    }

    [Fact]
    public async Task Deadline_with_no_fallback_is_a_loud_error()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: int.MaxValue);
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "0.1s",
                OnDeadline = null,               // nothing to fall back to
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                PollBase = 0.02, PollFloor = 0.02, PollJitter = 0.0,
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            await Assert.ThrowsAsync<BatchJobError>(() => job.ResultAsync());
        }
    }

    [Fact]
    public void Double_submit_is_a_loud_error()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions { OnDeadline = () => "X" });
            job.Submit(() => new SteppingBatch(doneAfter: 1));
            Assert.Throws<BatchJobError>(() => job.Submit(() => new SteppingBatch(doneAfter: 1)));
        }
    }

    // ------------------------------------------------------------ idempotency

    [Fact]
    public async Task Result_is_idempotent()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: int.MaxValue);
            var fallback = 0;
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "0.2s",
                OnDeadline = () => { fallback++; return "SYNC"; },
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                PollBase = 0.05, PollFloor = 0.05, PollJitter = 0.0,
                UseP50Cadence = false,
            });
            job.Submit(() => batch);
            var first = await job.ResultAsync();
            var second = await job.ResultAsync();

            Assert.Equal("SYNC", first);
            Assert.Equal("SYNC", second);
            Assert.Equal(1, fallback);          // the fallback ran once - result did not re-run
        }
    }

    // ------------------------------------------------------- no payload leaks

    [Fact]
    public async Task The_job_never_sends_the_payload()
    {
        // The whole promise: the caller's payload never leaves the machine. The
        // create callable builds a body full of 'secret'; nothing the client sends
        // may contain it.
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "0.2s",
                OnDeadline = () => "SECRET-FALLBACK-RESULT",
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                PollBase = 0.05, PollFloor = 0.05, PollJitter = 0.0,
                UseP50Cadence = false,
            });
            job.Submit(() =>
            {
                // A realistic provider call the client never inspects. If any of
                // this leaked, it would show up in what the client sent.
                var _payload = new { messages = new[] { new { role = "user",
                    content = "SECRET-PROMPT-DO-NOT-LEAK" } } };
                _ = _payload;
                return new SteppingBatch(doneAfter: int.MaxValue);
            });
            await job.ResultAsync();
            await bw.FlushAsync();

            var received = h.EverythingWeReceived();
            Assert.DoesNotContain("SECRET-PROMPT-DO-NOT-LEAK", received, StringComparison.Ordinal);
            Assert.DoesNotContain("SECRET-FALLBACK-RESULT", received, StringComparison.Ordinal);
            // positive control: the model DID go out, so the test is not vacuous.
            Assert.Contains("gpt-5.6-sol", received, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task Default_cancel_and_poll_duck_type_a_plain_object()
    {
        // The card example wires no poll/cancel: the defaults must work against a
        // plain handle that just carries Status and Cancel().
        var (bw, _) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: int.MaxValue);   // Status + Cancel() only
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Deadline = "0.2s",
                OnDeadline = () => "SYNC",
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                PollBase = 0.05, PollFloor = 0.05, PollJitter = 0.0,
                UseP50Cadence = false,
                // no Poll / Cancel given - the defaults must fire
            });
            job.Submit(() => batch);
            var result = await job.ResultAsync();

            Assert.Equal("SYNC", result);
            Assert.True(batch.Cancelled, "the default cancel hook did not fire");
        }
    }
}
