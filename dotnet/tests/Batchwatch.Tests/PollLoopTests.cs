using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.
///
/// The client owns the wait so the caller does not rewrite the same sleep/backoff
/// loop everyone else does. <c>ResultAsync()</c> polls with exponential backoff
/// and jitter, never faster than a rate-limit floor, never slower than a ceiling,
/// and seeds the first interval from the model's own measured p50 when batchwatch
/// can tell us one. These tests pin the SCHEDULE with a fake clock, a fake sleep
/// and a fake rng - no real sleeps at all (card #179 DoD 1) - so the poll count
/// for an N-minute job is deterministic and asserted (DoD 2). The cadence, the
/// no-data fallback and the fail-open path each get their own test (DoD 3, 5), and
/// expiry is proven a distinct terminal state (DoD 4).
/// </summary>
public class PollLoopTests
{
    private static (BatchwatchClient, RecordingHandler) Client(string? baseUrl = null,
                                                               TimeSpan? timeout = null)
    {
        var h = new RecordingHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = baseUrl ?? "http://batchwatch.test",
            Handler = h,
            SpoolEnabled = false,
            Timeout = timeout,
        });
        return (bw, h);
    }

    /// <summary>
    /// A job wired to the fake clock/sleep/rng and the stepping batch. rng
    /// defaults to 1.0 - full jitter draws the TOP of the window, i.e. the
    /// un-jittered interval - so a schedule test is not fighting randomness.
    /// </summary>
    private static (BatchwatchClient, BatchJob) Job(RecordingHandler _, FakeClock clock,
                                                    SteppingBatch batch,
                                                    Action<BatchJobOptions> configure,
                                                    Func<double>? rng = null,
                                                    BatchwatchClient? existing = null,
                                                    BatchwatchClient? bwOverride = null)
    {
        var bw = bwOverride ?? existing!;
        var options = new BatchJobOptions
        {
            Clock = clock.Now,
            Sleep = clock.Sleep,
            Rng = rng ?? (() => 1.0),
            Poll = h => batch.Poll(),
            Cancel = h => batch.Cancel(),
            UseP50Cadence = false,
        };
        configure(options);
        var job = bw.Batch("gpt-5.6-sol", options);
        job.Submit(() => batch);
        return (bw, job);
    }

    // ---------------------------------------------------------- backoff shape

    [Fact]
    public async Task The_interval_backs_off_exponentially_from_the_base()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 6);        // completes on the 6th poll
            var (_, job) = Job(h, clock, batch, o =>
            {
                o.PollBase = 10.0; o.PollFloor = 1.0; o.PollCeiling = 100.0;
                o.PollBackoff = 2.0; o.PollJitter = 0.0;
            }, bwOverride: bw);
            await job.ResultAsync();

            // 5 misses before the 6th poll succeeds -> 5 sleeps, doubling, clamped.
            Assert.Equal(new[] { 10.0, 20.0, 40.0, 80.0, 100.0 }, clock.Sleeps);
            Assert.Equal(6, job.PollCount);
        }
    }

    [Fact]
    public async Task The_floor_is_a_rate_limit_guard_never_polls_faster()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 4);
            // Ask for a 0.2s base against a 5s floor: the floor must win.
            var (_, job) = Job(h, clock, batch, o =>
            {
                o.PollBase = 0.2; o.PollFloor = 5.0; o.PollCeiling = 300.0;
                o.PollBackoff = 2.0; o.PollJitter = 0.0;
            }, bwOverride: bw);
            await job.ResultAsync();

            foreach (var s in clock.Sleeps)
            {
                Assert.True(s >= 5.0, "polled faster than the floor");
            }
            Assert.Equal(5.0, clock.Sleeps[0]);       // base below the floor clamped up
        }
    }

    [Fact]
    public async Task The_ceiling_bounds_a_long_wait()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 8);
            var (_, job) = Job(h, clock, batch, o =>
            {
                o.PollBase = 10.0; o.PollFloor = 1.0; o.PollCeiling = 40.0;
                o.PollBackoff = 2.0; o.PollJitter = 0.0;
            }, bwOverride: bw);
            await job.ResultAsync();

            foreach (var s in clock.Sleeps)
            {
                Assert.True(s <= 40.0, "interval blew past the ceiling");
            }
            Assert.Equal(40.0, clock.Sleeps[^1]);     // once at the ceiling it stays there
        }
    }

    [Fact]
    public async Task The_poll_count_for_a_long_job_is_bounded_and_asserted()
    {
        // DoD 2: the poll count is the number that gets someone rate-limited, so it
        // is bounded and asserted. Over a 24h wait, backoff keeps it small.
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: int.MaxValue);   // deadline ends it
            var (_, job) = Job(h, clock, batch, o =>
            {
                o.Deadline = "24h";
                o.OnDeadline = () => "SYNC";
                o.PollBase = 30.0; o.PollFloor = 5.0; o.PollCeiling = 900.0;
                o.PollBackoff = 2.0; o.PollJitter = 0.0;
            }, bwOverride: bw);
            await job.ResultAsync();

            // 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
            Assert.True(job.PollCount < 120, "poll count " + job.PollCount + " is rate-limit territory");
            Assert.True(job.FellBack, "the deadline should have ended the wait");
        }
    }

    // ------------------------------------------------------------------ jitter

    [Fact]
    public async Task Full_jitter_spreads_the_interval_across_its_window()
    {
        // base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
        var (bwLo, hLo) = Client();
        var (bwHi, hHi) = Client();
        using (bwLo)
        using (bwHi)
        {
            var clockLo = new FakeClock();
            var batchLo = new SteppingBatch(doneAfter: 2);
            var (_, jobLo) = Job(hLo, clockLo, batchLo, o =>
            {
                o.PollBase = 20.0; o.PollFloor = 1.0; o.PollCeiling = 300.0; o.PollJitter = 0.5;
            }, rng: () => 0.0, bwOverride: bwLo);
            await jobLo.ResultAsync();

            var clockHi = new FakeClock();
            var batchHi = new SteppingBatch(doneAfter: 2);
            var (_, jobHi) = Job(hHi, clockHi, batchHi, o =>
            {
                o.PollBase = 20.0; o.PollFloor = 1.0; o.PollCeiling = 300.0; o.PollJitter = 0.5;
            }, rng: () => 1.0, bwOverride: bwHi);
            await jobHi.ResultAsync();

            Assert.Equal(10.0, clockLo.Sleeps[0]);
            Assert.Equal(20.0, clockHi.Sleeps[0]);
            Assert.True(clockLo.Sleeps[0] < clockHi.Sleeps[0], "jitter did not spread the tick");
        }
    }

    [Fact]
    public async Task No_jitter_gives_the_exact_interval()
    {
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 3);
            var (_, job) = Job(h, clock, batch, o =>
            {
                o.PollBase = 7.0; o.PollFloor = 1.0; o.PollCeiling = 300.0;
                o.PollBackoff = 3.0; o.PollJitter = 0.0;
            }, bwOverride: bw);
            await job.ResultAsync();
            Assert.Equal(new[] { 7.0, 21.0 }, clock.Sleeps);
        }
    }

    // ------------------------------------------------------------- p50 cadence

    [Fact]
    public async Task Cadence_is_seeded_from_the_measured_p50()
    {
        // DoD 3: with a measured p50 the first interval is a fraction of it. A
        // 2400s (40min) median seeds a patient first poll, not a 5s one.
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/wait"] = "{\"p50_s\":2400.0}";
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 2);
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                Poll = _ => batch.Poll(),
                PollBase = 5.0, PollFloor = 5.0, PollCeiling = 3600.0, PollJitter = 0.0,
                UseP50Cadence = true,
            });
            job.Submit(() => batch);
            await job.ResultAsync();

            // PollP50Fraction is 0.5 -> first interval 1200s, not the 5s base.
            Assert.Equal(1200.0, clock.Sleeps[0]);
            Assert.True(clock.Sleeps[0] > 5.0, "cadence ignored the measured p50");
        }
    }

    [Fact]
    public async Task No_measurement_falls_back_to_the_fixed_base()
    {
        // DoD 3, the no-data path: with no p50 the first interval is the fixed
        // base, NOT a guess. The server answers /v1/wait with insufficient_data.
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/wait"] = "{\"verdict\":\"insufficient_data\"}";
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 2);
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                Poll = _ => batch.Poll(),
                PollBase = 8.0, PollFloor = 5.0, PollCeiling = 300.0, PollJitter = 0.0,
                UseP50Cadence = true,
            });
            job.Submit(() => batch);
            await job.ResultAsync();

            Assert.Equal(8.0, clock.Sleeps[0]);
        }
    }

    [Fact]
    public async Task Fail_open_unreachable_batchwatch_still_polls_on_the_fallback()
    {
        // DoD 5: if batchwatch is unreachable we cannot read p50, and polling must
        // CONTINUE on the fallback schedule rather than stopping. Point the p50
        // read at a dead port; the loop must complete on the fixed base.
        var (bw, h) = Client(baseUrl: Harness.ClosedPort(),
                             timeout: TimeSpan.FromMilliseconds(300));
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 3);
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                Poll = _ => batch.Poll(),
                PollBase = 12.0, PollFloor = 5.0, PollCeiling = 300.0,
                PollBackoff = 2.0, PollJitter = 0.0,
                UseP50Cadence = true,
            });
            job.Submit(() => batch);
            var result = await job.ResultAsync();

            Assert.Same(batch, result);       // the poll loop did not stop when p50 was unreadable
            Assert.Equal(new[] { 12.0, 24.0 }, clock.Sleeps);
        }
    }

    // ------------------------------------------------------------------ expiry

    [Fact]
    public async Task Expiry_is_a_distinct_terminal_state_not_a_timeout()
    {
        // DoD 4: the 24h expiry is terminal and DISTINCT - never silently a
        // timeout. A batch that reaches 'expired' surfaces job.Expired and
        // PollOnce reports PollState.Expired, not Failed and not
        // Running-till-deadline.
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 1, finalStatus: "expired");
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Clock = clock.Now, Sleep = clock.Sleep,
                OnDeadline = () => "SYNC",
                Poll = _ => batch.Poll(),
                UseP50Cadence = false,
            });
            job.Submit(() => batch);

            var state = job.PollOnce();
            Assert.Equal(PollState.Expired, state);
            Assert.True(job.Expired);

            // And through ResultAsync(): an expired batch falls back (still needs
            // an answer), but the expiry flag is set so the caller can tell it from
            // a plain timeout.
            var result = await job.ResultAsync();
            Assert.Equal("SYNC", result);
            Assert.True(job.Expired, "expiry flag lost after ResultAsync()");
        }
    }

    [Fact]
    public void A_failed_batch_is_not_flagged_expired()
    {
        // The discriminator: a failed (not expired) batch must NOT set the expiry
        // flag, or the two states collapse and the 'queue was slow' signal is lost.
        var (bw, _) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 1, finalStatus: "failed");
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Clock = clock.Now, Sleep = clock.Sleep,
                OnDeadline = () => "SYNC",
                Poll = _ => batch.Poll(),
                UseP50Cadence = false,
            });
            job.Submit(() => batch);

            Assert.Equal(PollState.Failed, job.PollOnce());
            Assert.False(job.Expired, "a plain failure was mislabelled as expiry");
        }
    }

    // --------------------------------------------------- non-blocking variant

    [Fact]
    public async Task Poll_once_drives_the_loop_without_a_thread()
    {
        // The non-blocking variant (card #179): an async/worker context steps the
        // state machine itself. Each Running step advances NextInterval; the
        // terminal step reports Done and ResultAsync then hands back the value.
        var (bw, h) = Client();
        using (bw)
        {
            var clock = new FakeClock();
            var batch = new SteppingBatch(doneAfter: 3);
            var (_, job) = Job(h, clock, batch, o =>
            {
                o.PollBase = 10.0; o.PollFloor = 1.0; o.PollCeiling = 300.0;
                o.PollBackoff = 2.0; o.PollJitter = 0.0;
            }, bwOverride: bw);

            var seen = new List<PollState>();
            var intervals = new List<double>();
            for (var i = 0; i < 5; i++)
            {
                var state = job.PollOnce();
                seen.Add(state);
                if (state != PollState.Running)
                {
                    break;
                }
                intervals.Add(job.NextInterval);
            }

            Assert.Equal(new[] { PollState.Running, PollState.Running, PollState.Done }, seen);
            // NextInterval backed off between the two Running steps, and NO real
            // sleep happened - the driver owns the waiting.
            Assert.Equal(new[] { 20.0, 40.0 }, intervals);
            Assert.Empty(clock.Sleeps);           // PollOnce never slept
            Assert.Same(batch, await job.ResultAsync());
        }
    }

    [Fact]
    public void Poll_once_before_submit_is_a_loud_error()
    {
        var (bw, _) = Client();
        using (bw)
        {
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions { OnDeadline = () => "X" });
            Assert.Throws<BatchJobError>(() => job.PollOnce());
        }
    }

    // --------------------------------------------------------- no payload leak

    [Fact]
    public async Task The_poll_loop_never_sends_the_payload()
    {
        // Every new code path keeps the no-content promise. The poll loop reads the
        // handle's status and the p50 route - never the caller's payload.
        var (bw, h) = Client();
        using (bw)
        {
            h.Responses["/v1/wait"] = "{\"p50_s\":60.0}";
            var clock = new FakeClock();
            SteppingBatch? held = null;
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                Clock = clock.Now, Sleep = clock.Sleep, Rng = () => 1.0,
                Poll = _ => held!.Poll(),
                UseP50Cadence = true, PollJitter = 0.0,
            });
            job.Submit(() =>
            {
                var _payload = new { messages = new[] { new { role = "user",
                    content = "SECRET-POLL-PROMPT" } } };
                _ = _payload;
                held = new SteppingBatch(doneAfter: 2);
                return held;
            });
            await job.ResultAsync();
            await bw.FlushAsync();

            var received = h.EverythingWeReceived();
            Assert.DoesNotContain("SECRET-POLL-PROMPT", received, StringComparison.Ordinal);
            // positive control: the model DID go out (on the /v1/wait cadence read).
            Assert.Contains("gpt-5.6-sol", received, StringComparison.Ordinal);
        }
    }
}
