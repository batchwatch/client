using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Batchwatch.Tests;

/// <summary>
/// Partial completion (#180): landed / failed / expired, mapped by custom_id.
///
/// A real batch is not binary. A job of 20,000 requests comes back with some
/// landed, some failed per-request, and some never returned before the 24h
/// expiry - and the gap between "the job completed" and "all 20,000 came back" is
/// where silent data loss lives. <c>job.Split()</c> separates the three, mapped
/// to the caller's own objects by <c>custom_id</c> (never by index), and
/// <c>RetryFailed()</c> resubmits only the failed subset, once. Fixtures cover all
/// three shapes (DoD 1); the ordering test must fail against a zip-by-index
/// implementation (DoD 2); RetryFailed is proven idempotent (DoD 3); and no
/// expired job ever reports as complete (DoD 5).
/// </summary>
public class PartialCompletionTests
{
    // A provider batch output line is {custom_id, response|error}. These build the
    // three shapes the card names, as string-keyed dicts the SDK duck-types.

    private static Dictionary<string, object?> Ok(string cid, string value = "ok")
        => new(StringComparer.Ordinal)
        {
            ["custom_id"] = cid,
            ["response"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["status_code"] = 200, ["body"] = value,
            },
            ["error"] = null,
        };

    private static Dictionary<string, object?> Err(string cid, string msg = "boom")
        => new(StringComparer.Ordinal)
        {
            ["custom_id"] = cid,
            ["response"] = null,
            ["error"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["message"] = msg },
        };

    private static Dictionary<string, object?> HttpErr(string cid, int code = 500)
        => new(StringComparer.Ordinal)
        {
            ["custom_id"] = cid,
            ["response"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["status_code"] = code,
            },
            ["error"] = null,
        };

    private static (BatchwatchClient, BatchJob) Job(DummyHandle? handle = null)
    {
        var h = new RecordingHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, SpoolEnabled = false,
        });
        var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
        {
            OnDeadline = () => "SYNC",
            Poll = _ => true,
            UseP50Cadence = false,
        });
        job.Submit(() => (object)(handle ?? new DummyHandle()));
        return (bw, job);
    }

    private static string Body(object? line)
    {
        var dict = (Dictionary<string, object?>)line!;
        var response = (Dictionary<string, object?>)dict["response"]!;
        return (string)response["body"]!;
    }

    // ------------------------------------------------------ shape 1: fully landed

    [Fact]
    public void Fully_landed_is_complete()
    {
        var (bw, job) = Job();
        using (bw)
        {
            var submitted = new[] { "r-1", "r-2", "r-3" };
            var results = new[] { Ok("r-1"), Ok("r-2"), Ok("r-3") };

            var res = job.Split(results, submitted);
            Assert.Equal(3, res.Landed);
            Assert.Equal(0, res.Failed);
            Assert.Equal(0, res.Expired);
            Assert.True(res.Complete);
            Assert.Equal(new[] { "r-1", "r-2", "r-3" },
                         res.LandedIds.OrderBy(x => x, StringComparer.Ordinal).ToArray());
        }
    }

    // --------------------------------------- shape 2: partial per-request fail

    [Fact]
    public void Partial_with_per_request_failures_splits_landed_from_failed()
    {
        // DoD 1 shape B: some landed, some failed per-request. Both an error field
        // and a non-2xx status_code count as failed.
        var (bw, job) = Job();
        using (bw)
        {
            var submitted = new[] { "r-1", "r-2", "r-3", "r-4" };
            var results = new[] { Ok("r-1"), Err("r-2"), HttpErr("r-3", 429), Ok("r-4") };

            var res = job.Split(results, submitted);
            Assert.Equal(2, res.Landed);
            Assert.Equal(2, res.Failed);
            Assert.Equal(0, res.Expired);
            Assert.Equal(new[] { "r-1", "r-4" },
                         res.LandedIds.OrderBy(x => x, StringComparer.Ordinal).ToArray());
            Assert.Equal(new[] { "r-2", "r-3" },
                         res.FailedIds.OrderBy(x => x, StringComparer.Ordinal).ToArray());
            Assert.False(res.Complete, "a job with failures reported complete");
        }
    }

    // -------------------------------------------- shape 3: expired outstanding

    [Fact]
    public void Expired_with_work_outstanding_is_never_complete()
    {
        // DoD 1 shape C + DoD 5: requests submitted but never returned are
        // expired. A job with outstanding work at expiry must NEVER read complete.
        var (bw, job) = Job();
        using (bw)
        {
            var submitted = new[] { "r-1", "r-2", "r-3", "r-4", "r-5" };
            // Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
            var results = new[] { Ok("r-1"), Ok("r-2"), Err("r-3") };

            var res = job.Split(results, submitted);
            Assert.Equal(2, res.Landed);
            Assert.Equal(1, res.Failed);
            Assert.Equal(2, res.Expired);
            Assert.Equal(new[] { "r-4", "r-5" },
                         res.ExpiredIds.OrderBy(x => x, StringComparer.Ordinal).ToArray());
            Assert.False(res.Complete, "an expired job reported complete - silent loss");
            Assert.Equal(5, res.Total);
        }
    }

    // -------------------------------------------------------------- ordering (DoD 2)

    [Fact]
    public void Out_of_order_results_map_to_the_right_caller_objects()
    {
        // DoD 2: provider ordering is not guaranteed. Results returned out of order
        // must map to the correct caller objects - by custom_id, never by index.
        // Constructed to fail a zip-by-index implementation: the submit order and
        // the result order disagree, and each result BODY names its true owner.
        var (bw, job) = Job();
        using (bw)
        {
            var submitted = new[] { "alpha", "beta", "gamma" };
            var results = new[]
            {
                Ok("gamma", "BODY-FOR-GAMMA"),
                Ok("alpha", "BODY-FOR-ALPHA"),
                Ok("beta", "BODY-FOR-BETA"),
            };

            var res = job.Split(results, submitted);

            Assert.Equal("BODY-FOR-ALPHA", Body(res.ResultFor("alpha")));
            Assert.Equal("BODY-FOR-BETA", Body(res.ResultFor("beta")));
            Assert.Equal("BODY-FOR-GAMMA", Body(res.ResultFor("gamma")));

            // The zip-by-index bug would map submitted[0]='alpha' to results[0]=
            // gamma's body. Assert explicitly that did NOT happen.
            Assert.NotEqual("BODY-FOR-GAMMA", Body(res.ResultFor("alpha")));
        }
    }

    [Fact]
    public void A_zip_by_index_baseline_would_get_it_wrong()
    {
        // The negative control for the ordering test: the naive zip-by-index
        // actually produces the wrong mapping on this fixture, so the test above is
        // meaningfully guarding against a real mistake and not a strawman.
        var submitted = new[] { "alpha", "beta", "gamma" };
        var results = new[]
        {
            Ok("gamma", "BODY-FOR-GAMMA"),
            Ok("alpha", "BODY-FOR-ALPHA"),
            Ok("beta", "BODY-FOR-BETA"),
        };
        // The mistake the SDK must not make:
        var zipMap = submitted.Zip(results, (id, r) => (id, r))
                              .ToDictionary(p => p.id, p => p.r);
        Assert.Equal("BODY-FOR-GAMMA", Body(zipMap["alpha"]));   // fixture exercises the bug

        // The SDK does it right:
        var (bw, job) = Job();
        using (bw)
        {
            var res = job.Split(results, submitted);
            Assert.Equal("BODY-FOR-ALPHA", Body(res.ResultFor("alpha")));
        }
    }

    // ------------------------------------------------------- RetryFailed (DoD 3)

    [Fact]
    public void Retry_failed_resubmits_only_the_failed_subset()
    {
        var (bw, job) = Job();
        using (bw)
        {
            var submitted = new[] { "r-1", "r-2", "r-3" };
            var results = new[] { Ok("r-1"), Err("r-2"), Err("r-3") };
            var res = job.Split(results, submitted);

            List<string>? got = null;
            var child = job.RetryFailed(failedIds =>
            {
                got = new List<string>(failedIds);
                return new DummyHandle();
            }, res);

            Assert.NotNull(child);
            Assert.NotNull(got);
            Assert.Equal(new[] { "r-2", "r-3" },
                         got!.OrderBy(x => x, StringComparer.Ordinal).ToArray());
            Assert.DoesNotContain("r-1", got);        // never retry a request that landed
        }
    }

    [Fact]
    public void Retry_failed_is_idempotent_two_calls_one_retry()
    {
        // DoD 3: calling RetryFailed twice submits ONE retry. Duplicating a
        // 20,000-request job is an expensive failure a library must make impossible.
        var (bw, job) = Job();
        using (bw)
        {
            var submitted = new[] { "r-1", "r-2", "r-3" };
            var results = new[] { Ok("r-1"), Err("r-2"), Err("r-3") };
            var res = job.Split(results, submitted);

            var calls = 0;
            Func<List<string>, object> resubmit = _ => { calls++; return new DummyHandle(); };

            var first = job.RetryFailed(resubmit, res);
            var second = job.RetryFailed(resubmit, res);

            Assert.Equal(1, calls);
            Assert.Same(first, second);
        }
    }

    [Fact]
    public void Retry_failed_is_exactly_one_resubmit_under_concurrency()
    {
        // The invariant: "exactly one resubmit under concurrency". Two callers
        // racing RetryFailed for the SAME failure set must produce ONE registered
        // child that both see, and ONE resubmit - never a double-submit. Without
        // the reserved-under-lock Lazy (the TOCTOU this guards), both racers miss
        // the first check, both build+submit a child, and the second clobbers the
        // first - so callers hold DIFFERENT children AND the job is submitted twice.
        //
        // Two racers are sufficient to expose the TOCTOU, and a Barrier makes them
        // enter RetryFailed as close to simultaneously as the scheduler allows, so
        // the window is hit deterministically without a heavy thread stampede. A
        // few trials give several attempts; each thread is bounded with a Join
        // TIMEOUT so a regression that DEADLOCKED would fail this test in seconds
        // rather than hang the whole test run to the CI timeout.
        const int trials = 20;
        for (var trial = 0; trial < trials; trial++)
        {
            var (bw, job) = Job();
            using (bw)
            {
                var res = job.Split(
                    new[] { Ok("r-1"), Err("r-2"), Err("r-3") },
                    new[] { "r-1", "r-2", "r-3" });

                var calls = 0;
                Func<List<string>, object> resubmit = _ =>
                {
                    Interlocked.Increment(ref calls);
                    return new DummyHandle();
                };

                var gate = new Barrier(2);
                var children = new BatchJob?[2];
                Exception? failure = null;
                void Racer(int idx)
                {
                    try
                    {
                        gate.SignalAndWait();      // both threads leap together
                        children[idx] = job.RetryFailed(resubmit, res);
                    }
                    catch (Exception ex)
                    {
                        Volatile.Write(ref failure, ex);
                    }
                }

                var a = new Thread(() => Racer(0));
                var b = new Thread(() => Racer(1));
                a.Start();
                b.Start();
                // Hard bound: a correct RetryFailed returns near-instantly. If a
                // regression deadlocks, this fails fast instead of hanging the run.
                Assert.True(a.Join(TimeSpan.FromSeconds(5)), "racer A did not finish - possible deadlock");
                Assert.True(b.Join(TimeSpan.FromSeconds(5)), "racer B did not finish - possible deadlock");
                Assert.Null(failure);

                Assert.Equal(1, calls);                         // exactly one resubmit
                Assert.NotNull(children[0]);
                Assert.Same(children[0], children[1]);          // both saw the same child
            }
        }
    }

    [Fact]
    public void Retry_failed_with_nothing_failed_is_a_no_op()
    {
        var (bw, job) = Job();
        using (bw)
        {
            var res = job.Split(new[] { Ok("r-1"), Ok("r-2") }, new[] { "r-1", "r-2" });

            var calls = 0;
            var child = job.RetryFailed(_ => { calls++; return new DummyHandle(); }, res);

            Assert.Null(child);
            Assert.Equal(0, calls);                   // no empty retry batch submitted
        }
    }

    [Fact]
    public void A_different_failure_set_is_a_different_retry()
    {
        // The idempotency key is WHAT is retried, not WHEN. A later split with a
        // different failure set is genuinely a different retry and does submit.
        var (bw, job) = Job();
        using (bw)
        {
            var resA = job.Split(new[] { Ok("r-1"), Err("r-2") }, new[] { "r-1", "r-2" });
            var resB = job.Split(new[] { Err("r-3"), Err("r-4") }, new[] { "r-3", "r-4" });

            var calls = 0;
            Func<List<string>, object> resubmit = _ => { calls++; return new DummyHandle(); };

            job.RetryFailed(resubmit, resA);
            job.RetryFailed(resubmit, resB);
            Assert.Equal(2, calls);                   // a different failure set is not deduped
        }
    }

    // ------------------------------------------- handle-status fallback (coarse)

    [Fact]
    public void Split_from_handle_status_when_no_lines_are_given()
    {
        var (bw, job) = Job(new DummyHandle("expired"));
        using (bw)
        {
            var res = job.Split();                    // no results, no custom_ids
            Assert.Equal(1, res.Expired);
            Assert.Equal(0, res.Landed);
            Assert.False(res.Complete);
        }
    }

    [Fact]
    public void Split_from_a_completed_handle_is_landed()
    {
        var (bw, job) = Job(new DummyHandle("completed"));
        using (bw)
        {
            var res = job.Split();
            Assert.Equal(1, res.Landed);
            Assert.True(res.Complete);
        }
    }

    // --------------------------------------------------------- no payload leak

    [Fact]
    public async Task Split_and_retry_never_send_the_payload()
    {
        // The no-content promise across the #180 paths: Split reads only custom_id
        // and the error/status envelope; retry takes a callable. The caller's
        // result BODIES never leave the machine through batchwatch.
        var h = new RecordingHandler();
        var bw = new BatchwatchClient(new BatchwatchOptions
        {
            BaseUrl = "http://batchwatch.test", Handler = h, SpoolEnabled = false,
        });
        using (bw)
        {
            var job = bw.Batch("gpt-5.6-sol", new BatchJobOptions
            {
                OnDeadline = () => "SYNC", Poll = _ => true, UseP50Cadence = false,
            });
            job.Submit(() => (object)new DummyHandle());

            var results = new[] { Ok("r-1", "SECRET-RESULT-BODY"), Err("r-2") };
            var res = job.Split(results, new[] { "r-1", "r-2" });

            var child = job.RetryFailed(failedIds =>
            {
                // A realistic provider payload the client never inspects - if any
                // of it leaked, it would show up in what the server received below.
                var secret = new Dictionary<string, object?> { ["prompt"] = "SECRET-RETRY-PROMPT" };
                Assert.NotNull(secret);           // touch it so it is not optimised away
                Assert.NotEmpty(failedIds);        // the failed subset is what we retry
                return new DummyHandle();
            }, res);

            // Resolve the child so it actually contacts batchwatch (reports the
            // outcome of the retried batch) - the path a leak would ride out on.
            Assert.NotNull(child);
            await child!.ResultAsync();
            await bw.FlushAsync();

            var received = h.EverythingWeReceived();
            Assert.DoesNotContain("SECRET-RESULT-BODY", received, StringComparison.Ordinal);
            Assert.DoesNotContain("SECRET-RETRY-PROMPT", received, StringComparison.Ordinal);
            // positive control: resolving the child DID report a job outcome for the
            // model, so batchwatch was genuinely called - the test is not vacuous.
            Assert.Contains("gpt-5.6-sol", received, StringComparison.Ordinal);
        }
    }
}
