package dev.batchwatch.tests;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.batchwatch.BatchJob;
import dev.batchwatch.BatchJobError;
import dev.batchwatch.BatchResult;
import dev.batchwatch.Client;
import dev.batchwatch.PollState;

import static dev.batchwatch.tests.TestHelper.Call;
import static dev.batchwatch.tests.TestHelper.FakeServer;

/**
 * The high-level batch job: the deadline guard (#178), the poll loop (#179), and
 * partial completion (#180).
 *
 * <p>The whole promise is <em>we take the callable, never the payload</em>. The
 * job runs a batch-create callable and a synchronous fallback callable and hands
 * back a result; the provider payload never leaves the machine. These tests use a
 * FAKE batch handle we drive, plus an injected clock/sleep/rng so the backoff
 * schedule is pinned exactly with NO real sleeps ({@code pollCount|pollOnce|
 * PollState}), and they assert the deadline outcome on the bytes the real
 * loopback server actually received ({@code onDeadline|fellBack}). The
 * partial-completion split is proven mapped by {@code custom_id|customId} - never
 * by index - and no expired job ever reports complete ({@code landed|expiredIds}).
 */
public final class TestBatchJob {

    // ---------------------------------------------------------- a driveable clock

    /**
     * A monotonic clock we advance ourselves. {@code sleep} moves it forward. The
     * job reads time only through its {@code clock=}/{@code sleep=} seams, so a
     * test that owns both owns the whole schedule with no real time passing.
     */
    static final class FakeClock {
        double t = 0.0;
        final List<Double> sleeps = new ArrayList<>();

        double now() {
            return t;
        }

        void sleep(double s) {
            sleeps.add(s);
            t += s;
        }
    }

    /**
     * A handle that turns terminal after a fixed number of POLLS. It completes on
     * the Nth look, so with a fake clock a test can say "the batch finishes after
     * 6 polls" and count exactly how many requests a real provider would see.
     * {@code completesAfter == null} never completes; a deadline ends the wait.
     */
    static final class FakeBatch {
        public final String id = "batch_test_0001";
        private int polls = 0;
        private final Integer completesAfter;
        private final String finalStatus;
        public boolean cancelled = false;

        FakeBatch(Integer completesAfter, String finalStatus) {
            this.completesAfter = completesAfter;
            this.finalStatus = finalStatus;
        }

        FakeBatch(Integer completesAfter) {
            this(completesAfter, "completed");
        }

        // Duck-typed by BatchJob's defaults: a public status() accessor.
        public String status() {
            if (cancelled) {
                return "cancelled";
            }
            if (completesAfter != null && polls >= completesAfter) {
                return finalStatus;
            }
            return "in_progress";
        }

        // The poll hook counts the reads so a test can say "finish on the 2nd
        // look", then reports whether the status is now terminal - the same
        // question BatchJob's default poll asks of a handle.
        boolean poll() {
            polls++;
            return TERMINAL.contains(status());
        }

        public void cancel() {
            cancelled = true;
        }
    }

    // The terminal statuses the client treats as "not going to change again" -
    // mirrors BatchJob's own set so the fake batch's poll() answers the same
    // question without reaching into the package-private default.
    private static final java.util.Set<String> TERMINAL = java.util.Set.of(
            "completed", "complete", "succeeded", "success",
            "failed", "error", "errored",
            "expired", "cancelled", "canceled", "ended");

    /** A minimal handle carrying just a status - for the partial-split fallback. */
    static final class DummyHandle {
        public final String id = "batch_partial";
        public final String status;

        DummyHandle(String status) {
            this.status = status;
        }

        DummyHandle() {
            this("completed");
        }
    }

    /** The last completion measurement (PATCH to /v1/calls/{id}) the server got. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> outcome(FakeServer server) {
        List<Call> patches = server.callsTo("/v1/calls/c_", "PATCH");
        return patches.isEmpty() ? null : (Map<String, Object>) patches.get(patches.size() - 1).body;
    }

    public static Harness suite() {
        Harness h = new Harness("TestBatchJob");

        // ============================================================ deadline (#178)

        h.test("completes in time returns the batch result, no fallback", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(1);       // done on the first poll
                int[] fallbackRan = {0};

                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("15m")
                        .onDeadline(() -> {
                            fallbackRan[0]++;
                            return "SYNC RESULT";
                        })
                        .poll(hd -> batch.poll()));
                job.submit(() -> batch);
                Object result = job.result();

                t.assertTrue(result == batch, "should hand back the completed batch handle");
                t.assertEquals(0, fallbackRan[0], "the fallback ran when the batch was fine");
                t.assertFalse(batch.cancelled, "cancelled a batch that completed in time");
                t.assertFalse(job.fellBack());
            }
        });

        h.test("completing in time reports a run_batch hit (acted_verdict=true)", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(1);

                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("15m").onDeadline(() -> "SYNC").poll(hd -> batch.poll()));
                job.submit(() -> batch);
                job.result();
                t.assertTrue(bw.flush(5.0), "background reports did not flush");

                Map<String, Object> body = outcome(server);
                t.assertNotNull(body, "no outcome reported - the test proves nothing");
                t.assertEquals(Boolean.TRUE, body.get("acted_verdict"));
                t.assertEquals(900L, ((Number) body.get("deadline_s")).longValue());
            }
        });

        h.test("deadline fires: cancels, runs fallback, returns its result", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(null);   // never completes

                // A tiny deadline + tiny interval so the test is fast; the guard
                // clamps the sleep to the deadline, so this returns well under a
                // second.
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("0.2s").pollInterval(0.05)
                        .onDeadline(() -> "SYNC FALLBACK RESULT").poll(hd -> batch.poll()));
                job.submit(() -> batch);
                Object result = job.result();

                t.assertEquals("SYNC FALLBACK RESULT", result, "did not return the fallback");
                t.assertTrue(batch.cancelled, "the batch was not cancelled on fallback");
                t.assertTrue(job.fellBack());
            }
        });

        h.test("deadline fallback reports a run_sync outcome (acted_verdict=false)", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(null);

                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("0.2s").pollInterval(0.05)
                        .onDeadline(() -> "SYNC").poll(hd -> batch.poll()));
                job.submit(() -> batch);
                job.result();
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> body = outcome(server);
                t.assertNotNull(body, "no outcome reported on fallback");
                t.assertEquals(Boolean.FALSE, body.get("acted_verdict"), "a fallback is a run_sync outcome");
                // 0.2s deadline reported back verbatim.
                t.assertEquals(0.2, ((Number) body.get("deadline_s")).doubleValue(),
                        "the deadline the guard used is reported");
            }
        });

        h.test("a failed (non-success terminal) batch falls back too", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(1, "failed");

                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("15m").onDeadline(() -> "SYNC AFTER FAIL").poll(hd -> batch.poll()));
                job.submit(() -> batch);
                Object result = job.result();

                t.assertEquals("SYNC AFTER FAIL", result);
                t.assertTrue(job.fellBack());
            }
        });

        h.test("the default cancel/poll duck-type a plain handle (.status() + .cancel())", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(null);   // .status() + .cancel() only

                // No poll/cancel given: the defaults must work against a plain handle.
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("0.2s").pollInterval(0.05).onDeadline(() -> "SYNC")
                        .useP50Cadence(false));
                job.submit(() -> batch);
                Object result = job.result();

                t.assertEquals("SYNC", result);
                t.assertTrue(batch.cancelled, "the default cancel hook did not fire");
            }
        });

        // ============================================================ misuse (loud)

        h.test("result() before submit() is a loud error", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch("gpt-5.6-sol", "15m", () -> "X");
                t.assertThrows(BatchJobError.class, () -> job.result(),
                        "result() before submit() should raise");
            }
        });

        h.test("a fired deadline with no onDeadline is a loud error", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(null);
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("0.1s").pollInterval(0.02).poll(hd -> batch.poll()));   // no onDeadline
                job.submit(() -> batch);
                t.assertThrows(BatchJobError.class, () -> job.result(),
                        "a fired deadline with no onDeadline should raise");
            }
        });

        h.test("a second submit() is a loud error", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch("gpt-5.6-sol", null, () -> "X");
                job.submit(() -> new FakeBatch(1));
                t.assertThrows(BatchJobError.class,
                        () -> job.submit(() -> new FakeBatch(1)), "a second submit() should raise");
            }
        });

        h.test("result() is idempotent - a second call re-runs nothing", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch batch = new FakeBatch(null);
                int[] fallback = {0};

                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("0.2s").pollInterval(0.05)
                        .onDeadline(() -> {
                            fallback[0]++;
                            return "SYNC";
                        })
                        .poll(hd -> batch.poll()));
                job.submit(() -> batch);
                Object first = job.result();
                Object second = job.result();

                t.assertEquals("SYNC", first);
                t.assertEquals(first, second);
                t.assertEquals(1, fallback[0], "the fallback ran twice - result() re-ran");
            }
        });

        // ============================================================ poll loop (#179)

        h.test("the interval backs off exponentially from the base, clamped to the ceiling", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(6);   // completes on the 6th poll
                BatchJob job = job(server, batch, clock, o -> o
                        .pollBase(10.0).pollFloor(1.0).pollCeiling(100.0)
                        .pollBackoff(2.0).pollJitter(0.0));
                job.result();

                // 5 misses before the 6th poll succeeds -> 5 sleeps, doubling+clamped.
                t.assertEquals(List.of(10.0, 20.0, 40.0, 80.0, 100.0), clock.sleeps, "backoff schedule");
                t.assertEquals(6, job.pollCount());
            }
        });

        h.test("the floor is a rate-limit guard: never polls faster than it", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(4);
                // Ask for a 0.2s base against a 5s floor: the floor must win.
                BatchJob job = job(server, batch, clock, o -> o
                        .pollBase(0.2).pollFloor(5.0).pollCeiling(300.0)
                        .pollBackoff(2.0).pollJitter(0.0));
                job.result();

                double min = clock.sleeps.stream().mapToDouble(Double::doubleValue).min().orElse(0);
                t.assertTrue(min >= 5.0, "polled faster than the floor: " + clock.sleeps);
                t.assertEquals(5.0, clock.sleeps.get(0), "base below the floor was not clamped up");
            }
        });

        h.test("the ceiling bounds a long wait so the rate does not run away", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(8);
                BatchJob job = job(server, batch, clock, o -> o
                        .pollBase(10.0).pollFloor(1.0).pollCeiling(40.0)
                        .pollBackoff(2.0).pollJitter(0.0));
                job.result();

                double max = clock.sleeps.stream().mapToDouble(Double::doubleValue).max().orElse(0);
                t.assertTrue(max <= 40.0, "interval blew past the ceiling: " + clock.sleeps);
                t.assertEquals(40.0, clock.sleeps.get(clock.sleeps.size() - 1), "did not settle at the ceiling");
            }
        });

        h.test("the poll count for a 24h job is bounded and asserted", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(1_000_000_000);   // never completes on its own
                BatchJob job = job(server, batch, clock, o -> o
                        .deadline("24h").onDeadline(() -> "SYNC")
                        .pollBase(30.0).pollFloor(5.0).pollCeiling(900.0)
                        .pollBackoff(2.0).pollJitter(0.0));
                job.result();

                // 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
                t.assertTrue(job.pollCount() < 120,
                        "poll count " + job.pollCount() + " is rate-limit territory");
                t.assertTrue(job.fellBack(), "the deadline should have ended the wait");
            }
        });

        h.test("full jitter spreads the interval across its window", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clockLo = new FakeClock();
                FakeBatch batchLo = new FakeBatch(2);
                BatchJob jobLo = job(server, batchLo, clockLo, o -> o
                        .rng(() -> 0.0).pollBase(20.0).pollFloor(1.0).pollCeiling(300.0).pollJitter(0.5));
                jobLo.result();

                FakeClock clockHi = new FakeClock();
                FakeBatch batchHi = new FakeBatch(2);
                BatchJob jobHi = job(server, batchHi, clockHi, o -> o
                        .rng(() -> 1.0).pollBase(20.0).pollFloor(1.0).pollCeiling(300.0).pollJitter(0.5));
                jobHi.result();

                // base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
                t.assertEquals(10.0, clockLo.sleeps.get(0), "jitter low bound");
                t.assertEquals(20.0, clockHi.sleeps.get(0), "jitter high bound");
                t.assertTrue(clockLo.sleeps.get(0) < clockHi.sleeps.get(0), "jitter did not spread the tick");
            }
        });

        h.test("no jitter gives the exact interval", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(3);
                BatchJob job = job(server, batch, clock, o -> o
                        .pollBase(7.0).pollFloor(1.0).pollCeiling(300.0).pollBackoff(3.0).pollJitter(0.0));
                job.result();
                t.assertEquals(List.of(7.0, 21.0), clock.sleeps, "fixed schedule");
            }
        });

        h.test("cadence is seeded from the measured p50", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> wait = new LinkedHashMap<>();
                wait.put("p50_s", 2400.0);
                server.respond("/v1/wait", wait);

                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(2);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .clock(clock::now).sleep(clock::sleep).rng(() -> 1.0)
                        .poll(hd -> batch.poll())
                        .pollBase(5.0).pollFloor(5.0).pollCeiling(3600.0)
                        .pollJitter(0.0).useP50Cadence(true));
                job.submit(() -> batch);
                job.result();

                // POLL_P50_FRACTION is 0.5 -> first interval 1200s, not the 5s base.
                t.assertEquals(1200.0, clock.sleeps.get(0), "cadence ignored the measured p50");
            }
        });

        h.test("no measurement falls back to the fixed base", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> wait = new LinkedHashMap<>();
                wait.put("verdict", "insufficient_data");
                server.respond("/v1/wait", wait);

                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(2);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .clock(clock::now).sleep(clock::sleep).rng(() -> 1.0)
                        .poll(hd -> batch.poll())
                        .pollBase(8.0).pollFloor(5.0).pollCeiling(300.0)
                        .pollJitter(0.0).useP50Cadence(true));
                job.submit(() -> batch);
                job.result();

                t.assertEquals(8.0, clock.sleeps.get(0), "no-data path did not use the fixed base");
            }
        });

        h.test("fail open: an unreachable batchwatch still polls on the fallback schedule", t -> {
            // base_url points at a dead port -> wait_now() returns null -> fixed base.
            FakeClock clock = new FakeClock();
            FakeBatch batch = new FakeBatch(3);
            Client bw = new Client(new Client.Options()
                    .baseUrl(TestHelper.closedPort()).timeout(0.3));
            BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                    .clock(clock::now).sleep(clock::sleep).rng(() -> 1.0)
                    .poll(hd -> batch.poll())
                    .pollBase(12.0).pollFloor(5.0).pollCeiling(300.0)
                    .pollBackoff(2.0).pollJitter(0.0).useP50Cadence(true));
            job.submit(() -> batch);
            Object result = job.result();

            t.assertTrue(result == batch, "the poll loop stopped when p50 was unreadable");
            t.assertEquals(List.of(12.0, 24.0), clock.sleeps, "did not poll on the fallback schedule");
        });

        h.test("expiry is a distinct terminal state, never a timeout", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(1, "expired");
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .clock(clock::now).sleep(clock::sleep)
                        .onDeadline(() -> "SYNC").poll(hd -> batch.poll()).useP50Cadence(false));
                job.submit(() -> batch);

                PollState state = job.pollOnce();
                t.assertEquals(PollState.EXPIRED, state, "expiry read as " + state);
                t.assertTrue(job.expired());

                // Through result(): an expired batch falls back (still needs an
                // answer), but the expiry flag is set so the caller can tell it
                // from a plain timeout.
                Object result = job.result();
                t.assertEquals("SYNC", result);
                t.assertTrue(job.expired(), "expiry flag lost after result()");
            }
        });

        h.test("a failed batch is NOT flagged expired", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(1, "failed");
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .clock(clock::now).sleep(clock::sleep)
                        .onDeadline(() -> "SYNC").poll(hd -> batch.poll()).useP50Cadence(false));
                job.submit(() -> batch);

                t.assertEquals(PollState.FAILED, job.pollOnce());
                t.assertFalse(job.expired(), "a plain failure was mislabelled as expiry");
            }
        });

        h.test("pollOnce drives the loop without a thread", t -> {
            try (FakeServer server = new FakeServer()) {
                FakeClock clock = new FakeClock();
                FakeBatch batch = new FakeBatch(3);
                BatchJob job = job(server, batch, clock, o -> o
                        .pollBase(10.0).pollFloor(1.0).pollCeiling(300.0)
                        .pollBackoff(2.0).pollJitter(0.0));

                List<PollState> seen = new ArrayList<>();
                List<Double> intervals = new ArrayList<>();
                for (int i = 0; i < 5; i++) {
                    PollState state = job.pollOnce();
                    seen.add(state);
                    if (state != PollState.RUNNING) {
                        break;
                    }
                    intervals.add(job.nextInterval());
                }

                t.assertEquals(List.of(PollState.RUNNING, PollState.RUNNING, PollState.DONE), seen);
                // next_interval backed off between the two RUNNING steps, and NO
                // real sleep happened - the driver owns the waiting.
                t.assertEquals(List.of(20.0, 40.0), intervals);
                t.assertEmpty(clock.sleeps, "pollOnce slept - it must never block");
                t.assertTrue(job.result() == batch);
            }
        });

        h.test("pollOnce before submit is a loud error", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch("gpt-5.6-sol", null, () -> "X");
                t.assertThrows(BatchJobError.class, () -> job.pollOnce(),
                        "pollOnce() before submit() should raise");
            }
        });

        // ============================================================ partial (#180)

        h.test("fully landed is complete", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                List<String> submitted = List.of("r-1", "r-2", "r-3");
                List<Object> results = List.of(ok("r-1"), ok("r-2"), ok("r-3"));

                BatchResult res = job.split(results, submitted);
                t.assertEquals(3, res.landed());
                t.assertEquals(0, res.failed());
                t.assertEquals(0, res.expired());
                t.assertTrue(res.complete());
                List<String> ids = new ArrayList<>(res.landedIds());
                ids.sort(null);
                t.assertEquals(List.of("r-1", "r-2", "r-3"), ids);
            }
        });

        h.test("partial with per-request failures splits landed from failed", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                List<String> submitted = List.of("r-1", "r-2", "r-3", "r-4");
                // Both an error field and a non-2xx status_code count as failed.
                List<Object> results = List.of(ok("r-1"), err("r-2"), httpErr("r-3", 429), ok("r-4"));

                BatchResult res = job.split(results, submitted);
                t.assertEquals(2, res.landed());
                t.assertEquals(2, res.failed());
                t.assertEquals(0, res.expired());
                List<String> landed = new ArrayList<>(res.landedIds());
                landed.sort(null);
                List<String> failed = new ArrayList<>(res.failedIds());
                failed.sort(null);
                t.assertEquals(List.of("r-1", "r-4"), landed);
                t.assertEquals(List.of("r-2", "r-3"), failed);
                t.assertFalse(res.complete(), "a job with failures reported complete");
            }
        });

        h.test("expired with work outstanding is never complete", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                List<String> submitted = List.of("r-1", "r-2", "r-3", "r-4", "r-5");
                // Only 1-3 came back before the 24h cutoff; 4 and 5 are outstanding.
                List<Object> results = List.of(ok("r-1"), ok("r-2"), err("r-3"));

                BatchResult res = job.split(results, submitted);
                t.assertEquals(2, res.landed());
                t.assertEquals(1, res.failed());
                t.assertEquals(2, res.expired());
                List<String> exp = new ArrayList<>(res.expiredIds());
                exp.sort(null);
                t.assertEquals(List.of("r-4", "r-5"), exp);
                t.assertFalse(res.complete(), "an expired job reported complete - silent loss");
                t.assertEquals(5, res.total(), "the split lost requests: " + res.total() + " != 5");
            }
        });

        h.test("out-of-order results map to the right caller objects (by custom_id, not index)", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                List<String> submitted = List.of("alpha", "beta", "gamma");
                // Results come back in a DIFFERENT order, each body naming its owner.
                List<Object> results = List.of(
                        ok("gamma", "BODY-FOR-GAMMA"),
                        ok("alpha", "BODY-FOR-ALPHA"),
                        ok("beta", "BODY-FOR-BETA"));

                BatchResult res = job.split(results, submitted);

                t.assertEquals("BODY-FOR-ALPHA", bodyOf(res.resultFor("alpha")));
                t.assertEquals("BODY-FOR-BETA", bodyOf(res.resultFor("beta")));
                t.assertEquals("BODY-FOR-GAMMA", bodyOf(res.resultFor("gamma")));
                // The zip-by-index bug would map submitted[0]='alpha' to results[0]=gamma.
                t.assertFalse("BODY-FOR-GAMMA".equals(bodyOf(res.resultFor("alpha"))),
                        "zip-by-index mapping: alpha got gamma's result");
            }
        });

        h.test("retryFailed resubmits ONLY the failed subset", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                List<String> submitted = List.of("r-1", "r-2", "r-3");
                List<Object> results = List.of(ok("r-1"), err("r-2"), err("r-3"));
                BatchResult res = job.split(results, submitted);

                List<String>[] got = new List[1];
                BatchJob child = job.retryFailed(failedIds -> {
                    got[0] = new ArrayList<>(failedIds);
                    return new DummyHandle();
                }, res);

                t.assertNotNull(child);
                List<String> ids = new ArrayList<>(got[0]);
                ids.sort(null);
                t.assertEquals(List.of("r-2", "r-3"), ids, "retried the wrong subset");
                t.assertFalse(ids.contains("r-1"), "retried a request that landed");
            }
        });

        h.test("retryFailed is idempotent: two calls, one retry", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                List<String> submitted = List.of("r-1", "r-2", "r-3");
                List<Object> results = List.of(ok("r-1"), err("r-2"), err("r-3"));
                BatchResult res = job.split(results, submitted);

                int[] calls = {0};
                BatchJob first = job.retryFailed(failedIds -> {
                    calls[0]++;
                    return new DummyHandle();
                }, res);
                BatchJob second = job.retryFailed(failedIds -> {
                    calls[0]++;
                    return new DummyHandle();
                }, res);

                t.assertEquals(1, calls[0], "retryFailed submitted " + calls[0] + " times, not once");
                t.assertTrue(first == second, "a second retryFailed made a different child");
            }
        });

        h.test("retryFailed with nothing failed is a no-op", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                List<Object> results = List.of(ok("r-1"), ok("r-2"));
                BatchResult res = job.split(results, List.of("r-1", "r-2"));

                int[] calls = {0};
                BatchJob child = job.retryFailed(failedIds -> {
                    calls[0]++;
                    return new DummyHandle();
                }, res);
                t.assertNull(child);
                t.assertEquals(0, calls[0], "submitted an empty retry batch");
            }
        });

        h.test("a different failure set is a different retry", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, null);
                BatchResult resA = job.split(List.of(ok("r-1"), err("r-2")), List.of("r-1", "r-2"));
                BatchResult resB = job.split(List.of(err("r-3"), err("r-4")), List.of("r-3", "r-4"));

                int[] calls = {0};
                job.retryFailed(failedIds -> {
                    calls[0]++;
                    return new DummyHandle();
                }, resA);
                job.retryFailed(failedIds -> {
                    calls[0]++;
                    return new DummyHandle();
                }, resB);
                t.assertEquals(2, calls[0], "a different failure set was wrongly deduped");
            }
        });

        h.test("split from the handle status when no lines are given (expired)", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, new DummyHandle("expired"));
                BatchResult res = job.split();   // no results, no custom_ids
                t.assertEquals(1, res.expired());
                t.assertEquals(0, res.landed());
                t.assertFalse(res.complete());
            }
        });

        h.test("split from a completed handle is landed", t -> {
            try (FakeServer server = new FakeServer()) {
                BatchJob job = splitJob(server, new DummyHandle("completed"));
                BatchResult res = job.split();
                t.assertEquals(1, res.landed());
                t.assertTrue(res.complete());
            }
        });

        // ============================================================ no payload leak

        h.test("the job never sends the payload (deadline path)", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .deadline("0.2s").pollInterval(0.05)
                        .onDeadline(() -> "SECRET-FALLBACK-RESULT")
                        .poll(hd -> ((FakeBatch) hd).poll()));
                job.submit(() -> {
                    // A realistic provider call the client never inspects.
                    Map<String, Object> payload = new LinkedHashMap<>();
                    payload.put("messages", List.of(Map.of("role", "user",
                            "content", "SECRET-PROMPT-DO-NOT-LEAK")));
                    return new FakeBatch(null);
                });
                job.result();
                t.assertTrue(bw.flush(5.0));

                String received = server.everythingWeReceived();
                t.assertNotContains("SECRET-PROMPT-DO-NOT-LEAK", received, "the prompt leaked");
                t.assertNotContains("SECRET-FALLBACK-RESULT", received, "the fallback result leaked");
                // positive control: the model DID go out, so this test is not vacuous.
                t.assertContains("gpt-5.6-sol", received, "the model never went out - the test is vacuous");
            }
        });

        h.test("the poll loop never sends the payload (p50 cadence read)", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> wait = new LinkedHashMap<>();
                wait.put("p50_s", 60.0);
                server.respond("/v1/wait", wait);

                FakeClock clock = new FakeClock();
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                FakeBatch[] held = new FakeBatch[1];

                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .clock(clock::now).sleep(clock::sleep).rng(() -> 1.0)
                        .poll(hd -> held[0].poll())
                        .useP50Cadence(true).pollJitter(0.0));
                job.submit(() -> {
                    Map<String, Object> payload = new LinkedHashMap<>();
                    payload.put("messages", List.of(Map.of("role", "user", "content", "SECRET-POLL-PROMPT")));
                    held[0] = new FakeBatch(2);
                    return held[0];
                });
                job.result();
                t.assertTrue(bw.flush(5.0));

                String received = server.everythingWeReceived();
                t.assertNotContains("SECRET-POLL-PROMPT", received, "the poll loop leaked the prompt");
                // positive control: the model DID go out (on the /v1/wait read).
                t.assertContains("gpt-5.6-sol", received, "the model never went out - the test is vacuous");
            }
        });

        h.test("split and retry never send the payload", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                        .onDeadline(() -> "SYNC").poll(hd -> true).useP50Cadence(false));
                job.submit(() -> new DummyHandle());

                List<Object> results = List.of(ok("r-1", "SECRET-RESULT-BODY"), err("r-2"));
                BatchResult res = job.split(results, List.of("r-1", "r-2"));

                BatchJob child = job.retryFailed(failedIds -> {
                    Map<String, Object> secret = new LinkedHashMap<>();
                    secret.put("prompt", "SECRET-RETRY-PROMPT");
                    return new DummyHandle();
                }, res);
                // Resolve the child so it actually contacts batchwatch (reports the
                // outcome of the retried batch) - that is the path a leak rides out.
                child.result();
                t.assertTrue(bw.flush(5.0));

                String received = server.everythingWeReceived();
                t.assertNotContains("SECRET-RESULT-BODY", received, "a landed result body leaked");
                t.assertNotContains("SECRET-RETRY-PROMPT", received, "the retry prompt leaked");
                // positive control: resolving the child DID report a job outcome.
                t.assertContains("gpt-5.6-sol", received, "the model never went out - the test is vacuous");
            }
        });

        return h;
    }

    // ----------------------------------------------------------------- helpers

    interface OptTweak {
        void apply(BatchJob.Options o);
    }

    /**
     * A job wired to the fake clock/sleep/rng and a poll-stepping batch, with the
     * schedule knobs supplied by the caller. rng defaults to 1.0 (the TOP of the
     * jitter window = the un-jittered interval) so a schedule test is not fighting
     * randomness; use_p50_cadence is off so the base is exactly as asked.
     */
    private static BatchJob job(FakeServer server, FakeBatch batch, FakeClock clock, OptTweak tweak) {
        Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
        BatchJob.Options o = new BatchJob.Options(bw, "gpt-5.6-sol")
                .clock(clock::now).sleep(clock::sleep).rng(() -> 1.0)
                .poll(hd -> batch.poll()).cancel(hd -> batch.cancel())
                .useP50Cadence(false);
        tweak.apply(o);
        BatchJob job = bw.batch(o);
        job.submit(() -> batch);
        return job;
    }

    /** A submitted job for the partial-completion split tests. */
    private static BatchJob splitJob(FakeServer server, DummyHandle handle) {
        Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
        BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
                .onDeadline(() -> "SYNC").poll(hd -> true).useP50Cadence(false));
        job.submit(() -> (handle != null ? handle : new DummyHandle()));
        return job;
    }

    // A provider batch output line is {custom_id, response|error}.

    private static Map<String, Object> ok(String cid) {
        return ok(cid, "ok");
    }

    private static Map<String, Object> ok(String cid, String value) {
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status_code", 200);
        resp.put("body", value);
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("custom_id", cid);
        line.put("response", resp);
        line.put("error", null);
        return line;
    }

    private static Map<String, Object> err(String cid) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("message", "boom");
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("custom_id", cid);
        line.put("response", null);
        line.put("error", error);
        return line;
    }

    private static Map<String, Object> httpErr(String cid, int code) {
        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("status_code", code);
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("custom_id", cid);
        line.put("response", resp);
        line.put("error", null);
        return line;
    }

    @SuppressWarnings("unchecked")
    private static String bodyOf(Object line) {
        if (!(line instanceof Map<?, ?> m)) {
            return null;
        }
        Object resp = m.get("response");
        return (resp instanceof Map<?, ?> r) ? String.valueOf(r.get("body")) : null;
    }
}
