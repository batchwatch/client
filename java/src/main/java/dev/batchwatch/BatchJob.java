package dev.batchwatch;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.DoubleSupplier;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The high-level batch job - the client does the annoying parts.
 *
 * <p>The epic's core promise is <em>"we take the callable, never the payload"</em>.
 * Every other batchwatch surface answers a question and hands the decision back
 * to you; this one carries it out. You hand us two callables - the batch-create
 * and the synchronous fallback - and we run them, watch the deadline, poll the
 * batch, and give you a result. We never see or construct the provider payload:
 * there is no field for it, by construction, exactly as with {@link Tracking}.
 *
 * <pre>{@code
 * BatchJob job = bw.batch("gpt-5.6-sol", "15m",
 *         () -> client.chat().completions().create(...));   // on_deadline
 * job.submit(() -> client.batches().create(...));
 * Object result = job.result();
 * }</pre>
 *
 * <p>What happens:
 * <ul>
 *   <li>{@link #submit} runs your batch-create callable and remembers the handle
 *       it returned and the time it started. We never look inside the handle
 *       beyond the questions we have to ask it - is it done, did it succeed,
 *       what did it return - and those go through callables you can override.
 *   <li>{@link #result} waits for the batch. If it finishes before the deadline
 *       you get its result; if the deadline arrives first, we cancel the batch
 *       (best-effort), run {@code onDeadline} and give you <em>that</em> instead.
 *   <li><b>Every fallback is a measured prediction outcome.</b> A deadline miss
 *       is the server's #101 {@code run_sync} case, reported down the SAME
 *       accuracy path {@link Tracking} already uses.
 * </ul>
 *
 * <p>The wait itself (#179) owns the poll loop so the caller does not: exponential
 * backoff with jitter, a rate-limit floor so a naive one-second loop against a
 * 24-hour job cannot fire 86,400 requests, a ceiling so the interval does not run
 * away, and a first cadence informed by our own measured p50 for the model. All
 * of it fails open: if batchwatch cannot tell us the p50, we poll on the fixed
 * fallback schedule rather than stopping.
 *
 * <p>The clock / sleep / rng seams exist for deterministic tests: the backoff
 * schedule and its jitter are pure functions of these, so a fake clock and a fake
 * rng pin the exact poll count with no real sleeps. Production leaves them as the
 * real monotonic clock, {@link Thread#sleep} and {@link Math#random}.
 */
public final class BatchJob {

    // ------------------------------------------------------------- poll cadence
    //
    // The floor is the rate-limit guard: never poll faster than this, no matter
    // how eager the schedule, because a one-second loop against a 24-hour job is
    // 86,400 requests and an angry provider. The ceiling stops the backoff
    // running away. The base is where the schedule starts when we have no p50 to
    // inform it. All three are seconds; every one is overridable on the Options.
    static final double POLL_FLOOR_S = 5.0;      // rate-limit floor
    static final double POLL_BASE_S = 5.0;       // first interval with no p50
    static final double POLL_CEILING_S = 300.0;  // backoff ceiling
    static final double POLL_BACKOFF = 2.0;      // multiplier each miss
    static final double POLL_JITTER = 0.5;       // full-jitter fraction

    // How much of a model's measured p50 we spend before the first poll. A median
    // queue time of forty minutes means the batch is very unlikely to be done in
    // the first few minutes, so polling then only burns rate limit.
    static final double POLL_P50_FRACTION = 0.5;

    private final Client bw;
    private final String model;
    private final String provider;
    private final Supplier<Object> onDeadline;
    private final Double deadlineS;

    private final Predicate<Object> poll;
    private final java.util.function.Consumer<Object> cancel;
    private final Function<Object, Object> resultOf;
    private final Predicate<Object> succeeded;
    private final Predicate<Object> expired;

    private final double pollFloor;
    private final double pollCeiling;
    private final double pollBase;
    private final double pollBackoff;
    private final double pollJitter;
    private final boolean useP50Cadence;

    // Injectable seams for deterministic tests; real time/random otherwise.
    private final DoubleSupplier clock;   // returns seconds (monotonic)
    private final java.util.function.DoubleConsumer sleep;
    private final DoubleSupplier rng;     // [0, 1)

    private Object handle;            // the provider's batch object
    private Double submittedAt;       // monotonic clock at submit
    private Object result;
    private boolean fellBack = false; // did the deadline guard fire?
    private boolean expiredFlag = false;  // did the batch hit the 24h expiry?
    private boolean resolved = false; // has result() run to completion?
    private Double interval = null;   // current backoff interval, lazily seeded
    private int pollCount = 0;        // how many times we asked "are you done?"

    // Per-job retry registry, lazily created so a job that never retries carries
    // no map. Keyed on the sorted failed-id set (#180).
    private Map<List<String>, BatchJob> retries;

    BatchJob(Options o) {
        this.bw = o.bw;
        this.model = o.model;
        this.provider = (o.provider != null) ? o.provider : "openai";
        this.onDeadline = o.onDeadline;
        this.deadlineS = Fields.seconds(o.deadline);

        this.poll = (o.poll != null) ? o.poll : BatchJob::defaultPoll;
        this.cancel = (o.cancel != null) ? o.cancel : BatchJob::defaultCancel;
        this.resultOf = (o.resultOf != null) ? o.resultOf : (h -> h);
        this.succeeded = (o.succeeded != null) ? o.succeeded : BatchJob::defaultSucceeded;
        this.expired = (o.expired != null) ? o.expired : BatchJob::defaultExpired;

        // pollInterval is #178's name for the (then-fixed) cadence. #179 split it
        // into pollBase (the FIRST interval before backoff) and an explicit
        // pollFloor (the rate-limit guard). We honour the old name as an alias so
        // #178's two-callable usage - and its tests, which set a tiny interval to
        // make the deadline fire fast - keep working untouched. When only
        // pollInterval is given, a small value is also taken as the floor so the
        // deadline-guard tests still poll as fast as they asked.
        double base = (o.pollBase != null) ? o.pollBase
                : (o.pollInterval != null ? o.pollInterval : POLL_BASE_S);
        double floor = (o.pollFloor != null) ? o.pollFloor
                : (o.pollInterval != null ? Math.min(o.pollInterval, POLL_FLOOR_S) : POLL_FLOOR_S);

        // The floor and ceiling are the two guard rails; the base is stored raw
        // because EVERY interval that reaches a sleep goes through clamp(), the
        // ONE place the floor and ceiling are applied (P7: one canonical clamp,
        // so the rate-limit floor cannot be half-removed).
        this.pollFloor = Math.max(0.001, floor);
        this.pollCeiling = Math.max(this.pollFloor, (o.pollCeiling != null) ? o.pollCeiling : POLL_CEILING_S);
        this.pollBase = Math.max(0.0, base);
        this.pollBackoff = Math.max(1.0, (o.pollBackoff != null) ? o.pollBackoff : POLL_BACKOFF);
        this.pollJitter = Math.min(1.0, Math.max(0.0, (o.pollJitter != null) ? o.pollJitter : POLL_JITTER));
        this.useP50Cadence = o.useP50Cadence;

        this.clock = (o.clock != null) ? o.clock : () -> System.nanoTime() / 1_000_000_000.0;
        this.sleep = (o.sleep != null) ? o.sleep : BatchJob::realSleep;
        this.rng = (o.rng != null) ? o.rng : Math::random;
    }

    // --------------------------------------------------------------- lifecycle

    /**
     * Run the caller's batch-create callable and remember the handle.
     *
     * <p>{@code create} is a zero-argument callable that returns the provider's
     * batch object - typically {@code () -> client.batches().create(...)}. We
     * call it, store what it returns, and start the deadline clock. We never
     * inspect the payload it built; the handle is opaque to us except for the
     * questions the poll/result callables ask of it.
     *
     * <p>Throwing from {@code create} is the caller's own error and is left
     * untouched - the batch never started, so there is nothing to guard.
     */
    public Object submit(Supplier<Object> create) {
        if (handle != null) {
            throw new BatchJobError(
                    "batchwatch: this job was already submitted - create a new "
                    + "bw.batch(...) for a second batch");
        }
        Object h = create.get();
        this.handle = h;
        this.submittedAt = clock.getAsDouble();
        return h;
    }

    /**
     * Block until the batch finishes, or the deadline fires.
     *
     * <p>Returns the batch result if it completed in time, otherwise the result
     * of {@code onDeadline}. Idempotent: a second call returns the same result
     * without re-waiting or re-reporting.
     *
     * @throws BatchJobError if called before {@link #submit}.
     */
    public Object result() {
        if (resolved) {
            return result;
        }
        if (handle == null) {
            throw new BatchJobError(
                    "batchwatch: result() before submit() - call "
                    + "job.submit(() -> client.batches().create(...)) first");
        }

        boolean completedInTime = waitLoop();
        if (completedInTime && succeeded.test(handle)) {
            result = resultOf.apply(handle);
            reportOutcome(false);
        } else {
            result = fallback(!completedInTime);
        }
        resolved = true;
        return result;
    }

    // ----------------------------------------------------------- the poll loop
    //
    // #179 owns the wait. The contract result() leans on is unchanged from #178:
    //   waitLoop() -> true  if the batch reached a terminal status before the
    //                       deadline; false if the deadline arrived first.
    //   It must NOT cancel, report, or fall back - deciding what a false means is
    //   result()'s job, so the waiting strategy stays independent of the policy.

    private boolean waitLoop() {
        interval = seedInterval();
        while (true) {
            PollState state = pollState();
            if (state != PollState.RUNNING) {
                return true;
            }
            if (pastDeadline()) {
                return false;
            }
            sleep.accept(sleepFor());
            interval = advanceInterval(interval);
        }
    }

    /**
     * Take one non-blocking step of the poll loop and report the state.
     *
     * <p>The non-blocking variant (#179): an async or worker context can drive the
     * wait itself instead of handing us a thread. Call it, read the returned
     * {@link PollState}, and - if it is {@link PollState#RUNNING} - sleep
     * {@link #nextInterval()} (already advanced) before the next call.
     * {@link #result()} is still the way to get the value once a step returns a
     * terminal state; this only reports where the batch is. It never sleeps and
     * never falls back - it is a single question.
     */
    public PollState pollOnce() {
        if (handle == null) {
            throw new BatchJobError(
                    "batchwatch: pollOnce() before submit() - call "
                    + "job.submit(() -> client.batches().create(...)) first");
        }
        if (interval == null) {
            interval = seedInterval();
        }
        PollState state = pollState();
        if (state == PollState.RUNNING) {
            interval = advanceInterval(interval);
        }
        return state;
    }

    /**
     * Seconds to sleep before the next {@link #pollOnce()}, jitter applied.
     * Already includes the rate-limit floor and the jitter, so an async driver
     * can sleep exactly this and match the blocking loop's cadence.
     */
    public double nextInterval() {
        if (interval == null) {
            interval = seedInterval();
        }
        return sleepFor();
    }

    /**
     * How many times we have asked the batch whether it is done. This is the
     * number that gets someone rate-limited, so it is exposed for a caller - and
     * a test - to assert a bound on.
     */
    public int pollCount() {
        return pollCount;
    }

    /** True once the batch was seen to reach the 24h expiry - a distinct state. */
    public boolean expired() {
        return expiredFlag;
    }

    /** True once the deadline guard has fired and the fallback was used. */
    public boolean fellBack() {
        return fellBack;
    }

    /** The provider handle {@link #submit} remembered, or {@code null}. */
    public Object handle() {
        return handle;
    }

    /**
     * Whether the handle succeeded, through this job's (possibly overridden)
     * {@code succeeded=} hook. Used by {@link BatchResult#fromHandle} so the
     * coarse whole-batch split honours a custom success predicate.
     */
    boolean succeededOf(Object handle) {
        return succeeded.test(handle);
    }

    private PollState pollState() {
        pollCount++;
        if (!poll.test(handle)) {
            return PollState.RUNNING;
        }
        // Terminal. Which kind?
        if (expired.test(handle)) {
            expiredFlag = true;
            return PollState.EXPIRED;
        }
        if (succeeded.test(handle)) {
            return PollState.DONE;
        }
        return PollState.FAILED;
    }

    // ------------------------------------------------------- cadence + backoff

    private double seedInterval() {
        double base = pollBase;
        if (useP50Cadence) {
            Double p50 = measuredP50();
            if (p50 != null && p50 > 0) {
                base = p50 * POLL_P50_FRACTION;
            }
        }
        return clamp(base);
    }

    private double advanceInterval(double current) {
        return clamp(current * pollBackoff);
    }

    private double clamp(double value) {
        return Math.max(pollFloor, Math.min(pollCeiling, value));
    }

    /**
     * The model's measured p50 queue time in seconds, or {@code null}.
     *
     * <p>Reuses the client's existing read of {@code /v1/wait} ({@link
     * Client#waitNow}) - no new route, no new payload field. Fails open by
     * construction: {@code waitNow} already swallows every error and returns
     * {@code null} when it cannot answer, and we defend once more here so a
     * malformed number can never take the poll loop down. A {@code null} means
     * "poll on the fixed schedule", never "stop polling".
     */
    private Double measuredP50() {
        try {
            Map<String, Object> info = bw.waitNow(model, provider, "batch");
            if (info == null) {
                return null;
            }
            for (String key : new String[] {"p50_s", "observed_wait_s", "planning_wait_s"}) {
                Object value = info.get(key);
                if (value instanceof Number n) {
                    return n.doubleValue();
                }
            }
            return null;
        } catch (RuntimeException e) {
            bw.debug("batchwatch: could not read p50 cadence (" + e + ") - polling on the fixed schedule");
            return null;
        }
    }

    private boolean pastDeadline() {
        if (deadlineS == null) {
            return false;
        }
        return (clock.getAsDouble() - submittedAt) >= deadlineS;
    }

    /**
     * Sleep before the next poll: jittered interval, clamped to the deadline.
     *
     * <p>Full jitter: the actual sleep is drawn uniformly from
     * {@code [max(floor, (1-jitter)*interval), interval]}. {@code interval} is
     * already floored (it comes from {@link #clamp}), and we floor the window
     * bottom too, so jitter can spread a fleet that all submitted at once without
     * any client ever dipping under the rate-limit floor. Then we clamp to the
     * deadline so a coarse interval never overshoots the guard.
     */
    private double sleepFor() {
        double iv = (interval != null) ? interval : clamp(pollBase);
        double low = Math.max(pollFloor, iv * (1.0 - pollJitter));
        double delay = low + (iv - low) * rng.getAsDouble();
        if (deadlineS == null) {
            return delay;
        }
        double remaining = deadlineS - (clock.getAsDouble() - submittedAt);
        return Math.max(0.0, Math.min(delay, remaining));
    }

    // ------------------------------------------------------------- fallback

    private Object fallback(boolean timedOut) {
        fellBack = true;
        // Best-effort cancel first, so we are not paying for a batch nobody will
        // read. A cancel failure is swallowed - the fallback matters more.
        try {
            cancel.accept(handle);
        } catch (RuntimeException e) {
            bw.debug("batchwatch: batch cancel failed (" + e + ") - continuing to the fallback");
        }

        if (onDeadline == null) {
            throw new BatchJobError(
                    "batchwatch: the batch " + whyFallback(timedOut, expiredFlag)
                    + " but no onDeadline fallback was given - pass an onDeadline "
                    + "callable to bw.batch(...)");
        }

        // Report BEFORE running the fallback: the outcome is already known, and
        // the report goes out on a background thread, so it costs the caller's
        // own call nothing. Reporting after would tie our measurement to how long
        // the caller's fallback takes.
        reportOutcome(true);
        return onDeadline.get();
    }

    private void reportOutcome(boolean fellBack) {
        try {
            bw.recordJobOutcome(model, provider, !fellBack, deadlineS);
        } catch (RuntimeException e) {
            bw.debug("batchwatch: could not report job outcome: " + e);
        }
    }

    // ------------------------------------------------- partial completion (#180)

    /**
     * Split the batch into landed / failed / expired, mapped by custom_id.
     *
     * <p>A real batch is not binary: a job of 20,000 requests can come back with
     * some landed, some failed per-request, and some never returned before the
     * 24h expiry. This is where silent data loss lives - a naive "the job
     * completed" reads all three as success. {@link BatchResult} separates them,
     * with counts and the per-request ids, so the caller can act.
     *
     * <p>{@code results} is the per-request outcomes the caller downloaded from
     * THEIR provider (we never fetch content). Each item is a map carrying a
     * {@code custom_id} and either a success or an error. {@code customIds} is the
     * full set the caller SUBMITTED; any id in it that has no result line is
     * <em>expired</em> (outstanding at the 24h cutoff). Mapping is by
     * {@code custom_id}, never by index: provider result ordering is not
     * guaranteed, and a zip-by-index is wrong in a way that shows up as
     * mislabelled data, not as an error.
     *
     * <p>Pass neither (both {@code null}) and we read the whole-batch terminal
     * status off the handle instead - a whole-batch expiry becomes an all-expired
     * result, a whole-batch failure an all-failed one.
     */
    public BatchResult split(List<?> results, List<String> customIds) {
        return BatchResult.fromResults(this, results, customIds);
    }

    /** split() from the handle's whole-batch terminal status (no per-request lines). */
    public BatchResult split() {
        return split(null, null);
    }

    /**
     * Resubmit ONLY the failed subset, once, with an idempotency key.
     *
     * <p>{@code resubmit} is a callable the caller hands us - {@code
     * resubmit(failedIds)} - that recreates a batch over just those ids. Same
     * epic rule: we take the callable, never the payload. We call it with the
     * list of failed {@code custom_id}s and remember the handle it returns as a
     * fresh child job.
     *
     * <p>Idempotent by construction: calling it twice submits ONE retry. The key
     * is the sorted set of failed ids - a pure function of WHAT is being retried,
     * not of when. A second call with the same failure set returns the same child
     * without resubmitting; a genuinely different failure set is a different retry
     * and does submit.
     *
     * @return the child {@link BatchJob}, or {@code null} when there is nothing to
     *     retry (an empty failure set is a no-op, not an empty batch).
     */
    public BatchJob retryFailed(Function<List<String>, Object> resubmit, BatchResult result) {
        BatchResult res = (result != null) ? result : split();
        // Sort + dedup the failed ids so the key is order-independent and a whole-
        // batch marker cannot double-count.
        Set<String> sortedSet = new TreeSet<>(res.failedIds());
        List<String> failedIds = new ArrayList<>(sortedSet);
        if (failedIds.isEmpty()) {
            return null;
        }
        if (retries == null) {
            retries = new LinkedHashMap<>();
        }
        if (retries.containsKey(failedIds)) {
            return retries.get(failedIds);
        }
        BatchJob child = new BatchJob(new Options(bw, model)
                .onDeadline(onDeadline).provider(provider));
        List<String> ids = new ArrayList<>(failedIds);
        child.submit(() -> resubmit.apply(ids));
        retries.put(failedIds, child);
        return child;
    }

    /** retryFailed against the current handle-derived split. */
    public BatchJob retryFailed(Function<List<String>, Object> resubmit) {
        return retryFailed(resubmit, null);
    }

    // ------------------------------------------------- duck-typed defaults
    //
    // Because a Java provider handle is an opaque Object, the defaults read a
    // status via a Map key, then via a status()/getStatus() method, then via a
    // public 'status' field - and cancel via a cancel() method. A provider whose
    // handle looks different passes poll= / cancel= / etc. on the Options.

    static boolean defaultPoll(Object handle) {
        return TERMINAL_STATUSES.contains(statusOf(handle));
    }

    static boolean defaultSucceeded(Object handle) {
        return SUCCESS_STATUSES.contains(statusOf(handle));
    }

    static boolean defaultExpired(Object handle) {
        return EXPIRED_STATUSES.contains(statusOf(handle));
    }

    static void defaultCancel(Object handle) {
        invokeNoArg(handle, "cancel");
    }

    /**
     * The lower-cased status string of a handle, or {@code ""}. Duck-typed: a Map
     * {@code "status"} key, else a {@code status()} / {@code getStatus()} method,
     * else a public {@code status} field. Reads nothing but the status - never
     * touches the payload.
     */
    static String statusOf(Object handle) {
        if (handle == null) {
            return "";
        }
        Object status = null;
        if (handle instanceof Map<?, ?> m) {
            status = m.get("status");
        }
        if (status == null) {
            status = invokeStatusMethod(handle, "status");
        }
        if (status == null) {
            status = invokeStatusMethod(handle, "getStatus");
        }
        if (status == null) {
            status = readField(handle, "status");
        }
        return (status == null) ? "" : String.valueOf(status).toLowerCase();
    }

    private static Object invokeStatusMethod(Object handle, String name) {
        try {
            var method = handle.getClass().getMethod(name);
            // The handle may be an instance of a NON-public class (a test fake, a
            // package-private provider wrapper). A public method on such a class
            // is inaccessible by default reflection - setAccessible lifts that so
            // duck-typing matches Python's getattr, which never cared about class
            // visibility.
            method.setAccessible(true);
            return method.invoke(handle);
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }

    private static Object readField(Object handle, String name) {
        try {
            var field = handle.getClass().getField(name);
            field.setAccessible(true);
            return field.get(handle);
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }

    private static void invokeNoArg(Object handle, String name) {
        if (handle == null) {
            return;
        }
        try {
            var method = handle.getClass().getMethod(name);
            method.setAccessible(true);
            method.invoke(handle);
        } catch (ReflectiveOperationException | RuntimeException e) {
            // Best-effort: a cancel that does not exist or fails is a no-op.
        }
    }

    private static void realSleep(double seconds) {
        try {
            long ms = (long) (seconds * 1000);
            int ns = (int) ((seconds * 1_000_000_000L) % 1_000_000L);
            Thread.sleep(Math.max(0, ms), Math.max(0, ns));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    static String whyFallback(boolean timedOut, boolean expired) {
        if (timedOut) {
            return "missed its deadline";
        }
        if (expired) {
            return "expired (24h)";
        }
        return "did not succeed";
    }

    // Terminal batch statuses across the providers we have seen. Mirrors the
    // Python client: completed / failed / expired / cancelled plus OpenAI's
    // "finalizing"-then-"completed" and Anthropic's "ended".
    static final Set<String> TERMINAL_STATUSES = Set.of(
            "completed", "complete", "succeeded", "success",
            "failed", "error", "errored",
            "expired", "cancelled", "canceled", "ended");

    // The 24h expiry is a TERMINAL state, and a DISTINCT one - counting it as
    // completed pollutes accuracy, counting it as a plain failure loses the
    // "queue was slow" signal, so it is named separately.
    static final Set<String> EXPIRED_STATUSES = Set.of("expired");

    static final Set<String> SUCCESS_STATUSES = Set.of(
            "completed", "complete", "succeeded", "success", "ended");

    // ---------------------------------------------------------------- options

    /**
     * Named-style arguments for {@link Client#batch(Options)}. Fluent - chain
     * them. Only the client and the model are required; everything else has a
     * sane default. The {@code clock}/{@code sleep}/{@code rng} seams and the
     * {@code poll}/{@code cancel}/{@code resultOf}/{@code succeeded}/{@code
     * expired} overrides are here for tests and for a provider whose handle does
     * not duck-type to the default shape.
     */
    public static final class Options {
        private final Client bw;
        private final String model;
        private String provider;
        private String deadline;
        private Supplier<Object> onDeadline;

        private Predicate<Object> poll;
        private java.util.function.Consumer<Object> cancel;
        private Function<Object, Object> resultOf;
        private Predicate<Object> succeeded;
        private Predicate<Object> expired;

        private Double pollBase;
        private Double pollFloor;
        private Double pollCeiling;
        private Double pollBackoff;
        private Double pollJitter;
        private Double pollInterval;   // #178 alias for the fixed cadence
        private boolean useP50Cadence = true;

        private DoubleSupplier clock;
        private java.util.function.DoubleConsumer sleep;
        private DoubleSupplier rng;

        public Options(Client bw, String model) {
            this.bw = bw;
            this.model = model;
        }

        public Options provider(String v) {
            this.provider = v;
            return this;
        }

        public Options deadline(String v) {
            this.deadline = v;
            return this;
        }

        public Options onDeadline(Supplier<Object> v) {
            this.onDeadline = v;
            return this;
        }

        public Options poll(Predicate<Object> v) {
            this.poll = v;
            return this;
        }

        public Options cancel(java.util.function.Consumer<Object> v) {
            this.cancel = v;
            return this;
        }

        public Options resultOf(Function<Object, Object> v) {
            this.resultOf = v;
            return this;
        }

        public Options succeeded(Predicate<Object> v) {
            this.succeeded = v;
            return this;
        }

        public Options expired(Predicate<Object> v) {
            this.expired = v;
            return this;
        }

        public Options pollBase(double v) {
            this.pollBase = v;
            return this;
        }

        public Options pollFloor(double v) {
            this.pollFloor = v;
            return this;
        }

        public Options pollCeiling(double v) {
            this.pollCeiling = v;
            return this;
        }

        public Options pollBackoff(double v) {
            this.pollBackoff = v;
            return this;
        }

        public Options pollJitter(double v) {
            this.pollJitter = v;
            return this;
        }

        /** #178's fixed poll cadence; also the floor when nothing else is set. */
        public Options pollInterval(double v) {
            this.pollInterval = v;
            return this;
        }

        public Options useP50Cadence(boolean v) {
            this.useP50Cadence = v;
            return this;
        }

        /** Injectable monotonic clock (seconds) for deterministic tests. */
        public Options clock(DoubleSupplier v) {
            this.clock = v;
            return this;
        }

        /** Injectable sleep (seconds) for deterministic tests. */
        public Options sleep(java.util.function.DoubleConsumer v) {
            this.sleep = v;
            return this;
        }

        /** Injectable rng in [0, 1) for deterministic tests. */
        public Options rng(DoubleSupplier v) {
            this.rng = v;
            return this;
        }
    }
}
