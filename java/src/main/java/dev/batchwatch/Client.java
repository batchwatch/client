package dev.batchwatch;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * batchwatch client.
 *
 * <p>Two rules shape this class.
 *
 * <p><b>It never fails upward.</b> If batchwatch is down, slow or broken, the
 * caller's batch job must not feel it. Every network call runs on a daemon
 * thread with a short timeout on both connect and read, and every error is
 * swallowed and routed to the optional debug logger. The only exception that
 * ever leaves this module is the caller's own.
 *
 * <p><b>It never sends content.</b> Prompts, completions, system prompts, tool
 * calls, file names - none of it. The body is built from a fixed allowlist of
 * fields: provider, model, mode, endpoint, request count, token counts and
 * timestamps. There is no field to put text in, by construction.
 *
 * <pre>{@code
 * import dev.batchwatch.Client;
 *
 * Client bw = new Client("bw_...");            // token is optional
 *
 * // 1) before you submit: does this belong in the queue?
 * if (bw.shouldBatch("gpt-5.6-sol", "15m")) {
 *     // job = client.batches.create(...);
 * } else {
 *     // answer = client.chat.completions.create(...);
 * }
 *
 * // 2) measure it
 * Tracking t = bw.track("gpt-5.6-sol", 9720);
 * // ...
 * t.done(4519);
 * }</pre>
 */
public final class Client {

    /**
     * The sixteen field names that may leave the machine (the same list as all
     * the other clients). Public, so a test - or a curious user - can point at
     * the exact barrier.
     */
    public static final Set<String> ALLOWED_FIELDS = Fields.ALLOWED_FIELDS;

    public static final String VERSION = Fields.VERSION;

    /**
     * Remove everything not on the allowlist. The last stop before the network
     * - the place you point to when someone asks "how do you know a prompt
     * cannot get out".
     */
    public static Map<String, Object> sanitize(Map<String, Object> body) {
        return Fields.sanitize(body);
    }

    private final String token;
    private final String base;
    private final double timeout;
    private final boolean enabled;
    private final Consumer<String> logger;
    private final Spool spool;

    // The background threads are cleaned up as we go. CopyOnWriteArrayList
    // tolerates a thread removing itself while flush() iterates.
    private final CopyOnWriteArrayList<Thread> threads = new CopyOnWriteArrayList<>();

    private volatile double spoolLast = 0.0;
    private final Object spoolLock = new Object();

    // Latest advice per model (#101). When shouldBatch answers, we store here
    // what we recommended + the quoted percentiles, so the NEXT completion for
    // the same model can attach them. The correlation is a documented
    // approximation: latest-advice-per-model, not per-job.
    private final java.util.concurrent.ConcurrentHashMap<String, Advice> adviceCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    // java.net.http.HttpClient is thread-safe and shared across calls.
    // connectTimeout covers the connection; HttpRequest.timeout covers the
    // whole exchange (including reading). Together they keep a black-hole server
    // that never answers from holding us captive longer than the deadline.
    private final HttpClient http;

    // ---------------------------------------------------------- constructors

    /** Anonymous client with all defaults ($BATCHWATCH_TOKEN if set). */
    public Client() {
        this(new Options());
    }

    /** Client with a token; everything else default. */
    public Client(String token) {
        this(new Options().token(token));
    }

    /**
     * Full setup via {@link Options}. Java has no named arguments, so a small
     * options builder gives the same readability as Python's keyword arguments
     * without half a dozen constructor overloads.
     */
    public Client(Options o) {
        String t = (o.token != null) ? o.token : System.getenv("BATCHWATCH_TOKEN");
        this.token = (t == null || t.isEmpty()) ? null : t;
        String b = (o.baseUrl != null) ? o.baseUrl : Fields.defaultUrl();
        this.base = b.replaceAll("/+$", "");
        this.timeout = (o.timeout != null) ? o.timeout : Fields.defaultTimeout();
        this.enabled = o.enabled;
        this.logger = o.logger;

        // Path: omitted => default; explicit null => spooling off; otherwise the
        // supplied path.
        String spoolPath = o.spoolSet ? o.spool : Fields.defaultSpool();
        // Without a key /v1/calls/complete cannot accept, so a spool file could
        // never be sent. So we do not write it.
        this.spool = (spoolPath != null && this.token != null)
                ? new Spool(spoolPath, Fields.MAX_BYTES, this.logger)
                : null;
        if (spoolPath != null && this.token == null) {
            debug("batchwatch: no token - spool turned off "
                    + "(/v1/calls/complete requires a key)");
        }

        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis((long) (this.timeout * 1000)))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    /**
     * Named arguments for the constructor. Fluent - chain them together.
     * {@code spool(...)} distinguishes "omitted" (default path) from "null"
     * (off).
     */
    public static final class Options {
        private String token;
        private String baseUrl;
        private Double timeout;
        private boolean enabled = true;
        private Consumer<String> logger;
        private String spool;
        private boolean spoolSet = false;

        public Options token(String v) {
            this.token = v;
            return this;
        }

        public Options baseUrl(String v) {
            this.baseUrl = v;
            return this;
        }

        public Options timeout(double v) {
            this.timeout = v;
            return this;
        }

        public Options enabled(boolean v) {
            this.enabled = v;
            return this;
        }

        public Options logger(Consumer<String> v) {
            this.logger = v;
            return this;
        }

        /** Path to the spool file, or {@code null} to turn spooling off. */
        public Options spool(String v) {
            this.spool = v;
            this.spoolSet = true;
            return this;
        }
    }

    // -------------------------------------------------------------- accessors

    public String token() {
        return token;
    }

    public boolean enabled() {
        return enabled;
    }

    public double timeout() {
        return timeout;
    }

    /**
     * The Spool object, or {@code null} when spooling is inactive (no token, or
     * the path turned off). Mirror of Ruby's {@code attr_reader :spool} and
     * PHP's {@code spool()}.
     */
    public Spool spool() {
        return spool;
    }

    /** Whether spooling is active (token present and a path chosen). */
    public boolean spoolActive() {
        return spool != null;
    }

    // ---------------------------------------------------------------- core

    /**
     * One HTTP call. Throws on error - only public methods swallow.
     *
     * @return the response JSON as a Map, or null on an empty body.
     */
    Map<String, Object> call(String path, String method, Object body, Double timeout) {
        return call(path, method, body, timeout, null);
    }

    /**
     * As {@link #call(String, String, Object, Double)}, but with an optional
     * {@code Idempotency-Key}. On the write routes ({@code /v1/calls} and
     * {@code /v1/calls/complete}) it lets the server dedup a re-send: the same
     * body + same key writes the measurement once, no matter how many times a
     * die-and-reflush sends it (#30). The key is derived from the measurement
     * (see {@link Fields#idemStart}/{@link Fields#idemComplete}), so the replay
     * carries the same key as the first attempt. Null = no header.
     */
    Map<String, Object> call(String path, String method, Object body, Double timeout, String idem) {
        double deadline = (timeout != null) ? timeout : this.timeout;
        HttpRequest.BodyPublisher publisher;
        String data = null;
        if (body != null) {
            data = Json.write(body);
            publisher = HttpRequest.BodyPublishers.ofString(data, StandardCharsets.UTF_8);
        } else {
            publisher = HttpRequest.BodyPublishers.noBody();
        }

        HttpRequest.Builder rb = HttpRequest.newBuilder()
                .uri(URI.create(base + path))
                // HttpRequest.timeout covers the whole exchange; together with
                // HttpClient.connectTimeout, a server that accepts but never
                // answers cannot hold us captive longer than the deadline.
                .timeout(Duration.ofMillis((long) (deadline * 1000)))
                .header("user-agent", "batchwatch-java/" + Fields.VERSION)
                .method(method, publisher);
        if (data != null) {
            rb.header("content-type", "application/json");
        }
        if (token != null) {
            rb.header("authorization", "Bearer " + token);
        }
        if (idem != null && !idem.isEmpty()) {
            rb.header("idempotency-key", idem);
        }

        try {
            HttpResponse<String> res = http.send(rb.build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int code = res.statusCode();
            String raw = (res.body() != null) ? res.body() : "";
            if (code < 200 || code >= 300) {
                throw new HttpError(code, raw);
            }
            return raw.strip().isEmpty() ? null : Json.readObject(raw);
        } catch (HttpError e) {
            throw e;
        } catch (Exception e) {
            // Interrupt, timeout, connection refused, TLS error etc. - all
            // become a RuntimeException that the public methods swallow.
            throw new RuntimeException("batchwatch network error: " + e, e);
        }
    }

    /**
     * Run on a daemon thread. Errors are swallowed - this must never take the
     * caller's own call down with it.
     */
    Thread inBackground(Runnable fn) {
        if (!enabled) {
            return null;
        }
        Thread t = new Thread(() -> {
            try {
                fn.run();
            } catch (HttpError e) {
                debug("batchwatch " + e.status() + ": " + e.body());
            } catch (Exception e) {
                debug("batchwatch unavailable: " + e);
            }
        });
        t.setDaemon(true);
        t.setName("batchwatch-submit");
        t.start();
        // Clean up threads that have finished, so the list does not grow without
        // end in a long-running process.
        threads.removeIf(x -> !x.isAlive());
        threads.add(t);
        return t;
    }

    /**
     * Wait for outstanding submissions. Call it before the process exits.
     * Returns true if everything finished within the deadline.
     */
    public boolean flush(double timeout) {
        long deadline = System.nanoTime() + (long) (timeout * 1_000_000_000L);
        for (Thread t : new ArrayList<>(threads)) {
            long restNs = deadline - System.nanoTime();
            if (restNs < 0) {
                restNs = 0;
            }
            try {
                t.join(restNs / 1_000_000L, (int) (restNs % 1_000_000L));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        threads.removeIf(x -> !x.isAlive());
        return threads.isEmpty();
    }

    /** Convenience overload with the same 5-second deadline as the other clients. */
    public boolean flush() {
        return flush(5.0);
    }

    // ---------------------------------------------------------- decision

    /**
     * What the queue is doing right now, or null if we cannot say.
     */
    public Map<String, Object> waitNow(String model, String provider, String mode) {
        try {
            String q = "provider=" + enc(provider) + "&model=" + enc(model) + "&mode=" + enc(mode);
            Map<String, Object> r = call("/v1/wait?" + q, "GET", null, null);
            if (r == null || "insufficient_data".equals(r.get("verdict"))) {
                return null;
            }
            return r;
        } catch (Exception e) {
            debug("batchwatch wait failed: " + e);
            return null;
        }
    }

    /** waitNow with default provider "openai" and mode "batch". */
    public Map<String, Object> waitNow(String model) {
        return waitNow(model, "openai", "batch");
    }

    /**
     * The full verdict. Returns null if we cannot answer.
     *
     * <p>output_tokens is usually UNKNOWN at this point - the model decides
     * them. The default is therefore null, not zero. Sending zero would make
     * the server compute the saving on zero output, and output costs five to
     * six times as much as input: the answer would be systematically too low,
     * without anyone able to see it. If you know a cap, send maxTokens.
     */
    public Map<String, Object> advice(String model, String maxWait, String provider,
            Integer inputTokens, Integer outputTokens, Integer maxTokens, String risk) {
        StringBuilder q = new StringBuilder();
        q.append("provider=").append(enc(provider));
        q.append("&model=").append(enc(model));
        q.append("&risk=").append(enc(risk));
        if (inputTokens != null) {
            q.append("&input_tokens=").append(inputTokens.intValue());
        }
        if (outputTokens != null) {
            q.append("&output_tokens=").append(outputTokens.intValue());
        }
        if (maxTokens != null) {
            q.append("&max_tokens=").append(maxTokens.intValue());
        }
        if (maxWait != null) {
            q.append("&max_wait=").append(enc(maxWait));
        }
        try {
            return call("/v1/should-i-batch?" + q, "GET", null, null);
        } catch (Exception e) {
            debug("batchwatch advice failed: " + e);
            return null;
        }
    }

    /** advice with only model and an optional maxWait; the rest default. */
    public Map<String, Object> advice(String model, String maxWait) {
        return advice(model, maxWait, "openai", null, null, null, "p90");
    }

    public Map<String, Object> advice(String model) {
        return advice(model, null, "openai", null, null, null, "p90");
    }

    /**
     * true/false. On any doubt you get your default back.
     *
     * <p>We never guess on the caller's behalf: if we cannot answer, the caller
     * gets their own predetermined value. The default is false - "run it
     * synchronously" - which is the safe way to be wrong, because a synchronous
     * call just costs more, while an unexpected eight-hour queue can take a
     * product down.
     */
    public boolean shouldBatch(String model, String maxWait, boolean deflt, String provider,
            Integer inputTokens, Integer outputTokens, Integer maxTokens, String risk) {
        Map<String, Object> r = advice(model, maxWait,
                provider != null ? provider : "openai",
                inputTokens, outputTokens, maxTokens,
                risk != null ? risk : "p90");
        if (r == null) {
            return deflt;
        }
        Object v = r.get("verdict");
        boolean answer;
        if ("run_batch".equals(v)) {
            answer = true;
        } else if ("run_sync".equals(v) || "batch_at".equals(v)) {
            answer = false;
        } else {
            answer = deflt;
        }
        rememberAdvice(model, answer, maxWait, r);
        return answer;
    }

    /**
     * Store the advice we just gave for THIS model (#101). Only numbers and our
     * own decision end up here - no user data. The quoted percentiles are taken
     * from the server's response; if one of them is missing, we store null and
     * simply do not attach it (rule #30: no invented 0).
     */
    private void rememberAdvice(String model, boolean actedVerdict, String maxWait, Map<String, Object> response) {
        adviceCache.put(model, new Advice(
                actedVerdict,
                Fields.seconds(maxWait),
                numberOrNull(response.get("p50_s")),
                numberOrNull(response.get("p90_s"))));
    }

    private static Double numberOrNull(Object v) {
        return (v instanceof Number n) ? n.doubleValue() : null;
    }

    /**
     * The latest advice for a model, or null. The approximation is
     * latest-advice-per-model: the newest shouldBatch attaches to the next
     * completion of the same model.
     */
    Advice getAdvice(String model) {
        return adviceCache.get(model);
    }

    /** shouldBatch with default=false (run synchronously on doubt). */
    public boolean shouldBatch(String model, String maxWait) {
        return shouldBatch(model, maxWait, false, "openai", null, null, null, "p90");
    }

    /** shouldBatch with an explicit default. */
    public boolean shouldBatch(String model, String maxWait, boolean deflt) {
        return shouldBatch(model, maxWait, deflt, "openai", null, null, null, "p90");
    }

    public boolean shouldBatch(String model) {
        return shouldBatch(model, null, false, "openai", null, null, null, "p90");
    }

    // ------------------------------------------------------------- measurement

    /**
     * Measure one call. Submission happens in the background.
     *
     * <p>No exception from batchwatch ever reaches the caller. Call
     * {@code done()} on the returned {@link Tracking} when the call is finished.
     * For a try-with-block idiom, see {@link #track(String, Integer,
     * java.util.function.Consumer)}.
     */
    public Tracking track(String model, String provider, String mode, int requests,
            Integer inputTokens, String endpoint) {
        Tracking t = new Tracking(this, provider, model, mode, requests, inputTokens, endpoint);
        t.start();
        return t;
    }

    /** track with defaults provider "openai", mode "batch", requests 1. */
    public Tracking track(String model, Integer inputTokens) {
        return track(model, "openai", "batch", 1, inputTokens, null);
    }

    public Tracking track(String model) {
        return track(model, "openai", "batch", 1, null, null);
    }

    /**
     * Measure one call with a callback. Works like the Python context manager:
     * it closes the measurement for you, including on the error path. An
     * exception from your own block is recorded as "failed" and re-thrown
     * untouched - we swallow our own errors, never the caller's.
     */
    public Tracking track(String model, Integer inputTokens, Consumer<Tracking> block) {
        Tracking t = track(model, inputTokens);
        try {
            block.accept(t);
        } catch (RuntimeException | Error e) {
            t.done(null, "failed", null);
            throw e;
        }
        if (!t.finished()) {
            t.done();
        }
        return t;
    }

    // ------------------------------------------------------- read your own key

    /**
     * The measurements THIS key has contributed, newest page first. Requires a
     * key.
     *
     * <p>{@code GET /v1/calls/mine} returns everything the service holds that
     * came from your key - the only readback there is: there is no route to a
     * single call by id, and none to anyone else's rows. Use it to verify a
     * measurement landed after {@link #track(String, Integer)} /
     * {@link #flushSpool()}.
     *
     * <p>Returns the server's row verbatim: {@code {"label", "count", "next",
     * "calls": [...], "note"}}. {@code next} is a ready-made relative URL for
     * the following page ({@code null} on the last), keyed on
     * {@code started_server} so a walk cannot skip a row that arrives mid-walk.
     *
     * <p>Like the subscription routes this does NOT fail open: the route is
     * per-key, so without one we raise {@link BatchwatchAuthError} rather than
     * pretend.
     *
     * @param after unix seconds; only rows whose {@code started_server} is
     *     strictly greater come back. Null for the first page.
     * @param limit rows per page, clamped server-side to 1-1000 (default 500).
     *     Null to leave it off the query.
     */
    public Map<String, Object> myCalls(Long after, Integer limit) {
        requireKey("myCalls");
        StringBuilder q = new StringBuilder();
        if (after != null) {
            q.append(q.length() == 0 ? "" : "&").append("after=").append(after.longValue());
        }
        if (limit != null) {
            q.append(q.length() == 0 ? "" : "&").append("limit=").append(limit.intValue());
        }
        String path = (q.length() == 0) ? "/v1/calls/mine" : "/v1/calls/mine?" + q;
        return call(path, "GET", null, null);
    }

    /** myCalls for the first page, no {@code after}/{@code limit} filter. */
    public Map<String, Object> myCalls() {
        return myCalls(null, null);
    }

    /**
     * THIS key's tier, contribution status and quota. Requires a key.
     *
     * <p>{@code GET /v1/keys/current} returns the row verbatim: {@code {"label",
     * "tier", "contributing", "recent_measurements", "required", "window_days",
     * "delayed_by_s", "live", "quota": {...}}}. {@code tier} is the effective
     * tier derived from your measurements ({@code free} / {@code contributor};
     * only {@code paid} is operator-assigned), and {@code quota} reports the
     * calls window for the gated routes.
     *
     * <p>Like {@link #myCalls()} this does NOT fail open: without a key there is
     * no key to describe, so we raise {@link BatchwatchAuthError}.
     */
    public Map<String, Object> keyStatus() {
        requireKey("keyStatus");
        return call("/v1/keys/current", "GET", null, null);
    }

    // ---------------------------------------------------------- subscription

    /**
     * Subscribe to outcome alerts for THIS key. Returns the created row.
     *
     * <p>{@code channel} is {@code "webhook"} or {@code "slack"}, {@code target}
     * an https URL. {@code secret} applies only to webhook: leave it out and the
     * server makes one itself and returns the plaintext ONCE in {@code secret} -
     * read it off the result and configure your receiver, it never comes back.
     * {@code providers}/{@code models} are comma-separated strings (omit = all),
     * {@code minSeverity} is {@code "degraded"} or {@code "severe"} (sent as
     * {@code min_severity}). Only the fields you set leave the machine.
     *
     * <p>Unlike the measurement path, this one does NOT fail open: subscribing is
     * an explicit action against a per-key route, so without a key we raise
     * {@link BatchwatchAuthError} rather than silently pretend.
     */
    public Map<String, Object> subscribe(SubscribeOptions opts) {
        requireKey("subscribe");
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("channel", opts.channel);
        body.put("target", opts.target);
        if (opts.secret != null) {
            body.put("secret", opts.secret);
        }
        if (opts.providers != null) {
            body.put("providers", opts.providers);
        }
        if (opts.models != null) {
            body.put("models", opts.models);
        }
        if (opts.minSeverity != null) {
            body.put("min_severity", opts.minSeverity);
        }
        return call("/v1/subscriptions", "POST", body, null);
    }

    /** subscribe with just a channel and target; the rest default to "all". */
    public Map<String, Object> subscribe(String channel, String target) {
        return subscribe(new SubscribeOptions(channel, target));
    }

    /**
     * Named-style arguments for {@link #subscribe(SubscribeOptions)}. Fluent -
     * chain them together. Only {@code channel} and {@code target} are required;
     * a field left unset is not sent (so the server reads it as "all").
     */
    public static final class SubscribeOptions {
        private final String channel;
        private final String target;
        private String secret;
        private String providers;
        private String models;
        private String minSeverity;

        public SubscribeOptions(String channel, String target) {
            this.channel = channel;
            this.target = target;
        }

        public SubscribeOptions secret(String v) {
            this.secret = v;
            return this;
        }

        public SubscribeOptions providers(String v) {
            this.providers = v;
            return this;
        }

        public SubscribeOptions models(String v) {
            this.models = v;
            return this;
        }

        public SubscribeOptions minSeverity(String v) {
            this.minSeverity = v;
            return this;
        }
    }

    /**
     * THIS key's active subscriptions, as a list. Never the secret.
     *
     * <p>{@code GET /v1/subscriptions} wraps the list in
     * {@code {"subscriptions": [...]}}; this unwraps it and hands back the list.
     * Like {@link #subscribe} it requires a key and does not fail open.
     */
    @SuppressWarnings("unchecked")
    public List<Object> subscriptions() {
        requireKey("subscriptions");
        Map<String, Object> r = call("/v1/subscriptions", "GET", null, null);
        Object subs = (r == null) ? null : r.get("subscriptions");
        return (subs instanceof List<?>) ? (List<Object>) subs : new ArrayList<>();
    }

    /**
     * Revoke one of your OWN subscriptions by numeric id. Returns the response.
     *
     * <p>{@code DELETE /v1/subscriptions/{id}}. Like {@link #subscribe} it
     * requires a key and does not fail open.
     */
    public Map<String, Object> unsubscribe(long subId) {
        requireKey("unsubscribe");
        return call("/v1/subscriptions/" + subId, "DELETE", null, null);
    }

    /**
     * A high-level batch job: deadline guard (#178), poll loop (#179), partial
     * completion (#180).
     *
     * <p>The epic's promise: <em>we take the callable, never the payload.</em>
     * You give us the two callables - the batch-create and the synchronous
     * fallback - and we run them, watch the deadline, poll the batch, and hand
     * back a result. We never see or construct the provider payload, exactly as
     * with {@link #track}.
     *
     * <pre>{@code
     * BatchJob job = bw.batch("gpt-5.6-sol", "15m",
     *         () -> client.chat().completions().create(...));   // on_deadline
     * job.submit(() -> client.batches().create(...));
     * Object result = job.result();
     * }</pre>
     *
     * <p>If the batch finishes before the deadline you get its result; if the
     * deadline arrives first we cancel the batch (best-effort), run
     * {@code onDeadline} and return that instead. Every fallback is reported down
     * the existing #101 accuracy path ({@code acted_verdict=false} on a
     * completion) so the server can score the prediction; nothing new is sent.
     *
     * @param model the model name, as everywhere else in the client.
     * @param deadline how long to wait before falling back - "15m", "6h", a bare
     *     number of seconds, or {@code null} for no guard. Same duration language
     *     as {@link #shouldBatch}'s {@code maxWait}.
     * @param onDeadline zero-argument callable run when the deadline fires, whose
     *     result becomes the job's result. Required only if a deadline can fire.
     * @return a fresh {@link BatchJob}; configure its cadence via
     *     {@link BatchJob.Options} and {@link #batch(BatchJob.Options)}.
     */
    public BatchJob batch(String model, String deadline, java.util.function.Supplier<Object> onDeadline) {
        return new BatchJob(new BatchJob.Options(this, model)
                .deadline(deadline).onDeadline(onDeadline));
    }

    /** batch with no deadline guard (polls until the batch is terminal). */
    public BatchJob batch(String model) {
        return new BatchJob(new BatchJob.Options(this, model));
    }

    /**
     * Full setup for a batch job via {@link BatchJob.Options}: cadence, provider
     * shape overrides, and the injectable clock/sleep/rng test seams.
     */
    public BatchJob batch(BatchJob.Options options) {
        return new BatchJob(options);
    }

    /**
     * Report a deadline-guard outcome down the existing #101 path.
     *
     * <p>The deadline guard is a {@link #shouldBatch}-style prediction carried
     * out: when it falls back, the outcome is the server's {@code run_sync} case
     * ("batching would have missed"). #101 already carries exactly that - a
     * completion measurement bearing {@code acted_verdict} and {@code deadline_s},
     * which the server judges against its own measured duration and rolls into
     * {@code /v1/accuracy}. So we seed the same per-model advice slot
     * {@link #shouldBatch} writes and emit a completion through the SAME
     * {@link #track} path - no second reporter, no new route.
     *
     * <p>A completion in time carries {@code acted_verdict=true} (the batch held
     * the deadline); a fallback carries {@code false}. Both sides are reported,
     * which is what keeps the accuracy number honest. Percentiles are omitted,
     * not invented as zero (rule #30): the guard did not quote a p90.
     */
    void recordJobOutcome(String model, String provider, boolean actedVerdict, Double deadlineS) {
        adviceCache.put(model, new Advice(actedVerdict, deadlineS, null, null));
        Tracking t = track(model, provider, "batch", 1, null, null);
        t.done();
    }

    /**
     * Raise clearly when there is no key. The read-your-own routes are per-key -
     * with none there is no key to read, so we say so instead of a silent
     * no-op.
     */
    private void requireKey(String action) {
        if (token == null) {
            throw new BatchwatchAuthError(
                    "batchwatch: " + action + " requires a key - set token=... or "
                    + "$BATCHWATCH_TOKEN");
        }
    }

    // --------------------------------------------------------------- spool

    /**
     * Send everything waiting on disk. Returns the number accepted.
     *
     * <p>Synchronous and safe to call from a shutdown hook. Never throws.
     * Records the server rejects as invalid are dropped - they never become
     * valid - and the count is logged.
     */
    public int flushSpool(Double timeout) {
        if (spool == null || !enabled) {
            return 0;
        }
        List<Map<String, Object>> records = spool.take();
        if (records.isEmpty()) {
            return 0;
        }
        int sent = 0;
        List<Map<String, Object>> rest = new ArrayList<>(records);
        while (!rest.isEmpty()) {
            int n = Math.min(Fields.MAX_BATCH, rest.size());
            List<Map<String, Object>> group = new ArrayList<>(rest.subList(0, n));
            List<Map<String, Object>> remaining = new ArrayList<>(rest.subList(n, rest.size()));
            Map<String, Object> r;
            try {
                double t = (timeout != null) ? timeout : Math.max(this.timeout, 10.0);
                // The key is derived from the group itself: a replay after a
                // crash chunks the records identically (the spool preserves
                // order), so the key is the same and the server dedups the
                // double write.
                r = call("/v1/calls/complete", "POST", group, t, Fields.idemComplete(group));
            } catch (Exception e) {
                debug("batchwatch: spool could not be sent: " + e);
                // The group that failed stays put together with the rest.
                List<Map<String, Object>> leftover = new ArrayList<>(group);
                leftover.addAll(remaining);
                spool.keep(leftover);
                return sent;
            }
            sent += intField(r, "accepted");
            int rejected = intField(r, "rejected");
            if (rejected > 0) {
                debug("batchwatch: " + rejected + " spooled measurements were rejected and dropped");
            }
            rest = remaining;
        }
        spool.keep(new ArrayList<>());
        debug("batchwatch: " + sent + " spooled measurements sent");
        return sent;
    }

    /** flushSpool without an explicit timeout. */
    public int flushSpool() {
        return flushSpool(null);
    }

    /**
     * Called from the background thread AFTER a successful call - so we know the
     * network is up right now, and we avoid hammering a server that will not
     * answer anyway.
     */
    void maybeDrainSpool() {
        if (spool == null) {
            return;
        }
        double now = monotonic();
        synchronized (spoolLock) {
            if (now - spoolLast < Fields.SPOOL_INTERVAL_S) {
                return;
            }
            spoolLast = now;
        }
        try {
            flushSpool();
        } catch (Exception e) {
            debug("batchwatch: spool drain failed: " + e);
        }
    }

    /** Store a FINISHED measurement that could not be delivered. */
    void spoolMeasurement(Map<String, Object> body) {
        if (spool != null) {
            spool.append(body);
        } else {
            debug("batchwatch: the measurement was lost (no spool)");
        }
    }

    // ----------------------------------------------------------------- private

    private static int intField(Map<String, Object> r, String key) {
        if (r == null) {
            return 0;
        }
        Object v = r.get(key);
        if (v instanceof Number n) {
            return n.intValue();
        }
        return 0;
    }

    private static String enc(String v) {
        return URLEncoder.encode(v, StandardCharsets.UTF_8);
    }

    private static double monotonic() {
        return System.nanoTime() / 1_000_000_000.0;
    }

    void debug(String message) {
        if (logger != null) {
            logger.accept(message);
        }
    }

    // ------------------------------------------------------------ shared shortcut

    private static volatile Client shared;

    /**
     * Shortcut that uses a shared default client, to get going quickly.
     *
     * <p>Named {@code trackDefault} and not {@code track}: Java does not allow a
     * static and an instance method with the same signature in the same class,
     * so the module shortcut (Python's/Ruby's free {@code track}) gets its own
     * name.
     */
    public static Tracking trackDefault(String model, Integer inputTokens) {
        if (shared == null) {
            synchronized (Client.class) {
                if (shared == null) {
                    shared = new Client();
                }
            }
        }
        return shared.track(model, inputTokens);
    }
}
