package dev.batchwatch;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Handle for one measurement in flight. Returned by {@link Client#track}.
 *
 * <p>The start call ({@code POST /v1/calls}) and the completion ({@code PATCH
 * /v1/calls/{id}} or {@code POST /v1/calls/complete}) both run on daemon
 * threads. The completion waits briefly for the start call's id to land - only
 * the background thread waits, the caller is long gone.
 */
public final class Tracking {

    private final Client bw;
    private final Map<String, Object> body;
    private volatile Integer inputTokens;
    private volatile String id;
    private final double t0;
    private boolean finished = false;

    // Guards the finished flag and the id signal.
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition idReadyCond = lock.newCondition();
    private boolean idReady = false;

    Tracking(Client bw, String provider, String model, String mode, int requests,
            Integer inputTokens, String endpoint) {
        this.bw = bw;
        // LinkedHashMap: field order is preserved, and null values (endpoint)
        // do not disappear along the way.
        this.body = new LinkedHashMap<>();
        this.body.put("provider", provider);
        this.body.put("model", model);
        this.body.put("mode", mode);
        this.body.put("requests", requests);
        this.body.put("endpoint", endpoint);
        this.inputTokens = inputTokens;
        this.t0 = System.currentTimeMillis() / 1000.0;
    }

    public String id() {
        return id;
    }

    public boolean finished() {
        lock.lock();
        try {
            return finished;
        } finally {
            lock.unlock();
        }
    }

    void start() {
        Map<String, Object> k = new LinkedHashMap<>(body);
        k.put("input_tokens", inputTokens);
        k.put("started_at", Fields.iso(t0));

        Map<String, Object> startBody = Fields.sanitize(k);
        String startIdem = Fields.idemStart(startBody);
        bw.inBackground(() -> {
            try {
                Map<String, Object> r = bw.call("/v1/calls", "POST", startBody, null, startIdem);
                lock.lock();
                try {
                    id = (r != null && r.get("id") != null) ? String.valueOf(r.get("id")) : null;
                    idReady = true;
                    idReadyCond.signalAll();
                } finally {
                    lock.unlock();
                }
                if (r != null && r.get("warning") != null) {
                    // The server's warning is interesting, but must never throw.
                    bw.debug("batchwatch: " + r.get("warning"));
                }
                if (r != null) {
                    bw.maybeDrainSpool();
                }
            } catch (RuntimeException e) {
                // Even when the start call fails, a waiting completion must be
                // released - otherwise it waits the full ID_WAIT_S for nothing.
                lock.lock();
                try {
                    idReady = true;
                    idReadyCond.signalAll();
                } finally {
                    lock.unlock();
                }
                throw e;
            }
        });
    }

    /**
     * Update the token count when it is only known after submission.
     */
    public void started(Integer inputTokens) {
        if (inputTokens != null) {
            this.inputTokens = inputTokens;
        }
    }

    /**
     * Close the measurement.
     *
     * <p>output_tokens stays null when you do not know it. It never defaults to
     * zero: zero is a measurement, absence is not, and the server prices them
     * differently on purpose.
     */
    public void done(Integer outputTokens, String status, Integer ttfbMs) {
        lock.lock();
        try {
            if (finished) {
                return;
            }
            finished = true;
        } finally {
            lock.unlock();
        }
        double end = System.currentTimeMillis() / 1000.0;

        // The outcome measurement (#101): the latest advice for THIS model,
        // attached to the completion. No advice -> empty map -> the fields are
        // omitted entirely.
        Map<String, Object> advice = Fields.outcomeFields(
                bw.getAdvice(String.valueOf(body.get("model"))));

        bw.inBackground(() -> {
            // Wait briefly for the id to land from the start call.
            waitForId();
            String id2;
            lock.lock();
            try {
                id2 = id;
            } finally {
                lock.unlock();
            }

            Map<String, Object> full = new LinkedHashMap<>(body);
            full.put("input_tokens", inputTokens);
            full.put("output_tokens", outputTokens);
            full.put("status", status);
            full.put("started_at", Fields.iso(t0));
            full.put("ended_at", Fields.iso(end));
            if (ttfbMs != null) {
                full.put("ttfb_ms", ttfbMs);
            }
            full.putAll(advice);

            if (id2 != null) {
                try {
                    Map<String, Object> patch = new LinkedHashMap<>();
                    patch.put("status", status);
                    patch.put("output_tokens", outputTokens);
                    patch.put("ttfb_ms", ttfbMs);
                    patch.put("ended_at", Fields.iso(end));
                    patch.putAll(advice);
                    bw.call("/v1/calls/" + id2, "PATCH", Fields.sanitize(patch), null);
                    return;
                } catch (RuntimeException e) {
                    // The server already has the start. A spooled re-submission
                    // can therefore produce a duplicate if the PATCH did reach
                    // the server after all - chosen on purpose: a duplicate can
                    // be seen in the dataset, a lost measurement cannot.
                    bw.debug("batchwatch: PATCH failed (" + e + ") - spooling");
                    bw.spoolMeasurement(Fields.sanitize(full));
                    return;
                }
            }
            // The start call never got through. Send the whole measurement at
            // once instead of losing it. The key is derived from the
            // measurement, so a later spool replay of this exact record carries
            // the SAME key and is deduped (#30).
            Map<String, Object> sanitized = Fields.sanitize(full);
            try {
                bw.call("/v1/calls/complete", "POST", sanitized, null,
                        Fields.idemComplete(java.util.List.of(sanitized)));
            } catch (RuntimeException e) {
                bw.debug("batchwatch: complete failed (" + e + ") - spooling");
                bw.spoolMeasurement(sanitized);
            }
        });
    }

    /** done with default status "completed" and only output_tokens. */
    public void done(Integer outputTokens) {
        done(outputTokens, "completed", null);
    }

    /** done without known output_tokens (stays null). */
    public void done() {
        done(null, "completed", null);
    }

    /**
     * Record the job as unfinished. An unfinished wait is not a wait.
     */
    public void failed(String status) {
        done(null, status, null);
    }

    public void failed() {
        done(null, "failed", null);
    }

    private void waitForId() {
        long deadlineNs = System.nanoTime() + (long) (Fields.ID_WAIT_S * 1_000_000_000L);
        lock.lock();
        try {
            while (!idReady) {
                long restNs = deadlineNs - System.nanoTime();
                if (restNs <= 0) {
                    break;
                }
                try {
                    idReadyCond.awaitNanos(restNs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        } finally {
            lock.unlock();
        }
    }
}
