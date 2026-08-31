package dev.batchwatch;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The split of a batch into landed / failed / expired (#180).
 *
 * <p>A real batch is three sets, not one: requests that landed, requests that
 * failed per-request, and requests still outstanding when the 24h expiry hit.
 * Reporting only "completed" loses the last two, which is exactly where silent
 * data loss lives. This object carries the three sets, their counts, and the
 * per-request ids, and - because provider ordering is not guaranteed - is built
 * by mapping on {@code custom_id}, never by index.
 *
 * <p>The measurement rule for a partial job (card #180 DoD 4) lives with the
 * ingest contract on the server, under {@code /v1/calls/complete} "Partial
 * completion": an expiry is reported with {@code status="expired"} (NOT completed,
 * which would pollute p90 - only {@code completed} rows count in percentiles; NOT
 * failed, which would lose the "queue was slow" signal), a per-request-failed job
 * as {@code completed} with the landed count, and a clean job as {@code
 * completed}. The client does not invent a fourth reading.
 */
public final class BatchResult {

    // Markers for the coarse whole-batch split and an unmappable result line.
    // Kept distinct so they cannot collide with a real caller custom_id.
    static final String WHOLE = "__batchwatch_whole_batch__";
    static final String UNMAPPED = "__batchwatch_unmapped__";

    private final BatchJob job;
    private final List<String> landedIds;
    private final List<String> failedIds;
    private final List<String> expiredIds;
    // The caller's own result objects, keyed by custom_id, for the landed ones -
    // so map-back is a dict lookup, never a positional zip.
    private final Map<String, Object> resultsById;

    BatchResult(BatchJob job, List<String> landedIds, List<String> failedIds,
            List<String> expiredIds, Map<String, Object> resultsById) {
        this.job = job;
        this.landedIds = new ArrayList<>(landedIds);
        this.failedIds = new ArrayList<>(failedIds);
        this.expiredIds = new ArrayList<>(expiredIds);
        this.resultsById = new LinkedHashMap<>(resultsById != null ? resultsById : Map.of());
    }

    public BatchJob job() {
        return job;
    }

    public List<String> landedIds() {
        return new ArrayList<>(landedIds);
    }

    public List<String> failedIds() {
        return new ArrayList<>(failedIds);
    }

    public List<String> expiredIds() {
        return new ArrayList<>(expiredIds);
    }

    // ---- counts, so a caller can branch without size() on three lists --------

    public int landed() {
        return landedIds.size();
    }

    public int failed() {
        return failedIds.size();
    }

    public int expired() {
        return expiredIds.size();
    }

    public int total() {
        return landed() + failed() + expired();
    }

    /**
     * True only when every submitted request landed.
     *
     * <p>No silent success: a job with anything failed or outstanding at expiry is
     * NOT complete (card #180 DoD 5). This is the property a caller checks before
     * treating the batch as done.
     */
    public boolean complete() {
        return total() > 0 && failed() == 0 && expired() == 0;
    }

    /**
     * The caller's own landed result for one {@code custom_id}, or {@code null}.
     * The map-back the naive zip gets wrong: a lookup by id, so out-of-order
     * provider results still reach the right caller object.
     */
    public Object resultFor(String customId) {
        return resultsById.get(customId);
    }

    /**
     * Build the split from per-request outcomes, or from the handle status.
     *
     * <p>See {@link BatchJob#split(List, List)} for the argument contract. The
     * per-request path classifies each result line by whether it carries an error,
     * treats any submitted id with no line as expired, and keys the landed results
     * by {@code custom_id}. The handle-status fallback reads the whole-batch
     * terminal state for a provider that reports no lines.
     */
    static BatchResult fromResults(BatchJob job, List<?> results, List<String> customIds) {
        if (results == null && customIds == null) {
            return fromHandle(job);
        }

        List<String> landed = new ArrayList<>();
        List<String> failed = new ArrayList<>();
        Map<String, Object> seen = new LinkedHashMap<>();
        Map<String, Object> resultsById = new LinkedHashMap<>();

        List<?> lines = (results != null) ? results : List.of();
        for (Object item : lines) {
            String cid = customIdOf(item);
            if (cid == null) {
                // A line we cannot map is not silently dropped into "landed" -
                // that would be the zip-by-index mistake in another guise. It
                // counts as failed so the caller sees the reconciliation gap.
                failed.add(UNMAPPED);
                continue;
            }
            seen.put(cid, item);
            if (isError(item)) {
                failed.add(cid);
            } else {
                landed.add(cid);
                resultsById.put(cid, item);
            }
        }

        // Anything submitted but never returned is outstanding at expiry.
        List<String> submitted = (customIds != null)
                ? new ArrayList<>(customIds)
                : new ArrayList<>(seen.keySet());
        List<String> expired = new ArrayList<>();
        for (String cid : submitted) {
            if (!seen.containsKey(cid)) {
                expired.add(cid);
            }
        }

        return new BatchResult(job, landed, failed, expired, resultsById);
    }

    /**
     * Coarse split from the whole-batch terminal status.
     *
     * <p>For a provider that gives us no per-request lines: an expired handle is
     * all-expired, a non-success terminal handle all-failed, a success all-landed.
     * There are no ids to list at this granularity, so the sets carry a single
     * whole-batch marker each and the counts read 1/0/0-style.
     */
    static BatchResult fromHandle(BatchJob job) {
        Object handle = job.handle();
        if (BatchJob.defaultExpired(handle) || job.expired()) {
            return new BatchResult(job, List.of(), List.of(), List.of(WHOLE), null);
        }
        if (job.succeededOf(handle)) {
            return new BatchResult(job, List.of(WHOLE), List.of(), List.of(), null);
        }
        return new BatchResult(job, List.of(), List.of(WHOLE), List.of(), null);
    }

    /**
     * The {@code custom_id} of a provider result line, or {@code null}. Duck-typed:
     * a Map {@code "custom_id"} key, else a {@code custom_id} field / {@code
     * customId} accessor. Nothing else is read; we never touch the request or
     * response body.
     */
    static String customIdOf(Object item) {
        if (item == null) {
            return null;
        }
        if (item instanceof Map<?, ?> m) {
            Object v = m.get("custom_id");
            return (v == null) ? null : String.valueOf(v);
        }
        Object v = fieldOrMethod(item, "custom_id", "customId", "getCustomId");
        return (v == null) ? null : String.valueOf(v);
    }

    /**
     * Did this per-request line fail? Duck-typed against the provider shape.
     *
     * <p>A batch output line carries an {@code error} (non-null) on failure, or a
     * {@code response} with a non-2xx {@code status_code}. We read only those
     * envelope fields - never the body - to decide failed vs landed.
     */
    static boolean isError(Object item) {
        Object error = mapGetOrField(item, "error");
        if (error != null && !(error instanceof Boolean b && !b)) {
            return true;
        }
        Object response = mapGetOrField(item, "response");
        if (response instanceof Map<?, ?> r) {
            Object code = r.get("status_code");
            if (code instanceof Number n) {
                int c = n.intValue();
                return !(c >= 200 && c < 300);
            }
        }
        return false;
    }

    // ---- small duck-typing helpers -------------------------------------------

    private static Object mapGetOrField(Object item, String key) {
        if (item == null) {
            return null;
        }
        if (item instanceof Map<?, ?> m) {
            return m.get(key);
        }
        return fieldOrMethod(item, key);
    }

    private static Object fieldOrMethod(Object item, String... names) {
        // setAccessible so a public member on a NON-public handle class is still
        // reachable - the same visibility-agnostic read Python's getattr does.
        for (String name : names) {
            try {
                var field = item.getClass().getField(name);
                field.setAccessible(true);
                return field.get(item);
            } catch (ReflectiveOperationException | RuntimeException ignored) {
                // try the next name / a method
            }
            try {
                var method = item.getClass().getMethod(name);
                method.setAccessible(true);
                return method.invoke(item);
            } catch (ReflectiveOperationException | RuntimeException ignored) {
                // try the next name
            }
        }
        return null;
    }
}
