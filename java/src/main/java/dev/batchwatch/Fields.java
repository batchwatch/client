package dev.batchwatch;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Constants and free functions for the batchwatch client: the allowlist,
 * {@link #sanitize}, {@link #iso} and default values from environment
 * variables.
 *
 * <p>They live together here because both {@link Client} and {@link Spool}
 * share some of them ({@link #MAX_BATCH}/{@link #MAX_BYTES}) - one file avoids
 * a circular dependency, exactly like {@code functions.php} in the PHP client.
 */
final class Fields {

    private Fields() {
    }

    static final String VERSION = "0.2.2";

    /** How often at most we try to drain the spool on our own (seconds). */
    static final double SPOOL_INTERVAL_S = 60.0;

    /**
     * How long the completion waits for the start call's id to land (seconds).
     * Only the background thread waits - the caller is long gone.
     */
    static final double ID_WAIT_S = 3.0;

    /** The server's cap on a single POST /v1/calls/complete. */
    static final int MAX_BATCH = 500;

    /**
     * Cap on the spool file. If batchwatch is down for a week, a busy pipeline
     * must not fill the user's disk. Once the cap is reached, the measurement
     * is dropped - and that is the right choice: their machine is not our
     * storage.
     */
    static final long MAX_BYTES = 5L * 1024 * 1024;

    /**
     * Field names that may leave the machine. Everything else is not in the
     * body. The TestNoContent test pins the list. Same fields as the Python,
     * Ruby, PHP, TypeScript and .NET clients.
     *
     * <p>The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s)
     * are the outcome measurement (#101): the advice we gave ourselves, attached
     * to the later completion so the SERVER can compare its own measured
     * duration with what we promised. Everything is numbers and a decision we
     * made ourselves - no new PII.
     */
    static final Set<String> ALLOWED_FIELDS = Set.of(
            "provider", "model", "mode", "endpoint", "requests",
            "input_tokens", "output_tokens", "started_at", "ended_at",
            "status", "ttfb_ms", "source",
            "acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s");

    /**
     * Translate a max_wait to seconds, or null if we cannot parse it.
     *
     * <p>The caller typically writes "15m", "1h", "30s" or "2d" - the same
     * language /v1/should-i-batch itself accepts. A bare number is read as
     * seconds. If we cannot parse it, we send null rather than a guess (rule
     * #30).
     */
    static Double seconds(String maxWait) {
        if (maxWait == null) {
            return null;
        }
        String s = maxWait.trim().toLowerCase();
        if (s.isEmpty()) {
            return null;
        }
        char unit = s.charAt(s.length() - 1);
        double mult;
        String number;
        switch (unit) {
            case 's' -> { mult = 1; number = s.substring(0, s.length() - 1); }
            case 'm' -> { mult = 60; number = s.substring(0, s.length() - 1); }
            case 'h' -> { mult = 3600; number = s.substring(0, s.length() - 1); }
            case 'd' -> { mult = 86400; number = s.substring(0, s.length() - 1); }
            default -> { mult = 1; number = s; }
        }
        try {
            return Double.parseDouble(number.trim()) * mult;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * The fields from a stored advice that may be attached to a completion
     * (#101).
     *
     * <p>Only non-null values come along: if a percentile or a deadline is
     * missing, the field is OMITTED entirely - we do not invent a zero (rule
     * #30). With no advice at all the result is an empty map, so nothing is
     * attached.
     */
    static Map<String, Object> outcomeFields(Advice advice) {
        Map<String, Object> out = new LinkedHashMap<>();
        if (advice == null) {
            return out;
        }
        out.put("acted_verdict", advice.actedVerdict());
        if (advice.deadlineS() != null) {
            out.put("deadline_s", advice.deadlineS());
        }
        if (advice.quotedP50S() != null) {
            out.put("quoted_p50_s", advice.quotedP50S());
        }
        if (advice.quotedP90S() != null) {
            out.put("quoted_p90_s", advice.quotedP90S());
        }
        return out;
    }

    /**
     * Remove everything not on the allowlist.
     *
     * <p>The last stop before the network. Even though no public method accepts
     * free text, THIS function must be the place you can point to when someone
     * asks "how do you know a prompt cannot get out". Order is preserved
     * (LinkedHashMap), so a null never disappears along the way.
     */
    static Map<String, Object> sanitize(Map<String, Object> body) {
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : body.entrySet()) {
            if (ALLOWED_FIELDS.contains(e.getKey())) {
                out.put(e.getKey(), e.getValue());
            }
        }
        return out;
    }

    private static final DateTimeFormatter ISO =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

    /**
     * ISO-8601 UTC, second resolution with a trailing Z - like the other
     * clients. {@code ts} is seconds since the epoch.
     */
    static String iso(double ts) {
        return ISO.format(Instant.ofEpochSecond((long) ts));
    }

    // ------------------------------------------------------------ idempotency
    //
    // The die-and-reflush problem: the process dies with a finished measurement
    // on disk, starts again and replays it. If the first attempt already got
    // through, the replay must NOT count the same job twice - a duplicate row
    // drags the percentiles (the whole product) toward the slow tail, because
    // the slow calls are exactly the ones that time out and get re-sent.
    //
    // The fix is an Idempotency-Key the server dedups on. The rule that makes it
    // work: the key is DERIVED FROM THE MEASUREMENT, deterministically, so the
    // replay reconstructs exactly the same key as the first attempt. A fresh key
    // at send time (a UUID per call) would give the replay a DIFFERENT key, and
    // nothing would be deduped. The key is a pure function of the measurement's
    // content - the record IS its own stored key material.
    //
    // The scheme follows backfill.py's send(): a readable, named string built
    // from the identifying fields; printable ASCII with no control characters.
    //
    // The key must be a pure function of the WHOLE record, not just a few of its
    // fields. started_at is second-resolution, so two DISTINCT measurements of
    // the same provider+model within one second would otherwise share a key -
    // and the server refuses a reused key that carries a different body (409
    // body_differs), silently dropping the second measurement. A busy pipeline
    // that finishes several same-model calls in a second is exactly the case
    // that matters, so the start key folds in a content hash of the full
    // (sanitized) start body. Identical bodies still hash the same, so a genuine
    // retry or a die-and-reflush replay reconstructs the same key and dedups;
    // different bodies get different keys and both land.

    private static String field(Map<String, Object> body, String key) {
        Object v = (body == null) ? null : body.get(key);
        return (v == null) ? "" : String.valueOf(v);
    }

    /**
     * A short, stable content hash of a record. Hex SHA-256 (first 16 bytes) of
     * the record's canonical JSON, which the client already serialises in a
     * fixed field order - so the same record hashes to the same value every
     * time, on every run, and a replay reconstructs it exactly. Printable ASCII,
     * no control characters, well within the server's 255-char key limit.
     */
    private static String contentHash(Map<String, Object> body) {
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(Json.write(body).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder(32);
            for (int i = 0; i < 16; i++) {
                hex.append(Character.forDigit((digest[i] >> 4) & 0xF, 16));
                hex.append(Character.forDigit(digest[i] & 0xF, 16));
            }
            return hex.toString();
        } catch (java.security.NoSuchAlgorithmException e) {
            // SHA-256 is mandated on every JVM, so this is unreachable; fall back
            // to a non-cryptographic content hash rather than throwing.
            return Integer.toHexString(Json.write(body).hashCode());
        }
    }

    /**
     * Per-record key for {@code POST /v1/calls} (the start call). Keeps the
     * readable provider/model prefix for logs, then a content hash so two
     * distinct measurements in the same second do not collide.
     */
    static String idemStart(Map<String, Object> body) {
        return "bw-start-" + field(body, "provider") + "-" + field(body, "model")
                + "-" + contentHash(body);
    }

    /**
     * Per-request key for {@code POST /v1/calls/complete}. Derived from the
     * group being sent, exactly like backfill.py: a single record is just a
     * group of one. A replay of the SAME records chunks them identically (the
     * spool preserves order), so the same request carries the same key.
     */
    static String idemComplete(java.util.List<Map<String, Object>> group) {
        if (group == null || group.isEmpty()) {
            return null;
        }
        Map<String, Object> first = group.get(0);
        Map<String, Object> last = group.get(group.size() - 1);
        return "bw-complete-" + field(first, "provider") + "-" + field(first, "started_at")
                + "-" + group.size() + "-" + field(last, "ended_at");
    }

    static String defaultUrl() {
        String v = System.getenv("BATCHWATCH_URL");
        return (v == null || v.isEmpty()) ? "https://batchwatch.dev" : v;
    }

    static double defaultTimeout() {
        String v = System.getenv("BATCHWATCH_TIMEOUT");
        if (v == null || v.isEmpty()) {
            return 2.0;
        }
        try {
            return Double.parseDouble(v);
        } catch (NumberFormatException e) {
            return 2.0;
        }
    }

    /**
     * Default for the spool argument, so we can tell "spool not supplied" (use
     * the default) from "spool: null" (turn it off). Java cannot use an object
     * as a default argument the way Ruby's UNSET does, but a dedicated
     * constructor overload handles it - see {@link Client}. This string is just
     * documentation of the default in use.
     */
    static String defaultSpool() {
        String v = System.getenv("BATCHWATCH_SPOOL");
        if (v != null) {
            // Empty string turns the spool off.
            return v.isEmpty() ? null : v;
        }
        String tmp = System.getProperty("java.io.tmpdir");
        if (tmp == null || tmp.isEmpty()) {
            tmp = "/tmp";
        }
        // Remove a trailing separator, so we do not end up with a double.
        if (tmp.endsWith("/") || tmp.endsWith("\\")) {
            tmp = tmp.substring(0, tmp.length() - 1);
        }
        return tmp + java.io.File.separator + "batchwatch-spool.jsonl";
    }
}
