package dev.batchwatch.tests;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.batchwatch.BatchwatchAuthError;
import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.Call;
import static dev.batchwatch.tests.TestHelper.FakeServer;

/**
 * Reading your own data back: {@code myCalls()} and {@code keyStatus()}.
 *
 * <p>These two are the readback for {@code track()} - there is no per-id route -
 * and unlike the measurement path they do NOT fail open: both hit a per-key
 * route, so without a token they raise {@link BatchwatchAuthError} before ever
 * touching the network. The server's row comes back verbatim, and {@code after}
 * / {@code limit} become query parameters only when supplied.
 */
public final class TestReadOwn {

    public static Harness suite() {
        Harness h = new Harness("TestReadOwn");

        h.test("myCalls hits /v1/calls/mine with the key and returns the row verbatim", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/calls/mine", row());

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                Map<String, Object> r = bw.myCalls();

                // The server's row comes back untouched, keys and all.
                t.assertEquals("acme", r.get("label"));
                t.assertEquals(1L, ((Number) r.get("count")).longValue());
                t.assertNull(r.get("next"), "next should be null on the last page");
                t.assertTrue(r.get("calls") instanceof List, "calls was not an array");
                @SuppressWarnings("unchecked")
                List<Object> calls = (List<Object>) r.get("calls");
                t.assertCount(1, calls, "expected one call in the row");

                List<Call> reqs = server.callsTo("/v1/calls/mine", "GET");
                t.assertCount(1, reqs, "expected exactly one GET to /v1/calls/mine");
                t.assertEquals("/v1/calls/mine", reqs.get(0).path);
                t.assertEquals("Bearer tk_test", reqs.get(0).headers.get("authorization"));
            }
        });

        h.test("after and limit become query parameters", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/calls/mine", row());

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                bw.myCalls(1724500000L, 250);

                List<Call> reqs = server.callsTo("/v1/calls/mine", "GET");
                t.assertCount(1, reqs, "expected exactly one GET to /v1/calls/mine");
                t.assertContains("after=1724500000", reqs.get(0).path, "after missing from query");
                t.assertContains("limit=250", reqs.get(0).path, "limit missing from query");
            }
        });

        h.test("myCalls() sends no query when nothing is supplied", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/calls/mine", row());

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                bw.myCalls();

                List<Call> reqs = server.callsTo("/v1/calls/mine", "GET");
                t.assertCount(1, reqs, "expected exactly one GET to /v1/calls/mine");
                t.assertNotContains("?", reqs.get(0).path, "a bare page must carry no query string");
            }
        });

        h.test("keyStatus hits /v1/keys/current with the key and returns the row verbatim", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/keys/current", keyRow());

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                Map<String, Object> r = bw.keyStatus();

                t.assertEquals("acme", r.get("label"));
                t.assertEquals("contributor", r.get("tier"));
                t.assertEquals(Boolean.TRUE, r.get("contributing"));
                t.assertTrue(r.get("quota") instanceof Map, "quota was not an object");
                @SuppressWarnings("unchecked")
                Map<String, Object> quota = (Map<String, Object>) r.get("quota");
                t.assertEquals(10L, ((Number) quota.get("calls_left")).longValue());

                List<Call> reqs = server.callsTo("/v1/keys/current", "GET");
                t.assertCount(1, reqs, "expected exactly one GET to /v1/keys/current");
                t.assertEquals("Bearer tk_test", reqs.get(0).headers.get("authorization"));
            }
        });

        h.test("without a token both raise and never touch the network", t -> {
            // No silent no-op: reading a per-key route with no key is a lie, so
            // we say it - and the error falls before any request goes out.
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).timeout(2.0));   // no token
                t.assertNull(bw.token(), "token should be null");

                t.assertThrows(BatchwatchAuthError.class, () -> bw.myCalls(), "myCalls did not raise");
                t.assertThrows(BatchwatchAuthError.class,
                        () -> bw.myCalls(1L, 10), "myCalls(after, limit) did not raise");
                t.assertThrows(BatchwatchAuthError.class, () -> bw.keyStatus(), "keyStatus did not raise");

                t.assertEmpty(server.calls(), "a request went out despite no token");
            }
        });

        return h;
    }

    /** The verbatim shape /v1/calls/mine returns. */
    private static Map<String, Object> row() {
        Map<String, Object> call = new LinkedHashMap<>();
        call.put("id", "c_test0000000000000001");
        call.put("mode", "batch");
        call.put("provider", "openai");
        call.put("model", "gpt-5.6-sol");
        call.put("status", "completed");

        List<Object> calls = new ArrayList<>();
        calls.add(call);

        Map<String, Object> r = new LinkedHashMap<>();
        r.put("label", "acme");
        r.put("count", 1);
        r.put("next", null);
        r.put("calls", calls);
        r.put("note", "your own measurements");
        return r;
    }

    /** The verbatim shape /v1/keys/current returns. */
    private static Map<String, Object> keyRow() {
        Map<String, Object> quota = new LinkedHashMap<>();
        quota.put("calls_used", 5);
        quota.put("calls_limit", 15);
        quota.put("calls_left", 10);
        quota.put("window", "1d");

        Map<String, Object> r = new LinkedHashMap<>();
        r.put("label", "acme");
        r.put("tier", "contributor");
        r.put("contributing", true);
        r.put("recent_measurements", 42);
        r.put("required", 20);
        r.put("window_days", 30);
        r.put("delayed_by_s", 0);
        r.put("live", true);
        r.put("quota", quota);
        return r;
    }
}
