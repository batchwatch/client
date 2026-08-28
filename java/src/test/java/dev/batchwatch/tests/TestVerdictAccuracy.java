package dev.batchwatch.tests;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.Call;

/**
 * Outcome measurement (#101): the advice we gave is attached to the later
 * completion.
 *
 * <p>So the server can later show "our p90 held X% of the time", the client
 * must remember what it recommended - and attach it to the completion of the
 * SAME job. The correlation is a documented approximation:
 * latest-advice-per-model.
 *
 * <p>No new PII: only the model, the times we already send, and the numbers we
 * ourselves got back from the server. If we have no advice, we attach nothing -
 * and certainly not an invented zero.
 */
public final class TestVerdictAccuracy {

    private TestVerdictAccuracy() {
    }

    /** should-i-batch response with real percentiles to quote. */
    private static Map<String, Object> adviceResponse() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("verdict", "run_batch");
        m.put("p50_s", 1234.0);
        m.put("p90_s", 5678.0);
        m.put("p95_s", 9000.0);
        return m;
    }

    /** The last completion body (PATCH to /v1/calls/c_...). */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> lastCompletion(Harness t, FakeServer server) {
        List<Call> calls = server.callsTo("/v1/calls/c_", "PATCH");
        t.assertNotEmpty(calls, "no completion captured - the test proves nothing");
        return (Map<String, Object>) calls.get(calls.size() - 1).body;
    }

    /** The number in a field as a double, whether it landed as Long or Double. */
    private static double asDouble(Map<String, Object> body, String field) {
        return ((Number) body.get(field)).doubleValue();
    }

    public static Harness suite() {
        Harness h = new Harness("TestVerdictAccuracy");

        h.test("completion carries the advice after shouldBatch", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/should-i-batch", adviceResponse());
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                t.assertTrue(bw.shouldBatch("gpt-5.6-sol", "15m"));

                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> body = lastCompletion(t, server);
                t.assertEquals(Boolean.TRUE, body.get("acted_verdict"));
                t.assertEquals(900.0, asDouble(body, "deadline_s"));       // 15m -> 900 s
                t.assertEquals(5678.0, asDouble(body, "quoted_p90_s"));
                t.assertEquals(1234.0, asDouble(body, "quoted_p50_s"));    // optional, but sent
            }
        });

        h.test("completion without prior advice carries nothing", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                // No shouldBatch for this model first.
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> body = lastCompletion(t, server);
                for (String field : new String[] {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
                    t.assertFalse(body.containsKey(field), "attached " + field + " with no advice");
                }
            }
        });

        h.test("the advice is per model", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/should-i-batch", adviceResponse());
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                bw.shouldBatch("gpt-5.6-sol", "15m");

                // Complete a COMPLETELY different model - it has no advice.
                bw.track("claude-4-haiku", 100, tr -> tr.done(50));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> body = lastCompletion(t, server);
                t.assertFalse(body.containsKey("acted_verdict"), "the advice leaked across models");
            }
        });

        h.test("run_sync gives acted_verdict false", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> response = new LinkedHashMap<>();
                response.put("verdict", "run_sync");
                response.put("p50_s", 12.0);
                response.put("p90_s", 34.0);
                server.respond("/v1/should-i-batch", response);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                t.assertFalse(bw.shouldBatch("gpt-5.6-sol", "5m"));

                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> body = lastCompletion(t, server);
                t.assertEquals(Boolean.FALSE, body.get("acted_verdict"));
                t.assertEquals(300.0, asDouble(body, "deadline_s"));
                t.assertEquals(34.0, asDouble(body, "quoted_p90_s"));
            }
        });

        h.test("a missing percentile is omitted, not invented", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> response = new LinkedHashMap<>();
                response.put("verdict", "run_batch");
                response.put("p50_s", 7.0);
                server.respond("/v1/should-i-batch", response);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                bw.shouldBatch("gpt-5.6-sol", "15m");
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> body = lastCompletion(t, server);
                t.assertEquals(Boolean.TRUE, body.get("acted_verdict"));
                t.assertEquals(7.0, asDouble(body, "quoted_p50_s"));
                t.assertFalse(body.containsKey("quoted_p90_s"), "invented a missing p90");
            }
        });

        // deadline_s depends on the max_wait parser (Fields.seconds, which is
        // package-private and therefore tested through the real path here). Each
        // unit gets its own call, so we see the number land on the completion.
        String[][] units = {{"15m", "900.0"}, {"1h", "3600.0"}, {"30s", "30.0"},
                            {"2d", "172800.0"}, {"45", "45.0"}};
        for (String[] pair : units) {
            h.test("deadline_s parses the unit " + pair[0], t -> {
                try (FakeServer server = new FakeServer()) {
                    server.respond("/v1/should-i-batch", adviceResponse());
                    Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                    bw.shouldBatch("gpt-5.6-sol", pair[0]);
                    bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                    t.assertTrue(bw.flush(5.0));
                    Map<String, Object> body = lastCompletion(t, server);
                    t.assertEquals(Double.parseDouble(pair[1]), asDouble(body, "deadline_s"));
                }
            });
        }

        // An unparseable max_wait -> deadline_s is NOT attached (rule #30, no guess).
        h.test("an unparseable max_wait omits deadline_s", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/should-i-batch", adviceResponse());
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.shouldBatch("gpt-5.6-sol", "gibberish");
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));
                Map<String, Object> body = lastCompletion(t, server);
                // acted_verdict + percentiles are there; only deadline_s is missing.
                t.assertEquals(Boolean.TRUE, body.get("acted_verdict"));
                t.assertFalse(body.containsKey("deadline_s"), "guessed a deadline on gibberish");
            }
        });

        h.test("the advice fields are on the allowlist", t -> {
            for (String field : new String[] {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
                t.assertTrue(Client.ALLOWED_FIELDS.contains(field), field + " missing from the list");
            }
        });

        return h;
    }
}
