package dev.batchwatch.tests;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.Call;
import static dev.batchwatch.tests.TestHelper.lines;
import static dev.batchwatch.tests.TestHelper.closedPort;
import static dev.batchwatch.tests.TestHelper.withTmp;

/**
 * The idempotency key on submission (#30).
 *
 * <p>WHAT IS TESTED: the dataset does not count the same job twice because a
 * client dies and replays its spool.
 *
 * <p>The server dedups on an Idempotency-Key. The guard works ONLY if the
 * replay carries the SAME key as the first attempt. A fresh key per send would
 * give two different keys -> no dedup -> the bug is not fixed. Therefore: (a)
 * the key is SET on the write, and (b) it is the SAME when the record is sent
 * again from the spool.
 */
public final class TestIdempotency {

    private TestIdempotency() {
    }

    private static String key(Call k) {
        return (k == null) ? null : k.headers.get("idempotency-key");
    }

    private static Call last(List<Call> calls) {
        return calls.isEmpty() ? null : calls.get(calls.size() - 1);
    }

    public static Harness suite() {
        Harness h = new Harness("Idempotency (#30)");

        h.test("the start call carries an idempotency-key", t -> {
            try (FakeServer s = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(s.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 9720).done(4519);
                bw.flush();

                List<Call> start = s.callsTo("/v1/calls", "POST");
                t.assertNotEmpty(start, "no POST /v1/calls");
                String k = key(last(start));
                t.assertNotNull(k, "the start call sent no idempotency-key");
                t.assertTrue(k.startsWith("bw-start-"), "unexpected start key: " + k);
            }
        });

        h.test("two distinct measurements in one second get DIFFERENT start keys", t -> {
            // Regression for the live 409 body_differs collision: started_at is
            // second-resolution, so two DISTINCT same-second measurements of the
            // same provider+model must NOT share a start key, or the server
            // refuses the second write and it is lost. Same key + different body
            // is exactly what the server rejects.
            try (FakeServer s = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(s.url).timeout(2.0));
                // Two tracks that differ only in input_tokens, back to back, so
                // they land in the same wall-clock second.
                bw.track("gpt-5.6-sol", 100).done(10);
                bw.track("gpt-5.6-sol", 999).done(20);
                bw.flush();

                List<Call> start = s.callsTo("/v1/calls", "POST");
                t.assertTrue(start.size() >= 2, "expected two start calls, got " + start.size());
                String k0 = key(start.get(0));
                String k1 = key(start.get(1));
                t.assertNotNull(k0, "first start key missing");
                t.assertNotNull(k1, "second start key missing");
                t.assertTrue(k0.startsWith("bw-start-") && k1.startsWith("bw-start-"),
                        "keys lost the readable prefix: " + k0 + " / " + k1);
                t.assertTrue(!k0.equals(k1),
                        "two distinct same-second measurements shared a start key ("
                                + k0 + ") - the server would 409 the second and drop it");
            }
        });

        h.test("the complete fallback carries a key", t -> {
            try (FakeServer s = new FakeServer()) {
                // No "id" in the /v1/calls response -> the client falls back to complete.
                s.respond("/v1/calls", new java.util.LinkedHashMap<String, Object>());
                Client bw = new Client(new Client.Options().baseUrl(s.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 9720).done(4519);
                bw.flush();

                List<Call> comp = s.callsTo("/v1/calls/complete", "POST");
                t.assertNotEmpty(comp, "no complete fallback");
                String k = key(last(comp));
                t.assertNotNull(k, "complete sent no idempotency-key");
                t.assertTrue(k.startsWith("bw-complete-"), "unexpected complete key: " + k);
            }
        });

        h.test("a spool replay carries the SAME key", t -> withTmp(dir -> {
            Path path = dir.resolve("spool.jsonl");
            // Server down: the measurement lands in the spool.
            Client down = new Client(new Client.Options()
                    .baseUrl(closedPort()).token("tk_test").timeout(0.5).spool(path.toString()));
            down.track("gpt-5.6-sol", 100).done(40);
            down.flush();
            List<Map<String, Object>> records = lines(path);
            t.assertCount(1, records, "the measurement never reached the spool");

            try (FakeServer s = new FakeServer()) {
                Client up = new Client(new Client.Options()
                        .baseUrl(s.url).token("tk_test").timeout(2.0).spool(path.toString()));
                t.assertEquals(1, up.flushSpool(), "expected 1 accepted");
                String key1 = key(last(s.callsTo("/v1/calls/complete", "POST")));
                t.assertNotNull(key1, "the replay sent no idempotency-key");
                t.assertTrue(key1.startsWith("bw-complete-"), "unexpected key: " + key1);

                // ANOTHER client replays the SAME record (the first response was
                // lost, so the record is still there). The key must be the same.
                Path path2 = dir.resolve("spool2.jsonl");
                Files.write(path2, (dev.batchwatch.Json.write(records.get(0)) + "\n")
                        .getBytes(StandardCharsets.UTF_8));
                Client again = new Client(new Client.Options()
                        .baseUrl(s.url).token("tk_test").timeout(2.0).spool(path2.toString()));
                t.assertEquals(1, again.flushSpool(), "expected 1 accepted on replay");
                String key2 = key(last(s.callsTo("/v1/calls/complete", "POST")));
                t.assertEquals(key1, key2,
                        "#30 not fixed: the replay used a different key");
            }
        }));

        return h;
    }
}
