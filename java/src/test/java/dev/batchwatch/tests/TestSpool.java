package dev.batchwatch.tests;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.batchwatch.Client;
import dev.batchwatch.Spool;

import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.Call;
import static dev.batchwatch.tests.TestHelper.closedPort;
import static dev.batchwatch.tests.TestHelper.lines;
import static dev.batchwatch.tests.TestHelper.withTmp;

/**
 * The spool: measurements are not lost because the network was down.
 *
 * <p>It is precisely when things are struggling that the measurement is
 * interesting, so it is also precisely there that a client without a spool
 * loses what one would have wanted to know.
 */
public final class TestSpool {

    public static Harness suite() {
        Harness h = new Harness("TestSpool");

        h.test("the measurement lands on disk when the server is down", t -> {
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Client bw = new Client(new Client.Options()
                        .baseUrl(closedPort()).token("tk_test").timeout(0.5).spool(path.toString()));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                List<Map<String, Object>> records = lines(path);
                t.assertCount(1, records, "expected one spooled record");
                Map<String, Object> p = records.get(0);
                // The whole measurement must be there - otherwise
                // /v1/calls/complete cannot accept it later.
                t.assertEquals("gpt-5.6-sol", p.get("model"));
                t.assertEquals("openai", p.get("provider"));
                t.assertEquals("batch", p.get("mode"));
                t.assertEquals(9720L, ((Number) p.get("input_tokens")).longValue());
                t.assertEquals(4519L, ((Number) p.get("output_tokens")).longValue());
                t.assertEquals("completed", p.get("status"));
                t.assertTrue(((String) p.get("started_at")).endsWith("Z"), "started_at missing Z");
                t.assertTrue(((String) p.get("ended_at")).endsWith("Z"), "ended_at missing Z");
            });
        });

        h.test("the spooled data is sent later", t -> {
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");

                Client down = new Client(new Client.Options()
                        .baseUrl(closedPort()).token("tk_test").timeout(0.5).spool(path.toString()));
                for (int i = 0; i < 3; i++) {
                    down.track("gpt-5.6-sol", 100, tr -> tr.done(40));
                }
                t.assertTrue(down.flush(5.0));
                t.assertCount(3, lines(path), "expected three spooled records");

                try (FakeServer server = new FakeServer()) {
                    Client up = new Client(new Client.Options()
                            .baseUrl(server.url).token("tk_test").timeout(2.0).spool(path.toString()));
                    t.assertEquals(3, up.flushSpool());

                    List<Call> calls = server.callsTo("/v1/calls/complete", "POST");
                    t.assertCount(1, calls, "expected one combined complete call");
                    t.assertTrue(calls.get(0).body instanceof List, "the body was not an array");
                    t.assertCount(3, (List<?>) calls.get(0).body, "the array did not have three records");
                    t.assertEquals("Bearer tk_test", calls.get(0).headers.get("authorization"));
                    // The file - and the pending file - must be gone afterwards.
                    t.assertFalse(Files.exists(path), "the spool file was not cleared");
                    t.assertFalse(Files.exists(Path.of(path + ".pending")), "the pending file was not cleared");
                }
            });
        });

        h.test("a failed send loses nothing", t -> {
            // If we still cannot get through, the records must stay put.
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Spool s = new Spool(path.toString());
                s.append(rec("m", 1));
                s.append(rec("m", 2));

                Client bw = new Client(new Client.Options()
                        .baseUrl(closedPort()).token("tk_test").timeout(0.5).spool(path.toString()));
                t.assertEquals(0, bw.flushSpool());
                t.assertCount(2, lines(Path.of(path + ".pending")), "the records disappeared");

                // ... and the next attempt takes them along again.
                t.assertEquals(2, new Spool(path.toString()).size());
            });
        });

        h.test("without a token nothing is spooled", t -> {
            // /v1/calls/complete requires a key. A file we can never send is not
            // data safety, it is a disk leak - so we leave it be.
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Client bw = new Client(new Client.Options()
                        .baseUrl(closedPort()).timeout(0.5).spool(path.toString()));
                t.assertNull(bw.spool(), "spool was activated without a token");
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));
                t.assertFalse(Files.exists(path), "there was spooling without a token");
            });
        });

        h.test("spool can be turned off", t -> {
            Client bw = new Client(new Client.Options()
                    .baseUrl(closedPort()).token("tk_test").timeout(0.5).spool(null));
            t.assertNull(bw.spool(), "spool was active despite spool(null)");
            t.assertEquals(0, bw.flushSpool());
        });

        h.test("spool has a cap", t -> {
            // A week-long outage must not fill the user's disk.
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Spool s = new Spool(path.toString(), 100);
                t.assertEquals(true, s.append(rec("m".repeat(150), null)));
                t.assertEquals(false, s.append(rec("one more", null)));
                t.assertCount(1, lines(path), "the cap did not hold");
            });
        });

        h.test("a half line after a crash does not cost the rest", t -> {
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Spool s = new Spool(path.toString());
                s.append(rec("a", null));
                // Crash mid-write: a half line with no trailing \n.
                Files.writeString(path, "{\"model\": \"b\", \"inp",
                        StandardCharsets.UTF_8,
                        java.nio.file.StandardOpenOption.APPEND);
                s.append(rec("c", null));
                List<Map<String, Object>> records = s.take();
                List<Object> models = new ArrayList<>();
                for (Map<String, Object> p : records) {
                    models.add(p.get("model"));
                }
                t.assertEquals(List.of("a", "c"), models, "the half line took the rest with it");
            });
        });

        h.test("drains on its own when the network comes back", t -> {
            // The user who never calls flushSpool must also get their data out.
            // We try when we have just had a successful call - so we KNOW the
            // network is up.
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Spool s = new Spool(path.toString());
                Map<String, Object> old = new LinkedHashMap<>();
                old.put("provider", "openai");
                old.put("model", "gpt-5.6-sol");
                old.put("mode", "batch");
                old.put("input_tokens", 100);
                old.put("output_tokens", null);
                old.put("status", "completed");
                old.put("started_at", "2026-08-25T10:00:00Z");
                old.put("ended_at", "2026-08-25T10:04:00Z");
                s.append(old);

                try (FakeServer server = new FakeServer()) {
                    Client bw = new Client(new Client.Options()
                            .baseUrl(server.url).token("tk_test").timeout(2.0).spool(path.toString()));
                    bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                    t.assertTrue(bw.flush(5.0));

                    t.assertNotEmpty(server.callsTo("/v1/calls/complete", "POST"),
                            "the spool did not drain on its own");
                    t.assertFalse(Files.exists(path), "the spool file was not cleared");
                }
            });
        });

        h.test("concurrent completions do not lose measurements", t -> {
            // Regression test on a bug that was there.
            //
            // Three track() completions at once gave two lines in the spool:
            // each background thread found the end of the file and wrote, and
            // that is not atomic. Here 40 run concurrently - without the lock in
            // Spool the test fails.
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Spool s = new Spool(path.toString());
                int n = 40;
                java.util.concurrent.CountDownLatch ready = new java.util.concurrent.CountDownLatch(n);
                java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
                List<Thread> threads = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    final int idx = i;
                    Thread th = new Thread(() -> {
                        ready.countDown();
                        try {
                            go.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        s.append(rec("gpt-5.6-sol", idx));
                    });
                    threads.add(th);
                    th.start();
                }
                ready.await(); // wait until all threads are ready
                go.countDown();
                for (Thread th : threads) {
                    th.join();
                }

                List<Map<String, Object>> records = lines(path);
                t.assertCount(n, records, "a concurrent write was lost");
                List<Integer> input = new ArrayList<>();
                for (Map<String, Object> p : records) {
                    input.add((int) ((Number) p.get("input_tokens")).longValue());
                }
                java.util.Collections.sort(input);
                List<Integer> expected = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    expected.add(i);
                }
                t.assertEquals(expected, input, "not all 40 unique measurements survived");
            });
        });

        return h;
    }

    /** A small spool record: model + (optional) input_tokens. */
    private static Map<String, Object> rec(String model, Integer inputTokens) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("model", model);
        if (inputTokens != null) {
            m.put("input_tokens", inputTokens);
        }
        return m;
    }
}
