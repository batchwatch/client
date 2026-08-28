package dev.batchwatch.tests;

import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.BlackHole;
import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.closedPort;

/**
 * The most important requirement: a batchwatch failure must never stop the
 * user's job.
 *
 * <p>The tests here run against a port no one listens on, and against a socket
 * that listens but never answers. Neither may reach the caller - not as an
 * exception and not as a wait that matters.
 */
public final class TestFailOpen {

    public static Harness suite() {
        Harness h = new Harness("TestFailOpen");

        h.test("track does not throw when the server is gone", t -> {
            Client bw = new Client(new Client.Options().baseUrl(closedPort()).timeout(0.5));
            int[] result = {0};
            bw.track("gpt-5.6-sol", 10, tr -> {
                result[0] = 2 + 2;
                tr.done(5);
            });
            t.assertEquals(4, result[0]);
            t.assertTrue(bw.flush(5.0));
        });

        h.test("track is fast when the server hangs", t -> {
            // If the client blocks on the network, the user pays for our outage.
            try (BlackHole blackHole = new BlackHole()) {
                Client bw = new Client(new Client.Options().baseUrl(blackHole.url).timeout(0.5));
                long t0 = System.nanoTime();
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                double spent = (System.nanoTime() - t0) / 1e9;
                // The block itself must cost almost nothing: all network work is
                // on background threads. The limit is generous to tolerate a busy
                // machine.
                t.assertLessThan(1.0, spent, "track() blocked " + spent + " s");
            }
        });

        h.test("the caller's own exception passes through", t -> {
            // We swallow our own errors - never the caller's.
            Client bw = new Client(new Client.Options().baseUrl(closedPort()).timeout(0.5));
            t.assertThrows(ArithmeticException.class, () -> {
                bw.track("gpt-5.6-sol", 10, tr -> {
                    int x = 1 / 0;
                });
            }, "the caller's exception was swallowed");
            bw.flush(5.0);
        });

        h.test("should_batch returns the caller's default", t -> {
            Client bw = new Client(new Client.Options().baseUrl(closedPort()).timeout(0.5));
            t.assertEquals(false, bw.shouldBatch("gpt-5.6-sol", "15m"));
            t.assertEquals(true, bw.shouldBatch("gpt-5.6-sol", "15m", true));
        });

        h.test("should_batch holds the timeout when the server hangs", t -> {
            // This one IS synchronous - the caller waits for the answer - so the
            // timeout is the only thing protecting them.
            try (BlackHole blackHole = new BlackHole()) {
                Client bw = new Client(new Client.Options().baseUrl(blackHole.url).timeout(0.5));
                long t0 = System.nanoTime();
                t.assertEquals(false, bw.shouldBatch("gpt-5.6-sol", "15m"));
                double spent = (System.nanoTime() - t0) / 1e9;
                t.assertLessThan(3.0, spent, "should_batch waited " + spent + " s on a dead server");
            }
        });

        h.test("advice and wait_now return null", t -> {
            Client bw = new Client(new Client.Options().baseUrl(closedPort()).timeout(0.5));
            t.assertNull(bw.advice("gpt-5.6-sol"));
            t.assertNull(bw.waitNow("gpt-5.6-sol"));
        });

        h.test("server errors are also errors that get swallowed", t -> {
            // 500 from a server that IS there. A different branch than "no
            // connection".
            try (FakeServer server = new FakeServer()) {
                java.util.Map<String, Object> boom = new java.util.LinkedHashMap<>();
                boom.put("error", "boom");
                server.respond("/v1", boom).status("/v1", 500);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(1.0));
                t.assertEquals(false, bw.shouldBatch("gpt-5.6-sol"));
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));
            }
        });

        h.test("enabled=false sends nothing", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).enabled(false));
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                bw.flush(2.0);
                t.assertEmpty(server.calls(), "a disabled client sent anyway");
            }
        });

        h.test("positive control: the server does get called otherwise", t -> {
            // Without this the tests above prove nothing: a client that never
            // sends anything would also pass all of them.
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));
                t.assertNotEmpty(server.callsTo("/v1/calls", "POST"), "no POST /v1/calls");
            }
        });

        return h;
    }
}
