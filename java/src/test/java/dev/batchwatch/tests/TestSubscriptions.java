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
 * Subscribing to outcome alerts: {@code subscribe()}, {@code subscriptions()},
 * {@code unsubscribe()}.
 *
 * <p>The server route is per-key: all three calls carry the caller's Bearer
 * token, and without a key there is no one to bind the subscription to. That is
 * why THESE methods do NOT fail open like the measurement path - they raise a
 * clear {@link BatchwatchAuthError}, so a user who thinks they subscribed is not
 * left silently without one. The body is built ONLY from the fields that are set;
 * GET unwraps {@code {"subscriptions": [...]}}; DELETE hits
 * {@code /v1/subscriptions/{id}}.
 */
public final class TestSubscriptions {

    // POST returns the created row (with a plaintext secret ONLY when the server
    // made it up itself); GET wraps the list in {"subscriptions": [...]}; DELETE
    // answers {id, revoked}.
    private static final String GENERATED_SECRET = "whsec_the_server_made_this_one_up_once";

    public static Harness suite() {
        Harness h = new Harness("TestSubscriptions");

        h.test("subscribe POSTs the path and body and returns the row verbatim", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/subscriptions", createdWebhookRow());

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                Map<String, Object> r = bw.subscribe(new Client.SubscribeOptions(
                        "webhook", "https://example.com/hook")
                        .providers("openai").minSeverity("severe"));

                // We got the row back - including the one-time secret the server
                // generated.
                t.assertEquals(5L, ((Number) r.get("id")).longValue());
                t.assertEquals(GENERATED_SECRET, r.get("secret"));

                List<Call> calls = server.callsTo("/v1/subscriptions", "POST");
                t.assertCount(1, calls, "exactly one subscription was not POSTed");
                Call k = calls.get(0);
                t.assertEquals("/v1/subscriptions", k.path);
                t.assertEquals("Bearer tk_test", k.headers.get("authorization"));
                // The body is built ONLY from the fields that are not null.
                @SuppressWarnings("unchecked")
                Map<String, Object> body = (Map<String, Object>) k.body;
                t.assertEquals("webhook", body.get("channel"));
                t.assertEquals("https://example.com/hook", body.get("target"));
                t.assertEquals("openai", body.get("providers"));
                t.assertEquals("severe", body.get("min_severity"));
                t.assertFalse(body.containsKey("secret"), "secret must not be sent when unset");
                t.assertFalse(body.containsKey("models"), "models must not be sent when unset");
            }
        });

        h.test("subscribe slack without a secret sends only channel and target", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("id", 6);
                row.put("channel", "slack");
                row.put("target", "https://hooks.slack.com/x");
                row.put("has_secret", false);
                server.respond("/v1/subscriptions", row);

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                Map<String, Object> r = bw.subscribe("slack", "https://hooks.slack.com/x");

                t.assertEquals("slack", r.get("channel"));
                t.assertEquals(Boolean.FALSE, r.get("has_secret"));

                Call k = server.callsTo("/v1/subscriptions", "POST").get(0);
                @SuppressWarnings("unchecked")
                Map<String, Object> body = (Map<String, Object>) k.body;
                t.assertCount(2, body.keySet(), "slack body carried more than channel+target");
                t.assertEquals("slack", body.get("channel"));
                t.assertEquals("https://hooks.slack.com/x", body.get("target"));
            }
        });

        h.test("subscriptions() unwraps the list and returns it", t -> {
            try (FakeServer server = new FakeServer()) {
                server.respond("/v1/subscriptions", listRow());

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                List<Object> subs = bw.subscriptions();

                t.assertCount(2, subs, "expected two subscriptions");
                @SuppressWarnings("unchecked")
                Map<String, Object> first = (Map<String, Object>) subs.get(0);
                @SuppressWarnings("unchecked")
                Map<String, Object> second = (Map<String, Object>) subs.get(1);
                t.assertEquals(1L, ((Number) first.get("id")).longValue());
                t.assertEquals(2L, ((Number) second.get("id")).longValue());

                List<Call> calls = server.callsTo("/v1/subscriptions", "GET");
                t.assertCount(1, calls, "expected exactly one GET to /v1/subscriptions");
                t.assertEquals("Bearer tk_test", calls.get(0).headers.get("authorization"));
            }
        });

        h.test("subscriptions() is an empty list when there are none", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> empty = new LinkedHashMap<>();
                empty.put("subscriptions", new ArrayList<>());
                server.respond("/v1/subscriptions", empty);

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                t.assertEmpty(bw.subscriptions(), "expected an empty list");
            }
        });

        h.test("unsubscribe DELETEs by id and returns the response", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> revoked = new LinkedHashMap<>();
                revoked.put("id", 7);
                revoked.put("revoked", true);
                server.respond("/v1/subscriptions/7", revoked);

                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).token("tk_test").timeout(2.0));
                Map<String, Object> r = bw.unsubscribe(7);

                t.assertEquals(7L, ((Number) r.get("id")).longValue());
                t.assertEquals(Boolean.TRUE, r.get("revoked"));

                List<Call> calls = server.callsTo("/v1/subscriptions/7", "DELETE");
                t.assertCount(1, calls, "exactly one DELETE was not sent");
                t.assertEquals("/v1/subscriptions/7", calls.get(0).path);
                t.assertEquals("Bearer tk_test", calls.get(0).headers.get("authorization"));
            }
        });

        h.test("without a token all three raise and never touch the network", t -> {
            // No silent no-op: subscribing with no key is a lie, so we say it -
            // and the error falls before any request goes out.
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options()
                        .baseUrl(server.url).timeout(2.0));   // no token
                t.assertNull(bw.token(), "token should be null");

                t.assertThrows(BatchwatchAuthError.class,
                        () -> bw.subscribe("webhook", "https://example.com/hook"),
                        "subscribe did not raise");
                t.assertThrows(BatchwatchAuthError.class,
                        () -> bw.subscriptions(), "subscriptions did not raise");
                t.assertThrows(BatchwatchAuthError.class,
                        () -> bw.unsubscribe(7), "unsubscribe did not raise");

                t.assertEmpty(server.calls(), "a request went out despite no token");
            }
        });

        return h;
    }

    /** The verbatim shape POST /v1/subscriptions returns for a webhook. */
    private static Map<String, Object> createdWebhookRow() {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("id", 5);
        r.put("channel", "webhook");
        r.put("target", "https://example.com/hook");
        r.put("providers", List.of("openai"));
        r.put("models", null);
        r.put("min_severity", "severe");
        r.put("created_at", 111);
        r.put("has_secret", true);
        r.put("secret", GENERATED_SECRET);
        r.put("secret_note", "stored encrypted; shown only here and never again");
        return r;
    }

    /** The verbatim shape GET /v1/subscriptions returns. */
    private static Map<String, Object> listRow() {
        Map<String, Object> a = new LinkedHashMap<>();
        a.put("id", 1);
        a.put("channel", "webhook");
        a.put("target", "https://a.example/h");
        a.put("has_secret", true);

        Map<String, Object> b = new LinkedHashMap<>();
        b.put("id", 2);
        b.put("channel", "slack");
        b.put("target", "https://hooks.slack.com/y");
        b.put("min_severity", "degraded");
        b.put("has_secret", false);

        List<Object> subs = new ArrayList<>();
        subs.add(a);
        subs.add(b);

        Map<String, Object> r = new LinkedHashMap<>();
        r.put("subscriptions", subs);
        return r;
    }
}
