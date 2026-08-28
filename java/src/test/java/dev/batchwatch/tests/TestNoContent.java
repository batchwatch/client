package dev.batchwatch.tests;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.Call;
import static dev.batchwatch.tests.TestHelper.closedPort;
import static dev.batchwatch.tests.TestHelper.lines;
import static dev.batchwatch.tests.TestHelper.withTmp;

/**
 * The client sends times and token counts. Never the prompt, never the
 * completion.
 *
 * <p>And: output_tokens defaults to null, NEVER 0. Zero is a measurement,
 * absence is not, and the server prices them differently on purpose - output
 * costs five to six times as much as input, so a default of zero gives a
 * systematically too-low saving without anyone able to see it.
 */
public final class TestNoContent {

    static final String SECRET_PROMPT = "SECRET-PROMPT-customer-record-ssn-0101781234";
    static final String SECRET_COMPLETION = "SECRET-COMPLETION-the-diagnosis-is-confidential";

    public static Harness suite() {
        Harness h = new Harness("TestNoContent");

        h.test("no prompt or completion leaves the machine", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                String prompt = SECRET_PROMPT; // the user's data, in their own code
                String completion = SECRET_COMPLETION;
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(completion.split(" ").length));
                t.assertTrue(bw.flush(5.0));

                String all = server.everythingWeReceived();
                t.assertNotContains(SECRET_PROMPT, all, "the prompt leaked");
                t.assertNotContains(SECRET_COMPLETION, all, "the completion leaked");
                t.assertNotContains(prompt, all, null);

                // Positive control: the recorder WORKS. Without this the test
                // above would also pass if the client had sent nothing at all.
                t.assertContains("gpt-5.6-sol", all, "the model never got through");
                t.assertContains("9720", all, "input_tokens never got through");
            }
        });

        h.test("the body contains only allowed fields", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", "openai", "batch", 1, 9720, "/v1/chat/completions")
                        .done(4519);
                t.assertTrue(bw.flush(5.0));

                List<Call> calls = server.callsTo("/v1/calls");
                t.assertNotEmpty(calls, "the client sent nothing - the test proves nothing");
                for (Call k : calls) {
                    if (k.body instanceof Map<?, ?> m) {
                        for (Object name : m.keySet()) {
                            t.assertTrue(Client.ALLOWED_FIELDS.contains(name),
                                    "unknown field sent: " + name);
                        }
                    }
                }
            }
        });

        h.test("sanitize throws away everything outside the list", t -> {
            // The unit test on the barrier itself. sanitize is the place you
            // point to when someone asks how we know a prompt cannot get out.
            Map<String, Object> in = new LinkedHashMap<>();
            in.put("model", "m");
            in.put("prompt", SECRET_PROMPT);
            List<Object> messages = new java.util.ArrayList<>();
            Map<String, Object> msg = new LinkedHashMap<>();
            msg.put("content", SECRET_COMPLETION);
            messages.add(msg);
            in.put("messages", messages);
            in.put("input_tokens", 5);

            Map<String, Object> out = Client.sanitize(in);
            t.assertCount(2, out.entrySet(), "sanitize kept too much");
            t.assertEquals("m", out.get("model"));
            t.assertEquals(5, out.get("input_tokens"));
            t.assertFalse(out.containsKey("prompt"), "prompt survived sanitize");
            t.assertFalse(out.containsKey("messages"), "messages survived sanitize");
        });

        h.test("output_tokens is null and not zero when unknown", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done()); // we do not know them
                t.assertTrue(bw.flush(5.0));

                List<Call> patch = server.callsTo("/v1/calls/c_", "PATCH");
                t.assertNotEmpty(patch, "no PATCH - so there is nothing to prove");
                Map<?, ?> body = (Map<?, ?>) patch.get(patch.size() - 1).body;
                t.assertTrue(body.containsKey("output_tokens"), "the output_tokens key is missing");
                t.assertNull(body.get("output_tokens"),
                        "output_tokens became " + body.get("output_tokens"));
            }
        });

        h.test("output_tokens zero is sent as zero", t -> {
            // Zero is a valid measured number. We must not turn it into absence.
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(0));
                t.assertTrue(bw.flush(5.0));
                List<Call> patch = server.callsTo("/v1/calls/c_", "PATCH");
                t.assertNotEmpty(patch, "no PATCH");
                Map<?, ?> body = (Map<?, ?>) patch.get(patch.size() - 1).body;
                // The JSON reader returns numbers as Long; 0 must be present and
                // equal to zero, not absent.
                Object ot = body.get("output_tokens");
                t.assertNotNull(ot, "output_tokens=0 was lost");
                t.assertEquals(0L, ((Number) ot).longValue(), "output_tokens=0 came through wrong");
            }
        });

        h.test("advice omits output_tokens when not provided", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> verdict = new LinkedHashMap<>();
                verdict.put("verdict", "run_batch");
                server.respond("/v1/should-i-batch", verdict);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                t.assertEquals(true, bw.shouldBatch("gpt-5.6-sol", "15m"));
                String path = last(server.callsTo("/v1/should-i-batch")).path;
                t.assertNotContains("output_tokens", path, "output_tokens was sent for no reason");
                t.assertContains("max_wait=15m", path, "max_wait never got through");
                // Positive control on the query building itself.
                bw.advice("gpt-5.6-sol", null, "openai", null, 4519, null, "p90");
                t.assertContains("output_tokens=4519", last(server.callsTo("/v1/should-i-batch")).path,
                        "a provided output_tokens never got through");
            }
        });

        h.test("a spooled measurement also has null", t -> {
            // The spool writes the full measurement. The null must also survive
            // the disk.
            withTmp(dir -> {
                Path path = dir.resolve("spool.jsonl");
                Client bw = new Client(new Client.Options()
                        .baseUrl(closedPort()).token("tk_test").timeout(0.5).spool(path.toString()));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done());
                t.assertTrue(bw.flush(5.0));
                List<Map<String, Object>> records = lines(path);
                t.assertCount(1, records, "expected exactly one spooled record");
                t.assertTrue(records.get(0).containsKey("output_tokens"), "the output_tokens key is missing");
                t.assertNull(records.get(0).get("output_tokens"), "the null did not survive the disk");
                String raw = java.nio.file.Files.readString(path);
                t.assertNotContains(SECRET_PROMPT, raw, "a secret ended up in the spool");
            });
        });

        return h;
    }

    private static Call last(List<Call> l) {
        return l.get(l.size() - 1);
    }
}
