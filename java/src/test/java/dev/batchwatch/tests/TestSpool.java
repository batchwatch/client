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
import static dev.batchwatch.tests.TestHelper.Kald;
import static dev.batchwatch.tests.TestHelper.lukketPort;
import static dev.batchwatch.tests.TestHelper.linjer;
import static dev.batchwatch.tests.TestHelper.medTmp;

/**
 * Spoolen: maalinger gaar ikke tabt fordi netvaerket var nede.
 *
 * <p>Det er praecis naar det halter at maalingen er interessant, saa det er
 * ogsaa praecis der en klient uden spool taber det man ville have vidst.
 */
public final class TestSpool {

    public static Harness suite() {
        Harness h = new Harness("TestSpool");

        h.test("maalingen lander paa disken naar serveren er nede", t -> {
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Client bw = new Client(new Client.Options()
                        .baseUrl(lukketPort()).token("tk_test").timeout(0.5).spool(sti.toString()));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                List<Map<String, Object>> poster = linjer(sti);
                t.assertCount(1, poster, "forventede een spoolet post");
                Map<String, Object> p = poster.get(0);
                // Hele maalingen skal vaere der - ellers kan /v1/calls/complete
                // ikke tage imod den senere.
                t.assertEquals("gpt-5.6-sol", p.get("model"));
                t.assertEquals("openai", p.get("provider"));
                t.assertEquals("batch", p.get("mode"));
                t.assertEquals(9720L, ((Number) p.get("input_tokens")).longValue());
                t.assertEquals(4519L, ((Number) p.get("output_tokens")).longValue());
                t.assertEquals("completed", p.get("status"));
                t.assertTrue(((String) p.get("started_at")).endsWith("Z"), "started_at mangler Z");
                t.assertTrue(((String) p.get("ended_at")).endsWith("Z"), "ended_at mangler Z");
            });
        });

        h.test("det spoolede bliver sendt senere", t -> {
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");

                Client nede = new Client(new Client.Options()
                        .baseUrl(lukketPort()).token("tk_test").timeout(0.5).spool(sti.toString()));
                for (int i = 0; i < 3; i++) {
                    nede.track("gpt-5.6-sol", 100, tr -> tr.done(40));
                }
                t.assertTrue(nede.flush(5.0));
                t.assertCount(3, linjer(sti), "forventede tre spoolede poster");

                try (FakeServer server = new FakeServer()) {
                    Client oppe = new Client(new Client.Options()
                            .baseUrl(server.url).token("tk_test").timeout(2.0).spool(sti.toString()));
                    t.assertEquals(3, oppe.flushSpool());

                    List<Kald> kald = server.kaldTil("/v1/calls/complete", "POST");
                    t.assertCount(1, kald, "forventede eet samlet complete-kald");
                    t.assertTrue(kald.get(0).body instanceof List, "kroppen var ikke et array");
                    t.assertCount(3, (List<?>) kald.get(0).body, "arrayet havde ikke tre poster");
                    t.assertEquals("Bearer tk_test", kald.get(0).headers.get("authorization"));
                    // Filen - og pending-filen - skal vaere vaek bagefter.
                    t.assertFalse(Files.exists(sti), "spoolfilen blev ikke ryddet");
                    t.assertFalse(Files.exists(Path.of(sti + ".pending")), "pending-filen blev ikke ryddet");
                }
            });
        });

        h.test("fejlet afsendelse taber ikke noget", t -> {
            // Kan vi stadig ikke naa frem, skal posterne blive liggende.
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Spool s = new Spool(sti.toString());
                s.append(rec("m", 1));
                s.append(rec("m", 2));

                Client bw = new Client(new Client.Options()
                        .baseUrl(lukketPort()).token("tk_test").timeout(0.5).spool(sti.toString()));
                t.assertEquals(0, bw.flushSpool());
                t.assertCount(2, linjer(Path.of(sti + ".pending")), "posterne forsvandt");

                // ... og naeste forsoeg tager dem med igen.
                t.assertEquals(2, new Spool(sti.toString()).size());
            });
        });

        h.test("uden token spooles der ikke", t -> {
            // /v1/calls/complete kraever en noegle. En fil vi aldrig kan sende
            // er ikke datasikring, det er en disklaek - saa lader vi den vaere.
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Client bw = new Client(new Client.Options()
                        .baseUrl(lukketPort()).timeout(0.5).spool(sti.toString()));
                t.assertNull(bw.spool(), "spool blev aktiveret uden token");
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));
                t.assertFalse(Files.exists(sti), "der blev spoolet uden token");
            });
        });

        h.test("spool kan slaas fra", t -> {
            Client bw = new Client(new Client.Options()
                    .baseUrl(lukketPort()).token("tk_test").timeout(0.5).spool(null));
            t.assertNull(bw.spool(), "spool var aktiv trods spool(null)");
            t.assertEquals(0, bw.flushSpool());
        });

        h.test("spool har et loft", t -> {
            // En uges nedbrud maa ikke fylde brugerens disk.
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Spool s = new Spool(sti.toString(), 100);
                t.assertEquals(true, s.append(rec("m".repeat(150), null)));
                t.assertEquals(false, s.append(rec("endnu en", null)));
                t.assertCount(1, linjer(sti), "loftet holdt ikke");
            });
        });

        h.test("halv linje efter nedbrud koster ikke resten", t -> {
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Spool s = new Spool(sti.toString());
                s.append(rec("a", null));
                // Nedbrud midt i en skrivning: en halv linje uden afsluttende \n.
                Files.writeString(sti, "{\"model\": \"b\", \"inp",
                        StandardCharsets.UTF_8,
                        java.nio.file.StandardOpenOption.APPEND);
                s.append(rec("c", null));
                List<Map<String, Object>> poster = s.take();
                List<Object> modeller = new ArrayList<>();
                for (Map<String, Object> p : poster) {
                    modeller.add(p.get("model"));
                }
                t.assertEquals(List.of("a", "c"), modeller, "den halve linje tog resten med sig");
            });
        });

        h.test("toemmes af sig selv naar netvaerket kommer tilbage", t -> {
            // Den bruger der aldrig kalder flushSpool skal ogsaa faa sine data
            // afsted. Vi proever naar vi lige har haft et vellykket kald - saa
            // VED vi at netvaerket er oppe.
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Spool s = new Spool(sti.toString());
                Map<String, Object> gammel = new LinkedHashMap<>();
                gammel.put("provider", "openai");
                gammel.put("model", "gpt-5.6-sol");
                gammel.put("mode", "batch");
                gammel.put("input_tokens", 100);
                gammel.put("output_tokens", null);
                gammel.put("status", "completed");
                gammel.put("started_at", "2026-08-25T10:00:00Z");
                gammel.put("ended_at", "2026-08-25T10:04:00Z");
                s.append(gammel);

                try (FakeServer server = new FakeServer()) {
                    Client bw = new Client(new Client.Options()
                            .baseUrl(server.url).token("tk_test").timeout(2.0).spool(sti.toString()));
                    bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                    t.assertTrue(bw.flush(5.0));

                    t.assertNotEmpty(server.kaldTil("/v1/calls/complete", "POST"),
                            "spoolen blev ikke toemt af sig selv");
                    t.assertFalse(Files.exists(sti), "spoolfilen blev ikke ryddet");
                }
            });
        });

        h.test("samtidige afslutninger taber ikke maalinger", t -> {
            // Regressionstest paa en fejl der var der.
            //
            // Tre track()-afslutninger paa een gang gav to linjer i spoolen:
            // hver baggrundstraad fandt enden af filen og skrev, og det er ikke
            // atomart. Her koeres 40 samtidige - uden laasen i Spool falder
            // testen.
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Spool s = new Spool(sti.toString());
                int n = 40;
                java.util.concurrent.CountDownLatch klar = new java.util.concurrent.CountDownLatch(n);
                java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
                List<Thread> traade = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    final int idx = i;
                    Thread th = new Thread(() -> {
                        klar.countDown();
                        try {
                            go.await();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                        s.append(rec("gpt-5.6-sol", idx));
                    });
                    traade.add(th);
                    th.start();
                }
                klar.await(); // vent til alle traade staar klar
                go.countDown();
                for (Thread th : traade) {
                    th.join();
                }

                List<Map<String, Object>> poster = linjer(sti);
                t.assertCount(n, poster, "en samtidig skrivning gik tabt");
                List<Integer> input = new ArrayList<>();
                for (Map<String, Object> p : poster) {
                    input.add((int) ((Number) p.get("input_tokens")).longValue());
                }
                java.util.Collections.sort(input);
                List<Integer> forventet = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    forventet.add(i);
                }
                t.assertEquals(forventet, input, "ikke alle 40 unikke maalinger overlevede");
            });
        });

        return h;
    }

    /** En lille spool-post: model + (valgfrit) input_tokens. */
    private static Map<String, Object> rec(String model, Integer inputTokens) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("model", model);
        if (inputTokens != null) {
            m.put("input_tokens", inputTokens);
        }
        return m;
    }
}
