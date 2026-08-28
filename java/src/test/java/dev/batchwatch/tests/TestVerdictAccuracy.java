package dev.batchwatch.tests;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.Kald;

/**
 * Udfaldsmaaling (#101): raadet vi gav haeftes paa den senere afslutning.
 *
 * <p>Saa serveren senere kan vise "vores p90 holdt X% af tiden", skal klienten
 * huske hvad den anbefalede - og haefte det paa afslutningen af det SAMME job.
 * Korrelationen er en dokumenteret tilnaermelse: seneste-raad-pr-model.
 *
 * <p>Ingen ny PII: kun modellen, tiderne vi allerede sender, og de tal vi selv
 * fik tilbage fra serveren. Har vi intet raad, haefter vi ingenting - og slet
 * ikke et opfundet nul.
 */
public final class TestVerdictAccuracy {

    private TestVerdictAccuracy() {
    }

    /** should-i-batch-svar med rigtige percentiler at citere. */
    private static Map<String, Object> raadSvar() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("verdict", "run_batch");
        m.put("p50_s", 1234.0);
        m.put("p90_s", 5678.0);
        m.put("p95_s", 9000.0);
        return m;
    }

    /** Sidste afslutnings-krop (PATCH mod /v1/calls/c_...). */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> sidsteAfslutning(Harness t, FakeServer server) {
        List<Kald> kald = server.kaldTil("/v1/calls/c_", "PATCH");
        t.assertNotEmpty(kald, "ingen afslutning fanget - testen beviser intet");
        return (Map<String, Object>) kald.get(kald.size() - 1).body;
    }

    /** Tallet i et felt som double, uanset om det landede som Long eller Double. */
    private static double som(Map<String, Object> krop, String felt) {
        return ((Number) krop.get(felt)).doubleValue();
    }

    public static Harness suite() {
        Harness h = new Harness("TestVerdictAccuracy");

        h.test("afslutning baerer raadet efter shouldBatch", t -> {
            try (FakeServer server = new FakeServer()) {
                server.svar("/v1/should-i-batch", raadSvar());
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                t.assertTrue(bw.shouldBatch("gpt-5.6-sol", "15m"));

                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> krop = sidsteAfslutning(t, server);
                t.assertEquals(Boolean.TRUE, krop.get("acted_verdict"));
                t.assertEquals(900.0, som(krop, "deadline_s"));       // 15m -> 900 s
                t.assertEquals(5678.0, som(krop, "quoted_p90_s"));
                t.assertEquals(1234.0, som(krop, "quoted_p50_s"));    // valgfri, men sendt
            }
        });

        h.test("afslutning uden forudgaaende raad baerer ingenting", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                // Intet shouldBatch for denne model foerst.
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> krop = sidsteAfslutning(t, server);
                for (String felt : new String[] {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
                    t.assertFalse(krop.containsKey(felt), "haeftede " + felt + " uden noget raad");
                }
            }
        });

        h.test("raadet er pr model", t -> {
            try (FakeServer server = new FakeServer()) {
                server.svar("/v1/should-i-batch", raadSvar());
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                bw.shouldBatch("gpt-5.6-sol", "15m");

                // Afslut en HELT anden model - den har intet raad.
                bw.track("claude-4-haiku", 100, tr -> tr.done(50));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> krop = sidsteAfslutning(t, server);
                t.assertFalse(krop.containsKey("acted_verdict"), "raadet laekkede paa tvaers af modeller");
            }
        });

        h.test("run_sync giver acted_verdict false", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> svar = new LinkedHashMap<>();
                svar.put("verdict", "run_sync");
                svar.put("p50_s", 12.0);
                svar.put("p90_s", 34.0);
                server.svar("/v1/should-i-batch", svar);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                t.assertFalse(bw.shouldBatch("gpt-5.6-sol", "5m"));

                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> krop = sidsteAfslutning(t, server);
                t.assertEquals(Boolean.FALSE, krop.get("acted_verdict"));
                t.assertEquals(300.0, som(krop, "deadline_s"));
                t.assertEquals(34.0, som(krop, "quoted_p90_s"));
            }
        });

        h.test("manglende percentil udelades, opfindes ikke", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> svar = new LinkedHashMap<>();
                svar.put("verdict", "run_batch");
                svar.put("p50_s", 7.0);
                server.svar("/v1/should-i-batch", svar);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));

                bw.shouldBatch("gpt-5.6-sol", "15m");
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));

                Map<String, Object> krop = sidsteAfslutning(t, server);
                t.assertEquals(Boolean.TRUE, krop.get("acted_verdict"));
                t.assertEquals(7.0, som(krop, "quoted_p50_s"));
                t.assertFalse(krop.containsKey("quoted_p90_s"), "opfandt en manglende p90");
            }
        });

        // deadline_s afhaenger af max_wait-parseren (Fields.sekunder, som er
        // pakke-privat og derfor testes gennem den rigtige sti her). Hver enhed
        // faar sit eget kald, saa vi ser tallet lande paa afslutningen.
        String[][] enheder = {{"15m", "900.0"}, {"1h", "3600.0"}, {"30s", "30.0"},
                              {"2d", "172800.0"}, {"45", "45.0"}};
        for (String[] par : enheder) {
            h.test("deadline_s tyder enheden " + par[0], t -> {
                try (FakeServer server = new FakeServer()) {
                    server.svar("/v1/should-i-batch", raadSvar());
                    Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                    bw.shouldBatch("gpt-5.6-sol", par[0]);
                    bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                    t.assertTrue(bw.flush(5.0));
                    Map<String, Object> krop = sidsteAfslutning(t, server);
                    t.assertEquals(Double.parseDouble(par[1]), som(krop, "deadline_s"));
                }
            });
        }

        // Et uforstaaeligt max_wait -> deadline_s haeftes IKKE (regel #30, intet gaet).
        h.test("uforstaaeligt max_wait udelader deadline_s", t -> {
            try (FakeServer server = new FakeServer()) {
                server.svar("/v1/should-i-batch", raadSvar());
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.shouldBatch("gpt-5.6-sol", "vroevl");
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(4519));
                t.assertTrue(bw.flush(5.0));
                Map<String, Object> krop = sidsteAfslutning(t, server);
                // acted_verdict + percentiler er der; kun deadline_s mangler.
                t.assertEquals(Boolean.TRUE, krop.get("acted_verdict"));
                t.assertFalse(krop.containsKey("deadline_s"), "gaettede en frist paa vroevl");
            }
        });

        h.test("raadfelterne er paa tilladelseslisten", t -> {
            for (String felt : new String[] {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
                t.assertTrue(Client.TILLADTE_FELTER.contains(felt), felt + " mangler paa listen");
            }
        });

        return h;
    }
}
