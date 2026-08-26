package dev.batchwatch.tests;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.Kald;
import static dev.batchwatch.tests.TestHelper.lukketPort;
import static dev.batchwatch.tests.TestHelper.linjer;
import static dev.batchwatch.tests.TestHelper.medTmp;

/**
 * Klienten sender tider og tokental. Aldrig prompt, aldrig svar.
 *
 * <p>Og: output_tokens defaulter til null, ALDRIG 0. Nul er en maaling,
 * fravaer er ikke, og serveren prissaetter dem forskelligt med vilje - output
 * koster fem-seks gange saa meget som input, saa et default paa nul giver en
 * systematisk for lav besparelse uden at nogen kan se det.
 */
public final class TestNoContent {

    static final String HEMMELIG_PROMPT = "SECRET-PROMPT-kundens-journal-cpr-0101781234";
    static final String HEMMELIGT_SVAR = "SECRET-COMPLETION-diagnosen-er-fortrolig";

    public static Harness suite() {
        Harness h = new Harness("TestNoContent");

        h.test("ingen prompt eller svar forlader maskinen", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                String prompt = HEMMELIG_PROMPT; // brugerens data, i hans egen kode
                String svar = HEMMELIGT_SVAR;
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(svar.split(" ").length));
                t.assertTrue(bw.flush(5.0));

                String alt = server.altViModtog();
                t.assertNotContains(HEMMELIG_PROMPT, alt, "prompten laekkede");
                t.assertNotContains(HEMMELIGT_SVAR, alt, "svaret laekkede");
                t.assertNotContains(prompt, alt, null);

                // Positiv kontrol: optageren VIRKER. Uden den her ville testen
                // ovenfor ogsaa bestaa hvis klienten slet ikke havde sendt noget.
                t.assertContains("gpt-5.6-sol", alt, "modellen naaede aldrig frem");
                t.assertContains("9720", alt, "input_tokens naaede aldrig frem");
            }
        });

        h.test("kroppen indeholder kun tilladte felter", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", "openai", "batch", 1, 9720, "/v1/chat/completions")
                        .done(4519);
                t.assertTrue(bw.flush(5.0));

                List<Kald> kald = server.kaldTil("/v1/calls");
                t.assertNotEmpty(kald, "klienten sendte ingenting - testen beviser intet");
                for (Kald k : kald) {
                    if (k.body instanceof Map<?, ?> m) {
                        for (Object navn : m.keySet()) {
                            t.assertTrue(Client.TILLADTE_FELTER.contains(navn),
                                    "ukendt felt sendt: " + navn);
                        }
                    }
                }
            }
        });

        h.test("rens smider alt udenfor listen vaek", t -> {
            // Enhedstesten paa selve spaerren. rens er det sted man peger paa naar
            // nogen spoerger hvordan vi ved at en prompt ikke kan slippe ud.
            Map<String, Object> ind = new LinkedHashMap<>();
            ind.put("model", "m");
            ind.put("prompt", HEMMELIG_PROMPT);
            List<Object> messages = new java.util.ArrayList<>();
            Map<String, Object> msg = new LinkedHashMap<>();
            msg.put("content", HEMMELIGT_SVAR);
            messages.add(msg);
            ind.put("messages", messages);
            ind.put("input_tokens", 5);

            Map<String, Object> ud = Client.rens(ind);
            t.assertCount(2, ud.entrySet(), "rens beholdt for meget");
            t.assertEquals("m", ud.get("model"));
            t.assertEquals(5, ud.get("input_tokens"));
            t.assertFalse(ud.containsKey("prompt"), "prompt overlevede rens");
            t.assertFalse(ud.containsKey("messages"), "messages overlevede rens");
        });

        h.test("output_tokens er null og ikke nul naar de er ukendte", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done()); // vi kender dem ikke
                t.assertTrue(bw.flush(5.0));

                List<Kald> patch = server.kaldTil("/v1/calls/c_", "PATCH");
                t.assertNotEmpty(patch, "ingen PATCH - saa er der ikke noget at bevise");
                Map<?, ?> krop = (Map<?, ?>) patch.get(patch.size() - 1).body;
                t.assertTrue(krop.containsKey("output_tokens"), "output_tokens-noeglen mangler");
                t.assertNull(krop.get("output_tokens"),
                        "output_tokens blev til " + krop.get("output_tokens"));
            }
        });

        h.test("output_tokens nul bliver sendt som nul", t -> {
            // Nul er et gyldigt maalt tal. Vi maa ikke lave det om til fravaer.
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done(0));
                t.assertTrue(bw.flush(5.0));
                List<Kald> patch = server.kaldTil("/v1/calls/c_", "PATCH");
                t.assertNotEmpty(patch, "ingen PATCH");
                Map<?, ?> krop = (Map<?, ?>) patch.get(patch.size() - 1).body;
                // JSON-laeseren giver tal tilbage som Long; 0 skal vaere praesent
                // og lig nul, ikke fravaerende.
                Object ot = krop.get("output_tokens");
                t.assertNotNull(ot, "output_tokens=0 blev tabt");
                t.assertEquals(0L, ((Number) ot).longValue(), "output_tokens=0 kom forkert frem");
            }
        });

        h.test("advice udelader output_tokens naar de ikke er oplyst", t -> {
            try (FakeServer server = new FakeServer()) {
                Map<String, Object> verdict = new LinkedHashMap<>();
                verdict.put("verdict", "run_batch");
                server.svar("/v1/should-i-batch", verdict);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                t.assertEquals(true, bw.shouldBatch("gpt-5.6-sol", "15m"));
                String sti = last(server.kaldTil("/v1/should-i-batch")).path;
                t.assertNotContains("output_tokens", sti, "output_tokens blev sendt uden grund");
                t.assertContains("max_wait=15m", sti, "max_wait naaede ikke frem");
                // Positiv kontrol paa selve query-bygningen.
                bw.advice("gpt-5.6-sol", null, "openai", null, 4519, null, "p90");
                t.assertContains("output_tokens=4519", last(server.kaldTil("/v1/should-i-batch")).path,
                        "et oplyst output_tokens naaede ikke frem");
            }
        });

        h.test("spoolet maaling har ogsaa null", t -> {
            // Spoolen skriver den fulde maaling. Nullet skal ogsaa overleve disken.
            medTmp(dir -> {
                Path sti = dir.resolve("spool.jsonl");
                Client bw = new Client(new Client.Options()
                        .baseUrl(lukketPort()).token("tk_test").timeout(0.5).spool(sti.toString()));
                bw.track("gpt-5.6-sol", 9720, tr -> tr.done());
                t.assertTrue(bw.flush(5.0));
                List<Map<String, Object>> poster = linjer(sti);
                t.assertCount(1, poster, "forventede praecis een spoolet post");
                t.assertTrue(poster.get(0).containsKey("output_tokens"), "output_tokens-noeglen mangler");
                t.assertNull(poster.get(0).get("output_tokens"), "nullet overlevede ikke disken");
                String raa = java.nio.file.Files.readString(sti);
                t.assertNotContains(HEMMELIG_PROMPT, raa, "en hemmelighed havnede i spoolen");
            });
        });

        return h;
    }

    private static Kald last(List<Kald> l) {
        return l.get(l.size() - 1);
    }
}
