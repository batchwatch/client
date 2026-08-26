package dev.batchwatch.tests;

import dev.batchwatch.Client;

import static dev.batchwatch.tests.TestHelper.BlackHole;
import static dev.batchwatch.tests.TestHelper.FakeServer;
import static dev.batchwatch.tests.TestHelper.lukketPort;

/**
 * Det vigtigste krav: et batchwatch-udfald maa aldrig stoppe brugerens job.
 *
 * <p>Testene her koerer mod en port ingen lytter paa, og mod en socket der
 * lytter men aldrig svarer. Ingen af delene maa kunne maerkes af kalderen -
 * hverken som en undtagelse eller som en ventetid der betyder noget.
 */
public final class TestFailOpen {

    public static Harness suite() {
        Harness h = new Harness("TestFailOpen");

        h.test("track kaster ikke naar serveren er vaek", t -> {
            Client bw = new Client(new Client.Options().baseUrl(lukketPort()).timeout(0.5));
            int[] resultat = {0};
            bw.track("gpt-5.6-sol", 10, tr -> {
                resultat[0] = 2 + 2;
                tr.done(5);
            });
            t.assertEquals(4, resultat[0]);
            t.assertTrue(bw.flush(5.0));
        });

        h.test("track er hurtig naar serveren haenger", t -> {
            // Blokerer klienten paa netvaerket, betaler brugeren for vores nedbrud.
            try (BlackHole sorthul = new BlackHole()) {
                Client bw = new Client(new Client.Options().baseUrl(sorthul.url).timeout(0.5));
                long t0 = System.nanoTime();
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                double brugt = (System.nanoTime() - t0) / 1e9;
                // Selve blokken maa stort set ikke koste noget: alt netvaerk
                // ligger i baggrundstraade. Loftet er rundhaandet for at taale
                // en travl maskine.
                t.assertLessThan(1.0, brugt, "track() blokerede " + brugt + " s");
            }
        });

        h.test("brugerens egen undtagelse slipper igennem", t -> {
            // Vi sluger vores egne fejl - aldrig kalderens.
            Client bw = new Client(new Client.Options().baseUrl(lukketPort()).timeout(0.5));
            t.assertThrows(ArithmeticException.class, () -> {
                bw.track("gpt-5.6-sol", 10, tr -> {
                    int x = 1 / 0;
                });
            }, "kalderens undtagelse blev slugt");
            bw.flush(5.0);
        });

        h.test("should_batch giver kalderens default tilbage", t -> {
            Client bw = new Client(new Client.Options().baseUrl(lukketPort()).timeout(0.5));
            t.assertEquals(false, bw.shouldBatch("gpt-5.6-sol", "15m"));
            t.assertEquals(true, bw.shouldBatch("gpt-5.6-sol", "15m", true));
        });

        h.test("should_batch holder timeouten naar serveren haenger", t -> {
            // Denne ER synkron - kalderen venter paa svaret - saa timeouten er
            // det eneste der beskytter ham.
            try (BlackHole sorthul = new BlackHole()) {
                Client bw = new Client(new Client.Options().baseUrl(sorthul.url).timeout(0.5));
                long t0 = System.nanoTime();
                t.assertEquals(false, bw.shouldBatch("gpt-5.6-sol", "15m"));
                double brugt = (System.nanoTime() - t0) / 1e9;
                t.assertLessThan(3.0, brugt, "should_batch ventede " + brugt + " s paa en doed server");
            }
        });

        h.test("advice og wait_now returnerer null", t -> {
            Client bw = new Client(new Client.Options().baseUrl(lukketPort()).timeout(0.5));
            t.assertNull(bw.advice("gpt-5.6-sol"));
            t.assertNull(bw.waitNow("gpt-5.6-sol"));
        });

        h.test("serverfejl er ogsaa fejl der sluges", t -> {
            // 500 fra en server der ER der. En anden gren end "ingen forbindelse".
            try (FakeServer server = new FakeServer()) {
                java.util.Map<String, Object> boom = new java.util.LinkedHashMap<>();
                boom.put("error", "boom");
                server.svar("/v1", boom).status("/v1", 500);
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(1.0));
                t.assertEquals(false, bw.shouldBatch("gpt-5.6-sol"));
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));
            }
        });

        h.test("enabled=false sender intet", t -> {
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).enabled(false));
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                bw.flush(2.0);
                t.assertEmpty(server.kald(), "en deaktiveret klient sendte alligevel");
            }
        });

        h.test("positiv kontrol: serveren bliver ellers kaldt", t -> {
            // Uden den her beviser testene ovenfor ingenting: en klient der
            // aldrig sender noget ville ogsaa bestaa dem alle sammen.
            try (FakeServer server = new FakeServer()) {
                Client bw = new Client(new Client.Options().baseUrl(server.url).timeout(2.0));
                bw.track("gpt-5.6-sol", 10, tr -> tr.done(5));
                t.assertTrue(bw.flush(5.0));
                t.assertNotEmpty(server.kaldTil("/v1/calls", "POST"), "ingen POST /v1/calls");
            }
        });

        return h;
    }
}
