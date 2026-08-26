package dev.batchwatch.tests;

import java.util.ArrayList;
import java.util.List;

/**
 * En lillebitte testrunner. Ingen JUnit, ingen jars fra Maven Central -
 * klienten skal kunne proeves paa den noegne JDK, praecis som den koerer.
 *
 * <p>Brug:
 * <pre>{@code
 *   Harness h = new Harness("SuiteNavn");
 *   h.test("beskrivelse", t -> t.assertTrue(...));
 *   int kode = h.run();   // 0 = alt groent
 * }</pre>
 */
public final class Harness {

    /** En test-blok der kan kaste for at fejle. */
    public interface Test {
        void run(Harness t) throws Exception;
    }

    private final String navn;
    private final List<String> navne = new ArrayList<>();
    private final List<Test> blokke = new ArrayList<>();
    private int bestaaet = 0;
    private int fejlet = 0;
    private int asserts = 0;
    private final List<String> fejl = new ArrayList<>();

    public Harness(String navn) {
        this.navn = navn;
    }

    public void test(String navn, Test fn) {
        navne.add(navn);
        blokke.add(fn);
    }

    public int run() {
        System.out.println();
        System.out.println("== " + navn + " ==");
        for (int i = 0; i < blokke.size(); i++) {
            String tn = navne.get(i);
            try {
                blokke.get(i).run(this);
                bestaaet++;
                System.out.println("  ok    " + tn);
            } catch (Throwable e) {
                fejlet++;
                StackTraceElement sted = e.getStackTrace().length > 0 ? e.getStackTrace()[0] : null;
                String hvor = (sted != null) ? " (" + sted + ")" : "";
                fejl.add(navn + " > " + tn + ": " + e.getMessage() + hvor);
                System.out.println("  FAIL  " + tn + ": " + e.getMessage() + hvor);
            }
        }
        System.out.printf("-- %s: %d bestaaet, %d fejlet, %d asserts --%n",
                navn, bestaaet, fejlet, asserts);
        return fejlet == 0 ? 0 : 1;
    }

    public int bestaaetAntal() {
        return bestaaet;
    }

    public int fejletAntal() {
        return fejlet;
    }

    public int assertAntal() {
        return asserts;
    }

    public List<String> fejlListe() {
        return fejl;
    }

    // ----------------------------------------------------------- assertions

    public void assertTrue(boolean vilkaar, String besked) {
        asserts++;
        if (!vilkaar) {
            throw new AssertionError(besked != null && !besked.isEmpty() ? besked : "forventede true");
        }
    }

    public void assertTrue(boolean vilkaar) {
        assertTrue(vilkaar, null);
    }

    public void assertFalse(boolean vilkaar, String besked) {
        asserts++;
        if (vilkaar) {
            throw new AssertionError(besked != null && !besked.isEmpty() ? besked : "forventede false");
        }
    }

    public void assertFalse(boolean vilkaar) {
        assertFalse(vilkaar, null);
    }

    public void assertEquals(Object forventet, Object faktisk, String besked) {
        asserts++;
        boolean lig = (forventet == null) ? faktisk == null : forventet.equals(faktisk);
        if (!lig) {
            String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
            throw new AssertionError(p + "forventede " + repr(forventet) + ", fik " + repr(faktisk));
        }
    }

    public void assertEquals(Object forventet, Object faktisk) {
        assertEquals(forventet, faktisk, null);
    }

    public void assertNull(Object vaerdi, String besked) {
        asserts++;
        if (vaerdi != null) {
            String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
            throw new AssertionError(p + "forventede null, fik " + repr(vaerdi));
        }
    }

    public void assertNull(Object vaerdi) {
        assertNull(vaerdi, null);
    }

    public void assertNotNull(Object vaerdi, String besked) {
        asserts++;
        if (vaerdi == null) {
            throw new AssertionError(besked != null && !besked.isEmpty() ? besked : "forventede ikke-null");
        }
    }

    public void assertNotNull(Object vaerdi) {
        assertNotNull(vaerdi, null);
    }

    public void assertContains(String noegleord, String haystack, String besked) {
        asserts++;
        if (haystack == null || !haystack.contains(noegleord)) {
            String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
            throw new AssertionError(p + "forventede at finde '" + noegleord + "'");
        }
    }

    public void assertNotContains(String noegleord, String haystack, String besked) {
        asserts++;
        if (haystack != null && haystack.contains(noegleord)) {
            String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
            throw new AssertionError(p + "forventede IKKE at finde '" + noegleord + "'");
        }
    }

    public void assertNotEmpty(java.util.Collection<?> liste, String besked) {
        asserts++;
        if (liste == null || liste.isEmpty()) {
            throw new AssertionError(besked != null && !besked.isEmpty() ? besked : "forventede ikke-tom");
        }
    }

    public void assertEmpty(java.util.Collection<?> liste, String besked) {
        asserts++;
        if (liste != null && !liste.isEmpty()) {
            throw new AssertionError(besked != null && !besked.isEmpty() ? besked : "forventede tom");
        }
    }

    public void assertCount(int forventet, java.util.Collection<?> liste, String besked) {
        asserts++;
        int n = (liste == null) ? 0 : liste.size();
        if (n != forventet) {
            String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
            throw new AssertionError(p + "forventede " + forventet + ", fik " + n);
        }
    }

    public void assertLessThan(double graense, double faktisk, String besked) {
        asserts++;
        if (!(faktisk < graense)) {
            String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
            throw new AssertionError(p + "forventede < " + graense + ", fik " + faktisk);
        }
    }

    /** Kald og forvent en bestemt exception-klasse. */
    public void assertThrows(Class<? extends Throwable> klasse, Runnable fn, String besked) {
        asserts++;
        try {
            fn.run();
        } catch (Throwable e) {
            if (klasse.isInstance(e)) {
                return;
            }
            String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
            throw new AssertionError(p + "forventede " + klasse.getSimpleName()
                    + ", fik " + e.getClass().getSimpleName());
        }
        String p = (besked != null && !besked.isEmpty()) ? besked + " - " : "";
        throw new AssertionError(p + "forventede " + klasse.getSimpleName() + ", intet kastet");
    }

    private static String repr(Object o) {
        if (o == null) {
            return "null";
        }
        if (o instanceof String s) {
            return "\"" + s + "\"";
        }
        return o.toString();
    }
}
