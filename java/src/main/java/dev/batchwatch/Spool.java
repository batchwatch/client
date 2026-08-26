package dev.batchwatch;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * On-disk spool for maalinger der ikke kunne afleveres.
 *
 * <p>En maaling er mest vaerd praecis naar netvaerket driller, saa det er det
 * vaerst taenkelige oejeblik at tabe en. Uafleverbare <em>faerdige</em>
 * maalinger bliver derfor lagt i en JSONL-fil og spillet af senere gennem
 * {@code POST /v1/calls/complete}.
 *
 * <p>Filformatet er eet JSON-objekt pr. linje, i praecis den form
 * {@code /v1/calls/complete} tager imod. Det er det samme format i Python-,
 * Ruby-, PHP-, TypeScript- og .NET-klienterne, saa en spoolfil skrevet af den
 * ene kan toemmes af den anden.
 *
 * <p>Genafspilning kraever en API-noegle: {@code /v1/calls/complete} tager
 * kalderens egne tidsstempler og er lukket for anonyme kaldere af den grund.
 * En klient uden token spooler derfor slet ikke - en fil ingen kan sende er
 * bare en disklaek.
 *
 * <p>Traade er haandteret med en laas; separate processer der deler een
 * spoolfil er de ikke. At appende fra flere processer gaar naesten altid godt,
 * men to processer der toemmer den samme fil samtidig kan sende den samme
 * maaling to gange. Giv hver proces sin egen {@code BATCHWATCH_SPOOL} hvis det
 * betyder noget.
 */
public final class Spool {

    private final Path path;
    private final Path pending;
    private final long maxBytes;
    private final Consumer<String> logger;

    // Maalingerne kommer fra baggrundstraade, een pr. afsluttet kald. Uden
    // laasen taber to samtidige afslutninger den ene af sig selv: "find enden,
    // skriv" er ikke atomart. Set i en test med tre paa een gang: to linjer
    // naaede frem.
    private final ReentrantLock laas = new ReentrantLock();

    public Spool(String path, long maxBytes, Consumer<String> logger) {
        this.path = Paths.get(path);
        this.pending = Paths.get(path + ".pending");
        this.maxBytes = maxBytes;
        this.logger = logger;
    }

    /** Bekvem konstruktoer med default-loftet (5 MB) og ingen logger. */
    public Spool(String path) {
        this(path, Fields.MAX_BYTES, null);
    }

    /** Konstruktoer med et eksplicit loft, ingen logger. */
    public Spool(String path, long maxBytes) {
        this(path, maxBytes, null);
    }

    public Path path() {
        return path;
    }

    public Path pending() {
        return pending;
    }

    // ------------------------------------------------------------------ skriv

    /**
     * Gem een faerdig maaling. Returnerer true hvis den blev gemt.
     *
     * <p>Kaster aldrig: at fejle en spool maa ikke vaere vaerre end den
     * netvaerksfejl der udloeste spoolen.
     */
    public boolean append(Map<String, Object> record) {
        laas.lock();
        try {
            return skrivEn(record);
        } catch (Exception e) {
            debug("batchwatch: kunne ikke spoole: " + e);
            return false;
        } finally {
            laas.unlock();
        }
    }

    private boolean skrivEn(Map<String, Object> record) throws IOException {
        if (Files.exists(path) && Files.size(path) >= maxBytes) {
            debug("batchwatch: spool er fuld (" + path + ") - maalingen tabes");
            return false;
        }
        Path mappe = path.getParent();
        if (mappe != null) {
            Files.createDirectories(mappe);
        }
        String linje = Json.write(record);
        // "rw" og ikke ren append: vi skal kunne LAESE den sidste byte.
        // Slutter filen midt i en linje efter et nedbrud, skal den naeste
        // maaling ikke limes fast paa den - saa taber vi ikke bare den halve
        // linje, men ogsaa den hele.
        try (RandomAccessFile f = new RandomAccessFile(path.toFile(), "rw")) {
            long stoerrelse = f.length();
            String foran = "";
            if (stoerrelse > 0) {
                f.seek(stoerrelse - 1);
                if (f.read() != '\n') {
                    foran = "\n";
                }
            }
            f.seek(stoerrelse);
            // EEN skrivning. Deles den op, kan en anden skriver naa at skyde
            // sin linje ind imellem de to halvdele.
            byte[] bytes = (foran + linje + "\n").getBytes(StandardCharsets.UTF_8);
            f.write(bytes);
        }
        debug("batchwatch: maaling spoolet til " + path);
        return true;
    }

    // ------------------------------------------------------------------- laes

    /**
     * Flyt alt spoolet ind i pending-filen og returner det.
     *
     * <p>Returnerer en liste af poster. En tom liste betyder at der ikke er
     * noget at sende - ogsaa naar spoolen slet ikke kunne laeses.
     */
    public List<Map<String, Object>> take() {
        laas.lock();
        try {
            return tag();
        } catch (Exception e) {
            debug("batchwatch: kunne ikke laese spool: " + e);
            return new ArrayList<>();
        } finally {
            laas.unlock();
        }
    }

    private List<Map<String, Object>> tag() throws IOException {
        List<Map<String, Object>> poster = new ArrayList<>();
        poster.addAll(laes(pending));
        poster.addAll(laes(path));
        if (poster.isEmpty()) {
            return poster;
        }
        // Raekkefoelgen er med vilje: skriv pending FOER kilden fjernes. Et
        // nedbrud midt imellem skal give dubletter, ikke tab - en dublet kan
        // ses og filtreres fra, en tabt maaling findes ikke.
        skriv(pending, poster);
        Files.deleteIfExists(path);
        return poster;
    }

    /**
     * Laeg poster tilbage efter en delvis eller fejlet toemning.
     */
    public void keep(List<Map<String, Object>> remaining) {
        laas.lock();
        try {
            if (remaining != null && !remaining.isEmpty()) {
                skriv(pending, remaining);
            } else {
                Files.deleteIfExists(pending);
            }
        } catch (Exception e) {
            debug("batchwatch: kunne ikke skrive spool tilbage: " + e);
        } finally {
            laas.unlock();
        }
    }

    /**
     * Antal poster der venter paa disken. Bedste forsoeg, kaster aldrig.
     */
    public int size() {
        laas.lock();
        try {
            return laes(pending).size() + laes(path).size();
        } catch (Exception e) {
            debug("batchwatch: kunne ikke taelle spool: " + e);
            return 0;
        } finally {
            laas.unlock();
        }
    }

    // ----------------------------------------------------------------- privat

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> laes(Path sti) throws IOException {
        List<Map<String, Object>> ud = new ArrayList<>();
        if (!Files.exists(sti)) {
            return ud;
        }
        for (String linje : Files.readAllLines(sti, StandardCharsets.UTF_8)) {
            linje = linje.strip();
            if (linje.isEmpty()) {
                continue;
            }
            try {
                Object rec = Json.read(linje);
                if (rec instanceof Map<?, ?>) {
                    ud.add((Map<String, Object>) rec);
                } else {
                    debug("batchwatch: ubrugelig linje i spool sprunget over");
                }
            } catch (RuntimeException e) {
                // En halvskreven linje efter et nedbrud. Spring den over i
                // stedet for at tabe resten af filen.
                debug("batchwatch: ubrugelig linje i spool sprunget over");
            }
        }
        return ud;
    }

    private void skriv(Path sti, List<Map<String, Object>> poster) throws IOException {
        Path mappe = sti.getParent();
        if (mappe != null) {
            Files.createDirectories(mappe);
        }
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> p : poster) {
            sb.append(Json.write(p)).append('\n');
        }
        Files.write(sti, sb.toString().getBytes(StandardCharsets.UTF_8));
    }

    private void debug(String besked) {
        if (logger != null) {
            logger.accept(besked);
        }
    }
}
