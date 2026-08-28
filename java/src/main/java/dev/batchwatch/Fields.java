package dev.batchwatch;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Konstanter og fri-funktioner for batchwatch-klienten: tilladelseslisten,
 * {@link #rens}, {@link #iso} og default-vaerdier fra miljoevariabler.
 *
 * <p>De ligger samlet her fordi baade {@link Client} og {@link Spool} deler
 * nogle af dem ({@link #MAX_BATCH}/{@link #MAX_BYTES}) - een fil undgaar en
 * cirkulaer afhaengighed, praecis som {@code functions.php} i PHP-klienten.
 */
final class Fields {

    private Fields() {
    }

    static final String VERSION = "0.1.0";

    /** Hvor ofte vi hoejst proever at toemme spoolen af os selv (sekunder). */
    static final double SPOOL_INTERVAL_S = 60.0;

    /**
     * Hvor laenge afslutningen venter paa at start-kaldets id lander (sekunder).
     * Kun baggrundstraaden venter - kalderen er for laengst videre.
     */
    static final double ID_VENT_S = 3.0;

    /** Serverens loft paa een POST /v1/calls/complete. */
    static final int MAX_BATCH = 500;

    /**
     * Loft paa spoolfilen. Er batchwatch nede i en uge, skal en travl pipeline
     * ikke fylde brugerens disk op. Naar loftet er naaet, tabes maalingen - og
     * det er det rigtige valg: hans maskine er ikke vores lager.
     */
    static final long MAX_BYTES = 5L * 1024 * 1024;

    /**
     * Feltnavne der maa forlade maskinen. Alt andet findes ikke i kroppen.
     * Testen TestNoContent holder listen fast. Samme felter som Python-,
     * Ruby-, PHP-, TypeScript- og .NET-klienterne.
     *
     * <p>De fire sidste (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s)
     * er udfaldsmaalingen (#101): raadet vi selv gav, haeftet paa den senere
     * afslutning saa SERVEREN kan sammenholde sin egen maalte varighed med hvad
     * vi lovede. Alt er tal og en beslutning vi selv traf - ingen ny PII.
     */
    static final Set<String> TILLADTE_FELTER = Set.of(
            "provider", "model", "mode", "endpoint", "requests",
            "input_tokens", "output_tokens", "started_at", "ended_at",
            "status", "ttfb_ms", "source",
            "acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s");

    /**
     * Oversaet et max_wait til sekunder, eller null hvis vi ikke kan tyde det.
     *
     * <p>Kalderen skriver typisk "15m", "1h", "30s" eller "2d" - samme sprog som
     * /v1/should-i-batch selv tager imod. Et blankt tal laeses som sekunder. Kan
     * vi ikke tyde det, sender vi hellere null end et gaet (regel #30).
     */
    static Double sekunder(String maxWait) {
        if (maxWait == null) {
            return null;
        }
        String s = maxWait.trim().toLowerCase();
        if (s.isEmpty()) {
            return null;
        }
        char enhed = s.charAt(s.length() - 1);
        double mult;
        String tal;
        switch (enhed) {
            case 's' -> { mult = 1; tal = s.substring(0, s.length() - 1); }
            case 'm' -> { mult = 60; tal = s.substring(0, s.length() - 1); }
            case 'h' -> { mult = 3600; tal = s.substring(0, s.length() - 1); }
            case 'd' -> { mult = 86400; tal = s.substring(0, s.length() - 1); }
            default -> { mult = 1; tal = s; }
        }
        try {
            return Double.parseDouble(tal.trim()) * mult;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * De felter fra et gemt raad der maa haeftes paa en afslutning (#101).
     *
     * <p>Kun ikke-null vaerdier kommer med: mangler en percentil eller en frist,
     * UDELADES feltet helt - vi opfinder ikke et nul (regel #30). Uden raad
     * overhovedet er resultatet en tom map, saa ingenting haeftes paa.
     */
    static Map<String, Object> udfaldsfelter(Raad raad) {
        Map<String, Object> ud = new LinkedHashMap<>();
        if (raad == null) {
            return ud;
        }
        ud.put("acted_verdict", raad.actedVerdict());
        if (raad.deadlineS() != null) {
            ud.put("deadline_s", raad.deadlineS());
        }
        if (raad.quotedP50S() != null) {
            ud.put("quoted_p50_s", raad.quotedP50S());
        }
        if (raad.quotedP90S() != null) {
            ud.put("quoted_p90_s", raad.quotedP90S());
        }
        return ud;
    }

    /**
     * Fjern alt der ikke staar paa tilladelseslisten.
     *
     * <p>Sidste stop foer netvaerket. Selv om ingen offentlig metode tager imod
     * fritekst, skal DENNE funktion vaere det sted man kan pege paa naar nogen
     * spoerger "hvordan ved I at en prompt ikke kan slippe ud". Raekkefoelgen
     * bevares (LinkedHashMap), saa en null aldrig forsvinder undervejs.
     */
    static Map<String, Object> rens(Map<String, Object> krop) {
        Map<String, Object> ud = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : krop.entrySet()) {
            if (TILLADTE_FELTER.contains(e.getKey())) {
                ud.put(e.getKey(), e.getValue());
            }
        }
        return ud;
    }

    private static final DateTimeFormatter ISO =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss'Z'").withZone(ZoneOffset.UTC);

    /**
     * ISO-8601 UTC, sekundoploesning med et efterstillet Z - som de andre
     * klienter. {@code ts} er sekunder siden epoch.
     */
    static String iso(double ts) {
        return ISO.format(Instant.ofEpochSecond((long) ts));
    }

    static String standardUrl() {
        String v = System.getenv("BATCHWATCH_URL");
        return (v == null || v.isEmpty()) ? "https://batchwatch.dev" : v;
    }

    static double standardTimeout() {
        String v = System.getenv("BATCHWATCH_TIMEOUT");
        if (v == null || v.isEmpty()) {
            return 2.0;
        }
        try {
            return Double.parseDouble(v);
        } catch (NumberFormatException e) {
            return 2.0;
        }
    }

    /**
     * Sentinel til spool-argumentet, saa vi kan skelne "spool ikke oplyst"
     * (brug default) fra "spool: null" (slaa fra). Java kan ikke bruge et
     * objekt som default-argument paa samme maade som Ruby's UNSET, men en
     * dedikeret konstruktoer-overload klarer det - se {@link Client}. Denne
     * streng er blot dokumentation af det default der bruges.
     */
    static String standardSpool() {
        String v = System.getenv("BATCHWATCH_SPOOL");
        if (v != null) {
            // Tom streng slaar spoolen fra.
            return v.isEmpty() ? null : v;
        }
        String tmp = System.getProperty("java.io.tmpdir");
        if (tmp == null || tmp.isEmpty()) {
            tmp = "/tmp";
        }
        // Fjern en efterstillet separator, saa vi ikke faar en dobbelt.
        if (tmp.endsWith("/") || tmp.endsWith("\\")) {
            tmp = tmp.substring(0, tmp.length() - 1);
        }
        return tmp + java.io.File.separator + "batchwatch-spool.jsonl";
    }
}
