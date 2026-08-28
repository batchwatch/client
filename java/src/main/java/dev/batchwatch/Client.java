package dev.batchwatch;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * batchwatch client.
 *
 * <p>To regler former denne klasse.
 *
 * <p><b>Den fejler aldrig opad.</b> Er batchwatch nede, langsom eller i
 * stykker, maa kalderens batch-job ikke maerke det. Hvert netvaerkskald sker
 * paa en daemon-traad med en kort timeout paa baade opkobling og laesning, og
 * hver fejl bliver slugt og sendt til den valgfri debug-logger. Den eneste
 * undtagelse der nogensinde forlader dette modul er kalderens egen.
 *
 * <p><b>Den sender aldrig indhold.</b> Prompts, svar, systemprompter,
 * tool-kald, filnavne - intet af det. Kroppen bygges fra en fast
 * tilladelsesliste af felter: provider, model, mode, endpoint, request-antal,
 * tokental og tidsstempler. Der er intet felt at putte tekst i, per
 * konstruktion.
 *
 * <pre>{@code
 * import dev.batchwatch.Client;
 *
 * Client bw = new Client("tk_...");            // token er valgfri
 *
 * // 1) foer du sender: hoerer det her til i koeen?
 * if (bw.shouldBatch("gpt-5.6-sol", "15m")) {
 *     // job = client.batches.create(...);
 * } else {
 *     // answer = client.chat.completions.create(...);
 * }
 *
 * // 2) maal det
 * Tracking t = bw.track("gpt-5.6-sol", 9720);
 * // ...
 * t.done(4519);
 * }</pre>
 */
public final class Client {

    /**
     * De tolv feltnavne der maa forlade maskinen (samme liste som alle de
     * andre klienter). Offentlig, saa en test - eller en nysgerrig bruger - kan
     * pege paa den praecise spaerre.
     */
    public static final Set<String> TILLADTE_FELTER = Fields.TILLADTE_FELTER;

    public static final String VERSION = Fields.VERSION;

    /**
     * Fjern alt der ikke staar paa tilladelseslisten. Sidste stop foer
     * netvaerket - det sted man peger paa naar nogen spoerger "hvordan ved I at
     * en prompt ikke kan slippe ud".
     */
    public static Map<String, Object> rens(Map<String, Object> krop) {
        return Fields.rens(krop);
    }

    private final String token;
    private final String base;
    private final double timeout;
    private final boolean enabled;
    private final Consumer<String> logger;
    private final Spool spool;

    // Baggrundstraadene ryddes op efterhaanden. CopyOnWriteArrayList taaler at
    // en traad fjerner sig selv mens flush() itererer.
    private final CopyOnWriteArrayList<Thread> traade = new CopyOnWriteArrayList<>();

    private volatile double spoolSidst = 0.0;
    private final Object spoolLaas = new Object();

    // Sidste raad pr. model (#101). Naar shouldBatch svarer, gemmer vi her hvad
    // vi anbefalede + de citerede percentiler, saa den NAESTE afslutning for
    // samme model kan haefte dem paa. Korrelationen er en dokumenteret
    // tilnaermelse: seneste-raad-pr-model, ikke pr-job.
    private final java.util.concurrent.ConcurrentHashMap<String, Raad> raadCache =
            new java.util.concurrent.ConcurrentHashMap<>();

    // java.net.http.HttpClient er traadssikker og deles paa tvaers af kald.
    // connectTimeout daekker opkoblingen; HttpRequest.timeout daekker hele
    // udvekslingen (inkl. laesning). Sammen holder de en black-hole-server der
    // aldrig svarer, fra at holde os fanget laengere end fristen.
    private final HttpClient http;

    // ---------------------------------------------------------- konstruktoerer

    /** Anonym klient med alle defaults ($BATCHWATCH_TOKEN hvis sat). */
    public Client() {
        this(new Options());
    }

    /** Klient med en token; alt andet default. */
    public Client(String token) {
        this(new Options().token(token));
    }

    /**
     * Fuld opsaetning via {@link Options}. Java har ingen navngivne argumenter,
     * saa en lille options-builder giver den samme laesbarhed som Python's
     * keyword-argumenter uden et halvt dusin konstruktoer-overloads.
     */
    public Client(Options o) {
        String t = (o.token != null) ? o.token : System.getenv("BATCHWATCH_TOKEN");
        this.token = (t == null || t.isEmpty()) ? null : t;
        String b = (o.baseUrl != null) ? o.baseUrl : Fields.standardUrl();
        this.base = b.replaceAll("/+$", "");
        this.timeout = (o.timeout != null) ? o.timeout : Fields.standardTimeout();
        this.enabled = o.enabled;
        this.logger = o.logger;

        // Sti: udeladt => default; eksplicit null => spooling fra; ellers den
        // oplyste sti.
        String sti = o.spoolSat ? o.spool : Fields.standardSpool();
        // Uden noegle kan /v1/calls/complete ikke tage imod, saa en spoolfil
        // ville aldrig kunne sendes. Saa lader vi vaere med at skrive den.
        this.spool = (sti != null && this.token != null)
                ? new Spool(sti, Fields.MAX_BYTES, this.logger)
                : null;
        if (sti != null && this.token == null) {
            debug("batchwatch: ingen token - spool slaaet fra "
                    + "(/v1/calls/complete kraever en noegle)");
        }

        this.http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis((long) (this.timeout * 1000)))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    /**
     * Navngivne argumenter til konstruktoeren. Fluent - kaed dem sammen.
     * {@code spool(...)} skelner "udeladt" (default-sti) fra "null" (fra).
     */
    public static final class Options {
        private String token;
        private String baseUrl;
        private Double timeout;
        private boolean enabled = true;
        private Consumer<String> logger;
        private String spool;
        private boolean spoolSat = false;

        public Options token(String v) {
            this.token = v;
            return this;
        }

        public Options baseUrl(String v) {
            this.baseUrl = v;
            return this;
        }

        public Options timeout(double v) {
            this.timeout = v;
            return this;
        }

        public Options enabled(boolean v) {
            this.enabled = v;
            return this;
        }

        public Options logger(Consumer<String> v) {
            this.logger = v;
            return this;
        }

        /** Sti til spoolfilen, eller {@code null} for at slaa spooling fra. */
        public Options spool(String v) {
            this.spool = v;
            this.spoolSat = true;
            return this;
        }
    }

    // -------------------------------------------------------------- accessorer

    public String token() {
        return token;
    }

    public boolean enabled() {
        return enabled;
    }

    public double timeout() {
        return timeout;
    }

    /**
     * Spool-objektet, eller {@code null} naar spooling er inaktivt (ingen
     * token, eller stien slaaet fra). Mirror af Ruby's {@code attr_reader
     * :spool} og PHP's {@code spool()}.
     */
    public Spool spool() {
        return spool;
    }

    /** Om spooling er aktivt (token til stede og en sti valgt). */
    public boolean spoolAktiv() {
        return spool != null;
    }

    // ---------------------------------------------------------------- kerne

    /**
     * Eet HTTP-kald. Kaster ved fejl - kun offentlige metoder sluger.
     *
     * @return svarets JSON som en Map, eller null ved tom krop.
     */
    Map<String, Object> kald(String sti, String metode, Object krop, Double timeout) {
        double frist = (timeout != null) ? timeout : this.timeout;
        HttpRequest.BodyPublisher body;
        String data = null;
        if (krop != null) {
            data = Json.write(krop);
            body = HttpRequest.BodyPublishers.ofString(data, StandardCharsets.UTF_8);
        } else {
            body = HttpRequest.BodyPublishers.noBody();
        }

        HttpRequest.Builder rb = HttpRequest.newBuilder()
                .uri(URI.create(base + sti))
                // HttpRequest.timeout daekker hele udvekslingen; sammen med
                // HttpClient.connectTimeout kan en server der accepterer men
                // aldrig svarer ikke holde os fanget laengere end fristen.
                .timeout(Duration.ofMillis((long) (frist * 1000)))
                .header("user-agent", "batchwatch-java/" + Fields.VERSION)
                .method(metode, body);
        if (data != null) {
            rb.header("content-type", "application/json");
        }
        if (token != null) {
            rb.header("authorization", "Bearer " + token);
        }

        try {
            HttpResponse<String> res = http.send(rb.build(),
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            int kode = res.statusCode();
            String raa = (res.body() != null) ? res.body() : "";
            if (kode < 200 || kode >= 300) {
                throw new HttpError(kode, raa);
            }
            return raa.strip().isEmpty() ? null : Json.readObject(raa);
        } catch (HttpError e) {
            throw e;
        } catch (Exception e) {
            // Interrupt, timeout, connection refused, TLS-fejl osv. - alt bliver
            // en RuntimeException som de offentlige metoder sluger.
            throw new RuntimeException("batchwatch netvaerksfejl: " + e, e);
        }
    }

    /**
     * Koer paa en daemon-traad. Fejl bliver slugt - dette maa aldrig tage
     * kalderens eget kald ned med sig.
     */
    Thread iBaggrunden(Runnable fn) {
        if (!enabled) {
            return null;
        }
        Thread t = new Thread(() -> {
            try {
                fn.run();
            } catch (HttpError e) {
                debug("batchwatch " + e.status() + ": " + e.body());
            } catch (Exception e) {
                debug("batchwatch utilgaengelig: " + e);
            }
        });
        t.setDaemon(true);
        t.setName("batchwatch-afsendelse");
        t.start();
        // Ryd op i traade der er faerdige, saa listen ikke vokser uden ende i
        // en langtidskoerende proces.
        traade.removeIf(x -> !x.isAlive());
        traade.add(t);
        return t;
    }

    /**
     * Vent paa udestaaende afsendelser. Kald det foer processen slutter.
     * Returnerer true hvis alt naaede at blive faerdigt indenfor fristen.
     */
    public boolean flush(double timeout) {
        long frist = System.nanoTime() + (long) (timeout * 1_000_000_000L);
        for (Thread t : new ArrayList<>(traade)) {
            long restNs = frist - System.nanoTime();
            if (restNs < 0) {
                restNs = 0;
            }
            try {
                t.join(restNs / 1_000_000L, (int) (restNs % 1_000_000L));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        traade.removeIf(x -> !x.isAlive());
        return traade.isEmpty();
    }

    /** Bekvem overload med den samme 5-sekunders frist som de andre klienter. */
    public boolean flush() {
        return flush(5.0);
    }

    // ---------------------------------------------------------- beslutning

    /**
     * Hvad koeen laver lige nu, eller null hvis vi ikke kan sige det.
     */
    public Map<String, Object> waitNow(String model, String provider, String mode) {
        try {
            String q = "provider=" + enc(provider) + "&model=" + enc(model) + "&mode=" + enc(mode);
            Map<String, Object> r = kald("/v1/wait?" + q, "GET", null, null);
            if (r == null || "insufficient_data".equals(r.get("verdict"))) {
                return null;
            }
            return r;
        } catch (Exception e) {
            debug("batchwatch wait fejlede: " + e);
            return null;
        }
    }

    /** waitNow med default provider "openai" og mode "batch". */
    public Map<String, Object> waitNow(String model) {
        return waitNow(model, "openai", "batch");
    }

    /**
     * Hele dommen. Returnerer null hvis vi ikke kan svare.
     *
     * <p>output_tokens er som regel UKENDT paa dette tidspunkt - modellen
     * bestemmer dem. Defaulten er derfor null, ikke nul. At sende nul ville faa
     * serveren til at regne besparelsen paa nul output, og output koster fem
     * til seks gange saa meget som input: svaret ville vaere systematisk for
     * lavt, uden at nogen kan se det. Kender du et loft, saa send maxTokens.
     */
    public Map<String, Object> advice(String model, String maxWait, String provider,
            Integer inputTokens, Integer outputTokens, Integer maxTokens, String risk) {
        StringBuilder q = new StringBuilder();
        q.append("provider=").append(enc(provider));
        q.append("&model=").append(enc(model));
        q.append("&risk=").append(enc(risk));
        if (inputTokens != null) {
            q.append("&input_tokens=").append(inputTokens.intValue());
        }
        if (outputTokens != null) {
            q.append("&output_tokens=").append(outputTokens.intValue());
        }
        if (maxTokens != null) {
            q.append("&max_tokens=").append(maxTokens.intValue());
        }
        if (maxWait != null) {
            q.append("&max_wait=").append(enc(maxWait));
        }
        try {
            return kald("/v1/should-i-batch?" + q, "GET", null, null);
        } catch (Exception e) {
            debug("batchwatch advice fejlede: " + e);
            return null;
        }
    }

    /** advice med kun model og et valgfrit maxWait; resten default. */
    public Map<String, Object> advice(String model, String maxWait) {
        return advice(model, maxWait, "openai", null, null, null, "p90");
    }

    public Map<String, Object> advice(String model) {
        return advice(model, null, "openai", null, null, null, "p90");
    }

    /**
     * true/false. Ved enhver tvivl faar du din default tilbage.
     *
     * <p>Vi gaetter aldrig paa kalderens vegne: kan vi ikke svare, faar
     * kalderen sin egen forudbestemte vaerdi. Defaulten er false - "koer det
     * synkront" - som er den sikre maade at tage fejl paa, for et synkront kald
     * koster bare mere, mens en uventet otte-timers koe kan tage et produkt
     * ned.
     */
    public boolean shouldBatch(String model, String maxWait, boolean deflt, String provider,
            Integer inputTokens, Integer outputTokens, Integer maxTokens, String risk) {
        Map<String, Object> r = advice(model, maxWait,
                provider != null ? provider : "openai",
                inputTokens, outputTokens, maxTokens,
                risk != null ? risk : "p90");
        if (r == null) {
            return deflt;
        }
        Object v = r.get("verdict");
        boolean svar;
        if ("run_batch".equals(v)) {
            svar = true;
        } else if ("run_sync".equals(v) || "batch_at".equals(v)) {
            svar = false;
        } else {
            svar = deflt;
        }
        huskRaad(model, svar, maxWait, r);
        return svar;
    }

    /**
     * Gem det raad vi lige gav for DENNE model (#101). Kun tal og vores egen
     * beslutning ender her - intet brugerdata. De citerede percentiler tages
     * fra serverens svar; mangler et af dem, gemmer vi null og haefter det
     * simpelthen ikke paa (regel #30: intet opfundet 0).
     */
    private void huskRaad(String model, boolean actedVerdict, String maxWait, Map<String, Object> svar) {
        raadCache.put(model, new Raad(
                actedVerdict,
                Fields.sekunder(maxWait),
                talEllerNull(svar.get("p50_s")),
                talEllerNull(svar.get("p90_s"))));
    }

    private static Double talEllerNull(Object v) {
        return (v instanceof Number n) ? n.doubleValue() : null;
    }

    /**
     * Det seneste raad for en model, eller null. Tilnaermelsen er
     * seneste-raad-pr-model: det nyeste shouldBatch haefter paa den naeste
     * afslutning af samme model.
     */
    Raad hentRaad(String model) {
        return raadCache.get(model);
    }

    /** shouldBatch med default=false (koer synkront ved tvivl). */
    public boolean shouldBatch(String model, String maxWait) {
        return shouldBatch(model, maxWait, false, "openai", null, null, null, "p90");
    }

    /** shouldBatch med en eksplicit default. */
    public boolean shouldBatch(String model, String maxWait, boolean deflt) {
        return shouldBatch(model, maxWait, deflt, "openai", null, null, null, "p90");
    }

    public boolean shouldBatch(String model) {
        return shouldBatch(model, null, false, "openai", null, null, null, "p90");
    }

    // ------------------------------------------------------------- maaling

    /**
     * Maal eet kald. Afsendelsen sker i baggrunden.
     *
     * <p>Ingen undtagelse fra batchwatch naar nogensinde kalderen. Kald
     * {@code done()} paa den returnerede {@link Tracking} naar kaldet er
     * faerdigt. For et try-with-blok-idiom, se {@link #track(String, Integer,
     * java.util.function.Consumer)}.
     */
    public Tracking track(String model, String provider, String mode, int requests,
            Integer inputTokens, String endpoint) {
        Tracking t = new Tracking(this, provider, model, mode, requests, inputTokens, endpoint);
        t.start();
        return t;
    }

    /** track med defaults provider "openai", mode "batch", requests 1. */
    public Tracking track(String model, Integer inputTokens) {
        return track(model, "openai", "batch", 1, inputTokens, null);
    }

    public Tracking track(String model) {
        return track(model, "openai", "batch", 1, null, null);
    }

    /**
     * Maal eet kald med en callback. Fungerer som Python-kontekstmanageren:
     * lukker maalingen for dig, ogsaa paa fejl-stien. En undtagelse fra din
     * egen blok optages som "failed" og kastes videre uroert - vi sluger vores
     * egne fejl, aldrig kalderens.
     */
    public Tracking track(String model, Integer inputTokens, Consumer<Tracking> blok) {
        Tracking t = track(model, inputTokens);
        try {
            blok.accept(t);
        } catch (RuntimeException | Error e) {
            t.done(null, "failed", null);
            throw e;
        }
        if (!t.afsluttet()) {
            t.done();
        }
        return t;
    }

    // --------------------------------------------------------------- spool

    /**
     * Send alt der venter paa disken. Returnerer antallet accepteret.
     *
     * <p>Synkron og sikker at kalde fra en shutdown-hook. Kaster aldrig. Poster
     * serveren afviser som ugyldige droppes - de bliver aldrig gyldige - og
     * antallet logges.
     */
    public int flushSpool(Double timeout) {
        if (spool == null || !enabled) {
            return 0;
        }
        List<Map<String, Object>> poster = spool.take();
        if (poster.isEmpty()) {
            return 0;
        }
        int sendt = 0;
        List<Map<String, Object>> rest = new ArrayList<>(poster);
        while (!rest.isEmpty()) {
            int n = Math.min(Fields.MAX_BATCH, rest.size());
            List<Map<String, Object>> gruppe = new ArrayList<>(rest.subList(0, n));
            List<Map<String, Object>> videre = new ArrayList<>(rest.subList(n, rest.size()));
            Map<String, Object> r;
            try {
                double t = (timeout != null) ? timeout : Math.max(this.timeout, 10.0);
                r = kald("/v1/calls/complete", "POST", gruppe, t);
            } catch (Exception e) {
                debug("batchwatch: spool kunne ikke sendes: " + e);
                // Gruppen der fejlede bliver liggende sammen med resten.
                List<Map<String, Object>> tilbage = new ArrayList<>(gruppe);
                tilbage.addAll(videre);
                spool.keep(tilbage);
                return sendt;
            }
            sendt += tal(r, "accepted");
            int afvist = tal(r, "rejected");
            if (afvist > 0) {
                debug("batchwatch: " + afvist + " spoolede maalinger blev afvist og er droppet");
            }
            rest = videre;
        }
        spool.keep(new ArrayList<>());
        debug("batchwatch: " + sendt + " spoolede maalinger sendt");
        return sendt;
    }

    /** flushSpool uden en eksplicit timeout. */
    public int flushSpool() {
        return flushSpool(null);
    }

    /**
     * Kaldes fra baggrundstraaden EFTER et vellykket kald - saa ved vi at
     * netvaerket er oppe lige nu, og vi undgaar at hamre paa en server der
     * alligevel ikke svarer.
     */
    void maaskeToemSpool() {
        if (spool == null) {
            return;
        }
        double nu = monotonic();
        synchronized (spoolLaas) {
            if (nu - spoolSidst < Fields.SPOOL_INTERVAL_S) {
                return;
            }
            spoolSidst = nu;
        }
        try {
            flushSpool();
        } catch (Exception e) {
            debug("batchwatch: spooltoemning fejlede: " + e);
        }
    }

    /** Gem en FAERDIG maaling der ikke kunne afleveres. */
    void spoolMaaling(Map<String, Object> krop) {
        if (spool != null) {
            spool.append(krop);
        } else {
            debug("batchwatch: maalingen gik tabt (ingen spool)");
        }
    }

    // ----------------------------------------------------------------- privat

    private static int tal(Map<String, Object> r, String noegle) {
        if (r == null) {
            return 0;
        }
        Object v = r.get(noegle);
        if (v instanceof Number n) {
            return n.intValue();
        }
        return 0;
    }

    private static String enc(String v) {
        return URLEncoder.encode(v, StandardCharsets.UTF_8);
    }

    private static double monotonic() {
        return System.nanoTime() / 1_000_000_000.0;
    }

    void debug(String besked) {
        if (logger != null) {
            logger.accept(besked);
        }
    }

    // ------------------------------------------------------------ delt genvej

    private static volatile Client standard;

    /**
     * Genvej der bruger en delt standard-klient, til at komme hurtigt i gang.
     *
     * <p>Kaldes {@code trackDefault} og ikke {@code track}: Java tillader ikke
     * en statisk og en instans-metode med samme signatur i samme klasse, saa
     * modul-genvejen (Python's/Ruby's fri {@code track}) faar sit eget navn.
     */
    public static Tracking trackDefault(String model, Integer inputTokens) {
        if (standard == null) {
            synchronized (Client.class) {
                if (standard == null) {
                    standard = new Client();
                }
            }
        }
        return standard.track(model, inputTokens);
    }
}
