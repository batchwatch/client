package dev.batchwatch;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Haandtag for een maaling i luften. Returneres af {@link Client#track}.
 *
 * <p>Start-kaldet ({@code POST /v1/calls}) og afslutningen ({@code PATCH
 * /v1/calls/{id}} eller {@code POST /v1/calls/complete}) sker begge paa
 * daemon-traade. Afslutningen venter kort paa at start-kaldets id lander -
 * kun baggrundstraaden venter, kalderen er for laengst videre.
 */
public final class Tracking {

    private final Client bw;
    private final Map<String, Object> krop;
    private volatile Integer inputTokens;
    private volatile String id;
    private final double t0;
    private boolean afsluttet = false;

    // Beskytter afsluttet-flaget og id-signalet.
    private final ReentrantLock laas = new ReentrantLock();
    private final Condition idKlarCond = laas.newCondition();
    private boolean idKlar = false;

    Tracking(Client bw, String provider, String model, String mode, int requests,
            Integer inputTokens, String endpoint) {
        this.bw = bw;
        // LinkedHashMap: feltrraekkefoelgen bevares, og null-vaerdier (endpoint)
        // forsvinder ikke undervejs.
        this.krop = new LinkedHashMap<>();
        this.krop.put("provider", provider);
        this.krop.put("model", model);
        this.krop.put("mode", mode);
        this.krop.put("requests", requests);
        this.krop.put("endpoint", endpoint);
        this.inputTokens = inputTokens;
        this.t0 = System.currentTimeMillis() / 1000.0;
    }

    public String id() {
        return id;
    }

    public boolean afsluttet() {
        laas.lock();
        try {
            return afsluttet;
        } finally {
            laas.unlock();
        }
    }

    void start() {
        Map<String, Object> k = new LinkedHashMap<>(krop);
        k.put("input_tokens", inputTokens);
        k.put("started_at", Fields.iso(t0));

        bw.iBaggrunden(() -> {
            try {
                Map<String, Object> r = bw.kald("/v1/calls", "POST", Fields.rens(k), null);
                laas.lock();
                try {
                    id = (r != null && r.get("id") != null) ? String.valueOf(r.get("id")) : null;
                    idKlar = true;
                    idKlarCond.signalAll();
                } finally {
                    laas.unlock();
                }
                if (r != null && r.get("warning") != null) {
                    // Serverens advarsel er interessant, men maa aldrig kaste.
                    bw.debug("batchwatch: " + r.get("warning"));
                }
                if (r != null) {
                    bw.maaskeToemSpool();
                }
            } catch (RuntimeException e) {
                // Selv naar start-kaldet fejler, skal en ventende afslutning
                // frigives - ellers venter den unoedigt hele ID_VENT_S.
                laas.lock();
                try {
                    idKlar = true;
                    idKlarCond.signalAll();
                } finally {
                    laas.unlock();
                }
                throw e;
            }
        });
    }

    /**
     * Opdater tokentallet naar det foerst kendes efter afsendelsen.
     */
    public void started(Integer inputTokens) {
        if (inputTokens != null) {
            this.inputTokens = inputTokens;
        }
    }

    /**
     * Luk maalingen.
     *
     * <p>output_tokens forbliver null naar du ikke kender dem. Den defaultes
     * aldrig til nul: nul er en maaling, fravaer er ikke, og serveren
     * prissaetter dem forskelligt med vilje.
     */
    public void done(Integer outputTokens, String status, Integer ttfbMs) {
        laas.lock();
        try {
            if (afsluttet) {
                return;
            }
            afsluttet = true;
        } finally {
            laas.unlock();
        }
        double slut = System.currentTimeMillis() / 1000.0;

        // Udfaldsmaalingen (#101): det seneste raad for DENNE model, haeftet paa
        // afslutningen. Intet raad -> tom map -> felterne udelades helt.
        Map<String, Object> raad = Fields.udfaldsfelter(
                bw.hentRaad(String.valueOf(krop.get("model"))));

        bw.iBaggrunden(() -> {
            // Vent kort paa at id'et lander fra start-kaldet.
            ventPaaId();
            String id2;
            laas.lock();
            try {
                id2 = id;
            } finally {
                laas.unlock();
            }

            Map<String, Object> fuld = new LinkedHashMap<>(krop);
            fuld.put("input_tokens", inputTokens);
            fuld.put("output_tokens", outputTokens);
            fuld.put("status", status);
            fuld.put("started_at", Fields.iso(t0));
            fuld.put("ended_at", Fields.iso(slut));
            if (ttfbMs != null) {
                fuld.put("ttfb_ms", ttfbMs);
            }
            fuld.putAll(raad);

            if (id2 != null) {
                try {
                    Map<String, Object> patch = new LinkedHashMap<>();
                    patch.put("status", status);
                    patch.put("output_tokens", outputTokens);
                    patch.put("ttfb_ms", ttfbMs);
                    patch.put("ended_at", Fields.iso(slut));
                    patch.putAll(raad);
                    bw.kald("/v1/calls/" + id2, "PATCH", Fields.rens(patch), null);
                    return;
                } catch (RuntimeException e) {
                    // Serveren har allerede starten. En spoolet genindsendelse
                    // kan derfor give en dublet hvis PATCH'en naaede frem
                    // alligevel - valgt med vilje: en dublet kan ses i
                    // datasaettet, en tabt maaling kan ikke.
                    bw.debug("batchwatch: PATCH fejlede (" + e + ") - spooler");
                    bw.spoolMaaling(Fields.rens(fuld));
                    return;
                }
            }
            // Start-kaldet naaede aldrig frem. Send hele maalingen paa een gang
            // i stedet for at tabe den.
            try {
                bw.kald("/v1/calls/complete", "POST", Fields.rens(fuld), null);
            } catch (RuntimeException e) {
                bw.debug("batchwatch: complete fejlede (" + e + ") - spooler");
                bw.spoolMaaling(Fields.rens(fuld));
            }
        });
    }

    /** done med default status "completed" og kun output_tokens. */
    public void done(Integer outputTokens) {
        done(outputTokens, "completed", null);
    }

    /** done uden kendte output_tokens (forbliver null). */
    public void done() {
        done(null, "completed", null);
    }

    /**
     * Optag jobbet som ikke-faerdigt. En uafsluttet ventetid er ikke en
     * ventetid.
     */
    public void failed(String status) {
        done(null, status, null);
    }

    public void failed() {
        done(null, "failed", null);
    }

    private void ventPaaId() {
        long fristNs = System.nanoTime() + (long) (Fields.ID_VENT_S * 1_000_000_000L);
        laas.lock();
        try {
            while (!idKlar) {
                long restNs = fristNs - System.nanoTime();
                if (restNs <= 0) {
                    break;
                }
                try {
                    idKlarCond.awaitNanos(restNs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        } finally {
            laas.unlock();
        }
    }
}
