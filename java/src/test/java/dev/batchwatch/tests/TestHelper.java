package dev.batchwatch.tests;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

import dev.batchwatch.Json;

/**
 * Faelles testudstyr.
 *
 * <p>Testene koerer mod en RIGTIG HTTP-server paa loopback, ikke mod en
 * stubbet HttpClient. Vi tester at klienten opfoerer sig ordentligt paa
 * netvaerket - saa skal netvaerket ogsaa vaere med.
 *
 * <p>Alle servere binder til port 0. Portnumre er delt med alt andet paa
 * maskinen, og en fast port ville goere testen flaky af grunde der intet har
 * med batchwatch at goere.
 *
 * <p>Vi bruger {@code com.sun.net.httpserver.HttpServer}, som er indbygget i
 * JDK'en, saa suiten ikke afhaenger af noget uden for standardbiblioteket -
 * praecis som klienten selv.
 */
public final class TestHelper {

    private TestHelper() {
    }

    /** Eet optaget request. */
    public static final class Kald {
        public final String method;
        public final String path;
        public final Map<String, String> headers;
        public final Object body; // Map, List eller null
        public final String raw;

        Kald(String method, String path, Map<String, String> headers, Object body, String raw) {
            this.method = method;
            this.path = path;
            this.headers = headers;
            this.body = body;
            this.raw = raw;
        }
    }

    /**
     * En batchwatch-server der optager alt hvad den faar.
     */
    public static final class FakeServer implements AutoCloseable {
        private final HttpServer srv;
        public final int port;
        public final String url;

        private final CopyOnWriteArrayList<Kald> kald = new CopyOnWriteArrayList<>();
        private final Map<String, Object> svar = new LinkedHashMap<>();
        private final Map<String, Integer> status = new LinkedHashMap<>();

        public FakeServer() {
            try {
                srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            this.port = srv.getAddress().getPort();
            this.url = "http://127.0.0.1:" + port;
            srv.createContext("/", this::haandter);
            // En lille traadpulje, saa flere samtidige afsendelser kan optages.
            srv.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(4));
            srv.start();
        }

        /** Saet et fast svar for et sti-praefiks. */
        public FakeServer svar(String praefiks, Object krop) {
            svar.put(praefiks, krop);
            return this;
        }

        /** Saet en statuskode for et sti-praefiks. */
        public FakeServer status(String praefiks, int kode) {
            status.put(praefiks, kode);
            return this;
        }

        private void haandter(HttpExchange ex) throws IOException {
            String metode = ex.getRequestMethod();
            String sti = ex.getRequestURI().toString();

            Map<String, String> headers = new HashMap<>();
            ex.getRequestHeaders().forEach((k, v) -> {
                if (!v.isEmpty()) {
                    headers.put(k.toLowerCase(), v.get(0));
                }
            });

            byte[] raaBytes;
            try (InputStream is = ex.getRequestBody()) {
                raaBytes = is.readAllBytes();
            }
            String raa = new String(raaBytes, StandardCharsets.UTF_8);
            Object krop = null;
            if (!raa.strip().isEmpty()) {
                try {
                    krop = Json.read(raa);
                } catch (RuntimeException e) {
                    krop = null;
                }
            }
            kald.add(new Kald(metode, sti, headers, krop, raa));

            String stiRen = sti.contains("?") ? sti.substring(0, sti.indexOf('?')) : sti;
            Object[] svarUd = svarFor(stiRen, metode, krop);
            Object kropUd = svarUd[0];
            int kode = (Integer) svarUd[1];

            byte[] data = Json.write(kropUd).getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("content-type", "application/json");
            ex.sendResponseHeaders(kode, data.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(data);
            }
        }

        private Object[] svarFor(String sti, String metode, Object krop) {
            for (Map.Entry<String, Object> e : svar.entrySet()) {
                if (sti.startsWith(e.getKey())) {
                    return new Object[] {e.getValue(), status.getOrDefault(e.getKey(), 200)};
                }
            }
            if (sti.startsWith("/v1/calls/complete")) {
                int n = (krop instanceof List<?> l) ? l.size() : 0;
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("accepted", n);
                r.put("rejected", 0);
                r.put("ids", new ArrayList<>());
                r.put("errors", new ArrayList<>());
                return new Object[] {r, 201};
            }
            if (sti.equals("/v1/calls") && "POST".equals(metode)) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", "c_test0000000000000001");
                r.put("recorded_at", 0);
                return new Object[] {r, 201};
            }
            if (sti.startsWith("/v1/calls/")) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", sti.substring(sti.lastIndexOf('/') + 1));
                r.put("duration_s", 1);
                r.put("status", "completed");
                return new Object[] {r, 200};
            }
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("verdict", "run_batch");
            return new Object[] {r, 200};
        }

        /** Alle optagne kald (i modtaget raekkefoelge). */
        public List<Kald> kald() {
            return new ArrayList<>(kald);
        }

        /**
         * Alle kald hvis sti starter med praefiks (og matcher metode, hvis
         * givet).
         */
        public List<Kald> kaldTil(String praefiks, String metode) {
            return kald.stream()
                    .filter(k -> k.path.startsWith(praefiks) && (metode == null || k.method.equals(metode)))
                    .collect(Collectors.toList());
        }

        public List<Kald> kaldTil(String praefiks) {
            return kaldTil(praefiks, null);
        }

        /**
         * Alt: stier, headere og kroppe, som een streng. Til en grov
         * "laek secreten"-scan.
         */
        public String altViModtog() {
            List<String> dele = new ArrayList<>();
            for (Kald k : kald) {
                dele.add(k.path);
                dele.add(Json.write(new LinkedHashMap<>(k.headers)));
                dele.add(k.raw);
            }
            return String.join("\n", dele);
        }

        @Override
        public void close() {
            srv.stop(0);
        }
    }

    /**
     * Lytter, men svarer aldrig. Til at bevise at timeouten holder.
     *
     * <p>En lukket port giver "connection refused" med det samme og tester
     * dermed ikke timeouten - kun fejlhaandteringen. Her accepterer vi aldrig
     * forbindelsen, saa klienten sidder og venter indtil den selv giver op.
     */
    public static final class BlackHole implements AutoCloseable {
        private final ServerSocket srv;
        public final int port;
        public final String url;

        public BlackHole() {
            try {
                // backlog=1: vi accepterer aldrig, saa efterfoelgende opkoblinger
                // haenger i OS-koeen praecis som en overbelastet server.
                srv = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            this.port = srv.getLocalPort();
            this.url = "http://127.0.0.1:" + port;
            // Vi accepterer aldrig; forbindelser bliver liggende i OS-koeen.
        }

        @Override
        public void close() {
            try {
                srv.close();
            } catch (IOException ignored) {
                // ligegyldigt
            }
        }
    }

    /** En port ingen lytter paa. Giver oejeblikkelig connection refused. */
    public static String lukketPort() {
        try {
            ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"));
            int port = s.getLocalPort();
            s.close();
            return "http://127.0.0.1:" + port;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** En midlertidig mappe pr. testkoersel, oprydningen sker af sig selv. */
    public interface MedTmp {
        void kald(Path dir) throws Exception;
    }

    public static void medTmp(MedTmp blok) throws Exception {
        Path dir = Files.createTempDirectory("bw-test");
        try {
            blok.kald(dir);
        } finally {
            if (Files.exists(dir)) {
                try (var walk = Files.walk(dir)) {
                    walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException ignored) {
                            // bedste forsoeg
                        }
                    });
                }
            }
        }
    }

    /** Laes alle ikke-tomme linjer i en spoolfil som JSON-objekter. */
    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> linjer(Path sti) throws IOException {
        List<Map<String, Object>> ud = new ArrayList<>();
        if (!Files.exists(sti)) {
            return ud;
        }
        for (String linje : Files.readAllLines(sti, StandardCharsets.UTF_8)) {
            if (linje.strip().isEmpty()) {
                continue;
            }
            ud.add((Map<String, Object>) Json.read(linje));
        }
        return ud;
    }
}
