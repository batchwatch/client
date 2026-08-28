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
 * Shared test fixtures.
 *
 * <p>The tests run against a REAL HTTP server on loopback, not against a stubbed
 * HttpClient. We test that the client behaves properly on the network - so the
 * network has to be part of it.
 *
 * <p>All servers bind to port 0. Port numbers are shared with everything else
 * on the machine, and a fixed port would make the test flaky for reasons that
 * have nothing to do with batchwatch.
 *
 * <p>We use {@code com.sun.net.httpserver.HttpServer}, which is built into the
 * JDK, so the suite does not depend on anything outside the standard library -
 * exactly like the client itself.
 */
public final class TestHelper {

    private TestHelper() {
    }

    /** One recorded request. */
    public static final class Call {
        public final String method;
        public final String path;
        public final Map<String, String> headers;
        public final Object body; // Map, List or null
        public final String raw;

        Call(String method, String path, Map<String, String> headers, Object body, String raw) {
            this.method = method;
            this.path = path;
            this.headers = headers;
            this.body = body;
            this.raw = raw;
        }
    }

    /**
     * A batchwatch server that records everything it gets.
     */
    public static final class FakeServer implements AutoCloseable {
        private final HttpServer srv;
        public final int port;
        public final String url;

        private final CopyOnWriteArrayList<Call> calls = new CopyOnWriteArrayList<>();
        private final Map<String, Object> responses = new LinkedHashMap<>();
        private final Map<String, Integer> status = new LinkedHashMap<>();

        public FakeServer() {
            try {
                srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            this.port = srv.getAddress().getPort();
            this.url = "http://127.0.0.1:" + port;
            srv.createContext("/", this::handle);
            // A small thread pool, so several concurrent submissions can be
            // recorded.
            srv.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(4));
            srv.start();
        }

        /** Set a fixed response for a path prefix. */
        public FakeServer respond(String prefix, Object body) {
            responses.put(prefix, body);
            return this;
        }

        /** Set a status code for a path prefix. */
        public FakeServer status(String prefix, int code) {
            status.put(prefix, code);
            return this;
        }

        private void handle(HttpExchange ex) throws IOException {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().toString();

            Map<String, String> headers = new HashMap<>();
            ex.getRequestHeaders().forEach((k, v) -> {
                if (!v.isEmpty()) {
                    headers.put(k.toLowerCase(), v.get(0));
                }
            });

            byte[] rawBytes;
            try (InputStream is = ex.getRequestBody()) {
                rawBytes = is.readAllBytes();
            }
            String raw = new String(rawBytes, StandardCharsets.UTF_8);
            Object body = null;
            if (!raw.strip().isEmpty()) {
                try {
                    body = Json.read(raw);
                } catch (RuntimeException e) {
                    body = null;
                }
            }
            calls.add(new Call(method, path, headers, body, raw));

            String cleanPath = path.contains("?") ? path.substring(0, path.indexOf('?')) : path;
            Object[] out = responseFor(cleanPath, method, body);
            Object bodyOut = out[0];
            int code = (Integer) out[1];

            byte[] data = Json.write(bodyOut).getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("content-type", "application/json");
            ex.sendResponseHeaders(code, data.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(data);
            }
        }

        private Object[] responseFor(String path, String method, Object body) {
            for (Map.Entry<String, Object> e : responses.entrySet()) {
                if (path.startsWith(e.getKey())) {
                    return new Object[] {e.getValue(), status.getOrDefault(e.getKey(), 200)};
                }
            }
            if (path.startsWith("/v1/calls/complete")) {
                int n = (body instanceof List<?> l) ? l.size() : 0;
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("accepted", n);
                r.put("rejected", 0);
                r.put("ids", new ArrayList<>());
                r.put("errors", new ArrayList<>());
                return new Object[] {r, 201};
            }
            if (path.equals("/v1/calls") && "POST".equals(method)) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", "c_test0000000000000001");
                r.put("recorded_at", 0);
                return new Object[] {r, 201};
            }
            if (path.startsWith("/v1/calls/")) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", path.substring(path.lastIndexOf('/') + 1));
                r.put("duration_s", 1);
                r.put("status", "completed");
                return new Object[] {r, 200};
            }
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("verdict", "run_batch");
            return new Object[] {r, 200};
        }

        /** All recorded calls (in the order received). */
        public List<Call> calls() {
            return new ArrayList<>(calls);
        }

        /**
         * All calls whose path starts with the prefix (and match the method, if
         * given).
         */
        public List<Call> callsTo(String prefix, String method) {
            return calls.stream()
                    .filter(k -> k.path.startsWith(prefix) && (method == null || k.method.equals(method)))
                    .collect(Collectors.toList());
        }

        public List<Call> callsTo(String prefix) {
            return callsTo(prefix, null);
        }

        /**
         * Everything: paths, headers and bodies, as one string. For a rough
         * "leaked the secret" scan.
         */
        public String everythingWeReceived() {
            List<String> parts = new ArrayList<>();
            for (Call k : calls) {
                parts.add(k.path);
                parts.add(Json.write(new LinkedHashMap<>(k.headers)));
                parts.add(k.raw);
            }
            return String.join("\n", parts);
        }

        @Override
        public void close() {
            srv.stop(0);
        }
    }

    /**
     * Listens, but never answers. To prove the timeout holds.
     *
     * <p>A closed port gives "connection refused" right away and therefore does
     * not test the timeout - only the error handling. Here we never accept the
     * connection, so the client sits and waits until it gives up on its own.
     */
    public static final class BlackHole implements AutoCloseable {
        private final ServerSocket srv;
        public final int port;
        public final String url;

        public BlackHole() {
            try {
                // backlog=1: we never accept, so subsequent connections hang in
                // the OS queue exactly like an overloaded server.
                srv = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"));
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            this.port = srv.getLocalPort();
            this.url = "http://127.0.0.1:" + port;
            // We never accept; connections stay in the OS queue.
        }

        @Override
        public void close() {
            try {
                srv.close();
            } catch (IOException ignored) {
                // does not matter
            }
        }
    }

    /** A port no one listens on. Gives immediate connection refused. */
    public static String closedPort() {
        try {
            ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"));
            int port = s.getLocalPort();
            s.close();
            return "http://127.0.0.1:" + port;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** A temporary directory per test run, cleaned up on its own. */
    public interface WithTmp {
        void call(Path dir) throws Exception;
    }

    public static void withTmp(WithTmp block) throws Exception {
        Path dir = Files.createTempDirectory("bw-test");
        try {
            block.call(dir);
        } finally {
            if (Files.exists(dir)) {
                try (var walk = Files.walk(dir)) {
                    walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException ignored) {
                            // best effort
                        }
                    });
                }
            }
        }
    }

    /** Read all non-empty lines in a spool file as JSON objects. */
    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> lines(Path path) throws IOException {
        List<Map<String, Object>> out = new ArrayList<>();
        if (!Files.exists(path)) {
            return out;
        }
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            if (line.strip().isEmpty()) {
                continue;
            }
            out.add((Map<String, Object>) Json.read(line));
        }
        return out;
    }
}
