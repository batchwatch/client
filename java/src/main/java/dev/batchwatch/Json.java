package dev.batchwatch;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * En lillebitte JSON-skriver og -laeser.
 *
 * Klienten skal koere paa den noegne JDK - ingen Jackson, ingen Gson, intet
 * fra Maven Central. {@code java.net.http} er indbygget, men et JSON-bibliotek
 * er det ikke, saa vi ruller den smule vi har brug for selv: skriv en
 * {@code Map}/{@code List}/streng/tal/bool/null, og laes serverens svar og
 * spool-linjer tilbage.
 *
 * <p>Skriveren efterligner de andre klienter byte for byte hvor det betyder
 * noget: skraastreger escapes IKKE (saa {@code endpoint}-stier forbliver
 * laesbare og formatet matcher Python/Ruby/PHP), og {@code null} bliver til
 * {@code null} - aldrig udeladt, aldrig lavet om til 0. Objekt-noeglernes
 * raekkefoelge bevares med en {@link LinkedHashMap}.
 *
 * <p>Laeseren er bevidst lempelig: den forstaar praecis det de fem endpoints
 * og spoolformatet kan finde paa at sende, og kaster en {@link RuntimeException}
 * paa noget den ikke forstaar - som en halvskreven spool-linje efter et
 * nedbrud, hvor den kaldende kode saa springer linjen over.
 */
public final class Json {

    private Json() {
    }

    // ----------------------------------------------------------------- skriv

    /**
     * Skriv en vaerdi som JSON. Understoetter Map, List, String, tal (Integer,
     * Long, Double...), Boolean og null - praecis det klientens kroppe bygges
     * af. Skraastreger escapes ikke, jf. de andre klienter.
     */
    public static String write(Object v) {
        StringBuilder sb = new StringBuilder();
        writeValue(sb, v);
        return sb.toString();
    }

    private static void writeValue(StringBuilder sb, Object v) {
        if (v == null) {
            sb.append("null");
        } else if (v instanceof Map<?, ?> m) {
            writeObject(sb, m);
        } else if (v instanceof List<?> l) {
            writeArray(sb, l);
        } else if (v instanceof String s) {
            writeString(sb, s);
        } else if (v instanceof Boolean b) {
            sb.append(b ? "true" : "false");
        } else if (v instanceof Double || v instanceof Float) {
            // Heltal-agtige doubles skrives uden decimaler, saa 5.0 ikke laekker
            // som "5.0" hvor de andre klienter skriver "5". Ellers rimeligt.
            double d = ((Number) v).doubleValue();
            if (d == Math.rint(d) && !Double.isInfinite(d)) {
                sb.append(Long.toString((long) d));
            } else {
                sb.append(Double.toString(d));
            }
        } else if (v instanceof Number n) {
            // Integer, Long, Short, Byte, BigInteger: heltal uden decimaler.
            sb.append(n.toString());
        } else {
            // Ingen anden type findes i klientens kroppe. Sker det alligevel,
            // saa som en streng - hellere det end at kaste midt i en afsendelse.
            writeString(sb, v.toString());
        }
    }

    private static void writeObject(StringBuilder sb, Map<?, ?> m) {
        sb.append('{');
        boolean foerste = true;
        for (Map.Entry<?, ?> e : m.entrySet()) {
            if (!foerste) {
                sb.append(',');
            }
            foerste = false;
            writeString(sb, String.valueOf(e.getKey()));
            sb.append(':');
            writeValue(sb, e.getValue());
        }
        sb.append('}');
    }

    private static void writeArray(StringBuilder sb, List<?> l) {
        sb.append('[');
        boolean foerste = true;
        for (Object v : l) {
            if (!foerste) {
                sb.append(',');
            }
            foerste = false;
            writeValue(sb, v);
        }
        sb.append(']');
    }

    private static void writeString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                default -> {
                    // Skraastreg escapes IKKE - matcher JSON_UNESCAPED_SLASHES
                    // i PHP og Ruby/Python's json.dumps. Kun de rigtige
                    // kontroltegn skal escapes.
                    if (c < 0x20) {
                        sb.append(String.format("\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }

    // ------------------------------------------------------------------ laes

    /**
     * Laes en JSON-tekst. Returnerer en Map, List, String, Long, Double,
     * Boolean eller null. Kaster ved ugyldig JSON - den kaldende kode
     * bestemmer hvad det betyder (svaret ignoreres, spool-linjen springes
     * over).
     */
    public static Object read(String tekst) {
        Parser p = new Parser(tekst);
        p.spisWhitespace();
        Object v = p.parseValue();
        p.spisWhitespace();
        if (!p.slut()) {
            throw new RuntimeException("efterfoelgende skrald i JSON");
        }
        return v;
    }

    /**
     * Laes og forvent et objekt. Returnerer null hvis teksten er tom eller
     * ikke er et objekt - bekvemt for svar-parsing hvor kun objekter betyder
     * noget.
     */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> readObject(String tekst) {
        if (tekst == null || tekst.strip().isEmpty()) {
            return null;
        }
        Object v = read(tekst);
        return (v instanceof Map<?, ?>) ? (Map<String, Object>) v : null;
    }

    private static final class Parser {
        private final String s;
        private int i;

        Parser(String s) {
            this.s = s;
        }

        boolean slut() {
            return i >= s.length();
        }

        void spisWhitespace() {
            while (i < s.length()) {
                char c = s.charAt(i);
                if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                    i++;
                } else {
                    break;
                }
            }
        }

        Object parseValue() {
            spisWhitespace();
            if (slut()) {
                throw new RuntimeException("uventet slut paa JSON");
            }
            char c = s.charAt(i);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't', 'f' -> parseBool();
                case 'n' -> parseNull();
                default -> parseNumber();
            };
        }

        private Map<String, Object> parseObject() {
            Map<String, Object> ud = new LinkedHashMap<>();
            i++; // '{'
            spisWhitespace();
            if (!slut() && s.charAt(i) == '}') {
                i++;
                return ud;
            }
            while (true) {
                spisWhitespace();
                if (slut() || s.charAt(i) != '"') {
                    throw new RuntimeException("forventede en noegle-streng");
                }
                String noegle = parseString();
                spisWhitespace();
                if (slut() || s.charAt(i) != ':') {
                    throw new RuntimeException("forventede ':' i objekt");
                }
                i++; // ':'
                Object vaerdi = parseValue();
                ud.put(noegle, vaerdi);
                spisWhitespace();
                if (slut()) {
                    throw new RuntimeException("uafsluttet objekt");
                }
                char n = s.charAt(i++);
                if (n == '}') {
                    break;
                }
                if (n != ',') {
                    throw new RuntimeException("forventede ',' eller '}'");
                }
            }
            return ud;
        }

        private List<Object> parseArray() {
            List<Object> ud = new ArrayList<>();
            i++; // '['
            spisWhitespace();
            if (!slut() && s.charAt(i) == ']') {
                i++;
                return ud;
            }
            while (true) {
                Object vaerdi = parseValue();
                ud.add(vaerdi);
                spisWhitespace();
                if (slut()) {
                    throw new RuntimeException("uafsluttet array");
                }
                char n = s.charAt(i++);
                if (n == ']') {
                    break;
                }
                if (n != ',') {
                    throw new RuntimeException("forventede ',' eller ']'");
                }
            }
            return ud;
        }

        private String parseString() {
            StringBuilder sb = new StringBuilder();
            i++; // aabnende '"'
            while (i < s.length()) {
                char c = s.charAt(i++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (i >= s.length()) {
                        throw new RuntimeException("uafsluttet escape");
                    }
                    char e = s.charAt(i++);
                    switch (e) {
                        case '"' -> sb.append('"');
                        case '\\' -> sb.append('\\');
                        case '/' -> sb.append('/');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'u' -> {
                            if (i + 4 > s.length()) {
                                throw new RuntimeException("kort \\u-escape");
                            }
                            String hex = s.substring(i, i + 4);
                            i += 4;
                            sb.append((char) Integer.parseInt(hex, 16));
                        }
                        default -> throw new RuntimeException("ukendt escape \\" + e);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new RuntimeException("uafsluttet streng");
        }

        private Boolean parseBool() {
            if (s.startsWith("true", i)) {
                i += 4;
                return Boolean.TRUE;
            }
            if (s.startsWith("false", i)) {
                i += 5;
                return Boolean.FALSE;
            }
            throw new RuntimeException("ugyldig bool");
        }

        private Object parseNull() {
            if (s.startsWith("null", i)) {
                i += 4;
                return null;
            }
            throw new RuntimeException("ugyldig null");
        }

        private Object parseNumber() {
            int start = i;
            boolean flyd = false;
            while (i < s.length()) {
                char c = s.charAt(i);
                if (c == '-' || c == '+' || (c >= '0' && c <= '9')) {
                    i++;
                } else if (c == '.' || c == 'e' || c == 'E') {
                    flyd = true;
                    i++;
                } else {
                    break;
                }
            }
            String tal = s.substring(start, i);
            if (tal.isEmpty()) {
                throw new RuntimeException("forventede et tal");
            }
            if (flyd) {
                return Double.parseDouble(tal);
            }
            return Long.parseLong(tal);
        }
    }
}
