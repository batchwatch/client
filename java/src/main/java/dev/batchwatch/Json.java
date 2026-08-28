package dev.batchwatch;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A tiny JSON writer and reader.
 *
 * The client must run on the bare JDK - no Jackson, no Gson, nothing from
 * Maven Central. {@code java.net.http} is built in, but a JSON library is not,
 * so we roll the little we need ourselves: write a
 * {@code Map}/{@code List}/string/number/bool/null, and read the server's
 * responses and spool lines back.
 *
 * <p>The writer mirrors the other clients byte for byte where it matters:
 * slashes are NOT escaped (so {@code endpoint} paths stay readable and the
 * format matches Python/Ruby/PHP), and {@code null} becomes {@code null} -
 * never omitted, never turned into 0. Object key order is preserved with a
 * {@link LinkedHashMap}.
 *
 * <p>The reader is deliberately lenient: it understands exactly what the five
 * endpoints and the spool format can send, and throws a
 * {@link RuntimeException} on anything it does not understand - such as a
 * half-written spool line after a crash, where the calling code then skips the
 * line.
 */
public final class Json {

    private Json() {
    }

    // ----------------------------------------------------------------- write

    /**
     * Write a value as JSON. Supports Map, List, String, numbers (Integer,
     * Long, Double...), Boolean and null - exactly what the client's bodies are
     * built from. Slashes are not escaped, as in the other clients.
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
            // Integer-like doubles are written without decimals, so 5.0 does not
            // leak as "5.0" where the other clients write "5". Otherwise plain.
            double d = ((Number) v).doubleValue();
            if (d == Math.rint(d) && !Double.isInfinite(d)) {
                sb.append(Long.toString((long) d));
            } else {
                sb.append(Double.toString(d));
            }
        } else if (v instanceof Number n) {
            // Integer, Long, Short, Byte, BigInteger: integers without decimals.
            sb.append(n.toString());
        } else {
            // No other type exists in the client's bodies. If it happens anyway,
            // then as a string - better that than throwing mid-submission.
            writeString(sb, v.toString());
        }
    }

    private static void writeObject(StringBuilder sb, Map<?, ?> m) {
        sb.append('{');
        boolean first = true;
        for (Map.Entry<?, ?> e : m.entrySet()) {
            if (!first) {
                sb.append(',');
            }
            first = false;
            writeString(sb, String.valueOf(e.getKey()));
            sb.append(':');
            writeValue(sb, e.getValue());
        }
        sb.append('}');
    }

    private static void writeArray(StringBuilder sb, List<?> l) {
        sb.append('[');
        boolean first = true;
        for (Object v : l) {
            if (!first) {
                sb.append(',');
            }
            first = false;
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
                    // Slash is NOT escaped - matches JSON_UNESCAPED_SLASHES in
                    // PHP and Ruby/Python's json.dumps. Only the real control
                    // characters need escaping.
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

    // ------------------------------------------------------------------ read

    /**
     * Read a JSON text. Returns a Map, List, String, Long, Double, Boolean or
     * null. Throws on invalid JSON - the calling code decides what that means
     * (the response is ignored, the spool line is skipped).
     */
    public static Object read(String text) {
        Parser p = new Parser(text);
        p.skipWhitespace();
        Object v = p.parseValue();
        p.skipWhitespace();
        if (!p.atEnd()) {
            throw new RuntimeException("trailing garbage in JSON");
        }
        return v;
    }

    /**
     * Read and expect an object. Returns null if the text is empty or is not an
     * object - convenient for response parsing where only objects matter.
     */
    @SuppressWarnings("unchecked")
    public static Map<String, Object> readObject(String text) {
        if (text == null || text.strip().isEmpty()) {
            return null;
        }
        Object v = read(text);
        return (v instanceof Map<?, ?>) ? (Map<String, Object>) v : null;
    }

    private static final class Parser {
        private final String s;
        private int i;

        Parser(String s) {
            this.s = s;
        }

        boolean atEnd() {
            return i >= s.length();
        }

        void skipWhitespace() {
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
            skipWhitespace();
            if (atEnd()) {
                throw new RuntimeException("unexpected end of JSON");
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
            Map<String, Object> out = new LinkedHashMap<>();
            i++; // '{'
            skipWhitespace();
            if (!atEnd() && s.charAt(i) == '}') {
                i++;
                return out;
            }
            while (true) {
                skipWhitespace();
                if (atEnd() || s.charAt(i) != '"') {
                    throw new RuntimeException("expected a key string");
                }
                String key = parseString();
                skipWhitespace();
                if (atEnd() || s.charAt(i) != ':') {
                    throw new RuntimeException("expected ':' in object");
                }
                i++; // ':'
                Object value = parseValue();
                out.put(key, value);
                skipWhitespace();
                if (atEnd()) {
                    throw new RuntimeException("unterminated object");
                }
                char n = s.charAt(i++);
                if (n == '}') {
                    break;
                }
                if (n != ',') {
                    throw new RuntimeException("expected ',' or '}'");
                }
            }
            return out;
        }

        private List<Object> parseArray() {
            List<Object> out = new ArrayList<>();
            i++; // '['
            skipWhitespace();
            if (!atEnd() && s.charAt(i) == ']') {
                i++;
                return out;
            }
            while (true) {
                Object value = parseValue();
                out.add(value);
                skipWhitespace();
                if (atEnd()) {
                    throw new RuntimeException("unterminated array");
                }
                char n = s.charAt(i++);
                if (n == ']') {
                    break;
                }
                if (n != ',') {
                    throw new RuntimeException("expected ',' or ']'");
                }
            }
            return out;
        }

        private String parseString() {
            StringBuilder sb = new StringBuilder();
            i++; // opening '"'
            while (i < s.length()) {
                char c = s.charAt(i++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (i >= s.length()) {
                        throw new RuntimeException("unterminated escape");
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
                                throw new RuntimeException("short \\u escape");
                            }
                            String hex = s.substring(i, i + 4);
                            i += 4;
                            sb.append((char) Integer.parseInt(hex, 16));
                        }
                        default -> throw new RuntimeException("unknown escape \\" + e);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new RuntimeException("unterminated string");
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
            throw new RuntimeException("invalid bool");
        }

        private Object parseNull() {
            if (s.startsWith("null", i)) {
                i += 4;
                return null;
            }
            throw new RuntimeException("invalid null");
        }

        private Object parseNumber() {
            int start = i;
            boolean isFloat = false;
            while (i < s.length()) {
                char c = s.charAt(i);
                if (c == '-' || c == '+' || (c >= '0' && c <= '9')) {
                    i++;
                } else if (c == '.' || c == 'e' || c == 'E') {
                    isFloat = true;
                    i++;
                } else {
                    break;
                }
            }
            String number = s.substring(start, i);
            if (number.isEmpty()) {
                throw new RuntimeException("expected a number");
            }
            if (isFloat) {
                return Double.parseDouble(number);
            }
            return Long.parseLong(number);
        }
    }
}
