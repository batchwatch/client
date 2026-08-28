package dev.batchwatch.tests;

import java.util.ArrayList;
import java.util.List;

/**
 * A tiny test runner. No JUnit, no jars from Maven Central - the client must be
 * testable on the bare JDK, exactly as it runs.
 *
 * <p>Usage:
 * <pre>{@code
 *   Harness h = new Harness("SuiteName");
 *   h.test("description", t -> t.assertTrue(...));
 *   int code = h.run();   // 0 = all green
 * }</pre>
 */
public final class Harness {

    /** A test block that may throw to fail. */
    public interface Test {
        void run(Harness t) throws Exception;
    }

    private final String name;
    private final List<String> names = new ArrayList<>();
    private final List<Test> blocks = new ArrayList<>();
    private int passed = 0;
    private int failed = 0;
    private int asserts = 0;
    private final List<String> failures = new ArrayList<>();

    public Harness(String name) {
        this.name = name;
    }

    public void test(String name, Test fn) {
        names.add(name);
        blocks.add(fn);
    }

    public int run() {
        System.out.println();
        System.out.println("== " + name + " ==");
        for (int i = 0; i < blocks.size(); i++) {
            String tn = names.get(i);
            try {
                blocks.get(i).run(this);
                passed++;
                System.out.println("  ok    " + tn);
            } catch (Throwable e) {
                failed++;
                StackTraceElement frame = e.getStackTrace().length > 0 ? e.getStackTrace()[0] : null;
                String where = (frame != null) ? " (" + frame + ")" : "";
                failures.add(name + " > " + tn + ": " + e.getMessage() + where);
                System.out.println("  FAIL  " + tn + ": " + e.getMessage() + where);
            }
        }
        System.out.printf("-- %s: %d passed, %d failed, %d asserts --%n",
                name, passed, failed, asserts);
        return failed == 0 ? 0 : 1;
    }

    public int passedCount() {
        return passed;
    }

    public int failedCount() {
        return failed;
    }

    public int assertsCount() {
        return asserts;
    }

    public List<String> failureList() {
        return failures;
    }

    // ----------------------------------------------------------- assertions

    public void assertTrue(boolean condition, String message) {
        asserts++;
        if (!condition) {
            throw new AssertionError(message != null && !message.isEmpty() ? message : "expected true");
        }
    }

    public void assertTrue(boolean condition) {
        assertTrue(condition, null);
    }

    public void assertFalse(boolean condition, String message) {
        asserts++;
        if (condition) {
            throw new AssertionError(message != null && !message.isEmpty() ? message : "expected false");
        }
    }

    public void assertFalse(boolean condition) {
        assertFalse(condition, null);
    }

    public void assertEquals(Object expected, Object actual, String message) {
        asserts++;
        boolean equal = (expected == null) ? actual == null : expected.equals(actual);
        if (!equal) {
            String p = (message != null && !message.isEmpty()) ? message + " - " : "";
            throw new AssertionError(p + "expected " + repr(expected) + ", got " + repr(actual));
        }
    }

    public void assertEquals(Object expected, Object actual) {
        assertEquals(expected, actual, null);
    }

    public void assertNull(Object value, String message) {
        asserts++;
        if (value != null) {
            String p = (message != null && !message.isEmpty()) ? message + " - " : "";
            throw new AssertionError(p + "expected null, got " + repr(value));
        }
    }

    public void assertNull(Object value) {
        assertNull(value, null);
    }

    public void assertNotNull(Object value, String message) {
        asserts++;
        if (value == null) {
            throw new AssertionError(message != null && !message.isEmpty() ? message : "expected non-null");
        }
    }

    public void assertNotNull(Object value) {
        assertNotNull(value, null);
    }

    public void assertContains(String needle, String haystack, String message) {
        asserts++;
        if (haystack == null || !haystack.contains(needle)) {
            String p = (message != null && !message.isEmpty()) ? message + " - " : "";
            throw new AssertionError(p + "expected to find '" + needle + "'");
        }
    }

    public void assertNotContains(String needle, String haystack, String message) {
        asserts++;
        if (haystack != null && haystack.contains(needle)) {
            String p = (message != null && !message.isEmpty()) ? message + " - " : "";
            throw new AssertionError(p + "expected NOT to find '" + needle + "'");
        }
    }

    public void assertNotEmpty(java.util.Collection<?> list, String message) {
        asserts++;
        if (list == null || list.isEmpty()) {
            throw new AssertionError(message != null && !message.isEmpty() ? message : "expected non-empty");
        }
    }

    public void assertEmpty(java.util.Collection<?> list, String message) {
        asserts++;
        if (list != null && !list.isEmpty()) {
            throw new AssertionError(message != null && !message.isEmpty() ? message : "expected empty");
        }
    }

    public void assertCount(int expected, java.util.Collection<?> list, String message) {
        asserts++;
        int n = (list == null) ? 0 : list.size();
        if (n != expected) {
            String p = (message != null && !message.isEmpty()) ? message + " - " : "";
            throw new AssertionError(p + "expected " + expected + ", got " + n);
        }
    }

    public void assertLessThan(double limit, double actual, String message) {
        asserts++;
        if (!(actual < limit)) {
            String p = (message != null && !message.isEmpty()) ? message + " - " : "";
            throw new AssertionError(p + "expected < " + limit + ", got " + actual);
        }
    }

    /** Call and expect a specific exception class. */
    public void assertThrows(Class<? extends Throwable> clazz, Runnable fn, String message) {
        asserts++;
        try {
            fn.run();
        } catch (Throwable e) {
            if (clazz.isInstance(e)) {
                return;
            }
            String p = (message != null && !message.isEmpty()) ? message + " - " : "";
            throw new AssertionError(p + "expected " + clazz.getSimpleName()
                    + ", got " + e.getClass().getSimpleName());
        }
        String p = (message != null && !message.isEmpty()) ? message + " - " : "";
        throw new AssertionError(p + "expected " + clazz.getSimpleName() + ", nothing thrown");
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
