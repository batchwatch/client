package dev.batchwatch.tests;

import java.util.List;

/**
 * Runs all test suites and gathers the result.
 *
 * <p>Usage:  java -cp out dev.batchwatch.tests.RunAll
 *
 * <p>Exits with code 0 only if ALL suites are green, so it can be used directly
 * in an {@code &&} chain or a CI step.
 */
public final class RunAll {

    private RunAll() {
    }

    public static void main(String[] args) {
        List<Harness> suites = List.of(
                TestFailOpen.suite(),
                TestNoContent.suite(),
                TestSpool.suite(),
                TestVerdictAccuracy.suite(),
                TestIdempotency.suite(),
                TestReadOwn.suite(),
                TestSubscriptions.suite(),
                TestBatchJob.suite());

        int failed = 0;
        int passed = 0;
        int asserts = 0;
        for (Harness h : suites) {
            int code = h.run();
            failed += h.failedCount();
            passed += h.passedCount();
            asserts += h.assertsCount();
            if (code != 0) {
                for (String f : h.failureList()) {
                    System.out.println("  ! " + f);
                }
            }
        }

        System.out.println();
        System.out.println("================================");
        System.out.printf("TOTAL: %d passed, %d failed, %d asserts%s%n",
                passed, failed, asserts,
                failed == 0 ? " - ALL PASSED" : "");
        System.out.println("================================");

        System.exit(failed == 0 ? 0 : 1);
    }
}
