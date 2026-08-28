package dev.batchwatch.tests;

import java.util.List;

/**
 * Koerer alle tre testsuiter og samler resultatet.
 *
 * <p>Brug:  java -cp out dev.batchwatch.tests.RunAll
 *
 * <p>Slutter med exit-kode 0 kun hvis ALLE suiter er groenne, saa den kan
 * bruges direkte i en {@code &&}-kaede eller et CI-trin.
 */
public final class RunAll {

    private RunAll() {
    }

    public static void main(String[] args) {
        List<Harness> suiter = List.of(
                TestFailOpen.suite(),
                TestNoContent.suite(),
                TestSpool.suite(),
                TestVerdictAccuracy.suite());

        int fejlet = 0;
        int bestaaet = 0;
        int asserts = 0;
        for (Harness h : suiter) {
            int kode = h.run();
            fejlet += h.fejletAntal();
            bestaaet += h.bestaaetAntal();
            asserts += h.assertAntal();
            if (kode != 0) {
                for (String f : h.fejlListe()) {
                    System.out.println("  ! " + f);
                }
            }
        }

        System.out.println();
        System.out.println("================================");
        System.out.printf("I ALT: %d bestaaet, %d fejlet, %d asserts%s%n",
                bestaaet, fejlet, asserts,
                fejlet == 0 ? " - ALT BESTAAET" : "");
        System.out.println("================================");

        System.exit(fejlet == 0 ? 0 : 1);
    }
}
