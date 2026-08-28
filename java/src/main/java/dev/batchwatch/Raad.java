package dev.batchwatch;

/**
 * Det raad vi gav for en model, gemt til den senere afslutning (#101).
 *
 * <p>Naar {@link Client#shouldBatch} svarer, gemmer klienten hvad den
 * anbefalede ({@code actedVerdict}) plus de percentiler serveren citerede, saa
 * den NAESTE afslutning for samme model kan haefte dem paa. Alt er tal og en
 * beslutning vi selv traf - ingen ny PII. En manglende frist/percentil er
 * {@code null} og haeftes ikke paa (regel #30).
 */
record Raad(boolean actedVerdict, Double deadlineS, Double quotedP50S, Double quotedP90S) {
}
