package dev.batchwatch;

/**
 * The advice we gave for a model, kept for the later completion (#101).
 *
 * <p>When {@link Client#shouldBatch} answers, the client stores what it
 * recommended ({@code actedVerdict}) plus the percentiles the server quoted, so
 * the NEXT completion for the same model can attach them. Everything is numbers
 * and a decision we made ourselves - no new PII. A missing deadline/percentile
 * is {@code null} and is not attached (rule #30).
 */
record Advice(boolean actedVerdict, Double deadlineS, Double quotedP50S, Double quotedP90S) {
}
