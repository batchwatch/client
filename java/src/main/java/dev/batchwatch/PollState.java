package dev.batchwatch;

/**
 * The outcome of a single non-blocking poll - the async/worker driver's view.
 *
 * <p>{@link BatchJob#pollOnce()} returns one of these so a caller driving the
 * loop from their own event loop (rather than letting {@link BatchJob#result()}
 * block a thread) can decide what to do next without reading provider internals:
 *
 * <ul>
 *   <li>{@link #RUNNING} - not terminal yet; sleep {@link BatchJob#nextInterval()}
 *       and poll again.
 *   <li>{@link #DONE} - terminal and successful; call {@link BatchJob#result()}
 *       for the value.
 *   <li>{@link #EXPIRED} - terminal via the 24h expiry; a DISTINCT state, never a
 *       silent timeout, so the caller can tell "the queue was slow" from "the
 *       batch failed".
 *   <li>{@link #FAILED} - terminal but not successful (failed / cancelled).
 * </ul>
 *
 * <p>{@code EXPIRED} and {@code FAILED} both fall back the same way inside
 * {@link BatchJob#result()}; they are kept separate here because the caller - and
 * #180's measurement - must be able to tell them apart.
 */
public enum PollState {
    RUNNING,
    DONE,
    EXPIRED,
    FAILED;
}
