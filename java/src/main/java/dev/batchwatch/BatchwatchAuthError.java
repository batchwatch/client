package dev.batchwatch;

/**
 * Thrown when an action REQUIRES a key and none is set.
 *
 * <p>The measurement path fails open - with no key it degrades silently,
 * because a missing telemetry call must never stand in the way of the caller's
 * job. But reading your own calls or your key's status is an EXPLICIT action
 * against a per-key route: here a silent no-op would be a lie - the caller
 * thinks they asked and got nothing back for a real reason. So we say it out
 * loud instead. Same name and same intent as the Python and TypeScript clients.
 */
public final class BatchwatchAuthError extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public BatchwatchAuthError(String message) {
        super(message);
    }
}
