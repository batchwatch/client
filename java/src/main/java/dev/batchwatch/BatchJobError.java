package dev.batchwatch;

/**
 * Thrown for a misuse of the job API that we must not paper over.
 *
 * <p>The measurement path fails open, because a lost telemetry call must never
 * stand in the way of the user's job. The job path is different: it IS the
 * user's job. If we cannot run it as asked - no submit before a result, no
 * fallback to fall back to, a second submit on the same job - a silent no-op
 * would strand the caller waiting on a result that never comes. So we say it out
 * loud instead. Same intent as the Python client's {@code BatchJobError}.
 */
public final class BatchJobError extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public BatchJobError(String message) {
        super(message);
    }
}
