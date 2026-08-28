package dev.batchwatch;

/**
 * A non-2xx response. Never reaches the caller of a public method - only the
 * optional debug logger. Its own class so it can be caught by name if anyone
 * ever needs to, and so {@code inBackground} can tell a server error (there IS
 * a server) apart from "no connection".
 */
public final class HttpError extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final int status;
    private final String body;

    public HttpError(int status, String body) {
        super("batchwatch " + status);
        this.status = status;
        this.body = body;
    }

    public int status() {
        return status;
    }

    public String body() {
        return body;
    }
}
