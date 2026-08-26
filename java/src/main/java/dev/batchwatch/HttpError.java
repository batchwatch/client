package dev.batchwatch;

/**
 * Et ikke-2xx-svar. Naar aldrig kalderen af en offentlig metode - kun den
 * valgfri debug-logger. Egen klasse, saa den kan catch'es ved navn hvis nogen
 * skulle faa brug for det, og saa {@code i_baggrunden} kan skelne en
 * server-fejl (der ER en server) fra "ingen forbindelse".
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
