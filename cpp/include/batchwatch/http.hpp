// HTTP/1.0 hand-rolled over a POSIX BSD socket.
//
// C++'s std has no HTTP client, and the HARD requirement is zero external libs -
// so we speak HTTP ourselves, exactly the way the Go, Rust and Java clients keep
// to their standard libraries. We support only the one thing we need:
//
// - `GET` and `POST`/`PATCH` with a JSON body against `http://host:port/path`
// - `Content-Length` (no chunked request; the response body is read until the
//   connection closes, "connection: close")
// - a bounded connect timeout (non-blocking connect + `select`) and
//   `SO_RCVTIMEO`/`SO_SNDTIMEO` on the socket, so a server that accepts but
//   never answers cannot hold us captive
//
// `http://` only - the client defaults to `https://batchwatch.dev`, but TLS
// cannot be done without an external lib, so an `https` URL without a
// TLS-terminating proxy gives an error here, which the public methods then
// swallow (fail-open). For tests and a local/proxied setup, `http://` is all
// that is needed. This WHOLE choice is documented in the README under "TLS".
#ifndef BATCHWATCH_HTTP_HPP
#define BATCHWATCH_HTTP_HPP

#include <cstdint>
#include <string>

namespace batchwatch {
namespace http {

// A minimal HTTP response: status code and raw body.
struct Response {
    int status = 0;
    std::string body;
};

// The result of a call: either a response or an error message. Only the message
// matters - the public methods log it to the debug logger and swallow it.
struct Result {
    bool ok = false;
    Response response;
    std::string error;

    static Result success(Response r) {
        Result out;
        out.ok = true;
        out.response = std::move(r);
        return out;
    }
    static Result failure(std::string msg) {
        Result out;
        out.ok = false;
        out.error = std::move(msg);
        return out;
    }
};

// Perform one HTTP call. `body` is already-serialized JSON (empty => no body;
// use `has_body` to distinguish an empty-but-present body). `timeout_s` applies
// to connect, read and write alike.
//
// Returns a Result with a Response regardless of status code; only a transport
// error gives `ok=false`. The caller (Batchwatch::call) turns non-2xx into an
// error itself, so both transport and HTTP errors are handled the same by the
// public methods.
// `idem` is an optional Idempotency-Key (empty => no header). On the write
// routes it lets the server dedup a resend (#30).
Result request(const std::string& method, const std::string& url,
               const std::string& body, bool has_body, const std::string& token,
               const std::string& user_agent, const std::string& idem,
               double timeout_s);

}  // namespace http
}  // namespace batchwatch

#endif  // BATCHWATCH_HTTP_HPP
