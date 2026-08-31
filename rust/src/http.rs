//! HTTP/1.1 hand-rolled over `std::net::TcpStream`.
//!
//! `std` has no HTTP client, and the HARD constraint is zero crates - so we
//! speak HTTP ourselves, exactly the way the Go and Java clients stick to their
//! standard libraries. We support only the one thing we need:
//!
//! - `GET` and `POST`/`PATCH` with a JSON body against `http://host:port/path`
//! - `Content-Length` (no chunked request; the response body is read via
//!   `Content-Length` when present, otherwise until the connection closes)
//! - a bounded connect timeout and read/write timeouts on the socket, so a
//!   server that accepts but never answers cannot hold us captive
//!
//! `http://` only - the client defaults to `https://batchwatch.dev`, but TLS
//! cannot be done without a crate, so an `https` URL without a TLS-terminating
//! proxy returns an error here, which the public methods then swallow
//! (fail-open). For tests and for a local/proxied setup, `http://` is all you
//! need. This WHOLE choice is documented in the README under "TLS".
//!
//! Fail-open used to mean fail-SILENT: an out-of-the-box `cargo add batchwatch`
//! points at `https://batchwatch.dev`, every call errors here, and the caller
//! sees nothing at all - no delivery, no signal, just a client that quietly
//! measures nothing. That is the one place where silence is the wrong default:
//! the caller has a misconfiguration they cannot see. So the FIRST time we are
//! asked to speak `https` we print one line to stderr saying so and pointing at
//! the fix, then carry on failing open exactly as before (no panic, no error
//! raised to the caller). Once per process - see `warn_https_once`.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Once;
use std::time::Duration;

/// Emit the "std-only Rust cannot do TLS" diagnostic to stderr exactly once per
/// process, however many `https` calls are attempted.
///
/// This is the one break in the client's otherwise-total silence, and it earns
/// it: a caller who followed the quickstart with the default
/// `https://batchwatch.dev` base URL is silently delivering nothing, and no
/// other surface would ever tell them. We still fail open - this prints, it does
/// not panic and it does not return the error to the caller - so a job in
/// production is never taken down by it. The guard is a `Once`, so a busy
/// pipeline making thousands of calls prints the line a single time.
fn warn_https_once(url_scheme: &str) {
    static WARNED: Once = Once::new();
    WARNED.call_once(|| {
        eprintln!(
            "batchwatch: base URL uses {scheme}://, but this Rust client is \
             standard-library-only and has no TLS. Measurements are being \
             DROPPED (spooled if a token is set, otherwise lost) and reads \
             return your fallback - all silently until now. Fix: point \
             BATCHWATCH_URL (or Options::base_url) at an http:// endpoint - a \
             local TLS-terminating proxy (nginx / Caddy / stunnel) in front of \
             batchwatch.dev, or a plaintext ingress you control. See the \"TLS\" \
             section of the Rust client README. This warning prints once.",
            scheme = url_scheme
        );
    });
}

/// A minimal HTTP response: status code and raw body.
pub struct Response {
    pub status: u16,
    pub body: String,
}

/// An error from the HTTP layer. Only the text matters - the public methods
/// log it to the debug logger and swallow it.
#[derive(Debug)]
pub struct HttpError(pub String);

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "batchwatch network error: {}", self.0)
    }
}

impl std::error::Error for HttpError {}

/// The parts of a URL we need.
struct Url {
    scheme: String,
    host: String,
    port: u16,
    path_and_query: String,
}

fn parse_url(url: &str) -> Result<Url, HttpError> {
    let (scheme, rest) = match url.split_once("://") {
        Some((s, r)) => (s.to_string(), r),
        None => return Err(HttpError(format!("invalid URL (missing scheme): {}", url))),
    };
    // Split host[:port] from path.
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let port = p
                .parse::<u16>()
                .map_err(|_| HttpError(format!("invalid port in URL: {}", url)))?;
            (h.to_string(), port)
        }
        None => {
            let default = if scheme == "https" { 443 } else { 80 };
            (authority.to_string(), default)
        }
    };
    let pq = if path.is_empty() {
        "/".to_string()
    } else {
        path.to_string()
    };
    Ok(Url {
        scheme,
        host,
        port,
        path_and_query: pq,
    })
}

/// Perform one HTTP call. `body` is already-serialized JSON (or `None`).
/// `timeout` applies to connect, read and write alike.
///
/// Returns a [`Response`] regardless of status code; only transport errors
/// become `Err`. The caller (client::call) turns non-2xx into an error itself,
/// so both transport and HTTP errors are handled the same by the public
/// methods.
#[allow(clippy::too_many_arguments)]
pub fn request(
    method: &str,
    url: &str,
    body: Option<&str>,
    token: Option<&str>,
    user_agent: &str,
    idem: Option<&str>,
    timeout: Duration,
) -> Result<Response, HttpError> {
    let u = parse_url(url)?;
    if u.scheme != "http" {
        // TLS cannot be done std-only. We fail clearly; the calling fail-open
        // method swallows the error (the measurement is spooled if a token is
        // set, otherwise lost). See README "TLS".
        //
        // Fail-open must not mean fail-silent for a MISCONFIGURATION the caller
        // cannot otherwise see: the default base URL is https, so an
        // out-of-the-box client hits this on every call and delivers nothing.
        // Say so once, loudly, on stderr - then fail open exactly as before.
        warn_https_once(&u.scheme);
        return Err(HttpError(format!(
            "only http:// is supported without a TLS crate (got {})",
            u.scheme
        )));
    }

    // Bounded connect: try each resolved address with connect_timeout.
    let addr_iter = (u.host.as_str(), u.port)
        .to_socket_addrs()
        .map_err(|e| HttpError(format!("lookup of {} failed: {}", u.host, e)))?;

    let mut stream: Option<TcpStream> = None;
    let mut last_err: Option<String> = None;
    for addr in addr_iter {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(s) => {
                stream = Some(s);
                break;
            }
            Err(e) => last_err = Some(e.to_string()),
        }
    }
    let mut stream = match stream {
        Some(s) => s,
        None => {
            return Err(HttpError(format!(
                "could not connect to {}:{}: {}",
                u.host,
                u.port,
                last_err.unwrap_or_else(|| "no address".to_string())
            )))
        }
    };

    // Read/write timeouts, so a hanging server does not hold us fast.
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| HttpError(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HttpError(e.to_string()))?;

    // Build the request. HTTP/1.0 with "Connection: close", so the server
    // closes once the response is sent and we can read to EOF without handling
    // keep-alive.
    let mut req = String::new();
    req.push_str(&format!("{} {} HTTP/1.0\r\n", method, u.path_and_query));
    req.push_str(&format!("host: {}:{}\r\n", u.host, u.port));
    req.push_str(&format!("user-agent: {}\r\n", user_agent));
    req.push_str("accept: application/json\r\n");
    req.push_str("connection: close\r\n");
    if let Some(t) = token {
        req.push_str(&format!("authorization: Bearer {}\r\n", t));
    }
    // Idempotency-Key on the write paths, so the server can dedup a resend
    // (#30). The key has already been validated as printable ASCII by the
    // sender, so it cannot break the request lines.
    if let Some(k) = idem {
        if !k.is_empty() {
            req.push_str(&format!("idempotency-key: {}\r\n", k));
        }
    }
    let body_bytes = body.unwrap_or("").as_bytes();
    if body.is_some() {
        req.push_str("content-type: application/json\r\n");
        req.push_str(&format!("content-length: {}\r\n", body_bytes.len()));
    }
    req.push_str("\r\n");

    stream
        .write_all(req.as_bytes())
        .map_err(|e| HttpError(format!("write failed: {}", e)))?;
    if !body_bytes.is_empty() {
        stream
            .write_all(body_bytes)
            .map_err(|e| HttpError(format!("write body failed: {}", e)))?;
    }
    stream
        .flush()
        .map_err(|e| HttpError(format!("flush failed: {}", e)))?;

    // Read the whole response. "connection: close" -> the server closes at the
    // end, so read_to_end returns once the body is complete. The read timeout
    // breaks us out if the server never answers.
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| HttpError(format!("read failed: {}", e)))?;

    parse_response(&raw)
}

fn parse_response(raw: &[u8]) -> Result<Response, HttpError> {
    // Find the end of the headers: "\r\n\r\n".
    let sep = find_subslice(raw, b"\r\n\r\n");
    let (head, body_bytes) = match sep {
        Some(idx) => (&raw[..idx], &raw[idx + 4..]),
        None => {
            // Some simple servers may use just "\n\n".
            match find_subslice(raw, b"\n\n") {
                Some(idx) => (&raw[..idx], &raw[idx + 2..]),
                None => return Err(HttpError("incomplete HTTP response".to_string())),
            }
        }
    };

    let head_str = String::from_utf8_lossy(head);
    let mut lines = head_str.split("\r\n").flat_map(|l| l.split('\n'));
    let status_line = lines
        .next()
        .ok_or_else(|| HttpError("empty status line".to_string()))?;
    // "HTTP/1.1 200 OK" -> 200
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| HttpError(format!("could not read status from {:?}", status_line)))?;

    let body = String::from_utf8_lossy(body_bytes).into_owned();
    Ok(Response { status, body })
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|w| w == needle)
}
