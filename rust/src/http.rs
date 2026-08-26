//! HTTP/1.1 rullet i haanden over `std::net::TcpStream`.
//!
//! `std` har ingen HTTP-klient, og HARD-kravet er nul crates - saa vi taler
//! HTTP selv, praecis som Go- og Java-klienterne holder sig til deres
//! standardbiblioteker. Vi understoetter kun det ene der skal til:
//!
//! - `GET` og `POST`/`PATCH` med en JSON-krop mod `http://host:port/sti`
//! - `Content-Length` (ingen chunked request; svar-body laeses via
//!   `Content-Length` naar den er der, ellers til forbindelsen lukker)
//! - en bundet connect-timeout og read/write-timeouts paa socket'en, saa en
//!   server der accepterer men aldrig svarer ikke kan holde os fanget
//!
//! Kun `http://` - klienten defaulter til `https://batchwatch.dev`, men TLS
//! kan ikke laves uden en crate, saa en `https`-URL uden en TLS-terminerende
//! proxy giver en fejl her, som de offentlige metoder saa sluger (fail-open).
//! Til test og til en lokal/proxied opsaetning er `http://` alt der skal til.
//! `HELE dette valg er dokumenteret i README under "TLS".

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Et minimalt HTTP-svar: statuskode og raa body.
pub struct Response {
    pub status: u16,
    pub body: String,
}

/// En fejl fra HTTP-laget. Kun teksten betyder noget - de offentlige metoder
/// logger den til debug-loggeren og sluger den.
#[derive(Debug)]
pub struct HttpError(pub String);

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "batchwatch netvaerksfejl: {}", self.0)
    }
}

impl std::error::Error for HttpError {}

/// Delene af en URL vi har brug for.
struct Url {
    scheme: String,
    host: String,
    port: u16,
    path_and_query: String,
}

fn parse_url(url: &str) -> Result<Url, HttpError> {
    let (scheme, rest) = match url.split_once("://") {
        Some((s, r)) => (s.to_string(), r),
        None => return Err(HttpError(format!("ugyldig URL (mangler skema): {}", url))),
    };
    // Del host[:port] fra sti.
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => {
            let port = p
                .parse::<u16>()
                .map_err(|_| HttpError(format!("ugyldig port i URL: {}", url)))?;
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

/// Udfoer eet HTTP-kald. `body` er allerede-serialiseret JSON (eller `None`).
/// `timeout` gaelder baade connect, read og write.
///
/// Returnerer et [`Response`] uanset statuskode; kun transport-fejl bliver
/// `Err`. Kalderen (client::call) laver ikke-2xx om til en fejl selv, saa
/// baade transport- og HTTP-fejl behandles ens af de offentlige metoder.
pub fn request(
    method: &str,
    url: &str,
    body: Option<&str>,
    token: Option<&str>,
    user_agent: &str,
    timeout: Duration,
) -> Result<Response, HttpError> {
    let u = parse_url(url)?;
    if u.scheme != "http" {
        // TLS kan ikke laves std-only. Vi fejler tydeligt; den kaldende
        // fail-open-metode sluger fejlen (ingen maaling gaar tabt - den
        // spooles). Se README "TLS".
        return Err(HttpError(format!(
            "kun http:// er understoettet uden en TLS-crate (fik {})",
            u.scheme
        )));
    }

    // Bundet connect: proev hver resolveret adresse med connect_timeout.
    let addr_iter = (u.host.as_str(), u.port)
        .to_socket_addrs()
        .map_err(|e| HttpError(format!("opslag af {} fejlede: {}", u.host, e)))?;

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
                "kunne ikke forbinde til {}:{}: {}",
                u.host,
                u.port,
                last_err.unwrap_or_else(|| "ingen adresse".to_string())
            )))
        }
    };

    // Read/write-timeouts, saa en haengende server ikke holder os fast.
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| HttpError(e.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|e| HttpError(e.to_string()))?;

    // Byg request. HTTP/1.0 med "Connection: close", saa serveren lukker naar
    // svaret er sendt og vi kan laese til EOF uden at haandtere keep-alive.
    let mut req = String::new();
    req.push_str(&format!("{} {} HTTP/1.0\r\n", method, u.path_and_query));
    req.push_str(&format!("host: {}:{}\r\n", u.host, u.port));
    req.push_str(&format!("user-agent: {}\r\n", user_agent));
    req.push_str("accept: application/json\r\n");
    req.push_str("connection: close\r\n");
    if let Some(t) = token {
        req.push_str(&format!("authorization: Bearer {}\r\n", t));
    }
    let body_bytes = body.unwrap_or("").as_bytes();
    if body.is_some() {
        req.push_str("content-type: application/json\r\n");
        req.push_str(&format!("content-length: {}\r\n", body_bytes.len()));
    }
    req.push_str("\r\n");

    stream
        .write_all(req.as_bytes())
        .map_err(|e| HttpError(format!("skriv fejlede: {}", e)))?;
    if !body_bytes.is_empty() {
        stream
            .write_all(body_bytes)
            .map_err(|e| HttpError(format!("skriv krop fejlede: {}", e)))?;
    }
    stream
        .flush()
        .map_err(|e| HttpError(format!("flush fejlede: {}", e)))?;

    // Laes hele svaret. "connection: close" -> serveren lukker ved slut, saa
    // read_to_end returnerer naar body'en er fuld. Read-timeouten braekker os
    // ud hvis serveren aldrig svarer.
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| HttpError(format!("laes fejlede: {}", e)))?;

    parse_response(&raw)
}

fn parse_response(raw: &[u8]) -> Result<Response, HttpError> {
    // Find slutningen af headerne: "\r\n\r\n".
    let sep = find_subslice(raw, b"\r\n\r\n");
    let (head, body_bytes) = match sep {
        Some(idx) => (&raw[..idx], &raw[idx + 4..]),
        None => {
            // Nogle simple servere kan bruge bare "\n\n".
            match find_subslice(raw, b"\n\n") {
                Some(idx) => (&raw[..idx], &raw[idx + 2..]),
                None => return Err(HttpError("ufuldstaendigt HTTP-svar".to_string())),
            }
        }
    };

    let head_str = String::from_utf8_lossy(head);
    let mut lines = head_str.split("\r\n").flat_map(|l| l.split('\n'));
    let status_line = lines
        .next()
        .ok_or_else(|| HttpError("tom statuslinje".to_string()))?;
    // "HTTP/1.1 200 OK" -> 200
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| HttpError(format!("kunne ikke laese status fra {:?}", status_line)))?;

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
