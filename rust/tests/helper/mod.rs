//! Shared test harness.
//!
//! The tests run against a REAL HTTP server on loopback (`std::net::TcpListener`),
//! not against a stubbed transport. It is network behaviour that must be proven -
//! so the network has to be in it too. Everything binds to port 0 (an ephemeral
//! port chosen by the OS), so a fixed port cannot make the test flaky for reasons
//! that have nothing to do with batchwatch.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use batchwatch::json::{self, Value};

/// One request the fake server saw.
#[derive(Clone, Debug)]
pub struct Captured {
    pub method: String,
    /// Path incl. query string ("request URI").
    pub path: String,
    pub headers: HashMap<String, String>,
    /// Parsed JSON body (object, array or null).
    pub body: Option<Value>,
    pub raw: String,
}

impl Captured {
    /// The body as an object's pairs, if it was an object.
    pub fn object_pairs(&self) -> Option<Vec<(String, Value)>> {
        match &self.body {
            Some(Value::Object(pairs)) => Some(pairs.clone()),
            _ => None,
        }
    }
}

/// A batchwatch server that records everything it gets and answers with a
/// stubbed body. Configure `replies`/`status` to override the default replies.
pub struct FakeServer {
    pub url: String,
    calls: Arc<Mutex<Vec<Captured>>>,
    overrides: Arc<Mutex<Overrides>>,
    stop: Arc<AtomicBool>,
    listener_addr: String,
}

#[derive(Default)]
struct Overrides {
    // prefix -> (body, status)
    replies: Vec<(String, Value)>,
    status: HashMap<String, u16>,
}

impl FakeServer {
    pub fn start() -> FakeServer {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().unwrap();
        let url = format!("http://127.0.0.1:{}", addr.port());

        let calls = Arc::new(Mutex::new(Vec::new()));
        let overrides = Arc::new(Mutex::new(Overrides::default()));
        let stop = Arc::new(AtomicBool::new(false));

        let calls_bg = Arc::clone(&calls);
        let overrides_bg = Arc::clone(&overrides);
        let stop_bg = Arc::clone(&stop);

        // Non-blocking accept loop, so we can stop cleanly in Drop.
        listener
            .set_nonblocking(true)
            .expect("set_nonblocking");
        thread::spawn(move || {
            for stream in accept_loop(&listener, &stop_bg) {
                let calls = Arc::clone(&calls_bg);
                let overrides = Arc::clone(&overrides_bg);
                thread::spawn(move || {
                    handle_conn(stream, &calls, &overrides);
                });
            }
        });

        FakeServer {
            url,
            calls,
            overrides,
            stop,
            listener_addr: addr.to_string(),
        }
    }

    /// Set a fixed reply for a path prefix.
    pub fn set_reply(&self, prefix: &str, body: Value) {
        let mut o = self.overrides.lock().unwrap();
        o.replies.push((prefix.to_string(), body));
    }

    /// Set a status code for a path prefix.
    pub fn set_status(&self, prefix: &str, code: u16) {
        let mut o = self.overrides.lock().unwrap();
        o.status.insert(prefix.to_string(), code);
    }

    /// All recorded calls (in the order received).
    pub fn all_calls(&self) -> Vec<Captured> {
        self.calls.lock().unwrap().clone()
    }

    /// All calls whose path starts with prefix (and matches method, if given).
    pub fn calls_to(&self, prefix: &str, method: &str) -> Vec<Captured> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.path.starts_with(prefix) && (method.is_empty() || c.method == method))
            .cloned()
            .collect()
    }

    /// Everything: paths, headers and raw bodies, as one string - for a coarse
    /// "leak the secret" scan.
    pub fn everything_we_received(&self) -> String {
        let mut s = String::new();
        for c in self.calls.lock().unwrap().iter() {
            s.push_str(&c.path);
            s.push('\n');
            for (k, v) in &c.headers {
                s.push_str(k);
                s.push_str(": ");
                s.push_str(v);
                s.push('\n');
            }
            s.push_str(&c.raw);
            s.push('\n');
        }
        s
    }

    /// Wait up to `d` for `cond` to become true. Used for a background side
    /// effect that `flush()` does not cover (e.g. a self-drain inside another
    /// background call).
    pub fn wait_for<F: Fn() -> bool>(&self, cond: F, d: Duration) -> bool {
        let deadline = Instant::now() + d;
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            thread::sleep(Duration::from_millis(5));
        }
        cond()
    }
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // Poke the accept loop out of its sleep by connecting once.
        let _ = TcpStream::connect(&self.listener_addr);
    }
}

/// An iterator-like accept loop that respects the stop flag.
fn accept_loop<'a>(
    listener: &'a TcpListener,
    stop: &'a Arc<AtomicBool>,
) -> impl Iterator<Item = TcpStream> + 'a {
    std::iter::from_fn(move || loop {
        if stop.load(Ordering::SeqCst) {
            return None;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                if stop.load(Ordering::SeqCst) {
                    return None;
                }
                return Some(stream);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(2));
                continue;
            }
            Err(_) => return None,
        }
    })
}

fn handle_conn(
    mut stream: TcpStream,
    calls: &Arc<Mutex<Vec<Captured>>>,
    overrides: &Arc<Mutex<Overrides>>,
) {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .ok();
    let (method, path, headers, body_raw) = match read_request(&mut stream) {
        Some(v) => v,
        None => return,
    };

    let body = if body_raw.trim().is_empty() {
        None
    } else {
        json::read(&body_raw).ok()
    };

    let cap = Captured {
        method: method.clone(),
        path: path.clone(),
        headers,
        body: body.clone(),
        raw: body_raw.clone(),
    };
    calls.lock().unwrap().push(cap);

    let path_only = match path.find('?') {
        Some(idx) => &path[..idx],
        None => &path[..],
    };
    let (resp_body, code) = reply_for(overrides, path_only, &method, body.as_ref());
    let data = json::write(&resp_body);
    let response = format!(
        "HTTP/1.1 {} OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        code,
        data.as_bytes().len(),
        data
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

/// Read an HTTP request: status line, headers and body (via content-length).
fn read_request(stream: &mut TcpStream) -> Option<(String, String, HashMap<String, String>, String)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    // Read until we have the headers ("\r\n\r\n").
    let header_end;
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => return None,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(idx) = find_subslice(&buf, b"\r\n\r\n") {
                    header_end = idx + 4;
                    break;
                }
            }
            Err(_) => return None,
        }
    }

    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let mut parts = status_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();

    let mut headers = HashMap::new();
    let mut content_length = 0usize;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim().to_lowercase();
            let val = v.trim().to_string();
            if key == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }

    // Body: everything after header_end, plus keep reading until content-length
    // is reached.
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_length {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => body.extend_from_slice(&tmp[..n]),
            Err(_) => break,
        }
    }
    let body_str = String::from_utf8_lossy(&body).to_string();
    Some((method, path, headers, body_str))
}

fn reply_for(
    overrides: &Arc<Mutex<Overrides>>,
    path: &str,
    method: &str,
    body: Option<&Value>,
) -> (Value, u16) {
    {
        let o = overrides.lock().unwrap();
        for (prefix, reply) in &o.replies {
            if path.starts_with(prefix.as_str()) {
                let code = o.status.get(prefix).copied().unwrap_or(200);
                return (reply.clone(), code);
            }
        }
    }
    if path.starts_with("/v1/calls/complete") {
        let n = body.and_then(|b| b.as_array()).map(|a| a.len()).unwrap_or(0) as i64;
        return (
            json::object(vec![
                ("accepted", Value::Int(n)),
                ("rejected", Value::Int(0)),
                ("ids", Value::Array(vec![])),
                ("errors", Value::Array(vec![])),
            ]),
            201,
        );
    }
    if path == "/v1/calls" && method == "POST" {
        return (
            json::object(vec![
                ("id", Value::Str("c_test0000000000000001".to_string())),
                ("recorded_at", Value::Int(0)),
            ]),
            201,
        );
    }
    if path.starts_with("/v1/calls/") {
        let id = path.rsplit('/').next().unwrap_or("").to_string();
        return (
            json::object(vec![
                ("id", Value::Str(id)),
                ("duration_s", Value::Int(1)),
                ("status", Value::Str("completed".to_string())),
            ]),
            200,
        );
    }
    (
        json::object(vec![("verdict", Value::Str("run_batch".to_string()))]),
        200,
    )
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

// ------------------------------------------------------------------ black hole

/// Listens, but never answers. Proves the timeout holds. A closed port gives
/// "connection refused" immediately and therefore does not test the timeout -
/// only the error handling. Here we never accept the connection.
pub struct BlackHole {
    pub url: String,
    _listener: TcpListener,
}

impl BlackHole {
    pub fn start() -> BlackHole {
        // backlog implicit; we never accept, so connections hang in the OS
        // queue exactly like an overloaded server. We keep the listener alive
        // but never call accept().
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind black hole");
        let addr = listener.local_addr().unwrap();
        BlackHole {
            url: format!("http://127.0.0.1:{}", addr.port()),
            _listener: listener,
        }
    }
}

/// A URL to a port nobody listens on: immediate connection refused.
pub fn closed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind closed port");
    let addr = listener.local_addr().unwrap();
    drop(listener); // close immediately, so nothing listens
    format!("http://127.0.0.1:{}", addr.port())
}

/// A fresh spool path in a per-test temp directory. Not actively cleaned up
/// (the OS clears temp), but the name is unique per call.
pub fn temp_spool(tag: &str) -> String {
    let mut dir = std::env::temp_dir();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let pid = std::process::id();
    dir.push(format!("bw-rust-test-{}-{}-{}", tag, pid, nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir.push("spool.jsonl");
    dir.to_string_lossy().into_owned()
}

/// Read a JSONL file back into records. Missing file = no records.
pub fn lines(path: &str) -> Vec<Vec<(String, Value)>> {
    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(_) => return Vec::new(),
    };
    let mut out = Vec::new();
    for line in content.lines() {
        if line.trim().is_empty() {
            continue;
        }
        match json::read(line.trim()) {
            Ok(Value::Object(pairs)) => out.push(pairs),
            other => panic!("bad spool line {:?}: {:?}", line, other),
        }
    }
    out
}

/// Look up a key in a pair-based object.
pub fn field<'a>(pairs: &'a [(String, Value)], key: &str) -> Option<&'a Value> {
    pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}
