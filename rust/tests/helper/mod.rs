//! Faelles testudstyr.
//!
//! Testene koerer mod en RIGTIG HTTP-server paa loopback (`std::net::TcpListener`),
//! ikke mod en stubbet transport. Det er netvaerksopfoerslen der skal bevises -
//! saa skal netvaerket ogsaa vaere med. Alt binder til port 0 (en efemer port
//! valgt af OS'et), saa en fast port ikke kan goere testen flaky af grunde der
//! intet har med batchwatch at goere.

#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use batchwatch::json::{self, Value};

/// Eet request som fake-serveren saa.
#[derive(Clone, Debug)]
pub struct Captured {
    pub method: String,
    /// Sti inkl. query-streng ("request URI").
    pub path: String,
    pub headers: HashMap<String, String>,
    /// Parsed JSON-krop (objekt, array eller null).
    pub body: Option<Value>,
    pub raw: String,
}

impl Captured {
    /// Kroppen som et objekts par, hvis den var et objekt.
    pub fn object_pairs(&self) -> Option<Vec<(String, Value)>> {
        match &self.body {
            Some(Value::Object(pairs)) => Some(pairs.clone()),
            _ => None,
        }
    }
}

/// En batchwatch-server der optager alt hvad den faar og svarer med et
/// stubbet body. Konfigurer `svar`/`status` for at overstyre standardsvar.
pub struct FakeServer {
    pub url: String,
    calls: Arc<Mutex<Vec<Captured>>>,
    overrides: Arc<Mutex<Overrides>>,
    stop: Arc<AtomicBool>,
    listener_addr: String,
}

#[derive(Default)]
struct Overrides {
    // praefiks -> (body, status)
    svar: Vec<(String, Value)>,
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

        // Non-blocking accept-loop, saa vi kan stoppe rent i Drop.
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

    /// Saet et fast svar for et sti-praefiks.
    pub fn set_reply(&self, prefix: &str, body: Value) {
        let mut o = self.overrides.lock().unwrap();
        o.svar.push((prefix.to_string(), body));
    }

    /// Saet en statuskode for et sti-praefiks.
    pub fn set_status(&self, prefix: &str, code: u16) {
        let mut o = self.overrides.lock().unwrap();
        o.status.insert(prefix.to_string(), code);
    }

    /// Alle optagne kald (i modtaget raekkefoelge).
    pub fn all_calls(&self) -> Vec<Captured> {
        self.calls.lock().unwrap().clone()
    }

    /// Alle kald hvis sti starter med praefiks (og matcher metode, hvis givet).
    pub fn calls_to(&self, prefix: &str, method: &str) -> Vec<Captured> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.path.starts_with(prefix) && (method.is_empty() || c.method == method))
            .cloned()
            .collect()
    }

    /// Alt: stier, headere og raa kroppe, som een streng - til en grov
    /// "laek secreten"-scan.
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

    /// Vent op til `d` paa at `cond` bliver sand. Bruges til en baggrunds-
    /// bivirkning som `flush()` ikke daekker (fx en selv-toemning inde i et
    /// andet baggrundskald).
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
        // Poke accept-loopen ud af sin dvale ved at forbinde een gang.
        let _ = TcpStream::connect(&self.listener_addr);
    }
}

/// En iterator-agtig accept-loop der respekterer stop-flaget.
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

/// Laes en HTTP-request: statuslinje, headere og krop (via content-length).
fn read_request(stream: &mut TcpStream) -> Option<(String, String, HashMap<String, String>, String)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    // Laes indtil vi har headerne ("\r\n\r\n").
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

    // Body: alt efter header_end, plus laes videre til content-length er naaet.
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
        for (prefix, krop) in &o.svar {
            if path.starts_with(prefix.as_str()) {
                let code = o.status.get(prefix).copied().unwrap_or(200);
                return (krop.clone(), code);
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

/// Lytter, men svarer aldrig. Beviser at timeouten holder. En lukket port
/// giver "connection refused" med det samme og tester dermed ikke timeouten -
/// kun fejlhaandteringen. Her accepterer vi aldrig forbindelsen.
pub struct BlackHole {
    pub url: String,
    _listener: TcpListener,
}

impl BlackHole {
    pub fn start() -> BlackHole {
        // backlog implicit; vi accepterer aldrig, saa opkoblinger haenger i
        // OS-koeen praecis som en overbelastet server. Vi holder listeneren i
        // live men kalder aldrig accept().
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind black hole");
        let addr = listener.local_addr().unwrap();
        BlackHole {
            url: format!("http://127.0.0.1:{}", addr.port()),
            _listener: listener,
        }
    }
}

/// En URL til en port ingen lytter paa: oejeblikkelig connection refused.
pub fn closed_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind closed port");
    let addr = listener.local_addr().unwrap();
    drop(listener); // luk med det samme, saa intet lytter
    format!("http://127.0.0.1:{}", addr.port())
}

/// En frisk spool-sti i en per-test temp-mappe. Ryddes ikke aktivt op (OS'et
/// rydder temp), men navnet er unikt pr. kald.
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

/// Laes en JSONL-fil tilbage til poster. Manglende fil = ingen poster.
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
            other => panic!("daarlig spool-linje {:?}: {:?}", line, other),
        }
    }
    out
}

/// Slaa en noegle op i et par-sat objekt.
pub fn field<'a>(pairs: &'a [(String, Value)], key: &str) -> Option<&'a Value> {
    pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v)
}
