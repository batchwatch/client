//! The spool: measurements are not lost because the network was down.
//!
//! It is precisely when the network misbehaves that a measurement is
//! interesting, so it is precisely there that a client without a spool loses
//! what it would otherwise have known.

mod helper;

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use batchwatch::json::Value;
use batchwatch::{Batchwatch, DoneOpts, Options, Record, Spool, TrackOpts};
use helper::{closed_port, field, lines, temp_spool, FakeServer};

fn spooling_client(base: &str, path: &str) -> Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .token("tk_test")
            .timeout(0.5)
            .spool(path),
    )
}

fn rec(pairs: Vec<(&str, Value)>) -> Record {
    pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

#[test]
fn measurement_lands_on_disk_when_server_is_down() {
    let path = temp_spool("lands-on-disk");
    let bw = spooling_client(&closed_port(), &path);
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let recs = lines(&path);
    assert_eq!(recs.len(), 1, "expected 1 spooled record, got {}", recs.len());
    let p = &recs[0];
    // The whole measurement must be there - otherwise /v1/calls/complete cannot
    // accept it later.
    assert_eq!(field(p, "model"), Some(&Value::Str("gpt-5.6-sol".to_string())));
    assert_eq!(field(p, "provider"), Some(&Value::Str("openai".to_string())));
    assert_eq!(field(p, "mode"), Some(&Value::Str("batch".to_string())));
    assert_eq!(field(p, "input_tokens"), Some(&Value::Int(9720)));
    assert_eq!(field(p, "output_tokens"), Some(&Value::Int(4519)));
    assert_eq!(field(p, "status"), Some(&Value::Str("completed".to_string())));
    let started = field(p, "started_at").and_then(|v| v.as_str()).unwrap_or("");
    assert!(
        started.ends_with('Z') && !started.is_empty(),
        "started_at must be a Z-terminated ISO string, got {:?}",
        started
    );
    let ended = field(p, "ended_at").and_then(|v| v.as_str()).unwrap_or("");
    assert!(
        ended.ends_with('Z') && !ended.is_empty(),
        "ended_at must be a Z-terminated ISO string, got {:?}",
        ended
    );
}

#[test]
fn spooled_is_sent_later() {
    let path = temp_spool("sent-later");
    let down = spooling_client(&closed_port(), &path);
    for _ in 0..3 {
        let t = down.track("gpt-5.6-sol", TrackOpts::default().input_tokens(100));
        t.done(DoneOpts::default().output_tokens(40));
    }
    down.flush();
    assert_eq!(lines(&path).len(), 3, "expected 3 records spooled");

    let s = FakeServer::start();
    let up = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .token("tk_test")
            .timeout(2.0)
            .spool(&path),
    );
    assert_eq!(
        up.flush_spool(None),
        3,
        "flush_spool should report 3 accepted"
    );

    let complete = s.calls_to("/v1/calls/complete", "POST");
    assert_eq!(complete.len(), 1, "expected exactly one bulk POST");
    let arr = complete[0].body.as_ref().and_then(|b| b.as_array());
    assert!(
        arr.map(|a| a.len()) == Some(3),
        "the bulk POST body should be a 3-element array, got {:?}",
        complete[0].body
    );
    assert_eq!(
        complete[0].headers.get("authorization").map(|s| s.as_str()),
        Some("Bearer tk_test"),
        "the bulk POST should carry the token"
    );
    assert!(
        !std::path::Path::new(&path).exists(),
        "the spool file must be gone after a full drain"
    );
    let pending = format!("{}.pending", path);
    assert!(
        !std::path::Path::new(&pending).exists(),
        "the pending file must be gone after a full drain"
    );
}

#[test]
fn failed_send_loses_nothing() {
    let path = temp_spool("failed-send");
    let sp = Spool::new(&path);
    sp.append(&rec(vec![("model", Value::Str("m".to_string())), ("input_tokens", Value::Int(1))]));
    sp.append(&rec(vec![("model", Value::Str("m".to_string())), ("input_tokens", Value::Int(2))]));

    let bw = spooling_client(&closed_port(), &path);
    assert_eq!(bw.flush_spool(None), 0, "a failed drain must accept 0");

    let pending = format!("{}.pending", path);
    assert_eq!(
        lines(&pending).len(),
        2,
        "the two records must be held in .pending"
    );
    // ... and the next attempt takes them along again.
    assert_eq!(Spool::new(&path).size(), 2, "size() must still see 2");
}

#[test]
fn without_token_there_is_no_spool() {
    // /v1/calls/complete requires a key. A file we can never send is not data
    // safety, it is a disk leak - so we do not write it.
    let path = temp_spool("no-token");
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&closed_port())
            .timeout(0.5)
            .spool(&path),
    );
    assert!(!bw.spool_active(), "no token means no spool");
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();
    assert!(
        !std::path::Path::new(&path).exists(),
        "no spool file should have been written without a token"
    );
}

#[test]
fn spool_can_be_turned_off() {
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&closed_port())
            .token("tk_test")
            .timeout(0.5)
            .spool_disabled(),
    );
    assert!(!bw.spool_active(), "spool_disabled must leave the spool inactive");
    assert_eq!(bw.flush_spool(None), 0, "flush_spool without a spool must be 0");
}

#[test]
fn spool_has_a_cap() {
    // A week-long outage must not fill the user's disk.
    let path = temp_spool("cap");
    let sp = Spool::with_max_bytes(&path, 100);
    assert!(
        sp.append(&rec(vec![("model", Value::Str("m".repeat(150)))])),
        "the first (large) append must still land - the cap is checked before, not after"
    );
    assert!(
        !sp.append(&rec(vec![("model", Value::Str("one more".to_string()))])),
        "an append past the cap must be rejected"
    );
    assert_eq!(
        lines(&path).len(),
        1,
        "only the first record must be on disk"
    );
}

#[test]
fn half_line_after_crash_does_not_cost_the_rest() {
    let path = temp_spool("half-line");
    let sp = Spool::new(&path);
    sp.append(&rec(vec![("model", Value::Str("a".to_string()))]));

    // Simulate a crash mid-write: append a half line by hand.
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        f.write_all(br#"{"model": "b", "inp"#).unwrap();
    }

    sp.append(&rec(vec![("model", Value::Str("c".to_string()))]));
    let recs = sp.take();
    let models: Vec<String> = recs
        .iter()
        .filter_map(|r| field(r, "model").and_then(|v| v.as_str()).map(|s| s.to_string()))
        .collect();
    // The half line "b" is skipped; "a" and "c" survive.
    assert_eq!(
        models,
        vec!["a".to_string(), "c".to_string()],
        "expected [a c] after a crash mid-write, got {:?}",
        models
    );
}

#[test]
fn concurrent_finishes_do_not_lose_measurements() {
    // The same regression the Python client had: "find the end of the file,
    // write" is not atomic. Here the write is guarded by a Mutex and a single
    // write, but the test must catch it if someone later breaks it.
    let path = temp_spool("concurrent");
    let sp = Arc::new(Spool::new(&path));
    let mut handles = Vec::new();
    for i in 0..40u64 {
        let sp = Arc::clone(&sp);
        handles.push(thread::spawn(move || {
            sp.append(&rec(vec![
                ("model", Value::Str("gpt-5.6-sol".to_string())),
                ("input_tokens", Value::Int(i as i64)),
            ]));
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let recs = lines(&path);
    assert_eq!(
        recs.len(),
        40,
        "expected all 40 concurrent appends to survive, got {}",
        recs.len()
    );
    let mut got: Vec<i64> = recs
        .iter()
        .filter_map(|r| field(r, "input_tokens").and_then(|v| v.as_i64()))
        .collect();
    got.sort_unstable();
    for (i, v) in got.iter().enumerate() {
        assert_eq!(
            *v, i as i64,
            "a measurement was lost or duplicated: index {} = {}",
            i, v
        );
    }
}

#[test]
fn drains_itself_when_network_returns() {
    // The user who never calls flush_spool must also get their data out. We try
    // right after a successful call - because then we KNOW the network is up.
    let path = temp_spool("self-drain");
    let sp = Spool::new(&path);
    sp.append(&rec(vec![
        ("provider", Value::Str("openai".to_string())),
        ("model", Value::Str("gpt-5.6-sol".to_string())),
        ("mode", Value::Str("batch".to_string())),
        ("input_tokens", Value::Int(100)),
        ("output_tokens", Value::Null),
        ("status", Value::Str("completed".to_string())),
        ("started_at", Value::Str("2026-08-25T10:00:00Z".to_string())),
        ("ended_at", Value::Str("2026-08-25T10:04:00Z".to_string())),
    ]));

    let s = FakeServer::start();
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .token("tk_test")
            .timeout(2.0)
            .spool(&path),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();

    // The self-drain runs inside the start call's background thread, which
    // itself fires more background work; flush waits for the ones registered at
    // flush time, so we poll for the observable side effect.
    assert!(
        s.wait_for(
            || !s.calls_to("/v1/calls/complete", "POST").is_empty(),
            Duration::from_secs(3)
        ),
        "the spool did not drain itself after a successful call"
    );
    assert!(
        s.wait_for(
            || !std::path::Path::new(&path).exists(),
            Duration::from_secs(3)
        ),
        "the spool file should be gone after a self-drain"
    );
}
