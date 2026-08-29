//! The idempotency key on submission (#30).
//!
//! WHAT IS TESTED: the dataset does not count the same job twice because a
//! client dies and replays its spool.
//!
//! The server dedups on an Idempotency-Key. The guard works ONLY if the replay
//! carries the SAME key as the first attempt. A fresh key per submission would
//! give two different keys -> no dedup -> the bug is not fixed. So: (a) the key
//! is SET on the write, and (b) it is the SAME when the record is sent again
//! from the spool.

mod helper;

use std::fs;

use batchwatch::fields::{idem_complete, idem_start};
use batchwatch::json::{self, Value};
use batchwatch::{Batchwatch, DoneOpts, Options, TrackOpts};
use helper::{closed_port, lines, temp_spool, FakeServer};

fn key_of(c: &helper::Captured) -> Option<String> {
    c.headers.get("idempotency-key").cloned()
}

#[test]
fn start_call_carries_idempotency_key() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0));
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let start = s.calls_to("/v1/calls", "POST");
    assert!(!start.is_empty(), "no POST /v1/calls");
    let key = key_of(start.last().unwrap()).expect("the start call sent no idempotency-key");
    assert!(key.starts_with("bw-start-"), "unexpected start key: {}", key);
}

#[test]
fn complete_fallback_carries_key() {
    // No "id" in the /v1/calls reply -> the client falls back to complete.
    let s = FakeServer::start();
    s.set_reply("/v1/calls", Value::Object(vec![]));
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0));
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let comp = s.calls_to("/v1/calls/complete", "POST");
    assert!(!comp.is_empty(), "no complete fallback");
    let key = key_of(comp.last().unwrap()).expect("complete sent no idempotency-key");
    assert!(key.starts_with("bw-complete-"), "unexpected complete key: {}", key);
}

#[test]
fn replay_from_spool_carries_same_key() {
    // The core of #30. A record that sits in the spool and is sent twice must
    // carry the SAME key both times, otherwise the server does not dedup.
    let path = temp_spool("replay-same-key");
    let down = Batchwatch::new(
        Options::default()
            .base_url(&closed_port())
            .token("tk_test")
            .timeout(0.5)
            .spool(&path),
    );
    let t = down.track("gpt-5.6-sol", TrackOpts::default().input_tokens(100));
    t.done(DoneOpts::default().output_tokens(40));
    down.flush();
    let recs = lines(&path);
    assert_eq!(recs.len(), 1, "the measurement did not reach the spool");

    let want = idem_complete(&recs).expect("could not derive key");
    assert!(want.starts_with("bw-complete-"));

    let s = FakeServer::start();
    let up = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .token("tk_test")
            .timeout(2.0)
            .spool(&path),
    );
    assert_eq!(up.flush_spool(None), 1);
    let got1 = key_of(s.calls_to("/v1/calls/complete", "POST").last().unwrap()).unwrap();
    assert_eq!(got1, want, "the first replay used a different key than derived");

    // ANOTHER client replays the SAME record (the first reply was lost, so the
    // record is still there). The key must be the same.
    let path2 = temp_spool("replay-same-key-2");
    let line = json::write(&Value::Object(recs[0].clone()));
    fs::write(&path2, format!("{}\n", line)).expect("seed spool2");
    let again = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .token("tk_test")
            .timeout(2.0)
            .spool(&path2),
    );
    assert_eq!(again.flush_spool(None), 1);
    let got2 = key_of(s.calls_to("/v1/calls/complete", "POST").last().unwrap()).unwrap();
    assert_eq!(got2, got1, "#30 not fixed: the replay used a different key");
}

#[test]
fn key_is_deterministic_and_server_safe() {
    let rec: Vec<(String, Value)> = vec![
        ("provider".to_string(), Value::Str("openai".to_string())),
        ("model".to_string(), Value::Str("gpt-5.6-sol".to_string())),
        ("mode".to_string(), Value::Str("batch".to_string())),
        ("started_at".to_string(), Value::Str("2026-08-25T10:00:00Z".to_string())),
        ("ended_at".to_string(), Value::Str("2026-08-25T10:04:00Z".to_string())),
        ("status".to_string(), Value::Str("completed".to_string())),
    ];
    assert_eq!(idem_start(&rec), idem_start(&rec.clone()));
    let group = vec![rec.clone()];
    assert_eq!(idem_complete(&group), idem_complete(&group.clone()));

    let keys = [idem_start(&rec), idem_complete(&group).unwrap()];
    for k in &keys {
        assert!(!k.is_empty() && k.len() <= 255, "key length out of bounds");
        for c in k.chars() {
            assert!(
                (c as u32) >= 0x20 && (c as u32) != 0x7f,
                "the key has a control char: {:?}",
                k
            );
        }
    }
}

#[test]
fn distinct_same_second_measurements_get_different_start_keys() {
    // Regression for the live 409 body_differs collision: started_at is
    // second-resolution, so two DISTINCT same-second measurements of the same
    // provider+model must NOT share a start key, or the server refuses the
    // second write and it is lost. Same key + different body is exactly what the
    // server rejects.
    let rec = |input_tokens: i64| -> Vec<(String, Value)> {
        vec![
            ("provider".to_string(), Value::Str("openai".to_string())),
            ("model".to_string(), Value::Str("gpt-5.6-sol".to_string())),
            ("mode".to_string(), Value::Str("batch".to_string())),
            ("started_at".to_string(), Value::Str("2026-08-25T10:00:00Z".to_string())),
            ("input_tokens".to_string(), Value::Int(input_tokens)),
        ]
    };

    let ka = idem_start(&rec(100));
    let kb = idem_start(&rec(999));
    assert!(
        ka.starts_with("bw-start-") && kb.starts_with("bw-start-"),
        "keys lost the readable prefix: {} / {}",
        ka,
        kb
    );
    assert_ne!(
        ka, kb,
        "two distinct same-second measurements shared a start key ({}) - the \
         server would 409 the second and drop it",
        ka
    );

    // An identical body still hashes to the same key (retry / replay dedup).
    assert_eq!(
        idem_start(&rec(100)),
        ka,
        "an identical body produced a different key - dedup would break"
    );
}
