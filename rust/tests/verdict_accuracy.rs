//! Verdict-accuracy measurement (#101): the advice we gave is attached to the
//! later completion.
//!
//! So the server can later show "our p90 held X% of the time", the client must
//! remember what it recommended - and attach it to the completion of the SAME
//! job. The correlation is a documented approximation: last-advice-per-model.
//!
//! No new PII: only the model, the times we already send, and the numbers we
//! ourselves got back from the server. If we have no advice, we attach nothing -
//! and certainly not an invented zero.

mod helper;

use std::sync::Arc;

use batchwatch::fields::{is_allowed, parse_seconds};
use batchwatch::json::{object, Value};
use batchwatch::{Advice, Batchwatch, DoneOpts, Options, TrackOpts};
use helper::{field, Captured, FakeServer};

fn up_client(base: &str) -> Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .timeout(2.0)
            .spool_disabled(),
    )
}

/// The server's should-i-batch reply with real percentiles to quote.
fn advice_reply() -> Value {
    object(vec![
        ("verdict", Value::Str("run_batch".to_string())),
        ("p50_s", Value::Float(1234.0)),
        ("p90_s", Value::Float(5678.0)),
        ("p95_s", Value::Float(9000.0)),
    ])
}

fn last_patch(s: &FakeServer) -> Vec<(String, Value)> {
    let calls: Vec<Captured> = s.calls_to("/v1/calls/c_", "PATCH");
    let last = calls.last().expect("no completion captured - the test proves nothing");
    last.object_pairs().expect("the completion body was not an object")
}

#[test]
fn completion_carries_advice_after_should_batch() {
    let s = FakeServer::start();
    s.set_reply("/v1/should-i-batch", advice_reply());
    let bw = up_client(&s.url);

    assert!(bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")));

    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let body = last_patch(&s);
    assert_eq!(field(&body, "acted_verdict"), Some(&Value::Bool(true)));
    assert_eq!(field(&body, "deadline_s").and_then(|v| v.as_f64()), Some(900.0));
    assert_eq!(field(&body, "quoted_p90_s").and_then(|v| v.as_f64()), Some(5678.0));
    assert_eq!(field(&body, "quoted_p50_s").and_then(|v| v.as_f64()), Some(1234.0));
}

#[test]
fn completion_without_prior_advice_carries_nothing() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    // No should_batch for this model first.
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let body = last_patch(&s);
    for field_name in ["acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"] {
        assert!(field(&body, field_name).is_none(), "attached {} without any advice", field_name);
    }
}

#[test]
fn advice_is_per_model() {
    let s = FakeServer::start();
    s.set_reply("/v1/should-i-batch", advice_reply());
    let bw = up_client(&s.url);

    bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m"));

    // Complete a COMPLETELY different model - it has no advice.
    let t = bw.track("claude-4-haiku", TrackOpts::default().input_tokens(100));
    t.done(DoneOpts::default().output_tokens(50));
    bw.flush();

    let body = last_patch(&s);
    assert!(
        field(&body, "acted_verdict").is_none(),
        "the advice leaked across models"
    );
}

#[test]
fn run_sync_gives_acted_verdict_false() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/should-i-batch",
        object(vec![
            ("verdict", Value::Str("run_sync".to_string())),
            ("p50_s", Value::Float(12.0)),
            ("p90_s", Value::Float(34.0)),
        ]),
    );
    let bw = up_client(&s.url);

    assert!(!bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("5m")));

    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();

    let body = last_patch(&s);
    assert_eq!(field(&body, "acted_verdict"), Some(&Value::Bool(false)));
    assert_eq!(field(&body, "deadline_s").and_then(|v| v.as_f64()), Some(300.0));
    assert_eq!(field(&body, "quoted_p90_s").and_then(|v| v.as_f64()), Some(34.0));
}

#[test]
fn missing_percentile_is_dropped_not_invented() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/should-i-batch",
        object(vec![
            ("verdict", Value::Str("run_batch".to_string())),
            ("p50_s", Value::Float(7.0)),
        ]),
    );
    let bw = up_client(&s.url);

    bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m"));
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let body = last_patch(&s);
    assert_eq!(field(&body, "acted_verdict"), Some(&Value::Bool(true)));
    assert_eq!(field(&body, "quoted_p50_s").and_then(|v| v.as_f64()), Some(7.0));
    assert!(
        field(&body, "quoted_p90_s").is_none(),
        "invented a missing p90"
    );
}

#[test]
fn parse_seconds_reads_units_else_none() {
    assert_eq!(parse_seconds("15m"), Some(900.0));
    assert_eq!(parse_seconds("1h"), Some(3600.0));
    assert_eq!(parse_seconds("30s"), Some(30.0));
    assert_eq!(parse_seconds("2d"), Some(172800.0));
    assert_eq!(parse_seconds("45"), Some(45.0)); // a bare number = seconds
    assert_eq!(parse_seconds(""), None);
    assert_eq!(parse_seconds("nonsense"), None); // unintelligible -> None, not a guess
}

#[test]
fn advice_fields_are_allowlisted() {
    for field_name in ["acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"] {
        assert!(is_allowed(field_name), "{} is not on the allowlist", field_name);
    }
}
