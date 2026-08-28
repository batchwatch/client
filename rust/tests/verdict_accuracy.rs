//! Udfaldsmaaling (#101): raadet vi gav haeftes paa den senere afslutning.
//!
//! Saa serveren senere kan vise "vores p90 holdt X% af tiden", skal klienten
//! huske hvad den anbefalede - og haefte det paa afslutningen af det SAMME
//! job. Korrelationen er en dokumenteret tilnaermelse: seneste-raad-pr-model.
//!
//! Ingen ny PII: kun modellen, tiderne vi allerede sender, og de tal vi selv
//! fik tilbage fra serveren. Har vi intet raad, haefter vi ingenting - og slet
//! ikke et opfundet nul.

mod helper;

use std::sync::Arc;

use batchwatch::fields::{is_allowed, sekunder};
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

/// Serverens should-i-batch-svar med rigtige percentiler at citere.
fn advice_svar() -> Value {
    object(vec![
        ("verdict", Value::Str("run_batch".to_string())),
        ("p50_s", Value::Float(1234.0)),
        ("p90_s", Value::Float(5678.0)),
        ("p95_s", Value::Float(9000.0)),
    ])
}

fn last_patch(s: &FakeServer) -> Vec<(String, Value)> {
    let calls: Vec<Captured> = s.calls_to("/v1/calls/c_", "PATCH");
    let last = calls.last().expect("ingen afslutning fanget - testen beviser intet");
    last.object_pairs().expect("afslutningskroppen var ikke et objekt")
}

#[test]
fn completion_carries_advice_after_should_batch() {
    let s = FakeServer::start();
    s.set_reply("/v1/should-i-batch", advice_svar());
    let bw = up_client(&s.url);

    assert!(bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")));

    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let krop = last_patch(&s);
    assert_eq!(field(&krop, "acted_verdict"), Some(&Value::Bool(true)));
    assert_eq!(field(&krop, "deadline_s").and_then(|v| v.as_f64()), Some(900.0));
    assert_eq!(field(&krop, "quoted_p90_s").and_then(|v| v.as_f64()), Some(5678.0));
    assert_eq!(field(&krop, "quoted_p50_s").and_then(|v| v.as_f64()), Some(1234.0));
}

#[test]
fn completion_without_prior_advice_carries_nothing() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    // Intet should_batch for denne model foerst.
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let krop = last_patch(&s);
    for felt in ["acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"] {
        assert!(field(&krop, felt).is_none(), "haeftede {} uden noget raad", felt);
    }
}

#[test]
fn advice_is_per_model() {
    let s = FakeServer::start();
    s.set_reply("/v1/should-i-batch", advice_svar());
    let bw = up_client(&s.url);

    bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m"));

    // Afslut en HELT anden model - den har intet raad.
    let t = bw.track("claude-4-haiku", TrackOpts::default().input_tokens(100));
    t.done(DoneOpts::default().output_tokens(50));
    bw.flush();

    let krop = last_patch(&s);
    assert!(
        field(&krop, "acted_verdict").is_none(),
        "raadet laekkede paa tvaers af modeller"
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

    let krop = last_patch(&s);
    assert_eq!(field(&krop, "acted_verdict"), Some(&Value::Bool(false)));
    assert_eq!(field(&krop, "deadline_s").and_then(|v| v.as_f64()), Some(300.0));
    assert_eq!(field(&krop, "quoted_p90_s").and_then(|v| v.as_f64()), Some(34.0));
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

    let krop = last_patch(&s);
    assert_eq!(field(&krop, "acted_verdict"), Some(&Value::Bool(true)));
    assert_eq!(field(&krop, "quoted_p50_s").and_then(|v| v.as_f64()), Some(7.0));
    assert!(
        field(&krop, "quoted_p90_s").is_none(),
        "opfandt en manglende p90"
    );
}

#[test]
fn sekunder_reads_units_else_none() {
    assert_eq!(sekunder("15m"), Some(900.0));
    assert_eq!(sekunder("1h"), Some(3600.0));
    assert_eq!(sekunder("30s"), Some(30.0));
    assert_eq!(sekunder("2d"), Some(172800.0));
    assert_eq!(sekunder("45"), Some(45.0)); // blankt tal = sekunder
    assert_eq!(sekunder(""), None);
    assert_eq!(sekunder("vroevl"), None); // uforstaaeligt -> None, ikke gaet
}

#[test]
fn advice_fields_are_allowlisted() {
    for felt in ["acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"] {
        assert!(is_allowed(felt), "{} er ikke paa tilladelseslisten", felt);
    }
}
