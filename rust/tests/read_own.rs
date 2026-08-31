//! Reading your own contributions and key status.
//!
//! `GET /v1/calls/mine` and `GET /v1/keys/current` are the readback for the
//! measurement path: there is no route to a single call by id, so `my_calls`
//! is how a caller confirms a measurement landed. Both are per-key. Like every
//! other read in this client they carry the caller's Bearer token, and without
//! one they do not call - they return `None`. The client returns the server's
//! row verbatim; nothing is renamed.
//!
//! The response shapes here are taken from the documented contract
//! (docs/api/ingest.md -> GET /v1/calls/mine, docs/api/keys.md ->
//! GET /v1/keys/current).

mod helper;

use std::sync::Arc;

use batchwatch::json::{object, Value};
use batchwatch::{Batchwatch, Options};
use helper::FakeServer;

fn keyed_client(base: &str) -> Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .token("tk_test")
            .timeout(2.0)
            .spool_disabled(),
    )
}

fn mine_reply() -> Value {
    object(vec![
        ("label", Value::Str("prod-pipeline".to_string())),
        ("count", Value::Int(1)),
        ("next", Value::Null),
        (
            "calls",
            Value::Array(vec![object(vec![
                ("id", Value::Str("c_684f85eb12f34bf3b365".to_string())),
                ("model", Value::Str("claude-haiku-4-5".to_string())),
                ("status", Value::Str("completed".to_string())),
                ("duration_s", Value::Int(2460)),
                ("excluded", Value::Bool(false)),
            ])]),
        ),
        (
            "note",
            Value::Str("Everything we hold that came from this key.".to_string()),
        ),
    ])
}

fn keys_current_reply() -> Value {
    object(vec![
        ("label", Value::Str("prod-pipeline".to_string())),
        ("tier", Value::Str("contributor".to_string())),
        ("contributing", Value::Bool(true)),
        ("recent_measurements", Value::Int(7)),
        ("required", Value::Int(5)),
        ("window_days", Value::Int(7)),
        ("delayed_by_s", Value::Int(300)),
        ("live", Value::Bool(false)),
        (
            "quota",
            object(vec![
                ("calls_used", Value::Int(0)),
                ("calls_limit", Value::Int(10000)),
                ("calls_left", Value::Int(10000)),
                ("window", Value::Str("7 days".to_string())),
            ]),
        ),
    ])
}

#[test]
fn my_calls_gets_the_path_with_auth_and_returns_the_row_verbatim() {
    let s = FakeServer::start();
    s.set_reply("/v1/calls/mine", mine_reply());
    let bw = keyed_client(&s.url);

    let r = bw.my_calls(0, 0).expect("my_calls returned None");
    // The row is untouched - keys are not renamed.
    assert_eq!(r.get("count").and_then(|v| v.as_i64()), Some(1));
    assert!(r.get("next").map(|v| matches!(v, Value::Null)).unwrap_or(false));
    assert_eq!(
        r.get("calls")
            .and_then(|c| match c {
                Value::Array(a) => a.first(),
                _ => None,
            })
            .and_then(|row| row.get("model"))
            .and_then(|v| v.as_str()),
        Some("claude-haiku-4-5")
    );

    let calls = s.calls_to("/v1/calls/mine", "GET");
    assert_eq!(calls.len(), 1, "exactly one GET /v1/calls/mine was not sent");
    assert_eq!(calls[0].path, "/v1/calls/mine"); // no query when both are 0
    assert_eq!(
        calls[0].headers.get("authorization").map(|s| s.as_str()),
        Some("Bearer tk_test")
    );
}

#[test]
fn my_calls_passes_after_and_limit_as_query() {
    let s = FakeServer::start();
    s.set_reply("/v1/calls/mine", mine_reply());
    let bw = keyed_client(&s.url);

    bw.my_calls(1787666964, 100);

    let path = &s.calls_to("/v1/calls/mine", "GET")[0].path;
    assert!(path.contains("after=1787666964"), "missing after: {}", path);
    assert!(path.contains("limit=100"), "missing limit: {}", path);
}

#[test]
fn key_status_gets_the_path_with_auth_and_returns_the_row_verbatim() {
    let s = FakeServer::start();
    s.set_reply("/v1/keys/current", keys_current_reply());
    let bw = keyed_client(&s.url);

    let r = bw.key_status().expect("key_status returned None");
    assert_eq!(r.get("tier").and_then(|v| v.as_str()), Some("contributor"));
    assert_eq!(
        r.get("contributing")
            .map(|v| matches!(v, Value::Bool(true)))
            .unwrap_or(false),
        true
    );
    assert_eq!(
        r.get("quota")
            .and_then(|q| q.get("calls_left"))
            .and_then(|v| v.as_i64()),
        Some(10000)
    );

    let calls = s.calls_to("/v1/keys/current", "GET");
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].headers.get("authorization").map(|s| s.as_str()),
        Some("Bearer tk_test")
    );
}

#[test]
fn without_a_token_both_return_none_and_do_not_call() {
    let s = FakeServer::start();
    s.set_reply("/v1/calls/mine", mine_reply());
    s.set_reply("/v1/keys/current", keys_current_reply());
    // No token on this client.
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());

    assert!(bw.my_calls(0, 0).is_none());
    assert!(bw.key_status().is_none());

    // The absence of a key fell before any network call.
    assert!(s.all_calls().is_empty(), "a keyless read reached the network");
}
