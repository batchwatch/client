//! Subscribing to outcome alerts from the client.
//!
//! The server route is per-key: all three calls carry the caller's Bearer token,
//! and without a key there is no one to bind the subscription to. That is why
//! THESE methods do NOT fail open like the measurement path - they return a clear
//! `BatchwatchAuthError`, so a user who thinks he subscribed is not left silently
//! without one.
//!
//! The response shapes here are taken verbatim from the documented contract on
//! `/v1/subscriptions`: POST returns the created row (with a plaintext secret
//! ONLY when the server made it up itself), GET wraps the list in
//! `{"subscriptions": [...]}`, DELETE answers `{id, revoked}`.

mod helper;

use std::sync::Arc;

use batchwatch::json::{object, Value};
use batchwatch::{Batchwatch, Options, Subscribe};
use helper::FakeServer;

const GENERATED_SECRET: &str = "whsec_the_server_made_this_one_up_once";

fn keyed_client(base: &str) -> Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .token("tk_test")
            .timeout(2.0)
            .spool_disabled(),
    )
}

fn subscribe_reply() -> Value {
    object(vec![
        ("id", Value::Int(5)),
        ("channel", Value::Str("webhook".to_string())),
        ("target", Value::Str("https://example.com/hook".to_string())),
        ("providers", Value::Array(vec![Value::Str("openai".to_string())])),
        ("models", Value::Null),
        ("min_severity", Value::Str("severe".to_string())),
        ("created_at", Value::Int(111)),
        ("has_secret", Value::Bool(true)),
        ("secret", Value::Str(GENERATED_SECRET.to_string())),
    ])
}

#[test]
fn subscribe_posts_the_path_and_body_and_returns_the_row() {
    let s = FakeServer::start();
    s.set_reply("/v1/subscriptions", subscribe_reply());
    let bw = keyed_client(&s.url);

    let r = bw
        .subscribe(
            Subscribe::new("webhook", "https://example.com/hook")
                .providers("openai")
                .min_severity("severe"),
        )
        .expect("subscribe raised without a key set")
        .expect("subscribe returned None");

    // We got the row back - including the one-time secret the server generated.
    assert_eq!(r.get("id").and_then(|v| v.as_i64()), Some(5));
    assert_eq!(r.get("secret").and_then(|v| v.as_str()), Some(GENERATED_SECRET));

    let calls = s.calls_to("/v1/subscriptions", "POST");
    assert_eq!(calls.len(), 1, "exactly one subscription was not POSTed");
    let k = &calls[0];
    assert_eq!(k.path, "/v1/subscriptions");
    assert_eq!(
        k.headers.get("authorization").map(|s| s.as_str()),
        Some("Bearer tk_test")
    );
    // The body is built ONLY from the fields that are set.
    let body = k.object_pairs().expect("subscribe body was not an object");
    assert_eq!(helper::field(&body, "channel").and_then(|v| v.as_str()), Some("webhook"));
    assert_eq!(
        helper::field(&body, "target").and_then(|v| v.as_str()),
        Some("https://example.com/hook")
    );
    assert_eq!(helper::field(&body, "providers").and_then(|v| v.as_str()), Some("openai"));
    assert_eq!(helper::field(&body, "min_severity").and_then(|v| v.as_str()), Some("severe"));
    assert!(helper::field(&body, "secret").is_none(), "sent a secret we were not given");
    assert!(helper::field(&body, "models").is_none(), "sent an unset models field");
}

#[test]
fn subscribe_slack_without_secret() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/subscriptions",
        object(vec![
            ("id", Value::Int(6)),
            ("channel", Value::Str("slack".to_string())),
            ("target", Value::Str("https://hooks.slack.com/x".to_string())),
            ("has_secret", Value::Bool(false)),
        ]),
    );
    let bw = keyed_client(&s.url);

    let r = bw
        .subscribe(Subscribe::new("slack", "https://hooks.slack.com/x"))
        .expect("subscribe raised")
        .expect("subscribe returned None");
    assert_eq!(r.get("channel").and_then(|v| v.as_str()), Some("slack"));

    // Slack never gets a secret - and we do not send the field either.
    let k = &s.calls_to("/v1/subscriptions", "POST")[0];
    let body = k.object_pairs().unwrap();
    assert_eq!(body.len(), 2, "slack subscribe sent more than channel+target");
    assert!(helper::field(&body, "secret").is_none());
}

#[test]
fn subscriptions_gets_the_list() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/subscriptions",
        object(vec![(
            "subscriptions",
            Value::Array(vec![
                object(vec![
                    ("id", Value::Int(1)),
                    ("channel", Value::Str("webhook".to_string())),
                    ("has_secret", Value::Bool(true)),
                ]),
                object(vec![
                    ("id", Value::Int(2)),
                    ("channel", Value::Str("slack".to_string())),
                    ("has_secret", Value::Bool(false)),
                ]),
            ]),
        )]),
    );
    let bw = keyed_client(&s.url);

    let subs = bw.subscriptions().expect("subscriptions raised with a key set");
    // The method unwraps {"subscriptions": [...]} and returns the list itself.
    let ids: Vec<i64> = subs
        .iter()
        .filter_map(|s| s.get("id").and_then(|v| v.as_i64()))
        .collect();
    assert_eq!(ids, vec![1, 2]);

    let calls = s.calls_to("/v1/subscriptions", "GET");
    assert_eq!(calls.len(), 1);
    assert_eq!(
        calls[0].headers.get("authorization").map(|s| s.as_str()),
        Some("Bearer tk_test")
    );
}

#[test]
fn subscriptions_empty_list_when_none_exist() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/subscriptions",
        object(vec![("subscriptions", Value::Array(vec![]))]),
    );
    let bw = keyed_client(&s.url);
    assert!(bw.subscriptions().unwrap().is_empty());
}

#[test]
fn unsubscribe_deletes_by_id() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/subscriptions/7",
        object(vec![("id", Value::Int(7)), ("revoked", Value::Bool(true))]),
    );
    let bw = keyed_client(&s.url);

    let r = bw.unsubscribe(7).expect("unsubscribe raised").expect("returned None");
    assert_eq!(r.get("id").and_then(|v| v.as_i64()), Some(7));
    assert!(r.get("revoked").map(|v| matches!(v, Value::Bool(true))).unwrap_or(false));

    let calls = s.calls_to("/v1/subscriptions/7", "DELETE");
    assert_eq!(calls.len(), 1, "exactly one DELETE was not sent");
    assert_eq!(calls[0].path, "/v1/subscriptions/7");
    assert_eq!(
        calls[0].headers.get("authorization").map(|s| s.as_str()),
        Some("Bearer tk_test")
    );
}

#[test]
fn without_a_token_it_raises_a_clear_error_and_does_not_call() {
    // No silent no-op: without a key the subscription is a lie, so we say it.
    let s = FakeServer::start();
    let bw = Batchwatch::new(
        Options::default().base_url(&s.url).timeout(2.0).spool_disabled(),
    ); // no token
    assert!(bw.token().is_none());

    assert!(bw
        .subscribe(Subscribe::new("webhook", "https://example.com/hook"))
        .is_err());
    assert!(bw.subscriptions().is_err());
    assert!(bw.unsubscribe(7).is_err());

    // And we never reached the network - the error fell before the call.
    assert!(s.all_calls().is_empty(), "a keyless subscription call reached the network");
}
