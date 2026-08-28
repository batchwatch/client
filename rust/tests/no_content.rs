//! The client sends timestamps and token counts. Never a prompt, never a reply.
//!
//! And: `output_tokens` defaults to `null`, NEVER 0. Zero is a measurement,
//! absence is not, and the server prices them differently on purpose - output
//! costs five to six times as much as input, so a default of zero gives a
//! systematically too-low saving without anyone being able to see it.

mod helper;

use std::time::Duration;

use batchwatch::fields::{is_allowed, strip};
use batchwatch::json::{object, Value};
use batchwatch::{Advice, Batchwatch, DoneOpts, Options, TrackOpts};
use helper::{closed_port, field, lines, temp_spool, FakeServer};

const SECRET_PROMPT: &str = "SECRET-PROMPT-customer-record-ssn-0101781234";
const SECRET_COMPLETION: &str = "SECRET-COMPLETION-the-diagnosis-is-confidential";

fn up_client(base: &str) -> std::sync::Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .timeout(2.0)
            .spool_disabled(),
    )
}

#[test]
fn no_prompt_or_completion_leaves_the_machine() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    // The user's data, in the user's own code. It must never reach us.
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    let output = SECRET_COMPLETION.split('-').count() as u64;
    t.done(DoneOpts::default().output_tokens(output));
    bw.flush();

    let all = s.everything_we_received();
    assert!(
        !all.contains(SECRET_PROMPT),
        "the prompt leaked to the server"
    );
    assert!(
        !all.contains(SECRET_COMPLETION),
        "the reply leaked to the server"
    );

    // Positive control: the recorder WORKS. Without it the test above would
    // also pass if the client had not sent anything at all.
    assert!(
        all.contains("gpt-5.6-sol"),
        "positive control failed: the model name never reached the server"
    );
    assert!(
        all.contains("9720"),
        "positive control failed: the input token count never reached the server"
    );
}

#[test]
fn body_contains_only_allowlisted_fields() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    let t = bw.track(
        "gpt-5.6-sol",
        TrackOpts::default()
            .input_tokens(9720)
            .endpoint("/v1/chat/completions"),
    );
    t.done(DoneOpts::default().output_tokens(4519));
    bw.flush();

    let calls = s.calls_to("/v1/calls", "");
    assert!(!calls.is_empty(), "the client sent nothing - the test proves nothing");
    for c in &calls {
        if let Some(pairs) = c.object_pairs() {
            for (name, _) in &pairs {
                assert!(
                    is_allowed(name),
                    "the field {:?} was sent to {} but is not on the allowlist",
                    name,
                    c.path
                );
            }
        }
    }
}

#[test]
fn strip_drops_everything_outside_the_list() {
    // The unit test on the barrier itself.
    let got = strip(vec![
        ("model".to_string(), Value::Str("m".to_string())),
        ("prompt".to_string(), Value::Str(SECRET_PROMPT.to_string())),
        (
            "messages".to_string(),
            Value::Array(vec![object(vec![(
                "content",
                Value::Str(SECRET_COMPLETION.to_string()),
            )])]),
        ),
        ("input_tokens".to_string(), Value::Int(5)),
    ]);
    let want = vec![
        ("model".to_string(), Value::Str("m".to_string())),
        ("input_tokens".to_string(), Value::Int(5)),
    ];
    assert_eq!(got, want, "strip let something through");
}

#[test]
fn output_tokens_is_null_not_zero_when_unknown() {
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default()); // we do not know them
    bw.flush();

    let patch = s.calls_to("/v1/calls/c_", "PATCH");
    assert!(!patch.is_empty(), "no PATCH - nothing to prove");
    let pairs = patch
        .last()
        .unwrap()
        .object_pairs()
        .expect("the PATCH body was not an object");
    // The field must be present AND explicitly null - neither omitted nor 0.
    let v = field(&pairs, "output_tokens");
    assert!(
        v.is_some(),
        "output_tokens was omitted entirely; the server cannot tell absence from a missing field"
    );
    assert_eq!(
        v.unwrap(),
        &Value::Null,
        "output_tokens must be null when it is unknown"
    );
}

#[test]
fn output_tokens_zero_is_sent_as_zero() {
    // Zero is a valid measured number. We must not turn it into absence.
    let s = FakeServer::start();
    let bw = up_client(&s.url);

    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default().output_tokens(0));
    bw.flush();

    let patch = s.calls_to("/v1/calls/c_", "PATCH");
    assert!(!patch.is_empty(), "no PATCH");
    let pairs = patch.last().unwrap().object_pairs().unwrap();
    assert_eq!(
        field(&pairs, "output_tokens").unwrap(),
        &Value::Int(0),
        "explicit output_tokens=0 must be sent as 0"
    );
}

#[test]
fn advice_omits_output_tokens_when_not_given() {
    let s = FakeServer::start();
    s.set_reply(
        "/v1/should-i-batch",
        object(vec![("verdict", Value::Str("run_batch".to_string()))]),
    );

    let bw = up_client(&s.url);

    assert!(
        bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")),
        "expected run_batch -> true"
    );
    let last = s.calls_to("/v1/should-i-batch", "");
    let last_path = &last.last().unwrap().path;
    assert!(
        !last_path.contains("output_tokens"),
        "output_tokens must not be in the query when it is unknown: {}",
        last_path
    );
    assert!(
        last_path.contains("max_wait=15m"),
        "max_wait was not forwarded: {}",
        last_path
    );

    // Positive control on the query building itself.
    bw.advice("gpt-5.6-sol", &Advice::default().output_tokens(4519));
    let last2 = s.calls_to("/v1/should-i-batch", "");
    let last2_path = &last2.last().unwrap().path;
    assert!(
        last2_path.contains("output_tokens=4519"),
        "an explicit output_tokens must reach the query: {}",
        last2_path
    );
}

#[test]
fn a_spooled_measurement_also_has_null_on_disk() {
    let path = temp_spool("null-on-disk");
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&closed_port())
            .token("tk_test")
            .timeout(0.5)
            .spool(&path),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
    t.done(DoneOpts::default()); // unknown output token count
    bw.flush();

    let recs = lines(&path);
    assert_eq!(recs.len(), 1, "expected 1 spooled record, got {}", recs.len());
    let v = field(&recs[0], "output_tokens");
    assert!(v.is_some(), "output_tokens is missing in the spooled record");
    assert_eq!(
        v.unwrap(),
        &Value::Null,
        "spooled output_tokens must be null"
    );
}

/// The JSON writer must write `null` explicitly and NOT escape slashes -
/// byte-parity with the other clients. Confirms the requirement on the
/// serialization itself.
#[test]
fn json_writer_keeps_null_and_unescaped_slashes() {
    let v = object(vec![
        ("endpoint", Value::Str("/v1/chat/completions".to_string())),
        ("output_tokens", Value::Null),
    ]);
    let s = batchwatch::json::write(&v);
    assert_eq!(
        s, r#"{"endpoint":"/v1/chat/completions","output_tokens":null}"#,
        "the writer diverged from the shared format"
    );
    // And no wait sneaks in.
    let _ = Duration::from_millis(0);
}
