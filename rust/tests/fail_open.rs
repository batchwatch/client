//! The most important requirement: a batchwatch outage must never stop the
//! user's job.
//!
//! The tests run against a port nobody listens on, and against a socket that
//! listens but never answers. Neither may be noticeable to the caller - neither
//! as an error nor as a wait that matters.

mod helper;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use batchwatch::{Advice, Batchwatch, DoneOpts, Options, TrackOpts};
use helper::{closed_port, BlackHole, FakeServer};

fn down_client(base: &str) -> Arc<Batchwatch> {
    Batchwatch::new(
        Options::default()
            .base_url(base)
            .timeout(0.5)
            .spool_disabled(),
    )
}

#[test]
fn track_does_not_fail_when_server_is_gone() {
    let bw = down_client(&closed_port());
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    // The caller's own "real" computation must run undisturbed.
    let result = 2 + 2;
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();
    assert_eq!(result, 4, "the caller's own work was disturbed");
}

#[test]
fn track_does_not_block_when_server_hangs() {
    let bh = BlackHole::start();
    let bw = down_client(&bh.url);

    let t0 = Instant::now();
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    let elapsed = t0.elapsed();

    // track()+done() are synchronous and must cost ~nothing: all network I/O is
    // on background threads.
    assert!(
        elapsed < Duration::from_millis(300),
        "track()+done() took {:?} on a hanging server - it blocked the caller",
        elapsed
    );
    bw.flush();
}

#[test]
fn callers_own_error_escapes_measure() {
    let bw = down_client(&closed_port());
    let ran: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let ran_c = Arc::clone(&ran);

    let result: Result<(), &str> = bw.measure(
        "gpt-5.6-sol",
        TrackOpts::default().input_tokens(10),
        move |_t| {
            ran_c.store(true, Ordering::SeqCst);
            Err("the caller's own error")
        },
    );

    assert_eq!(
        result,
        Err("the caller's own error"),
        "measure swallowed the caller's error"
    );
    assert!(ran.load(Ordering::SeqCst), "the block did not run");
    bw.flush();
}

#[test]
fn should_batch_returns_caller_fallback() {
    let bw = down_client(&closed_port());
    // The default fallback is false when we cannot answer.
    assert!(
        !bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")),
        "the default fallback must be false when we cannot answer"
    );
    // The caller's own fallback=true must come back.
    assert!(
        bw.should_batch(
            "gpt-5.6-sol",
            Advice::default().max_wait("15m").fallback(true)
        ),
        "the caller's fallback=true was not returned"
    );
    bw.flush();
}

#[test]
fn should_batch_holds_timeout_when_server_hangs() {
    let bh = BlackHole::start();
    let bw = down_client(&bh.url);

    let t0 = Instant::now();
    let got = bw.should_batch("gpt-5.6-sol", Advice::default());
    let elapsed = t0.elapsed();

    assert!(!got, "a hanging server must give the fallback (false)");
    // This is the one synchronous call, so it DOES wait - but only up to the
    // timeout, never the whole hang.
    assert!(
        elapsed < Duration::from_secs(3),
        "should_batch waited {:?} on a dead server",
        elapsed
    );
    bw.flush();
}

#[test]
fn advice_and_wait_now_return_none() {
    let bw = down_client(&closed_port());
    assert!(
        bw.advice("gpt-5.6-sol", &Advice::default()).is_none(),
        "advice must be None on a dead server"
    );
    assert!(
        bw.wait_now("gpt-5.6-sol", "", "").is_none(),
        "wait_now must be None on a dead server"
    );
    bw.flush();
}

#[test]
fn http_500_from_a_live_server_is_also_swallowed() {
    let s = FakeServer::start();
    s.set_reply("/v1", batchwatch::json::object(vec![]));
    s.set_status("/v1", 500);

    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .timeout(1.0)
            .spool_disabled(),
    );
    assert!(
        !bw.should_batch("gpt-5.6-sol", Advice::default()),
        "a 500 must give the fallback, not true"
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush(); // must not panic or hang
}

#[test]
fn disabled_sends_nothing() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .enabled(false)
            .spool_disabled(),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();
    // Give any (non-existent) background thread a short window.
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(
        s.all_calls().len(),
        0,
        "a disabled client sent requests, expected 0"
    );
}

/// The guard that gives all the tests above their teeth: a client that never
/// sent anything would also pass them all. This proves that the fake server
/// ACTUALLY sees the calls under a normal run.
#[test]
fn positive_control_server_is_otherwise_called() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(
        Options::default()
            .base_url(&s.url)
            .timeout(2.0)
            .spool_disabled(),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush();

    assert!(
        !s.calls_to("/v1/calls", "POST").is_empty(),
        "no POST /v1/calls reached the server"
    );
    assert!(
        !s.calls_to("/v1/calls/c_", "PATCH").is_empty(),
        "no PATCH /v1/calls/c_... reached the server"
    );
}
