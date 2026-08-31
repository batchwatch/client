//! The deadline guard (#178): shift a job to sync when it hits the deadline.
//!
//! The high-level `bw.batch(...)` job takes two callables - the batch-create and
//! the synchronous fallback - and runs them itself. If the batch does not finish
//! by the deadline, the guard cancels it, runs the fallback, returns that result,
//! and reports the outcome down the existing #101 accuracy path.
//!
//! The tests use a FAKE batch handle we control, so we can make a batch that
//! never completes (the deadline must fire) or completes on the Nth poll (it must
//! not). The outcome report lands on the real loopback server the other tests
//! use, so we assert it on the bytes the server actually received.

mod helper;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use batchwatch::fields::parse_seconds;
use batchwatch::json::Value;
use batchwatch::{BatchHandle, BatchJobError, BatchOpts, Batchwatch, Options};
use helper::{field, Captured, FakeServer};

/// A provider batch handle we can drive. Completes after `completes_after` poll
/// calls (`None` -> never); until then it reports `in_progress`. `cancel()`
/// records that it was called.
#[derive(Clone)]
struct FakeBatch {
    polls: Arc<AtomicU64>,
    completes_after: Option<u64>,
    final_status: String,
    cancelled: Arc<AtomicBool>,
}

impl FakeBatch {
    fn new(completes_after: Option<u64>) -> Self {
        FakeBatch {
            polls: Arc::new(AtomicU64::new(0)),
            completes_after,
            final_status: "completed".to_string(),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
    fn with_status(completes_after: Option<u64>, status: &str) -> Self {
        let mut b = Self::new(completes_after);
        b.final_status = status.to_string();
        b
    }
    fn status_now(&self) -> String {
        if self.cancelled.load(Ordering::SeqCst) {
            return "cancelled".to_string();
        }
        match self.completes_after {
            Some(n) if self.polls.load(Ordering::SeqCst) >= n => self.final_status.clone(),
            _ => "in_progress".to_string(),
        }
    }
    /// Count one poll (the read the default poll hook does) and report terminal.
    fn poll_step(&self) -> bool {
        self.polls.fetch_add(1, Ordering::SeqCst);
        is_terminal(&self.status_now())
    }
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

impl BatchHandle for FakeBatch {
    fn status(&self) -> &str {
        // The tests wire an explicit poll hook (stepping needs to count reads),
        // but the default cancel hook does read this trait's cancel().
        "in_progress"
    }
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }
}

fn is_terminal(status: &str) -> bool {
    matches!(
        status,
        "completed" | "complete" | "succeeded" | "success" | "failed" | "error"
            | "errored" | "expired" | "cancelled" | "canceled" | "ended"
    )
}

fn is_success(status: &str) -> bool {
    matches!(status, "completed" | "complete" | "succeeded" | "success" | "ended")
}

/// Build BatchOpts wired to a fake batch's poll/succeeded hooks. The default
/// cancel/result hooks are left in place unless a test overrides them.
fn opts_for(batch: &FakeBatch) -> BatchOpts<FakeBatch> {
    let b_poll = batch.clone();
    let b_ok = batch.clone();
    BatchOpts::default()
        .poll(move |_h| b_poll.poll_step())
        .succeeded(move |_h| is_success(&b_ok.status_now()))
        .use_p50_cadence(false)
}

/// The last completion measurement the server received (a PATCH to /v1/calls/<id>).
fn outcome(s: &FakeServer) -> Option<Vec<(String, Value)>> {
    let patches: Vec<Captured> = s.calls_to("/v1/calls/c_", "PATCH");
    patches.last().and_then(|c| c.object_pairs())
}

// --------------------------------------------------------------- duration parse

#[test]
fn deadline_parses_duration_strings() {
    assert_eq!(parse_seconds("15m"), Some(900.0));
    assert_eq!(parse_seconds("6h"), Some(21600.0));
    assert_eq!(parse_seconds("30s"), Some(30.0));
    assert_eq!(parse_seconds("2d"), Some(172800.0));
    assert_eq!(parse_seconds("45"), Some(45.0)); // a bare number is seconds
}

#[test]
fn an_unparseable_deadline_is_no_guard_not_a_guess() {
    // Rule #30: we will not blow a deadline the caller never actually set.
    assert_eq!(parse_seconds("fifteen minutes"), None);
    assert_eq!(parse_seconds(""), None);
}

// ------------------------------------------------------------ completes in time

#[test]
fn completes_in_time_returns_the_batch_result_no_fallback() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::new(Some(1)); // done on the first poll
    let fallback_ran = Arc::new(AtomicU64::new(0));
    let fr = Arc::clone(&fallback_ran);

    let mut job = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch).deadline("15m").on_deadline(move || {
            fr.fetch_add(1, Ordering::SeqCst);
            Ok(FakeBatch::with_status(Some(0), "SYNC"))
        }),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    let result = job.result().unwrap();

    assert_eq!(result.status_now(), "completed", "should hand back the completed batch handle");
    assert_eq!(fallback_ran.load(Ordering::SeqCst), 0, "the fallback ran when the batch was fine");
    assert!(!batch.is_cancelled(), "cancelled a batch that completed in time");
    assert!(!job.fell_back());
}

#[test]
fn completes_in_time_reports_a_run_batch_hit() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::new(Some(1));

    let mut job = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch)
            .deadline("15m")
            .on_deadline(|| Ok(FakeBatch::with_status(Some(0), "SYNC"))),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();
    bw.flush();

    let body = outcome(&s).expect("no outcome reported - the test proves nothing");
    assert_eq!(field(&body, "acted_verdict"), Some(&Value::Bool(true)));
    assert_eq!(field(&body, "deadline_s").and_then(|v| v.as_f64()), Some(900.0));
}

// ------------------------------------------------------------------- deadline

#[test]
fn deadline_fires_cancels_runs_fallback_returns_its_result() {
    // The core case: the batch never completes, so within the deadline the guard
    // cancels it, runs on_deadline, and returns the fallback's result. Real time
    // here (no clock seam), but a tiny deadline and tiny floor keep it fast.
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::new(None); // never completes

    let mut job = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch)
            .deadline("0.2s")
            .poll_base(0.05)
            .poll_floor(0.05)
            .poll_jitter(0.0)
            .on_deadline(|| Ok(FakeBatch::with_status(Some(0), "SYNC-FALLBACK"))),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    let result = job.result().unwrap();

    assert_eq!(result.status_now(), "SYNC-FALLBACK", "did not return the fallback");
    assert!(batch.is_cancelled(), "the batch was not cancelled on fallback");
    assert!(job.fell_back());
}

#[test]
fn deadline_fallback_reports_a_run_sync_outcome() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::new(None);

    let mut job = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch)
            .deadline("0.2s")
            .poll_base(0.05)
            .poll_floor(0.05)
            .poll_jitter(0.0)
            .on_deadline(|| Ok(FakeBatch::with_status(Some(0), "SYNC"))),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();
    bw.flush();

    let body = outcome(&s).expect("no outcome reported on fallback");
    assert_eq!(field(&body, "acted_verdict"), Some(&Value::Bool(false)), "a fallback is a run_sync outcome");
    assert_eq!(field(&body, "deadline_s").and_then(|v| v.as_f64()), Some(0.2), "the deadline the guard used is reported");
}

#[test]
fn a_failed_batch_falls_back_too() {
    // A batch that reaches a terminal state without SUCCEEDING (failed/expired)
    // still needs an answer, so it falls back the same as a timeout.
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::with_status(Some(1), "failed");

    let mut job = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch)
            .deadline("15m")
            .on_deadline(|| Ok(FakeBatch::with_status(Some(0), "SYNC-AFTER-FAIL"))),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    let result = job.result().unwrap();

    assert_eq!(result.status_now(), "SYNC-AFTER-FAIL");
    assert!(job.fell_back());
}

// --------------------------------------------------------------------- misuse

#[test]
fn result_before_submit_is_a_loud_error() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job: batchwatch::BatchJob<FakeBatch> = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default().deadline("15m").on_deadline(|| Ok(FakeBatch::new(Some(0)))),
    );
    assert!(job.result().is_err(), "result() before submit() should error");
}

#[test]
fn deadline_with_no_fallback_is_a_loud_error() {
    // If the deadline can fire but there is nothing to fall back to, say so - a
    // silent no-op would strand the caller.
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::new(None);

    let mut job: batchwatch::BatchJob<FakeBatch> = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch)
            .deadline("0.1s")
            .poll_base(0.02)
            .poll_floor(0.02)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    assert!(job.result().is_err(), "a fired deadline with no on_deadline should error");
}

#[test]
fn double_submit_is_a_loud_error() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job: batchwatch::BatchJob<FakeBatch> = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default().on_deadline(|| Ok(FakeBatch::new(Some(1)))),
    );
    job.submit::<_, BatchJobError>(|| Ok(FakeBatch::new(Some(1)))).unwrap();
    assert!(
        job.submit::<_, BatchJobError>(|| Ok(FakeBatch::new(Some(1)))).is_err(),
        "a second submit() should error"
    );
}

// ------------------------------------------------------------------ idempotency

#[test]
fn result_is_idempotent() {
    // A second result() returns the same answer without re-waiting or
    // re-reporting.
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::new(None);
    let fallback_calls = Arc::new(AtomicU64::new(0));
    let fc = Arc::clone(&fallback_calls);

    let mut job = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch)
            .deadline("0.2s")
            .poll_base(0.05)
            .poll_floor(0.05)
            .poll_jitter(0.0)
            .on_deadline(move || {
                fc.fetch_add(1, Ordering::SeqCst);
                Ok(FakeBatch::with_status(Some(0), "SYNC"))
            }),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    let first = job.result().unwrap();
    let second = job.result().unwrap();

    assert_eq!(first.status_now(), "SYNC");
    assert_eq!(second.status_now(), "SYNC");
    assert_eq!(fallback_calls.load(Ordering::SeqCst), 1, "the fallback ran twice - result() re-ran");
}

// ------------------------------------------------------------- no payload leaks

#[test]
fn the_job_never_sends_the_payload() {
    // The whole promise: the caller's payload never leaves the machine. The create
    // callable builds a body full of 'secret'; nothing the server sees may contain
    // it.
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = FakeBatch::new(None);

    let mut job = bw.batch(
        "gpt-5.6-sol",
        opts_for(&batch)
            .deadline("0.2s")
            .poll_base(0.05)
            .poll_floor(0.05)
            .poll_jitter(0.0)
            .on_deadline(|| Ok(FakeBatch::with_status(Some(0), "SECRET-FALLBACK-RESULT"))),
    );
    job.submit::<_, BatchJobError>(|| {
        // A realistic provider call the client never inspects.
        let _payload = "SECRET-PROMPT-DO-NOT-LEAK";
        Ok(batch.clone())
    })
    .unwrap();
    job.result().unwrap();
    bw.flush();

    let received = s.everything_we_received();
    assert!(!received.contains("SECRET-PROMPT-DO-NOT-LEAK"), "the prompt leaked");
    assert!(!received.contains("SECRET-FALLBACK-RESULT"), "the fallback result leaked");
    // positive control: the model DID go out, so this test is not vacuous.
    assert!(received.contains("gpt-5.6-sol"));
}

#[test]
fn default_cancel_and_poll_duck_type_a_plain_object() {
    // The card example wires no poll/cancel: the defaults must work against a
    // plain handle that just carries .status() and .cancel(). We use the built-in
    // Handle here, and drive it to terminal via a poll that never says done, so
    // the deadline fires and the default cancel must land.
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let batch = batchwatch::Handle::new("in_progress"); // .status() + .cancel() only

    let mut job = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default()
            .deadline("0.2s")
            .poll_base(0.05)
            .poll_floor(0.05)
            .poll_jitter(0.0)
            .use_p50_cadence(false)
            .on_deadline(|| Ok(batchwatch::Handle::new("SYNC"))),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    let result = job.result().unwrap();

    assert_eq!(result.status(), "SYNC");
    assert!(batch.cancelled(), "the default cancel hook did not fire");
}
