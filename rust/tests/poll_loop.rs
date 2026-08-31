//! The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.
//!
//! The client owns the wait so the caller does not rewrite the same sleep/backoff
//! loop everyone else does. `result()` polls with exponential backoff and jitter,
//! never faster than a rate-limit floor, never slower than a ceiling, and seeds
//! the first interval from the model's own measured p50 when batchwatch can tell
//! us one.
//!
//! These tests pin the SCHEDULE with a fake clock, a fake sleep and a fake rng -
//! no real sleeps at all - so the poll count for an N-minute job is deterministic
//! and asserted. The cadence, the no-data fallback and the fail-open path each
//! get their own test, and expiry is proven a distinct terminal state.

mod helper;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use batchwatch::json::{object, Value};
use batchwatch::{BatchHandle, BatchJobError, BatchOpts, Batchwatch, Options, PollState};
use helper::{closed_port, FakeServer};

/// A monotonic clock we advance ourselves. `sleep` moves it forward. The job
/// reads time only through its `clock` / `sleep` seams, so a test that owns both
/// owns the whole schedule with no real time passing.
#[derive(Clone)]
struct FakeClock {
    t: Arc<Mutex<f64>>,
    sleeps: Arc<Mutex<Vec<f64>>>,
}

impl FakeClock {
    fn new() -> Self {
        FakeClock {
            t: Arc::new(Mutex::new(0.0)),
            sleeps: Arc::new(Mutex::new(Vec::new())),
        }
    }
    fn now(&self) -> f64 {
        *self.t.lock().unwrap()
    }
    fn sleep(&self, s: f64) {
        self.sleeps.lock().unwrap().push(s);
        *self.t.lock().unwrap() += s;
    }
    fn sleeps(&self) -> Vec<f64> {
        self.sleeps.lock().unwrap().clone()
    }
}

/// A handle that turns terminal after a fixed number of POLLS. Unlike wall-clock
/// completion, it completes on the Nth *look*, so with a fake clock we can say
/// "the batch finishes after 6 polls" and count exactly how many requests a real
/// provider would have seen.
#[derive(Clone)]
struct SteppingBatch {
    polls: Arc<AtomicU64>,
    done_after: u64,
    final_status: String,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

impl SteppingBatch {
    fn new(done_after: u64) -> Self {
        SteppingBatch {
            polls: Arc::new(AtomicU64::new(0)),
            done_after,
            final_status: "completed".to_string(),
            cancelled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }
    fn with_status(done_after: u64, status: &str) -> Self {
        let mut b = Self::new(done_after);
        b.final_status = status.to_string();
        b
    }
    /// The status right now, given the polls seen so far.
    fn status_now(&self) -> String {
        if self.cancelled.load(Ordering::SeqCst) {
            return "cancelled".to_string();
        }
        if self.polls.load(Ordering::SeqCst) >= self.done_after {
            self.final_status.clone()
        } else {
            "in_progress".to_string()
        }
    }
    /// Count one poll (the read a real provider would see) and report terminal.
    fn poll_step(&self) -> bool {
        self.polls.fetch_add(1, Ordering::SeqCst);
        is_terminal(&self.status_now())
    }
}

impl BatchHandle for SteppingBatch {
    fn status(&self) -> &str {
        // Not used by these tests (the poll hook drives stepping), but the trait
        // requires it. A best-effort snapshot is not stable across polls, so the
        // tests always wire an explicit poll hook.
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

fn is_expired(status: &str) -> bool {
    status == "expired"
}

/// A job wired to the fake clock/sleep and the stepping batch. `rng` defaults to
/// 1.0 - full jitter draws the TOP of the window, i.e. the un-jittered interval -
/// so a schedule test is not fighting randomness.
fn job_opts(clock: &FakeClock, batch: &SteppingBatch) -> BatchOpts<SteppingBatch> {
    let c1 = clock.clone();
    let c2 = clock.clone();
    let b_poll = batch.clone();
    let b_ok = batch.clone();
    let b_exp = batch.clone();
    BatchOpts::default()
        .clock(move || c1.now())
        .sleep(move |s| c2.sleep(s))
        .rng(|| 1.0)
        .poll(move |_h| b_poll.poll_step())
        .succeeded(move |_h| is_success(&b_ok.status_now()))
        .expired(move |_h| is_expired(&b_exp.status_now()))
        .use_p50_cadence(false)
}

// ------------------------------------------------------------------ backoff shape

#[test]
fn the_interval_backs_off_exponentially_from_the_base() {
    let s = FakeServer::start();
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(6); // completes on the 6th poll
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch)
            .poll_base(10.0)
            .poll_floor(1.0)
            .poll_ceiling(100.0)
            .poll_backoff(2.0)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();

    // 5 misses before the 6th poll succeeds -> 5 sleeps, doubling and clamped.
    assert_eq!(clock.sleeps(), vec![10.0, 20.0, 40.0, 80.0, 100.0]);
    assert_eq!(job.poll_count(), 6);
}

#[test]
fn the_floor_is_a_rate_limit_guard_never_polls_faster() {
    let s = FakeServer::start();
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(4);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    // Ask for a 0.2s base against a 5s floor: the floor must win.
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch)
            .poll_base(0.2)
            .poll_floor(5.0)
            .poll_ceiling(300.0)
            .poll_backoff(2.0)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();

    let sleeps = clock.sleeps();
    assert!(sleeps.iter().cloned().fold(f64::INFINITY, f64::min) >= 5.0, "polled faster than the floor: {:?}", sleeps);
    assert_eq!(sleeps[0], 5.0, "base below the floor was not clamped up");
}

#[test]
fn the_ceiling_bounds_a_long_wait_so_the_rate_does_not_run_away() {
    let s = FakeServer::start();
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(8);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch)
            .poll_base(10.0)
            .poll_floor(1.0)
            .poll_ceiling(40.0)
            .poll_backoff(2.0)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();

    let sleeps = clock.sleeps();
    assert!(sleeps.iter().cloned().fold(0.0_f64, f64::max) <= 40.0, "interval blew past the ceiling: {:?}", sleeps);
    assert_eq!(*sleeps.last().unwrap(), 40.0, "once at the ceiling it must stay there");
}

#[test]
fn the_poll_count_for_a_long_job_is_bounded_and_asserted() {
    let s = FakeServer::start();
    let clock = FakeClock::new();
    // A batch that never completes on its own; a deadline ends the wait.
    let batch = SteppingBatch::new(1_000_000_000);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch)
            .deadline("24h")
            .on_deadline(|| Ok(SteppingBatch::with_status(0, "SYNC")))
            .poll_base(30.0)
            .poll_floor(5.0)
            .poll_ceiling(900.0)
            .poll_backoff(2.0)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();

    // 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
    assert!(job.poll_count() < 120, "poll count {} is rate-limit territory", job.poll_count());
    assert!(job.fell_back(), "the deadline should have ended the wait");
}

// --------------------------------------------------------------------- jitter

#[test]
fn full_jitter_spreads_the_interval_across_its_window() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());

    let clock_lo = FakeClock::new();
    let batch_lo = SteppingBatch::new(2);
    let mut job_lo: batchwatch::BatchJob<SteppingBatch> = bw.batch(
        "gpt-5.6-sol",
        {
            let c1 = clock_lo.clone();
            let c2 = clock_lo.clone();
            let b = batch_lo.clone();
            let b2 = batch_lo.clone();
            BatchOpts::default()
                .clock(move || c1.now())
                .sleep(move |x| c2.sleep(x))
                .rng(|| 0.0) // bottom of the window
                .poll(move |_h| b.poll_step())
                .succeeded(move |_h| is_success(&b2.status_now()))
                .use_p50_cadence(false)
                .poll_base(20.0)
                .poll_floor(1.0)
                .poll_ceiling(300.0)
                .poll_jitter(0.5)
        },
    );
    job_lo.submit::<_, BatchJobError>(|| Ok(batch_lo.clone())).unwrap();
    job_lo.result().unwrap();

    let clock_hi = FakeClock::new();
    let batch_hi = SteppingBatch::new(2);
    let mut job_hi: batchwatch::BatchJob<SteppingBatch> = bw.batch(
        "gpt-5.6-sol",
        {
            let c1 = clock_hi.clone();
            let c2 = clock_hi.clone();
            let b = batch_hi.clone();
            let b2 = batch_hi.clone();
            BatchOpts::default()
                .clock(move || c1.now())
                .sleep(move |x| c2.sleep(x))
                .rng(|| 1.0) // top of the window
                .poll(move |_h| b.poll_step())
                .succeeded(move |_h| is_success(&b2.status_now()))
                .use_p50_cadence(false)
                .poll_base(20.0)
                .poll_floor(1.0)
                .poll_ceiling(300.0)
                .poll_jitter(0.5)
        },
    );
    job_hi.submit::<_, BatchJobError>(|| Ok(batch_hi.clone())).unwrap();
    job_hi.result().unwrap();

    // base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
    assert_eq!(clock_lo.sleeps()[0], 10.0);
    assert_eq!(clock_hi.sleeps()[0], 20.0);
    assert!(clock_lo.sleeps()[0] < clock_hi.sleeps()[0], "jitter did not spread the tick");
}

#[test]
fn no_jitter_gives_the_exact_interval() {
    let s = FakeServer::start();
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(3);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch)
            .poll_base(7.0)
            .poll_floor(1.0)
            .poll_ceiling(300.0)
            .poll_backoff(3.0)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();
    assert_eq!(clock.sleeps(), vec![7.0, 21.0]);
}

// ------------------------------------------------------------------ p50 cadence

#[test]
fn cadence_is_seeded_from_the_measured_p50() {
    let s = FakeServer::start();
    s.set_reply("/v1/wait", object(vec![("p50_s", Value::Float(2400.0))]));
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(2);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let c1 = clock.clone();
    let c2 = clock.clone();
    let b = batch.clone();
    let b2 = batch.clone();
    let mut job: batchwatch::BatchJob<SteppingBatch> = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default()
            .clock(move || c1.now())
            .sleep(move |x| c2.sleep(x))
            .rng(|| 1.0)
            .poll(move |_h| b.poll_step())
            .succeeded(move |_h| is_success(&b2.status_now()))
            .poll_base(5.0)
            .poll_floor(5.0)
            .poll_ceiling(3600.0)
            .poll_jitter(0.0)
            .use_p50_cadence(true),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();

    // POLL_P50_FRACTION is 0.5 -> first interval 1200s, not the 5s base.
    assert_eq!(clock.sleeps()[0], 1200.0);
    assert!(clock.sleeps()[0] > 5.0, "cadence ignored the measured p50");
}

#[test]
fn no_measurement_falls_back_to_the_fixed_base() {
    let s = FakeServer::start();
    // /v1/wait answers insufficient_data -> wait_now returns None.
    s.set_reply("/v1/wait", object(vec![("verdict", Value::Str("insufficient_data".to_string()))]));
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(2);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let c1 = clock.clone();
    let c2 = clock.clone();
    let b = batch.clone();
    let b2 = batch.clone();
    let mut job: batchwatch::BatchJob<SteppingBatch> = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default()
            .clock(move || c1.now())
            .sleep(move |x| c2.sleep(x))
            .rng(|| 1.0)
            .poll(move |_h| b.poll_step())
            .succeeded(move |_h| is_success(&b2.status_now()))
            .poll_base(8.0)
            .poll_floor(5.0)
            .poll_ceiling(300.0)
            .poll_jitter(0.0)
            .use_p50_cadence(true),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    job.result().unwrap();

    assert_eq!(clock.sleeps()[0], 8.0, "no-data path did not use the fixed base");
}

#[test]
fn fail_open_unreachable_batchwatch_still_polls_on_the_fallback() {
    // If batchwatch is unreachable we cannot read p50, and polling must CONTINUE
    // on the fallback schedule rather than stopping. Point the p50 read at a dead
    // port; the loop must complete on the fixed base.
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(3);
    let dead = closed_port();
    let bw = Batchwatch::new(Options::default().base_url(&dead).timeout(0.3).spool_disabled());
    let c1 = clock.clone();
    let c2 = clock.clone();
    let b = batch.clone();
    let b2 = batch.clone();
    let mut job: batchwatch::BatchJob<SteppingBatch> = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default()
            .clock(move || c1.now())
            .sleep(move |x| c2.sleep(x))
            .rng(|| 1.0)
            .poll(move |_h| b.poll_step())
            .succeeded(move |_h| is_success(&b2.status_now()))
            .poll_base(12.0)
            .poll_floor(5.0)
            .poll_ceiling(300.0)
            .poll_backoff(2.0)
            .poll_jitter(0.0)
            .use_p50_cadence(true),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();
    let result = job.result().unwrap();

    assert!(result.polls.load(Ordering::SeqCst) >= 3, "the poll loop stopped when p50 was unreadable");
    assert_eq!(clock.sleeps(), vec![12.0, 24.0], "did not poll on the fallback schedule");
}

// ------------------------------------------------------------------ expiry

#[test]
fn expiry_is_a_distinct_terminal_state_not_a_timeout() {
    // The 24h expiry is terminal and DISTINCT - never silently a timeout. A batch
    // that reaches 'expired' surfaces job.expired() and poll_once reports Expired,
    // not Failed and not Running-till-deadline.
    let s = FakeServer::start();
    let clock = FakeClock::new();
    let batch = SteppingBatch::with_status(1, "expired");
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch).on_deadline(|| Ok(SteppingBatch::with_status(0, "SYNC"))),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();

    let state = job.poll_once().unwrap();
    assert_eq!(state, PollState::Expired, "expiry read as {:?}", state);
    assert!(job.expired());

    // And through result(): an expired batch falls back (still needs an answer),
    // but the expiry flag is set so the caller can tell it from a plain timeout.
    let result = job.result().unwrap();
    assert_eq!(result.status_now(), "SYNC");
    assert!(job.expired(), "expiry flag lost after result()");
}

#[test]
fn a_failed_batch_is_not_flagged_expired() {
    let s = FakeServer::start();
    let clock = FakeClock::new();
    let batch = SteppingBatch::with_status(1, "failed");
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch).on_deadline(|| Ok(SteppingBatch::with_status(0, "SYNC"))),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();

    assert_eq!(job.poll_once().unwrap(), PollState::Failed);
    assert!(!job.expired(), "a plain failure was mislabelled as expiry");
}

// --------------------------------------------------------- non-blocking variant

#[test]
fn poll_once_drives_the_loop_without_a_thread() {
    let s = FakeServer::start();
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(3);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job = bw.batch(
        "gpt-5.6-sol",
        job_opts(&clock, &batch)
            .poll_base(10.0)
            .poll_floor(1.0)
            .poll_ceiling(300.0)
            .poll_backoff(2.0)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| Ok(batch.clone())).unwrap();

    let mut seen = Vec::new();
    let mut intervals = Vec::new();
    for _ in 0..5 {
        let state = job.poll_once().unwrap();
        seen.push(state);
        if state != PollState::Running {
            break;
        }
        intervals.push(job.next_interval());
    }

    assert_eq!(seen, vec![PollState::Running, PollState::Running, PollState::Done]);
    // next_interval backed off between the two RUNNING steps, and NO real sleep
    // happened - the driver owns the waiting.
    assert_eq!(intervals, vec![20.0, 40.0]);
    assert!(clock.sleeps().is_empty(), "poll_once slept - it must never block");
    assert_eq!(job.result().unwrap().status_now(), "completed");
}

#[test]
fn poll_once_before_submit_is_a_loud_error() {
    let s = FakeServer::start();
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let mut job: batchwatch::BatchJob<SteppingBatch> = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default().on_deadline(|| Ok(SteppingBatch::new(0))),
    );
    assert!(job.poll_once().is_err(), "poll_once() before submit() should error");
}

// --------------------------------------------------------------- no payload leak

#[test]
fn the_poll_loop_never_sends_the_payload() {
    // Every new code path keeps the no-content promise. The poll loop reads the
    // handle's status and the p50 route - never the caller's payload.
    let s = FakeServer::start();
    s.set_reply("/v1/wait", object(vec![("p50_s", Value::Float(60.0))]));
    let clock = FakeClock::new();
    let batch = SteppingBatch::new(2);
    let bw = Batchwatch::new(Options::default().base_url(&s.url).timeout(2.0).spool_disabled());
    let c1 = clock.clone();
    let c2 = clock.clone();
    let b = batch.clone();
    let b2 = batch.clone();
    let mut job: batchwatch::BatchJob<SteppingBatch> = bw.batch(
        "gpt-5.6-sol",
        BatchOpts::default()
            .clock(move || c1.now())
            .sleep(move |x| c2.sleep(x))
            .rng(|| 1.0)
            .poll(move |_h| b.poll_step())
            .succeeded(move |_h| is_success(&b2.status_now()))
            .use_p50_cadence(true)
            .poll_jitter(0.0),
    );
    job.submit::<_, BatchJobError>(|| {
        // A realistic provider call the client never inspects. If any of this
        // leaked, it would show up in what the server received.
        let _payload = "SECRET-POLL-PROMPT";
        Ok(batch.clone())
    })
    .unwrap();
    job.result().unwrap();
    bw.flush();

    let received = s.everything_we_received();
    assert!(!received.contains("SECRET-POLL-PROMPT"), "the payload leaked to the server");
    // positive control: the model DID go out (on the /v1/wait cadence read).
    assert!(received.contains("gpt-5.6-sol"), "the test is vacuous - nothing went out");
}
