//! The high-level batch job - the client does the annoying parts.
//!
//! The epic's core promise is *"we take the callable, never the payload"*. Every
//! other batchwatch surface answers a question and hands the decision back to
//! you; this one carries it out. You hand us two callables - the batch-create and
//! the synchronous fallback - and we run them, watch the deadline, poll the
//! batch, and give you a result. We never see or construct the provider payload:
//! there is no field for it, by construction, exactly as with `track()`.
//!
//! ```no_run
//! use batchwatch::{Batchwatch, Options, BatchOpts, BatchJobError, Handle};
//! let bw = Batchwatch::new(Options::default().token("bw_..."));
//! let mut job = bw.batch(
//!     "gpt-5.6-sol",
//!     BatchOpts::default().deadline("15m").on_deadline(|| Ok(sync_answer())),
//! );
//! job.submit::<_, BatchJobError>(|| Ok(create_batch())).unwrap();
//! let result = job.result().unwrap();
//! # fn create_batch() -> Handle { unimplemented!() }
//! # fn sync_answer() -> Handle { unimplemented!() }
//! ```
//!
//! What happens:
//!
//! * `job.submit(fn)` runs your batch-create callable and remembers the handle it
//!   returned and the time it started. We never look inside the handle beyond the
//!   questions we have to ask it - is it done, did it succeed, what did it return
//!   - and those go through callables you can override.
//! * `job.result()` waits for the batch. If it finishes before the deadline you
//!   get its result. If the deadline arrives first, we cancel the batch
//!   (best-effort), run `on_deadline()` and give you *that* result instead - your
//!   job still gets an answer, on time.
//! * **Every fallback is a measured prediction outcome.** A deadline miss is the
//!   server's #101 `run_sync` case, so we report it down the SAME accuracy path
//!   `track()` already uses: a completion carrying `acted_verdict=false` and the
//!   `deadline_s` we were given. No second reporter, no new route, no payload.
//!
//! The wait itself (#179) owns the poll loop so the caller does not: exponential
//! backoff with jitter, a rate-limit floor so a naive one-second loop against a
//! 24-hour job cannot fire 86,400 requests, a ceiling so the interval does not
//! run away, and a first cadence informed by our own measured p50 for the model.
//! All of it fails open: if batchwatch cannot tell us the p50, we poll on the
//! fixed fallback schedule rather than stopping.
//!
//! Partial completion (#180) is the third promise: a real batch of 20,000
//! requests comes back with some landed, some failed per-request, and some never
//! returned before the 24-hour expiry. [`BatchJob::split`] hands you a
//! [`BatchResult`] that separates those three, mapped back to your own objects by
//! `custom_id` (never by index - provider ordering is not guaranteed), and
//! [`BatchJob::retry_failed`] resubmits only the failed subset with a stable
//! idempotency key so a retry cannot duplicate the job.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::client::Batchwatch;
use crate::fields;
use crate::json::Value;

// --------------------------------------------------------------- poll cadence
//
// The floor is the rate-limit guard: never poll faster than this, no matter how
// eager the schedule, because a one-second loop against a 24-hour job is 86,400
// requests and an angry provider. The ceiling stops the backoff running away -
// once the interval reaches it we keep polling at that cadence rather than
// doubling forever. The base is where the schedule starts when we have no p50 to
// inform it. All three are seconds; every one is overridable on `BatchOpts`.
/// Rate-limit floor: never poll faster than this (seconds).
pub const POLL_FLOOR_S: f64 = 5.0;
/// First interval when we have no measured p50 (seconds).
pub const POLL_BASE_S: f64 = 5.0;
/// Backoff ceiling: never poll slower than this (seconds).
pub const POLL_CEILING_S: f64 = 300.0;
/// Multiply the interval by this each miss.
pub const POLL_BACKOFF: f64 = 2.0;
/// Full-jitter fraction: actual sleep in `[(1-j)*d, d]`.
pub const POLL_JITTER: f64 = 0.5;
/// How much of a model's measured p50 we spend before the first poll. A median
/// queue time of forty minutes means the batch is very unlikely to be done in
/// the first few minutes, so polling then only burns rate limit. We wait a
/// fraction of the p50, clamped to the ceiling.
pub const POLL_P50_FRACTION: f64 = 0.5;

/// Raised for a misuse of the job API that we must not paper over.
///
/// The measurement path fails open, because a lost telemetry call must never
/// stand in the way of the user's job. The job path is different: it IS the
/// user's job. If we cannot run it as asked - no submit before a result, no
/// fallback to fall back to - a silent no-op would strand the caller waiting on
/// a result that never comes. So we say it out loud instead. Mirror of Python's
/// `BatchJobError`.
#[derive(Debug, Clone)]
pub struct BatchJobError(pub String);

impl std::fmt::Display for BatchJobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for BatchJobError {}

/// The outcome of a single non-blocking poll - the async/worker driver's view.
///
/// [`BatchJob::poll_once`] returns one of these so a caller driving the loop
/// from their own event loop (rather than letting [`BatchJob::result`] block a
/// thread) can decide what to do next without reading provider internals:
///
/// * `Running` - not terminal yet; sleep [`BatchJob::next_interval`] and poll
///   again.
/// * `Done` - terminal and successful; call [`BatchJob::result`] for the value.
/// * `Expired` - terminal via the 24h expiry; a DISTINCT state, never a silent
///   timeout, so the caller can tell "the queue was slow" from "the batch
///   failed".
/// * `Failed` - terminal but not successful (failed / cancelled).
///
/// `Expired` and `Failed` both fall back the same way inside `result`; they are
/// kept separate here because the caller - and #180's measurement - must be able
/// to tell them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollState {
    Running,
    Done,
    Expired,
    Failed,
}

// Terminal batch statuses across the providers we have seen. A job in one of
// these is not going to change again, so waiting longer is pointless. Mirrors
// the status maps in backfill.py (completed / failed / expired / cancelled),
// plus OpenAI's "finalizing"-then-"completed" and Anthropic's "ended".
const TERMINAL_STATUSES: [&str; 11] = [
    "completed", "complete", "succeeded", "success", "failed", "error",
    "errored", "expired", "cancelled", "canceled", "ended",
];

// The 24h expiry is a TERMINAL state, not "keep waiting" - and it is a distinct
// one. Counting an expired job as completed pollutes the accuracy number;
// counting it as a plain failure loses the signal that the queue was slow. So we
// name it separately (both here for the poll loop and in #180's split).
const EXPIRED_STATUSES: [&str; 1] = ["expired"];

const SUCCESS_STATUSES: [&str; 5] =
    ["completed", "complete", "succeeded", "success", "ended"];

/// A provider batch handle that carries the two things the default hooks read:
/// a lower-cased terminal `status` string, and a best-effort `cancel`.
///
/// The OpenAI / Anthropic batch objects both expose a `status` string; the
/// default poll/succeeded/expired hooks read that field and nothing else - never
/// the payload. A provider whose object looks different overrides the hooks on
/// [`BatchOpts`]; this trait just makes the common case work with no wiring.
pub trait BatchHandle {
    /// The batch's status string (any case; we lower-case it ourselves).
    fn status(&self) -> &str;
    /// Best-effort cancel. The default is a no-op; a real provider handle
    /// overrides it. Never raises upward - the deadline guard has already
    /// decided to fall back.
    fn cancel(&self) {}
}

/// The built-in handle: a `status` string and a cancel that flips a shared flag.
///
/// This is the "duck-typed default" - the plain object the card's example wires
/// no `poll`/`cancel` against. Real code returns its provider's batch object and
/// implements [`BatchHandle`] on it (or passes hook closures); `Handle` is here
/// so the common case, and the tests, need no ceremony.
#[derive(Clone)]
pub struct Handle {
    status: String,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

impl Handle {
    /// A handle reporting `status`.
    pub fn new(status: impl Into<String>) -> Self {
        Handle {
            status: status.into(),
            cancelled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }
    /// Whether [`BatchHandle::cancel`] has been called on this handle.
    pub fn cancelled(&self) -> bool {
        self.cancelled.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl BatchHandle for Handle {
    fn status(&self) -> &str {
        &self.status
    }
    fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

fn is_terminal(status: &str) -> bool {
    let s = status.to_ascii_lowercase();
    TERMINAL_STATUSES.contains(&s.as_str())
}

fn is_expired(status: &str) -> bool {
    let s = status.to_ascii_lowercase();
    EXPIRED_STATUSES.contains(&s.as_str())
}

fn is_success(status: &str) -> bool {
    let s = status.to_ascii_lowercase();
    SUCCESS_STATUSES.contains(&s.as_str())
}

/// Setup for [`Batchwatch::batch`](crate::Batchwatch::batch). Build with
/// `BatchOpts::default()` and chain the fields on.
///
/// The `deadline` / `on_deadline` pair is the guard (#178); the `poll_*` fields
/// are the cadence (#179); the hook closures duck-type a non-default provider
/// handle; and `clock` / `sleep` / `rng` are the deterministic-test seams (leave
/// them for real time / random in production).
///
/// `H` is the provider handle type (defaults to [`Handle`]); `R` is the result
/// type `result()` hands back (defaults to `H`, i.e. the handle itself).
pub struct BatchOpts<H = Handle, R = H> {
    deadline: Option<String>,
    on_deadline: Option<Box<dyn Fn() -> Result<R, BatchJobError> + Send + Sync>>,
    provider: Option<String>,

    // Provider-shape hooks. `None` -> the BatchHandle default.
    poll: Option<Box<dyn Fn(&H) -> bool + Send + Sync>>,
    succeeded: Option<Box<dyn Fn(&H) -> bool + Send + Sync>>,
    expired: Option<Box<dyn Fn(&H) -> bool + Send + Sync>>,
    cancel: Option<Box<dyn Fn(&H) + Send + Sync>>,
    result_of: Option<Box<dyn Fn(&H) -> R + Send + Sync>>,

    // Cadence.
    poll_base: Option<f64>,
    poll_floor: Option<f64>,
    poll_ceiling: f64,
    poll_backoff: f64,
    poll_jitter: f64,
    use_p50_cadence: bool,

    // Injectable seams; real time / random when `None`.
    clock: Option<Box<dyn Fn() -> f64 + Send + Sync>>,
    sleep: Option<Box<dyn Fn(f64) + Send + Sync>>,
    rng: Option<Box<dyn Fn() -> f64 + Send + Sync>>,
}

impl<H, R> Default for BatchOpts<H, R> {
    fn default() -> Self {
        BatchOpts {
            deadline: None,
            on_deadline: None,
            provider: None,
            poll: None,
            succeeded: None,
            expired: None,
            cancel: None,
            result_of: None,
            poll_base: None,
            poll_floor: None,
            poll_ceiling: POLL_CEILING_S,
            poll_backoff: POLL_BACKOFF,
            poll_jitter: POLL_JITTER,
            use_p50_cadence: true,
            clock: None,
            sleep: None,
            rng: None,
        }
    }
}

impl<H, R> BatchOpts<H, R> {
    /// How long to wait before falling back - `"15m"`, `"6h"`, a bare number of
    /// seconds, or leave unset for no guard. Same duration language as
    /// `should_batch`'s `max_wait`.
    pub fn deadline(mut self, v: impl Into<String>) -> Self {
        self.deadline = Some(v.into());
        self
    }
    /// The zero-argument fallback run when the deadline fires; its result becomes
    /// the job's result. Required only if a deadline can actually fire.
    pub fn on_deadline<F>(mut self, f: F) -> Self
    where
        F: Fn() -> Result<R, BatchJobError> + Send + Sync + 'static,
    {
        self.on_deadline = Some(Box::new(f));
        self
    }
    /// Provider for the outcome measurement's provider field (default `openai`).
    pub fn provider(mut self, v: impl Into<String>) -> Self {
        self.provider = Some(v.into());
        self
    }
    /// Override "is this batch terminal?" for a non-default provider handle.
    pub fn poll<F>(mut self, f: F) -> Self
    where
        F: Fn(&H) -> bool + Send + Sync + 'static,
    {
        self.poll = Some(Box::new(f));
        self
    }
    /// Override "did the batch finish successfully?".
    pub fn succeeded<F>(mut self, f: F) -> Self
    where
        F: Fn(&H) -> bool + Send + Sync + 'static,
    {
        self.succeeded = Some(Box::new(f));
        self
    }
    /// Override "did the batch hit the 24h expiry?".
    pub fn expired<F>(mut self, f: F) -> Self
    where
        F: Fn(&H) -> bool + Send + Sync + 'static,
    {
        self.expired = Some(Box::new(f));
        self
    }
    /// Override the best-effort cancel.
    pub fn cancel<F>(mut self, f: F) -> Self
    where
        F: Fn(&H) + Send + Sync + 'static,
    {
        self.cancel = Some(Box::new(f));
        self
    }
    /// Override what a completed batch hands back (default: the handle itself).
    pub fn result_of<F>(mut self, f: F) -> Self
    where
        F: Fn(&H) -> R + Send + Sync + 'static,
    {
        self.result_of = Some(Box::new(f));
        self
    }
    /// The first interval when no p50 is known (seconds).
    pub fn poll_base(mut self, v: f64) -> Self {
        self.poll_base = Some(v);
        self
    }
    /// The rate-limit floor (seconds).
    pub fn poll_floor(mut self, v: f64) -> Self {
        self.poll_floor = Some(v);
        self
    }
    /// The backoff ceiling (seconds).
    pub fn poll_ceiling(mut self, v: f64) -> Self {
        self.poll_ceiling = v;
        self
    }
    /// The multiplier applied each miss.
    pub fn poll_backoff(mut self, v: f64) -> Self {
        self.poll_backoff = v;
        self
    }
    /// The full-jitter fraction (`0..1`).
    pub fn poll_jitter(mut self, v: f64) -> Self {
        self.poll_jitter = v;
        self
    }
    /// `false` to ignore the measured p50 and always start at `poll_base`.
    pub fn use_p50_cadence(mut self, v: bool) -> Self {
        self.use_p50_cadence = v;
        self
    }
    /// Injectable monotonic clock (seconds). Real `Instant` when unset.
    pub fn clock<F>(mut self, f: F) -> Self
    where
        F: Fn() -> f64 + Send + Sync + 'static,
    {
        self.clock = Some(Box::new(f));
        self
    }
    /// Injectable sleep (seconds). Real `thread::sleep` when unset.
    pub fn sleep<F>(mut self, f: F) -> Self
    where
        F: Fn(f64) + Send + Sync + 'static,
    {
        self.sleep = Some(Box::new(f));
        self
    }
    /// Injectable `[0,1)` rng for the jitter. Real random when unset.
    pub fn rng<F>(mut self, f: F) -> Self
    where
        F: Fn() -> f64 + Send + Sync + 'static,
    {
        self.rng = Some(Box::new(f));
        self
    }
}

/// One high-level batch job: deadline guard (#178), poll loop (#179), partial
/// completion (#180).
///
/// Created by [`Batchwatch::batch`](crate::Batchwatch::batch). `result()`
/// blocks, polling with backoff and jitter until the batch is terminal or the
/// deadline fires. For an async / worker context that does not want a blocked
/// thread, [`BatchJob::poll_once`] drives the same state machine one step at a
/// time.
///
/// The `clock` / `sleep` / `rng` seams on [`BatchOpts`] exist for deterministic
/// tests: the backoff schedule and its jitter are pure functions of these, so a
/// fake clock and a fake rng pin the exact poll count with no real sleeps.
pub struct BatchJob<H = Handle, R = H> {
    bw: Arc<Batchwatch>,
    model: String,
    provider: String,
    opts: BatchOpts<H, R>,

    // Guard-rail cadence, resolved once in `new` (P7: one clamp site).
    poll_floor: f64,
    poll_ceiling: f64,
    poll_base: f64,
    poll_backoff: f64,
    poll_jitter: f64,
    use_p50_cadence: bool,
    deadline_s: Option<f64>,

    handle: Option<H>,
    submitted_at: Option<f64>,
    result: Option<R>,
    fell_back: bool,
    expired_flag: bool,
    resolved: bool,
    interval: Option<f64>,
    poll_count: u64,

    // Idempotent retry registry (#180). Keyed on the sorted failed-id set, and
    // holding the child job itself so a repeat of the same failure set returns
    // the SAME cached child (identity), never a fresh submit - the contract every
    // other SDK carries. `BatchJob` is not `Clone` (its opts hold `FnMut`/`FnOnce`
    // hooks), so the child is owned here and handed back by `&mut` reference.
    retries: HashMap<Vec<String>, BatchJob<H, R>>,
}

impl<H: BatchHandle + Clone + Into<R>, R> BatchJob<H, R> {
    pub(crate) fn new(bw: Arc<Batchwatch>, model: &str, opts: BatchOpts<H, R>) -> BatchJob<H, R> {
        let provider = opts.provider.clone().unwrap_or_else(|| "openai".to_string());
        let deadline_s = opts.deadline.as_deref().and_then(fields::parse_seconds);

        // `poll_base` is the FIRST interval before backoff; `poll_floor` is the
        // rate-limit guard. If a base is given but no floor, keep the default
        // floor (Python honours a `poll_interval` alias here; the Rust builder
        // exposes `poll_base`/`poll_floor` directly, so there is no legacy alias
        // to reconcile). EVERY interval that reaches a sleep goes through
        // `clamp`, the ONE place the floor and ceiling are applied (P7).
        let poll_base = opts.poll_base.unwrap_or(POLL_BASE_S);
        let poll_floor = opts.poll_floor.unwrap_or(POLL_FLOOR_S);

        BatchJob {
            bw,
            model: model.to_string(),
            provider,
            poll_floor: poll_floor.max(0.001),
            poll_ceiling: opts.poll_ceiling.max(poll_floor.max(0.001)),
            poll_base: poll_base.max(0.0),
            poll_backoff: opts.poll_backoff.max(1.0),
            poll_jitter: opts.poll_jitter.clamp(0.0, 1.0),
            use_p50_cadence: opts.use_p50_cadence,
            deadline_s,
            opts,
            handle: None,
            submitted_at: None,
            result: None,
            fell_back: false,
            expired_flag: false,
            resolved: false,
            interval: None,
            poll_count: 0,
            retries: HashMap::new(),
        }
    }

    // ------------------------------------------------------------- lifecycle

    /// Run the caller's batch-create callable and remember the handle.
    ///
    /// `create` returns the provider's batch object - typically
    /// `|| Ok(client.batches.create(...))`. We call it, store what it returns,
    /// and start the deadline clock. We never inspect the payload it built; the
    /// handle is opaque to us except for the questions the poll/result hooks ask
    /// of it. An `Err` from `create` is the caller's own error and is returned
    /// untouched - the batch never started, so there is nothing to guard.
    pub fn submit<F, E>(&mut self, create: F) -> Result<(), E>
    where
        F: FnOnce() -> Result<H, E>,
        E: From<BatchJobError>,
    {
        if self.handle.is_some() {
            return Err(BatchJobError(
                "batchwatch: this job was already submitted - create a new \
                 bw.batch(...) for a second batch"
                    .to_string(),
            )
            .into());
        }
        let handle = create()?;
        self.handle = Some(handle);
        self.submitted_at = Some(self.now());
        Ok(())
    }

    /// Block until the batch finishes, or the deadline fires.
    ///
    /// Returns the batch result if it completed in time, otherwise the result of
    /// the `on_deadline` fallback. Idempotent: a second call returns the same
    /// result without re-waiting or re-reporting. Errors loudly
    /// ([`BatchJobError`]) if called before [`submit`](BatchJob::submit), or if
    /// the deadline fires with no `on_deadline`.
    pub fn result(&mut self) -> Result<R, BatchJobError>
    where
        R: Clone,
    {
        if self.resolved {
            return Ok(self
                .result
                .clone()
                .expect("a resolved job always has a result"));
        }
        if self.handle.is_none() {
            return Err(BatchJobError(
                "batchwatch: result() before submit() - call \
                 job.submit(|| ...) first"
                    .to_string(),
            ));
        }

        let completed_in_time = self.wait();
        let succeeded = completed_in_time && self.succeeded_now();
        let value = if succeeded {
            let handle = self.handle.as_ref().unwrap();
            // The default `result_of` hands back the handle itself (`H: Into<R>`,
            // which covers the common `R == H` via the blanket `From<T> for T`);
            // an override replaces it wholesale.
            let out = match &self.opts.result_of {
                Some(f) => f(handle),
                None => handle.clone().into(),
            };
            self.report_outcome(false);
            out
        } else {
            self.fallback(!completed_in_time)?
        };
        self.result = Some(value.clone());
        self.resolved = true;
        Ok(value)
    }

    /// Take one non-blocking step of the poll loop and report the state.
    ///
    /// The non-blocking variant (#179): an async or worker context can drive the
    /// wait itself instead of handing us a thread. Call it, read the returned
    /// [`PollState`], and - if it is `Running` - sleep
    /// [`next_interval`](BatchJob::next_interval) (already advanced) before the
    /// next call. `result()` is still the way to get the value once a step
    /// returns a terminal state; this only reports where the batch is. Never
    /// sleeps and never falls back. Errors loudly before a `submit`.
    pub fn poll_once(&mut self) -> Result<PollState, BatchJobError> {
        if self.handle.is_none() {
            return Err(BatchJobError(
                "batchwatch: poll_once() before submit() - call \
                 job.submit(|| ...) first"
                    .to_string(),
            ));
        }
        if self.interval.is_none() {
            self.interval = Some(self.seed_interval());
        }
        let state = self.poll_state();
        if state == PollState::Running {
            let advanced = self.advance_interval(self.interval.unwrap());
            self.interval = Some(advanced);
        }
        Ok(state)
    }

    /// Seconds to sleep before the next [`poll_once`](BatchJob::poll_once),
    /// jitter applied.
    ///
    /// Already includes the rate-limit floor and the jitter, so an async driver
    /// can sleep exactly this and match the blocking loop's cadence.
    pub fn next_interval(&mut self) -> f64 {
        if self.interval.is_none() {
            self.interval = Some(self.seed_interval());
        }
        self.sleep_for()
    }

    /// How many times we have asked the batch whether it is done. This is the
    /// number that gets someone rate-limited, so it is exposed to assert a bound
    /// on.
    pub fn poll_count(&self) -> u64 {
        self.poll_count
    }

    /// True once the deadline guard has fired and the fallback was used.
    pub fn fell_back(&self) -> bool {
        self.fell_back
    }

    /// True once the batch was seen to reach the 24h expiry. A distinct terminal
    /// state, never folded into a timeout.
    pub fn expired(&self) -> bool {
        self.expired_flag
    }

    /// The provider handle, once submitted. `None` before `submit`.
    pub fn handle(&self) -> Option<&H> {
        self.handle.as_ref()
    }

    // -------------------------------------------------------- the poll loop
    //
    // #179 owns the wait. The contract `result()` leans on:
    //   wait() -> true  if the batch reached a terminal status before the
    //                   deadline (result() then asks succeeded/expired what to
    //                   do with it)
    //            false if the deadline arrived first
    //   side: it must NOT cancel, report, or fall back. Deciding what a `false`
    //         means is result()'s job, so the waiting strategy stays independent
    //         of the deadline-guard policy.

    fn wait(&mut self) -> bool {
        self.interval = Some(self.seed_interval());
        loop {
            let state = self.poll_state();
            if state != PollState::Running {
                return true;
            }
            if self.past_deadline() {
                return false;
            }
            let delay = self.sleep_for();
            self.do_sleep(delay);
            let advanced = self.advance_interval(self.interval.unwrap());
            self.interval = Some(advanced);
        }
    }

    /// Ask the batch its state ONCE and classify it. Counts the poll.
    fn poll_state(&mut self) -> PollState {
        self.poll_count += 1;
        let handle = self.handle.as_ref().expect("poll_state after submit only");
        let terminal = match &self.opts.poll {
            Some(f) => f(handle),
            None => is_terminal(handle.status()),
        };
        if !terminal {
            return PollState::Running;
        }
        let expired = match &self.opts.expired {
            Some(f) => f(handle),
            None => is_expired(handle.status()),
        };
        if expired {
            self.expired_flag = true;
            return PollState::Expired;
        }
        if self.succeeded_now() {
            return PollState::Done;
        }
        PollState::Failed
    }

    fn succeeded_now(&self) -> bool {
        let handle = self.handle.as_ref().expect("succeeded_now after submit only");
        match &self.opts.succeeded {
            Some(f) => f(handle),
            None => is_success(handle.status()),
        }
    }

    // ------------------------------------------------------ cadence + backoff

    /// The first poll interval: p50-informed when we can, fixed otherwise.
    fn seed_interval(&mut self) -> f64 {
        let mut base = self.poll_base;
        if self.use_p50_cadence {
            if let Some(p50) = self.measured_p50() {
                if p50 > 0.0 {
                    base = p50 * POLL_P50_FRACTION;
                }
            }
        }
        self.clamp(base)
    }

    fn advance_interval(&self, interval: f64) -> f64 {
        self.clamp(interval * self.poll_backoff)
    }

    /// The ONE place the floor and ceiling are applied (P7: one canonical clamp
    /// site, so the rate-limit floor cannot be half-removed).
    fn clamp(&self, interval: f64) -> f64 {
        self.poll_floor.max(self.poll_ceiling.min(interval))
    }

    /// The model's measured p50 queue time in seconds, or `None`.
    ///
    /// Reuses the client's existing read of `/v1/wait` (`wait_now`) - no new
    /// route, no new payload field. Fails open by construction: `wait_now`
    /// already swallows every error and returns `None` when it cannot answer. A
    /// `None` means "poll on the fixed schedule", never "stop polling".
    fn measured_p50(&self) -> Option<f64> {
        let info = self.bw.wait_now(&self.model, &self.provider, "batch")?;
        for key in ["p50_s", "observed_wait_s", "planning_wait_s"] {
            if let Some(v) = info.get(key).and_then(|v| v.as_f64()) {
                return Some(v);
            }
        }
        None
    }

    fn past_deadline(&self) -> bool {
        match (self.deadline_s, self.submitted_at) {
            (Some(d), Some(start)) => (self.now() - start) >= d,
            _ => false,
        }
    }

    /// Sleep before the next poll: jittered interval, clamped to the deadline.
    ///
    /// Full jitter: the actual sleep is drawn uniformly from
    /// `[max(floor, (1-jitter)*interval), interval]`. `interval` is already
    /// floored (it comes from `clamp`), and we floor the window bottom too, so
    /// jitter can spread a fleet that all submitted at once without any client
    /// ever dipping under the rate-limit floor. Then we clamp to the deadline so
    /// a coarse interval never overshoots the guard.
    fn sleep_for(&self) -> f64 {
        let interval = self.interval.unwrap_or_else(|| self.clamp(self.poll_base));
        let low = self.poll_floor.max(interval * (1.0 - self.poll_jitter));
        let delay = low + (interval - low) * self.rand();
        match (self.deadline_s, self.submitted_at) {
            (Some(d), Some(start)) => {
                let remaining = d - (self.now() - start);
                delay.min(remaining).max(0.0)
            }
            _ => delay,
        }
    }

    // --------------------------------------------------------------- fallback

    fn fallback(&mut self, timed_out: bool) -> Result<R, BatchJobError> {
        self.fell_back = true;
        // Best-effort cancel first, so we are not paying for a batch nobody will
        // read. A cancel that fails is swallowed - the fallback matters more.
        if let Some(handle) = self.handle.as_ref() {
            match &self.opts.cancel {
                Some(f) => f(handle),
                None => handle.cancel(),
            }
        }

        let on_deadline = self.opts.on_deadline.as_ref().ok_or_else(|| {
            BatchJobError(format!(
                "batchwatch: the batch {} but no on_deadline fallback was given \
                 - pass BatchOpts::default().on_deadline(|| ...) to bw.batch(...)",
                why_fallback(timed_out, self.expired_flag)
            ))
        })?;

        // Report BEFORE running the fallback: the outcome is already known (the
        // batch would have missed), and the report rides a background thread, so
        // it costs the caller's own call nothing.
        self.report_outcome(true);
        on_deadline()
    }

    /// Record the prediction outcome down the existing #101 accuracy path. A
    /// deadline fallback IS the server's `run_sync` case; a batch that completed
    /// in time is the `run_batch` hit. Reporting both keeps the accuracy number
    /// honest. Failing to report never affects the caller's job - it rides the
    /// same background thread and fail-open contract as `track()`.
    fn report_outcome(&self, fell_back: bool) {
        self.bw.record_job_outcome(
            &self.model,
            &self.provider,
            !fell_back,
            self.deadline_s,
        );
    }

    fn do_sleep(&self, secs: f64) {
        match &self.opts.sleep {
            Some(f) => f(secs),
            None => {
                if secs > 0.0 {
                    std::thread::sleep(Duration::from_secs_f64(secs));
                }
            }
        }
    }

    fn now(&self) -> f64 {
        match &self.opts.clock {
            Some(f) => f(),
            None => real_monotonic(),
        }
    }

    fn rand(&self) -> f64 {
        match &self.opts.rng {
            Some(f) => f(),
            None => weak_rand(),
        }
    }

    // ---------------------------------------------- partial completion (#180)

    /// Split the batch into landed / failed / expired, mapped by `custom_id`.
    ///
    /// A real batch is not binary: a job of 20,000 requests can come back with
    /// some landed, some failed per-request, and some never returned before the
    /// 24h expiry. This is where silent data loss lives - a naive "the job
    /// completed" reads all three as success. [`BatchResult`] separates them,
    /// with counts and the per-request ids.
    ///
    /// `results` is the per-request outcomes the caller downloaded from THEIR
    /// provider (we never fetch content). Each item is a JSON object carrying a
    /// `custom_id` and either a success (`response`) or an `error` - the shape
    /// OpenAI / Anthropic batch output lines already have. `custom_ids` is the
    /// full set the caller SUBMITTED; any id in it with no result line is
    /// *expired* (outstanding at the 24h cutoff). Mapping is by `custom_id`,
    /// never by index: provider result ordering is not guaranteed.
    ///
    /// Pass `None`/`None` and we read the whole-batch terminal status off the
    /// handle instead - the coarse view for a provider that reports no
    /// per-request lines.
    pub fn split(
        &self,
        results: Option<&[Value]>,
        custom_ids: Option<&[String]>,
    ) -> BatchResult {
        BatchResult::from_results(self, results, custom_ids)
    }

    /// Resubmit ONLY the failed subset, once, with a stable idempotency key.
    ///
    /// `resubmit` is a callable the caller hands us - `resubmit(failed_ids)` -
    /// that recreates a batch over just those ids. Same epic rule: we take the
    /// callable, never the payload. We call it with the list of failed
    /// `custom_id`s and return the handle it produced wrapped as a fresh child
    /// job.
    ///
    /// Idempotent by construction: calling it twice with the SAME failure set
    /// submits ONE retry. Duplicating a 20,000-request job is an expensive
    /// failure, so the key is the sorted set of failed ids - a pure function of
    /// WHAT is being retried, not of when. A genuinely different failure set is a
    /// different retry and does submit.
    ///
    /// `result` is optional: pass `Some(&res)` to reuse a split you already have,
    /// or `None` and we take the whole-batch split off the handle (`split(None,
    /// None)`) - the same default every other SDK offers.
    ///
    /// Returns `Some(&mut child)` for the failure set - a fresh child on the first
    /// call, and on a repeat the SAME cached child (identity), never a second
    /// submit. Returns `None` only when there is nothing to retry (an empty
    /// failure set is a no-op, not an empty batch). The child is owned by this
    /// job's retry registry, so it is handed back by mutable reference rather than
    /// by value (`BatchJob` is not `Clone`; its opts hold callable hooks) - which
    /// is also why exactly one child ever exists per failure set.
    pub fn retry_failed<F>(
        &mut self,
        resubmit: F,
        result: Option<&BatchResult>,
    ) -> Option<&mut BatchJob<H, R>>
    where
        F: FnOnce(&[String]) -> H,
        R: Clone,
    {
        // Resolve the failure set first, so the `&self` borrow that `split()` may
        // take is released before the `&mut self` registry work below.
        let owned_split;
        let res: &BatchResult = match result {
            Some(r) => r,
            None => {
                owned_split = self.split(None, None);
                &owned_split
            }
        };
        let mut failed_ids: Vec<String> = res.failed_ids.clone();
        failed_ids.sort();
        if failed_ids.is_empty() {
            return None;
        }

        // Idempotent: a repeat of the same failure set returns the CACHED child,
        // never a second submit. We build-and-insert only on the first sighting,
        // then always hand back the registry's own child by reference - so all
        // callers of one failure set converge on one child, exactly like the
        // sibling SDKs.
        if !self.retries.contains_key(&failed_ids) {
            let mut child: BatchJob<H, R> = BatchJob::new(
                Arc::clone(&self.bw),
                &self.model,
                BatchOpts {
                    provider: Some(self.provider.clone()),
                    ..BatchOpts::default()
                },
            );
            let ids = failed_ids.clone();
            let _ = child.submit::<_, BatchJobError>(|| Ok(resubmit(&ids)));
            self.retries.insert(failed_ids.clone(), child);
        }
        self.retries.get_mut(&failed_ids)
    }
}

/// Why did we fall back - for the loud no-fallback error message.
fn why_fallback(timed_out: bool, expired: bool) -> &'static str {
    if timed_out {
        "missed its deadline"
    } else if expired {
        "expired (24h)"
    } else {
        "did not succeed"
    }
}

// ------------------------------------------------------------- BatchResult

/// The split of a batch into landed / failed / expired (#180).
///
/// A real batch is three sets, not one: requests that landed, requests that
/// failed per-request, and requests still outstanding when the 24h expiry hit.
/// Reporting only "completed" loses the last two, which is exactly where silent
/// data loss lives. This object carries the three sets, their counts, and the
/// per-request ids, and - because provider ordering is not guaranteed - is built
/// by mapping on `custom_id`, never by index.
///
/// The measurement rule for a partial job (#180 DoD 4) lives with the ingest
/// contract on the server (`/v1/calls/complete` -> "Partial completion"): an
/// expiry is reported with `status="expired"` (kept out of the percentiles, so a
/// slow queue neither pollutes p90 nor loses the "queue was slow" signal), a
/// per-request-failed job as `completed` with the landed count, and a clean job
/// as `completed`. The client does not invent a fourth reading.
#[derive(Clone, Debug)]
pub struct BatchResult {
    pub landed_ids: Vec<String>,
    pub failed_ids: Vec<String>,
    pub expired_ids: Vec<String>,
    // The caller's own result objects, keyed by custom_id, for the landed ones -
    // so map-back is a dict lookup, never a positional zip.
    results_by_id: HashMap<String, Value>,
}

// Markers for the coarse whole-batch split and an unmappable result line. Kept
// distinct so they cannot collide with a real caller custom_id.
const WHOLE: &str = "__batchwatch_whole_batch__";
const UNMAPPED: &str = "__batchwatch_unmapped__";

impl BatchResult {
    /// How many requests landed clean.
    pub fn landed(&self) -> usize {
        self.landed_ids.len()
    }
    /// How many requests failed per-request.
    pub fn failed(&self) -> usize {
        self.failed_ids.len()
    }
    /// How many requests were still outstanding at the 24h expiry.
    pub fn expired(&self) -> usize {
        self.expired_ids.len()
    }
    /// The total across all three sets.
    pub fn total(&self) -> usize {
        self.landed() + self.failed() + self.expired()
    }
    /// True only when every submitted request landed. No silent success: a job
    /// with anything failed or outstanding at expiry is NOT complete.
    pub fn complete(&self) -> bool {
        self.total() > 0 && self.failed() == 0 && self.expired() == 0
    }
    /// The caller's own landed result for one `custom_id`, or `None`. The
    /// map-back the naive zip gets wrong: a lookup by id, so out-of-order
    /// provider results still reach the right caller object.
    pub fn result_for(&self, custom_id: &str) -> Option<&Value> {
        self.results_by_id.get(custom_id)
    }

    /// Build the split from per-request outcomes, or from the handle status.
    fn from_results<H: BatchHandle + Clone + Into<R>, R>(
        job: &BatchJob<H, R>,
        results: Option<&[Value]>,
        custom_ids: Option<&[String]>,
    ) -> BatchResult {
        if results.is_none() && custom_ids.is_none() {
            return Self::from_handle(job);
        }

        let empty: [Value; 0] = [];
        let results = results.unwrap_or(&empty);
        let mut seen: HashMap<String, Value> = HashMap::new();
        let mut seen_order: Vec<String> = Vec::new();
        let mut landed: Vec<String> = Vec::new();
        let mut failed: Vec<String> = Vec::new();
        for item in results {
            match custom_id_of(item) {
                None => {
                    // A line we cannot map is not silently dropped into "landed"
                    // - that would be the zip-by-index mistake in another guise.
                    // It counts as failed so the caller sees the reconciliation
                    // gap.
                    failed.push(UNMAPPED.to_string());
                }
                Some(cid) => {
                    if !seen.contains_key(&cid) {
                        seen_order.push(cid.clone());
                    }
                    seen.insert(cid.clone(), item.clone());
                    if is_error(item) {
                        failed.push(cid);
                    } else {
                        landed.push(cid);
                    }
                }
            }
        }

        // Anything submitted but never returned is outstanding at expiry.
        let submitted: Vec<String> = match custom_ids {
            Some(ids) => ids.to_vec(),
            None => seen_order.clone(),
        };
        let expired: Vec<String> = submitted
            .iter()
            .filter(|cid| !seen.contains_key(*cid))
            .cloned()
            .collect();

        let mut results_by_id: HashMap<String, Value> = HashMap::new();
        for cid in &landed {
            if cid != UNMAPPED {
                if let Some(v) = seen.get(cid) {
                    results_by_id.insert(cid.clone(), v.clone());
                }
            }
        }
        BatchResult {
            landed_ids: landed.into_iter().filter(|c| c != UNMAPPED).collect(),
            failed_ids: failed,
            expired_ids: expired,
            results_by_id,
        }
    }

    /// Coarse split from the whole-batch terminal status, for a provider that
    /// gives us no per-request lines: an expired handle is all-expired, a
    /// non-success terminal handle all-failed, a success all-landed. There are no
    /// ids at this granularity, so the sets carry a single whole-batch marker.
    fn from_handle<H: BatchHandle + Clone + Into<R>, R>(job: &BatchJob<H, R>) -> BatchResult {
        let whole = || WHOLE.to_string();
        match job.handle.as_ref() {
            None => BatchResult {
                landed_ids: vec![],
                failed_ids: vec![whole()],
                expired_ids: vec![],
                results_by_id: HashMap::new(),
            },
            Some(handle) => {
                let status = handle.status();
                let expired = match &job.opts.expired {
                    Some(f) => f(handle),
                    None => is_expired(status),
                };
                if expired || job.expired_flag {
                    return BatchResult {
                        landed_ids: vec![],
                        failed_ids: vec![],
                        expired_ids: vec![whole()],
                        results_by_id: HashMap::new(),
                    };
                }
                if job.succeeded_now() {
                    return BatchResult {
                        landed_ids: vec![whole()],
                        failed_ids: vec![],
                        expired_ids: vec![],
                        results_by_id: HashMap::new(),
                    };
                }
                BatchResult {
                    landed_ids: vec![],
                    failed_ids: vec![whole()],
                    expired_ids: vec![],
                    results_by_id: HashMap::new(),
                }
            }
        }
    }
}

/// The `custom_id` of a provider result line, or `None`. Reads
/// `item["custom_id"]` - the field OpenAI and Anthropic both round-trip on a
/// batch line. Nothing else is read; we never touch the request or response body.
fn custom_id_of(item: &Value) -> Option<String> {
    item.get("custom_id")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

/// Did this per-request line fail? A batch output line carries an `error`
/// (non-null) on failure, or a `response` with a non-2xx `status_code`. We read
/// only those envelope fields - never the body.
fn is_error(item: &Value) -> bool {
    match item.get("error") {
        Some(Value::Null) | None => {}
        Some(_) => return true,
    }
    if let Some(response) = item.get("response") {
        if let Some(code) = response.get("status_code").and_then(|v| v.as_i64()) {
            return !(200..300).contains(&code);
        }
    }
    false
}

// ------------------------------------------------------------------ real seams

/// A monotonic clock in seconds, from a process-start `Instant`. Used when no
/// `clock` seam is injected.
///
/// `OnceLock` is only stable from Rust 1.70 and this client must run on 1.63, so
/// we use `Once` + a static `Mutex<Option<Instant>>`, the same shape `lib.rs`
/// uses for its shared default client. The reference `Instant` is captured once;
/// every reading is the elapsed time since, which is monotonic and never before
/// the epoch.
fn real_monotonic() -> f64 {
    use std::sync::{Mutex, Once};
    static INIT: Once = Once::new();
    static mut START: Option<Mutex<Instant>> = None;
    INIT.call_once(|| {
        // SAFETY: `call_once` runs this once and fences before any read below.
        unsafe {
            START = Some(Mutex::new(Instant::now()));
        }
    });
    // SAFETY: set by `call_once` above and never reassigned; only read here, with
    // the interior mutability behind the `Mutex`.
    let cell = unsafe { START.as_ref().expect("START set by call_once") };
    let start = *cell.lock().unwrap_or_else(|e| e.into_inner());
    start.elapsed().as_secs_f64()
}

/// A weak `[0,1)` pseudo-random for the jitter. No `rand` crate (std-only), and
/// jitter does not need cryptographic quality - it only has to spread a fleet's
/// polls off the same tick. Seeded from the clock and an incrementing counter.
fn weak_rand() -> f64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEED: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let mut x = SEED
        .fetch_add(1, Ordering::Relaxed)
        .wrapping_add(nanos)
        .wrapping_add(0x9E37_79B9_7F4A_7C15);
    // xorshift64*
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    let v = x.wrapping_mul(0x2545_F491_4F6C_DD1D);
    (v >> 11) as f64 / (1u64 << 53) as f64
}
