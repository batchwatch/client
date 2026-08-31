//! The batchwatch client.
//!
//! Two rules shape this file.
//!
//! **It never fails upward.** If batchwatch is down, slow or broken, the
//! caller's batch job must not notice. Every network call happens on a
//! background thread (`std::thread::spawn`) with a short read/write timeout on
//! the socket and a bounded connect, and every error is swallowed and sent to
//! the optional debug logger. The only error that ever leaves this module is
//! the caller's own.
//!
//! **It never sends content.** Prompts, replies, system prompts, tool calls,
//! file names - none of it. The body is built from a fixed allowlist of fields:
//! provider, model, mode, endpoint, request count, token counts and timestamps.
//! There is no field to put text in, by construction.
//!
//! ```no_run
//! use batchwatch::{Batchwatch, Options, TrackOpts, DoneOpts, Advice};
//!
//! let bw = Batchwatch::new(Options::default().token("bw_..."));
//!
//! // 1) before you submit: does this belong in the queue?
//! if bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")) {
//!     // job = client.batches.create(...)
//! } else {
//!     // answer = client.chat.completions.create(...)
//! }
//!
//! // 2) measure it
//! let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
//! // ... wait for the job ...
//! t.done(DoneOpts::default().output_tokens(4519));
//! bw.flush();
//! ```

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::fields::{self, ID_WAIT_S, MAX_BATCH, SPOOL_INTERVAL_S, VERSION};
use crate::http;
use crate::json::{self, Value};
use crate::spool::{Record, Spool};

/// A debug logger. Called on every swallowed error; nothing is printed
/// otherwise.
pub type Logger = Arc<dyn Fn(&str) + Send + Sync>;

/// Raised when an action REQUIRES a key and none is set.
///
/// The measurement path fails open - with no key it degrades silently, because
/// a missing telemetry call must never stand in the way of the user's job. But
/// a subscription is an EXPLICIT action against an authorized route: here a
/// silent no-op would be a lie - the user thinks he subscribed, and did not. So
/// we say it out loud instead. Mirror of Python's `BatchwatchAuthError`.
#[derive(Debug, Clone)]
pub struct BatchwatchAuthError(pub String);

impl std::fmt::Display for BatchwatchAuthError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for BatchwatchAuthError {}

/// Setup for a [`Batchwatch`] client. Build with `Options::default()` and chain
/// the fields on - Rust has no named arguments, so a small builder gives the
/// same readability as Python's keyword arguments.
pub struct Options {
    token: Option<String>,
    base_url: Option<String>,
    timeout: Option<f64>,
    enabled: bool,
    logger: Option<Logger>,
    // Path state: `Unset` -> default; `Off` -> spooling off; `Path(p)` -> p.
    spool: SpoolChoice,
}

enum SpoolChoice {
    Unset,
    Off,
    Path(String),
}

impl Default for Options {
    fn default() -> Self {
        Options {
            token: None,
            base_url: None,
            timeout: None,
            enabled: true,
            logger: None,
            spool: SpoolChoice::Unset,
        }
    }
}

impl Options {
    /// The API key. Falls back to `$BATCHWATCH_TOKEN`. Optional to measure,
    /// required to replay a spool.
    pub fn token(mut self, v: impl Into<String>) -> Self {
        self.token = Some(v.into());
        self
    }

    /// Base URL. Default `$BATCHWATCH_URL` or `https://batchwatch.dev`.
    pub fn base_url(mut self, v: impl Into<String>) -> Self {
        self.base_url = Some(v.into());
        self
    }

    /// Seconds per HTTP call. Default `$BATCHWATCH_TIMEOUT` or `2.0`.
    pub fn timeout(mut self, secs: f64) -> Self {
        self.timeout = Some(secs);
        self
    }

    /// `false` makes every network call a no-op.
    pub fn enabled(mut self, v: bool) -> Self {
        self.enabled = v;
        self
    }

    /// A debug logger for swallowed errors.
    pub fn logger(mut self, f: Logger) -> Self {
        self.logger = Some(f);
        self
    }

    /// Path to the spool file.
    pub fn spool(mut self, path: impl Into<String>) -> Self {
        self.spool = SpoolChoice::Path(path.into());
        self
    }

    /// Turn spooling off regardless of everything else.
    pub fn spool_disabled(mut self) -> Self {
        self.spool = SpoolChoice::Off;
        self
    }
}

/// The client. Every submission is non-blocking and fails open.
pub struct Batchwatch {
    token: Option<String>,
    base: String,
    timeout: Duration,
    enabled: bool,
    logger: Logger,
    spool: Option<Arc<Spool>>,

    // Background threads, so `flush()` can wait for them. Cleaned up over time.
    threads: Mutex<Vec<JoinHandle<()>>>,
    // Last self-drain of the spool (monotonic). Guards one-per-minute.
    spool_last: Mutex<Option<Instant>>,
    // Last advice per model (#101). When should_batch answers, we store here
    // what we recommended + the quoted percentiles, so the NEXT completion for
    // the same model can attach them. The correlation is a documented
    // approximation: last-advice-per-model, not per-job.
    last_advice: Mutex<std::collections::HashMap<String, AdviceRecord>>,
}

/// The advice we gave for a model, kept for the later completion (#101).
#[derive(Clone)]
struct AdviceRecord {
    acted_verdict: bool,
    /// The max_wait the caller asked about, in seconds. `None` if we could not
    /// make sense of it.
    deadline_s: Option<f64>,
    quoted_p50_s: Option<f64>,
    quoted_p90_s: Option<f64>,
}

impl AdviceRecord {
    /// The fields that may be attached to a completion (#101). Only non-`None`
    /// values come along: if a percentile or a deadline is missing, the field
    /// is OMITTED entirely - we do not invent a zero (rule #30).
    fn outcome_fields(&self) -> Vec<(String, Value)> {
        let mut out: Vec<(String, Value)> =
            vec![("acted_verdict".to_string(), Value::Bool(self.acted_verdict))];
        if let Some(v) = self.deadline_s {
            out.push(("deadline_s".to_string(), Value::Float(v)));
        }
        if let Some(v) = self.quoted_p50_s {
            out.push(("quoted_p50_s".to_string(), Value::Float(v)));
        }
        if let Some(v) = self.quoted_p90_s {
            out.push(("quoted_p90_s".to_string(), Value::Float(v)));
        }
        out
    }
}

impl Batchwatch {
    /// Build a client. `enabled` is true by default.
    pub fn new(o: Options) -> Arc<Self> {
        let token = o
            .token
            .or_else(|| std::env::var("BATCHWATCH_TOKEN").ok())
            .filter(|t| !t.is_empty());

        let base = o
            .base_url
            .unwrap_or_else(fields::standard_url)
            .trim_end_matches('/')
            .to_string();

        let timeout_s = o.timeout.unwrap_or_else(fields::standard_timeout);
        let timeout = Duration::from_secs_f64(if timeout_s > 0.0 { timeout_s } else { 2.0 });

        let logger: Logger = o.logger.unwrap_or_else(|| Arc::new(|_: &str| {}));

        // Path: `Unset` -> default; `Off` -> off; `Path` -> the given path.
        let path: Option<String> = match o.spool {
            SpoolChoice::Unset => fields::standard_spool(),
            SpoolChoice::Off => None,
            SpoolChoice::Path(p) => Some(p),
        };

        // Without a key /v1/calls/complete cannot accept, so a spool file could
        // never be sent. So we simply do not write it.
        let spool = match (&path, &token) {
            (Some(path), Some(_)) => {
                let mut s = Spool::new(path);
                let lg = logger.clone();
                s.set_logger(Box::new(move |m| lg(m)));
                Some(Arc::new(s))
            }
            _ => {
                if path.is_some() && token.is_none() {
                    logger(
                        "batchwatch: no token - spool turned off \
                         (/v1/calls/complete requires a key)",
                    );
                }
                None
            }
        };

        Arc::new(Batchwatch {
            token,
            base,
            timeout,
            enabled: o.enabled,
            logger,
            spool,
            threads: Mutex::new(Vec::new()),
            spool_last: Mutex::new(None),
            last_advice: Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// Whether spooling is active (token present and a path chosen).
    pub fn spool_active(&self) -> bool {
        self.spool.is_some()
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn token(&self) -> Option<&str> {
        self.token.as_deref()
    }

    // -------------------------------------------------------------- core

    /// One HTTP call. Returns `Err` on error - only the public methods
    /// swallow. The reply is parsed to an object (`None` on an empty body).
    fn call(
        &self,
        path: &str,
        method: &str,
        body: Option<&Value>,
        idem: Option<&str>,
        timeout: Option<Duration>,
    ) -> Result<Option<Value>, http::HttpError> {
        let to = timeout.unwrap_or(self.timeout);
        let data = body.map(json::write);
        let ua = format!("batchwatch-rust/{}", VERSION);
        let url = format!("{}{}", self.base, path);
        let res = http::request(
            method,
            &url,
            data.as_deref(),
            self.token.as_deref(),
            &ua,
            idem,
            to,
        )?;
        if !(200..300).contains(&res.status) {
            return Err(http::HttpError(format!("HTTP {}", res.status)));
        }
        if res.body.trim().is_empty() {
            Ok(None)
        } else {
            Ok(json::read_object(&res.body))
        }
    }

    /// Run `fn` on a background thread. Errors are swallowed - this must never
    /// take the caller's own call down with it.
    fn background<F>(self: &Arc<Self>, f: F)
    where
        F: FnOnce(Arc<Batchwatch>) + Send + 'static,
    {
        if !self.enabled {
            return;
        }
        let me = Arc::clone(self);
        let handle = thread::spawn(move || {
            f(me);
        });
        let mut guard = self.threads.lock().unwrap_or_else(|e| e.into_inner());
        // Clean up finished threads, so the list does not grow without end.
        guard.retain(|h| !h.is_finished());
        guard.push(handle);
    }

    /// Wait for outstanding submissions. Call it before the process exits.
    pub fn flush(&self) {
        // Take the list out under the lock and join outside it, so a background
        // thread that cleans up itself does not deadlock against us.
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.threads.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.join();
        }
    }

    // ---------------------------------------------------------- decision

    /// What the queue is doing right now, or `None` if we cannot tell.
    pub fn wait_now(&self, model: &str, provider: &str, mode: &str) -> Option<Value> {
        let provider = if provider.is_empty() { "openai" } else { provider };
        let mode = if mode.is_empty() { "batch" } else { mode };
        let q = format!(
            "/v1/wait?provider={}&model={}&mode={}",
            enc(provider),
            enc(model),
            enc(mode)
        );
        match self.call(&q, "GET", None, None, None) {
            Ok(Some(r)) => {
                if r.get("verdict").and_then(|v| v.as_str()) == Some("insufficient_data") {
                    None
                } else {
                    Some(r)
                }
            }
            Ok(None) => None,
            Err(e) => {
                (self.logger)(&format!("batchwatch wait failed: {}", e));
                None
            }
        }
    }

    /// The whole verdict. Returns `None` if we cannot answer.
    ///
    /// `output_tokens` is usually UNKNOWN at this point - the model decides
    /// them. The default is therefore `None`, not zero. Sending zero would make
    /// the server compute the saving on zero output, and output costs five to
    /// six times as much as input: the answer would be systematically too low,
    /// with nobody able to see it. If you know a ceiling, pass `max_tokens`.
    pub fn advice(&self, model: &str, a: &Advice) -> Option<Value> {
        let provider = a.provider.as_deref().unwrap_or("openai");
        let risk = a.risk.as_deref().unwrap_or("p90");
        let mut q = format!(
            "/v1/should-i-batch?provider={}&model={}&risk={}",
            enc(provider),
            enc(model),
            enc(risk)
        );
        if let Some(v) = a.input_tokens {
            q.push_str(&format!("&input_tokens={}", v));
        }
        if let Some(v) = a.output_tokens {
            q.push_str(&format!("&output_tokens={}", v));
        }
        if let Some(v) = a.max_tokens {
            q.push_str(&format!("&max_tokens={}", v));
        }
        if let Some(w) = &a.max_wait {
            q.push_str(&format!("&max_wait={}", enc(w)));
        }
        match self.call(&q, "GET", None, None, None) {
            Ok(r) => r,
            Err(e) => {
                (self.logger)(&format!("batchwatch advice failed: {}", e));
                None
            }
        }
    }

    /// The measurements THIS key has contributed, or `None` if we cannot say.
    ///
    /// `GET /v1/calls/mine` is the only readback there is: no route serves a
    /// single call by id, and none serves anyone else's rows. Use it to confirm
    /// a measurement landed after `track()`/`measure()` or a spool flush. The
    /// row comes back verbatim - `{ "label", "count", "next", "calls": [...],
    /// "note" }` - with no key renamed. `next` is a ready-made relative URL for
    /// the following page (`null` on the last), keyed on `started_server` so a
    /// walk cannot skip a row that arrives mid-walk.
    ///
    /// `after` (unix seconds) returns only rows with `started_server` strictly
    /// greater; pass `0` for the first page. `limit` is clamped server-side to
    /// 1-1000 (default 500); pass `0` to leave it to the server.
    ///
    /// The route is per-key. Without a token there is nothing to read, so - like
    /// every other read here - we log and return `None` rather than call.
    pub fn my_calls(&self, after: u64, limit: u32) -> Option<Value> {
        if self.token.is_none() {
            (self.logger)("batchwatch my_calls: requires a key - none set");
            return None;
        }
        let mut q = String::from("/v1/calls/mine");
        let mut sep = '?';
        if after > 0 {
            q.push_str(&format!("{}after={}", sep, after));
            sep = '&';
        }
        if limit > 0 {
            q.push_str(&format!("{}limit={}", sep, limit));
        }
        match self.call(&q, "GET", None, None, None) {
            Ok(r) => r,
            Err(e) => {
                (self.logger)(&format!("batchwatch my_calls failed: {}", e));
                None
            }
        }
    }

    /// THIS key's tier, contribution status and quota, or `None` if we cannot say.
    ///
    /// `GET /v1/keys/current` returns the row verbatim - `{ "label", "tier",
    /// "contributing", "recent_measurements", "required", "window_days",
    /// "delayed_by_s", "live", "quota": { ... } }`. `tier` is the effective tier
    /// derived from your measurements (`free`/`contributor`; only `paid` is
    /// operator-assigned).
    ///
    /// The route is per-key. Without a token there is no key to describe, so -
    /// like every other read here - we log and return `None` rather than call.
    pub fn key_status(&self) -> Option<Value> {
        if self.token.is_none() {
            (self.logger)("batchwatch key_status: requires a key - none set");
            return None;
        }
        match self.call("/v1/keys/current", "GET", None, None, None) {
            Ok(r) => r,
            Err(e) => {
                (self.logger)(&format!("batchwatch key_status failed: {}", e));
                None
            }
        }
    }

    /// true/false. On any doubt you get your own default (`a.fallback`) back.
    ///
    /// We never guess on the caller's behalf: if we cannot answer, the caller
    /// gets their own predetermined value. The default is `false` - "run it
    /// synchronously" - which is the safe way to be wrong, because a synchronous
    /// call just costs more, while an unexpected eight-hour queue can take a
    /// product down. This is the ONLY synchronous call in the client.
    pub fn should_batch(&self, model: &str, a: Advice) -> bool {
        let fallback = a.fallback;
        match self.advice(model, &a) {
            None => fallback,
            Some(r) => {
                let reply = match r.get("verdict").and_then(|v| v.as_str()) {
                    Some("run_batch") => true,
                    Some("run_sync") | Some("batch_at") => false,
                    _ => fallback,
                };
                self.remember_advice(model, reply, a.max_wait.as_deref(), &r);
                reply
            }
        }
    }

    /// Store the advice we just gave for THIS model (#101). Only numbers and
    /// our own decision end up here - no user data. The quoted percentiles are
    /// taken from the server's reply; if one of them is missing, we store `None`
    /// and simply do not attach it (rule #30: no invented 0).
    fn remember_advice(&self, model: &str, acted_verdict: bool, max_wait: Option<&str>, reply: &Value) {
        let record = AdviceRecord {
            acted_verdict,
            deadline_s: max_wait.and_then(fields::parse_seconds),
            quoted_p50_s: reply.get("p50_s").and_then(|v| v.as_f64()),
            quoted_p90_s: reply.get("p90_s").and_then(|v| v.as_f64()),
        };
        let mut guard = self.last_advice.lock().unwrap_or_else(|e| e.into_inner());
        guard.insert(model.to_string(), record);
    }

    /// The most recent advice for a model, or `None`. The approximation is
    /// last-advice-per-model: the newest should_batch attaches to the next
    /// completion of the same model.
    fn recall_advice(&self, model: &str) -> Option<AdviceRecord> {
        let guard = self.last_advice.lock().unwrap_or_else(|e| e.into_inner());
        guard.get(model).cloned()
    }

    /// Report a deadline-guard outcome down the existing #101 path.
    ///
    /// The deadline guard is a should_batch-style prediction carried out: when it
    /// falls back, the outcome is the server's `run_sync` case ("batching would
    /// have missed"). #101 already carries exactly that - a completion
    /// measurement bearing `acted_verdict` and `deadline_s`, which the server
    /// judges against its own measured duration. So we seed the same per-model
    /// advice slot `should_batch` writes and emit a completion through the SAME
    /// `track()` path - no second reporter, no new route.
    ///
    /// A completion in time carries `acted_verdict=true` (the batch held the
    /// deadline); a fallback carries `false`. Both sides are reported, which is
    /// what keeps the accuracy number honest. Percentiles are omitted, not
    /// invented as zero (rule #30): the guard did not quote a p90.
    pub(crate) fn record_job_outcome(
        self: &Arc<Self>,
        model: &str,
        provider: &str,
        acted_verdict: bool,
        deadline_s: Option<f64>,
    ) {
        {
            let mut guard = self.last_advice.lock().unwrap_or_else(|e| e.into_inner());
            guard.insert(
                model.to_string(),
                AdviceRecord {
                    acted_verdict,
                    deadline_s,
                    quoted_p50_s: None,
                    quoted_p90_s: None,
                },
            );
        }
        let t = self.track(model, TrackOpts::default().provider(provider).mode("batch"));
        t.done(DoneOpts::default());
    }

    // -------------------------------------------------------- subscription

    /// Subscribe to outcome alerts for THIS key. Returns the created row.
    ///
    /// `channel` is `"webhook"` or `"slack"`, `target` an https-URL. Configure
    /// the optional bits with a [`Subscribe`] builder: `secret` applies only to
    /// webhook (omit it and the server makes one itself and returns the
    /// plaintext ONCE in `secret` - read it here and configure your receiver, it
    /// never comes again); `providers` / `models` are comma-strings (omit = all)
    /// and `min_severity` is `"degraded"` or `"severe"`.
    ///
    /// Unlike the measurement path, this one does NOT fail open: subscribing is
    /// an explicit action against an authorized route, so without a key we return
    /// `Err(BatchwatchAuthError)` rather than silently pretend. A transport error
    /// (batchwatch unreachable) also surfaces, so the caller knows the
    /// subscription did not land.
    pub fn subscribe(&self, opts: Subscribe) -> Result<Option<Value>, BatchwatchAuthError> {
        self.require_key("subscribe")?;
        let mut body: Vec<(String, Value)> = vec![
            ("channel".to_string(), Value::Str(opts.channel)),
            ("target".to_string(), Value::Str(opts.target)),
        ];
        for (name, value) in [
            ("secret", opts.secret),
            ("providers", opts.providers),
            ("models", opts.models),
            ("min_severity", opts.min_severity),
        ] {
            if let Some(v) = value {
                body.push((name.to_string(), Value::Str(v)));
            }
        }
        let payload = Value::Object(body);
        match self.call("/v1/subscriptions", "POST", Some(&payload), None, None) {
            Ok(r) => Ok(r),
            Err(e) => {
                (self.logger)(&format!("batchwatch subscribe failed: {}", e));
                Ok(None)
            }
        }
    }

    /// THIS key's active subscriptions, as a list. Never the secret.
    ///
    /// Unwraps the server's `{"subscriptions": [...]}` and returns the list. Like
    /// [`Batchwatch::subscribe`] this does NOT fail open on a missing key - it
    /// returns `Err(BatchwatchAuthError)`. An unreachable server yields an empty
    /// list.
    pub fn subscriptions(&self) -> Result<Vec<Value>, BatchwatchAuthError> {
        self.require_key("subscriptions")?;
        match self.call("/v1/subscriptions", "GET", None, None, None) {
            Ok(Some(r)) => Ok(r
                .get("subscriptions")
                .and_then(|v| v.as_array())
                .map(|a| a.to_vec())
                .unwrap_or_default()),
            Ok(None) => Ok(Vec::new()),
            Err(e) => {
                (self.logger)(&format!("batchwatch subscriptions failed: {}", e));
                Ok(Vec::new())
            }
        }
    }

    /// Revoke one of your OWN subscriptions by numeric id. Returns the response.
    ///
    /// Like [`Batchwatch::subscribe`] this does NOT fail open on a missing key -
    /// it returns `Err(BatchwatchAuthError)`.
    pub fn unsubscribe(&self, sub_id: u64) -> Result<Option<Value>, BatchwatchAuthError> {
        self.require_key("unsubscribe")?;
        let path = format!("/v1/subscriptions/{}", sub_id);
        match self.call(&path, "DELETE", None, None, None) {
            Ok(r) => Ok(r),
            Err(e) => {
                (self.logger)(&format!("batchwatch unsubscribe failed: {}", e));
                Ok(None)
            }
        }
    }

    /// Raise clearly if there is no key. The subscription routes are per-key -
    /// without one there is no one to bind the subscription to.
    fn require_key(&self, action: &str) -> Result<(), BatchwatchAuthError> {
        if self.token.is_none() {
            return Err(BatchwatchAuthError(format!(
                "batchwatch: {} requires a key - set token=... or $BATCHWATCH_TOKEN",
                action
            )));
        }
        Ok(())
    }

    // --------------------------------------------------------- measurement

    /// Measure one call. The submission happens in the background; returns
    /// immediately. Close the measurement with [`Tracking::done`].
    pub fn track(self: &Arc<Self>, model: &str, opts: TrackOpts) -> Tracking {
        Tracking::start(Arc::clone(self), model, opts)
    }

    /// Measure one call and close the measurement for you, as `failed` if `f`
    /// returns an error - and the error is returned untouched. We swallow our
    /// own errors, never the caller's.
    pub fn measure<T, E, F>(self: &Arc<Self>, model: &str, opts: TrackOpts, f: F) -> Result<T, E>
    where
        F: FnOnce(&Tracking) -> Result<T, E>,
    {
        let t = self.track(model, opts);
        match f(&t) {
            Ok(v) => {
                t.done(DoneOpts::default());
                Ok(v)
            }
            Err(e) => {
                t.done(DoneOpts::default().status("failed"));
                Err(e)
            }
        }
    }

    // ------------------------------------------------------------ job (#178)

    /// A high-level batch job: deadline guard (#178) + poll loop (#179) +
    /// partial completion (#180).
    ///
    /// The epic's promise: *we take the callable, never the payload*. You give us
    /// the two callables - the batch-create and the synchronous fallback - and we
    /// run them, watch the deadline, poll the batch, and hand back a result. We
    /// never see or construct the provider payload, exactly as with `track()`.
    ///
    /// ```no_run
    /// use batchwatch::{Batchwatch, Options, BatchOpts, BatchJobError};
    /// let bw = Batchwatch::new(Options::default().token("bw_..."));
    /// let mut job = bw.batch("gpt-5.6-sol", BatchOpts::default().deadline("15m")
    ///     .on_deadline(|| Ok(run_sync())));
    /// job.submit::<_, BatchJobError>(|| Ok(create_batch())).unwrap();
    /// let result = job.result().unwrap();
    /// # fn run_sync() -> batchwatch::Handle { unimplemented!() }
    /// # fn create_batch() -> batchwatch::Handle { unimplemented!() }
    /// ```
    ///
    /// If the batch finishes before the deadline you get its result; if the
    /// deadline arrives first we cancel the batch (best-effort), run the fallback
    /// and return that instead - so the caller's job always gets an answer, on
    /// time. Every fallback is reported down the existing #101 accuracy path
    /// (`acted_verdict=false` on a completion); nothing new is sent. See
    /// [`crate::job::BatchJob`] for the full contract.
    pub fn batch<H, R>(
        self: &Arc<Self>,
        model: &str,
        opts: crate::job::BatchOpts<H, R>,
    ) -> crate::job::BatchJob<H, R>
    where
        H: crate::job::BatchHandle + Clone + Into<R>,
    {
        crate::job::BatchJob::new(Arc::clone(self), model, opts)
    }

    // ---------------------------------------------------------------- spool

    /// Send everything waiting on disk. Returns the number accepted.
    ///
    /// Synchronous and safe to call from a shutdown hook. Never throws. Records
    /// the server rejects as invalid are dropped - they never become valid -
    /// and the count is logged.
    pub fn flush_spool(&self, timeout: Option<Duration>) -> usize {
        let spool = match &self.spool {
            Some(s) if self.enabled => s,
            _ => return 0,
        };
        let records = spool.take();
        if records.is_empty() {
            return 0;
        }
        let to = timeout.unwrap_or_else(|| {
            let ten = Duration::from_secs(10);
            if self.timeout > ten {
                self.timeout
            } else {
                ten
            }
        });

        let mut sent = 0usize;
        let mut rest: Vec<Record> = records;
        while !rest.is_empty() {
            let n = MAX_BATCH.min(rest.len());
            let group: Vec<Record> = rest.drain(..n).collect();
            // The key is derived from the group itself: a replay after a crash
            // chunks the records identically (the spool preserves order), so
            // the key is the same and the server dedups the double write.
            let idem = fields::idem_complete(&group);
            let body = Value::Array(
                group
                    .iter()
                    .map(|r| Value::Object(r.clone()))
                    .collect(),
            );
            match self.call("/v1/calls/complete", "POST", Some(&body), idem.as_deref(), Some(to)) {
                Ok(r) => {
                    if let Some(v) = r {
                        if let Some(acc) = v.get("accepted").and_then(|x| x.as_i64()) {
                            sent += acc.max(0) as usize;
                        }
                        let rejected = v
                            .get("rejected")
                            .and_then(|x| x.as_i64())
                            .unwrap_or(0);
                        if rejected > 0 {
                            (self.logger)(&format!(
                                "batchwatch: {} spooled measurements were rejected and dropped",
                                rejected
                            ));
                        }
                    }
                }
                Err(e) => {
                    (self.logger)(&format!("batchwatch: spool could not be sent: {}", e));
                    // The group that failed stays put together with the rest.
                    let mut keep = group;
                    keep.extend(rest);
                    spool.keep(&keep);
                    return sent;
                }
            }
        }
        spool.keep(&[]);
        (self.logger)(&format!("batchwatch: {} spooled measurements sent", sent));
        sent
    }

    /// Called from the background thread AFTER a successful call - so we know
    /// the network is up right now, and we avoid hammering a server that is not
    /// answering anyway. At most once a minute.
    fn maybe_drain_spool(&self) {
        if self.spool.is_none() {
            return;
        }
        {
            let mut last = self.spool_last.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            if let Some(prev) = *last {
                if now.duration_since(prev) < Duration::from_secs_f64(SPOOL_INTERVAL_S) {
                    return;
                }
            }
            *last = Some(now);
        }
        self.flush_spool(None);
    }

    /// Store a COMPLETED measurement that could not be delivered.
    fn spool_measurement(&self, body: Record) {
        match &self.spool {
            Some(s) => {
                s.append(&body);
            }
            None => (self.logger)("batchwatch: the measurement was lost (no spool)"),
        }
    }
}

/// Query for [`Batchwatch::advice`] / [`Batchwatch::should_batch`]. Build with
/// `Advice::default()` and chain the fields on. `output_tokens` is omitted when
/// `None` - never send it as 0 unless you mean 0.
#[derive(Default, Clone)]
pub struct Advice {
    max_wait: Option<String>,
    provider: Option<String>,
    risk: Option<String>,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    max_tokens: Option<u64>,
    fallback: bool,
}

impl Advice {
    pub fn max_wait(mut self, v: impl Into<String>) -> Self {
        self.max_wait = Some(v.into());
        self
    }
    pub fn provider(mut self, v: impl Into<String>) -> Self {
        self.provider = Some(v.into());
        self
    }
    pub fn risk(mut self, v: impl Into<String>) -> Self {
        self.risk = Some(v.into());
        self
    }
    pub fn input_tokens(mut self, v: u64) -> Self {
        self.input_tokens = Some(v);
        self
    }
    pub fn output_tokens(mut self, v: u64) -> Self {
        self.output_tokens = Some(v);
        self
    }
    pub fn max_tokens(mut self, v: u64) -> Self {
        self.max_tokens = Some(v);
        self
    }
    /// The value [`Batchwatch::should_batch`] returns when we cannot answer.
    /// Default `false` = "run it synchronously".
    pub fn fallback(mut self, v: bool) -> Self {
        self.fallback = v;
        self
    }
}

/// Setup for [`Batchwatch::subscribe`]. `channel` and `target` are required;
/// build with `Subscribe::new(channel, target)` and chain the rest on. A field
/// left `None` is not sent - the body carries only what you set.
#[derive(Clone)]
pub struct Subscribe {
    channel: String,
    target: String,
    secret: Option<String>,
    providers: Option<String>,
    models: Option<String>,
    min_severity: Option<String>,
}

impl Subscribe {
    /// A new subscription. `channel` is `"webhook"` or `"slack"`, `target` the
    /// https-URL to deliver to.
    pub fn new(channel: impl Into<String>, target: impl Into<String>) -> Self {
        Subscribe {
            channel: channel.into(),
            target: target.into(),
            secret: None,
            providers: None,
            models: None,
            min_severity: None,
        }
    }
    /// The webhook signing secret. Omit it and the server makes one and returns
    /// the plaintext ONCE in the reply's `secret`. Ignored for slack.
    pub fn secret(mut self, v: impl Into<String>) -> Self {
        self.secret = Some(v.into());
        self
    }
    /// Comma-string of providers to alert on (omit = all).
    pub fn providers(mut self, v: impl Into<String>) -> Self {
        self.providers = Some(v.into());
        self
    }
    /// Comma-string of models to alert on (omit = all).
    pub fn models(mut self, v: impl Into<String>) -> Self {
        self.models = Some(v.into());
        self
    }
    /// `"degraded"` or `"severe"` - the floor severity to alert on.
    pub fn min_severity(mut self, v: impl Into<String>) -> Self {
        self.min_severity = Some(v.into());
        self
    }
}

/// Setup for a measurement. `input_tokens` is an `Option`, so an unknown count
/// becomes `null` on the wire.
#[derive(Default, Clone)]
pub struct TrackOpts {
    provider: Option<String>,
    mode: Option<String>,
    requests: Option<u64>,
    input_tokens: Option<u64>,
    endpoint: Option<String>,
}

impl TrackOpts {
    pub fn provider(mut self, v: impl Into<String>) -> Self {
        self.provider = Some(v.into());
        self
    }
    pub fn mode(mut self, v: impl Into<String>) -> Self {
        self.mode = Some(v.into());
        self
    }
    pub fn requests(mut self, v: u64) -> Self {
        self.requests = Some(v);
        self
    }
    pub fn input_tokens(mut self, v: u64) -> Self {
        self.input_tokens = Some(v);
        self
    }
    pub fn endpoint(mut self, v: impl Into<String>) -> Self {
        self.endpoint = Some(v.into());
        self
    }
}

/// Close setup. `output_tokens` is an `Option`: leave it `None` when you do not
/// know it, and it is sent as `null`, never 0. Use `output_tokens(0)` for an
/// explicit zero.
#[derive(Default, Clone)]
pub struct DoneOpts {
    output_tokens: Option<u64>,
    status: Option<String>,
    ttfb_ms: Option<u64>,
}

impl DoneOpts {
    pub fn output_tokens(mut self, v: u64) -> Self {
        self.output_tokens = Some(v);
        self
    }
    pub fn status(mut self, v: impl Into<String>) -> Self {
        self.status = Some(v.into());
        self
    }
    pub fn ttfb_ms(mut self, v: u64) -> Self {
        self.ttfb_ms = Some(v);
        self
    }
}

/// Shared state for one measurement in flight. The `id` from the start call is
/// landed by the background thread; the completion waits briefly for it.
struct Shared {
    id: Mutex<Option<String>>,
    // Signalled when the start call has resolved (id set or not).
    id_ready: (Mutex<bool>, Condvar),
    finished: AtomicBool,
}

/// Handle for one measurement in flight. Returned by [`Batchwatch::track`].
/// [`Tracking::done`] is safe to call from any thread; `done` is idempotent.
pub struct Tracking {
    bw: Arc<Batchwatch>,
    // The base body (provider/model/mode/requests/endpoint) in fixed order.
    body: Vec<(String, Value)>,
    input_tokens: Mutex<Option<u64>>,
    t0: f64,
    shared: Arc<Shared>,
}

impl Tracking {
    fn start(bw: Arc<Batchwatch>, model: &str, opts: TrackOpts) -> Tracking {
        let provider = opts.provider.unwrap_or_else(|| "openai".to_string());
        let mode = opts.mode.unwrap_or_else(|| "batch".to_string());
        let requests = opts.requests.unwrap_or(1);
        let endpoint = match opts.endpoint {
            Some(e) if !e.is_empty() => Value::Str(e),
            _ => Value::Null,
        };

        let body: Vec<(String, Value)> = vec![
            ("provider".to_string(), Value::Str(provider)),
            ("model".to_string(), Value::Str(model.to_string())),
            ("mode".to_string(), Value::Str(mode)),
            ("requests".to_string(), Value::Int(requests as i64)),
            ("endpoint".to_string(), endpoint),
        ];

        let shared = Arc::new(Shared {
            id: Mutex::new(None),
            id_ready: (Mutex::new(false), Condvar::new()),
            finished: AtomicBool::new(false),
        });

        let t = Tracking {
            bw: Arc::clone(&bw),
            body,
            input_tokens: Mutex::new(opts.input_tokens),
            t0: fields::now_s(),
            shared: Arc::clone(&shared),
        };

        if !bw.enabled {
            // Nothing to wait for.
            Self::signal_id_ready(&shared);
            return t;
        }

        // Build the start body NOW, on the caller's thread, so the timestamp is
        // the real submission time.
        let mut start_body = t.body.clone();
        start_body.push((
            "input_tokens".to_string(),
            int_or_null(*t.input_tokens.lock().unwrap()),
        ));
        start_body.push(("started_at".to_string(), Value::Str(fields::iso(t.t0))));
        let start_body = fields::strip(start_body);
        // The key is derived from the start body, so it is deterministic per
        // record.
        let start_idem = fields::idem_start(&start_body);

        let shared_bg = Arc::clone(&shared);
        bw.background(move |bw| {
            let body = Value::Object(start_body);
            let result = bw.call("/v1/calls", "POST", Some(&body), Some(&start_idem), None);
            match result {
                Ok(Some(r)) => {
                    if let Some(id) = r.get("id").and_then(|v| v.as_str()) {
                        *shared_bg.id.lock().unwrap() = Some(id.to_string());
                    }
                    if let Some(w) = r.get("warning").and_then(|v| v.as_str()) {
                        (bw.logger)(&format!("batchwatch: {}", w));
                    }
                    Self::signal_id_ready(&shared_bg);
                    bw.maybe_drain_spool();
                }
                Ok(None) => {
                    Self::signal_id_ready(&shared_bg);
                }
                Err(e) => {
                    (bw.logger)(&format!("batchwatch unavailable: {}", e));
                    Self::signal_id_ready(&shared_bg);
                }
            }
        });

        t
    }

    fn signal_id_ready(shared: &Shared) {
        let (lock, cvar) = &shared.id_ready;
        let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
        *ready = true;
        cvar.notify_all();
    }

    /// Update the token count when it is only known after submission.
    pub fn started(&self, input_tokens: u64) {
        *self.input_tokens.lock().unwrap() = Some(input_tokens);
    }

    /// Close the measurement. Safe to call more than once; only the first call
    /// does anything.
    ///
    /// `output_tokens` becomes `null` when `None`. It is never defaulted to
    /// zero: zero is a measurement, absence is not, and the server prices them
    /// differently on purpose.
    pub fn done(&self, opts: DoneOpts) {
        if self
            .shared
            .finished
            .swap(true, Ordering::SeqCst)
        {
            return; // already closed
        }

        let end = fields::now_s();
        let status = opts.status.unwrap_or_else(|| "completed".to_string());
        let output_tokens = opts.output_tokens;
        let ttfb_ms = opts.ttfb_ms;
        let input_tokens = *self.input_tokens.lock().unwrap();
        let t0 = self.t0;
        let body = self.body.clone();
        let shared = Arc::clone(&self.shared);

        // The outcome measurement (#101): the most recent advice for THIS model,
        // attached to the completion. No advice -> empty -> the fields are
        // omitted entirely.
        let model = body
            .iter()
            .find(|(k, _)| k == "model")
            .and_then(|(_, v)| v.as_str())
            .unwrap_or("")
            .to_string();
        let advice_fields: Vec<(String, Value)> = self
            .bw
            .recall_advice(&model)
            .map(|r| r.outcome_fields())
            .unwrap_or_default();

        self.bw.background(move |bw| {
            // Wait briefly for the id to land from the start call.
            wait_id_ready(&shared, Duration::from_secs_f64(ID_WAIT_S));
            let id = shared.id.lock().unwrap().clone();

            // The full body for the /v1/calls/complete fallback and the spool.
            let mut full = body.clone();
            full.push(("input_tokens".to_string(), int_or_null(input_tokens)));
            full.push(("output_tokens".to_string(), int_or_null(output_tokens)));
            full.push(("status".to_string(), Value::Str(status.clone())));
            full.push(("started_at".to_string(), Value::Str(fields::iso(t0))));
            full.push(("ended_at".to_string(), Value::Str(fields::iso(end))));
            full.push(("ttfb_ms".to_string(), int_or_null(ttfb_ms)));
            full.extend(advice_fields.iter().cloned());
            let full = fields::strip(full);

            if let Some(id) = id {
                if !id.is_empty() {
                    let mut patch_pairs = vec![
                        ("status".to_string(), Value::Str(status.clone())),
                        ("output_tokens".to_string(), int_or_null(output_tokens)),
                        ("ttfb_ms".to_string(), int_or_null(ttfb_ms)),
                        ("ended_at".to_string(), Value::Str(fields::iso(end))),
                    ];
                    patch_pairs.extend(advice_fields.iter().cloned());
                    let patch = fields::strip(patch_pairs);
                    let patch_body = Value::Object(patch);
                    // No key: PATCH /v1/calls/{id} is not one of the server's
                    // idempotent write routes (the id addresses the row itself).
                    match bw.call(
                        &format!("/v1/calls/{}", id),
                        "PATCH",
                        Some(&patch_body),
                        None,
                        None,
                    ) {
                        Ok(_) => return,
                        Err(e) => {
                            // The server already has the start. A spooled
                            // resubmission could therefore create a duplicate if
                            // the PATCH did reach after all - chosen on purpose:
                            // a duplicate can be seen in the dataset, a lost
                            // measurement cannot.
                            (bw.logger)(&format!("batchwatch: PATCH failed ({}) - spooling", e));
                            bw.spool_measurement(full);
                            return;
                        }
                    }
                }
            }

            // The start call never got through. Send the whole measurement at
            // once. The key is derived from the measurement, so a later spool
            // replay of exactly this record carries the SAME key and is deduped
            // (#30).
            let complete_idem = fields::idem_complete(std::slice::from_ref(&full));
            let complete_body = Value::Object(full.clone());
            match bw.call("/v1/calls/complete", "POST", Some(&complete_body), complete_idem.as_deref(), None) {
                Ok(_) => {}
                Err(e) => {
                    (bw.logger)(&format!("batchwatch: complete failed ({}) - spooling", e));
                    bw.spool_measurement(full);
                }
            }
        });
    }

    /// Record the job as not completed. An unfinished wait is not a wait.
    pub fn failed(&self, status: &str) {
        let s = if status.is_empty() { "failed" } else { status };
        self.done(DoneOpts::default().status(s));
    }
}

/// Wait up to `d` for the start call to resolve.
fn wait_id_ready(shared: &Shared, d: Duration) {
    let (lock, cvar) = &shared.id_ready;
    let mut ready = lock.lock().unwrap_or_else(|e| e.into_inner());
    let deadline = Instant::now() + d;
    while !*ready {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let (g, _timeout) = cvar
            .wait_timeout(ready, deadline - now)
            .unwrap_or_else(|e| e.into_inner());
        ready = g;
    }
}

/// An `Option<u64>` to either the number or literal `null`. The whole
/// token-pointer discipline lives here: `None` -> `null`, `Some(0)` -> 0.
fn int_or_null(v: Option<u64>) -> Value {
    match v {
        Some(n) => Value::Int(n as i64),
        None => Value::Null,
    }
}

/// URL-encode a query value (percent-encoding everything that is not an
/// unreserved char). Hand-rolled, so we stick to std.
fn enc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{:02X}", b)),
        }
    }
    out
}
