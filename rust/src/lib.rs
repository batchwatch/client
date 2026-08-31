//! # batchwatch
//!
//! The Rust client for [batchwatch](https://batchwatch.dev). Standard library
//! only - no crates, neither for HTTP nor JSON. HTTP is hand-rolled over
//! [`std::net::TcpStream`] (see [`http`]) and JSON in [`json`], exactly the way
//! the Go and Java clients stick to their standard libraries.
//!
//! Two rules shape the whole client:
//!
//! - **It never fails upward.** If batchwatch is down, slow or broken, the
//!   caller's batch job must not notice. Every submission runs on a background
//!   thread with short timeouts, and every error is swallowed. The only
//!   synchronous call is [`Batchwatch::should_batch`], and it returns the
//!   caller's own default when it cannot answer.
//! - **It never sends content.** The body is built from a fixed allowlist of
//!   sixteen fields (see [`fields::ALLOWED_FIELDS`] and [`fields::strip`]); there
//!   is no field to put free text in.
//!
//! ```no_run
//! use batchwatch::{Batchwatch, Options, TrackOpts, DoneOpts, Advice};
//!
//! let bw = Batchwatch::new(Options::default().token("bw_..."));
//! if bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")) {
//!     // queue it
//! }
//! let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
//! t.done(DoneOpts::default().output_tokens(4519));
//! bw.flush();
//! ```

pub mod fields;
pub mod http;
pub mod job;
pub mod json;

mod client;
mod spool;

pub use client::{
    Advice, Batchwatch, BatchwatchAuthError, DoneOpts, Logger, Options, Subscribe, TrackOpts,
    Tracking,
};
pub use job::{
    BatchHandle, BatchJob, BatchJobError, BatchOpts, BatchResult, Handle, PollState,
};
pub use spool::{Record, Spool};

use std::sync::{Arc, Mutex, Once};

/// The client's version, sent in the user-agent (`batchwatch-rust/<version>`).
pub const VERSION: &str = fields::VERSION;

/// Shortcut that uses a shared default client, to get started quickly.
///
/// Mirror of Python's/Go's free `track`. Uses a process-global client with all
/// defaults (`$BATCHWATCH_TOKEN` if set).
///
/// `OnceLock` is only stable from Rust 1.70; the client must run on 1.63, so we
/// use `Once` + a static `Mutex<Option<...>>`, which has been stable since 1.0.
pub fn track(model: &str, opts: TrackOpts) -> Tracking {
    static INIT: Once = Once::new();
    // A raw static holder. Only touched behind `INIT`/`Mutex`, so it is safe.
    static mut SHARED: Option<Mutex<Arc<Batchwatch>>> = None;
    INIT.call_once(|| {
        // SAFETY: `call_once` runs this block exactly once and hands off before
        // anyone reads `SHARED` below (same `INIT` fence).
        unsafe {
            SHARED = Some(Mutex::new(Batchwatch::new(Options::default())));
        }
    });
    // SAFETY: `SHARED` is set by `call_once` above and never changes again;
    // from here it is only read and the interior mutability lives in `Mutex`.
    let cell = unsafe {
        SHARED
            .as_ref()
            .expect("SHARED is initialized by call_once")
    };
    let bw = cell.lock().unwrap_or_else(|e| e.into_inner()).clone();
    bw.track(model, opts)
}
