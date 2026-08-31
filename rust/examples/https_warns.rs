//! Demonstrates the loud-but-fail-open behaviour on an `https` base URL (#257).
//!
//! Run it:
//!
//! ```text
//! cargo run --example https_warns
//! ```
//!
//! It builds a client with the default-shaped `https://batchwatch.dev` base URL
//! - the one an out-of-the-box `cargo add batchwatch` gets - and makes several
//! calls. Because this std-only client has no TLS, every call fails open: the
//! measurement is dropped (spooling is off here) and the reads return the
//! fallback. The point of the example is the ONE line printed to stderr the
//! first time, explaining why nothing is being delivered and how to fix it.
//! The process exits 0: fail-open means no panic.
//!
//! `tests/tls_warn.rs::example_prints_the_warning_once` runs this and asserts
//! the diagnostic appears exactly once.

use batchwatch::{Advice, Batchwatch, DoneOpts, Options, TrackOpts};

fn main() {
    let bw = Batchwatch::new(
        Options::default()
            .base_url("https://batchwatch.dev") // the out-of-the-box default
            .timeout(0.3)
            .spool_disabled(),
    );

    // Several calls, so the once-guard on the diagnostic is exercised: it must
    // print a single line no matter how many calls are made.
    for _ in 0..3 {
        let _ = bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m"));
        let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
        t.done(DoneOpts::default().output_tokens(5));
    }
    bw.flush();

    // If we got here without panicking, fail-open held.
    println!("done - the caller was never interrupted (see stderr for the one-time TLS notice)");
}
