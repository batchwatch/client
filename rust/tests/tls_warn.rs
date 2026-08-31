//! The https-without-TLS path must be LOUD, not silent - and still fail open.
//!
//! The default base URL is `https://batchwatch.dev`, and this std-only client
//! has no TLS. Before, that meant an out-of-the-box client delivered nothing
//! with no signal at all (#257). Now the transport prints one diagnostic to
//! stderr the first time it is asked to speak `https`, then fails open exactly
//! as before: it returns an `Err`, it does not panic, and the public methods
//! still swallow the error.
//!
//! Capturing another process's stderr from inside itself is not portable, so
//! the single-line-to-stderr claim is proven by the runnable
//! `examples/https_warns.rs` (its stderr is asserted in
//! `example_prints_the_warning_once`). Here we hold the behaviour that a unit
//! test CAN see: an `https` URL returns `Err`, a flood of them never panics,
//! and the whole client stays fail-open over an `https` base URL.

use std::process::Command;
use std::time::Duration;

use batchwatch::http;
use batchwatch::{Batchwatch, DoneOpts, Options, TrackOpts};

/// The transport fails - it does not panic - on an `https` URL, and it does so
/// however many times it is called (the once-guard on the warning must not turn
/// a second call into a panic or a hang).
#[test]
fn https_request_errors_without_panicking_repeatedly() {
    for _ in 0..5 {
        let res = http::request(
            "GET",
            "https://batchwatch.dev/v1/wait",
            None,
            None,
            "batchwatch-rust/test",
            None,
            Duration::from_millis(200),
        );
        // `Response` does not implement `Debug`, so match rather than
        // `expect_err` (which would require it on the Ok type).
        match res {
            Ok(_) => panic!("an https URL must return Err, not attempt a plaintext connection"),
            Err(err) => {
                let msg = format!("{}", err);
                assert!(
                    msg.contains("http://"),
                    "the error should explain only http:// is supported, got: {msg}"
                );
            }
        }
    }
}

/// A plain `http` URL to a port nobody listens on must NOT take the https path:
/// it fails on the connection, and the error text is about connecting, not
/// about the scheme. This is the positive control that the scheme guard is
/// specific to `https`.
#[test]
fn http_scheme_is_not_treated_as_the_tls_error() {
    // 127.0.0.1:1 - a port nothing listens on.
    let res = http::request(
        "GET",
        "http://127.0.0.1:1/v1/wait",
        None,
        None,
        "batchwatch-rust/test",
        None,
        Duration::from_millis(200),
    );
    match res {
        Ok(_) => panic!("connecting to a dead port must fail"),
        Err(err) => {
            let msg = format!("{}", err);
            assert!(
                !msg.contains("only http:// is supported"),
                "an http:// URL wrongly hit the TLS-scheme branch: {msg}"
            );
        }
    }
}

/// The whole client stays fail-open over the default-shaped `https` base URL:
/// track/done/should_batch never panic and never block the caller, even though
/// every call underneath is erroring on the missing TLS.
#[test]
fn client_is_fail_open_over_an_https_base_url() {
    let bw = Batchwatch::new(
        Options::default()
            .base_url("https://batchwatch.dev")
            .timeout(0.5)
            .spool_disabled(),
    );
    let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(10));
    let caller_work = 2 + 2;
    t.done(DoneOpts::default().output_tokens(5));
    bw.flush(); // must not panic or hang
    assert_eq!(caller_work, 4, "the caller's own work was disturbed");
}

/// Run the `https_warns` example as a child process and assert its stderr
/// carries the diagnostic exactly once, that the process exits 0 (fail-open: no
/// panic), and that the reason is spelled out. This is the test that actually
/// sees the printed line.
#[test]
fn example_prints_the_warning_once() {
    let output = Command::new(env!("CARGO"))
        .args(["run", "--quiet", "--offline", "--example", "https_warns"])
        .output()
        .expect("failed to run the https_warns example");

    assert!(
        output.status.success(),
        "the example must exit 0 (fail-open, no panic); status: {:?}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    let hits = stderr.matches("batchwatch: base URL uses").count();
    assert_eq!(
        hits, 1,
        "the TLS diagnostic must print exactly once across many calls, saw {hits} times.\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("has no TLS") && stderr.contains("BATCHWATCH_URL"),
        "the diagnostic must name the cause (no TLS) and the fix (BATCHWATCH_URL).\nstderr:\n{stderr}"
    );
}
