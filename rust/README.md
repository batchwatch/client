# batchwatch — Rust client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

**No dependencies.** The standard library only — `std::net`, `std::thread`,
`std::sync`, `std::fs`, `std::time` — and nothing else. HTTP is hand-rolled
over `std::net::TcpStream` and JSON over a small in-crate writer/reader
(`src/json.rs`), exactly the way the Go and Java clients keep to their own
standard libraries. `Cargo.toml` has an empty `[dependencies]`.

## Install

    cargo add batchwatch

On [crates.io](https://crates.io/crates/batchwatch) — it has no third-party
imports, so nothing else is pulled in. Or add it as a path or git dependency:

```toml
# Cargo.toml
[dependencies]
batchwatch = { git = "https://github.com/batchwatch/client", branch = "main" }
# or vendor: batchwatch = { path = "../batchwatch/clients/rust" }
```

## Two lines

```rust
use batchwatch::{Batchwatch, Options, TrackOpts, DoneOpts, Advice};

let bw = Batchwatch::new(Options::default().token("bw_...")); // falls back to $BATCHWATCH_TOKEN

// 1. before you submit — does this belong in the queue?
if bw.should_batch("gpt-5.6-sol", Advice::default().max_wait("15m")) {
    // create_batch_job()
} else {
    // run_synchronously()
}

// 2. measure it, so the next person gets a better answer
let t = bw.track("gpt-5.6-sol", TrackOpts::default().input_tokens(9720));
// ... wait for the job ...
t.done(DoneOpts::default().output_tokens(4519));
```

`measure` closes the measurement for you, including on the error path — and
returns your own error untouched:

```rust
let result: Result<Output, MyError> = bw.measure(
    "gpt-5.6-sol",
    TrackOpts::default().input_tokens(9720),
    |t| {
        let r = wait_for(job)?;               // your error -> recorded as failed, returned untouched
        t.done(DoneOpts::default().output_tokens(r.output_tokens));
        Ok(r)
    },
);
```

Call `bw.flush()` before the process exits to wait for outstanding background
submissions. `Batchwatch::new` returns an `Arc<Batchwatch>`, so the client is
cheap to clone and share across threads.

> **One setup step before this delivers anything.** This client is
> standard-library-only and has **no TLS**, but the default base URL is
> `https://batchwatch.dev`. Out of the box it therefore spools rather than
> delivers, and it now says so — it prints a one-time notice to stderr the first
> time it is asked to speak `https`. Point `BATCHWATCH_URL` (or
> `Options::base_url`) at an `http://` endpoint — a local TLS-terminating proxy
> in front of `batchwatch.dev`, or a plaintext ingress you control — and it
> delivers directly. Full detail in [TLS](#tls--read-this-before-pointing-it-at-production)
> below.

Get a key with no email and no card:

    curl -X POST https://batchwatch.dev/v1/keys -d '{"label":"my pipeline"}'

## The deadline guard — batch when you can, sync when you must

Batch is half the price, but a queue that misses your deadline can take down a
product. `bw.batch(...)` gets you both: it runs your batch, watches the clock,
and if the batch has not finished by your deadline it cancels it and runs your
synchronous fallback instead — so your job always gets an answer, on time.

```rust
use batchwatch::{Batchwatch, Options, BatchOpts, BatchJobError};

let bw = Batchwatch::new(Options::default().token("bw_..."));

let mut job = bw.batch(
    "gpt-5.6-sol",
    BatchOpts::default()
        .deadline("15m")
        .on_deadline(|| Ok(run_synchronously())),   // the fallback
);
job.submit::<_, BatchJobError>(|| Ok(create_batch_job()))?;   // the batch-create
let result = job.result()?;
```

You hand over two callables — the batch-create and the sync fallback — and the
client runs them. It never sees or builds your provider payload; there is no
field for it, exactly as with `track()`. If the batch finishes in time you get
its result; if the deadline fires you get the fallback's result. A misuse of the
job path (a `result()` before `submit()`, a fired deadline with no
`on_deadline`, a double `submit()`) is a loud `BatchJobError`, not a silent
no-op — the job path *is* your job, so we say it out loud.

Every fallback is a **measured prediction outcome**: "batching would have missed
— running sync was right." It goes down the same accuracy path `should_batch()`
already feeds (`acted_verdict=false` on a completion), so the server can score
how often the guard was needed. Nothing new leaves the machine.

`deadline` speaks the same duration language as `should_batch`'s `max_wait` —
`"15m"`, `"6h"`, `"30s"`, a bare number of seconds, or unset for no guard. The
defaults duck-type the OpenAI / Anthropic batch shape (a `status` string and a
`cancel`, via the [`BatchHandle`] trait — the built-in `Handle` implements it);
a different provider passes `poll` / `cancel` / `result_of` / `succeeded` /
`expired` closures on `BatchOpts`.

### The poll loop is ours, not yours

`result()` owns the wait so you do not write the same sleep/backoff loop
everyone else does. It polls with **exponential backoff and jitter**, never
faster than a **rate-limit floor** (a naive one-second loop against a 24-hour
job is 86,400 requests and an angry provider) and never slower than a ceiling.
The **first** interval is informed by the model's own **measured p50** — no
reason to poll every five seconds against a model whose median queue time is
forty minutes — and reading that p50 **fails open**: if batchwatch is
unreachable, polling simply continues on the fixed fallback schedule.

The 24-hour **expiry is a distinct terminal state**, never silently a timeout:
`job.expired()` is `true` when the batch hit the cutoff, so you can tell "the
queue was slow" from "the batch failed".

Tune the cadence if you need to; the defaults are sane:

```rust
let mut job = bw.batch(
    "gpt-5.6-sol",
    BatchOpts::default()
        .deadline("6h")
        .on_deadline(|| Ok(run_synchronously()))
        .poll_base(30.0)
        .poll_floor(5.0)
        .poll_ceiling(900.0),
);
job.submit::<_, BatchJobError>(|| Ok(create_batch_job()))?;
let result = job.result()?;
```

Driving an async or worker loop yourself instead of blocking a thread? Step the
same state machine one poll at a time:

```rust
use batchwatch::PollState;
match job.poll_once()? {                // Running / Done / Expired / Failed
    PollState::Running => {
        let secs = job.next_interval(); // backoff + jitter, already applied
        // sleep `secs` in your own runtime, then poll again
    }
    _ => { let value = job.result()?; }
}
```

The `clock` / `sleep` / `rng` seams on `BatchOpts` exist for deterministic
tests: the backoff schedule and its jitter are pure functions of them, so a fake
clock and a fake rng pin the exact poll count with no real sleeps.

### Partial completion — landed, failed, expired

A batch of 20,000 requests is not binary: some land, some fail per-request, and
some never return before the 24-hour expiry. `job.split(...)` separates the
three, mapped back to your own objects **by `custom_id`** (never by index —
provider ordering is not guaranteed):

```rust
let res = job.split(Some(&downloaded_lines), Some(&every_submitted_id));
res.landed();      // count that came back clean
res.failed();      // count that failed per-request
res.expired();     // count still outstanding at the 24h cutoff
res.complete();    // true only if EVERYTHING landed — never a silent success
res.result_for("my-request-42");        // your line for one id, mapped correctly

// retry only what failed — idempotent, so a second call with the same failure
// set resubmits nothing new and hands back the SAME cached child. Pass
// `Some(&res)` to reuse a split you already have, or `None` for the whole-batch
// split off the handle.
let child = job.retry_failed(|failed_ids| create_retry_batch(failed_ids), Some(&res));
```

An expired job is reported to batchwatch as `status="expired"`, which is
recorded but kept out of the percentiles (only `completed` rows count) — so a
slow queue neither pollutes p90 nor loses the "the queue was slow" signal. That
measurement rule lives with the ingest contract on the server, under
`/v1/calls/complete` → "Partial completion", not only here in the client.

## Subscribe to outcome alerts

Get a webhook or Slack ping when a provider's queue degrades. All three calls
are keyed to your own token, and — unlike the measurement path — they do **not**
fail open: subscribing is an explicit action against an authorized route, so
without a key you get `Err(BatchwatchAuthError)` rather than a silent no-op that
leaves you thinking you subscribed when you did not.

```rust
use batchwatch::{Batchwatch, Options, Subscribe};

let bw = Batchwatch::new(Options::default().token("bw_..."));

// webhook: omit the secret and the server makes one and returns the plaintext
// ONCE — read it here and configure your receiver, it never comes again.
let row = bw.subscribe(
    Subscribe::new("webhook", "https://example.com/hook")
        .providers("openai")
        .min_severity("severe"),
)?;
let one_time_secret = row.and_then(|r| r.get("secret").and_then(|v| v.as_str().map(String::from)));

// list your active subscriptions (never the secret)
for sub in bw.subscriptions()? {
    println!("{:?}", sub.get("id"));
}

// revoke one of your own by id
bw.unsubscribe(5)?;
```

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- `track()` and `done()` do no network I/O on your thread — submissions run on
  background threads (`std::thread::spawn`).
- Two-second timeout by default, applied as a bounded `connect_timeout` plus
  `set_read_timeout` / `set_write_timeout` on the socket, so a server that
  accepts but never answers cannot hold you longer than the deadline.
  `BATCHWATCH_TIMEOUT` overrides it (in seconds).
- Every batchwatch error is swallowed and passed to the optional `logger`
  closure. Nothing is logged unless you wire it up.
- `should_batch()` is the one call that blocks, because you want the answer. If
  it cannot answer you get your own `fallback` back — never a guess. The
  default is `false`, "run it synchronously": being wrong that way costs
  money, being wrong the other way blows a deadline.
- An error returned from your own closure in `measure()` is recorded as
  `failed` and returned untouched. We swallow our errors, never yours.

`tests/fail_open.rs` proves it against a port nothing listens on and against a
socket that accepts but never answers.

## It never sends your content

No prompts, no completions, no system prompts, no tool calls, no file names.
The request body is built from a fixed allowlist of sixteen fields — provider,
model, mode, endpoint, request count, token counts, timestamps, status,
ttfb_ms, source, the advice echo (acted_verdict, deadline_s) and the two quoted
percentiles (quoted_p50_s, quoted_p90_s) — and everything else is dropped by
`fields::strip` on the way out. There is no field to put text in.

`tests/no_content.rs` asserts it on the bytes a real loopback HTTP server
received, with a positive control so the test cannot pass by the client simply
sending nothing.

## `output_tokens` defaults to `None`, never `0`

You know your input tokens. You cannot know your output tokens before the
model has answered. So the default is absence, not zero — modelled as an
`Option<u64>` that is `None` until you set it.

Zero is not a harmless placeholder: output costs five to six times as much as
input, so a saving computed on zero output is systematically too low —
measured at 3.4x too low on a real model — and nothing in the response would
tell you. If you know a ceiling, pass `max_tokens` on the `Advice` and the
answer comes back labelled as a ceiling.

`DoneOpts::default().output_tokens(0)` really does send `0`: zero is a
measurement, absence is not.

## Read your own contributions and key status

Two read routes, both keyed to your own token. They are the readback for
`track()` / `measure()`: there is no route to a single call by id, so
`my_calls` is how you confirm a measurement landed. Both return `Some(row)`
with the server's JSON verbatim, or `None` if there is nothing to report
(including when no token is set — like every read here, they do not call
without a key).

```rust
let bw = Batchwatch::new(Options::default().token("bw_..."));

// everything this key has contributed (after=0, limit=0 → first page, server default)
if let Some(mine) = bw.my_calls(0, 0) {
    println!("{} calls", mine.get("count").and_then(|v| v.as_i64()).unwrap_or(0));
}

// page through — pagination is keyed on started_server, never an offset, so a
// row arriving mid-walk cannot make you skip anything. Pass after=<unix seconds>
// (from the previous page's rows or its "next" URL) until "next" is null.
let page = bw.my_calls(1787666964, 100);

// your tier, whether you are contributing, and your quota
if let Some(status) = bw.key_status() {
    println!("{:?}", status.get("tier").and_then(|v| v.as_str()));
}
```

## Spooling

When a measurement cannot be delivered, the completed record is appended to a
JSONL file and replayed later through `POST /v1/calls/complete`. Losing
measurements exactly when the network is bad means losing them exactly when
they are most interesting.

- Default path: `$BATCHWATCH_SPOOL`, or `batchwatch-spool.jsonl` in the temp
  directory (`std::env::temp_dir()`). Call `Options::spool_disabled()` to turn
  it off, or `Options::spool(path)` to place it.
- Replayed automatically, at most once a minute, right after a successful
  call — that is the moment we know the network is up. Call
  `bw.flush_spool(None)` yourself on shutdown if you want it drained on exit.
- **Spooling requires a token.** `/v1/calls/complete` takes your own
  timestamps, so it is closed to anonymous callers; without a key a spool file
  could never be sent, and writing one would just leak disk. `bw.spool_active()`
  is `false` when no token is set.
- The file is capped at 5 MB. Beyond that, measurements are dropped rather
  than filling your disk.
- A replayed measurement can arrive twice if the original `PATCH` reached the
  server but the response did not. Deliberate: a duplicate is visible in the
  dataset, a lost measurement is not.
- The file format is one JSON object per line, byte-identical to the Python,
  Go, Java, TypeScript, Ruby, PHP and .NET clients, so a spool written by one
  can be flushed by another. Object-key order is preserved and slashes are not
  escaped, for that parity.

## TLS — read this before pointing it at production

There is **no TLS in the standard library**, and the hard constraint on this
client is zero external crates. So the hand-rolled transport speaks **`http://`
only**; an `https://` URL returns an error, which — because the client fails
open — is swallowed and the measurement is spooled rather than lost.

The default base URL is `https://batchwatch.dev`, so out of the box this
client will spool rather than deliver. To actually deliver, point it at an
`http://` endpoint: a local TLS-terminating proxy (nginx / Caddy /
`stunnel`) in front of `batchwatch.dev`, or a plaintext ingress you control.
Set it with `Options::base_url("http://…")` or `$BATCHWATCH_URL`. This is the
one deliberate divergence from the other clients, all of which get TLS from
their standard library (`net/http`, `java.net.http`, `urllib`); Rust's does
not carry one, and adding `rustls`/`native-tls` would break the no-dependency
rule. If TLS-in-std ever lands, this note comes out.

**It is loud about it, not silent.** Fail-open used to mean an out-of-the-box
client delivered nothing with *no signal at all* — the default `https` base URL
errored on every call, the error was swallowed, and you had no way to know. Now
the transport prints one line to stderr the first time it is asked to speak
`https`, naming the cause (no TLS) and the fix (`BATCHWATCH_URL` → an `http://`
endpoint), then carries on failing open — no panic, nothing raised to your
code. It prints **once per process**, so a busy pipeline sees a single line, not
a flood. Run `cargo run --example https_warns` to see it. Once you point the
client at an `http://` endpoint, the notice never appears again.

**Why there is no `tls` cargo feature.** An opt-in `tls` feature pulling
`rustls` was considered and rejected: on this client's supported floor
(rustc 1.63) `rustls` resolves to a tree that requires `ring`, which requires
rustc ≥ 1.66 — it will not build. Gating it behind a feature would still drag a
large transitive dependency tree into a client whose entire identity is
zero-dependency, and could not be verified on the 1.63 toolchain the client
targets. The local-proxy route above is the supported way to get TLS, and it
needs no crate at all. If the MSRV floor rises or a std/`rustls` path becomes
viable on 1.63, revisit this.

## Configuration

| Option | Builder | Environment | Default |
|---|---|---|---|
| Token | `Options::token` | `BATCHWATCH_TOKEN` | none (anonymous) |
| Base URL | `Options::base_url` | `BATCHWATCH_URL` | `https://batchwatch.dev` |
| Timeout | `Options::timeout` (seconds) | `BATCHWATCH_TIMEOUT` (seconds) | 2s |
| Spool path | `Options::spool` | `BATCHWATCH_SPOOL` | `<tempdir>/batchwatch-spool.jsonl` |
| Spool off | `Options::spool_disabled` | `BATCHWATCH_SPOOL=` (empty) | on |
| Enabled | `Options::enabled` | — | `true` |
| Logger | `Options::logger` | — | no-op |

## Tests

    cargo test --offline

90 integration tests plus 4 doc-tests, no network beyond loopback. They start
real HTTP servers on ephemeral ports (`std::net::TcpListener` on
`127.0.0.1:0`) rather than stubbing the transport: the thing under test is
network behaviour, so the network is in the test. A black-hole listener that
accepts but never answers proves the timeout holds; a closed port proves the
connection-refused path. The allowlist and fail-open tests carry positive
controls, so a client that sent nothing at all would fail them rather than
pass. `tests/tls_warn.rs` runs the `https_warns` example as a child process and
asserts the one-time TLS notice reaches stderr exactly once while the process
still exits cleanly (fail-open).

## Requirements

Minimum supported Rust version: 1.63 (`OnceLock` is avoided so 1.63 stays the
floor). Tested on rustc 1.63 / cargo 1.65.

The client speaks **`http://` only** until TLS lands in the standard library —
see the TLS section above. Point it at a local TLS-terminating proxy in front of
`batchwatch.dev`, or a plaintext ingress you control, and it delivers directly.

## Licence

MIT — see `LICENSE`.
