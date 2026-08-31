# batchwatch — Go client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

No dependencies. The standard library — `net/http`, `encoding/json`, `os`,
`sync`, `time`, `context`, `math/rand`, `sort` — and nothing else.

## Install

Add the module to your `go.mod`:

    go get github.com/batchwatch/client/go@latest

Served by the [Go module proxy](https://pkg.go.dev/github.com/batchwatch/client/go).
Or vendor the `.go` files — they have no third-party imports.

```go
import batchwatch "github.com/batchwatch/client/go"
```

## Two lines

```go
bw := batchwatch.New(batchwatch.Options{Token: "bw_..."}) // falls back to $BATCHWATCH_TOKEN
ctx := context.Background()

// 1. before you submit — does this belong in the queue?
if bw.ShouldBatch(ctx, "gpt-5.6-sol", batchwatch.Advice{MaxWait: "15m"}) {
    job := createBatchJob()
    _ = job
} else {
    runSynchronously()
}

// 2. measure it, so the next person gets a better answer
t := bw.Track("gpt-5.6-sol", batchwatch.TrackOpts{InputTokens: batchwatch.Int(9720)})
result := waitFor(job)
t.Done(batchwatch.DoneOpts{OutputTokens: batchwatch.Int(result.OutputTokens)})
```

`Measure` closes the measurement for you, including on the error path:

```go
err := bw.Measure("gpt-5.6-sol", batchwatch.TrackOpts{InputTokens: batchwatch.Int(9720)},
    func(t *batchwatch.Tracking) error {
        r, err := waitFor(job)
        if err != nil {
            return err // recorded as failed, then returned untouched
        }
        t.Done(batchwatch.DoneOpts{OutputTokens: batchwatch.Int(r.OutputTokens)})
        return nil
    })
```

Call `bw.Flush()` before the process exits to wait for outstanding background
submissions.

Get a key with no email and no card:

    curl -X POST https://batchwatch.dev/v1/keys -d '{"label":"my pipeline"}'

## The deadline guard — batch when you can, sync when you must

Batch is half the price, but a queue that misses your deadline can take down a
product. `bw.Batch(...)` gets you both: it runs your batch, watches the clock,
and if the batch has not finished by your deadline it cancels it and runs your
synchronous fallback instead — so your job always gets an answer, on time.

```go
job := bw.Batch("gpt-5.6-sol", batchwatch.JobOpts{
    Deadline:   "15m",
    OnDeadline: func() any { return runSynchronously() },
})
job.Submit(func() any { return createBatchJob() })
result, err := job.Result()
```

You hand over two callables — the batch-create and the sync fallback — and the
client runs them. It never sees or builds your provider payload; there is no
field for it, exactly as with `Track()`. If the batch finishes in time you get
its result; if the deadline fires you get the fallback's result.

Every fallback is a **measured prediction outcome**: "batching would have missed
— running sync was right." It goes down the same accuracy path `ShouldBatch()`
already feeds, so the server can score how often the guard was needed. Nothing
new leaves the machine.

`Deadline` speaks the same duration language as `ShouldBatch`'s `MaxWait` —
`"15m"`, `"6h"`, `"30s"`, a bare number of seconds, or `""` for no guard. The
defaults duck-type the OpenAI / Anthropic batch shape (a handle carrying a
`status`, decoded JSON or a Go value with a `Status() string` method); a
different provider passes `Poll` / `Cancel` / `ResultOf` funcs on `JobOpts`.

### The poll loop is ours, not yours

`Result()` owns the wait so you do not write the same sleep/backoff loop
everyone else does. It polls with **exponential backoff and full jitter**, never
faster than a **rate-limit floor** (a naive one-second loop against a 24-hour
job is 86,400 requests and an angry provider) and never slower than a ceiling.
The **first** interval is informed by the model's own **measured p50** — no
reason to poll every five seconds against a model whose median queue time is
forty minutes — and reading that p50 **fails open**: if batchwatch is
unreachable, polling simply continues on the fixed fallback schedule.

The 24-hour **expiry is a distinct terminal state**, never silently a timeout:
`job.Expired()` is `true` when the batch hit the cutoff, so you can tell "the
queue was slow" from "the batch failed".

Tune the cadence if you need to; the defaults are sane:

```go
job := bw.Batch("gpt-5.6-sol", batchwatch.JobOpts{
    Deadline: "6h", OnDeadline: func() any { return runSynchronously() },
    PollBase: 30, PollFloor: 5, PollCeiling: 900,
})
job.Submit(func() any { return createBatchJob() })
result, err := job.Result()
```

Driving an async or worker loop yourself instead of blocking a goroutine? Step
the same state machine one poll at a time:

```go
state, err := job.PollOnce()     // PollRunning / PollDone / PollExpired / PollFailed
if state == batchwatch.PollRunning {
    time.Sleep(time.Duration(job.NextInterval() * float64(time.Second))) // backoff + jitter, already applied
}
```

Unlike telemetry, the job path is **loud on misuse**: a `Result()` before
`Submit()`, a fired deadline with no `OnDeadline`, or a double `Submit()`
returns a `*batchwatch.BatchJobError` rather than silently stranding you.

### Partial completion — landed, failed, expired

A batch of 20,000 requests is not binary: some land, some fail per-request, and
some never return before the 24-hour expiry. `job.Split()` separates the three,
mapped back to your own objects **by `custom_id`** (never by index — provider
ordering is not guaranteed):

```go
result := job.Split(downloadedLines, everySubmittedID)
result.Landed()        // count that came back clean
result.Failed()        // count that failed per-request
result.ExpiredCount()  // count still outstanding at the 24h cutoff
result.Complete()      // true only if EVERYTHING landed — never a silent success
result.ResultFor("my-request-42")   // your object for one id, mapped correctly

// retry only what failed — idempotent, so a second call submits nothing new
child := job.RetryFailed(func(failedIDs []string) any { return createBatchJob() }, result)
```

An expired job is reported to batchwatch as `status="expired"`, which is
recorded but kept out of the percentiles (only `completed` rows count) — so a
slow queue neither pollutes p90 nor loses the "the queue was slow" signal.

## Subscribe to outcome alerts

Get a webhook or Slack ping when a model's queue degrades. The three calls are
**per-key** and, like the read routes, do **not** fail open — without a token
they return a `*batchwatch.BatchwatchAuthError` and make no network call, so a
subscription you think you have is never a silent lie.

```go
// webhook: leave Secret empty and the server mints one, returned ONCE in the
// reply's "secret" field — read it here, it never comes again.
sub, err := bw.Subscribe(ctx, "webhook", "https://example.com/hook",
    batchwatch.SubscribeOpts{Providers: "openai", MinSeverity: "severe"})

list, _ := bw.Subscriptions(ctx)      // your active subscriptions (never the secret)
_, _ = bw.Unsubscribe(ctx, 5)         // revoke one of your own by numeric id
_ = sub
```

Every response is the server's row **verbatim** — a `map[string]any` with keys
unchanged.

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- `Track()` and `Done()` do no network I/O on your goroutine — submissions run
  on background goroutines.
- Two-second timeout by default (per-call `context.WithTimeout`,
  `BATCHWATCH_TIMEOUT` in seconds).
- Every batchwatch error on the *measurement* path is swallowed and passed to
  the optional `OnError` callback. Nothing is logged unless you wire it up. The
  read routes (`MyCalls`, `KeyStatus`) are the deliberate exception — see
  [Read your own contributions](#read-your-own-contributions-and-key-status).
- `ShouldBatch()` is the one call that blocks, because you want the answer. If
  it cannot answer you get your own `Fallback` back — never a guess. The
  default is `false`, "run it synchronously": being wrong that way costs
  money, being wrong the other way blows a deadline.
- An error returned from your own callback in `Measure()` is recorded as
  `failed` and returned untouched. We swallow our errors, never yours.

`fail_open_test.go` proves it against a port nothing listens on and against a
socket that accepts but never answers.

## It never sends your content

No prompts, no completions, no system prompts, no tool calls, no file names.
The request body is built from a fixed allowlist — provider, model, mode,
endpoint, request count, token counts, timestamps, status — and everything
else is dropped by `Scrub()` on the way out. There is no field to put text in.

`no_content_test.go` asserts it on the bytes a real HTTP server received, with
a positive control so the test cannot pass by the client simply sending
nothing.

## `OutputTokens` defaults to `nil`, never `0`

You know your input tokens. You cannot know your output tokens before the
model has answered. So the default is absence, not zero — modelled as a `*int`
that is `nil` until you set it with `batchwatch.Int(n)`.

Zero is not a harmless placeholder: output costs five to six times as much as
input, so a saving computed on zero output is systematically too low —
measured at 3.4x too low on a real model — and nothing in the response would
tell you. If you know a ceiling, pass `MaxTokens` and the answer comes back
labelled as a ceiling.

`DoneOpts{OutputTokens: batchwatch.Int(0)}` really does send `0`: zero is a
measurement, absence is not.

## Read your own contributions and key status

Two read routes, both keyed to your own token. They are the readback for
`Track()`: there is no route to a single call by id, so `MyCalls()` is how you
confirm a measurement landed.

```go
bw := batchwatch.New(batchwatch.Options{Token: "bw_..."})
ctx := context.Background()

// everything this key has contributed
mine, err := bw.MyCalls(ctx, 0, 0) // after=0, limit=0 → unset (first page)
if err == nil {
    fmt.Println(mine["count"], "calls")
    for _, c := range mine["calls"].([]any) {
        call := c.(map[string]any)
        fmt.Println(call["model"], call["status"], call["duration_s"])
    }
}

// page through — pagination is keyed on started_server, never an offset, so a
// row arriving mid-walk cannot make you skip anything. Follow the "next" URL
// (or pass after=<unix seconds>) until it is nil.
page, _ := bw.MyCalls(ctx, 1787666964, 100)
_ = page

// your tier, whether you are contributing, and your quota
status, _ := bw.KeyStatus(ctx)
fmt.Println(status["tier"], status["contributing"],
    status["quota"].(map[string]any)["calls_left"])
```

`MyCalls(ctx, after, limit)` — the readback for `Track()`. `after` is unix
seconds, `limit` is clamped server-side to 1–1000 (default 500); pass `0` for
either to leave it unset (omitted from the query string). `KeyStatus(ctx)`
takes no extra arguments. Both return the server's row **verbatim** — a
`map[string]any` with the keys unchanged — and both **require a key** and do
**not** fail open: with no token they return a `*BatchwatchAuthError` and make
no network call, rather than an empty answer you would misread as "no
contributions".

## Spooling

When a measurement cannot be delivered, the completed record is appended to a
JSONL file and replayed later through `POST /v1/calls/complete`. Losing
measurements exactly when the network is bad means losing them exactly when
they are most interesting.

- Default path: `$BATCHWATCH_SPOOL`, or `batchwatch-spool.jsonl` in the temp
  directory (`os.TempDir()`, resolved with `filepath.Join` so it is correct on
  Windows too). Set `SpoolDisabled: true` to turn it off.
- Replayed automatically, at most once a minute, right after a successful
  call — that is the moment we know the network is up. Call
  `bw.FlushSpool(ctx, 0)` yourself on shutdown if you want it drained on exit.
- **Spooling requires a token.** `/v1/calls/complete` takes your own
  timestamps, so it is closed to anonymous callers; without a key a spool file
  could never be sent, and writing one would just leak disk. `bw.Spool` is
  `nil` when no token is set.
- The file is capped at 5 MB. Beyond that, measurements are dropped rather
  than filling your disk.
- A replayed measurement can arrive twice if the original `PATCH` reached the
  server but the response did not. Deliberate: a duplicate is visible in the
  dataset, a lost measurement is not.
- The file format is identical across the Python, TypeScript and Go clients,
  so a spool written by one can be flushed by another.

## Configuration

| Option | Environment | Default |
|---|---|---|
| `Token` | `BATCHWATCH_TOKEN` | none (anonymous) |
| `BaseURL` | `BATCHWATCH_URL` | `https://batchwatch.dev` |
| `Timeout` | `BATCHWATCH_TIMEOUT` (seconds) | 2s |
| `Spool` | `BATCHWATCH_SPOOL` | `<tempdir>/batchwatch-spool.jsonl` |
| `SpoolDisabled` | — | `false` |
| `Enabled` | — | `true` |
| `OnError` | — | no-op |
| `HTTPClient` | — | `&http.Client{}` |

## Tests

    go vet ./...
    go test ./...          # or -race, the client is goroutine-heavy

83 tests, no network beyond loopback. They start real HTTP servers on
ephemeral ports (`httptest.Server`) rather than stubbing the transport: the
thing under test is network behaviour, so the network should be in the test.
The allowlist and fail-open tests carry positive controls, so a client that
sent nothing at all would fail them rather than pass.

## Licence

MIT
