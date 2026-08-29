# batchwatch — Go client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

No dependencies. The standard library — `net/http`, `encoding/json`, `os`,
`sync`, `time`, `context` — and nothing else.

## Install

Add the module to your `go.mod` straight from the repo:

    go get github.com/batchwatch/client/go@main

or vendor the four `.go` files — they have no third-party imports. A tagged
release for a stable import path is on the way.

```go
import batchwatch "github.com/batchwatch/client/go"
```

## Two lines

```go
bw := batchwatch.New(batchwatch.Options{Token: "tk_..."}) // falls back to $BATCHWATCH_TOKEN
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

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- `Track()` and `Done()` do no network I/O on your goroutine — submissions run
  on background goroutines.
- Two-second timeout by default (per-call `context.WithTimeout`,
  `BATCHWATCH_TIMEOUT` in seconds).
- Every batchwatch error is swallowed and passed to the optional `OnError`
  callback. Nothing is logged unless you wire it up.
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

25 tests, no network beyond loopback. They start real HTTP servers on
ephemeral ports (`httptest.Server`) rather than stubbing the transport: the
thing under test is network behaviour, so the network should be in the test.
The allowlist and fail-open tests carry positive controls, so a client that
sent nothing at all would fail them rather than pass.

## Licence

MIT
