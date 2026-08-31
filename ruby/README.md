# batchwatch — Ruby client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

No dependencies. The standard library — `net/http`, `json`, `uri`, `socket`,
`tmpdir` — and nothing else.

## Install

    gem install batchwatch

On [RubyGems](https://rubygems.org/gems/batchwatch), or add `gem "batchwatch"`
to your `Gemfile`. Or vendor the three files under `lib/` — they have no
third-party imports.

## Two lines

```ruby
require "batchwatch"

bw = Batchwatch::Client.new(token: "bw_...")  # token optional; falls back to $BATCHWATCH_TOKEN

# 1. before you submit — does this belong in the queue?
if bw.should_batch("gpt-5.6-sol", max_wait: "15m")
  job = client.batches.create(...)
else
  answer = client.chat.completions.create(...)
end

# 2. measure it, so the next person gets a better answer
bw.track("gpt-5.6-sol", input_tokens: 9720) do |t|
  result = wait_for(job)
  t.done(output_tokens: result.usage.completion_tokens)
end
```

With a block, `track` closes the measurement for you, including on the error
path: an exception raised inside your block is recorded as `failed` and
re-raised untouched. Without a block it returns the tracking handle and you
call `t.done(...)` yourself.

Get a key with no email and no card:

    curl -X POST https://batchwatch.dev/v1/keys -d '{"label":"my pipeline"}'

## The deadline guard — batch when you can, sync when you must

Batch is half the price, but a queue that misses your deadline can take down a
product. `bw.batch(...)` gets you both: it runs your batch, watches the clock,
and if the batch has not finished by your deadline it cancels it and runs your
synchronous fallback instead — so your job always gets an answer, on time.

```ruby
job = bw.batch("gpt-5.6-sol", deadline: "15m",
               on_deadline: -> { client.chat.completions.create(...) })
job.submit(-> { client.batches.create(...) })
result = job.result
```

You hand over two callables — the batch-create and the sync fallback — and the
client runs them. It never sees or builds your provider payload; there is no
field for it, exactly as with `track`. If the batch finishes in time you get its
result; if the deadline fires you get the fallback's result.

Every fallback is a **measured prediction outcome**: "batching would have missed
— running sync was right." It goes down the same accuracy path `should_batch`
already feeds, so the server can score how often the guard was needed. Nothing
new leaves the machine.

`deadline` speaks the same duration language as `should_batch`'s `max_wait` —
`"15m"`, `"6h"`, `"30s"`, a bare number of seconds, or `nil` for no guard. The
defaults duck-type the OpenAI / Anthropic batch shape; a different provider
passes `poll:` / `cancel:` / `result_of:` callables.

### The poll loop is ours, not yours

`result` owns the wait so you do not write the same sleep/backoff loop everyone
else does. It polls with **exponential backoff and jitter**, never faster than a
**rate-limit floor** (a naive one-second loop against a 24-hour job is 86,400
requests and an angry provider) and never slower than a ceiling. The **first**
interval is informed by the model's own **measured p50** — no reason to poll
every five seconds against a model whose median queue time is forty minutes —
and reading that p50 **fails open**: if batchwatch is unreachable, polling simply
continues on the fixed fallback schedule.

The 24-hour **expiry is a distinct terminal state**, never silently a timeout:
`job.expired` is `true` when the batch hit the cutoff, so you can tell "the queue
was slow" from "the batch failed".

Tune the cadence if you need to; the defaults are sane:

```ruby
job = bw.batch("gpt-5.6-sol", deadline: "6h",
               on_deadline: -> { client.chat.completions.create(...) },
               poll_base: 30, poll_floor: 5, poll_ceiling: 900)
job.submit(-> { client.batches.create(...) })
result = job.result
```

Driving an async or worker loop yourself instead of blocking a thread? Step the
same state machine one poll at a time:

```ruby
state = job.poll_once            # PollState::RUNNING / DONE / EXPIRED / FAILED
if state == Batchwatch::PollState::RUNNING
  sleep(job.next_interval)       # backoff + jitter, already applied
end
```

### Partial completion — landed, failed, expired

A batch of 20,000 requests is not binary: some land, some fail per-request, and
some never return before the 24-hour expiry. `job.split` separates the three,
mapped back to your own objects **by `custom_id`** (never by index — provider
ordering is not guaranteed):

```ruby
result = job.split(downloaded_lines, every_submitted_id)
result.landed        # count that came back clean
result.failed        # count that failed per-request
result.expired       # count still outstanding at the 24h cutoff
result.complete?     # true only if EVERYTHING landed — never a silent success
result.result_for("my-request-42")     # your object for one id, mapped correctly

# retry only what failed — idempotent, so a second call submits nothing new
child = job.retry_failed(->(failed_ids) { client.batches.create(...) })
```

An expired job is reported to batchwatch as `status="expired"`, which is recorded
but kept out of the percentiles (only `completed` rows count) — so a slow queue
neither pollutes p90 nor loses the "the queue was slow" signal. That measurement
rule lives with the ingest contract on the server, under `/v1/calls/complete` →
"Partial completion", not only here in the client.

## Subscribe to outcome alerts

Get told when a model's queue degrades, on your own webhook or Slack. All three
calls are keyed to your own token, so — like `my_calls` and unlike the
measurement path — they do **not** fail open: without a token they raise
`Batchwatch::AuthError` rather than silently pretend you subscribed.

```ruby
bw = Batchwatch::Client.new(token: "bw_...")

# webhook: omit the secret and the server mints one, returned ONCE — read it here
sub = bw.subscribe("webhook", "https://example.com/hook",
                   providers: "openai", min_severity: "severe")
puts sub["secret"]   # shown only on creation, never again

# slack needs no secret
bw.subscribe("slack", "https://hooks.slack.com/services/...")

# list your active subscriptions (never the secret), then revoke one by id
bw.subscriptions.each { |s| puts [s["id"], s["channel"], s["target"]].join(" ") }
bw.unsubscribe(sub["id"])
```

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- Every submission runs on a background thread. `track()` and `t.done()` do no
  network I/O on your thread.
- Two-second timeout by default (`BATCHWATCH_TIMEOUT`), applied to both the
  connect and the read, so a server that accepts but never answers cannot hold
  you.
- Every batchwatch error is swallowed and passed to the optional `logger` at
  `debug` level. Nothing is printed unless you wire one up.
- `should_batch()` is the one synchronous call, because you are waiting for the
  answer. If it cannot answer, you get your own `default` back — never a guess.
  The default is `false`, "run it synchronously": being wrong that way costs
  money, being wrong the other way blows a deadline.
- An exception raised inside your own `track` block is recorded as `failed` and
  re-raised untouched. We swallow our errors, never yours.

`test/test_fail_open.rb` proves it against a port nothing listens on and
against a socket that accepts but never answers.

## It never sends your content

No prompts, no completions, no system prompts, no tool calls, no file names.
The request body is built from a fixed allowlist — provider, model, mode,
endpoint, request count, token counts, timestamps, status — and everything
else is dropped by `Batchwatch.sanitize` on the way out. There is no field to put
text in.

`test/test_no_content.rb` asserts it on the bytes a real HTTP server received,
and includes a positive control so the test cannot pass by the client simply
sending nothing.

## `output_tokens` defaults to `nil`, never `0`

You know your input tokens. You cannot know your output tokens before the model
has answered. So the default is absence (`nil`), not zero.

Zero is not a harmless placeholder here: output costs five to six times as much
as input, so a saving computed on zero output is systematically too low —
measured at 3.4x too low on a real model — and nothing in the response would
tell you. If you know a ceiling, pass `max_tokens` instead and the answer comes
back labelled as a ceiling.

Passing `output_tokens: 0` really does send `0`: zero is a measurement, absence
is not.

## Read your own contributions and key status

Two read routes, both keyed to your own token. They are the readback for
`track()`: there is no route to a single call by id, so `my_calls` is how you
confirm a measurement landed.

```ruby
bw = Batchwatch::Client.new(token: "bw_...")

# everything this key has contributed
mine = bw.my_calls
puts "#{mine['count']} calls"
mine["calls"].each { |c| puts [c["model"], c["status"], c["duration_s"]].join(" ") }

# page through — pagination is keyed on started_server, never an offset, so a
# row arriving mid-walk cannot make you skip anything. Follow "next" (or pass
# after: <unix seconds>) until it is null.
mine = bw.my_calls(after: 1787666964, limit: 100)

# your tier, whether you are contributing, and your quota
status = bw.key_status
puts [status["tier"], status["contributing"], status["quota"]["calls_left"]].join(" ")
```

Both require a key and, like `subscribe`, do **not** fail open — without a token
there is nothing to read, so they raise `Batchwatch::AuthError` rather than
return an empty answer that reads like "no contributions". The server's row comes
back verbatim; no key is renamed.

## Spooling

When a measurement cannot be delivered, the completed record is appended to a
JSONL file and replayed later through `POST /v1/calls/complete`. Losing
measurements exactly when the network is bad means losing them exactly when
they are most interesting.

- Default path: `$BATCHWATCH_SPOOL`, or `batchwatch-spool.jsonl` in the system
  temp directory (`Dir.tmpdir`). Set `BATCHWATCH_SPOOL=""` or pass
  `spool: nil` to turn it off.
- The spool is replayed automatically, at most once a minute, right after a
  successful call — that is the moment we know the network is up. Call
  `bw.flush_spool` yourself from a shutdown hook if you want it drained on
  exit.
- **Spooling requires a token.** `/v1/calls/complete` takes your own
  timestamps, so it is closed to anonymous callers; without a key a spool file
  could never be sent, and writing one would just leak disk. `bw.spool` is
  `nil` when no token is set.
- The file is capped at 5 MB. Beyond that, measurements are dropped rather than
  filling your disk.
- A replayed measurement can arrive twice if the original `PATCH` reached the
  server but the response did not. That is deliberate: a duplicate is visible
  in the dataset, a lost measurement is not.
- The file format is identical across the Python, TypeScript, Go and Ruby
  clients, so a spool written by one can be flushed by another.
- Threads are handled by a mutex. Two *processes* sharing one spool file may
  send a record twice — give each process its own `BATCHWATCH_SPOOL` if that
  matters.

## Configuration

| Argument | Environment | Default |
|---|---|---|
| `token` | `BATCHWATCH_TOKEN` | none (anonymous) |
| `base_url` | `BATCHWATCH_URL` | `https://batchwatch.dev` |
| `timeout` | `BATCHWATCH_TIMEOUT` | `2.0` seconds |
| `spool` | `BATCHWATCH_SPOOL` | `<tempdir>/batchwatch-spool.jsonl` |
| `enabled` | — | `true` |
| `logger` | — | `nil` (nothing logged) |

`enabled: false` turns every network call into a no-op, which is what you want
in CI.

## API

- `should_batch(model, max_wait: nil, default: false, **kw) -> true/false`
- `advice(model, max_wait: nil, provider: "openai", input_tokens: nil, output_tokens: nil, max_tokens: nil, risk: "p90") -> Hash | nil`
- `wait_now(model, provider: "openai", mode: "batch") -> Hash | nil`
- `track(model, provider: "openai", mode: "batch", requests: 1, input_tokens: nil, endpoint: nil) { |t| ... }` — with or without a block
  - `t.done(output_tokens: nil, status: "completed", ttfb_ms: nil)`
  - `t.failed(status: "failed")`
  - `t.started(input_tokens: ...)` when the count is only known after submission
- `batch(model, deadline: nil, on_deadline: nil, provider: "openai", **kw) -> BatchJob` — the deadline-guarded, self-polling job
  - `job.submit(create)` — run the caller's batch-create callable (a block/proc/lambda), remember the handle
  - `job.result` — block, polling with backoff + jitter, or fall back to `on_deadline` at the deadline
  - `job.poll_once -> PollState` — one non-blocking step for an async/worker loop; `job.next_interval` is the seconds to sleep before the next
  - `job.fell_back` — `true` once the guard has fired; `job.expired` — `true` if the batch hit the 24h expiry; `job.poll_count` — polls made
  - `job.split(results = nil, custom_ids = nil) -> BatchResult` — split landed / failed / expired, mapped by `custom_id` (`result.complete?` / `result.result_for(id)`)
  - `job.retry_failed(resubmit, result: nil) -> BatchJob | nil` — resubmit only the failed subset, idempotently
  - poll cadence: `poll_base:` / `poll_floor:` / `poll_ceiling:` / `poll_backoff:` / `poll_jitter:` / `use_p50_cadence:`
  - override the provider shape with `poll:` / `cancel:` / `result_of:` / `succeeded:` / `expired:`
- `subscribe(channel, target, secret: nil, providers: nil, models: nil, min_severity: nil) -> Hash` — outcome alerts for this key (`POST /v1/subscriptions`); requires a key
- `subscriptions -> Array` — this key's active subscriptions (`GET /v1/subscriptions`); requires a key
- `unsubscribe(sub_id) -> Hash` — revoke one of your own subscriptions (`DELETE /v1/subscriptions/{id}`); requires a key
- `my_calls(after: nil, limit: nil) -> Hash` — this key's own contributions (`GET /v1/calls/mine`); requires a key, follows `next`/`after` for pagination
- `key_status -> Hash` — this key's tier / contribution status / quota (`GET /v1/keys/current`); requires a key
- `flush(timeout: 5.0) -> true/false` — wait for outstanding submissions before exit
- `flush_spool(timeout: nil) -> Integer` — send what is on disk, returns accepted

## Tests

    rake test
    # or a single suite:
    ruby -Ilib -Itest test/test_fail_open.rb

No network beyond loopback. They start real HTTP servers on ephemeral ports (raw
`TCPServer`, port 0) rather than stubbing `Net::HTTP`: the thing under test is
network behaviour, so the network should be in the test. The allowlist and
fail-open tests carry positive controls, so a client that sent nothing at all
would fail them rather than pass. The poll-loop tests inject a clock, sleep and
rng, so the backoff schedule is pinned exactly with no real sleeps.

## Requirements

Requires Ruby 3.0 or newer. Tested on 3.1.

## Licence

MIT
