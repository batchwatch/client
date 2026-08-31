# batchwatch — PHP client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

No dependencies. The standard installation — streams, `json`, and nothing
else. It does **not** need the `curl` extension: all HTTP goes through PHP
stream contexts, so it runs on a bare PHP with no extra modules.

## Install

    composer require batchwatch/batchwatch

On [Packagist](https://packagist.org/packages/batchwatch/batchwatch).

**Without Composer** — vendor the four files under `src/` and require the
bootstrap; they have no third-party imports:

```php
require __DIR__ . '/clients/php/bootstrap.php';
```

A client you have to run `composer install` to try is a client nobody tries,
so it runs on the bare standard library either way.

## Two lines

```php
use Batchwatch\Client;

$bw = new Client(token: 'bw_...');  // token optional; falls back to $BATCHWATCH_TOKEN

// 1. before you submit — does this belong in the queue?
if ($bw->shouldBatch('gpt-5.6-sol', maxWait: '15m')) {
    $job = $client->batches->create(...);
} else {
    $answer = $client->chat->completions->create(...);
}

// 2. measure it, so the next person gets a better answer
$t = $bw->track('gpt-5.6-sol', inputTokens: 9720);
$result = wait_for($job);
$t->done(outputTokens: $result->usage->completion_tokens);
```

Or pass a callback and `track` closes the measurement for you, including on the
error path — an exception thrown inside your callback is recorded as `failed`
and re-thrown untouched:

```php
$bw->track('gpt-5.6-sol', inputTokens: 9720, blok: function ($t) use ($job) {
    $result = wait_for($job);
    $t->done(outputTokens: $result->usage->completion_tokens);
});
```

Get a key with no email and no card:

    curl -X POST https://batchwatch.dev/v1/keys -d '{"label":"my pipeline"}'

## The deadline guard — batch when you can, sync when you must

Batch is half the price, but a queue that misses your deadline can take down a
product. `$bw->batch(...)` gets you both: it runs your batch, watches the clock,
and if the batch has not finished by your deadline it cancels it and runs your
synchronous fallback instead — so your job always gets an answer, on time.

```php
$job = $bw->batch('gpt-5.6-sol', deadline: '15m',
    onDeadline: fn () => $client->chat->completions->create(...));
$job->submit(fn () => $client->batches->create(...));
$result = $job->result();
```

You hand over two callables — the batch-create and the sync fallback — and the
client runs them. It never sees or builds your provider payload; there is no
field for it, exactly as with `track()`. If the batch finishes in time you get
its result; if the deadline fires you get the fallback's result.

Every fallback is a **measured prediction outcome**: "batching would have missed
— running sync was right." It goes down the same accuracy path `shouldBatch()`
already feeds, so the server can score how often the guard was needed. Nothing
new leaves the machine.

`deadline` speaks the same duration language as `shouldBatch`'s `maxWait` —
`'15m'`, `'6h'`, `'30s'`, a bare number of seconds, or `null` for no guard. The
defaults duck-type the OpenAI / Anthropic batch shape; a different provider
passes `poll` / `cancel` / `resultOf` callables in the `options:` array.

Because the job path IS your job (not telemetry), a **misuse throws a loud
`BatchJobError`** rather than silently no-op: `result()` before `submit()`, a
fired deadline with no `onDeadline`, or a second `submit()` on the same job.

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
`$job->expired()` is `true` when the batch hit the cutoff, so you can tell "the
queue was slow" from "the batch failed".

Tune the cadence through the `options:` array; the defaults are sane
(`pollBase` / `pollFloor` / `pollCeiling` / `pollBackoff` / `pollJitter` /
`useP50Cadence`):

```php
$job = $bw->batch('gpt-5.6-sol', deadline: '6h',
    onDeadline: fn () => $client->chat->completions->create(...),
    options: ['pollBase' => 30, 'pollFloor' => 5, 'pollCeiling' => 900]);
$job->submit(fn () => $client->batches->create(...));
$result = $job->result();
```

Driving a worker loop yourself instead of blocking? Step the same state machine
one poll at a time:

```php
$state = $job->pollOnce();          // PollState::RUNNING / DONE / EXPIRED / FAILED
if ($state === PollState::RUNNING) {
    usleep((int) ($job->nextInterval() * 1_000_000));  // backoff + jitter, already applied
}
```

### Partial completion — landed, failed, expired

A batch of 20,000 requests is not binary: some land, some fail per-request, and
some never return before the 24-hour expiry. `$job->split()` separates the
three, mapped back to your own objects **by `custom_id`** (never by index —
provider ordering is not guaranteed):

```php
$result = $job->split(results: $downloadedLines, customIds: $everySubmittedId);
$result->landed();     // count that came back clean
$result->failed();     // count that failed per-request
$result->expired();    // count still outstanding at the 24h cutoff
$result->complete();   // true only if EVERYTHING landed — never a silent success
$result->resultFor('my-request-42');   // your object for one id, mapped correctly

// retry only what failed — idempotent, so a second call submits nothing new
$child = $job->retryFailed(fn (array $failedIds) => $client->batches->create(...));
```

An expired job is reported to batchwatch as `status="expired"`, which is
recorded but kept out of the percentiles (only `completed` rows count) — so a
slow queue neither pollutes p90 nor loses the "the queue was slow" signal.

## Subscribe to outcome alerts

Get a webhook or Slack ping when the queue degrades. Subscriptions are bound to
your key, so — like `myCalls()` — they **require a token and do not fail open**:
without one they throw `BatchwatchAuthError` rather than silently pretend you
subscribed.

```php
$bw = new Client(token: 'bw_...');

// webhook: omit the secret and the server mints one, returned ONCE — read it here
$sub = $bw->subscribe('webhook', 'https://example.com/hook',
    providers: 'openai', minSeverity: 'severe');
echo $sub['secret'], "\n";   // configure your receiver with this now; it never comes again

$bw->subscriptions();        // this key's active subscriptions (never the secret)
$bw->unsubscribe($sub['id']);  // revoke one of your own by numeric id
```

`channel` is `'webhook'` or `'slack'`, `target` an https-URL; `providers` /
`models` are comma-strings (or omit = all) and `minSeverity` is `'degraded'` or
`'severe'`. A Slack subscription never carries a secret.

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- **No batchwatch error ever reaches you.** Every error is swallowed and passed
  to the optional `logger` at debug level. Nothing is printed unless you wire
  one up. The only exception that ever leaves this library is your own.
- **Two-second timeout by default** (`BATCHWATCH_TIMEOUT`), applied to both the
  connect and the read, so a server that accepts but never answers cannot hold
  you.
- `shouldBatch()` is the one synchronous call, because you are waiting for the
  answer. If it cannot answer, you get your own `default` back — never a guess.
  The default is `false`, "run it synchronously": being wrong that way costs
  money, being wrong the other way blows a deadline.

`tests/test_fail_open.php` proves it against a port nothing listens on and
against a socket that accepts but never answers.

### A note on threads — the PHP idiom difference (read this)

The Python, Ruby, TypeScript and Go clients put every network call on a
**background thread**, so the caller's thread is not touched at all. **PHP CLI
has no real background threads.** This client therefore mirrors the *semantics*
of fail-open, not the literal thread:

- Submissions run **synchronously** on your thread, but are (a) bounded by the
  short connect-and-read timeout, and (b) wrapped so **no batchwatch error can
  reach you**.
- The worst case cost to you is therefore the timeout (default 2 s) per
  submission — never a hang, never an exception. Because both the `start`
  (POST) and the `done` (PATCH) run synchronously, a fully dead server costs up
  to *two* timeouts across a `track(...); done(...)` pair.
- If you cannot afford even that, set a low `BATCHWATCH_TIMEOUT`, or
  `enabled: false` in CI, which turns every network call into a no-op.
- `flush()` exists for API parity with the threaded clients. In PHP there is
  never anything outstanding to wait for, so it always returns `true`.

This is the one deliberate difference from the other clients. The fail-open
*guarantee* — your job never breaks and never hangs because of batchwatch — is
identical; only the mechanism (bounded-synchronous instead of a thread) differs.

## It never sends your content

No prompts, no completions, no system prompts, no tool calls, no file names.
The request body is built from a fixed allowlist — provider, model, mode,
endpoint, request count, token counts, timestamps, status, ttfb, source — and
everything else is dropped by `Batchwatch\sanitize()` on the way out. There is no
field to put text in.

`tests/test_no_content.php` asserts it on the bytes a real HTTP server
received, and includes a positive control so the test cannot pass by the client
simply sending nothing. The `sanitize()` unit tests are the guard you can point at
when someone asks how you know a prompt cannot escape.

## `outputTokens` defaults to `null`, never `0`

You know your input tokens. You cannot know your output tokens before the model
has answered. So the default is absence (`null`), not zero.

Zero is not a harmless placeholder here: output costs five to six times as much
as input, so a saving computed on zero output is systematically too low —
measured at 3.4x too low on a real model — and nothing in the response would
tell you. If you know a ceiling, pass `maxTokens` instead and the answer comes
back labelled as a ceiling.

Passing `outputTokens: 0` really does send `0`: zero is a measurement, absence
is not.

## Read back your own calls and key status

Two read routes, both keyed to your own token. They are the readback for
`track()`: there is no route to a single call by id, so `myCalls()` is how you
confirm a measurement landed after `track()` / `flushSpool()`.

```php
$bw = new Client(token: 'bw_...');

// everything THIS key has contributed, newest page first
$mine = $bw->myCalls();
echo $mine['count'], " calls\n";
foreach ($mine['calls'] as $call) {
    echo $call['model'], ' ', $call['status'], ' ', $call['duration_s'], "\n";
}
// $mine['next'] is a ready-made relative URL for the next page (or null on the
// last). Pagination is keyed on started_server, never an offset, so a row
// arriving mid-walk cannot make you skip anything - follow "next" or pass
// after=<unix seconds> until it is null.
$mine = $bw->myCalls(after: 1787666964, limit: 100);

// this key's tier, whether you are contributing, and your quota
$status = $bw->keyStatus();
echo $status['tier'], ' ', $status['quota']['calls_left'], "\n";
```

Both **require a key** and, unlike the measurement path, do **not** fail open —
with no token there is nothing to read, so they throw `BatchwatchAuthError`
rather than return an empty answer that reads like "no contributions". The
server's row comes back verbatim, keys and all. `myCalls`'s `after` (unix
seconds; only rows whose `started_server` is strictly greater) and `limit`
(clamped server-side to 1–1000, default 500) are both optional and sent only
when given.

## Spooling

When a measurement cannot be delivered, the completed record is appended to a
JSONL file and replayed later through `POST /v1/calls/complete`. Losing
measurements exactly when the network is bad means losing them exactly when
they are most interesting.

- Default path: `$BATCHWATCH_SPOOL`, or `batchwatch-spool.jsonl` in the system
  temp directory. Set `BATCHWATCH_SPOOL=""` or pass `spool: null` to turn it
  off. **Omitting** the `spool:` argument keeps the default — only an explicit
  `null` disables it.
- The spool is replayed automatically, at most once a minute, right after a
  successful call — that is the moment we know the network is up. Call
  `$bw->flushSpool()` yourself from a shutdown hook if you want it drained on
  exit.
- **Spooling requires a token.** `/v1/calls/complete` takes your own
  timestamps, so it is closed to anonymous callers; without a key a spool file
  could never be sent, and writing one would just leak disk. `$bw->spool()` is
  `null` when no token is set.
- The file is capped at 5 MB. Beyond that, measurements are dropped rather than
  filling your disk.
- A replayed measurement can arrive twice if the original `PATCH` reached the
  server but the response did not. That is deliberate: a duplicate is visible
  in the dataset, a lost measurement is not.
- The file format is identical across the Python, Ruby, TypeScript, Go and .NET
  clients, so a spool written by one can be flushed by another.
- **Concurrency:** within one process (and across processes on the same host)
  writers are serialised with an advisory file lock (`flock`). Because PHP CLI
  is single-threaded, in practice one writer runs at a time; but shutdown hooks
  and re-entrant calls can still overlap, so the lock stays. Two *separate*
  processes flushing the same file can still send a record twice — give each
  process its own `BATCHWATCH_SPOOL` if that matters.

## Configuration

| Argument   | Environment          | Default                                   |
|------------|----------------------|-------------------------------------------|
| `token`    | `BATCHWATCH_TOKEN`   | none (anonymous)                          |
| `baseUrl`  | `BATCHWATCH_URL`     | `https://batchwatch.dev`                  |
| `timeout`  | `BATCHWATCH_TIMEOUT` | `2.0` seconds                             |
| `spool`    | `BATCHWATCH_SPOOL`   | `<tempdir>/batchwatch-spool.jsonl`        |
| `enabled`  | —                    | `true`                                    |
| `logger`   | —                    | `null` (nothing logged)                   |

`enabled: false` turns every network call into a no-op, which is what you want
in CI.

## API

- `shouldBatch(string $model, ?string $maxWait = null, bool $default = false, array $kw = []): bool`
  — extra advice options (`provider`, `inputTokens`, `outputTokens`, `maxTokens`,
  `risk`) go in `$kw`.
- `advice(string $model, ?string $maxWait = null, string $provider = 'openai', ?int $inputTokens = null, ?int $outputTokens = null, ?int $maxTokens = null, string $risk = 'p90'): ?array`
- `waitNow(string $model, string $provider = 'openai', string $mode = 'batch'): ?array`
- `track(string $model, string $provider = 'openai', string $mode = 'batch', int $requests = 1, ?int $inputTokens = null, ?string $endpoint = null, ?callable $blok = null): Tracking`
  — with or without a callback.
  - `$t->done(?int $outputTokens = null, string $status = 'completed', ?int $ttfbMs = null): void`
  - `$t->failed(string $status = 'failed'): void`
  - `$t->started(?int $inputTokens = null): void` — when the count is only known after submission
- `batch(string $model, int|float|string|null $deadline = null, ?callable $onDeadline = null, string $provider = 'openai', array $options = []): BatchJob` — the deadline-guarded, self-polling job
  - `$job->submit(callable $create): mixed` — run the caller's batch-create callable, remember the handle
  - `$job->result(): mixed` — block, polling with backoff + jitter, or fall back to `onDeadline()` at the deadline
  - `$job->pollOnce(): string` — one non-blocking step for a worker loop (`PollState::RUNNING`/`DONE`/`EXPIRED`/`FAILED`); `$job->nextInterval()` is the seconds to sleep before the next
  - `$job->fellBack()` — `true` once the guard has fired; `$job->expired()` — `true` if the batch hit the 24h expiry; `$job->getPollCount()` — polls made
  - `$job->split(?array $results = null, ?array $customIds = null): BatchResult` — split landed / failed / expired, mapped by `custom_id`
  - `$job->retryFailed(callable $resubmit, ?BatchResult $result = null): ?BatchJob` — resubmit only the failed subset, idempotently
  - poll cadence and provider-shape overrides go in `$options`: `pollBase` / `pollFloor` / `pollCeiling` / `pollBackoff` / `pollJitter` / `useP50Cadence`, and `poll` / `cancel` / `resultOf` / `succeeded` / `expired`; `clock` / `sleep` / `rng` are test seams
  - a misuse throws `BatchJobError` (never a silent no-op): result-before-submit, deadline-with-no-`onDeadline`, double-submit
- `subscribe(string $channel, string $target, ?string $secret = null, ?string $providers = null, ?string $models = null, ?string $minSeverity = null): ?array` — subscribe to outcome alerts (`POST /v1/subscriptions`); requires a key, does not fail open
- `subscriptions(): array` — this key's active subscriptions (`GET /v1/subscriptions`), the list unwrapped; requires a key
- `unsubscribe(int $subId): ?array` — revoke one of your own subscriptions (`DELETE /v1/subscriptions/{id}`); requires a key
- `myCalls(?int $after = null, ?int $limit = null): ?array` — this key's own contributions (`GET /v1/calls/mine`); the readback for `track()`, follows `next`/`after` for pagination; requires a key, does not fail open
- `keyStatus(): ?array` — this key's tier / contribution status / quota (`GET /v1/keys/current`); requires a key, does not fail open
- `flush(float $timeout = 5.0): bool` — parity no-op in PHP (always `true`; there is no background work to await)
- `flushSpool(?float $timeout = null): int` — send what is on disk, returns accepted

## Tests

    php tests/run.php
    # or a single suite:
    php tests/test_fail_open.php

79 tests, no network beyond loopback. They start real HTTP servers on
ephemeral ports (raw `stream_socket_server`, port 0, in a forked child via
`pcntl_fork`) rather than stubbing the stream layer: the thing under test is
network behaviour, so the network should be in the test. The allowlist and
fail-open tests carry positive controls, so a client that sent nothing at all
would fail them rather than pass, and the concurrency test spawns 40 forked
writers so the `flock` guard is exercised for real. The poll-loop tests inject a
fake clock, sleep and rng, so the backoff schedule is pinned exactly with no
real sleeps.

The runner and the fake-server harness use `pcntl`/`posix` — that is a **test**
requirement only. The client itself uses neither.

## Requirements

Requires PHP 8.2 or newer. Tested on 8.2.

## Licence

MIT
