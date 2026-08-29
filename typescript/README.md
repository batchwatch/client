# batchwatch — TypeScript / JavaScript client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

No dependencies. `fetch`, `node:fs`, and nothing else.

## Install

Install straight from the repo:

    npm install github:batchwatch/client#main --workspace typescript

or vendor `src/` — it is two files, and Node 22.18+/24 runs the `.ts`
directly. An npm release is on the way.

## Two lines

```ts
import { Batchwatch } from 'batchwatch';

const bw = new Batchwatch({ token: 'bw_...' });   // falls back to $BATCHWATCH_TOKEN

// 1. before you submit — does this belong in the queue?
if (await bw.shouldBatch('gpt-5.6-sol', { maxWait: '15m' })) {
  const job = await openai.batches.create(...);
} else {
  const answer = await openai.chat.completions.create(...);
}

// 2. measure it, so the next person gets a better answer
const t = bw.track('gpt-5.6-sol', { inputTokens: 9720 });
const result = await waitFor(job);
t.done({ outputTokens: result.usage.completion_tokens });
```

`measure()` closes the measurement for you, including on the error path:

```ts
const result = await bw.measure('gpt-5.6-sol', { inputTokens: 9720 }, async (t) => {
  const r = await waitFor(job);
  t.done({ outputTokens: r.usage.completion_tokens });
  return r;
});
```

Where the runtime supports explicit resource management, `using t =
bw.track(...)` closes it at the end of the block.

Get a key with no email and no card:

    curl -X POST https://batchwatch.dev/v1/keys -d '{"label":"my pipeline"}'

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- `track()` and `done()` are synchronous and do no network I/O on your call
  path — submissions are fire-and-forget promises.
- Two-second timeout by default (`AbortSignal.timeout`, `BATCHWATCH_TIMEOUT`
  in seconds).
- Every batchwatch error is swallowed and passed to the optional `onError`
  callback. Nothing is logged unless you wire it up.
- `shouldBatch()` is the one call you await, because you want the answer. If
  it cannot answer you get your own `fallback` back — never a guess. The
  default is `false`, "run it synchronously": being wrong that way costs
  money, being wrong the other way blows a deadline.
- An exception from your own callback in `measure()` is recorded as `failed`
  and re-thrown untouched. We swallow our errors, never yours.

`test/fail-open.test.ts` proves it against a port nothing listens on and
against a socket that accepts but never answers.

## It never sends your content

No prompts, no completions, no system prompts, no tool calls, no file names.
The request body is built from a fixed allowlist — provider, model, mode,
endpoint, request count, token counts, timestamps, status — and everything
else is dropped by `clean()` on the way out. There is no field to put text in.

`test/no-content.test.ts` asserts it on the bytes a real HTTP server
received, with a positive control so the test cannot pass by the client
simply sending nothing.

## `outputTokens` defaults to `null`, never `0`

You know your input tokens. You cannot know your output tokens before the
model has answered. So the default is absence, not zero.

Zero is not a harmless placeholder: output costs five to six times as much as
input, so a saving computed on zero output is systematically too low —
measured at 3.4x too low on a real model — and nothing in the response would
tell you. If you know a ceiling, pass `maxTokens` and the answer comes back
labelled as a ceiling.

Note that `done({ outputTokens: 0 })` really does send `0`: zero is a
measurement, absence is not.

## Spooling

When a measurement cannot be delivered, the completed record is appended to a
JSONL file and replayed later through `POST /v1/calls/complete`. Losing
measurements exactly when the network is bad means losing them exactly when
they are most interesting.

- Default path: `$BATCHWATCH_SPOOL`, or `batchwatch-spool.jsonl` in the temp
  directory. `spool: null` turns it off.
- Replayed automatically, at most once a minute, right after a successful
  call — that is the moment we know the network is up. Call
  `bw.flushSpool()` yourself on shutdown if you want it drained on exit.
- **Spooling requires a token.** `/v1/calls/complete` takes your own
  timestamps, so it is closed to anonymous callers; without a key a spool
  file could never be sent, and writing one would just leak disk.
- The file is capped at 5 MB. Beyond that, measurements are dropped rather
  than filling your disk.
- A replayed measurement can arrive twice if the original `PATCH` reached the
  server but the response did not. Deliberate: a duplicate is visible in the
  dataset, a lost measurement is not.
- The file format is identical across the Python, TypeScript and .NET
  clients, so a spool written by one can be flushed by another.
- Where there is no filesystem (workers, browsers) the spool turns itself off
  instead of failing.

## Configuration

| Option | Environment | Default |
|---|---|---|
| `token` | `BATCHWATCH_TOKEN` | none (anonymous) |
| `baseUrl` | `BATCHWATCH_URL` | `https://batchwatch.dev` |
| `timeoutMs` | `BATCHWATCH_TIMEOUT` (seconds) | 2000 ms |
| `spool` | `BATCHWATCH_SPOOL` | `<tempdir>/batchwatch-spool.jsonl` |
| `enabled` | — | `true` |
| `onError` | — | no-op |

## Runtimes

Runs on Node 20+, verified on Node 24.13. Deno runs through the same code paths
— it reads the environment and `node:fs` the same way — so it is supported by
construction; run the suite under Deno to confirm it in your own toolchain.

## Tests

    npm install        # only @types/node and typescript, both dev-only
    npm test           # node --test, runs the .ts sources directly
    npm run typecheck
    npm run build      # emits dist/ with .d.ts

25 tests, no network beyond loopback. They start real HTTP servers on
ephemeral ports rather than stubbing `fetch`: the thing under test is network
behaviour, so the network should be in the test.

## Licence

MIT
