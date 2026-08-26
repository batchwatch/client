# Batchwatch — .NET client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

`net8.0`, no package dependencies — `HttpClient` and `System.Text.Json` only.

> **Status: not compiled.** This code was written on a machine with the .NET
> 8 *runtime* but no SDK, so it has never been through `dotnet build` or
> `dotnet test`. The Python and TypeScript clients are tested and green; this
> one is unverified source. Compile it before you trust it.

## Install

Not published to NuGet yet. Add the project directly:

    dotnet add reference ../clients/dotnet/src/Batchwatch/Batchwatch.csproj

## Two lines

```csharp
using Batchwatch;

var bw = new BatchwatchClient(new BatchwatchOptions { Token = "tk_..." });

// 1. before you submit — does this belong in the queue?
if (await bw.ShouldBatchAsync("gpt-5.6-sol", new AdviceOptions { MaxWait = "15m" }))
{
    var job = await openai.Batches.CreateAsync(...);
}

// 2. measure it, so the next person gets a better answer
using var t = bw.Track("gpt-5.6-sol", inputTokens: 9720);
var result = await WaitFor(job);
t.Done(outputTokens: result.Usage.CompletionTokens);
```

`using` closes the measurement at the end of the block, so the only way to
lose one is to leave the process. `MeasureAsync` wraps a delegate and records
`failed` if it throws.

Get a key with no email and no card:

    curl -X POST https://batchwatch.dev/v1/keys -d '{"label":"my pipeline"}'

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- `Track()` and `Done()` return immediately. Submissions run on background
  tasks; no network I/O happens on your call path.
- Two-second timeout by default (`BATCHWATCH_TIMEOUT` in seconds).
- Every batchwatch exception is swallowed and handed to
  `BatchwatchOptions.OnError`. Nothing is logged unless you wire it up.
- `ShouldBatchAsync` is the one call you await, because you want the answer.
  If it cannot answer you get `AdviceOptions.Fallback` back — never a guess.
  The default is `false`, "run it synchronously": being wrong that way costs
  money, being wrong the other way blows a deadline.
- An exception from your own delegate in `MeasureAsync` is recorded as
  `failed` and re-thrown untouched. We swallow our errors, never yours.

`FailOpenTests` covers this against a port nothing listens on and against a
socket that accepts but never answers.

## It never sends your content

No prompts, no completions, no system prompts, no tool calls, no file names.
The request body is built from a fixed allowlist — provider, model, mode,
endpoint, request count, token counts, timestamps, status — and everything
else is dropped by `Rens()` on the way out. There is no field to put text in.

`NoContentTests` asserts it on the serialized request bodies, with a positive
control so the test cannot pass by the client simply sending nothing. Note
that unlike the Python and TypeScript suites, which run against a real
loopback HTTP server, these tests capture the request through an
`HttpMessageHandler` — one layer above the socket. `HttpListener` needs a URL
ACL on Windows, so a real server would not run unelevated.

## `outputTokens` defaults to `null`, never `0`

You know your input tokens. You cannot know your output tokens before the
model has answered. So the parameter is `long?` and the default is absence,
not zero.

Zero is not a harmless placeholder: output costs five to six times as much as
input, so a saving computed on zero output is systematically too low —
measured at 3.4x too low on a real model — and nothing in the response would
tell you. If you know a ceiling, pass `MaxTokens` and the answer comes back
labelled as a ceiling.

`Done(outputTokens: 0)` really does send `0`: zero is a measurement, absence
is not.

## Spooling

When a measurement cannot be delivered, the completed record is appended to a
JSONL file and replayed later through `POST /v1/calls/complete`. Losing
measurements exactly when the network is bad means losing them exactly when
they are most interesting.

- Default path: `$BATCHWATCH_SPOOL`, or `batchwatch-spool.jsonl` in the temp
  directory. `SpoolEnabled = false` turns it off.
- Replayed automatically, at most once a minute, right after a successful
  call — that is the moment we know the network is up. Call
  `FlushSpoolAsync()` yourself on shutdown if you want it drained on exit.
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

## Configuration

| Option | Environment | Default |
|---|---|---|
| `Token` | `BATCHWATCH_TOKEN` | none (anonymous) |
| `BaseUrl` | `BATCHWATCH_URL` | `https://batchwatch.dev` |
| `Timeout` | `BATCHWATCH_TIMEOUT` (seconds) | 2 s |
| `SpoolPath` | `BATCHWATCH_SPOOL` | `<temp>/batchwatch-spool.jsonl` |
| `Enabled` | — | `true` |
| `OnError` | — | no-op |
| `Handler` | — | the client makes its own `HttpClient` |

## Tests

    dotnet test tests/Batchwatch.Tests

xunit. Written, never run — see the status note at the top.

## Licence

MIT
