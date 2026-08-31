# batchwatch — Java client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

**No dependencies.** The bare JDK — `java.net.http.HttpClient` for HTTP,
`java.nio` for the spool, and a tiny hand-rolled JSON reader/writer
([`Json.java`](src/main/java/dev/batchwatch/Json.java)) so there is no Jackson,
no Gson, nothing from Maven Central. It compiles and runs on a plain JDK 17
with `javac` and `java` — no Maven, no Gradle required.

## Install

Drop the files under `src/main/java/dev/batchwatch/` into your project, or
build the jar yourself. A Maven Central release is on the way:

```bash
cd clients/java
javac -d out $(find src/main -name '*.java')
jar --create --file batchwatch.jar -C out .
```

A `pom.xml` is included for a real Maven build once it is published, but you do
**not** need it to compile, test, or vendor the client.

## Two lines

```java
import dev.batchwatch.Client;
import dev.batchwatch.Tracking;

Client bw = new Client("bw_...");  // token optional; falls back to $BATCHWATCH_TOKEN

// 1. before you submit — does this belong in the queue?
if (bw.shouldBatch("gpt-5.6-sol", "15m")) {
    // job = client.batches().create(...);
} else {
    // answer = client.chat().completions().create(...);
}

// 2. measure it, so the next person gets a better answer
Tracking t = bw.track("gpt-5.6-sol", 9720);       // input_tokens
// ... run the job ...
t.done(4519);                                     // output_tokens
```

Or pass a callback and `track` closes the measurement for you, including on the
error path — an exception thrown inside your callback is recorded as `failed`
and re-thrown untouched:

```java
bw.track("gpt-5.6-sol", 9720, t -> {
    // ... run the job ...
    t.done(4519);
});
```

## The two rules

**It fails open.** A batchwatch outage must never stop your job. Every
submission runs on a **daemon thread** with a short timeout on both connect
(`HttpClient.connectTimeout`) and the whole exchange (`HttpRequest.timeout`),
and every error is swallowed and routed to an optional logger at debug level.
The only call you await — `shouldBatch()` — returns **your** default when it
cannot answer, never a guess. The default is `false`, "run it synchronously":
being wrong that way costs money, being wrong the other way blows a deadline.
There is a test against a dead port and a hung socket.

**It never sends content.** No prompts, no completions, no file names. The body
is built from one allowlist — provider, model, mode, endpoint, request count,
token counts, timestamps, status, ttfb, source — and everything else is dropped
by a single function (`Client.sanitize`) on the way out. There is a test that
asserts this on what the server actually received, with a positive control so
it cannot pass by sending nothing at all.

**`output_tokens` defaults to null, never 0.** Output costs five to six times
as much as input, so a saving computed on zero output is systematically too
low, and nothing in the response reveals it. Absence stays absence all the way
to the server. Explicitly passing `0` still sends `0`: zero is a measurement.

## The deadline guard — batch when you can, sync when you must

Batch is half the price, but a queue that misses your deadline can take down a
product. `bw.batch(...)` gets you both: it runs your batch, watches the clock,
and if the batch has not finished by your deadline it cancels it and runs your
synchronous fallback instead — so your job always gets an answer, on time.

```java
BatchJob job = bw.batch("gpt-5.6-sol", "15m",
        () -> client.chat().completions().create(...));   // on-deadline fallback
job.submit(() -> client.batches().create(...));           // your batch-create
Object result = job.result();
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
`"15m"`, `"6h"`, `"30s"`, a bare number of seconds, or `null` for no guard. The
defaults duck-type the OpenAI / Anthropic batch shape (a `status()` / `status`
and a `cancel()`); a different provider passes `poll=` / `cancel=` / `resultOf=`
callables on `BatchJob.Options`.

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

Tune the cadence through `BatchJob.Options`; the defaults are sane:

```java
BatchJob job = bw.batch(new BatchJob.Options(bw, "gpt-5.6-sol")
        .deadline("6h")
        .onDeadline(() -> client.chat().completions().create(...))
        .pollBase(30).pollFloor(5).pollCeiling(900));
job.submit(() -> client.batches().create(...));
Object result = job.result();
```

Driving an async or worker loop yourself instead of blocking a thread? Step the
same state machine one poll at a time:

```java
PollState state = job.pollOnce();          // RUNNING / DONE / EXPIRED / FAILED
if (state == PollState.RUNNING) {
    Thread.sleep((long) (job.nextInterval() * 1000));   // backoff + jitter, applied
}
```

### Partial completion — landed, failed, expired

A batch of 20,000 requests is not binary: some land, some fail per-request, and
some never return before the 24-hour expiry. `job.split(...)` separates the
three, mapped back to your own objects **by `custom_id`** (never by index —
provider ordering is not guaranteed):

```java
BatchResult result = job.split(downloadedLines, everySubmittedId);
result.landed();     // count that came back clean
result.failed();     // count that failed per-request
result.expired();    // count still outstanding at the 24h cutoff
result.complete();   // true only if EVERYTHING landed — never a silent success
result.resultFor("my-request-42");     // your object for one id, mapped correctly

// retry only what failed — idempotent, so a second call submits nothing new
BatchJob child = job.retryFailed(failedIds -> client.batches().create(...));
```

An expired job is reported to batchwatch as `status="expired"`, which is
recorded but kept out of the percentiles (only `completed` rows count) — so a
slow queue neither pollutes p90 nor loses the "the queue was slow" signal. That
measurement rule lives with the ingest contract on the server, under
`/v1/calls/complete` → "Partial completion", not only here in the client.

A misuse of the job — `result()` before `submit()`, a fired deadline with no
`onDeadline`, a second `submit()` — throws `BatchJobError` loudly rather than
stranding you: the job path **is** your job, so unlike the telemetry path it does
not fail silently.

## Subscribe to outcome alerts

Get told when the queue for a model degrades. `subscribe()` registers a webhook
or Slack target against **your** key; `subscriptions()` lists what you have, and
`unsubscribe(id)` revokes one:

```java
Client bw = new Client("bw_...");

// webhook: omit the secret and the server generates one and returns the
// plaintext ONCE in the result — read it off and configure your receiver.
Map<String, Object> sub = bw.subscribe(new Client.SubscribeOptions(
        "webhook", "https://example.com/hook")
        .providers("openai").minSeverity("severe"));
String secret = (String) sub.get("secret");   // shown only here, never again

// slack needs no secret:
bw.subscribe("slack", "https://hooks.slack.com/services/…");

// list and revoke
List<Object> mine = bw.subscriptions();
bw.unsubscribe(7);
```

`channel` is `"webhook"` or `"slack"`, `target` an https URL, `minSeverity` is
`"degraded"` or `"severe"`. Like the read routes, these **require a key and do
not fail open** — without a token they throw `BatchwatchAuthError` before
touching the network, because a subscription bound to no key is a lie, not a
silent success.

## Configuration

The `Client(Client.Options)` constructor takes named-style options (Java has no
keyword arguments, so a small fluent builder stands in):

```java
Client bw = new Client(new Client.Options()
        .token("bw_...")            // default: $BATCHWATCH_TOKEN
        .baseUrl("https://...")     // default: $BATCHWATCH_URL or https://batchwatch.dev
        .timeout(2.0)               // seconds per call; default: $BATCHWATCH_TIMEOUT or 2.0
        .enabled(true)              // false → every network call is a no-op
        .logger(msg -> log.debug(msg))
        .spool("/var/tmp/bw.jsonl") // omit for the default path; pass null to disable
);
```

## It spools to disk

An undeliverable *completed* measurement is appended to a JSONL file and
replayed later via `POST /v1/calls/complete`. Losing measurements when the
network is bad means losing them exactly when they are most interesting.

- **Spooling needs an API key.** `/v1/calls/complete` takes the caller's own
  timestamps, so it is closed to anonymous callers. A client without a token
  therefore does not spool at all — a file that can never be sent is a disk
  leak, not data safety.
- **Replay can duplicate.** If the original `PATCH` reached the server but the
  response did not, the spooled copy arrives as a second row. That is the
  deliberate trade: a duplicate is visible in the dataset, a lost measurement is
  not.

The file is capped (5 MB by default). Past the cap, measurements are dropped
rather than filling the user's disk. It self-drains at most once per minute
after a successful call, so a user who never calls `flushSpool()` still gets
their data out once the network returns.

### The spool format

One JSON object per line, in the shape `/v1/calls/complete` accepts:

```json
{"provider":"openai","model":"gpt-5.6-sol","mode":"batch","requests":1,
 "endpoint":null,"input_tokens":9720,"output_tokens":null,"status":"completed",
 "started_at":"2026-08-25T10:00:00Z","ended_at":"2026-08-25T10:04:00Z"}
```

Identical across the Python, Ruby, PHP and Java clients, so a file written by
one can be flushed by another. Default location is `$BATCHWATCH_SPOOL`,
otherwise `batchwatch-spool.jsonl` in the temp directory.

## Read your own data back

Two key-required GET methods read what your key has contributed. They are the
**readback for tracking** — there is no per-id route, so `myCalls()` is how you
confirm a measurement landed after `track()` / `flushSpool()`:

```java
Client bw = new Client("bw_...");

// Your own measurements, newest page first. The row is returned verbatim —
// {label, count, next, calls, note} — with next a ready-made relative URL for
// the following page (null on the last one).
Map<String, Object> mine = bw.myCalls();               // first page
Map<String, Object> more = bw.myCalls(1724500000L, 250); // after (unix s), limit

// Your key's tier, contribution status and quota, verbatim —
// {label, tier, contributing, recent_measurements, required, window_days,
//  delayed_by_s, live, quota:{calls_used, calls_limit, calls_left, window}}.
Map<String, Object> status = bw.keyStatus();
```

Both **require a key and do not fail open**: unlike the measurement path, with
no token they throw `BatchwatchAuthError` before touching the network, rather
than silently returning nothing. `after` and `limit` are omitted from the query
string unless you pass them; `limit` is clamped server-side to 1–1000
(default 500).

## Shutdown

Call `flush()` before the process exits to wait for outstanding submissions,
and `flushSpool()` to send anything waiting on disk. Both are safe from a
shutdown hook and never throw:

```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    bw.flush(5.0);
    bw.flushSpool();
}));
```

## Tests

The suite runs on the bare JDK — no JUnit, no jars. It uses a real loopback
HTTP server (`com.sun.net.httpserver.HttpServer`, built into the JDK) so the
tests exercise the actual network path, plus a dead port and a black-hole
socket to prove the fail-open behaviour:

```bash
cd clients/java
javac -d out $(find . -name '*.java')
java -cp out dev.batchwatch.tests.RunAll
```

`RunAll` exits non-zero if any test fails.

## Requirements

Requires JDK 17 or newer. Verified on JDK 17: **88 tests, all passing.**
