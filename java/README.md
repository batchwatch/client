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

Not published to Maven Central yet. Until it is, drop the six files under
`src/main/java/dev/batchwatch/` into your project, or build the jar yourself:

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

Client bw = new Client("tk_...");  // token optional; falls back to $BATCHWATCH_TOKEN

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

## Configuration

The `Client(Client.Options)` constructor takes named-style options (Java has no
keyword arguments, so a small fluent builder stands in):

```java
Client bw = new Client(new Client.Options()
        .token("tk_...")            // default: $BATCHWATCH_TOKEN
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

## State

Written and verified: **25 tests, all passing** on JDK 17. Like the other
clients, it has **not** been run against the live batchwatch worker — the tests
use loopback servers and a fake batchwatch, and the request shapes were mirrored
from the Python client, not confirmed against a running instance. Not published
to Maven Central.
