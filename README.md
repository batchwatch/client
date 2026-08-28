# Client libraries

batchwatch only works if people instrument their pipelines, and nobody writes
raw HTTP calls to donate data. These are the libraries that make it two
lines.

| Package | Language | Tests | State |
|---|---|---|---|
| [`python/`](python) | Python 3.8+ | 25, all passing | works, **not published to PyPI** |
| [`typescript/`](typescript) | TypeScript / JS, Node 20+ | 25, all passing | works, **not published to npm** |
| [`dotnet/`](dotnet) | C#, `net8.0` | source-only; **contract-verified** (allowlist + endpoints + fail-open match), compile pending on a .NET SDK | not published to NuGet |
| [`go/`](go) | Go 1.21+ | 25, all passing (incl. `-race`) | works, **not published to a module proxy** |
| [`ruby/`](ruby) | Ruby 3.0+ | 26, all passing (minitest) | works, **not published to RubyGems** |
| [`php/`](php) | PHP 8.2+ | 28, all passing | works, **not published to Packagist** |
| [`java/`](java) | Java 17+ | 25, all passing | works, **not published to Maven Central** |
| [`rust/`](rust) | Rust 1.63+ | 28, all passing (`cargo test`) | works, std-only; **not on crates.io**; http-only (see note) |
| [`cpp/`](cpp) | C++17 (POSIX) | 25, all passing | works, stdlib+sockets only; **not packaged**; http-only (see note) |

`client/batchwatch.py` in the repo root is the original single-file client
and is left untouched. `clients/python/` is the packaged version of it, plus
spooling.

**A note on TLS (Rust and C++).** Every client except Rust and C++ gets
TLS from its standard library and talks to `https://batchwatch.dev` directly.
Rust's and C++'s standard libraries have no TLS, and both are written with
zero external dependencies on purpose, so their transport is **`http://`
only**. Pointed at the default `https://` URL they *spool* rather than
deliver (the measurement is kept, not lost) until you point them at an
`http://` endpoint or a local TLS-terminating proxy. Their READMEs say so.

## What every client does the same way

**It fails open.** A batchwatch outage must never stop a user's job. Every
submission happens off the caller's thread with a short timeout, every error
is swallowed and logged at debug level, and the only call you await —
`should_batch()` — returns *your* default when it cannot answer, never a
guess. The default is "run it synchronously": being wrong that way costs
money, being wrong the other way blows a deadline. Each package has a test
that runs against a dead port and a hung socket.

**Two lines to adopt.** `should_batch()` before you submit, `track()` around
the call.

**It never sends content.** No prompts, no completions, no file names. The
body is built from one allowlist — provider, model, mode, endpoint, request
count, token counts, timestamps, status — and everything else is dropped by a
single function - `_scrub` in Python, `Scrub` in Go, `clean` in TypeScript,
`sanitize` in PHP, Ruby and Java, `strip` in Rust and C++ - on the way out.
Each package has
a test that asserts this on what the server actually received, with a
positive control so it cannot pass by sending nothing at all.

**`output_tokens` defaults to null, never 0.** Output costs five to six times
as much as input, so a saving computed on zero output is systematically too
low — 3.4x too low in the case that led to this rule — and nothing in the
response reveals it. Absence must stay absence all the way to the server.
Explicitly passing `0` still sends `0`: zero is a measurement.

**It spools to disk.** An undeliverable *completed* measurement is appended
to a JSONL file and replayed later via `POST /v1/calls/complete`. Losing
measurements when the network is bad means losing them exactly when they are
most interesting.

**No dependencies.** Standard library only, in all nine.

## The spool format

One JSON object per line, in the shape `/v1/calls/complete` accepts:

```json
{"provider":"openai","model":"gpt-5.6-sol","mode":"batch","requests":1,
 "endpoint":null,"input_tokens":9720,"output_tokens":null,"status":"completed",
 "started_at":"2026-08-25T10:00:00Z","ended_at":"2026-08-25T10:04:00Z"}
```

Identical across all nine clients, so a file written by one can be flushed
by another. Default location is `$BATCHWATCH_SPOOL`, otherwise
`batchwatch-spool.jsonl` in the temp directory.

Two consequences worth knowing before you rely on it:

- **Spooling needs an API key.** `/v1/calls/complete` takes the caller's own
  timestamps, so it is closed to anonymous callers — see the reasoning in
  `src/index.js`. A client without a token therefore does not spool at all:
  a file that can never be sent is a disk leak, not data safety.
- **Replay can duplicate.** If the original `PATCH` reached the server but
  the response did not, the spooled copy arrives as a second row. That is the
  deliberate trade: a duplicate is visible in the dataset, a lost measurement
  is not.

The file is capped (5 MB by default). Past the cap, measurements are dropped
rather than filling the user's disk.

## What is missing before release

**All nine**

- Nothing has run against the live worker. The unit tests use loopback
  servers and a fake batchwatch; the request shapes were written from
  `src/index.js`, not confirmed against a running instance.
- No CI job builds or tests `clients/` — the repo's `npm test` does not
  reach into these directories.
- No CHANGELOG, no version-bump procedure, no release automation.

**Python**

- Not on PyPI. Needs a name reservation, a build (`python -m build`) and a
  trusted-publisher workflow.
- Only tested on CPython 3.11 / Windows. `requires-python` claims 3.8+ on
  the strength of the syntax used, not on a test matrix.

**TypeScript**

- Not on npm. `npm publish` needs `npm run build` first — `dist/` is
  generated and gitignored.
- `npm install` has never been run in this directory; `typecheck` and
  `build` were verified with a TypeScript 5.9.3 and `@types/node` 20.11 found
  in the local npx cache, not with an installed `node_modules`.
- Deno support is written for (`node:fs`, `Deno.env`) but never exercised —
  Deno is not installed on the machine this was built on.

**.NET**

- **Compiled and tested in CI.** `dotnet build` and `dotnet test` run on
  every push through the `dotnet` job (`.github/workflows/clients.yml`), on
  `net8.0` via `actions/setup-dotnet`. The suite is xunit.
- Not on NuGet. `publish.yml` packs and pushes a `.nupkg` on a tag once a
  `NUGET_TOKEN` is set.
- Its no-content test captures requests through an `HttpMessageHandler`
  rather than a real loopback server, because `HttpListener` needs a URL ACL
  on Windows. One layer higher than the other two suites.
- Built on a box with the .NET 8 runtime but no SDK, so the local machine
  could not run the build; CI is where it compiles and the tests run.

**Go**

- Compiled and tested: `go vet ./...` clean, `go test ./...` green at 25
  tests, all passing under `-race`. Built with Go 1.23.5 on Linux; `go.mod`
  declares 1.21+ (no post-1.21 language features are used).
- Not published to a module proxy. `go get` works against the repo directly;
  a tagged release is still needed for a stable import path.
- Nothing has run against the live worker — same gap as every other client.
  The tests use `httptest.Server` loopback instances, not a running batchwatch.
- Built and tested on Linux only. The spool paths use `filepath`, not a
  hardcoded separator, so they are Windows-correct by construction, but the
  suite has not actually been run on Windows.
