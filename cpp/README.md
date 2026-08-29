# batchwatch — C++ client

Client for [batchwatch.dev](https://batchwatch.dev): crowdsourced measurement
of queue time on LLM batch APIs.

Batch endpoints cost 50% of the synchronous ones, but "completes within 24
hours" is impossible to plan around. batchwatch measures what the queue
actually does and answers one question: *should I use batch for this job?*

**No dependencies.** The C++ standard library only — `<string>`, `<thread>`,
`<mutex>`, `<condition_variable>`, `<fstream>`, `<chrono>` — plus POSIX
sockets (`<sys/socket.h>`, `<netdb.h>`). Nothing from a package manager: no
libcurl, no Boost, no external HTTP or JSON library. HTTP is hand-rolled over
a raw BSD socket (`src/http.cpp`) and JSON over a small in-tree writer/reader
(`src/json.cpp`), exactly the way the Go and Rust clients keep to their own
standard libraries.

Requires a C++17 compiler. Built and tested with `g++` 12.2 on Linux.

## Build

There is nothing to install. Compile the sources under `src/` together with
your program, adding `include/` to the header search path and linking
`-pthread`:

```sh
g++ -std=c++17 -pthread -Iinclude src/*.cpp your_program.cpp -o your_program
```

A convenience `Makefile` is provided (`make test`), but it is optional — a
plain `g++` invocation is all that is needed.

## Install

The client drops straight into a modern CMake build. A `CMakeLists.txt` ships
with it, exposing one namespaced target — `batchwatch::batchwatch` — that
carries its own C++17 requirement, its `include/` path, and its `pthread`
link. You link that one name and you are done; there is nothing else to wire
up. Pick the route that matches how you vendor dependencies.

**CMake FetchContent** — CMake fetches the client at configure time, so there
is nothing to check in. This is the recommended route:

```cmake
include(FetchContent)
FetchContent_Declare(
  batchwatch
  GIT_REPOSITORY https://github.com/batchwatch/client.git
  GIT_TAG        main            # pin to a release tag once you cut one
  SOURCE_SUBDIR  cpp             # the C++ client lives under cpp/
)
FetchContent_MakeAvailable(batchwatch)

target_link_libraries(your_app PRIVATE batchwatch::batchwatch)
```

**git submodule + `add_subdirectory`** — vendor the source under your own
tree and build it as part of your project, so the exact revision is pinned in
your repo:

```sh
git submodule add https://github.com/batchwatch/client.git third_party/batchwatch
```

```cmake
add_subdirectory(third_party/batchwatch/cpp)
target_link_libraries(your_app PRIVATE batchwatch::batchwatch)
```

Consumed this way the client's own tests are off by default, so a parent
build never pays for them (`BATCHWATCH_BUILD_TESTS` is `ON` only when the
client is the top-level project).

**Manual / vendored** — no CMake at all. Copy `include/` and `src/` into your
tree and add them to whatever build you already have. It is five `.cpp` files
and their headers, standard library plus POSIX sockets, so one compiler
invocation picks it up:

```sh
g++ -std=c++17 -pthread -Iinclude src/*.cpp your_program.cpp -o your_program
```

**On package managers — this is source-only by design.** C++ has no single
central registry the way crates.io or PyPI do, so shipping a Conan or vcpkg
recipe would pick a winner for you and add a dependency the client is built to
avoid. The three routes above are the standard, first-class ways to adopt a
header-and-source C++ library, and they need nothing installed beyond CMake or
a compiler you already have.

## Two lines

```cpp
#include "batchwatch/client.hpp"
using namespace batchwatch;

auto bw = Batchwatch::create(Options().token("bw_...")); // falls back to $BATCHWATCH_TOKEN

// 1. before you submit — does this belong in the queue?
if (bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m"))) {
    // create_batch_job()
} else {
    // run_synchronously()
}

// 2. measure it, so the next person gets a better answer
auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
// ... wait for the job ...
t->done(DoneOpts().output_tokens(4519));

bw->flush(); // before the process exits, wait for outstanding submissions
```

`Batchwatch::create` returns a `std::shared_ptr<Batchwatch>`; the client is
cheap to share across threads, and the background submission threads keep it
alive on their own. `track()` returns a `std::shared_ptr<Tracking>` whose
`done()` is safe to call from any thread and idempotent.

Get a key with no email and no card:

    curl -X POST https://batchwatch.dev/v1/keys -d '{"label":"my pipeline"}'

## It fails open, always

If batchwatch is down, slow, or broken, your job must not notice. That is the
first requirement, ahead of collecting any data at all.

- `track()` and `done()` do no network I/O on your thread — submissions run on
  detached background threads (`std::thread`).
- Two-second timeout by default, applied as a bounded non-blocking connect
  (`select`) plus `SO_RCVTIMEO` / `SO_SNDTIMEO` on the socket, so a server
  that accepts but never answers cannot hold you longer than the deadline.
  `BATCHWATCH_TIMEOUT` overrides it (in seconds).
- Every batchwatch error is swallowed and passed to the optional `logger`
  callback set via `Options::logger`. Nothing is logged unless you wire it up.
- `should_batch()` is the one call that blocks, because you want the answer.
  If it cannot answer you get your own `fallback` back — never a guess. The
  default is `false`, "run it synchronously": being wrong that way costs
  money, being wrong the other way blows a deadline.

`tests/test_fail_open.cpp` proves it against a port nothing listens on and
against a socket that accepts but never answers.

## It never sends your content

No prompts, no completions, no system prompts, no tool calls, no file names.
The request body is built from a fixed allowlist of twelve fields — provider,
model, mode, endpoint, request count, token counts, timestamps, status,
ttfb_ms, source — and everything else is dropped by `fields::strip` on the way
out. There is no field to put text in.

`tests/test_no_content.cpp` asserts it on the bytes a real loopback HTTP
server received, with a positive control so the test cannot pass by the client
simply sending nothing.

## `output_tokens` defaults to absent, never `0`

You know your input tokens. You cannot know your output tokens before the
model has answered. So the default is absence, not zero — a token count is
modelled as an `OptToken` that is "none" until you set it.

Zero is not a harmless placeholder: output costs five to six times as much as
input, so a saving computed on zero output is systematically too low —
measured at 3.4x too low on a real model — and nothing in the response would
tell you. If you know a ceiling, pass `max_tokens` on the `Advice` and the
answer comes back labelled as a ceiling.

`DoneOpts().output_tokens(0)` really does send `0`: zero is a measurement,
absence is not.

## Spooling

When a measurement cannot be delivered, the completed record is appended to a
JSONL file and replayed later through `POST /v1/calls/complete`. Losing
measurements exactly when the network is bad means losing them exactly when
they are most interesting.

- Default path: `$BATCHWATCH_SPOOL`, or `batchwatch-spool.jsonl` in the temp
  directory (`$TMPDIR`, else `/tmp`). Call `Options::spool_disabled()` to turn
  it off, or `Options::spool(path)` to place it.
- Replayed automatically, at most once a minute, right after a successful
  call — that is the moment we know the network is up. Call
  `bw->flush_spool()` yourself on shutdown if you want it drained on exit.
- **Spooling requires a token.** `/v1/calls/complete` takes your own
  timestamps, so it is closed to anonymous callers; without a key a spool file
  could never be sent, and writing one would just leak disk. `bw->spool_active()`
  is `false` when no token is set.
- The file is capped at 5 MB. Beyond that, measurements are dropped rather
  than filling your disk.
- A replayed measurement can arrive twice if the original `PATCH` reached the
  server but the response did not. Deliberate: a duplicate is visible in the
  dataset, a lost measurement is not.
- The file format is one JSON object per line, byte-identical to the Python,
  Go, Rust, Java, TypeScript and .NET clients, so a spool written by one can
  be flushed by another. Object-key order is preserved and slashes are not
  escaped, for that parity.

## TLS — read this before pointing it at production

There is **no TLS in the C++ standard library**, and the hard constraint on
this client is zero external libraries. So the hand-rolled transport speaks
**`http://` only**; an `https://` URL returns an error, which — because the
client fails open — is swallowed and the measurement is spooled rather than
lost.

The default base URL is `https://batchwatch.dev`, so out of the box this
client will spool rather than deliver. To actually deliver, point it at an
`http://` endpoint: a local TLS-terminating proxy (nginx / Caddy / `stunnel`)
in front of `batchwatch.dev`, or a plaintext ingress you control. Set it with
`Options::base_url("http://…")` or `$BATCHWATCH_URL`.

This is the same deliberate divergence the Rust client carries, and for the
same reason: the other clients get TLS from their standard library
(`net/http`, `java.net.http`, `urllib`), and C++ does not carry one. Pulling
in OpenSSL to work around it would break the no-dependency rule, so we do not.
If TLS-in-std ever lands, this note comes out.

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

    make test

or, with a single plain `g++` invocation and no Makefile:

    mkdir -p build
    g++ -std=c++17 -pthread -Iinclude src/*.cpp tests/*.cpp -o build/run
    ./build/run

25 tests, no network beyond loopback. They start real HTTP servers on
ephemeral ports (a BSD socket `bind`ed to `127.0.0.1:0`) rather than stubbing
the transport: the thing under test is network behaviour, so the network is in
the test. A black-hole listener that accepts but never answers proves the
timeout holds; a closed port proves the connection-refused path. The allowlist
and fail-open tests carry positive controls, so a client that sent nothing at
all would fail them rather than pass. The harness is a tiny in-tree runner
(`tests/harness.hpp`, `tests/run.cpp`) — no gtest, no external test library.

## Layout

```
include/batchwatch/   public headers (client, http, json, spool, fields)
src/                  implementation (one .cpp per header)
tests/                loopback-server harness + fail-open / no-content / spool suites
```

## Requirements

Builds with g++ 12+ on Linux (`-std=c++17 -pthread`). The transport is POSIX
sockets, so Linux and other POSIX platforms are first-class; Windows needs a
Winsock shim.

Two properties covered above are worth carrying in mind here, because both are
deliberate design decisions rather than gaps:

- **`http://`-only until TLS lands in the standard library** — see the TLS
  section. Put a local TLS-terminating proxy in front of `batchwatch.dev`, or
  vendor a TLS transport, and it delivers directly.
- **Source-only, meant to be vendored** — see "On package managers". C++ has no
  single central registry, so the three first-class adoption routes above
  (FetchContent, submodule, manual) are how you take it, and none needs anything
  installed beyond a compiler or CMake.

## Licence

MIT — see `LICENSE`.
