// The allowlist, `strip`, `iso` and env-variable defaults.
//
// They live together here because both client and spool share some of them
// (`MAX_BATCH`/`MAX_BYTES`) - one module avoids a circular dependency, exactly
// like `fields.rs` in the Rust client and `Fields.java` in the Java client.
#ifndef BATCHWATCH_FIELDS_HPP
#define BATCHWATCH_FIELDS_HPP

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "batchwatch/json.hpp"

namespace batchwatch {
namespace fields {

// The client version, sent in the user-agent.
extern const char* const VERSION;

// How often at most we try to drain the spool on our own (seconds).
constexpr double SPOOL_INTERVAL_S = 60.0;

// How long the completion waits for the start call's id to land (seconds).
// Only the background thread waits - the caller is long gone.
constexpr double ID_WAIT_S = 3.0;

// The server's cap on one POST /v1/calls/complete.
constexpr std::size_t MAX_BATCH = 500;

// Cap on the spool file. If batchwatch is down for a week, a busy pipeline
// must not fill the user's disk. When the cap is reached, the measurement is
// dropped - and that is the right choice: his machine is not our storage.
constexpr std::uint64_t MAX_BYTES = 5ULL * 1024 * 1024;

// Field names that may leave the machine. Everything else does not exist in the
// body. The no_content test pins the list. Same fields as the Python, Go, Rust,
// Java, TypeScript and .NET clients.
//
// The last four (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) are the
// outcome measurement (#101): the advice we gave ourselves, attached to the
// later completion so the SERVER can compare its own measured duration with what
// we promised. Everything is numbers and a decision we made ourselves - no new
// PII.
extern const char* const ALLOWED_FIELDS[16];

// Is `name` on the allowlist?
bool is_allowed(const std::string& name);

// Translate a max_wait into seconds. Returns true + sets `out` if we can parse
// it; false if not (and then the caller attaches no deadline_s).
//
// The caller typically writes "15m", "1h", "30s" or "2d" - the same language
// /v1/should-i-batch itself accepts. A bare number is read as seconds. If we
// cannot parse it, we say false rather than guess (rule #30).
bool parse_seconds(const std::string& max_wait, double& out);

// Remove everything not on the allowlist.
//
// The last stop before the network. Even though no public method accepts free
// text, THIS function must be the place one can point at when someone asks
// "how do you know a prompt cannot escape". The order is preserved, so a `null`
// never disappears along the way.
json::Pairs strip(json::Pairs body);

// ISO-8601 UTC, second resolution with a trailing `Z` - like the other
// clients. `ts` is seconds since the epoch (float).
std::string iso(double ts);

// -------------------------------------------------------------- idempotency (#30)
//
// The die-and-reflush problem: the process dies with a finished measurement on
// disk, starts again and replays it. If the first attempt already arrived, the
// replay must NOT count the same job twice - a duplicate row drags the
// percentiles (the whole product) toward the slow tail, because the slow calls
// are exactly the ones that time out and get sent again.
//
// The fix is an Idempotency-Key the server dedups on. The rule that makes it
// work: the key is DERIVED FROM THE MEASUREMENT, deterministically, so the
// replay reconstructs exactly the same key as the first attempt. A fresh key at
// send time (a UUID per call) would give the replay a DIFFERENT key, and nothing
// would be deduped. The key is a pure function of the measurement's contents -
// the record IS its own stored key material.
//
// The scheme follows backfill.py's send(): a readable, named string built from
// the identifying fields; printable ASCII with no control characters.

// Per-record key for POST /v1/calls (the start call).
std::string idem_start(const json::Pairs& body);

// Per-request key for POST /v1/calls/complete. Derived from the group being
// sent, exactly like backfill.py: a single record is just a group of one.
// Empty group -> empty string (no header).
std::string idem_complete(const std::vector<json::Pairs>& group);

// Current time as seconds since the epoch (float).
double now_s();

// Default URL: `$BATCHWATCH_URL` else `https://batchwatch.dev`.
std::string default_url();

// Default timeout in seconds: `$BATCHWATCH_TIMEOUT` else `2.0`.
double default_timeout();

// Default spool path. `$BATCHWATCH_SPOOL` controls it:
// - set and non-empty -> that path
// - set and empty -> empty string (spooling off)
// - not set -> a file in the temp directory
// `has_value` tells whether there is any path at all (false => spooling off).
std::string default_spool(bool& has_value);

}  // namespace fields
}  // namespace batchwatch

#endif  // BATCHWATCH_FIELDS_HPP
