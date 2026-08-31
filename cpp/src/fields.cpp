// Implementation of the allowlist, `strip`, `iso` and env defaults. See
// fields.hpp for why it all lives in one module.
#include "batchwatch/fields.hpp"

#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <string>

namespace batchwatch {
namespace fields {

const char* const VERSION = "0.2.2";

const char* const ALLOWED_FIELDS[16] = {
    "provider",   "model",         "mode",          "endpoint",
    "requests",   "input_tokens",  "output_tokens", "started_at",
    "ended_at",   "status",        "ttfb_ms",       "source",
    "acted_verdict", "deadline_s",  "quoted_p50_s",  "quoted_p90_s",
};

bool is_allowed(const std::string& name) {
    for (const char* f : ALLOWED_FIELDS) {
        if (name == f) {
            return true;
        }
    }
    return false;
}

bool parse_seconds(const std::string& max_wait, double& out) {
    // Trim + lowercase.
    std::string s;
    s.reserve(max_wait.size());
    for (char c : max_wait) {
        s.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    }
    std::size_t b = s.find_first_not_of(" \t\r\n");
    std::size_t e = s.find_last_not_of(" \t\r\n");
    if (b == std::string::npos) {
        return false;
    }
    s = s.substr(b, e - b + 1);
    if (s.empty()) {
        return false;
    }

    double mult = 1.0;
    std::string number = s;
    switch (s.back()) {
        case 's': mult = 1.0;     number = s.substr(0, s.size() - 1); break;
        case 'm': mult = 60.0;    number = s.substr(0, s.size() - 1); break;
        case 'h': mult = 3600.0;  number = s.substr(0, s.size() - 1); break;
        case 'd': mult = 86400.0; number = s.substr(0, s.size() - 1); break;
        default:  mult = 1.0;     number = s;                          break;
    }
    if (number.empty()) {
        return false;
    }
    try {
        std::size_t used = 0;
        double n = std::stod(number, &used);
        if (used != number.size()) {
            return false;  // trailing junk -> unparseable
        }
        out = n * mult;
        return true;
    } catch (...) {
        return false;
    }
}

json::Pairs strip(json::Pairs body) {
    json::Pairs out;
    out.reserve(body.size());
    for (auto& kv : body) {
        if (is_allowed(kv.first)) {
            out.emplace_back(std::move(kv.first), std::move(kv.second));
        }
    }
    return out;
}

std::string iso(double ts) {
    // Fixed format YYYY-MM-DDTHH:MM:SSZ. We use gmtime_r to get UTC without a
    // date lib; it handles leap years correctly.
    std::time_t secs = static_cast<std::time_t>(ts);
    std::tm tmv;
#if defined(_WIN32)
    gmtime_s(&tmv, &secs);
#else
    gmtime_r(&secs, &tmv);
#endif
    char buf[64];
    std::snprintf(buf, sizeof(buf), "%04d-%02d-%02dT%02d:%02d:%02dZ",
                  tmv.tm_year + 1900, tmv.tm_mon + 1, tmv.tm_mday,
                  tmv.tm_hour, tmv.tm_min, tmv.tm_sec);
    return std::string(buf);
}

// -------------------------------------------------------------- idempotency (#30)
//
// The key must be a pure function of the WHOLE record, not just a few of its
// fields. started_at is second-resolution, so two DISTINCT measurements of the
// same provider+model within one second would otherwise share a start key - and
// the server refuses a reused key that carries a different body (409
// body_differs), silently dropping the second measurement. A busy pipeline
// finishing several same-model calls in a second is exactly the case that
// matters, so the start key folds in a content hash of the full (stripped)
// start body. Identical bodies still hash the same, so a genuine retry or a
// die-and-reflush replay reconstructs the same key and dedups; different bodies
// get different keys and both land.

namespace {
// Read a string field from a record, or "" if it is missing / not a string.
std::string idem_field(const json::Pairs& body, const std::string& key) {
    for (const auto& kv : body) {
        if (kv.first == key && kv.second.as_str() != nullptr) {
            return *kv.second.as_str();
        }
    }
    return std::string();
}

// A short, stable content hash of a record. FNV-1a over the record's canonical
// JSON, which the client writes in a fixed field order - so the same record
// hashes to the same 16-hex-digit value every time, on every run, and a replay
// reconstructs it exactly. No crypto lib (the client carries zero external
// dependencies by rule); FNV-1a is more than enough to keep two distinct
// same-second bodies apart. Printable ASCII, no control chars, well within the
// server's 255-char key limit.
std::string content_hash(const json::Pairs& body) {
    // Copy the pairs into a Value object so json::write gives us the exact bytes
    // the client would send, in the exact field order.
    std::string canonical = json::write(json::Value::object(body));
    std::uint64_t h = 1469598103934665603ULL;  // FNV offset basis
    for (unsigned char c : canonical) {
        h ^= c;
        h *= 1099511628211ULL;  // FNV prime
    }
    char buf[17];
    std::snprintf(buf, sizeof(buf), "%016llx", static_cast<unsigned long long>(h));
    return std::string(buf);
}
}  // namespace

std::string idem_start(const json::Pairs& body) {
    // Readable provider/model prefix for logs, then a content hash so two
    // distinct measurements in the same second do not collide.
    return "bw-start-" + idem_field(body, "provider") + "-" +
           idem_field(body, "model") + "-" + content_hash(body);
}

std::string idem_complete(const std::vector<json::Pairs>& group) {
    if (group.empty()) {
        return std::string();
    }
    const json::Pairs& first = group.front();
    const json::Pairs& last = group.back();
    return "bw-complete-" + idem_field(first, "provider") + "-" +
           idem_field(first, "started_at") + "-" +
           std::to_string(group.size()) + "-" + idem_field(last, "ended_at");
}

double now_s() {
    // Wall-clock time (not monotonic): the timestamps must be wall-clock, and
    // the spool interval tolerates a jump fine. timespec_get gives us sub-second
    // resolution without an extra lib.
    std::timespec ts;
    if (std::timespec_get(&ts, TIME_UTC) != 0) {
        return static_cast<double>(ts.tv_sec) +
               static_cast<double>(ts.tv_nsec) / 1e9;
    }
    return static_cast<double>(std::time(nullptr));
}

// Read an environment variable; set-but-empty is distinguished from not-set via
// `present`.
static std::string get_env(const char* name, bool& present) {
    const char* v = std::getenv(name);
    if (v == nullptr) {
        present = false;
        return std::string();
    }
    present = true;
    return std::string(v);
}

std::string default_url() {
    bool present = false;
    std::string v = get_env("BATCHWATCH_URL", present);
    if (present && !v.empty()) {
        return v;
    }
    return "https://batchwatch.dev";
}

double default_timeout() {
    bool present = false;
    std::string v = get_env("BATCHWATCH_TIMEOUT", present);
    if (present && !v.empty()) {
        try {
            return std::stod(v);
        } catch (...) {
            return 2.0;
        }
    }
    return 2.0;
}

std::string default_spool(bool& has_value) {
    bool present = false;
    std::string v = get_env("BATCHWATCH_SPOOL", present);
    if (present) {
        if (v.empty()) {
            has_value = false;  // empty string turns the spool off
            return std::string();
        }
        has_value = true;
        return v;
    }
    // Not set -> a file in the temp directory.
    const char* tmp = std::getenv("TMPDIR");
    std::string dir = (tmp && *tmp) ? std::string(tmp) : std::string("/tmp");
    if (!dir.empty() && dir.back() == '/') {
        dir.pop_back();
    }
    has_value = true;
    return dir + "/batchwatch-spool.jsonl";
}

}  // namespace fields
}  // namespace batchwatch
