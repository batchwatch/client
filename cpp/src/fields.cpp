// Implementering af tilladelseslisten, `rens`, `iso` og env-defaults. Se
// fields.hpp for hvorfor det hele bor i eet modul.
#include "batchwatch/fields.hpp"

#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <string>

namespace batchwatch {
namespace fields {

const char* const VERSION = "0.1.0";

const char* const ALLOWED_FIELDS[12] = {
    "provider",   "model",         "mode",       "endpoint",
    "requests",   "input_tokens",  "output_tokens", "started_at",
    "ended_at",   "status",        "ttfb_ms",    "source",
};

bool is_allowed(const std::string& name) {
    for (const char* f : ALLOWED_FIELDS) {
        if (name == f) {
            return true;
        }
    }
    return false;
}

json::Pairs rens(json::Pairs krop) {
    json::Pairs out;
    out.reserve(krop.size());
    for (auto& kv : krop) {
        if (is_allowed(kv.first)) {
            out.emplace_back(std::move(kv.first), std::move(kv.second));
        }
    }
    return out;
}

std::string iso(double ts) {
    // Fast format YYYY-MM-DDTHH:MM:SSZ. Vi bruger gmtime_r for at faa UTC uden
    // en dato-lib; den haandterer skudaar korrekt.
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

double now_s() {
    // Vaegur-tid (ikke monoton): tidsstemplerne skal vaere wall-clock, og
    // spool-intervallet taaler et spring fint. timespec_get giver os
    // sub-sekund uden en ekstra lib.
    std::timespec ts;
    if (std::timespec_get(&ts, TIME_UTC) != 0) {
        return static_cast<double>(ts.tv_sec) +
               static_cast<double>(ts.tv_nsec) / 1e9;
    }
    return static_cast<double>(std::time(nullptr));
}

// Laes en miljoevariabel; sat-og-tom skelnes fra ikke-sat via `present`.
static std::string get_env(const char* name, bool& present) {
    const char* v = std::getenv(name);
    if (v == nullptr) {
        present = false;
        return std::string();
    }
    present = true;
    return std::string(v);
}

std::string standard_url() {
    bool present = false;
    std::string v = get_env("BATCHWATCH_URL", present);
    if (present && !v.empty()) {
        return v;
    }
    return "https://batchwatch.dev";
}

double standard_timeout() {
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

std::string standard_spool(bool& has_value) {
    bool present = false;
    std::string v = get_env("BATCHWATCH_SPOOL", present);
    if (present) {
        if (v.empty()) {
            has_value = false;  // tom streng slaar spoolen fra
            return std::string();
        }
        has_value = true;
        return v;
    }
    // Ikke sat -> en fil i temp-mappen.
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
