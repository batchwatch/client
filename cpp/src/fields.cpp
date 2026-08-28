// Implementering af tilladelseslisten, `rens`, `iso` og env-defaults. Se
// fields.hpp for hvorfor det hele bor i eet modul.
#include "batchwatch/fields.hpp"

#include <cctype>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <string>

namespace batchwatch {
namespace fields {

const char* const VERSION = "0.1.0";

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

bool sekunder(const std::string& max_wait, double& out) {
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
    std::string tal = s;
    switch (s.back()) {
        case 's': mult = 1.0;     tal = s.substr(0, s.size() - 1); break;
        case 'm': mult = 60.0;    tal = s.substr(0, s.size() - 1); break;
        case 'h': mult = 3600.0;  tal = s.substr(0, s.size() - 1); break;
        case 'd': mult = 86400.0; tal = s.substr(0, s.size() - 1); break;
        default:  mult = 1.0;     tal = s;                          break;
    }
    if (tal.empty()) {
        return false;
    }
    try {
        std::size_t brugt = 0;
        double n = std::stod(tal, &brugt);
        if (brugt != tal.size()) {
            return false;  // efterfoelgende skrald -> uforstaaeligt
        }
        out = n * mult;
        return true;
    } catch (...) {
        return false;
    }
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
