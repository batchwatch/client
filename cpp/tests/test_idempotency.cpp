// The idempotency key on submission (#30).
//
// WHAT IS TESTED: the dataset does not count the same job twice because a client
// dies and replays its spool.
//
// The server dedups on an Idempotency-Key. The guard works ONLY if the replay
// carries the SAME key as the first attempt. A fresh key per submission would
// give two different keys -> no dedup -> the bug is not fixed. So: (a) the key
// is SET on the write, and (b) it is the SAME when the record is sent again from
// the spool.
#include <fstream>
#include <string>
#include <vector>

#include "batchwatch/client.hpp"
#include "batchwatch/fields.hpp"
#include "batchwatch/json.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

// The Idempotency-Key from the last call to `prefix`, or "" if absent.
std::string key_of(FakeServer& s, const std::string& prefix) {
    auto calls = s.calls_to(prefix, "POST");
    if (calls.empty()) {
        return std::string();
    }
    const auto& h = calls.back().headers;
    auto it = h.find("idempotency-key");
    return it == h.end() ? std::string() : it->second;
}

bool starts_with(const std::string& s, const std::string& p) {
    return s.size() >= p.size() && s.compare(0, p.size(), p) == 0;
}

}  // namespace

BW_TEST(start_call_carries_idempotency_key) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    std::string key = key_of(s, "/v1/calls");
    BW_ASSERT(!key.empty(), "the start call sent no idempotency-key");
    BW_ASSERT(starts_with(key, "bw-start-"), "unexpected start key: " + key);
}

BW_TEST(complete_fallback_carries_key) {
    // No "id" in the /v1/calls reply -> the client falls back to complete.
    FakeServer s;
    s.set_reply("/v1/calls", Value::object(json::Pairs{}));
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    std::string key = key_of(s, "/v1/calls/complete");
    BW_ASSERT(!key.empty(), "the complete fallback sent no idempotency-key");
    BW_ASSERT(starts_with(key, "bw-complete-"), "unexpected complete key: " + key);
}

BW_TEST(replay_from_spool_carries_same_key) {
    // The core of #30. A record that sits in the spool and is sent twice must
    // carry the SAME key both times, otherwise the server does not dedup.
    std::string path = temp_spool("replay-same-key");
    auto down = Batchwatch::create(
        Options().base_url(closed_port()).token("tk_test").timeout(0.5).spool(path));
    auto t = down->track("gpt-5.6-sol", TrackOpts().input_tokens(100));
    t->done(DoneOpts().output_tokens(40));
    down->flush();
    std::vector<json::Pairs> records = lines(path);
    BW_ASSERT(records.size() == 1, "the measurement did not reach the spool");

    std::string want = fields::idem_complete(records);
    BW_ASSERT(starts_with(want, "bw-complete-"), "unexpected derived key");

    FakeServer s;
    auto up = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0).spool(path));
    std::size_t n = up->flush_spool();
    BW_ASSERT(n == 1, "expected 1 accepted");
    std::string key1 = key_of(s, "/v1/calls/complete");
    BW_ASSERT(key1 == want, "first replay used a different key than derived");

    // ANOTHER client replays the SAME record (the first reply was lost, so the
    // record is still there). The key must be the same.
    std::string path2 = temp_spool("replay-same-key-2");
    {
        std::ofstream f(path2);
        f << json::write(Value::object(records[0])) << "\n";
    }
    auto again = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0).spool(path2));
    std::size_t n2 = again->flush_spool();
    BW_ASSERT(n2 == 1, "expected 1 accepted on replay");
    std::string key2 = key_of(s, "/v1/calls/complete");
    BW_ASSERT(key2 == key1, "#30 not fixed: the replay used a different key");
}

BW_TEST(distinct_same_second_measurements_get_different_start_keys) {
    // Regression for the live 409 body_differs collision: started_at is
    // second-resolution, so two DISTINCT same-second measurements of the same
    // provider+model must NOT share a start key, or the server refuses the
    // second write and it is lost. Same key + different body is exactly what the
    // server rejects.
    auto rec = [](const char* provider, const char* model, const char* started_at,
                  std::int64_t input_tokens) {
        json::Pairs p;
        p.emplace_back("provider", Value::str(provider));
        p.emplace_back("model", Value::str(model));
        p.emplace_back("mode", Value::str("batch"));
        p.emplace_back("started_at", Value::str(started_at));
        p.emplace_back("input_tokens", Value::integer(input_tokens));
        return p;
    };

    json::Pairs a = rec("openai", "gpt-5.6-sol", "2026-08-25T10:00:00Z", 100);
    json::Pairs b = rec("openai", "gpt-5.6-sol", "2026-08-25T10:00:00Z", 999);
    std::string ka = fields::idem_start(a);
    std::string kb = fields::idem_start(b);

    BW_ASSERT(starts_with(ka, "bw-start-") && starts_with(kb, "bw-start-"),
              "keys lost the readable prefix");
    BW_ASSERT(ka != kb,
              "two distinct same-second measurements shared a start key (" + ka +
                  ") - the server would 409 the second and drop it");

    // An identical body still hashes to the same key (retry / replay dedup).
    json::Pairs a2 = rec("openai", "gpt-5.6-sol", "2026-08-25T10:00:00Z", 100);
    BW_ASSERT(fields::idem_start(a2) == ka,
              "an identical body produced a different key - dedup would break");
}

BW_TEST(key_is_deterministic_and_server_safe) {
    json::Pairs rec;
    rec.emplace_back("provider", Value::str("openai"));
    rec.emplace_back("model", Value::str("gpt-5.6-sol"));
    rec.emplace_back("mode", Value::str("batch"));
    rec.emplace_back("started_at", Value::str("2026-08-25T10:00:00Z"));
    rec.emplace_back("ended_at", Value::str("2026-08-25T10:04:00Z"));
    rec.emplace_back("status", Value::str("completed"));

    BW_ASSERT(fields::idem_start(rec) == fields::idem_start(rec),
              "the start key is not deterministic");
    std::vector<json::Pairs> group{rec};
    BW_ASSERT(fields::idem_complete(group) == fields::idem_complete(group),
              "the complete key is not deterministic");

    for (const std::string& k :
         {fields::idem_start(rec), fields::idem_complete(group)}) {
        BW_ASSERT(!k.empty() && k.size() <= 255, "key length out of bounds");
        for (unsigned char c : k) {
            BW_ASSERT(c >= 0x20 && c != 0x7f, "the key has a control character");
        }
    }
}
