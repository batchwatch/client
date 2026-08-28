// The spool: measurements are not lost because the network was down.
//
// It is exactly when the network misbehaves that a measurement is interesting,
// so that is exactly where a client without a spool loses what it would
// otherwise have known.
#include <algorithm>
#include <fstream>
#include <thread>
#include <vector>

#include "batchwatch/client.hpp"
#include "batchwatch/spool.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

std::shared_ptr<Batchwatch> spooling_client(const std::string& base,
                                            const std::string& path) {
    return Batchwatch::create(
        Options().base_url(base).token("tk_test").timeout(0.5).spool(path));
}

Record rec(std::vector<std::pair<const char*, json::Value>> pairs) {
    Record out;
    for (auto& kv : pairs) {
        out.emplace_back(std::string(kv.first), std::move(kv.second));
    }
    return out;
}

bool str_eq(const json::Value* v, const std::string& want) {
    return v && v->as_str() && *v->as_str() == want;
}

bool int_eq(const json::Value* v, std::int64_t want) {
    std::int64_t n = 0;
    return v && v->as_i64(n) && n == want;
}

}  // namespace

BW_TEST(measurement_lands_on_disk_when_server_is_down) {
    std::string path = temp_spool("lands-on-disk");
    auto bw = spooling_client(closed_port(), path);
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    auto recs = lines(path);
    BW_ASSERT(recs.size() == 1, "expected 1 spooled record");
    const auto& p = recs[0];
    // The whole measurement must be there - otherwise /v1/calls/complete cannot
    // accept it later.
    BW_ASSERT(str_eq(field(p, "model"), "gpt-5.6-sol"), "model wrong");
    BW_ASSERT(str_eq(field(p, "provider"), "openai"), "provider wrong");
    BW_ASSERT(str_eq(field(p, "mode"), "batch"), "mode wrong");
    BW_ASSERT(int_eq(field(p, "input_tokens"), 9720), "input_tokens wrong");
    BW_ASSERT(int_eq(field(p, "output_tokens"), 4519), "output_tokens wrong");
    BW_ASSERT(str_eq(field(p, "status"), "completed"), "status wrong");
    const json::Value* started = field(p, "started_at");
    BW_ASSERT(started && started->as_str() && !started->as_str()->empty() &&
                  started->as_str()->back() == 'Z',
              "started_at must be a Z-terminated ISO string");
    const json::Value* ended = field(p, "ended_at");
    BW_ASSERT(ended && ended->as_str() && !ended->as_str()->empty() &&
                  ended->as_str()->back() == 'Z',
              "ended_at must be a Z-terminated ISO string");
}

BW_TEST(spooled_is_sent_later) {
    std::string path = temp_spool("sent-later");
    auto down = spooling_client(closed_port(), path);
    for (int i = 0; i < 3; ++i) {
        auto t = down->track("gpt-5.6-sol", TrackOpts().input_tokens(100));
        t->done(DoneOpts().output_tokens(40));
    }
    down->flush();
    BW_ASSERT(lines(path).size() == 3, "expected 3 records spooled");

    FakeServer s;
    auto up = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0).spool(path));
    BW_ASSERT(up->flush_spool() == 3, "flush_spool should report 3 accepted");

    auto complete = s.calls_to("/v1/calls/complete", "POST");
    BW_ASSERT(complete.size() == 1, "expected exactly one bulk POST");
    BW_ASSERT(complete[0].body_present && complete[0].body.is_array() &&
                  complete[0].body.items().size() == 3,
              "the bulk POST body should be a 3-element array");
    auto it = complete[0].headers.find("authorization");
    BW_ASSERT(it != complete[0].headers.end() && it->second == "Bearer tk_test",
              "the bulk POST should carry the token");
    BW_ASSERT(!path_exists(path),
              "the spool file must be gone after a full drain");
    BW_ASSERT(!path_exists(path + ".pending"),
              "the pending file must be gone after a full drain");
}

BW_TEST(failed_send_loses_nothing) {
    std::string path = temp_spool("failed-send");
    {
        Spool sp(path);
        sp.append(rec({{"model", json::Value::str("m")},
                       {"input_tokens", json::Value::integer(1)}}));
        sp.append(rec({{"model", json::Value::str("m")},
                       {"input_tokens", json::Value::integer(2)}}));
    }

    auto bw = spooling_client(closed_port(), path);
    BW_ASSERT(bw->flush_spool() == 0, "a failed drain must accept 0");

    std::string pending = path + ".pending";
    BW_ASSERT(lines(pending).size() == 2, "the two records must be held in .pending");
    // ... and the next attempt takes them along again.
    Spool sp2(path);
    BW_ASSERT(sp2.size() == 2, "size() must still see 2");
}

BW_TEST(without_token_there_is_no_spool) {
    // /v1/calls/complete requires a key. A file we can never send is not data
    // safety, it is a disk leak - so we do not write it.
    std::string path = temp_spool("no-token");
    auto bw = Batchwatch::create(
        Options().base_url(closed_port()).timeout(0.5).spool(path));
    BW_ASSERT(!bw->spool_active(), "no token means no spool");
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();
    BW_ASSERT(!path_exists(path),
              "no spool file should have been written without a token");
}

BW_TEST(spool_can_be_turned_off) {
    auto bw = Batchwatch::create(Options()
                                     .base_url(closed_port())
                                     .token("tk_test")
                                     .timeout(0.5)
                                     .spool_disabled());
    BW_ASSERT(!bw->spool_active(),
              "spool_disabled must leave the spool inactive");
    BW_ASSERT(bw->flush_spool() == 0, "flush_spool without a spool must be 0");
}

BW_TEST(spool_has_a_cap) {
    // A week-long outage must not fill the user's disk.
    std::string path = temp_spool("cap");
    Spool sp(path, 100);
    BW_ASSERT(sp.append(rec({{"model", json::Value::str(std::string(150, 'm'))}})),
              "the first (large) append must still land - the cap is checked first");
    BW_ASSERT(!sp.append(rec({{"model", json::Value::str("one more")}})),
              "an append past the cap must be rejected");
    BW_ASSERT(lines(path).size() == 1, "only the first record must be on disk");
}

BW_TEST(half_line_after_crash_does_not_cost_the_rest) {
    std::string path = temp_spool("half-line");
    Spool sp(path);
    sp.append(rec({{"model", json::Value::str("a")}}));

    // Simulate a crash mid-write: append a half line by hand.
    {
        std::ofstream f(path, std::ios::binary | std::ios::app);
        f << R"({"model": "b", "inp)";
    }

    sp.append(rec({{"model", json::Value::str("c")}}));
    auto recs = sp.take();
    std::vector<std::string> models;
    for (const auto& r : recs) {
        const json::Value* m = field(r, "model");
        if (m && m->as_str()) models.push_back(*m->as_str());
    }
    // The half line "b" is skipped; "a" and "c" survive.
    BW_ASSERT(models.size() == 2 && models[0] == "a" && models[1] == "c",
              "expected [a c] after a crash mid-write");
}

BW_TEST(concurrent_finishes_do_not_lose_measurements) {
    // The same regression the Python client had: "find the end of the file,
    // write" is not atomic. Here the write is guarded by a mutex and a single
    // write, but the test must catch it if someone later breaks it.
    std::string path = temp_spool("concurrent");
    auto sp = std::make_shared<Spool>(path);
    std::vector<std::thread> handles;
    for (int i = 0; i < 40; ++i) {
        handles.emplace_back([sp, i]() {
            sp->append(rec({{"model", json::Value::str("gpt-5.6-sol")},
                            {"input_tokens", json::Value::integer(i)}}));
        });
    }
    for (auto& h : handles) h.join();

    auto recs = lines(path);
    BW_ASSERT(recs.size() == 40,
              "expected all 40 concurrent appends to survive");
    std::vector<std::int64_t> got;
    for (const auto& r : recs) {
        const json::Value* v = field(r, "input_tokens");
        std::int64_t n = 0;
        if (v && v->as_i64(n)) got.push_back(n);
    }
    std::sort(got.begin(), got.end());
    for (std::size_t i = 0; i < got.size(); ++i) {
        BW_ASSERT(got[i] == static_cast<std::int64_t>(i),
                  "a measurement was lost or duplicated");
    }
}

BW_TEST(drains_itself_when_network_returns) {
    // The user who never calls flush_spool must also get their data out. We try
    // right after a successful call - because then we KNOW the network is up.
    std::string path = temp_spool("self-drain");
    {
        Spool sp(path);
        sp.append(rec({
            {"provider", json::Value::str("openai")},
            {"model", json::Value::str("gpt-5.6-sol")},
            {"mode", json::Value::str("batch")},
            {"input_tokens", json::Value::integer(100)},
            {"output_tokens", json::Value::null()},
            {"status", json::Value::str("completed")},
            {"started_at", json::Value::str("2026-08-25T10:00:00Z")},
            {"ended_at", json::Value::str("2026-08-25T10:04:00Z")},
        }));
    }

    FakeServer s;
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0).spool(path));
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();

    // The self-drain runs inside the start call's background thread, which
    // itself fires more background work; flush waits for the ones registered at
    // flush time, so we poll for the observable side effect.
    BW_ASSERT(s.wait_for(
                  [&]() {
                      return !s.calls_to("/v1/calls/complete", "POST").empty();
                  },
                  3000),
              "the spool did not drain itself after a successful call");
    BW_ASSERT(s.wait_for([&]() { return !path_exists(path); }, 3000),
              "the spool file should be gone after a self-drain");
}
