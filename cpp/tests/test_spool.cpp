// Spoolen: maalinger gaar ikke tabt fordi netvaerket var nede.
//
// Det er praecis naar netvaerket driller at en maaling er interessant, saa det
// er praecis der en klient uden en spool taber det den ellers ville have vidst.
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
    BW_ASSERT(recs.size() == 1, "forventede 1 spoolet post");
    const auto& p = recs[0];
    // Hele maalingen skal vaere der - ellers kan /v1/calls/complete ikke tage
    // imod den senere.
    BW_ASSERT(str_eq(field(p, "model"), "gpt-5.6-sol"), "model forkert");
    BW_ASSERT(str_eq(field(p, "provider"), "openai"), "provider forkert");
    BW_ASSERT(str_eq(field(p, "mode"), "batch"), "mode forkert");
    BW_ASSERT(int_eq(field(p, "input_tokens"), 9720), "input_tokens forkert");
    BW_ASSERT(int_eq(field(p, "output_tokens"), 4519), "output_tokens forkert");
    BW_ASSERT(str_eq(field(p, "status"), "completed"), "status forkert");
    const json::Value* started = field(p, "started_at");
    BW_ASSERT(started && started->as_str() && !started->as_str()->empty() &&
                  started->as_str()->back() == 'Z',
              "started_at skal vaere en Z-termineret ISO-streng");
    const json::Value* ended = field(p, "ended_at");
    BW_ASSERT(ended && ended->as_str() && !ended->as_str()->empty() &&
                  ended->as_str()->back() == 'Z',
              "ended_at skal vaere en Z-termineret ISO-streng");
}

BW_TEST(spooled_is_sent_later) {
    std::string path = temp_spool("sent-later");
    auto down = spooling_client(closed_port(), path);
    for (int i = 0; i < 3; ++i) {
        auto t = down->track("gpt-5.6-sol", TrackOpts().input_tokens(100));
        t->done(DoneOpts().output_tokens(40));
    }
    down->flush();
    BW_ASSERT(lines(path).size() == 3, "forventede 3 poster spoolet");

    FakeServer s;
    auto up = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0).spool(path));
    BW_ASSERT(up->flush_spool() == 3, "flush_spool skulle rapportere 3 accepteret");

    auto complete = s.calls_to("/v1/calls/complete", "POST");
    BW_ASSERT(complete.size() == 1, "forventede praecis een bulk-POST");
    BW_ASSERT(complete[0].body_present && complete[0].body.is_array() &&
                  complete[0].body.items().size() == 3,
              "bulk-POST-kroppen skulle vaere et 3-element array");
    auto it = complete[0].headers.find("authorization");
    BW_ASSERT(it != complete[0].headers.end() && it->second == "Bearer tk_test",
              "bulk-POST skulle baere token'en");
    BW_ASSERT(!path_exists(path),
              "spoolfilen skal vaere vaek efter en fuld toemning");
    BW_ASSERT(!path_exists(path + ".pending"),
              "pending-filen skal vaere vaek efter en fuld toemning");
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
    BW_ASSERT(bw->flush_spool() == 0, "en fejlet toemning skal accepte 0");

    std::string pending = path + ".pending";
    BW_ASSERT(lines(pending).size() == 2, "de to poster skal holdes i .pending");
    // ... og det naeste forsoeg tager dem med igen.
    Spool sp2(path);
    BW_ASSERT(sp2.size() == 2, "size() skal stadig se 2");
}

BW_TEST(without_token_there_is_no_spool) {
    // /v1/calls/complete kraever en noegle. En fil vi aldrig kan sende er ikke
    // datasikkerhed, det er en disklaek - saa vi lader vaere.
    std::string path = temp_spool("no-token");
    auto bw = Batchwatch::create(
        Options().base_url(closed_port()).timeout(0.5).spool(path));
    BW_ASSERT(!bw->spool_active(), "ingen token betyder ingen spool");
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();
    BW_ASSERT(!path_exists(path),
              "ingen spoolfil skulle vaere skrevet uden en token");
}

BW_TEST(spool_can_be_turned_off) {
    auto bw = Batchwatch::create(Options()
                                     .base_url(closed_port())
                                     .token("tk_test")
                                     .timeout(0.5)
                                     .spool_disabled());
    BW_ASSERT(!bw->spool_active(),
              "spool_disabled skal lade spoolen vaere inaktiv");
    BW_ASSERT(bw->flush_spool() == 0, "flush_spool uden spool skal vaere 0");
}

BW_TEST(spool_has_a_cap) {
    // En uges outage maa ikke fylde brugerens disk.
    std::string path = temp_spool("cap");
    Spool sp(path, 100);
    BW_ASSERT(sp.append(rec({{"model", json::Value::str(std::string(150, 'm'))}})),
              "foerste (store) append skal stadig lande - loftet tjekkes foer");
    BW_ASSERT(!sp.append(rec({{"model", json::Value::str("een mere")}})),
              "append forbi loftet skal afvises");
    BW_ASSERT(lines(path).size() == 1, "kun den foerste post skal ligge paa disken");
}

BW_TEST(half_line_after_crash_does_not_cost_the_rest) {
    std::string path = temp_spool("half-line");
    Spool sp(path);
    sp.append(rec({{"model", json::Value::str("a")}}));

    // Simuler et nedbrud midt i en skrivning: haeft en halv linje paa i haanden.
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
    // Den halve linje "b" springes over; "a" og "c" overlever.
    BW_ASSERT(models.size() == 2 && models[0] == "a" && models[1] == "c",
              "forventede [a c] efter et nedbrud midt i en skrivning");
}

BW_TEST(concurrent_finishes_do_not_lose_measurements) {
    // Samme regression som Python-klienten havde: "find enden af filen, skriv"
    // er ikke atomart. Her er skrivningen guardet af en mutex og en enkelt
    // write, men testen skal fange det hvis nogen senere braekker det.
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
              "forventede at alle 40 samtidige appends overlevede");
    std::vector<std::int64_t> got;
    for (const auto& r : recs) {
        const json::Value* v = field(r, "input_tokens");
        std::int64_t n = 0;
        if (v && v->as_i64(n)) got.push_back(n);
    }
    std::sort(got.begin(), got.end());
    for (std::size_t i = 0; i < got.size(); ++i) {
        BW_ASSERT(got[i] == static_cast<std::int64_t>(i),
                  "en maaling gik tabt eller blev dubleret");
    }
}

BW_TEST(drains_itself_when_network_returns) {
    // Brugeren der aldrig kalder flush_spool skal ogsaa faa sine data ud. Vi
    // proever lige efter et vellykket kald - for saa VED vi at netvaerket er
    // oppe.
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

    // Selv-toemningen koerer inde i start-kaldets baggrundstraad, som selv
    // fyrer mere baggrundsarbejde; flush venter paa dem der var registreret paa
    // flush-tidspunktet, saa vi poller efter den observerbare bivirkning.
    BW_ASSERT(s.wait_for(
                  [&]() {
                      return !s.calls_to("/v1/calls/complete", "POST").empty();
                  },
                  3000),
              "spoolen toemte ikke sig selv efter et vellykket kald");
    BW_ASSERT(s.wait_for([&]() { return !path_exists(path); }, 3000),
              "spoolfilen skulle vaere vaek efter en selv-toemning");
}
