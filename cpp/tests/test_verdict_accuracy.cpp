// Udfaldsmaaling (#101): raadet vi gav haeftes paa den senere afslutning.
//
// Saa serveren senere kan vise "vores p90 holdt X% af tiden", skal klienten
// huske hvad den anbefalede - og haefte det paa afslutningen af det SAMME job.
// Korrelationen er en dokumenteret tilnaermelse: seneste-raad-pr-model.
//
// Ingen ny PII: kun modellen, tiderne vi allerede sender, og de tal vi selv fik
// tilbage fra serveren. Har vi intet raad, haefter vi ingenting - og slet ikke
// et opfundet nul.
#include <string>

#include "batchwatch/client.hpp"
#include "batchwatch/fields.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

std::shared_ptr<Batchwatch> up_client(const std::string& base) {
    return Batchwatch::create(
        Options().base_url(base).timeout(2.0).spool_disabled());
}

// should-i-batch-svar med rigtige percentiler at citere.
json::Value advice_svar() {
    return json::make_object({
        {"verdict", json::Value::str("run_batch")},
        {"p50_s", json::Value::real(1234.0)},
        {"p90_s", json::Value::real(5678.0)},
        {"p95_s", json::Value::real(9000.0)},
    });
}

// Sidste afslutnings-krop (PATCH mod /v1/calls/c_...).
Captured last_patch(FakeServer& s) {
    auto patch = s.calls_to("/v1/calls/c_", "PATCH");
    BW_ASSERT(!patch.empty(), "ingen afslutning fanget - testen beviser intet");
    return patch.back();
}

// Et heltal-agtigt tal (900.0 skrives som 900, laeses tilbage som Int).
std::int64_t heltal(const json::Value* v) {
    std::int64_t n = -1;
    BW_ASSERT(v != nullptr && v->as_i64(n), "feltet var ikke et tal");
    return n;
}

}  // namespace

BW_TEST(completion_carries_advice_after_should_batch) {
    FakeServer s;
    s.set_reply("/v1/should-i-batch", advice_svar());
    auto bw = up_client(s.url());

    BW_ASSERT(bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m")),
              "forventede at should_batch anbefalede batch");

    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    const Captured c = last_patch(s);
    BW_ASSERT(c.body.is_object(), "afslutningskroppen var ikke et objekt");
    const json::Value* av = c.body.get("acted_verdict");
    BW_ASSERT(av != nullptr && av->as_bool(), "acted_verdict skulle vaere true");
    BW_ASSERT(heltal(c.body.get("deadline_s")) == 900, "deadline_s skulle vaere 900");
    BW_ASSERT(heltal(c.body.get("quoted_p90_s")) == 5678, "quoted_p90_s forkert");
    BW_ASSERT(heltal(c.body.get("quoted_p50_s")) == 1234, "quoted_p50_s forkert");
}

BW_TEST(completion_without_prior_advice_carries_nothing) {
    FakeServer s;
    auto bw = up_client(s.url());

    // Intet should_batch for denne model foerst.
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    const Captured c = last_patch(s);
    for (const char* felt : {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
        BW_ASSERT(c.body.get(felt) == nullptr,
                  std::string("haeftede ") + felt + " uden noget raad");
    }
}

BW_TEST(advice_is_per_model) {
    FakeServer s;
    s.set_reply("/v1/should-i-batch", advice_svar());
    auto bw = up_client(s.url());

    bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m"));

    // Afslut en HELT anden model - den har intet raad.
    auto t = bw->track("claude-4-haiku", TrackOpts().input_tokens(100));
    t->done(DoneOpts().output_tokens(50));
    bw->flush();

    const Captured c = last_patch(s);
    BW_ASSERT(c.body.get("acted_verdict") == nullptr,
              "raadet laekkede paa tvaers af modeller");
}

BW_TEST(run_sync_gives_acted_verdict_false) {
    FakeServer s;
    s.set_reply("/v1/should-i-batch", json::make_object({
        {"verdict", json::Value::str("run_sync")},
        {"p50_s", json::Value::real(12.0)},
        {"p90_s", json::Value::real(34.0)},
    }));
    auto bw = up_client(s.url());

    BW_ASSERT(!bw->should_batch("gpt-5.6-sol", Advice().max_wait("5m")),
              "forventede at should_batch anbefalede sync");

    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();

    const Captured c = last_patch(s);
    const json::Value* av = c.body.get("acted_verdict");
    BW_ASSERT(av != nullptr && !av->as_bool(), "acted_verdict skulle vaere false");
    BW_ASSERT(heltal(c.body.get("deadline_s")) == 300, "deadline_s skulle vaere 300");
    BW_ASSERT(heltal(c.body.get("quoted_p90_s")) == 34, "quoted_p90_s forkert");
}

BW_TEST(missing_percentile_is_dropped_not_invented) {
    FakeServer s;
    s.set_reply("/v1/should-i-batch", json::make_object({
        {"verdict", json::Value::str("run_batch")},
        {"p50_s", json::Value::real(7.0)},
    }));
    auto bw = up_client(s.url());

    bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m"));
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    const Captured c = last_patch(s);
    const json::Value* av = c.body.get("acted_verdict");
    BW_ASSERT(av != nullptr && av->as_bool(), "acted_verdict skulle vaere true");
    BW_ASSERT(heltal(c.body.get("quoted_p50_s")) == 7, "quoted_p50_s forkert");
    BW_ASSERT(c.body.get("quoted_p90_s") == nullptr, "opfandt en manglende p90");
}

BW_TEST(sekunder_reads_units_else_false) {
    double v = 0.0;
    BW_ASSERT(fields::sekunder("15m", v) && v == 900.0, "15m -> 900");
    BW_ASSERT(fields::sekunder("1h", v) && v == 3600.0, "1h -> 3600");
    BW_ASSERT(fields::sekunder("30s", v) && v == 30.0, "30s -> 30");
    BW_ASSERT(fields::sekunder("2d", v) && v == 172800.0, "2d -> 172800");
    BW_ASSERT(fields::sekunder("45", v) && v == 45.0, "blankt tal = sekunder");
    BW_ASSERT(!fields::sekunder("", v), "tom -> false");
    BW_ASSERT(!fields::sekunder("vroevl", v), "uforstaaeligt -> false, ikke gaet");
}

BW_TEST(advice_fields_are_allowlisted) {
    for (const char* felt : {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
        BW_ASSERT(fields::is_allowed(felt),
                  std::string(felt) + " er ikke paa tilladelseslisten");
    }
}
