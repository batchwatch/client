// Outcome measurement (#101): the advice we gave is attached to the later
// completion.
//
// So the server can later show "our p90 held X% of the time", the client must
// remember what it recommended - and attach it to the completion of the SAME
// job. The correlation is a documented approximation: latest-advice-per-model.
//
// No new PII: only the model, the times we already send, and the numbers we got
// back from the server ourselves. If we have no advice, we attach nothing - and
// certainly not an invented zero.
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

// A should-i-batch reply with real percentiles to quote.
json::Value advice_reply() {
    return json::make_object({
        {"verdict", json::Value::str("run_batch")},
        {"p50_s", json::Value::real(1234.0)},
        {"p90_s", json::Value::real(5678.0)},
        {"p95_s", json::Value::real(9000.0)},
    });
}

// The last completion body (PATCH against /v1/calls/c_...).
Captured last_patch(FakeServer& s) {
    auto patch = s.calls_to("/v1/calls/c_", "PATCH");
    BW_ASSERT(!patch.empty(), "no completion captured - the test proves nothing");
    return patch.back();
}

// An integer-like number (900.0 is written as 900, read back as an Int).
std::int64_t as_int(const json::Value* v) {
    std::int64_t n = -1;
    BW_ASSERT(v != nullptr && v->as_i64(n), "the field was not a number");
    return n;
}

}  // namespace

BW_TEST(completion_carries_advice_after_should_batch) {
    FakeServer s;
    s.set_reply("/v1/should-i-batch", advice_reply());
    auto bw = up_client(s.url());

    BW_ASSERT(bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m")),
              "expected should_batch to recommend batch");

    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    const Captured c = last_patch(s);
    BW_ASSERT(c.body.is_object(), "the completion body was not an object");
    const json::Value* av = c.body.get("acted_verdict");
    BW_ASSERT(av != nullptr && av->as_bool(), "acted_verdict should be true");
    BW_ASSERT(as_int(c.body.get("deadline_s")) == 900, "deadline_s should be 900");
    BW_ASSERT(as_int(c.body.get("quoted_p90_s")) == 5678, "quoted_p90_s wrong");
    BW_ASSERT(as_int(c.body.get("quoted_p50_s")) == 1234, "quoted_p50_s wrong");
}

BW_TEST(completion_without_prior_advice_carries_nothing) {
    FakeServer s;
    auto bw = up_client(s.url());

    // No should_batch for this model first.
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    const Captured c = last_patch(s);
    for (const char* field_name : {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
        BW_ASSERT(c.body.get(field_name) == nullptr,
                  std::string("attached ") + field_name + " without any advice");
    }
}

BW_TEST(advice_is_per_model) {
    FakeServer s;
    s.set_reply("/v1/should-i-batch", advice_reply());
    auto bw = up_client(s.url());

    bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m"));

    // Close a COMPLETELY different model - it has no advice.
    auto t = bw->track("claude-4-haiku", TrackOpts().input_tokens(100));
    t->done(DoneOpts().output_tokens(50));
    bw->flush();

    const Captured c = last_patch(s);
    BW_ASSERT(c.body.get("acted_verdict") == nullptr,
              "the advice leaked across models");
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
              "expected should_batch to recommend sync");

    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();

    const Captured c = last_patch(s);
    const json::Value* av = c.body.get("acted_verdict");
    BW_ASSERT(av != nullptr && !av->as_bool(), "acted_verdict should be false");
    BW_ASSERT(as_int(c.body.get("deadline_s")) == 300, "deadline_s should be 300");
    BW_ASSERT(as_int(c.body.get("quoted_p90_s")) == 34, "quoted_p90_s wrong");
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
    BW_ASSERT(av != nullptr && av->as_bool(), "acted_verdict should be true");
    BW_ASSERT(as_int(c.body.get("quoted_p50_s")) == 7, "quoted_p50_s wrong");
    BW_ASSERT(c.body.get("quoted_p90_s") == nullptr, "invented a missing p90");
}

BW_TEST(parse_seconds_reads_units_else_false) {
    double v = 0.0;
    BW_ASSERT(fields::parse_seconds("15m", v) && v == 900.0, "15m -> 900");
    BW_ASSERT(fields::parse_seconds("1h", v) && v == 3600.0, "1h -> 3600");
    BW_ASSERT(fields::parse_seconds("30s", v) && v == 30.0, "30s -> 30");
    BW_ASSERT(fields::parse_seconds("2d", v) && v == 172800.0, "2d -> 172800");
    BW_ASSERT(fields::parse_seconds("45", v) && v == 45.0, "a bare number = seconds");
    BW_ASSERT(!fields::parse_seconds("", v), "empty -> false");
    BW_ASSERT(!fields::parse_seconds("gibberish", v), "unparseable -> false, not a guess");
}

BW_TEST(advice_fields_are_allowlisted) {
    for (const char* field_name : {"acted_verdict", "deadline_s", "quoted_p50_s", "quoted_p90_s"}) {
        BW_ASSERT(fields::is_allowed(field_name),
                  std::string(field_name) + " is not on the allowlist");
    }
}
