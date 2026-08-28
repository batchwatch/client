// The client sends timestamps and token counts. Never a prompt, never a
// completion.
//
// And: `output_tokens` defaults to `null`, NEVER 0. Zero is a measurement,
// absence is not, and the server prices them differently on purpose - output
// costs five to six times as much as input, so a default of zero gives a
// systematically too-low saving without anyone being able to see it.
#include <string>

#include "batchwatch/client.hpp"
#include "batchwatch/fields.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

const char* const SECRET_PROMPT =
    "SECRET-PROMPT-customer-record-ssn-0101781234";
const char* const SECRET_COMPLETION =
    "SECRET-COMPLETION-the-diagnosis-is-confidential";

std::shared_ptr<Batchwatch> up_client(const std::string& base) {
    return Batchwatch::create(
        Options().base_url(base).timeout(2.0).spool_disabled());
}

bool contains(const std::string& hay, const std::string& needle) {
    return hay.find(needle) != std::string::npos;
}

// Number of '-'-separated parts in a string (to get a number out of a secret
// without sending the string itself).
std::uint64_t dash_parts(const std::string& s) {
    std::uint64_t n = 1;
    for (char c : s)
        if (c == '-') ++n;
    return n;
}

}  // namespace

BW_TEST(no_prompt_or_completion_leaves_the_machine) {
    FakeServer s;
    auto bw = up_client(s.url());

    // The user's data, in the user's own code. It must never reach us.
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    std::uint64_t output = dash_parts(SECRET_COMPLETION);
    t->done(DoneOpts().output_tokens(output));
    bw->flush();

    std::string all = s.everything_we_received();
    BW_ASSERT(!contains(all, SECRET_PROMPT), "the prompt leaked to the server");
    BW_ASSERT(!contains(all, SECRET_COMPLETION), "the completion leaked to the server");

    // Positive control: the recorder WORKS. Without it the test above would also
    // pass if the client had sent nothing at all.
    BW_ASSERT(contains(all, "gpt-5.6-sol"),
              "positive control failed: the model name never reached the server");
    BW_ASSERT(contains(all, "9720"),
              "positive control failed: the input token count never reached the server");
}

BW_TEST(body_contains_only_allowlisted_fields) {
    FakeServer s;
    auto bw = up_client(s.url());

    auto t = bw->track("gpt-5.6-sol", TrackOpts()
                                          .input_tokens(9720)
                                          .endpoint("/v1/chat/completions"));
    t->done(DoneOpts().output_tokens(4519));
    bw->flush();

    auto calls = s.calls_to("/v1/calls", "");
    BW_ASSERT(!calls.empty(), "the client sent nothing - the test proves nothing");
    for (const Captured& c : calls) {
        if (c.body_present && c.body.is_object()) {
            for (const auto& kv : c.body.pairs()) {
                BW_ASSERT(fields::is_allowed(kv.first),
                          "a field outside the allowlist was sent: " +
                              kv.first + " -> " + c.path);
            }
        }
    }
}

BW_TEST(strip_drops_everything_outside_the_list) {
    // The unit test on the barrier itself.
    json::Pairs input;
    input.emplace_back("model", json::Value::str("m"));
    input.emplace_back("prompt", json::Value::str(SECRET_PROMPT));
    json::Array arr;
    arr.push_back(json::make_object({{"content", json::Value::str(SECRET_COMPLETION)}}));
    input.emplace_back("messages", json::Value::array(std::move(arr)));
    input.emplace_back("input_tokens", json::Value::integer(5));

    json::Pairs got = fields::strip(std::move(input));
    BW_ASSERT(got.size() == 2, "strip let something through (wrong count)");
    BW_ASSERT(got[0].first == "model" && got[1].first == "input_tokens",
              "strip changed the order or let a field through");
    BW_ASSERT(*got[0].second.as_str() == "m", "the model value did not survive");
    std::int64_t n = 0;
    BW_ASSERT(got[1].second.as_i64(n) && n == 5, "input_tokens did not survive");
}

BW_TEST(output_tokens_is_null_not_zero_when_unknown) {
    FakeServer s;
    auto bw = up_client(s.url());

    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts());  // we do not know them
    bw->flush();

    auto patch = s.calls_to("/v1/calls/c_", "PATCH");
    BW_ASSERT(!patch.empty(), "no PATCH - nothing to prove");
    const Captured& last = patch.back();
    BW_ASSERT(last.body_present && last.body.is_object(),
              "the PATCH body was not an object");
    const json::Value* v = last.body.get("output_tokens");
    // The field must be present AND explicitly null - neither omitted nor 0.
    BW_ASSERT(v != nullptr,
              "output_tokens was omitted entirely; the server cannot tell "
              "absence from a missing field");
    BW_ASSERT(v->is_null(), "output_tokens must be null when it is unknown");
}

BW_TEST(output_tokens_zero_is_sent_as_zero) {
    // Zero is a valid measured number. We must not turn it into absence.
    FakeServer s;
    auto bw = up_client(s.url());

    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts().output_tokens(0));
    bw->flush();

    auto patch = s.calls_to("/v1/calls/c_", "PATCH");
    BW_ASSERT(!patch.empty(), "no PATCH");
    const json::Value* v = patch.back().body.get("output_tokens");
    BW_ASSERT(v != nullptr, "output_tokens missing in PATCH");
    std::int64_t n = -1;
    BW_ASSERT(v->as_i64(n) && n == 0,
              "an explicit output_tokens=0 must be sent as 0");
}

BW_TEST(advice_omits_output_tokens_when_not_given) {
    FakeServer s;
    s.set_reply("/v1/should-i-batch",
                json::make_object({{"verdict", json::Value::str("run_batch")}}));

    auto bw = up_client(s.url());

    BW_ASSERT(bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m")),
              "expected run_batch -> true");
    auto last = s.calls_to("/v1/should-i-batch", "");
    BW_ASSERT(!last.empty(), "no should-i-batch call");
    const std::string& last_path = last.back().path;
    BW_ASSERT(last_path.find("output_tokens") == std::string::npos,
              "output_tokens must not be in the query when it is unknown: " +
                  last_path);
    BW_ASSERT(last_path.find("max_wait=15m") != std::string::npos,
              "max_wait was not forwarded: " + last_path);

    // Positive control on the query building itself.
    bw->advice("gpt-5.6-sol", Advice().output_tokens(4519));
    auto last2 = s.calls_to("/v1/should-i-batch", "");
    const std::string& last2_path = last2.back().path;
    BW_ASSERT(last2_path.find("output_tokens=4519") != std::string::npos,
              "an explicit output_tokens must reach the query: " + last2_path);
}

BW_TEST(a_spooled_measurement_also_has_null_on_disk) {
    std::string path = temp_spool("null-on-disk");
    auto bw = Batchwatch::create(Options()
                                     .base_url(closed_port())
                                     .token("tk_test")
                                     .timeout(0.5)
                                     .spool(path));
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
    t->done(DoneOpts());  // unknown output token count
    bw->flush();

    auto recs = lines(path);
    BW_ASSERT(recs.size() == 1, "expected 1 spooled record");
    const json::Value* v = field(recs[0], "output_tokens");
    BW_ASSERT(v != nullptr, "output_tokens missing in the spooled record");
    BW_ASSERT(v->is_null(), "spooled output_tokens must be null");
}

// The JSON writer must write `null` explicitly and NOT escape slashes -
// byte-parity with the other clients. Confirms the requirement on the
// serialization itself.
BW_TEST(json_writer_keeps_null_and_unescaped_slashes) {
    json::Value v = json::make_object({
        {"endpoint", json::Value::str("/v1/chat/completions")},
        {"output_tokens", json::Value::null()},
    });
    std::string s = json::write(v);
    BW_ASSERT(s == R"({"endpoint":"/v1/chat/completions","output_tokens":null})",
              "the writer diverged from the shared format: " + s);
}
