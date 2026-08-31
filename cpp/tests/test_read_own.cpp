// The two per-key read routes: my_calls() and key_status().
//
// `track()` is fire-and-forget and there is no route to a single call by id, so
// these are the only readback there is. Both require a key and - unlike the
// measurement path, which fails open and never throws - they raise
// BatchwatchAuthError when there is no token, and do so WITHOUT touching the
// network. Everything the server sends comes back verbatim; the keys are never
// renamed.
#include <string>

#include "batchwatch/client.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

// A stubbed /v1/calls/mine page, shaped exactly like the server's row.
Value mine_page() {
    Value call = json::make_object({
        {"id", Value::str("c_test0000000000000001")},
        {"mode", Value::str("batch")},
        {"provider", Value::str("openai")},
        {"model", Value::str("gpt-5.6-sol")},
        {"endpoint", Value::str("/v1/chat/completions")},
        {"requests", Value::integer(1)},
        {"input_tokens", Value::integer(9720)},
        {"output_tokens", Value::integer(4519)},
        {"status", Value::str("completed")},
    });
    return json::make_object({
        {"label", Value::str("my pipeline")},
        {"count", Value::integer(1)},
        {"next", Value::null()},
        {"calls", Value::array({call})},
        {"note", Value::str("everything this key contributed")},
    });
}

Value key_row() {
    return json::make_object({
        {"label", Value::str("my pipeline")},
        {"tier", Value::str("contributor")},
        {"contributing", Value::boolean(true)},
        {"recent_measurements", Value::integer(42)},
        {"required", Value::integer(10)},
        {"window_days", Value::integer(30)},
        {"delayed_by_s", Value::integer(0)},
        {"live", Value::boolean(true)},
        {"quota", json::make_object({
                      {"calls_used", Value::integer(3)},
                      {"calls_limit", Value::integer(100)},
                      {"calls_left", Value::integer(97)},
                      {"window", Value::str("1h")},
                  })},
    });
}

bool contains(const std::string& hay, const std::string& needle) {
    return hay.find(needle) != std::string::npos;
}

}  // namespace

BW_TEST(my_calls_hits_calls_mine_with_the_key_and_returns_the_row) {
    FakeServer s;
    s.set_reply("/v1/calls/mine", mine_page());
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    json::Value r = bw->my_calls();

    // The route and method are exactly /v1/calls/mine via GET.
    auto calls = s.calls_to("/v1/calls/mine", "GET");
    BW_ASSERT(!calls.empty(), "my_calls did not GET /v1/calls/mine");
    // No params were passed, so the query must be bare.
    BW_ASSERT(calls.back().path == "/v1/calls/mine",
              "a bare my_calls() must not add a query: " + calls.back().path);
    // Bearer auth is attached (the route is per-key).
    auto it = calls.back().headers.find("authorization");
    BW_ASSERT(it != calls.back().headers.end() && it->second == "Bearer tk_test",
              "my_calls did not send Bearer auth");
    // The row comes back verbatim, keys unchanged.
    BW_ASSERT(r.is_object(), "my_calls did not return the row object");
    const json::Value* count = r.get("count");
    std::int64_t n = -1;
    BW_ASSERT(count && count->as_i64(n) && n == 1, "count did not survive verbatim");
    const json::Value* next = r.get("next");
    BW_ASSERT(next && next->is_null(), "next must be returned verbatim (null)");
    const json::Value* calls_arr = r.get("calls");
    BW_ASSERT(calls_arr && calls_arr->is_array() && calls_arr->items().size() == 1,
              "calls array did not survive verbatim");
}

BW_TEST(my_calls_forwards_after_and_limit_as_query_params) {
    FakeServer s;
    s.set_reply("/v1/calls/mine", mine_page());
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    // Both params set.
    bw->my_calls(1787666964, 100);
    auto both = s.calls_to("/v1/calls/mine", "GET");
    BW_ASSERT(!both.empty(), "no /v1/calls/mine call");
    const std::string& p = both.back().path;
    BW_ASSERT(contains(p, "after=1787666964"), "after was not forwarded: " + p);
    BW_ASSERT(contains(p, "limit=100"), "limit was not forwarded: " + p);

    // Only `limit` set: `after` (0 = unset) must not appear. Copy the path out -
    // calls_to() returns a fresh vector by value, so a reference into it dangles.
    bw->my_calls(0, 250);
    std::string p2 = s.calls_to("/v1/calls/mine", "GET").back().path;
    BW_ASSERT(contains(p2, "limit=250"), "limit was not forwarded: " + p2);
    BW_ASSERT(!contains(p2, "after="),
              "an unset after must not reach the query: " + p2);

    // Only `after` set: `limit` (0 = unset) must not appear, and the first
    // param opens with '?'.
    bw->my_calls(999, 0);
    std::string p3 = s.calls_to("/v1/calls/mine", "GET").back().path;
    BW_ASSERT(contains(p3, "?after=999"),
              "a lone after must open the query with '?': " + p3);
    BW_ASSERT(!contains(p3, "limit="),
              "an unset limit must not reach the query: " + p3);
}

BW_TEST(key_status_hits_keys_current_with_the_key_and_returns_the_row) {
    FakeServer s;
    s.set_reply("/v1/keys/current", key_row());
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    json::Value r = bw->key_status();

    auto calls = s.calls_to("/v1/keys/current", "GET");
    BW_ASSERT(!calls.empty(), "key_status did not GET /v1/keys/current");
    auto it = calls.back().headers.find("authorization");
    BW_ASSERT(it != calls.back().headers.end() && it->second == "Bearer tk_test",
              "key_status did not send Bearer auth");
    // The row comes back verbatim, including the nested quota object.
    BW_ASSERT(r.is_object(), "key_status did not return the row object");
    const json::Value* tier = r.get("tier");
    BW_ASSERT(tier && tier->as_str() && *tier->as_str() == "contributor",
              "tier did not survive verbatim");
    const json::Value* quota = r.get("quota");
    BW_ASSERT(quota && quota->is_object(), "quota object did not survive verbatim");
    const json::Value* left = quota->get("calls_left");
    std::int64_t n = -1;
    BW_ASSERT(left && left->as_i64(n) && n == 97,
              "quota.calls_left did not survive verbatim");
}

BW_TEST(both_reads_throw_without_a_key_and_never_touch_the_network) {
    // A live server that would answer if we called it - so the assertion that
    // NOTHING reached it is meaningful.
    FakeServer s;
    s.set_reply("/v1/calls/mine", mine_page());
    s.set_reply("/v1/keys/current", key_row());
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).timeout(2.0));  // no token

    bool threw_calls = false;
    try {
        bw->my_calls();
    } catch (const BatchwatchAuthError&) {
        threw_calls = true;
    }
    BW_ASSERT(threw_calls, "my_calls must throw BatchwatchAuthError with no key");

    bool threw_status = false;
    try {
        bw->key_status();
    } catch (const BatchwatchAuthError&) {
        threw_status = true;
    }
    BW_ASSERT(threw_status, "key_status must throw BatchwatchAuthError with no key");

    // The guard runs before any I/O: the server saw nothing.
    BW_ASSERT(s.calls_to("/v1/calls/mine", "").empty(),
              "my_calls hit the network despite having no key");
    BW_ASSERT(s.calls_to("/v1/keys/current", "").empty(),
              "key_status hit the network despite having no key");
}
