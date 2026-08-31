// Subscribing to outcome alerts from the client.
//
// The server route is per-key: all three calls carry the caller's Bearer token,
// and without a key there is no one to bind the subscription to. That is why
// THESE methods do NOT fail open like the measurement path - they throw a clear
// BatchwatchAuthError, so a user who thinks he subscribed is not left silently
// without one. Ports clients/python/tests/test_subscriptions.py.
#include <string>

#include "batchwatch/client.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

// The server made this up itself and returns the plaintext ONCE.
const char* const GENERATED_SECRET = "whsec_the_server_made_this_one_up_once";

// The POST reply: the created row, with the one-time server-generated secret.
Value created_row() {
    return json::make_object({
        {"id", Value::integer(5)},
        {"channel", Value::str("webhook")},
        {"target", Value::str("https://example.com/hook")},
        {"providers", Value::array({Value::str("openai")})},
        {"models", Value::null()},
        {"min_severity", Value::str("severe")},
        {"created_at", Value::integer(111)},
        {"has_secret", Value::boolean(true)},
        {"secret", Value::str(GENERATED_SECRET)},
        {"secret_note", Value::str("stored encrypted; shown only here and never again")},
    });
}

}  // namespace

BW_TEST(subscribe_posts_the_path_and_body_and_returns_the_row) {
    FakeServer s;
    s.set_reply("/v1/subscriptions", created_row());
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    json::Value r = bw->subscribe(
        "webhook", "https://example.com/hook",
        SubscribeOpts().providers("openai").min_severity("severe"));

    // We got the row back - including the one-time secret the server generated.
    const json::Value* id = r.get("id");
    std::int64_t n = -1;
    BW_ASSERT(id && id->as_i64(n) && n == 5, "id did not survive verbatim");
    const json::Value* secret = r.get("secret");
    BW_ASSERT(secret && secret->as_str() && *secret->as_str() == GENERATED_SECRET,
              "the one-time secret did not come back");

    auto calls = s.calls_to("/v1/subscriptions", "POST");
    BW_ASSERT(calls.size() == 1, "exactly one subscription was not POSTed");
    const Captured& k = calls.back();
    BW_ASSERT(k.path == "/v1/subscriptions", "wrong path: " + k.path);
    auto it = k.headers.find("authorization");
    BW_ASSERT(it != k.headers.end() && it->second == "Bearer tk_test",
              "subscribe did not send Bearer auth");
    // The body is built ONLY from the fields that were set.
    BW_ASSERT(k.body.is_object(), "subscribe body was not an object");
    BW_ASSERT(k.body.get("channel") && *k.body.get("channel")->as_str() == "webhook",
              "channel missing");
    BW_ASSERT(k.body.get("target") &&
              *k.body.get("target")->as_str() == "https://example.com/hook",
              "target missing");
    BW_ASSERT(k.body.get("providers") &&
              *k.body.get("providers")->as_str() == "openai",
              "providers missing");
    BW_ASSERT(k.body.get("min_severity") &&
              *k.body.get("min_severity")->as_str() == "severe",
              "min_severity missing");
    BW_ASSERT(k.body.get("secret") == nullptr, "an unset secret was sent");
    BW_ASSERT(k.body.get("models") == nullptr, "an unset models was sent");
}

BW_TEST(subscribe_slack_without_secret) {
    FakeServer s;
    s.set_reply("/v1/subscriptions", json::make_object({
        {"id", Value::integer(6)},
        {"channel", Value::str("slack")},
        {"target", Value::str("https://hooks.slack.com/x")},
        {"providers", Value::null()},
        {"models", Value::null()},
        {"min_severity", Value::null()},
        {"created_at", Value::integer(222)},
        {"has_secret", Value::boolean(false)},
    }));
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    json::Value r = bw->subscribe("slack", "https://hooks.slack.com/x");
    BW_ASSERT(r.get("channel") && *r.get("channel")->as_str() == "slack",
              "channel wrong");
    const json::Value* has = r.get("has_secret");
    BW_ASSERT(has && !has->as_bool(), "slack should have no secret");

    // Slack never gets a secret - and we do not send the field either. Copy the
    // call out by value: calls_to() returns a fresh vector, so a reference into
    // it dangles (same trap test_read_own.cpp flags).
    auto slack_posts = s.calls_to("/v1/subscriptions", "POST");
    const Captured k = slack_posts.back();
    BW_ASSERT(k.body.get("secret") == nullptr, "slack subscribe sent a secret");
    BW_ASSERT(k.body.get("channel") && k.body.get("target"),
              "channel/target missing");
    // Only channel + target in the body.
    BW_ASSERT(k.body.pairs().size() == 2,
              "slack body carried more than channel+target");
}

BW_TEST(subscriptions_gets_the_list_unwrapped) {
    FakeServer s;
    s.set_reply("/v1/subscriptions", json::make_object({
        {"subscriptions", Value::array({
            json::make_object({{"id", Value::integer(1)},
                               {"channel", Value::str("webhook")},
                               {"has_secret", Value::boolean(true)}}),
            json::make_object({{"id", Value::integer(2)},
                               {"channel", Value::str("slack")},
                               {"has_secret", Value::boolean(false)}}),
        })},
    }));
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    json::Value subs = bw->subscriptions();

    // The method unwraps {"subscriptions": [...]} and returns the array itself.
    BW_ASSERT(subs.is_array(), "subscriptions did not return an array");
    BW_ASSERT(subs.items().size() == 2, "wrong number of subscriptions");
    std::int64_t id0 = -1, id1 = -1;
    BW_ASSERT(subs.items()[0].get("id") && subs.items()[0].get("id")->as_i64(id0) &&
              id0 == 1, "first id wrong");
    BW_ASSERT(subs.items()[1].get("id") && subs.items()[1].get("id")->as_i64(id1) &&
              id1 == 2, "second id wrong");

    auto calls = s.calls_to("/v1/subscriptions", "GET");
    BW_ASSERT(calls.size() == 1, "exactly one GET was not sent");
    auto it = calls.back().headers.find("authorization");
    BW_ASSERT(it != calls.back().headers.end() && it->second == "Bearer tk_test",
              "subscriptions did not send Bearer auth");
}

BW_TEST(subscriptions_empty_list_when_none_exist) {
    FakeServer s;
    s.set_reply("/v1/subscriptions",
                json::make_object({{"subscriptions", Value::array({})}}));
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    json::Value subs = bw->subscriptions();
    BW_ASSERT(subs.is_array() && subs.items().empty(),
              "an empty subscription list was not an empty array");
}

BW_TEST(unsubscribe_deletes_by_id) {
    FakeServer s;
    s.set_reply("/v1/subscriptions/7",
                json::make_object({{"id", Value::integer(7)},
                                   {"revoked", Value::boolean(true)}}));
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).token("tk_test").timeout(2.0));

    json::Value r = bw->unsubscribe(7);
    std::int64_t n = -1;
    BW_ASSERT(r.get("id") && r.get("id")->as_i64(n) && n == 7, "id wrong");
    const json::Value* revoked = r.get("revoked");
    BW_ASSERT(revoked && revoked->as_bool(), "revoked should be true");

    auto calls = s.calls_to("/v1/subscriptions/7", "DELETE");
    BW_ASSERT(calls.size() == 1, "exactly one DELETE was not sent");
    BW_ASSERT(calls.back().path == "/v1/subscriptions/7", "wrong DELETE path");
    auto it = calls.back().headers.find("authorization");
    BW_ASSERT(it != calls.back().headers.end() && it->second == "Bearer tk_test",
              "unsubscribe did not send Bearer auth");
}

BW_TEST(without_a_token_subscription_routes_throw_and_do_not_call) {
    // A live server that would answer if we called it - so the assertion that
    // NOTHING reached it is meaningful.
    FakeServer s;
    s.set_reply("/v1/subscriptions", created_row());
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));  // no token

    bool threw_sub = false;
    try {
        bw->subscribe("webhook", "https://example.com/hook");
    } catch (const BatchwatchAuthError&) {
        threw_sub = true;
    }
    BW_ASSERT(threw_sub, "subscribe must throw BatchwatchAuthError with no key");

    bool threw_list = false;
    try {
        bw->subscriptions();
    } catch (const BatchwatchAuthError&) {
        threw_list = true;
    }
    BW_ASSERT(threw_list, "subscriptions must throw BatchwatchAuthError with no key");

    bool threw_del = false;
    try {
        bw->unsubscribe(7);
    } catch (const BatchwatchAuthError&) {
        threw_del = true;
    }
    BW_ASSERT(threw_del, "unsubscribe must throw BatchwatchAuthError with no key");

    // And we never reached the network - the error fell before the call.
    BW_ASSERT(s.all_calls().empty(),
              "a subscription route hit the network despite having no key");
}
