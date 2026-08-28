// The most important requirement: a batchwatch outage must never stop the
// user's job.
//
// The tests run against a port nobody listens on, and against a socket that
// listens but never answers. Neither may be noticeable to the caller - neither
// as an error nor as a wait that matters.
#include <chrono>

#include "batchwatch/client.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

std::shared_ptr<Batchwatch> down_client(const std::string& base) {
    return Batchwatch::create(
        Options().base_url(base).timeout(0.5).spool_disabled());
}

double ms_since(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double, std::milli>(
               std::chrono::steady_clock::now() - t0)
        .count();
}

}  // namespace

BW_TEST(track_does_not_fail_when_server_is_gone) {
    auto bw = down_client(closed_port());
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    // The caller's own "real" computation must run undisturbed.
    int result = 2 + 2;
    t->done(DoneOpts().output_tokens(5));
    bw->flush();
    BW_ASSERT(result == 4, "the caller's own work was disturbed");
}

BW_TEST(track_does_not_block_when_server_hangs) {
    BlackHole bh;
    auto bw = down_client(bh.url());

    auto t0 = std::chrono::steady_clock::now();
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    double elapsed = ms_since(t0);

    // track()+done() are synchronous and must cost ~nothing: all network I/O is
    // on background threads.
    BW_ASSERT(elapsed < 300.0,
              "track()+done() blocked the caller on a hanging server");
    bw->flush();
}

BW_TEST(should_batch_returns_caller_fallback) {
    auto bw = down_client(closed_port());
    // The default fallback is false when we cannot answer.
    BW_ASSERT(!bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m")),
              "the default fallback must be false when we cannot answer");
    // The caller's own fallback=true must come back.
    BW_ASSERT(
        bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m").fallback(true)),
        "the caller's fallback=true was not returned");
    bw->flush();
}

BW_TEST(should_batch_holds_timeout_when_server_hangs) {
    BlackHole bh;
    auto bw = down_client(bh.url());

    auto t0 = std::chrono::steady_clock::now();
    bool got = bw->should_batch("gpt-5.6-sol", Advice());
    double elapsed = ms_since(t0);

    BW_ASSERT(!got, "a hanging server must give the fallback (false)");
    // This is the one synchronous call, so it WAITS - but only up to the
    // timeout, never the whole hang.
    BW_ASSERT(elapsed < 3000.0, "should_batch waited too long on a dead server");
    bw->flush();
}

BW_TEST(advice_and_wait_now_return_null) {
    auto bw = down_client(closed_port());
    BW_ASSERT(bw->advice("gpt-5.6-sol", Advice()).is_null(),
              "advice must be null on a dead server");
    BW_ASSERT(bw->wait_now("gpt-5.6-sol").is_null(),
              "wait_now must be null on a dead server");
    bw->flush();
}

BW_TEST(http_500_from_a_live_server_is_also_swallowed) {
    FakeServer s;
    s.set_reply("/v1", json::make_object({}));
    s.set_status("/v1", 500);

    auto bw =
        Batchwatch::create(Options().base_url(s.url()).timeout(1.0).spool_disabled());
    BW_ASSERT(!bw->should_batch("gpt-5.6-sol", Advice()),
              "a 500 must give the fallback, not true");
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();  // must not throw or hang
}

BW_TEST(disabled_sends_nothing) {
    FakeServer s;
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).enabled(false).spool_disabled());
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();
    // Give any (non-existent) background thread a short window.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    BW_ASSERT(s.all_calls().empty(),
              "a disabled client sent requests, expected 0");
}

// The guard that gives all the tests above their teeth: a client that never
// sent anything would also pass them all. This proves the fake server ACTUALLY
// sees the calls during a normal run.
BW_TEST(positive_control_server_is_otherwise_called) {
    FakeServer s;
    auto bw =
        Batchwatch::create(Options().base_url(s.url()).timeout(2.0).spool_disabled());
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();

    BW_ASSERT(!s.calls_to("/v1/calls", "POST").empty(),
              "no POST /v1/calls reached the server");
    BW_ASSERT(!s.calls_to("/v1/calls/c_", "PATCH").empty(),
              "no PATCH /v1/calls/c_... reached the server");
}
