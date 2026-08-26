// Det vigtigste krav: en batchwatch-outage maa aldrig stoppe brugerens job.
//
// Testene koerer mod en port ingen lytter paa, og mod en socket der lytter men
// aldrig svarer. Ingen af delene maa vaere maerkbar for kalderen - hverken som
// en fejl eller som en ventetid der betyder noget.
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
    // Kalderens egen "rigtige" beregning skal koere uforstyrret.
    int result = 2 + 2;
    t->done(DoneOpts().output_tokens(5));
    bw->flush();
    BW_ASSERT(result == 4, "kalderens eget arbejde blev forstyrret");
}

BW_TEST(track_does_not_block_when_server_hangs) {
    BlackHole bh;
    auto bw = down_client(bh.url());

    auto t0 = std::chrono::steady_clock::now();
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    double elapsed = ms_since(t0);

    // track()+done() er synkrone og maa koste ~intet: al netvaerks-I/O ligger
    // paa baggrundstraade.
    BW_ASSERT(elapsed < 300.0,
              "track()+done() blokerede kalderen paa en haengende server");
    bw->flush();
}

BW_TEST(should_batch_returns_caller_fallback) {
    auto bw = down_client(closed_port());
    // Default fallback er false naar vi ikke kan svare.
    BW_ASSERT(!bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m")),
              "default fallback skal vaere false naar vi ikke kan svare");
    // Kalderens egen fallback=true skal komme tilbage.
    BW_ASSERT(
        bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m").fallback(true)),
        "kalderens fallback=true blev ikke returneret");
    bw->flush();
}

BW_TEST(should_batch_holds_timeout_when_server_hangs) {
    BlackHole bh;
    auto bw = down_client(bh.url());

    auto t0 = std::chrono::steady_clock::now();
    bool got = bw->should_batch("gpt-5.6-sol", Advice());
    double elapsed = ms_since(t0);

    BW_ASSERT(!got, "en haengende server skal give fallback (false)");
    // Det er det ene synkrone kald, saa det VENTER - men kun op til timeouten,
    // aldrig hele hanget.
    BW_ASSERT(elapsed < 3000.0, "should_batch ventede for laenge paa en doed server");
    bw->flush();
}

BW_TEST(advice_and_wait_now_return_null) {
    auto bw = down_client(closed_port());
    BW_ASSERT(bw->advice("gpt-5.6-sol", Advice()).is_null(),
              "advice skal vaere null paa en doed server");
    BW_ASSERT(bw->wait_now("gpt-5.6-sol").is_null(),
              "wait_now skal vaere null paa en doed server");
    bw->flush();
}

BW_TEST(http_500_from_a_live_server_is_also_swallowed) {
    FakeServer s;
    s.set_reply("/v1", json::make_object({}));
    s.set_status("/v1", 500);

    auto bw =
        Batchwatch::create(Options().base_url(s.url()).timeout(1.0).spool_disabled());
    BW_ASSERT(!bw->should_batch("gpt-5.6-sol", Advice()),
              "en 500 skal give fallback, ikke true");
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();  // maa ikke kaste eller haenge
}

BW_TEST(disabled_sends_nothing) {
    FakeServer s;
    auto bw = Batchwatch::create(
        Options().base_url(s.url()).enabled(false).spool_disabled());
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();
    // Giv en evt. (ikke-eksisterende) baggrundstraad et kort vindue.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    BW_ASSERT(s.all_calls().empty(),
              "en deaktiveret klient sendte requests, forventede 0");
}

// Vagten der giver alle testene ovenfor deres taender: en klient der aldrig
// sendte noget ville ogsaa bestaa dem alle. Dette beviser at fake-serveren
// FAKTISK ser kaldene under en normal koersel.
BW_TEST(positive_control_server_is_otherwise_called) {
    FakeServer s;
    auto bw =
        Batchwatch::create(Options().base_url(s.url()).timeout(2.0).spool_disabled());
    auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(10));
    t->done(DoneOpts().output_tokens(5));
    bw->flush();

    BW_ASSERT(!s.calls_to("/v1/calls", "POST").empty(),
              "ingen POST /v1/calls naaede serveren");
    BW_ASSERT(!s.calls_to("/v1/calls/c_", "PATCH").empty(),
              "ingen PATCH /v1/calls/c_... naaede serveren");
}
