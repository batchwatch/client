// The poll loop (#179): backoff, jitter, a rate-limit floor, p50 cadence.
//
// The client owns the wait so the caller does not rewrite the same sleep/backoff
// loop everyone else does. result() polls with exponential backoff and full
// jitter, never faster than a rate-limit floor, never slower than a ceiling, and
// seeds the first interval from the model's own measured p50 when batchwatch can
// tell us one.
//
// These tests pin the SCHEDULE with a fake clock, a fake sleep and a fake rng -
// no real sleeps at all - so the poll count for an N-minute job is deterministic
// and asserted, expiry is proven a distinct terminal state, and the fail-open
// path is exercised. Ports clients/python/tests/test_poll_loop.py.
#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "batchwatch/client.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

// A monotonic clock we advance ourselves. sleep() moves it forward. The job
// reads time only through now/sleep (its clock=/sleep= seams), so a test that
// owns both owns the whole schedule with no real time passing.
struct FakeClock {
    double t = 0.0;
    std::vector<double> sleeps;
    double now() { return t; }
    void sleep(double s) {
        sleeps.push_back(s);
        t += s;
    }
};

// A handle that turns terminal after a fixed number of POLLS. It completes on the
// Nth *look*, so with a fake clock we can say "the batch finishes after 6 polls"
// and count exactly how many requests a real provider would have seen.
struct SteppingBatch {
    int polls = 0;
    long done_after = 0;
    std::string final = "completed";
    bool cancelled = false;

    Handle handle() const {
        return json::make_object({{"id", Value::str("batch_test_poll")}});
    }
    std::string status() const {
        if (cancelled) return "cancelled";
        return (polls >= done_after) ? final : "in_progress";
    }
    bool poll() {
        ++polls;
        std::string s = status();
        static const char* kTerminal[] = {
            "completed", "complete", "succeeded", "success", "failed", "error",
            "errored", "expired", "cancelled", "canceled", "ended"};
        for (const char* t : kTerminal) {
            if (s == t) return true;
        }
        return false;
    }
};

// Wire a job to the fake clock/sleep/rng and the stepping batch. rng defaults to
// 1.0 - full jitter draws the TOP of the window (the un-jittered interval) - so a
// schedule test is not fighting randomness. use_p50_cadence off unless a test
// turns it on. succeeded/expired read the batch's live status so a non-completed
// final classifies right.
BatchOpts wire(std::shared_ptr<FakeClock> clock,
               std::shared_ptr<SteppingBatch> batch, BatchOpts opts,
               double rng_val = 1.0) {
    opts.clock([clock]() { return clock->now(); });
    opts.sleep([clock](double s) { clock->sleep(s); });
    opts.rng([rng_val]() { return rng_val; });
    opts.poll([batch](const Handle&) { return batch->poll(); });
    opts.cancel([batch](const Handle&) { batch->cancelled = true; });
    opts.succeeded([batch](const Handle&) {
        std::string s = batch->status();
        return s == "completed" || s == "complete" || s == "succeeded" ||
               s == "success" || s == "ended";
    });
    opts.expired([batch](const Handle&) { return batch->status() == "expired"; });
    opts.result_of([batch](const Handle&) { return batch->handle(); });
    return opts;
}

bool vec_eq(const std::vector<double>& a, std::initializer_list<double> b) {
    if (a.size() != b.size()) return false;
    std::size_t i = 0;
    for (double v : b) {
        if (a[i++] != v) return false;
    }
    return true;
}

std::string vec_str(const std::vector<double>& a) {
    std::string s = "[";
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (i) s += ", ";
        s += std::to_string(a[i]);
    }
    return s + "]";
}

}  // namespace

// ------------------------------------------------------------------ backoff shape

BW_TEST(the_interval_backs_off_exponentially_from_the_base) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 6;  // completes on the 6th poll

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .poll_base(10.0).poll_floor(1.0).poll_ceiling(100.0)
                 .poll_backoff(2.0).poll_jitter(0.0).on_deadline([]() {
            return json::Value::str("X");
        })));
    job.submit([batch]() { return batch->handle(); });
    job.result();

    // 5 misses before the 6th poll succeeds -> 5 sleeps, doubling and clamped.
    BW_ASSERT(vec_eq(clock->sleeps, {10.0, 20.0, 40.0, 80.0, 100.0}),
              "backoff schedule wrong: " + vec_str(clock->sleeps));
    BW_ASSERT(job.poll_count() == 6, "poll_count wrong");
    bw->flush();  // drain the outcome report before the client goes out of scope
}

BW_TEST(the_floor_is_a_rate_limit_guard_never_polls_faster) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 4;

    // Ask for a 0.2s base against a 5s floor: the floor must win.
    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .poll_base(0.2).poll_floor(5.0).poll_ceiling(300.0)
                 .poll_backoff(2.0).poll_jitter(0.0).on_deadline([]() {
            return json::Value::str("X");
        })));
    job.submit([batch]() { return batch->handle(); });
    job.result();

    double smallest = clock->sleeps.empty() ? 0.0 : clock->sleeps[0];
    for (double v : clock->sleeps) smallest = std::min(smallest, v);
    BW_ASSERT(smallest >= 5.0, "polled faster than the floor: " + vec_str(clock->sleeps));
    BW_ASSERT(!clock->sleeps.empty() && clock->sleeps[0] == 5.0,
              "base below the floor was not clamped up");
    bw->flush();
}

BW_TEST(the_ceiling_bounds_a_long_wait_so_the_rate_does_not_run_away) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 8;

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .poll_base(10.0).poll_floor(1.0).poll_ceiling(40.0)
                 .poll_backoff(2.0).poll_jitter(0.0).on_deadline([]() {
            return json::Value::str("X");
        })));
    job.submit([batch]() { return batch->handle(); });
    job.result();

    double largest = 0.0;
    for (double v : clock->sleeps) largest = std::max(largest, v);
    BW_ASSERT(largest <= 40.0, "interval blew past the ceiling: " + vec_str(clock->sleeps));
    BW_ASSERT(!clock->sleeps.empty() && clock->sleeps.back() == 40.0,
              "once at the ceiling it should stay there");
    bw->flush();
}

BW_TEST(the_poll_count_for_a_long_job_is_bounded_and_asserted) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 1000000000L;  // never completes on its own

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .deadline("24h").poll_base(30.0).poll_floor(5.0)
                 .poll_ceiling(900.0).poll_backoff(2.0).poll_jitter(0.0)
                 .on_deadline([]() { return json::Value::str("SYNC"); })));
    job.submit([batch]() { return batch->handle(); });
    job.result();

    // 24h at a 900s (15min) ceiling is at most ~96 polls, not 86,400.
    BW_ASSERT(job.poll_count() < 120,
              "poll count " + std::to_string(job.poll_count()) + " is rate-limit territory");
    BW_ASSERT(job.fell_back(), "the deadline should have ended the wait");
    bw->flush();
}

// --------------------------------------------------------------------- jitter

BW_TEST(full_jitter_spreads_the_interval_across_its_window) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));

    auto clock_lo = std::make_shared<FakeClock>();
    auto batch_lo = std::make_shared<SteppingBatch>();
    batch_lo->done_after = 2;
    auto job_lo = bw->batch("gpt-5.6-sol",
        wire(clock_lo, batch_lo, BatchOpts().use_p50_cadence(false)
                 .poll_base(20.0).poll_floor(1.0).poll_ceiling(300.0)
                 .poll_jitter(0.5).on_deadline([]() { return json::Value::str("X"); }),
             /*rng_val=*/0.0));
    job_lo.submit([batch_lo]() { return batch_lo->handle(); });
    job_lo.result();

    auto clock_hi = std::make_shared<FakeClock>();
    auto batch_hi = std::make_shared<SteppingBatch>();
    batch_hi->done_after = 2;
    auto job_hi = bw->batch("gpt-5.6-sol",
        wire(clock_hi, batch_hi, BatchOpts().use_p50_cadence(false)
                 .poll_base(20.0).poll_floor(1.0).poll_ceiling(300.0)
                 .poll_jitter(0.5).on_deadline([]() { return json::Value::str("X"); }),
             /*rng_val=*/1.0));
    job_hi.submit([batch_hi]() { return batch_hi->handle(); });
    job_hi.result();

    // base 20, jitter 0.5 -> window [10, 20]. rng 0 -> 10, rng 1 -> 20.
    BW_ASSERT(!clock_lo->sleeps.empty() && clock_lo->sleeps[0] == 10.0,
              "rng 0 did not draw the window bottom: " + vec_str(clock_lo->sleeps));
    BW_ASSERT(!clock_hi->sleeps.empty() && clock_hi->sleeps[0] == 20.0,
              "rng 1 did not draw the window top: " + vec_str(clock_hi->sleeps));
    BW_ASSERT(clock_lo->sleeps[0] < clock_hi->sleeps[0], "jitter did not spread the tick");
    bw->flush();
}

BW_TEST(no_jitter_gives_the_exact_interval) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 3;

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .poll_base(7.0).poll_floor(1.0).poll_ceiling(300.0)
                 .poll_backoff(3.0).poll_jitter(0.0).on_deadline([]() {
            return json::Value::str("X");
        })));
    job.submit([batch]() { return batch->handle(); });
    job.result();
    BW_ASSERT(vec_eq(clock->sleeps, {7.0, 21.0}),
              "jitter=0 schedule wrong: " + vec_str(clock->sleeps));
    bw->flush();
}

// ------------------------------------------------------------------ p50 cadence

BW_TEST(cadence_is_seeded_from_the_measured_p50) {
    FakeServer s;
    s.set_reply("/v1/wait", json::make_object({{"p50_s", Value::real(2400.0)}}));
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 2;

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(true)
                 .poll_base(5.0).poll_floor(5.0).poll_ceiling(3600.0)
                 .poll_jitter(0.0).on_deadline([]() { return json::Value::str("X"); })));
    job.submit([batch]() { return batch->handle(); });
    job.result();

    // POLL_P50_FRACTION is 0.5 -> first interval 1200s, not the 5s base.
    BW_ASSERT(!clock->sleeps.empty() && clock->sleeps[0] == 1200.0,
              "cadence ignored the measured p50: " + vec_str(clock->sleeps));
    BW_ASSERT(clock->sleeps[0] > 5.0, "cadence ignored the measured p50");
    bw->flush();
}

BW_TEST(no_measurement_falls_back_to_the_fixed_base) {
    FakeServer s;
    s.set_reply("/v1/wait", json::make_object({{"verdict", Value::str("insufficient_data")}}));
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 2;

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(true)
                 .poll_base(8.0).poll_floor(5.0).poll_ceiling(300.0)
                 .poll_jitter(0.0).on_deadline([]() { return json::Value::str("X"); })));
    job.submit([batch]() { return batch->handle(); });
    job.result();

    BW_ASSERT(!clock->sleeps.empty() && clock->sleeps[0] == 8.0,
              "no-data path did not use the fixed base: " + vec_str(clock->sleeps));
    bw->flush();
}

BW_TEST(fail_open_unreachable_batchwatch_still_polls_on_the_fallback) {
    // base_url points at a closed port -> wait_now() returns null -> fixed base.
    auto bw = Batchwatch::create(Options().base_url(closed_port()).timeout(0.3));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 3;

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(true)
                 .poll_base(12.0).poll_floor(5.0).poll_ceiling(300.0)
                 .poll_backoff(2.0).poll_jitter(0.0).on_deadline([]() {
            return json::Value::str("X");
        })));
    job.submit([batch]() { return batch->handle(); });
    Handle result = job.result();

    BW_ASSERT(result.is_object() && result.get("id"),
              "the poll loop stopped when p50 was unreadable");
    BW_ASSERT(vec_eq(clock->sleeps, {12.0, 24.0}),
              "did not poll on the fallback schedule: " + vec_str(clock->sleeps));
    bw->flush();
}

// ------------------------------------------------------------------ expiry

BW_TEST(expiry_is_a_distinct_terminal_state_not_a_timeout) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 1;
    batch->final = "expired";

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .on_deadline([]() { return json::Value::str("SYNC"); })));
    job.submit([batch]() { return batch->handle(); });

    PollState state = job.poll_once();
    BW_ASSERT(state == PollState::Expired, "expiry read as the wrong state");
    BW_ASSERT(job.expired(), "expired() flag not set");

    // And through result(): an expired batch falls back (still needs an answer),
    // but the expiry flag is set so the caller can tell it from a plain timeout.
    Handle result = job.result();
    BW_ASSERT(result.as_str() && *result.as_str() == "SYNC",
              "an expired batch did not fall back");
    BW_ASSERT(job.expired(), "expiry flag lost after result()");
    bw->flush();
}

BW_TEST(a_failed_batch_is_not_flagged_expired) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 1;
    batch->final = "failed";

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .on_deadline([]() { return json::Value::str("SYNC"); })));
    job.submit([batch]() { return batch->handle(); });

    BW_ASSERT(job.poll_once() == PollState::Failed, "a failure read as the wrong state");
    BW_ASSERT(!job.expired(), "a plain failure was mislabelled as expiry");
}

// --------------------------------------------------------- non-blocking variant

BW_TEST(poll_once_drives_the_loop_without_a_thread) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 3;

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(false)
                 .poll_base(10.0).poll_floor(1.0).poll_ceiling(300.0)
                 .poll_backoff(2.0).poll_jitter(0.0).on_deadline([]() {
            return json::Value::str("X");
        })));
    job.submit([batch]() { return batch->handle(); });

    std::vector<PollState> seen;
    std::vector<double> intervals;
    for (int i = 0; i < 5; ++i) {
        PollState state = job.poll_once();
        seen.push_back(state);
        if (state != PollState::Running) break;
        intervals.push_back(job.next_interval());
    }

    BW_ASSERT(seen.size() == 3 && seen[0] == PollState::Running &&
              seen[1] == PollState::Running && seen[2] == PollState::Done,
              "poll_once did not step Running, Running, Done");
    // next_interval backed off between the two Running steps, and NO real sleep
    // happened - the driver owns the waiting.
    BW_ASSERT(vec_eq(intervals, {20.0, 40.0}),
              "next_interval did not back off: " + vec_str(intervals));
    BW_ASSERT(clock->sleeps.empty(), "poll_once slept - it must never block");
    Handle result = job.result();
    BW_ASSERT(result.is_object() && result.get("id"), "result() did not hand back the handle");
    bw->flush();
}

BW_TEST(poll_once_before_submit_is_a_loud_error) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto job = bw->batch("gpt-5.6-sol",
        BatchOpts().on_deadline([]() { return json::Value::str("X"); }));

    bool threw = false;
    try {
        job.poll_once();
    } catch (const BatchJobError&) {
        threw = true;
    }
    BW_ASSERT(threw, "poll_once() before submit() should raise BatchJobError");
}

// --------------------------------------------------------------- no payload leak

BW_TEST(the_poll_loop_never_sends_the_payload) {
    FakeServer s;
    s.set_reply("/v1/wait", json::make_object({{"p50_s", Value::real(60.0)}}));
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto clock = std::make_shared<FakeClock>();
    auto batch = std::make_shared<SteppingBatch>();
    batch->done_after = 2;

    auto job = bw->batch("gpt-5.6-sol",
        wire(clock, batch, BatchOpts().use_p50_cadence(true).poll_jitter(0.0)
                 .on_deadline([]() { return json::Value::str("X"); })));
    job.submit([batch]() {
        volatile const char* payload = "SECRET-POLL-PROMPT";
        (void)payload;
        return batch->handle();
    });
    job.result();
    bw->flush();

    std::string received = s.everything_we_received();
    BW_ASSERT(received.find("SECRET-POLL-PROMPT") == std::string::npos,
              "the poll loop leaked the payload");
    // positive control: the model DID go out (on the /v1/wait cadence read).
    BW_ASSERT(received.find("gpt-5.6-sol") != std::string::npos,
              "positive control failed - nothing was sent at all");
}
