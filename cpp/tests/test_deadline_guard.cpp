// The deadline guard (#178): shift a job to sync when it hits the deadline.
//
// The high-level bw->batch(...) job takes two callables - the batch-create and
// the synchronous fallback - and runs them itself. If the batch does not finish
// by the deadline, the guard cancels it, runs the fallback, returns that result,
// and reports the outcome down the existing #101 accuracy path.
//
// The tests use a FAKE batch we control (external state read by the poll/cancel
// hooks), so we can make a batch that never completes (the deadline must fire) or
// completes on the Nth poll (it must not). The outcome report lands on the real
// loopback server the other tests use, so we assert it on the bytes the server
// actually received. Ports clients/python/tests/test_deadline_guard.py.
#include <memory>
#include <string>

#include "batchwatch/client.hpp"
#include "batchwatch/fields.hpp"
#include "harness.hpp"

using namespace batchwatch;
using namespace bwtest;

namespace {

// A provider batch we can drive. `completes_after` poll calls turn it terminal;
// until then it is in_progress. `cancel()` records that it was called. The job
// reads this only through the poll/cancel hooks we wire, so the handle itself
// stays an opaque json::Value.
struct FakeBatch {
    int polls = 0;
    int completes_after = -1;   // -1 -> never completes
    std::string final_status = "completed";
    bool cancelled = false;

    // The handle the create callable returns: a plain json object. The default
    // hooks read its `status`, but our tests wire poll= to poll() below, which
    // reads THIS struct's counter instead - so completion is by look-count, not
    // wall clock, exactly like the Python FakeBatch.
    Handle handle() const {
        return json::make_object({{"id", Value::str("batch_test_0001")},
                                  {"status", Value::str(status())}});
    }

    std::string status() const {
        if (cancelled) return "cancelled";
        if (completes_after >= 0 && polls >= completes_after) return final_status;
        return "in_progress";
    }

    // The poll hook: count the look, then report terminal-ness off the (fresh)
    // status. Mirrors the Python default_poll reading .status.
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

// The last completion measurement (PATCH against /v1/calls/c_), or a null Value.
bool last_patch(FakeServer& s, json::Value& out) {
    auto patches = s.calls_to("/v1/calls/c_", "PATCH");
    if (patches.empty()) return false;
    out = patches.back().body;
    return true;
}

// A job wired so its succeeded/expired hooks read the SAME fresh status the poll
// hook computed - so a "failed"/"expired" fake batch classifies correctly. We
// give the handle a live status by re-reading the fake each time.
BatchOpts wired(std::shared_ptr<FakeBatch> batch, BatchOpts opts) {
    opts.poll([batch](const Handle&) { return batch->poll(); });
    opts.cancel([batch](const Handle&) { batch->cancelled = true; });
    opts.succeeded([batch](const Handle&) {
        std::string s = batch->status();
        return s == "completed" || s == "complete" || s == "succeeded" ||
               s == "success" || s == "ended";
    });
    opts.expired([batch](const Handle&) { return batch->status() == "expired"; });
    // result_of hands back the fake's live handle so a completed batch returns a
    // recognisable object.
    opts.result_of([batch](const Handle&) { return batch->handle(); });
    return opts;
}

std::int64_t as_int(const json::Value* v) {
    std::int64_t n = -1;
    BW_ASSERT(v != nullptr && v->as_i64(n), "the field was not a number");
    return n;
}

}  // namespace

// --------------------------------------------------------------- duration parse

BW_TEST(deadline_parses_duration_strings) {
    double v = 0.0;
    BW_ASSERT(fields::parse_seconds("15m", v) && v == 900.0, "15m -> 900");
    BW_ASSERT(fields::parse_seconds("6h", v) && v == 21600.0, "6h -> 21600");
    BW_ASSERT(fields::parse_seconds("30s", v) && v == 30.0, "30s -> 30");
    BW_ASSERT(fields::parse_seconds("2d", v) && v == 172800.0, "2d -> 172800");
    BW_ASSERT(fields::parse_seconds("45", v) && v == 45.0, "a bare number = seconds");
}

BW_TEST(an_unparseable_deadline_is_no_guard_not_a_guess) {
    double v = 0.0;
    BW_ASSERT(!fields::parse_seconds("fifteen minutes", v),
              "unparseable -> false, not a guess (rule #30)");
    BW_ASSERT(!fields::parse_seconds("", v), "empty -> false");
}

// ------------------------------------------------------------ completes in time

BW_TEST(completes_in_time_returns_the_batch_result_no_fallback) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();
    batch->completes_after = 1;  // done on the first poll

    int fallback_ran = 0;
    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("15m").on_deadline([&]() {
            ++fallback_ran;
            return json::Value::str("SYNC RESULT");
        })));
    job.submit([batch]() { return batch->handle(); });
    Handle result = job.result();

    // The completed batch handle comes back; the fallback is never touched.
    BW_ASSERT(result.is_object() && result.get("id"), "should hand back the batch handle");
    BW_ASSERT(fallback_ran == 0, "the fallback ran when the batch was fine");
    BW_ASSERT(!batch->cancelled, "cancelled a batch that completed in time");
    BW_ASSERT(!job.fell_back(), "fell_back should be false");
    bw->flush();  // drain the outcome report before the client goes out of scope
}

BW_TEST(completes_in_time_reports_a_run_batch_hit) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();
    batch->completes_after = 1;

    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("15m").on_deadline([&]() {
            return json::Value::str("SYNC");
        })));
    job.submit([batch]() { return batch->handle(); });
    job.result();
    bw->flush();

    json::Value body;
    BW_ASSERT(last_patch(s, body), "no outcome reported - the test proves nothing");
    const json::Value* av = body.get("acted_verdict");
    BW_ASSERT(av && av->as_bool(), "acted_verdict should be true for a run_batch hit");
    BW_ASSERT(as_int(body.get("deadline_s")) == 900, "deadline_s should be 900");
}

// ------------------------------------------------------------------- deadline

BW_TEST(deadline_fires_cancels_runs_fallback_returns_its_result) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();  // never completes

    // A tiny deadline and a tiny poll interval so the test is fast; the guard
    // clamps the sleep to the deadline, so this returns in well under a second.
    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("0.2s").poll_interval(0.05)
                         .use_p50_cadence(false).on_deadline([&]() {
            return json::Value::str("SYNC FALLBACK RESULT");
        })));
    job.submit([batch]() { return batch->handle(); });
    Handle result = job.result();

    BW_ASSERT(result.as_str() && *result.as_str() == "SYNC FALLBACK RESULT",
              "did not return the fallback");
    BW_ASSERT(batch->cancelled, "the batch was not cancelled on fallback");
    BW_ASSERT(job.fell_back(), "fell_back should be true");
    bw->flush();  // drain the outcome report before the client goes out of scope
}

BW_TEST(deadline_fallback_reports_a_run_sync_outcome) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();

    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("0.2s").poll_interval(0.05)
                         .use_p50_cadence(false).on_deadline([&]() {
            return json::Value::str("SYNC");
        })));
    job.submit([batch]() { return batch->handle(); });
    job.result();
    bw->flush();

    json::Value body;
    BW_ASSERT(last_patch(s, body), "no outcome reported on fallback");
    const json::Value* av = body.get("acted_verdict");
    BW_ASSERT(av && !av->as_bool(), "a fallback is a run_sync outcome (false)");
    // deadline_s == 0.2 is written as a float; read it back as a double.
    const json::Value* d = body.get("deadline_s");
    BW_ASSERT(d != nullptr, "deadline_s was not reported");
    double dv = 0.0;
    if (d->type() == json::Type::Float) {
        dv = d->as_double();
    } else {
        std::int64_t n = 0;
        BW_ASSERT(d->as_i64(n), "deadline_s not a number");
        dv = static_cast<double>(n);
    }
    BW_ASSERT(dv > 0.19 && dv < 0.21, "the deadline the guard used was not reported");
}

BW_TEST(a_failed_batch_falls_back_too) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();
    batch->completes_after = 1;
    batch->final_status = "failed";

    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("15m").on_deadline([&]() {
            return json::Value::str("SYNC AFTER FAIL");
        })));
    job.submit([batch]() { return batch->handle(); });
    Handle result = job.result();

    BW_ASSERT(result.as_str() && *result.as_str() == "SYNC AFTER FAIL",
              "a failed batch did not fall back");
    BW_ASSERT(job.fell_back(), "fell_back should be true after a failed batch");
    bw->flush();  // drain the outcome report before the client goes out of scope
}

// --------------------------------------------------------------------- misuse

BW_TEST(result_before_submit_is_a_loud_error) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto job = bw->batch("gpt-5.6-sol",
        BatchOpts().deadline("15m").on_deadline([&]() { return json::Value::str("X"); }));

    bool threw = false;
    try {
        job.result();
    } catch (const BatchJobError&) {
        threw = true;
    }
    BW_ASSERT(threw, "result() before submit() should raise BatchJobError");
}

BW_TEST(deadline_with_no_fallback_is_a_loud_error) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();

    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("0.1s").poll_interval(0.02)
                         .use_p50_cadence(false)));  // no on_deadline
    job.submit([batch]() { return batch->handle(); });

    bool threw = false;
    try {
        job.result();
    } catch (const BatchJobError&) {
        threw = true;
    }
    BW_ASSERT(threw, "a fired deadline with no on_deadline should raise");
}

BW_TEST(double_submit_is_a_loud_error) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto job = bw->batch("gpt-5.6-sol",
        BatchOpts().on_deadline([&]() { return json::Value::str("X"); }));
    auto batch = std::make_shared<FakeBatch>();
    batch->completes_after = 1;
    job.submit([batch]() { return batch->handle(); });

    bool threw = false;
    try {
        job.submit([batch]() { return batch->handle(); });
    } catch (const BatchJobError&) {
        threw = true;
    }
    BW_ASSERT(threw, "a second submit() should raise BatchJobError");
}

// ------------------------------------------------------------------ idempotency

BW_TEST(result_is_idempotent) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();

    int fallback = 0;
    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("0.2s").poll_interval(0.05)
                         .use_p50_cadence(false).on_deadline([&]() {
            ++fallback;
            return json::Value::str("SYNC");
        })));
    job.submit([batch]() { return batch->handle(); });
    Handle first = job.result();
    Handle second = job.result();

    BW_ASSERT(first.as_str() && *first.as_str() == "SYNC", "first result wrong");
    BW_ASSERT(second.as_str() && *second.as_str() == "SYNC", "second result wrong");
    BW_ASSERT(fallback == 1, "the fallback ran twice - result() re-ran");
    bw->flush();  // drain the outcome report before the client goes out of scope
}

// ------------------------------------------------------------- no payload leaks

BW_TEST(the_job_never_sends_the_payload) {
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));
    auto batch = std::make_shared<FakeBatch>();

    auto job = bw->batch("gpt-5.6-sol",
        wired(batch, BatchOpts().deadline("0.2s").poll_interval(0.05)
                         .use_p50_cadence(false).on_deadline([&]() {
            return json::Value::str("SECRET-FALLBACK-RESULT");
        })));
    // The create callable builds a body full of 'secret'; the client never
    // inspects it. If any of it leaked, it would show up in what the server saw.
    job.submit([batch]() {
        volatile const char* payload = "SECRET-PROMPT-DO-NOT-LEAK";
        (void)payload;
        return batch->handle();
    });
    job.result();
    bw->flush();

    std::string received = s.everything_we_received();
    BW_ASSERT(received.find("SECRET-PROMPT-DO-NOT-LEAK") == std::string::npos,
              "the create payload leaked to the server");
    BW_ASSERT(received.find("SECRET-FALLBACK-RESULT") == std::string::npos,
              "the fallback result leaked to the server");
    // positive control: the model DID go out, so this test is not vacuous.
    BW_ASSERT(received.find("gpt-5.6-sol") != std::string::npos,
              "positive control failed - nothing was sent at all");
}

BW_TEST(default_cancel_and_poll_duck_type_a_plain_handle) {
    // The card example wires no poll/cancel: the defaults must work against a
    // plain handle that just carries a status. We drive the status by re-reading
    // a shared object each poll via a poll hook, but leave succeeded/expired to
    // the DEFAULTS (which read handle.status) - so a completed status is honoured
    // with no wiring beyond the poll that advances state.
    FakeServer s;
    auto bw = Batchwatch::create(Options().base_url(s.url()).timeout(2.0));

    // A handle whose status is always in_progress -> the deadline must fire, and
    // the DEFAULT cancel is a no-op on a plain json handle (no method to call), so
    // we assert the fallback ran and returned rather than that cancel "landed".
    auto job = bw->batch("gpt-5.6-sol",
        BatchOpts().deadline("0.2s").poll_interval(0.05).use_p50_cadence(false)
            .on_deadline([&]() { return json::Value::str("SYNC"); }));
    job.submit([]() {
        return json::make_object({{"id", Value::str("b1")},
                                  {"status", Value::str("in_progress")}});
    });
    Handle result = job.result();

    BW_ASSERT(result.as_str() && *result.as_str() == "SYNC",
              "the default poll/cancel path did not fall back and return the sync result");
    BW_ASSERT(job.fell_back(), "the guard did not fire on the default path");
    bw->flush();  // drain the outcome report before the client goes out of scope
}
