// The high-level batch job - the client does the annoying parts.
//
// The epic's core promise is *"we take the callable, never the payload"*. Every
// other batchwatch surface answers a question and hands the decision back to
// you; this one carries it out. You hand us two callables - the batch-create and
// the synchronous fallback - and we run them, watch the deadline, poll the
// batch, and give you a result. We never see or construct the provider payload:
// there is no field for it, by construction, exactly as with track().
//
//     auto job = bw->batch("gpt-5.6-sol",
//         BatchOpts().deadline("15m").on_deadline([&]{ return run_sync(); }));
//     job.submit([&]{ return create_batch(); });   // returns your opaque handle
//     Handle result = job.result();
//
// What happens:
//
// * job.submit(create) runs your batch-create callable and remembers the handle
//   it returned and the time it started. We never look inside the handle beyond
//   the questions we have to ask it - is it done, did it succeed, what did it
//   return - and those go through callables you can override.
// * job.result() waits for the batch. If it finishes before the deadline you get
//   its result. If the deadline arrives first, we cancel the batch (best-effort),
//   run on_deadline() and give you THAT result instead - your job still gets an
//   answer, on time.
// * Every fallback is a measured prediction outcome. A deadline miss is the
//   server's #101 run_sync case ("batching would have missed - running sync was
//   right"), so we report it down the SAME accuracy path track() already uses: a
//   completion carrying acted_verdict=false and the deadline_s we were given. No
//   second reporter, no new route, no payload.
//
// The wait itself (#179) owns the poll loop so the caller does not: exponential
// backoff with full jitter, a rate-limit floor so a naive one-second loop
// against a 24-hour job cannot fire 86,400 requests, a ceiling so the interval
// does not run away, and a first cadence informed by our own measured p50 for
// the model. All of it fails open: if batchwatch cannot tell us the p50, we poll
// on the fixed fallback schedule rather than stopping.
//
// THE POLL LOOP IS BLOCKING BY DESIGN. C++'s standard library has no async
// runtime, so result() blocks the calling thread with std::this_thread::sleep_for
// - exactly like the Python client's result(). Anything async is out of scope;
// a blocking poll loop with sleep is what this implements. A caller who does not
// want a blocked thread drives poll_once() from its own loop instead.
//
// Partial completion (#180) is the third promise: a real batch of 20,000
// requests comes back with some landed, some failed per-request, and some never
// returned before the 24-hour expiry. BatchJob::split() hands you a BatchResult
// that separates those three, mapped back to your own objects by custom_id
// (never by index - provider ordering is not guaranteed), and
// BatchJob::retry_failed() resubmits only the failed subset with a stable
// idempotency key so a retry cannot duplicate the job.
//
// Because C++ has no duck typing, the opaque handle is a json::Value and the
// questions we ask of it are caller-provided std::function hooks (poll / cancel /
// succeeded / expired / result_of), each with a default that reads a `status`
// string off the json::Value handle - the exact analogue of Python's overridable
// callables reading handle.status.
#ifndef BATCHWATCH_JOB_HPP
#define BATCHWATCH_JOB_HPP

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "batchwatch/json.hpp"

namespace batchwatch {

class Batchwatch;

// Raised for a misuse of the job API that we must not paper over.
//
// The measurement path fails open, because a lost telemetry call must never
// stand in the way of the user's job. The job path is different: it IS the
// user's job. If we cannot run it as asked - no submit before a result, no
// fallback to fall back to, a double submit - a silent no-op would strand the
// caller waiting on a result that never comes. So we say it out loud instead.
class BatchJobError : public std::runtime_error {
public:
    explicit BatchJobError(const std::string& msg) : std::runtime_error(msg) {}
};

// The opaque handle. The caller's create callable returns one of these; we treat
// it as opaque and only ever ask the poll/cancel/succeeded/expired/result_of
// hooks about it. The default hooks read a `status` string off it (see
// job.cpp), mirroring the Python defaults that read handle.status.
using Handle = json::Value;

// The outcome of a single non-blocking poll - the driver's view.
//
// poll_once() returns one of these so a caller driving the loop from its own
// event loop (rather than letting result() block a thread) can decide what to do
// next without reading provider internals:
//
//   Running - not terminal yet; sleep next_interval() and poll again.
//   Done    - terminal and successful; call result() for the value.
//   Expired - terminal via the 24h expiry; a DISTINCT state, never a silent
//             timeout, so the caller can tell "the queue was slow" from "the
//             batch failed".
//   Failed  - terminal but not successful (failed / cancelled).
//
// Expired and Failed both fall back the same way inside result(); they are kept
// separate here because the caller - and #180's measurement - must be able to
// tell them apart.
enum class PollState { Running, Done, Expired, Failed };

// Poll-cadence defaults. All seconds; every one is overridable on BatchOpts.
//
// The floor is the rate-limit guard: never poll faster than this, no matter how
// eager the schedule, because a one-second loop against a 24-hour job is 86,400
// requests and an angry provider. The ceiling stops the backoff running away.
// The base is where the schedule starts when we have no p50 to inform it.
constexpr double POLL_FLOOR_S = 5.0;
constexpr double POLL_BASE_S = 5.0;
constexpr double POLL_CEILING_S = 300.0;
constexpr double POLL_BACKOFF = 2.0;
constexpr double POLL_JITTER = 0.5;
// How much of a model's measured p50 we spend before the first poll.
constexpr double POLL_P50_FRACTION = 0.5;

// The hooks the job asks of an opaque handle. Every one has a sane default (set
// in job.cpp) that reads the handle's `status`; override any for a provider
// whose handle looks different. C++'s answer to Python's overridable callables.
using PollHook = std::function<bool(const Handle&)>;          // finished?
using CancelHook = std::function<void(const Handle&)>;        // best-effort cancel
using ResultHook = std::function<Handle(const Handle&)>;      // what result() hands back
using SucceededHook = std::function<bool(const Handle&)>;     // finished SUCCESSFULLY?
using ExpiredHook = std::function<bool(const Handle&)>;       // hit the 24h expiry?
using CreateHook = std::function<Handle()>;                   // submit(): make the batch
using OnDeadlineHook = std::function<Handle()>;               // the sync fallback
using ResubmitHook = std::function<Handle(const std::vector<std::string>&)>;

// Injectable seams for deterministic tests: the backoff schedule and its jitter
// are pure functions of these, so a fake clock and a fake rng pin the exact poll
// count with no real sleeps. Production leaves them unset (real monotonic time /
// this_thread::sleep_for / a uniform rng).
using ClockHook = std::function<double()>;                    // monotonic seconds
using SleepHook = std::function<void(double)>;                // sleep this long
using RngHook = std::function<double()>;                      // uniform [0, 1)

// Setup for bw->batch(...). Build with `BatchOpts()` and chain the fields - C++
// has no keyword arguments. Mirrors the Python batch() signature: the deadline,
// the fallback, the provider, the cadence knobs, the provider-shape hooks, and
// the test seams.
struct BatchOpts {
    BatchOpts() = default;

    // How long to wait before falling back - "15m", "6h", a bare number of
    // seconds, or unset for no guard. Same duration language as should_batch's
    // max_wait.
    BatchOpts& deadline(const std::string& v) { deadline_str_ = v; deadline_set_ = true; return *this; }
    BatchOpts& deadline(double seconds) { deadline_str_ = std::to_string(seconds); deadline_set_ = true; return *this; }

    // The zero-arg callable run when the deadline fires, whose result becomes the
    // job's result. Required only if a deadline can actually fire.
    BatchOpts& on_deadline(OnDeadlineHook f) { on_deadline_ = std::move(f); return *this; }

    // For the outcome measurement's provider field.
    BatchOpts& provider(const std::string& v) { provider_ = v; return *this; }

    // Provider-shape hooks (all optional; sane defaults read the handle status).
    BatchOpts& poll(PollHook f) { poll_ = std::move(f); return *this; }
    BatchOpts& cancel(CancelHook f) { cancel_ = std::move(f); return *this; }
    BatchOpts& result_of(ResultHook f) { result_of_ = std::move(f); return *this; }
    BatchOpts& succeeded(SucceededHook f) { succeeded_ = std::move(f); return *this; }
    BatchOpts& expired(ExpiredHook f) { expired_ = std::move(f); return *this; }

    // Poll cadence (all seconds unless noted).
    BatchOpts& poll_base(double v) { poll_base_ = v; poll_base_set_ = true; return *this; }
    BatchOpts& poll_floor(double v) { poll_floor_ = v; poll_floor_set_ = true; return *this; }
    BatchOpts& poll_ceiling(double v) { poll_ceiling_ = v; return *this; }
    BatchOpts& poll_backoff(double v) { poll_backoff_ = v; return *this; }
    BatchOpts& poll_jitter(double v) { poll_jitter_ = v; return *this; }
    BatchOpts& use_p50_cadence(bool v) { use_p50_cadence_ = v; return *this; }
    // #178's name for the (then-fixed) poll cadence. #179 renamed it to
    // poll_base and split out poll_floor; we honour the old name as an alias so
    // the deadline-guard usage - a tiny interval to make the deadline fire fast -
    // keeps working. When only poll_interval is given, a small value is also
    // taken as the floor so those cases poll as fast as they asked.
    BatchOpts& poll_interval(double v) { poll_interval_ = v; poll_interval_set_ = true; return *this; }

    // Deterministic-test seams (unset => real time / random).
    BatchOpts& clock(ClockHook f) { clock_ = std::move(f); return *this; }
    BatchOpts& sleep(SleepHook f) { sleep_ = std::move(f); return *this; }
    BatchOpts& rng(RngHook f) { rng_ = std::move(f); return *this; }

    std::string deadline_str_;
    bool deadline_set_ = false;
    OnDeadlineHook on_deadline_;
    std::string provider_ = "openai";
    PollHook poll_;
    CancelHook cancel_;
    ResultHook result_of_;
    SucceededHook succeeded_;
    ExpiredHook expired_;
    double poll_base_ = POLL_BASE_S;
    bool poll_base_set_ = false;
    double poll_floor_ = POLL_FLOOR_S;
    bool poll_floor_set_ = false;
    double poll_ceiling_ = POLL_CEILING_S;
    double poll_backoff_ = POLL_BACKOFF;
    double poll_jitter_ = POLL_JITTER;
    bool use_p50_cadence_ = true;
    double poll_interval_ = 0.0;
    bool poll_interval_set_ = false;
    ClockHook clock_;
    SleepHook sleep_;
    RngHook rng_;
};

class BatchResult;

// One high-level batch job: deadline guard (#178), poll loop (#179), partial
// completion (#180).
//
// Created by Batchwatch::batch. result() BLOCKS, polling with backoff and jitter
// until the batch is terminal or the deadline fires. For a caller that does not
// want a blocked thread, poll_once() drives the same state machine one step at a
// time.
//
// The clock / sleep / rng seams exist for deterministic tests: the backoff
// schedule and its jitter are pure functions of these, so a fake clock and a
// fake rng pin the exact poll count with no real sleeps.
class BatchJob {
public:
    // --------------------------------------------------------------- lifecycle

    // Run the caller's batch-create callable and remember the handle.
    //
    // `create` returns the provider's batch object (opaque to us). We call it,
    // store what it returns, and start the deadline clock. We never inspect the
    // payload it built. A raise from `create` is the caller's own error and is
    // left to propagate - the batch never started, so there is nothing to guard.
    //
    // A second submit() is a loud error (BatchJobError): create a fresh
    // bw->batch(...) for a second batch.
    Handle submit(CreateHook create);

    // Block until the batch finishes, or the deadline fires.
    //
    // Returns the batch result if it completed in time, otherwise the result of
    // on_deadline(). Idempotent: a second call returns the same result without
    // re-waiting or re-reporting. Throws BatchJobError if called before submit(),
    // or if the deadline fires with no on_deadline fallback set.
    Handle result();

    // Take one non-blocking step of the poll loop and report the state.
    //
    // The variant an async / worker context uses instead of handing us a thread:
    // call it, read the PollState, and - if Running - sleep next_interval()
    // (already advanced) before the next call. Never sleeps, never falls back.
    // Throws BatchJobError before submit().
    PollState poll_once();

    // Seconds to sleep before the next poll_once(), jitter applied.
    double next_interval();

    // How many times we have asked the batch whether it is done. The number that
    // gets someone rate-limited, exposed so a caller (and a test) can bound it.
    long poll_count() const { return poll_count_; }

    // True once the batch was seen to reach the 24h expiry. A distinct terminal
    // state, never folded into a timeout.
    bool expired() const { return expired_flag_; }

    // True once the deadline guard has fired and the fallback was used.
    bool fell_back() const { return fell_back_; }

    // ------------------------------------------------- partial completion (#180)

    // Split the batch into landed / failed / expired, mapped by custom_id.
    //
    // `results` is the per-request outcomes the caller downloaded from THEIR
    // provider (we never fetch content): each a json::Value carrying a custom_id
    // and either a success or an error. `custom_ids` is the full set the caller
    // SUBMITTED; any id in it with no result line is expired (outstanding at the
    // 24h cutoff). Mapping is by custom_id, never by index. Pass both empty and
    // we read the whole-batch terminal status off the handle instead.
    BatchResult split(const std::vector<Handle>& results,
                      const std::vector<std::string>& custom_ids);
    // The handle-status fallback: no per-request lines.
    BatchResult split();

    // Resubmit ONLY the failed subset, once, with an idempotency key.
    //
    // `resubmit(failed_ids)` recreates a batch over just those ids and returns
    // the handle; we remember it as a fresh child job. Idempotent by
    // construction: the key is the sorted set of failed ids, a pure function of
    // WHAT is retried, so a second call with the same failure set returns the
    // same child without resubmitting. Returns nullptr when there is nothing to
    // retry (an empty failure set is a no-op, not an empty batch).
    std::shared_ptr<BatchJob> retry_failed(ResubmitHook resubmit,
                                           const BatchResult* result = nullptr);

    // --------------------------------------------------------------- internals

    // Construction is via Batchwatch::batch; kept public so the client can build
    // one, but callers use bw->batch(...).
    BatchJob(Batchwatch* bw, const std::string& model, const BatchOpts& opts);

private:
    friend class BatchResult;

    bool wait_();              // poll until terminal (true) or past deadline (false)
    PollState poll_state_();   // ask once and classify; counts the poll
    Handle fallback_(bool timed_out);
    void report_outcome_(bool fell_back);

    double seed_interval_();
    double advance_interval_(double interval);
    double clamp_(double interval) const;
    bool measured_p50_(double& out);
    bool past_deadline_();
    double sleep_for_();

    Batchwatch* bw_;
    std::string model_;
    std::string provider_;
    OnDeadlineHook on_deadline_;
    bool has_deadline_ = false;
    double deadline_s_ = 0.0;

    PollHook poll_;
    CancelHook cancel_;
    ResultHook result_of_;
    SucceededHook succeeded_;
    ExpiredHook expired_hook_;

    double poll_floor_;
    double poll_ceiling_;
    double poll_base_;
    double poll_backoff_;
    double poll_jitter_;
    bool use_p50_cadence_;

    ClockHook clock_;
    SleepHook sleep_;
    RngHook rng_;

    bool have_handle_ = false;
    Handle handle_;
    double submitted_at_ = 0.0;
    Handle result_;
    bool fell_back_ = false;
    bool expired_flag_ = false;
    bool resolved_ = false;
    bool interval_set_ = false;
    double interval_ = 0.0;
    long poll_count_ = 0;

    // Per-job retry registry (#180), keyed on the sorted failed-id set.
    std::map<std::string, std::shared_ptr<BatchJob>> retries_;
};

// The split of a batch into landed / failed / expired (#180).
//
// A real batch is three sets, not one: requests that landed, requests that
// failed per-request, and requests still outstanding when the 24h expiry hit.
// Reporting only "completed" loses the last two, which is exactly where silent
// data loss lives. This carries the three sets, their counts, and the per-request
// ids, and - because provider ordering is not guaranteed - is built by mapping on
// custom_id, never by index.
class BatchResult {
public:
    // Counts, so a caller can branch without size() on three vectors.
    long landed() const { return static_cast<long>(landed_ids_.size()); }
    long failed() const { return static_cast<long>(failed_ids_.size()); }
    long expired() const { return static_cast<long>(expired_ids_.size()); }
    long total() const { return landed() + failed() + expired(); }

    // True only when every submitted request landed. No silent success: a job
    // with anything failed or outstanding at expiry is NOT complete.
    bool complete() const { return total() > 0 && failed() == 0 && expired() == 0; }

    const std::vector<std::string>& landed_ids() const { return landed_ids_; }
    const std::vector<std::string>& failed_ids() const { return failed_ids_; }
    const std::vector<std::string>& expired_ids() const { return expired_ids_; }

    // The caller's own landed result for one custom_id, or nullptr. A lookup by
    // id, so out-of-order provider results still reach the right caller object.
    const Handle* result_for(const std::string& custom_id) const;

    // Build the split from per-request outcomes, or from the handle status.
    static BatchResult from_results(BatchJob* job,
                                    const std::vector<Handle>& results,
                                    const std::vector<std::string>& custom_ids);
    static BatchResult from_handle(BatchJob* job);

private:
    std::vector<std::string> landed_ids_;
    std::vector<std::string> failed_ids_;
    std::vector<std::string> expired_ids_;
    std::map<std::string, Handle> results_by_id_;
};

}  // namespace batchwatch

#endif  // BATCHWATCH_JOB_HPP
