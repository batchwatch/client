// Implementation of the high-level batch job. See job.hpp for the contract and
// the "we take the callable, never the payload" promise that shapes it.
#include "batchwatch/job.hpp"

#include <algorithm>
#include <chrono>
#include <cctype>
#include <cstdint>
#include <random>
#include <thread>
#include <utility>

#include "batchwatch/client.hpp"
#include "batchwatch/fields.hpp"

namespace batchwatch {

namespace {

// ------------------------------------------------------------- status duck-typing
//
// The opaque handle is a json::Value. The default hooks read a single field off
// it - `status` - and nothing else, mirroring the Python defaults that read
// handle.status. We never touch the payload.

std::string status_of(const Handle& handle) {
    if (!handle.is_object()) {
        return std::string();
    }
    const json::Value* s = handle.get("status");
    if (s == nullptr) {
        return std::string();
    }
    const std::string* str = s->as_str();
    if (str == nullptr) {
        return std::string();
    }
    std::string out;
    out.reserve(str->size());
    for (char c : *str) {
        out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    }
    return out;
}

// Terminal batch statuses across the providers we have seen. A job in one of
// these is not going to change again, so waiting longer is pointless. Mirrors
// the Python _TERMINAL_STATUSES.
bool is_terminal(const std::string& s) {
    static const char* kTerminal[] = {
        "completed", "complete", "succeeded", "success",
        "failed", "error", "errored",
        "expired", "cancelled", "canceled", "ended",
    };
    for (const char* t : kTerminal) {
        if (s == t) return true;
    }
    return false;
}

bool is_success(const std::string& s) {
    static const char* kSuccess[] = {
        "completed", "complete", "succeeded", "success", "ended",
    };
    for (const char* t : kSuccess) {
        if (s == t) return true;
    }
    return false;
}

bool is_expired(const std::string& s) { return s == "expired"; }

// The default provider-shape hooks. Each duck-types against the handle's status,
// exactly like Python's _default_poll / _default_succeeded / _default_expired /
// _default_result / _default_cancel.
bool default_poll(const Handle& h) { return is_terminal(status_of(h)); }
bool default_succeeded(const Handle& h) { return is_success(status_of(h)); }
bool default_expired(const Handle& h) { return is_expired(status_of(h)); }
Handle default_result(const Handle& h) { return h; }
void default_cancel(const Handle&) {
    // Best-effort cancel. The default handle is a plain json::Value with no
    // provider method to call, so this is a no-op; a provider whose cancel lives
    // elsewhere passes BatchOpts::cancel (e.g. cancel the batch by id). The
    // deadline guard has already decided to fall back, so a cancel that does not
    // land only wastes provider spend on a batch nobody will read.
}

// ---------------------------------------------------------- per-request line reads
//
// A provider batch output line is {custom_id, response|error}. We read only the
// envelope - custom_id, error, response.status_code - never the body.

const std::string* custom_id_of(const Handle& item) {
    if (!item.is_object()) return nullptr;
    const json::Value* cid = item.get("custom_id");
    if (cid == nullptr) return nullptr;
    return cid->as_str();
}

bool line_is_error(const Handle& item) {
    if (!item.is_object()) return false;
    const json::Value* error = item.get("error");
    // A non-null error means failure.
    if (error != nullptr && !error->is_null()) {
        return true;
    }
    const json::Value* response = item.get("response");
    if (response != nullptr && response->is_object()) {
        const json::Value* code = response->get("status_code");
        if (code != nullptr) {
            std::int64_t n = 0;
            if (code->as_i64(n)) {
                return !(n >= 200 && n < 300);
            }
        }
    }
    return false;
}

// Markers for the coarse whole-batch split and an unmappable result line. Kept
// distinct from any real caller custom_id.
const char* const kWhole = "__batchwatch_whole_batch__";
const char* const kUnmapped = "__batchwatch_unmapped__";

// The real monotonic clock / sleep / rng, used when the caller injects no seam.
double real_monotonic() {
    auto now = std::chrono::steady_clock::now().time_since_epoch();
    return std::chrono::duration<double>(now).count();
}

void real_sleep(double seconds) {
    if (seconds <= 0.0) return;
    std::this_thread::sleep_for(std::chrono::duration<double>(seconds));
}

double real_rng() {
    // A thread-local uniform [0, 1) generator. Only ever used for jitter, so a
    // fast PRNG is plenty.
    static thread_local std::mt19937_64 gen(
        static_cast<std::uint64_t>(
            std::chrono::steady_clock::now().time_since_epoch().count()) ^
        static_cast<std::uint64_t>(reinterpret_cast<std::uintptr_t>(&gen)));
    static thread_local std::uniform_real_distribution<double> dist(0.0, 1.0);
    return dist(gen);
}

}  // namespace

// ------------------------------------------------------------------------ BatchJob

BatchJob::BatchJob(Batchwatch* bw, const std::string& model,
                   const BatchOpts& opts)
    : bw_(bw), model_(model), provider_(opts.provider_),
      on_deadline_(opts.on_deadline_) {
    // Deadline: parse the string once (a bare number is seconds). An unparseable
    // deadline is NO guard, not a guess (rule #30) - we will not blow a deadline
    // the caller never actually set.
    if (opts.deadline_set_) {
        double secs = 0.0;
        if (fields::parse_seconds(opts.deadline_str_, secs)) {
            has_deadline_ = true;
            deadline_s_ = secs;
        }
    }

    poll_ = opts.poll_ ? opts.poll_ : PollHook(default_poll);
    cancel_ = opts.cancel_ ? opts.cancel_ : CancelHook(default_cancel);
    result_of_ = opts.result_of_ ? opts.result_of_ : ResultHook(default_result);
    succeeded_ = opts.succeeded_ ? opts.succeeded_ : SucceededHook(default_succeeded);
    expired_hook_ = opts.expired_ ? opts.expired_ : ExpiredHook(default_expired);

    // poll_interval is #178's alias for the (then-fixed) cadence. When only it is
    // given, poll_base defaults to it and a small value is also taken as the
    // floor so the deadline-guard cases poll as fast as they asked, not clamped
    // up to the 5s default.
    double base = POLL_BASE_S;
    if (opts.poll_base_set_) {
        base = opts.poll_base_;
    } else if (opts.poll_interval_set_) {
        base = opts.poll_interval_;
    }
    double floor = POLL_FLOOR_S;
    if (opts.poll_floor_set_) {
        floor = opts.poll_floor_;
    } else if (opts.poll_interval_set_) {
        floor = std::min(opts.poll_interval_, POLL_FLOOR_S);
    }

    // The floor and ceiling are the two guard rails; the base is stored raw
    // because EVERY interval that reaches a sleep goes through clamp_(), the ONE
    // place the floor and ceiling are applied (P7: one canonical clamp, so the
    // rate-limit floor cannot be half-removed).
    poll_floor_ = std::max(0.001, floor);
    poll_ceiling_ = std::max(poll_floor_, opts.poll_ceiling_);
    poll_base_ = std::max(0.0, base);
    poll_backoff_ = std::max(1.0, opts.poll_backoff_);
    poll_jitter_ = std::min(1.0, std::max(0.0, opts.poll_jitter_));
    use_p50_cadence_ = opts.use_p50_cadence_;

    clock_ = opts.clock_ ? opts.clock_ : ClockHook(real_monotonic);
    sleep_ = opts.sleep_ ? opts.sleep_ : SleepHook(real_sleep);
    rng_ = opts.rng_ ? opts.rng_ : RngHook(real_rng);
}

// --------------------------------------------------------------------- lifecycle

Handle BatchJob::submit(CreateHook create) {
    if (have_handle_) {
        throw BatchJobError(
            "batchwatch: this job was already submitted - create a new "
            "bw->batch(...) for a second batch");
    }
    Handle handle = create();
    handle_ = handle;
    have_handle_ = true;
    submitted_at_ = clock_();
    return handle;
}

Handle BatchJob::result() {
    if (resolved_) {
        return result_;
    }
    if (!have_handle_) {
        throw BatchJobError(
            "batchwatch: result() before submit() - call "
            "job.submit([&]{ return create_batch(); }) first");
    }

    bool completed_in_time = wait_();
    if (completed_in_time && succeeded_(handle_)) {
        result_ = result_of_(handle_);
        report_outcome_(/*fell_back=*/false);
    } else {
        result_ = fallback_(/*timed_out=*/!completed_in_time);
    }
    resolved_ = true;
    return result_;
}

// -------------------------------------------------------------------- the poll loop

bool BatchJob::wait_() {
    interval_ = seed_interval_();
    interval_set_ = true;
    for (;;) {
        PollState state = poll_state_();
        if (state != PollState::Running) {
            return true;
        }
        if (past_deadline_()) {
            return false;
        }
        sleep_(sleep_for_());
        interval_ = advance_interval_(interval_);
    }
}

PollState BatchJob::poll_once() {
    if (!have_handle_) {
        throw BatchJobError(
            "batchwatch: poll_once() before submit() - call "
            "job.submit([&]{ return create_batch(); }) first");
    }
    if (!interval_set_) {
        interval_ = seed_interval_();
        interval_set_ = true;
    }
    PollState state = poll_state_();
    if (state == PollState::Running) {
        interval_ = advance_interval_(interval_);
    }
    return state;
}

double BatchJob::next_interval() {
    if (!interval_set_) {
        interval_ = seed_interval_();
        interval_set_ = true;
    }
    return sleep_for_();
}

PollState BatchJob::poll_state_() {
    ++poll_count_;
    if (!poll_(handle_)) {
        return PollState::Running;
    }
    // Terminal. Which kind?
    if (expired_hook_(handle_)) {
        expired_flag_ = true;
        return PollState::Expired;
    }
    if (succeeded_(handle_)) {
        return PollState::Done;
    }
    return PollState::Failed;
}

// ------------------------------------------------------------- cadence + backoff

double BatchJob::seed_interval_() {
    double base = poll_base_;
    if (use_p50_cadence_) {
        double p50 = 0.0;
        if (measured_p50_(p50) && p50 > 0.0) {
            base = p50 * POLL_P50_FRACTION;
        }
    }
    return clamp_(base);
}

double BatchJob::advance_interval_(double interval) {
    return clamp_(interval * poll_backoff_);
}

double BatchJob::clamp_(double interval) const {
    return std::max(poll_floor_, std::min(poll_ceiling_, interval));
}

bool BatchJob::measured_p50_(double& out) {
    // Reuse the client's read of /v1/wait (wait_now). Fails open by construction:
    // wait_now already swallows every error and returns a null-Value when it
    // cannot answer. A false return means "poll on the fixed schedule", never
    // "stop polling".
    json::Value info = bw_->wait_now(model_, provider_, "batch");
    if (info.is_null() || !info.is_object()) {
        return false;
    }
    for (const char* key : {"p50_s", "observed_wait_s", "planning_wait_s"}) {
        const json::Value* v = info.get(key);
        if (v != nullptr && !v->is_null()) {
            if (v->type() == json::Type::Float) {
                out = v->as_double();
                return true;
            }
            std::int64_t n = 0;
            if (v->as_i64(n)) {
                out = static_cast<double>(n);
                return true;
            }
        }
    }
    return false;
}

bool BatchJob::past_deadline_() {
    if (!has_deadline_) {
        return false;
    }
    return (clock_() - submitted_at_) >= deadline_s_;
}

double BatchJob::sleep_for_() {
    double interval = interval_set_ ? interval_ : clamp_(poll_base_);
    // Full jitter: the actual sleep is drawn from
    // [max(floor, (1-jitter)*interval), interval]. The interval is already
    // floored (it comes from clamp_), and we floor the window bottom too, so
    // jitter can spread a fleet that all submitted at once without any client
    // dipping under the rate-limit floor - the floor is the ONE guard the whole
    // window respects.
    double low = std::max(poll_floor_, interval * (1.0 - poll_jitter_));
    double delay = low + (interval - low) * rng_();
    if (!has_deadline_) {
        return delay;
    }
    // Clamp to the deadline so a coarse interval never overshoots the guard.
    double remaining = deadline_s_ - (clock_() - submitted_at_);
    return std::max(0.0, std::min(delay, remaining));
}

// -------------------------------------------------------------------- fallback

Handle BatchJob::fallback_(bool timed_out) {
    fell_back_ = true;
    // Best-effort cancel first, so we are not paying for a batch nobody will
    // read. A cancel that throws is swallowed - the fallback matters more.
    try {
        cancel_(handle_);
    } catch (...) {
        bw_->log("batchwatch: batch cancel failed - continuing to the fallback");
    }

    if (!on_deadline_) {
        std::string why = timed_out ? "missed its deadline"
                                     : (expired_flag_ ? "expired (24h)"
                                                      : "did not succeed");
        throw BatchJobError(
            "batchwatch: the batch " + why +
            " but no on_deadline fallback was given - set "
            "BatchOpts::on_deadline([&]{ return run_sync(); }) on bw->batch(...)");
    }

    // Report BEFORE running the fallback: the outcome is already known (the batch
    // would have missed), and the report goes out on a background thread, so it
    // costs the caller's own call nothing.
    report_outcome_(/*fell_back=*/true);
    return on_deadline_();
}

void BatchJob::report_outcome_(bool fell_back) {
    // A completion in time carries acted_verdict=true (the batch held the
    // deadline); a fallback carries false. Reporting both sides is what keeps the
    // accuracy number honest. Failing to report must never affect the caller's
    // job - record_job_outcome rides track()'s background, fail-open contract, so
    // we only guard against a throw here for total belt-and-braces.
    try {
        bw_->record_job_outcome(model_, provider_, /*acted_verdict=*/!fell_back,
                                has_deadline_, deadline_s_);
    } catch (...) {
        bw_->log("batchwatch: could not report job outcome");
    }
}

// ------------------------------------------------------- partial completion (#180)

BatchResult BatchJob::split(const std::vector<Handle>& results,
                            const std::vector<std::string>& custom_ids) {
    return BatchResult::from_results(this, results, custom_ids);
}

BatchResult BatchJob::split() {
    return BatchResult::from_handle(this);
}

std::shared_ptr<BatchJob> BatchJob::retry_failed(ResubmitHook resubmit,
                                                 const BatchResult* result) {
    BatchResult owned = result ? BatchResult() : split();
    const BatchResult& res = result ? *result : owned;

    // Idempotent by construction: the key is the SORTED set of failed ids - a
    // pure function of WHAT is being retried, not of when. A second call with the
    // same failure set returns the same child; a genuinely different failure set
    // is a different retry and does submit.
    std::vector<std::string> failed = res.failed_ids();
    std::sort(failed.begin(), failed.end());
    if (failed.empty()) {
        return nullptr;  // nothing to retry - a no-op, not an empty batch
    }
    std::string key;
    for (const std::string& id : failed) {
        key += id;
        key.push_back('\x1f');  // unit separator: cannot collide with an id char run
    }
    auto it = retries_.find(key);
    if (it != retries_.end()) {
        return it->second;
    }

    // A fresh child job over just the failed ids. No deadline - the retry is not
    // deadline-guarded here; it reuses the same fallback and provider.
    auto child = std::make_shared<BatchJob>(
        bw_, model_,
        BatchOpts().provider(provider_).on_deadline(on_deadline_));
    std::vector<std::string> ids = failed;
    child->submit([resubmit, ids]() { return resubmit(ids); });
    retries_[key] = child;
    return child;
}

// ------------------------------------------------------------------- BatchResult

const Handle* BatchResult::result_for(const std::string& custom_id) const {
    auto it = results_by_id_.find(custom_id);
    if (it == results_by_id_.end()) {
        return nullptr;
    }
    return &it->second;
}

BatchResult BatchResult::from_results(BatchJob* job,
                                      const std::vector<Handle>& results,
                                      const std::vector<std::string>& custom_ids) {
    (void)job;
    BatchResult out;
    // Map each result line by whether it carries an error; key the landed ones by
    // custom_id (never by index - provider ordering is not guaranteed).
    std::map<std::string, Handle> seen;
    for (const Handle& item : results) {
        const std::string* cid = custom_id_of(item);
        if (cid == nullptr) {
            // A line we cannot map is not silently dropped into "landed" - that
            // would be the zip-by-index mistake in another guise. It counts as
            // failed so the caller sees the reconciliation gap.
            out.failed_ids_.emplace_back(kUnmapped);
            continue;
        }
        seen[*cid] = item;
        if (line_is_error(item)) {
            out.failed_ids_.push_back(*cid);
        } else {
            out.landed_ids_.push_back(*cid);
            out.results_by_id_[*cid] = item;
        }
    }

    // Anything submitted but never returned is outstanding at expiry.
    for (const std::string& cid : custom_ids) {
        if (seen.find(cid) == seen.end()) {
            out.expired_ids_.push_back(cid);
        }
    }
    return out;
}

BatchResult BatchResult::from_handle(BatchJob* job) {
    // Coarse split from the whole-batch terminal status, for a provider that
    // gives no per-request lines: an expired handle is all-expired, a non-success
    // terminal handle all-failed, a success all-landed. There are no ids to list
    // at this granularity, so the sets carry a single whole-batch marker each.
    BatchResult out;
    const Handle& handle = job->handle_;
    if (default_expired(handle) || job->expired_flag_) {
        out.expired_ids_.emplace_back(kWhole);
    } else if (job->succeeded_(handle)) {
        out.landed_ids_.emplace_back(kWhole);
    } else {
        out.failed_ids_.emplace_back(kWhole);
    }
    return out;
}

}  // namespace batchwatch
