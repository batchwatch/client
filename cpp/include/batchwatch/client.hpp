// The batchwatch client.
//
// Two rules shape this file.
//
// **It never fails upward.** If batchwatch is down, slow or broken, the
// caller's batch job must not notice. Every network call happens on a
// background thread (`std::thread`, detached) with a short read/write timeout on
// the socket and a bounded connect, and every error is swallowed and sent to the
// optional debug logger. The only error that ever leaves this module is the
// caller's own.
//
// **It never sends content.** Prompts, completions, system prompts, tool calls,
// file names - none of it. The body is built from a fixed allowlist of fields:
// provider, model, mode, endpoint, request count, token counts and timestamps.
// There is no field to put text in, by construction.
//
//     #include "batchwatch/client.hpp"
//     using namespace batchwatch;
//
//     auto bw = Batchwatch::create(Options().token("bw_..."));
//
//     // 1) before you submit: does this belong in the queue?
//     if (bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m"))) {
//         // queue it
//     } else {
//         // run it synchronously
//     }
//
//     // 2) measure it
//     auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
//     // ... wait for the job ...
//     t->done(DoneOpts().output_tokens(4519));
//     bw->flush();
#ifndef BATCHWATCH_CLIENT_HPP
#define BATCHWATCH_CLIENT_HPP

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "batchwatch/fields.hpp"
#include "batchwatch/http.hpp"
#include "batchwatch/json.hpp"
#include "batchwatch/spool.hpp"

namespace batchwatch {

// A debug logger. Called on every swallowed error; nothing is printed otherwise.
using Logger = std::function<void(const std::string&)>;

// The one error that leaves this module: raised when a key-only route is called
// without a key. The measurement path fails open and never throws (see the two
// rules at the top of this file); the per-key read routes below deliberately do
// NOT - a route bound to your key has nothing to answer without one, so we say
// so rather than silently pretend. This is the caller's own error to catch.
class BatchwatchAuthError : public std::runtime_error {
public:
    explicit BatchwatchAuthError(const std::string& msg)
        : std::runtime_error(msg) {}
};

// An optional token count: either a number or "unknown". C++17 has
// std::optional, but we keep a small explicit type so the API is
// self-explanatory and the null-vs-0 discipline is visible.
class OptToken {
public:
    OptToken() : has_(false), value_(0) {}
    OptToken(std::uint64_t v) : has_(true), value_(v) {}  // NOLINT implicit
    static OptToken none() { return OptToken(); }
    static OptToken of(std::uint64_t v) { return OptToken(v); }
    bool has_value() const { return has_; }
    std::uint64_t value() const { return value_; }
    // For a JSON body: the number, or literal null. The whole token-pointer
    // discipline lives here: none -> null, of(0) -> 0.
    json::Value to_json() const {
        return has_ ? json::Value::integer(static_cast<std::int64_t>(value_))
                    : json::Value::null();
    }

private:
    bool has_;
    std::uint64_t value_;
};

// Setup for a Batchwatch client. Build with `Options()` and chain the fields -
// C++ has no named arguments, so a small builder gives the same readability as
// Python's keyword arguments.
class Options {
public:
    Options() = default;

    // The API key. Falls back to `$BATCHWATCH_TOKEN`. Optional to measure,
    // required to replay a spool.
    Options& token(const std::string& v) { token_ = v; token_set_ = true; return *this; }

    // Base URL. Default `$BATCHWATCH_URL` else `https://batchwatch.dev`.
    Options& base_url(const std::string& v) { base_url_ = v; base_url_set_ = true; return *this; }

    // Seconds per HTTP call. Default `$BATCHWATCH_TIMEOUT` else `2.0`.
    Options& timeout(double secs) { timeout_ = secs; timeout_set_ = true; return *this; }

    // `false` makes every network call a no-op.
    Options& enabled(bool v) { enabled_ = v; return *this; }

    // A debug logger for swallowed errors.
    Options& logger(Logger f) { logger_ = std::move(f); return *this; }

    // Path to the spool file.
    Options& spool(const std::string& path) { spool_ = path; spool_choice_ = SpoolChoice::Path; return *this; }

    // Turn spooling off regardless of everything else.
    Options& spool_disabled() { spool_choice_ = SpoolChoice::Off; return *this; }

private:
    friend class Batchwatch;
    enum class SpoolChoice { Unset, Off, Path };

    std::string token_;
    bool token_set_ = false;
    std::string base_url_;
    bool base_url_set_ = false;
    double timeout_ = 0.0;
    bool timeout_set_ = false;
    bool enabled_ = true;
    Logger logger_;
    std::string spool_;
    SpoolChoice spool_choice_ = SpoolChoice::Unset;
};

// Query for advice() / should_batch(). Build with `Advice()` and chain the
// fields. `output_tokens` is omitted when it is not set - never send it as 0
// unless you mean 0.
class Advice {
public:
    Advice() = default;
    Advice& max_wait(const std::string& v) { max_wait_ = v; max_wait_set_ = true; return *this; }
    Advice& provider(const std::string& v) { provider_ = v; return *this; }
    Advice& risk(const std::string& v) { risk_ = v; return *this; }
    Advice& input_tokens(std::uint64_t v) { input_tokens_ = OptToken::of(v); return *this; }
    Advice& output_tokens(std::uint64_t v) { output_tokens_ = OptToken::of(v); return *this; }
    Advice& max_tokens(std::uint64_t v) { max_tokens_ = OptToken::of(v); return *this; }
    // The value should_batch() returns when we cannot answer. Default false
    // = "run it synchronously".
    Advice& fallback(bool v) { fallback_ = v; return *this; }

private:
    friend class Batchwatch;
    std::string max_wait_;
    bool max_wait_set_ = false;
    std::string provider_;
    std::string risk_;
    OptToken input_tokens_;
    OptToken output_tokens_;
    OptToken max_tokens_;
    bool fallback_ = false;
};

// Setup for a measurement. `input_tokens` is optional, so an unknown count
// becomes `null` on the wire.
class TrackOpts {
public:
    TrackOpts() = default;
    TrackOpts& provider(const std::string& v) { provider_ = v; return *this; }
    TrackOpts& mode(const std::string& v) { mode_ = v; return *this; }
    TrackOpts& requests(std::uint64_t v) { requests_ = v; return *this; }
    TrackOpts& input_tokens(std::uint64_t v) { input_tokens_ = OptToken::of(v); return *this; }
    TrackOpts& endpoint(const std::string& v) { endpoint_ = v; endpoint_set_ = true; return *this; }

private:
    friend class Batchwatch;
    friend class Tracking;
    std::string provider_ = "openai";
    std::string mode_ = "batch";
    std::uint64_t requests_ = 1;
    OptToken input_tokens_;
    std::string endpoint_;
    bool endpoint_set_ = false;
};

// Close-out setup. `output_tokens` is optional: leave it unset when you do not
// know it, so it is sent as `null`, never 0. Use `output_tokens(0)` for an
// explicit zero.
class DoneOpts {
public:
    DoneOpts() = default;
    DoneOpts& output_tokens(std::uint64_t v) { output_tokens_ = OptToken::of(v); return *this; }
    DoneOpts& status(const std::string& v) { status_ = v; return *this; }
    DoneOpts& ttfb_ms(std::uint64_t v) { ttfb_ms_ = OptToken::of(v); return *this; }

private:
    friend class Batchwatch;
    friend class Tracking;
    OptToken output_tokens_;
    std::string status_ = "completed";
    OptToken ttfb_ms_;
};

class Tracking;
class BatchJob;
struct BatchOpts;

// Query for subscribe(). Build with `SubscribeOpts()` and chain the fields -
// C++ has no keyword arguments, so a small builder gives the same readability as
// Python's. Only the fields that are set reach the POST body: an unset
// `secret`/`providers`/`models`/`min_severity` is simply not sent, exactly like
// the Python client, which builds the body only from the non-None values.
class SubscribeOpts {
public:
    SubscribeOpts() = default;
    // `secret` applies only to webhook: omit it and the server mints one and
    // returns the plaintext ONCE in the response's `secret`.
    SubscribeOpts& secret(const std::string& v) { secret_ = v; secret_set_ = true; return *this; }
    // Comma-strings, or omit for all.
    SubscribeOpts& providers(const std::string& v) { providers_ = v; providers_set_ = true; return *this; }
    SubscribeOpts& models(const std::string& v) { models_ = v; models_set_ = true; return *this; }
    // "degraded" or "severe".
    SubscribeOpts& min_severity(const std::string& v) { min_severity_ = v; min_severity_set_ = true; return *this; }

private:
    friend class Batchwatch;
    std::string secret_;
    bool secret_set_ = false;
    std::string providers_;
    bool providers_set_ = false;
    std::string models_;
    bool models_set_ = false;
    std::string min_severity_;
    bool min_severity_set_ = false;
};

// The advice we gave for a model, stored for the later completion (#101). A
// missing deadline/percentile is `has_*=false` and is not attached (rule #30).
struct RecordedAdvice {
    bool acted_verdict = false;
    bool has_deadline = false;
    double deadline_s = 0.0;
    bool has_p50 = false;
    double quoted_p50_s = 0.0;
    bool has_p90 = false;
    double quoted_p90_s = 0.0;

    // The fields that may be attached to a completion: only the set ones, never
    // an invented zero.
    json::Pairs outcome_fields() const {
        json::Pairs out;
        out.emplace_back("acted_verdict", json::Value::boolean(acted_verdict));
        if (has_deadline) {
            out.emplace_back("deadline_s", json::Value::real(deadline_s));
        }
        if (has_p50) {
            out.emplace_back("quoted_p50_s", json::Value::real(quoted_p50_s));
        }
        if (has_p90) {
            out.emplace_back("quoted_p90_s", json::Value::real(quoted_p90_s));
        }
        return out;
    }
};

// The client. Every submission is non-blocking and fails open. Hold it as a
// `shared_ptr<Batchwatch>` (via `create`), so the background threads can keep it
// alive.
class Batchwatch : public std::enable_shared_from_this<Batchwatch> {
public:
    // Build a client. `enabled` is true by default.
    static std::shared_ptr<Batchwatch> create(const Options& o);

    ~Batchwatch();

    // Whether spooling is active (a token is present and a path is chosen).
    bool spool_active() const { return spool_ != nullptr; }
    bool enabled() const { return enabled_; }
    const std::string& token() const { return token_; }

    // Wait for outstanding submissions. Call it before the process exits.
    void flush();

    // What the queue is doing right now, or a null-Value if we cannot say.
    json::Value wait_now(const std::string& model,
                         const std::string& provider = "openai",
                         const std::string& mode = "batch");

    // The whole verdict. Returns a null-Value if we cannot answer.
    //
    // `output_tokens` is usually UNKNOWN at this point - the model decides them.
    // The default is therefore absence, not zero. Sending zero would make the
    // server compute the saving on zero output, and output costs five to six
    // times as much as input: the answer would be systematically too low,
    // without anyone being able to see it. If you know a ceiling, send
    // `max_tokens`.
    json::Value advice(const std::string& model, const Advice& a);

    // true/false. On any doubt you get your default (`a.fallback`) back.
    //
    // We never guess on the caller's behalf: if we cannot answer, the caller
    // gets its own predetermined value. This is the ONLY synchronous call in the
    // client.
    bool should_batch(const std::string& model, const Advice& a);

    // Measure one call. The submission happens in the background; returns right
    // away. Close the measurement with Tracking::done.
    std::shared_ptr<Tracking> track(const std::string& model,
                                    const TrackOpts& opts);

    // Send everything waiting on disk. Returns the number accepted. Synchronous
    // and safe to call from a shutdown hook. Never throws.
    std::size_t flush_spool();
    std::size_t flush_spool(double timeout_s);

    // The measurements THIS key has contributed. Requires a key.
    //
    // `GET /v1/calls/mine` is the only readback there is: there is no route to a
    // single call by id, and none to anyone else's rows. Use it to verify a
    // measurement landed after track() / flush_spool(). Returns the server's row
    // verbatim: {"label","count","next","calls":[...],"note"}. `next` is a
    // ready-made relative URL for the following page (null on the last), keyed on
    // `started_server` so a walk cannot skip a row that arrives mid-walk.
    //
    // `after` is unix seconds: only rows with `started_server` strictly greater
    // come back; 0 means "unset" (the first page). `limit` is rows per page,
    // clamped server-side to 1-1000 (default 500); 0 means "unset". Only the
    // set params reach the query.
    //
    // Unlike the measurement path this does NOT fail open: the route is per-key,
    // so without one we throw BatchwatchAuthError rather than pretend.
    json::Value my_calls(long after = 0, long limit = 0);

    // THIS key's tier, contribution status and quota. Requires a key.
    //
    // `GET /v1/keys/current` returns the row verbatim: {"label","tier",
    // "contributing","recent_measurements","required","window_days",
    // "delayed_by_s","live","quota":{...}}. Like my_calls() this does NOT fail
    // open: without a key there is no key to describe, so we throw
    // BatchwatchAuthError.
    json::Value key_status();

    // ---------------------------------------------------------- subscription

    // Subscribe to outcome alerts for THIS key. Returns the created row.
    //
    // `channel` is "webhook" or "slack", `target` an https-URL. On webhook, omit
    // `SubscribeOpts::secret` and the server makes one itself and returns the
    // plaintext ONCE in the reply's `secret` - read it here and configure your
    // receiver, it never comes again. `providers`/`models` are comma-strings (or
    // omit = all); `min_severity` is "degraded" or "severe". Only the fields you
    // set reach the body.
    //
    // Unlike the measurement path, this does NOT fail open: subscribing is an
    // explicit action against a per-key route, so without a key we throw
    // BatchwatchAuthError rather than silently pretend.
    json::Value subscribe(const std::string& channel, const std::string& target,
                          const SubscribeOpts& opts = SubscribeOpts());

    // THIS key's active subscriptions, as a JSON array. Never the secret. The
    // server wraps them in {"subscriptions": [...]}; this unwraps and returns the
    // array itself. Requires a key (throws BatchwatchAuthError without one).
    json::Value subscriptions();

    // Revoke one of your OWN subscriptions by numeric id. Returns the response.
    // Requires a key (throws BatchwatchAuthError without one).
    json::Value unsubscribe(long sub_id);

    // ------------------------------------------------------------- job (#178)

    // A high-level batch job: deadline guard (#178) + poll loop (#179) + partial
    // completion (#180).
    //
    // The epic's promise: *we take the callable, never the payload*. You give the
    // job the batch-create callable (via BatchJob::submit) and the synchronous
    // fallback (BatchOpts::on_deadline), and it runs them, watches the deadline,
    // polls the batch, and hands back a result. We never see or construct the
    // provider payload, exactly as with track().
    //
    // The poll loop is BLOCKING by design (std::this_thread::sleep_for): C++ has
    // no async runtime in std, so BatchJob::result() blocks the calling thread,
    // exactly like the Python client's result(). For a caller driving its own
    // loop, BatchJob::poll_once() steps the state machine one non-blocking step at
    // a time.
    //
    // Returns a BatchJob by value; hold it and call submit() then result(). See
    // job.hpp for the full contract and the cadence knobs on BatchOpts.
    BatchJob batch(const std::string& model, const BatchOpts& opts);

private:
    friend class Tracking;
    friend class BatchJob;

    // Report a deadline-guard outcome down the existing #101 accuracy path (used
    // by BatchJob). Seeds the same per-model advice slot should_batch writes and
    // emits a completion through the SAME track() path - no second reporter, no
    // new route. `has_deadline`/`deadline_s` carry the guard's deadline; a
    // completion in time carries acted_verdict=true, a fallback false.
    void record_job_outcome(const std::string& model, const std::string& provider,
                            bool acted_verdict, bool has_deadline,
                            double deadline_s);

    Batchwatch() = default;

    // One HTTP call. `ok` is set false on error - only the public methods
    // swallow. The reply is parsed into an object (null-Value on empty body).
    // `idem` is an optional Idempotency-Key on the write paths (#30); empty =>
    // no header.
    json::Value call(const std::string& path, const std::string& method,
                     const json::Value* body, double timeout_s, bool& ok,
                     const std::string& idem = std::string());

    // Run `fn` on a detached background thread. Errors are swallowed.
    void background(std::function<void(std::shared_ptr<Batchwatch>)> fn);

    // Called from the background thread AFTER a successful call - so we know the
    // network is up right now. At most once a minute.
    void maybe_drain_spool();

    // Store a FINISHED measurement that could not be delivered.
    void spool_measurement(const Record& body);

    // Store the advice we just gave for THIS model (#101). Only numbers and our
    // own decision end up here - no user data.
    void remember_advice(const std::string& model, bool acted_verdict,
                         const Advice& a, const json::Value& reply);

    // The latest advice for a model. `found` tells whether there was one. Used
    // by Tracking when a measurement is closed.
    RecordedAdvice recall_advice(const std::string& model, bool& found);

    void log(const std::string& msg) const { if (logger_) logger_(msg); }

    // Throw clearly if there is no key. The per-key read routes have nothing to
    // answer without one, so they do not fail open - they raise.
    void require_key(const char* action) const;

    std::string token_;
    std::string base_;
    double timeout_ = 2.0;
    bool enabled_ = true;
    Logger logger_;
    std::shared_ptr<Spool> spool_;

    // Background threads, so flush() can wait for them. Cleaned up as we go.
    std::mutex threads_lock_;
    std::vector<std::thread> threads_;

    // Last self-drain of the spool. Guards once-per-minute.
    std::mutex spool_last_lock_;
    double spool_last_ = 0.0;
    bool spool_last_set_ = false;

    // Last advice per model (#101). When should_batch answers, we store here
    // what we recommended + the quoted percentiles, so the NEXT completion for
    // the same model can attach them. The correlation is a documented
    // approximation: latest-advice-per-model, not per-job.
    std::mutex advice_lock_;
    std::map<std::string, RecordedAdvice> advice_;
};

// Shared state for one measurement in flight. The `id` from the start call is
// landed by the background thread; the completion waits briefly for it.
struct TrackShared {
    std::mutex id_lock;
    std::string id;
    bool id_set = false;

    std::mutex ready_lock;
    std::condition_variable ready_cv;
    bool ready = false;

    std::atomic<bool> finished{false};
};

// Handle for one measurement in flight. Returned by Batchwatch::track. Safe to
// call done() from any thread; done() is idempotent. Hold it as a shared_ptr.
class Tracking {
public:
    // Update the token count when it is first known after the submission.
    void started(std::uint64_t input_tokens);

    // Close the measurement. Safe to call more than once; only the first call
    // does anything.
    //
    // `output_tokens` becomes `null` when it is not set. It is never defaulted
    // to zero: zero is a measurement, absence is not, and the server prices them
    // differently on purpose.
    void done(const DoneOpts& opts = DoneOpts());

    // Record the job as not completed. An unfinished wait is not a wait.
    void failed(const std::string& status = "failed");

private:
    friend class Batchwatch;
    Tracking() = default;
    static std::shared_ptr<Tracking> start(std::shared_ptr<Batchwatch> bw,
                                           const std::string& model,
                                           const TrackOpts& opts);
    void signal_ready();

    std::shared_ptr<Batchwatch> bw_;
    // The base body (provider/model/mode/requests/endpoint) in fixed order.
    json::Pairs body_;
    std::mutex input_lock_;
    OptToken input_tokens_;
    double t0_ = 0.0;
    std::shared_ptr<TrackShared> shared_;
};

// Shortcut that uses a shared default client, to get started quickly.
std::shared_ptr<Tracking> track(const std::string& model,
                                const TrackOpts& opts = TrackOpts());

}  // namespace batchwatch

// The high-level batch job. Included AFTER Batchwatch is fully defined (job.hpp
// only forward-declares Batchwatch), so a caller that includes client.hpp has
// the complete BatchJob / BatchResult / BatchOpts types that bw->batch(...)
// returns and uses - exactly as importing the Python client gives you bw.batch.
#include "batchwatch/job.hpp"

#endif  // BATCHWATCH_CLIENT_HPP
