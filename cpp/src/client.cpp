// Implementation of the batchwatch client. See client.hpp for the two rules
// that shape it (never fails upward; never sends content) and for the API.
#include "batchwatch/client.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <utility>

namespace batchwatch {

namespace {

// URL-encode a query value (percent-encoding everything that is not an
// unreserved character). Hand-rolled, so we stay within std.
std::string enc(const std::string& s) {
    static const char* hex = "0123456789ABCDEF";
    std::string out;
    out.reserve(s.size());
    for (unsigned char b : s) {
        if ((b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') ||
            (b >= '0' && b <= '9') || b == '-' || b == '_' || b == '.' ||
            b == '~') {
            out.push_back(static_cast<char>(b));
        } else {
            out.push_back('%');
            out.push_back(hex[(b >> 4) & 0xF]);
            out.push_back(hex[b & 0xF]);
        }
    }
    return out;
}

double monotonic_s() {
    auto now = std::chrono::steady_clock::now().time_since_epoch();
    return std::chrono::duration<double>(now).count();
}

}  // namespace

// ------------------------------------------------------------------ Batchwatch

std::shared_ptr<Batchwatch> Batchwatch::create(const Options& o) {
    std::shared_ptr<Batchwatch> bw(new Batchwatch());

    // Token: explicit, else $BATCHWATCH_TOKEN. Empty string => no token.
    if (o.token_set_) {
        bw->token_ = o.token_;
    } else {
        const char* env = std::getenv("BATCHWATCH_TOKEN");
        bw->token_ = env ? std::string(env) : std::string();
    }
    if (bw->token_.empty()) {
        bw->token_.clear();
    }

    // Base URL: explicit, else the default. Trim trailing '/'.
    std::string base = o.base_url_set_ ? o.base_url_ : fields::default_url();
    while (!base.empty() && base.back() == '/') {
        base.pop_back();
    }
    bw->base_ = base;

    double to = o.timeout_set_ ? o.timeout_ : fields::default_timeout();
    bw->timeout_ = (to > 0.0) ? to : 2.0;

    bw->enabled_ = o.enabled_;
    bw->logger_ = o.logger_;

    // Path: Unset -> default; Off -> off; Path -> the given path.
    bool have_path = false;
    std::string spool_path;
    switch (o.spool_choice_) {
        case Options::SpoolChoice::Unset:
            spool_path = fields::default_spool(have_path);
            break;
        case Options::SpoolChoice::Off:
            have_path = false;
            break;
        case Options::SpoolChoice::Path:
            spool_path = o.spool_;
            have_path = true;
            break;
    }

    // Without a key /v1/calls/complete cannot accept, so a spool file could
    // never be sent. So we do not write it.
    if (have_path && !bw->token_.empty()) {
        bw->spool_ = std::make_shared<Spool>(spool_path);
        Logger lg = bw->logger_;
        if (lg) {
            bw->spool_->set_logger([lg](const std::string& m) { lg(m); });
        }
    } else {
        if (have_path && bw->token_.empty()) {
            bw->log(
                "batchwatch: no token - spool disabled "
                "(/v1/calls/complete requires a key)");
        }
        bw->spool_ = nullptr;
    }

    return bw;
}

Batchwatch::~Batchwatch() {
    // Wait for outstanding submissions so a detached thread does not touch a
    // dead object. shared_from_this keeps us alive as long as a thread is
    // running, so by the time the destructor is reached they are already done -
    // but we join whatever might be left just to be safe.
    flush();
}

json::Value Batchwatch::call(const std::string& path, const std::string& method,
                             const json::Value* body, double timeout_s,
                             bool& ok, const std::string& idem) {
    double to = (timeout_s > 0.0) ? timeout_s : timeout_;
    std::string data;
    bool has_body = false;
    if (body != nullptr) {
        data = json::write(*body);
        has_body = true;
    }
    std::string ua = std::string("batchwatch-cpp/") + fields::VERSION;
    std::string url = base_ + path;

    http::Result res =
        http::request(method, url, data, has_body, token_, ua, idem, to);
    if (!res.ok) {
        ok = false;
        return json::Value::null();
    }
    if (res.response.status < 200 || res.response.status >= 300) {
        ok = false;  // non-2xx is treated as an error (like the Rust client)
        return json::Value::null();
    }
    ok = true;
    // Empty body -> null-Value; otherwise parsed into an object.
    return json::read_object(res.response.body);
}

void Batchwatch::background(
    std::function<void(std::shared_ptr<Batchwatch>)> fn) {
    if (!enabled_) {
        return;
    }
    std::shared_ptr<Batchwatch> me = shared_from_this();
    std::thread t([me, fn]() { fn(me); });

    std::lock_guard<std::mutex> guard(threads_lock_);
    // Clean up finished threads (join the ones that are done) so the list does
    // not grow without end. A joinable thread whose function is done joins
    // quickly; but we cannot cheaply know whether it is done, so we leave the
    // cleanup to flush() and just store handles here.
    threads_.push_back(std::move(t));
}

void Batchwatch::flush() {
    std::vector<std::thread> handles;
    {
        std::lock_guard<std::mutex> guard(threads_lock_);
        handles.swap(threads_);
    }
    for (std::thread& h : handles) {
        if (h.joinable()) {
            h.join();
        }
    }
}

json::Value Batchwatch::wait_now(const std::string& model,
                                 const std::string& provider,
                                 const std::string& mode) {
    std::string prov = provider.empty() ? "openai" : provider;
    std::string md = mode.empty() ? "batch" : mode;
    std::string q = "/v1/wait?provider=" + enc(prov) + "&model=" + enc(model) +
                    "&mode=" + enc(md);
    bool ok = false;
    json::Value r = call(q, "GET", nullptr, 0.0, ok);
    if (!ok || r.is_null()) {
        if (!ok) {
            log("batchwatch wait failed");
        }
        return json::Value::null();
    }
    const json::Value* verdict = r.get("verdict");
    if (verdict && verdict->as_str() &&
        *verdict->as_str() == "insufficient_data") {
        return json::Value::null();
    }
    return r;
}

json::Value Batchwatch::advice(const std::string& model, const Advice& a) {
    std::string provider = a.provider_.empty() ? "openai" : a.provider_;
    std::string risk = a.risk_.empty() ? "p90" : a.risk_;
    std::string q = "/v1/should-i-batch?provider=" + enc(provider) +
                    "&model=" + enc(model) + "&risk=" + enc(risk);
    if (a.input_tokens_.has_value()) {
        q += "&input_tokens=" + std::to_string(a.input_tokens_.value());
    }
    if (a.output_tokens_.has_value()) {
        q += "&output_tokens=" + std::to_string(a.output_tokens_.value());
    }
    if (a.max_tokens_.has_value()) {
        q += "&max_tokens=" + std::to_string(a.max_tokens_.value());
    }
    if (a.max_wait_set_) {
        q += "&max_wait=" + enc(a.max_wait_);
    }
    bool ok = false;
    json::Value r = call(q, "GET", nullptr, 0.0, ok);
    if (!ok) {
        log("batchwatch advice failed");
        return json::Value::null();
    }
    return r;
}

bool Batchwatch::should_batch(const std::string& model, const Advice& a) {
    bool fallback = a.fallback_;
    json::Value r = advice(model, a);
    if (r.is_null()) {
        return fallback;
    }
    bool reply = fallback;
    const json::Value* verdict = r.get("verdict");
    if (verdict && verdict->as_str()) {
        const std::string& v = *verdict->as_str();
        if (v == "run_batch") {
            reply = true;
        } else if (v == "run_sync" || v == "batch_at") {
            reply = false;
        }
    }
    remember_advice(model, reply, a, r);
    return reply;
}

namespace {
// Read a numeric field from the server's reply as a double. Returns true + sets
// `out` if the field is present and is a number (Int or Float); else false, so a
// missing percentile is omitted rather than inventing a zero (rule #30).
bool read_number(const json::Value& reply, const char* name, double& out) {
    const json::Value* v = reply.get(name);
    if (!v) {
        return false;
    }
    if (v->type() == json::Type::Float) {
        out = v->as_double();
        return true;
    }
    std::int64_t n = 0;
    if (v->type() == json::Type::Int && v->as_i64(n)) {
        out = static_cast<double>(n);
        return true;
    }
    return false;
}
}  // namespace

void Batchwatch::remember_advice(const std::string& model, bool acted_verdict,
                                 const Advice& a, const json::Value& reply) {
    RecordedAdvice r;
    r.acted_verdict = acted_verdict;
    if (a.max_wait_set_) {
        double secs = 0.0;
        if (fields::parse_seconds(a.max_wait_, secs)) {
            r.has_deadline = true;
            r.deadline_s = secs;
        }
    }
    double p = 0.0;
    if (read_number(reply, "p50_s", p)) {
        r.has_p50 = true;
        r.quoted_p50_s = p;
    }
    if (read_number(reply, "p90_s", p)) {
        r.has_p90 = true;
        r.quoted_p90_s = p;
    }
    std::lock_guard<std::mutex> g(advice_lock_);
    advice_[model] = r;
}

RecordedAdvice Batchwatch::recall_advice(const std::string& model, bool& found) {
    std::lock_guard<std::mutex> g(advice_lock_);
    auto it = advice_.find(model);
    if (it == advice_.end()) {
        found = false;
        return RecordedAdvice();
    }
    found = true;
    return it->second;
}

std::shared_ptr<Tracking> Batchwatch::track(const std::string& model,
                                            const TrackOpts& opts) {
    return Tracking::start(shared_from_this(), model, opts);
}

std::size_t Batchwatch::flush_spool() { return flush_spool(0.0); }

std::size_t Batchwatch::flush_spool(double timeout_s) {
    if (!spool_ || !enabled_) {
        return 0;
    }
    std::vector<Record> records = spool_->take();
    if (records.empty()) {
        return 0;
    }
    double to = timeout_s;
    if (to <= 0.0) {
        to = (timeout_ > 10.0) ? timeout_ : 10.0;
    }

    std::size_t sent = 0;
    std::vector<Record> rest = std::move(records);
    std::size_t idx = 0;
    while (idx < rest.size()) {
        std::size_t n = std::min(fields::MAX_BATCH, rest.size() - idx);
        json::Array arr;
        arr.reserve(n);
        std::vector<json::Pairs> group;
        group.reserve(n);
        for (std::size_t k = 0; k < n; ++k) {
            group.push_back(rest[idx + k]);
            arr.push_back(json::Value::object(rest[idx + k]));
        }
        json::Value body = json::Value::array(std::move(arr));

        // The key is derived from the group itself: a replay after a crash
        // chunks the records the same way (the spool preserves the order), so
        // the key is the same and the server dedups the double write (#30).
        std::string idem = fields::idem_complete(group);
        bool ok = false;
        json::Value r = call("/v1/calls/complete", "POST", &body, to, ok, idem);
        if (!ok) {
            log("batchwatch: spool could not be sent");
            // The group that failed stays put together with the rest.
            std::vector<Record> keep(rest.begin() + idx, rest.end());
            spool_->keep(keep);
            return sent;
        }
        std::int64_t accepted = 0;
        if (!r.is_null()) {
            const json::Value* acc = r.get("accepted");
            if (acc) {
                std::int64_t tmp = 0;
                if (acc->as_i64(tmp) && tmp > 0) {
                    accepted = tmp;
                }
            }
            const json::Value* rej = r.get("rejected");
            if (rej) {
                std::int64_t rn = 0;
                if (rej->as_i64(rn) && rn > 0) {
                    log("batchwatch: " + std::to_string(rn) +
                        " spooled measurements were rejected and are dropped");
                }
            }
        }
        sent += static_cast<std::size_t>(accepted);
        idx += n;
    }
    spool_->keep(std::vector<Record>());
    log("batchwatch: " + std::to_string(sent) + " spooled measurements sent");
    return sent;
}

void Batchwatch::require_key(const char* action) const {
    if (token_.empty()) {
        throw BatchwatchAuthError(
            std::string("batchwatch: ") + action +
            " requires a key - set Options::token(...) or $BATCHWATCH_TOKEN");
    }
}

json::Value Batchwatch::my_calls(long after, long limit) {
    require_key("my_calls");
    std::string q = "/v1/calls/mine";
    // Build the query only from the params that were actually given: 0 is the
    // "unset" sentinel for both, so neither is forced onto the wire.
    char sep = '?';
    if (after > 0) {
        q += sep;
        q += "after=" + std::to_string(after);
        sep = '&';
    }
    if (limit > 0) {
        q += sep;
        q += "limit=" + std::to_string(limit);
        sep = '&';
    }
    bool ok = false;
    return call(q, "GET", nullptr, 0.0, ok);
}

json::Value Batchwatch::key_status() {
    require_key("key_status");
    bool ok = false;
    return call("/v1/keys/current", "GET", nullptr, 0.0, ok);
}

// ---------------------------------------------------------------- subscription

json::Value Batchwatch::subscribe(const std::string& channel,
                                  const std::string& target,
                                  const SubscribeOpts& opts) {
    require_key("subscribe");
    // The body is built ONLY from the fields that are set - an unset
    // secret/providers/models/min_severity is simply not sent, exactly like the
    // Python client, which builds the body only from the non-None values.
    json::Pairs body;
    body.emplace_back("channel", json::Value::str(channel));
    body.emplace_back("target", json::Value::str(target));
    if (opts.secret_set_) {
        body.emplace_back("secret", json::Value::str(opts.secret_));
    }
    if (opts.providers_set_) {
        body.emplace_back("providers", json::Value::str(opts.providers_));
    }
    if (opts.models_set_) {
        body.emplace_back("models", json::Value::str(opts.models_));
    }
    if (opts.min_severity_set_) {
        body.emplace_back("min_severity", json::Value::str(opts.min_severity_));
    }
    json::Value body_v = json::Value::object(std::move(body));
    bool ok = false;
    return call("/v1/subscriptions", "POST", &body_v, 0.0, ok);
}

json::Value Batchwatch::subscriptions() {
    require_key("subscriptions");
    bool ok = false;
    json::Value r = call("/v1/subscriptions", "GET", nullptr, 0.0, ok);
    // The server wraps the list in {"subscriptions": [...]}; unwrap and return
    // the array itself. Anything unexpected (no key, not an array) -> empty array,
    // never the secret.
    if (r.is_object()) {
        const json::Value* subs = r.get("subscriptions");
        if (subs && subs->is_array()) {
            return *subs;
        }
    }
    return json::Value::array(json::Array());
}

json::Value Batchwatch::unsubscribe(long sub_id) {
    require_key("unsubscribe");
    std::string path = "/v1/subscriptions/" + std::to_string(sub_id);
    bool ok = false;
    return call(path, "DELETE", nullptr, 0.0, ok);
}

// ------------------------------------------------------------------- job (#178)

BatchJob Batchwatch::batch(const std::string& model, const BatchOpts& opts) {
    return BatchJob(this, model, opts);
}

void Batchwatch::record_job_outcome(const std::string& model,
                                    const std::string& provider,
                                    bool acted_verdict, bool has_deadline,
                                    double deadline_s) {
    // A deadline fallback IS the server's run_sync case: "batching would have
    // missed, so running synchronously was the right call". #101 already carries
    // exactly that signal - acted_verdict + deadline_s attached to a completion.
    // So we seed the same per-model advice slot should_batch writes and emit a
    // completion through the SAME track() path - no second reporter, no new
    // route. Percentiles are omitted, not invented as zero (rule #30): the guard
    // did not quote a p90.
    {
        RecordedAdvice r;
        r.acted_verdict = acted_verdict;
        r.has_deadline = has_deadline;
        r.deadline_s = deadline_s;
        std::lock_guard<std::mutex> g(advice_lock_);
        advice_[model] = r;
    }
    auto t = track(model, TrackOpts().provider(provider).mode("batch"));
    t->done();
}

void Batchwatch::maybe_drain_spool() {
    if (!spool_) {
        return;
    }
    {
        std::lock_guard<std::mutex> guard(spool_last_lock_);
        double now = monotonic_s();
        if (spool_last_set_ &&
            (now - spool_last_) < fields::SPOOL_INTERVAL_S) {
            return;
        }
        spool_last_ = now;
        spool_last_set_ = true;
    }
    flush_spool(0.0);
}

void Batchwatch::spool_measurement(const Record& body) {
    if (spool_) {
        spool_->append(body);
    } else {
        log("batchwatch: the measurement was lost (no spool)");
    }
}

// -------------------------------------------------------------------- Tracking

std::shared_ptr<Tracking> Tracking::start(std::shared_ptr<Batchwatch> bw,
                                          const std::string& model,
                                          const TrackOpts& opts) {
    std::shared_ptr<Tracking> t(new Tracking());
    t->bw_ = bw;
    t->shared_ = std::make_shared<TrackShared>();
    t->input_tokens_ = opts.input_tokens_;
    t->t0_ = fields::now_s();

    json::Value endpoint = (opts.endpoint_set_ && !opts.endpoint_.empty())
                               ? json::Value::str(opts.endpoint_)
                               : json::Value::null();

    t->body_.emplace_back("provider", json::Value::str(opts.provider_));
    t->body_.emplace_back("model", json::Value::str(model));
    t->body_.emplace_back("mode", json::Value::str(opts.mode_));
    t->body_.emplace_back(
        "requests",
        json::Value::integer(static_cast<std::int64_t>(opts.requests_)));
    t->body_.emplace_back("endpoint", endpoint);

    if (!bw->enabled_) {
        t->signal_ready();  // nothing to wait for
        return t;
    }

    // Build the start body NOW, on the caller's thread, so the timestamp is the
    // real submission time.
    json::Pairs start_body = t->body_;
    start_body.emplace_back("input_tokens", t->input_tokens_.to_json());
    start_body.emplace_back("started_at", json::Value::str(fields::iso(t->t0_)));
    json::Pairs start_clean = fields::strip(std::move(start_body));
    // The key is derived from the start body, so it is deterministic per record.
    std::string start_idem = fields::idem_start(start_clean);

    std::shared_ptr<TrackShared> shared = t->shared_;
    bw->background([shared, start_clean, start_idem](std::shared_ptr<Batchwatch> bw) {
        json::Value body = json::Value::object(start_clean);
        bool ok = false;
        json::Value r = bw->call("/v1/calls", "POST", &body, 0.0, ok, start_idem);
        if (ok && r.is_object()) {
            const json::Value* id = r.get("id");
            if (id && id->as_str()) {
                std::lock_guard<std::mutex> g(shared->id_lock);
                shared->id = *id->as_str();
                shared->id_set = true;
            }
            const json::Value* warning = r.get("warning");
            if (warning && warning->as_str()) {
                bw->log("batchwatch: " + *warning->as_str());
            }
            // Signal before the self-drain, so the completion does not wait.
            {
                std::lock_guard<std::mutex> g(shared->ready_lock);
                shared->ready = true;
            }
            shared->ready_cv.notify_all();
            bw->maybe_drain_spool();
        } else {
            if (!ok) {
                bw->log("batchwatch unreachable");
            }
            std::lock_guard<std::mutex> g(shared->ready_lock);
            shared->ready = true;
            shared->ready_cv.notify_all();
        }
    });

    return t;
}

void Tracking::signal_ready() {
    std::lock_guard<std::mutex> g(shared_->ready_lock);
    shared_->ready = true;
    shared_->ready_cv.notify_all();
}

void Tracking::started(std::uint64_t input_tokens) {
    std::lock_guard<std::mutex> g(input_lock_);
    input_tokens_ = OptToken::of(input_tokens);
}

void Tracking::done(const DoneOpts& opts) {
    bool was_finished = shared_->finished.exchange(true);
    if (was_finished) {
        return;  // already closed
    }

    double end = fields::now_s();
    std::string status = opts.status_;
    OptToken output_tokens = opts.output_tokens_;
    OptToken ttfb_ms = opts.ttfb_ms_;
    OptToken input_tokens;
    {
        std::lock_guard<std::mutex> g(input_lock_);
        input_tokens = input_tokens_;
    }
    double t0 = t0_;
    json::Pairs body = body_;
    std::shared_ptr<TrackShared> shared = shared_;

    // The outcome measurement (#101): the latest advice for THIS model, attached
    // to the completion. No advice -> empty -> the fields are omitted entirely.
    std::string model;
    for (const auto& kv : body) {
        if (kv.first == "model" && kv.second.as_str()) {
            model = *kv.second.as_str();
            break;
        }
    }
    bool has_advice = false;
    RecordedAdvice advice = bw_->recall_advice(model, has_advice);
    json::Pairs advice_fields = has_advice ? advice.outcome_fields() : json::Pairs();

    bw_->background([=](std::shared_ptr<Batchwatch> bw) {
        // Wait briefly for the id to land from the start call.
        {
            std::unique_lock<std::mutex> lk(shared->ready_lock);
            auto deadline = std::chrono::steady_clock::now() +
                            std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                                std::chrono::duration<double>(fields::ID_WAIT_S));
            shared->ready_cv.wait_until(lk, deadline,
                                        [&]() { return shared->ready; });
        }
        std::string id;
        bool have_id = false;
        {
            std::lock_guard<std::mutex> g(shared->id_lock);
            if (shared->id_set && !shared->id.empty()) {
                id = shared->id;
                have_id = true;
            }
        }

        // The full body for the /v1/calls/complete fallback and the spool.
        json::Pairs full = body;
        full.emplace_back("input_tokens", input_tokens.to_json());
        full.emplace_back("output_tokens", output_tokens.to_json());
        full.emplace_back("status", json::Value::str(status));
        full.emplace_back("started_at", json::Value::str(fields::iso(t0)));
        full.emplace_back("ended_at", json::Value::str(fields::iso(end)));
        full.emplace_back("ttfb_ms", ttfb_ms.to_json());
        for (const auto& kv : advice_fields) {
            full.emplace_back(kv.first, kv.second);
        }
        json::Pairs full_clean = fields::strip(std::move(full));

        if (have_id) {
            json::Pairs patch;
            patch.emplace_back("status", json::Value::str(status));
            patch.emplace_back("output_tokens", output_tokens.to_json());
            patch.emplace_back("ttfb_ms", ttfb_ms.to_json());
            patch.emplace_back("ended_at", json::Value::str(fields::iso(end)));
            for (const auto& kv : advice_fields) {
                patch.emplace_back(kv.first, kv.second);
            }
            json::Pairs patch_clean = fields::strip(std::move(patch));
            json::Value patch_body = json::Value::object(patch_clean);
            bool ok = false;
            bw->call("/v1/calls/" + id, "PATCH", &patch_body, 0.0, ok);
            if (ok) {
                return;
            }
            // The server already has the start. A spooled resend can therefore
            // produce a duplicate if the PATCH did arrive after all - chosen on
            // purpose: a duplicate can be seen in the dataset, a lost
            // measurement cannot.
            bw->log("batchwatch: PATCH failed - spooling");
            bw->spool_measurement(full_clean);
            return;
        }

        // The start call never arrived. Send the whole measurement at once
        // instead of losing it. The key is derived from the measurement, so a
        // later spool replay of exactly this record carries the SAME key and is
        // deduped (#30).
        std::vector<json::Pairs> complete_group{full_clean};
        std::string complete_idem = fields::idem_complete(complete_group);
        json::Value complete_body = json::Value::object(full_clean);
        bool ok = false;
        bw->call("/v1/calls/complete", "POST", &complete_body, 0.0, ok,
                 complete_idem);
        if (!ok) {
            bw->log("batchwatch: complete failed - spooling");
            bw->spool_measurement(full_clean);
        }
    });
}

void Tracking::failed(const std::string& status) {
    std::string s = status.empty() ? "failed" : status;
    done(DoneOpts().status(s));
}

// ---------------------------------------------------------------------- track

namespace {
std::mutex g_default_lock;
std::shared_ptr<Batchwatch> g_default;
}  // namespace

std::shared_ptr<Tracking> track(const std::string& model,
                                const TrackOpts& opts) {
    std::shared_ptr<Batchwatch> bw;
    {
        std::lock_guard<std::mutex> g(g_default_lock);
        if (!g_default) {
            g_default = Batchwatch::create(Options());
        }
        bw = g_default;
    }
    return bw->track(model, opts);
}

}  // namespace batchwatch
