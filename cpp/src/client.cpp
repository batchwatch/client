// Implementering af batchwatch-klienten. Se client.hpp for de to regler der
// former den (fejler aldrig opad; sender aldrig indhold) og for API'et.
#include "batchwatch/client.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <utility>

namespace batchwatch {

namespace {

// URL-encode en query-vaerdi (percent-encoding af alt der ikke er et
// uforbeholdent tegn). Hand-rullet, saa vi holder os til std.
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

    // Token: eksplicit, ellers $BATCHWATCH_TOKEN. Tom streng => ingen token.
    if (o.token_set_) {
        bw->token_ = o.token_;
    } else {
        const char* env = std::getenv("BATCHWATCH_TOKEN");
        bw->token_ = env ? std::string(env) : std::string();
    }
    if (bw->token_.empty()) {
        bw->token_.clear();
    }

    // Base-URL: eksplicit, ellers standard. Trim efterstillede '/'.
    std::string base = o.base_url_set_ ? o.base_url_ : fields::standard_url();
    while (!base.empty() && base.back() == '/') {
        base.pop_back();
    }
    bw->base_ = base;

    double to = o.timeout_set_ ? o.timeout_ : fields::standard_timeout();
    bw->timeout_ = (to > 0.0) ? to : 2.0;

    bw->enabled_ = o.enabled_;
    bw->logger_ = o.logger_;

    // Sti: Unset -> default; Off -> fra; Path -> den oplyste sti.
    bool have_path = false;
    std::string sti;
    switch (o.spool_choice_) {
        case Options::SpoolChoice::Unset:
            sti = fields::standard_spool(have_path);
            break;
        case Options::SpoolChoice::Off:
            have_path = false;
            break;
        case Options::SpoolChoice::Path:
            sti = o.spool_;
            have_path = true;
            break;
    }

    // Uden noegle kan /v1/calls/complete ikke tage imod, saa en spoolfil ville
    // aldrig kunne sendes. Saa lader vi vaere med at skrive den.
    if (have_path && !bw->token_.empty()) {
        bw->spool_ = std::make_shared<Spool>(sti);
        Logger lg = bw->logger_;
        if (lg) {
            bw->spool_->set_logger([lg](const std::string& m) { lg(m); });
        }
    } else {
        if (have_path && bw->token_.empty()) {
            bw->log(
                "batchwatch: ingen token - spool slaaet fra "
                "(/v1/calls/complete kraever en noegle)");
        }
        bw->spool_ = nullptr;
    }

    return bw;
}

Batchwatch::~Batchwatch() {
    // Vent paa udestaaende afsendelser saa en detached traad ikke roerer et
    // doedt objekt. shared_from_this holder os i live saa laenge en traad
    // koerer, saa naar destruktoren naas, er de allerede faerdige - men vi
    // joiner for en sikkerheds skyld hvad der maatte vaere tilbage.
    flush();
}

json::Value Batchwatch::call(const std::string& path, const std::string& method,
                             const json::Value* body, double timeout_s,
                             bool& ok) {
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
        http::request(method, url, data, has_body, token_, ua, to);
    if (!res.ok) {
        ok = false;
        return json::Value::null();
    }
    if (res.response.status < 200 || res.response.status >= 300) {
        ok = false;  // ikke-2xx behandles som fejl (som Rust-klienten)
        return json::Value::null();
    }
    ok = true;
    // Tom krop -> null-Value; ellers parses til et objekt.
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
    // Ryd op i faerdige traade (join dem der er faerdige) saa listen ikke
    // vokser uden ende. En joinable traad hvis funktion er faerdig joiner
    // hurtigt; men vi kan ikke billigt vide om den er faerdig, saa vi lader
    // flush() om oprydningen og gemmer bare handles her.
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
            log("batchwatch wait fejlede");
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
        log("batchwatch advice fejlede");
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
    bool svar = fallback;
    const json::Value* verdict = r.get("verdict");
    if (verdict && verdict->as_str()) {
        const std::string& v = *verdict->as_str();
        if (v == "run_batch") {
            svar = true;
        } else if (v == "run_sync" || v == "batch_at") {
            svar = false;
        }
    }
    husk_raad(model, svar, a, r);
    return svar;
}

namespace {
// Laes et numerisk felt fra serverens svar som double. Returnerer true + saetter
// `out` hvis feltet findes og er et tal (Int eller Float); ellers false, saa en
// manglende percentil udelades i stedet for at opfinde et nul (regel #30).
bool read_number(const json::Value& svar, const char* navn, double& out) {
    const json::Value* v = svar.get(navn);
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

void Batchwatch::husk_raad(const std::string& model, bool acted_verdict,
                           const Advice& a, const json::Value& svar) {
    Raad r;
    r.acted_verdict = acted_verdict;
    if (a.max_wait_set_) {
        double sek = 0.0;
        if (fields::sekunder(a.max_wait_, sek)) {
            r.has_deadline = true;
            r.deadline_s = sek;
        }
    }
    double p = 0.0;
    if (read_number(svar, "p50_s", p)) {
        r.has_p50 = true;
        r.quoted_p50_s = p;
    }
    if (read_number(svar, "p90_s", p)) {
        r.has_p90 = true;
        r.quoted_p90_s = p;
    }
    std::lock_guard<std::mutex> g(raad_lock_);
    raad_[model] = r;
}

Raad Batchwatch::hent_raad(const std::string& model, bool& found) {
    std::lock_guard<std::mutex> g(raad_lock_);
    auto it = raad_.find(model);
    if (it == raad_.end()) {
        found = false;
        return Raad();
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
    std::vector<Record> poster = spool_->take();
    if (poster.empty()) {
        return 0;
    }
    double to = timeout_s;
    if (to <= 0.0) {
        to = (timeout_ > 10.0) ? timeout_ : 10.0;
    }

    std::size_t sendt = 0;
    std::vector<Record> rest = std::move(poster);
    std::size_t idx = 0;
    while (idx < rest.size()) {
        std::size_t n = std::min(fields::MAX_BATCH, rest.size() - idx);
        json::Array arr;
        arr.reserve(n);
        for (std::size_t k = 0; k < n; ++k) {
            arr.push_back(json::Value::object(rest[idx + k]));
        }
        json::Value body = json::Value::array(std::move(arr));

        bool ok = false;
        json::Value r = call("/v1/calls/complete", "POST", &body, to, ok);
        if (!ok) {
            log("batchwatch: spool kunne ikke sendes");
            // Gruppen der fejlede bliver liggende sammen med resten.
            std::vector<Record> keep(rest.begin() + idx, rest.end());
            spool_->keep(keep);
            return sendt;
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
                        " spoolede maalinger blev afvist og er droppet");
                }
            }
        }
        sendt += static_cast<std::size_t>(accepted);
        idx += n;
    }
    spool_->keep(std::vector<Record>());
    log("batchwatch: " + std::to_string(sendt) + " spoolede maalinger sendt");
    return sendt;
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

void Batchwatch::spool_measurement(const Record& krop) {
    if (spool_) {
        spool_->append(krop);
    } else {
        log("batchwatch: maalingen gik tabt (ingen spool)");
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

    t->krop_.emplace_back("provider", json::Value::str(opts.provider_));
    t->krop_.emplace_back("model", json::Value::str(model));
    t->krop_.emplace_back("mode", json::Value::str(opts.mode_));
    t->krop_.emplace_back(
        "requests",
        json::Value::integer(static_cast<std::int64_t>(opts.requests_)));
    t->krop_.emplace_back("endpoint", endpoint);

    if (!bw->enabled_) {
        t->signal_ready();  // intet at vente paa
        return t;
    }

    // Byg start-kroppen NU, paa kalderens traad, saa tidsstemplet er den
    // rigtige afsendelsestid.
    json::Pairs start_body = t->krop_;
    start_body.emplace_back("input_tokens", t->input_tokens_.to_json());
    start_body.emplace_back("started_at", json::Value::str(fields::iso(t->t0_)));
    json::Pairs start_clean = fields::rens(std::move(start_body));

    std::shared_ptr<TrackShared> shared = t->shared_;
    bw->background([shared, start_clean](std::shared_ptr<Batchwatch> bw) {
        json::Value body = json::Value::object(start_clean);
        bool ok = false;
        json::Value r = bw->call("/v1/calls", "POST", &body, 0.0, ok);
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
            // Signaler foer selv-toemningen, saa afslutningen ikke venter.
            {
                std::lock_guard<std::mutex> g(shared->ready_lock);
                shared->ready = true;
            }
            shared->ready_cv.notify_all();
            bw->maybe_drain_spool();
        } else {
            if (!ok) {
                bw->log("batchwatch utilgaengelig");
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
        return;  // allerede afsluttet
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
    json::Pairs krop = krop_;
    std::shared_ptr<TrackShared> shared = shared_;

    // Udfaldsmaalingen (#101): det seneste raad for DENNE model, haeftet paa
    // afslutningen. Intet raad -> tomt -> felterne udelades helt.
    std::string model;
    for (const auto& kv : krop) {
        if (kv.first == "model" && kv.second.as_str()) {
            model = *kv.second.as_str();
            break;
        }
    }
    bool har_raad = false;
    Raad raad = bw_->hent_raad(model, har_raad);
    json::Pairs raad_felter = har_raad ? raad.udfaldsfelter() : json::Pairs();

    bw_->background([=](std::shared_ptr<Batchwatch> bw) {
        // Vent kort paa at id'et lander fra start-kaldet.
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

        // Den fulde krop til /v1/calls/complete-fald-tilbage og spool.
        json::Pairs full = krop;
        full.emplace_back("input_tokens", input_tokens.to_json());
        full.emplace_back("output_tokens", output_tokens.to_json());
        full.emplace_back("status", json::Value::str(status));
        full.emplace_back("started_at", json::Value::str(fields::iso(t0)));
        full.emplace_back("ended_at", json::Value::str(fields::iso(end)));
        full.emplace_back("ttfb_ms", ttfb_ms.to_json());
        for (const auto& kv : raad_felter) {
            full.emplace_back(kv.first, kv.second);
        }
        json::Pairs full_clean = fields::rens(std::move(full));

        if (have_id) {
            json::Pairs patch;
            patch.emplace_back("status", json::Value::str(status));
            patch.emplace_back("output_tokens", output_tokens.to_json());
            patch.emplace_back("ttfb_ms", ttfb_ms.to_json());
            patch.emplace_back("ended_at", json::Value::str(fields::iso(end)));
            for (const auto& kv : raad_felter) {
                patch.emplace_back(kv.first, kv.second);
            }
            json::Pairs patch_clean = fields::rens(std::move(patch));
            json::Value patch_body = json::Value::object(patch_clean);
            bool ok = false;
            bw->call("/v1/calls/" + id, "PATCH", &patch_body, 0.0, ok);
            if (ok) {
                return;
            }
            // Serveren har allerede starten. En spoolet genindsendelse kan
            // derfor give en dublet hvis PATCH'en naaede frem alligevel -
            // valgt med vilje: en dublet kan ses i datasaettet, en tabt maaling
            // kan ikke.
            bw->log("batchwatch: PATCH fejlede - spooler");
            bw->spool_measurement(full_clean);
            return;
        }

        // Start-kaldet naaede aldrig frem. Send hele maalingen paa een gang i
        // stedet for at tabe den.
        json::Value complete_body = json::Value::object(full_clean);
        bool ok = false;
        bw->call("/v1/calls/complete", "POST", &complete_body, 0.0, ok);
        if (!ok) {
            bw->log("batchwatch: complete fejlede - spooler");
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
