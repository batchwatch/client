// batchwatch-klienten.
//
// To regler former denne fil.
//
// **Den fejler aldrig opad.** Er batchwatch nede, langsom eller i stykker, maa
// kalderens batch-job ikke maerke det. Hvert netvaerkskald sker paa en
// baggrundstraad (`std::thread`, detached) med en kort read/write-timeout paa
// socket'en og en bundet connect, og hver fejl bliver slugt og sendt til den
// valgfri debug-logger. Den eneste fejl der nogensinde forlader dette modul er
// kalderens egen.
//
// **Den sender aldrig indhold.** Prompts, svar, systemprompter, tool-kald,
// filnavne - intet af det. Kroppen bygges fra en fast tilladelsesliste af
// felter: provider, model, mode, endpoint, request-antal, tokental og
// tidsstempler. Der er intet felt at putte tekst i, per konstruktion.
//
//     #include "batchwatch/client.hpp"
//     using namespace batchwatch;
//
//     auto bw = Batchwatch::create(Options().token("tk_..."));
//
//     // 1) foer du sender: hoerer det her til i koeen?
//     if (bw->should_batch("gpt-5.6-sol", Advice().max_wait("15m"))) {
//         // koe det
//     } else {
//         // koer det synkront
//     }
//
//     // 2) maal det
//     auto t = bw->track("gpt-5.6-sol", TrackOpts().input_tokens(9720));
//     // ... vent paa jobbet ...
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
#include <string>
#include <thread>
#include <vector>

#include "batchwatch/fields.hpp"
#include "batchwatch/http.hpp"
#include "batchwatch/json.hpp"
#include "batchwatch/spool.hpp"

namespace batchwatch {

// En debug-logger. Kaldes ved hver slugt fejl; intet printes ellers.
using Logger = std::function<void(const std::string&)>;

// Et valgfrit tokental: enten et tal eller "ukendt". C++17 har std::optional,
// men vi holder en lille eksplicit type saa API'et er selvforklarende og
// null-vs-0-disciplinen er synlig.
class OptToken {
public:
    OptToken() : has_(false), value_(0) {}
    OptToken(std::uint64_t v) : has_(true), value_(v) {}  // NOLINT implicit
    static OptToken none() { return OptToken(); }
    static OptToken of(std::uint64_t v) { return OptToken(v); }
    bool has_value() const { return has_; }
    std::uint64_t value() const { return value_; }
    // Til en JSON-krop: tallet, eller literal null. Hele token-pointer-
    // disciplinen bor her: none -> null, of(0) -> 0.
    json::Value to_json() const {
        return has_ ? json::Value::integer(static_cast<std::int64_t>(value_))
                    : json::Value::null();
    }

private:
    bool has_;
    std::uint64_t value_;
};

// Opsaetning af en Batchwatch-klient. Byg med `Options()` og kaed felterne paa
// - C++ har ingen navngivne argumenter, saa en lille builder giver den samme
// laesbarhed som Python's keyword-argumenter.
class Options {
public:
    Options() = default;

    // API-noeglen. Falder tilbage til `$BATCHWATCH_TOKEN`. Valgfri for at
    // maale, paakraevet for at genafspille en spool.
    Options& token(const std::string& v) { token_ = v; token_set_ = true; return *this; }

    // Base-URL. Default `$BATCHWATCH_URL` ellers `https://batchwatch.dev`.
    Options& base_url(const std::string& v) { base_url_ = v; base_url_set_ = true; return *this; }

    // Sekunder pr. HTTP-kald. Default `$BATCHWATCH_TIMEOUT` ellers `2.0`.
    Options& timeout(double secs) { timeout_ = secs; timeout_set_ = true; return *this; }

    // `false` goer hvert netvaerkskald til en no-op.
    Options& enabled(bool v) { enabled_ = v; return *this; }

    // En debug-logger for slugte fejl.
    Options& logger(Logger f) { logger_ = std::move(f); return *this; }

    // Sti til spoolfilen.
    Options& spool(const std::string& path) { spool_ = path; spool_choice_ = SpoolChoice::Path; return *this; }

    // Slaa spooling fra uanset alt andet.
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

// Query for advice() / should_batch(). Byg med `Advice()` og kaed felterne paa.
// `output_tokens` udelades naar den ikke er sat - send det aldrig som 0 med
// mindre du mener 0.
class Advice {
public:
    Advice() = default;
    Advice& max_wait(const std::string& v) { max_wait_ = v; max_wait_set_ = true; return *this; }
    Advice& provider(const std::string& v) { provider_ = v; return *this; }
    Advice& risk(const std::string& v) { risk_ = v; return *this; }
    Advice& input_tokens(std::uint64_t v) { input_tokens_ = OptToken::of(v); return *this; }
    Advice& output_tokens(std::uint64_t v) { output_tokens_ = OptToken::of(v); return *this; }
    Advice& max_tokens(std::uint64_t v) { max_tokens_ = OptToken::of(v); return *this; }
    // Vaerdien should_batch() returnerer naar vi ikke kan svare. Default false
    // = "koer det synkront".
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

// Opsaetning af en maaling. `input_tokens` er valgfri, saa et ukendt antal
// bliver til `null` paa traaden.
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

// Luk-opsaetning. `output_tokens` er valgfri: lad den vaere usat naar du ikke
// kender den, saa sendes den som `null`, aldrig 0. Brug `output_tokens(0)` for
// et eksplicit nul.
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

// Det raad vi gav for en model, gemt til den senere afslutning (#101). En
// manglende frist/percentil er `has_*=false` og haeftes ikke paa (regel #30).
struct Raad {
    bool acted_verdict = false;
    bool has_deadline = false;
    double deadline_s = 0.0;
    bool has_p50 = false;
    double quoted_p50_s = 0.0;
    bool has_p90 = false;
    double quoted_p90_s = 0.0;

    // De felter der maa haeftes paa en afslutning: kun de satte, aldrig et
    // opfundet nul.
    json::Pairs udfaldsfelter() const {
        json::Pairs ud;
        ud.emplace_back("acted_verdict", json::Value::boolean(acted_verdict));
        if (has_deadline) {
            ud.emplace_back("deadline_s", json::Value::real(deadline_s));
        }
        if (has_p50) {
            ud.emplace_back("quoted_p50_s", json::Value::real(quoted_p50_s));
        }
        if (has_p90) {
            ud.emplace_back("quoted_p90_s", json::Value::real(quoted_p90_s));
        }
        return ud;
    }
};

// Klienten. Hver afsendelse er ikke-blokerende og fejler aabent. Lev den som en
// `shared_ptr<Batchwatch>` (via `create`), saa baggrundstraadene kan holde den
// i live.
class Batchwatch : public std::enable_shared_from_this<Batchwatch> {
public:
    // Byg en klient. `enabled` er sand som default.
    static std::shared_ptr<Batchwatch> create(const Options& o);

    ~Batchwatch();

    // Om spooling er aktivt (token til stede og en sti valgt).
    bool spool_active() const { return spool_ != nullptr; }
    bool enabled() const { return enabled_; }
    const std::string& token() const { return token_; }

    // Vent paa udestaaende afsendelser. Kald det foer processen slutter.
    void flush();

    // Hvad koeen laver lige nu, eller null-Value hvis vi ikke kan sige det.
    json::Value wait_now(const std::string& model,
                         const std::string& provider = "openai",
                         const std::string& mode = "batch");

    // Hele dommen. Returnerer null-Value hvis vi ikke kan svare.
    //
    // `output_tokens` er som regel UKENDT paa dette tidspunkt - modellen
    // bestemmer dem. Defaulten er derfor fravaer, ikke nul. At sende nul ville
    // faa serveren til at regne besparelsen paa nul output, og output koster
    // fem til seks gange saa meget som input: svaret ville vaere systematisk
    // for lavt, uden at nogen kan se det. Kender du et loft, saa send
    // `max_tokens`.
    json::Value advice(const std::string& model, const Advice& a);

    // true/false. Ved enhver tvivl faar du din default (`a.fallback`) tilbage.
    //
    // Vi gaetter aldrig paa kalderens vegne: kan vi ikke svare, faar kalderen
    // sin egen forudbestemte vaerdi. Dette er det ENESTE synkrone kald i
    // klienten.
    bool should_batch(const std::string& model, const Advice& a);

    // Maal eet kald. Afsendelsen sker i baggrunden; returnerer med det samme.
    // Luk maalingen med Tracking::done.
    std::shared_ptr<Tracking> track(const std::string& model,
                                    const TrackOpts& opts);

    // Send alt der venter paa disken. Returnerer antallet accepteret. Synkron
    // og sikker at kalde fra en shutdown-hook. Kaster aldrig.
    std::size_t flush_spool();
    std::size_t flush_spool(double timeout_s);

private:
    friend class Tracking;

    Batchwatch() = default;

    // Eet HTTP-kald. `ok` saettes falsk ved fejl - kun de offentlige metoder
    // sluger. Svaret parses til et objekt (null-Value ved tom krop).
    json::Value call(const std::string& path, const std::string& method,
                     const json::Value* body, double timeout_s, bool& ok);

    // Koer `fn` paa en detached baggrundstraad. Fejl bliver slugt.
    void background(std::function<void(std::shared_ptr<Batchwatch>)> fn);

    // Kaldes fra baggrundstraaden EFTER et vellykket kald - saa ved vi at
    // netvaerket er oppe lige nu. Hoejst een gang i minuttet.
    void maybe_drain_spool();

    // Gem en FAERDIG maaling der ikke kunne afleveres.
    void spool_measurement(const Record& krop);

    // Gem det raad vi lige gav for DENNE model (#101). Kun tal og vores egen
    // beslutning ender her - intet brugerdata.
    void husk_raad(const std::string& model, bool acted_verdict,
                   const Advice& a, const json::Value& svar);

    // Det seneste raad for en model. `found` fortaeller om der var et. Bruges af
    // Tracking naar en maaling afsluttes.
    Raad hent_raad(const std::string& model, bool& found);

    void log(const std::string& msg) const { if (logger_) logger_(msg); }

    std::string token_;
    std::string base_;
    double timeout_ = 2.0;
    bool enabled_ = true;
    Logger logger_;
    std::shared_ptr<Spool> spool_;

    // Baggrundstraade, saa flush() kan vente paa dem. Ryddes op efterhaanden.
    std::mutex threads_lock_;
    std::vector<std::thread> threads_;

    // Sidste selv-toemning af spoolen. Guarder een-pr-minut.
    std::mutex spool_last_lock_;
    double spool_last_ = 0.0;
    bool spool_last_set_ = false;

    // Sidste raad pr. model (#101). Naar should_batch svarer, gemmer vi her hvad
    // vi anbefalede + de citerede percentiler, saa den NAESTE afslutning for
    // samme model kan haefte dem paa. Korrelationen er en dokumenteret
    // tilnaermelse: seneste-raad-pr-model, ikke pr-job.
    std::mutex raad_lock_;
    std::map<std::string, Raad> raad_;
};

// Delt tilstand for een maaling i luften. `id`'et fra start-kaldet landes af
// baggrundstraaden; afslutningen venter kort paa det.
struct TrackShared {
    std::mutex id_lock;
    std::string id;
    bool id_set = false;

    std::mutex ready_lock;
    std::condition_variable ready_cv;
    bool ready = false;

    std::atomic<bool> finished{false};
};

// Haandtag for een maaling i luften. Returneret af Batchwatch::track. Sikker at
// kalde done() fra enhver traad; done() er idempotent. Lev den som en
// shared_ptr.
class Tracking {
public:
    // Opdater tokental naar det foerst kendes efter afsendelsen.
    void started(std::uint64_t input_tokens);

    // Luk maalingen. Sikker at kalde mere end een gang; kun det foerste kald
    // goer noget.
    //
    // `output_tokens` bliver `null` naar den ikke er sat. Den defaultes aldrig
    // til nul: nul er en maaling, fravaer er ikke, og serveren priser dem
    // forskelligt med vilje.
    void done(const DoneOpts& opts = DoneOpts());

    // Optag jobbet som ikke gennemfoert. En uafsluttet ventetid er ikke en
    // ventetid.
    void failed(const std::string& status = "failed");

private:
    friend class Batchwatch;
    Tracking() = default;
    static std::shared_ptr<Tracking> start(std::shared_ptr<Batchwatch> bw,
                                           const std::string& model,
                                           const TrackOpts& opts);
    void signal_ready();

    std::shared_ptr<Batchwatch> bw_;
    // Basiskroppen (provider/model/mode/requests/endpoint) i fast raekkefoelge.
    json::Pairs krop_;
    std::mutex input_lock_;
    OptToken input_tokens_;
    double t0_ = 0.0;
    std::shared_ptr<TrackShared> shared_;
};

// Genvej der bruger en delt standard-klient, til at komme hurtigt i gang.
std::shared_ptr<Tracking> track(const std::string& model,
                                const TrackOpts& opts = TrackOpts());

}  // namespace batchwatch

#endif  // BATCHWATCH_CLIENT_HPP
