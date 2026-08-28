// Tilladelseslisten, `rens`, `iso` og default-vaerdier fra miljoevariabler.
//
// De ligger samlet her fordi baade client og spool deler nogle af dem
// (`MAX_BATCH`/`MAX_BYTES`) - een modul undgaar en cirkulaer afhaengighed,
// praecis som `fields.rs` i Rust-klienten og `Fields.java` i Java-klienten.
#ifndef BATCHWATCH_FIELDS_HPP
#define BATCHWATCH_FIELDS_HPP

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "batchwatch/json.hpp"

namespace batchwatch {
namespace fields {

// Klientens version, sendt i user-agent.
extern const char* const VERSION;

// Hvor ofte vi hoejst proever at toemme spoolen af os selv (sekunder).
constexpr double SPOOL_INTERVAL_S = 60.0;

// Hvor laenge afslutningen venter paa at start-kaldets id lander (sekunder).
// Kun baggrundstraaden venter - kalderen er for laengst videre.
constexpr double ID_WAIT_S = 3.0;

// Serverens loft paa een POST /v1/calls/complete.
constexpr std::size_t MAX_BATCH = 500;

// Loft paa spoolfilen. Er batchwatch nede i en uge, skal en travl pipeline
// ikke fylde brugerens disk op. Naar loftet er naaet, tabes maalingen - og det
// er det rigtige valg: hans maskine er ikke vores lager.
constexpr std::uint64_t MAX_BYTES = 5ULL * 1024 * 1024;

// Feltnavne der maa forlade maskinen. Alt andet findes ikke i kroppen. Testen
// no_content pinner listen fast. Samme felter som Python-, Go-, Rust-, Java-,
// TypeScript- og .NET-klienterne.
//
// De fire sidste (acted_verdict, deadline_s, quoted_p50_s, quoted_p90_s) er
// udfaldsmaalingen (#101): raadet vi selv gav, haeftet paa den senere afslutning
// saa SERVEREN kan sammenholde sin egen maalte varighed med hvad vi lovede. Alt
// er tal og en beslutning vi selv traf - ingen ny PII.
extern const char* const ALLOWED_FIELDS[16];

// Er `name` paa tilladelseslisten?
bool is_allowed(const std::string& name);

// Oversaet et max_wait til sekunder. Returnerer true + saetter `out` hvis vi kan
// tyde det; false hvis ikke (og saa haefter kalderen ingen deadline_s paa).
//
// Kalderen skriver typisk "15m", "1h", "30s" eller "2d" - samme sprog som
// /v1/should-i-batch selv tager imod. Et blankt tal laeses som sekunder. Kan vi
// ikke tyde det, siger vi false hellere end at gaette (regel #30).
bool sekunder(const std::string& max_wait, double& out);

// Fjern alt der ikke staar paa tilladelseslisten.
//
// Sidste stop foer netvaerket. Selv om ingen offentlig metode tager imod
// fritekst, skal DENNE funktion vaere det sted man kan pege paa naar nogen
// spoerger "hvordan ved I at en prompt ikke kan slippe ud". Raekkefoelgen
// bevares, saa en `null` aldrig forsvinder undervejs.
json::Pairs rens(json::Pairs krop);

// ISO-8601 UTC, sekundoploesning med et efterstillet `Z` - som de andre
// klienter. `ts` er sekunder siden epoch (float).
std::string iso(double ts);

// Nuvaerende tid som sekunder siden epoch (float).
double now_s();

// Standard-URL: `$BATCHWATCH_URL` ellers `https://batchwatch.dev`.
std::string standard_url();

// Standard-timeout i sekunder: `$BATCHWATCH_TIMEOUT` ellers `2.0`.
double standard_timeout();

// Standard-spool-sti. `$BATCHWATCH_SPOOL` styrer den:
// - sat og ikke-tom -> den sti
// - sat og tom -> tom streng (spooling fra)
// - ikke sat -> en fil i temp-mappen
// `has_value` fortaeller om der overhovedet er en sti (false => spooling fra).
std::string standard_spool(bool& has_value);

}  // namespace fields
}  // namespace batchwatch

#endif  // BATCHWATCH_FIELDS_HPP
