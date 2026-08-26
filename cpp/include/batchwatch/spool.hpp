// On-disk spool for maalinger der ikke kunne afleveres.
//
// En maaling er mest vaerd praecis naar netvaerket driller, saa det er det
// vaerst taenkelige oejeblik at tabe en. Uafleverbare *faerdige* maalinger
// bliver derfor lagt i en JSONL-fil og spillet af senere gennem
// `POST /v1/calls/complete`.
//
// Filformatet er eet JSON-objekt pr. linje, i praecis den form
// `/v1/calls/complete` tager imod - det samme format som Python-, Go-, Rust-,
// Java-, TypeScript- og .NET-klienterne, saa en spoolfil skrevet af den ene
// kan toemmes af den anden.
//
// Genafspilning kraever en API-noegle: `/v1/calls/complete` tager kalderens
// egne tidsstempler og er lukket for anonyme kaldere af den grund. En klient
// uden token spooler derfor slet ikke - en fil ingen kan sende er bare en
// disklaek (se Batchwatch-konstruktoeren).
//
// Traade er haandteret med en `std::mutex`; separate processer der deler een
// spoolfil er de ikke. Giv hver proces sin egen `BATCHWATCH_SPOOL` hvis det
// betyder noget.
#ifndef BATCHWATCH_SPOOL_HPP
#define BATCHWATCH_SPOOL_HPP

#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <vector>

#include "batchwatch/fields.hpp"
#include "batchwatch/json.hpp"

namespace batchwatch {

// En maaling: et JSON-objekt (bevaret noeglerraekkefoelge) i den form
// `/v1/calls/complete` tager imod.
using Record = json::Pairs;

// Append-only JSONL-fil af faerdige maalinger der venter paa levering.
//
// Hver metode er sikker under samtidige traade og ingen af dem returnerer
// nogensinde kalderen en fejl der ville betyde noget: at fejle en spool maa
// ikke vaere vaerre end den netvaerksfejl der udloeste den.
class Spool {
public:
    // Ny spool med default-loftet (5 MB) og en tavs fejllogger.
    explicit Spool(const std::string& path)
        : Spool(path, fields::MAX_BYTES) {}

    // Ny spool med et eksplicit loft.
    Spool(const std::string& path, std::uint64_t max_bytes)
        : path_(path),
          pending_(path + ".pending"),
          max_bytes_(max_bytes),
          on_error_([](const std::string&) {}) {}

    // Saet en fejllogger (kaldes ved hver slugt fejl, til debug).
    void set_logger(std::function<void(const std::string&)> f) {
        on_error_ = std::move(f);
    }

    const std::string& path() const { return path_; }
    const std::string& pending_path() const { return pending_; }

    // Gem een faerdig maaling. `true` hvis den blev gemt. Returnerer aldrig en
    // fejl: at fejle en spool maa ikke vaere vaerre end den netvaerksfejl der
    // udloeste den.
    bool append(const Record& record);

    // Flyt alt spoolet ind i pending-filen og returner det. En tom liste
    // betyder at der ikke er noget at sende - ogsaa naar spoolen slet ikke
    // kunne laeses.
    std::vector<Record> take();

    // Laeg poster tilbage efter en delvis eller fejlet toemning.
    void keep(const std::vector<Record>& remaining);

    // Antal poster der venter paa disken. Bedste forsoeg, kaster aldrig.
    std::size_t size();

private:
    bool write_one(const Record& record);
    std::vector<Record> read_file(const std::string& path);
    bool write_all_records(const std::string& path,
                           const std::vector<Record>& recs);
    void debug(const std::string& msg) { on_error_(msg); }

    std::string path_;
    std::string pending_;
    std::uint64_t max_bytes_;
    // Maalingerne kommer fra baggrundstraade, een pr. afsluttet kald. Uden
    // laasen taber to samtidige afslutninger den ene af sig selv: "find enden,
    // skriv" er ikke atomart. Set i en test med tre paa een gang: to linjer
    // naaede frem.
    std::mutex lock_;
    std::function<void(const std::string&)> on_error_;
};

}  // namespace batchwatch

#endif  // BATCHWATCH_SPOOL_HPP
