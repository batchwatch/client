// Implementering af on-disk-spoolen. Se spool.hpp for hvorfor formatet er som
// det er (byte-parity med de andre klienter) og hvilke nedbruds-garantier den
// giver (dubletter, aldrig tab).
#include "batchwatch/spool.hpp"

#include <sys/stat.h>
#include <sys/types.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <string>

namespace batchwatch {

namespace {

// Filstoerrelse i bytes; 0 hvis filen ikke findes.
std::uint64_t file_size(const std::string& path, bool& exists) {
    struct stat st;
    if (stat(path.c_str(), &st) != 0) {
        exists = false;
        return 0;
    }
    exists = true;
    return static_cast<std::uint64_t>(st.st_size);
}

bool file_exists(const std::string& path) {
    struct stat st;
    return stat(path.c_str(), &st) == 0;
}

// Opret alle mappe-led op til `path`s foraeldre. Bedste forsoeg.
void make_parent_dirs(const std::string& path) {
    std::string::size_type slash = path.find_last_of('/');
    if (slash == std::string::npos || slash == 0) {
        return;
    }
    std::string dir = path.substr(0, slash);
    // Byg sti-led for sti-led.
    std::string cur;
    std::string::size_type start = 0;
    if (!dir.empty() && dir[0] == '/') {
        cur = "/";
        start = 1;
    }
    while (start <= dir.size()) {
        std::string::size_type next = dir.find('/', start);
        std::string part =
            (next == std::string::npos) ? dir.substr(start)
                                        : dir.substr(start, next - start);
        if (!part.empty()) {
            if (!cur.empty() && cur.back() != '/') {
                cur += "/";
            }
            cur += part;
            mkdir(cur.c_str(), 0777);  // EEXIST er fint
        }
        if (next == std::string::npos) {
            break;
        }
        start = next + 1;
    }
}

}  // namespace

bool Spool::append(const Record& record) {
    std::lock_guard<std::mutex> guard(lock_);
    try {
        return write_one(record);
    } catch (const std::exception& e) {
        debug(std::string("batchwatch: kunne ikke spoole: ") + e.what());
        return false;
    } catch (...) {
        debug("batchwatch: kunne ikke spoole (ukendt fejl)");
        return false;
    }
}

bool Spool::write_one(const Record& record) {
    // Loftet tjekkes FOER, ikke efter: den foerste (store) append lander stadig,
    // saa en enkelt fed maaling ikke tabes paa en tom fil.
    bool exists = false;
    std::uint64_t sz = file_size(path_, exists);
    if (exists && sz >= max_bytes_) {
        debug("batchwatch: spool er fuld (" + path_ + ") - maalingen tabes");
        return false;
    }

    make_parent_dirs(path_);

    std::string line = json::write(json::Value::object(record));

    // Vi skal kunne LAESE den sidste byte: slutter filen midt i en linje efter
    // et nedbrud, skal den naeste maaling ikke limes fast paa den - saa taber
    // vi ikke bare den halve linje, men ogsaa den hele. Vi laeser sidste byte
    // og saetter et newline foran hvis det mangler.
    std::string prefix;
    if (exists && sz > 0) {
        std::ifstream in(path_, std::ios::binary);
        if (in) {
            in.seekg(static_cast<std::streamoff>(sz - 1));
            char last = '\0';
            if (in.get(last) && last != '\n') {
                prefix = "\n";
            }
        }
    }

    // EEN skrivning (append-mode). Deles den op, kan en anden skriver naa at
    // skyde sin linje ind imellem de to halvdele. Mutex'en serialiserer
    // skrivere i processen; den ene write beskytter ogsaa formen paa disken.
    std::ofstream out(path_, std::ios::binary | std::ios::app);
    if (!out) {
        debug("batchwatch: kunne ikke aabne spoolfil " + path_);
        return false;
    }
    out << prefix << line << "\n";
    out.flush();
    if (!out) {
        debug("batchwatch: skrivning til spool fejlede " + path_);
        return false;
    }
    debug("batchwatch: maaling spoolet til " + path_);
    return true;
}

std::vector<Record> Spool::take() {
    std::lock_guard<std::mutex> guard(lock_);
    try {
        std::vector<Record> recs = read_file(pending_);
        std::vector<Record> from_main = read_file(path_);
        recs.insert(recs.end(), from_main.begin(), from_main.end());
        if (recs.empty()) {
            return recs;
        }
        // Raekkefoelgen er med vilje: skriv pending FOER kilden fjernes. Et
        // nedbrud midt imellem skal give dubletter, ikke tab - en dublet kan
        // ses og filtreres fra, en tabt maaling findes ikke.
        write_all_records(pending_, recs);
        if (file_exists(path_)) {
            std::remove(path_.c_str());
        }
        return recs;
    } catch (...) {
        debug("batchwatch: kunne ikke laese spool");
        return std::vector<Record>();
    }
}

void Spool::keep(const std::vector<Record>& remaining) {
    std::lock_guard<std::mutex> guard(lock_);
    try {
        if (!remaining.empty()) {
            write_all_records(pending_, remaining);
        } else if (file_exists(pending_)) {
            std::remove(pending_.c_str());
        }
    } catch (...) {
        debug("batchwatch: kunne ikke skrive spool tilbage");
    }
}

std::size_t Spool::size() {
    std::lock_guard<std::mutex> guard(lock_);
    return read_file(pending_).size() + read_file(path_).size();
}

std::vector<Record> Spool::read_file(const std::string& path) {
    std::vector<Record> out;
    std::ifstream in(path, std::ios::binary);
    if (!in) {
        return out;  // ikke fundet == ingen poster
    }
    std::string line;
    while (std::getline(in, line)) {
        // Trim et efterstillet '\r' (CRLF) og whitespace.
        while (!line.empty() &&
               (line.back() == '\r' || line.back() == ' ' ||
                line.back() == '\t')) {
            line.pop_back();
        }
        std::size_t start = 0;
        while (start < line.size() &&
               (line[start] == ' ' || line[start] == '\t')) {
            ++start;
        }
        if (start >= line.size()) {
            continue;  // tom linje
        }
        std::string trimmed = line.substr(start);
        bool ok = false;
        json::Value v = json::read(trimmed, ok);
        if (ok && v.is_object()) {
            out.push_back(v.pairs());
        } else {
            // En halvskreven linje efter et nedbrud. Spring den over i stedet
            // for at tabe resten af filen.
            debug("batchwatch: ubrugelig linje i spool sprunget over");
        }
    }
    return out;
}

bool Spool::write_all_records(const std::string& path,
                              const std::vector<Record>& recs) {
    make_parent_dirs(path);
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    if (!out) {
        return false;
    }
    for (const Record& r : recs) {
        out << json::write(json::Value::object(r)) << "\n";
    }
    out.flush();
    return static_cast<bool>(out);
}

}  // namespace batchwatch
