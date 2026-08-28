// Implementation of the on-disk spool. See spool.hpp for why the format is the
// way it is (byte-parity with the other clients) and which crash guarantees it
// gives (duplicates, never loss).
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

// File size in bytes; 0 if the file does not exist.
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

// Create every directory level up to `path`'s parents. Best effort.
void make_parent_dirs(const std::string& path) {
    std::string::size_type slash = path.find_last_of('/');
    if (slash == std::string::npos || slash == 0) {
        return;
    }
    std::string dir = path.substr(0, slash);
    // Build path level by path level.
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
            mkdir(cur.c_str(), 0777);  // EEXIST is fine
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
        debug(std::string("batchwatch: could not spool: ") + e.what());
        return false;
    } catch (...) {
        debug("batchwatch: could not spool (unknown error)");
        return false;
    }
}

bool Spool::write_one(const Record& record) {
    // The cap is checked BEFORE, not after: the first (large) append still
    // lands, so a single fat measurement is not lost on an empty file.
    bool exists = false;
    std::uint64_t sz = file_size(path_, exists);
    if (exists && sz >= max_bytes_) {
        debug("batchwatch: spool is full (" + path_ + ") - the measurement is dropped");
        return false;
    }

    make_parent_dirs(path_);

    std::string line = json::write(json::Value::object(record));

    // We must be able to READ the last byte: if the file ends mid-line after a
    // crash, the next measurement must not be glued onto it - otherwise we lose
    // not just the half line but the whole one too. We read the last byte and
    // prepend a newline if it is missing.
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

    // ONE write (append mode). If it is split, another writer can slip its line
    // in between the two halves. The mutex serializes writers in the process;
    // the single write also protects the shape on disk.
    std::ofstream out(path_, std::ios::binary | std::ios::app);
    if (!out) {
        debug("batchwatch: could not open spool file " + path_);
        return false;
    }
    out << prefix << line << "\n";
    out.flush();
    if (!out) {
        debug("batchwatch: write to spool failed " + path_);
        return false;
    }
    debug("batchwatch: measurement spooled to " + path_);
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
        // The order is deliberate: write pending BEFORE the source is removed. A
        // crash in between must produce duplicates, not loss - a duplicate can
        // be seen and filtered out, a lost measurement does not exist.
        write_all_records(pending_, recs);
        if (file_exists(path_)) {
            std::remove(path_.c_str());
        }
        return recs;
    } catch (...) {
        debug("batchwatch: could not read spool");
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
        debug("batchwatch: could not write spool back");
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
        return out;  // not found == no records
    }
    std::string line;
    while (std::getline(in, line)) {
        // Trim a trailing '\r' (CRLF) and whitespace.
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
            continue;  // empty line
        }
        std::string trimmed = line.substr(start);
        bool ok = false;
        json::Value v = json::read(trimmed, ok);
        if (ok && v.is_object()) {
            out.push_back(v.pairs());
        } else {
            // A half-written line after a crash. Skip it rather than losing the
            // rest of the file.
            debug("batchwatch: unusable line in spool skipped");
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
