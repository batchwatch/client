// On-disk spool for measurements that could not be delivered.
//
// A measurement is worth the most exactly when the network is misbehaving, so
// that is the worst possible moment to lose one. Undeliverable *finished*
// measurements are therefore written to a JSONL file and replayed later through
// `POST /v1/calls/complete`.
//
// The file format is one JSON object per line, in exactly the form
// `/v1/calls/complete` accepts - the same format as the Python, Go, Rust, Java,
// TypeScript and .NET clients, so a spool file written by one can be drained by
// another.
//
// Replay requires an API key: `/v1/calls/complete` takes the caller's own
// timestamps and is closed to anonymous callers for that reason. A client
// without a token therefore does not spool at all - a file nobody can send is
// just a disk leak (see the Batchwatch constructor).
//
// Threads are handled with a `std::mutex`; separate processes sharing one spool
// file are not. Give each process its own `BATCHWATCH_SPOOL` if it matters.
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

// A measurement: a JSON object (preserved key order) in the form
// `/v1/calls/complete` accepts.
using Record = json::Pairs;

// Append-only JSONL file of finished measurements waiting for delivery.
//
// Every method is safe under concurrent threads and none of them ever returns
// the caller an error that would matter: failing a spool must not be worse than
// the network error that triggered it.
class Spool {
public:
    // New spool with the default cap (5 MB) and a silent error logger.
    explicit Spool(const std::string& path)
        : Spool(path, fields::MAX_BYTES) {}

    // New spool with an explicit cap.
    Spool(const std::string& path, std::uint64_t max_bytes)
        : path_(path),
          pending_(path + ".pending"),
          max_bytes_(max_bytes),
          on_error_([](const std::string&) {}) {}

    // Set an error logger (called on every swallowed error, for debug).
    void set_logger(std::function<void(const std::string&)> f) {
        on_error_ = std::move(f);
    }

    const std::string& path() const { return path_; }
    const std::string& pending_path() const { return pending_; }

    // Store one finished measurement. `true` if it was stored. Never returns an
    // error: failing a spool must not be worse than the network error that
    // triggered it.
    bool append(const Record& record);

    // Move everything spooled into the pending file and return it. An empty list
    // means there is nothing to send - also when the spool simply could not be
    // read.
    std::vector<Record> take();

    // Put records back after a partial or failed drain.
    void keep(const std::vector<Record>& remaining);

    // Number of records waiting on disk. Best effort, never throws.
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
    // The measurements come from background threads, one per finished call.
    // Without the lock two concurrent completions lose one of themselves: "find
    // the end, write" is not atomic. Seen in a test with three at once: two
    // lines arrived.
    std::mutex lock_;
    std::function<void(const std::string&)> on_error_;
};

}  // namespace batchwatch

#endif  // BATCHWATCH_SPOOL_HPP
