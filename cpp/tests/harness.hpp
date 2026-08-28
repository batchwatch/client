// A tiny test framework and shared test fixtures - no gtest, no external libs.
// A global list of tests, a main() that runs them all and exits non-zero on
// failure, plus a REAL loopback HTTP server, a black-hole listener and a
// closed-port helper.
//
// The tests run against a REAL HTTP server on loopback (a BSD socket on
// 127.0.0.1:0), not against a stubbed transport. It is the network behaviour
// that must be proven - so the network must be part of it. Everything binds to
// port 0 (an ephemeral port chosen by the OS), so a fixed port cannot make the
// test flaky for reasons that have nothing to do with batchwatch.
#ifndef BATCHWATCH_TEST_HARNESS_HPP
#define BATCHWATCH_TEST_HARNESS_HPP

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include "batchwatch/json.hpp"

// ------------------------------------------------------------ test registration

namespace bwtest {

struct TestCase {
    std::string name;
    std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
    static std::vector<TestCase> r;
    return r;
}

struct Registrar {
    Registrar(const std::string& name, std::function<void()> fn) {
        registry().push_back({name, std::move(fn)});
    }
};

// Exception thrown by a failed assertion.
struct AssertionError {
    std::string message;
};

inline void fail(const std::string& msg) { throw AssertionError{msg}; }

#define BW_TEST(name)                                                       \
    static void name();                                                     \
    static ::bwtest::Registrar registrar_##name(#name, name);              \
    static void name()

#define BW_ASSERT(cond, msg)                                                \
    do {                                                                    \
        if (!(cond)) {                                                      \
            ::bwtest::fail(std::string(msg) + " [" + #cond + " @ " +        \
                           __FILE__ + ":" + std::to_string(__LINE__) + "]"); \
        }                                                                   \
    } while (0)

// ------------------------------------------------------------ loopback server

using batchwatch::json::Value;

// One request as the fake server saw it.
struct Captured {
    std::string method;
    std::string path;  // path incl. query
    std::map<std::string, std::string> headers;
    Value body;      // parsed JSON body (object/array/null)
    bool body_present = false;
    std::string raw;  // raw body text
};

// A batchwatch server that records everything it receives and replies with a
// stubbed body. Configure set_reply/set_status to override the default reply.
class FakeServer {
public:
    FakeServer();
    ~FakeServer();

    const std::string& url() const { return url_; }

    void set_reply(const std::string& prefix, Value body);
    void set_status(const std::string& prefix, int code);

    std::vector<Captured> all_calls();
    // All calls whose path starts with the prefix (and matches method, if given).
    std::vector<Captured> calls_to(const std::string& prefix,
                                   const std::string& method);
    // Everything: paths, headers and raw bodies, as one string - for a coarse
    // "leak the secret" scan.
    std::string everything_we_received();
    // Wait up to `ms` milliseconds for `cond` to become true.
    bool wait_for(const std::function<bool()>& cond, int ms);

private:
    void accept_loop();
    void handle_conn(int fd);

    int listen_fd_ = -1;
    int port_ = 0;
    std::string url_;
    std::thread thread_;
    std::atomic<bool> stop_{false};

    std::mutex mtx_;
    std::vector<Captured> calls_;
    std::vector<std::pair<std::string, Value>> replies_;
    std::map<std::string, int> statuses_;
};

// Listens, but never answers. Proves the timeout holds. A closed port gives
// "connection refused" immediately and thus does not test the timeout - only
// the error handling. Here we never accept the connection.
class BlackHole {
public:
    BlackHole();
    ~BlackHole();
    const std::string& url() const { return url_; }

private:
    int listen_fd_ = -1;
    std::string url_;
};

// A URL to a port nobody listens on: immediate connection refused.
std::string closed_port();

// A fresh spool path in a per-test temp directory. The name is unique per call.
std::string temp_spool(const std::string& tag);

// Read a JSONL file back into records. A missing file = no records.
std::vector<batchwatch::json::Pairs> lines(const std::string& path);

// Look up a key in a pair-set object (nullptr if absent).
const Value* field(const batchwatch::json::Pairs& pairs, const std::string& key);

// Does the file exist?
bool path_exists(const std::string& path);

}  // namespace bwtest

#endif  // BATCHWATCH_TEST_HARNESS_HPP
