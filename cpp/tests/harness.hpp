// Et lillebitte test-framework og faelles testudstyr - ingen gtest, ingen
// eksterne libs. En global liste af tests, en main() der koerer dem alle og
// exiter non-zero ved fejl, plus en RIGTIG loopback-HTTP-server, en
// black-hole-lytter og en lukket-port-hjaelper.
//
// Testene koerer mod en RIGTIG HTTP-server paa loopback (BSD-socket paa
// 127.0.0.1:0), ikke mod en stubbet transport. Det er netvaerksopfoerslen der
// skal bevises - saa skal netvaerket ogsaa vaere med. Alt binder til port 0 (en
// efemer port valgt af OS'et), saa en fast port ikke kan goere testen flaky af
// grunde der intet har med batchwatch at goere.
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

// ------------------------------------------------------------ test-registrering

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

// Undtagelse kastet af en fejlet assertion.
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

// ------------------------------------------------------------ loopback-server

using batchwatch::json::Value;

// Eet request som fake-serveren saa.
struct Captured {
    std::string method;
    std::string path;  // sti inkl. query
    std::map<std::string, std::string> headers;
    Value body;      // parsed JSON-krop (objekt/array/null)
    bool body_present = false;
    std::string raw;  // raa krop-tekst
};

// En batchwatch-server der optager alt hvad den faar og svarer med et stubbet
// body. Konfigurer set_reply/set_status for at overstyre standardsvar.
class FakeServer {
public:
    FakeServer();
    ~FakeServer();

    const std::string& url() const { return url_; }

    void set_reply(const std::string& prefix, Value body);
    void set_status(const std::string& prefix, int code);

    std::vector<Captured> all_calls();
    // Alle kald hvis sti starter med praefiks (og matcher metode, hvis givet).
    std::vector<Captured> calls_to(const std::string& prefix,
                                   const std::string& method);
    // Alt: stier, headere og raa kroppe, som een streng - til en grov
    // "laek secreten"-scan.
    std::string everything_we_received();
    // Vent op til `ms` millisekunder paa at `cond` bliver sand.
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

// Lytter, men svarer aldrig. Beviser at timeouten holder. En lukket port giver
// "connection refused" med det samme og tester dermed ikke timeouten - kun
// fejlhaandteringen. Her accepterer vi aldrig forbindelsen.
class BlackHole {
public:
    BlackHole();
    ~BlackHole();
    const std::string& url() const { return url_; }

private:
    int listen_fd_ = -1;
    std::string url_;
};

// En URL til en port ingen lytter paa: oejeblikkelig connection refused.
std::string closed_port();

// En frisk spool-sti i en per-test temp-mappe. Navnet er unikt pr. kald.
std::string temp_spool(const std::string& tag);

// Laes en JSONL-fil tilbage til poster. Manglende fil = ingen poster.
std::vector<batchwatch::json::Pairs> lines(const std::string& path);

// Slaa en noegle op i et par-sat objekt (nullptr hvis fravaerende).
const Value* field(const batchwatch::json::Pairs& pairs, const std::string& key);

// Findes filen?
bool path_exists(const std::string& path);

}  // namespace bwtest

#endif  // BATCHWATCH_TEST_HARNESS_HPP
