// Implementation of the test fixtures: the loopback server, the black-hole
// listener and the small helpers. See harness.hpp for why the tests talk to a
// real socket instead of a stub.
#include "harness.hpp"

#include <sys/stat.h>
#include <sys/types.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <fstream>

#include <fcntl.h>

#include "batchwatch/json.hpp"

namespace bwtest {

using batchwatch::json::Value;

namespace {

// Bind a TCP socket to 127.0.0.1:0 and return (fd, port). fd < 0 on error.
int bind_loopback(int& port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    struct sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;  // ephemeral
    if (::bind(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) <
        0) {
        ::close(fd);
        return -1;
    }
    socklen_t len = sizeof(addr);
    if (getsockname(fd, reinterpret_cast<struct sockaddr*>(&addr), &len) < 0) {
        ::close(fd);
        return -1;
    }
    port = ntohs(addr.sin_port);
    return fd;
}

std::string to_lower(std::string s) {
    for (char& c : s) {
        if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
    }
    return s;
}

// Read an HTTP request from a connected socket: method, path, headers, body.
bool read_request(int fd, std::string& method, std::string& path,
                  std::map<std::string, std::string>& headers,
                  std::string& body) {
    std::string buf;
    char tmp[4096];
    std::size_t header_end = std::string::npos;
    // Read until we have the headers ("\r\n\r\n").
    for (;;) {
        ssize_t n = ::recv(fd, tmp, sizeof(tmp), 0);
        if (n <= 0) return false;
        buf.append(tmp, static_cast<std::size_t>(n));
        std::string::size_type idx = buf.find("\r\n\r\n");
        if (idx != std::string::npos) {
            header_end = idx + 4;
            break;
        }
    }

    std::string head = buf.substr(0, header_end);
    // First line.
    std::string::size_type line_end = head.find("\r\n");
    std::string status_line = head.substr(0, line_end);
    std::string::size_type sp1 = status_line.find(' ');
    std::string::size_type sp2 =
        (sp1 == std::string::npos) ? std::string::npos
                                   : status_line.find(' ', sp1 + 1);
    if (sp1 == std::string::npos) return false;
    method = status_line.substr(0, sp1);
    path = (sp2 == std::string::npos) ? status_line.substr(sp1 + 1)
                                      : status_line.substr(sp1 + 1, sp2 - sp1 - 1);

    // Headers.
    std::size_t content_length = 0;
    std::string::size_type pos = line_end + 2;
    while (pos < head.size()) {
        std::string::size_type eol = head.find("\r\n", pos);
        if (eol == std::string::npos) break;
        std::string line = head.substr(pos, eol - pos);
        pos = eol + 2;
        if (line.empty()) continue;
        std::string::size_type colon = line.find(':');
        if (colon != std::string::npos) {
            std::string key = to_lower(line.substr(0, colon));
            std::string val = line.substr(colon + 1);
            // trim
            std::size_t s = val.find_first_not_of(" \t");
            std::size_t e = val.find_last_not_of(" \t");
            val = (s == std::string::npos) ? "" : val.substr(s, e - s + 1);
            if (key == "content-length") {
                content_length = static_cast<std::size_t>(std::stoul(val));
            }
            headers[key] = val;
        }
    }

    // Body: everything after header_end plus read on until content-length is reached.
    body = buf.substr(header_end);
    while (body.size() < content_length) {
        ssize_t n = ::recv(fd, tmp, sizeof(tmp), 0);
        if (n <= 0) break;
        body.append(tmp, static_cast<std::size_t>(n));
    }
    return true;
}

}  // namespace

// ------------------------------------------------------------------ FakeServer

FakeServer::FakeServer() {
    listen_fd_ = bind_loopback(port_);
    if (listen_fd_ < 0) {
        std::perror("FakeServer bind");
        std::abort();
    }
    ::listen(listen_fd_, 64);
    url_ = "http://127.0.0.1:" + std::to_string(port_);
    thread_ = std::thread([this]() { accept_loop(); });
}

FakeServer::~FakeServer() {
    stop_.store(true);
    // Poke the accept loop out by connecting once.
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd >= 0) {
        struct sockaddr_in addr;
        std::memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(static_cast<uint16_t>(port_));
        ::connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
        ::close(fd);
    }
    if (thread_.joinable()) thread_.join();
    if (listen_fd_ >= 0) ::close(listen_fd_);
}

void FakeServer::accept_loop() {
    while (!stop_.load()) {
        int fd = ::accept(listen_fd_, nullptr, nullptr);
        if (fd < 0) {
            if (stop_.load()) return;
            continue;
        }
        if (stop_.load()) {
            ::close(fd);
            return;
        }
        // Handle each connection in its own thread (detached), so several calls
        // at the same time do not serialize.
        std::thread([this, fd]() { handle_conn(fd); }).detach();
    }
}

void FakeServer::handle_conn(int fd) {
    // Short read timeout so a half request does not hang the thread forever.
    struct timeval tv;
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    std::string method, path, body_raw;
    std::map<std::string, std::string> headers;
    if (!read_request(fd, method, path, headers, body_raw)) {
        ::close(fd);
        return;
    }

    Captured cap;
    cap.method = method;
    cap.path = path;
    cap.headers = headers;
    cap.raw = body_raw;
    // Parse the body.
    bool only_ws = true;
    for (char c : body_raw) {
        if (c != ' ' && c != '\t' && c != '\n' && c != '\r') { only_ws = false; break; }
    }
    if (!only_ws) {
        bool ok = false;
        Value v = batchwatch::json::read(body_raw, ok);
        if (ok) { cap.body = v; cap.body_present = true; }
    }
    {
        std::lock_guard<std::mutex> g(mtx_);
        calls_.push_back(cap);
    }

    // Path without query.
    std::string path_only = path;
    std::string::size_type q = path.find('?');
    if (q != std::string::npos) path_only = path.substr(0, q);

    // Reply: overrides first, else the endpoint's default reply.
    Value resp_body = Value::null();
    int code = 200;
    bool matched = false;
    {
        std::lock_guard<std::mutex> g(mtx_);
        for (const auto& kv : replies_) {
            if (path_only.rfind(kv.first, 0) == 0) {  // starts_with
                resp_body = kv.second;
                auto it = statuses_.find(kv.first);
                code = (it != statuses_.end()) ? it->second : 200;
                matched = true;
                break;
            }
        }
    }
    if (!matched) {
        if (path_only.rfind("/v1/calls/complete", 0) == 0) {
            std::int64_t n = 0;
            if (cap.body_present && cap.body.is_array())
                n = static_cast<std::int64_t>(cap.body.items().size());
            resp_body = batchwatch::json::make_object({
                {"accepted", Value::integer(n)},
                {"rejected", Value::integer(0)},
                {"ids", Value::array({})},
                {"errors", Value::array({})},
            });
            code = 201;
        } else if (path_only == "/v1/calls" && method == "POST") {
            resp_body = batchwatch::json::make_object({
                {"id", Value::str("c_test0000000000000001")},
                {"recorded_at", Value::integer(0)},
            });
            code = 201;
        } else if (path_only.rfind("/v1/calls/", 0) == 0) {
            std::string id = path_only.substr(path_only.rfind('/') + 1);
            resp_body = batchwatch::json::make_object({
                {"id", Value::str(id)},
                {"duration_s", Value::integer(1)},
                {"status", Value::str("completed")},
            });
            code = 200;
        } else {
            resp_body = batchwatch::json::make_object({
                {"verdict", Value::str("run_batch")},
            });
            code = 200;
        }
    }

    std::string data = batchwatch::json::write(resp_body);
    std::string response = "HTTP/1.1 " + std::to_string(code) +
                           " OK\r\ncontent-type: application/json\r\n"
                           "content-length: " +
                           std::to_string(data.size()) +
                           "\r\nconnection: close\r\n\r\n" + data;
    ::send(fd, response.data(), response.size(), MSG_NOSIGNAL);
    ::close(fd);
}

void FakeServer::set_reply(const std::string& prefix, Value body) {
    std::lock_guard<std::mutex> g(mtx_);
    replies_.emplace_back(prefix, std::move(body));
}

void FakeServer::set_status(const std::string& prefix, int code) {
    std::lock_guard<std::mutex> g(mtx_);
    statuses_[prefix] = code;
}

std::vector<Captured> FakeServer::all_calls() {
    std::lock_guard<std::mutex> g(mtx_);
    return calls_;
}

std::vector<Captured> FakeServer::calls_to(const std::string& prefix,
                                           const std::string& method) {
    std::lock_guard<std::mutex> g(mtx_);
    std::vector<Captured> out;
    for (const Captured& c : calls_) {
        if (c.path.rfind(prefix, 0) == 0 &&
            (method.empty() || c.method == method)) {
            out.push_back(c);
        }
    }
    return out;
}

std::string FakeServer::everything_we_received() {
    std::lock_guard<std::mutex> g(mtx_);
    std::string s;
    for (const Captured& c : calls_) {
        s += c.path;
        s += "\n";
        for (const auto& kv : c.headers) {
            s += kv.first + ": " + kv.second + "\n";
        }
        s += c.raw;
        s += "\n";
    }
    return s;
}

bool FakeServer::wait_for(const std::function<bool()>& cond, int ms) {
    auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (cond()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return cond();
}

// -------------------------------------------------------------------- BlackHole

BlackHole::BlackHole() {
    int port = 0;
    listen_fd_ = bind_loopback(port);
    if (listen_fd_ < 0) {
        std::perror("BlackHole bind");
        std::abort();
    }
    // We NEVER call accept(): connections hang in the OS queue exactly like an
    // overloaded server. The backlog is just large enough.
    ::listen(listen_fd_, 64);
    url_ = "http://127.0.0.1:" + std::to_string(port);
}

BlackHole::~BlackHole() {
    if (listen_fd_ >= 0) ::close(listen_fd_);
}

std::string closed_port() {
    int port = 0;
    int fd = bind_loopback(port);
    if (fd >= 0) ::close(fd);  // close immediately, so nothing listens
    return "http://127.0.0.1:" + std::to_string(port);
}

std::string temp_spool(const std::string& tag) {
    const char* tmp = std::getenv("TMPDIR");
    std::string base = (tmp && *tmp) ? std::string(tmp) : std::string("/tmp");
    if (!base.empty() && base.back() == '/') base.pop_back();
    auto nanos = std::chrono::duration_cast<std::chrono::nanoseconds>(
                     std::chrono::steady_clock::now().time_since_epoch())
                     .count();
    std::string dir = base + "/bw-cpp-test-" + tag + "-" +
                      std::to_string(::getpid()) + "-" + std::to_string(nanos);
    mkdir(dir.c_str(), 0777);
    return dir + "/spool.jsonl";
}

std::vector<batchwatch::json::Pairs> lines(const std::string& path) {
    std::vector<batchwatch::json::Pairs> out;
    std::ifstream in(path, std::ios::binary);
    if (!in) return out;
    std::string line;
    while (std::getline(in, line)) {
        while (!line.empty() && (line.back() == '\r' || line.back() == ' ' ||
                                 line.back() == '\t')) {
            line.pop_back();
        }
        if (line.empty()) continue;
        bool ok = false;
        Value v = batchwatch::json::read(line, ok);
        if (ok && v.is_object()) {
            out.push_back(v.pairs());
        } else {
            fail("bad spool line: " + line);
        }
    }
    return out;
}

const Value* field(const batchwatch::json::Pairs& pairs,
                   const std::string& key) {
    for (const auto& kv : pairs) {
        if (kv.first == key) return &kv.second;
    }
    return nullptr;
}

bool path_exists(const std::string& path) {
    struct stat st;
    return stat(path.c_str(), &st) == 0;
}

}  // namespace bwtest
