// Implementation of HTTP over a POSIX BSD socket. See http.hpp for the design
// choices (zero external libs, http:// only, bounded timeouts).
#include "batchwatch/http.hpp"

#include <cerrno>
#include <cstring>
#include <string>

#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

namespace batchwatch {
namespace http {

namespace {

// The parts of a URL we need.
struct Url {
    std::string scheme;
    std::string host;
    std::string port;  // as a string for getaddrinfo
    std::string path_and_query;
};

bool parse_url(const std::string& url, Url& out, std::string& err) {
    std::string::size_type scheme_end = url.find("://");
    if (scheme_end == std::string::npos) {
        err = "invalid URL (missing scheme): " + url;
        return false;
    }
    out.scheme = url.substr(0, scheme_end);
    std::string rest = url.substr(scheme_end + 3);

    // Split host[:port] from the path.
    std::string authority;
    std::string path;
    std::string::size_type slash = rest.find('/');
    if (slash == std::string::npos) {
        authority = rest;
        path = "/";
    } else {
        authority = rest.substr(0, slash);
        path = rest.substr(slash);
    }

    // rsplit on ':' to get host and an optional port (IPv6 without [] is
    // ignored - the client only talks to names and IPv4 loopback).
    std::string::size_type colon = authority.rfind(':');
    if (colon != std::string::npos) {
        out.host = authority.substr(0, colon);
        std::string p = authority.substr(colon + 1);
        // Validate that the port is numeric.
        if (p.empty()) {
            err = "invalid port in URL: " + url;
            return false;
        }
        for (char c : p) {
            if (c < '0' || c > '9') {
                err = "invalid port in URL: " + url;
                return false;
            }
        }
        out.port = p;
    } else {
        out.host = authority;
        out.port = (out.scheme == "https") ? "443" : "80";
    }

    out.path_and_query = path.empty() ? "/" : path;
    return true;
}

// Set a socket to (non-)blocking. Returns whether it succeeded.
bool set_nonblocking(int fd, bool nonblocking) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    if (nonblocking) {
        flags |= O_NONBLOCK;
    } else {
        flags &= ~O_NONBLOCK;
    }
    return fcntl(fd, F_SETFL, flags) == 0;
}

// Non-blocking connect with a bounded timeout via select().
bool connect_with_timeout(int fd, const struct sockaddr* addr, socklen_t addrlen,
                          double timeout_s) {
    if (!set_nonblocking(fd, true)) {
        return false;
    }
    int rc = ::connect(fd, addr, addrlen);
    if (rc == 0) {
        // Connected immediately (typically loopback).
        set_nonblocking(fd, false);
        return true;
    }
    if (errno != EINPROGRESS) {
        return false;
    }

    // Wait for the socket to become writable (= connected) within the timeout.
    fd_set wfds;
    FD_ZERO(&wfds);
    FD_SET(fd, &wfds);
    struct timeval tv;
    tv.tv_sec = static_cast<long>(timeout_s);
    tv.tv_usec = static_cast<long>((timeout_s - tv.tv_sec) * 1e6);

    rc = ::select(fd + 1, nullptr, &wfds, nullptr, &tv);
    if (rc <= 0) {
        // 0 = timeout, <0 = error.
        return false;
    }

    // Check that no error is pending on the socket (e.g. a connection refused
    // that arrived asynchronously).
    int soerr = 0;
    socklen_t len = sizeof(soerr);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &len) < 0 || soerr != 0) {
        return false;
    }
    set_nonblocking(fd, false);
    return true;
}

// Set read/write timeouts so a hanging server cannot hold us fast.
void set_socket_timeouts(int fd, double timeout_s) {
    struct timeval tv;
    tv.tv_sec = static_cast<long>(timeout_s);
    tv.tv_usec = static_cast<long>((timeout_s - tv.tv_sec) * 1e6);
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

// Write the whole buffer; returns whether it succeeded within the timeout.
bool write_all(int fd, const char* data, std::size_t len) {
    std::size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            return false;  // error or timeout (SO_SNDTIMEO -> EAGAIN)
        }
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

bool find_header_end(const std::string& raw, std::size_t& body_start,
                     std::size_t& header_len) {
    std::string::size_type idx = raw.find("\r\n\r\n");
    if (idx != std::string::npos) {
        header_len = idx;
        body_start = idx + 4;
        return true;
    }
    // Some simple servers may use just "\n\n".
    idx = raw.find("\n\n");
    if (idx != std::string::npos) {
        header_len = idx;
        body_start = idx + 2;
        return true;
    }
    return false;
}

Result parse_response(const std::string& raw) {
    std::size_t body_start = 0;
    std::size_t header_len = 0;
    if (!find_header_end(raw, body_start, header_len)) {
        return Result::failure("incomplete HTTP response");
    }
    std::string head = raw.substr(0, header_len);

    // First line: "HTTP/1.1 200 OK" -> 200.
    std::string::size_type line_end = head.find('\n');
    std::string status_line =
        (line_end == std::string::npos) ? head : head.substr(0, line_end);
    // Trim a trailing '\r'.
    if (!status_line.empty() && status_line.back() == '\r') {
        status_line.pop_back();
    }
    // Split on whitespace, take the second field.
    std::string::size_type sp1 = status_line.find(' ');
    if (sp1 == std::string::npos) {
        return Result::failure("could not read status from: " + status_line);
    }
    std::string::size_type sp2 = status_line.find(' ', sp1 + 1);
    std::string code_str = (sp2 == std::string::npos)
                               ? status_line.substr(sp1 + 1)
                               : status_line.substr(sp1 + 1, sp2 - sp1 - 1);
    int status = 0;
    try {
        status = std::stoi(code_str);
    } catch (...) {
        return Result::failure("could not read status from: " + status_line);
    }

    Response r;
    r.status = status;
    r.body = raw.substr(body_start);
    return Result::success(std::move(r));
}

}  // namespace

Result request(const std::string& method, const std::string& url,
               const std::string& body, bool has_body, const std::string& token,
               const std::string& user_agent, const std::string& idem,
               double timeout_s) {
    Url u;
    std::string err;
    if (!parse_url(url, u, err)) {
        return Result::failure(err);
    }
    if (u.scheme != "http") {
        // TLS cannot be done std-only. We fail clearly; the calling fail-open
        // method swallows the error (no measurement is lost - it is spooled).
        // See the README "TLS".
        return Result::failure(
            "only http:// is supported without a TLS lib (got " + u.scheme +
            ")");
    }

    // Resolve the address. AF_UNSPEC so both IPv4 and IPv6 loopback work.
    struct addrinfo hints;
    std::memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo* res = nullptr;
    int gai = getaddrinfo(u.host.c_str(), u.port.c_str(), &hints, &res);
    if (gai != 0 || res == nullptr) {
        return Result::failure("lookup of " + u.host +
                               " failed: " + gai_strerror(gai));
    }

    // Bounded connect: try each resolved address with connect_timeout.
    int fd = -1;
    std::string last_err = "no address";
    for (struct addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
        int s = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (s < 0) {
            last_err = std::strerror(errno);
            continue;
        }
        if (connect_with_timeout(s, ai->ai_addr, ai->ai_addrlen, timeout_s)) {
            fd = s;
            break;
        }
        last_err = std::strerror(errno);
        ::close(s);
    }
    freeaddrinfo(res);

    if (fd < 0) {
        return Result::failure("could not connect to " + u.host + ":" +
                               u.port + ": " + last_err);
    }

    set_socket_timeouts(fd, timeout_s);

    // Build the request. HTTP/1.0 with "connection: close", so the server closes
    // when the response is sent and we can read to EOF without handling
    // keep-alive.
    std::string req;
    req += method + " " + u.path_and_query + " HTTP/1.0\r\n";
    req += "host: " + u.host + ":" + u.port + "\r\n";
    req += "user-agent: " + user_agent + "\r\n";
    req += "accept: application/json\r\n";
    req += "connection: close\r\n";
    if (!token.empty()) {
        req += "authorization: Bearer " + token + "\r\n";
    }
    if (!idem.empty()) {
        req += "idempotency-key: " + idem + "\r\n";
    }
    if (has_body) {
        req += "content-type: application/json\r\n";
        req += "content-length: " + std::to_string(body.size()) + "\r\n";
    }
    req += "\r\n";

    if (!write_all(fd, req.data(), req.size())) {
        ::close(fd);
        return Result::failure("write failed");
    }
    if (has_body && !body.empty()) {
        if (!write_all(fd, body.data(), body.size())) {
            ::close(fd);
            return Result::failure("write body failed");
        }
    }

    // Read the whole response. "connection: close" -> the server closes at the
    // end, so we read to EOF. The read timeout (SO_RCVTIMEO) breaks us out if
    // the server never answers.
    std::string raw;
    char buf[4096];
    for (;;) {
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n > 0) {
            raw.append(buf, static_cast<std::size_t>(n));
        } else if (n == 0) {
            break;  // EOF - the server closed
        } else {
            // Error or timeout. If we already have the headers, we may still be
            // able to parse; otherwise it is a genuine error.
            std::size_t bs = 0, hl = 0;
            if (!raw.empty() && find_header_end(raw, bs, hl)) {
                break;
            }
            ::close(fd);
            return Result::failure(std::string("read failed: ") +
                                   std::strerror(errno));
        }
    }
    ::close(fd);

    return parse_response(raw);
}

}  // namespace http
}  // namespace batchwatch
