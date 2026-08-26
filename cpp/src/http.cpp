// Implementering af HTTP over en POSIX BSD-socket. Se http.hpp for
// designvalgene (nul eksterne libs, kun http://, bundne timeouts).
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

// Delene af en URL vi har brug for.
struct Url {
    std::string scheme;
    std::string host;
    std::string port;  // som streng til getaddrinfo
    std::string path_and_query;
};

bool parse_url(const std::string& url, Url& out, std::string& err) {
    std::string::size_type scheme_end = url.find("://");
    if (scheme_end == std::string::npos) {
        err = "ugyldig URL (mangler skema): " + url;
        return false;
    }
    out.scheme = url.substr(0, scheme_end);
    std::string rest = url.substr(scheme_end + 3);

    // Del host[:port] fra sti.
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

    // rsplit paa ':' for at faa host og evt. port (IPv6 uden [] ignoreres -
    // klienten taler kun til navne og IPv4-loopback).
    std::string::size_type colon = authority.rfind(':');
    if (colon != std::string::npos) {
        out.host = authority.substr(0, colon);
        std::string p = authority.substr(colon + 1);
        // Valider at porten er tal.
        if (p.empty()) {
            err = "ugyldig port i URL: " + url;
            return false;
        }
        for (char c : p) {
            if (c < '0' || c > '9') {
                err = "ugyldig port i URL: " + url;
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

// Saet en socket til (non-)blocking. Returnerer om det lykkedes.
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

// Non-blocking connect med en bundet timeout via select().
bool connect_with_timeout(int fd, const struct sockaddr* addr, socklen_t addrlen,
                          double timeout_s) {
    if (!set_nonblocking(fd, true)) {
        return false;
    }
    int rc = ::connect(fd, addr, addrlen);
    if (rc == 0) {
        // Forbandt med det samme (typisk loopback).
        set_nonblocking(fd, false);
        return true;
    }
    if (errno != EINPROGRESS) {
        return false;
    }

    // Vent paa at socket'en bliver skrivbar (= forbundet) inden for timeouten.
    fd_set wfds;
    FD_ZERO(&wfds);
    FD_SET(fd, &wfds);
    struct timeval tv;
    tv.tv_sec = static_cast<long>(timeout_s);
    tv.tv_usec = static_cast<long>((timeout_s - tv.tv_sec) * 1e6);

    rc = ::select(fd + 1, nullptr, &wfds, nullptr, &tv);
    if (rc <= 0) {
        // 0 = timeout, <0 = fejl.
        return false;
    }

    // Tjek at der ikke ligger en fejl paa socket'en (fx connection refused der
    // kom asynkront).
    int soerr = 0;
    socklen_t len = sizeof(soerr);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &len) < 0 || soerr != 0) {
        return false;
    }
    set_nonblocking(fd, false);
    return true;
}

// Saet read/write-timeouts saa en haengende server ikke holder os fast.
void set_socket_timeouts(int fd, double timeout_s) {
    struct timeval tv;
    tv.tv_sec = static_cast<long>(timeout_s);
    tv.tv_usec = static_cast<long>((timeout_s - tv.tv_sec) * 1e6);
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

// Skriv hele bufferen; returnerer om det lykkedes inden for timeouten.
bool write_all(int fd, const char* data, std::size_t len) {
    std::size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            return false;  // fejl eller timeout (SO_SNDTIMEO -> EAGAIN)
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
    // Nogle simple servere kan bruge bare "\n\n".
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
        return Result::failure("ufuldstaendigt HTTP-svar");
    }
    std::string head = raw.substr(0, header_len);

    // Foerste linje: "HTTP/1.1 200 OK" -> 200.
    std::string::size_type line_end = head.find('\n');
    std::string status_line =
        (line_end == std::string::npos) ? head : head.substr(0, line_end);
    // Trim et efterstillet '\r'.
    if (!status_line.empty() && status_line.back() == '\r') {
        status_line.pop_back();
    }
    // Split paa whitespace, tag det andet felt.
    std::string::size_type sp1 = status_line.find(' ');
    if (sp1 == std::string::npos) {
        return Result::failure("kunne ikke laese status fra: " + status_line);
    }
    std::string::size_type sp2 = status_line.find(' ', sp1 + 1);
    std::string code_str = (sp2 == std::string::npos)
                               ? status_line.substr(sp1 + 1)
                               : status_line.substr(sp1 + 1, sp2 - sp1 - 1);
    int status = 0;
    try {
        status = std::stoi(code_str);
    } catch (...) {
        return Result::failure("kunne ikke laese status fra: " + status_line);
    }

    Response r;
    r.status = status;
    r.body = raw.substr(body_start);
    return Result::success(std::move(r));
}

}  // namespace

Result request(const std::string& method, const std::string& url,
               const std::string& body, bool has_body, const std::string& token,
               const std::string& user_agent, double timeout_s) {
    Url u;
    std::string err;
    if (!parse_url(url, u, err)) {
        return Result::failure(err);
    }
    if (u.scheme != "http") {
        // TLS kan ikke laves std-only. Vi fejler tydeligt; den kaldende
        // fail-open-metode sluger fejlen (ingen maaling gaar tabt - den
        // spooles). Se README "TLS".
        return Result::failure(
            "kun http:// er understoettet uden en TLS-lib (fik " + u.scheme +
            ")");
    }

    // Resolv adressen. AF_UNSPEC saa baade IPv4 og IPv6 loopback virker.
    struct addrinfo hints;
    std::memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo* res = nullptr;
    int gai = getaddrinfo(u.host.c_str(), u.port.c_str(), &hints, &res);
    if (gai != 0 || res == nullptr) {
        return Result::failure("opslag af " + u.host +
                               " fejlede: " + gai_strerror(gai));
    }

    // Bundet connect: proev hver resolveret adresse med connect_timeout.
    int fd = -1;
    std::string last_err = "ingen adresse";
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
        return Result::failure("kunne ikke forbinde til " + u.host + ":" +
                               u.port + ": " + last_err);
    }

    set_socket_timeouts(fd, timeout_s);

    // Byg request. HTTP/1.0 med "connection: close", saa serveren lukker naar
    // svaret er sendt og vi kan laese til EOF uden at haandtere keep-alive.
    std::string req;
    req += method + " " + u.path_and_query + " HTTP/1.0\r\n";
    req += "host: " + u.host + ":" + u.port + "\r\n";
    req += "user-agent: " + user_agent + "\r\n";
    req += "accept: application/json\r\n";
    req += "connection: close\r\n";
    if (!token.empty()) {
        req += "authorization: Bearer " + token + "\r\n";
    }
    if (has_body) {
        req += "content-type: application/json\r\n";
        req += "content-length: " + std::to_string(body.size()) + "\r\n";
    }
    req += "\r\n";

    if (!write_all(fd, req.data(), req.size())) {
        ::close(fd);
        return Result::failure("skriv fejlede");
    }
    if (has_body && !body.empty()) {
        if (!write_all(fd, body.data(), body.size())) {
            ::close(fd);
            return Result::failure("skriv krop fejlede");
        }
    }

    // Laes hele svaret. "connection: close" -> serveren lukker ved slut, saa vi
    // laeser til EOF. Read-timeouten (SO_RCVTIMEO) braekker os ud hvis serveren
    // aldrig svarer.
    std::string raw;
    char buf[4096];
    for (;;) {
        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
        if (n > 0) {
            raw.append(buf, static_cast<std::size_t>(n));
        } else if (n == 0) {
            break;  // EOF - serveren lukkede
        } else {
            // Fejl eller timeout. Hvis vi allerede har headerne, kan vi maaske
            // stadig parse; ellers er det en aegte fejl.
            std::size_t bs = 0, hl = 0;
            if (!raw.empty() && find_header_end(raw, bs, hl)) {
                break;
            }
            ::close(fd);
            return Result::failure(std::string("laes fejlede: ") +
                                   std::strerror(errno));
        }
    }
    ::close(fd);

    return parse_response(raw);
}

}  // namespace http
}  // namespace batchwatch
