// HTTP/1.0 rullet i haanden over en POSIX BSD-socket.
//
// C++'s std har ingen HTTP-klient, og HARD-kravet er nul eksterne libs - saa vi
// taler HTTP selv, praecis som Go-, Rust- og Java-klienterne holder sig til
// deres standardbiblioteker. Vi understoetter kun det ene der skal til:
//
// - `GET` og `POST`/`PATCH` med en JSON-krop mod `http://host:port/sti`
// - `Content-Length` (ingen chunked request; svar-body laeses til
//   forbindelsen lukker, "connection: close")
// - en bundet connect-timeout (non-blocking connect + `select`) og
//   `SO_RCVTIMEO`/`SO_SNDTIMEO` paa socket'en, saa en server der accepterer men
//   aldrig svarer ikke kan holde os fanget
//
// Kun `http://` - klienten defaulter til `https://batchwatch.dev`, men TLS kan
// ikke laves uden en ekstern lib, saa en `https`-URL uden en TLS-terminerende
// proxy giver en fejl her, som de offentlige metoder saa sluger (fail-open).
// Til test og til en lokal/proxied opsaetning er `http://` alt der skal til.
// HELE dette valg er dokumenteret i README under "TLS".
#ifndef BATCHWATCH_HTTP_HPP
#define BATCHWATCH_HTTP_HPP

#include <cstdint>
#include <string>

namespace batchwatch {
namespace http {

// Et minimalt HTTP-svar: statuskode og raa body.
struct Response {
    int status = 0;
    std::string body;
};

// Resultatet af et kald: enten et svar eller en fejltekst. Kun teksten
// betyder noget - de offentlige metoder logger den til debug-loggeren og
// sluger den.
struct Result {
    bool ok = false;
    Response response;
    std::string error;

    static Result success(Response r) {
        Result out;
        out.ok = true;
        out.response = std::move(r);
        return out;
    }
    static Result failure(std::string msg) {
        Result out;
        out.ok = false;
        out.error = std::move(msg);
        return out;
    }
};

// Udfoer eet HTTP-kald. `body` er allerede-serialiseret JSON (tom => ingen
// krop; brug `has_body` til at skelne en tom-men-tilstede krop). `timeout_s`
// gaelder baade connect, read og write.
//
// Returnerer et Result med et Response uanset statuskode; kun transport-fejl
// giver `ok=false`. Kalderen (Batchwatch::call) laver ikke-2xx om til en fejl
// selv, saa baade transport- og HTTP-fejl behandles ens af de offentlige
// metoder.
Result request(const std::string& method, const std::string& url,
               const std::string& body, bool has_body, const std::string& token,
               const std::string& user_agent, double timeout_s);

}  // namespace http
}  // namespace batchwatch

#endif  // BATCHWATCH_HTTP_HPP
