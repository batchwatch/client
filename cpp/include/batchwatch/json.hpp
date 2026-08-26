// En lillebitte JSON-skriver og -laeser.
//
// Klienten skal koere paa det noegne standardbibliotek - ingen eksterne libs,
// hverken til HTTP eller JSON. C++'s std har ingen JSON-parser, saa vi ruller
// den smule vi har brug for selv: skriv en verdi (objekt/liste/streng/tal/
// bool/null), og laes serverens svar og spool-linjer tilbage.
//
// Skriveren efterligner de andre klienter byte for byte hvor det betyder
// noget: skraastreger escapes IKKE (saa `endpoint`-stier forbliver laesbare
// og formatet matcher Python/Go/Rust), og `null` bliver til `null` - aldrig
// udeladt, aldrig lavet om til 0. Objekt-noeglernes raekkefoelge bevares (en
// `vector` af par, ikke et `map`), saa en spoolet linje er byte-identisk med
// de andre klienters.
//
// Laeseren er bevidst lempelig: den forstaar praecis det de fem endpoints og
// spoolformatet kan finde paa at sende, og returnerer en fejl paa noget den
// ikke forstaar - som en halvskreven spool-linje efter et nedbrud, hvor den
// kaldende kode saa springer linjen over.
#ifndef BATCHWATCH_JSON_HPP
#define BATCHWATCH_JSON_HPP

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace batchwatch {
namespace json {

// De JSON-typer klientens kroppe og serverens svar bygges af - intet mere.
enum class Type { Null, Bool, Int, Float, Str, Object, Array };

class Value;

// Et objekt bevarer noeglerraekkefoelge (par i indsaettelsesraekkefoelge) -
// byte-parity med de andre klienter, der alle skriver noeglerne i den
// raekkefoelge de blev sat.
using Pairs = std::vector<std::pair<std::string, Value>>;
using Array = std::vector<Value>;

// En JSON-vaerdi. Bevidst simpel: en type-tag og de felter typen bruger.
// Objekter/arrays holdes bag en unique_ptr saa Value forbliver en vaerdi-type
// der kan kopieres og flyttes uden en variant-header.
class Value {
public:
    // ---- konstruktoerer, een pr. type ----
    Value() : type_(Type::Null) {}                        // null
    static Value null() { return Value(); }
    static Value boolean(bool b) { Value v; v.type_ = Type::Bool; v.bool_ = b; return v; }
    static Value integer(std::int64_t n) { Value v; v.type_ = Type::Int; v.int_ = n; return v; }
    static Value real(double f) { Value v; v.type_ = Type::Float; v.float_ = f; return v; }
    static Value str(std::string s) { Value v; v.type_ = Type::Str; v.str_ = std::move(s); return v; }
    static Value object(Pairs pairs);
    static Value array(Array items);

    // Kopiering/flytning: dyb kopi af objekt/array via unique_ptr.
    Value(const Value& o) { copy_from(o); }
    Value(Value&& o) noexcept = default;
    Value& operator=(const Value& o) { if (this != &o) { copy_from(o); } return *this; }
    Value& operator=(Value&& o) noexcept = default;
    ~Value() = default;

    Type type() const { return type_; }
    bool is_null() const { return type_ == Type::Null; }
    bool is_object() const { return type_ == Type::Object; }
    bool is_array() const { return type_ == Type::Array; }

    // Slaa en noegle op i et objekt. nullptr for alt der ikke er et objekt
    // eller ikke har noeglen.
    const Value* get(const std::string& key) const;

    // Streng-vaerdien, hvis dette er en streng (ellers nullptr).
    const std::string* as_str() const;

    // Heltalsvaerdien, hvis dette er et tal (heltal eller heltals-agtig float
    // - serveren kan svare med begge dele). Skrives til `out`, returnerer om
    // det lykkedes.
    bool as_i64(std::int64_t& out) const;

    // Den raa double, hvis dette er en Float. Kun serverens svar producerer
    // Floats (fx `duration_s`); klienten sender dem aldrig.
    double as_double() const { return float_; }

    bool as_bool() const { return type_ == Type::Bool && bool_; }

    // Adgang til objektets par / arrayets elementer (tom hvis forkert type).
    const Pairs& pairs() const { return *pairs_; }
    const Array& items() const { return *items_; }
    bool operator==(const Value& o) const;
    bool operator!=(const Value& o) const { return !(*this == o); }

private:
    void copy_from(const Value& o);

    Type type_;
    bool bool_ = false;
    std::int64_t int_ = 0;
    double float_ = 0.0;
    std::string str_;
    std::unique_ptr<Pairs> pairs_;
    std::unique_ptr<Array> items_;
};

// Bekvem konstruktoer for et objekt fra par med streng-literaler.
Value make_object(std::vector<std::pair<const char*, Value>> pairs);

// ---------------------------------------------------------------- skriv

// Skriv en verdi som JSON. Skraastreger escapes ikke; Null bliver til `null`;
// noeglerraekkefoelgen bevares.
std::string write(const Value& v);

// ---------------------------------------------------------------- laes

// Laes en JSON-tekst. `ok` saettes falsk ved ugyldig JSON - den kaldende kode
// bestemmer hvad det betyder (svaret ignoreres, spool-linjen springes over).
Value read(const std::string& text, bool& ok);

// Laes og forvent et objekt. is_null()-vaerdi hvis teksten er tom eller ikke
// er et objekt - bekvemt for svar-parsing hvor kun objekter betyder noget.
Value read_object(const std::string& text);

}  // namespace json
}  // namespace batchwatch

#endif  // BATCHWATCH_JSON_HPP
