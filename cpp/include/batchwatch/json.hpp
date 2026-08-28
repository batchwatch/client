// A tiny JSON writer and reader.
//
// The client must run on the bare standard library - no external libs, neither
// for HTTP nor JSON. C++'s std has no JSON parser, so we roll the little we need
// ourselves: write a value (object/array/string/number/bool/null), and read the
// server's reply and spool lines back.
//
// The writer mirrors the other clients byte for byte where it matters: slashes
// are NOT escaped (so `endpoint` paths stay readable and the format matches
// Python/Go/Rust), and `null` becomes `null` - never omitted, never turned into
// 0. Object-key order is preserved (a `vector` of pairs, not a `map`), so a
// spooled line is byte-identical with the other clients'.
//
// The reader is deliberately lenient: it understands exactly what the five
// endpoints and the spool format may send, and returns an error on anything it
// does not understand - like a half-written spool line after a crash, where the
// calling code then skips the line.
#ifndef BATCHWATCH_JSON_HPP
#define BATCHWATCH_JSON_HPP

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace batchwatch {
namespace json {

// The JSON types the client's bodies and the server's replies are built from -
// nothing more.
enum class Type { Null, Bool, Int, Float, Str, Object, Array };

class Value;

// An object preserves key order (pairs in insertion order) - byte-parity with
// the other clients, which all write the keys in the order they were set.
using Pairs = std::vector<std::pair<std::string, Value>>;
using Array = std::vector<Value>;

// A JSON value. Deliberately simple: a type tag and the fields the type uses.
// Objects/arrays are held behind a unique_ptr so Value stays a value type that
// can be copied and moved without a variant header.
class Value {
public:
    // ---- constructors, one per type ----
    Value() : type_(Type::Null) {}                        // null
    static Value null() { return Value(); }
    static Value boolean(bool b) { Value v; v.type_ = Type::Bool; v.bool_ = b; return v; }
    static Value integer(std::int64_t n) { Value v; v.type_ = Type::Int; v.int_ = n; return v; }
    static Value real(double f) { Value v; v.type_ = Type::Float; v.float_ = f; return v; }
    static Value str(std::string s) { Value v; v.type_ = Type::Str; v.str_ = std::move(s); return v; }
    static Value object(Pairs pairs);
    static Value array(Array items);

    // Copy/move: deep copy of object/array via unique_ptr.
    Value(const Value& o) { copy_from(o); }
    Value(Value&& o) noexcept = default;
    Value& operator=(const Value& o) { if (this != &o) { copy_from(o); } return *this; }
    Value& operator=(Value&& o) noexcept = default;
    ~Value() = default;

    Type type() const { return type_; }
    bool is_null() const { return type_ == Type::Null; }
    bool is_object() const { return type_ == Type::Object; }
    bool is_array() const { return type_ == Type::Array; }

    // Look up a key in an object. nullptr for anything that is not an object or
    // does not have the key.
    const Value* get(const std::string& key) const;

    // The string value, if this is a string (else nullptr).
    const std::string* as_str() const;

    // The integer value, if this is a number (integer or integer-like float -
    // the server can reply with either). Written to `out`, returns whether it
    // succeeded.
    bool as_i64(std::int64_t& out) const;

    // The raw double, if this is a Float. Only the server's replies produce
    // Floats (e.g. `duration_s`); the client never sends them.
    double as_double() const { return float_; }

    bool as_bool() const { return type_ == Type::Bool && bool_; }

    // Access the object's pairs / the array's elements (empty on wrong type).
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

// Convenience constructor for an object from pairs with string literals.
Value make_object(std::vector<std::pair<const char*, Value>> pairs);

// ---------------------------------------------------------------- write

// Write a value as JSON. Slashes are not escaped; Null becomes `null`; key order
// is preserved.
std::string write(const Value& v);

// ---------------------------------------------------------------- read

// Read a JSON text. `ok` is set false on invalid JSON - the calling code decides
// what that means (the reply is ignored, the spool line is skipped).
Value read(const std::string& text, bool& ok);

// Read and expect an object. An is_null() value if the text is empty or is not
// an object - convenient for reply parsing where only objects matter.
Value read_object(const std::string& text);

}  // namespace json
}  // namespace batchwatch

#endif  // BATCHWATCH_JSON_HPP
