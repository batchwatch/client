// Implementation of the small JSON writer and reader. See json.hpp for why it
// exists (zero external libs) and which requirements it meets (byte-parity with
// the other clients: preserved key order, `null` written explicitly, slashes not
// escaped).
#include "batchwatch/json.hpp"

#include <cmath>
#include <cstdio>

namespace batchwatch {
namespace json {

Value Value::object(Pairs pairs) {
    Value v;
    v.type_ = Type::Object;
    v.pairs_ = std::unique_ptr<Pairs>(new Pairs(std::move(pairs)));
    return v;
}

Value Value::array(Array items) {
    Value v;
    v.type_ = Type::Array;
    v.items_ = std::unique_ptr<Array>(new Array(std::move(items)));
    return v;
}

void Value::copy_from(const Value& o) {
    type_ = o.type_;
    bool_ = o.bool_;
    int_ = o.int_;
    float_ = o.float_;
    str_ = o.str_;
    pairs_ = o.pairs_ ? std::unique_ptr<Pairs>(new Pairs(*o.pairs_)) : nullptr;
    items_ = o.items_ ? std::unique_ptr<Array>(new Array(*o.items_)) : nullptr;
}

const Value* Value::get(const std::string& key) const {
    if (type_ != Type::Object || !pairs_) {
        return nullptr;
    }
    for (const auto& kv : *pairs_) {
        if (kv.first == key) {
            return &kv.second;
        }
    }
    return nullptr;
}

const std::string* Value::as_str() const {
    return type_ == Type::Str ? &str_ : nullptr;
}

bool Value::as_i64(std::int64_t& out) const {
    if (type_ == Type::Int) {
        out = int_;
        return true;
    }
    if (type_ == Type::Float) {
        out = static_cast<std::int64_t>(float_);
        return true;
    }
    return false;
}

bool Value::operator==(const Value& o) const {
    if (type_ != o.type_) {
        return false;
    }
    switch (type_) {
        case Type::Null:
            return true;
        case Type::Bool:
            return bool_ == o.bool_;
        case Type::Int:
            return int_ == o.int_;
        case Type::Float:
            return float_ == o.float_;
        case Type::Str:
            return str_ == o.str_;
        case Type::Object:
            return (pairs_ && o.pairs_) ? (*pairs_ == *o.pairs_)
                                        : (!pairs_ && !o.pairs_);
        case Type::Array:
            return (items_ && o.items_) ? (*items_ == *o.items_)
                                        : (!items_ && !o.items_);
    }
    return false;
}

Value make_object(std::vector<std::pair<const char*, Value>> pairs) {
    Pairs out;
    out.reserve(pairs.size());
    for (auto& kv : pairs) {
        out.emplace_back(std::string(kv.first), std::move(kv.second));
    }
    return Value::object(std::move(out));
}

// -------------------------------------------------------------------- write

static void write_string(std::string& out, const std::string& s) {
    out.push_back('"');
    for (unsigned char c : s) {
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            case '\b': out += "\\b"; break;
            case '\f': out += "\\f"; break;
            default:
                // Slashes are NOT escaped - matches json.dumps /
                // JSON_UNESCAPED_SLASHES in the other clients. Only the real
                // control characters are escaped.
                if (c < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    out += buf;
                } else {
                    out.push_back(static_cast<char>(c));
                }
        }
    }
    out.push_back('"');
}

static void write_float(std::string& out, double f) {
    // Integer-like floats are written without decimals, so 5.0 does not leak as
    // "5.0" where the other clients write "5". Only the server's replies produce
    // Floats; the client never sends them, so this is only for a theoretical
    // re-serialization of a reply.
    if (std::isfinite(f) && f == std::trunc(f)) {
        out += std::to_string(static_cast<std::int64_t>(f));
    } else {
        char buf[32];
        std::snprintf(buf, sizeof(buf), "%g", f);
        out += buf;
    }
}

static void write_value(std::string& out, const Value& v) {
    switch (v.type()) {
        case Type::Null:
            out += "null";
            break;
        case Type::Bool:
            out += v.as_bool() ? "true" : "false";
            break;
        case Type::Int: {
            std::int64_t n = 0;
            v.as_i64(n);
            out += std::to_string(n);
            break;
        }
        case Type::Float:
            write_float(out, v.as_double());
            break;
        case Type::Str:
            write_string(out, *v.as_str());
            break;
        case Type::Object: {
            out.push_back('{');
            bool first = true;
            for (const auto& kv : v.pairs()) {
                if (!first) out.push_back(',');
                first = false;
                write_string(out, kv.first);
                out.push_back(':');
                write_value(out, kv.second);
            }
            out.push_back('}');
            break;
        }
        case Type::Array: {
            out.push_back('[');
            bool first = true;
            for (const auto& item : v.items()) {
                if (!first) out.push_back(',');
                first = false;
                write_value(out, item);
            }
            out.push_back(']');
            break;
        }
    }
}

std::string write(const Value& v) {
    std::string out;
    write_value(out, v);
    return out;
}

// -------------------------------------------------------------------- read

namespace {

class Parser {
public:
    explicit Parser(const std::string& s) : s_(s), i_(0) {}

    bool at_end() const { return i_ >= s_.size(); }

    void skip_ws() {
        while (i_ < s_.size()) {
            char c = s_[i_];
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                ++i_;
            } else {
                break;
            }
        }
    }

    bool parse_value(Value& out) {
        skip_ws();
        if (at_end()) return false;
        char c = s_[i_];
        switch (c) {
            case '{': return parse_object(out);
            case '[': return parse_array(out);
            case '"': {
                std::string str;
                if (!parse_string(str)) return false;
                out = Value::str(std::move(str));
                return true;
            }
            case 't':
            case 'f': return parse_bool(out);
            case 'n': return parse_null(out);
            default: return parse_number(out);
        }
    }

private:
    bool parse_object(Value& out) {
        Pairs pairs;
        ++i_;  // '{'
        skip_ws();
        if (!at_end() && s_[i_] == '}') {
            ++i_;
            out = Value::object(std::move(pairs));
            return true;
        }
        for (;;) {
            skip_ws();
            if (at_end() || s_[i_] != '"') return false;  // expected a key
            std::string key;
            if (!parse_string(key)) return false;
            skip_ws();
            if (at_end() || s_[i_] != ':') return false;
            ++i_;  // ':'
            Value val;
            if (!parse_value(val)) return false;
            pairs.emplace_back(std::move(key), std::move(val));
            skip_ws();
            if (at_end()) return false;
            if (s_[i_] == '}') { ++i_; break; }
            if (s_[i_] == ',') { ++i_; continue; }
            return false;
        }
        out = Value::object(std::move(pairs));
        return true;
    }

    bool parse_array(Value& out) {
        Array items;
        ++i_;  // '['
        skip_ws();
        if (!at_end() && s_[i_] == ']') {
            ++i_;
            out = Value::array(std::move(items));
            return true;
        }
        for (;;) {
            Value val;
            if (!parse_value(val)) return false;
            items.push_back(std::move(val));
            skip_ws();
            if (at_end()) return false;
            if (s_[i_] == ']') { ++i_; break; }
            if (s_[i_] == ',') { ++i_; continue; }
            return false;
        }
        out = Value::array(std::move(items));
        return true;
    }

    bool parse_string(std::string& out) {
        out.clear();
        ++i_;  // opening '"'
        while (i_ < s_.size()) {
            char c = s_[i_++];
            if (c == '"') return true;
            if (c == '\\') {
                if (i_ >= s_.size()) return false;
                char e = s_[i_++];
                switch (e) {
                    case '"': out.push_back('"'); break;
                    case '\\': out.push_back('\\'); break;
                    case '/': out.push_back('/'); break;
                    case 'n': out.push_back('\n'); break;
                    case 'r': out.push_back('\r'); break;
                    case 't': out.push_back('\t'); break;
                    case 'b': out.push_back('\b'); break;
                    case 'f': out.push_back('\f'); break;
                    case 'u': {
                        if (i_ + 4 > s_.size()) return false;
                        unsigned code = 0;
                        for (int k = 0; k < 4; ++k) {
                            char h = s_[i_ + k];
                            code <<= 4;
                            if (h >= '0' && h <= '9') code |= (h - '0');
                            else if (h >= 'a' && h <= 'f') code |= (h - 'a' + 10);
                            else if (h >= 'A' && h <= 'F') code |= (h - 'A' + 10);
                            else return false;
                        }
                        i_ += 4;
                        // BMP only; UTF-8-encode it. For the client's purposes
                        // the server's replies are always ASCII-like, so this is
                        // enough.
                        append_utf8(out, code);
                        break;
                    }
                    default: return false;  // unknown escape
                }
            } else {
                out.push_back(c);
            }
        }
        return false;  // unterminated string
    }

    static void append_utf8(std::string& out, unsigned code) {
        if (code < 0x80) {
            out.push_back(static_cast<char>(code));
        } else if (code < 0x800) {
            out.push_back(static_cast<char>(0xC0 | (code >> 6)));
            out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
        } else {
            out.push_back(static_cast<char>(0xE0 | (code >> 12)));
            out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3F)));
            out.push_back(static_cast<char>(0x80 | (code & 0x3F)));
        }
    }

    bool parse_bool(Value& out) {
        if (starts_with("true")) { i_ += 4; out = Value::boolean(true); return true; }
        if (starts_with("false")) { i_ += 5; out = Value::boolean(false); return true; }
        return false;
    }

    bool parse_null(Value& out) {
        if (starts_with("null")) { i_ += 4; out = Value::null(); return true; }
        return false;
    }

    bool parse_number(Value& out) {
        std::size_t start = i_;
        bool is_float = false;
        while (i_ < s_.size()) {
            char c = s_[i_];
            if (c == '-' || c == '+' || (c >= '0' && c <= '9')) {
                ++i_;
            } else if (c == '.' || c == 'e' || c == 'E') {
                is_float = true;
                ++i_;
            } else {
                break;
            }
        }
        if (i_ == start) return false;
        std::string num = s_.substr(start, i_ - start);
        try {
            if (is_float) {
                out = Value::real(std::stod(num));
            } else {
                out = Value::integer(static_cast<std::int64_t>(std::stoll(num)));
            }
        } catch (...) {
            return false;
        }
        return true;
    }

    bool starts_with(const char* needle) const {
        std::size_t n = 0;
        while (needle[n] != '\0') ++n;
        if (i_ + n > s_.size()) return false;
        for (std::size_t k = 0; k < n; ++k) {
            if (s_[i_ + k] != needle[k]) return false;
        }
        return true;
    }

    const std::string& s_;
    std::size_t i_;
};

}  // namespace

Value read(const std::string& text, bool& ok) {
    Parser p(text);
    p.skip_ws();
    Value v;
    if (!p.parse_value(v)) {
        ok = false;
        return Value::null();
    }
    p.skip_ws();
    if (!p.at_end()) {
        ok = false;  // trailing junk
        return Value::null();
    }
    ok = true;
    return v;
}

Value read_object(const std::string& text) {
    // Empty or whitespace-only -> null.
    bool only_ws = true;
    for (char c : text) {
        if (c != ' ' && c != '\t' && c != '\n' && c != '\r') { only_ws = false; break; }
    }
    if (only_ws) return Value::null();
    bool ok = false;
    Value v = read(text, ok);
    if (ok && v.is_object()) return v;
    return Value::null();
}

}  // namespace json
}  // namespace batchwatch
