//! A tiny JSON writer and reader.
//!
//! The client must run on the bare standard library - no serde, nothing from
//! crates.io. `std` has no JSON parser, so we roll the small bit we need
//! ourselves: write a value (object/array/string/number/bool/null), and read
//! the server's replies and spool lines back.
//!
//! The writer mirrors the other clients byte for byte where it matters: slashes
//! are NOT escaped (so `endpoint` paths stay readable and the format matches
//! Python/Go/Java/Ruby/PHP), and `null` becomes `null` - never omitted, never
//! turned into 0. Object-key order is preserved (a `Vec` of pairs, not a
//! `HashMap`), so a spooled line is byte-identical to the other clients'.
//!
//! The reader is deliberately lenient: it understands exactly what the five
//! endpoints and the spool format can send, and returns `Err` on anything it
//! does not understand - such as a half-written spool line after a crash, where
//! the calling code then skips the line.

use std::collections::BTreeMap;
use std::fmt::Write as _;

/// A JSON value. Exactly the types the client's bodies and the server's replies
/// are built from - nothing more.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    /// Integer. Token counts and request counts are always integers.
    Int(i64),
    /// Floating-point number. Comes only from the server's replies (e.g.
    /// `duration_s`).
    Float(f64),
    Str(String),
    /// Object with preserved key order - byte-parity with the other clients,
    /// which all write the keys in insertion order.
    Object(Vec<(String, Value)>),
    Array(Vec<Value>),
}

impl Value {
    /// Look up a key in an object. `None` for anything that is not an object or
    /// does not have the key.
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Object(pairs) => pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// The string value, if this is a string.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// The integer value, if this is a number (integer or integer-like float -
    /// the server may answer with either).
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(n) => Some(*n),
            Value::Float(f) => Some(*f as i64),
            _ => None,
        }
    }

    /// The floating-point value, if this is a number (float or integer - the
    /// server may answer with either). Used for the quoted percentiles in #101.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float(f) => Some(*f),
            Value::Int(n) => Some(*n as f64),
            _ => None,
        }
    }

    /// Number of elements in an array, otherwise `None`.
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(a) => Some(a.as_slice()),
            _ => None,
        }
    }
}

/// Convenience constructor for an object from pairs, so the calling code does
/// not repeat `Value::Object(vec![...])`.
pub fn object(pairs: Vec<(&str, Value)>) -> Value {
    Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

// --------------------------------------------------------------------- write

/// Write a value as JSON. Slashes are not escaped; `Null` becomes `null`; key
/// order is preserved.
pub fn write(v: &Value) -> String {
    let mut out = String::new();
    write_value(&mut out, v);
    out
}

fn write_value(out: &mut String, v: &Value) {
    match v {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int(n) => {
            // `write!` against a String cannot fail.
            let _ = write!(out, "{}", n);
        }
        Value::Float(f) => {
            // Integer-like floats are written without decimals, so 5.0 does not
            // leak as "5.0" where the other clients write "5".
            if f.is_finite() && *f == f.trunc() {
                let _ = write!(out, "{}", *f as i64);
            } else {
                let _ = write!(out, "{}", f);
            }
        }
        Value::Str(s) => write_string(out, s),
        Value::Object(pairs) => {
            out.push('{');
            for (i, (k, val)) in pairs.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_string(out, k);
                out.push(':');
                write_value(out, val);
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_value(out, item);
            }
            out.push(']');
        }
    }
}

fn write_string(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            // Slash is NOT escaped - matches json.dumps / JSON_UNESCAPED_SLASHES
            // in the other clients. Only the real control chars are escaped.
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

// ---------------------------------------------------------------------- read

/// Read a JSON text. `Err` on invalid JSON - the calling code decides what that
/// means (the reply is ignored, the spool line is skipped).
pub fn read(text: &str) -> Result<Value, String> {
    let mut p = Parser::new(text);
    p.skip_ws();
    let v = p.parse_value()?;
    p.skip_ws();
    if !p.at_end() {
        return Err("trailing garbage in JSON".to_string());
    }
    Ok(v)
}

/// Read and expect an object. `None` if the text is empty or not an object -
/// convenient for reply parsing where only objects matter.
pub fn read_object(text: &str) -> Option<Value> {
    if text.trim().is_empty() {
        return None;
    }
    match read(text) {
        Ok(v @ Value::Object(_)) => Some(v),
        _ => None,
    }
}

struct Parser {
    chars: Vec<char>,
    i: usize,
}

impl Parser {
    fn new(s: &str) -> Self {
        Parser {
            chars: s.chars().collect(),
            i: 0,
        }
    }

    fn at_end(&self) -> bool {
        self.i >= self.chars.len()
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.i).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(c) = self.peek() {
            if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
                self.i += 1;
            } else {
                break;
            }
        }
    }

    fn parse_value(&mut self) -> Result<Value, String> {
        self.skip_ws();
        match self.peek() {
            None => Err("unexpected end of JSON".to_string()),
            Some('{') => self.parse_object(),
            Some('[') => self.parse_array(),
            Some('"') => Ok(Value::Str(self.parse_string()?)),
            Some('t') | Some('f') => self.parse_bool(),
            Some('n') => self.parse_null(),
            Some(_) => self.parse_number(),
        }
    }

    fn parse_object(&mut self) -> Result<Value, String> {
        let mut pairs: Vec<(String, Value)> = Vec::new();
        self.i += 1; // '{'
        self.skip_ws();
        if self.peek() == Some('}') {
            self.i += 1;
            return Ok(Value::Object(pairs));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some('"') {
                return Err("expected a key string".to_string());
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(':') {
                return Err("expected ':' in object".to_string());
            }
            self.i += 1; // ':'
            let val = self.parse_value()?;
            pairs.push((key, val));
            self.skip_ws();
            match self.peek() {
                Some('}') => {
                    self.i += 1;
                    break;
                }
                Some(',') => {
                    self.i += 1;
                }
                _ => return Err("expected ',' or '}'".to_string()),
            }
        }
        Ok(Value::Object(pairs))
    }

    fn parse_array(&mut self) -> Result<Value, String> {
        let mut items: Vec<Value> = Vec::new();
        self.i += 1; // '['
        self.skip_ws();
        if self.peek() == Some(']') {
            self.i += 1;
            return Ok(Value::Array(items));
        }
        loop {
            let val = self.parse_value()?;
            items.push(val);
            self.skip_ws();
            match self.peek() {
                Some(']') => {
                    self.i += 1;
                    break;
                }
                Some(',') => {
                    self.i += 1;
                }
                _ => return Err("expected ',' or ']'".to_string()),
            }
        }
        Ok(Value::Array(items))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        let mut sb = String::new();
        self.i += 1; // opening '"'
        while let Some(c) = self.peek() {
            self.i += 1;
            match c {
                '"' => return Ok(sb),
                '\\' => {
                    let e = self.peek().ok_or_else(|| "unterminated escape".to_string())?;
                    self.i += 1;
                    match e {
                        '"' => sb.push('"'),
                        '\\' => sb.push('\\'),
                        '/' => sb.push('/'),
                        'n' => sb.push('\n'),
                        'r' => sb.push('\r'),
                        't' => sb.push('\t'),
                        'b' => sb.push('\u{08}'),
                        'f' => sb.push('\u{0C}'),
                        'u' => {
                            if self.i + 4 > self.chars.len() {
                                return Err("short \\u escape".to_string());
                            }
                            let hex: String = self.chars[self.i..self.i + 4].iter().collect();
                            self.i += 4;
                            let code = u32::from_str_radix(&hex, 16)
                                .map_err(|_| "invalid \\u escape".to_string())?;
                            sb.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
                        }
                        other => return Err(format!("unknown escape \\{}", other)),
                    }
                }
                other => sb.push(other),
            }
        }
        Err("unterminated string".to_string())
    }

    fn parse_bool(&mut self) -> Result<Value, String> {
        if self.starts_with("true") {
            self.i += 4;
            Ok(Value::Bool(true))
        } else if self.starts_with("false") {
            self.i += 5;
            Ok(Value::Bool(false))
        } else {
            Err("invalid bool".to_string())
        }
    }

    fn parse_null(&mut self) -> Result<Value, String> {
        if self.starts_with("null") {
            self.i += 4;
            Ok(Value::Null)
        } else {
            Err("invalid null".to_string())
        }
    }

    fn parse_number(&mut self) -> Result<Value, String> {
        let start = self.i;
        let mut is_float = false;
        while let Some(c) = self.peek() {
            if c == '-' || c == '+' || c.is_ascii_digit() {
                self.i += 1;
            } else if c == '.' || c == 'e' || c == 'E' {
                is_float = true;
                self.i += 1;
            } else {
                break;
            }
        }
        let s: String = self.chars[start..self.i].iter().collect();
        if s.is_empty() {
            return Err("expected a number".to_string());
        }
        if is_float {
            s.parse::<f64>()
                .map(Value::Float)
                .map_err(|_| format!("invalid number {}", s))
        } else {
            s.parse::<i64>()
                .map(Value::Int)
                .map_err(|_| format!("invalid number {}", s))
        }
    }

    fn starts_with(&self, needle: &str) -> bool {
        let end = self.i + needle.chars().count();
        if end > self.chars.len() {
            return false;
        }
        self.chars[self.i..end].iter().copied().eq(needle.chars())
    }
}

/// Convenience: build an object from a `BTreeMap<String, Value>`, used only
/// where order does not matter for the network. The client's bodies use
/// [`object`] instead, so the order is controlled.
#[allow(dead_code)]
pub fn from_map(m: BTreeMap<String, Value>) -> Value {
    Value::Object(m.into_iter().collect())
}
