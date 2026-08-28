//! En lillebitte JSON-skriver og -laeser.
//!
//! Klienten skal koere paa det noegne standardbibliotek - ingen serde, intet
//! fra crates.io. `std` har ikke en JSON-parser, saa vi ruller den smule vi
//! har brug for selv: skriv en verdi (objekt/liste/streng/tal/bool/null), og
//! laes serverens svar og spool-linjer tilbage.
//!
//! Skriveren efterligner de andre klienter byte for byte hvor det betyder
//! noget: skraastreger escapes IKKE (saa `endpoint`-stier forbliver laesbare
//! og formatet matcher Python/Go/Java/Ruby/PHP), og `null` bliver til `null` -
//! aldrig udeladt, aldrig lavet om til 0. Objekt-noeglernes raekkefoelge
//! bevares (en `Vec` af par, ikke en `HashMap`), saa en spoolet linje er
//! byte-identisk med de andre klienters.
//!
//! Laeseren er bevidst lempelig: den forstaar praecis det de fem endpoints og
//! spoolformatet kan finde paa at sende, og returnerer `Err` paa noget den
//! ikke forstaar - som en halvskreven spool-linje efter et nedbrud, hvor den
//! kaldende kode saa springer linjen over.

use std::collections::BTreeMap;
use std::fmt::Write as _;

/// En JSON-vaerdi. Praecis de typer klientens kroppe og serverens svar bygges
/// af - intet mere.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    /// Heltal. Tokental og request-antal er altid heltal.
    Int(i64),
    /// Flydende tal. Kommer kun fra serverens svar (fx `duration_s`).
    Float(f64),
    Str(String),
    /// Objekt med bevaret noeglerraekkefoelge - byte-parity med de andre
    /// klienter, der alle skriver noeglerne i indsaettelsesraekkefoelge.
    Object(Vec<(String, Value)>),
    Array(Vec<Value>),
}

impl Value {
    /// Slaa en noegle op i et objekt. `None` for alt der ikke er et objekt
    /// eller ikke har noeglen.
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Object(pairs) => pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Streng-vaerdien, hvis dette er en streng.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Heltalsvaerdien, hvis dette er et tal (heltal eller heltals-agtig
    /// float - serveren kan svare med begge dele).
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(n) => Some(*n),
            Value::Float(f) => Some(*f as i64),
            _ => None,
        }
    }

    /// Kommatalsvaerdien, hvis dette er et tal (float eller heltal - serveren
    /// kan svare med begge). Bruges til de citerede percentiler i #101.
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float(f) => Some(*f),
            Value::Int(n) => Some(*n as f64),
            _ => None,
        }
    }

    /// Antal elementer i et array, ellers `None`.
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Value::Array(a) => Some(a.as_slice()),
            _ => None,
        }
    }
}

/// Bekvem konstruktoer for et objekt fra par, saa kaldekoden slipper for at
/// gentage `Value::Object(vec![...])`.
pub fn object(pairs: Vec<(&str, Value)>) -> Value {
    Value::Object(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

// -------------------------------------------------------------------- skriv

/// Skriv en verdi som JSON. Skraastreger escapes ikke; `Null` bliver til
/// `null`; noeglerraekkefoelgen bevares.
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
            // `write!` mod en String kan ikke fejle.
            let _ = write!(out, "{}", n);
        }
        Value::Float(f) => {
            // Heltal-agtige floats skrives uden decimaler, saa 5.0 ikke laekker
            // som "5.0" hvor de andre klienter skriver "5".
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
            // Skraastreg escapes IKKE - matcher json.dumps / JSON_UNESCAPED_SLASHES
            // i de andre klienter. Kun de rigtige kontroltegn skal escapes.
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

// --------------------------------------------------------------------- laes

/// Laes en JSON-tekst. `Err` ved ugyldig JSON - den kaldende kode bestemmer
/// hvad det betyder (svaret ignoreres, spool-linjen springes over).
pub fn read(text: &str) -> Result<Value, String> {
    let mut p = Parser::new(text);
    p.skip_ws();
    let v = p.parse_value()?;
    p.skip_ws();
    if !p.at_end() {
        return Err("efterfoelgende skrald i JSON".to_string());
    }
    Ok(v)
}

/// Laes og forvent et objekt. `None` hvis teksten er tom eller ikke er et
/// objekt - bekvemt for svar-parsing hvor kun objekter betyder noget.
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
            None => Err("uventet slut paa JSON".to_string()),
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
                return Err("forventede en noegle-streng".to_string());
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(':') {
                return Err("forventede ':' i objekt".to_string());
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
                _ => return Err("forventede ',' eller '}'".to_string()),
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
                _ => return Err("forventede ',' eller ']'".to_string()),
            }
        }
        Ok(Value::Array(items))
    }

    fn parse_string(&mut self) -> Result<String, String> {
        let mut sb = String::new();
        self.i += 1; // aabnende '"'
        while let Some(c) = self.peek() {
            self.i += 1;
            match c {
                '"' => return Ok(sb),
                '\\' => {
                    let e = self.peek().ok_or_else(|| "uafsluttet escape".to_string())?;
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
                                return Err("kort \\u-escape".to_string());
                            }
                            let hex: String = self.chars[self.i..self.i + 4].iter().collect();
                            self.i += 4;
                            let code = u32::from_str_radix(&hex, 16)
                                .map_err(|_| "ugyldig \\u-escape".to_string())?;
                            sb.push(char::from_u32(code).unwrap_or('\u{FFFD}'));
                        }
                        other => return Err(format!("ukendt escape \\{}", other)),
                    }
                }
                other => sb.push(other),
            }
        }
        Err("uafsluttet streng".to_string())
    }

    fn parse_bool(&mut self) -> Result<Value, String> {
        if self.starts_with("true") {
            self.i += 4;
            Ok(Value::Bool(true))
        } else if self.starts_with("false") {
            self.i += 5;
            Ok(Value::Bool(false))
        } else {
            Err("ugyldig bool".to_string())
        }
    }

    fn parse_null(&mut self) -> Result<Value, String> {
        if self.starts_with("null") {
            self.i += 4;
            Ok(Value::Null)
        } else {
            Err("ugyldig null".to_string())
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
            return Err("forventede et tal".to_string());
        }
        if is_float {
            s.parse::<f64>()
                .map(Value::Float)
                .map_err(|_| format!("ugyldigt tal {}", s))
        } else {
            s.parse::<i64>()
                .map(Value::Int)
                .map_err(|_| format!("ugyldigt tal {}", s))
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

/// Bekvemhed: byg et objekt fra en `BTreeMap<String, Value>`, kun brugt hvor
/// raekkefoelgen ikke betyder noget for netvaerket. Klientens kroppe bruger
/// [`object`] i stedet, saa raekkefoelgen er styret.
#[allow(dead_code)]
pub fn from_map(m: BTreeMap<String, Value>) -> Value {
    Value::Object(m.into_iter().collect())
}
