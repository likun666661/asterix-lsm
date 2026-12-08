//! JSON text is used at ingress and egress. The column codecs work on typed values.

use std::fmt::Write;

use crate::{Result, error::corrupt};

pub(crate) const MAX_DEPTH: usize = 128;

thread_local! {
    static TEXT_OPERATIONS: std::cell::Cell<JsonTextOperations> =
        const { std::cell::Cell::new(JsonTextOperations { parses: 0, serializes: 0 }) };
}

/// Counts JSON text operations on the calling thread. Take snapshots around
/// synchronous compaction to measure text conversion independently of I/O.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JsonTextOperations {
    pub parses: u64,
    pub serializes: u64,
}

pub fn json_text_operations() -> JsonTextOperations {
    TEXT_OPERATIONS.get()
}

#[derive(Clone, Debug, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    /// A valid decimal whose value cannot round-trip through the compact f64 representation.
    Number(String),
    Str(String),
    Array(Vec<JsonValue>),
    Object(Vec<(String, JsonValue)>),
}

impl JsonValue {
    pub fn parse(input: &str) -> Result<Self> {
        let mut stats = TEXT_OPERATIONS.get();
        stats.parses += 1;
        TEXT_OPERATIONS.set(stats);
        let mut parser = Parser { input, pos: 0 };
        let value = parser.value(0)?;
        parser.space();
        if parser.pos != input.len() {
            return Err(parser.error());
        }
        Ok(value)
    }

    pub fn to_json(&self) -> Result<String> {
        let mut stats = TEXT_OPERATIONS.get();
        stats.serializes += 1;
        TEXT_OPERATIONS.set(stats);
        let mut out = String::new();
        self.write(&mut out, 0)?;
        Ok(out)
    }

    pub fn field(&self, name: &str) -> Option<&Self> {
        match self {
            Self::Object(fields) => fields.iter().find(|(key, _)| key == name).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Object member order is immaterial. Repeated names retain their occurrences
    /// and occurrence order, since RFC 8259 does not assign them a common meaning.
    pub fn semantic_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Object(a), Self::Object(b)) => {
                if a.len() != b.len() {
                    return false;
                }
                let equal = |((ak, av), (bk, bv)): (&(String, Self), &(String, Self))| {
                    ak == bk && av.semantic_eq(bv)
                };
                if a.iter().zip(b).all(equal) {
                    return true;
                }
                let mut a: Vec<_> = a.iter().collect();
                let mut b: Vec<_> = b.iter().collect();
                a.sort_by(|a, b| a.0.cmp(&b.0));
                b.sort_by(|a, b| a.0.cmp(&b.0));
                a.into_iter().zip(b).all(equal)
            }
            (Self::Array(a), Self::Array(b)) => {
                a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.semantic_eq(b))
            }
            (Self::Float64(a), Self::Float64(b)) => a.to_bits() == b.to_bits(),
            (Self::Number(a), Self::Number(b)) => {
                a == b || decimal(a).zip(decimal(b)).is_some_and(|(a, b)| a == b)
            }
            _ => self == other,
        }
    }

    fn write(&self, out: &mut String, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(corrupt("JSON nesting limit exceeded"));
        }
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
            Self::Int64(v) => write!(out, "{v}").unwrap(),
            Self::Float64(v) if v.is_finite() => write!(out, "{v:?}").unwrap(),
            Self::Float64(_) => return Err(corrupt("non-finite JSON float")),
            Self::Number(v) => {
                let mut parser = Parser { input: v, pos: 0 };
                parser.number()?;
                if parser.pos != v.len() {
                    return Err(parser.error());
                }
                out.push_str(v);
            }
            Self::Str(v) => string(out, v),
            Self::Array(values) => {
                out.push('[');
                for (i, v) in values.iter().enumerate() {
                    if i != 0 {
                        out.push(',');
                    }
                    v.write(out, depth + 1)?;
                }
                out.push(']');
            }
            Self::Object(fields) => {
                out.push('{');
                for (i, (key, v)) in fields.iter().enumerate() {
                    if i != 0 {
                        out.push(',');
                    }
                    string(out, key);
                    out.push(':');
                    v.write(out, depth + 1)?;
                }
                out.push('}');
            }
        }
        Ok(())
    }
}

fn string(out: &mut String, value: &str) {
    out.push('"');
    let mut start = 0;
    for (i, b) in value.bytes().enumerate() {
        let escape = match b {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            8 => "\\b",
            12 => "\\f",
            0..=31 => {
                out.push_str(&value[start..i]);
                write!(out, "\\u{b:04x}").unwrap();
                start = i + 1;
                continue;
            }
            _ => continue,
        };
        out.push_str(&value[start..i]);
        out.push_str(escape);
        start = i + 1;
    }
    out.push_str(&value[start..]);
    out.push('"');
}

struct Parser<'a> {
    input: &'a str,
    pos: usize,
}

impl Parser<'_> {
    fn error(&self) -> crate::Error {
        corrupt(format!("invalid JSON at byte {}", self.pos))
    }

    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.pos).copied()
    }

    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\n' | b'\r' | b'\t')) {
            self.pos += 1;
        }
    }

    fn eat(&mut self, byte: u8) -> bool {
        if self.peek() == Some(byte) {
            self.pos += 1;
            return true;
        }
        false
    }

    fn expect(&mut self, byte: u8) -> Result<()> {
        self.eat(byte).then_some(()).ok_or_else(|| self.error())
    }

    fn keyword(&mut self, word: &str, value: JsonValue) -> Result<JsonValue> {
        if !self.input[self.pos..].starts_with(word) {
            return Err(self.error());
        }
        self.pos += word.len();
        Ok(value)
    }

    fn value(&mut self, depth: usize) -> Result<JsonValue> {
        if depth > MAX_DEPTH {
            return Err(self.error());
        }
        self.space();
        match self.peek() {
            Some(b'n') => self.keyword("null", JsonValue::Null),
            Some(b't') => self.keyword("true", JsonValue::Bool(true)),
            Some(b'f') => self.keyword("false", JsonValue::Bool(false)),
            Some(b'"') => self.string().map(JsonValue::Str),
            Some(b'-' | b'0'..=b'9') => self.number(),
            Some(b'[') => {
                self.pos += 1;
                self.space();
                let mut values = Vec::new();
                if !self.eat(b']') {
                    loop {
                        values.push(self.value(depth + 1)?);
                        self.space();
                        if self.eat(b']') {
                            break;
                        }
                        self.expect(b',')?;
                    }
                }
                Ok(JsonValue::Array(values))
            }
            Some(b'{') => {
                self.pos += 1;
                self.space();
                let mut fields = Vec::new();
                if !self.eat(b'}') {
                    loop {
                        self.expect(b'"')?;
                        self.pos -= 1;
                        let name = self.string()?;
                        self.space();
                        self.expect(b':')?;
                        fields.push((name, self.value(depth + 1)?));
                        self.space();
                        if self.eat(b'}') {
                            break;
                        }
                        self.expect(b',')?;
                        self.space();
                    }
                }
                Ok(JsonValue::Object(fields))
            }
            _ => Err(self.error()),
        }
    }

    fn string(&mut self) -> Result<String> {
        self.expect(b'"')?;
        let mut start = self.pos;
        let mut out = String::new();
        while let Some(b) = self.peek() {
            self.pos += 1;
            match b {
                b'"' => {
                    out.push_str(&self.input[start..self.pos - 1]);
                    return Ok(out);
                }
                0..=31 => return Err(self.error()),
                b'\\' => {
                    out.push_str(&self.input[start..self.pos - 1]);
                    let escape = self.peek().ok_or_else(|| self.error())?;
                    self.pos += 1;
                    let ch = match escape {
                        b'"' | b'\\' | b'/' => char::from(escape),
                        b'b' => '\u{8}',
                        b'f' => '\u{c}',
                        b'n' => '\n',
                        b'r' => '\r',
                        b't' => '\t',
                        b'u' => {
                            let hi = self.hex()?;
                            let code = if (0xd800..=0xdbff).contains(&hi) {
                                self.expect(b'\\')?;
                                self.expect(b'u')?;
                                let lo = self.hex()?;
                                if !(0xdc00..=0xdfff).contains(&lo) {
                                    return Err(self.error());
                                }
                                0x10000 + ((hi - 0xd800) << 10) + lo - 0xdc00
                            } else {
                                hi
                            };
                            char::from_u32(code).ok_or_else(|| self.error())?
                        }
                        _ => return Err(self.error()),
                    };
                    out.push(ch);
                    start = self.pos;
                }
                _ => {}
            }
        }
        Err(self.error())
    }

    fn hex(&mut self) -> Result<u32> {
        let mut code = 0;
        for _ in 0..4 {
            let digit = self.peek().and_then(|b| char::from(b).to_digit(16));
            code = (code << 4) | digit.ok_or_else(|| self.error())?;
            self.pos += 1;
        }
        Ok(code)
    }

    fn digits(&mut self) {
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
    }

    fn require_digits(&mut self) -> Result<()> {
        let before = self.pos;
        self.digits();
        (self.pos != before)
            .then_some(())
            .ok_or_else(|| self.error())
    }

    fn number(&mut self) -> Result<JsonValue> {
        let start = self.pos;
        self.eat(b'-');
        if !self.eat(b'0') {
            self.require_digits()?;
        }
        let fraction = self.eat(b'.');
        if fraction {
            self.require_digits()?;
        }
        let exponent = self.eat(b'e') || self.eat(b'E');
        if exponent {
            if !self.eat(b'+') {
                self.eat(b'-');
            }
            self.require_digits()?;
        }
        let token = &self.input[start..self.pos];
        if !fraction && !exponent {
            return Ok(token
                .parse()
                .map_or_else(|_| JsonValue::Number(token.to_owned()), JsonValue::Int64));
        }
        if let Ok(float) = token.parse::<f64>()
            && float.is_finite()
            && decimal(token)
                .zip(decimal(&format!("{float:?}")))
                .is_some_and(|(a, b)| a == b)
        {
            return Ok(JsonValue::Float64(float));
        }
        Ok(JsonValue::Number(token.to_owned()))
    }
}

/// Sign, significant digits and base-10 exponent, excluding insignificant zeros.
fn decimal(token: &str) -> Option<(bool, String, i64)> {
    let negative = token.starts_with('-');
    let token = token.strip_prefix('-').unwrap_or(token);
    let (mantissa, exponent) = token.split_once(['e', 'E']).unwrap_or((token, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = [whole, fraction].concat();
    let significant = digits.trim_start_matches('0').trim_end_matches('0');
    if significant.is_empty() {
        return Some((negative, String::new(), 0));
    }
    let trailing = digits.len() - digits.trim_end_matches('0').len();
    let scale = i64::try_from(trailing).ok()? - i64::try_from(fraction.len()).ok()?;
    Some((
        negative,
        significant.to_owned(),
        exponent.parse::<i64>().ok()?.checked_add(scale)?,
    ))
}
