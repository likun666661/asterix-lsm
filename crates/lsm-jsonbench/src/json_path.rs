use std::fmt::{self, Write};

/// Find the last value for each object member along a dot-separated path.
/// The entire input is validated, including values following the match.
pub(crate) fn extract<'a>(raw: &'a str, path: &str) -> Option<JsonString<'a>> {
    let path = path.strip_prefix("$.")?;
    let mut parser = Parser { rest: raw };
    let found = parser.value(Some(path), 0).ok()?;
    parser.whitespace();
    parser.rest.is_empty().then_some(found).flatten()
}

#[derive(Clone, Copy)]
pub(crate) struct JsonString<'a> {
    raw: &'a str,
    escaped: bool,
}

impl JsonString<'_> {
    pub(crate) fn write_to(self, output: &mut impl Write) -> fmt::Result {
        self.segments(|part| output.write_str(part))
    }

    fn matches(self, expected: &str) -> bool {
        if !self.escaped {
            return self.raw == expected;
        }
        let mut expected = expected;
        self.segments(|part| {
            expected = expected.strip_prefix(part).ok_or(fmt::Error)?;
            Ok(())
        })
        .is_ok()
            && expected.is_empty()
    }

    fn segments(self, mut visit: impl FnMut(&str) -> fmt::Result) -> fmt::Result {
        let mut raw = self.raw;
        if self.escaped {
            while let Some((prefix, rest)) = raw.split_once('\\') {
                visit(prefix)?;
                let (character, len) = escape(rest.as_bytes()).ok_or(fmt::Error)?;
                visit(character.encode_utf8(&mut [0; 4]))?;
                raw = &rest[len..];
            }
        }
        visit(raw)
    }
}

struct Parser<'a> {
    rest: &'a str,
}

type Parsed<T> = Result<T, ()>;

impl<'a> Parser<'a> {
    fn whitespace(&mut self) {
        self.rest = self.rest.trim_start_matches([' ', '\t', '\r', '\n']);
    }

    fn eat(&mut self, expected: char) -> bool {
        if let Some(rest) = self.rest.strip_prefix(expected) {
            self.rest = rest;
            true
        } else {
            false
        }
    }

    // The limit matches serde_json's default nesting budget and bounds stack
    // usage independently of the record size.
    fn value(&mut self, path: Option<&str>, depth: u8) -> Parsed<Option<JsonString<'a>>> {
        self.whitespace();
        match self.rest.as_bytes().first() {
            Some(b'{') if depth < 127 => self.object(path, depth + 1),
            Some(b'[') if depth < 127 => {
                self.rest = &self.rest[1..];
                self.whitespace();
                if !self.eat(']') {
                    loop {
                        self.value(None, depth + 1)?;
                        self.whitespace();
                        if self.eat(']') {
                            break;
                        }
                        if !self.eat(',') {
                            return Err(());
                        }
                    }
                }
                Ok(None)
            }
            Some(b'"') => self.string().map(|_| None),
            Some(b't') => self.literal("true"),
            Some(b'f') => self.literal("false"),
            Some(b'n') => self.literal("null"),
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => Err(()),
        }
    }

    fn object(&mut self, path: Option<&str>, depth: u8) -> Parsed<Option<JsonString<'a>>> {
        self.rest = &self.rest[1..];
        self.whitespace();
        if self.eat('}') {
            return Ok(None);
        }
        let path = path.map(|path| {
            path.split_once('.')
                .map_or((path, None), |(head, tail)| (head, Some(tail)))
        });
        let mut found = None;
        loop {
            self.whitespace();
            let key = self.string()?;
            self.whitespace();
            if !self.eat(':') {
                return Err(());
            }
            if let Some((head, tail)) = path
                && key.matches(head)
            {
                if let Some(tail) = tail {
                    // An empty final segment can be an actual member name.
                    self.whitespace();
                    found = if self.rest.starts_with('{') {
                        self.value(Some(tail), depth)?
                    } else {
                        self.value(None, depth)?
                    };
                } else {
                    self.whitespace();
                    found = if self.rest.starts_with('"') {
                        Some(self.string()?)
                    } else {
                        self.value(None, depth)?
                    };
                }
            } else {
                self.value(None, depth)?;
            }
            self.whitespace();
            if self.eat('}') {
                return Ok(found);
            }
            if !self.eat(',') {
                return Err(());
            }
        }
    }

    fn string(&mut self) -> Parsed<JsonString<'a>> {
        if !self.eat('"') {
            return Err(());
        }
        let mut escaped = false;
        let mut pos = 0;
        let bytes = self.rest.as_bytes();
        while let Some(&byte) = bytes.get(pos) {
            match byte {
                b'"' => {
                    let raw = &self.rest[..pos];
                    self.rest = &self.rest[pos + 1..];
                    return Ok(JsonString { raw, escaped });
                }
                b'\\' => {
                    escaped = true;
                    pos += 1 + escape(&bytes[pos + 1..]).ok_or(())?.1;
                }
                0..=0x1f => return Err(()),
                _ => pos += 1,
            }
        }
        Err(())
    }

    fn literal(&mut self, literal: &str) -> Parsed<Option<JsonString<'a>>> {
        self.rest = self.rest.strip_prefix(literal).ok_or(())?;
        Ok(None)
    }

    fn number(&mut self) -> Parsed<Option<JsonString<'a>>> {
        let start = self.rest;
        self.eat('-');
        if !self.eat('0') {
            self.digits()?;
        }
        if self.eat('.') {
            self.digits()?;
        }
        let has_exponent = self.eat('e') || self.eat('E');
        if has_exponent {
            if !self.eat('+') {
                self.eat('-');
            }
            self.digits()?;
        }
        let number = &start[..start.len() - self.rest.len()];
        if (has_exponent || number.len() >= 19)
            && !number.parse::<f64>().map_err(|_| ())?.is_finite()
        {
            return Err(());
        }
        Ok(None)
    }

    fn digits(&mut self) -> Parsed<()> {
        let rest = self.rest.trim_start_matches(|c: char| c.is_ascii_digit());
        if rest.len() == self.rest.len() {
            return Err(());
        }
        self.rest = rest;
        Ok(())
    }
}

fn escape(bytes: &[u8]) -> Option<(char, usize)> {
    let simple = match bytes.first()? {
        b'"' => '"',
        b'\\' => '\\',
        b'/' => '/',
        b'b' => '\u{0008}',
        b'f' => '\u{000c}',
        b'n' => '\n',
        b'r' => '\r',
        b't' => '\t',
        b'u' => {
            let high = hex(bytes.get(1..5)?)?;
            return if (0xd800..=0xdbff).contains(&high) {
                let low = hex(bytes.get(5..)?.strip_prefix(b"\\u")?.get(..4)?)?;
                if !(0xdc00..=0xdfff).contains(&low) {
                    return None;
                }
                let scalar = 0x10000 + ((high - 0xd800) << 10) + (low - 0xdc00);
                Some((char::from_u32(scalar)?, 11))
            } else {
                Some((char::from_u32(high)?, 5))
            };
        }
        _ => return None,
    };
    Some((simple, 1))
}

fn hex(bytes: &[u8]) -> Option<u32> {
    bytes.iter().try_fold(0, |number, &byte| {
        char::from(byte)
            .to_digit(16)
            .map(|digit| number * 16 + digit)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_json_extractor_matches_serde_json_edge_cases() {
        let cases = [
            r#"{"commit":{"record":{"text":"é🐦"}},"ignored":[0,-2.3e+8,true,false,null,{"text":"shadow"}]}"#,
            r#"{"commit":{"record":{"text":"\uD83D\uDC26 \/ \" \\ \b \f \n \r \t \u00E9"}}}"#,
            r#"{"commit":{"reco\u0072d":{"te\u0078t":"escaped name"}},"text":"wrong depth"}"#,
            r#"{"commit":{"record":{"text":"first","text":"last"}}}"#,
            r#"{"commit":{"record":{"text":"first"}},"commit":{"record":{"text":null}}}"#,
            r#"{"commit":{"record":{"text":["a","b"]}},"":{"":"empty keys"}}"#,
            r#"{"commit":{"record":{"text":"valid"}},"bad":[1,]}"#,
            r#"{"commit":{"record":{"text":"valid"}},"bad":"\uD800"}"#,
            r#"{"commit":{"record":{"text":"\uDD00"}}}"#,
            r#"{"commit":{"record":{"text":"valid"}},"bad":01}"#,
            r#"{"commit":{"record":{"text":"valid"}}} trailing"#,
            r#"{"commit":{"record":{"text":"valid"}},"bad":9e999}"#,
            r#"{"commit":{"record":{"text":""}},"":{"text":"leading empty key"}}"#,
            r#"{"did":"did:plc:3oejqpgv3ob7zpjnbheliprh","time_us":1732206349000167,"kind":"commit","commit":{"operation":"create","collection":"app.bsky.feed.post","rkey":"3lb","record":{"text":"Bluesky","langs":["en"]}}}"#,
            r#"["top-level array",{"commit":{"record":{"text":"wrong"}}}]"#,
        ];
        for raw in cases {
            for path in [
                "$.commit.record.text",
                "$.commit.record.missing",
                "$..",
                "$..text",
                "$.did",
                "$.kind",
                "bad",
            ] {
                let expected = serde_json::from_str::<serde_json::Value>(raw)
                    .ok()
                    .and_then(|json| {
                        path.strip_prefix("$.")?
                            .split('.')
                            .try_fold(&json, |value, key| value.get(key))?
                            .as_str()
                            .map(str::to_owned)
                    });
                let actual = extract(raw, path).map(|found| {
                    let mut output = String::new();
                    found.write_to(&mut output).unwrap();
                    output
                });
                assert_eq!(actual, expected, "{path} in {raw}");
            }
        }
    }
}
