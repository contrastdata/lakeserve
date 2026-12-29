//! Reads JSON text into columns, with the leniency and the partial results of Spark's
//! `JacksonParser`: a value that is not of the type of its field leaves that field NULL, one of an
//! array or map leaves the whole array or map NULL, and text that is not JSON leaves every field
//! NULL. Rows are read in one pass without building a document, straight into the buffers of the
//! columns, which drop the values of a row that turns out not to be JSON.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/json/JacksonParser.scala>

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::{Result, exec_err};
use lakeserve_common_datafusion::display::spark_f64_to_string;

use crate::scalar::text_columns::{Column, Struct, push_other};
use crate::scalar::text_format::{ReadMode, TextFormats, is_java_blank, parse_decimal};

/// Jackson's `StreamReadConstraints`.
const MAX_DEPTH: usize = 1000;
const MAX_NUMBER_LEN: usize = 1000;

/// The text is not JSON.
struct Malformed;

type Scanned<T> = std::result::Result<T, Malformed>;

/// A string without its quotes.
#[derive(Clone, Copy)]
struct Text<'a> {
    raw: &'a str,
    escaped: bool,
}

/// A scalar, or the start of an object or array whose content is still to be read.
#[derive(Clone, Copy)]
enum Token<'a> {
    Object,
    Array,
    String(Text<'a>),
    Integer(&'a str),
    Float(&'a str),
    /// `NaN` or an infinity, which Jackson reads without quotes.
    NonFinite(f64),
    Boolean(bool),
    Null,
}

struct Scanner<'a> {
    text: &'a str,
    at: usize,
    depth: usize,
    /// Whether a value did not have the type of its field.
    mismatch: bool,
}

impl<'a> Scanner<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            at: 0,
            depth: 0,
            mismatch: false,
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }

    /// The next byte that is not whitespace.
    #[inline]
    fn next_byte(&mut self) -> Scanned<u8> {
        while let Some(byte) = self.peek() {
            self.at += 1;
            if !matches!(byte, b' ' | b'\n' | b'\r' | b'\t') {
                return Ok(byte);
            }
        }
        Err(Malformed)
    }

    fn value(&mut self) -> Scanned<Token<'a>> {
        let first = self.next_byte()?;
        self.value_after(first)
    }

    #[inline]
    fn value_after(&mut self, first: u8) -> Scanned<Token<'a>> {
        match first {
            b'"' | b'\'' => Ok(Token::String(self.string(first)?)),
            b'0'..=b'9' => self.number(self.at - 1),
            b'-' => match self.peek() {
                Some(b'I') => self
                    .infinity()
                    .map(|()| Token::NonFinite(f64::NEG_INFINITY)),
                _ => self.number(self.at - 1),
            },
            b'{' => self.open(Token::Object),
            b'[' => self.open(Token::Array),
            b't' => self.keyword("rue", Token::Boolean(true)),
            b'f' => self.keyword("alse", Token::Boolean(false)),
            b'n' => self.keyword("ull", Token::Null),
            b'N' => self.keyword("aN", Token::NonFinite(f64::NAN)),
            b'I' => self.keyword("nfinity", Token::NonFinite(f64::INFINITY)),
            b'+' => self.infinity().map(|()| Token::NonFinite(f64::INFINITY)),
            _ => Err(Malformed),
        }
    }

    fn open(&mut self, token: Token<'a>) -> Scanned<Token<'a>> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Malformed);
        }
        Ok(token)
    }

    fn keyword(&mut self, rest: &str, token: Token<'a>) -> Scanned<Token<'a>> {
        if !self.text.as_bytes()[self.at..].starts_with(rest.as_bytes()) {
            return Err(Malformed);
        }
        self.at += rest.len();
        Ok(token)
    }

    /// `INF` or `Infinity` after a sign.
    fn infinity(&mut self) -> Scanned<()> {
        self.keyword("INF", Token::Null)
            .or_else(|_| self.keyword("Infinity", Token::Null))
            .map(|_| ())
    }

    fn string(&mut self, quote: u8) -> Scanned<Text<'a>> {
        let start = self.at;
        let mut escaped = false;
        loop {
            let byte = self.peek().ok_or(Malformed)?;
            self.at += 1;
            if byte == quote {
                let raw = &self.text[start..self.at - 1];
                return Ok(Text { raw, escaped });
            }
            if byte == b'\\' {
                escaped = true;
                match self.peek().ok_or(Malformed)? {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' | b'\'' => self.at += 1,
                    b'u' => {
                        let digits = self.text.as_bytes().get(self.at + 1..self.at + 5);
                        if !digits.is_some_and(|d| d.iter().all(u8::is_ascii_hexdigit)) {
                            return Err(Malformed);
                        }
                        self.at += 5;
                    }
                    _ => return Err(Malformed),
                }
            } else if byte < b' ' {
                return Err(Malformed);
            }
        }
    }

    fn digits(&mut self) -> usize {
        let start = self.at;
        while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
            self.at += 1;
        }
        self.at - start
    }

    fn number(&mut self, start: usize) -> Scanned<Token<'a>> {
        // The first digit is read already, a minus sign is too.
        if self.text.as_bytes()[start] != b'-' {
            self.at = start;
        }
        let whole = self.at;
        let digits = self.digits();
        if digits == 0 || digits > 1 && self.text.as_bytes()[whole] == b'0' {
            return Err(Malformed);
        }
        let mut integer = true;
        if self.peek() == Some(b'.') {
            self.at += 1;
            integer = false;
            if self.digits() == 0 {
                return Err(Malformed);
            }
        }
        if let Some(b'e' | b'E') = self.peek() {
            self.at += 1;
            integer = false;
            if let Some(b'+' | b'-') = self.peek() {
                self.at += 1;
            }
            if self.digits() == 0 {
                return Err(Malformed);
            }
        }
        let text = &self.text[start..self.at];
        if text.len() > MAX_NUMBER_LEN {
            return Err(Malformed);
        }
        Ok(match integer {
            true if text == "-0" => Token::Integer("0"),
            true => Token::Integer(text),
            false => Token::Float(text),
        })
    }

    /// The key of the next member of an object, or `None` at its end. The colon is read too.
    #[inline]
    fn key(&mut self, first: bool) -> Scanned<Option<Text<'a>>> {
        let mut byte = self.next_byte()?;
        if byte == b'}' {
            self.depth -= 1;
            return Ok(None);
        }
        if !first {
            if byte != b',' {
                return Err(Malformed);
            }
            byte = self.next_byte()?;
        }
        if !matches!(byte, b'"' | b'\'') {
            return Err(Malformed);
        }
        let key = self.string(byte)?;
        match self.next_byte()? {
            b':' => Ok(Some(key)),
            _ => Err(Malformed),
        }
    }

    /// The next element of an array, or `None` at its end.
    #[inline]
    fn element(&mut self, first: bool) -> Scanned<Option<Token<'a>>> {
        let mut byte = self.next_byte()?;
        if byte == b']' {
            self.depth -= 1;
            return Ok(None);
        }
        if !first {
            if byte != b',' {
                return Err(Malformed);
            }
            byte = self.next_byte()?;
        }
        self.value_after(byte).map(Some)
    }

    /// Reads the content of an object or array, which has to be JSON even when nothing needs it.
    fn skip(&mut self, token: Token<'a>) -> Scanned<()> {
        let mut first = true;
        match token {
            Token::Object => {
                while self.key(first)?.is_some() {
                    let value = self.value()?;
                    self.skip(value)?;
                    first = false;
                }
            }
            Token::Array => {
                while let Some(value) = self.element(first)? {
                    self.skip(value)?;
                    first = false;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Writes a value as Jackson's generator does.
    fn copy(&mut self, token: Token<'a>, out: &mut Vec<u8>) -> Scanned<()> {
        let mut first = true;
        match token {
            Token::Object => {
                out.push(b'{');
                while let Some(key) = self.key(first)? {
                    if !first {
                        out.push(b',');
                    }
                    first = false;
                    write_quoted(key, out);
                    out.push(b':');
                    let value = self.value()?;
                    self.copy(value, out)?;
                }
                out.push(b'}');
            }
            Token::Array => {
                out.push(b'[');
                while let Some(value) = self.element(first)? {
                    if !first {
                        out.push(b',');
                    }
                    first = false;
                    self.copy(value, out)?;
                }
                out.push(b']');
            }
            Token::String(text) => write_quoted(text, out),
            Token::Integer(text) => out.extend_from_slice(text.as_bytes()),
            Token::Float(text) => {
                let value = text.parse().unwrap_or(f64::NAN);
                write_float(value, out);
            }
            Token::NonFinite(value) => write_float(value, out),
            Token::Boolean(value) => out.extend_from_slice(if value { b"true" } else { b"false" }),
            Token::Null => out.extend_from_slice(b"null"),
        }
        Ok(())
    }
}

fn write_float(value: f64, out: &mut Vec<u8>) {
    let text = spark_f64_to_string(value);
    if value.is_finite() {
        out.extend_from_slice(text.as_bytes());
    } else {
        out.push(b'"');
        out.extend_from_slice(text.as_bytes());
        out.push(b'"');
    }
}

fn write_quoted(text: Text, out: &mut Vec<u8>) {
    let mut decoded = vec![];
    let bytes = match text.escaped {
        true => {
            text.decode(&mut decoded);
            &decoded
        }
        false => text.raw.as_bytes(),
    };
    out.push(b'"');
    for &byte in bytes {
        match byte {
            b'"' | b'\\' => out.extend([b'\\', byte]),
            b'\n' => out.extend(b"\\n"),
            b'\r' => out.extend(b"\\r"),
            b'\t' => out.extend(b"\\t"),
            0x08 => out.extend(b"\\b"),
            0x0c => out.extend(b"\\f"),
            0..b' ' => out.extend(format!("\\u{byte:04X}").as_bytes()),
            _ => out.push(byte),
        }
    }
    out.push(b'"');
}

impl Text<'_> {
    /// Appends the text without escapes.
    fn decode(&self, out: &mut Vec<u8>) {
        if !self.escaped {
            out.extend_from_slice(self.raw.as_bytes());
            return;
        }
        let unit = |at: usize| {
            let digits = self.raw.get(at..at + 4)?;
            u32::from_str_radix(digits, 16).ok()
        };
        let bytes = self.raw.as_bytes();
        let mut at = 0;
        while at < bytes.len() {
            let run = bytes[at..].iter().position(|&byte| byte == b'\\');
            let end = run.map_or(bytes.len(), |run| at + run);
            out.extend_from_slice(&bytes[at..end]);
            let Some(&escape) = bytes.get(end + 1) else {
                break;
            };
            at = end + 2;
            out.push(match escape {
                b'b' => 0x08,
                b'f' => 0x0c,
                b'n' => b'\n',
                b'r' => b'\r',
                b't' => b'\t',
                b'u' => {
                    let mut code = unit(at).unwrap_or_default();
                    at += 4;
                    if (0xd800..0xdc00).contains(&code)
                        && bytes[at..].starts_with(b"\\u")
                        && let Some(low @ 0xdc00..0xe000) = unit(at + 2)
                    {
                        code = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
                        at += 6;
                    }
                    // Java writes a surrogate without its other half as a question mark.
                    let decoded = char::from_u32(code).unwrap_or('?');
                    out.extend_from_slice(decoded.encode_utf8(&mut [0; 4]).as_bytes());
                    continue;
                }
                other => other,
            });
        }
    }

    /// Calls `f` with the text without escapes.
    fn with<T>(&self, f: impl FnOnce(&str) -> T) -> T {
        if !self.escaped {
            return f(self.raw);
        }
        let mut decoded = vec![];
        self.decode(&mut decoded);
        f(&String::from_utf8_lossy(&decoded))
    }
}

impl Struct {
    fn read<'a>(&mut self, json: &mut Scanner<'a>, formats: &TextFormats) -> Scanned<()> {
        let row = self.valid.len();
        let (mut first, mut next) = (true, 0);
        while let Some(key) = json.key(first)? {
            first = false;
            let start = json.at;
            let value = json.value()?;
            let field = match key.escaped {
                false => self.find(key.raw, next),
                true => key.with(|key| self.find(key, next)),
            };
            let Some(field) = field.filter(|field| Some(*field) != self.corrupt) else {
                json.skip(value)?;
                continue;
            };
            next = field + 1;
            let column = &mut self.columns[field];
            let again = column.len() > row;
            if !column.read(json, value, formats)? {
                json.mismatch = true;
            } else if again {
                // The last value of a repeated key counts. A bad one leaves the one before it.
                column.truncate(row);
                json.at = start;
                let value = json.value()?;
                column.read(json, value, formats)?;
            }
        }
        for column in &mut self.columns {
            if column.len() == row {
                column.append_null();
            }
        }
        self.valid.append(true);
        Ok(())
    }
}

impl Column {
    /// Reads the value that starts with `token` and appends it. A value that is not of the type of
    /// the column is read too, but nothing is appended for it and the result is `false`.
    #[inline]
    fn read<'a>(
        &mut self,
        json: &mut Scanner<'a>,
        token: Token<'a>,
        formats: &TextFormats,
    ) -> Scanned<bool> {
        if let Token::Null = token {
            self.append_null();
            return Ok(true);
        }
        Ok(match (self, token) {
            (Self::String(column), token) => {
                match token {
                    Token::String(text) => text.decode(&mut column.data),
                    token => json.copy(token, &mut column.data)?,
                }
                column.end(true);
                true
            }
            (Self::Int64(column), Token::Integer(text)) => column.push(text.parse().ok()),
            (Self::Int32(column), Token::Integer(text)) => column.push(text.parse().ok()),
            (Self::Int16(column), Token::Integer(text)) => column.push(text.parse().ok()),
            // Jackson reads bytes up to 255 and wraps them.
            (Self::Int8(column), Token::Integer(text)) => {
                let value = text.parse::<i16>().ok();
                let value = value.filter(|value| (-128..256).contains(value));
                column.push(value.map(|value| value as i8))
            }
            (Self::Float64(column), token) => match token {
                Token::Integer(text) | Token::Float(text) => column.push(text.parse().ok()),
                Token::NonFinite(value) => column.push(Some(value)),
                Token::String(text) => column.push(non_finite(text)),
                other => json.skip(other).map(|()| false)?,
            },
            (Self::Float32(column), token) => match token {
                Token::Integer(text) | Token::Float(text) => column.push(text.parse().ok()),
                Token::NonFinite(value) => column.push(Some(value as f32)),
                Token::String(text) => column.push(non_finite(text).map(|value| value as f32)),
                other => json.skip(other).map(|()| false)?,
            },
            (Self::Decimal(column, precision, scale), token) => match token {
                Token::Integer(text) | Token::Float(text) => {
                    column.push(parse_decimal(text, *precision, *scale))
                }
                Token::String(text) => column.push(text.with(|text| {
                    // As Java reads a decimal of the locale en-US.
                    match text.contains(',') {
                        true => parse_decimal(&text.replace(',', ""), *precision, *scale),
                        false => parse_decimal(text, *precision, *scale),
                    }
                })),
                other => json.skip(other).map(|()| false)?,
            },
            (Self::Boolean(values, valid), Token::Boolean(value)) => {
                values.append(value);
                valid.append(true);
                true
            }
            (Self::Date(column), Token::String(text)) => {
                column.push(text.with(|text| formats.date_or_days(text)))
            }
            (Self::Timestamp(column), Token::String(text)) => {
                column.push(text.with(|text| formats.timestamp(text)))
            }
            (Self::Timestamp(column), Token::Integer(text)) => {
                // Seconds, which wrap around as in Spark.
                let seconds = text.parse::<i64>().ok();
                column.push(seconds.map(|seconds| seconds.wrapping_mul(1_000_000)))
            }
            (Self::TimestampNtz(column), Token::String(text)) => {
                column.push(text.with(|text| formats.timestamp_ntz(text)))
            }
            (Self::Binary(column), Token::String(text)) => {
                let bytes = text.with(|text| STANDARD.decode(text).ok());
                if let Some(bytes) = &bytes {
                    column.data.extend_from_slice(bytes);
                    column.end(true);
                }
                bytes.is_some()
            }
            (
                Self::List {
                    values,
                    offsets,
                    valid,
                    ..
                },
                Token::Array,
            ) => {
                let (mut first, mut matches) = (true, true);
                while let Some(value) = json.element(first)? {
                    first = false;
                    match matches {
                        true => matches = values.read(json, value, formats)?,
                        false => json.skip(value)?,
                    }
                }
                if matches {
                    offsets.push(values.len() as i32);
                    valid.append(true);
                } else {
                    values.truncate(offsets[valid.len()] as usize);
                }
                matches
            }
            (
                Self::Map {
                    keys,
                    values,
                    offsets,
                    valid,
                    ..
                },
                Token::Object,
            ) => {
                let (mut first, mut matches) = (true, true);
                while let Some(key) = json.key(first)? {
                    first = false;
                    let value = json.value()?;
                    if matches {
                        matches = values.read(json, value, formats)?;
                        key.decode(&mut keys.data);
                        keys.end(true);
                    } else {
                        json.skip(value)?;
                    }
                }
                if matches {
                    offsets.push(values.len() as i32);
                    valid.append(true);
                } else {
                    let end = offsets[valid.len()] as usize;
                    keys.truncate(end);
                    values.truncate(end);
                }
                matches
            }
            (Self::Struct(column), Token::Object) => {
                column.read(json, formats)?;
                true
            }
            (Self::Other(data_type, values), Token::String(text)) => {
                text.with(|text| push_other(data_type, values, text))
            }
            (_, other) => {
                json.skip(other)?;
                false
            }
        })
    }
}

/// The numbers that Spark also reads from a string.
fn non_finite(text: Text) -> Option<f64> {
    match text.raw {
        "NaN" => Some(f64::NAN),
        "Infinity" | "+Infinity" | "+INF" => Some(f64::INFINITY),
        "-Infinity" | "-INF" => Some(f64::NEG_INFINITY),
        _ => None,
    }
}

/// Reads each row as a value of `data_type`, which is a struct, list or map.
pub(super) fn read_json<'a>(
    rows: impl ExactSizeIterator<Item = Option<&'a str>>,
    data_type: &DataType,
    formats: &TextFormats,
    mode: &ReadMode,
) -> Result<ArrayRef> {
    let mut column = Column::try_new(data_type, rows.len())?;
    if let Column::Struct(root) = &mut column {
        root.set_corrupt_record(&mode.corrupt_record)?;
    }
    for (row, text) in rows.enumerate() {
        // Spark reads a blank string as NULL.
        let Some(text) = text.filter(|text| text.bytes().any(|byte| byte > b' ')) else {
            column.append_null();
            continue;
        };
        let mut json = Scanner::new(text);
        let matches = json
            .value()
            .and_then(|token| read_root(&mut column, &mut json, token, formats));
        let is_null = || text.trim_matches(is_java_blank) == "null";
        let fails = mode.fail_fast && matches!(column, Column::Struct(_)) && is_null();
        if let Ok(true) = matches
            && !json.mismatch
            && !fails
        {
            continue;
        }
        if mode.fail_fast {
            return exec_err!(
                "[MALFORMED_RECORD_IN_PARSING] Malformed records are detected in record parsing: {text}. Parse Mode: FAILFAST."
            );
        }
        if !matches!(matches, Ok(true)) {
            column.truncate(row);
            match &mut column {
                Column::Struct(root) => root.append(true),
                other => other.append_null(),
            }
        }
        if let Column::Struct(root) = &mut column {
            root.write_corrupt_record(row, text);
        }
    }
    column.finish()
}

fn read_root<'a>(
    column: &mut Column,
    json: &mut Scanner<'a>,
    token: Token<'a>,
    formats: &TextFormats,
) -> Scanned<bool> {
    match (column, token) {
        (Column::Struct(root), Token::Null) => {
            root.append(true);
            Ok(true)
        }
        // An object is read as an array of one element.
        (
            Column::List {
                values,
                offsets,
                valid,
                ..
            },
            Token::Object,
        ) if matches!(**values, Column::Struct(_)) => {
            values.read(json, token, formats)?;
            offsets.push(values.len() as i32);
            valid.append(true);
            Ok(true)
        }
        (column, token) => column.read(json, token, formats),
    }
}
