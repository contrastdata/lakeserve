//! Reads lines of CSV into columns as Spark does with the Univocity parser: a value that is not of
//! the type of its field, or a missing one, leaves the field NULL.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/csv/UnivocityParser.scala>

use datafusion::arrow::array::{ArrayRef, MapArray};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::{Result, exec_err};

use crate::scalar::csv::options::{find_option, separator};
use crate::scalar::text_columns::{Column, push_other};
use crate::scalar::text_format::{
    ReadMode, TextFormats, is_java_blank, java_number, parse_decimal,
};

/// The options that say how a line is divided and how its values are written.
pub(super) struct CsvFormat {
    sep: String,
    quote: Option<char>,
    escape: Option<char>,
    /// The character that escapes `escape` itself.
    escape_escape: Option<char>,
    comment: Option<char>,
    trim_start: bool,
    trim_end: bool,
    null: String,
    empty: String,
    nan: String,
    infinity: String,
    negative_infinity: String,
}

impl CsvFormat {
    pub(super) fn try_new(options: Option<&MapArray>) -> Result<Self> {
        let option = |key| options.and_then(|options| find_option(options, key));
        let text = |key, default: &str| option(key).unwrap_or(default).to_string();
        // An empty option stands for no character.
        let character = |key, default| option(key).map_or(default, |value| value.chars().next());
        let flag = |key| option(key).is_some_and(|value| value.eq_ignore_ascii_case("true"));
        let quote = character("quote", Some('"'));
        let escape = character("escape", Some('\\'));
        Ok(Self {
            sep: options.map_or(Ok(",".to_string()), separator)?,
            quote,
            escape,
            escape_escape: character(
                "charToEscapeQuoteEscaping",
                escape.filter(|_| escape != quote),
            ),
            comment: character("comment", None),
            trim_start: flag("ignoreLeadingWhiteSpace"),
            trim_end: flag("ignoreTrailingWhiteSpace"),
            null: text("nullValue", ""),
            empty: text("emptyValue", ""),
            nan: text("nanValue", "NaN"),
            infinity: text("positiveInf", "Inf"),
            negative_infinity: text("negativeInf", "-Inf"),
        })
    }
}

/// The values of a line, one after the other.
struct Values<'a, 'f> {
    format: &'f CsvFormat,
    /// What is left of the line, or `None` after the last value.
    rest: Option<&'a str>,
}

impl<'a, 'f: 'a> Values<'a, 'f> {
    /// Reads the text of the next value. The text of a quoted one is written to `unquoted`.
    fn next<'b>(&mut self, unquoted: &'b mut String) -> Option<&'b str>
    where
        'a: 'b,
    {
        let mut line = self.rest?;
        let format = self.format;
        if format.trim_start {
            let sep = format.sep.as_str();
            while !line.starts_with(sep) && line.starts_with(is_java_blank) {
                line = &line[1..];
            }
        }
        if let Some(quote) = format.quote
            && let Some(quoted) = line.strip_prefix(quote)
        {
            unquoted.clear();
            self.rest = self.unquote(quote, quoted, unquoted);
            if unquoted.is_empty() {
                unquoted.push_str(&format.empty);
            }
            return Some(unquoted);
        }
        let (value, rest) = self.until_separator(line);
        self.rest = rest;
        let value = match format.trim_end {
            true => value.trim_end_matches(is_java_blank),
            false => value,
        };
        // Nothing between two separators is NULL, whatever is written for it.
        Some(match value.is_empty() {
            true => &format.null,
            false => value,
        })
    }

    fn until_separator(&self, text: &'a str) -> (&'a str, Option<&'a str>) {
        let end = match self.format.sep.as_bytes() {
            [sep] => text.bytes().position(|byte| byte == *sep),
            _ => text.find(&self.format.sep),
        };
        match end {
            Some(end) => (&text[..end], Some(&text[end + self.format.sep.len()..])),
            None => (text, None),
        }
    }

    /// Reads a value after its opening quote and returns the rest of the line. A quote in the
    /// value that is neither escaped nor at its end makes the quotes part of the value, which then
    /// ends at the next separator.
    fn unquote(&self, quote: char, mut text: &'a str, out: &mut String) -> Option<&'a str> {
        let format = self.format;
        let (quote, escape) = (Some(quote), format.escape);
        let special = |c| Some(c) == quote || Some(c) == escape;
        let mut prev = None;
        loop {
            let next = text.chars().next();
            let ends = |text: &str| text.is_empty() || text.starts_with(&format.sep);
            if prev == quote && (ends(text) || next.is_some_and(is_java_blank)) {
                let after =
                    text.trim_start_matches(|c| is_java_blank(c) && !format.sep.starts_with(c));
                if ends(after) {
                    return self.until_separator(after).1;
                }
                return self.keep_quotes(text, out);
            }
            let Some(c) = next else {
                // The closing quote is missing.
                out.extend(prev.filter(|_| prev == escape));
                return None;
            };
            if !special(c) {
                if prev == quote {
                    return self.keep_quotes(text, out);
                }
                out.extend(prev.filter(|_| prev == escape));
                let Some(end) = text.find(special) else {
                    out.push_str(text);
                    return None;
                };
                out.push_str(&text[..end]);
                text = &text[end..];
                prev = text.chars().next();
            } else if prev.is_some() && Some(c) == escape && prev == format.escape_escape {
                out.push(c);
                prev = None;
            } else if prev.is_some() && prev == escape {
                if Some(c) == quote {
                    out.push(c);
                    prev = None;
                } else {
                    out.extend(prev);
                    prev = Some(c);
                }
            } else if prev == quote && Some(c) == quote {
                out.push(c);
            } else if prev == quote {
                return self.keep_quotes(text, out);
            } else {
                prev = Some(c);
            }
            text = after_first(text);
        }
    }

    /// Restores the quotes around `out`, and reads the rest of the value as it is.
    fn keep_quotes(&self, text: &'a str, out: &mut String) -> Option<&'a str> {
        if let Some(quote) = self.format.quote {
            out.insert(0, quote);
            out.push(quote);
        }
        let (value, rest) = self.until_separator(text);
        out.push_str(value);
        rest
    }
}

fn after_first(text: &str) -> &str {
    let mut chars = text.chars();
    chars.next();
    chars.as_str()
}

/// Reads each line as a struct of `data_type`.
pub(super) fn read_csv<'a>(
    lines: impl ExactSizeIterator<Item = Option<&'a str>>,
    data_type: &DataType,
    format: &CsvFormat,
    formats: &TextFormats,
    mode: &ReadMode,
) -> Result<ArrayRef> {
    let mut root = match Column::try_new(data_type, lines.len())? {
        Column::Struct(root) => root,
        _ => return exec_err!("`from_csv` returns structs, not {data_type}"),
    };
    root.set_corrupt_record(&mode.corrupt_record)?;
    let mut unquoted = String::new();
    for (row, line) in lines.enumerate() {
        let Some(line) = line else {
            root.append(false);
            continue;
        };
        let blank = line.is_empty() || format.comment.is_some_and(|c| line.starts_with(c));
        let mut values = Values {
            format,
            rest: (!blank).then_some(line),
        };
        let mut matches = !(blank && mode.fail_fast);
        for (index, column) in root.columns.iter_mut().enumerate() {
            if Some(index) == root.corrupt {
                column.append_null();
                continue;
            }
            match values.next(&mut unquoted) {
                Some(text) if text != format.null => {
                    if !column.push_csv(text, format, formats)? {
                        column.append_null();
                        matches = false;
                    }
                }
                Some(_) => column.append_null(),
                None => {
                    column.append_null();
                    matches &= blank;
                }
            }
        }
        root.valid.append(true);
        if matches && values.rest.is_none() {
            continue;
        }
        if mode.fail_fast {
            return exec_err!(
                "[MALFORMED_RECORD_IN_PARSING] Malformed records are detected in record parsing: {line}. Parse Mode: FAILFAST."
            );
        }
        root.write_corrupt_record(row, line);
    }
    Column::Struct(root).finish()
}

impl Column {
    /// Appends the value that `text` writes, and returns whether there is one.
    fn push_csv(&mut self, text: &str, format: &CsvFormat, formats: &TextFormats) -> Result<bool> {
        Ok(match self {
            Self::String(column) | Self::Binary(column) => {
                column.data.extend_from_slice(text.as_bytes());
                column.end(true);
                true
            }
            Self::Int8(column) => column.push(text.parse().ok()),
            Self::Int16(column) => column.push(text.parse().ok()),
            Self::Int32(column) => column.push(text.parse().ok()),
            Self::Int64(column) => column.push(text.parse().ok()),
            Self::Float32(column) => column.push(
                format
                    .non_finite(text)
                    .map(|value| value as f32)
                    .or_else(|| java_number(text)),
            ),
            Self::Float64(column) => {
                column.push(format.non_finite(text).or_else(|| java_number(text)))
            }
            Self::Decimal(column, precision, scale) => {
                // As Java reads a decimal of the locale en-US.
                column.push(match text.contains(',') {
                    true => parse_decimal(&text.replace(',', ""), *precision, *scale),
                    false => parse_decimal(text, *precision, *scale),
                })
            }
            Self::Boolean(values, valid) => {
                let value = match text {
                    _ if text.eq_ignore_ascii_case("true") => true,
                    _ if text.eq_ignore_ascii_case("false") => false,
                    _ => return Ok(false),
                };
                values.append(value);
                valid.append(true);
                true
            }
            Self::Date(column) => column.push(formats.date(text)),
            Self::Timestamp(column) => column.push(formats.timestamp(text)),
            Self::TimestampNtz(column) => column.push(formats.timestamp_ntz(text)),
            Self::Other(data_type, values) if !data_type.is_nested() => {
                push_other(data_type, values, text)
            }
            Self::List { .. } | Self::Map { .. } | Self::Struct(_) | Self::Other(..) => {
                return exec_err!("`from_csv` cannot read a value of a nested type: {text}");
            }
        })
    }
}

impl CsvFormat {
    fn non_finite(&self, text: &str) -> Option<f64> {
        match text {
            _ if text == self.nan => Some(f64::NAN),
            _ if text == self.infinity => Some(f64::INFINITY),
            _ if text == self.negative_infinity => Some(f64::NEG_INFINITY),
            _ => None,
        }
    }
}
