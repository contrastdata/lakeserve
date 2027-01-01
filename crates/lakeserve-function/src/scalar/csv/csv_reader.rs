//! Reads lines of CSV into columns as Spark does with the Univocity parser: a value that is not of
//! the type of its field, or a missing one, leaves the field NULL.
//! <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/csv/UnivocityParser.scala>

use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::datatypes::DataType;
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err};
use memchr::{memchr, memchr2};
use regex::Regex;

use crate::scalar::csv::options::separator;
use crate::scalar::text_columns::{Column, Struct};
use crate::scalar::text_format::{
    ReadMode, TextFormats, TextOptions, is_java_blank, java_double, java_number, parse_decimal,
};

/// The characters that divide a line in most formats, each of them one byte.
struct Marks {
    sep: u8,
    quote: u8,
    escape: u8,
}

/// The options that say how a line is divided and how its values are written.
pub(super) struct CsvFormat {
    sep: String,
    /// `None` if the values of a line are not simply what is between the marks.
    marks: Option<Marks>,
    quote: Option<char>,
    escape: Option<char>,
    /// The character that escapes `escape` itself.
    escape_escape: Option<char>,
    /// Whether two quotes in a quoted value always stand for one.
    pub(super) doubled_quotes: bool,
    comment: Option<char>,
    trim_start: bool,
    trim_end: bool,
    null: String,
    /// What else is NULL.
    null_regex: Option<Regex>,
    empty: String,
    nan: String,
    infinity: String,
    negative_infinity: String,
}

impl CsvFormat {
    pub(super) fn try_new(options: &TextOptions) -> Result<Self> {
        let text = |key, default: &str| options.get(key).unwrap_or(default).to_string();
        // An empty option stands for no character.
        let character = |key, default| {
            let value = options.get(key);
            value.map_or(default, |value| value.chars().next())
        };
        let quote = character("quote", Some('"'));
        let escape = character("escape", Some('\\'));
        let null_regex = options.get("nullRegex").map(|pattern| {
            Regex::new(pattern)
                .map_err(|e| exec_datafusion_err!("invalid CSV null regex {pattern}: {e}"))
        });
        let sep = separator(options)?;
        let trim_start = options.flag("ignoreLeadingWhiteSpace", false)?;
        let trim_end = options.flag("ignoreTrailingWhiteSpace", false)?;
        let byte = |character: Option<char>| u8::try_from(character?).ok().filter(u8::is_ascii);
        let marks = match (sep.as_bytes(), byte(quote), byte(escape.or(quote))) {
            ([sep], Some(quote), Some(escape)) if !trim_start && !trim_end => Some(Marks {
                sep: *sep,
                quote,
                escape,
            }),
            _ => None,
        };
        Ok(Self {
            sep,
            marks,
            quote,
            escape,
            escape_escape: character(
                "charToEscapeQuoteEscaping",
                escape.filter(|_| escape != quote),
            ),
            doubled_quotes: false,
            comment: character("comment", None),
            trim_start,
            trim_end,
            null: text("nullValue", ""),
            null_regex: null_regex.transpose()?,
            empty: text("emptyValue", ""),
            nan: text("nanValue", "NaN"),
            infinity: text("positiveInf", "Inf"),
            negative_infinity: text("negativeInf", "-Inf"),
        })
    }

    pub(super) fn is_null(&self, text: &str) -> bool {
        text == self.null
            || self
                .null_regex
                .as_ref()
                .is_some_and(|null| null.is_match(text))
    }

    pub(super) fn is_comment(&self, line: &str) -> bool {
        self.comment
            .is_some_and(|comment| line.starts_with(comment))
    }
}

impl Marks {
    /// Reads the first value of a line, which is not empty: whether it is quoted, its text, and
    /// the rest of the line. `None` if the value is quoted and has other marks in its quotes, or
    /// text after them.
    #[inline]
    fn split<'a>(&self, line: &'a str) -> Option<(bool, &'a str, Option<&'a str>)> {
        if line.as_bytes().first() != Some(&self.quote) {
            return Some(match memchr(self.sep, line.as_bytes()) {
                Some(end) => (false, &line[..end], Some(&line[end + 1..])),
                None => (false, line, None),
            });
        }
        let line = &line[1..];
        let end = memchr2(self.quote, self.escape, line.as_bytes())?;
        match line.as_bytes()[end..] {
            [quote] if quote == self.quote => Some((true, &line[..end], None)),
            [quote, sep, ..] if quote == self.quote && sep == self.sep => {
                Some((true, &line[..end], Some(&line[end + 2..])))
            }
            _ => None,
        }
    }
}

/// The lines of files, or the rows of a column.
pub(super) struct Lines<'a> {
    lines: &'a StringArray,
    pub(super) next: usize,
    /// Whether a quoted value goes on in the next line.
    multi_line: bool,
}

impl<'a> Lines<'a> {
    pub(super) fn new(lines: &'a StringArray, multi_line: bool) -> Self {
        Self {
            lines,
            next: 0,
            multi_line,
        }
    }

    /// The next line, in which a record starts.
    pub(super) fn first(&mut self) -> Option<&'a str> {
        let next = self.next;
        (next < self.lines.len()).then(|| {
            self.next += 1;
            self.lines.value(next)
        })
    }

    /// The lines from `start` to the last one read.
    pub(super) fn since(&self, start: usize) -> String {
        let lines: Vec<_> = (start..self.next)
            .map(|line| self.lines.value(line))
            .collect();
        lines.join("\n")
    }
}

/// The values of a record, one after the other.
pub(super) struct Values<'a, 'f> {
    format: &'f CsvFormat,
    /// What is left of the line, or `None` after the last value.
    rest: Option<&'a str>,
    lines: &'f mut Lines<'a>,
    /// Whether the lines ended in a quoted value.
    pub(super) open: bool,
}

impl<'a, 'f> Values<'a, 'f> {
    /// The values of a record that starts with `line`, or none of a blank one.
    pub(super) fn new(
        format: &'f CsvFormat,
        line: Option<&'a str>,
        lines: &'f mut Lines<'a>,
    ) -> Self {
        Self {
            format,
            rest: line,
            lines,
            open: false,
        }
    }

    /// Reads the text of the next value. `unquoted` is for the text of a quoted one.
    pub(super) fn next<'b>(&mut self, unquoted: &'b mut String) -> Option<&'b str>
    where
        'a: 'b,
        'f: 'b,
    {
        let mut line = self.rest?;
        let format = self.format;
        if let Some(marks) = &format.marks
            && let Some((quoted, value, rest)) = marks.split(line)
        {
            self.rest = rest;
            return Some(match (value.is_empty(), quoted) {
                (false, _) => value,
                (true, true) => &format.empty,
                (true, false) => &format.null,
            });
        }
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
            [sep] => memchr(*sep, text.as_bytes()),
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
    fn unquote(&mut self, quote: char, mut text: &'a str, out: &mut String) -> Option<&'a str> {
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
                // The closing quote is missing in this line, whose end drops an escape character.
                if self.lines.multi_line {
                    if let Some(line) = self.lines.first() {
                        out.extend(prev.filter(|_| prev == escape));
                        out.push('\n');
                        (text, prev) = (line, None);
                        continue;
                    }
                    self.open = true;
                }
                return None;
            };
            if !special(c) {
                if prev == quote {
                    return self.keep_quotes(text, out);
                }
                out.extend(prev.filter(|_| prev == escape));
                let end = text.find(special).unwrap_or(text.len());
                out.push_str(&text[..end]);
                text = &text[end..];
                prev = text.chars().next();
                if prev.is_none() {
                    continue;
                }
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
                if format.doubled_quotes {
                    prev = None;
                }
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

/// Which values of a record are read, and where they go.
pub(super) struct Record {
    /// The field of each value, up to the last one that is needed.
    pub(super) fields: Vec<Option<usize>>,
    /// Whether a record with more or fewer values is malformed.
    pub(super) has_all: bool,
    /// Whether one with fewer values fails the read.
    pub(super) strict: bool,
}

impl Record {
    /// Appends a row, and returns whether the record matches the fields. One with an open value
    /// has to be read again once there are more lines.
    fn read(
        &self,
        root: &mut Struct,
        values: &mut Values,
        formats: &TextFormats,
        unquoted: &mut String,
    ) -> Result<bool> {
        let format = values.format;
        let mut matches = true;
        for field in &self.fields {
            let value = values.next(unquoted);
            if self.strict && value.is_none() && !values.open {
                return exec_err!("A record of a CSV file has fewer values than columns");
            }
            let Some(field) = field else {
                matches &= value.is_some() || !self.has_all;
                continue;
            };
            let column = &mut root.columns[*field];
            match value {
                Some(text) if !format.is_null(text) => {
                    if !column.push_csv(text, format, formats)? {
                        column.append_null();
                        matches = false;
                    }
                }
                Some(_) => column.append_null(),
                None => {
                    column.append_null();
                    matches &= !self.has_all;
                }
            }
        }
        if let Some(corrupt) = root.corrupt {
            root.columns[corrupt].append_null();
        }
        root.valid.append(true);
        matches &= values.rest.is_none() || !self.has_all;
        // The record ends after its last value, wherever that is.
        while values.lines.multi_line && values.next(unquoted).is_some() {}
        Ok(matches)
    }
}

fn malformed(text: &str) -> DataFusionError {
    exec_datafusion_err!(
        "[MALFORMED_RECORD_IN_PARSING] Malformed records are detected in record parsing: {text}. Parse Mode: FAILFAST."
    )
}

/// Reads each line as a struct of `data_type`.
pub(super) fn read_csv(
    lines: &StringArray,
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
    let record = Record {
        fields: (0..root.columns.len())
            .filter(|field| Some(*field) != root.corrupt)
            .map(Some)
            .collect(),
        has_all: true,
        strict: false,
    };
    let mut unquoted = String::new();
    for row in 0..lines.len() {
        if lines.is_null(row) {
            root.append(false);
            continue;
        }
        let line = lines.value(row);
        if line.is_empty() || format.is_comment(line) {
            if mode.fail_fast {
                return Err(malformed(line));
            }
            root.append(true);
            continue;
        }
        let mut lines = Lines::new(lines, false);
        let mut values = Values::new(format, Some(line), &mut lines);
        if record.read(&mut root, &mut values, formats, &mut unquoted)? {
            continue;
        }
        if mode.fail_fast {
            return Err(malformed(line));
        }
        root.write_corrupt_record(row, line);
    }
    Column::Struct(root).finish()
}

/// Reads the records that start in `lines`, but for one that goes on after them unless these are
/// the last ones. Returns whether there was none such.
pub(super) fn read_records(
    root: &mut Struct,
    lines: &mut Lines,
    last: bool,
    record: &Record,
    format: &CsvFormat,
    formats: &TextFormats,
    mode: &ReadMode,
) -> Result<bool> {
    let mut unquoted = String::new();
    loop {
        let (start, row) = (lines.next, root.valid.len());
        let Some(line) = lines.first() else {
            return Ok(true);
        };
        if is_skipped(line, lines.multi_line, format) {
            continue;
        }
        let mut values = Values::new(format, Some(line), lines);
        let matches = record.read(root, &mut values, formats, &mut unquoted)?;
        if values.open && !last {
            root.truncate(row);
            lines.next = start;
            return Ok(false);
        }
        if matches {
            continue;
        }
        if mode.fail_fast {
            return Err(malformed(&lines.since(start)));
        }
        match mode.drop {
            true => root.truncate(row),
            false if root.corrupt.is_some() => {
                root.write_corrupt_record(row, &lines.since(start));
            }
            false => {}
        }
    }
}

/// Whether a line of a file is no record: one without a value or a comment.
pub(super) fn is_skipped(line: &str, multi_line: bool, format: &CsvFormat) -> bool {
    let blank = match multi_line {
        true => line.is_empty(),
        false => line.chars().all(is_java_blank),
    };
    blank || format.is_comment(line)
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
                column.push(format.non_finite(text).or_else(|| java_double(text)))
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
            Self::Interval(..) => self.push_plain(text),
            Self::Other(data_type, _) if !data_type.is_nested() => self.push_plain(text),
            Self::List { .. }
            | Self::Map { .. }
            | Self::Struct(_)
            | Self::Variant(..)
            | Self::Other(..) => {
                return exec_err!("CSV has no values of a nested type: {text}");
            }
        })
    }
}

impl CsvFormat {
    pub(super) fn non_finite(&self, text: &str) -> Option<f64> {
        match text {
            _ if text == self.nan => Some(f64::NAN),
            _ if text == self.infinity => Some(f64::INFINITY),
            _ if text == self.negative_infinity => Some(f64::NEG_INFINITY),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn values(format: &CsvFormat, line: &str) -> Vec<String> {
        let none = StringArray::from(Vec::<&str>::new());
        let mut lines = Lines::new(&none, false);
        let mut values = Values::new(format, Some(line), &mut lines);
        let mut unquoted = String::new();
        std::iter::from_fn(|| values.next(&mut unquoted).map(str::to_string)).collect()
    }

    /// Divides every line of up to six of these characters with and without its marks.
    #[test]
    fn marks_divide_a_line_as_any_other_format() -> Result<()> {
        const CHARACTERS: [char; 5] = ['a', ',', '"', '\\', ' '];
        for options in [
            &[][..],
            &[("escape", "\"")],
            &[("escape", "")],
            &[("escape", ",")],
            &[("sep", "a"), ("quote", "\\")],
            &[("sep", " "), ("nullValue", "-"), ("emptyValue", "+")],
            &[("quote", "a"), ("escape", "é")],
        ] {
            let options = options.iter().map(|(k, v)| (k.to_string(), v.to_string()));
            let options = TextOptions::new(options.collect());
            let format = CsvFormat::try_new(&options)?;
            let slow = CsvFormat {
                marks: None,
                ..CsvFormat::try_new(&options)?
            };
            for length in 0..=6 {
                for number in 0..CHARACTERS.len().pow(length) {
                    let digit = |place| number / CHARACTERS.len().pow(place) % CHARACTERS.len();
                    let line = (0..length).map(|place| CHARACTERS[digit(place)]);
                    let line = line.collect::<String>();
                    assert_eq!(values(&format, &line), values(&slow, &line), "{line:?}");
                }
            }
        }
        Ok(())
    }
}
