use std::io::{self, Read};

use bytes::Bytes;
use datafusion_common::Result;
use datafusion_common::config::CsvOptions;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};

const READ_BUFFER_SIZE: usize = 8 * 1024;
const REPLACEMENT_CHARACTER: &[u8] = "\u{FFFD}".as_bytes();

#[derive(Debug, PartialEq)]
enum Utf8Unit {
    Valid(usize),
    Malformed(usize),
    Incomplete,
}

fn is_continuation(byte: u8) -> bool {
    byte & 0xc0 == 0x80
}

/// Classifies the next UTF-8 unit and returns the maximal malformed prefix length.
fn classify_utf8_unit(input: &[u8], end_of_input: bool) -> Utf8Unit {
    let first = input[0];
    match first {
        0x00..=0x7f => Utf8Unit::Valid(1),
        0xc2..=0xdf => {
            if input.len() < 2 {
                return if end_of_input {
                    Utf8Unit::Malformed(1)
                } else {
                    Utf8Unit::Incomplete
                };
            }
            if is_continuation(input[1]) {
                Utf8Unit::Valid(2)
            } else {
                Utf8Unit::Malformed(1)
            }
        }
        0xe0..=0xef => {
            if input.len() < 2 {
                return if end_of_input {
                    Utf8Unit::Malformed(1)
                } else {
                    Utf8Unit::Incomplete
                };
            }

            let second = input[1];
            if !is_continuation(second) || (first == 0xe0 && second < 0xa0) {
                return Utf8Unit::Malformed(1);
            }
            if input.len() < 3 {
                return if end_of_input {
                    Utf8Unit::Malformed(2)
                } else {
                    Utf8Unit::Incomplete
                };
            }

            let third = input[2];
            if !is_continuation(third) {
                Utf8Unit::Malformed(2)
            } else if first == 0xed && second >= 0xa0 {
                // A complete UTF-16 surrogate sequence is one malformed three-byte unit.
                Utf8Unit::Malformed(3)
            } else {
                Utf8Unit::Valid(3)
            }
        }
        0xf0..=0xf4 => {
            if input.len() < 2 {
                return if end_of_input {
                    Utf8Unit::Malformed(1)
                } else {
                    Utf8Unit::Incomplete
                };
            }

            let second = input[1];
            if !is_continuation(second)
                || (first == 0xf0 && second < 0x90)
                || (first == 0xf4 && second > 0x8f)
            {
                return Utf8Unit::Malformed(1);
            }
            if input.len() < 3 {
                return if end_of_input {
                    Utf8Unit::Malformed(2)
                } else {
                    Utf8Unit::Incomplete
                };
            }

            if !is_continuation(input[2]) {
                return Utf8Unit::Malformed(2);
            }
            if input.len() < 4 {
                return if end_of_input {
                    Utf8Unit::Malformed(3)
                } else {
                    Utf8Unit::Incomplete
                };
            }

            if is_continuation(input[3]) {
                Utf8Unit::Valid(4)
            } else {
                Utf8Unit::Malformed(3)
            }
        }
        _ => Utf8Unit::Malformed(1),
    }
}

#[derive(Debug, Default)]
struct LossyUtf8Decoder {
    incomplete: Vec<u8>,
}

/// The text of bytes, with U+FFFD where Java replaces what is not UTF-8.
pub(crate) fn repaired_utf8(bytes: &[u8]) -> Bytes {
    LossyUtf8Decoder::default().repair(bytes.to_vec(), true)
}

impl LossyUtf8Decoder {
    fn decode_bytes(&mut self, input: Bytes) -> Bytes {
        if self.incomplete.is_empty() && std::str::from_utf8(&input).is_ok() {
            return input;
        }
        self.decode(&input)
    }

    fn decode(&mut self, input: &[u8]) -> Bytes {
        let mut bytes = std::mem::take(&mut self.incomplete);
        bytes.extend_from_slice(input);
        self.repair(bytes, false)
    }

    fn finish(&mut self) -> Bytes {
        let bytes = std::mem::take(&mut self.incomplete);
        self.repair(bytes, true)
    }

    fn repair(&mut self, bytes: Vec<u8>, end_of_input: bool) -> Bytes {
        if std::str::from_utf8(&bytes).is_ok() {
            return Bytes::from(bytes);
        }

        let mut output = Vec::with_capacity(bytes.len());
        let mut offset = 0;

        while offset < bytes.len() {
            match classify_utf8_unit(&bytes[offset..], end_of_input) {
                Utf8Unit::Valid(length) => {
                    output.extend_from_slice(&bytes[offset..offset + length]);
                    offset += length;
                }
                Utf8Unit::Malformed(length) => {
                    output.extend_from_slice(REPLACEMENT_CHARACTER);
                    offset += length;
                }
                Utf8Unit::Incomplete => {
                    self.incomplete.extend_from_slice(&bytes[offset..]);
                    break;
                }
            }
        }

        debug_assert!(self.incomplete.len() <= 3);
        Bytes::from(output)
    }
}

/// Drops the lines that are empty after trimming, as Spark does before it parses CSV rows
/// line by line (`CSVExprUtils.filterCommentAndEmpty`, where `String.trim` strips every
/// character up to U+0020). Such characters are single bytes in UTF-8.
#[derive(Debug)]
struct BlankLineFilter {
    terminator: Option<u8>,
    /// The bytes of the current line, held back while they are all whitespace.
    blank: Vec<u8>,
    /// Whether the current line has a byte that is not whitespace.
    in_line: bool,
    after_cr: AfterCr,
}

/// Whether the previous line ended with `\r`, so that a `\n` right after it belongs to it.
#[derive(Debug, Default, Clone, Copy)]
enum AfterCr {
    #[default]
    No,
    Kept,
    Dropped,
}

impl BlankLineFilter {
    fn new(terminator: Option<u8>) -> Self {
        Self {
            terminator,
            blank: Vec::new(),
            in_line: false,
            after_cr: AfterCr::No,
        }
    }

    fn after_line_end(&self, byte: u8, after_cr: AfterCr) -> AfterCr {
        if self.terminator.is_none() && byte == b'\r' {
            after_cr
        } else {
            AfterCr::No
        }
    }

    /// Without a terminator, csv_core ends a record at `\n`, `\r` or `\r\n`.
    fn is_terminator(&self, byte: u8) -> bool {
        match self.terminator {
            Some(terminator) => byte == terminator,
            None => byte == b'\n' || byte == b'\r',
        }
    }

    fn find_terminator(&self, input: &[u8]) -> Option<usize> {
        match self.terminator {
            Some(terminator) => memchr::memchr(terminator, input),
            None => memchr::memchr2(b'\n', b'\r', input),
        }
    }

    /// Returns the input without its blank lines, or the input itself if it has none.
    /// A blank line that the input ends with is held back until the line ends.
    fn filter(&mut self, input: Bytes) -> Bytes {
        let mut output: Option<Vec<u8>> = None;
        // `input[kept..position]` is kept, but not copied into `output` yet.
        let mut kept = 0;
        let mut position = 0;
        while position < input.len() {
            if self.in_line {
                match self.find_terminator(&input[position..]) {
                    Some(offset) => {
                        position += offset;
                        self.after_cr = self.after_line_end(input[position], AfterCr::Kept);
                        self.in_line = false;
                        position += 1;
                    }
                    None => position = input.len(),
                }
                continue;
            }
            match std::mem::take(&mut self.after_cr) {
                AfterCr::Kept if input[position] == b'\n' => {
                    position += 1;
                    continue;
                }
                AfterCr::Dropped if input[position] == b'\n' => {
                    output
                        .get_or_insert_with(Vec::new)
                        .extend_from_slice(&input[kept..position]);
                    position += 1;
                    kept = position;
                    continue;
                }
                _ => {}
            }
            let end = position
                + input[position..]
                    .iter()
                    .take_while(|&&byte| byte <= b' ' && !self.is_terminator(byte))
                    .count();
            if end < input.len() && !self.is_terminator(input[end]) {
                if !self.blank.is_empty() {
                    let output = output.get_or_insert_with(Vec::new);
                    output.extend_from_slice(&input[kept..position]);
                    output.append(&mut self.blank);
                    kept = position;
                }
                self.in_line = true;
                position = end + 1;
                continue;
            }
            if end == position && self.blank.is_empty() {
                // An empty line is kept: the parsers skip it between records,
                // and keep it inside a quoted value.
                self.after_cr = self.after_line_end(input[position], AfterCr::Kept);
                position += 1;
                continue;
            }
            output
                .get_or_insert_with(Vec::new)
                .extend_from_slice(&input[kept..position]);
            if end < input.len() {
                self.blank.clear();
                self.after_cr = self.after_line_end(input[end], AfterCr::Dropped);
                position = end + 1;
            } else {
                self.blank.extend_from_slice(&input[position..end]);
                position = end;
            }
            kept = position;
        }
        match output {
            None => input,
            Some(mut output) => {
                output.extend_from_slice(&input[kept..]);
                Bytes::from(output)
            }
        }
    }
}

/// Where the parser is, as far as quoted values are concerned.
#[derive(Debug, Clone, Copy, PartialEq)]
enum QuoteState {
    /// Before a record, where terminators are skipped and the comment character starts a comment.
    StartRecord,
    /// Before a field, where the quote character starts a quoted value.
    StartField,
    /// In an unquoted value, where the quote character is data.
    InField,
    InQuoted,
    /// Right after the escape character in a quoted value.
    Escaped,
    /// Right after a quote in a quoted value, which either ends the value or, doubled, is data.
    AfterQuote,
    InComment,
}

/// Rewrites quoted values so that `csv_core` reads them as Spark does.
///
/// In a quoted value, Spark's parser takes the escape character as one only before the quote or
/// the escape character, and as data before any other character: `"C:\dir"` is `C:\dir`.
/// `csv_core` drops the escape character before any character, so this stage writes it once more
/// where it is data, as `csv_core` reads `\\` as `\`.
///
/// Without `multiLine`, Spark parses each line on its own, so that a quoted value that is still
/// open at the end of its line ends there: `"a\",x` is `a",x`, and an escape character right
/// before the line end is dropped. `csv_core` reads on to the next quote, across lines. This stage
/// writes the quote before such a line end instead, without the escape character. An escape
/// character at the end of the input is held back until the next input shows what follows it.
///
/// It follows `csv_core`'s states (`Reader::transition_nfa`) to know where values are quoted. An
/// escape character that is the quote is not one: `csv_core` takes it as doubled quotes.
#[derive(Debug)]
struct SparkQuoting {
    quote: u8,
    escape: Option<u8>,
    delimiter: u8,
    terminator: Option<u8>,
    comment: Option<u8>,
    /// Whether a quoted value ends at the end of its line, as without `multiLine`.
    line_bounded: bool,
    state: QuoteState,
    /// Whether no byte has been seen yet, so that a byte order mark is still to be skipped.
    at_start: bool,
    /// The escape character that the previous input ended with, held back.
    held_escape: Option<u8>,
}

impl SparkQuoting {
    /// The stage for these options, or none if `csv_core` already reads their values as Spark.
    fn new(options: &CsvOptions) -> Option<Self> {
        let escape = options.escape.filter(|&escape| escape != options.quote);
        let line_bounded = !options.newlines_in_values.unwrap_or(false);
        if escape.is_none() && !line_bounded {
            return None;
        }
        Some(Self {
            quote: options.quote,
            escape,
            delimiter: options.delimiter,
            terminator: options.terminator,
            comment: options.comment,
            line_bounded,
            state: QuoteState::StartRecord,
            at_start: true,
            held_escape: None,
        })
    }

    /// Without a terminator, csv_core ends a record at `\n`, `\r` or `\r\n`.
    fn is_terminator(&self, byte: u8) -> bool {
        match self.terminator {
            Some(terminator) => byte == terminator,
            None => byte == b'\n' || byte == b'\r',
        }
    }

    fn find_terminator(&self, input: &[u8]) -> Option<usize> {
        match self.terminator {
            Some(terminator) => memchr::memchr(terminator, input),
            None => memchr::memchr2(b'\n', b'\r', input),
        }
    }

    /// In an unquoted value, the next quote or, with comments, the next terminator: only these
    /// can change the state.
    fn find_in_field(&self, input: &[u8]) -> Option<usize> {
        match (self.comment, self.terminator) {
            (None, _) => memchr::memchr(self.quote, input),
            (Some(_), Some(terminator)) => memchr::memchr2(self.quote, terminator, input),
            (Some(_), None) => memchr::memchr3(self.quote, b'\n', b'\r', input),
        }
    }

    /// In a quoted value, the next quote, escape character or, line by line, terminator.
    fn find_in_quoted(&self, input: &[u8]) -> Option<usize> {
        let found = match self.escape {
            Some(escape) => memchr::memchr2(self.quote, escape, input),
            None => memchr::memchr(self.quote, input),
        };
        if !self.line_bounded {
            return found;
        }
        self.find_terminator(&input[..found.unwrap_or(input.len())])
            .or(found)
    }

    /// The state after an unquoted byte.
    fn after_unquoted(&self, byte: u8) -> QuoteState {
        if byte == self.delimiter {
            QuoteState::StartField
        } else if self.is_terminator(byte) {
            QuoteState::StartRecord
        } else {
            QuoteState::InField
        }
    }

    /// Returns the input rewritten, or the input itself if nothing in it is to change.
    fn rewrite(&mut self, input: Bytes) -> Bytes {
        use QuoteState::*;

        let input = match self.held_escape.take() {
            Some(escape) if input.is_empty() => {
                self.held_escape = Some(escape);
                return input;
            }
            Some(escape) => {
                let mut joined = Vec::with_capacity(input.len() + 1);
                joined.push(escape);
                joined.extend_from_slice(&input);
                Bytes::from(joined)
            }
            None => input,
        };
        let mut position = 0;
        if std::mem::take(&mut self.at_start) {
            // csv_core skips a byte order mark at the start of the file. The input comes from
            // `LossyUtf8Decoder`, so that the mark is not split.
            if input.starts_with(b"\xef\xbb\xbf") {
                position = 3;
            }
            self.at_start = input.is_empty();
        }
        let mut output: Option<Vec<u8>> = None;
        // `input[kept..]` is not copied into `output` yet.
        let mut kept = 0;
        while position < input.len() {
            let byte = input[position];
            match self.state {
                StartRecord => {
                    if self.is_terminator(byte) {
                        position += 1;
                    } else if self.comment == Some(byte) {
                        self.state = InComment;
                        position += 1;
                    } else {
                        self.state = StartField;
                    }
                }
                StartField => {
                    self.state = if byte == self.quote {
                        InQuoted
                    } else {
                        self.after_unquoted(byte)
                    };
                    position += 1;
                }
                InField => match self.find_in_field(&input[position..]) {
                    None => {
                        self.state = self.after_unquoted(input[input.len() - 1]);
                        position = input.len();
                    }
                    Some(offset) => {
                        let found = position + offset;
                        if input[found] != self.quote {
                            self.state = StartRecord;
                        } else if found > position
                            && self.after_unquoted(input[found - 1]) != InField
                        {
                            // The quote starts a quoted value only at the start of a field.
                            self.state = InQuoted;
                        }
                        position = found + 1;
                    }
                },
                InQuoted => match self.find_in_quoted(&input[position..]) {
                    None => position = input.len(),
                    Some(offset) => {
                        position += offset;
                        let found = input[position];
                        self.state = if found == self.quote {
                            AfterQuote
                        } else if Some(found) == self.escape {
                            Escaped
                        } else {
                            // The line ends in the quoted value, which ends with it.
                            let output =
                                output.get_or_insert_with(|| Vec::with_capacity(input.len() + 1));
                            output.extend_from_slice(&input[kept..position]);
                            output.push(self.quote);
                            kept = position;
                            StartRecord
                        };
                        position += 1;
                    }
                },
                Escaped => {
                    if self.line_bounded && self.is_terminator(byte) {
                        // Spark drops the escape character at the end of a line. It is in this
                        // input, since an escape character that an input ends with is held back.
                        let output =
                            output.get_or_insert_with(|| Vec::with_capacity(input.len() + 1));
                        output.extend_from_slice(&input[kept..position - 1]);
                        output.push(self.quote);
                        kept = position;
                        self.state = StartRecord;
                    } else {
                        if let Some(escape) = self.escape
                            && byte != self.quote
                            && byte != escape
                        {
                            let output =
                                output.get_or_insert_with(|| Vec::with_capacity(input.len() + 1));
                            output.extend_from_slice(&input[kept..position]);
                            output.push(escape);
                            kept = position;
                        }
                        self.state = InQuoted;
                    }
                    position += 1;
                }
                AfterQuote => {
                    // csv_core reads a doubled quote as a quote.
                    self.state = if byte == self.quote {
                        InQuoted
                    } else {
                        self.after_unquoted(byte)
                    };
                    position += 1;
                }
                InComment => match self.find_terminator(&input[position..]) {
                    // A comment ends at the terminator, as in Spark and the projected decoder.
                    // csv_core, in the arrow decoder, ends it only at `\n`.
                    None => position = input.len(),
                    Some(offset) => {
                        self.state = StartRecord;
                        position += offset + 1;
                    }
                },
            }
        }
        // Line by line, an escape character that the input ends with is dropped if a line end
        // follows it: it is held back, to be read again at the start of the next input.
        let hold = self.line_bounded && self.state == Escaped;
        if hold {
            self.state = InQuoted;
            self.held_escape = self.escape;
        }
        let end = input.len() - usize::from(hold);
        match output {
            None => input.slice(..end),
            Some(mut output) => {
                output.extend_from_slice(&input[kept..end]);
                Bytes::from(output)
            }
        }
    }
}

/// Prepares the bytes of a CSV file for the parser: invalid UTF-8 is replaced, blank lines are
/// dropped unless values may span lines, and quoted values are rewritten to read as in Spark.
#[derive(Debug, Default)]
pub(super) struct CsvInputDecoder {
    utf8: LossyUtf8Decoder,
    blank_lines: Option<BlankLineFilter>,
    quoting: Option<SparkQuoting>,
}

impl CsvInputDecoder {
    pub(super) fn new(options: &CsvOptions) -> Self {
        // With `multiLine`, Spark parses the file as one stream and keeps blank lines as records.
        let multi_line = options.newlines_in_values.unwrap_or(false);
        Self {
            utf8: LossyUtf8Decoder::default(),
            blank_lines: (!multi_line).then(|| BlankLineFilter::new(options.terminator)),
            quoting: SparkQuoting::new(options),
        }
    }

    fn decode_bytes(&mut self, input: Bytes) -> Bytes {
        let decoded = self.utf8.decode_bytes(input);
        self.filter(decoded)
    }

    fn decode(&mut self, input: &[u8]) -> Bytes {
        let decoded = self.utf8.decode(input);
        self.filter(decoded)
    }

    fn finish(&mut self) -> Bytes {
        let decoded = self.utf8.finish();
        self.filter(decoded)
    }

    fn filter(&mut self, input: Bytes) -> Bytes {
        let input = match &mut self.blank_lines {
            Some(filter) => filter.filter(input),
            None => input,
        };
        match &mut self.quoting {
            Some(quoting) => quoting.rewrite(input),
            None => input,
        }
    }
}

pub(super) struct CsvInputReader<R> {
    input: R,
    decoder: CsvInputDecoder,
    decoded: Bytes,
    decoded_offset: usize,
    finished: bool,
}

impl<R> CsvInputReader<R> {
    pub(super) fn new(input: R, decoder: CsvInputDecoder) -> Self {
        Self {
            input,
            decoder,
            decoded: Bytes::new(),
            decoded_offset: 0,
            finished: false,
        }
    }
}

impl<R: Read> Read for CsvInputReader<R> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }

        loop {
            if self.decoded_offset < self.decoded.len() {
                let available = &self.decoded[self.decoded_offset..];
                let length = available.len().min(output.len());
                output[..length].copy_from_slice(&available[..length]);
                self.decoded_offset += length;
                return Ok(length);
            }

            if self.finished {
                return Ok(0);
            }

            let mut input = [0; READ_BUFFER_SIZE];
            let length = self.input.read(&mut input)?;
            self.decoded = if length == 0 {
                self.finished = true;
                self.decoder.finish()
            } else {
                self.decoder.decode(&input[..length])
            };
            self.decoded_offset = 0;
        }
    }
}

pub(super) fn decode_csv_input_stream<'a>(
    input: BoxStream<'a, Result<Bytes>>,
    decoder: CsvInputDecoder,
) -> BoxStream<'a, Result<Bytes>> {
    stream::unfold(
        (input, decoder, false),
        |(mut input, mut decoder, mut finished)| async move {
            loop {
                if finished {
                    return None;
                }

                match input.try_next().await {
                    Ok(Some(bytes)) => {
                        let decoded = decoder.decode_bytes(bytes);
                        if !decoded.is_empty() {
                            return Some((Ok(decoded), (input, decoder, finished)));
                        }
                    }
                    Ok(None) => {
                        finished = true;
                        let decoded = decoder.finish();
                        if !decoded.is_empty() {
                            return Some((Ok(decoded), (input, decoder, finished)));
                        }
                    }
                    Err(error) => {
                        return Some((Err(error), (input, decoder, finished)));
                    }
                }
            }
        },
    )
    .boxed()
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Read};

    use bytes::Bytes;
    use datafusion_common::Result;
    use datafusion_common::config::CsvOptions;
    use futures::{StreamExt, stream};

    use super::{
        BlankLineFilter, CsvInputDecoder, CsvInputReader, LossyUtf8Decoder, SparkQuoting,
        decode_csv_input_stream,
    };

    fn split_bytes(input: &[u8], boundary_mask: usize) -> Vec<Bytes> {
        let mut chunks = Vec::new();
        let mut start = 0;
        for boundary in 1..input.len() {
            if boundary_mask & (1 << (boundary - 1)) != 0 {
                chunks.push(Bytes::copy_from_slice(&input[start..boundary]));
                start = boundary;
            }
        }
        chunks.push(Bytes::copy_from_slice(&input[start..]));
        chunks
    }

    fn assert_decoder_output_for_all_chunkings(input: &[u8], expected: &[u8]) {
        let boundary_count = input.len().saturating_sub(1);
        for boundary_mask in 0..(1 << boundary_count) {
            let mut decoder = LossyUtf8Decoder::default();
            let mut output = Vec::new();
            for chunk in split_bytes(input, boundary_mask) {
                output.extend_from_slice(&decoder.decode_bytes(chunk));
            }
            output.extend_from_slice(&decoder.finish());
            assert_eq!(output, expected, "boundary mask {boundary_mask:#b}");
        }
    }

    #[test]
    fn test_lossy_utf8_decoder_replaces_invalid_sequences() {
        let mut decoder = LossyUtf8Decoder::default();
        let mut output = decoder.decode(b"caf\xe9_bad_\xff").to_vec();
        output.extend_from_slice(&decoder.finish());

        assert_eq!(output, "caf\u{FFFD}_bad_\u{FFFD}".as_bytes());
    }

    #[test]
    fn test_lossy_utf8_decoder_preserves_multibyte_characters_across_chunks() {
        let input = "caf\u{e9}_\u{1F980}".as_bytes();
        let chunks = [&input[..4], &input[4..7], &input[7..9], &input[9..]];
        let mut decoder = LossyUtf8Decoder::default();
        let mut output = Vec::new();

        for chunk in chunks {
            output.extend_from_slice(&decoder.decode(chunk));
        }
        output.extend_from_slice(&decoder.finish());

        assert_eq!(output, input);
    }

    #[test]
    fn test_lossy_utf8_decoder_matches_jdk_malformed_units_for_all_chunkings() {
        let replacement = "\u{FFFD}".as_bytes();
        let triple_replacement = "\u{FFFD}\u{FFFD}\u{FFFD}".as_bytes();

        for input in [b"\xed\xa0\x80".as_slice(), b"\xed\xbf\xbf", b"\xed\xa0"] {
            assert_decoder_output_for_all_chunkings(input, replacement);
        }
        assert_decoder_output_for_all_chunkings(b"\xed\xa0x", "\u{FFFD}x".as_bytes());
        assert_decoder_output_for_all_chunkings(b"\xe0\x80\x80", triple_replacement);
        assert_decoder_output_for_all_chunkings(b"\xf0\x90\x80x", "\u{FFFD}x".as_bytes());
        assert_decoder_output_for_all_chunkings(
            "\u{e9}\u{1F980}".as_bytes(),
            "\u{e9}\u{1F980}".as_bytes(),
        );
    }

    fn assert_filter_output_for_all_chunkings(
        terminator: Option<u8>,
        input: &[u8],
        expected: &[u8],
    ) {
        let boundary_count = input.len().saturating_sub(1);
        for boundary_mask in 0..(1 << boundary_count) {
            let mut filter = BlankLineFilter::new(terminator);
            let output = split_bytes(input, boundary_mask)
                .into_iter()
                .map(|chunk| filter.filter(chunk))
                .collect::<Vec<_>>()
                .concat();
            assert_eq!(
                String::from_utf8_lossy(&output),
                String::from_utf8_lossy(expected),
                "input {:?}, boundary mask {boundary_mask:#b}",
                String::from_utf8_lossy(input),
            );
        }
    }

    #[test]
    fn test_blank_line_filter_drops_lines_that_are_empty_after_trimming() {
        assert_filter_output_for_all_chunkings(None, b"a\n   \nb\n", b"a\nb\n");
        assert_filter_output_for_all_chunkings(None, b"a\r\n \t\r\nb\r\n", b"a\r\nb\r\n");
        assert_filter_output_for_all_chunkings(None, b"a\r \rb\r", b"a\rb\r");
        assert_filter_output_for_all_chunkings(None, b"\n\x0c\n\na\n", b"\n\na\n");
        assert_filter_output_for_all_chunkings(None, b"a\n \t", b"a\n");
    }

    #[test]
    fn test_blank_line_filter_keeps_empty_lines() {
        // The parsers skip empty lines between records, and keep them inside quoted values.
        assert_filter_output_for_all_chunkings(
            None,
            b"a\n\n\"p\n\nq\"\r\n\r\n",
            b"a\n\n\"p\n\nq\"\r\n\r\n",
        );
    }

    #[test]
    fn test_blank_line_filter_keeps_lines_with_content() {
        assert_filter_output_for_all_chunkings(None, b"a\r\nb\r\n", b"a\r\nb\r\n");
        assert_filter_output_for_all_chunkings(None, b"  a,\t\n \t b\n", b"  a,\t\n \t b\n");
        assert_filter_output_for_all_chunkings(None, "\u{a0}\n".as_bytes(), "\u{a0}\n".as_bytes());
    }

    #[test]
    fn test_blank_line_filter_splits_lines_at_the_terminator() {
        assert_filter_output_for_all_chunkings(Some(b';'), b"a; \n;b\n ;", b"a;b\n ;");
    }

    #[test]
    fn test_csv_input_decoder_keeps_blank_lines_for_multi_line_values() {
        for (newlines_in_values, expected) in [
            (None, b"a\nb\n".as_slice()),
            (Some(false), b"a\nb\n"),
            (Some(true), b"a\n  \nb\n"),
        ] {
            let options = CsvOptions {
                newlines_in_values,
                ..CsvOptions::default()
            };
            let mut decoder = CsvInputDecoder::new(&options);
            let mut output = decoder.decode(b"a\n  \nb\n").to_vec();
            output.extend_from_slice(&decoder.finish());
            assert_eq!(
                output, expected,
                "newlines_in_values {newlines_in_values:?}"
            );
        }
    }

    fn escape_options(escape: Option<u8>) -> CsvOptions {
        CsvOptions {
            escape,
            ..CsvOptions::default()
        }
    }

    /// Checks the quoting stage with `multiLine`, where blank lines are kept, so that only the
    /// quoting stage changes the input.
    fn assert_escapes_kept(options: &CsvOptions, input: &[u8], expected: &[u8]) {
        let options = CsvOptions {
            newlines_in_values: Some(true),
            ..options.clone()
        };
        assert_rewritten(&options, input, expected);
    }

    /// Checks what the decoder makes of the input, after UTF-8 decoding as when reading, with
    /// the input in one piece, in every split in two, byte by byte, and, for short inputs, in
    /// every chunking.
    fn assert_rewritten(options: &CsvOptions, input: &[u8], expected: &[u8]) {
        let mut chunkings: Vec<Vec<Bytes>> = vec![vec![Bytes::copy_from_slice(input)]];
        for split in 1..input.len() {
            chunkings.push(vec![
                Bytes::copy_from_slice(&input[..split]),
                Bytes::copy_from_slice(&input[split..]),
            ]);
        }
        chunkings.push(
            input
                .iter()
                .map(|&b| Bytes::copy_from_slice(&[b]))
                .collect(),
        );
        if input.len() <= 12 {
            for boundary_mask in 0..(1 << input.len().saturating_sub(1)) {
                chunkings.push(split_bytes(input, boundary_mask));
            }
        }
        for chunks in chunkings {
            let mut decoder = CsvInputDecoder::new(options);
            let mut output = chunks
                .iter()
                .map(|chunk| decoder.decode_bytes(chunk.clone()))
                .collect::<Vec<_>>()
                .concat();
            output.extend_from_slice(&decoder.finish());
            assert_eq!(
                String::from_utf8_lossy(&output),
                String::from_utf8_lossy(expected),
                "input {:?}, chunks {chunks:?}",
                String::from_utf8_lossy(input),
            );
        }
    }

    #[test]
    fn test_spark_quoting_keeps_escapes_before_other_characters_in_quoted_values() {
        let options = escape_options(Some(b'\\'));
        let cases: [(&[u8], &[u8]); 10] = [
            (br#""C:\dir",x"#, br#""C:\\dir",x"#),
            (br#""a\,b",x"#, br#""a\\,b",x"#),
            (br#""a\x\"y",z"#, br#""a\\x\"y",z"#),
            (br#"x,"a\d""#, br#"x,"a\\d""#),
            (b"x\n\"a\\d\"", b"x\n\"a\\\\d\""),
            (b"x\r\n\"a\\d\"\r\n", b"x\r\n\"a\\\\d\"\r\n"),
            (b"\"p\nq\\r\"\n", b"\"p\nq\\\\r\"\n"),
            ("\"\\\u{e9}\"".as_bytes(), "\"\\\\\u{e9}\"".as_bytes()),
            // A doubled quote is data, and the value stays quoted after it.
            (br#""c""\d""#, br#""c""\\d""#),
            (b"\xef\xbb\xbf\"a\\b\"", b"\xef\xbb\xbf\"a\\\\b\""),
        ];
        for (input, expected) in cases {
            assert_escapes_kept(&options, input, expected);
        }
    }

    #[test]
    fn test_spark_quoting_leaves_escapes_that_escape_and_unquoted_values() {
        let options = escape_options(Some(b'\\'));
        for input in [
            &br#""a\"b",x"#[..],
            br#""a\\b",x"#,
            br#""a\\",x"#,
            br#""a\\\"b""#,
            br#"a\b,x"#,
            br#"a\"b,x"#,
            // A quote that does not start the field is data, and does not start a quoted value.
            br#"ab"c\d,e"#,
            br#"x "a\b""#,
            // After the closing quote, the value goes on unquoted.
            br#""a"\b,c"#,
            b"\"a\\\"\n\"b\\\\\"\n",
        ] {
            assert_escapes_kept(&options, input, input);
        }
    }

    #[test]
    fn test_spark_quoting_follows_comments_and_terminators() {
        let input = b"#,\"x\\y\"\n\"a\\b\"\n";
        assert_escapes_kept(
            &escape_options(Some(b'\\')),
            input,
            b"#,\"x\\\\y\"\n\"a\\\\b\"\n",
        );
        let options = CsvOptions {
            comment: Some(b'#'),
            ..escape_options(Some(b'\\'))
        };
        assert_escapes_kept(&options, input, b"#,\"x\\y\"\n\"a\\\\b\"\n");
        assert_escapes_kept(&options, b"\n\n#\"\r\"a\\b\"", b"\n\n#\"\r\"a\\\\b\"");
        assert_escapes_kept(&options, b"x,\"#\\b\"", b"x,\"#\\\\b\"");

        let options = CsvOptions {
            terminator: Some(b';'),
            ..escape_options(Some(b'\\'))
        };
        assert_escapes_kept(&options, b"\"a\\b\";\"c\\d\"", b"\"a\\\\b\";\"c\\\\d\"");
        assert_escapes_kept(&options, b"x\n\"a\\b\"", b"x\n\"a\\b\"");
        let options = CsvOptions {
            delimiter: b'|',
            ..escape_options(Some(b'\\'))
        };
        assert_escapes_kept(&options, b"x|\"a\\b\"", b"x|\"a\\\\b\"");
        assert_escapes_kept(&options, b"x,\"a\\b\"", b"x,\"a\\b\"");
    }

    #[test]
    fn test_spark_quoting_is_off_with_multi_line_and_no_escape_other_than_the_quote() {
        for options in [
            escape_options(None),
            escape_options(Some(b'"')),
            CsvOptions {
                quote: b'\'',
                ..escape_options(Some(b'\''))
            },
        ] {
            assert!(SparkQuoting::new(&options).is_some(), "{options:?}");
            let options = CsvOptions {
                newlines_in_values: Some(true),
                ..options
            };
            assert!(SparkQuoting::new(&options).is_none(), "{options:?}");
        }
        let options = CsvOptions {
            quote: b'\'',
            ..escape_options(Some(b'~'))
        };
        assert_escapes_kept(&options, b"'a~b~'c~~'", b"'a~~b~'c~~'");
    }

    /// Without `multiLine`, a quoted value ends at the end of its line, as Spark 4.1 reads each
    /// line on its own: the comments give the values that Spark reads.
    #[test]
    fn test_spark_quoting_ends_quoted_values_at_the_end_of_the_line() {
        let line_by_line = |escape: Option<u8>| CsvOptions {
            newlines_in_values: Some(false),
            ..escape_options(escape)
        };
        let options = line_by_line(Some(b'\\'));
        let cases: [(&[u8], &[u8]); 13] = [
            // `a",x`, then `y` and `z`
            (b"\"a\\\",x\ny,z\n", b"\"a\\\",x\"\ny,z\n"),
            // `abc`, then `d` and `e`
            (b"\"abc\nd,e\n", b"\"abc\"\nd,e\n"),
            (b"x,\"ab\ny,z\n", b"x,\"ab\"\ny,z\n"),
            (b"\"ab,c\nd,e\n", b"\"ab,c\"\nd,e\n"),
            // `a"`, then `b` and `c`
            (b"\"a\"\"\nb,c\n", b"\"a\"\"\"\nb,c\n"),
            // `a`: the escape character at the end of the line is dropped
            (b"\"a\\\nb,c\n", b"\"a\"\nb,c\n"),
            (b"\"ab\n\"c\",d\n", b"\"ab\"\n\"c\",d\n"),
            (b"\"abc\r\nd,e\r\n", b"\"abc\"\r\nd,e\r\n"),
            (b"\"a\\\r\nb,c\r\n", b"\"a\"\r\nb,c\r\n"),
            (b"\"abc\rd,e\r", b"\"abc\"\rd,e\r"),
            (b"\"a\\\",x\ry,z\r", b"\"a\\\",x\"\ry,z\r"),
            // `a`, at the end of the file
            (b"x,y\n\"a\\", b"x,y\n\"a"),
            // `C:\d`: the escape character before `d` is data, and the one at the end of the
            // line is dropped.
            (b"\"C:\\d\\\nb\n", b"\"C:\\\\d\"\nb\n"),
        ];
        for (input, expected) in cases {
            assert_rewritten(&options, input, expected);
        }
        // `a\` and `x`; `abc` at the end of the file; `a"` at the end of the file
        for input in [&b"\"a\\\\\",x\ny,z\n"[..], b"x,y\n\"abc", b"x,y\n\"a\\\""] {
            assert_rewritten(&options, input, input);
        }

        let options = CsvOptions {
            terminator: Some(b';'),
            ..line_by_line(Some(b'\\'))
        };
        assert_rewritten(&options, b"\"abc;d,e;", b"\"abc\";d,e;");
        assert_rewritten(&options, b"\"a\\;b,c;", b"\"a\";b,c;");
        // A line break is data with another line separator: `a` line break `b`, and `c`.
        assert_rewritten(&options, b"\"a\nb\",c;d,e;", b"\"a\nb\",c;d,e;");

        // Without an escape character other than the quote: `abc`; `a"`; `a\` and `x`
        for escape in [Some(b'"'), None] {
            let options = line_by_line(escape);
            assert_rewritten(&options, b"\"abc\nd,e\n", b"\"abc\"\nd,e\n");
            assert_rewritten(&options, b"\"a\"\"\nb,c\n", b"\"a\"\"\"\nb,c\n");
            assert_rewritten(&options, b"\"a\"\"\"\nb,c\n", b"\"a\"\"\"\nb,c\n");
            assert_rewritten(&options, b"\"a\\\",x\ny,z\n", b"\"a\\\",x\ny,z\n");
            assert_rewritten(&options, b"\"abc\r\nd,e\r\n", b"\"abc\"\r\nd,e\r\n");
        }

        // With `multiLine`, a quoted value goes on across lines.
        for escape in [Some(b'\\'), None] {
            let options = CsvOptions {
                newlines_in_values: Some(true),
                ..escape_options(escape)
            };
            assert_rewritten(&options, b"\"abc\nd,e\n", b"\"abc\nd,e\n");
            assert_rewritten(&options, b"\"a\\\",x\ny,z\n", b"\"a\\\",x\ny,z\n");
        }
    }

    #[test]
    fn test_csv_input_decoder_keeps_escapes_after_dropping_blank_lines() {
        let mut decoder = CsvInputDecoder::new(&escape_options(Some(b'\\')));
        let mut output = decoder.decode(b"\"a\\b\"\n  \n\"c\\").to_vec();
        output.extend_from_slice(&decoder.decode(b"d\"\n"));
        output.extend_from_slice(&decoder.finish());
        assert_eq!(output, b"\"a\\\\b\"\n\"c\\\\d\"\n");
    }

    #[test]
    fn test_lossy_utf8_reader_replaces_incomplete_sequence_at_end_of_input() -> std::io::Result<()>
    {
        let mut reader =
            CsvInputReader::new(Cursor::new(b"value\xf0\x9f"), CsvInputDecoder::default());
        let mut output = String::new();
        reader.read_to_string(&mut output)?;

        assert_eq!(output, "value\u{FFFD}");
        Ok(())
    }

    #[test]
    fn test_lossy_utf8_reader_replaces_surrogate_unit_once() -> std::io::Result<()> {
        let input = b"value_\xed\xa0\x80_done";
        let chunks = Cursor::new(&input[..7]).chain(Cursor::new(&input[7..]));
        let mut reader = CsvInputReader::new(chunks, CsvInputDecoder::default());
        let mut output = String::new();
        reader.read_to_string(&mut output)?;

        assert_eq!(output, "value_\u{FFFD}_done");
        Ok(())
    }

    #[tokio::test]
    async fn test_lossy_utf8_stream_preserves_split_multibyte_character() -> Result<()> {
        let input = stream::iter([
            Ok(Bytes::from_static(b"caf\xc3")),
            Ok(Bytes::from_static(b"\xa9\xf0\x9f")),
            Ok(Bytes::from_static(b"\xa6\x80")),
        ])
        .boxed();
        let output = decode_csv_input_stream(input, CsvInputDecoder::default())
            .collect::<Vec<Result<Bytes>>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?
            .concat();

        assert_eq!(output, "caf\u{e9}\u{1F980}".as_bytes());
        Ok(())
    }

    #[tokio::test]
    async fn test_lossy_utf8_stream_replaces_surrogate_unit_once_for_all_chunkings() -> Result<()> {
        let input = b"\xed\xa0\x80";
        for boundary_mask in 0..(1 << (input.len() - 1)) {
            let stream = stream::iter(
                split_bytes(input, boundary_mask)
                    .into_iter()
                    .map(Ok::<_, datafusion_common::DataFusionError>),
            )
            .boxed();
            let output = decode_csv_input_stream(stream, CsvInputDecoder::default())
                .collect::<Vec<Result<Bytes>>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>>>()?
                .concat();

            assert_eq!(
                output,
                "\u{FFFD}".as_bytes(),
                "boundary mask {boundary_mask:#b}"
            );
        }
        Ok(())
    }
}
