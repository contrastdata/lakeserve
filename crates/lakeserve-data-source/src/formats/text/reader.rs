use std::fmt::{self, Debug};
use std::io::{BufRead, BufReader as StdBufReader, Read};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, RecordBatch, RecordBatchOptions, RecordBatchReader, StringArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{Fields, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;

use crate::formats::csv::repaired_utf8;

#[derive(Debug, Clone, Default)]
pub struct Format {
    whole_text: bool,
    // defaults to CRLF
    line_sep: Option<u8>,
    lossy: bool,
}

impl Format {
    pub fn with_whole_text(mut self, whole_text: bool) -> Self {
        self.whole_text = whole_text;
        self
    }

    pub fn with_line_sep(mut self, line_sep: u8) -> Self {
        self.line_sep = Some(line_sep);
        self
    }

    /// Sets whether invalid UTF-8 is replaced with U+FFFD, rather than an error.
    pub fn with_lossy(mut self, lossy: bool) -> Self {
        self.lossy = lossy;
        self
    }
}

type Bounds = Option<(usize, usize)>;

pub type Reader<R> = BufReader<StdBufReader<R>>;

pub struct BufReader<R> {
    reader: R,
    decoder: Decoder,
}

impl<R> Debug for BufReader<R>
where
    R: BufRead,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reader")
            .field("decoder", &self.decoder)
            .finish()
    }
}

impl<R: Read> Reader<R> {
    pub fn schema(&self) -> SchemaRef {
        match &self.decoder.projection {
            Some(projection) => {
                let fields = self.decoder.schema.fields();
                let projected = projection.iter().map(|i| fields[*i].clone());
                Arc::new(Schema::new(projected.collect::<Fields>()))
            }
            None => self.decoder.schema.clone(),
        }
    }
}

impl<R: BufRead> BufReader<R> {
    fn read(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        loop {
            let buf = self.reader.fill_buf()?;
            let decoded = self.decoder.decode(buf)?;
            self.reader.consume(decoded);
            if decoded == 0 || self.decoder.capacity() == 0 {
                break;
            }
        }
        self.decoder.flush()
    }
}

impl<R: BufRead> Iterator for BufReader<R> {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read().transpose()
    }
}

impl<R: BufRead> RecordBatchReader for BufReader<R> {
    fn schema(&self) -> SchemaRef {
        self.decoder.schema.clone()
    }
}

#[derive(Debug)]
pub struct Decoder {
    /// Schema for text files (single "value" column)
    schema: SchemaRef,

    /// Optional projection for which columns to load (zero-based column indices)
    projection: Option<Vec<usize>>,

    /// Number of records per batch
    batch_size: usize,

    /// Rows to skip
    to_skip: usize,

    /// Current line number
    line_number: usize,

    /// End line number
    end: usize,

    /// A decoder for [`StringRecords`]
    record_decoder: RecordDecoder,
}

// [Credit]: https://github.com/apache/arrow-rs/blob/ebb6ede98b2b4d96a1a4f501a28ab42a3b937f73/arrow-csv/src/reader/mod.rs#L581-L634
impl Decoder {
    /// Decode records from `buf` returning the number of bytes read
    ///
    /// This method returns once `batch_size` objects have been parsed since the
    /// last call to [`Self::flush`], or `buf` is exhausted. Any remaining bytes
    /// should be included in the next call to [`Self::decode`]
    ///
    /// `buf` need not contain a whole number of records, so the decoder works with arbitrary
    /// byte streams, such as that yielded by [`BufRead`] or network sources such as object
    /// storage
    pub fn decode(&mut self, buf: &[u8]) -> Result<usize, ArrowError> {
        if self.to_skip != 0 {
            // Skip in units of `to_read` to avoid over-allocating buffers
            let to_skip = self.to_skip.min(self.batch_size);
            let (skipped, bytes) = self.record_decoder.decode(buf, to_skip)?;
            self.to_skip -= skipped;
            self.record_decoder.clear();
            return Ok(bytes);
        }

        let to_read = self.batch_size.min(self.end - self.line_number) - self.record_decoder.len();
        let (_, bytes) = self.record_decoder.decode(buf, to_read)?;
        Ok(bytes)
    }

    /// Flushes the currently buffered data to a [`RecordBatch`]
    ///
    /// This should only be called after [`Self::decode`] has returned `Ok(0)`,
    /// otherwise may return an error if part way through decoding a record
    ///
    /// Returns `Ok(None)` if no buffered data
    pub fn flush(&mut self) -> Result<Option<RecordBatch>, ArrowError> {
        if self.record_decoder.is_empty() && !self.record_decoder.is_partial() {
            return Ok(None);
        }

        let rows = self.record_decoder.flush()?;
        self.line_number += rows.len();
        let batch = parse(rows, self.schema.clone(), self.projection.as_ref())?;
        Ok(Some(batch))
    }

    /// Returns the number of records that can be read before requiring a call to [`Self::flush`]
    pub fn capacity(&self) -> usize {
        self.batch_size - self.record_decoder.len()
    }
}

fn parse(
    rows: StringArray,
    schema: SchemaRef,
    projection: Option<&Vec<usize>>,
) -> Result<RecordBatch, ArrowError> {
    if schema.fields().len() != 1 {
        return Err(ArrowError::ParseError(format!(
            "Text data source supports only a single column, and you have {} columns.",
            schema.fields().len()
        )));
    }

    let projection: Vec<usize> = match projection {
        Some(v) => v.clone(),
        None => vec![0], // Default to including the single column
    };
    let projected_fields: Fields = projection
        .iter()
        .map(|i| schema.fields()[*i].clone())
        .collect();
    let projected_schema = if schema.metadata.is_empty() {
        Arc::new(Schema::new(projected_fields))
    } else {
        Arc::new(Schema::new_with_metadata(
            projected_fields,
            schema.metadata.clone(),
        ))
    };

    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let arrays: Vec<Arc<dyn Array>> = if projection == vec![0] {
        vec![Arc::new(rows)]
    } else if projection.is_empty() {
        vec![]
    } else {
        return Err(ArrowError::ParseError(format!(
            "Invalid projection {projection:?} for Text file with single column"
        )));
    };
    RecordBatch::try_new_with_options(projected_schema, arrays, &options)
}

#[derive(Debug)]
pub struct ReaderBuilder {
    /// Schema of the Text file
    schema: SchemaRef,
    /// Format of the Text file
    format: Format,
    /// The default batch size when using the `ReaderBuilder` is 1024 records
    batch_size: usize,
    /// The bounds within which to scan the reader.
    /// If set to `None`, scanning starts at position 0 and continues until EOF.
    bounds: Bounds,
    /// Optional projection for which columns to load (zero-based column indices)
    projection: Option<Vec<usize>>,
}

impl ReaderBuilder {
    pub fn new(schema: SchemaRef) -> ReaderBuilder {
        Self {
            schema,
            format: Format::default(),
            batch_size: 1024,
            bounds: None,
            projection: None,
        }
    }

    pub fn with_format(mut self, format: Format) -> Self {
        self.format = format;
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    pub fn with_bounds(mut self, start: usize, end: usize) -> Self {
        self.bounds = Some((start, end));
        self
    }

    pub fn with_projection(mut self, projection: Vec<usize>) -> Self {
        self.projection = Some(projection);
        self
    }

    pub fn build<R: Read>(self, reader: R) -> Result<Reader<R>, ArrowError> {
        self.build_buffered(StdBufReader::new(reader))
    }

    pub fn build_buffered<R: BufRead>(self, reader: R) -> Result<BufReader<R>, ArrowError> {
        Ok(BufReader {
            reader,
            decoder: self.build_decoder(),
        })
    }

    pub fn build_decoder(self) -> Decoder {
        let mut record_decoder = RecordDecoder::new(self.format.line_sep, self.format.whole_text);
        record_decoder.lossy = self.format.lossy;
        let (start, end) = match self.bounds {
            Some((start, end)) => (start, end),
            None => (0, usize::MAX),
        };
        Decoder {
            schema: self.schema,
            projection: self.projection,
            batch_size: self.batch_size,
            to_skip: start,
            line_number: start,
            end,
            record_decoder,
        }
    }
}

#[derive(Debug)]
pub struct RecordDecoder {
    /// Line separator (None means use CRLF)
    line_sep: Option<u8>,

    /// Whether we're in whole text mode (read entire file as one record)
    whole_text: bool,

    /// Whether invalid UTF-8 is replaced with U+FFFD
    lossy: bool,

    /// The current line number
    line_number: usize,

    /// Where the lines start in `data`, and where the last one ends
    offsets: Vec<i32>,

    /// The lines without their ends, and then the start of a line whose end is still to come
    data: Vec<u8>,
}

impl RecordDecoder {
    pub fn new(line_sep: Option<u8>, whole_text: bool) -> Self {
        Self {
            line_sep,
            whole_text,
            lossy: false,
            line_number: 1,
            offsets: vec![0],
            data: vec![],
        }
    }

    /// Decodes records from `input` returning the number of records and bytes read.
    ///
    /// An empty `input` signals EOF.
    pub fn decode(&mut self, input: &[u8], to_read: usize) -> Result<(usize, usize), ArrowError> {
        if to_read == 0 {
            return Ok((0, 0));
        }
        if self.whole_text {
            let is_first = self.is_empty();
            self.data.extend_from_slice(input);
            if self.data.is_empty() {
                return Ok((0, 0));
            }
            self.offsets.truncate(1);
            self.end_record()?;
            return Ok((usize::from(is_first), input.len()));
        }

        let (mut read, mut position) = (0, 0);
        while read < to_read && position < input.len() {
            let rest = &input[position..];
            let end = match self.line_sep {
                Some(line_sep) => memchr::memchr(line_sep, rest),
                None => memchr::memchr2(b'\n', b'\r', rest),
            };
            let Some(end) = end else {
                self.data.extend_from_slice(rest);
                position = input.len();
                break;
            };
            self.data.extend_from_slice(&rest[..end]);
            self.end_record()?;
            self.line_number += 1;
            read += 1;
            position += match self.line_sep {
                None if rest[end..].starts_with(b"\r\n") => end + 2,
                _ => end + 1,
            };
        }
        Ok((read, position))
    }

    /// Ends a record with the last byte of `data`.
    fn end_record(&mut self) -> Result<(), ArrowError> {
        let end = i32::try_from(self.data.len())
            .map_err(|_| ArrowError::OffsetOverflowError(self.data.len()))?;
        self.offsets.push(end);
        Ok(())
    }

    /// Where the last record ends in `data`.
    fn end(&self) -> usize {
        self.offsets.last().map_or(0, |end| *end as usize)
    }

    /// Whether a line has started whose end is still to come.
    fn is_partial(&self) -> bool {
        self.data.len() > self.end()
    }

    pub fn len(&self) -> usize {
        self.offsets.len() - 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&mut self) {
        self.data.drain(..self.end());
        self.offsets.truncate(1);
    }

    /// Takes the records, among them a last line without an end.
    pub fn flush(&mut self) -> Result<StringArray, ArrowError> {
        if self.is_partial() {
            self.end_record()?;
            self.line_number += 1;
        }
        if let Some(invalid) = self.invalid_offset() {
            if !self.lossy {
                let index = (self.offsets.iter()).rposition(|offset| *offset as usize <= invalid);
                let line = self.line_number - self.len() + index.unwrap_or(0);
                return Err(ArrowError::ParseError(format!(
                    "Encountered invalid UTF-8 data at line {line}"
                )));
            }
            self.repair()?;
        }
        let next = Vec::with_capacity(self.data.capacity());
        let data = std::mem::replace(&mut self.data, next);
        let mut next = Vec::with_capacity(self.offsets.len());
        next.push(0);
        let offsets = std::mem::replace(&mut self.offsets, next);
        StringArray::try_new(OffsetBuffer::new(offsets.into()), data.into(), None)
    }

    /// Where the records stop being UTF-8, each by itself: a character may not end in the next one.
    fn invalid_offset(&self) -> Option<usize> {
        match std::str::from_utf8(&self.data) {
            Err(error) => Some(error.valid_up_to()),
            Ok(text) => (self.offsets.iter())
                .map(|offset| *offset as usize)
                .find(|offset| !text.is_char_boundary(*offset))
                .map(|offset| offset - 1),
        }
    }

    /// Replaces the invalid UTF-8 of the buffered lines.
    fn repair(&mut self) -> Result<(), ArrowError> {
        let data = std::mem::take(&mut self.data);
        let offsets = std::mem::replace(&mut self.offsets, vec![0]);
        for line in offsets.windows(2) {
            let line = &data[line[0] as usize..line[1] as usize];
            self.data.extend_from_slice(&repaired_utf8(line));
            self.end_record()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use datafusion::arrow::datatypes::Field;

    use super::*;

    #[expect(clippy::unwrap_used)]
    #[test]
    fn test_text() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            datafusion::arrow::datatypes::DataType::Utf8,
            true,
        )]));
        let mut text = ReaderBuilder::new(schema)
            .build(Cursor::new(b"line1\nline2\nline3\nline4\nline5"))
            .unwrap();
        let batch = text.next().unwrap().unwrap();
        let value = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!("line1", value.value(0));
        assert_eq!("line2", value.value(1));
        assert_eq!("line3", value.value(2));
        assert_eq!("line4", value.value(3));
        assert_eq!("line5", value.value(4));
    }

    #[expect(clippy::unwrap_used)]
    #[test]
    fn test_text_schema_metadata() {
        let mut metadata = std::collections::HashMap::new();
        metadata.insert("foo".to_owned(), "bar".to_owned());
        let schema = Arc::new(Schema::new_with_metadata(
            vec![Field::new(
                "value",
                datafusion::arrow::datatypes::DataType::Utf8,
                true,
            )],
            metadata.clone(),
        ));
        let mut text = ReaderBuilder::new(schema.clone())
            .build(Cursor::new(b"line1\nline2\nline3\nline4\nline5"))
            .unwrap();
        assert_eq!(schema, text.schema());
        let batch = text.next().unwrap().unwrap();
        assert_eq!(5, batch.num_rows());
        assert_eq!(1, batch.num_columns());
        assert_eq!(
            &datafusion::arrow::datatypes::Metadata::from(metadata),
            batch.schema().metadata()
        );
    }

    #[expect(clippy::unwrap_used)]
    #[test]
    fn test_text_builder_with_bounds() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            datafusion::arrow::datatypes::DataType::Utf8,
            true,
        )]));
        let mut text = ReaderBuilder::new(schema)
            .with_bounds(0, 2)
            .build(Cursor::new(b"line1\nline2\nline3\nline4\nline5"))
            .unwrap();
        let batch = text.next().unwrap().unwrap();
        let value = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!("line1", value.value(0));
        let result = std::panic::catch_unwind(|| value.value(3));
        assert!(
            result.is_err(),
            "Accessing value outside of bounds should panic"
        );
    }

    #[expect(clippy::unwrap_used)]
    #[test]
    fn test_whole_text() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            datafusion::arrow::datatypes::DataType::Utf8,
            true,
        )]));
        let mut text = ReaderBuilder::new(schema)
            .with_format(Format::default().with_whole_text(true))
            .build(Cursor::new(b"line1\nline2\nline3\nline4\nline5"))
            .unwrap();
        let batch = text.next().unwrap().unwrap();
        let value = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!("line1\nline2\nline3\nline4\nline5", value.value(0));
        assert_eq!(1, batch.num_rows());
        assert_eq!(1, batch.num_columns());
    }

    #[expect(clippy::unwrap_used)]
    #[test]
    fn test_line_sep() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            datafusion::arrow::datatypes::DataType::Utf8,
            true,
        )]));
        let mut text = ReaderBuilder::new(schema)
            .with_format(Format::default().with_line_sep(b';'))
            .build(Cursor::new(b"line1;line2;line3;line4;line5"))
            .unwrap();
        let batch = text.next().unwrap().unwrap();
        let value = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!("line1", value.value(0));
        assert_eq!("line2", value.value(1));
        assert_eq!("line3", value.value(2));
        assert_eq!("line4", value.value(3));
        assert_eq!("line5", value.value(4));
        assert_eq!(5, batch.num_rows());
        assert_eq!(1, batch.num_columns());
    }

    /// Divides every input of up to seven of these characters, whole and in two pieces.
    #[test]
    fn test_record_decoder_divides_lines() -> Result<(), ArrowError> {
        const CHARACTERS: [u8; 4] = *b"ab\n\r";
        let decode = |decoder: &mut RecordDecoder, mut input: &[u8]| {
            let mut lines = vec![];
            while !input.is_empty() {
                input = &input[decoder.decode(input, 2 - decoder.len())?.1..];
                if decoder.len() == 2 {
                    lines.extend(decoder.flush()?.iter().flatten().map(str::to_string));
                }
            }
            Ok::<_, ArrowError>(lines)
        };
        for length in 0..=7 {
            for number in 0..CHARACTERS.len().pow(length) {
                let digit = |place| number / CHARACTERS.len().pow(place) % CHARACTERS.len();
                let input = (0..length).map(|place| CHARACTERS[digit(place)]);
                let input = input.collect::<Vec<_>>();
                let text = String::from_utf8_lossy(&input);
                for line_sep in [None, Some(b'b')] {
                    let ends = text.replace("\r\n", "\n").replace('\r', "\n");
                    let mut expected = match line_sep {
                        None => ends.split('\n').collect::<Vec<_>>(),
                        Some(_) => text.split('b').collect(),
                    };
                    expected.pop_if(|line| line.is_empty());
                    for middle in [0, input.len() / 2] {
                        let (start, rest) = input.split_at(middle);
                        // A line that ends in two characters is divided between buffers.
                        if start.ends_with(b"\r") && rest.starts_with(b"\n") {
                            continue;
                        }
                        let mut decoder = RecordDecoder::new(line_sep, false);
                        let mut lines = decode(&mut decoder, start)?;
                        lines.extend(decode(&mut decoder, rest)?);
                        lines.extend(decoder.flush()?.iter().flatten().map(str::to_string));
                        assert_eq!(lines, expected, "{text:?} {middle}");
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_record_decoder_checks_each_line() -> Result<(), ArrowError> {
        // The two lines are one valid character when they are joined.
        let input = b"a\n\xc3\n\xa9\n";
        let mut strict = RecordDecoder::new(None, false);
        strict.decode(input, 8)?;
        let error = strict.flush().err().map(|error| error.to_string());
        let expected = "Parser error: Encountered invalid UTF-8 data at line 2";
        assert_eq!(error.as_deref(), Some(expected));

        let mut lossy = RecordDecoder::new(None, false);
        lossy.lossy = true;
        lossy.decode(input, 8)?;
        let lines = lossy.flush()?;
        let lines = lines.iter().flatten().collect::<Vec<_>>();
        assert_eq!(lines, ["a", "\u{fffd}", "\u{fffd}"]);
        Ok(())
    }
}
