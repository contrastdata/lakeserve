//! Avro's container files: a header with the schema, then blocks of records between markers.

use std::io::{Cursor, Read};
use std::ops::Range;
use std::sync::Arc;

use arrow_avro::compression::CompressionCodec;
use arrow_avro::errors::AvroError;
use arrow_avro::reader::read_header_info;
use bytes::{Bytes, BytesMut};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err};
use futures::StreamExt;
use futures::stream::BoxStream;
use memchr::memmem::Finder;
use object_store::{
    GetOptions, GetRange, GetResultPayload, ObjectMeta, ObjectStore, ObjectStoreExt,
};

use crate::formats::avro::schema::AvroSchema;

const MAGIC: &[u8] = b"Obj\x01";
const MARKER: usize = 16;
/// The bytes at the start of a file that are expected to have its header.
const HEADER_GUESS: u64 = 64 << 10;
/// The bytes past the end of a file's part that are read at once for the last block that starts
/// in it. Writers end a block after 64 KB or so.
const OVERRUN: u64 = 128 << 10;
/// The bytes of blocks that are decoded together.
const GROUP: usize = 4 << 20;
/// The bytes that are read from a local file at once.
const LOCAL_READ: usize = 1 << 20;

pub(super) fn avro_error(error: AvroError) -> DataFusionError {
    match error {
        AvroError::ArrowError(error) => DataFusionError::ArrowError(error, None),
        AvroError::External(error) => DataFusionError::External(error),
        AvroError::IoError(_, error) => DataFusionError::IoError(error),
        error => exec_datafusion_err!("{error}"),
    }
}

/// The start of a file, which describes the records after it.
#[derive(Debug, Clone)]
pub struct Header {
    pub schema: AvroSchema,
    pub codec: Option<CompressionCodec>,
    marker: [u8; MARKER],
    length: u64,
}

impl Header {
    /// Reads the header of a file, and returns the bytes that were read for it.
    pub async fn fetch(store: &dyn ObjectStore, object: &ObjectMeta) -> Result<(Self, Bytes)> {
        let mut length = HEADER_GUESS.min(object.size);
        loop {
            let start = store.get_range(&object.location, 0..length).await?;
            if !start.starts_with(MAGIC) {
                return exec_err!("{} is not an Avro file", object.location);
            }
            match read_header_info(Cursor::new(&start)) {
                Ok(header) => {
                    let schema = header.writer_schema().map_err(avro_error)?;
                    let header = Self {
                        schema: AvroSchema::parse(&schema.json_string)?,
                        codec: header.compression().map_err(avro_error)?,
                        marker: header.sync(),
                        length: header.header_len(),
                    };
                    return Ok((header, start));
                }
                Err(AvroError::EOF(_)) if length < object.size => {
                    length = (length * 8).min(object.size);
                }
                Err(error) => return Err(avro_error(error)),
            }
        }
    }

    /// The header of the same records for a reader that should know them by `schema`.
    fn bytes(&self, schema: &AvroSchema) -> Vec<u8> {
        let codec = match self.codec {
            None => "null",
            Some(CompressionCodec::Deflate) => "deflate",
            Some(CompressionCodec::Snappy) => "snappy",
            Some(CompressionCodec::ZStandard) => "zstandard",
            Some(CompressionCodec::Bzip2) => "bzip2",
            Some(CompressionCodec::Xz) => "xz",
        };
        let schema = schema.json();
        let entries = [("avro.schema", schema.as_str()), ("avro.codec", codec)];
        let mut bytes = MAGIC.to_vec();
        write_long(&mut bytes, entries.len());
        for text in entries.iter().flat_map(|(key, value)| [key, value]) {
            write_long(&mut bytes, text.len());
            bytes.extend_from_slice(text.as_bytes());
        }
        write_long(&mut bytes, 0);
        bytes.extend_from_slice(&self.marker);
        bytes
    }
}

/// Writes a number that is not negative as Avro does.
fn write_long(bytes: &mut Vec<u8>, value: usize) {
    let mut value = (value as u64) << 1;
    while value >= 0x80 {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

/// Reads a number at the start of `bytes`, and returns it with its length. None if it goes on
/// past the end.
fn read_long(bytes: &[u8]) -> Result<Option<(i64, usize)>> {
    let mut value = 0u64;
    for (index, byte) in bytes.iter().take(10).enumerate() {
        value |= u64::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            return Ok(Some((
                (value >> 1) as i64 ^ -((value & 1) as i64),
                index + 1,
            )));
        }
    }
    match bytes.len() {
        0..10 => Ok(None),
        _ => exec_err!("malformed Avro block"),
    }
}

/// Complete blocks of a file.
#[derive(Debug)]
pub struct Blocks {
    pub rows: usize,
    bytes: Bytes,
}

impl Blocks {
    /// A container of these blocks alone, whose records a reader should know by `schema`.
    pub fn container(
        self,
        header: &Header,
        schema: &AvroSchema,
    ) -> std::io::Chain<Cursor<Vec<u8>>, Cursor<Bytes>> {
        Cursor::new(header.bytes(schema)).chain(Cursor::new(self.bytes))
    }
}

/// The bytes of a file from a position on.
struct Input {
    store: Arc<dyn ObjectStore>,
    object: ObjectMeta,
    position: u64,
    /// Where the blocks to read end, apart from the last one.
    end: u64,
    source: Source,
}

enum Source {
    None,
    Read(Bytes),
    Remote(BoxStream<'static, object_store::Result<Bytes>>),
    Local(std::io::Take<std::fs::File>),
}

impl Input {
    async fn next(&mut self) -> Result<Option<Bytes>> {
        loop {
            let bytes = match &mut self.source {
                Source::None => None,
                Source::Read(bytes) => Some(std::mem::take(bytes)).filter(|b| !b.is_empty()),
                Source::Remote(stream) => stream.next().await.transpose()?,
                Source::Local(file) => {
                    let mut bytes = Vec::with_capacity(LOCAL_READ);
                    let read = file.by_ref().take(LOCAL_READ as u64);
                    { read }.read_to_end(&mut bytes)?;
                    Some(Bytes::from(bytes)).filter(|bytes| !bytes.is_empty())
                }
            };
            if let Some(bytes) = bytes {
                self.position += bytes.len() as u64;
                return Ok(Some(bytes));
            }
            if self.position >= self.object.size {
                return Ok(None);
            }
            self.source = self.request().await?;
        }
    }

    async fn request(&mut self) -> Result<Source> {
        let end = self.end.max(self.position) + OVERRUN;
        let range = self.position..end.min(self.object.size);
        let length = range.end - range.start;
        let options = GetOptions::new().with_range(Some(GetRange::Bounded(range.clone())));
        let result = self.store.get_opts(&self.object.location, options).await?;
        Ok(match result.payload {
            GetResultPayload::File(mut file, _) => {
                use std::io::{Seek, SeekFrom};
                file.seek(SeekFrom::Start(range.start))?;
                Source::Local(file.take(length))
            }
            GetResultPayload::Stream(stream) => Source::Remote(stream),
        })
    }
}

/// Reads the blocks of a part of a file: those after the markers that start in it.
pub struct BlockReader {
    input: Input,
    marker: [u8; MARKER],
    snappy: bool,
    /// What is read and not returned yet.
    buffer: BytesMut,
    /// The position of the buffer in the file.
    position: u64,
    /// Whether the buffer is at the start of a block.
    aligned: bool,
}

impl BlockReader {
    /// A reader of the blocks in `range` of a file, whose first bytes are `start`.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        object: ObjectMeta,
        header: &Header,
        start: Bytes,
        range: Option<Range<u64>>,
    ) -> Self {
        let range = range.unwrap_or(0..object.size);
        // The marker of the header is the first.
        let position = range.start.max(header.length - MARKER as u64);
        let source = match usize::try_from(position) {
            Ok(position) if position < start.len() => Source::Read(start.slice(position..)),
            _ => Source::None,
        };
        Self {
            input: Input {
                store,
                object,
                position,
                end: range.end,
                source,
            },
            marker: header.marker,
            snappy: header.codec == Some(CompressionCodec::Snappy),
            buffer: BytesMut::new(),
            position,
            aligned: false,
        }
    }

    async fn fill(&mut self) -> Result<bool> {
        let bytes = self.input.next().await?;
        if let Some(bytes) = &bytes {
            self.buffer.extend_from_slice(bytes);
        }
        Ok(bytes.is_some())
    }

    /// The next blocks, or None after the last.
    pub async fn next(&mut self) -> Result<Option<Blocks>> {
        if !self.aligned && !self.align().await? {
            return Ok(None);
        }
        let mut rows = 0;
        let mut length = 0;
        // Each block here starts at the end of a marker, which has to start in the part.
        while length < GROUP && self.position + length as u64 - (MARKER as u64) < self.input.end {
            match self.block(length)? {
                Some((count, size)) => {
                    rows += count;
                    length += size;
                }
                None if self.fill().await? => {}
                None if self.buffer.len() == length => break,
                None => return exec_err!("the Avro file ends within a block"),
            }
        }
        if length == 0 {
            return Ok(None);
        }
        self.position += length as u64;
        let bytes = self.buffer.split_to(length).freeze();
        Ok(Some(Blocks { rows, bytes }))
    }

    /// The records and the length of the block at `start` of the buffer, if it is complete.
    fn block(&self, start: usize) -> Result<Option<(usize, usize)>> {
        let bytes = &self.buffer[start..];
        let Some((count, first)) = read_long(bytes)? else {
            return Ok(None);
        };
        let Some((size, second)) = read_long(&bytes[first..])? else {
            return Ok(None);
        };
        let (Ok(count), Ok(size)) = (usize::try_from(count), usize::try_from(size)) else {
            return exec_err!("an Avro block has a negative size");
        };
        if size as u64 > self.input.object.size || (self.snappy && size < 4) {
            return exec_err!("an Avro block has an invalid size: {size}");
        }
        let end = first + second + size;
        match bytes.get(end..end + MARKER) {
            None => Ok(None),
            Some(marker) if marker == self.marker => Ok(Some((count, end + MARKER))),
            Some(_) => exec_err!("an Avro block doesn't end with the marker of its file"),
        }
    }

    /// Goes to the block after the first marker. False if the part has none.
    async fn align(&mut self) -> Result<bool> {
        let finder = Finder::new(&self.marker).into_owned();
        loop {
            let found = finder.find(&self.buffer);
            // What could be the start of a marker is kept.
            let passed = found.unwrap_or(self.buffer.len().saturating_sub(MARKER - 1));
            drop(self.buffer.split_to(passed));
            self.position += passed as u64;
            if self.position >= self.input.end {
                return Ok(false);
            }
            if found.is_some() {
                drop(self.buffer.split_to(MARKER));
                self.position += MARKER as u64;
                self.aligned = true;
                return Ok(true);
            }
            if !self.fill().await? {
                return Ok(false);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_are_read_as_written() -> Result<()> {
        for value in [0usize, 1, 63, 64, 300, 1 << 20, 1 << 40] {
            let mut bytes = vec![];
            write_long(&mut bytes, value);
            let length = bytes.len();
            assert_eq!(read_long(&bytes[..length - 1])?, None);
            bytes.push(7);
            assert_eq!(read_long(&bytes)?, Some((value as i64, length)));
        }
        assert_eq!(read_long(&[1])?, Some((-1, 1)));
        assert!(read_long(&[0xff; 10]).is_err());
        Ok(())
    }
}
