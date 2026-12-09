use std::collections::HashMap;
use std::fmt::Display;
use std::io::Read;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::ipc::root_as_message;

use super::{Refused, bad, too_large};

pub(super) fn decode_ipc_stream(data: &[u8], limit: usize) -> Result<Vec<RecordBatch>, Refused> {
    let mut stream = data;
    let mut remaining = limit;
    let mut dictionaries = HashMap::new();
    while !stream.is_empty() {
        let mut prefix = [0; 4];
        stream.read_exact(&mut prefix).map_err(invalid)?;
        if prefix == [0xff; 4] {
            stream.read_exact(&mut prefix).map_err(invalid)?;
        }
        let metadata_len = i32::from_le_bytes(prefix);
        if metadata_len == 0 {
            if !stream.is_empty() {
                return Err(invalid("bytes after the end of the stream"));
            }
            break;
        }
        let message =
            root_as_message(take(&mut stream, i64::from(metadata_len))?).map_err(invalid)?;
        let body = take(&mut stream, message.bodyLength())?;
        let dictionary = message.header_as_dictionary_batch();
        if let Some(batch) = message
            .header_as_record_batch()
            .or_else(|| dictionary?.data())
        {
            let before = remaining;
            let compressed = batch.compression().is_some();
            let buffers = batch.buffers().ok_or_else(|| invalid("missing buffers"))?;
            for buffer in buffers {
                let offset = usize::try_from(buffer.offset()).map_err(invalid)?;
                let mut suffix = body.get(offset..).ok_or_else(|| invalid("buffer offset"))?;
                let bytes = take(&mut suffix, buffer.length())?;
                let size = if compressed && !bytes.is_empty() {
                    let (prefix, payload) = bytes
                        .split_first_chunk::<8>()
                        .ok_or_else(|| invalid("truncated compression prefix"))?;
                    match i64::from_le_bytes(*prefix) {
                        -1 => payload.len(),
                        n if n >= 0 => usize::try_from(n).map_err(|_| too_large(limit))?,
                        _ => return Err(invalid("invalid uncompressed buffer length")),
                    }
                } else {
                    bytes.len()
                };
                remaining = remaining
                    .checked_sub(size)
                    .ok_or_else(|| too_large(limit))?;
            }
            if let Some(dict) = dictionary {
                let previous = dictionaries.entry(dict.id()).or_default();
                if dict.isDelta() {
                    remaining = remaining
                        .checked_sub(*previous)
                        .ok_or_else(|| too_large(limit))?;
                }
                *previous = before - remaining;
            }
        }
    }
    StreamReader::try_new(data, None)
        .map_err(invalid)?
        .collect::<Result<_, _>>()
        .map_err(invalid)
}

fn take<'a>(data: &mut &'a [u8], len: i64) -> Result<&'a [u8], Refused> {
    let len = usize::try_from(len).map_err(invalid)?;
    data.split_off(..len)
        .ok_or_else(|| invalid("truncated stream"))
}

fn invalid(message: impl Display) -> Refused {
    bad(format!("Arrow IPC stream: {message}"))
}
