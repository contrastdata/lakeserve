use std::collections::HashMap;
use std::fmt::Display;
use std::io::Read;

use datafusion::arrow::array::{RecordBatch, UInt8Array};
use datafusion::arrow::buffer::Buffer;
use datafusion::arrow::ipc::reader::StreamDecoder;
use datafusion::arrow::ipc::root_as_message;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;

use super::{Refused, bad, too_large};

/// Plain IPC arrays can share the received allocation. A reader over
/// `&[u8]` would copy each message body and can retain nearly twice its size.
pub(super) fn decode(
    mut data: Vec<u8>,
    limit: usize,
    mut reserve: impl FnMut(usize, usize) -> Result<(), Refused>,
) -> Result<Vec<RecordBatch>, Refused> {
    let (extra, terminated) = preflight(&data, limit)?;
    // Do not pin spare receive capacity (chunked or gzip) in the writer.
    if data.len() != data.capacity() {
        reserve(data.len(), data.capacity())?;
        data.shrink_to_fit();
    }
    let live = data.capacity();
    reserve(extra, live)?;
    let mut source = Buffer::from_vec(data);
    let mut decoder = StreamDecoder::new();
    let mut batches = Vec::new();
    let mut memory = RecordBatchMemoryCounter::new();
    // Count the allocation once, even when both raw and compressed
    // buffers occur in the same stream. The temporary view owns no data.
    memory.count_array(&UInt8Array::new(source.clone().into(), None));
    let mut retain = |batch: RecordBatch| {
        memory.count_batch_with_array_overhead(&batch);
        let additional = memory.memory_usage() - live;
        if additional > extra {
            reserve(additional, live)?;
        }
        batches.push(batch);
        Ok::<_, Refused>(())
    };
    while !source.is_empty() {
        if let Some(batch) = decoder.decode(&mut source).map_err(invalid)? {
            retain(batch)?;
        }
    }
    // IPC permits EOF instead of an end marker. A final message with
    // a zero-length body needs a further poll of the push decoder.
    if !terminated {
        let mut end = Buffer::from_slice_ref([0u8; 4]);
        if let Some(batch) = decoder.decode(&mut end).map_err(invalid)? {
            retain(batch)?;
        }
    }
    decoder.finish().map_err(invalid)?;
    if decoder.schema().is_none() {
        return Err(invalid("missing schema"));
    }
    drop(decoder);
    // Only the batches can still share the source now. Fully compressed
    // streams usually release it here.
    let freed = if source.strong_count() == 1 { live } else { 0 };
    drop(source);
    reserve(memory.memory_usage() - freed, 0)?;
    Ok(batches)
}

/// Validate message boundaries and the cumulative expansion limit before
/// Arrow allocates any decompressed buffers or rebuilds a dictionary.
fn preflight(data: &[u8], limit: usize) -> Result<(usize, bool), Refused> {
    let mut stream = data;
    let mut remaining = limit;
    let mut dictionaries = HashMap::new();
    let mut extra: usize = 0;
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
            return Ok((extra, true));
        }
        let message =
            root_as_message(take(&mut stream, i64::from(metadata_len))?).map_err(invalid)?;
        let body = take(&mut stream, message.bodyLength())?;
        if message.header_as_schema().is_some() {
            continue;
        }
        let dictionary = message.header_as_dictionary_batch();
        let batch = message
            .header_as_record_batch()
            .or_else(|| dictionary?.data())
            .ok_or_else(|| invalid("expected a schema, record batch or dictionary"))?;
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
                    n if n >= 0 => {
                        let bytes = usize::try_from(n).map_err(|_| too_large(limit))?;
                        extra = extra.saturating_add(bytes);
                        bytes
                    }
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
                extra = extra.saturating_add(*previous);
                remaining = remaining
                    .checked_sub(*previous)
                    .ok_or_else(|| too_large(limit))?;
            }
            *previous = before - remaining;
        }
    }
    Ok((extra, false))
}

fn take<'a>(data: &mut &'a [u8], len: i64) -> Result<&'a [u8], Refused> {
    let len = usize::try_from(len).map_err(invalid)?;
    data.split_off(..len)
        .ok_or_else(|| invalid("truncated stream"))
}

fn invalid(message: impl Display) -> Refused {
    bad(format!("Arrow IPC stream: {message}"))
}
