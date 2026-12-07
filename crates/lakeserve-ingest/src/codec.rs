//! Encodings: the Arrow IPC stream of a journal frame, and the request bodies that the glue
//! hands over as bytes (an Arrow IPC stream, or newline-delimited JSON).

use std::io::Cursor;

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use arrow::ipc::MetadataVersion;
use arrow::ipc::reader::{StreamDecoder, StreamReader};
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::json::ReaderBuilder;

use crate::error::{IngestError, Result};

const JSON_BATCH_ROWS: usize = 8192;

/// Encodes batches of one schema as the payload of a frame: a whole Arrow IPC stream, which
/// decodes on its own whatever the frames around it hold.
pub(crate) fn encode(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<Vec<u8>, ArrowError> {
    // The default alignment of 64 bytes pads every buffer, which costs more than the rows of a
    // small append: 8 is what the arrays need.
    let options = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)?;
    let mut writer = StreamWriter::try_new_with_options(Vec::new(), schema, options)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.into_inner()
}

/// Decodes the payload of a frame. The arrays point into `payload` where its alignment allows.
pub(crate) fn decode(payload: Buffer) -> Result<Vec<RecordBatch>, ArrowError> {
    let mut decoder = StreamDecoder::new();
    let mut rest = payload;
    let mut batches = Vec::new();
    while !rest.is_empty() {
        if let Some(batch) = decoder.decode(&mut rest)? {
            batches.push(batch);
        }
    }
    decoder.finish()?;
    Ok(batches)
}

/// Joins small batches of one schema into batches of about `target_bytes`, in order.
pub(crate) fn coalesce(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    target_bytes: usize,
) -> Result<Vec<RecordBatch>, ArrowError> {
    let mut joined = Vec::new();
    let mut group: Vec<RecordBatch> = Vec::new();
    let mut group_bytes = 0;
    for batch in batches {
        let bytes = batch.get_array_memory_size();
        if !group.is_empty() && group_bytes + bytes > target_bytes {
            joined.push(join(schema, std::mem::take(&mut group))?);
            group_bytes = 0;
        }
        group_bytes += bytes;
        group.push(batch);
    }
    if !group.is_empty() {
        joined.push(join(schema, group)?);
    }
    Ok(joined)
}

fn join(schema: &SchemaRef, mut group: Vec<RecordBatch>) -> Result<RecordBatch, ArrowError> {
    match group.len() {
        1 => group
            .pop()
            .ok_or_else(|| ArrowError::InvalidArgumentError("no batch to join".to_string())),
        _ => concat_batches(schema, &group),
    }
}

/// Decodes a request body that is an Arrow IPC stream.
pub fn decode_ipc_stream(data: &[u8]) -> Result<Vec<RecordBatch>> {
    let invalid =
        |error: ArrowError| IngestError::InvalidInput(format!("Arrow IPC stream: {error}"));
    StreamReader::try_new(Cursor::new(data), None)
        .map_err(invalid)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(invalid)
}

/// Decodes a request body of newline-delimited JSON objects into batches of `schema`. A key
/// that names no column is an error, and so is a value that does not fit its column's type. A
/// column that an object leaves out is null. Numbers are read as `arrow-json` reads them: in an
/// integer column, `1e3` is 1000 and `1.5` is cut to 1.
pub fn decode_ndjson(schema: &SchemaRef, data: &[u8]) -> Result<Vec<RecordBatch>> {
    let invalid = |error: ArrowError| IngestError::InvalidInput(format!("JSON: {error}"));
    let mut decoder = ReaderBuilder::new(schema.clone())
        .with_strict_mode(true)
        .with_batch_size(JSON_BATCH_ROWS)
        .build_decoder()
        .map_err(invalid)?;
    let mut batches = Vec::new();
    let mut rest = data;
    while !rest.is_empty() {
        let read = decoder.decode(rest).map_err(invalid)?;
        rest = &rest[read..];
        if rest.is_empty() {
            break;
        }
        // The decoder stops short of the end only when it holds a full batch.
        match decoder.flush().map_err(invalid)? {
            Some(batch) => batches.push(batch),
            None if read == 0 => {
                return Err(IngestError::InvalidInput(
                    "JSON: the decoder made no progress".to_string(),
                ));
            }
            None => {}
        }
    }
    if let Some(batch) = decoder.flush().map_err(invalid)? {
        batches.push(batch);
    }
    Ok(batches)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, AsArray, Int64Array, ListArray, StringArray, StructArray};
    use arrow::datatypes::{DataType, Field, Fields, Int64Type, Schema, TimeUnit};

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    fn batch(ids: &[i64]) -> RecordBatch {
        let names: Vec<Option<String>> = ids
            .iter()
            .map(|id| (id % 2 == 0).then(|| format!("row {id}")))
            .collect();
        RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn a_payload_decodes_to_the_batches_it_was_encoded_from() {
        let batches = vec![batch(&[1, 2, 3]), batch(&[]), batch(&[4])];
        let payload = encode(&schema(), &batches).unwrap();
        assert_eq!(decode(Buffer::from_vec(payload.clone())).unwrap(), batches);
        assert_eq!(decode_ipc_stream(&payload).unwrap(), batches);

        let empty = encode(&schema(), &[]).unwrap();
        assert!(decode(Buffer::from_vec(empty)).unwrap().is_empty());
    }

    #[test]
    fn a_small_append_costs_little_more_than_its_schema() {
        let one = encode(&schema(), &[batch(&[2])]).unwrap().len();
        let hundred = encode(&schema(), &[batch(&(0..100).collect::<Vec<_>>())])
            .unwrap()
            .len();
        assert!(one < 500, "{one}");
        assert!(hundred - one < 100 * 20, "{hundred}");
    }

    #[test]
    fn a_payload_keeps_nested_columns() {
        let item = Arc::new(Field::new("element", DataType::Int64, true));
        let fields = Fields::from(vec![Field::new("a", DataType::Utf8, true)]);
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("list", DataType::List(item), true),
            Field::new("struct", DataType::Struct(fields.clone()), true),
        ]));
        let list = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1), None]),
            None,
            Some(vec![]),
        ]);
        let list = ListArray::try_new(
            Arc::new(Field::new("element", DataType::Int64, true)),
            list.offsets().clone(),
            list.values().clone(),
            list.nulls().cloned(),
        )
        .unwrap();
        let structs = StructArray::try_new(
            fields,
            vec![Arc::new(StringArray::from(vec![
                Some("x"),
                None,
                Some("z"),
            ]))],
            None,
        )
        .unwrap();
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(list), Arc::new(structs)]).unwrap();
        let payload = encode(&schema, std::slice::from_ref(&batch)).unwrap();
        assert_eq!(decode(Buffer::from_vec(payload)).unwrap(), vec![batch]);
    }

    #[test]
    fn a_damaged_payload_is_an_error() {
        let payload = encode(&schema(), &[batch(&[1, 2, 3])]).unwrap();
        assert!(decode(Buffer::from_vec(payload[..payload.len() / 2].to_vec())).is_err());
        assert!(decode_ipc_stream(b"not arrow").is_err());
    }

    #[test]
    fn small_batches_are_joined_in_order() {
        let batches: Vec<RecordBatch> = (0..10).map(|i| batch(&[i * 2, i * 2 + 1])).collect();
        let one = coalesce(&schema(), batches.clone(), usize::MAX).unwrap();
        assert_eq!(one.len(), 1);
        let ids = |batches: &[RecordBatch]| -> Vec<i64> {
            batches
                .iter()
                .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
                .collect()
        };
        assert_eq!(ids(&one), (0..20).collect::<Vec<_>>());
        let many = coalesce(&schema(), batches.clone(), 1).unwrap();
        assert_eq!(many.len(), 10);
        assert_eq!(ids(&many), (0..20).collect::<Vec<_>>());
        assert!(coalesce(&schema(), vec![], 1).unwrap().is_empty());
    }

    #[test]
    fn ndjson_decodes_against_the_schema() {
        let data = b"{\"id\": 1, \"name\": \"a\"}\n\n{\"id\": 2}\n{\"name\": null, \"id\": 3}";
        let batches = decode_ndjson(&schema(), data).unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.schema(), schema());
        assert_eq!(
            batch.column(0).as_primitive::<Int64Type>().values(),
            &[1, 2, 3]
        );
        let names = batch.column(1).as_string::<i32>();
        assert_eq!(names.value(0), "a");
        assert!(names.is_null(1) && names.is_null(2));
        assert!(decode_ndjson(&schema(), b"").unwrap().is_empty());
        assert!(decode_ndjson(&schema(), b"\n  \n").unwrap().is_empty());
    }

    #[test]
    fn ndjson_splits_a_long_body_into_batches() {
        let rows = JSON_BATCH_ROWS * 2 + 5;
        let mut data = String::new();
        for id in 0..rows {
            data.push_str(&format!("{{\"id\": {id}, \"name\": \"n{id}\"}}\n"));
        }
        let batches = decode_ndjson(&schema(), data.as_bytes()).unwrap();
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            [JSON_BATCH_ROWS, JSON_BATCH_ROWS, 5]
        );
        let last = batches[2].column(0).as_primitive::<Int64Type>();
        assert_eq!(last.value(4), rows as i64 - 1);
    }

    #[test]
    fn ndjson_refuses_what_does_not_fit() {
        for (data, what) in [
            (&b"{\"id\": 1, \"extra\": 2}"[..], "an unknown key"),
            (b"{\"id\": \"one\"}", "a value of the wrong type"),
            (b"{\"name\": \"a\"}", "a missing required column"),
            (b"{\"id\": 1", "a truncated object"),
            (b"[1, 2]", "a line that is not an object"),
            (
                b"{\"id\": 1}\n{\"id\": true}",
                "a boolean in an integer column",
            ),
        ] {
            let result = decode_ndjson(&schema(), data);
            assert!(
                matches!(result, Err(IngestError::InvalidInput(_))),
                "{what}: {result:?}"
            );
        }
    }

    #[test]
    fn ndjson_reads_timestamps_and_nested_values() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new("element", DataType::Utf8, true))),
                true,
            ),
            Field::new(
                "attrs",
                DataType::Struct(Fields::from(vec![Field::new("n", DataType::Int64, true)])),
                true,
            ),
        ]));
        let data =
            br#"{"at": "2026-01-02T03:04:05.000006Z", "tags": ["a", "b"], "attrs": {"n": 7}}"#;
        let batches = decode_ndjson(&schema, data).unwrap();
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.column(1).as_list::<i32>().value(0).len(), 2);
        let n = batch.column(2).as_struct().column(0).clone();
        assert_eq!(n.as_primitive::<Int64Type>().value(0), 7);
    }
}
