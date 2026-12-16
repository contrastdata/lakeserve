//! `POST /v1/ingest?table=<name>`: appends the rows of the request's body to a table, as a
//! buffered insert: the same path as an `INSERT` of the same rows, with the body in place of
//! VALUES. The body is newline-delimited JSON objects, or an Arrow IPC stream with the content
//! type `application/vnd.apache.arrow.stream`, either of them gzip-compressed with
//! `Content-Encoding: gzip`. The answer comes once the rows are committed:
//! `{"table": ..., "rows": N, "snapshot_id": S}`.
//!
//! Errors have the shape of `/v1/query`'s: 400 for a body or rows that do not fit the table, 404
//! for a table that does not exist, 413 for a body over `insert.buffer_size`, 415 for a body in
//! a form the endpoint does not read, and 503 with `Retry-After` while the server buffers as
//! much as it may or the table's backlog of small files is full.

use std::io::Read;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::ReaderBuilder;
use flate2::read::MultiGzDecoder;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Body as _, Bytes, Incoming};
use hyper::header::{CONNECTION, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderValue};
use hyper::{Request, Response, StatusCode};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_plan::resolver::PlanResolver;
use serde_json::json;
use tonic::Status;

use super::{error, failed, json_response};
use crate::error::SparkError;
use crate::insert::{AsyncInserts, buffered_rows, run_as_work, table_work};
use crate::server::SparkConnectServer;
use crate::session::SparkSession;

mod ipc;

const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";
const NDJSON: [&str; 3] = [
    "application/x-ndjson",
    "application/jsonl",
    "application/json",
];
const JSON_BATCH_ROWS: usize = 8192;

pub(super) async fn ingest(
    server: &SparkConnectServer,
    mut request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let mut response = handle(server, &mut request).await;
    // Admission can refuse an insert before reading its body. HTTP/1 cannot
    // safely reuse that stream for the next request. Tell the client before
    // it puts the connection back in its pool.
    if !response.status().is_success() && !request.body().is_end_stream() {
        response
            .headers_mut()
            .insert(CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

async fn handle(
    server: &SparkConnectServer,
    request: &mut Request<Incoming>,
) -> Response<Full<Bytes>> {
    let table = match table_name(request.uri().query()) {
        Ok(table) => table,
        Err(message) => return error(StatusCode::BAD_REQUEST, None, &message),
    };
    let body = match Body::of(request.headers()) {
        Ok(body) => body,
        Err(message) => return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, None, &message),
    };
    match append(server, &table, body, request.body_mut()).await {
        Ok((rows, snapshot_id)) => json_response(
            StatusCode::OK,
            json!({
                "table": table.join("."),
                "rows": rows,
                "snapshot_id": snapshot_id,
            }),
        ),
        Err(Refused::Status(status)) if is_not_found(&status) => {
            error(StatusCode::NOT_FOUND, None, status.message())
        }
        Err(Refused::Status(status)) => failed(&status, None),
        Err(Refused::Request(code, message)) => error(code, None, &message),
    }
}

/// Why a request was not answered with its rows' commit.
enum Refused {
    Status(Status),
    Request(StatusCode, String),
}

impl From<SparkError> for Refused {
    fn from(e: SparkError) -> Self {
        Self::Status(e.into())
    }
}

impl From<datafusion::common::DataFusionError> for Refused {
    fn from(e: datafusion::common::DataFusionError) -> Self {
        SparkError::from(e).into()
    }
}

fn bad(message: impl std::fmt::Display) -> Refused {
    Refused::Request(StatusCode::BAD_REQUEST, message.to_string())
}

async fn append(
    server: &SparkConnectServer,
    table: &[String],
    body: Body,
    incoming: &mut Incoming,
) -> Result<(u64, Option<i64>), Refused> {
    let (ctx, _metadata, execution) = server
        .start_execution(
            server.ingest_session.context(),
            None,
            vec![],
            false,
            None,
            None,
        )
        .await?;
    let Ok(inserts) = ctx.extension::<AsyncInserts>() else {
        return Err(Refused::Request(
            StatusCode::SERVICE_UNAVAILABLE,
            "this server does not buffer inserts".to_string(),
        ));
    };
    let limit = inserts.max_size();
    let config = ctx.extension::<SparkSession>()?.plan_config()?;
    let ineligible = || {
        bad(format!(
            "{} is not an Iceberg table of a catalog, which ingest appends to",
            table.join(".")
        ))
    };
    let resolver = PlanResolver::new(&ctx, config);
    let (version, schema) = resolver
        .append_schema(table)
        .await
        .map_err(SparkError::from)?
        .ok_or_else(ineligible)?;
    let (_, work) = table_work(&ctx, &inserts, table, version)?;
    let data = match Limited::new(incoming, limit).collect().await {
        Ok(data) => data.to_bytes(),
        Err(e) if e.is::<LengthLimitError>() => return Err(too_large(limit)),
        Err(e) => return Err(bad(e)),
    };
    let size = (!body.gzip && body.format == Format::Ndjson).then_some(data.len());
    let decode_schema = Arc::clone(&schema);
    let batches = run_as_work(&work, size, move || {
        body.decode(&decode_schema, &data, limit)
    })
    .await??;
    // Even an empty body must validate the target and its policy. Resolve again after
    // the upload, pinned to the table that supplied the schema before the upload.
    let schema = batches.first().map(RecordBatch::schema).unwrap_or(schema);
    match buffered_rows(
        &ctx,
        resolver.with_buffered_target(version),
        table,
        schema,
        batches,
        Arc::downgrade(&execution),
    )
    .await?
    {
        Some((rows, committed)) => Ok((rows, committed.map(|c| c.snapshot_id))),
        None => Err(ineligible()),
    }
}

fn too_large(limit: usize) -> Refused {
    Refused::Request(
        StatusCode::PAYLOAD_TOO_LARGE,
        format!("the body is larger than the server buffers for inserts: {limit} bytes"),
    )
}

fn is_not_found(status: &Status) -> bool {
    status.message().contains("[TABLE_OR_VIEW_NOT_FOUND]")
}

/// The table that the `table` parameter names: its parts, separated by dots, each in backticks
/// if it has dots or backticks of its own, as in SQL.
fn table_name(query: Option<&str>) -> Result<Vec<String>, String> {
    let mut table = None;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "table" => table = Some(value.into_owned()),
            other => return Err(format!("unknown query parameter {other:?}")),
        }
    }
    let Some(table) = table else {
        return Err("the table parameter is missing: POST /v1/ingest?table=<name>".to_string());
    };
    let invalid = || format!("{table:?} is not a table name");
    let mut parts = Vec::new();
    let mut chars = table.chars().peekable();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&'`') {
            chars.next();
            loop {
                match chars.next() {
                    Some('`') if chars.peek() == Some(&'`') => {
                        chars.next();
                        part.push('`');
                    }
                    Some('`') => break,
                    Some(c) => part.push(c),
                    None => return Err(invalid()),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                if c == '`' {
                    return Err(invalid());
                }
                part.push(c);
                chars.next();
            }
        }
        if part.is_empty() {
            return Err(invalid());
        }
        parts.push(part);
        match chars.next() {
            None => return Ok(parts),
            Some('.') => {}
            Some(_) => return Err(invalid()),
        }
    }
}

/// How a request's body is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Body {
    format: Format,
    gzip: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Ndjson,
    ArrowStream,
}

impl Body {
    /// The encoding that the headers name, or the refusal of a body the endpoint does not read.
    fn of(headers: &HeaderMap) -> Result<Self, String> {
        let header =
            |name| super::header(headers, name).map(|value| value.trim().to_ascii_lowercase());
        let gzip = match header(&CONTENT_ENCODING).as_deref() {
            None | Some("identity") => false,
            Some("gzip") => true,
            Some(encoding) => {
                return Err(format!(
                    "the body is encoded as {encoding}: send it as gzip, or without a \
                     Content-Encoding"
                ));
            }
        };
        let format = match header(&CONTENT_TYPE) {
            None => Format::Ndjson,
            Some(content_type) => {
                let essence = content_type.split(';').next().unwrap_or_default().trim();
                if essence == ARROW_STREAM {
                    Format::ArrowStream
                } else if NDJSON.contains(&essence) {
                    Format::Ndjson
                } else {
                    return Err(format!(
                        "the body is {essence}: send newline-delimited JSON as \
                         application/x-ndjson, or an Arrow IPC stream as {ARROW_STREAM}"
                    ));
                }
            }
        };
        Ok(Self { format, gzip })
    }

    /// The rows of `data`: JSON objects decoded as rows of `schema`, the table's columns, or the
    /// batches of an Arrow stream as they are. The body decompresses to at most `limit` bytes.
    fn decode(
        self,
        schema: &SchemaRef,
        data: &[u8],
        limit: usize,
    ) -> Result<Vec<RecordBatch>, Refused> {
        let inflated;
        let data = if self.gzip {
            let mut out = Vec::new();
            MultiGzDecoder::new(data)
                .take((limit as u64).saturating_add(1))
                .read_to_end(&mut out)
                .map_err(|e| bad(format!("gzip: {e}")))?;
            if out.len() > limit {
                return Err(too_large(limit));
            }
            inflated = out;
            inflated.as_slice()
        } else {
            data
        };
        match self.format {
            Format::Ndjson => decode_ndjson(schema, data).map_err(bad),
            Format::ArrowStream => ipc::decode_ipc_stream(data, limit),
        }
    }
}

/// Decodes newline-delimited JSON objects into batches of `schema`. A key that names no column
/// is an error, and so is a value that does not fit its column's type. A column that an object
/// leaves out is null.
fn decode_ndjson(schema: &SchemaRef, data: &[u8]) -> Result<Vec<RecordBatch>, String> {
    let invalid = |error: ArrowError| format!("JSON: {error}");
    // The Arrow JSON view decoder reserves one 16-byte view per byte of text.
    // Decode strings straight into the compact representation accepted by the
    // append, so a long message cannot inflate a pending batch by that factor.
    let fields = schema
        .fields()
        .iter()
        .map(|field| {
            if field.data_type() == &DataType::Utf8View {
                Arc::new(field.as_ref().clone().with_data_type(DataType::Utf8))
            } else {
                Arc::clone(field)
            }
        })
        .collect::<Vec<_>>();
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    let mut decoder = ReaderBuilder::new(Arc::new(schema))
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
        match decoder.flush().map_err(invalid)? {
            Some(batch) => batches.push(batch),
            None if read == 0 => return Err("JSON: the decoder made no progress".to_string()),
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
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use hyper::header::HeaderValue;

    use super::*;

    #[test]
    fn table_names_are_parts_with_quoting_as_in_sql() {
        let name = |query: &str| table_name(Some(query));
        assert_eq!(name("table=a.b.c").unwrap(), ["a", "b", "c"]);
        assert_eq!(name("table=%60a.b%60.c").unwrap(), ["a.b", "c"]);
        assert_eq!(name("table=%60a%60%60b%60").unwrap(), ["a`b"]);
        for bad in ["table=", "table=a..b", "table=a.", "table=%60a", "x=1", ""] {
            assert!(name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn bodies_are_json_or_arrow_and_may_be_gzipped() {
        let headers = |pairs: &[(&'static str, &'static str)]| {
            let mut map = HeaderMap::new();
            for (k, v) in pairs {
                map.insert(*k, HeaderValue::from_static(v));
            }
            map
        };
        assert_eq!(
            Body::of(&headers(&[])).unwrap(),
            Body {
                format: Format::Ndjson,
                gzip: false
            }
        );
        assert_eq!(
            Body::of(&headers(&[
                ("content-type", ARROW_STREAM),
                ("content-encoding", "gzip")
            ]))
            .unwrap(),
            Body {
                format: Format::ArrowStream,
                gzip: true
            }
        );
        assert!(Body::of(&headers(&[("content-type", "text/csv")])).is_err());
        assert!(Body::of(&headers(&[("content-encoding", "br")])).is_err());
    }

    #[test]
    fn invalid_or_ambiguous_encodings_are_not_defaults() {
        for (name, first) in [(CONTENT_TYPE, NDJSON[0]), (CONTENT_ENCODING, "identity")] {
            let mut headers = HeaderMap::new();
            headers.insert(&name, HeaderValue::from_bytes(&[0xff]).unwrap());
            assert!(Body::of(&headers).is_err());
            headers.insert(&name, HeaderValue::from_static(first));
            headers.append(&name, HeaderValue::from_static(first));
            assert!(Body::of(&headers).is_err());
        }
    }

    #[test]
    fn an_arrow_body_must_be_one_complete_stream() {
        use datafusion::arrow::ipc::writer::StreamWriter;
        let mut data = vec![];
        let mut writer = StreamWriter::try_new(&mut data, &Schema::empty()).unwrap();
        writer.finish().unwrap();
        drop(writer);
        assert!(ipc::decode_ipc_stream(&data, usize::MAX).is_ok());
        assert!(ipc::decode_ipc_stream(&data.repeat(2), usize::MAX).is_err());
        data.truncate(data.len() - 7);
        assert!(ipc::decode_ipc_stream(&data, usize::MAX).is_err());
    }

    fn ipc_stream(
        batch: &RecordBatch,
        count: usize,
        codec: datafusion::arrow::ipc::CompressionType,
    ) -> Vec<u8> {
        use datafusion::arrow::ipc::writer::{IpcWriteOptions, StreamWriter};

        let options = IpcWriteOptions::default()
            .try_with_compression(Some(codec))
            .unwrap();
        let mut writer =
            StreamWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
        for _ in 0..count {
            writer.write(batch).unwrap();
        }
        writer.into_inner().unwrap()
    }

    #[test]
    fn arrow_buffer_budget_spans_batches_for_each_ipc_codec() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::ipc::CompressionType;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![42; 1024]))],
        )
        .unwrap();
        let body = Body {
            format: Format::ArrowStream,
            gzip: false,
        };
        for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let data = ipc_stream(&batch, 2, codec);
            let expanded = 2 * 1024 * size_of::<i64>();
            let limit = expanded - 1;
            assert!(data.len() < limit);
            assert!(matches!(
                body.decode(&schema, &data, limit),
                Err(Refused::Request(StatusCode::PAYLOAD_TOO_LARGE, _))
            ));
            let batches = body.decode(&schema, &data, expanded).ok().unwrap();
            assert_eq!(batches, [batch.clone(), batch.clone()]);
        }
    }

    #[test]
    fn arrow_buffer_budget_counts_dictionary_values() {
        use datafusion::arrow::array::DictionaryArray;
        use datafusion::arrow::datatypes::Int32Type;
        use datafusion::arrow::ipc::CompressionType;

        let value = "item".repeat(2048);
        let values = DictionaryArray::<Int32Type>::from_iter([value.as_str()]);
        let batch = RecordBatch::try_from_iter([("name", Arc::new(values) as _)]).unwrap();
        let data = ipc_stream(&batch, 1, CompressionType::ZSTD);
        let body = Body {
            format: Format::ArrowStream,
            gzip: false,
        };
        let expanded = value.len() + 2 * size_of::<i32>() + size_of::<i32>();
        assert!(data.len() < expanded - 1);
        assert!(matches!(
            body.decode(&batch.schema(), &data, expanded - 1),
            Err(Refused::Request(StatusCode::PAYLOAD_TOO_LARGE, _))
        ));
        assert_eq!(
            body.decode(&batch.schema(), &data, expanded).ok().unwrap(),
            [batch]
        );
    }

    #[test]
    fn arrow_buffer_budget_counts_previous_values_copied_by_dictionary_deltas() {
        use datafusion::arrow::array::StringDictionaryBuilder;
        use datafusion::arrow::datatypes::Int32Type;
        use datafusion::arrow::ipc::CompressionType;
        use datafusion::arrow::ipc::writer::{DictionaryHandling, IpcWriteOptions, StreamWriter};

        let mut builder = StringDictionaryBuilder::<Int32Type>::new();
        let mut batch = |value: &str| {
            builder.append_value(value);
            RecordBatch::try_from_iter([("name", Arc::new(builder.finish_preserve_values()) as _)])
                .unwrap()
        };
        let first = batch(&"x".repeat(8192));
        let second = batch("y");
        let options = IpcWriteOptions::default()
            .with_dictionary_handling(DictionaryHandling::Delta)
            .try_with_compression(Some(CompressionType::ZSTD))
            .unwrap();
        let mut writer =
            StreamWriter::try_new_with_options(Vec::new(), &first.schema(), options).unwrap();
        writer.write(&first).unwrap();
        writer.write(&second).unwrap();
        let stream = writer.into_inner().unwrap();
        assert_eq!(
            ipc::decode_ipc_stream(&stream, 32768).ok().unwrap(),
            [first, second]
        );
        assert!(matches!(
            ipc::decode_ipc_stream(&stream, 16384),
            Err(Refused::Request(StatusCode::PAYLOAD_TOO_LARGE, _))
        ));
    }

    #[test]
    fn json_text_does_not_reserve_a_view_for_each_byte() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "message",
            DataType::Utf8View,
            true,
        )]));
        let line = format!("{{\"message\":\"{}\"}}\n", "x".repeat(1024));
        let data = line.repeat(256);
        let batches = decode_ndjson(&schema, data.as_bytes()).unwrap();
        assert_eq!(batches[0].num_rows(), 256);
        assert!(batches[0].get_array_memory_size() < 2 * data.len());
    }

    #[test]
    fn json_rows_decode_as_the_table_s_columns() {
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let body = Body {
            format: Format::Ndjson,
            gzip: false,
        };
        let rows = body
            .decode(
                &schema,
                b"{\"id\": 1, \"name\": \"a\"}\n{\"id\": 2}\n",
                1 << 20,
            )
            .ok()
            .unwrap();
        assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert!(body.decode(&schema, b"{\"other\": 1}\n", 1 << 20).is_err());
        let mut gzipped = Vec::new();
        {
            use std::io::Write;
            let mut encoder =
                flate2::write::GzEncoder::new(&mut gzipped, flate2::Compression::default());
            encoder.write_all(b"{\"id\": 3}\n").unwrap();
            encoder.finish().unwrap();
        }
        let gzip = Body { gzip: true, ..body };
        assert_eq!(
            gzip.decode(&schema, &gzipped, 1 << 20).ok().unwrap()[0].num_rows(),
            1
        );
        assert!(matches!(
            gzip.decode(&schema, &gzipped, 4),
            Err(Refused::Request(StatusCode::PAYLOAD_TOO_LARGE, _))
        ));
        let members = gzipped.repeat(2);
        assert_eq!(
            gzip.decode(&schema, &members, usize::MAX).ok().unwrap()[0].num_rows(),
            2
        );
        assert!(matches!(
            gzip.decode(&schema, &members, 12),
            Err(Refused::Request(StatusCode::PAYLOAD_TOO_LARGE, _))
        ));
    }
}
