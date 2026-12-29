//! `POST /v1/ingest?table=<name>`: appends the rows of the request's body to a table, as a
//! buffered insert: the same path as an `INSERT` of the same rows, with the body in place of
//! VALUES. The body is newline-delimited JSON objects, or an Arrow IPC stream with the content
//! type `application/vnd.apache.arrow.stream`, either of them gzip-compressed with
//! `Content-Encoding: gzip`. The answer comes once the rows are committed:
//! `{"table": ..., "rows": N, "snapshot_id": S}`.
//!
//! An optional producer, table UUID and sequence identify a retryable batch.
//! GET returns committed progress. Conflicting retries receive 409.
//!
//! Errors have the shape of `/v1/query`'s: 400 for a body or rows that do not fit the table, 404
//! for a table that does not exist, 408 for an idle upload, 413 for an oversized insert, 415 for a body in
//! a form the endpoint does not read, and 503 with `Retry-After` while the server buffers as
//! much as it may or the table's backlog of small files is full.

use std::io::Read;
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::json::ReaderBuilder;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use flate2::read::MultiGzDecoder;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body as _, Bytes, Incoming};
use hyper::header::{CONNECTION, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderValue};
use hyper::{Request, Response, StatusCode};
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_plan::resolver::PlanResolver;
use lakeserve_source::append::{ProducerBatch, ProducerCheckpoint};
use serde_json::json;
use tonic::Status;
use uuid::Uuid;

use super::{error, failed, json_response};
use crate::error::SparkError;
use crate::insert::{AsyncInserts, Upload, UploadTooLarge, buffered_rows, run_as_work, table_work};
use crate::server::SparkConnectServer;
use crate::session::SparkSession;

mod ipc;
mod otlp;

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
    let response = handle(server, &mut request).await;
    close_unread(&request, response)
}

/// `POST /v1/traces`, OpenTelemetry's requests as rows.
pub(super) async fn traces(
    server: &SparkConnectServer,
    mut request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let response = otlp::traces(server, &mut request).await;
    close_unread(&request, response)
}

fn close_unread(
    request: &Request<Incoming>,
    mut response: Response<Full<Bytes>>,
) -> Response<Full<Bytes>> {
    // Admission can refuse an insert before reading its body. HTTP/1 cannot
    // safely reuse that stream for the next request. Tell the client before
    // it puts the connection back in its pool.
    if !request.body().is_end_stream() {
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
    let (table, operation) = match parameters(
        request.uri().query(),
        request.method() == hyper::Method::GET,
    ) {
        Ok(target) => target,
        Err(message) => return error(StatusCode::BAD_REQUEST, None, &message),
    };
    let body = match Body::of(request.headers()) {
        Ok(body) => body,
        Err(message) => return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, None, &message),
    };
    match execute(server, &table, operation, body, request).await {
        Ok(result) => {
            let mut response = json_response(StatusCode::OK, result);
            if request.method() == hyper::Method::GET {
                response.headers_mut().insert(
                    hyper::header::CACHE_CONTROL,
                    HeaderValue::from_static("no-store"),
                );
            }
            response
        }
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
        if let SparkError::DataFusionError(datafusion::common::DataFusionError::External(cause)) =
            &e
            && let Some(UploadTooLarge(limit)) = cause.downcast_ref()
        {
            return too_large(*limit);
        }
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

fn conflict(message: &str) -> Refused {
    Refused::Request(StatusCode::CONFLICT, message.into())
}

async fn execute(
    server: &SparkConnectServer,
    table: &[String],
    operation: Operation,
    body: Body,
    request: &mut Request<Incoming>,
) -> Result<serde_json::Value, Refused> {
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
            "{} is not a table that ingest can append to, such as an Iceberg table of a catalog",
            table.join(".")
        ))
    };
    let resolver = PlanResolver::new(&ctx, config);
    let target = resolver
        .append_schema(table)
        .await
        .map_err(SparkError::from)?
        .ok_or_else(ineligible)?;
    let uuid = target.version.0;
    let id = match operation {
        Operation::Status(producer) => {
            let last = resolver.producer_checkpoint(&target, producer).await?;
            return Ok(json!({
                "table_uuid": uuid, "producer": producer,
                "checkpoint": last.map(|c| json!({"sequence": c.sequence, "rows": c.rows, "snapshot_id": c.snapshot_id})),
            }));
        }
        Operation::Append(id) => id,
    };
    let incoming = request.body_mut();
    let _claim = id.map(|id| inserts.claim(uuid, id.producer)).transpose()?;
    let mut replay = None;
    if let Some(id) = id {
        if id.table_uuid != uuid {
            return Err(conflict("table UUID does not match producer target"));
        }
        let last = resolver.producer_checkpoint(&target, id.producer).await?;
        match last {
            Some(c) if id.sequence == c.sequence => replay = Some(c),
            Some(c) if c.sequence.checked_add(1) == Some(id.sequence) => {}
            None if id.sequence == 0 => {}
            _ => {
                return Err(conflict(
                    "expected the next sequence or a retry of the last committed sequence",
                ));
            }
        }
    }
    let source = resolver.append_source(&target)?;
    let answer = |rows: u64, snapshot_id: Option<i64>| {
        let mut result =
            json!({"table": table.join("."), "rows": rows, "snapshot_id": snapshot_id});
        if let Some(id) = id {
            result["table_uuid"] = json!(uuid);
            result["producer"] = json!(id.producer);
            result["sequence"] = json!(id.sequence);
        }
        result
    };
    let (key, work) = table_work(&ctx, &inserts, table, target.version)?;
    let declared = incoming
        .size_hint()
        .exact()
        .map(|size| usize::try_from(size).map_err(|_| too_large(limit)))
        .transpose()?;
    let mut upload = inserts.upload(&key, &target.properties, declared.unwrap_or(0))?;
    let data = tokio::select! {
        result = server.receive(&execution, receive(incoming, declared, limit, &mut upload)) => result?,
        closed = inserts.closing() => return Err(closed.into()),
    };
    let size = (!body.gzip && body.format == Format::Ndjson).then_some(data.len());
    let schema = target.schema;
    let decode_schema = Arc::clone(&schema);
    // The task owns the reservation as long as it owns the bytes, even
    // when its caller disconnects during a synchronous decode.
    enum Decoded {
        /// With the spans that were left out.
        Append(Vec<RecordBatch>, u64),
        Replay(ProducerCheckpoint),
    }
    let (decoded, upload) = run_as_work(&work, size, move || {
        let data = data.contiguous(&mut upload)?;
        if let Some(id) = id {
            let mut hasher = blake3::Hasher::new();
            hasher.update(&[
                u8::from(body.format == Format::ArrowStream),
                u8::from(body.gzip),
            ]);
            let digest = hasher.update(&data).finalize().to_hex().to_string();
            if let Some(c) = replay {
                if c.digest != digest {
                    return Err(conflict(
                        "producer sequence was committed with a different payload",
                    ));
                }
                // No schema conversion or new writer for a replay. The table
                // may have evolved since the acknowledged snapshot.
                return Ok((Decoded::Replay(c), upload));
            }
            upload.batch = Some(ProducerBatch {
                producer: id.producer,
                sequence: id.sequence,
                digest,
                rows: 0,
            });
        }
        let mut reserve = |bytes, live| upload.resize(bytes, live).map_err(Refused::from);
        let data = body.inflate(data, limit, &mut reserve)?;
        let (batches, rejected) = match body.format {
            Format::Otlp(encoding) => {
                otlp::rows(encoding, data, &source, &decode_schema, &mut upload)?
            }
            Format::ArrowStream => (ipc::decode(data, limit, reserve)?, 0),
            Format::Ndjson => (json_rows(&decode_schema, data, limit, reserve)?, 0),
        };
        Ok::<_, Refused>((Decoded::Append(batches, rejected), upload))
    })
    .await??;
    let (batches, rejected) = match decoded {
        Decoded::Append(batches, rejected) => (batches, rejected),
        Decoded::Replay(c) => return Ok(answer(c.rows, Some(c.snapshot_id))),
    };
    // Even an empty body must validate the target and its policy. Resolve again after
    // the upload, pinned to the table that supplied the schema before the upload.
    let schema = batches.first().map(RecordBatch::schema).unwrap_or(schema);
    match buffered_rows(
        &ctx,
        resolver.with_buffered_target(target.version),
        table,
        schema,
        batches,
        upload,
        Arc::downgrade(&execution),
    )
    .await?
    {
        Some((rows, committed)) => {
            let mut answer = answer(rows, committed.map(|c| c.snapshot_id));
            if let Format::Otlp(_) = body.format {
                answer["rejected"] = json!(rejected);
            }
            Ok(answer)
        }
        None => Err(ineligible()),
    }
}

/// A declared body uses a single allocation. Without a length, accumulate
/// full blocks so a slow stream doesn't repeatedly copy its entire prefix
/// or pin a large transport allocation for every tiny chunk.
#[derive(Default)]
struct Received {
    full: Vec<Vec<u8>>,
    tail: Vec<u8>,
}

impl Received {
    const BLOCK: usize = 64 << 10;

    fn len(&self) -> usize {
        self.full.len() * Self::BLOCK + self.tail.len()
    }

    /// Join blocks once, under execution admission, before decoding.
    fn contiguous(self, upload: &mut Upload) -> Result<Vec<u8>, Refused> {
        if self.full.is_empty() {
            return Ok(self.tail);
        }
        let len = self.len();
        let held = self.full.len() * Self::BLOCK + self.tail.capacity();
        upload.resize(len, held)?;
        let mut data = Vec::with_capacity(len);
        for block in self.full.into_iter().chain([self.tail]) {
            data.extend_from_slice(&block);
        }
        upload.resize(len, 0)?;
        Ok(data)
    }
}

async fn receive(
    incoming: &mut Incoming,
    declared: Option<usize>,
    limit: usize,
    upload: &mut Upload,
) -> Result<Received, Refused> {
    let mut data = Received::default();
    while let Some(frame) = tokio::time::timeout(super::HEADER_READ_TIMEOUT, incoming.frame())
        .await
        .map_err(|_| {
            Refused::Request(StatusCode::REQUEST_TIMEOUT, "insert upload stalled".into())
        })?
    {
        let Ok(chunk) = frame.map_err(bad)?.into_data() else {
            continue;
        };
        let needed = data
            .len()
            .checked_add(chunk.len())
            .ok_or_else(|| too_large(limit))?;
        if needed > declared.unwrap_or(limit) {
            return Err(too_large(limit));
        }
        if let Some(length) = declared {
            if data.tail.capacity() == 0 {
                data.tail.reserve_exact(length);
            }
            data.tail.extend_from_slice(&chunk);
            continue;
        }
        let mut rest = chunk.as_ref();
        while !rest.is_empty() {
            if data.tail.len() == Received::BLOCK {
                data.full.push(std::mem::take(&mut data.tail));
            }
            let offset = data.full.len() * Received::BLOCK;
            let end = (needed - offset).min(Received::BLOCK);
            if end > data.tail.capacity() {
                // Grow the first block with the request. A few bytes
                // should not need a whole block of credit.
                let size = if offset == 0 {
                    end.next_power_of_two()
                } else {
                    Received::BLOCK
                };
                let size = size.min(limit - offset);
                upload.resize(offset + size, 0)?;
                data.tail.reserve_exact(size - data.tail.len());
            }
            let (bytes, more) = rest.split_at(end - data.tail.len());
            data.tail.extend_from_slice(bytes);
            rest = more;
        }
    }
    Ok(data)
}

fn too_large(limit: usize) -> Refused {
    Refused::Request(
        StatusCode::PAYLOAD_TOO_LARGE,
        format!("the insert exceeds the server buffer limit of {limit} bytes"),
    )
}

fn is_not_found(status: &Status) -> bool {
    status.message().contains("[TABLE_OR_VIEW_NOT_FOUND]")
}

#[derive(Debug, Clone, Copy)]
struct BatchId {
    producer: Uuid,
    table_uuid: Uuid,
    sequence: u64,
}

#[derive(Debug)]
enum Operation {
    Append(Option<BatchId>),
    Status(Uuid),
}

// Query parameters are deliberate. Servers predating this protocol reject
// unknown parameters instead of accepting the rows without a retry fence.
fn parameters(query: Option<&str>, status: bool) -> Result<(Vec<String>, Operation), String> {
    let (mut table, mut producer, mut sequence, mut table_uuid) = (None, None, None, None);
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        match key.as_ref() {
            "table" if table.is_none() => table = Some(value.into_owned()),
            "producer" if producer.is_none() => {
                producer = Some(value.parse().map_err(|_| "invalid producer UUID")?)
            }
            "table_uuid" if table_uuid.is_none() => {
                table_uuid = Some(value.parse().map_err(|_| "invalid table UUID")?)
            }
            "sequence" if sequence.is_none() => {
                sequence = Some(value.parse().map_err(|_| "invalid producer sequence")?)
            }
            other => return Err(format!("unknown or repeated query parameter {other:?}")),
        }
    }
    let operation = match (status, producer, table_uuid, sequence) {
        (true, Some(p), None, None) => Operation::Status(p),
        (true, ..) => return Err("GET requires table and producer".into()),
        (false, None, None, None) => Operation::Append(None),
        (false, Some(producer), Some(table_uuid), Some(sequence)) => {
            Operation::Append(Some(BatchId {
                producer,
                table_uuid,
                sequence,
            }))
        }
        _ => return Err("supply producer, table_uuid and sequence together".into()),
    };
    let table = table.ok_or("the table parameter is missing: POST /v1/ingest?table=<name>")?;
    Ok((table_name(&table)?, operation))
}

/// The table that the `table` parameter names: its parts, separated by dots, each in backticks
/// if it has dots or backticks of its own, as in SQL.
fn table_name(table: &str) -> Result<Vec<String>, String> {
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
    /// The spans of `POST /v1/traces`.
    Otlp(otlp::Encoding),
}

/// Whether the body is compressed, or the refusal of another encoding.
fn gzip(headers: &HeaderMap) -> Result<bool, String> {
    let encoding = super::header(headers, &CONTENT_ENCODING).map(str::trim);
    match encoding.map(str::to_ascii_lowercase).as_deref() {
        None | Some("identity") => Ok(false),
        Some("gzip") => Ok(true),
        Some(encoding) => Err(format!(
            "the body is encoded as {encoding}: send it as gzip, or without a Content-Encoding"
        )),
    }
}

impl Body {
    /// The encoding that the headers name, or the refusal of a body the endpoint does not read.
    fn of(headers: &HeaderMap) -> Result<Self, String> {
        let gzip = gzip(headers)?;
        let content_type =
            super::header(headers, &CONTENT_TYPE).map(|value| value.trim().to_ascii_lowercase());
        let format = match content_type {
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

    #[cfg(test)]
    fn decode(
        self,
        schema: &SchemaRef,
        data: &[u8],
        limit: usize,
    ) -> Result<Vec<RecordBatch>, Refused> {
        self.decode_reserved(schema, data.to_vec(), limit, |_, _| Ok(()))
    }

    #[cfg(test)]
    fn decode_reserved(
        self,
        schema: &SchemaRef,
        data: Vec<u8>,
        limit: usize,
        mut reserve: impl FnMut(usize, usize) -> Result<(), Refused>,
    ) -> Result<Vec<RecordBatch>, Refused> {
        let data = self.inflate(data, limit, &mut reserve)?;
        match self.format {
            Format::ArrowStream => ipc::decode(data, limit, reserve),
            _ => json_rows(schema, data, limit, reserve),
        }
    }

    /// Each conversion owns its source until the destination is ready.
    /// Drop it before starting the next conversion.
    fn inflate(
        self,
        mut data: Vec<u8>,
        limit: usize,
        reserve: &mut impl FnMut(usize, usize) -> Result<(), Refused>,
    ) -> Result<Vec<u8>, Refused> {
        if self.gzip {
            // RFC 1952 ISIZE is the last member's size modulo 2^32. It
            // can trim a growth, never authorize one. Keep decoding and
            // checking the true length even after passing this hint.
            let hint = data
                .last_chunk::<4>()
                .map(|size| u32::from_le_bytes(*size) as usize);
            let mut out = Vec::new();
            let mut decoder = MultiGzDecoder::new(data.as_slice());
            let mut chunk = [0; 32 << 10];
            loop {
                let n = decoder
                    .read(&mut chunk)
                    .map_err(|e| bad(format!("gzip: {e}")))?;
                if n == 0 {
                    break;
                }
                let needed = out.len().checked_add(n).ok_or_else(|| too_large(limit))?;
                if needed > limit {
                    return Err(too_large(limit));
                }
                if needed > out.capacity() {
                    let ceiling = hint.filter(|&n| n >= needed).unwrap_or(limit).min(limit);
                    let next = out.capacity().saturating_mul(2).clamp(needed, ceiling);
                    reserve(next, data.capacity())?;
                    out.reserve_exact(next - out.len());
                }
                out.extend_from_slice(&chunk[..n]);
            }
            data = out;
            reserve(data.capacity(), 0)?;
        }
        Ok(data)
    }
}

fn json_rows(
    schema: &SchemaRef,
    data: Vec<u8>,
    limit: usize,
    mut reserve: impl FnMut(usize, usize) -> Result<(), Refused>,
) -> Result<Vec<RecordBatch>, Refused> {
    let mut memory = RecordBatchMemoryCounter::new();
    let mut batches = vec![];
    decode_ndjson(schema, &data, limit, |batch| {
        memory.count_batch_with_array_overhead(&batch);
        reserve(memory.memory_usage(), data.capacity())?;
        batches.push(batch);
        Ok(())
    })?;
    drop(data);
    reserve(memory.memory_usage(), 0)?;
    Ok(batches)
}

/// Decodes newline-delimited JSON objects into batches of `schema`. A key that names no column
/// is an error, and so is a value that does not fit its column's type. A column that an object
/// leaves out is null.
fn decode_ndjson(
    schema: &SchemaRef,
    data: &[u8],
    limit: usize,
    mut retain: impl FnMut(RecordBatch) -> Result<(), Refused>,
) -> Result<(), Refused> {
    let invalid = |error: ArrowError| bad(format!("JSON: {error}"));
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
    // Arrow sizes its JSON tape by rows * flattened fields, even for "{}".
    // Bound the work before the first accounting check. Keep full batches
    // through 32 fields and target at most a quarter of the budget in i64s.
    let fields = schema.flattened_fields().len().max(1);
    let values = (JSON_BATCH_ROWS * 32).min(limit / (4 * size_of::<i64>()));
    let rows = (values / fields).clamp(1, JSON_BATCH_ROWS);
    let mut decoder = ReaderBuilder::new(Arc::new(schema))
        .with_strict_mode(true)
        .with_batch_size(rows)
        .build_decoder()
        .map_err(invalid)?;
    let mut rest = data;
    while !rest.is_empty() {
        let read = decoder.decode(rest).map_err(invalid)?;
        rest = &rest[read..];
        if rest.is_empty() {
            break;
        }
        match decoder.flush().map_err(invalid)? {
            Some(batch) => retain(batch)?,
            None if read == 0 => return Err(bad("JSON: the decoder made no progress")),
            None => {}
        }
    }
    if let Some(batch) = decoder.flush().map_err(invalid)? {
        retain(batch)?;
    }
    Ok(())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use hyper::header::HeaderValue;

    use super::*;

    #[test]
    fn table_names_are_parts_with_quoting_as_in_sql() {
        let name = |query: &str| parameters(Some(query), false).map(|(name, _)| name);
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

    fn decode_ipc_stream(data: &[u8], limit: usize) -> Result<Vec<RecordBatch>, Refused> {
        Body {
            format: Format::ArrowStream,
            gzip: false,
        }
        .decode(&Arc::new(Schema::empty()), data, limit)
    }

    #[test]
    fn an_arrow_body_must_be_one_complete_stream() {
        use datafusion::arrow::ipc::writer::StreamWriter;
        let mut data = vec![];
        let mut writer = StreamWriter::try_new(&mut data, &Schema::empty()).unwrap();
        writer.finish().unwrap();
        drop(writer);
        assert!(decode_ipc_stream(&data, usize::MAX).is_ok());
        assert!(decode_ipc_stream(&data[..data.len() - 8], usize::MAX).is_ok());
        assert!(decode_ipc_stream(&data.repeat(2), usize::MAX).is_err());
        data.truncate(data.len() - 7);
        assert!(decode_ipc_stream(&data, usize::MAX).is_err());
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
            decode_ipc_stream(&stream, 32768).ok().unwrap(),
            [first, second]
        );
        assert!(matches!(
            decode_ipc_stream(&stream, 16384),
            Err(Refused::Request(StatusCode::PAYLOAD_TOO_LARGE, _))
        ));
    }

    #[test]
    fn wide_sparse_json_checks_memory_before_building_a_large_batch() {
        let fields = (0..256)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect::<Vec<_>>();
        let schema = Arc::new(Schema::new(fields));
        let limit = 2 << 20;
        let mut rows = 0;
        let result = decode_ndjson(&schema, &b"{}\n".repeat(JSON_BATCH_ROWS), limit, |batch| {
            rows += batch.num_rows();
            assert!(batch.get_array_memory_size() < limit);
            Err(too_large(limit))
        });
        assert!(matches!(
            result,
            Err(Refused::Request(StatusCode::PAYLOAD_TOO_LARGE, _))
        ));
        assert!(rows > 0 && rows < JSON_BATCH_ROWS);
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
        let batches = Body {
            format: Format::Ndjson,
            gzip: false,
        }
        .decode(&schema, data.as_bytes(), usize::MAX)
        .ok()
        .unwrap();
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

    #[test]
    fn gzip_can_share_the_budget_with_another_upload_past_a_growth_boundary() {
        use std::io::Write;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let length = (1 << 20) + 1;
        let mut text = br#"{"id":42}"#.to_vec();
        text.resize(length, b' ');
        let mut encoder = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        encoder.write_all(&text).unwrap();
        let gzip = encoder.finish().unwrap();
        let batches = Body {
            format: Format::Ndjson,
            gzip: true,
        }
        .decode_reserved(&schema, gzip, 3 << 20, |bytes, live| {
            assert!(bytes.max(live) <= length);
            Ok(())
        })
        .ok()
        .unwrap();
        assert_eq!(batches[0].num_rows(), 1);
    }

    #[test]
    fn ipc_reuses_plain_input_and_releases_replaced_buffers() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::ipc::CompressionType;
        use datafusion::arrow::ipc::writer::StreamWriter;
        use lakeserve_ingest::FittedRows;

        let ids = Arc::new(Int64Array::from(vec![42; 4096]));
        let batch = RecordBatch::try_from_iter([("id", ids as _)]).unwrap();
        let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
        for _ in 0..4 {
            writer.write(&batch).unwrap();
        }
        let plain = writer.into_inner().unwrap();
        for (compressed, bytes) in [
            (false, plain),
            (true, ipc_stream(&batch, 4, CompressionType::ZSTD)),
            (true, ipc_stream(&batch, 4, CompressionType::LZ4_FRAME)),
        ] {
            for end in [bytes.len(), bytes.len() - 8] {
                let mut peak = 0;
                let mut held = 0;
                let result = ipc::decode(bytes[..end].to_vec(), 1 << 20, |bytes, live| {
                    held = bytes + live;
                    peak = peak.max(held);
                    Ok(())
                })
                .ok()
                .unwrap();
                assert_eq!(result, vec![batch.clone(); 4]);
                assert_eq!(held, FittedRows::new(result).bytes());
                if compressed {
                    assert!(peak >= end + 4 * 4096 * size_of::<i64>());
                } else {
                    // One allocation across the four messages, plus array headers.
                    assert!((end..end + 1024).contains(&peak), "{peak} vs {end}");
                }
            }
        }
    }
}
