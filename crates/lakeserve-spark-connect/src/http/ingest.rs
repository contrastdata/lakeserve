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

use std::io::{self, Read};
use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::arrow::error::ArrowError;
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::arrow::json::ReaderBuilder;
use flate2::read::MultiGzDecoder;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap};
use hyper::{Request, Response, StatusCode};
use lakeserve_common::spec;
use lakeserve_common_datafusion::extension::SessionExtensionAccessor;
use lakeserve_plan::resolve_logical_plan;
use lakeserve_plan::resolver::PlanResolver;
use serde_json::json;
use tonic::Status;

use super::{error, failed, json_response};
use crate::error::{SparkError, SparkResult};
use crate::insert::{AsyncInserts, buffered_rows, run_as_work, table_work};
use crate::server::SparkConnectServer;
use crate::session::SparkSession;
use crate::spark::connect::{Relation, Sql, relation};

const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";
const NDJSON: [&str; 3] = [
    "application/x-ndjson",
    "application/jsonl",
    "application/json",
];
const JSON_BATCH_ROWS: usize = 8192;

pub(super) async fn ingest(
    server: &SparkConnectServer,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let table = match table_name(request.uri().query()) {
        Ok(table) => table,
        Err(message) => return error(StatusCode::BAD_REQUEST, None, &message),
    };
    let body = match Body::of(request.headers()) {
        Ok(body) => body,
        Err(message) => return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, None, &message),
    };
    match append(server, &table, body, request.into_body()).await {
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
    incoming: Incoming,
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
    let data = match Limited::new(incoming, limit).collect().await {
        Ok(data) => data.to_bytes(),
        Err(e) if e.is::<LengthLimitError>() => return Err(too_large(limit)),
        Err(e) => return Err(bad(e)),
    };
    let config = ctx.extension::<SparkSession>()?.plan_config()?;
    let schema = table_schema(&ctx, Arc::clone(&config), table).await?;
    let empty = PlanResolver::new(&ctx, Arc::clone(&config))
        .resolve_append(table, Arc::clone(&schema), vec![])
        .await
        .map_err(SparkError::from)?;
    let Some(work) = table_work(&ctx, &empty).await? else {
        return Err(bad(format!(
            "{} is not an Iceberg table of a catalog, which ingest appends to",
            table.join(".")
        )));
    };
    let size = (!body.gzip && body.format == Format::Ndjson).then_some(data.len());
    let decoded = run_as_work(&work, size, move || body.decode(&schema, &data, limit)).await?;
    let batches = decoded?;
    let Some(schema) = batches.first().map(RecordBatch::schema) else {
        return Ok((0, None));
    };
    let plan = PlanResolver::new(&ctx, config)
        .resolve_append(table, schema, batches)
        .await
        .map_err(SparkError::from)?;
    match buffered_rows(&ctx, &plan, Arc::downgrade(&execution)).await? {
        Some((rows, committed)) => Ok((rows, committed.map(|c| c.snapshot_id))),
        None => Err(bad(format!(
            "{} is not an Iceberg table of a catalog, which ingest appends to",
            table.join(".")
        ))),
    }
}

fn too_large(limit: usize) -> Refused {
    Refused::Request(
        StatusCode::PAYLOAD_TOO_LARGE,
        format!("the body is larger than the server buffers for inserts: {limit} bytes"),
    )
}

/// The columns of `table`, by the names a query of it answers, each nullable: a row that leaves
/// one out has it null, and the insert fails it if the table requires it.
async fn table_schema(
    ctx: &datafusion::prelude::SessionContext,
    config: Arc<lakeserve_plan::config::PlanConfig>,
    table: &[String],
) -> SparkResult<SchemaRef> {
    let quoted = table
        .iter()
        .map(|part| format!("`{}`", part.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".");
    let relation = Relation {
        common: None,
        rel_type: Some(relation::RelType::Sql(Sql {
            query: format!("SELECT * FROM {quoted}"),
            ..Default::default()
        })),
    };
    let plan: spec::Plan = relation.try_into()?;
    let named = resolve_logical_plan(ctx, config, plan).await?;
    let fields = named.plan.schema().fields();
    let names = named.fields.unwrap_or_default();
    Ok(Arc::new(Schema::new(
        fields
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let name = names
                    .get(i)
                    .cloned()
                    .unwrap_or_else(|| field.name().clone());
                Field::new(name, field.data_type().clone(), true)
            })
            .collect::<Vec<_>>(),
    )))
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
            Format::Ndjson => decode_ndjson(schema, data),
            Format::ArrowStream => decode_ipc_stream(data),
        }
        .map_err(bad)
    }
}

/// Decodes an Arrow IPC stream.
fn decode_ipc_stream(data: &[u8]) -> Result<Vec<RecordBatch>, String> {
    struct Input<'a>(&'a [u8]);
    impl Read for Input<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.0.read(buf)
        }
        fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<()> {
            if !self.0.is_empty() && self.0.len() < buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "truncated Arrow stream",
                ));
            }
            self.0.read_exact(buf)
        }
    }
    let invalid = |error: ArrowError| format!("Arrow IPC stream: {error}");
    let mut reader = StreamReader::try_new(Input(data), None).map_err(invalid)?;
    let batches = reader
        .by_ref()
        .collect::<Result<Vec<_>, _>>()
        .map_err(invalid)?;
    if !reader.get_ref().0.is_empty() {
        return Err("Arrow IPC stream: bytes after the end of the stream".into());
    }
    Ok(batches)
}

/// Decodes newline-delimited JSON objects into batches of `schema`. A key that names no column
/// is an error, and so is a value that does not fit its column's type. A column that an object
/// leaves out is null.
fn decode_ndjson(schema: &SchemaRef, data: &[u8]) -> Result<Vec<RecordBatch>, String> {
    let invalid = |error: ArrowError| format!("JSON: {error}");
    let mut decoder = ReaderBuilder::new(Arc::clone(schema))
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
    use datafusion::arrow::datatypes::DataType;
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
        assert!(decode_ipc_stream(&data).is_ok());
        assert!(decode_ipc_stream(&data.repeat(2)).is_err());
        data.truncate(data.len() - 7);
        assert!(decode_ipc_stream(&data).is_err());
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
