//! `POST /v1/traces`: appends the spans of an OTLP/HTTP request, as OpenTelemetry's SDKs and
//! Collector send them, to a table. The request takes the path of `/v1/ingest`, with a body in
//! protobuf or JSON and answers in OTLP's terms. The table's source chooses the rows (see
//! [`LakeSource::otlp_spans`]).
//!
//! Exporters drop what they sent on most errors and send it again on 503. A table may then have
//! spans twice, as OTLP does not identify requests.

use std::sync::Arc;

use datafusion::arrow::array::{RecordBatch, new_null_array};
use datafusion::arrow::datatypes::Schema;
use datafusion::arrow::error::ArrowError;
use datafusion::common::utils::memory::RecordBatchMemoryCounter;
use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::header::{CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use hyper::{Request, Response, StatusCode};
use lakeserve_common::storage_credentials::redact_storage_options;
use lakeserve_source::lakesource::LakeSource;
use lakeserve_source::otlp::SPAN_COLUMNS;
use lakeserve_source::otlp::proto::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use lakeserve_source::otlp::proto::common::v1::{AnyValue, InstrumentationScope, KeyValue};
use lakeserve_source::otlp::proto::resource::v1::Resource;
use lakeserve_source::otlp::proto::trace::v1::span::{Event, Link};
use lakeserve_source::otlp::proto::trace::v1::{
    ResourceSpans, ScopeSpans, Span, Status as SpanStatus,
};
use prost::Message as _;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use serde_json::{Value, json};
use tonic::{Code, Status};
use tonic_types::StatusExt;
use uuid::Uuid;

use super::{Body, Format, Operation, Refused, bad, execute, gzip, is_not_found, table_name};
use crate::insert::Upload;
use crate::server::SparkConnectServer;

/// The table for requests that name none, which the first of them creates.
const TABLE: &str = "otel_traces";
const PROTOBUF: &str = "application/x-protobuf";
const JSON: &str = "application/json";
/// Attributes nest as deep as a client likes, and decoding them recurses. An attribute's value
/// takes up to three messages per level. JSON has a limit of its own.
const MAX_DEPTH: usize = 192;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Encoding {
    Protobuf,
    Json,
}

pub(super) async fn traces(
    server: &SparkConnectServer,
    request: &mut Request<Incoming>,
) -> Response<Full<Bytes>> {
    let content_type = super::super::header(request.headers(), &CONTENT_TYPE).unwrap_or_default();
    let essence = content_type.split(';').next().unwrap_or_default().trim();
    let encoding = if essence.eq_ignore_ascii_case(PROTOBUF) {
        Encoding::Protobuf
    } else if essence.eq_ignore_ascii_case(JSON) {
        Encoding::Json
    } else {
        let message = format!("the body is {essence:?}: send {PROTOBUF} or {JSON}");
        return super::error(StatusCode::UNSUPPORTED_MEDIA_TYPE, None, &message);
    };
    match append(server, encoding, request).await {
        Ok(rejected) => encoding.accepted(rejected),
        Err(refused) => encoding.refused(refused),
    }
}

/// Returns how many spans were left out.
async fn append(
    server: &SparkConnectServer,
    encoding: Encoding,
    request: &mut Request<Incoming>,
) -> Result<u64, Refused> {
    let body = Body {
        format: Format::Otlp(encoding),
        gzip: gzip(request.headers())
            .map_err(|message| Refused::Request(StatusCode::UNSUPPORTED_MEDIA_TYPE, message))?,
    };
    let named = table(request.uri().query()).map_err(bad)?;
    let table = named.clone().unwrap_or_else(|| vec![TABLE.into()]);
    let mut result = execute(server, &table, Operation::Append(None), body, request).await;
    // It resolves the table before it reads the body.
    if named.is_none() && matches!(&result, Err(Refused::Status(e)) if is_not_found(e)) {
        let created = create(server).await;
        result = execute(server, &table, Operation::Append(None), body, request).await;
        // Another request may have created it first.
        if matches!(&result, Err(Refused::Status(e)) if is_not_found(e)) {
            created?;
        }
    }
    Ok(result?["rejected"].as_u64().unwrap_or_default())
}

async fn create(server: &SparkConnectServer) -> Result<(), Refused> {
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {TABLE} ({SPAN_COLUMNS}) USING iceberg \
         PARTITIONED BY (days(`Timestamp`))"
    );
    let session = Uuid::new_v4().to_string();
    let created = super::super::run_sql(server, &session, sql, None).await;
    created.map(|_| ()).map_err(Refused::Status)
}

fn table(query: Option<&str>) -> Result<Option<Vec<String>>, String> {
    let mut table = None;
    for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        if key != "table" || table.is_some() {
            return Err(format!("unknown or repeated query parameter {key:?}"));
        }
        table = Some(table_name(&value)?);
    }
    Ok(table)
}

/// The rows of a request, and how many spans were left out because their IDs are not valid.
pub(super) fn rows(
    encoding: Encoding,
    data: Vec<u8>,
    source: &Arc<dyn LakeSource>,
    table: &Schema,
    upload: &mut Upload,
) -> Result<(Vec<RecordBatch>, u64), Refused> {
    let size = encoding.decoded_size(&data)?;
    upload.resize(size, data.capacity())?;
    let mut request = encoding.decode(&data)?;
    drop(data);
    let mut rejected = 0;
    let valid = |id: &[u8], len| id.len() == len && id.iter().any(|&byte| byte != 0);
    for resource in &mut request.resource_spans {
        for scope in &mut resource.scope_spans {
            let sent = scope.spans.len();
            scope
                .spans
                .retain(|span| valid(&span.trace_id, 16) && valid(&span.span_id, 8));
            rejected += (sent - scope.spans.len()) as u64;
        }
    }
    let mut memory = RecordBatchMemoryCounter::new();
    let mut batches = vec![];
    source.otlp_spans(&request, table, &mut |batch| {
        let batch = with_all_columns(batch, table)?;
        memory.count_batch_with_array_overhead(&batch);
        upload.resize(memory.memory_usage(), size)?;
        batches.push(batch);
        Ok(())
    })?;
    drop(request);
    upload.resize(memory.memory_usage(), 0)?;
    Ok((batches, rejected))
}

/// An append needs a value for each column of the table. Those that the source leaves out are
/// null.
fn with_all_columns(batch: RecordBatch, table: &Schema) -> Result<RecordBatch, ArrowError> {
    let (schema, mut columns, rows) = batch.into_parts();
    let mut fields = schema.fields().to_vec();
    for field in table.fields() {
        let mut names = schema.fields().iter().map(|field| field.name());
        if !names.any(|name| name.eq_ignore_ascii_case(field.name())) {
            columns.push(new_null_array(field.data_type(), rows));
            fields.push(Arc::clone(field));
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
}

impl Encoding {
    fn decode(self, data: &[u8]) -> Result<ExportTraceServiceRequest, Refused> {
        match self {
            Self::Protobuf => ExportTraceServiceRequest::decode(data).map_err(bad),
            Self::Json => {
                let mut request = serde_json::from_slice(data).map_err(bad)?;
                complete(&mut request);
                if request == json!({}) {
                    return Ok(ExportTraceServiceRequest::default());
                }
                serde_json::from_value(request).map_err(bad)
            }
        }
    }

    /// About how much memory the decoded request takes, which can be a hundred times its body.
    fn decoded_size(self, data: &[u8]) -> Result<usize, Refused> {
        match self {
            Self::Protobuf => protobuf_size(data, Message::Request, 0).map_err(bad),
            Self::Json => Ok(json_size(data)),
        }
    }

    fn accepted(self, rejected: u64) -> Response<Full<Bytes>> {
        let message = "spans without a valid trace or span ID were left out";
        match self {
            Self::Protobuf => {
                let partial_success = (rejected > 0).then(|| ExportTracePartialSuccess {
                    rejected_spans: i64::try_from(rejected).unwrap_or(i64::MAX),
                    error_message: message.into(),
                });
                let response = ExportTraceServiceResponse { partial_success };
                super::super::response(StatusCode::OK, PROTOBUF, response.encode_to_vec())
            }
            Self::Json if rejected == 0 => super::json_response(StatusCode::OK, json!({})),
            Self::Json => super::json_response(
                StatusCode::OK,
                json!({"partialSuccess": {
                    "rejectedSpans": rejected.to_string(), "errorMessage": message,
                }}),
            ),
        }
    }

    /// The answer to a failed request: 503 if the same request can succeed later.
    fn refused(self, refused: Refused) -> Response<Full<Bytes>> {
        let (code, message, delay) = match &refused {
            Refused::Request(StatusCode::REQUEST_TIMEOUT, message) => {
                (StatusCode::SERVICE_UNAVAILABLE, message.as_str(), None)
            }
            Refused::Request(code, message) => (*code, message.as_str(), None),
            Refused::Status(status) if is_not_found(status) => {
                (StatusCode::NOT_FOUND, status.message(), None)
            }
            Refused::Status(status) if is_permanent(status) => {
                (StatusCode::BAD_REQUEST, status.message(), None)
            }
            Refused::Status(status) => {
                let retry = status.get_details_retry_info();
                let delay = retry.and_then(|info| info.retry_delay);
                (StatusCode::SERVICE_UNAVAILABLE, status.message(), delay)
            }
        };
        let message = redact_storage_options(message).into_owned();
        let status = match code {
            StatusCode::SERVICE_UNAVAILABLE => Code::Unavailable,
            StatusCode::NOT_FOUND => Code::NotFound,
            _ => Code::InvalidArgument,
        };
        let mut response = match self {
            Self::Protobuf => {
                let status = tonic_types::Status {
                    code: status.into(),
                    message,
                    details: vec![],
                };
                super::super::response(code, PROTOBUF, status.encode_to_vec())
            }
            Self::Json => {
                super::json_response(code, json!({"code": i32::from(status), "message": message}))
            }
        };
        if let Some(delay) = delay {
            let seconds = delay.as_secs() + u64::from(delay.subsec_nanos() > 0);
            let headers = response.headers_mut();
            headers.insert(RETRY_AFTER, HeaderValue::from(seconds.max(1)));
        }
        response
    }
}

/// Whether a request fails again unless it or the table changes.
fn is_permanent(status: &Status) -> bool {
    let info = status.get_details_error_info();
    info.is_some_and(|info| {
        let class = info.reason.rsplit('.').next().unwrap_or_default();
        [
            "AnalysisException",
            "ParseException",
            "IllegalArgumentException",
            "UnsupportedOperationException",
        ]
        .contains(&class)
    })
}

/// Fills in what SDKs leave out of JSON when it is empty but the message types require.
fn complete(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(complete),
        Value::Object(fields) => {
            fields.retain(|_, value| !value.is_null());
            if fields.get("value") == Some(&json!({})) {
                fields.remove("value");
            }
            for (key, value) in fields.iter_mut() {
                match (key.as_str(), &mut *value) {
                    ("arrayValue" | "kvlistValue", Value::Object(list)) => {
                        list.entry("values").or_insert_with(|| json!([]));
                    }
                    ("values", Value::Array(values)) => {
                        // An empty value in a list has no other form in these types.
                        for value in values.iter_mut().filter(|value| **value == json!({})) {
                            *value = json!({"stringValue": ""});
                        }
                    }
                    _ => {}
                }
                complete(value);
            }
        }
        _ => {}
    }
}

/// Every value of a document follows one of these characters. It is decoded twice: to complete
/// it, and to the messages, the largest of which is a span.
fn json_size(data: &[u8]) -> usize {
    let (mut values, mut quoted, mut escaped) = (0, false, false);
    for byte in data {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            b'{' | b'[' | b',' if !quoted => values += 1,
            _ => {}
        }
    }
    data.len() + values * size_of::<Span>()
}

/// The messages that a request nests.
#[derive(Clone, Copy)]
enum Message {
    Request,
    ResourceSpans,
    Resource,
    ScopeSpans,
    Scope,
    Span,
    Event,
    Link,
    Status,
    KeyValue,
    AnyValue,
    Array,
    KeyValues,
}

impl Message {
    fn child(self, tag: u32) -> Option<Self> {
        Some(match (self, tag) {
            (Self::Request, 1) => Self::ResourceSpans,
            (Self::ResourceSpans, 1) => Self::Resource,
            (Self::ResourceSpans, 2) => Self::ScopeSpans,
            (Self::ScopeSpans, 1) => Self::Scope,
            (Self::ScopeSpans, 2) => Self::Span,
            (Self::Resource, 1) | (Self::Scope | Self::Event, 3) => Self::KeyValue,
            (Self::Span, 9) | (Self::Link, 4) | (Self::KeyValues, 1) => Self::KeyValue,
            (Self::Span, 11) => Self::Event,
            (Self::Span, 13) => Self::Link,
            (Self::Span, 15) => Self::Status,
            (Self::KeyValue, 2) | (Self::Array, 1) => Self::AnyValue,
            (Self::AnyValue, 5) => Self::Array,
            (Self::AnyValue, 6) => Self::KeyValues,
            _ => return None,
        })
    }

    /// The size of the message in memory without what it points to.
    fn size(self) -> usize {
        match self {
            Self::ResourceSpans => size_of::<ResourceSpans>(),
            Self::Resource => size_of::<Resource>(),
            Self::ScopeSpans => size_of::<ScopeSpans>(),
            Self::Scope => size_of::<InstrumentationScope>(),
            Self::Span => size_of::<Span>(),
            Self::Event => size_of::<Event>(),
            Self::Link => size_of::<Link>(),
            Self::Status => size_of::<SpanStatus>(),
            Self::KeyValue => size_of::<KeyValue>(),
            Self::AnyValue => size_of::<AnyValue>(),
            Self::Request | Self::Array | Self::KeyValues => 0,
        }
    }
}

/// Walks the wire format without decoding it. This fails for whatever could make the decoder
/// recurse too deep.
fn protobuf_size(mut data: &[u8], message: Message, depth: usize) -> Result<usize, String> {
    if depth > MAX_DEPTH {
        return Err("the attributes are nested too deep".into());
    }
    let mut size = 0;
    while !data.is_empty() {
        let (tag, wire) = decode_key(&mut data).map_err(|e| e.to_string())?;
        match wire {
            WireType::LengthDelimited => {
                let len = decode_varint(&mut data).map_err(|e| e.to_string())?;
                let field = usize::try_from(len)
                    .ok()
                    .and_then(|len| data.split_at_checked(len));
                let (field, rest) = field.ok_or("the message is cut short")?;
                data = rest;
                size += match message.child(tag) {
                    // A growing list has room for up to twice its items.
                    Some(child) => 2 * child.size() + protobuf_size(field, child, depth + 1)?,
                    None => field.len(),
                };
            }
            WireType::StartGroup | WireType::EndGroup => return Err("OTLP has no groups".into()),
            _ => {
                let skipped = skip_field(wire, tag, &mut data, DecodeContext::default());
                skipped.map_err(|e| e.to_string())?;
            }
        }
    }
    Ok(size)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_source::otlp::proto::common::v1::any_value::Value as Any;
    use lakeserve_source::otlp::proto::common::v1::{ArrayValue, KeyValueList};

    use super::*;

    fn any(value: Any) -> Option<AnyValue> {
        Some(AnyValue { value: Some(value) })
    }

    fn request(attributes: Vec<KeyValue>) -> ExportTraceServiceRequest {
        let span = Span {
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            name: "chat".into(),
            start_time_unix_nano: 1_700_000_000_000_000_001,
            attributes,
            ..Default::default()
        };
        let scope_spans = vec![ScopeSpans {
            spans: vec![span],
            ..Default::default()
        }];
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans,
                ..Default::default()
            }],
        }
    }

    #[test]
    fn json_with_what_sdks_leave_out_decodes_as_protobuf_does() {
        let attribute = |key: &str, value| KeyValue {
            key: key.into(),
            value,
            ..Default::default()
        };
        let empty = AnyValue {
            value: any(Any::StringValue(String::new())).unwrap().value,
        };
        let expected = request(vec![
            attribute("none", None),
            attribute("int", any(Any::IntValue(-7))),
            attribute("list", any(Any::ArrayValue(ArrayValue { values: vec![] }))),
            attribute(
                "map",
                any(Any::KvlistValue(KeyValueList { values: vec![] })),
            ),
            attribute(
                "mixed",
                any(Any::ArrayValue(ArrayValue {
                    values: vec![empty],
                })),
            ),
        ]);
        let json = br#"{"resourceSpans": [{"resource": null, "scopeSpans": [{"spans": [{
            "traceId": "01010101010101010101010101010101", "spanId": "0202020202020202",
            "parentSpanId": null, "name": "chat", "startTimeUnixNano": "1700000000000000001",
            "newer": {"field": 1}, "attributes": [
                {"key": "none", "value": {}}, {"key": "int", "value": {"intValue": "-7"}},
                {"key": "list", "value": {"arrayValue": {}}},
                {"key": "map", "value": {"kvlistValue": {}}},
                {"key": "mixed", "value": {"arrayValue": {"values": [{}]}}}
            ]}]}]}]}"#;
        assert_eq!(Encoding::Json.decode(json).ok().unwrap(), expected);
        let protobuf = expected.encode_to_vec();
        assert_eq!(Encoding::Protobuf.decode(&protobuf).ok().unwrap(), expected);
        assert!(
            Encoding::Json
                .decode(b"{}")
                .ok()
                .unwrap()
                .resource_spans
                .is_empty()
        );
    }

    #[test]
    fn a_body_that_would_overflow_the_stack_is_refused_before_decoding() {
        let nested = |depth| {
            let mut value = any(Any::BoolValue(true));
            for _ in 0..depth {
                let values = vec![value.unwrap()];
                value = any(Any::ArrayValue(ArrayValue { values }));
            }
            let attribute = KeyValue {
                value,
                ..Default::default()
            };
            request(vec![attribute]).encode_to_vec()
        };
        assert!(Encoding::Protobuf.decoded_size(&nested(50)).is_ok());
        assert!(Encoding::Protobuf.decoded_size(&nested(200)).is_err());
        // Unknown groups nest too. This is field 9, a group, without an end.
        assert!(Encoding::Protobuf.decoded_size(&[0x4b; 1000]).is_err());
        let json = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
        assert!(Encoding::Json.decode(json.as_bytes()).is_err());
    }

    #[test]
    fn the_size_of_many_empty_spans_is_known_before_decoding() {
        let mut request = request(vec![]);
        request.resource_spans[0].scope_spans[0].spans = vec![Span::default(); 100_000];
        let data = request.encode_to_vec();
        let least = 100_000 * size_of::<Span>();
        assert!(data.len() < least / 50);
        assert!(Encoding::Protobuf.decoded_size(&data).ok().unwrap() >= least);
        let json = format!(
            r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{}{{}}]}}]}}]}}"#,
            "{},".repeat(99_999)
        );
        assert!(Encoding::Json.decoded_size(json.as_bytes()).ok().unwrap() >= least);
        // Text that looks like JSON is only text.
        let quoted = br#"{"a": "{[,{[,{[,\"{[,"}"#;
        assert_eq!(json_size(quoted), quoted.len() + size_of::<Span>());
    }
}
