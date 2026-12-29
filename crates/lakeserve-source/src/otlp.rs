//! OpenTelemetry spans as rows of a table. `POST /v1/traces` decodes a request and lets the
//! table's source turn it into rows (see [`LakeSource::otlp_spans`]). By default they have the
//! columns that OpenTelemetry's ClickHouse exporter writes, which many dashboards and queries
//! already know.
//!
//! [`LakeSource::otlp_spans`]: crate::lakesource::LakeSource::otlp_spans

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use datafusion::arrow::array::{
    Array, ArrayRef, Int64Array, ListArray, MapBuilder, RecordBatch, StringArray, StringBuilder,
    StructArray, TimestampNanosecondArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{Field, Schema};
use datafusion_common::{Result, plan_err};
/// The messages of OTLP.
pub use opentelemetry_proto::tonic as proto;
use prost::Message;
use proto::collector::trace::v1::ExportTraceServiceRequest;
use proto::common::v1::any_value::Value;
use proto::common::v1::{AnyValue, KeyValue};
use proto::trace::v1::Span;
use proto::trace::v1::span::SpanKind;
use proto::trace::v1::status::StatusCode;
use serde_json::Value as Json;

/// The columns that [`spans`] fills, as SQL declares them.
pub const SPAN_COLUMNS: &str = "
    `Timestamp` TIMESTAMP,
    `TraceId` STRING,
    `SpanId` STRING,
    `ParentSpanId` STRING,
    `TraceState` STRING,
    `SpanName` STRING,
    `SpanKind` STRING,
    `ServiceName` STRING,
    `ResourceAttributes` MAP<STRING, STRING>,
    `ScopeName` STRING,
    `ScopeVersion` STRING,
    `ScopeAttributes` MAP<STRING, STRING>,
    `SpanAttributes` MAP<STRING, STRING>,
    `Duration` BIGINT,
    `StatusCode` STRING,
    `StatusMessage` STRING,
    `Events` ARRAY<STRUCT<
        `Timestamp`: TIMESTAMP, `Name`: STRING, `Attributes`: MAP<STRING, STRING>>>,
    `Links` ARRAY<STRUCT<
        `TraceId`: STRING, `SpanId`: STRING, `TraceState`: STRING,
        `Attributes`: MAP<STRING, STRING>>>";

/// Every row repeats its resource, so a request can be much smaller than its rows. Batches of
/// about this size let the caller stop one that needs too much memory.
const BATCH_BYTES: usize = 4 << 20;
const BATCH_ROWS: usize = 8192;

#[derive(Default)]
struct Attributes(BTreeMap<String, String>);

impl AsRef<Attributes> for Attributes {
    fn as_ref(&self) -> &Attributes {
        self
    }
}

struct Row<'a> {
    service: Arc<str>,
    resource: Arc<Attributes>,
    scope: Arc<Attributes>,
    scope_name: &'a str,
    scope_version: &'a str,
    span: &'a Span,
}

/// Passes one row per span to `emit`, in batches with those of the [`SPAN_COLUMNS`] that
/// `table` has.
pub fn spans(
    request: &ExportTraceServiceRequest,
    table: &Schema,
    emit: &mut dyn FnMut(RecordBatch) -> Result<()>,
) -> Result<()> {
    let has = |name: &str| {
        let mut fields = table.fields().iter();
        fields.any(|field| field.name().eq_ignore_ascii_case(name))
    };
    if !has("TraceId") || !has("SpanId") {
        return plan_err!("a table of spans needs the columns TraceId and SpanId");
    }
    let mut rows = vec![];
    let mut bytes = 0;
    for resource_spans in &request.resource_spans {
        let resource = resource_spans.resource.as_ref();
        let resource = Arc::new(attributes(resource.map_or(&[], |r| &r.attributes)));
        let service = resource.0.get("service.name").map_or("", String::as_str);
        let service = Arc::from(service);
        for scope_spans in &resource_spans.scope_spans {
            let scope = scope_spans.scope.as_ref();
            let attributes = Arc::new(attributes(scope.map_or(&[], |s| &s.attributes)));
            let shared = size(&resource) + size(&attributes);
            for span in &scope_spans.spans {
                rows.push(Row {
                    service: Arc::clone(&service),
                    resource: Arc::clone(&resource),
                    scope: Arc::clone(&attributes),
                    scope_name: scope.map_or("", |s| &s.name),
                    scope_version: scope.map_or("", |s| &s.version),
                    span,
                });
                bytes += shared + span.encoded_len();
                if bytes >= BATCH_BYTES || rows.len() == BATCH_ROWS {
                    emit(batch(&rows, table)?)?;
                    rows.clear();
                    bytes = 0;
                }
            }
        }
    }
    if !rows.is_empty() {
        emit(batch(&rows, table)?)?;
    }
    Ok(())
}

fn size(attributes: &Attributes) -> usize {
    attributes.0.iter().map(|(k, v)| k.len() + v.len()).sum()
}

fn batch(rows: &[Row], table: &Schema) -> Result<RecordBatch> {
    let mut columns = vec![];
    for field in table.fields() {
        if let Some(column) = column(&field.name().to_ascii_lowercase(), rows)? {
            columns.push((field.name(), column));
        }
    }
    Ok(RecordBatch::try_from_iter(columns)?)
}

/// The values of a column, or `None` if spans have no such column.
fn column(name: &str, rows: &[Row]) -> Result<Option<ArrayRef>> {
    let span = |value: fn(&Span) -> String| strings(rows.iter().map(|row| value(row.span)));
    Ok(Some(match name {
        "timestamp" => times(rows.iter().map(|row| row.span.start_time_unix_nano)),
        "traceid" => span(|s| hex(&s.trace_id)),
        "spanid" => span(|s| hex(&s.span_id)),
        "parentspanid" => span(|s| hex(&s.parent_span_id)),
        "tracestate" => span(|s| s.trace_state.clone()),
        "spanname" => span(|s| s.name.clone()),
        "spankind" => span(|s| kind(s.kind()).into()),
        "servicename" => strings(rows.iter().map(|row| &row.service)),
        "resourceattributes" => maps(rows.iter().map(|row| Arc::clone(&row.resource)))?,
        "scopename" => strings(rows.iter().map(|row| row.scope_name)),
        "scopeversion" => strings(rows.iter().map(|row| row.scope_version)),
        "scopeattributes" => maps(rows.iter().map(|row| Arc::clone(&row.scope)))?,
        "spanattributes" => maps(rows.iter().map(|row| attributes(&row.span.attributes)))?,
        "duration" => Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| {
            // A span without an end has none.
            let (start, end) = (row.span.start_time_unix_nano, row.span.end_time_unix_nano);
            nanos(end.saturating_sub(start))
        }))),
        "statuscode" => span(|s| status(s.status.as_ref().map(|s| s.code())).into()),
        "statusmessage" => span(|s| {
            s.status
                .as_ref()
                .map_or_else(String::new, |s| s.message.clone())
        }),
        "events" => list(
            rows,
            |span| &span.events,
            |events| {
                Ok(vec![
                    ("Timestamp", times(events.iter().map(|e| e.time_unix_nano))),
                    ("Name", strings(events.iter().map(|e| &e.name))),
                    (
                        "Attributes",
                        maps(events.iter().map(|e| attributes(&e.attributes)))?,
                    ),
                ])
            },
        )?,
        "links" => list(
            rows,
            |span| &span.links,
            |links| {
                Ok(vec![
                    ("TraceId", strings(links.iter().map(|l| hex(&l.trace_id)))),
                    ("SpanId", strings(links.iter().map(|l| hex(&l.span_id)))),
                    ("TraceState", strings(links.iter().map(|l| &l.trace_state))),
                    (
                        "Attributes",
                        maps(links.iter().map(|l| attributes(&l.attributes)))?,
                    ),
                ])
            },
        )?,
        _ => return Ok(None),
    }))
}

fn kind(kind: SpanKind) -> &'static str {
    match kind {
        SpanKind::Unspecified => "Unspecified",
        SpanKind::Internal => "Internal",
        SpanKind::Server => "Server",
        SpanKind::Client => "Client",
        SpanKind::Producer => "Producer",
        SpanKind::Consumer => "Consumer",
    }
}

fn status(code: Option<StatusCode>) -> &'static str {
    match code.unwrap_or_default() {
        StatusCode::Unset => "Unset",
        StatusCode::Ok => "Ok",
        StatusCode::Error => "Error",
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn nanos(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn times(values: impl Iterator<Item = u64>) -> ArrayRef {
    let times = TimestampNanosecondArray::from_iter_values(values.map(nanos));
    Arc::new(times.with_timezone("UTC"))
}

fn strings(values: impl Iterator<Item = impl AsRef<str>>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(values))
}

fn maps(values: impl Iterator<Item = impl AsRef<Attributes>>) -> Result<ArrayRef> {
    let mut maps = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for attributes in values {
        for (key, value) in &attributes.as_ref().0 {
            maps.keys().append_value(key);
            maps.values().append_value(value);
        }
        maps.append(true)?;
    }
    Ok(Arc::new(maps.finish()))
}

type Columns = Vec<(&'static str, ArrayRef)>;

/// A list per row of what `items` finds in its span, as structs with `columns`.
fn list<'a, T>(
    rows: &[Row<'a>],
    items: fn(&'a Span) -> &'a Vec<T>,
    columns: fn(&[&'a T]) -> Result<Columns>,
) -> Result<ArrayRef> {
    let lengths = OffsetBuffer::from_lengths(rows.iter().map(|row| items(row.span).len()));
    let all: Vec<_> = rows.iter().flat_map(|row| items(row.span)).collect();
    let structs = StructArray::try_from(columns(&all)?)?;
    let item = Field::new_list_field(structs.data_type().clone(), true);
    Ok(Arc::new(ListArray::try_new(
        Arc::new(item),
        lengths,
        Arc::new(structs),
        None,
    )?))
}

/// Attributes with their values as text. The last value of a repeated key wins.
fn attributes(attributes: &[KeyValue]) -> Attributes {
    let text = |value: &AnyValue| match value.value.as_ref() {
        Some(Value::StringValue(text)) => text.clone(),
        value => match json(value) {
            Json::Null => String::new(),
            Json::String(text) => text,
            value => value.to_string(),
        },
    };
    let pairs = attributes.iter().map(|pair| {
        let value = pair.value.as_ref().map_or_else(String::new, text);
        (pair.key.clone(), value)
    });
    Attributes(pairs.collect())
}

fn json(value: Option<&Value>) -> Json {
    match value {
        Some(Value::StringValue(text)) => text.as_str().into(),
        Some(Value::BoolValue(value)) => (*value).into(),
        Some(Value::IntValue(value)) => (*value).into(),
        Some(Value::DoubleValue(value)) if !value.is_finite() => value.to_string().into(),
        Some(Value::DoubleValue(value)) => (*value).into(),
        Some(Value::BytesValue(bytes)) => BASE64_STANDARD.encode(bytes).into(),
        Some(Value::ArrayValue(array)) => {
            let values = array.values.iter().map(|value| json(value.value.as_ref()));
            values.collect()
        }
        Some(Value::KvlistValue(list)) => {
            let value = |pair: &KeyValue| json(pair.value.as_ref().and_then(|v| v.value.as_ref()));
            let pairs = list.values.iter();
            pairs.map(|pair| (pair.key.clone(), value(pair))).collect()
        }
        // The index is only for profiles.
        Some(Value::StringValueStrindex(_)) | None => Json::Null,
    }
}
