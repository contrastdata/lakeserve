//! `POST /v1/ingest?table=<name>` and `GET /v1/ingest`.
//!
//! A POST appends the rows of its body to the table, and answers
//! `{"table": ..., "rows": N, "sequence": S}` once they are durable in the table's journal: from
//! then on they are committed to the table exactly once, whatever fails. The body is
//! newline-delimited JSON objects, or an Arrow IPC stream with the content type
//! `application/vnd.apache.arrow.stream`. With `wait=published` the answer waits until queries
//! see the rows, for `max_wait_ms` at most, and says which it was in `published`.
//!
//! Errors have the shape of `/v1/query`'s: 400 for rows that do not fit the table, 404 for a
//! table that does not exist, 413 for a body over the limit, 415 for a body in a form the
//! endpoint does not read, 429 with `Retry-After` while the table's journal or memory is full,
//! and 503 while ingest is off, stopping, or cannot publish to the table.
//!
//! A GET answers the state of every table that has a journal.

use std::time::Duration;

use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderValue, RETRY_AFTER};
use hyper::{Request, Response, StatusCode};
use lakeserve_ingest::{IngestError, TableState, TableStatus};
use lakeserve_memory::{Area, AreaHeld, InArea};
use serde_json::{Value, json};

use super::sink::display_name;
use super::{IngestService, Rows, message};
use crate::http::{error, json_response};

const ARROW_STREAM: &str = "application/vnd.apache.arrow.stream";

/// The content types whose body is read as newline-delimited JSON: those of JSON lines, and what
/// clients send when they are not told, as curl does with `-d`.
const NDJSON: [&str; 6] = [
    "application/x-ndjson",
    "application/json",
    "application/jsonl",
    "application/x-jsonlines",
    "text/plain",
    "application/x-www-form-urlencoded",
];

/// What a request's query asks for.
#[derive(Debug, Default, PartialEq, Eq)]
struct Query {
    table: Option<String>,
    wait_published: bool,
    max_wait: Option<Duration>,
}

impl Query {
    fn parse(query: Option<&str>) -> Result<Self, String> {
        let mut parsed = Self::default();
        for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
            match key.as_ref() {
                "table" => parsed.table = Some(value.into_owned()),
                "wait" if value == "published" => parsed.wait_published = true,
                "wait" if value == "durable" => parsed.wait_published = false,
                "wait" => {
                    return Err(format!(
                        "wait is {value:?}: it is \"durable\" (the default) or \"published\""
                    ));
                }
                "max_wait_ms" => {
                    let wait = value.parse().map_err(|_| {
                        format!("max_wait_ms is {value:?}: it is a number of milliseconds")
                    })?;
                    parsed.max_wait = Some(Duration::from_millis(wait));
                }
                other => return Err(format!("unknown query parameter {other:?}")),
            }
        }
        Ok(parsed)
    }
}

/// How a request's body is encoded.
#[derive(Debug, PartialEq, Eq)]
enum Format {
    Ndjson,
    ArrowStream,
}

impl Format {
    /// The format that the headers name, or the refusal of a body the endpoint does not read.
    fn of(headers: &HeaderMap) -> Result<Self, String> {
        let header = |name| {
            headers
                .get(name)
                .and_then(|value: &HeaderValue| value.to_str().ok())
                .map(|value| value.trim().to_ascii_lowercase())
        };
        if let Some(encoding) = header(CONTENT_ENCODING)
            && encoding != "identity"
        {
            return Err(format!(
                "the body is encoded as {encoding}: send it without a Content-Encoding"
            ));
        }
        let Some(content_type) = header(CONTENT_TYPE) else {
            return Ok(Self::Ndjson);
        };
        let essence = content_type.split(';').next().unwrap_or_default().trim();
        if essence == ARROW_STREAM {
            Ok(Self::ArrowStream)
        } else if NDJSON.contains(&essence) {
            Ok(Self::Ndjson)
        } else {
            Err(format!(
                "the body is {essence}: send newline-delimited JSON as application/x-ndjson, or \
                 an Arrow IPC stream as {ARROW_STREAM}"
            ))
        }
    }
}

/// The response to a request that ingest refused with `failure`.
fn refused(failure: &IngestError) -> Response<Full<Bytes>> {
    let status = match failure {
        IngestError::Schema { .. } | IngestError::InvalidInput(_) => StatusCode::BAD_REQUEST,
        IngestError::TableNotFound(_) => StatusCode::NOT_FOUND,
        IngestError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        IngestError::Busy { .. } => StatusCode::TOO_MANY_REQUESTS,
        IngestError::Unavailable { .. }
        | IngestError::Closed
        | IngestError::Config(_)
        | IngestError::Journal(_)
        | IngestError::SequenceConflict { .. }
        | IngestError::Sink(_) => StatusCode::SERVICE_UNAVAILABLE,
    };
    let text = message(failure);
    let Some(delay) = failure.retry_after() else {
        return error(status, None, &text);
    };
    // `Retry-After` takes whole seconds; the body has the delay in milliseconds.
    let mut response = json_response(
        status,
        json!({
            "session": null,
            "error": text,
            "retry_after_ms": delay.as_millis() as u64,
        }),
    );
    let seconds = delay.as_secs() + u64::from(delay.subsec_nanos() > 0);
    response
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from(seconds.max(1)));
    response
}

/// The response of a server whose ingest is off.
fn off() -> Response<Full<Bytes>> {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        None,
        "ingest is off: set ingest.enabled and ingest.directory, or run `lakeserve start`",
    )
}

pub(crate) async fn post(
    service: Option<&IngestService>,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let Some(service) = service else {
        return off();
    };
    let query = match Query::parse(request.uri().query()) {
        Ok(query) => query,
        Err(reason) => return error(StatusCode::BAD_REQUEST, None, &reason),
    };
    let Some(table) = query.table.as_deref().filter(|table| !table.is_empty()) else {
        return error(
            StatusCode::BAD_REQUEST,
            None,
            "name the table in the query: POST /v1/ingest?table=<name>",
        );
    };
    let format = match Format::of(request.headers()) {
        Ok(format) => format,
        Err(reason) => return error(StatusCode::UNSUPPORTED_MEDIA_TYPE, None, &reason),
    };
    let limits = service.limits();
    let body = match Limited::new(request.into_body(), limits.max_request_bytes)
        .collect()
        .await
    {
        Ok(body) => body.to_bytes(),
        Err(e) if e.is::<LengthLimitError>() => {
            return error(
                StatusCode::PAYLOAD_TOO_LARGE,
                None,
                &format!(
                    "the request is larger than {} bytes (ingest.max_request_bytes): send the \
                     rows in several requests",
                    limits.max_request_bytes
                ),
            );
        }
        Err(e) => return error(StatusCode::BAD_REQUEST, None, &e.to_string()),
    };
    let rows = match format {
        Format::Ndjson => Rows::Ndjson(&body),
        Format::ArrowStream => Rows::ArrowStream(&body),
    };
    // What the append keeps, it keeps for ingest; what it returns goes back to ingest too.
    let appended = AreaHeld::new(
        InArea::new(service.append(table, rows), Area::Ingest).await,
        Area::Ingest,
    );
    let (id, receipt) = match &*appended {
        Ok(appended) => appended,
        Err(failure) => return refused(failure),
    };
    let mut answer = json!({
        "table": display_name(id),
        "rows": receipt.rows,
        "sequence": receipt.sequence,
    });
    if !query.wait_published {
        return json_response(StatusCode::OK, answer);
    }
    let wait = query
        .max_wait
        .map_or(limits.max_wait, |wait| wait.min(limits.max_wait));
    match service.wait_published(id, receipt.sequence, wait).await {
        Ok(published) => {
            answer["published"] = json!(published);
            if published {
                return json_response(StatusCode::OK, answer);
            }
            // The rows are accepted: a client that sent them again would add them twice.
            let stalled = service
                .table_status(id)
                .and_then(|status| status.last_error)
                .map(|reason| format!(": {reason}"))
                .unwrap_or_default();
            answer["message"] = json!(format!(
                "the rows are in the journal and were not yet published after {} ms{stalled}",
                wait.as_millis()
            ));
            json_response(StatusCode::ACCEPTED, answer)
        }
        Err(failure) => {
            answer["published"] = json!(false);
            answer["message"] = json!(format!(
                "the rows are in the journal, and waiting for their publication failed: {}",
                message(&failure)
            ));
            json_response(StatusCode::ACCEPTED, answer)
        }
    }
}

pub(crate) fn get(service: Option<&IngestService>) -> Response<Full<Bytes>> {
    let Some(service) = service else {
        return off();
    };
    let tables: Vec<Value> = service.status().iter().map(table_json).collect();
    json_response(
        StatusCode::OK,
        json!({ "tables": tables, "memory": memory_json([Area::Ingest, Area::Publication]) }),
    )
}

/// What `areas` hold, by name.
pub(crate) fn memory_json(areas: impl IntoIterator<Item = Area>) -> Value {
    areas
        .into_iter()
        .map(|area| (format!("{}_bytes", area.name()), json!(area.held())))
        .collect::<serde_json::Map<String, Value>>()
        .into()
}

fn table_json(status: &TableStatus) -> Value {
    let name = display_name(&status.table);
    json!({
        "table": name,
        "state": match status.state {
            TableState::Recovering => "recovering",
            TableState::Active => "active",
            TableState::Failed => "failed",
            TableState::Closed => "closed",
        },
        "accepted_sequence": status.accepted_sequence,
        "durable_sequence": status.durable_sequence,
        "published_sequence": status.published_sequence,
        "buffered_rows": status.buffered_rows,
        "buffered_bytes": status.buffered_bytes,
        "memory_bytes": status.memory_bytes,
        "journal_bytes": status.journal_bytes,
        "journal_segments": status.journal_segments,
        "paused": status.paused,
        "throttled": status.throttled,
        "stalled": status.stalled,
        "last_error": status
            .last_error
            .as_ref()
            .map(|error| error.replace(&status.table.to_string(), &name)),
    })
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use lakeserve_ingest::{BusyReason, TableId};

    use super::*;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        pairs
            .iter()
            .map(|&(name, value)| {
                (
                    hyper::header::HeaderName::from_static(name),
                    HeaderValue::from_static(value),
                )
            })
            .collect()
    }

    fn body(response: Response<Full<Bytes>>) -> Value {
        let bytes = futures::executor::block_on(response.into_body().collect())
            .unwrap()
            .to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[test]
    fn the_query_names_the_table_and_what_to_wait_for() {
        assert_eq!(Query::parse(None).unwrap(), Query::default());
        let query = Query::parse(Some(
            "table=main.%60my+db%60.t&wait=published&max_wait_ms=250",
        ));
        assert_eq!(
            query.unwrap(),
            Query {
                table: Some("main.`my db`.t".to_string()),
                wait_published: true,
                max_wait: Some(Duration::from_millis(250)),
            }
        );
        assert!(
            !Query::parse(Some("table=t&wait=durable"))
                .unwrap()
                .wait_published
        );
        for query in [
            "table=t&wait=visible",
            "table=t&max_wait_ms=soon",
            "tables=t",
        ] {
            assert!(Query::parse(Some(query)).is_err(), "{query}");
        }
    }

    #[test]
    fn the_content_type_tells_json_lines_from_an_arrow_stream() {
        for content_type in [
            "application/x-ndjson",
            "application/json; charset=utf-8",
            "Application/JSONL",
            "text/plain",
            "application/x-www-form-urlencoded",
        ] {
            let headers = headers(&[("content-type", content_type)]);
            assert_eq!(
                Format::of(&headers).unwrap(),
                Format::Ndjson,
                "{content_type}"
            );
        }
        assert_eq!(Format::of(&HeaderMap::new()).unwrap(), Format::Ndjson);
        let arrow = headers(&[("content-type", "application/vnd.apache.arrow.stream")]);
        assert_eq!(Format::of(&arrow).unwrap(), Format::ArrowStream);
        let identity = headers(&[("content-encoding", "identity")]);
        assert_eq!(Format::of(&identity).unwrap(), Format::Ndjson);
        for pairs in [
            [("content-type", "application/vnd.apache.arrow.file")],
            [("content-type", "application/vnd.apache.parquet")],
            [("content-encoding", "gzip")],
        ] {
            assert!(Format::of(&headers(&pairs)).is_err(), "{pairs:?}");
        }
    }

    #[test]
    fn a_refusal_has_the_status_of_its_cause_and_names_the_table_as_sql_does() {
        let table = TableId::new([
            "local",
            "default",
            "spans",
            "8f0c5c0e-6f1e-4a43-9a55-3f2f8b7d1c2a",
        ])
        .unwrap();
        let busy = IngestError::Busy {
            table: table.clone(),
            reason: BusyReason::JournalFull,
            retry_after: Duration::from_millis(1500),
        };
        let response = refused(&busy);
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[RETRY_AFTER], "2");
        let json = body(response);
        assert_eq!(json["retry_after_ms"], 1500);
        assert_eq!(json["session"], Value::Null);
        let text = json["error"].as_str().unwrap();
        assert!(text.contains("local.default.spans is busy"), "{text}");
        assert!(!text.contains("8f0c5c0e"), "{text}");
        for (failure, status) in [
            (
                IngestError::Schema {
                    table: table.clone(),
                    message: "no column x".to_string(),
                },
                StatusCode::BAD_REQUEST,
            ),
            (
                IngestError::InvalidInput("JSON: bad".to_string()),
                StatusCode::BAD_REQUEST,
            ),
            (
                IngestError::TableNotFound(table.clone()),
                StatusCode::NOT_FOUND,
            ),
            (
                IngestError::TooLarge { bytes: 2, limit: 1 },
                StatusCode::PAYLOAD_TOO_LARGE,
            ),
            (
                IngestError::Unavailable {
                    table: table.clone(),
                    message: "stalled".to_string(),
                },
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (IngestError::Closed, StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let response = refused(&failure);
            assert_eq!(response.status(), status, "{failure}");
            assert!(response.headers().get(RETRY_AFTER).is_none());
            assert!(body(response)["error"].is_string());
        }
        assert_eq!(off().status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
