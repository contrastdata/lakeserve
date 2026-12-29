# OpenTelemetry traces

A server takes traces from OpenTelemetry's SDKs and Collector at `POST /v1/traces` and writes
them to a table. There is nothing to set up first: the first request creates the Iceberg table
`otel_traces` in the default database.

```sh
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://127.0.0.1:15080/v1/traces
export OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf
```

```sql
SELECT ServiceName, SpanName, count(*), max(Duration) / 1e6 AS max_ms
FROM otel_traces
WHERE Timestamp > current_timestamp() - INTERVAL 1 HOUR AND StatusCode = 'Error'
GROUP BY ALL
```

In a Collector, set `traces_endpoint` of the `otlphttp` exporter to the same URL. If the server
has a [password](http-api.md#authentication), send it as a header, for example
`OTEL_EXPORTER_OTLP_TRACES_HEADERS=Authorization=Basic%20<base64 of user:password>`.

The endpoint speaks OTLP over HTTP, in protobuf or JSON, with or without gzip. It does not take
gRPC, logs or metrics.

## The table

The columns are those of the Collector's
[ClickHouse exporter](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/clickhouseexporter),
so queries written for it need few changes. The created table is partitioned by day.

| Column | Type |
|---|---|
| `Timestamp` | `TIMESTAMP`, when the span started |
| `TraceId`, `SpanId`, `ParentSpanId` | `STRING`, in lowercase hexadecimal |
| `TraceState`, `SpanName`, `ServiceName` | `STRING` |
| `SpanKind` | `STRING`: `Internal`, `Server`, `Client`, `Producer`, `Consumer` or `Unspecified` |
| `ScopeName`, `ScopeVersion` | `STRING` |
| `ResourceAttributes`, `ScopeAttributes`, `SpanAttributes` | `MAP<STRING, STRING>` |
| `Duration` | `BIGINT`, in nanoseconds |
| `StatusCode` | `STRING`: `Unset`, `Ok` or `Error` |
| `StatusMessage` | `STRING` |
| `Events` | `ARRAY<STRUCT<Timestamp, Name, Attributes>>` |
| `Links` | `ARRAY<STRUCT<TraceId, SpanId, TraceState, Attributes>>` |

Attribute values are text. Lists and maps are JSON, and bytes are base64. `Timestamp` keeps
microseconds, as Iceberg's timestamps do. `Events` is empty for most spans, so read an event with
`get(Events, 0)`, which returns NULL where `Events[0]` fails.

To write to another table, name it: `/v1/traces?table=prod.telemetry.spans`. It has to exist, but
the layout and properties are yours to choose. Columns are matched by name, without regard to
case. The table can leave out any of them except `TraceId` and `SpanId`, and what it leaves out
is not stored. Its other columns are null.

A [table format of your own](architecture.md#sources-that-take-appends) can turn spans into other
rows by implementing `LakeSource::otlp_spans`.

## Delivery

Requests go through the server's [insert buffer](ingest.md), so many small ones share a commit.
A request is answered once its spans are committed, and the `lakeserve.ingest.*` properties of
the table set how long that may take. Keep this below the exporter's timeout, which is 10 seconds
by default.

| Status | When | Exporters |
|---|---|---|
| `200` | The spans are committed. Those without a valid trace or span ID are left out and counted in `partial_success`. | |
| `400` | The body is not OTLP, or the spans do not fit the table. | Drop the request |
| `404` | The table named by `table` does not exist. | Drop the request |
| `413` | The request needs more memory than [one insert may take](ingest.md#upload-memory). Every row repeats its resource, so this can happen to a body below the limit. Send smaller batches. | Drop the request |
| `415` | The `Content-Type` or `Content-Encoding` is not one of those above. | Drop the request |
| `503` | The server is at capacity, or the commit failed or its outcome is unknown. | Try again |

**A span can be stored twice.** OTLP does not identify requests, so when an answer is lost the
exporter sends the same spans again. Count with `count(DISTINCT SpanId)` where it matters.
