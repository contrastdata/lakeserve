# HTTP API

A coordinator can serve a web UI at `GET /`, a JSON query endpoint at `POST /v1/query` and an
endpoint that appends rows to a table at `POST /v1/ingest`. `lakeserve start` serves them on
`127.0.0.1:15080` (flag `--http-address`). `lakeserve coordinator` serves them only when given
`--http-address`. HTTP queries share sessions, admission and limits with Spark Connect. The
Status column is defined in [README.md](README.md#status).

## Examples

Run a query:

```sh
curl -s http://127.0.0.1:15080/v1/query -d '{"sql": "SELECT 1 AS one"}'
```

The response has the form
`{"session": "<uuid>", "columns": [{"name": "one", "type": "..."}], "rows": [["1"]], "truncated": false}`.

Continue the session, with a password:

```sh
curl -s -H "Authorization: Bearer $LAKESERVE_PASSWORD" http://127.0.0.1:15080/v1/query \
  -d '{"sql": "SHOW TABLES", "session": "8f0c5c0e-6f1e-4a43-9a55-3f2f8b7d1c2a", "max_wait_ms": 5000}'
```

## Connections

The listener speaks plain-text HTTP/1.1 and serves up to 1,024 connections at once; more wait.
It closes a connection that sends no complete request headers for 30 seconds. It never cuts short
a running request.

## Endpoints

| Endpoint | Meaning | Status |
|---|---|---|
| `GET /` | The web UI. It runs SQL through `POST /v1/query` and keeps one session per browser tab. | Stable |
| `POST /v1/query` | Runs one SQL text and returns its result as JSON. | Stable |
| `POST /v1/ingest` | Appends the rows of its body to an Iceberg table. See [`POST /v1/ingest`](#post-v1ingest). | Experimental |
| `GET /v1/ingest` | The state of ingest per table. See [`GET /v1/ingest`](#get-v1ingest). | Experimental |
| `GET /v1/maintenance` | What [automatic table maintenance](#get-v1maintenance) knows of each table and last did, as JSON. | Experimental |
| anything else | `404` with the body `not found`. | Stable |

Every request must pass the [host and origin checks](#security), then the password if the server
has one, including `GET /` and unknown paths.

## `POST /v1/query` request

The body is a JSON object of at most 1 MiB (1048576 bytes). An unknown field fails the request
with `400`. `Content-Type` is not checked.

| Field | Type | Default | Meaning | Status |
|---|---|---|---|---|
| `sql` | string | required | The SQL to run. | Stable |
| `session` | string | none | The session to run in, from a previous response. A value that is not a UUID is ignored and a new session is used. | Stable |
| `max_wait_ms` | integer | none | Longest wait, in milliseconds, for a place to run when the server is at capacity. Unset, the server's admission settings decide. | Stable |

## `POST /v1/query` response

| Field | Type | Present | Meaning | Status |
|---|---|---|---|---|
| `session` | string | always; `null` when the request failed before a session was chosen (`401`, `403`, `413`, `429`, a body that is not valid JSON) | The session the statement ran in. Send it back to keep `USE`, `SET` and temporary views. | Stable |
| `columns` | array of `{"name", "type"}` | on success | Result columns with Arrow type names, such as `Int64`, `Utf8` or `Time64(µs)`. Empty for a statement that returns nothing. | Stable |
| `rows` | array of arrays | on success | Up to 10,000 rows. Each value is text, or `null` for SQL NULL. | Stable |
| `truncated` | boolean | on success | `true` when the result had more than 10,000 rows. The rest were not read. | Stable |
| `error` | string | on failure | The error message, with storage credentials redacted. | Stable |
| `retry_after_ms` | integer | on `429` and some `503` | How long to wait before retrying. | Stable |
| `commit_state_unknown` | boolean | on some `400` | `true` when a failed write may still have committed. Read the table before writing again. | Experimental |

Values use Arrow's default display format: decimal numbers, ISO 8601 dates and timestamps, nested
values in brackets. TIME columns show their declared precision. Statements other than queries run
to completion before the response is sent.

### Status codes

| Status | When |
|---|---|
| `200` | The statement ran. |
| `400` | The body is not valid JSON of the shape above, or the statement failed (parse, analysis, execution or internal error). |
| `401` | The server has a password and the request did not carry it. The response has `WWW-Authenticate: Basic realm="Lakeserve", charset="UTF-8"`, so browsers ask for it. |
| `403` | The `Host` header is missing or not allowed, or a browser sent the `POST` from a page of another origin. See [Security](#security). |
| `404` | A path or method other than those under [Endpoints](#endpoints). |
| `413` | The body is larger than 1 MiB. |
| `429` | Too many password attempts; the server pauses checks from this address for a few seconds (see [Authentication](#authentication)). The response has `retry_after_ms` and a `Retry-After` header in whole seconds. |
| `503` | The server is at capacity: admission refused the request or its wait ran out, or no session could be freed (see [Sessions](#sessions)). A retry may succeed. When the server names a delay, the response has `retry_after_ms` and a `Retry-After` header in whole seconds, rounded up, at least 1. |

## `POST /v1/ingest`

Appends rows to an Iceberg table through a journal on the coordinator, which commits them to the
table about once a second. [Buffered ingest](ingest.md) says what an answer guarantees and how
the table is written. The endpoint answers `503` unless ingest is on (`ingest.enabled`;
`lakeserve start` has it on).

```sh
curl -s 'http://127.0.0.1:15080/v1/ingest?table=spans' \
  -d '{"id": 1, "name": "a"}
{"id": 2, "name": "b"}'
```

| Query parameter | Default | Meaning | Status |
|---|---|---|---|
| `table` | required | The table, as SQL names it: `t`, `db.t` or `catalog.db.t`, URL-encoded. | Experimental |
| `wait` | `durable` | `durable` answers once the rows are in the journal. `published` answers once queries see them. | Experimental |
| `max_wait_ms` | `ingest.max_wait_ms` (30000) | With `wait=published`, the longest wait in milliseconds; at most `ingest.max_wait_ms`. | Experimental |

Any other parameter fails the request with `400`.

The body holds the rows, at most `ingest.max_request_bytes` (16 MiB):

| `Content-Type` | Body | Status |
|---|---|---|
| `application/x-ndjson`, `application/jsonl`, `application/x-jsonlines`, `application/json`, `text/plain`, `application/x-www-form-urlencoded`, or none | Newline-delimited JSON: one object per line, its fields named as the table's columns. Blank lines are skipped. | Experimental |
| `application/vnd.apache.arrow.stream` | One Arrow IPC stream, its columns named as the table's. | Experimental |

A `Content-Encoding` other than `identity` is refused with `415`: bodies are not decompressed.

Response:

| Field | Type | Present | Meaning | Status |
|---|---|---|---|---|
| `table` | string | on `200` and `202` | The table's full name. | Experimental |
| `rows` | integer | on `200` and `202` | Rows taken from the request. | Experimental |
| `sequence` | integer | on `200` and `202` | The number of this append in the table's journal, counted from 1. | Experimental |
| `published` | boolean | with `wait=published` | Whether queries see the rows. | Experimental |
| `message` | string | on `202` | Why the rows are not published yet. | Experimental |
| `error` | string | on failure | The error message. `session` is `null`. | Experimental |
| `retry_after_ms` | integer | on `429` | How long to wait before retrying. | Experimental |

| Status | When |
|---|---|
| `200` | The rows are durable in the journal and will be committed to the table exactly once. With `wait=published`: queries see them. |
| `202` | With `wait=published`: the rows are durable in the journal, and were not committed within the wait. Do not send them again. |
| `400` | No `table`, an unknown parameter, a table name that does not parse, a body that is not what its `Content-Type` says, or rows that do not fit the table. Nothing was taken. |
| `401`, `403` | As for `POST /v1/query`. |
| `404` | The table does not exist. |
| `413` | The body is larger than `ingest.max_request_bytes`. |
| `415` | A `Content-Type` that is not listed above, or a `Content-Encoding`. |
| `429` | The table's journal or its memory is full until commits catch up (see [overload](ingest.md#overload)). The response has `retry_after_ms` and a `Retry-After` header in whole seconds. Nothing was taken. |
| `503` | Ingest is off or stopping, the journal cannot be written, or publication to the table is stalled (see [other writers](ingest.md#other-writers-of-the-table)). Nothing was taken. |

## `GET /v1/ingest`

Returns `{"tables": [...]}` with one object per table that has a journal, or `503` when ingest
is off. A table gets its journal with the first request that names it.

| Field | Type | Meaning | Status |
|---|---|---|---|
| `table` | string | The table's full name. | Experimental |
| `state` | string | `recovering` (reading its journal after a start), `active`, `failed` (the journal cannot be used; see `last_error`) or `closed`. | Experimental |
| `accepted_sequence` | integer | The last append taken. | Experimental |
| `durable_sequence` | integer | The last append synced to disk. | Experimental |
| `published_sequence` | integer | The last append committed to the table. | Experimental |
| `buffered_rows`, `buffered_bytes` | integer | Rows, and bytes of their Arrow encoding, taken and not yet committed. | Experimental |
| `memory_bytes` | integer | Bytes of those held in memory. | Experimental |
| `journal_bytes`, `journal_segments` | integer | The journal's files on disk. | Experimental |
| `throttled` | boolean | Table maintenance is far behind: publication commits less often, in larger commits. | Experimental |
| `paused` | boolean | Publication waits for table maintenance to catch up. | Experimental |
| `stalled` | boolean | Publication is stopped until someone acts; `last_error` says why. | Experimental |
| `last_error` | string or `null` | The last failure of a publication or of reading the journal. | Experimental |

## Sessions

- A request without a valid `session` gets a new session with a new UUID.
- HTTP sessions belong to the user `http`. They share IDs with Spark Connect sessions.
- A session idle for `spark.session_timeout_secs` (900 seconds) is removed.
- At most `spark.max_sessions` (1024) sessions exist, Spark Connect included. At the limit, a new
  session replaces the longest-idle one if it has been idle for 60 seconds; otherwise the request
  fails with `503`.
- Naming one of the last 1,000 removed sessions fails with `400` and
  `INVALID_HANDLE.SESSION_CLOSED`. Send no `session` to get a new one.
- Naming any other unknown session (for example, one from before a restart) starts a new session
  under that ID.

## Authentication

A server with a [password](cli.md#passwords) requires it in the `Authorization` header of every
request.

| Form | Example | Status |
|---|---|---|
| Basic, any user name | `Authorization: Basic base64(anyone:PASSWORD)`; `curl -u anyone:PASSWORD` | Stable |
| Bearer | `Authorization: Bearer PASSWORD` | Stable |

`lakeserve client` sends `Bearer`. Browsers send `Basic` after their login dialog.

### Password checks and rate limits

Each password check costs a large fraction of a second of CPU (PBKDF2-HMAC-SHA256, 600,000
iterations), so the server limits them:

- A password accepted once is recognised from then on without a check.
- At most 2 checks run at a time.
- Once 5 passwords from one address (IPv6: per /64), or 20 from all addresses, are checked within
  10 seconds, new passwords get `429` (Spark Connect: `UNAVAILABLE`) until those 10 seconds end.
  Refused attempts do not extend the wait.
- The all-addresses limit does not apply to loopback clients.

Behind a proxy that gives every client one address, one client guessing passwords can lock out
the others until one of them has logged in.

## `GET /v1/maintenance`

Returns what [automatic table maintenance](maintenance.md#seeing-what-it-does) knows of each
table and what it last did, as JSON, or `503` when maintenance is off. It takes the same
password as `POST /v1/query`. Experimental.

## Metrics endpoint

| Item | Default | Meaning | Status |
|---|---|---|---|
| `--metrics-address ADDR` | off | `lakeserve coordinator` and `lakeserve worker` serve Prometheus text (`text/plain; version=0.0.4`) at `GET /metrics` on this address. `lakeserve start` has none. | Stable |

The metrics endpoint takes no password, checks neither `Host` nor `Origin`, answers other paths
with `404` and serves up to 64 connections at once. See [monitoring](monitoring.md) for the
metrics.

## Security

- There is no TLS. All listeners are plain text, so anyone on the network can read a password.
  To reach the server from another host, put it behind a TLS-terminating reverse proxy and set a
  password. Do not expose it to browsers on untrusted networks.
- Every request needs one `Host` header naming an IP address (`127.0.0.1`, `[::1]`), `localhost`,
  or a name given with `--http-allowed-host`, with or without a port. Names compare
  case-insensitively, without a trailing dot. Other requests get `403`, which blocks DNS
  rebinding.
- A server reached by a DNS name (load balancer, proxy that passes `Host` on, Kubernetes service)
  needs that name allowed. `--http-allowed-host '*'` allows any host. A value that is not a host
  name, such as `http://lakeserve.example.com`, fails startup.
- A browser `POST` from another origin gets `403`: its `Sec-Fetch-Site` is not `same-origin` or
  `none`, or, without that header, its `Origin` is not `http://` or `https://` plus its own
  `Host` (`Origin: null` included). Requests with neither header, such as from curl and
  `lakeserve client`, pass. `GET /` may come from a link on another site.
- The endpoint sends no CORS headers and treats `OPTIONS` as an unknown path, so other origins
  cannot read responses.
