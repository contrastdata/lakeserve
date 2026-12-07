# HTTP API

A coordinator can serve a web UI at `GET /`, a JSON query endpoint at `POST /v1/query`, and
`POST /v1/caches/clear`, which empties the caches of the coordinator and its workers.
`lakeserve start` serves them on `127.0.0.1:15080` (flag `--http-address`). `lakeserve
coordinator` serves them only when given `--http-address`. HTTP queries share sessions, admission
and limits with Spark Connect. The Status column is defined in [README.md](README.md#status).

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
| `POST /v1/caches/clear` | Empties the caches of the coordinator and its workers. See [Emptying the caches](#emptying-the-caches). | Experimental |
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
| `404` | A path or method other than `GET /`, `POST /v1/query` and `POST /v1/caches/clear`. |
| `413` | The body is larger than 1 MiB. |
| `429` | Too many password attempts; the server pauses checks from this address for a few seconds (see [Authentication](#authentication)). The response has `retry_after_ms` and a `Retry-After` header in whole seconds. |
| `503` | The server is at capacity: admission refused the request or its wait ran out, or no session could be freed (see [Sessions](#sessions)). A retry may succeed. When the server names a delay, the response has `retry_after_ms` and a `Retry-After` header in whole seconds, rounded up, at least 1. |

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

## Emptying the caches

`POST /v1/caches/clear` puts the coordinator and every worker in the state a restart with empty
[block cache](block-cache.md) directories would leave them in, without stopping them, so that
the queries after it run cold. Benchmarks call it between statements instead of restarting the
server. It takes no body.

```sh
curl -s -X POST http://127.0.0.1:15080/v1/caches/clear
```

It empties, on every node:

- the block cache: its blocks, metadata and tiny reads, and their files on disk, which also
  takes their pages out of the OS page cache, and its measurements of the object store;
- decoded Iceberg metadata (table metadata, snapshots' file lists, manifests, position deletes,
  statistics), Parquet footers and page indexes, decompressed Parquet pages, the granules that
  filters matched nothing in, and reusable results (`reuse.enabled`);

and on the coordinator:

- what the catalogs hold of their tables, the table states that sessions pinned, and shared file
  listings and statistics;
- the rows that queries observed of scans and joins, join orders planned before, and what queries
  learned of group limits.

Sessions stay open, with their settings and temporary views, and credentials and connections stay,
as a server prepares them as it starts. The OS page cache of other files is left as it is: drop it
as root (`sync; echo 3 > /proc/sys/vm/drop_caches`) to match a cold start of the host. An
aggregation keeps the size its hash table reached before.

The block cache first waits for the fetches in flight, which would fill it again, up to `wait_ms`
milliseconds of the query string (default 10,000, at most 600,000): `POST
/v1/caches/clear?wait_ms=30000`. Queries that run meanwhile fill the caches again.

The response lists each node and what it removed, and the time it took:

```json
{"nodes": [{"node": "coordinator", "block_cache_bytes": 1073741824, "fetches_in_flight": 0, "memory_bytes": 52428800},
           {"node": "worker-1", "error": "the worker left the cluster"}],
 "elapsed_ms": 412}
```

| Field | Meaning |
|---|---|
| `node` | `coordinator`, or the worker's name. |
| `block_cache_bytes` | The disk space the block cache's blocks and metadata took. |
| `fetches_in_flight` | Fetches still in flight when the wait ran out. Their blocks may be cached after all. |
| `memory_bytes` | The bytes of decoded metadata, pages, granules, observed rows and reusable results held in memory, as estimated. |
| `error` | Why the node did not empty its caches. |

The status is `200` when every node emptied its caches, `502` when a worker did not, and `400`
for an unknown parameter or a `wait_ms` out of range. A coordinator reached without
`--http-address` has no such endpoint; `lakeserve start` has it.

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
