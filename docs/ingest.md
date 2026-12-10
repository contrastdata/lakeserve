# Inserting rows

Small, frequent inserts are cheap on Lakeserve. A server holds the rows of `INSERT ... VALUES`
statements and of `POST /v1/ingest` requests for each table for a short while, and commits the
rows of all of them that arrive meanwhile as one Iceberg snapshot. Each statement is answered
once its rows are committed, with its own row count; a client never sees a statement succeed
before its rows are in the table.

## What is buffered

An insert is buffered when all of these hold:

- it appends to an Iceberg table of a catalog that exists when the statement runs;
- its rows come with the statement: `VALUES`, or a Spark Connect client's local relation
  (`spark.createDataFrame(...).writeTo(...).append()`), not a query over tables;
- it has no write options of its own and its table does not use session-scoped storage credentials;
- the session has `lakeserve.async_insert = true`, the default (see
  [session settings](sql-settings.md#inserts)).

Spark Connect, PostgreSQL and `POST /v1/query` statements go through the same buffer, so their
rows into one table share commits. `lakeserve local` batches sequential inserts locally in its
own session: each eligible `INSERT ... VALUES` is answered once its rows are fitted and
buffered, and the buffer commits when `insert.interval_ms` elapses, `insert.commit_size` is
reached, another statement (such as a `SELECT`, DDL, or insert into another table) is about to
run, or the process exits.
Every other write, and every insert into a path table, commits on its own as before.

## How a buffered insert runs

Requests of 64 KiB or more get their own CPU-slot identity while the server parses and plans
their SQL, carried into execution so planning time counts toward that statement's own fair
share. PostgreSQL includes the prepared statement and estimates the size of its substituted
parameters, gating parsing and planning without wrapping result streaming. Once resolved, a
buffered insert fits its rows and commits them as work of its table. Small statements do not
wait for a planning slot.

1. The statement's rows are computed, cast and fitted to the table in the statement's own session,
   as for any insert. A row that fails (a cast, a `NOT NULL` column, a `CHECK` constraint, a
   function's error) fails that statement alone.
2. The statement gives back its place among the [admitted requests](capacity.md) and its rows wait
   in the server's memory.
3. The first rows into a table commit at once. After that the server commits a table at most once
   every `insert.interval_ms` (500 ms), or sooner once `insert.commit_size` (64 MiB) of rows wait.
   This spacing also applies to a single client that sends its next insert as soon as the last one
   is acknowledged. Set `lakeserve.async_insert = false` for a client that wants to commit each
   statement immediately instead of batching.
   A commit is an ordinary insert of all the rows that wait, run in a session the server owns, which
   takes an admission place as any request does. Its CPU work (sorting, Parquet encoding) is ranked
   as the work of one query per table, so many tables receiving inserts do not crowd out queries.
4. Every statement in the commit is answered: with its row count when the commit succeeded, or
   with the commit's error when it failed. A session reads its inserted rows as soon as it is
   answered.

Rows of a single statement that take more memory than the whole buffer (`insert.buffer_size`)
are not buffered: they commit on their own, in the statement's session.

## When an insert is refused

An insert that the server cannot take now fails with a retryable error, and the client should retry
after the delay it is given:

| Cause | Spark Connect | PostgreSQL | HTTP |
|---|---|---|---|
| The rows waiting over all tables would exceed `insert.buffer_size` (256 MiB) | `UNAVAILABLE` | `53300` | `503` with `Retry-After` |
| The table is [maintained](maintenance.md) and a partition's mergeable file count reaches `lakeserve.maintenance.reject-inserts-files` | `UNAVAILABLE` | `53300` | `503` with `Retry-After` |
| The server is stopping | `UNAVAILABLE` | `53300` | `503` |

Before a maintained table reaches that point, from `lakeserve.maintenance.slow-inserts-files`
small files in a partition, its commits are spaced further apart, by up to
`lakeserve.maintenance.slow-inserts-max-delay-ms`, so that more rows go into each file. Tables
without `lakeserve.maintenance.enabled = true` are never pushed back on; `lakeserve start` sets it
on the tables it creates. The counts come from the table's metadata, which the server reads
before each commit to the table, and are the same counts that
[background maintenance](maintenance.md) plans from.

## Failures and restarts

The server does not journal waiting rows. If the connection is lost before the answer arrives,
the statement may already have committed, or may still commit. Retrying can duplicate its rows.

- **A failed commit** fails every statement in it with the same error, and none of their rows are
  in the table. A commit whose state is unknown fails them all with `commit state unknown` (see
  [consistency](consistency.md#failed-writes)).
- **A table dropped or replaced** while rows wait for it fails those statements as if the table
  did not exist (`TABLE_OR_VIEW_NOT_FOUND`, PostgreSQL `42P01`, HTTP `404`): rows are committed
  only to the table, by its UUID, that the statement saw.
- **A server that stops** (SIGINT or SIGTERM) first stops taking inserts, then commits every row
  it holds and answers those statements before it exits.
- **A server that crashes** loses uncommitted rows. A statement whose snapshot was published
  remains in the table, whether or not the client received its answer.

Several servers can insert into one table: each buffers its own clients' rows, and their commits
retry against each other as any concurrent appends do.

## `POST /v1/ingest`

Appends the rows of the request's body to a table, as a buffered insert of those rows.

```sh
curl -sS 'http://127.0.0.1:15080/v1/ingest?table=default.events' \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary $'{"id": 1, "kind": "click"}\n{"id": 2, "kind": "view"}\n'
```

```json
{"table":"default.events","rows":2,"snapshot_id":4711093384235525831}
```

- `table` names the table as SQL does, `catalog.database.table` or shorter; a part with dots or
  backticks is quoted in backticks.
- The body is newline-delimited JSON objects (`Content-Type: application/x-ndjson`,
  `application/jsonl`, `application/json` or none), or an Arrow IPC stream
  (`application/vnd.apache.arrow.stream`). Either may be gzip-compressed, with
  `Content-Encoding: gzip`.
- A JSON object's keys are the table's column names; a key that names no column, or a value that
  does not fit its column, fails the request. A column an object leaves out is null. An Arrow
  stream's columns are matched to the table by name and cast as `INSERT` casts them.
- The body on the wire and the body after HTTP gzip decoding must each fit within
  `insert.buffer_size`. For Arrow streams, the same limit applies to the sum of the decoded
  buffers across all record and dictionary batches, including buffers compressed with LZ4 or Zstd.
  A dictionary delta is charged for the dictionary it rebuilds, not just the new values it sends.
- The answer comes once the rows are committed: their count, and the snapshot that holds them
  (`null` for a body with no rows).

| Status | When |
|---|---|
| `200` | The rows are committed. |
| `400` | The `table` parameter is missing or not a table name, the body does not decode, or its rows do not fit the table. |
| `404` | The table does not exist, or was dropped or replaced before the rows committed. |
| `413` | The body is larger than `insert.buffer_size`. |
| `415` | The body's `Content-Type` or `Content-Encoding` is not one of those above. |
| `503` | The insert was refused (see [above](#when-an-insert-is-refused)), or admission refused the request. When the server names a delay, the response has `retry_after_ms` and `Retry-After`. |

Other errors have the shape of [`POST /v1/query`](http-api.md#status-codes)'s, with `session`
`null`: all requests run in one session of the server's own, with the default settings, which
counts once against `spark.max_sessions`. The request passes the same host, origin and
password checks.

## Settings and metrics

| Key | Default | Meaning |
|---|---|---|
| `insert.interval_ms` | `500` | Least time between two commits of buffered inserts into one table. |
| `insert.commit_size` | `64 MiB` | Bytes of waiting rows that commit a table before its interval ends. |
| `insert.buffer_size` | `256 MiB` | Most bytes of rows the server holds over all tables, counted against its memory. |
| `lakeserve.async_insert` (session) | `true` | Whether the session's inserts are buffered. |

The [metrics endpoint](monitoring.md#inserts) reports `lakeserve_insert_statements_total`,
`lakeserve_insert_rows_total`, `lakeserve_insert_commits_total{outcome}`,
`lakeserve_insert_refused_total`, `lakeserve_insert_buffered_bytes` and
`lakeserve_insert_tables`.
