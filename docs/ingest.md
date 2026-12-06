# Buffered ingest

`POST /v1/ingest` appends rows to an Iceberg table without one commit per request. The
coordinator writes each request to a journal on its local disk and answers once the rows are
durable there. About once a second it commits what a table's journal holds to the table, as one
Iceberg append. Many small requests become few commits and few data files.

Buffered ingest is Experimental (see [Status](README.md#status)). The requests and responses are
in the [HTTP API](http-api.md#post-v1ingest), the settings under
[`ingest.*`](configuration.md#ingest).

## Turning it on

`lakeserve start` has it on, with its journals in `ingest` under the data directory. A
coordinator has it off until both settings are given:

```sh
LAKESERVE_INGEST__ENABLED=true \
LAKESERVE_INGEST__DIRECTORY=/var/lib/lakeserve/ingest \
lakeserve coordinator --http-address 0.0.0.0:15080
```

The endpoint is part of the [HTTP endpoint](http-api.md), so the coordinator needs
`--http-address`. Requests pass the same host, origin and password checks as `POST /v1/query`.

## Sending rows

The table must exist and be an Iceberg table. Name it as SQL does: `spans`, `db.spans` or
`catalog.db.spans`, resolved against the default catalog and database.

```sh
curl -s 'http://127.0.0.1:15080/v1/query' -d '{"sql": "CREATE TABLE spans (id BIGINT, name STRING)"}'

curl -s 'http://127.0.0.1:15080/v1/ingest?table=spans' \
  -d '{"id": 1, "name": "a"}
{"id": 2, "name": "b"}'
# {"table":"local.default.spans","rows":2,"sequence":1}
```

The body is newline-delimited JSON, one object per row, or an Arrow IPC stream with
`Content-Type: application/vnd.apache.arrow.stream`. Columns are matched by name. A column the
request leaves out is null; a row that lacks a required column, names a column the table does not
have, or holds a value of another type fails the whole request with `400`, and none of its rows
are taken.

JSON values are read by the column's type: numbers, booleans and strings as written; decimals as
strings; dates and timestamps as ISO 8601 strings; binary as hexadecimal strings; structs and
maps as objects; arrays as arrays.

## What an answer means

A `200` means the rows are in the table's journal, and from then on they are committed to the
table exactly once: a stop, a crash or a kill of the server between the answer and the commit
neither loses nor repeats them. The next start commits what the journal holds.

A request that got no answer (a timeout, a dropped connection) may or may not have been taken.
Sending it again can add its rows twice: requests carry no key that the server could recognise
them by.

How durable "in the journal" is depends on `ingest.sync`:

| `ingest.sync` | The answer is sent after | A power loss or kernel crash can lose |
|---|---|---|
| `group` (default) | the journal is synced to disk; concurrent requests share one sync | nothing that was answered |
| `interval` | the journal is written; it is synced every `ingest.sync_interval_ms` | the rows answered since the last sync |
| `off` | the journal is written; it is synced when a segment fills and at shutdown | the rows answered since the last sync |

A killed server process loses nothing in any mode.

## When queries see the rows

A table's journaled rows are committed when the oldest has waited
`ingest.publish_interval_ms` (1 second), or sooner when `ingest.publish_rows` rows or
`ingest.publish_bytes` bytes wait. Each commit is one Iceberg append snapshot, written like an
`INSERT`: the table's partitioning, sort order and write properties apply.

A request with `wait=published` is answered once a query that starts sees its rows. If that
takes longer than `max_wait_ms` (at most `ingest.max_wait_ms`), the answer is `202` with
`"published": false`: the rows are accepted and will be committed, so do not send them again.

## Overload

Limits are per table.

- While a table's journal holds more than `ingest.max_journal_bytes` of uncommitted rows, its
  oldest uncommitted rows have waited longer than `ingest.max_publish_lag_ms` (6 seconds), or
  `ingest.max_buffered_bytes` cannot hold the requests that wait for the disk, requests for it
  get `429` with `Retry-After`. Nothing of a refused request is taken. The wait bound keeps
  queries within seconds of what was acknowledged when requests come faster than commits;
  while stop pressure pauses a table's commits, or its commits fail, only the journal's size
  bounds it.
- A body over `ingest.max_request_bytes` gets `413`. Send the rows in several requests.
- All tables together make at most `ingest.max_commits_per_second` commits.
- While [automatic table maintenance](maintenance.md#ingest) is far behind on a table (hard
  pressure), ingest commits to it every `ingest.throttled_publish_interval_ms` (4 seconds) or
  per 128 MiB, and `GET /v1/ingest` shows the table as `throttled`. At four times as far behind
  (stop pressure), ingest commits nothing to it and keeps taking its rows into the journal, up
  to the limits above. `GET /v1/ingest` then shows the table as `paused`. Maintenance merges
  the small files that ingest's commits leave, as it does those of any write.

## Other writers of the table

SQL statements can write to the table at any time: `INSERT`, `UPDATE`, `DELETE`, `MERGE`
and `ALTER TABLE` from Lakeserve, and commits from other engines. A commit that loses a race
with another is retried, as for any Iceberg write.

Ingest records how far a table's journal is committed in the table property
`lakeserve.ingest.sequence`, which it sets in the same commit that adds the rows. Every commit of
ingest first compares the property with what its journal expects and fails if they differ. This is
what makes a commit happen once.

- Do not set or remove `lakeserve.ingest.sequence`. Writers that copy a table's properties
  unchanged, as all Iceberg writers do, are fine.
- If the property moves anyway, publication to the table stops: `GET /v1/ingest` shows the table
  as `stalled` with the reason, and requests for it get `503`. After a restart, ingest takes
  the table's value for what is committed: journaled rows with a sequence at or below it are not
  committed, and new requests continue above it.
- One server ingests into a table. A second server with its own journal for the same table moves
  the property under the first, which stalls as above.
- With an Iceberg REST catalog, the comparison relies on the catalog refusing a commit when the
  table's current snapshot changed. A commit that only changes properties is not seen by that
  check, so a change of the property that lands between ingest reading the table and committing
  to it is overwritten instead of refused.
- `CALL system.rollback_to_snapshot` and the other snapshot procedures move the table's current
  snapshot and leave its properties. Rows of ingest commits that a rollback undoes are gone from
  the table and are not committed again; ingest continues with later rows.

## Schema changes

Rows are fitted to the table's schema when they are sent and again when they are committed. After
`ALTER TABLE ... ADD COLUMN`, requests can name the new column within about a second; rows
journaled before it get null. Rows that no longer fit when they are committed, for example
because the table gained a required column, stay in the journal and stall the table until the
schema fits them again.

## Dropped tables

Dropping a table discards the rows in its journal that were not yet committed, even though they
were acknowledged. The server notices within a few seconds when rows wait, and within a minute
otherwise. It deletes the journal and logs a warning with the number of rows. Requests for the
table get `404`.

A drop through the server (`DROP TABLE`, `DROP DATABASE ... CASCADE`, or `ALTER TABLE ...
RENAME TO`, from any client) waits for the requests for the table that are being written to its
journal, and requests that arrive while it runs wait for it to end. So a request answered `200`
after the drop is in the table that has the name then, or is answered `404` if there is none.
A table dropped by another engine or another server is noticed later: for up to a second after
such a drop, a request for its name can still be answered `200` and its rows discarded with the
journal, also when the table was created again meanwhile.

A table created again under the same name is a new table with a new journal starting at
sequence 1. It gets none of the old table's rows.

## Stopping and starting

A server that stops commits what its journals hold first, for up to
`ingest.shutdown_timeout_secs` (5 seconds). What is left stays in the journal and is committed
after the next start, whether or not a request arrives.

## The journal directory

- It is on the coordinator's local disk, one subdirectory per table. A journal file is deleted
  once all its rows are committed, except the one being written, which grows to 64 MiB before the
  next is started. A table's journal takes at most about `ingest.max_journal_bytes` beyond that.
- One server uses a directory at a time. A second one fails to start.
- Acknowledged rows that are not yet committed exist only there. Losing the disk loses them. A
  coordinator started elsewhere without the directory does not have them.
- A journal belongs to one table of one catalog. Keep the directory with the catalog
  configuration it was written under.

## Watching it

`GET /v1/ingest` lists every table that has a journal, with its sequences, the rows and bytes
that wait, whether publication is paused or stalled, and the last error. The
[metrics endpoint](monitoring.md#ingest) has counters for all tables together.

## What it does not do

- Compressed request bodies (`Content-Encoding`) get `415`.
- It only appends. Updates and deletes go through SQL.
- It writes to Iceberg tables only, not to views or other table formats.
- Rows are not visible to queries before their commit.
- It does not deduplicate requests that a client sends twice.
