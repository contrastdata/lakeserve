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
   function's error) fails that statement alone. For `POST /v1/ingest`, the server can reuse
   the decoded columns when the resolved plan only renames them, widens nullability or
   changes the Arrow representation of strings or binary values. The grouped append still
   validates its target and publishes through the normal Iceberg writer.
2. The statement gives back its place among the [admitted requests](capacity.md) and its rows wait
   in the server's memory.
3. By default the first rows into a table commit at once. After that the server starts the next
   group after `insert.interval_ms` (500 ms), or sooner once `insert.commit_size` (64 MiB)
   of fitted rows wait. On a busy table, several groups can share a snapshot.
   This spacing also applies to a single client that sends its next insert as soon as the last one
   is acknowledged. Set `lakeserve.async_insert = false` for a client that wants to commit each
   statement immediately instead of batching.
   The server uses its own session to write files and publish the snapshot. Each job takes an
   admission place and gives it back before waiting for more rows. Sorting and encoding compete
   for CPU as one query per table, so many tables receiving inserts do not crowd out queries.
4. Every statement in the commit is answered: with its row count when the commit succeeded, or
   with the commit's error when it failed. A session reads its inserted rows as soon as it is
   answered.

A statement larger than the entire server or table buffer commits on its own in the
statement's session under ordinary admission and the same check for file backlog.

## Batching by table

For a table with many clients, choose how long to collect rows, how much to collect, or both.
For example, the following table waits up to two seconds for more rows, with an earlier commit
when 16 MiB or 200 statements have arrived. Its buffered rows use at most 48 MiB per coordinator.

```sql
CREATE TABLE events (ts TIMESTAMP, service STRING, body STRING) USING iceberg
PARTITIONED BY (days(ts))
TBLPROPERTIES (
  'lakeserve.ingest.batch-wait-ms' = '2000',
  'lakeserve.ingest.batch-bytes' = '16777216',
  'lakeserve.ingest.batch-statements' = '200',
  'lakeserve.ingest.buffer-bytes' = '50331648'
);
```

| Iceberg table property | When unset | Meaning |
|---|---|---|
| `lakeserve.ingest.batch-wait-ms` | Server spacing | Wait from the oldest waiting statement, including the first after idle. Zero allows an immediate commit. |
| `lakeserve.ingest.write-bytes` | Automatic | Start writing files at this many fitted Arrow bytes. Zero keeps writing and publishing in one job. |
| `lakeserve.ingest.batch-bytes` | See below | Publish early at this many fitted Arrow bytes across the snapshot. |
| `lakeserve.ingest.batch-statements` | No count trigger | Commit early at this many statements, including HTTP requests. |
| `lakeserve.ingest.buffer-bytes` | `insert.buffer_size` | Limit this table's buffered Arrow bytes, including checks and commits in progress. The server limit still applies across all tables. This reserves no space in advance. |

Values are decimal integers. Only the wait and `write-bytes` may be zero. An invalid value fails a buffered
insert before it enters the queue. The server reads these properties when it resolves the
table for an insert. Changes made with `ALTER TABLE ... SET TBLPROPERTIES` apply as soon as
the new properties are seen. A change to the effective policy, qualified name or schema
starts a separate group and lets the older group drain first. A batch already waiting
keeps its policy.

The byte and statement counts trigger a commit as soon as one can start. A burst that arrives
during a commit can exceed either trigger. The server keeps each statement whole. A smaller
table buffer lowers the byte trigger to fit. The limits count the Arrow arrays retained after
the statement fits the table. Columns and batches in a statement often share buffers,
especially with Arrow IPC. Each shared allocation counts once at its full capacity, even
when only a slice is retained. Compression, partitioning and writer parallelism determine
the sizes and number of Parquet files.

### Writing files before publishing

Each coordinator collects compatible inserts for a table in order. When producers keep
sending full groups during earlier writes, the server can write several groups of Parquet
files for one snapshot. Each writer returns file descriptions, statistics and a count of
the rows written. The server releases the input rows, keeps credit for the writer output
and replies, and publishes through the same Iceberg commit as an ordinary insert. The
catalog remains the authority. Readers see none of the new files through Iceberg until
publication succeeds. Each caller then receives the same snapshot ID and its own row
count. A failed writer fails every insert in this publication.

By default, the first group after idle and full inserts from a single client waiting
for each reply keep the single-job path. When inserts overlap, the window for combining
full jobs grows with demand and shrinks again when the queue empties. It starts at half
the server interval, grows by half or halves after a commit, and stays between 50 ms
and the server interval (or less if the interval is shorter). The oldest waiting insert
starts the clock. An empty queue at the end of a writer job triggers publication immediately.

To choose a cadence for a continuous feed, set a positive `write-bytes` and a wait.
For example, this table starts a writer at 32 MiB of input, publishes after up to two
seconds of collection, and can take a snapshot sooner at 128 MiB total.

```sql
ALTER TABLE events SET TBLPROPERTIES (
  'lakeserve.ingest.write-bytes' = '33554432',
  'lakeserve.ingest.batch-wait-ms' = '2000',
  'lakeserve.ingest.batch-bytes' = '134217728'
);
```

With a positive `write-bytes`, a snapshot has no byte trigger unless `batch-bytes` is
set. Without an explicit wait, the server interval bounds the window. A configured
window can wait for more work even if the queue empties. For a client that waits for
each answer, this can add a full window per request. A timer bounds collection time.
Admission, writing the final group, publication, conflicts and maintenance pressure can
add time. The clock never restarts as new rows arrive.

Existing tables with an explicit wait, byte or statement trigger keep their single-job
behavior unless they also set a positive `write-bytes`. Their default byte trigger
remains `insert.commit_size`. To disable combining jobs on any table, set
`lakeserve.ingest.write-bytes` to `0`.

The coordinator publishes early on shutdown, a change of group, or a lack of memory
for more writer output. It stops accumulating after a writer brings a snapshot to
eight jobs, 1,024 files or 8,192 statements. A job can cross a threshold. In particular,
a partitioned write can create many files. A longer window can save catalog requests
without reducing file count. Choose a large enough writer threshold for the table's
partitioning and monitor [insert and maintenance metrics](monitoring.md).

Use concurrent requests or send many rows together. For sparse writes where the first
response matters, leave the wait unset. These properties apply to servers, including `lakeserve start`.
The single-session `lakeserve local` script buffer keeps its own timing and acknowledgement
rules.

To size a window, start with the rate at one coordinator. At 200 requests per second, a
250 ms wait can collect about 50 requests. That requires at least 50 concurrent requests
if each client waits for its response. Leave enough space above the byte trigger for the
largest expected statement and a group still committing. Leave time in the client deadline
for admission and publication. Watch the [insert counters](monitoring.md#inserts) while
adjusting the window.

### Where a cluster buffers

The coordinator that accepts the request already has the rows after validating them. It
collects them by table UUID across protocols. It runs the grouped append through the same
job runner as other writes. In-memory writes stay on that coordinator under the cluster's
[small write rule](cluster.md). Worker churn cannot strand part of a waiting group. Queries
and file-based writes still use the ordinary placement rules.

Each coordinator has its own memory limit, queue and commit schedule. With multiple
coordinators, routing a table's small inserts to one of them can reduce snapshots and
small files. Correctness does not depend on affinity. Other coordinators and direct appends
can commit concurrently. There is no global order across clients or automatic replay on
failover.

### Measuring a workload

The [buffered insert benchmark](../bench/writes/buffered.py) starts a temporary warehouse.
For example, to run a coordinator with two workers and a concurrent reader, install
`pyiceberg[pyarrow]` and run the following from the checkout.

```sh
python bench/writes/buffered.py /path/to/lakeserve --mode cluster \
  --format arrow --wide --rows 10000 --clients 16 --requests 18 \
  --wait-ms 500 --batch-statements 16 --verify-iceberg
```

The benchmark prebuilds the requests and times the writes through the last reply.
`--wide` uses a random 96-byte string and a random integer key. Omit it for a short
string derived from the row ID. Pass `--no-reader` to isolate inserts. With
`--rate`, compare the latency from each scheduled arrival (`scheduled`) with that from
the actual send (`inserts`). A growing gap means the clients are falling behind.

Check commits, file sizes and the size of the latest metadata file alongside throughput.
A high rate of small commits creates snapshot history even on a table that fits in memory.
Repeat with a longer run and the table's intended [maintenance](maintenance.md) policy.
Compare the automatic policy against `--write-bytes 0` on the same binary, including
sparse traffic and full batches. Use `--commit-size` and `--interval-ms` for a different
server threshold or interval on both runs. For an explicit table cadence, use
`--write-bytes 33554432 --wait-ms 2000`. The output includes median file size and
the cumulative times of separate writers and publication.

The benchmark runs all processes on one host and `--maintained` applies file pressure
without running a compactor.

For wide text or binary values, repeat the Arrow test with `--bytes-per-encoder 2097152`.
This sets the experimental table property `write.parquet.bytes-per-encoder`. The default
uses the row count alone. When all encoders are busy, the writer can start another for
each 2 MiB of top-level text and binary input in this example, subject to the existing
CPU limit and a minimum of four times the fixed memory cost per row group. This applies
to unordered, unpartitioned writes. It can improve throughput at the cost of more
row groups per file and more work for scans. Compare `row_groups` with
`--verify-iceberg` and measure representative reads before opting in.

For a live maintenance test, run `python bench/writes/pressure.py /path/to/lakeserve`
with NumPy and `pyiceberg[pyarrow]` installed. It starts a coordinator and two workers,
creates a table with deliberately low file thresholds and keeps eight clients writing
while another reads. It times inserts including retries of explicit backlog refusals.
It checks each row in the snapshot that acknowledged it and in the final table after
compaction. Pass `--staged` to force multi-job snapshots during compactions. The file
thresholds in this test are for triggering pressure quickly.

To see how throughput changes as the table accumulates snapshots, run a longer test on
one table. This example keeps one request outstanding per client, with enough clients to
trigger the batch by count. It checks every row ID against its acknowledged snapshot.

```sh
python bench/writes/buffered.py /path/to/lakeserve --mode cluster \
  --rows 64 --clients 16 --requests 400 --batch-statements 16 \
  --wait-ms 500 --window-commits 100 --no-reader --verify-iceberg
```

The `windows` intervals start at the beginning of the run and then at the end of the previous
window. A snapshot counts when its last client receives a reply. The last window can be
shorter. To isolate directory listing costs, repeat with `--extra-metadata-files 3000`.
This adds unrelated empty files to the temporary metadata directory before the timer starts.
It leaves snapshot history and the live data layout alone.

## When an insert is refused

An insert that the server cannot take now fails with a retryable error, and the client should retry
after the delay it is given:

| Cause | Spark Connect | PostgreSQL | HTTP |
|---|---|---|---|
| The rows waiting over all tables would exceed `insert.buffer_size` (256 MiB) | `UNAVAILABLE` | `53300` | `503` with `Retry-After` |
| This table's buffered rows would exceed `lakeserve.ingest.buffer-bytes` | `UNAVAILABLE` | `53300` | `503` with `Retry-After` |
| The table is [maintained](maintenance.md) and a partition's mergeable file count reaches `lakeserve.maintenance.reject-inserts-files` | `UNAVAILABLE` | `53300` | `503` with `Retry-After` |
| Other commits exhausted the Iceberg retries and the server confirmed this buffered append did not publish | `UNAVAILABLE` | `40001` | `503` with `Retry-After` |
| The server is stopping | `UNAVAILABLE` | `53300` | `503` |

Before a maintained table reaches that point, from `lakeserve.maintenance.slow-inserts-files`
small files in a partition, its commits are spaced further apart, by up to
`lakeserve.maintenance.slow-inserts-max-delay-ms`, so that more rows go into each file. This
extra spacing still applies when a size or count trigger fires, even with no table wait. Only tables
that set `lakeserve.maintenance.enabled = true` incur file pressure. `lakeserve start` sets it
on tables it creates. On a cluster, enable [maintenance](maintenance.md) or arrange for
compaction elsewhere before relying on these thresholds.

Pressure uses the same manifest counts as maintenance. It is advisory. A cold or failed
lookup permits an insert while the server refreshes its counts in the background. The
server rechecks a known backlog, sharing a read across overlapping checks. Groups already
accepted can still commit. Memory limits apply independently of maintenance.

## Failures and restarts

The server does not journal waiting rows. If the connection is lost before the answer arrives,
the statement may already have committed, or may still commit. Retrying can duplicate its rows.

- **Concurrent metadata updates** can exhaust the table's Iceberg `commit.retry.*`
  budget. When the server confirms the buffered snapshot was never published, it
  reports a serialization failure (PostgreSQL `40001`, HTTP `503` with `Retry-After`,
  Spark Connect `UNAVAILABLE`). A client may retry those statements after the delay.
  A lost response or unknown outcome does not establish that a retry is safe.
- **A failed commit** fails every statement in it with the same error, and none of their rows are
  in the table. A commit whose state is unknown fails them all with `commit state unknown` (see
  [consistency](consistency.md#failed-writes)).
- **A table dropped or replaced** while rows wait for it fails those statements as if the table
  did not exist (`TABLE_OR_VIEW_NOT_FOUND`, PostgreSQL `42P01`, HTTP `404`): rows are committed
  only to the table, by its UUID, that the statement saw.
- **A server that stops** (SIGINT or SIGTERM) stops taking inserts and flushes waiting groups
  without waiting for their timers. Commits still need an admission slot and can fail. The
  server gives requests up to `spark.shutdown_grace_secs` to finish. A lost response leaves
  the outcome uncertain.
- **A server that crashes** loses uncommitted rows. A statement whose snapshot was published
  remains in the table, whether or not the client received its answer.
- **A table writer that exits unexpectedly** leaves the active group's commit state unknown.
  The server refuses groups that were still queued for that writer. The next insert can
  start a new writer. The server never replays the old groups.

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
| `insert.interval_ms` | `500` | Spacing for small groups and maximum automatic collection window. |
| `insert.commit_size` | `64 MiB` | Input bytes that start a writer before the interval ends. |
| `insert.buffer_size` | `256 MiB` | Budget for buffered input and prepared file descriptions across all tables. |
| `lakeserve.async_insert` (session) | `true` | Whether the session's inserts are buffered. |

Use the [insert metrics](monitoring.md#inserts) to distinguish time waiting for a batch
from time spent committing it, and refusals due to a table's limits from server pressure.
