# Inserting rows

Small, frequent inserts are cheap on Lakeserve. A server holds the rows of `INSERT ... VALUES`
statements and of `POST /v1/ingest` requests for each table for a short while, and commits the
rows of all of them that arrive meanwhile as one Iceberg snapshot. Each statement is answered
once its rows are committed, with its own row count; a client never sees a statement succeed
before its rows are in the table.

## What is buffered

An insert is buffered when all of these hold:

- it appends to an existing Iceberg table of a catalog, or to a table of a source that
  [takes appends](architecture.md#sources-that-take-appends);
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
3. By default the first rows into an idle table commit at once. Subsequent small
   groups usually start `insert.interval_ms` (500 ms) after the previous commit.
   A writer can start sooner once `insert.commit_size` (64 MiB) of fitted rows wait.
   [Adaptive batching](#writing-files-before-publishing) can shorten the interval
   for repeated bursts and let two full writer jobs share a snapshot.
   The ordinary spacing applies to a single client sending small inserts as soon as
   the last one is acknowledged.
   Set `lakeserve.async_insert = false` for a client that wants to commit each
   statement immediately instead of batching.
   The server uses its own session to write files and publish the snapshot. Each job takes an
   admission place and gives it back before waiting for more rows. Sorting and encoding compete
   for CPU as one query per table, so many tables receiving inserts do not crowd out queries.
4. Every statement in the commit is answered: with its row count when the commit succeeded, or
   with the commit's error when it failed. A session reads its inserted rows as soon as it is
   answered.

A SQL or Spark statement larger than the server or table buffer commits on its own in
the statement's session under ordinary admission and the same check for file backlog.
For those statements the insert budget starts at fitted rows. Their input and
execution before fitting use the ordinary query path.
An HTTP upload must fit the server limit. A single upload can exceed its table's share
when the table holds no other input. If its fitted rows exceed that share, they commit
directly and keep their server reservation until the commit ends.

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

| Table property | When unset | Meaning |
|---|---|---|
| `lakeserve.ingest.batch-wait-ms` | Server spacing | Wait from the oldest waiting statement, including the first after idle. Zero allows an immediate commit. |
| `lakeserve.ingest.write-bytes` | Server policy | Start writing files at this many fitted Arrow bytes. Zero keeps writing and publishing in one job. |
| `lakeserve.ingest.batch-bytes` | See below | Publish early at this many fitted Arrow bytes across the snapshot. |
| `lakeserve.ingest.batch-statements` | No count trigger | Commit early at this many statements, including HTTP requests. |
| `lakeserve.ingest.buffer-bytes` | `insert.buffer_size` | Limit concurrent input to this table, including uploads, checks, running writes and retained writer output. The server limit still applies across all tables. This reserves no space in advance. |

Values are decimal integers. Only the wait and `write-bytes` may be zero. An invalid value fails a buffered
insert before it enters the queue. The server reads these properties when it resolves the
table for an insert. Changes made with `ALTER TABLE ... SET TBLPROPERTIES` apply as soon as
the new properties are seen. A change to the effective policy, qualified name or schema
starts a separate group and lets the older group drain first. A batch already waiting
keeps its policy.

The byte and statement counts trigger a commit as soon as one can start. A burst that arrives
during a commit can exceed either trigger. The server keeps each statement whole. A smaller
table buffer lowers the writer threshold to fit. With early writing, a snapshot can span
more input than the table buffer holds at once. The batching thresholds count the Arrow arrays retained after
the statement fits the table. Columns and batches in a statement often share buffers,
especially with Arrow IPC. Each shared allocation counts once at its full capacity, even
when only a slice is retained. Compression, partitioning and writer parallelism determine
the sizes and number of Parquet files.

### Writing files before publishing

**Adaptive batching is on by default.** Set `insert.adaptive = false` in the
server configuration or `LAKESERVE_INSERT__ADAPTIVE=false` in its environment
to restore the ordinary interval and one job per snapshot. Explicit table
triggers take precedence. To choose a fixed cadence for one table, set a positive
`lakeserve.ingest.write-bytes`. Combining jobs can reduce snapshot count and
delay the first group's reply.

Each coordinator collects compatible inserts for a table in order. With early writing,
the server can prepare several groups of Parquet files for one snapshot.
Each writer returns file descriptions, statistics and a count of
the rows written. The server releases the input rows, keeps credit for the writer output
and replies, and publishes through the same Iceberg commit as an ordinary insert. The
catalog remains the authority. Readers see none of the new files through Iceberg until
publication succeeds. Each caller then receives the same snapshot ID and its own row
count. A failed writer fails every insert in this publication.

When collecting statistics on an empty table, all writers in the first
snapshot use the first writer's sampling rate so their frequency counts can
be merged. On later appends the table's existing statistics supply that rate.

Prepared files must still match the table UUID, schema, default partition spec
and sort order when published. A compatible concurrent append can commit in
the meantime. The coordinator rechecks write restrictions on each current
metadata version it uses to commit. Iceberg REST has no atomic requirement on
arbitrary table properties. When enabling write-audit-publish, drain writers
first to avoid racing a submission already in progress.

Each table without explicit flush triggers has its own clock. Adaptive batching
keeps the first commit after idle immediate. With an interval over 100 ms, a
group of clients sending more work together after each reply can finish sooner.

The coordinator looks for two consecutive partial groups on the same table,
schema and policy. In each group, the first statement must arrive within
10 ms of the preceding commit and the last within 50 ms. The earlier group
must contain multiple statements and commit successfully. Once the repeat
reaches the earlier statement count and fitted byte count, the coordinator
can commit after 50 ms of silence. This requires no other outstanding input
for this table, less than half of both buffer budgets in use and no maintenance
delay. A later arrival can fall into the next snapshot. Check file counts
as well as latency.

**Full writers never wait for more input in automatic mode.** Two jobs can
share a snapshot only when each ends with a statement large enough to start
a writer on its own. A stream of smaller statements can cross the byte
threshold while more rows are arriving. Keeping those groups on the ordinary
write path avoids cutting another file in the middle of the stream.

If rows arrived during the previous commit and less than half the publication
window has elapsed, the coordinator can write files separately. A backlog at
twice the trigger uses one job. The window starts at half the server interval.
Frequent arrivals increase it by half. Long gaps between both arrivals and
commits halve it. It stays between 50 ms and the server interval, or at the
interval if shorter.

After writing, the coordinator can include one more compatible job already
in the queue. It estimates the input needed to reach the Iceberg target
(`write.target-file-size-bytes`, normally 512 MiB) from the fitted bytes and
the encoded bytes per file. For example, 32 MiB of input producing two 10 MiB
files in separate partitions suggests about 51 MiB of input for a 16 MiB
target. The writer threshold is the floor. Growth stops at twice that threshold
or half the table budget. If any partition already spans files or a file
reached the writer's 75% close threshold, the ordinary threshold applies.

The queued job must reach this size and leave room for another writer in both
buffers. Its estimated write time must fit both the remaining window and the
preceding staged publication time. Only a successful publication passes its
timing to a compatible group already waiting behind it. Otherwise the coordinator
publishes immediately and leaves queued rows together for the next snapshot.
The estimate excludes admission and can be wrong when the input or load changes.
No catalog history is read.

Table settings take precedence even when `insert.adaptive = false`.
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
set. Without an explicit wait, the server interval bounds the window from the
oldest statement, including the first statement after idle. A configured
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
a partitioned write can create many files. Under file pressure the coordinator waits
for the publication triggers and produces a single larger job. A longer window can save catalog requests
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

The coordinator validates rows and groups them by table UUID across protocols.
It owns admission, the buffered rows, snapshot publication, producer checkpoints
and client replies. File production runs through the same job runner as other
writes.

To let workers write files for buffered jobs of at least 8 MiB, set the
following in the server configuration. The buffer uses a server session.
Changing a client session does not change that session.

```toml
[session.lakeserve.distributed]
buffered_write_min_size = 8388608
```

Use this only when every worker can write to the same warehouse with the same
permissions. This includes the table's data location if it is separate. A local
path must refer to the same shared mount everywhere. Leave the setting unset to keep all
buffered writes local. Jobs also stay local if the coordinator has no
compatible worker or if the fitted input cannot be replayed as one
in-memory scan partition.

A lone job stays on the coordinator. As concurrent work fills the coordinator,
it can send eligible jobs to workers. Placement leaves one coordinator core
for input and publication where possible, and compares the number of local
jobs per remaining core with the number of running tasks per worker core.
A worker with less work per core gets preference.

One worker pulls a job's Arrow batches over the mesh, runs the planned
partitioning, sorting, encoding and upload, and returns file information.
Concurrent jobs for different tables can use different workers. A single
job keeps its planned writer count. Adding workers does not split one
table's buffer or create extra files per worker. A single busy table still
writes one job at a time.

For small, unsorted appends to unpartitioned tables, the writer can also
sample the input to choose Parquet compression. This is possible when a
single writer can handle the job regardless of the compression ratio.
The writer reserves up to 16 MiB to hold batches for sampling. If it
cannot reserve the space, it streams the batches using the table's codec.
When planning needs the sample to choose a layout, the coordinator still
takes it before placement.

The coordinator's [`mesh.compression`](configuration.md#mesh) controls compression
of the batches it sends to a writer. It defaults to `none`. On a bandwidth-limited
link, try `lz4` or `zstd` for repetitive data. Compression costs coordinator CPU
and can slow down inserts on a fast link or with poorly compressible values.
Workers can use a different setting for their outgoing batches. Parquet compression
is a [separate choice](iceberg.md#buffered-writes).

Check the insert rate, latency,
file sizes and snapshots per table before enabling this for a workload.
Faster writers can drain a queue sooner, leaving fewer rows for each file
and snapshot. Use the [table batching settings](#batching-by-table) to
control how long to collect rows and when to publish.

The coordinator keeps the input until the job finishes. If the worker is lost,
the task can start over once on another worker. Partial attempts cannot publish.
Files written just before a worker dies can be left for orphan cleanup.
The coordinator alone commits the resulting files and acknowledges the
requests after the Iceberg commit succeeds.

Each coordinator has its own memory limit, queue and commit schedule. With multiple
coordinators, routing a table's small inserts to one of them can reduce snapshots and
small files. Correctness does not depend on affinity. Other coordinators and direct appends
can commit concurrently. There is no global order across clients or automatic replay on
failover.

### Choosing a publication window

Start with the default and measure both replies and Iceberg maintenance. A longer
window helps when there are enough independent requests to form multiple writer
jobs and the catalog or retained snapshot history is costly. Writers for one
buffered snapshot run in order. A writer can encode and upload several files in
parallel. While a publication is in progress the coordinator can accept more
rows within the buffer limit.

For example, 256 MiB/s of fitted input at one coordinator fills a 64 MiB writer
about four times per second. A one-second window could publish four such groups,
a two-second window eight. At 64 requests/s, the two-second case alone needs
about 128 requests in flight, plus room for the last write and the catalog commit.
Even one snapshot every two seconds produces 43,200 snapshots per day. Plan for
[snapshot expiration](maintenance.md) and check file counts separately.

Compare the rate of successful commits, files per commit, refusals and p95 reply
time under the same offered load. If latency exceeds the client's budget, shorten
the window or set `lakeserve.ingest.write-bytes` to zero and unset any explicit wait.
Turning off `insert.adaptive` leaves explicit table policies in
effect. Already published snapshots need no conversion.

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
string derived from the row ID. `--body-bytes` chooses the length of the Arrow string,
using 64 log templates with a unique suffix or random text with `--wide`. Pass
`--no-reader` to isolate inserts. Add `--producer` to use one producer per client
and replay each client's last successful request outside the timing interval.

For a paced load, this example schedules 64 requests per second. Each has 4 MiB
of uncompressed column values and string offsets. Allow about 2.25 GiB of client
memory for the payloads alone.

```sh
python bench/writes/buffered.py /path/to/lakeserve --format arrow \
  --clients 192 --requests 3 --rows 4096 --body-bytes 1008 --rate 64 \
  --write-bytes 67108864 --wait-ms 2000 --verify-iceberg
```

The schedule runs independently of replies. Any free connection can take the next
request. Check `peak_in_flight` against the client count and `send_lag` for time
spent waiting to send. Compare latency from scheduled arrival (`scheduled`) with
latency from actual send (`inserts`). The driver replaces sockets idle for
15 seconds or longer before sending the next request. It reports the count in
`idle_reconnects` and includes reconnect time in `send_lag`. It never replays a
failed send. If the clients fall behind, increase their number or report the lower
achieved rate. `last_send_s` excludes the final drain.
`files_per_snapshot` counts snapshots by number of data files. Pass
`--window-commits 1` to see each snapshot's row and file counts, last reply
time and latency percentiles. Reply times include the work to publish.

To replay changing rates and bursts, pass `--schedule arrivals.json` in place of
`--rate` and `--requests`. The file is a JSON array of arrival times in seconds
from the start. For example, `[0, 0, 0.1, 1.5]` schedules two requests together,
one at 100 ms and one at 1.5 seconds. Replaying the same file with different
`--clients` changes the number of available connections and keeps the input fixed.

Check commits, file sizes and the size of the latest metadata file alongside throughput.
A high rate of small commits creates snapshot history even on a table that fits in memory.
Repeat with a longer run and the table's intended [maintenance](maintenance.md) policy.

By default a refused insert fails the benchmark. To measure overload, add
`--count-refusals`. It counts HTTP 503 responses with retry advice, keeps sending
without retries, and enables `--verify-iceberg` to check that refused rows are
absent. Admission can refuse a request before reading the body. The driver drops
the socket after a counted refusal, including on older servers that may omit
`Connection: close`. Opening the connection for the next request counts toward
send lag. `accepted` and `refused` count requests. `input_bytes` covers all payloads
and `accepted_bytes` covers successful ones. Row rates and insert latency count
successes only. `refusal_latency` measures refused requests separately. Send lag
and peak concurrency include all requests.

To measure the effect of adaptive batching, run the paced example twice,
replacing both `--write-bytes 67108864` and `--wait-ms 2000` with `--adaptive` on
one run and `--no-adaptive` on the other. Omit table triggers in both runs so that
the server policy applies. Include sparse traffic and full batches. Use
`--commit-size` and `--interval-ms` for a different server threshold or interval
on both runs. For an explicit table cadence, use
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
| The combined insert reservations would exceed the server budget | `UNAVAILABLE` | `53300` | `503` with `Retry-After` |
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
the statement may already have committed, or may still commit. Retrying can duplicate its
rows unless you used [producer retries](#producer-retries) on the original HTTP request.
With a producer, resend the pending batch unchanged even after an unknown outcome.

- **Concurrent metadata updates** can exhaust the table's Iceberg `commit.retry.*`
  budget. When the server confirms the buffered snapshot was never published, it
  reports a serialization failure (PostgreSQL `40001`, HTTP `503` with `Retry-After`,
  Spark Connect `UNAVAILABLE`). A client may retry those statements after the delay.
  Without a producer, a lost response or unknown outcome does not establish that a retry is safe.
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
- **A server that crashes** loses waiting rows. Files uploaded before a crash can
  become [orphans](maintenance.md) if the catalog never commits them. A statement
  whose snapshot was published remains in the table, whether or not the client
  received its answer.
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
- The body on the wire, its contents after gzip, the decoded Arrow batches and the fitted
  rows must each fit the [server budget](#upload-memory). For Arrow streams, the same
  limit applies to the sum of the decoded
  buffers across all record and dictionary batches, including buffers compressed with LZ4 or Zstd.
  A dictionary delta is charged for the dictionary it rebuilds, not just the new values it sends.
- The answer comes once the rows are committed: their count, and the snapshot that holds them
  (`null` for a body with no rows).

| Status | When |
|---|---|
| `200` | The rows are committed. |
| `400` | The `table` parameter is missing or not a table name, the body does not decode, or its rows do not fit the table. |
| `404` | The table does not exist, or was dropped or replaced before the rows committed. |
| `408` | No body data arrived for 30 seconds. The request did not enter the queue. |
| `409` | The [producer](#producer-retries) named another table UUID, skipped or reused a sequence, or changed the body of a retry. |
| `413` | One representation of the insert exceeds the server budget. Split the request. |
| `415` | The body's `Content-Type` or `Content-Encoding` is not one of those above. |
| `503` | The insert was refused (see [above](#when-an-insert-is-refused)), or admission refused the request. When the server names a delay, the response has `retry_after_ms` and `Retry-After`. |

Other errors have the shape of [`POST /v1/query`](http-api.md#status-codes)'s, with `session`
`null`: all requests run in one session of the server's own, with the default settings, which
counts once against `spark.max_sessions`. The request passes the same host, origin and
password checks.

### Producer retries

For a feed that needs to survive lost replies, give each ordered stream a stable UUID.
A stream can be a source partition or a worker with a durable input queue. Keep one
batch outstanding per stream. Use separate streams for concurrency. The server supports
this by default. An ordinary POST without a producer still appends on every success.

First look up the table identity and the last committed batch for this stream. Use
a fresh producer for this example. Keep its UUID across reconnects and restarts.

```sh
url='http://127.0.0.1:15080/v1/ingest?table=default.events'
producer=$(uuidgen)
stream="$url&producer=$producer"
curl -fsS "$stream"
```

```json
{"table_uuid":"3cc3fd33-a5e4-4829-979a-17ec872ba644","producer":"f837f9b4-35f1-48c9-bb55-fdd196f13d82","checkpoint":null}
```

Save the returned table UUID with the producer, sequence, body and source position
**before** sending. Start at zero. Here `table_uuid` is the value from the example.

```sh
table_uuid=3cc3fd33-a5e4-4829-979a-17ec872ba644
batch="$stream&table_uuid=$table_uuid&sequence=0"
printf '%s\n' '{"id":1,"kind":"click"}' > batch.jsonl
curl -sS "$batch" -H 'Content-Type: application/x-ndjson' --data-binary @batch.jsonl
```

- A successful POST includes `table_uuid`, `producer` and `sequence` alongside
  `rows` and `snapshot_id`. After success, durably advance the input position and
  increment the unsigned 64-bit sequence by one. Sending identical rows under
  the next sequence appends them again. Batches must contain at least one row.
- On a disconnect, timeout, `503` or unknown commit state, retry **the same POST**.
  Respect `Retry-After` and back off with jitter. Preserve the body bytes (including
  compression), format and content encoding. HTTP chunk boundaries can change.
  A matching retry of the latest committed sequence returns its original row count
  and snapshot ID without writing files. An overlapping attempt may receive `503`.
- GET now returns a `checkpoint` with `sequence`, `rows` and `snapshot_id`. It shows
  committed progress only. An earlier attempt may still publish after the lookup.
  Recover an outstanding request by replaying it. Never infer failure from a missing
  checkpoint, skip an uncertain batch or switch producer IDs to get past an error.
- Stop and reconcile on `409`. Older sequences, gaps and reuse of the latest sequence
  with different input are rejected. Dropping and recreating a table changes its UUID.
  Never silently rebind a pending request to a replacement table. Missing or repeated
  fields give `400`. Older servers reject the extra query parameters.

The checkpoint and files commit in the same Iceberg update. A producer follows
the table's ordinary batching policy. For a single job the coordinator includes
the checkpoint in the existing commit. For a shared snapshot it advances all
checkpoints together. Each producer uses one
reserved `__lakeserve.producer.v1.*` table property, overwritten on each advance.
Up to 1,024 producers can write to a table over its lifetime. Reuse them across
batches. The server refuses new producers at capacity and never evicts a checkpoint.
Snapshot expiration and compaction
leave progress intact, so the original snapshot ID can outlive the snapshot.
Deleting or overwriting rows does not reset progress. Writers must preserve these
properties. Restoring older metadata can rewind progress and requires reconciliation.
This protocol does not deduplicate across producers, sequences or tables.

### Upload memory

Each coordinator shares one insert budget across its tables. It uses the smaller of
`insert.buffer_size` and one quarter of its execution memory. The coordinator reserves
a declared `Content-Length` before receiving the body. For a chunked upload it reserves
space as data arrives, then joins the blocks once under execution admission. An upload
waiting for data yields its execution slot. Decoding and fitting require admission again.

During conversion the larger representation counts against the insert budget.
The smaller one uses temporary space in the same query memory pool. For example,
inflating a 2 MiB upload into an 8 MiB allocation takes 8 MiB of insert budget and
2 MiB of temporary space. When the compressed bytes are released the temporary
charge ends. Uncompressed Arrow batches can keep the original input allocation.
Each distinct allocation counts once per request. Wide JSON tables use smaller
batches to check the decoded size more frequently, even for sparse rows.

Together these reservations can use at most half of execution memory, leaving room
for writers and queries. The gauges cover retained input and output allocations.
Process RSS also includes transport buffers, codec and parser scratch space, the
batch currently being produced, query execution, caches and allocator overhead.

When the next reservation cannot be made, the coordinator returns `503` with a
retry delay before queuing any rows. It can close a connection with an unread body.
For large requests, send `Expect: 100-continue` and wait for the response before
sending the body. This allows the server to refuse the declared length early.
A transport error alone still leaves the [outcome uncertain](#failures-and-restarts).

## Settings and metrics

| Key | Default | Meaning |
|---|---|---|
| `insert.adaptive` | `true` | Adapt to bursts and observed file sizes on busy tables without explicit flush triggers. |
| `insert.interval_ms` | `500` | Spacing for small groups and maximum automatic collection window. |
| `insert.commit_size` | `64 MiB` | Input bytes that start a writer before the interval ends. |
| `insert.buffer_size` | `256 MiB` | Upper bound for [insert reservations](#upload-memory) across all tables, including HTTP uploads and prepared files. |
| `lakeserve.async_insert` (session) | `true` | Whether the session's inserts are buffered. |

Use the [insert metrics](monitoring.md#inserts) to distinguish time waiting for a batch
from time spent committing it, and refusals due to a table's limits from server pressure.
