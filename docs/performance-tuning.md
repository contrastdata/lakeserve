# Performance tuning

Lakeserve sizes parallelism from the cores, distributes joins by cost and reuses what earlier
queries computed, without tuning. [Session settings](sql-settings.md) lists every key.

## Parallelism

Planning starts with one partition per core of the processes that run a query.

- A coordinator without workers uses its own cores.
- A coordinator with workers uses one worker's cores. Workers of a cluster should be alike.
- A query the workers cannot take runs on the coordinator, in its cores.
- Exchanges between workers hash rows into one partition per core of all the workers. Each worker
  scans its share in `lakeserve.distributed.scan_partitions_per_core` (default 4) partitions per
  core.

On a server without a mesh and with at least 128 cores, the planner can lower
the target for a partitioned grouping or a partitioned semi or anti equijoin,
also below a top-K of at most one batch. It adds the row counts available for
unordered local files and in-memory tables before filtering. A scan with
a pushed predicate can still supply its original row count. Other estimates require
`execution.use_row_number_estimates_to_optimize_partitioning`.

An exchange with P inputs and P outputs can have P² pairs. To amortize
the cost of splitting work, the planner budgets about three batches of
input per pair. It rounds up the square root of the input rows divided by
three batch sizes. The budget is a heuristic. A fused aggregate can
subdivide its partitions internally. A top-K over a scan has no exchange,
and reads on all cores. A [repeated query over files](#repeated-queries-over-files)
is also timed with one partition per core, and keeps what is faster.

The planner keeps at least 64 partitions when idle. Narrower plans can
slow down decoding and processing wide rows, even on small inputs. With
the default batch size of 8,192, an idle 192-core server targets 64 partitions
for 100 million rows, 128 for 400 million and 192 for a billion. When it
lowers the target, it also limits it to the query's share of cores at
planning time, keeping at least 32 partitions under load.

The planner sizes the scan and both sides of each exchange together. It
does not change an exchange while it runs. The actual number of scan streams
also depends on file ranges, available row groups, page splitting and load.
Use `EXPLAIN` to check file groups and exchanges. The session setting continues
to show the original target.

The planner can resize grouping without aggregates, counts (including
distinct counts), sums, averages, and numeric or temporal minima and maxima.
Other aggregates keep the original target. Comparing and retaining long
strings can be expensive, and sketches can grow much larger in fewer
partitions. The planner also skips ordered aggregates, null-safe joins and
joins with residual conditions. On incoming rows, a scalar function that
returns anything but a number, a time or a boolean, or a cast or `TRY_CAST`
from or to such a type, keeps the original target: formatting and parsing
strings can cost more per row than the exchange saves. Functions and casts
that make numbers or times, such as a date part or a length, do not. A
function applied only to the final output does not block sizing.

Scalar-only aggregates, full sorts, general joins, explicit repartitions,
ordered or limited sources, unknown input sizes, remote reads and plans that
declare their own scan partitioning keep the original target. Disabling
`datafusion.optimizer.repartition_file_scans` also skips automatic reduction.
The cluster planner still chooses the width of every plan on a mesh.

To force a count, set `execution.default_parallelism` above 0 in the server configuration, set
`datafusion.execution.target_partitions` in the `session` section, or `SET` that key in a session.
Every query then uses that target on the coordinator and the workers.
`RESET` restores the server default. A `repartition(col)` or `REPARTITION` hint
without a count also uses the query's partitions.

Lakeserve accepts `spark.sql.shuffle.partitions` from Spark clients but ignores it.

## Join distribution

On a cluster, a hash join either collects its build side and runs it whole on every worker of its
stage, or exchanges both inputs. A coordinator with workers sets the collected-join thresholds to
128 MiB (`datafusion.optimizer.hash_join_single_partition_threshold`) and 2,000,000 rows
(`..._rows`). The thresholds only propose which joins collect. The coordinator then prices each
join:

- It exchanges a collected join when repeating the build on every extra worker costs more than
  exchanging both inputs. This holds for any build (aggregation, union, join or filtered scan) and
  for right, right semi and right anti joins as well as inner ones.
- It may collect an inner join's build above the thresholds when that is cheaper and the
  estimated hash table fits a per-worker budget. The budget is 1/256 of the smallest memory limit
  the workers report, and never below the byte threshold.
- A selective dimension can also remove groups of a DISTINCT or grouping on its join keys before
  they are grouped.
- A stage repeats an inner join's smaller input. When the probe side cannot be split in the
  join's stage, as when it reads an exchange, the stage splits the build side and runs the probe
  side whole on every worker only if the probe side reads no more bytes than the build side.
  Otherwise the probe side's scans are split between the workers below the join. Joins that keep
  their build side's rows (left, semi, anti), and builds that every worker would compute
  differently, still split the build side.

Pricing uses estimates. With `lakeserve.distributed.adaptive_join_distribution` (on), a large
partitioned inner or right semi join evaluates its build side first and collects it if its rows
are small. A build that aggregates, sorts or windows is evaluated first only if its estimate is
within the caps. `EXPLAIN ANALYZE` reports adapted joins under "Join pruning".

Keys: [joins: distribution](sql-settings.md#joins-distribution).

## Small queries on a cluster

A query whose scans decode at most `lakeserve.distributed.single_worker_threshold` (128 MiB) can
run whole on one worker, which saves starting tasks on every worker and gathering their partial
results. The stages of larger queries read each file range on the worker that owns it, which then
caches it, so the one worker of a small query would read the ranges other workers cache from
object storage.

The coordinator records which workers read each column of each file range, and times the tasks it
runs on each worker. For a query or stage small enough for one worker it compares running it whole
on one worker, which reads the ranges it holds and fetches the rest, with spreading it over the
owners of its ranges. When weighing a whole query, the coordinator counts a join input that the
stage reads in full once for each worker running the stage. A stage that splits files between
workers repeats that input only on workers with a share of the files. A stage with a single
range or a single nonempty bucket group cannot add a copy, so it keeps its ordinary estimate.
A stage that reads a hash exchange repeats the input on all workers.

Work spread over several workers waits for the slowest of them. The coordinator estimates this
wait from the waits that recent tasks on each worker met, scaled by the tasks it runs now against
those it ran on average. A task counts as having waited only as far as other tasks ran beside it.
A task that ran alone and took longer than estimated, such as a whole query's joins, waited for
nothing. The coordinator also counts the core time each task takes from other tasks running there.

Two queries that read the same columns can take very different amounts of CPU. For example,
hashing strings can cost more than counting them. For a scan with several independent ranges,
the coordinator can raise its estimate using recent executions of the same filters, projections
and aggregates. A limit, an ordered or bucketed scan, a join or a hash exchange disqualifies
the plan.

The coordinator uses these costs when a scan can use spare workers without making short queries
wait. It checks outstanding tasks and counts queries from placement through the end of their
result streams. If queries overlap, it discards their samples and waits until five seconds
after the last one ends to use learned costs again. This covers gaps in bursts even when the
workers look idle at placement. Queries keep running with the ordinary estimates from bytes,
locality and queues, which can still favor spreading a scan over workers holding its ranges.
An isolated query can use several workers without starting that five-second window.

When one worker runs the entire query successfully, its final message can report elapsed time
and the time the query's tasks spent running in CPU slots. This excludes waiting for slots and
work attributed to other queries. It estimates CPU use because a task can be descheduled while
holding a slot. With CPU slots off, the coordinator keeps its usual estimate. It also ignores
a sample if the worker reports work from other coordinators at the start or end of the task.

After two samples the coordinator uses the lower CPU cost, provided both averaged
at least one busy core. With peer reads, an expensive expression can justify splitting
sooner. From the first sample it subtracts one core for the full elapsed time and counts
half the remaining CPU time. A second whole execution supersedes this estimate. Both
estimates expire after two minutes and apply only to the same work on the same columns
and ranges. The extra CPU must cover opening the scan on new workers. After a split,
the coordinator still weighs current locality, task startup, queues and fetching data.

Workers on one host can share local file pages through the operating system's page cache.
After two confirming CPU samples, the coordinator can use this estimate when the scan has
more independent ranges than any one worker has cores. Otherwise one worker may already
start all ranges at once. If all workers advertise the same IP address or all use loopback,
the coordinator prices the largest fraction of each range's columns read by one worker as
local reads on all of them. While spreading depends on that estimate, the split adds no
worker cache hints for other expressions or periods of load. Savings still count toward
an ordinary switch, which records readers as usual. Unread data, starting tasks and
gathering results still count. Other stores keep the usual costs.

Spreading a query can save time on an idle cluster when several workers hold different parts of
its input. On a busy cluster the extra wait can outweigh that saving. A query that runs whole goes
to the worker where it is expected to finish first. A worker that holds its ranges is preferred
unless it waits longer than another takes to fetch them. Of several workers that hold them, the
least busy is preferred. Data that no worker has read is read whole by the worker that owns most
of it, which then holds it. A query keeps the way it runs until the other, once its data is warm,
would have saved as much as its first, colder run costs. For joins that repeat scans, spreading
the query can leave a busy worker doing most of the work. The coordinator also considers sending
a whole run to a less busy worker. It does so once the time that worker could have saved with
warm data covers the extra cost of fetching it.
`lakeserve.distributed.spread_by_cost = false` keeps every such query whole.

Workers also read one another's caches (`lakeserve.distributed.peer_cache_reads`, on by default).
With each task the coordinator sends the owners of the ranges it reads; a worker that misses a
block of a range another worker owns asks the owner for it over the mesh, and the owner reads it
through its own cache, fetching it from object storage once if it does not hold it. The owner
first answers whether it holds the bytes or must fetch them. The reader keeps a block only when it
reads the same block from a peer a second time lately, so a range read once is cached once in the
cluster, and one that a worker reads again is also cached where it is read. Both the reader and the
owner are recorded as readers of the range. The coordinator separately remembers which
worker opened the file. When an owner first scans a file whose columns it served, it
can ask that reader for cached slices such as the footer. The reader declines a miss
immediately, so the owner can fetch it directly.

A worker that opens a file for the first time, which no worker is known to have read, asks the
coordinator that planned the scan for the footer, over connections of their own to its mesh port.
The coordinator answers with what planning left in its disk block cache and never fetches for a
worker: what it does not hold, or does not send in time, comes from object storage. It is not
asked for files of a store that the query reads with credentials of its own.

An owner that would make a read wait, because it neither holds the bytes nor can start fetching
them at once, or because it serves as many peers' reads as it may, declines it, and the worker
fetches the bytes from object storage itself without waiting. Otherwise a read is due as soon as
a typical object storage request (at the median latency measured lately) would bring the bytes,
or, when the owner must fetch them first, as soon as all but the slowest twentieth of such
requests would. Past that, the worker asks object storage as well and takes whichever answers first.
An owner that fails, or loses such a race, is left alone for a while. With peer reads, the cost
of running small work on a worker that does not hold its ranges is that of reading them from their
owners, so a busy owner hands work to an idle worker more readily, and the owner pays for serving
it as core time taken from its own tasks. Peer reads are costed only for files of S3 stores, when
every worker keeps a disk cache.

Workers report recent cache costs over ten seconds. Each rate needs at least eight
observations. One in 64 immediate reads is sampled, including files served from the
OS page cache. Blocking reads include the time waiting for a blocking thread. On
Linux, the CPU estimate for serving a peer covers polling the cache read, excluding
time asleep, work on other threads and network transport. The estimate includes at least
the default serving cost of one core per 8 GB/s. A missing rate uses the prior for
that path. A nondefault `dynamic_scans_prior_rate` takes precedence over local rates.
A change to either `dynamic_scans_cold_us` or
`dynamic_scans_cold_percent` keeps the configured prices.

## Repeated queries

A server keeps the optimized logical plan of a query that reads tables, or files by their paths,
such as `` parquet.`/data/*.parquet` `` or `read_parquet(...)`, when it runs for the second time,
and takes it when an equal query comes again (`lakeserve.optimizer.keep_plans.enabled`, on by
default). Over a table of a hundred columns that saves a few milliseconds a run. Sessions share a
plan if they have the same user, settings, time zone and current database.

The rows are always those of the tables and files as they are. Each run asks the catalog for the
tables as its own session, which must have access to them, and plans anew if a commit changed one;
`lakeserve.max_staleness_secs` applies as it does without a kept plan. It reads the schema of the
files again, plans anew if it is another, and lists the files itself. Plans that no query takes for
ten minutes are dropped, and so are the least used past 1/64 of the server's memory, at least 32 MiB
and at most 256 MiB. Physical plans, below, may take as much again. A very large query, such as one
with thousands of literals, is planned each time.

Queries that differ only in the constants of their conditions, as those of an application or of a
dashboard with a filter do, share an optimized plan from the third one on
(`lakeserve.optimizer.keep_plans.templates`, on by default). Each puts its own constants into the
plan, and decides by them which files it reads and how it joins, as a query planned from the start
does. This holds for numbers, strings, dates and timestamps that a `WHERE`, `ON` or `HAVING`
compares a value with by `=`, `<>`, `<`, `>`, `BETWEEN` or `IN`; an `IN` list of another length, a
`LIKE` pattern or a `LIMIT` makes another query. Queries for which the optimizer makes more of the
constants, such as one pass over a table for aggregates of several ranges of it, are planned one by
one.

A single-process server also keeps the physical plan of a query that ran before, from which each further run
takes a copy of its own (`lakeserve.optimizer.keep_plans.physical`, on by default). It holds as long
as the files, their statistics and the [query history](configuration.md) say the same: when a file is
added, replaced or removed, or a run taught the server more about the data, the query is planned
once more. A plan with an operator that cannot be copied is planned each time.

Such a query also finds out by itself how many partitions suit it, where the planner gives a
[reduction](#parallelism) fewer than there are cores. While no other query runs, its runs take turns
between the planner's number and one per core, twice each. It then keeps the planner's number
unless one per core was at least 5% faster, and times the other way again every 32 runs. After a run
with one per core failed, the query is not tried so again. `EXPLAIN` shows the planner's number.
Setting `datafusion.execution.target_partitions`, or turning
`lakeserve.optimizer.keep_plans.physical` off, makes every run use the same number.

These queries are planned each time:

- those that read a view, a temporary view or a metadata table such as `t.snapshots`;
- those that read a table with storage credentials of its own or that its catalog vended;
- those that call `now()`, `current_date`, `rand()` or another function whose value changes;
- samples, `PIVOT`, recursive `WITH`, `IDENTIFIER(...)` and time travel;
- those whose paths are URLs with a query or a password, which may be secret.

## Common table expressions read more than once

A query that reads a `WITH` table in several places computes it once when its body ends in an
aggregation, a `DISTINCT`, windows over one, or a union of these
(`lakeserve.optimizer.materialize_ctes`, on by default). Each reference reads the rows of that one
computation, which the body reads within the filters of all its references: a query that compares
the totals of two years reads the sales of both years once.

A body is planned again at each reference instead when:

- the query reads it once, or every reference reads the same rows: identical copies are computed
  once anyway (`lakeserve.reuse.shared_subplans`);
- a reference filters on a value the body computes, such as `total > 0`, rather than on a column
  it groups by. Through the joins between references, each copy may read far fewer rows than the
  whole body would.

`EXPLAIN` shows a CTE computed once as `MaterializedCteExec`, with `MaterializedCteScanExec` at
each reference. On a cluster, its body runs first as a query of its own, split between the workers,
and its rows stand in for its scans. A body that reads a scalar subquery waits for the subquery. A
body whose rows pass `lakeserve.distributed.repeated_parts_max_bytes` is not evaluated first: the
coordinator computes that CTE as the query runs.

## Aggregates over the same rows

A query that computes several totals of the same tables under different filters, as a dashboard
that counts one table for several periods does, reads the tables once
(`lakeserve.optimizer.fuse_scalar_aggregates`, on by default). It applies to aggregates without a
`GROUP BY` that are scalar subqueries of one `SELECT` list, or subqueries joined without a
condition. They must read the same tables, joined alike. The one scan reads the rows that any of
them needs, and each function counts only its own.

Aggregates stay apart when:

- their filters are on different columns, so that each may skip files the others read;
- they have more than 16 different filters;
- one is `COUNT(DISTINCT ...)`, or another distinct aggregate, of a column that the table's
  statistics do not count at most 65,536 values of;
- one is a `COUNT`, `MIN` or `MAX` of a whole table, which statistics may answer;
- a filter or an argument could fail on the rows of another, such as a division.

`EXPLAIN` shows one aggregation whose functions have a `FILTER`.

## Filters on small tables

While planning, Lakeserve runs the filters of Iceberg tables of at most
`lakeserve.optimizer.filter_sample_max_rows` rows (262,144 by default) and estimates joins from the
rows they keep. Tables with deletes are left out, and so are queries that read one table without
grouping or sorting it, for which nothing is estimated.

It also passes what it finds on to other small tables. If a filter keeps the weeks 156 to 208 of a
calendar, and an inner join holds another small table's week equal to it, the other table is read
with `week >= 156 AND week <= 208` too. That happens when the range spans at most 1/32 of the
values the other table would read, as a year of a long calendar does. `EXPLAIN` shows the added filter as a predicate of the scan.

`SET lakeserve.optimizer.filter_sample_max_rows = 0` turns both off.

## Bucketed tables and window limits

- **Bucket-aware joins** (`lakeserve.optimizer.bucket_aware_joins`) read each bucket of a table
  partitioned by `bucket(n, column)` in a partition of its own. With workers, each worker reads
  whole buckets. If a few large buckets leave too little parallelism, turn it off:
  `SET lakeserve.optimizer.bucket_aware_joins = false`.
- **Window group limits** (`lakeserve.optimizer.window_group_limit`) drop rows that cannot be
  among the first K of their window partition, on workers too. A task does this only while the
  query's memory is less than half used.

See [optimizer rules](sql-settings.md#optimizer-rules) and
[group and window limits](sql-settings.md#group-and-window-limits).

## Reuse of computed results

By default a session reuses the complete result of an earlier query over the same data, even
one from another session, and hash joins reuse recurring build tables. Reuse of parts of plans is
opt-in. Keys: [reuse of results](sql-settings.md#reuse-of-results).

| To | Set |
|---|---|
| Stop reusing join builds, keep results | `lakeserve.reuse.join_builds = false` |
| Turn off all reuse for a session | `lakeserve.reuse.enabled = false` |
| Turn off all reuse for every session | `LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED=false`, or `enabled = false` under `[session.lakeserve.reuse]`, then restart |
| Keep nothing on a server | `memory.reuse_fraction = 0` |

For the fullest reuse:

```toml
[memory]
reuse_fraction = 0.125

[session.lakeserve.reuse]
subplans = true
join_builds = true
rows_max_size = 67108864
```

### What is kept

| Setting (default) | What is kept and taken |
|---|---|
| `lakeserve.reuse.rows` (`true`) | The rows a query returns, up to `lakeserve.reuse.rows_max_size` bytes (8 MiB). The same query over the same data then runs nothing. |
| `lakeserve.reuse.subplans` (`false`) | Rows of plan parts (aggregations, a stage's output on a worker, a filter, limit or top-N over them), each up to `lakeserve.reuse.subplans_max_size` bytes (16 MiB). A query that differs only above a kept part runs only what differs. With `lakeserve.reuse.join_builds = true`, a join's build table is kept instead of its input rows. |
| `lakeserve.reuse.join_builds` (`auto`) | Hash join build tables, all partitions together, up to `lakeserve.reuse.join_builds_max_size` bytes (256 MiB). A join that spills keeps none. `false` opts out, `true` offers eligible builds on first execution, `auto` admits recurring ones. Workers keep them even with `subplans` off. |

Each size is also capped at a quarter of what the server may keep in all. On a server that may
keep less than 1 GiB, no 256 MiB table is kept. A part at the top of the plan, or under nodes that
only name, reorder or drop columns, counts against the larger of the two row sizes, with all its
columns.

### Join builds

In `auto` mode the server tracks up to 4,096 build fingerprints, each for five minutes after
its last lookup. It normally offers a build on its third execution, or its second when other
builds of similar size recur. A changed probe side can use the same build. A change to the
build's Iceberg inputs makes a new one. The coordinator can send an eligible single-worker query
to a worker that holds its build.

`lakeserve_reuse_bytes` counts builds in a compact form. A query that uses one decodes it in its
own execution memory. A partitioned join that cannot restore every partition reads its build
input again.

### Join pruning keys

With join pruning on (`lakeserve.distributed.join_pruning`) and an explicit
`lakeserve.reuse.join_builds = true`, the coordinator also reuses a deterministic build's pruning
keys across queries, keyed by the build plan, input files and deletes, schema and join keys. Each
query still tests its own probe files. Builds that depend on another join's filter, and
evaluations that stop early, are not reused. It uses the reuse memory budget and
`lakeserve.reuse.join_builds_max_size`.

`lakeserve.reuse.pruning_keys = false` turns off only this. Turning off join-build reuse, or
turning on verification, also does. Reuse shows as `pruning_keys` entries in
`system.reuse.entries`, `Reused` in the join-pruning section of `EXPLAIN ANALYZE`, and
`lakeserve_join_pruning_builds_reused_total` on the coordinator.

### Pagination

With `lakeserve.reuse.pagination_window` set to `n` rows (default `100`; `0` turns it off), pages
(`LIMIT m OFFSET o`, with or without `ORDER BY`) are cut from windows of `n` rows that start at
multiples of `n`.

- The first page of a window sorts the rows and keeps the window. Its other pages sort nothing.
  On a cluster they start no task.
- A page of more than `n` rows, or one that spans two windows, is computed by itself. Make `n` a
  multiple of the page size.
- `lakeserve.reuse.subplans` must be on. A window larger than
  `lakeserve.reuse.subplans_max_size` is computed again for each page.
- A first page of at most `lakeserve.optimizer.late_materialization_max_rows` rows whose scans
  are worth reading late, such as a first page of 100 rows over wide rows, uses late
  materialization and keeps no window. The next page sorts and keeps it.
- Pages from one window never repeat or skip a row. Pages from two windows, or from a window
  recomputed after eviction, may repeat or skip rows that sort alike.
- A write to a table changes its windows. The next page sorts again.

### What makes two queries match

Kept results are found by a fingerprint of the plan and of the files it read, with their deletes.

- **Files.** Iceberg snapshot scans identify data files by table and path. Other file scans need
  an object version or ETag. A write to a table changes its queries' fingerprints.
- **Sessions.** Sessions share kept results only if their settings are equal except
  `datafusion.execution.batch_size`, `datafusion.execution.target_partitions`,
  `lakeserve.reuse.*` and `lakeserve.max_staleness_secs`. Any other differing `datafusion.*` or
  `lakeserve.*` setting keeps them apart, even one that changes no row. The time zone, ANSI mode,
  current database and user are part of the plan where they change its rows.
- **Writes.** A statement that writes always runs and keeps and takes no rows. Its hash joins
  still take kept build tables.
- **Non-deterministic parts.** A part keeps nothing if its rows can change between runs
  (`rand()`, `uuid()`, `aes_encrypt`), or if it reads a filter filled outside the part as the
  query runs, as a join's probe side does. The whole join is then the kept part.
- **One of several valid results**, such as a `LIMIT` without an order, is kept only by the
  process that runs the whole plan, never by a worker for its share. Rows a query asks for in an
  order never match what a query without the order kept.

In a session with `lakeserve.reuse.enabled` on, `EXPLAIN VERBOSE` prints each node's fingerprint
and marks the nodes that return one of several valid results.

### Where it is kept

Each process keeps only what it computed. Processes do not share a cache.

- A coordinator keeps the rows its queries return and the rows of parts it runs above its
  workers' stages. A part it takes starts no worker task.
- A worker keeps its joins' build tables and the rows of its stages.
- On a coordinator with workers, a scalar subquery is kept as a query of its own.

### Memory

Kept results may use up to a sixteenth of the server's memory (`memory.reuse_fraction`). With the
default `memory.fraction = 0.8`, that is 5% of the node's memory limit. The share is not set
aside: queries take it when they need it. Entries that saved the least time per byte are evicted
first. Under memory pressure the governor shrinks the decompressed-page cache, then the decoded
columns of local files, then the reuse cache.

An entry that a running query uses is never evicted, so
`lakeserve_reuse_bytes` can exceed `lakeserve_reuse_capacity_bytes` until such queries end.
Monitor the two together. Queries can still spill or fail if their working sets exceed memory.

### Inspecting reuse

`system.reuse.entries` and `system.reuse.summary` show what the process that runs the query keeps
(see [system tables](monitoring.md#system-tables)). Entries of kind `pruning_keys` hold join
pruning keys. Reading these tables changes no entry. On a coordinator with workers they show only
the coordinator's cache, not the workers' join tables and stage rows.

In a session with `lakeserve.reuse.enabled`, `EXPLAIN ANALYZE` runs the query as usual, on the
workers if there are any, so it keeps and takes what the query would. It shows these metrics
where reuse acted:

| Node, metric | What it counts |
|---|---|
| `ReuseRowsExec`, `rows_reused` / `rows_kept` | Rows of the part under it taken from an earlier query, or kept for later ones. |
| `HashJoinExec`, `build_reused` / `build_kept` / `build_time_saved` | Build tables taken, build tables built and kept, and the time building the taken ones had taken. |
| The first lines, `rows_reused` / `rows_kept` | Rows of the whole query taken or kept, as `lakeserve.reuse.rows` keeps them. |

Nodes that did not run, such as those under a `ReuseRowsExec` that took its rows, show
`metrics=[not run]`. With workers, the plan is the coordinator's, and what workers took or kept
within a stage is not shown. Nor are scalar subqueries.

`lakeserve.reuse.verify = true` is for tests. It computes again what a query takes and fails if
the rows differ, by a digest of the rows in any order. It saves nothing and fails a query whose
rows it cannot digest. For a result with several valid answers (a `LIMIT` without an order, ties,
a floating-point aggregate) it compares only the row count.

### Reading older table state

A table written often changes its fingerprints as often. A session that sets
`lakeserve.max_staleness_secs` reads each table in a state up to that many seconds old, without
asking the catalog, even beyond the [catalog's limits](catalogs.md#table-freshness). Sessions
that set it share that state, so they reuse each other's results.

- A session still reads its own writes at once, under any spelling of the table name that
  differs only in case. A statement that writes reads its tables as they are.
- A read with `VERSION AS OF` or `TIMESTAMP AS OF` asks the catalog.
- A table's held states are dropped when it is dropped or replaced, when its database is dropped,
  and by any maintenance procedure on it.
- This applies to catalogs that hold a table's current metadata (Glue, Iceberg REST,
  `iceberg_local`). Tables whose catalog entry names no metadata file, and tables found by listing
  storage, are never held.

### Known limits

- When one worker takes rows above a collected join, that join's runtime filter stays incomplete
  for the other workers. Their probe-side rows pass unfiltered, and the query returns the same
  rows.
- A session that has written to a table asks the catalog on every read of it while another
  session holds an older state of the table.
- `now()` and similar functions are fixed at planning, so each run of a query that calls them
  keeps rows that no later query takes, until they are evicted.
- `lakeserve_reuse_declined_size_total` counts only entries larger than a quarter of the cache,
  not those a session's own size settings turn away.
