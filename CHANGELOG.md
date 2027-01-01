# Changelog

What changed for people who run or query Lakeserve, newest release first. Each release lists what
needs action before upgrading, then what was fixed and added. Changes that only move code are not
listed. [docs/README.md](docs/README.md#versions) says what a version number promises.

## Unreleased

### Behaviour that changed

- `${name}` in the text of a statement is the value of the session's setting `name`, as in Spark:
  `SET day = 2026-01-01` and then `SELECT * FROM events WHERE date = '${day}'`. Also as
  `${hiveconf:name}`, `${hivevar:name}`, `${spark:name}` and `${sparkconf:name}`, and in the text that
  `EXECUTE IMMEDIATE` runs. A setting that is not set is empty text.
  `SET spark.sql.variable.substitute = false` keeps such text as it is. `${env:...}` and
  `${system:...}`, which would show the server's environment, are not replaced.

- A partition column of files read by their path has the type of its values, as in Spark: `day` is a
  DATE in `day=2024-01-02`, and `n` an INT in `n=1`, so that `ORDER BY n` and `n + 1` work as for a
  stored column. They were strings. `spark.sql.sources.partitionColumnTypeInference.enabled=false`
  gives strings, as does a schema that says so. Tables keep the types they were created with.

- [Table maintenance](docs/maintenance.md#when-it-looks-at-a-table) first looks at its tables 60
  seconds after a server starts, so that a compaction does not compete with the first queries. A
  table whose small files slow or refuse inserts is still looked at sooner. Set
  `maintenance.startup_delay_secs` to `0` for the old behaviour.

- A `LIMIT` without `ORDER BY` over groups, such as `SELECT k, count(*) FROM t GROUP BY k LIMIT 10`,
  mostly returns the same groups when it runs again on a server with 32 or more cores. It took
  those of whichever thread was fastest, so that every run read other rows from storage. Which
  groups it returns is still not defined.

- A server that uses huge pages for all its memory, as one with 48 GiB or more does by default,
  returns their free parts to the operating system too once it runs short, not only whole huge
  pages. What was left could stay resident, and count against queries, until more was freed beside
  it.

- `CREATE TABLE` refuses an unknown format, a file table without columns and files, and partition
  or bucket columns that the table does not have, and `ALTER TABLE` a column type that the files of
  the table cannot be read as. They left tables that could not be read. A table and a view can no
  longer share a name, and `provider`, `location`, `owner`, `external` and `is_managed_location`
  cannot be set as table properties. The errors are Spark's.

- `ALTER TABLE ... UNSET TBLPROPERTIES` ignores a property that the table does not have, as Spark
  does.

- Errors reach Spark clients with the exception class, the SQLSTATE and the message parameters that
  Spark gives them, for every [error condition](https://spark.apache.org/docs/4.1.1/sql-error-conditions.html)
  that a message names: `CAST('a' AS INT)` raises `NumberFormatException` and a syntax error
  `ParseException`, which were an `AnalysisException` and an `IllegalArgumentException`. PostgreSQL
  clients get the SQLSTATEs of all these conditions too.

- Errors for a missing column, table or function, for an ambiguous name, for a division by zero and
  for inputs of `UNION` with different numbers of columns have Spark's messages and conditions. That
  of a missing column proposes similar ones.

- A name without a table in a MERGE that both tables have is ambiguous, as in Spark, where it was the
  target's column: write `t.v = s.v` and `SET v = t.v + 1`. The parameters of lambda functions in a
  MERGE hide columns of the same name.
- Syntax errors have Spark's condition `PARSE_SYNTAX_ERROR` and say at which line and position they
  are. They gave offsets in the text.

- Values of different types that a function, `CASE`, an array, a map or a set operation puts together
  get the type that Spark gives them. With ANSI mode a string beside a number is read as that number:
  `array(1, '2')` is an `array<bigint>` and was an `array<string>`, and `SELECT 1 UNION ALL SELECT '2'`
  has a `BIGINT`. `greatest(1, '2')`, `array_contains(array(1), '1')` and others that Spark refuses
  are refused.

- An overwrite of a path or of a table of files writes first and then deletes the files that were
  there. It deleted them first, so that a query that failed left nothing, and could not read what
  it overwrites. Tables of files also take `INSERT OVERWRITE t PARTITION (p = 1)`, also with `IF NOT
  EXISTS`, dynamic partition overwrite, and `REPLACE WHERE` with conditions on partition columns.

- A query that lacks memory while the server returns freed memory for another is no longer refused
  what is still on its way back, and no longer slows that return.

- A query that frees much of its memory and allocates again, such as a large aggregation that
  makes room, is no longer refused memory for what its threads have freed but not yet handed back.
  Such queries used to spill although the memory was free.

- The difference of two dates is an `INTERVAL DAY` rather than a `BIGINT`, as in Spark: `string(DATE
  '2020-01-03' - DATE '2020-01-01')` is `INTERVAL '2' DAY` and was `2`. `CAST(... AS INT)` and
  `datediff` give the number of days.

- JSON files are read as Spark reads them without any option too. Until now this took an option such as
  `mode`:
  - A malformed line no longer fails the read. Its row is NULL, and the column `_corrupt_record` has
    its text. Set `mode` to `FAILFAST` for an error.
  - The types of the columns come from all lines of all files. They came from 1000 lines of at most 10
    files, so that a later value of another type failed the read. Set `schemaInferMaxRecords` to read
    fewer lines, or give a schema, which reads no line twice.
  - Columns without a schema are in the order of their names. They were in the order of the files.
  - Values of different types in a column are strings: numbers and booleans, or objects and arrays,
    which keep their text.
- What is computed from intervals keeps their units: `INTERVAL '1' DAY + INTERVAL '1' HOUR` is an
  `INTERVAL DAY TO HOUR`, and `sum`, `max`, `coalesce`, arrays and `UNION` of `INTERVAL DAY` give
  `INTERVAL DAY`. They were `INTERVAL DAY TO SECOND`.

- The server reads its executable with 16 threads as it starts, rather than one, which network
  block storage serves several times faster. After a reboot it answered up to 0.7 s later than
  it does now on a general-purpose EBS volume.

- `MAP`, `VARIANT` and calendar intervals (`make_interval`) can no longer be compared, sorted, or used
  in `DISTINCT`, joins, `max` and similar, where Spark has no order for them. Results depended on how
  the values were stored. `GROUP BY` of a `MAP` still works.

- When an Iceberg writer knows that at most a tenth of its last batch remains, it
  can keep those rows in the same file instead of opening a tiny final file.

- On [maintained Iceberg tables](docs/maintenance.md#reclustering), repeated selective
  reads of a sort key can trigger a background rewrite of overlapping files, even
  when the files have reached their target size. Set `lakeserve.maintenance.recluster`
  to `false` to disable these rewrites.

- On a single server, a `count(DISTINCT x)` is split into two aggregations where merging the values
  would take longer than reading the rows, by Iceberg statistics and the cores that the query has
  beside others. It is split also while other queries run, for any number of groups whose pairs
  with the values fit in memory, and beside other aggregates if the groups are few. A count of few
  values in many rows is no longer split, which took several times the CPU. Groups of a few rows
  each are split beside other aggregates too, also on a cluster, so that they spill. Set
  `optimizer.enable_single_distinct_to_group_by = false` to disable the rewrite.

- On a single server, queries are planned as if [table maintenance](docs/maintenance.md) did not
  run beside them: its threads run at a lower priority and give way. A compaction used to count
  as another query, so that a `count(DISTINCT)` over a whole table was merged on one core, and
  scans were split for half of the cores.

- The statistics of a DataFrame are those of Spark. `summary` gives quantiles that are values of the
  column, rather than interpolated ones, and rows in the order of the statistics asked for.
  `stat.cov` and `stat.corr` count NULL as 0, as Spark does: they left out rows with a NULL.
  `crosstab` sorts its columns by name, has one for NULL and 0 for pairs that do not occur.

- A server that holds at most three quarters of its memory budget returns freed memory to the
  operating system every ten seconds rather than every half second. Queries in quick
  succession no longer fault the same memory in again. Its resident memory can stay up to ten
  seconds longer at what the last queries took. `MIMALLOC_PURGE_DELAY=500` restores the time.

- `POST /v1/query` without a `session` no longer leaves a session behind after a query, a
  write to a table's rows or another statement that cannot have changed it. Such sessions counted
  against `spark.max_sessions` for at least a minute, so that a client that never sent a session
  back got `503` from about 17 requests a second. The response still names the session, and
  sending it back works as before. `system.session.sessions` does not list these sessions once
  they are closed. See [Sessions](docs/http-api.md#sessions).

- `CREATE TABLE` in an Iceberg REST or Glue catalog rejects a column `DEFAULT`, a generated
  column and an identity column, as the other catalogs do. It created the table without
  them before (a version 3 table kept the text of the `DEFAULT`), so that inserts wrote
  NULL for the column.

- A read of a path where there is nothing fails with `PATH_NOT_FOUND`, as in Spark: a mistyped path, or
  a pattern that no file matches. It had no rows, so that `INSERT INTO t SELECT * FROM ...` copied
  nothing without an error. A directory without files fails with `UNABLE_TO_INFER_SCHEMA`, unless the
  read has a schema. Tables can still be without files.
- Data files that an Iceberg table with a sort order writes declare the order in their Parquet
  footers (`sorting_columns`), and set `sort_order_id` only when their rows follow the table's
  order. Files that a merge-on-read `UPDATE` or `MERGE` writes, in the order of their position
  deletes, no longer claim the table's sort order. See
  [Sorted tables](docs/iceberg.md#sorted-tables).

- Statements that Spark refuses are refused when they are planned: functions with a wrong number of
  arguments, such as `substring('a')`, tables and views with two columns of one name, aggregates in
  the condition of a join, and numbers that their type does not have, as in `CAST(1 AS
  DECIMAL(50, 2))`. `assert_true(NULL)` raises the error of a condition that is not true.
- The errors of about a hundred kinds of wrong statements have the condition, the message and the
  parameters that Spark gives them: columns missing from `GROUP BY` (`MISSING_AGGREGATION`),
  aggregates within aggregates, in `WHERE` or in `GROUP BY`, positions out of range, invalid limits,
  missing fields of structs, subqueries with several columns or rows, unknown settings and wrong
  values of settings. Many of them named the internal names of columns, such as `#2`.
- On a cluster, [scan steering](docs/cluster.md#moving-work-as-a-stage-runs) uses a
  worker's measured scan rate to estimate a peer's progress before its first report.
  This helps repeated selective scans keep ranges on workers that cached their filters.

- A DATE plus or minus an interval with a time of day is a TIMESTAMP, as in Spark. It was a DATE, and
  lost the time: `DATE '2024-03-09' + INTERVAL '26' HOUR` returned `2024-03-10`. This follows the type
  of the interval and not its value, so that `INTERVAL '48' HOUR` makes a TIMESTAMP too. `INTERVAL '1'
  DAY` and `INTERVAL 1 MONTH` still make a DATE.

- On a single server, the split `count(DISTINCT)` of large local Parquet scans also
  applies to filtered scans, and to grouping keys of several columns or of strings
  whose encoded keys take at most 8 bytes a row. A filtered scan relies on the row and
  null counts in its files' footers. Set `optimizer.enable_single_distinct_to_group_by
  = false` to disable the rewrite.

- `int(x)`, `string(x)`, `timestamp(x)` and the other functions named after a type convert as `CAST`
  does, as in Spark. `bigint` and `double` of a TIMESTAMP are seconds, not microseconds. `timestamp`
  returns a TIMESTAMP, and takes a number as seconds. `string` writes a DOUBLE, an array, a map and a
  struct as `CAST` writes them. `date` of a number is refused. The column is named after the argument,
  `x` and not `int(x)`, so that a query which refers to the old name needs an alias.

- `CAST` and `try_cast` take the strings that Spark takes. `CAST('on' AS BOOLEAN)`, `'off'` and
  `'tru'` fail, where they were a BOOLEAN before, and `try_cast` returns NULL for them. `'4d'` and
  `'1.5f'` are a FLOAT or DOUBLE. The same holds in arrays, maps and structs. A string that does not
  convert fails with Spark's `CAST_INVALID_INPUT` error, which names the string and the type.

- A string argument that a function takes as a number, as in `sum`, `avg`, `isnan`, `round`,
  `nullifzero` or `-x`, converts as `CAST` does: `sum('4d')` is 4.0 and failed before. A string that
  does not convert fails with `CAST_INVALID_INPUT`. Without ANSI mode, `try_add('4d', 1)` is 5.0,
  and was NULL.

- A computed column without an alias is named as in Spark: `a IS NULL` is `(a IS NULL)` and was
  `is_null`, `s LIKE 'x%'` is `s LIKE x%`, and a window function names its window with the frame that
  holds when none is written, as in `sum(a) OVER (PARTITION BY b ROWS BETWEEN UNBOUNDED PRECEDING AND
  UNBOUNDED FOLLOWING)`. The same goes for `BETWEEN`, subqueries, `FILTER`, lambdas, fields of
  structs, intervals and arguments that a function adds. A query that refers to such a column of a
  subquery by its old name needs the new one; an alias avoids that.

- The column of a cast of a cast is named as in Spark: `CAST(CAST(s AS INT) AS BIGINT)`, and `s`
  before. The cast of a column still has the column's name.

- CSV and JSON files are written as `to_csv` and `to_json` write values, and as Spark writes them. A
  timestamp is `2020-07-02T03:04:05.123Z`, with three digits after the seconds unless
  `timestampFormat` says otherwise, binary values in CSV are `[61 62 63]`, and an empty string is
  `""`, where NULL stays empty. CSV values are trimmed, and no longer quoted for a backslash alone.
  The options `quoteAll`, `escapeQuotes`, `emptyValue`, `dateFormat`, `timestampFormat`,
  `timestampNTZFormat`, `timeZone`, `lineSep`, `ignoreNullFields`, `extension`,
  `ignoreLeadingWhiteSpace`, `ignoreTrailingWhiteSpace` and `charToEscapeQuoteEscaping`, which were
  ignored, [are honoured](docs/sql-data-sources.md#csv).

- CSV files with types are read as Spark reads them. A value that is not one of its column's type
  reads as NULL, and `mode` decides what becomes of its row; it failed the query. `inferSchema`
  infers `INT`, `DECIMAL`, `DATE` and `TIMESTAMP` where Spark does (whole numbers were all `BIGINT`),
  and from all rows rather than the first 1000, so a large file is read twice. Set
  `schemaInferMaxRecords` or give a schema to avoid that. Extra fields of a row are left out; they
  failed the query.

- An interval of days, hours or minutes that is cast to an integer or a DECIMAL is a number of those,
  as in Spark. `CAST(INTERVAL '26' HOUR AS INT)` is 26, and was 93600, the seconds.

- A string that is compared with a number takes the widest type of its kind, as in Spark: BIGINT with
  an integer, and DOUBLE with a DECIMAL, a FLOAT or a DOUBLE. `'3000000000' = 2Y` is false, and
  failed before. `'2.505'` is not equal to the DECIMAL(5,2) 2.51, and `'0.1'` not to the FLOAT 0.1. A
  NULL string next to a BOOLEAN gives NULL. This holds for `IN`, `CASE`, `BETWEEN`,
  `nullif` and `JOIN .. USING` too. Without ANSI mode, the key of a `FULL JOIN .. USING` of a string
  and another type is a string.

- Functions refuse arguments of types that Spark refuses, with `DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE`:
  `upper(array(1))`, `year(5)`, `sum(true)`, `date_add(d, 1.5)`. Many of them took the argument as a
  string or a number, or failed while the query ran.
- Files are skipped by the statistics of a DECIMAL column of more than 15 digits that is compared
  with a DOUBLE or FLOAT constant, or, without ANSI mode, with a string. Every file was read before.

- [Adaptive inserts](docs/ingest.md#writing-files-before-publishing) are on by
  default. Repeated bursts can commit sooner. Two full writers can share a
  snapshot when observed file sizes and publication costs justify it. This can
  change file counts and acknowledgement times. Set `insert.adaptive = false`
  to restore the previous behavior. Explicit table triggers are unchanged.

- [Distributed scans](docs/cluster.md#placement-under-load) can account for CPU
  used by other processes before the load shedding hold expires. A worker that
  runs out of queued ranges now checks for more work immediately. Repeated
  remote reads can grow the decompressed page cache between tuning intervals
  within its existing memory limit. The cache now targets 98% of the best
  simulated decompression savings, up from 90%, which can use more memory.

- The server now [reserves insert memory](docs/ingest.md#upload-memory) during HTTP
  upload, decompression and fitting. Coordinators cap the shared insert budget at a
  quarter of execution memory. Split a request that receives HTTP `413`, including
  when casts or decoded arrays outgrow the budget. Concurrent uploads can receive
  `503` with `Retry-After`. An upload idle for 30 seconds receives `408` and gives
  back its reservation.

- On a single server, large local Parquet scans can split an exact integer
  `count(DISTINCT)` across partitions even when many rows share one grouping key.
  The default `auto` mode uses statistics already read from the files.
  Set `optimizer.enable_single_distinct_to_group_by = false` to disable the rewrite.

- Spark Connect clients on the same machine or private network receive results uncompressed.
  PySpark accepts gzip on every call, and compressing kept one core busy: 10 million rows of
  three numbers took 4.9 s to deliver, and now take 0.2 s. Clients elsewhere still receive
  compressed results. Set `spark.response_compression = always` to compress for all of them,
  for example if clients connect through a VPN slower than about 450 Mbit/s.

- With peer reads, large unbucketed S3 scans and smaller scans split using measured CPU
  costs can [place ranges by estimated finish time](docs/cluster.md#placement-under-load)
  even on an idle cluster. Set `lakeserve.distributed.fanout_load_bound` to a positive
  value to place by bytes.

- On a single server with at least 128 cores, [automatic parallelism](docs/performance-tuning.md#parallelism)
  can use fewer partitions for local reductions. It considers the input size and
  other queries running on the server. Explicit partition settings still take precedence.
- On a cluster, the coordinator can skip probe files before worker placement using join
  keys it already computed for build sharing or adaptive join distribution. When one
  exact bucket test covers the scan, skipping a quarter of the estimated work can
  suffice. Other scans still need to save at least half. Set
  `lakeserve.distributed.prune_evaluated_builds=false` to disable this. Evaluating builds
  solely for pruning still requires `lakeserve.distributed.join_pruning=true`.
- `glue` catalogs hold table state as `iceberg_rest` and `iceberg_local` catalogs do, with the same
  code: state past `table_revalidate_secs` is used at once while one background request revalidates
  it, instead of every query waiting for Glue, and `table_max_staleness_secs`, `table_max_entries`
  and `request_timeout_secs` now apply to `glue` catalogs too. Unset, `request_timeout_secs` keeps
  a Glue table load, also the one before a commit, at 60 s, as before; set, it limits Glue loads as
  it does Iceberg ones, and a load past it fails with a retryable error.
  Glue's table version and the metadata file it points at validate held state, so an unchanged table
  costs one `GetTable` and no read of its metadata file. On TPC-DS at scale factor 10, first passes
  took 6% less time and warm passes 12% less: about one small query in ten had waited some 30–55 ms
  for Glue. A background revalidation that finds a new snapshot of a `glue` table now reads its
  manifest list and manifests ahead of the next query, as it does for Iceberg catalogs
  (`iceberg.manifest_prefetch_on_refresh`).
- Interrupted Iceberg writes and statistics jobs clean up unpublished uploads. A merged
  deletion vector stays available to readers after its commit. Maintained tables check for
  old, unreferenced files daily (with each table's first check spread randomly across the
  interval so restarts do not sweep every table at once). [`remove_orphan_files`](docs/iceberg.md#remove_orphan_files)
  reclaims abandoned uploads older than three days by default on local, Glue and REST catalogs
  (`dry_run => true` lists only; `gc.enabled=false` disables it). A write must submit its
  commit within one day of its first upload, so that a sweep with the default three-day cutoff
  never deletes the files of a write that may still publish.
- `iceberg_local` serializes publication and drops across Lakeserve processes using the same
  warehouse directory, with a bounded lock-wait timeout that fails with a retryable error
  instead of hanging. A stale writer cannot restore a deleted metadata version or a dropped
  table. Object-storage warehouses in this catalog are now read-only; use Glue or Iceberg REST
  to write tables on object storage.
- If Glue loses the answer to a write and the table is then renamed, the write reports an
  unknown outcome and keeps its files instead of treating the missing old name as a failure.
- File-count refreshes no longer regress on delayed catalog responses, insert pressure for
  dropped tables ages out without blocking inserts on unknown pressure, compaction relieves
  pressured partitions before spending budget on unpressured ones, and background jobs keep
  their turn under execution-slot contention.
- `INSERT ... VALUES` into an Iceberg table, and inserts of a Spark Connect client's local
  relation, are buffered by the server and committed with the other inserts into the same table
  that arrive within `insert.interval_ms` (500 ms), as one snapshot. Each statement is still
  answered only once its rows are committed, with its own row count, and fails alone if its own
  rows do not fit the table. A burst of small inserts makes few snapshots and files instead of one
  per statement; a lone insert after another into the same table may wait up to the interval.
  In `lakeserve local`, eligible `INSERT ... VALUES` are answered once fitted and buffered, and
  commit on interval, `insert.commit_size`, before any other statement, or at process exit so
  sequential scripts batch inserts without waiting on the interval. Turn it off per session with
  `SET lakeserve.async_insert = false`. See [inserting rows](docs/ingest.md).
- Unordered, unpartitioned Iceberg writes can opt into more Parquet encoders for wide
  text and binary values with `write.parquet.bytes-per-encoder`. This can speed up writes
  but produce smaller row groups. The default still uses the row count alone.
- Every query, interactive as well as background, waits for the memory its plan needs before it
  starts (`admission.memory`, `on` by default), on a single server and on a coordinator with
  workers alike. Most interactive plans need little and start at once. With
  `admission.memory = "off"`, queries start without waiting for memory, background ones too.
  - Needs are kept for a plan's structure rather than its text. A table that commits new files
    keeps its plans' needs, and a query with other filter values uses those of the same plan
    with any values.
  - A plan's need still rises at once to a run's peak and falls by an eighth per smaller run. A
    run that spilled, was refused memory or was cancelled to free memory raises a need to what it
    held and no longer lowers one: it held less than the plan needs. Only runs whose output
    ended, or that failed for want of memory, count: a query its client cancelled is not kept.
    A waiting query takes its plan's need anew as each run is kept. A plan never seen that keeps state needs what planning estimates its
    aggregates' groups or kept input, joins' build sides, sorts and windows take, at most four
    times what its scans decode and at most the budget; one that streams its rows needs little.
  - A query counts as holding what it needs until it held that, rather than for its first two
    seconds, and what it holds after.
    What is free for a new query leaves room for the memory the allocator keeps beside what it
    counts, in the most recent proportion, which falls by half every ten seconds.
  - The first waiting query starts while only small queries admitted on memory run, those that
    need at most an eighth of a heavy query's floor, or none; a background query does not wait
    for interactive ones. It also starts once it waited a
    minute, whatever the memory, but at most one query starts that way every 5 seconds
    (`lakeserve_memory_admission_overdue_starts_total`), so a query whose client stopped reading
    holds the others back a minute only. A query that needs no more than a light query holds, as
    a plan that streams its rows, starts at once.
  - Queries waiting for memory start smallest first: a query counts as having waited 10 seconds
    longer for each halving of its need below a heavy query's floor, and an interactive one 10
    seconds more, at most a minute in all. How long a query waits now grows smoothly with its
    need. Before, one that needed at most an eighth of the floor started as soon as it fit and
    any larger one waited for every query ahead of it: beside analytical queries on 8 connections, a
    query needing 587 MiB took 8.9 s where one needing 559 MiB took 1.3 s.
  - Queries waiting for memory hold no `background_max_running` place, and keep their place in
    the memory queue while they wait for one. A query that runs again alone after running out of
    memory waits only for those that run, granted what its plan needs with the failed run kept.
  - Above the hard limit, the governor cancels the query that holds the most beyond what it was
    granted, or beyond the floor if all hold within their grants, rather than the one that holds
    the most.
  - On a coordinator with workers, queries wait for the memory of the workers they run on too,
    which the workers report in their heartbeats, and needs are learned from what queries held on
    the workers. Workers charge each query the memory it was admitted with there.
  - See [capacity](docs/capacity.md#waiting-for-memory) and the `lakeserve_memory_admission_*`
    metrics.

### Fixed

- A column of `VALUES` has the type that its values have in common in Spark, as the results of `UNION`
  and `coalesce` have: DOUBLE for DOUBLE and DECIMAL values, where it was a DECIMAL that could overflow.
  `map('a', 1)` and `map('b', 2L)` make a map of BIGINT and not of INT.
- A DATE is not compared with a number: `d > 20240101` compared it with the day 20240101 after 1970, and
  was always false. Spark refuses it. Without ANSI mode, `true = 1` works.
- The default of `lag` and `lead` is cast to the type of the values as `CAST` does, and a DATE for
  numbers is refused, where its days since 1970 were returned.

- A persistent view does not read a CTE of the query that reads it instead of its own table of that
  name.
- A `LATERAL` query over a derived table works with column aliases:
  `LATERAL (SELECT * FROM (SELECT k + 1 AS a, 2 AS b) q) t(x, y)` failed with `No field named`.
- `SHOW DATABASES`, `SHOW VIEWS`, `SHOW COLUMNS` and `SHOW CATALOGS` have the columns that they have in
  Spark: `namespace`; `namespace`, `viewName` and `isTemporary`; `col_name`; and `catalog`. They had
  those of `spark.catalog.listDatabases()` and its like, so that programs that read the columns by name
  failed.
- `DESCRIBE TABLE` tells how a table is partitioned without `EXTENDED` too, and shows the transforms of
  an Iceberg table, such as `days(ts)`, where it listed `ts` as a partition column.
- `SHOW TABLE EXTENDED` shows the schema as the tree that Spark makes, with its type names and nested
  fields. The comment of a table that a query created is its `Comment` and no longer one of its
  properties, there and in `DESCRIBE TABLE EXTENDED`.
- The columns of a table that a query defines (`CREATE TABLE ... AS SELECT`, `CREATE OR REPLACE TABLE
  ... AS SELECT`, `saveAsTable`, `writeTo(...).create()`) can all be NULL, as in Spark. A column took
  `NOT NULL` from a query that never gives NULL, such as `SELECT 1 AS a`, and a later insert of NULL
  failed with `NOT_NULL_ASSERT_VIOLATION`. Tables that exist keep their columns; for an Iceberg
  table use `ALTER TABLE t ALTER COLUMN a DROP NOT NULL`.
- `CREATE TABLE ... AS SELECT` and `CREATE OR REPLACE TABLE ... AS SELECT` that fail while they
  write leave the catalog and the replaced table as they were. They left an empty table, or the
  old table with new columns.

- `CREATE OR REPLACE TABLE ... AS SELECT` can change the columns and the partitioning of an Iceberg
  table in a directory, and keeps its history.

- Without `spark.sql.warehouse.dir`, tables are in the absolute path of `spark-warehouse`. An Iceberg
  table could not be created there, as its location has to be absolute.

- A temporary view shows what its tables have now, as in Spark. A view of an Iceberg table, or of its
  metadata such as `t.snapshots`, kept showing the snapshot of when the view was created, and a view
  of any dropped table could still be read. A view keeps its columns when a table gets more; if one
  that it reads is gone or has another type, its queries fail with Spark's
  `INCOMPATIBLE_COLUMN_CHANGES_AFTER_VIEW_WITH_PLAN_CREATION`.

- Iceberg tables whose manifests are compressed with zstd or snappy, as
  `write.manifest.compression-codec` makes other engines write them, can be read. Every query of one
  failed with `Codec 'zstandard' is not supported/enabled`.

- Columns of tables and views keep the units of an interval: `INTERVAL DAY` was described and
  shown as `INTERVAL DAY TO SECOND`. As in Spark, an `INSERT` into a column of other units is
  refused in ANSI mode, and cast with the other store assignment policies.

- Parquet, CSV and JSON tables partitioned by a DOUBLE, DECIMAL or TIMESTAMP column have Spark's
  names for the directories, such as `x=1.0`.

- Procedures on Iceberg tables and `ALTER TABLE` of a table read by its path follow the table's
  `commit.retry.*` properties when another writer commits first, and wait between their attempts.
  They tried five times without waiting, which a busy table could refuse every time.

- The types of CSV files read with `inferSchema`, and of JSON files, come from all files. Only 10 of
  them were read, and a type that did not fit the others failed the read.
- `df.repartitionByRange` and the hint `REPARTITION_BY_RANGE` put rows in partitions by consecutive
  ranges of the keys, so that files written from them do not overlap. They went by the hash of the
  keys, or were ignored. `df.repartitionById` and `df.zipWithIndex()` work.
- `INSERT INTO t VALUES ...` into an Iceberg table works on a server without a configured catalog. It
  failed with `TABLE_OR_VIEW_NOT_FOUND`, because the buffer of inserts commits in another session, and
  each session has a catalog in memory of its own.

- A condition guards those after it, as in Spark: `WHERE b <> 0 AND a / b > 1`, `b = 0 OR a / b > 1`
  and `s <> 'x' AND CAST(s AS INT) > 1` no longer fail for the rows that the first condition already
  decides. They failed with a division by zero or an invalid cast unless it left few rows.

- `INSERT` of rows with a NULL in a partition column works for Parquet, CSV and JSON tables. It
  failed.

- Arrays, structs and maps of the same type can be mixed whatever the optimizer finds out about them.
  `array(array(nullif(1, 2)), array(c))`, `if(c, named_struct('a', nullif(1, 2)), named_struct('a',
  3))`, comparisons, `concat`, `array_append` and others failed with errors about types, or lost the
  connection, when a part of one value was found to never be NULL.
- `mode` takes values of any type, also arrays, structs and maps, and a NULL without a type. It
  refuses `DISTINCT`, as Spark does, which it ignored.

- A temporary view is found whatever the case of its name, as in Spark: `SELECT * FROM recent` reads
  the view `Recent`, which was not found. Two temporary views can no longer have names that
  differ in case alone.

- A computed column is named after the built-in function in lower case, as in Spark, however the
  query writes it: `SELECT SUM(a)` has the column `sum(a)` and not `SUM(a)`.
- After a grouping ran below an `ORDER BY` with a `LIMIT`, such as `SELECT k, count(*) AS n FROM t
  GROUP BY k ORDER BY n DESC LIMIT 10`, later queries that join or group the result of the same
  grouping are planned with all its groups. They were planned as if it had only the few that could
  be among the first ten.

- `to_timestamp(1.5)` is one and a half seconds after 1970. The number was taken as microseconds.

- Date and time literals may have spaces around them or a time after a date (`DATE
  '2020-01-02T10:00:00'`), and intervals a sign (`INTERVAL +1 DAY`).

- `try_sum` and `try_avg` of intervals.

- `a[i]` reads the item of an array at any integer index, such as `a[size(a) - 1]`, a column, or the
  index of a lambda. It only took constants. `element_at` and `get` compute their arguments once, so
  they work with `rand()`, and `a['x']` of an array of structs gives the array of their field `x`.
  The errors of all these have Spark's conditions, such as `INVALID_ARRAY_INDEX_IN_ELEMENT_AT`.

- A number in an array, map or struct that is cast to a TIMESTAMP is a count of seconds, as it is
  outside of them, and a TIMESTAMP cast to a number gives seconds. `CAST(array(1700000000) AS
  ARRAY<TIMESTAMP>)` was off by a factor of a million. Strings, DECIMALs, DOUBLEs and BOOLEANs in
  them convert as other values do too, and fail with the same errors or give NULL under `try_cast`.

- A stored view gives the same answer in every session. It keeps the namespace, the settings (such as
  the time zone and ANSI mode) and the column names it was created with, as in Spark. Read from
  another namespace, `SELECT * FROM d1.v` silently read the table of the same name there. Columns
  that a table gets later no longer break the views that select `*` from it, reordered ones no
  longer change places, and a column whose type has changed is cast to that of the view.
  `WITH SCHEMA BINDING`, `COMPENSATION`, `TYPE EVOLUTION` and `EVOLUTION` say what else to do in
  `CREATE VIEW` and `ALTER VIEW`. A view that reads a temporary view is refused.

- `CAST` refuses the types between which Spark does not convert, such as `ARRAY<INT>` to `INT` or
  `ARRAY<DATE>` to `ARRAY<INT>`, with its error `DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION`. Some of
  these casts returned an unrelated value.

- `spark.catalog.dropTempView` and `dropGlobalTempView` return `False` when there is no such view.
  They failed.

- `make_dt_interval` reaches the whole range of an interval. It was NULL from about 4,000 years on. Out
  of the range it fails.

- `format_string` takes values of any type: `%s` of a DECIMAL ignored its scale (`1.50` was `150`), and
  arrays, structs, maps, and NULL in a conversion of another type, failed.

- A condition without columns above an aggregation without groups, such as `HAVING false` or a
  `WHERE` on a constant column of a subquery, drops its row. The condition filtered what the
  aggregation reads, so that a count came back as 0.

- An equality beside a null-safe one in a join, such as `a <=> c AND b = d`, no longer matches rows
  where both sides are NULL. Correlated subqueries plan such joins too.

- Large sorts under a small memory limit fail less often for memory that nothing counted. When the
  server took back what a sort had buffered, the sort went on to write thousands of small files and
  then read them all at once. It now waits until the memory taken from it is written, merges fewer
  parts there, and stops that work when its query ends. `CREATE TABLE ... AS SELECT ... ORDER BY`
  over 28.8 million rows on one server passed 40 of 40 times with limits from 576 to 1408 MiB, 24
  of 40 before. It takes half the time at 1024 and 1408 MiB, and 12% longer at 576 MiB.

- A query that waits for memory gives up, or has the largest query make room, once queries have
  freed none for a second. Small queries that came and went counted as memory being freed, so a
  steady stream of them could keep a large query waiting for ever.

- A server with little memory no longer pauses its scans for seconds while the block cache writes to
  disk. Up to 512 MiB of fetched blocks can wait to be written, whatever the server's memory, and
  queries had to wait until the disk took them. Beyond a twelfth of the memory the server uses,
  they now give it back when queries need it, and a later read fetches those blocks again. Servers
  that use 6 GiB or more do not change.

- More of Spark's statements are read:
  - Hive's `ALTER TABLE t CHANGE [COLUMN] a a BIGINT [COMMENT 'text'] [FIRST | AFTER b]`, which
    changes the type, the comment and the position of a column together. `COLUMN` is optional in
    `ALTER TABLE t ALTER a TYPE BIGINT` too.
  - Names for only the columns of a table: `FROM VALUES (1, 2) AS (a, b)`,
    `FROM explode(list) AS (x)` and `FROM (SELECT 1, 2) AS (a, b)`.
  - `FROM t LATERAL VIEW explode(list) e AS x SELECT ...`, and the same before several `INSERT`s.
  - `CREATE TEMPORARY TABLE t (a INT) USING parquet`, which creates a temporary view. A temporary
    view `USING` a file format can have columns and no path, and is then empty.
  - Keys with colons, as in `SET hiveconf:name = 5`, and the type `STRING COLLATE UTF8_BINARY`.
- `regexp_replace` with a start position. It was refused.

- Text files with `\r\n` line ends could get an empty line more where a line end fell between two
  pieces of the file that were read. CSV and JSON files that are read by lines had it too.

- `lineSep` of text, CSV and JSON files can have several characters, such as `'||'`, which were
  refused. A text file with bytes that are not UTF-8 is read, with `U+FFFD` in their place, and the
  byte order mark at the start of a text or JSON file is skipped.

- `left` and `right` of a negative length give an empty string: `left('abcd', -2)` was `ab`.

- Functions take the types of arguments that Spark casts for them: `levenshtein(7, 75)`,
  `split(ts, ' ')`, `trim(true)`, `rpad('a', 2.5D, 'b')`, `chr(65.9D)`, `upper` of a VARIANT. They
  failed, with an error about DataFusion's signatures. `ceil` and `floor` of a DOUBLE with a number
  of digits compute in DECIMAL, so that `ceil(0.1D + 0.2D, 1)` is `0.3` and was `0.4`.
- `CREATE TABLE t USING parquet OPTIONS (path '/data/t')` is a table of the files at that path, as in
  Spark. The path was ignored, so that the table was empty. `SHOW CREATE TABLE` prints the options of
  a table as `OPTIONS`, and `spark.catalog.createTable("t", path, "parquet")` needs no schema.
- `df.write.option("path", p).saveAsTable("t")` fails if the table exists at another path. It wrote
  to the path of the table and ignored the other.
- `concat_ws` takes arrays of other types than strings, and `nanvl(1D, 1 / 0D)` does not compute the
  value that it does not need.

- On a server without a disk for its block cache, a join could hang when it read several hundred
  small pieces of its files at a time. Reads that waited for the other side of the join kept that
  side from reading.

- Workers take the footers of plain Parquet files from the coordinator too, as they do those of
  Iceberg tables. The coordinator kept them as data, where workers did not find them, so that each
  worker asked it in vain and then read them from storage again.

- `GROUP BY 1` finds the column at that position under its own name too when it has an alias, in
  other expressions, `HAVING` and window functions: `SELECT a AS g, a + 1 FROM t GROUP BY 1` failed
  with `No field named`.

- A sort of string columns that spills could take minutes on a server short of memory. It counted
  the rows it read back from disk many times over, so that it merged few files at a time, or took
  the rows as too wide to merge and wrote them again one at a time.

- `unix_seconds` and `unix_millis` round down before 1970 as well, as `CAST(ts AS BIGINT)` does:
  `unix_seconds(TIMESTAMP '1969-12-31 23:59:59.5')` is -1, not 0. `date_trunc` with a unit that it
  does not know is NULL instead of an error, and so are `hour(NULL)` and its kin.

- `shuffle` takes a seed and returns the order that Spark returns for it. `variant_explode_outer`
  keeps a row for a variant without elements. `is_valid_variant` is available, and `show()` prints
  intervals as Spark does, such as `INTERVAL '1-1' YEAR TO MONTH`.
- `try_sum` and `try_avg` over window frames whose start moves work. They failed with an error about
  the types of their results.

- With `spark.sql.ansi.enabled = false`, a string that does not convert to a number or a BOOLEAN is
  NULL, as in Spark: `CAST('x' AS BIGINT)` failed the query. An integer type takes `'1.9'` as 1, and a
  BOOLEAN no longer takes `'on'` or `'tru'`. The same holds in arrays, maps and structs, where dates,
  timestamps and numbers that do not fit now convert as elsewhere too, and for an `INSERT` with
  `spark.sql.storeAssignmentPolicy = LEGACY`.

- A column of a DataFrame, such as `df.a` in PySpark, is found wherever Spark finds it: after
  `groupBy` and `pivot`, in a join of a DataFrame with one made of it, and in a temporary view.
  `df["*"]` and `join(other, "id", "cross")` work. Where the column is missing or there twice, the
  error has Spark's condition, and `spark.sql.analyzer.strictDataFrameColumnResolution` is followed.
- `log` takes one argument, for the natural logarithm, and is NULL if the base is not positive.
  `factorial` is NULL out of 0 to 20 instead of an error, and takes other numbers and strings.
  `sign` and `signum` keep the sign of a zero.

- `ORDER BY ... LIMIT` over Parquet files returned the wrong rows, or failed with "Invalid
  comparison operation", when one sort key contained another, as in `ORDER BY CASE WHEN b % 2 = 0
  THEN p ELSE q END, b LIMIT 10`.

- Aggregate functions accept `FILTER (WHERE ...)` with `OVER`. A `FILTER` whose condition is not
  BOOLEAN, or has an aggregate or window function in it, is refused as in Spark.

- Over Spark Connect, `spark.sql` of a command that only has an effect, such as `CREATE TABLE`,
  `INSERT` or `DROP VIEW`, returns a DataFrame without columns and rows, as in Spark. It had a row
  with `true`, and after a write to a Parquet, CSV or JSON table `collect()` and `show()` failed, as
  PySpark cannot read the unsigned number of rows that it held.
- Every place that takes the text of a schema takes the same ones, as in Spark: `from_json`,
  `from_xml`, `from_csv`, file readers and Spark Connect read a type, a list of columns or JSON, with
  GEOMETRY, VARIANT, comments and metadata. `StructType.toDDL` writes what Spark writes, and
  `DataFrame.to(schema)` checks types, nullability and names as Spark does.
- `CREATE TABLE` refuses columns that the files of its format cannot have, such as an INT in a text
  file or an array in CSV, and partition columns that no directory can be named after. Such tables
  were created, and every `INSERT` into them failed.

- `SHOW TABLES` and `SHOW TABLE EXTENDED` name their first column `namespace`, as Spark does, instead
  of `database`.

- A name after a map is a key: `m.a` is `m['a']`, also within structs, as in `s.m.a.x`, and in lambda
  functions. `HAVING` takes a field of an alias, as in
  `SELECT named_struct('x', max(a)) AS s FROM t HAVING s.x > 1`.

- `mode` accepts BINARY and year-month interval values.

- Dates and timestamps minus strings, as in `DATE '2024-03-10' - '2024-03-01'`, and `NULL` on either
  side of `+`, `-`, `*` and `/` with dates, times and intervals. They were refused, or had another
  type than in Spark.

- `percentile(value, percentage, frequency)` counts each value as often as its frequency says. It
  ignored the third argument, and so gave another answer. `percentile` of no percentages is NULL.

- `coalesce`, `nvl`, `nvl2`, `VALUES`, the default of `lag` and `lead`, `concat`, `map_concat`,
  `array_append`, `array_prepend`, `array_insert`, `array_remove`, `array_union`,
  `array_except`, `array_intersect` and `arrays_overlap` accept structs whose field names differ
  in case only. The result has the names of the first.

- `array_remove` failed for an array of structs.

- `xpath` and the functions like it evaluate XPath 1.0 on documents without namespaces, as Spark
  does, where they evaluated XPath 3.1. `xpath_string(xml, 'a/b')` failed for a document with
  several `b`, and returns the first. Names now match elements of a document with an `xmlns` or
  with prefixes, entities that a `DOCTYPE` declares are read, and expressions that only later
  versions of XPath have are refused.

- A generator takes the result of an aggregate function without `GROUP BY` as well, as in
  `SELECT explode(collect_list(x)) FROM t`. Generators with several columns, such as `posexplode`
  and `inline`, also work over groups.

- One statement that nests deeply or chains many terms can no longer end the server, and with it
  every query and session on it. A condition of about 490 terms joined by `OR` or `AND`, 380
  branches of `UNION ALL`, 140 nested subqueries or 640 chained DataFrame operations overflowed a
  thread's stack. Chains of up to 8,192 terms or branches now run, and a statement may nest 1,024
  levels deep. The plan of a statement may nest 8,192 operators, with those of the views and
  `WITH` queries that it reads: about 2,000 temporary views, each of which reads the one before.
  Past these limits a statement fails with an error that says so. A larger
  [`runtime.stack_size`](docs/configuration.md#runtime) raises them.

- `EXPLAIN` no longer holds the text of the plan after each step of planning, which only
  `EXPLAIN CODEGEN` shows: of 1,000 temporary views, each of which reads the one before, that took
  1 GB.

- The table function `range` takes strings and any numbers, which it converts to BIGINT, and returns
  all rows of a range that ends near the greatest BIGINT.

- `count_if(x) FILTER (WHERE ...)` ignored its filter and counted all rows.

- A string that writes a number in hexadecimal digits, as Java does, converts to DOUBLE and FLOAT:
  `CAST('0x1.8p1' AS DOUBLE)` is 3. Such a cast failed, or gave NULL.

- Arguments by name for the functions for which Spark has names, as in
  `mask(lowerChar => 'q', str => 'AbC-1')`. The names were ignored, so that arguments in another order
  than the function's took each other's place.

- `avg(NULL)` without `GROUP BY` returned a row for each row of its input. It returns one.

- `try_avg` of a DECIMAL has the type and the four more digits of `avg`. It cut them off.

- `overlay` takes a position of 0 or less, as in `overlay('Spark SQL' PLACING '_' FROM -3)`, which
  counts from the end as `substring` does, and ignores any negative length. It returned other text or
  failed.

- Queries, views and tables created from a query keep the comments and the metadata of the columns
  they read, as in Spark: `df.schema` has the comments of a table's columns and what `withMetadata`
  or an alias gave them, `DESCRIBE` of a view or of a query shows the comments, also those of the
  fields of a struct, and `CREATE TABLE ... AS SELECT` stores them. They were lost. What a query
  computes, such as `id + 1`, has none.

- `try_add`, `try_subtract`, `try_multiply`, `try_divide` and `try_mod` accept every pair of operands
  that Spark does and return its types. Except for DOUBLE in `try_divide` and DECIMAL in `try_mod`,
  they failed for both types, for most pairs of different types and for strings. They return NULL
  where `+`, `-`, `*`, `/` or `%` would fail in ANSI mode, also for a string that is not a number,
  as in `try_add('x', 1)`. An error inside an operand, as in `try_add(CAST('x' AS INT), 1)`, is
  still an error. `try_mod` of the least integer and -1 is 0, not NULL.

- Arithmetic takes a string next to a number, as in Spark, where it failed the query. The string is a
  BIGINT next to an integer and a DOUBLE next to another number, so that `'7' + 1` is the BIGINT 8
  and `'7' + 1.5` the DOUBLE 8.5. Without ANSI mode it is always a DOUBLE. `avg`, `ceil`, `pow`,
  `substr`, `repeat` and other functions of numbers take strings too. `+x`, `median` and `percentile`
  of a string are a DOUBLE and not the string.

- `sentences` keeps together what Java keeps together: `3.14`, `1,000`, `e-mail`, `don't` and
  `10%` are words, and a period ends a sentence only if what follows looks like the start of another,
  so that `U.S.A. now` is in one sentence.

- `mode` accepts BOOLEAN, DECIMAL and day-time interval values, and `lag` and `lead` accept a column
  or another expression as their default.

- Structs whose field names differ are refused, as in Spark, where a `CASE`, `if`, `coalesce`,
  `array` or another function makes one column of them. The fields that only one of them has were
  lost: `if(c, (a, b), (b, a))` returned other values than it was given. Names that differ in case
  only are taken as the same, where they failed the query.

- A server short of memory with some twenty or more queries running could panic while it chose
  which of them to take memory back from, failing the query that asked. If the memory governor's
  own thread panicked, the server ran without it until it was restarted.

- Queries with `ORDER BY` and `OFFSET` but no `LIMIT` keep their order when converting
  columns after skipping rows. Batches could arrive out of order and leave gaps or
  repeat rows when a client read the result a page at a time.

- `from_json`, `from_csv` and `from_xml` read text as Spark does. A value of another type leaves
  its field NULL, where `from_csv` failed the query. CSV keeps the spaces around a value, reads
  quotes and escapes, and no longer ignores the options `quote`, `escape`, `comment`, `nullValue`,
  `emptyValue`, `nanValue`, `positiveInf`, `negativeInf`, `mode` and `columnNameOfCorruptRecord`.
  XML matches names in any case, keeps the last of a repeated element and reads maps. A schema
  with a `NOT NULL` field no longer crashes `from_json`, and one with a VARIANT field or a map
  whose keys are not strings is refused when the query is planned.

- A string with a time after its date, such as `2024-01-02T03:04:05`, is cast to a DATE. It failed
  the query, or was NULL with `try_cast`.

- Filters over tables can use functions that take lambdas, such as
  `WHERE exists(a, x -> x > 1)`. They failed with `No field named`.

- BINARY values in an array, map or struct are cast to a STRING as their text, not as hex bytes.

- `WHERE` sees the columns of a `LATERAL VIEW`, as in `SELECT x FROM t LATERAL VIEW explode(a) v AS x
  WHERE x > 1`. It failed because the filter ran before the view.

- A VARIANT in an array, struct or map stays one when `to_variant_object` or `CAST(... AS VARIANT)`
  makes a VARIANT of the whole, and NULL fields stay in it. Map keys that are not strings,
  intervals and two fields of the same name are refused, as in Spark. `schema_of_variant` finds the
  common type of numbers and of times.

- `JOIN LATERAL explode(a) ON condition` and `LEFT JOIN LATERAL explode(a) ON true`. A condition was
  not implemented.

- `slice` returns the rows of Spark for a start before the end of the array, as in
  `slice(array(1, 2, 3), -1, 2)`, which is `[3]` and was empty. A start of 0 and a negative length are
  errors.

- `reverse` of BINARY is BINARY with the bytes in the opposite order. It was a STRING.

- `stack` refuses values of different types in one column, as Spark does: `stack(2, 'x', 1)` gave a
  row for each. The number of rows can be any constant `INT`, as in `stack(CAST(2 AS INT), 1, 2, 3)`.

- `between(x, low, high)` can be called as a function. A number in `WITHIN GROUP (ORDER BY 1)` is a
  constant instead of the position of a column. `UNPIVOT` no longer fails with "Arrays with
  inconsistent types" when one of its columns is a constant expression.

- `from_json`, `from_csv`, `from_xml`, `to_json`, `to_csv` and `to_xml` with a column in their
  options used the options of the first row for every row of a batch. They are refused when the
  query is planned, as in Spark.

- `to_char` with a column of formats used the first one for every row of a batch. It is refused when
  the query is planned, as in Spark.

- The names of common table expressions are matched without regard to case, as in Spark, so that
  `WITH r AS (...) SELECT * FROM R` finds `r`. `spark.sql.caseSensitive = true` matches them
  exactly. As in Spark 4.2, one `WITH` clause cannot define two names that differ only in case.

- `INSERT OVERWRITE` of an Iceberg table without new rows commits a snapshot with the operation
  `delete` instead of `overwrite`, as Spark does.

- `to_json` and `to_csv` write numbers, times, intervals and the keys of maps as Spark does:
  `{"a":1.50}` was `{"a":1.5}`, `1.0E10` was `10000000000.0`, and an interval in `to_json` failed.
  `to_json` takes the options `ignoreNullFields`, `pretty`, `timestampFormat`, `timestampNTZFormat` and
  `writeNonAsciiCharacterAsCodePoint`, and refuses values other than structs, arrays, maps and
  variants.

- `variant_get` of a boolean as an integer was NULL if any other row of its batch had an integer.
  It is 1 or 0 for each row.

- Functions of strings take `BINARY` columns of tables: `regexp_extract`, `instr`, `replace`, `split`,
  `url_encode` and others. Sketch and bitmap aggregates of such columns can be merged and estimated.

- `every`, `some`, `bool_and` and `bool_or` take strings, `map_contains_key` a number of another type
  than the keys.

- `date_trunc`, `sha2`, `encode`, `decode` and `variant_get` accept a column for the unit, length,
  character set or path. `sha2` with another length is NULL.

- `DataFrame.replace` compares numbers as Spark does: `replace(1.5, 9)` also replaced every 1 in columns
  of integers. Replacing NaN, or a number that a column cannot hold, no longer fails, and
  `replace` and `fillna` cast the new value as `CAST` does.

- One value that `try_to_binary` could not read made it return NULL for every row of its batch.

- `to_number` and `try_to_number` check the text against the format as Spark does, and return the
  decimal type of the format.

- `parse_url` and `try_parse_url` return the parts of a URL as they are written, as Spark does.
  They lowered the case of the host, resolved `..`, left out a default port, returned no path for
  `/` and decoded the parameters of a query. A NULL parameter name returned the whole query.

- `unhex`, `conv`, `str_to_map`, `array_except`, `array_union`, `array_intersect` and
  `arrays_overlap` failed on some string or array columns of a table, though they worked on
  literals, and so did `to_char` with `hex`, `st_geogfromwkb` and `st_geomfromwkb` on BINARY
  columns. `json_array_length` of an object, `is_valid_utf8` of a NULL and `array_insert` at a NULL
  position are NULL.

- `from_json`, `from_csv`, `from_xml`, `to_number` and `try_to_number` no longer fail when a filter
  leaves a batch without rows. `SELECT from_json(v, 'a INT') FROM t WHERE ...` reported a missing
  schema string, although the schema was given
  ([#247](https://github.com/contrastdata/lakeserve/issues/247)).

- `assert_true` and `raise_error` no longer raise an error when a filter leaves no row to raise it
  for.

- With `spark.sql.ansi.enabled = false`, a string compared with a number, a BOOLEAN or a DATE takes the
  other's type, and is NULL if it does not convert: `'x' = 1` failed the query. An `IN` list of
  strings and numbers compares them as strings, as in Spark, so that `' 7 ' IN (7)` is false.

- `from_csv` accepts a string column of an Iceberg table. It failed unless the column was cast to
  `STRING`.

- A query that the server cancels for want of memory stops at once, and frees what it holds. One
  that could spill might go on writing spill files instead, for minutes.
- A server or worker on a node with little memory (under about 7 GiB) no longer cancels a query as
  it starts to spill, to run it again alone. Queries that spill fill the memory budget first,
  which was also the hard limit there. See [memory](docs/capacity.md#memory).
- An aggregation near the server's memory limit no longer spills while the caches still hold
  memory that they can give back. Several of its threads run out of room at the same time, and
  one was refused when another had just made the room that they all needed.
- Caches of local Parquet files now give a query all the memory that it lacks before it has to spill.
  A query could be refused a few kilobytes while they held gigabytes, because what they gave back
  still counted as the server's until the allocator returned it to the OS. It now goes to the OS at
  once. On a 4 GiB server that also keeps decoded columns, a large `GROUP BY` spilled in nearly every
  run and took ten times as long.

- `GROUPING SETS (a, b)` takes expressions without parentheses, and `ROLLUP`, `CUBE` and further
  `GROUPING SETS` nested in it. `ROLLUP` and `CUBE` take columns of several expressions, such as
  `ROLLUP ((a, b), c)`. All of them take the position of a column in the select list, as in
  `GROUP BY ROLLUP (1, 2)`. These forms failed to parse, or with `No field named`.

- `grouping_id()` and `grouping(x)` returned the bits of other columns when `GROUP BY` had grouping
  sets and another item, as in `GROUP BY ROLLUP (a), b`. They also work after `HAVING` in
  `ORDER BY`, and `ROLLUP` and `CUBE` can repeat a column, both of which failed.

- `LIKE` and `ILIKE` take `ANY`, `SOME` or `ALL` of several patterns, as in
  `s LIKE ANY ('a%', 'b%')`. They failed to plan.

- A filter on an Iceberg v3 `timestamp` or `timestamp_ns` column that another engine had promoted
  from `date` compared the days in older manifests with timestamps as plain numbers. Queries could
  skip files with matching rows, and a filtered `DELETE` could remove a file whose rows it should
  have kept. Such bounds now count as their midnight, as the Iceberg spec defines and Apache
  iceberg-rust reads them. A day that `timestamp_ns` cannot hold, such as 9999-12-31, fails with
  an error where its value is read.
- Tables partitioned by such a promoted column are now read and changed correctly too, although the
  Iceberg spec does not allow the promotion where it changes a partition value. Filters on the
  column could skip matching files, a filtered `DELETE` could remove a file whose rows it should
  have kept, deletes written after the promotion were not applied to files written before it,
  `rewrite_data_files` with `remove-dangling-deletes` could remove those deletes, conflicting
  commits went undetected, and a join of tables bucketed by the column could miss matches. In
  a table bucketed by the column, equality deletes written after the promotion now apply to files
  written before it, whose rows are in other buckets, if their equality columns include the
  bucketed one; others still do not. Reading a table with equality deletes on the column that were
  written before the promotion no longer fails.
- The join order now counts the rows that a join matches on its keys, not only those left
  by its other conditions. A join whose range condition drops almost every match, such as
  sales joined to each week's inventory before the week is known, looked cheap and could
  run far too early. TPC-DS q72 again joins the week first.
- On a cluster, workers apply `parquet.metadata_size_hint` when they read a Parquet file. They
  asked for the length of the footer, the footer and each part of the page index in turn, which
  made the first scan of many files from object storage wait on several requests for each.
- Under memory pressure, query threads now help return pages that other threads
  freed. Previously those pages could stay resident long enough for the server
  to cancel a later query that would fit on its own.
- Tuples and structs are compared by the position of their fields, as in Spark. They were matched
  by name, so that `(a, b) = (b, a)` held for every row and `(a + 0, b) = (1, 2)` found the wrong
  rows, and `(a, b) IN ((1, 2), (3, 4))` failed with `Unsupported CAST from Struct`. This covers
  comparison operators, `IN`, `BETWEEN`, `CASE x WHEN`, `nullif`, join conditions and `USING`.
  `UNION` also matched the fields of struct columns by name.

- On a single server, repeated `ORDER BY ... LIMIT` queries over one column
  can now skip Parquet rows that cannot affect the result when the limit is
  64 or less. Tracing used to prevent these scans from filling the condition cache.
- A `LATERAL` subquery may refer to the outer row in any condition, such as `u.v <= t.a`, also
  beneath an aggregate, `DISTINCT`, a window function, a `LIMIT` or a set operation. Many such
  queries failed with an internal error. Two kinds returned wrong rows: `SELECT DISTINCT` with a
  condition other than an equality repeated rows, and an aggregate with `HAVING`, or beneath
  another join or aggregate, added or missed the row of an outer row without matches. See
  [the SQL reference](docs/sql-reference.md).

- `ORDER BY` can use an aggregate that only it mentions in a query with `HAVING`, as in
  `GROUP BY k HAVING count(*) > 1 ORDER BY sum(x)`. It used to fail with "cannot resolve new
  ORDER BY aggregate through HAVING".
- A statement reading a table and a related table such as `events.files` now uses the
  same catalog entry for both, even if a commit lands while the statement is planned.
  Explicit time travel still selects its own version.
- On a cluster, a task whose start message exceeded the mesh's 64 MiB frame limit, as one carrying
  shared join builds of more than 64 MiB does, closed the connection to its worker without an error,
  interrupting every query using that connection; its retry on another worker failed the same way.
  Such a message now fails only its own query, with an error that gives its size and the limit.
- Join pruning no longer reports files or bytes saved by a rewrite that failed the plan
  sanity check. [`EXPLAIN ANALYZE` and the counters](docs/monitoring.md#join-pruning)
  show how long probe scan checks took and when the cost cutoff kept a scan intact.
- SQL `UNPIVOT` returns what Spark returns. It kept the rows whose value is NULL, also with
  `EXCLUDE NULLS`, which is the default. It ignored the aliases in `FOR k IN (a AS x)`, and with
  several value columns, `UNPIVOT ((x, y) FOR k IN ((a, b), (c, d)))`, it returned the first
  only, with the values of all of them. It failed with `Arrays with inconsistent types` when
  only some of its columns could be NULL. `DataFrame.unpivot` still keeps NULL values, as in Spark.

- `PIVOT (sum(v) FOR k IN (...))` takes a column without parentheses. It failed to parse.

- When several reads of the same ranges of a local file finished at the same moment, the server could
  keep what they read. It held that memory until it restarted, and a later read of the same
  ranges returned the old bytes if the file had been replaced in place.

- Query history recorded the rows of an operator whose row counters another operator of the same
  plan also holds, as a scan and the copy of it that planning runs apart do (the join reorder
  copies the scan of a dimension's filtered keys below an aggregation that way): each counted the
  rows of both. TPC-DS q59 at SF10 recorded its 365 dates as 730, and from its second run on chose
  a join order that took a quarter longer than the one it planned without history. Such
  operators are no longer recorded; the operators above them still are.

- A `glue` catalog that cannot fetch AWS credentials to sign a request (an instance or container
  credential endpoint, or an STS refresh, does not answer) retries it and serves held table state
  through it, as an unreachable Glue or `iceberg_rest` catalog does, instead of failing at once as
  if the request could never be signed. A Glue table that points at a metadata file that does not
  exist fails with an error naming the file, instead of as a catalog briefly unavailable.
- A `GROUP BY` over several columns could give a group another group's aggregates, or lose
  groups when its memory ran short, where two different keys have the same hash, as
  `(a, 1, NULL)` and `(a, NULL, 1)` do.
- Shared Arrow allocations count once per buffered statement. Large Arrow IPC requests
  could hit the insert memory limit even when the retained rows fit in the buffer.
- A window `ORDER BY` a date with a `RANGE` frame of days, as in `RANGE BETWEEN INTERVAL 7 DAYS
  PRECEDING AND CURRENT ROW` or `RANGE BETWEEN 7 PRECEDING ...`, ignored the bound, so that a
  rolling sum returned a running total. Frames over timestamps and of months were right. An offset
  that the ordering column does not take fails instead of being ignored.

- Windows take `0.0` and `-0.0` for equal in `PARTITION BY` and `ORDER BY`, and a NaN from a
  calculation, whose sign bit may be set, for any other NaN, as `GROUP BY` does.

- A full insert group now observes the maintenance delay even when the table has no
  explicit batch timer. Inserts under file pressure also schedule an earlier maintenance
  check for that table. If a table writer exits unexpectedly, its active group reports
  an unknown commit state and waiting groups are refused instead of hanging.
- Local Iceberg publication checks the other encodings of the new metadata version
  directly. It used to list the entire metadata directory after every write. Concurrent
  writers can share a catalog validation that starts after they arrive.
- Buffered inserts that exhaust the Iceberg metadata retries now report a serialization
  failure (PostgreSQL `40001`, HTTP `503` with `Retry-After`) when publication definitely
  failed. An unknown outcome still requires checking the table before retrying.
- A coordinator stopping on SIGTERM or SIGINT lets buffered inserts compete for a place
  to commit. Closing admission used to refuse the final flush along with new requests.
- `/v1/ingest` enforces `insert.buffer_size` across the decoded buffers of an Arrow stream,
  including compressed record and dictionary batches. An oversized stream gets HTTP 413.
- `weekday` returned -1 on Sundays, which are 6. `extract` and `date_part` of `dow` and `dayofweek`
  counted from Sunday as 0 and now count from 1, as `dayofweek()` and Spark do. They also take
  `dow_iso`, `dayofweek_iso` and `yearofweek`. PostgreSQL clients still get their `dow` from 0.

- A DECIMAL can be cast to BOOLEAN, and a BOOLEAN to DECIMAL.

- `rint` rounds a tie to the even neighbour: `rint(2.5)` is 2. It returned 3.

- `array_except` takes arrays of which only one can hold NULLs, as in
  `array_except(array(x), array(1))`, and `size(NULL)` is NULL. Both failed.

- `median(DISTINCT x)` and `percentile(DISTINCT x, p)` count equal values once. They ignored
  `DISTINCT`. `percentile` of a dictionary-encoded string column returns a string instead of
  NULL.

- MERGE planning no longer treats whole-file row counts as exact counts for partial scans or
  for operators that change which rows are returned.
- The rows of an `ORDER BY` in a query that reads a common table expression more than once could
  come back out of order when the result had several batches.

- Large SQL requests (64 KiB or more), including `INSERT ... VALUES`, now run parsing and
  planning under their own per-request CPU-slot identity (carried into execution) so noisy
  neighbours do not starve other large queries. Small requests still bypass the planning gate.
- The first query that reads one table after a restart, or after the table changed, chose how to
  read it by a race. A table of up to four data manifests has them read while the query resolves,
  and the scan read its files as they are listed if those reads had not finished when planning
  reached it, or planned them otherwise. It now always plans them, joining the reads in flight, so
  the same query gets the same plan whenever it runs.
- A cluster query that ended early, such as when its client left, could keep memory on a worker. An
  exchange that no worker had begun to read held the query's memory grant for up to 30 seconds and
  logged `no worker read an exchange partition`. Join rows that reached a worker as the query ended
  stayed there, with the grant, until the worker lost its coordinator.

- On a cluster, producers waiting for a partitioned join's runtime filter that a worker gave up
  on while it still read its build side, as when it ran out of memory or held more keys than the
  filter may, waited until the worker read its partitions to their end: they now learn it at once.
- On a cluster, a scan whose runtime filter came later than its wait read the rest of its files
  without it: a filter whose summaries of its keys likely rule out most of the files and row
  groups the scan has yet to read is now applied to them as it arrives, as Impala, Doris and
  Trino apply late filters. Any other is still left to the stage's writer, which tests each row
  by it either way.
- `MERGE` into an Iceberg table builds its hash join on the smaller side. The scan of the target
  reported no row count, so a source too large to broadcast always put the whole target, with
  the file path and metadata of every row, on the build side.
- Row-level writes to an Iceberg table with many data files that have deletes no longer spread
  every file over its own set of partitions: a `MERGE` into a table with 230 such files ran 3,735
  streams and failed with `the server ran out of memory` under a 20 GiB limit.
- A row-level write reads each Parquet position-delete file a batch at a time, instead of holding
  all of its rows, whose data-file paths the server's memory limit did not count, while it
  collects the positions of one data file.
- `sum`, `avg`, `stddev`, `variance`, `covar`, `corr` and `regr_*` over a window frame whose start
  moves, such as `ROWS 10 PRECEDING`, forget the rows that left it. One NaN or infinity made all
  later rows NaN, and a large value left its rounding error behind: the sum of two ones after
  `1e16` was -1. Aggregates such as `bool_or`, `max_by` and `skewness` failed over such frames.

- A write into many partitions of an Iceberg table closes its least recently written files when
  the memory pool refuses what its open files hold, instead of failing with `Failed to allocate
  additional ... for IcebergWriter`. Each open file holds the Bloom filters of its integer and
  string columns, so a few hundred open files could fill a server's pool. A small write sizes
  those filters by its rows, and small files of values that compress well reach their target
  size instead of ending at the uncompressed estimate of their first row group.
- A statement on an Iceberg table whose old metadata files are deleted after each commit
  (`write.metadata.delete-after-commit.enabled`) retries from the table's current metadata, or
  fails as a commit conflict, when later commits deleted the metadata file it started from. It
  failed with `No such file`. A server makes its commit attempts to one table one at a time.
- A commit to an `iceberg_local` table that was dropped while the commit ran fails with
  not-found instead of bringing the table back with files the drop deleted.
- Decoded Iceberg table metadata files take at most `iceberg.metadata_cache.size_limit` bytes,
  a sixty-fourth of the server's memory unless set, rather than up to 4,096 files of any size: a
  table that commits every second kept thousands of versions of its snapshot list.
- A NaN is greater than any number wherever it comes from, as in Spark. On x86, the NaN of
  `inf - inf`, `0 * inf`, a sum over both infinities or `sqrt(-1)` has its sign bit set, as has
  `-double('NaN')` and the NaN in many Parquet files that pandas and DuckDB wrote. `ORDER BY` and
  `sort_array` put such a NaN first, `max` and `greatest` passed over it, and `WHERE x > 2` left
  out its rows. Results can change for tables that hold such values.
- `max` of a floating-point column of Parquet files reads the column unless their footers count
  no NaN. It returned the greatest number of the footers, which leave NaNs out.

- `CREATE TABLE` with a `VARIANT` column in an Iceberg REST or local catalog stores Iceberg's
  `variant` type, as `ALTER TABLE ... ADD COLUMN` does. It stored a
  `struct<value: binary, metadata: binary>`, which other engines read as a struct.
- `compute_table_stats` skips `VARIANT` columns, as Iceberg's action skips every non-primitive
  column, instead of failing with `iceberg_theta_sketch does not support input type`.
- `UPDATE` and `MERGE` can write a `VARIANT` value computed from the row, and any struct whose
  table type has required fields. They failed with `Unsupported CAST from Struct(...)`.
- `compute_table_stats` and `ANALYZE TABLE ... FOR COLUMNS` work on an Iceberg table whose
  data files each hold one value in every column, such as a table partitioned by the columns
  that vary, or one of single-row inserts. They failed with `Physical input schema should be
  the same as the one converted from logical input schema`.
- The installer verifies that the downloaded binary can start before replacing an existing
  installation. If the new build cannot run, the installer fails and keeps the previous binary.
- A filter that holds a list of a column's values and another condition on that column, as
  `year IN (1999, 2000) AND year = 1999` does where an outer query's filter meets a subquery's or
  CTE's, is reduced to the values both admit (`year = 1999`). Estimates took the two as independent
  conditions, so a dimension filtered this way was estimated at a small fraction of the rows it
  keeps, and so were the joins above it. Join order and the choice of each join's build side
  followed those estimates on a statement's first run, before history corrected them.

### Added

- `ALTER TABLE ... ADD PARTITION`, `DROP PARTITION` and `PARTITION ... RENAME TO PARTITION`, and
  `TRUNCATE TABLE ... PARTITION`, for tables of files. `DROP`, `RENAME` and `TRUNCATE` need a managed
  table: the partitions of an external table are the directories that it has files in, and its files
  are not deleted.

- Most of pandas on Spark (`pyspark.pandas`) works: `describe`, `std`, `skew`, `mode`, `prod`,
  `rolling`, `ewm`, `interpolate`, `nlargest` of groups, the default index and more. They failed
  because the functions that it calls were missing. Methods that run Python code on the server,
  among them most of `.str`, are still not available. See
  [pandas on Spark](docs/spark-connect.md#pandas-on-spark).

- `sum` and `avg` of a TIMESTAMP give the seconds since 1970 as a DOUBLE, as in Spark.
- `SHOW PARTITIONS t`, also with `PARTITION (p = 1)`, and `catalog.listPartitions` list the partitions
  of a table of files. `MSCK REPAIR TABLE t`, `ALTER TABLE t RECOVER PARTITIONS` and
  `catalog.recoverPartitions` work too. A table has the partitions of its directories, so these
  only make it look for files again, which `REFRESH TABLE` now does as well.
- [Avro files](docs/sql-data-sources.md#avro) can be read and written, with the types, the options and
  the schemas that Spark gives them: `read_avro('events/*.avro')`, `CREATE TABLE ... USING avro` and
  `spark.read.format("avro")`. They were refused.

- Temporary functions in SQL: `CREATE TEMPORARY FUNCTION f(x INT, y INT DEFAULT 1) RETURNS INT RETURN
  x + y`. The body is an expression or a query, and `RETURNS TABLE (...)` makes a function for the
  `FROM` clause. `DESCRIBE FUNCTION`, `SHOW USER FUNCTIONS` and `DROP TEMPORARY FUNCTION` know them.
- Iceberg writes follow `write.manifest.compression-codec` and `write.manifest.compression-level`.
  Manifests of tables that set no codec stay uncompressed, which is fastest to read. With
  `write.summary.partition-limit`, the summary of a snapshot that changes no more partitions than that
  says what it adds to each of them and removes from it.
- Iceberg writes take `snapshot-property.<key>` as an option or, for a whole session, as
  `spark.sql.iceberg.snapshot-property.<key>`, and add it to the snapshot's summary. The session
  settings `spark.sql.iceberg.distribution-mode`, `compression-codec`, `compression-level`,
  `merge-schema`, `shred-variants` and `variant-inference-buffer-size` work too; they were ignored.

- [Write-audit-publish](docs/iceberg.md#write-audit-publish) for Iceberg tables with
  `write.wap.enabled=true`, which refused every write: `spark.wap.branch` sends reads and writes to a
  branch, `spark.wap.id` stages a write's snapshot, and `publish_changes` and `cherrypick_snapshot`
  publish one.
- Iceberg writes follow `write.delete.parquet.*` for the codec, level and sizes of position delete
  files, `write.parquet.stats-enabled.column.<name>` and `write.parquet.bloom-filter-ndv.column.<name>`.
  They were ignored: delete files always had the settings of data files.

- `table.branch_<name>` reads and writes an [Iceberg branch](docs/iceberg.md#branches): `INSERT`,
  `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE` and `TRUNCATE` commit to it and leave `main` alone,
  as does a DataFrame write with the option `branch`. `table.tag_<name>`, `table.snapshot_id_<id>` and
  `table.at_timestamp_<milliseconds>` are read.

- `st_srid` and `st_setsrid`, the identifier in `st_geomfromwkb(wkb, srid)` and the byte order in
  `st_asbinary(shape, 'XDR')`. `typeof` names the types of shapes, such as `geometry(4326)`, and WKB
  that is not valid fails with Spark's conditions.
- `df.sameSemantics` and `df.semanticHash` work. `df.storageLevel` and `df.is_cached` tell what
  `df.cache()`, `df.persist()` and `CACHE TABLE` asked for; they always said memory and off-heap.

- `INSERT INTO t BY NAME REPLACE WHERE ...` matches the columns of the query by name, as in Spark.
  Without `BY NAME` it still matches them by position.

- `DataFrame.observe` computes named metrics, such as `count(*)` or `max(v)`, of the rows that pass
  through a query while it runs, and an `Observation` gives them when it ends.

- On a cluster, a scan that an embedding server registers can take part in
  [runtime filters](docs/cluster.md#extension-operators): a join on one worker narrows it on the
  others to the keys of its build side. A filter of a small build now carries the keys
  themselves, as in one process, so that such a scan can look them up in an index.

- `DECLARE VARIABLE`, `SET VAR` and `DROP TEMPORARY VARIABLE`. A query reads a variable by its name,
  or as `session.name` if a column has that name.

- Recursive common table expressions: `WITH RECURSIVE r AS (anchor UNION ALL recursive term)`, on
  one node and on a cluster. `MAX RECURSION LEVEL n`, `spark.sql.cteRecursionLevelLimit` (100) and
  `spark.sql.cteRecursionRowLimit` (1,000,000) bound them, and the definitions that Spark rejects
  fail with its error classes. These queries were rejected as not implemented.

- Numbers and strings can be cast to every type of interval, as in `CAST('1 2:3:4.5' AS INTERVAL DAY
  TO SECOND)`, `CAST(90 AS INTERVAL MINUTE)` or `CAST('1-2' AS INTERVAL YEAR TO MONTH)`.

- `column:path` reads a part of a `VARIANT`, as in `v:items[0].price::DECIMAL(10,2)`. It was a syntax
  error.

- Casts of a `VARIANT`, `variant_get` and `try_variant_get` to arrays, maps and structs, which were
  refused, and from strings: `try_variant_get(v, '$.s', 'INT')` of `"12"` was `NULL`. A value that does
  not fit fails with `INVALID_VARIANT_CAST`.

- The methods of [`spark.catalog`](docs/spark-connect.md#catalog-api) that are new in PySpark 4.2:
  `dropTable`, `dropView`, `createDatabase`, `dropDatabase`, `truncateTable`, `analyzeTable`,
  `getTableProperties` and `getCreateTableString`. `refreshByPath`, `cacheTable`, `uncacheTable`,
  `isCached` and `clearCache` work too.

- `GROUP BY session_window(ts, '5 minutes')`, which groups rows that follow each other within a gap. The
  gap can depend on the row. It was rejected as not implemented.

- Iceberg tables with `write.object-storage.enabled` [spread their files over hashed
  directories](docs/iceberg.md#table-properties), as Iceberg does, so that an object store serves
  more requests at once. The property was ignored.

- Scans of local Parquet files that a text index, equality index or page statistics narrow to some
  rows now keep the [decoded columns](docs/monitoring.md#decoded-parquet-batches) they read, as full
  scans do. A grouped count over an indexed text search no longer decodes its grouping column on
  every run. Columns with few distinct strings take as little as a sixteenth of the memory.

- `<table>.changes` of Iceberg tables lists the rows that each snapshot inserted and deleted, with
  `_change_type`, `_change_ordinal` and `_commit_snapshot_id`. The options `start-snapshot-id`,
  `end-snapshot-id`, `start-timestamp` and `end-timestamp` choose the snapshots. See
  [Changes](docs/iceberg.md#changes).

- `CALL system.create_changelog_view(table => 't')` makes a temporary view of an Iceberg table's
  changes without the rows that a write only copied. With `identifier_columns` it pairs the two
  sides of an update, and with `net_changes` it has only what is left of all changes.

- Queries over strings that repeat within a batch of rows work once on each string: `LIKE`,
  the functions with a regular expression, `length`, and `count(*)` grouped by one string column.
  The rows have to share the string in memory, as those of a dictionary-encoded Parquet page do.
  Kept [decoded columns](docs/monitoring.md) now share repeated strings of plain pages as well,
  and take less memory.

- `approx_count_distinct(x, error)` takes the relative error that the estimate may have, also as a
  window function and in the DataFrame API, and counts `FLOAT` and `DOUBLE` values. Both were refused.
  The estimate has an error of 0.8%; a count that is to be closer is exact.

- `approxQuantile` and `freqItems` of a DataFrame over
  [Spark Connect](docs/spark-connect.md). The quantiles are exact when the error asked for is 0.

- `PIVOT` and `UNPIVOT` after an alias, as in `FROM (SELECT ...) t PIVOT (...)`, and after a join,
  which they then take as a whole. They were syntax errors.

- XML files are read as in Spark: `spark.read.xml(path, rowTag="book")`, `read_xml`, and tables and
  views `USING xml`, with an inferred schema or a given one and Spark's
  [options](docs/sql-data-sources.md#xml). `spark.read.xml` also reads a DataFrame of strings, and
  `schema_of_xml` gives the schema of a text.
- `WITH ('key' = 'value', ...)` after the name of a table gives options to one read or insert, as in
  Spark: ``SELECT * FROM csv.`data.csv` WITH ('header' = 'true')`` or
  `INSERT OVERWRITE t WITH ('overwrite-mode' = 'dynamic') VALUES (1)`. A property or option given twice
  in one list is an error.

- [Pipe syntax](docs/sql-reference.md#queries): `FROM t |> WHERE v > 10 |> AGGREGATE sum(v) AS s
  GROUP BY k |> ORDER BY s DESC`, with the operators of Spark 4.1: `SELECT`, `EXTEND`, `SET`,
  `DROP`, `AS`, `WHERE`, `AGGREGATE`, joins, set operations, `PIVOT`, `UNPIVOT`, `TABLESAMPLE`,
  `ORDER BY`, `LIMIT` and the like.

- `SHOW CURRENT NAMESPACE`, and `REFRESH 'path'`, after which queries of the files at the path see
  new ones at once. They were syntax errors.

- `spark.read.json(df)` and `spark.read.csv(df)` parse a DataFrame of strings, with the options of the
  file readers and, without a schema, the types that the strings have. They were rejected.

- `ALTER DATABASE ... SET` and `UNSET DBPROPERTIES`, `SET LOCATION` and `COMMENT ON DATABASE`, also
  with `SCHEMA` or `NAMESPACE`, in memory, Iceberg REST and Glue catalogs. They were rejected.

- Correlated subqueries of more forms: `(SELECT a WHERE a > 1)` that reads only the outer row,
  `EXISTS` and `IN` with an aggregate, `HAVING`, `LIMIT` or a set operation, subqueries with a CTE, a
  window or nested aggregates, and those in `HAVING`. They failed with "Physical plan does not
  support logical expression".

- `POST /v1/traces` takes traces from OpenTelemetry's SDKs and Collector (OTLP over HTTP) and
  writes them to an Iceberg table with the columns of the Collector's ClickHouse exporter. The
  first request creates `otel_traces`. Table formats can supply rows of their own. See
  [OpenTelemetry traces](docs/opentelemetry.md).

- Incremental reads of Iceberg tables: with the options `start-snapshot-id` and, if wanted,
  `end-snapshot-id`, a read returns only the rows that appends added after one snapshot, up to another
  or the current one. The options were refused.

- `df.transpose()` gives a row for each column and a column for each row, up to
  `spark.sql.transposeMaxValues` (500) rows. It was rejected.

- `*` and `t.*` as arguments of any function and in `IN` lists, as in `coalesce(*)`,
  `concat(t.*, 'x')`, `struct(* EXCEPT (b))` or `2 IN (*)`. They failed with "Physical plan does not
  support logical expression Wildcard". `count(t.*)` is refused, as in Spark.

- The join reorder can price the files and row groups that a join's dynamic filter lets
  the scans of its probe side skip, from the key bounds in the files' footers. Set
  `optimizer.scan_read_weight = 0.1` to enable it. It can help where a small dimension's
  keys lie in a narrow range, such as a few days of dates, and the fact table is clustered
  by that key. It is off by default.
- The table function `sql_keywords()` lists the keywords of the SQL dialect.

- The metadata columns of Iceberg tables: `_file`, `_pos`, `_spec_id` and `_partition` say where a row
  is stored, and `_row_id` and `_last_updated_sequence_number` give its lineage in format version 3.
  A query reads them by name, as in `SELECT *, _file FROM t`; `*` leaves them out.

- `GROUP BY a, b GROUPING SETS (...)` whose sets leave out some of the listed expressions or name them
  in another order. It was refused.

- Spark Connect runs as-of joins, as `merge_asof` of pandas on Spark and `DataFrame._joinAsOf` ask for
  them, and `DataFrame.nearestByJoin`. An as-of join by a column of each side and equal keys sorts
  both sides and reads them once.

- `HAVING` without `GROUP BY` and aggregates (`SELECT 1 FROM t HAVING true`), and `HAVING` conditions
  that are numbers or strings, which are read as `BOOLEAN`.

- `percentile_cont` and `percentile_disc` with `WITHIN GROUP` over a window.

- A server built with extra sources can buffer small inserts into their tables as it does for
  Iceberg's: `INSERT ... VALUES`, `/v1/ingest`, batching properties and producer retries. A source
  implements one append call. See
  [Sources that take appends](docs/architecture.md#sources-that-take-appends).

- A server built with `Server::with_aggregate_function` adds an aggregate function to SQL.
  Workers need the same registration. See
  [the server's extensions](docs/architecture.md#building-a-server-with-extensions).

- The options of Spark's JSON reader: `mode`, `columnNameOfCorruptRecord`, `multiLine`, `lineSep`,
  `dateFormat`, `timestampFormat`, `timestampNTZFormat`, `timeZone`, `primitivesAsString`,
  `prefersDecimal`, `inferTimestamp` and those that start with `allow`. They were ignored. Files
  that are read with one of them, or into a column `_corrupt_record`, are read
  [as in Spark](docs/sql-data-sources.md#json). `from_json` and `schema_of_json` take them too.

- [Write-audit-publish](docs/iceberg.md#write-audit-publish) for Iceberg tables with
  `write.wap.enabled=true`, which refused every write: `spark.wap.branch` sends reads and writes to a
  branch, `spark.wap.id` stages a write's snapshot, and `publish_changes` and `cherrypick_snapshot`
  publish one.

- A `schema` argument of `read_json`, `read_csv` and `read_files`, as in
  `read_json('a.json', schema => 'id BIGINT, tags ARRAY<STRING>')`.

- Servers embedding Lakeserve can [run custom scans and partition-local operators on
  workers](docs/cluster.md#extension-operators). A scan defines the units of work that
  the planner must keep together.

- `ORDER BY ... LIMIT` over Parquet files with small pages, such as those of Iceberg tables with a
  [text index](docs/iceberg.md#text-indexes), reads the columns it only returns for the rows it
  keeps more often. The choice counted on pages of 20,000 rows, and now takes the number of pages
  from the files' footers. See `lakeserve.optimizer.late_materialization_min_bytes` in
  [SQL settings](docs/sql-settings.md).

- The metadata tables `entries`, `data_files`, `delete_files`, `partitions`, `position_deletes`,
  `all_entries`, `all_files`, `all_data_files`, `all_delete_files` and `all_manifests` of Iceberg
  tables, with the columns they have in Spark. They were rejected.

- `CALL system.add_files` lists existing Parquet files in an [Iceberg table](docs/iceberg.md#add_files)
  without copying them, with partitions from their directories. It was refused.

- Iceberg's `rewrite_position_delete_files` procedure, with its `options` and `where`. It replaces the
  many small delete files that merge-on-read writes leave with few, drops the deletes from data files
  that are gone, and turns those of a table upgraded to format version 3 into deletion vectors.

- `CALL system.rewrite_manifests` for Iceberg tables lists the files of the current snapshot in fewer,
  larger manifests, ordered by partition, so that queries read less metadata. It was refused.

- `CALL system.register_table` creates an [Iceberg table](docs/iceberg.md#register_table) in a catalog
  from its metadata file, for instance to bring back a dropped one. It was refused.

- `from_json` and tables of JSON files read and write VARIANT columns. `from_json`, `from_csv` and
  tables of JSON, CSV and XML files take intervals.

- Time travel on metadata tables, as in `SELECT * FROM t.files VERSION AS OF 'audit'`. SQL rejected
  it, and the DataFrame reader ignored options such as `snapshot-id` for them.

- `TABLESAMPLE (n ROWS)`, which keeps any `n` rows of a table. It was rejected as not implemented.

- [HTTP producers](docs/ingest.md#producer-retries) can retry an insert after a lost
  reply or a restart. The table records each producer's last sequence with the Iceberg
  commit. Ordinary requests without a producer retain their existing append semantics.

- `FROM source INSERT INTO a SELECT ... INSERT INTO b SELECT ...`, which inserts into several tables,
  each with its own `SELECT` and `WHERE` of the source. It was a syntax error.

- `CREATE TABLE t LIKE source`, which copies the columns, partitioning and format of a table, or the
  columns of a view. It was rejected as not implemented.

- A value in place of a lambda, as in `transform(array(1, 2), 0)` or `filter(a, b > 1)`, which is the
  result for every element. It was refused.

- New files of Iceberg tables with a [text index](docs/iceberg.md#text-indexes) hold narrow
  columns, such as a severity, a service name or a timestamp, in pages of about 8 KiB instead of
  1,024 rows. Counts of matches by such a column read and decode fewer, larger pages. Rewrite
  older files to benefit. An explicit `write.parquet.page-row-limit` still holds for every column.

- Experimental [Iceberg text indexes](docs/iceberg.md#text-indexes) are available by default.
  Use `CREATE INDEX name ON table USING text (column)` to index new and rewritten
  files. Only declared columns are indexed. Existing declarations take effect on
  upgrade unless you set `iceberg.text_indexes = false`. Upgrade coordinators and
  workers together for the new protocol that carries exact row selections.
  Writes and compaction target 128 MiB files when building indexes to leave room
  for the final index merge. Explicit file size settings still take precedence.
  `has_token`, `has_token_prefix` and `has_phrase` also work on unindexed data.
  `SHOW INDEXES EXTENDED FROM table` reports [coverage](docs/iceberg.md#checking-coverage)
  from manifests. Add `VERIFY` after `EXTENDED` to check the index directories.
  [`ALTER TABLE table MATERIALIZE INDEX name`](docs/iceberg.md#materializing-an-index)
  covers existing files in batches without rewriting Parquet. Use
  `system.materialize_index` for previews, byte limits and repair.
  Substring searches (`LIKE '%word%'`, `contains`, `instr`) and simple `RLIKE`
  patterns on an indexed column [can use the index too](docs/iceberg.md#text-indexes).
- Iceberg tables can set their own [insert batching](docs/ingest.md#batching-by-table)
  window, byte and statement triggers and share of a coordinator's buffer. Writing
  and publishing stay in one job by default. Set `insert.adaptive = true` to let
  busy tables publish two full writer jobs together. A table can set a positive
  `lakeserve.ingest.write-bytes` to prepare files on its own schedule or zero to
  keep a single job regardless of the server setting. The server reports
  time waiting, writing and publishing, and refusals due to table limits and small files.
  Maintenance checks a pressured table before the next catalog scan and shares slots
  among ready tables of equal priority in order of their last check.
- The server warns when other files on the block cache's disks leave it less than half its size,
  and logs when it has its space again. The cache keeps a fifth of each disk free, so on a disk
  that other files fill it shrinks to 1 GiB, and queries found little of what they read cached
  without any sign of why.
- A single server keeps decompressed pages of immutable local Parquet files in memory across
  queries, so repeated scans skip decompression. Files need an entity tag. The cache takes the
  decoder's buffer without copying it, can keep a bounded share of pages on their first read and
  shares the existing page budget with remote scans. It works with the disk block cache disabled.
  Set `parquet.decompressed_pages.local = false` to turn it off.
- `POST /v1/ingest?table=<name>` (Experimental) appends newline-delimited JSON or an Arrow IPC
  stream, optionally gzip-compressed, to an Iceberg table through the insert buffer, and answers
  the rows and the snapshot that holds them. Inserts into tables with
  `lakeserve.maintenance.enabled = true` slow down and then are refused with `Retry-After` while
  a partition's small files outrun maintenance. New settings `insert.interval_ms`,
  `insert.commit_size` and `insert.buffer_size`, and `lakeserve_insert_*` metrics. See
  [inserting rows](docs/ingest.md).
- `CACHE TABLE`, `UNCACHE TABLE` and `CLEAR CACHE` run, and so do the methods `cacheTable`,
  `uncacheTable`, `clearCache` and `isCached` of `spark.catalog`. They have no effect on reads, as the
  server decides what it holds in memory. `CACHE TABLE name AS query` creates a temporary view.

- Background table maintenance (Experimental). A coordinator with `maintenance.enabled` maintains
  the Iceberg tables that set `lakeserve.maintenance.enabled`: it merges their small data files,
  partition by partition, with a merge selector after ClickHouse's that bounds how often a byte
  is rewritten; rewrites files with many deletes; expires snapshots past their age or a cap on
  their count; and computes statistics that are missing or stale, so maintained tables need no
  `ANALYZE`. Each action is the SQL procedure that does the same, run at background priority;
  compacted files are written as inserted ones are. `lakeserve start` turns it on, and the new
  tables of its catalog `local` are maintained, through the new `table_defaults` of
  `iceberg_local` catalogs. Table properties `lakeserve.maintenance.*` override the policy.
  `GET /v1/maintenance` and `lakeserve_maintenance_*` metrics report it. See
  [background table maintenance](docs/maintenance.md).
- `rewrite_data_files` takes `files`, a list of data file paths to rewrite exactly.
- The Iceberg procedure `rewrite_data_files` (Experimental) compacts data files as Iceberg's
  Spark procedure selects and groups them: `binpack` or `sort`, a `where` filter on partition
  values and column bounds, and Iceberg's options. The new files keep the data sequence number
  of the snapshot it read, so deletes committed meanwhile still apply, and are written with the
  table's write properties and sort order. Parallel rewrite inputs now share one memory
  allowance, leaving room for Parquet encoding. The procedure commits one `replace` snapshot
  and deletes the files it wrote if the commit fails. See [`rewrite_data_files`](docs/iceberg.md#rewrite_data_files).
- The Iceberg procedure `expire_snapshots` (Experimental) removes snapshots by Iceberg's retention
  rules (`older_than`, `retain_last`, `snapshot_ids`, the `history.expire.*` properties and the
  retention of each branch and tag), commits, and then deletes the data, delete, manifest,
  manifest list and statistics files that no remaining snapshot reaches. A branch keeps its
  newest table statistics when the snapshot that holds them expires. The final reachability read
  and file deletes share a commit turn with writers on this server. On REST, an expiry
  that cannot verify its exact predecessor reports the metadata commit and deletes no files.
  Refuses tables with `gc.enabled=false`. See [snapshot expiry](docs/iceberg.md#snapshot-expiry).
- A statistics refresh leaves superseded Puffin files for orphan cleanup. When a REST expiry
  carries statistics to a kept snapshot, it uses a fresh file so a delayed commit cannot
  reattach a path that has since been garbage-collected.

- `SHOW CREATE TABLE` for tables and views, `DESCRIBE QUERY`, and `DESCRIBE TABLE t column`. They were
  rejected as not implemented.

- `SET` lists the settings that the session changed, and `SET key` shows the value of one. They were
  rejected as not implemented.

- `try_parse_json` returns NULL, and `parse_json` fails, for text that continues a number or a word,
  such as `1.2.3`, `1,2` or `truex`, as in Spark. It read the part before that.

- `EXECUTE IMMEDIATE`, which runs a statement given as a string or a variable, with values for its
  parameters after `USING` and variables for its row after `INTO`. It was a syntax error.

- `ALTER VIEW` with `AS` a query, `RENAME TO`, `SET TBLPROPERTIES` and `UNSET TBLPROPERTIES`. It was
  rejected as not implemented.

- The words `epoch`, `now`, `today`, `tomorrow` and `yesterday` stand for a date or a time where a
  constant string is cast to one, written after `DATE` or `TIMESTAMP`, or compared with one, as in
  `WHERE d >= 'yesterday'`. They failed as malformed.

- `round` and `bround` of `-0.0` return `0.0`, as in Spark.

### Faster

- On a cluster, a grouping that made at least three groups of every four rows when it last ran
  sends its rows to the workers that own their groups at once. Grouping them on each worker first
  reduced hardly anything. ClickBench q32 takes 38% less time on two workers of 4 cores.

- On a cluster, groupings whose groups are many are finished by partitioning them first, so that each
  part is aggregated in the cache, as one process already does. On two workers of 4 cores ClickBench
  q32, which makes 35 million groups, takes 17% less time, and 74% less with 1.75 GiB a worker,
  where it no longer spills.

- Queries whose expressions are long or nest deeply are planned faster. A sum of 80 terms took the cube
  of its length and is planned ten times faster, and functions between nested `IF`s or `CASE`s doubled
  the time with each level, so that 20 levels did not finish.

- On a single server, a query that ran before takes the plans kept of it whatever number of other
  queries runs. The server used to plan it again, twice, for each number of cores that these left
  it, and kept a copy of its plans for each. Only plans that depend on that number, such as how some
  distinct values are counted, are still kept for each.

- A query of one small Iceberg table that neither groups nor sorts it, such as a lookup by key, is
  planned without running its filter first. Planning does that to estimate joins and groups, which
  such a query has none of. Nor does it read column values or statistics files for estimates.

- On a cluster, an inner join of a large table with small ones uses every worker also when the large
  table is on the build side, as it is when filters leave few of its rows. One worker used to read
  all of the large table, or each of them did. Its files are now split between the workers, and each
  reads the small tables whole. Such tables are also read in more parts at once, which shortens the
  first read of many files from object storage. On TPC-DS the 12 queries with such joins take 5% less
  time when first run, and up to 18% less. See
  [Join distribution](docs/performance-tuning.md#join-distribution).

- The first query over a table on a local disk takes less time on a server with many cores. Its
  scan reads each row group in many small parts at once, and a volume that serves a limited number
  of reads a second, such as a general-purpose EBS volume, was busy with them long before its
  bandwidth was. A part now asks the disk for the megabyte around its pages, which the other parts
  read next, and small reads that wait for the disk are asked for together.

- The first query over files on a local disk on Linux reads only what it needs. The kernel took a
  long read for the start of a sequential one and read on past its end, about half a megabyte for
  each range on a disk that serves 256 KiB at once, and more on one that serves larger requests.

- On a cluster, workers spend less time on the strings they send each other. They check whether
  a batch's strings are valid UTF-8 once for all of them rather than one by one, and with SIMD
  instructions, which matters most for text that is not ASCII. On two workers, ClickBench queries
  that group by such strings take 5% to 15% less time.
- A request to `POST /v1/query` that names no `session` costs less: the server makes its session
  from parts that all sessions share, rather than deriving Spark's defaults and building the
  logical optimizer's rules for each, and records it without waiting for another task.

- Queries of wide tables start sooner, also those that read few of the columns. A lookup that
  returns whole rows takes 28% less time on a table of 400 columns, 18% less on one of 200 and a
  tenth less on one of 50 to 100, when the server has not run the same query before. How the columns
  of a table's files decode is worked out once for a scan instead of for each part of a file, and
  columns are found by their names without comparing all of them.

- Sorts of more than 256 MiB a partition in memory merge at most about 256 sorted parts at once.
  They made one of each MiB before, so that the merge waited for memory with thousands of them. On
  one server, `CREATE TABLE ... AS SELECT ... ORDER BY` over 28.8 million rows took 40% less time.

- An aggregation that runs short of memory aggregates the rows it holds before it writes any to
  disk, and writes only once the groups themselves outgrow the memory. Distinct counts per group
  that spilled on a server with 3 GB take 2 seconds instead of 15. Rows that did go to disk are
  read back whole where memory allows, instead of being split and written again. Aggregations with
  string keys or string states spill as before.

- `GROUP BY` on long strings takes 3% to 5% less time.

- A `GROUP BY` on several columns can keep more groups in memory before spilling to disk.
  When all the values of a key and their null bits fit in four bytes, each slot in the
  group table takes eight bytes instead of sixteen.

- A query that joins a large table with a small one, and groups by or returns a part of the small
  one's strings, such as `substr(i_item_desc, 1, 30)` or `regexp_extract(url, '^https?://([^/]+)',
  1)`, computes it once for each row of the small table rather than for each joined row. This
  holds for `substr`, `left`, `right`, `upper`, `lower`, `trim`, `replace` and the regular
  expression functions with constant arguments that cannot fail. At scale 10, TPC-DS q23a and q23b
  take 13% and 17% less time on one server, and a grouping by the first word of a description 93%
  less.

- A `GROUP BY` on two to four columns, at least one of them text, takes less time when few of the
  combinations of values differ, such as service and severity in a table of logs. Rows of a batch
  that repeat a combination are recognized without reading the strings, and each combination is
  looked up once. Over ten million log rows this took 21% to 29% less time and about half the CPU.

- Queries that keep some of the rows of a text column with few distinct values take a little less
  time. The dictionary codes in a Parquet file are unpacked straight into the 16 bits they are
  kept in. Searches of ten million log rows that count by such columns took 9% less time.

- A server on a host that has just booted is ready in a quarter of the time: 0.14 seconds rather
  than 0.54 on x86-64 and 0.09 rather than 0.35 on ARM64, on hosts with four cores. The Linux
  binaries are a quarter smaller and have the code that usual queries call in one place. The
  server is ready once it has read that code, and reads the rest ten seconds later.

- The first queries on a host that has just booted are faster on a cluster and for PostgreSQL and
  Spark clients: on hosts with four cores, short queries on a cluster take a quarter less time
  and the cluster is ready a tenth sooner. The code that these use is now among the code that a
  server reads before it is ready, which takes a single server about 10 ms longer.

- Short queries that run again and again start sooner. The server keeps the scan it makes of a
  table's current snapshot until the next commit, instead of converting the table's schema again
  for every query, and looks for repeated parts only in plans where two parts read the same
  tables.

- Planning a query takes about 6% less time. The planner hashes columns and expressions with a
  faster hash, and keeps what it knows of filters, joins and schemas that a rule leaves as they
  are.

- A query on a server short of memory spills less where it groups by several columns and the
  values of a text column repeat, such as a product's name in a report by product, store and day.
  Once its memory runs out, equal texts of the groups are held once. TPC-DS q67 at scale 10 takes
  26% less time on two workers with 2 GiB and writes a fifth as much to disk. With 1.5 GiB it
  takes as long as before.

- Grouping by one integer column whose values lie close together takes less time with thousands
  of groups or more: 37% to 47% less for 10,000 and 100,000 groups.

- A `GROUP BY` of many distinct numeric keys that runs short of memory writes its rows to disk
  rather than run out and start again. On six million rows, one such query takes about 40% less
  time with 320 to 384 MiB.

- On nodes with many cores, exchanges between the stages of a query no longer make their inputs
  wait for each other. A grouping by many keys that spent most of its time there took 1.1 s
  rather than 5.7 s on 192 cores.

- `NOT EXISTS`, `EXISTS`, `LEFT` and `FULL` joins whose build side is hashed mark the rows that
  matched without a lock. One that few rows matched took 0.35 s rather than 3 s on 192 cores.

- A subquery or common table expression that a query reads in several places is also computed once
  where its result leaves out a column that it groups by. Such copies were not recognized as the
  same: on a cluster, each could run in full. TPC-DS q23a and q23b at scale 10 over plain Parquet
  tables take 38% and 36% less time on two workers with 2 GiB, and 39% less CPU. Over Iceberg
  tables they were fast already and take as long as before.
- Tables with equality deletes, which streaming upserts write, are read nearly as fast as tables
  without deletes. With 1% of the rows upserted in ten commits, TPC-H at scale 1 takes 0.7 seconds
  rather than 106. A server finds the rows that the deletes delete of a data file once, by reading
  its key columns, and after another commit looks up only the keys that the commit deletes.
- Compaction, `DELETE`, `UPDATE` and `MERGE` read files with deletes as queries do. On a table at
  scale 10 with 1% of the rows upserted in ten commits, compaction takes a quarter of the time and
  the commands a sixth. With position deletes or deletion vectors, the commands take less than half.
- Tables with merge-on-read deletes are read faster. With 1% of the rows deleted, TPC-H takes 40%
  less time at scale 1 and 33% less at scale 10 with position delete files, and 31% and 25% less
  with deletion vectors. The rows that deletes leave of a file are a mask that its columns are
  decoded with, rather than runs of rows that each start the decoders again, filters are evaluated
  on the rows as decoded where few are deleted, and top-N queries and joins skip the row groups of
  such files as they do those of others.
- A query that grows after another one freed memory gets that memory at once. On a server at its memory
  budget, its first operator to grow could return all of it to the operating system first, while
  the query waited: about 0.4 seconds on a server with 20 GiB, for queries that take 0.15.
- A worker that opens a file for the first time takes its footer from the coordinator that planned
  the scan, if that still holds it in its disk block cache, rather than from object storage
  (`lakeserve.distributed.peer_cache_reads`). It takes what the coordinator does not hold, or does
  not send in time, from object storage as before, and the coordinator fetches nothing for it.
  First runs of TPC-DS at scale 10 on two workers took 10% less time with rows near date order, 14%
  less with rows in date order and 6% less for the median query with rows in no order, against a
  store that answers in 30 ms. Workers use this only with coordinators of this version on.
- A server that runs short of memory gets back the empty memory that its idle threads kept, rather
  than count it against queries. On workers with 2 GiB, large joins and aggregates spill less.
- A repeated query over an Iceberg table with filters on two or more columns that it does not return
  finds its join order again. The columns came in another order from run to run, so that the server
  searched for the same join order once for each: 55 ms for TPC-DS query 64.
- An allocation starts to load the free block that the next one takes, which it otherwise waits for.
  TPC-DS at scale 10 uses 1.4% less CPU.
- Scans, joins and aggregates over columns with NULLs, and joins on integer keys, use less CPU.
  TPC-DS at scale 10 takes 10% less time and 12% less CPU on eight CPUs, and TPC-H 6% less time.
  - Reading Parquet: values and dictionary indices are unpacked, and delta-encoded integers added
    up, a vector at a time where the CPU has AVX2. The values of a column with NULLs move to their
    rows 64 at a time.
  - Packing nullable columns into group and join keys takes no branch per row. TPC-DS q22 takes 37%
    less time.
  - Joins on one integer key whose values lie close together look keys up without a branch per row,
    and pass an exact bitmap of the keys to the scan of the other side in place of a Bloom filter.

- Grouping by integers, dates and timestamps can use less CPU. When sending rows straight to
  partitions, the engine can hash the keys as it packs them. Five such queries on
  six million rows used 3% less CPU on four cores.
- Aggregates over windows take a fraction of the CPU time that they took: running totals, moving
  sums, averages, counts, minimums, maximums, deviations and percentiles, `collect_list`,
  `collect_set`, `first` and `last`, over `ROWS` and `RANGE` frames. The frames of many rows are
  found and evaluated in one loop, where each row took a search, arrays of one row and a boxed value
  of its own. Running medians and moving `collect_set`s no longer take time that grows with the
  square of the rows.

- Shuffling rows between workers uses smaller row indices when the rows come from one batch.
  Twelve grouping queries on six million rows took 3% less time on two workers.

- Short queries that shuffle rows between many partitions start and end sooner. A shuffle between
  192 partitions on each side costs 1.2 ms where it cost 7.6 ms (x86-64, 4 cores).

- `sum`, `avg`, `count`, `min` and `max` over a window that grows with each row, such as a running
  total, are computed in one pass over the rows. TPC-DS q51 takes 54% less time.

- `last(x) IGNORE NULLS` over a window whose frames grow with each row takes 40% of the CPU time
  that it took, for partitions of 5,000 rows. It looks for the value from the end of the frame.

- `xpath` and the functions like it take an eighth of the CPU time for small documents, and a tenth
  to a fifth for one of 4 MB, with about half of the memory. They read a document in one pass.

- On a server without workers, two overlapping reads can share an aggregate when the
  second request already has an admission slot as the first starts execution. Previously
  it took at least three overlapping reads to share an aggregate.

- On a cluster, a worker computing several `min` or `max` values in one scan can skip
  Parquet reads once it has seen values the remaining files cannot improve on. Each worker
  estimates the savings from the files assigned to it.

- Phrase searches on a [text index](docs/iceberg.md#text-indexes) whose words are about equally
  common read the positions of the words faster. The position reader added up the counts of up
  to 127 other rows for every row it checked.

- Searches of a [text index](docs/iceberg.md#text-indexes) for a rare word and common ones take less
  time and CPU. If few rows can still match, only those are looked for among the rows of the next
  word, where all of its rows were decoded. A word in 1 of 5,000 rows with one in 29 of 100 takes
  a quarter less time and 44% less CPU on one server, with 10 million rows and nothing decoded
  in the cache.

- Searches of a [text index](docs/iceberg.md#text-indexes) for a phrase and a rarer word read the
  positions of the phrase's words only in rows that hold the other word, where they read them in
  every row that holds all of the phrase's words. A common phrase of two words with a word
  in 1 of 5,000 rows takes a third of the time on one server, with 10 million rows and nothing
  decoded in the cache.

- Searches for common words of a [text index](docs/iceberg.md#text-indexes) take less time and
  CPU. The rows that hold a word are now marked 128 at a time, where they were marked one by one.
  A long list of rows is marked in a bitmap from the start, where it first grew ranges of rows.

- Substring and simple regular expression searches on a
  [text index](docs/iceberg.md#text-indexes) with many different words read fewer of them. The
  index now records which pairs of letters occur in each group of 256 words. Most distinct words
  of a log are identifiers, which cannot hold a text such as `tion`. This applies to files written
  or compacted from now on. Older files are searched as before, and older servers can read the
  new indexes.

- Planning takes about a millisecond less for queries whose filters are sampled. Each sample wrote
  the session's 300 or so options as text to tell its results from those under other options. It now
  uses the fingerprint of them that the server keeps.

- Integer and floating-point columns of Parquet files are decoded up to a fifth faster: the
  reader no longer fills their memory with zeros before it writes the values. TPC-H queries take
  1 to 3% less CPU time.

- `ORDER BY ... LIMIT` takes less time where rows arrive in about the opposite of the wanted order,
  such as the latest rows of a log that was written in time order.

- Text searches that match many scattered rows take less time. A scan found the pages that hold
  those rows once for every run of neighbouring rows, and now finds them once. Where it reads
  string columns of few distinct values, it looks up the values of the matching rows only.

- `COUNT(*)` grouped by one string column takes less time where a batch of rows holds at most four
  distinct values, such as the severity of a log.

- A part of a query that filters by `IN`, `EXISTS` or `INTERSECT` and that the query reads in
  several places is computed once, as other repeated parts are. On one server, TPC-DS q14 at
  SF 10 takes 0.7 s in place of 1.2 s, and its second form 0.7 s in place of 0.9 s.

- Joins with a large table take less CPU time on x86-64 servers that have AVX2, as nearly all do.
  Scans check each row's join key against a small filter of the other side's keys, which took
  about a sixth of the CPU time of a TPC-H run and now takes a third of that. On one server,
  TPC-H ran 12% faster and TPC-DS 3%.

- One range of at most 1 MiB of a local file is read in place if the operating system's page cache
  holds it. It was handed to another thread twice. Searches that use a text index read many such
  ranges.

- Searches that combine words of a [text index](docs/iceberg.md#text-indexes) use several cores.
  The index of each data file is now searched on its own task, where one task searched all
  of them in turn once they were cached.

- A small `LIMIT` without an `ORDER BY` on a [text index](docs/iceberg.md#text-indexes) searches
  fewer indexes where the query also filters by a column that has none. If the first data file
  has far more matches than the query asks for, the index of another file is searched only when
  the query gets to that file, which it seldom does. On 17 files, such searches took a third to
  three quarters of the CPU time. This applies to a single server.

- A repeated filter that few rows pass reads fewer rows. The query condition cache recorded
  which granules of 8192 rows of a Parquet file hold no match, and now also which parts of 256
  rows. Scans skip the parts where that leaves at most an eighth of the rows that skipping
  granules does. In one table of page views, a search for a substring of a URL matches in one
  granule in five but in one part in a hundred.

- `COUNT(DISTINCT s)` looks up a string that rows of a batch share once per batch, as
  `COUNT(*)` grouped by one string column already does.

- `COUNT(DISTINCT s)` of a string column no longer copies every distinct string only to count it
  on a single server. Over 100 million rows such a count takes 9% to 16% less time.

- Comparisons of integer, timestamp and double columns with a constant or with each other take a
  tenth to a third of the time on x86-64 servers that have AVX2, and up to two thirds on older ones.
  On one server TPC-DS ran 4.5% faster and TPC-H 2%.

- On a single server, queries that only filter on a string column and queries that return or group
  by it now share the column in the cache of decoded Parquet columns. They read it as different
  types, so each found the other's copy, dropped it and decoded the column once more.

- On a single server, the cache of decoded Parquet columns copes with more columns than fit it.
  Queries that took turns replaced each other's columns over and over, and paid for copies that
  were gone before anything read them. The server now simulates two rules on a few of the columns,
  one for a query that is repeated and one for many that take turns, and follows the one that
  saves more. See [Decoded Parquet batches](docs/monitoring.md#decoded-parquet-batches).

- On a cluster, a string column whose values repeat within a batch is sent between workers with
  each value once and a short number per row. At SF 10, TPC-DS q67 sends 731 MB instead of
  1,661 MB, and took 4% less time on a fast network and 21% to 29% less at 3 Gbit/s per worker.
  Most columns whose values differ are recognised from their first 1,024 rows and sent as before.

- On a cluster, a grouped aggregation by the strings of a joined dimension uses short integer
  codes for them also when both sides of the join are exchanged between workers, as it did when
  workers read the dimension whole. At SF 10 with joins exchanged, TPC-DS q67 takes 11% less
  time and 19% less memory on a worker, q57 12% less time and q47 18% less. A join that uses
  codes does not take its table from an earlier query, which made repeats of four TPC-DS queries
  2% to 3% slower. Set `lakeserve.optimizer.dictionary_encoding = false` to turn codes off.

- On a cluster, a join exchanges both its sides also where that spares the grouping above it more
  than it costs. Rows exchanged by a product's key bring the rows of its name together, so that
  one worker returns each group in place of all of them. Such a join copied its small side to
  every worker before. At SF 10 on two workers, TPC-DS q39 takes 43% to 50% less time, q22 43%
  and q67 33%. It needs the numbers of distinct values of the columns. Set
  `lakeserve.distributed.costed_join_grouping_locality = false` to price joins as before.

- On a cluster whose workers do not read one another's caches, such as one over local files, a
  stage that reads a few file ranges is divided more evenly. One worker could take up to half a
  range more than the 1.25 shares that `lakeserve.distributed.fanout_load_bound` stands for, such
  as three ranges of four, and the query waited for it.

- When planning an Iceberg scan and sampling its filter need the same part of a Parquet
  footer at the same time, the disk block cache can fetch it once, even on the first read
  of that file. This saves requests to object storage.

- Joins whose keys have different integer types, such as an `INT` column of a large table and the
  `BIGINT` key of a small one, are ordered as if the types matched. The cast of the key used to
  keep the joins below it in the order in which the query named them. TPC-DS q72 at SF 10 with such
  keys took 0.4 s instead of 12.2 s.

- On a cluster, a join input that aggregates many rows of narrow columns, such as `INT` keys, is
  computed once and sent to the workers, as one of wide columns already was. Each worker used to
  compute all of it, which took more memory.

- Several functions take a fraction of the CPU time per row that they did: `split`, `levenshtein`,
  `round` and `bround` of a DOUBLE, `str_to_map`, `date_format`, `from_unixtime`, `parse_json`,
  `to_json` of a VARIANT and `regexp_count`. [bench/functions](bench/functions) measures about 150
  functions one at a time.

- Small queries take less CPU time. With `lakeserve.reuse.enabled`, planning wrote all of a
  session's 300 or so options as text up to twice for each scan of an Iceberg table. On a
  cluster, the coordinator and the workers did so again for each query, and the workers
  registered every function anew. They now keep what they made for the last few sets of options.
  Workers also no longer log a warning about a deprecated option for each query.
- On a cluster, a worker that reads a whole table itself, such as one filtered on the build side of
  a join, now fetches it from S3 in twice as many streams when the query runs alone there, as a
  single server already did. Four of six joins over a table of 183 files ran 12% to 42% faster on
  their first run, and the other two showed no clear change.

- Joins between small Iceberg tables pass on what a filter keeps. When the filter of one small
  table leaves a narrow range of a join key, such as the weeks of a year, the small tables that
  inner joins hold equal to it read only that range, and joins with large tables are planned by the
  rows left. On data with the proportions of TPC-DS SF 1000, q72 took a third of the time, and a
  seventh on its second run on four workers. See
  [Filters on small tables](docs/performance-tuning.md#filters-on-small-tables). Set
  `lakeserve.optimizer.filter_sample_max_rows = 0` to turn it off.

- Planning drops the columns of a view or CTE that the query never reads before the other
  analyzer and optimizer rules, not after them. A `count(*)` over a view that names the 105
  columns of a Parquet table took 4.6 ms instead of 5.9 ms.

- Aggregates without `GROUP BY` over the same tables, as the scalar subqueries of a `SELECT`
  list or cross joined subqueries are, are computed in one pass when only their filters on the
  same columns differ. [Aggregates over the same rows](docs/performance-tuning.md#aggregates-over-the-same-rows)
  lists the conditions. At SF 10 on one server, TPC-DS q88 took a quarter of the time, q9 less
  than half and q90 two thirds; q28 took two thirds where the table has distinct counts. Set
  `lakeserve.optimizer.fuse_scalar_aggregates = false` to compute them apart.

- Repeated scans of local Iceberg tables on a single server skip decompression, as those of other
  local Parquet files already did: their pages now go into the
  [decompressed page cache](docs/configuration.md#caches), which can use up to a quarter of the
  server's memory. Set `parquet.decompressed_pages.local = false` to turn it off.

- A query that orders a Parquet path or an Iceberg table by the sorting columns its files
  declare, with a `LIMIT`, reads the files in that order, or backwards for the opposite
  direction, and stops after the rows it needs instead of sorting every row, when their
  footers prove the order. A `WHERE` clause that only bounds the leading sort column
  qualifies, and on a single server any `WHERE` clause does. Files whose keys overlap qualify
  when they form at most as many chains of files that do not as the target partitions.
  [Sorted files](docs/sql-data-sources.md#sorted-files) lists the conditions. Over 16 million
  sorted rows on one server, `ORDER BY ts DESC` with `LIMIT 1000000` or `OFFSET 5000000` took 18
  to 27 times less time and a descending top 10 about 30% less. Over a sorted Iceberg table the
  same large limits took 6 to 8 times less. On a cluster these scans run on the coordinator. Set
  `datafusion.optimizer.enable_sort_pushdown = false` to keep the sort.

- Queries over wide views plan faster. A select list that names many columns of a wide input,
  such as a view of every column of a Parquet file, looks each name up in an index of the
  input's columns rather than comparing it with all of them.

- The first queries after a reboot no longer wait for the server's own code. A server reads its
  executable (about 300 MB) from the disk as it starts, but answered before the end of it. It now
  takes connections as before and answers once the file is read, or 2 seconds after the rest is
  ready.

- Planning takes less time, which short queries notice most: about 13% less over the queries of
  TPC-DS. Optimizer passes that rebuild a plan without changing what its nodes return no longer
  derive the order, partitioning and equalities of every node above again.

- Planning a query over unchanged local Parquet files whose footers are cached reuses what
  it derived from each footer, the schema it inferred, the statistics it merged and each
  file's row-group statistics, instead of deriving them for every query. With the changes
  below, warm queries over a 105-column table on a 192-core server took 24%
  less time by geometric mean, and the shortest about a third less.

- On a single server reading local Parquet files, a scan leaves out file ranges whose row
  groups its filters rule out by statistics before opening them. Large reads that the page
  cache already holds are copied without a thread hop, and concurrent reads of the same
  uncached ranges share one read that asks the disk for all of them at once.

- [Automatic parallelism](docs/performance-tuning.md#parallelism) keeps resizing an
  aggregation whose functions or casts make numbers or times, such as a date part or a
  length. Functions and casts that make or read strings or other types keep the original
  target.

- A single-process server keeps decoded columns of immutable local Parquet files in memory, so
  that later scans neither read nor decode them: from their first read while they take less than
  half of their limit, then from their second recent one. They take at most a
  quarter of the server's memory, give it back to queries, and shrink when the OS has to reread
  files. Set `parquet.decoded_batches.enabled = false` to keep none. See
  [Decoded Parquet batches](docs/monitoring.md#decoded-parquet-batches) for the metrics.

- Parallel scans of many Parquet files with small row groups can open fewer readers.
  Lakeserve counts the work left across the scan when deciding how many adjacent
  row groups to read together within each file. It limits larger reads by the size
  of the columns the scan needs.

- When planning parallel Parquet scans, Lakeserve can skip files whose exact statistics
  rule out a filter before splitting the remaining files into row groups. This saves work
  opening ranges and starting partitions. Listings also compute the schema fingerprint
  once per scan and still validate each file separately.

- A Parquet scan under `ORDER BY ... LIMIT` can now fetch columns after the limit even
  when the scan also computes a value, such as a cast in a view. The scan still evaluates
  the expression and reads all its inputs. Repeated queries can reuse the result under
  the original plan’s key. When the selected rows come from one file,
  readers can fetch different row groups in parallel.

- `ORDER BY ... LIMIT` with a large limit, ordered `array_agg` and `string_agg`, grouped `max_by`,
  `min_by`, `first_value` and `last_value`, `date_trunc` in UTC, and `CASE` with literal results
  take less time. On one server the first million rows of an order took 0.5 s instead of 9 s, and
  `string_agg` with an order over many groups 0.5 s instead of 14 s. Rows with equal keys can come
  in another order within an ordered `array_agg` or `string_agg`.

- A server keeps the parsed plans of recent SQL queries by their exact text, so that a query sent
  again over Spark Connect or HTTP is not parsed again. Names, settings and files are looked up each
  time as before.

- Decimal division uses 128-bit arithmetic when the scaled values fit. Dividing by a
  constant can take a single multiplication when the result is exact at the requested
  scale. Spark rounding and overflow behaviour are unchanged.

- A query of tables, or of files by their paths, is resolved and optimized no more than twice while
  it keeps coming: the server keeps its optimized logical plan from the second run on, for all
  sessions with the same user and settings. Each run asks the catalog for the tables and reads the
  schema of the files again, and plans anew if one changed. Set
  `lakeserve.optimizer.keep_plans.enabled = false` to plan every query anew. See
  [Repeated queries](docs/performance-tuning.md#repeated-queries).

- A single-process server also keeps the physical plan of such a query, and runs a copy of it while
  the files, their statistics and the query history say the same. This saves milliseconds of
  each run, the more the more cores and files there are. Repeated TPC-DS queries over Iceberg tables
  take 26% less time at scale 1 and 8% less at scale 10, and repeated queries over one wide table 14% less. Set
  `lakeserve.optimizer.keep_plans.physical = false` to plan every run anew.

- More repeated queries run a copy of their physical plan: also those with a scalar subquery or a
  common table expression that is computed once, and those that need no file of a table, as filters
  rule all of them out or each column holds one value. A server keeps plans in up to 1/64 of its
  memory, at least 32 MiB and at most 256 MiB, rather than in 32 MiB, so that a few hundred queries
  that come in turn find theirs again. A row count that a query learned to be a little higher no
  longer makes others be planned anew. TPC-DS over Iceberg tables, its queries run in turn, takes 15%
  less time at scale 1 and 5% less at scale 10.

- A server also keeps the plans of queries of Iceberg tables with position deletes or deletion vectors,
  which it planned from their files each time. With 1% of the rows deleted, repeated TPC-H queries
  take 15 to 20% less time at scale 1. Row counts of tables with deletion vectors are exact without
  reading them, so that `SELECT count(*)` reads no file.

- The files that a scan of an Iceberg table was planned to are kept for later queries also where
  planning tested the files' Bloom filters, as it does for a filter such as `year = 2001`, or read
  samples of them. Such scans were planned from their files each time.

- The cache of decoded columns (`parquet.decoded_batches.enabled`) keeps the few rows that a scan
  reads of a column chunk from their second recent read, where the file has no page index: each such
  read fetched and decompressed the whole chunk. They were kept from the fourth read. A repeated
  `SELECT *` with a `LIMIT` over filtered rows is fast from its third run rather than its fifth.

- Local Parquet files without a page index are read in parts, as files with one are, once a scan
  has read their columns whole: it notes where their pages are. Scans on many cores are cut
  by the work that their rows take, so that one large file no longer keeps a query waiting.

- Short queries on machines with many cores start faster: each partition of a merge, an exchange
  or an aggregation is set up in its own task, not one after another.

- A query for the first rows by an order (`ORDER BY` with a small `LIMIT`) over a large scan reads
  on all cores of a server with 128 or more, not on 64, and no longer derives the schema of each
  file before it starts.

- On a server with 128 cores or more, a repeated grouping over local files is timed both in the
  partitions that the planner chose for its rows and in one per core, and keeps what is faster.
  Set `datafusion.execution.target_partitions` to have every run use the same number. See
  [Repeated queries over files](docs/performance-tuning.md#repeated-queries-over-files).

- Repeated queries that cast dates, timestamps or other values to strings can reuse cached
  results across plans and workers. For example, grouping by `substr(CAST(d AS STRING), 1, 7)`
  used to miss the cache on every run. Different time zones still get separate results.

- `median` and exact `percentile` collect the values of all groups in one vector and select the
  ranks they need, instead of keeping a hash map of counts for each group and sorting it. On
  one server a median by a few groups took a fifth of the time, several percentiles of one
  column an eighth, and a median over 2 million groups 4%. A column with few distinct values
  can take more memory than before: up to 2.4 times as much in the cases measured.

- Grouped aggregates with a small `LIMIT` and no `ORDER BY` can read less Parquet data
  on a single server. On scans with at least 32 partitions, some readers can wait up
  to 10 ms for the first readers to identify the groups. This lets them skip unrelated
  rows before decoding other columns. Each aggregate still includes every row of its group.

- The end of a query's output reaches the client before the server drops the query's plan. What
  a query's operators output is gathered only if it reads a versioned table, as only that is kept
  for planning later queries. Both help short queries over many files on many cores most.

- Large sorts merge their sorted parts with several tasks instead of one, and `CASE` whose results
  are columns reads them in place. On one server, ordering by a string took 1.0 s instead of 1.9 s,
  and a `CASE` between columns 0.5 s instead of 1.2 s. A sort can take up to 10% more memory, and
  up to 29% more with a large `LIMIT`.

- Small unordered `LIMIT` queries on Parquet can open fewer files locally or on a worker.
  Scans with at least eight streams can start with two files or row groups when statistics
  suggest each could fill the limit. The scan opens more as readers fall short. If the
  first reads stall, two more can start after 6 ms and all can read after 12 ms.
  Ordered scans, single-file scans and scans without usable estimates keep their
  usual parallelism.

- Copy-on-write `DELETE` and `UPDATE` of Iceberg tables first find the files with changed rows,
  reading only the columns of the condition, and then copy those files in about the order of
  their rows, instead of sorting all rows by file. On one server, changing 1% of 10 million rows
  in one file took a third of the time and a sixth of the memory. Conditions with subqueries or
  volatile functions, and `MERGE`, run as before.

- For Iceberg lookups on remote stores with a block cache, planning skips Bloom
  reads for row groups whose exact integer bounds exclude every lookup key. It
  can check small filters already in memory, often fetched with the footer, and
  stops trying them when too few files are eliminated. It drops a file only when
  every row group rules out the lookup. When enough files can be read in
  parallel and recent store latency makes it worthwhile, adjacent large filters
  can share a fetch. Workers still receive the individual blocks read for
  files that remain. On lookups of up to 64 files, when Bloom probes rule
  out a file after checking several row groups, planning can keep a small
  page index already in the block cache with the footer. A later lookup
  can then skip a remote read before sending the file to a worker.

- For Iceberg lookups on local files, planning reads a Parquet file's Bloom filter headers
  and blocks in one batch. It weighs the ranges read to rule files out against those read
  for files it keeps. Small or missing filters no longer count against useful reads on other
  files. Remote files keep their existing prefetch behaviour.

- Joins on a range, such as `t.ts BETWEEN r.start AND r.end` or overlapping intervals, find the
  matching rows by binary search instead of comparing every pair. On one server, 100,000 points
  joined to 100,000 intervals took 0.05 s instead of 9.3 s.

- Join estimates count a join's conditions besides its equalities, such as `a.x < b.y`,
  `a.d > b.d + 5` or an `OR` of terms over both sides, where they used to estimate the join as its
  equalities match it. A comparison keeps the share of the matched pairs that Trino's
  `ComparisonStatsCalculator` gives it from the two sides' ranges and distinct counts, also of a
  column moved or scaled by a constant; a condition no estimate can read keeps 0.9 of them, Trino's
  coefficient for an unknown filter. The planner already filters each side by the parts of an `OR`
  that read that side alone, so, as PostgreSQL's `consider_new_or_clause` does, the `OR` keeps its
  own share over what those filters keep, rather than counting them twice. The join reorder and
  every later rule read the same estimate, so join order, build sides and modes follow it.

- Queries over the same Parquet files share what planning reads of them: the server keeps the files'
  groups, statistics and row groups from the first scan on. Each scan still lists the files, and
  plans them anew if one was added, removed or changed. `parquet.file_statistics_cache.type` set to
  `none` turns this off, and `session` keeps them for the session alone.

- When two tables have many of the same customers and items, they may still have few
  customer and item pairs in common. For joins on several columns, the planner now
  estimates that overlap when the combinations are sparse and both tables have nulls in
  their keys. Measured column-group statistics still take precedence. This lets TPC-DS
  q17, q25 and q29 filter store sales by a small set of matching tickets.

- Repeated queries that scan the same table more than once can reuse a join order planned
  with observed row counts. For example, TPC-DS q64 joins two copies of the date table on
  different customer columns. On one node and on a cluster, the planner now uses those join
  conditions to match earlier observations and avoid repeating the join search.

- When the planner compares join orders with and without observed join counts, it can
  reuse the order it found without those counts on a later run with the same inputs.
  It also estimates each condition of a join filter once, saving work on complex `OR`
  expressions. Both changes apply locally and on a cluster.

- Joins on inequalities alone, which compare every pair of rows, use every core when the table
  they probe with has few row groups. They ran on as many cores as it had row groups. A server
  with less than 64 MiB of query memory for each core runs them as before.

- When choosing which side of a join to collect into one hash table, the planner checks the
  estimated row size against the space the fixed-width columns take in memory. Compressed file
  sizes could make a wide join result look cheaper to collect than a narrow table, as in TPC-DS
  q35. Builds with missing size estimates keep their previous costs.

- On one node, a part that a query computes twice, such as a common table expression that two of
  its subqueries read, is computed once also when one of the copies reads the runtime filter of a
  join above it: that copy reads the rows the other computes, of which the filter only prunes rows
  the join drops anyway. TPC-DS q1, q30 and q81 at SF10 computed their expression twice and run
  9-20% faster.

- On a cluster, the planner can copy a dimension join to filter rows before aggregation. The
  copy now projects the inputs of inner joins down to the columns needed for the keys, join
  conditions and filters. In TPC-DS q81 the copy reads the customer and address keys without
  carrying customer names and street addresses through the join.

- When deciding whether to spread a small query across workers, the coordinator counts the
  scans that a join would repeat on each worker. A query can stay on one worker when spreading
  it would make several workers fetch and decode the same input, even if each holds part of it.
  Under sustained load the coordinator can send a whole run to a less busy worker once the
  expected savings cover the cost of warming its cache.

- Listing a directory of local files, as every query over local files does, asks the file system
  for each file once instead of twice. The files, their order and their ETags are as before. A
  file whose metadata cannot be read, as in a directory without the permission to search it, now
  fails the query, which left the file out before; one that is gone is still left out.

- Planning a join estimates the selectivity of a scan's dynamic filter for ordering only
  when its column sizes could move it ahead of another filter. On a cluster, a query that
  reads fewer bytes than `build_once_min_bytes` skips the search for repeated parts to
  evaluate up front.

- `ORDER BY ... LIMIT` over a wide Parquet table prepares the reads of the rows it returns faster:
  the schema of the table's columns is no longer derived again for each of the parallel reads.

- A Parquet scan with several join filters evaluates a list of a few values of one key, estimated
  to keep at most half its rows, before the Bloom and hash lookups whose columns take at least four
  times its compressed bytes a row. The scan measures its join filters in the order the joins
  pushed them, nearest first, and the first one goes on to filter while decoding whatever its
  columns cost: TPC-DS q37 and q82 at SF10 tested their items before their dates, whose sorted
  column decodes for almost nothing, and run 12-19% faster on one node and 13-18% on a
  coordinator and two workers.

- The join reorder costs the lookups of a join's dynamic filter by the key columns it reads, each
  of which a lookup decodes and hashes, so that of two filters that keep about as many rows, the
  one on fewer keys goes first. TPC-DS q25, q29 and q17 at SF10 filtered `store_sales` by a Bloom
  filter on three keys of `store_returns` before their dates, which keep nearly the same rows, and
  run 11-17% faster on one node and 5-8% on a coordinator and two workers. q72, whose filter on
  two keys keeps a ten-thousandth of `inventory`, keeps its order.

- A `GROUP BY` of fixed-width keys, such as integers, dates and timestamps, whose aggregates are
  `count`, `sum`, `avg`, `min` or `max` of numbers runs as one operator in place of its partial
  aggregation, exchange and final aggregation. Each partition begins in the partial aggregation and
  stays there while that reduces its rows; past that it aggregates in a table that stays in a core's
  cache and passes its other rows on as they are, and each output partition builds its table once.
  It hands over to the final aggregation, which spills, when the query's memory runs out. Plans and
  `EXPLAIN` do not change; `EXPLAIN ANALYZE` shows its `fused_*` metrics on the final aggregation.
  On 16 cores and 100 million rows, a grouping by two integers with nearly a group per row took
  1.15 s instead of 1.96 s and 3.3 GB at its peak instead of 10.7 GB, a grouping by one integer
  0.22 s instead of 0.34 s, and ten connections ran 8% more queries a second; TPC-H and TPC-DS
  at SF10, on one node and on two workers, did not change. Keys with two or more strings are not fused. Turn
  it off with `datafusion.execution.fused_aggregation = false`.
- A fused `GROUP BY` may also have one string among its keys. A string of up to 12 bytes is held
  in the group's row and compared as two words; a longer one is copied once per core and compared
  by its length and first bytes before the rest. On 16 cores and 100 million rows, a grouping
  by long strings took 2.30 s instead of 2.86 s and one by short strings 0.42 s instead of 0.50 s,
  and ten connections ran 8% more queries a second, with no spill. `min` and `max` of
  strings are still not fused.
- A fused `GROUP BY` may hold more than its query's share of memory while memory is free: when
  other queries need it, the pool makes the run hand over to the final aggregation, as it takes
  memory back from a final aggregation's table. Fused runs used to be refused at the share and
  hand over, then spill, with memory still free.
- A fused `GROUP BY` whose exact plan has not run yet leaves the partial aggregation once its
  table outgrows a core's cache, rather than twice that, when the last run of a plan of the same
  shape (the same plan but for the data its scans read and the literals that choose rows) left it,
  or when the group columns' distinct counts say the groups cannot fit. A run with a new constant,
  or over newly ingested files, no longer starts cold.
- On its first run, a fused `GROUP BY` with many repeated keys can now keep a partial table
  when the group keys and aggregates have fixed widths and the table fits in memory. This
  avoids writing duplicate rows to disk even when the full input would exceed the memory limit.
- A hash join that collects its build side and keeps it (`LEFT`, `FULL`, semi, anti and `EXISTS`
  joins) emits the build rows left after probing from all of its partitions, each a share, when the
  build side has at least 2^18 rows. The last partition to finish probing used to emit them all
  alone, a serial step that also left one partition with most of the join's rows for the operators
  above it. Such a build side is large mostly when its estimate was low.
- A scan that reads its files as they are listed, as the only scan of a read-only query does
  while its table's manifests are not cached yet, is given as many streams again where a scan
  planned from its files would be read in more partitions. The added streams join while it runs,
  in the share of what its first files read that it fetches from the object store, so that its
  fetches overlap its decoding as a planned scan's do, and a scan of files on local disk keeps
  one stream per core. Such a scan used to read in one stream per core, and leave the network
  link part idle on the first query of a table after a restart. A planned scan whose added
  partitions do not all fit in the query's memory splits as many of its groups as do, each
  counted by what it reads of its largest file rather than the whole file, where it used to split
  none.
- A top-N (`ORDER BY ... LIMIT`, up to 1000 rows by default) reads the columns it only returns
  for the rows it keeps, through filters, projections, hash joins of any type and exchanges, and
  for a page past an `OFFSET` only for the page's rows. Each Parquet scan under it reads the
  columns the plan reads, with a row id in place of the others, and the rows' other columns are
  read after the top-N by file and row index, on the workers that read the files where the
  top-N runs on them. A scan is narrowed only where the sizes of its row groups, pages and
  dictionaries show that it saves most of their bytes, and, for a top-N in the order of a column
  that the files are clustered by, of the files its filter would leave. On TPC-H and TPC-DS SF100,
  top-N queries over joins with wide columns took 0.3 to 0.5 times as long warm on a cluster of
  four workers and in one process (`lineitem` joined with `orders`, top 100: 1.6 s instead of
  3.6 s on the cluster, 0.44 s instead of 1.35 s in one process); the plans of the TPC-H and
  TPC-DS suites are unchanged. `lakeserve.optimizer.late_materialization_max_rows` (now 1000, was 100) caps the
  rows, and `lakeserve.optimizer.late_materialization_min_bytes` (16 MiB) the bytes a scan must
  save.
- On a cluster, a worker that turns slow while a query runs no longer sets the end of its stages
  alone. The file ranges of a stage's scans that no worker started move to workers that ran out
  of their own (`lakeserve.distributed.dynamic_scans`, experimental, on by default), when the
  slow worker's measured rate says the other would read them, cold, sooner than it would, net of
  the work that adds to a busy cluster. And the partitions of an exchange are owned in proportion
  to the workers' cores, memory and load when the stage starts
  (`lakeserve.distributed.weighted_shuffle_ownership`). On clusters of four 16- and 8-vCPU
  workers with a CPU hog switched on and off on one of them, long queries in concurrent mixes ran
  13-26% faster on average; steady mixes, the TPC-H suite and queries over one wide table stayed within 2.4%,
  and the TPC-DS suite ran 2-3% slower, as a steered scan ends about 1 ms later. A worker given a
  range that another worker owns reads it from the owner's cache when workers read their peers'
  caches (`peer_cache_reads`): a range of its own task's plan as any range a plan places, and a
  range moved from another task only where the owner already holds it, so that a busy owner does
  not fetch it for another worker; without `peer_cache_reads`, from the store. Under mixed
  concurrent load on both clusters, together with the fix to peer reads of Iceberg files below,
  the cluster read 7-22% fewer bytes from the store in all but one mix, which moved no ranges, with
  mean latencies from 6% lower to 3% higher, but 3-9% higher for long queries over one table on the
  8-vCPU cluster, whose workers now serve each other more reads. Turn `dynamic_scans` off where
  store reads cost more than tail latency.
- Hash joins prune their probe side's files, row groups and pages at run time by summaries of
  their build keys, now on by default (`datafusion.optimizer.hash_join_key_summary_pushdown`;
  `optimizer.hash_join_key_summary_pushdown` in the server configuration). A join keeps them only
  where a scan its filter reaches can prune by them, and only as fine as that scan's pages, so
  layouts whose files each span the key's whole range pay nothing, and their scans stop testing
  their Iceberg bounds. On a cluster, runtime filters carry them to the scans of other stages, a
  partitioned join's too, and scans wait up to
  `lakeserve.distributed.runtime_filter_scan_summary_wait_ms` (1 s, as Impala, Doris and Trino
  wait) for a filter that carries them when the build side is estimated small enough for them to
  rule out most of the probe side's pages. On TPC-H SF100 `lineitem` clustered by order key, joined
  with the orders of 100 customers, a warm query on a cluster took 61 ms instead of 326 ms; joined
  with the orders of 10 customers, on a cluster without a disk cache, 0.31 s instead of 1.55 s and
  3 CPU seconds instead of 71, and in one process without a disk cache and with 6 GB of memory,
  0.54 s instead of 1.80 s. The only scan of a read-only query also leaves out the files its
  filters rule out by their Iceberg bounds before reading their footers.
- On a cluster, a partitioned join that builds on a part of a query computed once beforehand
  (`distributed.repeated_parts`), such as a subquery that two branches of a `UNION ALL` read,
  collects the part's rows when they fit a collected join's build, and runs on the workers. Those
  rows held in memory could not be hashed for it by any stage, so the join and the stages above it
  ran on the coordinator over gathered rows, without the runtime filters that the join's other
  side sends to its scans. TPC-DS q23a and q23b at SF=10 on a coordinator and two workers, once
  the history has planned them: 1.4-2.3 s to 0.57 s and 1.6 s to 0.69 s.
- On a cluster, a query small enough for one worker no longer reads from object storage the file
  ranges that other workers cache: when the workers that read its ranges are idle enough, it
  runs on them, each reading its own. The choice weighs where the ranges were read, the waits that
  recent tasks met on each worker, which a spread query meets at its slowest worker, and the core
  time its tasks take from the queries already running (`lakeserve.distributed.spread_by_cost`).
  Run whole, it goes to the worker where it is expected to finish first, rather than always to the
  one that holds the most of its data: a busy holder hands small queries to a less busy worker,
  and a query whose data several workers hold runs on the least busy of them.
- A collected hash join whose build keys are dense integers, such as a customer id, indexes its
  build side with an array rather than a hash table. From a million build rows, that array is now
  filled on several threads, as a hash table of that size already was, instead of on one core while
  the others wait. Smaller builds are filled on one thread as before.
- `regexp_extract_all` with a constant pattern and group 0 runs on the plain `regex` engine and
  appends its matches straight into the result when the pattern needs no fancy-regex feature
  (lookaround, backreferences, possessive quantifiers, `\G`) and cannot match an empty string.
  Other patterns are unchanged.
- On a cluster whose workers all keep a disk cache over S3, a worker reads the blocks of a file
  range that another worker owns from that worker's cache, over the mesh, rather than from object
  storage (`lakeserve.distributed.peer_cache_reads`, on by default). The owner fetches a block it
  lacks once, so the cluster fetches each range once and keeps one copy of it; a worker caches a
  block it reads from a peer only the second time it reads it. An owner that cannot serve a read at
  once declines it, and a read that takes longer than the store would is also sent to the store. An
  owner also serves the files of an Iceberg table that it first learned of from a query's plan,
  which names no entity tag: it took them for changed objects and failed every read of them by a
  peer that knew the tag, backing that peer off it for up to 30 s, and now takes the tag from the
  store's answer. The `lakeserve_block_cache_peer_*` metrics count both sides. On four workers,
  first passes over TPC-DS and TPC-H at SF10 made 30-42% fewer requests to the store and took 1-6%
  less time, and warm passes at SF100 made almost none (3 instead of 583 over TPC-DS).
- Reads from a peer's cache wait less. A worker's mesh and I/O threads, and four new threads that
  serve other workers' reads, ask Linux 6.12 and later for a 100 µs time slice
  (`runtime.latency_slice_us`; `0` keeps the kernel's), so that each of the handoffs of a read
  preempts a busy query thread at once rather than waiting up to its slice; renicing them could
  not. Reads spread over the connections kept to each worker, and the mesh writes payloads
  without copying them first. On four workers over TPC-DS at SF100, a read of a block the peer
  holds took 3.4 ms instead of 6.0 ms on first passes and 4.1 ms instead of 7.4 ms on warm ones;
  query times did not change. On one host, the mesh carried 18 GB/s with 16 reads in flight, up
  from 7 GB/s.

## 0.2.1 (2026-12-08)

### Before you upgrade

- **PostgreSQL port.** `lakeserve start` and `lakeserve install` now also listen for PostgreSQL
  clients on `127.0.0.1:15432`, and a server does not start if that port is taken ("cannot listen
  for PostgreSQL clients"). Give each server on a host its own `--pg-address`, or move whatever
  else holds the port. `lakeserve coordinator` serves PostgreSQL only when given `--pg-address`.
- **Passwords for PostgreSQL clients.** A password file written by an earlier version has no
  SCRAM-SHA-256 verifier beside it, so PostgreSQL clients cannot log in with it; Spark Connect and
  HTTP are unaffected. To let them, delete the file and write the password again with
  `lakeserve password`.

### Behaviour that changed

- Planning a query reads the frequent-items sketches of the Iceberg tables it resolves from their
  statistics files, once per statistics file while the metadata cache keeps them.
- The read option and table property `metadata_as_data_read` (`metadataAsDataRead`) has no
  effect: whether a scan reads its files as they are listed is chosen for each query (see
  `iceberg.stream_files`). It is still accepted.
- Parquet files that Lakeserve writes order `float` and `double` statistics by the IEEE 754 total
  order and record their NaN counts, as arrow-rs 60.1.0 does. A page or row group that holds only
  NaN has NaN bounds instead of none. Readers that predate this order ignore the statistics of
  these columns: they lose row-group pruning on them, not rows.

### Fixed

- On a cluster, producers waiting for a partitioned join's runtime filter that a worker gave up
  on, as when it held more keys than the filter may, waited out their whole wait: they now learn
  it at once.
- A write to an Iceberg table whose `main` is a tag fails, as in Iceberg, instead of moving the
  tag to the new snapshot.
- `mode(col)` and `mode(col, false)` return the same value as Spark among equally frequent values
  (Spark reading the rows as one partition), instead of the highest one, or the lowest string.
- With adaptive compression (`write.parquet.adaptive-compression.enabled`, on by default), a text
  column whose first batch holds few distinct values keeps the table's codec. It could be written
  uncompressed, and when later rows filled its dictionary, its plain values were too: a column
  of page titles came out up to 49% larger in some writes. Text that the codec barely shrinks even
  plain, such as random tokens, is still written uncompressed.
- A filter on a floating-point column no longer returns NaN rows that it rejects when every other
  value of the file passes it, such as `x < 5` over a file of 1.0, NaN and 2.0. With
  `parquet.adaptive_row_filters` (on by default), the scan skipped such a filter, which the file's
  bounds seemed to prove for every row, but Parquet's bounds leave out NaN.
- A `>`, `>=` or `<>` filter on a floating-point column no longer loses NaN rows of a file, row
  group or page whose other values fail it, such as `x > 5` over a row group of 1.0 and NaN.
  Parquet's bounds leave out NaN, which orders above every value, so the scan skipped the rows by
  their bounds. These filters now skip by the bounds of a floating-point column only where the
  file counts its NaN and counts none, in a row group or a page. Lakeserve writes the counts
  (Parquet's `nan_count`); files without them are read whole for these filters. `<`, `<=` and
  `=` skip as before.
- Iceberg REST catalogs that hand out a percent-encoded `prefix`, as S3 Tables and Nessie do, work
  without a `prefix` setting. Lakeserve encoded the prefix again, so every request failed with
  400.
- `CREATE TABLE` in an Iceberg REST catalog works on S3 Tables and Nessie, which rejected or
  failed a create request without `stage-create`.
- `DROP TABLE` works on S3 Tables (`sigv4_service = "s3tables"`), which drops a table only with
  its files: Lakeserve now asks it to purge them, with or without `PURGE`.
- An `IN` list of floating-point values matches 0.0 and -0.0 as equal, as `=` does and as in Spark.
  A list of more than one value could tell them apart: `x IN (-0.0, 9.5)` dropped rows holding
  0.0, and `x NOT IN (0.0, ...)` kept rows holding -0.0. Snowflake's FLOAT columns, which hold 0.0,
  are `float` in Iceberg. DataFusion 56 brought the fix.

### Added

- Iceberg REST catalogs can read tables with the storage credentials the catalog vends:
  `vended_credentials = true` on the catalog, off by default as in Trino and Spark. Tables in
  storage only the catalog grants access to, such as Snowflake-managed storage read through
  Horizon, could not be read before. Credentials are replaced before they expire. Writes, metadata
  tables and procedures still use the server's own credentials.
- A PostgreSQL endpoint (wire protocol v3, experimental): `psql`, PostgreSQL drivers, ORMs and
  BI tools connect with a `postgres://` URL. `lakeserve start` serves it on `127.0.0.1:15432`
  (`--pg-address`); `lakeserve coordinator` serves it when given `--pg-address`. It runs simple
  and extended queries, cancellation, TLS (`--pg-tls-cert`, `--pg-tls-key`) and SCRAM-SHA-256
  with the server's password, answers `pg_catalog` and `information_schema` from Lakeserve's
  catalog, and rewrites PostgreSQL syntax into Lakeserve's SQL. `UPDATE`, `DELETE`, `MERGE` and
  `INSERT ... SELECT` report 0 affected rows. SCRAM checks clients against a verifier file of its
  own, `<password-file>.scram`, which Lakeserve writes beside the password file whenever it
  creates a password; a password file written by an earlier version has none, so rerun
  `lakeserve password` for it (deleting the old file first) to enable PostgreSQL SCRAM logins.
  `pg.require_tls` refuses clients that do not connect over TLS. Each open PostgreSQL connection
  holds a Lakeserve session, so connections count against `spark.max_sessions`. See
  [PostgreSQL endpoint](docs/postgres.md). At shutdown the PostgreSQL and HTTP endpoints now
  stop accepting connections and give running statements `spark.shutdown_grace_secs` to finish,
  as Spark Connect does.

### Faster

- A hash join whose build side holds more distinct keys than an IN list does
  (`optimizer.hash_join_inlist_pushdown_max_distinct_values`, 150) again skips the files, row
  groups and pages of its probe side whose range of the join key holds none of those keys. The
  Bloom filter it passes to the scan carries its own check of the build side, which the scan took
  for a second join key, so it skipped nothing and read every row group. A table sorted by date,
  joined to the dates of one month in each year, now reads the row groups of those dates: 443 of
  3,000 at TPC-DS SF=1000, 2.0 GB instead of 13.6 GB. With
  `optimizer.hash_join_key_summary_pushdown`, a join's key summaries also skip the row groups whose
  join key is all NULL.
- An aggregate over joins whose argument divides by a constant of at least 1, as TPC-DS q04's
  `sum((ss_ext_list_price - ss_ext_wholesale_cost - ss_ext_discount_amt + ss_ext_sales_price) / 2)`
  does, is computed in part below the joins, as one of sums, differences and products of decimals
  already was: such a quotient cannot overflow, so computing it on rows the joins drop cannot
  fail. At SF1000 on one 64-core node, q04 took 8-9.6 s instead of 9.4-18.7 s.
- On one node, a `GROUP BY` over millions of keys whose partial aggregation's table outgrows a
  core's cache, while a fifth or more of a partition's first million rows still start groups,
  passes the rest of its rows on to the final aggregation, whose table holds only its partition's
  share of the groups. On 16 cores and 100 million rows, a `COUNT(DISTINCT)` of an integer ran
  18% faster, and groupings by integers 12% to 14%; TPC-H and TPC-DS at SF100
  did not change. Stages that run on workers keep aggregating before their shuffles, which would
  carry the unreduced rows. Turn it off with
  `datafusion.execution.skip_partial_aggregation_uncached_ratio_threshold = 1.0`.
- On a cluster, a part that a query computes more than once, such as a common table expression
  that it reads in several places, runs once before the rest of the query, and its rows are sent
  to each worker in place of every copy, as one process already computed such parts once. It
  applies where the copies it saves read at least `build_once_min_bytes` and a tenth of what the
  query reads, it reads no runtime filter that a node outside it fills, and its rows stay within
  `lakeserve.distributed.repeated_parts_max_bytes` (256 MiB); a part that passes that as it runs
  is let go, and not tried again on the same data. On two workers at TPC-DS SF100, q14a ran 33%
  faster, q47 31%, q57 20% and q14b 19%. Turn it off with
  `lakeserve.distributed.repeated_parts`.
- Lakeserve runs on DataFusion 56.0.0 and arrow-rs 60.1.0. Against 0.2.0 on 8 cores, TPC-DS at
  SF=10 runs 8-10% faster, TPC-H 4-6% and queries over one wide table 1-2%, on one node and on a cluster.
- On a node that runs its queries itself, queries that run in the background (their scans read
  more than `admission.background_scan_bytes`) start once the memory budget has room for what
  their plan held when it last ran, instead of all at once, spilling together. A mix of 43
  analytical queries over 10 connections on 16 cores and 32 GiB (`lakeserve start`, half the memory) ran
  1.88 queries/s instead of 0.36, as fast as one at a time (1.81): they wrote 0.7 GB of spill
  files instead of 80 GB, and the slowest tenth of the queries took 15 s instead of 134 s. A
  query whose plan holds little starts at once. See [capacity](docs/capacity.md#background-queries).
- `date_add`, `date_sub`, `add_days`, `add_months` and `add_years` with a count from an integer
  column add it as a number instead of making an interval from text for each row:
  `date_add(DATE '1970-01-01', x)` over 10 million rows took as long as `date_from_unix_date(x)`,
  0.01 s more than reading `x`, where it took 3.3 s more. A count of days whose sum overflows an
  `INT` wraps, as in Spark, where it failed with "Date arithmetic overflow".
- Iceberg files whose columns are stored narrower than the table's type, in another order or under
  other names, such as Snowflake's (a `NUMBER` key of `decimal(38, 0)` stored in the fewest digits
  its values take), keep the optimizations that read their Parquet statistics: a join's keys rule
  out their row groups, a top-N bounds the pages its parts read, and a scan in parts reads only
  the pages its filter keeps. These were skipped unless a file's column had the table's exact type
  and place. Bounds are read as the scan reads the column, by field ID, and widened to the
  table's type where the widening keeps values and order.
- Joins under `SELECT DISTINCT`, under a `GROUP BY` with only `MIN`, `MAX` or `DISTINCT`
  aggregates, and on the side of an `INTERSECT`, `EXCEPT`, `IN` or `EXISTS` that only filters
  stop making a row for every match. An inner join there that returns the columns of one side only
  returns each matching row of that side once, as a semi join; a broadcast join that must stay an
  inner join first drops the duplicate keys of its probe side in each partition; and the filtering
  side of a semi or anti join is made distinct on its keys before it is shuffled or broadcast,
  where statistics count at least two rows for each key. TPC-DS q14a and q14b, `INTERSECT`s of
  three joins of sales to items, ran 24% faster at SF100 on one node and 16-18% faster on a
  cluster. Turn it off with `lakeserve.optimizer.duplicate_insensitive_joins`.
- An aggregate over joins on a key that a few values dominate, such as a count of the rows joined
  per user where a few users hold thousands of rows in each table, is computed in part below the
  joins. Planning now reads the most frequent values that a table's statistics count (the
  frequent-items sketches written with its Iceberg statistics) and estimates a join from the rows
  of each such value on both sides, where it took every key to hold as many rows: a join that a
  few keys multiply into billions of rows was estimated at under a million and left as it was.
  Equality and `IN` filters are estimated from the same counts. An aggregate pushed below a join
  is pre-aggregated again where that side is itself such a join, and the work of pre-aggregating
  it is counted from the rows of its inputs. A `COUNT(*)` over a star of four such joins on one
  key, 18 billion joined rows, took 54 ms where it ran past a minute, and one of 11 billion rows
  38 ms instead of 42 s.
- Aggregates over `LEFT`, `RIGHT` and `FULL` outer joins that multiply rows are computed in part
  below both inputs, as those over inner joins are: a row the join pads with nulls counts once,
  as one row of its padded side.
- A collected hash join whose probe side reads a scan of fewer row groups than the query has
  partitions spreads that scan over all of them with a round-robin exchange, where the join is
  estimated to make many times the rows it probes with or its build side holds more than 131,072
  rows. Such a join, and every join above it on the same rows, ran on as many threads as the scan
  had row groups.
- An aggregate grouped by the key a dimension is joined on, as in `SELECT c_customer_sk,
  sum(ss_quantity * ss_sales_price) FROM store_sales JOIN customer ON ss_customer_sk =
  c_customer_sk GROUP BY c_customer_sk`, sums the facts by their key before the dimension joins
  them, when statistics show several facts per key: the join and the aggregate above see each key
  once instead of every fact. It no longer needs each partition to shrink, nor the aggregate above
  to group by strings, since the aggregate above then sees no row twice.
- Several `IN (SELECT ...)` and `EXISTS` filters of one table apply in the order of how many rows
  they keep, the fewest first, rather than in the order of the query's conditions (`NOT IN` and
  `NOT EXISTS` keep their place). A filter by an aggregate's keys, as
  `x IN (SELECT k FROM t GROUP BY k HAVING ...)`, then builds on the rows the others kept, and its
  keys reach the aggregate's scans: TPC-DS q23 at scale factor 1000 aggregates 117 million
  `store_sales` rows by item and day instead of 1.66 billion, twice.
- On a cluster, a join's runtime filter reaches the scans of the stages its probe stage reads when
  its keys pass to them, as through an aggregation by them: those scans wait for it
  (`lakeserve.distributed.runtime_filter_scan_forwarded_wait_ms`, 10 s) when they read at least
  64 times the rows the join builds, unless the build side aggregates a table they read by the
  same keys, or joins such aggregations (a filter holding every key they see). Before, only the
  writer of the aggregated rows applied it, after the scans had read and aggregated every row. On
  the four-worker cluster, TPC-DS q23a and q23b at scale factor 1000 take 6 s instead of 20.
- On a cluster, each branch of a union that no stage holds, as under `SELECT sum(x) FROM (...
  UNION ALL ...)`, runs on the workers as a stage of its own when that leaves the coordinator
  less to compute over, instead of the coordinator joining or aggregating what the branches
  read.
- An aggregate over an inner join whose inputs both have many rows per join key, as in
  `SELECT x.g, sum(x.v), sum(y.w) FROM x JOIN y ON x.k = y.k GROUP BY x.g` on a `k` of few values,
  aggregates each input by its join key first and multiplies each side's sums and counts by the
  other side's count, where statistics show the join would make many more rows than its inputs
  hold. That query on 6 million and 3.6 million rows of 1,000 keys ran in 30 ms instead of 62 s.
  Sums of `BIGINT` columns are aggregated below joins as other sums are.
- An aggregation of facts joined to a filtered dimension grouped by fixed-width columns and to a
  dimension of strings, such as sales per customer name in one year, sums the facts per customer
  and year before it joins the customers, as it did when no dimension was filtered: the strings
  are grouped once per customer instead of once per sale.
- A whole-table copy (`CREATE TABLE ... AS SELECT * FROM t`, `INSERT INTO ... SELECT * FROM t`) of
  an Iceberg table whose files hold separate ranges of a column keeps that order down to row
  groups, also when its files are large next to the number of writers. Queries on the copy then
  skip row groups on that column: on 400 million rows copied by 64 writers, each row group spans
  about 2 million keys instead of 149 million.
- On a cluster, an inner join whose probe side reads an exchange no longer runs the whole probe
  side on the workers that hold its build side's files. When the probe side is the larger input,
  its scans are split between all the workers and read where they are cached, instead of every
  file going to the one worker that holds a single-file dimension.
- A correlated scalar subquery compared with `=`, such as TPC-H Q2's `ps_supplycost = (SELECT
  min(ps_supplycost) ... WHERE p_partkey = ps_partkey)`, aggregates only the groups that the outer
  query's rows have, where it aggregated every group and joined them after: Q2 runs nearly twice as
  fast at SF=100 and over three times as fast at SF=1000.
- A partitioned hash join whose build side has more distinct keys than an IN list holds
  (`optimizer.hash_join_inlist_pushdown_max_distinct_values`, 150) checks the probe side's rows in a
  Bloom filter, as a collected build side would, where it checked them in an IN list of up to 150
  keys for each partition: TPC-DS q59 runs a quarter faster at SF=100.
- A filter that a join or a `LIMIT` pushes into a scan while it runs no longer reads Bloom filters
  from object storage for the row groups whose column chunks the block cache holds. A
  `GROUP BY` of an integer and a string with `LIMIT 10` on S3 ran 64 to 81% faster in a first pass, with about
  a tenth of the requests, and about 70% faster warm. Bloom filters that are read whole are fetched
  together rather than one row group after another.
- A query that reads one Iceberg table whose manifests are not cached reads its data files while
  later manifests are still being fetched: the scan lists the snapshot's files in its plan and
  reads each as it is listed, planning its footer as it arrives. On S3, cold scans of tables of
  thousands of files took 15-35% less time. A count, minimum or maximum over such a scan takes what
  the files' metadata answers for the files that every row of matches, and reads only the others.
  `iceberg.stream_files = false` lists every scan's files before the query starts, as queries of
  several tables, writes and clusters still do.
- Without a block cache directory (`block_cache.disk.path = ""`), contiguous small Parquet pages
  that one read asks for together are fetched with one request instead of one each, which cuts
  the requests of a cold scan of files with large row groups by up to ten times.
- A filter on a dimension of more than 131,072 rows, such as items of a few colours, reaches the
  facts below an aggregation or a semi join, as it did for smaller dimensions, when reading the
  dimension again costs less than the rows it removes. TPC-DS q64 at SF=100 ran 7x faster on its
  first run, where it waited on which of two scans finished first.
- An outer join whose padded rows a join above it rejects runs as an inner join, as it already
  did under a `WHERE` filter that rejects them: in `a LEFT JOIN b ON ... JOIN c ON b.x = c.x`, or
  `a LEFT JOIN b ON ..., c WHERE b.x = c.x`, no row with `b.x` NULL can match `c`. The join
  then builds and probes only the rows that can match, and joins can be reordered across it.
  TPC-DS q93 at SF=1000, a LEFT JOIN of sales to returns under a join to the return reasons,
  ran in 1.5-2.0 s instead of 6.1-6.5 s warm on 64 cores.
- Requests to an Iceberg REST catalog ask for gzip. Polaris, Lakekeeper, Nessie, Databricks Unity
  Catalog and Iceberg's REST catalog then send table metadata 12-14x smaller: a table with 1.4 MB
  of metadata loaded from Polaris over a 70 Mbit/s link in 80 ms instead of 207 ms. On a fast
  local network, the catalog's compression can add a few milliseconds: set the catalog's `gzip`
  to `false` for a catalog on the same host or network.

## 0.2.0 (2026-12-03)

### Before you upgrade

- **Usage stats.** Lakeserve no longer asks to share usage stats or sends anything at startup. A
  configuration file that still has a `usage_stats` section stops the start with "unknown
  configuration section": remove the section. `usage_stats.json` in the data directory can be
  deleted.

### Behaviour that changed

- **Spill files in the OS temporary directory** go to `lakeserve-spill-<uid>`, a directory
  private to the server's user (mode 0700), instead of a `lakeserve-spill` that every user of the
  host shared; a server does not use one that another user created. The old
  `lakeserve-spill` directory, with any block cache in it, can be deleted.
- **Container images** spill to `/data/spill` and keep the block cache in
  `/data/spill/block-cache`, where they used `/tmp` in the container, by setting
  `LAKESERVE_RUNTIME__TEMPORARY_FILES__PATHS`.
- **`lakeserve start`** uses half of the machine's memory (`memory.fraction = 0.5`), where it
  used 0.8 as a server does.
- **`optimizer.history_statistics.validate_plans`** is documented with the other settings.
- **String literals.** A quote written twice inside a string is one quote, as in Spark 4:
  `'it''s'` is `it's`, where it was read as two adjacent strings and gave `its`. A backslash
  before a quote still escapes it, and strings apart (`'a' 'b'`) are still one string.
- **Link to Contrast.** `banner.contrast_link = false` also removes the web UI's link to
  Contrast, as well as the terminal line. The link sends no referrer.
- **Bucket names in credentialed reads.** A read with its own credentials accepts only metadata
  and files in the bucket it was given, with the same letter case: `s3://Bucket` and `s3://bucket`
  are different buckets. `s3a://` and `s3://` URLs of a bucket share its block cache entries.
- **User agent.** Requests to REST catalogs send `lakeserve/<version>`, in lower case.

### Fixed

- A write to a file table whose first columns are named `_marker` and `_retracted` is no longer
  refused as streaming data.
- A cold query on S3 no longer stalls for about 5 seconds now and then. A scan opens hundreds of
  connections at once, and each looked the host up separately; on hosts whose DNS goes through
  systemd-resolved, some lookups were dropped and retried 5 s later. The connections now share
  one lookup.

### Added

- `lakeserve local` runs SQL in its own process, without a server, like `clickhouse local`: over
  files, data piped to standard input as the table `stdin`, and Iceberg tables, writing results
  as a table, TSV, CSV, JSON lines or Parquet.
- Files by path in SQL: `SELECT * FROM 'data/*.parquet'`, with the format from the extension, and
  the table functions `read_files`, `read_parquet`, `read_csv`, `read_json` and `read_iceberg`.
- Files at `http://` and `https://` URLs, with `runtime.read_http_urls`, which `lakeserve local`
  and a `lakeserve start` on this host turn on.
- `lakeserve local --rest-catalog NAME=URI` attaches an Iceberg REST catalog, with
  `--catalog-option NAME.KEY=VALUE` for its options and `--default-catalog NAME`.
- `lakeserve client` and `lakeserve local` prompt with line editing and a history kept in
  `~/.lakeserve_history`, and `client --query` takes several statements separated by `;`.

### Faster

- An aggregation grouped by a key that a filter fixes, such as one year, runs as an unordered
  aggregation again. In 0.1.10 it held every group until its input ended, at a higher cost per
  row, which slowed such queries on a cluster.
- A filtered scan whose file selection answers its filters, such as a partition filter, takes its
  files from the planned scan of all of the snapshot's files instead of planning them again.

## 0.1.10 (2026-12-02)

### Before you upgrade

- **Password file.** The password is stored as a PBKDF2 hash. A server whose file holds the earlier
  `sha256:` form does not start: delete the file and run `lakeserve password --file PATH`, or let
  `lakeserve start` ask again.
- **Coordinators need a password.** `lakeserve coordinator` refuses an address beyond its own host
  without `--password-file`, or `--no-password` where a proxy or a private network authenticates
  clients.
- **Mesh secret.** A secret shorter than 32 bytes is refused. The coordinator and every worker must
  run the same version, as before.
- **HTTP API path.** The query endpoint is `POST /v1/query`; `POST /query` is gone.
- **HTTP host names.** A server reached by a DNS name needs `--http-allowed-host NAME`, or its HTTP
  endpoint answers 403. A value that is not a host name, an address or `*` stops the start.
- **Block cache.** Every cache directory is emptied once, on the first start, and filled again as
  queries run. On a large cache that start takes longer.
- **Linux builds** need glibc 2.34 or later (Amazon Linux 2023, RHEL 9, Debian 12, Ubuntu 22.04);
  0.1.9 needed 2.38. The installer says so on an older host.

### Behaviour that changed

- **CSV.** The escape character defaults to a backslash, as documented and as in Spark, for reads
  and writes; in effect it was none. Without `multiLine`, a line break inside a quoted value ends
  the row. Writes escape a quote as `\"`. Read `compression` is ignored for CSV and JSON: the
  file's extension decides. `escapeQuotes` is ignored.
- **SQL.** A name followed by a string is a typed literal: `X'0A'` is binary, and `N'..'`, `E'..'`
  or `a 'x'` are errors, where the name was dropped. `DISTINCT` in a window function is an error,
  as in Spark.
- **Structured Streaming** requests are refused, and the `socket`, `rate` and `console` sources
  are removed.
- **`DROP DATABASE ... CASCADE`** through a REST or Glue catalog drops tables without purging
  their files, as `DROP TABLE` without `PURGE` does.
- **Iceberg options.** `as-of-timestamp` selects the snapshot; the incremental-read, branch-write,
  `wap-id`, `snapshot-property.*` and scan-task-set options are errors, where they were ignored.
  No write upgrades a table's format version.
- **Time travel by timestamp** reads the snapshot that was current at the time, where it could
  read the one before; a time before the first snapshot is an error.
- **Sessions.** A closed session's id answers `INVALID_HANDLE.SESSION_CLOSED`. At most
  `spark.max_sessions` (1,024) run at once, the longest idle giving way to a new one. Releasing a
  session the server does not run succeeds.
- **Python user-defined types** read from a file, a table or another session's view come back as
  their SQL type.
- **Functions.** Fifteen Spark functions that only failed are no longer listed by
  `SHOW FUNCTIONS`.
- **Local warehouses** work under a path with a space and refuse a path with another character
  that a URL escapes.
- **Avro files** and `CREATE TEMPORARY TABLE` are refused with a message, and Spark settings are
  checked when they are set.

### Security

- The HTTP endpoint refuses requests from other sites and for hosts it does not know, which closes
  cross-site requests and DNS rebinding against a local server.
- Password attempts are limited per address and overall; a throttled request gets HTTP 429 or
  Spark Connect `UNAVAILABLE`.
- The mesh caps what a peer can ask for before proving the secret. The deployment guide states
  that the mesh is authenticated but not encrypted, and belongs on a private network.
- Sketch and count-min arguments from a query are checked before memory is allocated for them.
- A pickled Python class in a file's schema no longer reaches another user's client.
- The HTTP and metrics listeners close connections that send no request and cap how many they
  serve.

### Fixed

- A commit whose outcome is unknown keeps its files instead of deleting what a committed snapshot
  may name.
- `DROP TABLE ... PURGE` works after `expire_snapshots`, and finds data files in partition
  directories whose names are escaped.
- REST catalog listings follow every page, so `SHOW TABLES` and cascade drops are complete, and
  every REST request has a time limit.
- `block_cache.disk.paths` takes effect on coordinators and workers.
- The memory governor no longer cancels a query for reads that stopped waiting.
- A query that runs longer than the session timeout keeps its session.
- Readers of a shared part whose producer stopped fail rather than wait.
- `to_json` keeps the sign of a decimal between -1 and 0. `bin` trims whitespace and control
  characters and `conv` trims spaces, as Spark does.
- Window functions `array_join`, `median` and `collect_list`, OTLP exporters by protocol, and CSV
  `nullValue`, `quote` and `DROPMALFORMED`.

### Added

- `lakeserve password --file PATH` writes a password file.
- A container image for each release, `ghcr.io/contrastdata/lakeserve`, for linux/amd64 and
  linux/arm64.
- Release archives and the container image hold `LICENSE`, `NOTICE` and the licenses of the linked
  crates.
- Builds take the DataFusion and arrow-rs forks from pinned commits, so a clone builds on its own.

### Faster

- Cold scans read through the block cache in more partitions, and the cache opens the files of
  earlier processes without waiting.
- Large allocations ask for huge pages.
- Planning: filter estimates from an index of file bounds, joins with a scan that pruning left
  empty, and exchange batches encoded on idle writers.
