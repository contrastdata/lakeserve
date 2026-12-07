# Changelog

What changed for people who run or query Lakeserve, newest release first. Each release lists what
needs action before upgrading, then what was fixed and added. Changes that only move code are not
listed. [docs/README.md](docs/README.md#versions) says what a version number promises.

## Unreleased

### Fixed

- On a cluster, producers waiting for a partitioned join's runtime filter that a worker gave up
  on, as when it held more keys than the filter may, waited out their whole wait: they now learn
  it at once.
- `MERGE` into an Iceberg table builds its hash join on the smaller side. The scan of the target
  reported no row count, so a source too large to broadcast always put the whole target, with
  the file path and metadata of every row, on the build side.
- Row-level writes to an Iceberg table with many data files that have deletes no longer spread
  every file over its own set of partitions: a `MERGE` into a table with 230 such files ran 3,735
  streams and failed with `the server ran out of memory` under a 20 GiB limit.
- A row-level write reads each Parquet position-delete file a batch at a time, instead of holding
  all of its rows, whose data-file paths the server's memory limit did not count, while it
  collects the positions of one data file.
- `rewrite_data_files` on an Iceberg table partitioned by a transform (`years`, `truncate`,
  `bucket`, ...) writes each file group with one writer. Every writer took rows of every group,
  so a binpack could leave as many files as it read, and a rewrite of many small files could fail
  with `Failed to allocate additional ... for IcebergWriter`.
- A write into many partitions of an Iceberg table closes its least recently written files when
  the memory pool refuses what its open files hold, instead of failing with `Failed to allocate
  additional ... for IcebergWriter`. Each open file holds the Bloom filters of its integer and
  string columns, so a few hundred open files could fill a server's pool.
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
- A write to an Iceberg table whose `main` is a tag fails, as in Iceberg, instead of moving the
  tag to the new snapshot.
- `mode(col)` and `mode(col, false)` return the same value as Spark among equally frequent values
  (Spark reading the rows as one partition), instead of the highest one, or the lowest string.
- With adaptive compression (`write.parquet.adaptive-compression.enabled`, on by default), a text
  column whose first batch holds few distinct values keeps the table's codec. It could be written
  uncompressed, and when later rows filled its dictionary, its plain values were too: ClickBench's
  `Title` came out up to 49% larger in some writes. Text that the codec barely shrinks even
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

### Added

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
- Buffered ingest (Experimental): `POST /v1/ingest?table=NAME` appends rows, as newline-delimited
  JSON or an Arrow IPC stream, to an Iceberg table. A request is answered once its rows are
  durable in a journal on the coordinator's disk, and the rows of many requests are committed to
  the table together, about once a second, each exactly once across restarts and crashes.
  `wait=published` answers once queries see the rows, and `GET /v1/ingest` shows the state per
  table. `lakeserve start` has it on with its journals in `ingest` under the data directory; a
  coordinator needs `ingest.enabled` and `ingest.directory`. Tables that ingest writes to get
  the property `lakeserve.ingest.sequence`. See [buffered ingest](docs/ingest.md).
- The Iceberg procedure `expire_snapshots`, which removes snapshots by Iceberg's retention rules
  (`older_than`, `retain_last`, `snapshot_ids`, the `history.expire.*` properties and the
  retention of each branch and tag), commits, and then deletes the data, delete, manifest,
  manifest list and statistics files that no remaining snapshot reaches. Refuses tables with
  `gc.enabled=false`. See [maintenance](docs/iceberg.md#maintenance-and-file-deletion).
- Automatic table maintenance (Experimental): a coordinator with `maintenance.enabled` merges
  the small data files of its Iceberg tables, rewrites files with accumulated deletes, and
  expires their old snapshots in the background. `lakeserve start` has it on for the tables of
  its `local` catalog; elsewhere it is off, and `maintenance.catalogs` and the table property
  `lakeserve.maintenance.enabled` say which tables it covers. A table that does not set
  `history.expire.max-snapshot-age-ms` keeps 5 days of snapshots and at most its newest 500, so
  time travel on a `lakeserve start` database now reaches that far and no further.
  `GET /v1/maintenance` and the `lakeserve_maintenance_*` metrics show what it does. It merges
  the files that buffered ingest commits, and ingest throttles or pauses commits to a table while
  its maintenance is far behind. See [automatic table maintenance](docs/maintenance.md).

### Faster

- On one node, a `GROUP BY` over millions of keys whose partial aggregation's table outgrows a
  core's cache, while a fifth or more of a partition's first million rows still start groups,
  passes the rest of its rows on to the final aggregation, whose table holds only its partition's
  share of the groups. On a 16-core c6a.4xlarge, ClickBench's `COUNT(DISTINCT UserID)` (Q5) ran 18%
  faster, Q9 14%, Q16 13% and Q36 12%, and its hot score improved 1.7%; TPC-H and TPC-DS at SF100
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
  SF=10 runs 8-10% faster, TPC-H 4-6% and ClickBench 1-2%, on one node and on a cluster.
- On a node that runs its queries itself, queries that run in the background (their scans read
  more than `admission.background_scan_bytes`) start once the memory budget has room for what
  their plan held when it last ran, instead of all at once, spilling together. ClickBench's 43
  queries over 10 connections on 16 cores and 32 GiB (`lakeserve start`, half the memory) ran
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
  from object storage for the row groups whose column chunks the block cache holds. ClickBench's
  `GROUP BY UserID, SearchPhrase LIMIT 10` on S3 ran 64 to 81% faster in a first pass, with about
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

### Behaviour that changed

- `lakeserve start` maintains the tables of its `local` catalog in the background (see Added).
  A table there that does not set `history.expire.max-snapshot-age-ms` loses its snapshots
  older than 5 days and those beyond its newest 500, with the files that only they reached,
  soon after the first start of this version. To keep a table's history, set that property on
  it, or `'lakeserve.maintenance.enabled' = 'false'`, before upgrading, or start with
  `LAKESERVE_MAINTENANCE__ENABLED=false`.
- Planning a query reads the frequent-items sketches of the Iceberg tables it resolves from their
  statistics files, once per statistics file while the metadata cache keeps them.
- The read option and table property `metadata_as_data_read` (`metadataAsDataRead`) has no
  effect: whether a scan reads its files as they are listed is chosen for each query (see
  `iceberg.stream_files`). It is still accepted.
- Parquet files that Lakeserve writes order `float` and `double` statistics by the IEEE 754 total
  order and record their NaN counts, as arrow-rs 60.1.0 does. A page or row group that holds only
  NaN has NaN bounds instead of none. Readers that predate this order ignore the statistics of
  these columns: they lose row-group pruning on them, not rows.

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
