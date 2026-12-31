# Server configuration

A Lakeserve process reads its configuration at startup from built-in defaults, an optional TOML
file (`--config FILE`) and `LAKESERVE_<SECTION>__<KEY>` environment variables. Per-session
settings are [session settings](sql-settings.md); addresses, secrets and files are
[command-line flags](cli.md). The Status column is defined in [README.md](README.md#status).
Settings for developers' testing and tuning are on [internal settings](internal-settings.md).

```toml
[memory]
fraction = 0.7

[block_cache.disk]
path = "/data/cache"
size = 429496729600

[catalog]
default_catalog = "lake"
list = [
  { name = "lake", type = "iceberg_rest", uri = "https://catalog.example.com", warehouse = "analytics", bearer_access_token_file = "/var/run/secrets/catalog-token" },
]

[session.lakeserve.distributed]
single_worker_threshold = 268435456
```

## How settings combine

Each key takes the last value given, in this order:

1. The built-in default listed on this page.
2. The command's defaults: `block_cache.disk.path = "auto"` for `coordinator` and `worker`, and
   [these](cli.md#lakeserve-start) for `start`.
3. The TOML file, as tables or dotted keys (`block_cache.disk.path = "/data/cache"`).
4. Environment variables: `LAKESERVE_` plus the key in any case, with `__` for each dot.
   `LAKESERVE_BLOCK_CACHE__DISK__PATH=/data/cache` sets `block_cache.disk.path`.

Variable values are read as TOML:

| Value | Example |
|---|---|
| Number or boolean, plain | `LAKESERVE_SESSION__DATAFUSION__EXECUTION__BATCH_SIZE=4096` |
| List or table, inline | `LAKESERVE_RUNTIME__TEMPORARY_FILES__PATHS='["/data/spill"]'` |
| String that would read as a number, quoted | `LAKESERVE_PARQUET__WRITER_VERSION='"2.0"'` |

A list, such as `catalog.list`, replaces the earlier list whole, including `start`'s `local`
catalog. Tables, including `session`, merge key by key.

Startup fails on an unknown section or key, or an invalid value (a share out of range, an unknown
enumeration value, a block cache under 1 GiB). Variables whose first part is not a section, such as
`LAKESERVE_PASSWORD`, are ignored.

## Seeing the configuration in use

```sql
SELECT * FROM system.session.options
```

This returns one row per key of `runtime`, `execution`, `parquet`, `catalog`, `optimizer`,
`spark`, `iceberg`, `telemetry` and `session`, as dotted keys and TOML values. The server logs what
it derived from `memory`, `block_cache`, `admission` and `mesh` at startup, in lines starting
`memory:` and `admission:`.

## Secrets

- `oauth_access_token` and `bearer_access_token` show as `[REDACTED]`. No other key is treated as
  secret. Prefer `bearer_access_token_file`, which keeps the token out of the environment and the
  configuration file.
- AWS credentials come from the default AWS credential chain, never from configuration.

## Runtime

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `runtime.temporary_files.paths` | `[]` | Local directories for spill files, spread across them. Empty: `spill` beside the block cache directory if any, else the OS temporary directory if it is on a disk. Each server uses a directory of its own in each. | Stable |
| `runtime.temporary_files.max_size` | `auto` | Most bytes all spill files take; `0` disables spilling, so a query that needs to spill fails. `auto` is 90% of the free space plus the block cache's usage on that disk (at most 64 GiB in the OS temporary directory), recomputed every 5 s. | Stable |
| `runtime.temporary_files.compression` | `lz4_frame` | Codec of spill files (Arrow IPC): `uncompressed`, `lz4_frame` or `zstd`. Workers take the coordinator's value. | Stable |
| `runtime.read_http_urls` | `false`; `true` for `lakeserve local` and a `lakeserve start` on loopback addresses | Read files at `http://` and `https://` URLs of web servers ([HTTP and HTTPS URLs](sql-data-sources.md#http-and-https-urls)). It lets any client make the server request any URL it reaches, including private addresses and cloud metadata endpoints. | Experimental |
| `runtime.latency_slice_us` | `100` | Time slice in microseconds requested by mesh, I/O and peer-serving workers. On Linux 6.12 and later a short slice helps workers wake promptly for reads from peer caches. Set to `0` to keep the kernel's default. | Experimental |
| `runtime.interactive_slice_us` | `100` | Time slice in microseconds requested by primary and interactive operator workers. On Linux 6.12 and later a shorter slice can reduce scheduling delays during large scans. This leaves background queries and blocking pools alone. Set to `0` to restore the kernel's default for interactive workers. Other platforms ignore both slice settings. | Experimental |
| `runtime.stack_size` | `8388608` (8 MiB) | Stack bytes per runtime thread. It also sets how deep a statement may nest: one level for each 8 KiB, at least 128 and at most 4,096. A deeper statement fails, as does one that chains more than 8 times as many terms with `AND`, `OR` or `UNION ALL`. Every subquery, function call, operator and DataFrame operation is a level or more. A plan may nest 8 times as many operators, those of the views and `WITH` queries it reads included. | Stable |

## Execution

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `execution.default_parallelism` | `0` | Partitions per plan node. `0` uses [automatic parallelism](performance-tuning.md#parallelism) based on the executing process's cores and the size of local reductions. Above `0`, every query uses exactly that many, like `SET datafusion.execution.target_partitions`. | Stable |
| `execution.batch_size` | `8192` | Rows per batch in execution. Workers take the coordinator's value. | Stable |
| `execution.meta_fetch_concurrency` | `512` | Files a scan reads metadata from at once while planning, including Bloom filters for point lookups. Workers take the coordinator's value. | Stable |
| `execution.collect_statistics` | `true` | Whether statistics are collected when a path-based table is first created. Workers take the coordinator's value. | Stable |
| `execution.use_row_number_estimates_to_optimize_partitioning` | `false` | Whether estimated row counts, not only exact ones, decide when to raise parallelism. Workers take the coordinator's value. | Experimental |
| `execution.checkpoint.path` | `""` | Object storage base path for DataFrame checkpoints, readable and writable by the coordinator and every worker. Empty: checkpoints are rejected. | Experimental |
| `execution.file_listing_cache.type` | `none` | Cache of directory listings of path-based tables: `none`, `global` or `session`. A cached listing hides changes until it expires. | Experimental |
| `execution.file_listing_cache.ttl` | `1800` | Seconds a cached listing is kept; `0` for no expiry. | Experimental |
| `execution.file_listing_cache.max_entries` | `10000` | Listings kept; `0` for no limit. | Experimental |

## Parquet

Reading and writing keys preset the matching `datafusion.execution.parquet.*` session settings.
Workers take the coordinator's values. Writing keys do not apply to Iceberg tables, which use their
`write.parquet.*` properties.

### Reading

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `parquet.adaptive_row_filters` | `true` | Whether scans apply filters (including dynamic join and top-k filters) during decoding where that is measured to skip enough rows, and after decoding otherwise. Independent of `pushdown_filters`. | Stable |
| `parquet.pruning` | `true` | Whether row groups are skipped by the predicate and their minimum and maximum values. | Stable |
| `parquet.enable_page_index` | `true` | Whether the page index is read, when present, to skip pages. | Stable |
| `parquet.bloom_filter_on_read` | `true` | Whether Bloom filters in the files are used. | Stable |
| `parquet.metadata_size_hint` | `65536` (64 KiB) | Bytes read from the end of a file to get its footer in one request; `0` reads the footer length first. A scan raises it to the largest footer it has seen. | Stable |
| `parquet.schema_force_view_types` | `true` | Whether string and binary columns are read as `Utf8View` and `BinaryView`. | Stable |
| `parquet.skip_metadata` | `true` | Whether embedded schema metadata is ignored, so files whose schemas differ only in metadata can be read together. | Stable |
| `parquet.binary_as_string` | `false` | Whether binary columns are read as strings, for files whose writer did not mark strings as UTF-8. | Stable |
| `parquet.pushdown_filters` | `false` | Whether all filter expressions are applied during decoding (late materialization). | Experimental |
| `parquet.reorder_filters` | `false` | Whether filters applied during decoding are reordered by estimated cost rather than kept in query order. | Experimental |
| `parquet.max_predicate_cache_size` | `104857600` (100 MiB) | Bytes of predicate results cached between filter evaluation and output with `pushdown_filters`; `0` for none. | Experimental |
| `parquet.verified_join_probe` | `false` | With `adaptive_row_filters`, whether a scan checks a completed hash join's exact membership while decoding, to skip other columns' pages of rejected batches. | Experimental |

### Writing

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `parquet.compression` | `zstd(3)` | Codec: `uncompressed`, `snappy`, `gzip(level)`, `lzo`, `brotli(level)`, `lz4`, `zstd(level)` or `lz4_raw`, in any case. | Stable |
| `parquet.max_row_group_size` | `1048576` | Target maximum rows per row group. | Stable |
| `parquet.data_page_size_limit` | `1048576` (1 MiB) | Best-effort maximum bytes of a data page. | Stable |
| `parquet.data_page_row_count_limit` | `20000` | Best-effort maximum rows of a data page. | Stable |
| `parquet.dictionary_enabled` | `true` | Whether dictionary encoding is used. | Stable |
| `parquet.dictionary_page_size_limit` | `1048576` (1 MiB) | Best-effort maximum bytes of a dictionary page. | Stable |
| `parquet.encoding` | `""` | Encoding of every column: `plain`, `plain_dictionary`, `rle`, `bit_packed`, `delta_binary_packed`, `delta_length_byte_array`, `delta_byte_array`, `rle_dictionary` or `byte_stream_split`. Empty lets the writer choose per column. | Stable |
| `parquet.statistics_enabled` | `page` | Statistics written: `none`, `chunk` or `page`. | Stable |
| `parquet.statistics_truncate_length` | `64` | Bytes that minimum and maximum statistics are truncated to; `0` for no truncation. | Stable |
| `parquet.column_index_truncate_length` | `64` | Bytes that column index values are truncated to; `0` for no truncation. | Stable |
| `parquet.writer_version` | `"1.0"` | Parquet format version: `"1.0"` or `"2.0"`. Any other value fails startup. | Stable |
| `parquet.write_batch_size` | `1024` | Rows the writer handles at a time; page limits are checked between batches. | Stable |
| `parquet.skip_arrow_metadata` | `false` | Whether the Arrow schema is left out of the file metadata. | Stable |
| `parquet.allow_single_file_parallelism` | `true` | Whether the columns of each row group of one file are serialized in parallel. | Stable |
| `parquet.maximum_parallel_row_group_writers` | `2` | Row group writers per file, trading memory for speed. | Stable |
| `parquet.maximum_buffered_record_batches_per_stream` | `16` | Batches buffered per stream by the parallel writer. | Stable |
| `parquet.bloom_filter_on_write` | `false` | Whether a Bloom filter is written for every column. | Experimental |
| `parquet.bloom_filter_fpp` | `0.05` | False positive probability of written Bloom filters. | Experimental |
| `parquet.bloom_filter_ndv` | `0` | Expected distinct values per row group of written Bloom filters; `0` sizes them from `max_row_group_size`. | Experimental |
| `parquet.content_defined_chunking.enabled` | `false` | Whether data page boundaries follow a rolling hash of the values, which helps deduplicating storage. | Experimental |
| `parquet.content_defined_chunking.min_chunk_size` | `262144` (256 KiB) | Bytes before the rolling hash may split a page. | Experimental |
| `parquet.content_defined_chunking.max_chunk_size` | `1048576` (1 MiB) | Bytes after which a split is forced. | Experimental |
| `parquet.content_defined_chunking.norm_level` | `0` | Normalization level, from `-3` to `3`: higher deduplicates better and fragments more. | Experimental |

### Caches

Read once at startup.

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `parquet.file_metadata_cache.type` | `global` | Cache of decoded footers and page indexes: `none`, `global` (one per server) or `session`. | Stable |
| `parquet.file_metadata_cache.size_limit` | `0` | Most bytes the cache holds; `0` for 1/64 of the server's memory. Not set aside from queries. | Stable |
| `parquet.file_metadata_cache.ttl` | `0` | Seconds an entry is kept after it was cached; `0` for no expiry. | Stable |
| `parquet.decompressed_pages.enabled` | `true` | Keep decompressed pages in memory. Scans through the block cache keep a page from its second recent read; local scans can keep some from the first. The cache adapts to reuse and gives memory back to queries. | Stable |
| `parquet.decompressed_pages.local` | `true` | Also cache pages of immutable local files on a single-process server. Requires `parquet.decompressed_pages.enabled` and works without a disk block cache. | Experimental |
| `parquet.decompressed_pages.size_limit` | `0` | Most bytes of decompressed pages; `0` for a quarter of the server's memory. | Stable |
| `parquet.decoded_batches.enabled` | `true` | Keep decoded flat columns of immutable local files on a single-process server, so that later scans neither read nor decode them: from their first read while the cache is less than three eighths full, then from their second recent one. Requires `parquet.decompressed_pages.enabled` and `parquet.decompressed_pages.local`. Gives memory back to queries, and shrinks when the OS has to reread files. | Experimental |
| `parquet.decoded_batches.size_limit` | `0` | Most bytes of decoded columns; `0` for half of the server's memory. For 30 seconds after queries took memory back from it, the cache does not grow past half of the limit, or what they left it if that is more. | Experimental |
| `parquet.condition_cache_size_limit` | `104857600` (100 MiB) | Most bytes of the query condition cache. It records which 8192-row granules of a file version, and which 256-row parts of them, matched no rows of a fully evaluated filter. Later scans skip the granules, or the parts where that leaves far fewer rows to read. `0` disables it. | Stable |
| `parquet.file_statistics_cache.type` | `global` | Cache of the file statistics of path-based tables: `none`, `global` or `session`. | Experimental |
| `parquet.file_statistics_cache.ttl` | `1800` | Seconds a statistics entry is kept; `0` for no expiry. | Experimental |
| `parquet.file_statistics_cache.max_entries` | `10000` | Files whose statistics are kept, least recently used evicted first; `0` for no limit. | Experimental |

A single-process server keeps decompressed pages of immutable local Parquet files by default.
The reader still reads compressed bytes from the file or OS cache. A hit saves decompression.
For both local and remote reads the cache takes ownership of a decoder buffer that fits
the page exactly. It copies a page out of an oversized buffer so cache accounting
includes all the retained bytes. Fresh memory is slower to write than a reused
buffer, so a scan that fills the cache runs a little slower than one that does not.

Between one-second adjustments, new entries up to half the allowed memory can
grow the cache. Local first reads qualify only while new entries fit in
one eighth of the full allowance. Remote pages qualify on the second
recent read. When the growth budget runs out, a remote page can still replace an
existing entry. Local and remote pages share one size limit. The cache starts at 64 MiB or the
limit if smaller, and grows as those fills arrive. The tuner targets the smallest
simulated cache that saves at least 98% of the decompression time saved
by the best size. The memory governor and the cost of
rereading files evicted from the OS cache still bound growth. Set
`parquet.decompressed_pages.local = false` at startup to keep local scans out of the cache.
See [page cache metrics](monitoring.md#decompressed-parquet-pages) for occupancy and hits.

The key includes the file's path, size, version and page offset. The version comes from the entity
tag and modification time in the file listing. An Iceberg manifest gives neither, so each scan of
a table reads its files' inode and times from disk instead. Publish replacements with a new
identity and keep files unchanged while a scan is reading them. Cluster processes ignore the local setting.

## Catalogs

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `catalog.list` | one `memory` catalog `spark_catalog` with database `default` | The catalogs, each a table with a `name`, a `type` and the options of its type (below). The name `system` is reserved. | Stable |
| `catalog.default_catalog` | `""` | The catalog unqualified names resolve in. Empty uses the only catalog; with several, every session fails at creation. | Stable |
| `catalog.default_database` | `["default"]` | The database (namespace) sessions start in, one string per part. | Stable |
| `catalog.global_temporary_database` | `["global_temp"]` | The database of global temporary views, one string per part. `spark.sql.globalTempDatabase` has no effect. | Stable |
| `catalog.system.store` | `memory` | Where the `system` catalog keeps sessions and options: `memory` or `disk`. | Experimental |
| `catalog.system.disk.path` | `""` | Existing directory of the `disk` store. | Experimental |

### Catalog entries

`type` is `memory`, `iceberg_rest` (or `iceberg-rest`), `iceberg_local` (or `iceberg-local`) or
`glue`. Every type requires `name`. [Catalogs and storage](catalogs.md) has examples.

| Option | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `memory`: `initial_database` | required | The database the catalog starts with, one string per part. Everything in a `memory` catalog is lost at restart. | Stable |
| `memory`: `initial_database_comment` | unset | Comment of that database. | Stable |
| `iceberg_rest`: `uri` | required | Base URI of the Iceberg REST catalog. | Stable |
| `iceberg_rest`: `warehouse` | unset | The `warehouse` property sent to the catalog. | Stable |
| `iceberg_rest`: `prefix` | unset | The `prefix` property of the REST paths. | Stable |
| `iceberg_rest`: `namespace_separator` | unset | The `namespace-separator` property, for multi-part namespaces. | Stable |
| `iceberg_rest`: `bearer_access_token_file` | unset | File holding the bearer token, read for every request so rotated tokens are picked up. Takes precedence over the tokens below. | Stable |
| `iceberg_rest`: `bearer_access_token` | unset | Static bearer token. Secret. | Stable |
| `iceberg_rest`: `oauth_access_token` | unset | Static token sent as a bearer token when `bearer_access_token` is unset. No OAuth exchange takes place. Secret. | Stable |
| `iceberg_rest`: `sigv4_region` | unset | Sign requests with AWS SigV4 for this region, using the default AWS credential chain. Required by AWS Glue's and S3 Tables' REST endpoints. Must not be empty. | Stable |
| `iceberg_rest`: `sigv4_service` | `execute-api` | SigV4 service name: `glue` for AWS Glue, `s3tables` for S3 Tables. Requires `sigv4_region`. | Stable |
| `iceberg_rest`: `warehouse_location` | unset | Where tables of a namespace without a location are created, as `<warehouse_location>/<namespace>.db/<table>`. AWS Glue's REST endpoint needs it for such namespaces. | Stable |
| `iceberg_rest`: `vended_credentials` | `false` | Whether reads of tables' data use the storage credentials the catalog vends instead of the server's own, as Trino's `iceberg.rest-catalog.vended-credentials-enabled` and Spark's `header.X-Iceberg-Access-Delegation=vended-credentials` do. Turn it on for tables only the catalog grants access to, such as Snowflake-managed storage read through Horizon (see [storage credentials](iceberg.md#storage-credentials)). Such reads bypass the server's shared caches and run on a cluster's coordinator only. | Experimental |
| `iceberg_rest`: `gzip` | `true` | Ask the catalog for gzip-compressed answers, which shrinks large table metadata 9-14x when the catalog compresses. Set it to `false` for a catalog on the same host or a fast local network, where the catalog's compressing costs more than the smaller transfer saves. | Stable |
| `iceberg_local`: `warehouse` | required | Warehouse directory, a local path or an object-storage URL (read-only) such as `s3://bucket/prefix`, in Iceberg's Hadoop catalog layout (`<warehouse>/<namespace>/<table>/metadata/v<N>.metadata.json`). A local path may contain spaces but no other URL-escaped character, such as a non-ASCII letter, `%` or `#`. A `file:` URL may escape only a space, as `%20`. Tables under a path with a space can be read by Lakeserve only (see [`iceberg_local` catalogs](iceberg.md#iceberg_local-catalogs)). | Stable |
| `iceberg_local`: `table_defaults` | none | Table properties that new tables of the catalog get unless their statement sets them, as Iceberg's `table-default.*` catalog properties, such as `{ "lakeserve.maintenance.enabled" = "true" }` (see [maintenance](maintenance.md#which-tables)). | Experimental |
| `glue`: `region` | required | AWS region of the Glue Data Catalog. Lakeserve writes the metadata files and Glue points to the current one, as Iceberg's `GlueCatalog` does. | Stable |
| `glue`: `catalog_id` | unset | Catalog (AWS account) id; the caller's account when unset. | Stable |
| `glue`: `warehouse` | unset | Where tables of a database without a location are created, as `<warehouse>/<database>.db/<table>`. | Stable |
| `glue`: `endpoint` | `https://glue.<region>.amazonaws.com` | Glue API endpoint. | Stable |
| `glue`: `skip_archive` | `true` | Whether commits skip archiving the previous table version in Glue. | Stable |

`iceberg_rest`, `iceberg_local` and `glue` entries also take these options:

| Option | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `table_revalidate_secs` | `10` | Soft limit, in seconds, of held table state (see below). | Stable |
| `table_max_staleness_secs` | `600` | Hard limit, in seconds, of held table state; at least `table_revalidate_secs`. | Experimental |
| `table_max_entries` | `4096` | Tables whose state is held; at least 1. | Stable |
| `request_timeout_secs` | `10`, `60` in `glue` | Time limit, in seconds, of a table load request; `0` for the default. Other `iceberg_rest` reads get 60 s or this value if longer, and commits and DDL get 300 s; all have a 10 s connect timeout. Timed-out lookups and `SHOW` listings fail with a retryable error; a timed-out commit has an unknown outcome. Other `glue` calls get 60 s. | Stable |
| `database_cache_type` | `none` | Cache of database listings: `none`, `global` (one per catalog) or `session`. This server's writes invalidate it; other writers' changes appear when entries expire. | Experimental |
| `database_cache_size` | `0` | Listings kept; `0` for no limit. | Experimental |
| `database_cache_ttl_secs` | `0` | Seconds a listing is kept; `0` for no expiry. | Experimental |
| `table_cache_type` | `none` | Cache of table listings, as `database_cache_type`. | Experimental |
| `table_cache_size` | `0` | Listings kept; `0` for no limit. | Experimental |
| `table_cache_ttl_secs` | `0` | Seconds a listing is kept; `0` for no expiry. | Experimental |
| `view_cache_type` | `none` | Cache of view listings, as `database_cache_type`. | Experimental |
| `view_cache_size` | `0` | Listings kept; `0` for no limit. | Experimental |
| `view_cache_ttl_secs` | `0` | Seconds a listing is kept; `0` for no expiry. | Experimental |

### Table state limits

An `iceberg_rest`, `iceberg_local` or `glue` catalog holds the state of tables it loads, all in
the same way:

- Younger than `table_revalidate_secs`: used without asking the catalog.
- Older: used at once while a background request revalidates it.
- Older than `table_max_staleness_secs`: never used. The query waits for the catalog, and fails
  with a retryable error if it cannot be reached.

This server's own commits and DDL update the state at once. `REFRESH TABLE` drops it. See
[table freshness](catalogs.md#table-freshness).

## Optimizer

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `optimizer.enable_join_reorder` | `true` | Whether joins are reordered by cost. | Stable |
| `optimizer.enable_join_swap` | `true` | Whether join inputs may be swapped by their statistics; `false` keeps the SQL order of hash join inputs. Workers take the coordinator's value. | Stable |
| `optimizer.prefer_hash_join` | `true` | Whether hash joins are preferred to sort-merge joins when both inputs need repartitioning. Hash joins are faster but may need much more memory. Workers take the coordinator's value. | Stable |
| `optimizer.use_statistics_registry` | `true` | Whether join reorder and join input selection use Lakeserve's cardinality estimates (key distinct counts, column ranges, sampled rows). Workers take the coordinator's value. | Stable |
| `optimizer.expand_views_at_output` | `true` | Whether `Utf8View` and `BinaryView` results are returned as `LargeUtf8` and `LargeBinary`. Workers take the coordinator's value. | Stable |
| `optimizer.skip_small_join_filters` | `true` | Skip building runtime join filters when probing tiny local Parquet files. Every hash join must collect its left input and probe one whole file with at most 64 KiB each of stored data and decoded fixed-width keys. The scan must have no predicate and an exact row count that fits in one batch. Nested loop joins retain ordinary filter routing. Set to `false` to restore the session's usual join filtering policy. | Experimental |
| `optimizer.hash_join_key_summary_pushdown` | `true` | Whether hash joins pass summaries of their build keys with their dynamic filters, so scans skip files, row groups and pages that hold none of the keys. A join keeps them only where a scan it filters has files whose bounds on the key tell them apart (a table sorted, clustered or partitioned by it), as fine as that scan's pages. Workers take the coordinator's value. | Stable |
| `optimizer.scan_read_weight` | `0` | The join reorder's cost of each row a scan reads, against `0.1` for each row a join probes. With a positive weight, a join whose build keys lie in a narrow range is credited with the files and row groups its dynamic filter lets the probe side's scans skip, by the bounds planning listed, as a date-clustered fact table skips all but a few days. The default, `0`, leaves scans unpriced; `0.1` prices a row read as one probed. | Stable |
| `optimizer.history_statistics.enabled` | `true` | Whether the coordinator plans with row counts observed by earlier queries on Iceberg scans and inner equi-joins, while the tables changed by at most `max_drift`. Kept in memory only. | Stable |
| `optimizer.history_statistics.size_limit` | `0` | Most bytes of those observations, least recently used dropped first; `0` for 1/256 of the server's memory, at most 64 MiB. | Stable |
| `optimizer.history_statistics.validate_plans` | `true` | Whether a repeated query keeps a plan that uses those observations only while it is not slower. A query that runs again is also tried without the observed joins and without the observations, keeps the fastest (the observations win unless the others are 5% faster), and every 32nd run times another again, so its plan can change between runs. `false` always plans with the observations. | Stable |
| `optimizer.enable_single_distinct_to_group_by` | `auto` | Rewrite `count(DISTINCT x)` as a two-stage group by. `auto` decides per query from the deployment, memory and Iceberg or Parquet statistics. `true` always rewrites eligible aggregates. `false` never does. | Experimental |
| `optimizer.enable_window_topn` | `false` | Whether partitioned `ROW_NUMBER` and `RANK` windows with an upper bound (`rn <= K`, `rn < K`, `rn = 1`) use a per-partition top-k instead of a full sort. It does not spill, so many partition keys or large limits can exceed a query's memory. Workers take the coordinator's value. | Experimental |

## Spark Connect

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `spark.session_timeout_secs` | `900` | Seconds a session may be idle before it is removed. A session with a running operation is not idle. | Stable |
| `spark.max_sessions` | `1024` | Most sessions at once, Spark Connect, HTTP and open PostgreSQL connections together; must be positive. Each open PostgreSQL connection holds its session until it closes, so it counts against the limit and is never the idle session replaced; a connection that finds no session is refused with `53300`. At the limit, a new session replaces the longest-idle one if idle for 60 s or more, else the request fails with retryable gRPC `UNAVAILABLE` (HTTP `503`). See [HTTP sessions](http-api.md#sessions). | Stable |
| `spark.execution_heartbeat_interval_secs` | `15` | Seconds between the empty responses that keep long operations alive. | Stable |
| `spark.reattach_timeout_secs` | `300` | Seconds a reattachable execution waits for a client that went away, like Spark's `spark.connect.execute.manager.detachedTimeout`. A command keeps running meanwhile; a query stops once it has a response to send. Both hold memory and an admission place until interrupted. | Stable |
| `spark.shutdown_grace_secs` | `5` | Seconds a stopping server (SIGINT or SIGTERM) lets running executions continue before interrupting them. See [stopping](cli.md#stopping). | Experimental |
| `spark.response_compression` | `auto` | Whether results are compressed for clients that accept it, as PySpark always does: `always`, `never` or `auto`. Compression keeps one core busy per result and is slower than a fast network, so `auto` compresses only for clients outside the machine and its private networks, and for those a proxy forwards with a `Forwarded` or `X-Forwarded-For` header. Set `always` when clients with private addresses are on slow networks, such as a VPN, or when a proxy that adds neither header serves them: gzip is the faster of the two below about 450 Mbit/s. | Experimental |

## Insert

How a server buffers small inserts and commits them together. See [inserting rows](ingest.md).

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `insert.adaptive` | `true` | Shorten waits for repeated bursts and use measured file sizes and publication costs to decide when two full writer jobs can share a snapshot. [Explicit table settings](ingest.md#writing-files-before-publishing) take precedence. | Experimental |
| `insert.interval_ms` | `500` | Spacing for small buffered inserts and maximum automatic collection window per table. The first group after idle commits at once. | Experimental |
| `insert.commit_size` | `67108864` (64 MiB) | Fitted Arrow bytes that start a writer before the interval ends. By default the same job publishes the snapshot. | Experimental |
| `insert.buffer_size` | `268435456` (256 MiB) | Maximum bytes for uploads, buffered rows and prepared writer output across tables. A coordinator caps this at one quarter of execution memory. See [upload memory](ingest.md#upload-memory) for temporary space, HTTP size limits and retry behaviour. | Experimental |

## Iceberg

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `iceberg.text_indexes` | `true` | Allow `CREATE INDEX ... USING text`, `MATERIALIZE INDEX`, verification and use of [text indexes](iceberg.md#text-indexes) on declared columns. No columns are selected or backfilled automatically. With this off, scans use Parquet and writes skip indexes. | Experimental |
| `iceberg.statistics_on_write` | `true` | Whether writes keep table statistics: overwrites and writes into empty tables compute them, appends merge into the latest, and row-level writes and partition overwrites keep the parent's. | Stable |
| `iceberg.statistics_max_column_groups` | `8` | Most column groups that `compute_table_stats` without `column_groups`, or `ANALYZE TABLE ... FOR ALL COLUMNS`, adds from those planning asked for; `0` adds none. | Stable |
| `iceberg.manifest_cache.size_limit` | `0` | Most bytes of decoded manifests a coordinator keeps; `0` for 1/16 of the server's memory. Workers keep none. Not set aside from queries. | Stable |
| `iceberg.position_delete_cache.size_limit` | `0` | Most bytes of decoded position deletes and deletion vectors, and of the rows that equality deletes delete; `0` for 1/64 of the server's memory. Not set aside from queries. | Stable |
| `iceberg.metadata_cache.max_entries` | `4096` | Table metadata files kept decoded. | Stable |
| `iceberg.metadata_cache.max_idle_secs` | `3600` | Seconds a decoded metadata file is kept after its last use. | Stable |
| `iceberg.metadata_cache.size_limit` | `0` | Most bytes of decoded table metadata files, least recently used evicted first; `0` for 1/64 of the server's memory. A table that commits every second writes a metadata file holding all its snapshots each time. Not set aside from queries. | Stable |
| `iceberg.snapshot_cache.max_entries` | `256` | Snapshots whose manifest lists are kept decoded. | Stable |
| `iceberg.snapshot_cache.max_idle_secs` | `3600` | Seconds a decoded snapshot is kept after its last use. | Stable |
| `iceberg.storage_credentials.max_views_per_session` | `64` | Most views per session that read Iceberg tables with their own storage credentials (`CREATE TEMPORARY VIEW ... USING iceberg OPTIONS ('s3.access-key-id' ...)`). | Stable |
| `iceberg.storage_credentials.allowed_endpoint_hosts` | `""` | Comma-separated `s3.endpoint` hosts such views may reach over plain HTTP or at non-public addresses. Other endpoints must be HTTPS at a public address, checked at view creation and on every connection. | Stable |
| `iceberg.manifest_prefetch` | `false` | Whether all data manifests are warmed in the background after a scan or local commit. By default scans fetch only manifests whose partition summaries may match. | Experimental |
| `iceberg.stream_files` | `true` | Whether a scan whose snapshot's files are not cached reads them as its plan lists them, so data files are read while later manifests are still fetched. It applies to the only scan of a read-only query on a single node; other scans list their files before the query starts, as every scan does when this is `false`. | Experimental |

## Maintenance

These keys run [background table maintenance](maintenance.md) on a coordinator. How each table is
maintained is set by its own `lakeserve.maintenance.*` properties.

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `maintenance.enabled` | `false` | Whether the coordinator maintains the Iceberg tables that set `lakeserve.maintenance.enabled` to `true`: compaction of small files, delete clean-up, snapshot expiry and statistics. `lakeserve start` sets it. Workers never maintain tables. | Experimental |
| `maintenance.catalogs` | `[]` | Catalogs whose maintained tables are maintained; each must be in `catalog.list`. Empty means every `iceberg_local` catalog. | Experimental |
| `maintenance.concurrency` | `2` | Maintenance actions running at once over all tables; must be positive. A table runs one at a time. | Experimental |
| `maintenance.startup_delay_secs` | `60` | Seconds a started server waits before it first looks at the maintained tables, so that maintenance does not compete with the first queries. A table whose small files slow or refuse inserts is looked at sooner. `0` looks at every table at once. | Experimental |
| `maintenance.shutdown_grace_secs` | `5` | Seconds a stopping server waits for running actions, counted from the signal, before cancelling them. | Experimental |

## Telemetry

These keys export traces and logs to an OpenTelemetry collector (see [monitoring](monitoring.md)).

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `telemetry.export_traces` | `false` | Whether traces are exported. Needs `exporter.otlp.endpoint`. | Experimental |
| `telemetry.export_logs` | `false` | Whether logs are exported. Needs `exporter.otlp.endpoint`. | Experimental |
| `telemetry.exporter.otlp.endpoint` | `""` | OTLP endpoint, an `http://` or `https://` URL; empty exports nothing. With an HTTP protocol it is the collector's base URL (traces to `/v1/traces`, logs to `/v1/logs`) and must be `http://`. | Experimental |
| `telemetry.exporter.otlp.protocol` | `grpc` | `grpc`, `http-binary` (OTLP/HTTP with protobuf) or `http-json` (OTLP/HTTP with JSON). | Experimental |
| `telemetry.exporter.otlp.timeout_secs` | `10` | Seconds an export may take; must be positive. | Experimental |
| `telemetry.traces_export_interval_secs` | `5` | Seconds between trace exports. | Experimental |
| `telemetry.logs_export_interval_secs` | `1` | Seconds between log exports. | Experimental |
| `telemetry.logs_export_max_queue_size` | `65536` | Log records queued between exports; more are dropped. Must be positive. | Experimental |
| `telemetry.logs_export_batch_size` | `512` | Log records per export request; must be positive. | Experimental |

## Session

The `session` section presets any [session setting](sql-settings.md) by its `SET` key, overriding
the keys above that map to session settings. An unknown key fails startup.

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `session` | `{}` | Initial session settings, by their dotted keys. | Stable |

## Memory

The node's memory is the lowest of physical memory, the cgroup limit and `memory.limit`. The
server's memory, which caches take shares of, is `memory.fraction` of that. See
[capacity](capacity.md#memory).

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `memory.fraction` | `0.8` | Share of the node's memory the server uses for queries and decoded metadata, above 0 and at most 1. The OS page cache holds cached blocks in the rest. | Stable |
| `memory.limit` | unset | The node's memory in bytes, when below its physical memory or cgroup limit. Set it when processes share a host. | Stable |
| `memory.query_fraction` | `0.3` | Share of the query pool one query may always hold, above 0 and at most 1. A query may hold more while fewer run. | Stable |
| `memory.reuse_fraction` | `0.0625` | Share of the server's memory that results kept for later queries may hold while queries leave it, from 0 to 1; `0` keeps none. | Stable |
| `memory.huge_pages` | `auto` | Transparent huge pages: `auto`, `always`, `advised` (large allocations only, Linux 6.18 and later) or `never`. `auto` is `advised` on nodes under 48 GiB; on larger nodes it uses them everywhere until their slack passes `huge_page_slack_fraction`, then `advised`. Unset, `MIMALLOC_ALLOW_THP=0` means `never` and any other value `always`. | Stable |

## Block cache

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `block_cache.disk.path` | `auto` (`lakeserve start`: `cache` in its data directory) | Local directory for cached blocks, used by this process alone. `""` disables the block cache (only tiny reads are cached). With `paths` set, `""` and `auto` put the cache in `paths` alone. `auto` is described below. | Stable |
| `block_cache.disk.paths` | `[]` | More cache directories, each on its own disk, after `path`. With `path` unset, `""` or `auto`, only these are used, and queries spill beside the first unless `runtime.temporary_files.paths` is set. Duplicates count once. Blocks are spread in proportion to disk size. | Experimental |
| `block_cache.disk.size` | unset (`lakeserve start`: 10 GiB) | Most disk bytes the blocks take across all directories, including blocks being written; at least 1 GiB. Unset, up to 80% of each disk less its other files. | Stable |
| `block_cache.disk.large_scan_bytes` | `0` | A Parquet scan reading more bytes than this on a node reads through the cache without filling it; `0` for `size`, or the cache's disk space when `size` is unset. | Stable |
| `block_cache.disk.open_files` | the cache's disk space / 64 KiB, at most 65,536 and a quarter of the open-file limit | Block files kept open for reads, least recently read closed first. Keep it below the process's open-file limit. | Stable |
| `block_cache.disk.write_through` | `true` | Whether objects the server uploads, such as data files, are cached as reads would cache them, up to `size`/8 across uploads. A coordinator with workers also has the workers that will scan a committed file cache it. | Stable |

### How the block cache directory is chosen

With `path = "auto"` and no `paths`, the cache is `block-cache` in each spill directory that is on a
disk of its own. With none, or under 10 GiB available in all, reads are not cached and the server
logs a warning. Whatever the path, the cache takes at most 80% of each disk less its other files (at
least 1 GiB, and at most `size` if set). See [Block cache and spill files](block-cache.md).

## Admission

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `admission.max_running` | `0` | Queries that run at once; `0` for twice the cores that run queries. On a coordinator with workers, those are the workers' cores, tracked as workers join and leave. | Stable |
| `admission.max_queued` | `0` | Queries that may wait for a place; more are refused at once with a retryable error. `0` for 1000. | Stable |
| `admission.min_wait_ms` | `1000` | Least time in milliseconds a query may wait for a place, however short queries are. | Stable |
| `admission.max_wait_ms` | `300000` | Most time in milliseconds a query may wait for a place, however long queries are. | Stable |
| `admission.background_scan_bytes` | `1073741824` (1 GiB) | Queries whose scans read more bytes than this run in the background, at a lower OS priority. | Stable |
| `admission.queue_timeout_ms` | unset | A fixed wait in milliseconds, in arrival order without shedding, instead of a wait based on how long queries hold their places. | Experimental |
| `admission.background_max_running` | `0` | Background queries that run at once; `0` adds no limit beyond `max_running` and the memory each needs (see [capacity](capacity.md#background-queries)). | Experimental |
| `admission.inflight.mode` | `auto` | [Live aggregate sharing](capacity.md#live-aggregate-sharing) on a coordinator without workers. `auto` shares identical aggregates for reads eligible for result reuse. Also accepts `off`, `observe`, `exact` or `compatible`. | Experimental |
| `admission.inflight.max_size` | `8388608` | Maximum bytes reserved for an aggregate across all output partitions. The server may enforce a lower cap. Values below 4096 disable sharing. | Experimental |
| `admission.memory` | `on` | Whether queries start once the memory has room for what their plans need beside what running queries were granted (`on`), or without waiting for memory (`off`), background queries too. See [capacity](capacity.md#waiting-for-memory). | Experimental |
| `admission.cpu_slots.mode` | `enforce` | How running queries share the cores: `enforce` (work beyond a query's share waits), `observe` (shares computed, nothing waits) or `off`. | Experimental |

## Mesh

The mesh carries data between the nodes of a cluster (see [deploying](deploying.md)).

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `mesh.compression` | `none` | Compression of Arrow batches sent by this node, including [buffered writes](ingest.md#where-a-cluster-buffers) sent by a coordinator. Choose `none`, `lz4` or `zstd`. | Experimental |

## PostgreSQL

Settings of the [PostgreSQL endpoint](postgres.md), whose address and TLS files are flags.

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `pg.password_auth` | `scram` | How PostgreSQL clients present the password, when the server has one: `scram` (SCRAM-SHA-256, checked against `<password file>.scram`) or `password`, in clear and checked against the password file, for clients without SCRAM. The password in clear is taken only over TLS or from a loopback address. | Experimental |
| `pg.max_connections` | `256` | The most PostgreSQL connections open at once; more are refused with `53300`. Each also holds a session, counted against `spark.max_sessions`. | Experimental |
| `pg.require_tls` | `false` | Refuse PostgreSQL clients that do not connect over TLS, with `28000`. Needs `--pg-tls-cert` and `--pg-tls-key`; the server does not start without them. | Experimental |

## Banner

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `banner.contrast_link` | `true` | Whether a server started on a terminal prints a line about Lakeserve on Contrast, and the web UI links to it. | Stable |
