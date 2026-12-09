# Iceberg

Lakeserve reads and writes Apache Iceberg tables in a catalog (`iceberg_rest`, `iceberg_local`,
`glue`) or at a path:

```python
spark.read.format("iceberg").load("s3://bucket/table")
```

Set table properties with `TBLPROPERTIES` or the writer's `tableProperty(...)`. Set options with
`option(...)` or SQL `OPTIONS`. See [SQL statements](sql-reference.md) and
[Status](README.md#status).

> **Unknown option keys are ignored** without a warning, as in Iceberg's Spark source.
> Unimplemented options that would change a result, such as incremental reads, fail the statement.
> See [Rejected options](#rejected-options) and [Options without effect](#options-without-effect).
> Table properties are never rejected. An unimplemented standard property is stored and has no
> effect.

## Supported features

| Feature | Status | Notes |
|---|---|---|
| Format version 2, read and write | Stable | `CREATE TABLE` makes version 2 tables unless `format-version` is set. |
| Format version 1, read and write | Experimental | Appends and overwrites work. `DELETE`, `UPDATE` and `MERGE` must use copy-on-write. Merge-on-read fails at commit. |
| Format version 3, read and write | Experimental | Deletion vectors, row lineage, column defaults and the version 3 types. Set `'format-version' = '3'` in `CREATE TABLE` or `ALTER TABLE ... SET TBLPROPERTIES`. A version 3 type or default in an older table (from `CREATE TABLE`, a write or `ALTER TABLE`) fails with `Invalid schema for v2:` and the columns at fault. A version can be raised, never lowered. |
| Position delete files | Stable | Read in every version. Written by merge-on-read `DELETE`, `UPDATE` and `MERGE` on version 2 tables, one file per data file unless `write.delete.granularity` is `partition`. A commit that adds them to a version 3 table is rejected. |
| Equality delete files | Stable | Read and applied. Never written. |
| Deletion vectors | Stable | Read. Written by merge-on-read commands on version 3 tables, merged with the data file's existing vector. |
| Row lineage | Stable | Version 3: row IDs and last-updated sequence numbers are assigned on write and kept through `UPDATE` and `MERGE`. |
| Partition transforms | Stable | `identity`, `bucket[N]`, `truncate[W]`, `year`, `month`, `day`, `hour` and `void`. Multi-argument transforms are read but cannot be added to a spec. |
| Partition evolution | Stable | `ALTER TABLE ... ADD`, `DROP` and `REPLACE PARTITION FIELD`. A dynamic or predicate overwrite fails if live files use partition specs that cannot be compared. |
| Schema evolution | Stable | Add (also nested, `FIRST`, `AFTER`), drop, rename, reorder and comment columns, and drop `NOT NULL`. Promotions: `int` to `long`, `float` to `double`, decimal to higher precision with the same scale, and on version 3 `unknown` to any type. `date` to `timestamp` is refused. A required column cannot be added to an existing table. `mergeSchema` and `MERGE ... WITH SCHEMA EVOLUTION` evolve the schema on write. |
| Column defaults | Experimental | `initial-default` and `write-default` set by other engines apply on read and write. `DEFAULT` in `CREATE TABLE`, `ADD COLUMN` or `ALTER COLUMN` is rejected. |
| `timestamp_ns`, `timestamptz_ns` | Stable | Read and written as nanosecond timestamps. |
| `variant` | Experimental | Read and written. Shredded with the `shred-variants` option. |
| `unknown` | Experimental | Read as a column of nulls. |
| `geometry`, `geography` | Experimental | Read as binary, without the geometry or geography type. |
| Time travel | Stable | By snapshot ID, branch or tag, in SQL (`VERSION AS OF`) or with read options. See [Time travel](#time-travel). |
| Time travel by timestamp | Experimental | SQL `TIMESTAMP AS OF`, the `timestampAsOf` read option and Iceberg's `as-of-timestamp` read option. |
| Branches and tags | Stable | `ALTER TABLE ... CREATE`, `REPLACE` and `DROP BRANCH` or `TAG`, with Iceberg's retention clauses. Reads of a branch or tag. The `fast_forward` procedure. |
| Snapshot expiry | Experimental | The `expire_snapshots` procedure, run when called. See [Maintenance and file deletion](#maintenance-and-file-deletion). |
| Writes to a branch | Not implemented | The `branch` write option is rejected, and so is writing to `table.branch_<name>`. |
| Write-audit-publish | Not implemented | The `wap-id` write option is rejected. A table with `write.wap.enabled=true` rejects every write. `publish_changes` and `cherrypick_snapshot` are not implemented. |
| Name mapping | Stable | `schema.name-mapping.default` resolves columns of data files without field IDs. Schema changes update the mapping. |
| Sort order and distribution | Stable | `ALTER TABLE ... WRITE ORDERED BY`, `LOCALLY ORDERED BY`, `DISTRIBUTED BY PARTITION` and `UNORDERED`. Writes follow `write.distribution-mode` as Iceberg's Spark integration does. |
| Copy-on-write and merge-on-read | Stable | Per command, with `write.delete.mode`, `write.update.mode` and `write.merge.mode`. Copy-on-write unless set. |
| Isolation levels | Stable | `serializable` (default) or `snapshot`, per command with `write.delete.isolation-level`, `write.update.isolation-level` and `write.merge.isolation-level`. Appends never conflict. `INSERT OVERWRITE` and dynamic overwrites are checked only when the `isolation-level` write option is set. |
| Table statistics (Puffin) | Experimental | `compute_table_stats` and `ANALYZE TABLE ... FOR COLUMNS` write theta sketches (`apache-datasketches-theta-v1`) with `ndv`, which planning reads. Also two [Lakeserve blob types](#lakeserve-extensions). No partition statistics. |
| Metadata tables | Stable | `files`, `history`, `manifests`, `metadata_log_entries`, `refs`, `snapshots`, and `statistics` (Lakeserve's own), read as `<table>.<name>`. Time travel on a metadata table is rejected. |
| Other metadata tables | Not implemented | `entries`, `data_files`, `delete_files`, `partitions`, `position_deletes`, `all_data_files`, `all_delete_files`, `all_entries`, `all_files` and `all_manifests` are rejected. |
| ORC and Avro data files | Not implemented | Lakeserve writes Parquet only, whatever `write.format.default` says. Reading ORC or Avro data files fails. |
| Table encryption | Not implemented | Encryption keys and `key_metadata` are ignored. An encrypted table cannot be read. |
| Views | Experimental | In `iceberg_rest` catalogs whose server offers the view endpoints, with the `spark` dialect. See [SQL statements](sql-reference.md). |
| Paged listings from an `iceberg_rest` catalog | Stable | `SHOW DATABASES`, `SHOW TABLES`, `SHOW VIEWS` and `DROP DATABASE ... CASCADE` read every page. A repeated page token fails the statement. |
| Vended credentials from an `iceberg_rest` catalog | Experimental | Off unless the catalog sets `vended_credentials = true`, as in Trino and Spark. Then reads of a table's data use the S3, Google Cloud Storage or Azure credentials the catalog vends for its location, as a read with [storage credentials](#storage-credentials) does, bypassing the shared caches and running on a cluster's coordinator only. They are replaced 5 minutes before they expire, or 10 minutes after the catalog sent them if it gives no expiry. Credentials that cannot be used, such as an `s3.endpoint` that `iceberg.storage_credentials.allowed_endpoint_hosts` does not allow, are logged and the read uses the server's own. Writes, metadata tables and procedures use the server's own, with a warning. |
| Remote signing from an `iceberg_rest` catalog | Not implemented | Logged as a warning. Requests are signed with the server's own credentials. |
| Server-side scan planning | Not implemented | A table whose catalog requires it is rejected when read. |

### Time travel

```sql
SELECT * FROM events VERSION AS OF 123456789;
SELECT * FROM events TIMESTAMP AS OF '2019-01-29 00:37:58';
```

- `VERSION AS OF` (or `FOR SYSTEM_VERSION AS OF`) takes a snapshot ID or a string. A numeric string
  is a snapshot ID. Any other string names a branch or tag.
- `TIMESTAMP AS OF` (or `FOR SYSTEM_TIME AS OF`) takes a constant expression in the session time
  zone. It reads the last snapshot log entry, in log order, at or before that time, or without a
  log, the latest snapshot committed by then.
- A new snapshot becomes current at its commit time (`committed_at` in `snapshots`). A rollback
  makes a snapshot current at the time of the rollback.
- Reads of a tag, snapshot ID or timestamp use that snapshot's schema. Reads of a branch use the
  table's current schema.
- Among read options, `snapshot-id` wins over a branch or tag, which wins over `timestampAsOf`.
  Giving several is not an error.
- `as-of-timestamp` with any of the others fails with `Cannot set both snapshot-id and
  as-of-timestamp to select which table snapshot to scan` (naming the other option).
- A time before the first snapshot log entry fails with `Cannot find a snapshot older than` and
  the time, such as `2017-11-16T22:31:08.123+00:00`.

### Storage credentials

Pass storage credentials for one read as read options, with Iceberg's FileIO names:

| Store | Options |
|---|---|
| S3 | `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, `s3.region` (or `client.region`), `s3.endpoint`, `s3.path-style-access` |
| Google Cloud Storage | `gcs.oauth2.token` |
| Azure | `adls.token` or `adls.sas-token.<account host>` |

The read then uses only these credentials and bypasses the server's shared caches. Give options
for one store only. Reads of the tables of an `iceberg_rest` catalog with `vended_credentials =
true` use the credentials the catalog vends in the same way, unless the read gives its own. Any other option under `s3.`, `gcs.`, `adls.`, `azure.` or `client.` is an
error. Writes with storage options are rejected.

## Table properties

Unless a row says otherwise, Lakeserve reads these standard Iceberg properties when it plans or
commits a write, and an invalid value is an error.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `format-version` | `2` | `1`, `2` or `3` for a new table. Setting it on an existing table upgrades it. Lowering it is an error. Version 3 types and defaults need `3`. | Stable |
| `write.delete.mode` | `copy-on-write` | How `DELETE` changes rows. `copy-on-write` rewrites data files. `merge-on-read` writes delete files or deletion vectors. Also used by `TRUNCATE TABLE`. | Stable |
| `write.update.mode` | `copy-on-write` | The same for `UPDATE`. | Stable |
| `write.merge.mode` | `copy-on-write` | The same for `MERGE`. | Stable |
| `write.delete.isolation-level` | `serializable` | `serializable` or `snapshot`: which concurrent commits make a `DELETE` fail at commit. | Experimental |
| `write.update.isolation-level` | `serializable` | The same for `UPDATE`. | Experimental |
| `write.merge.isolation-level` | `serializable` | The same for `MERGE`. | Experimental |
| `write.target-file-size-bytes` | `512 MiB` (536870912) | Size at which a writer closes a data file and starts another. | Stable |
| `write.delete.target-file-size-bytes` | `64 MiB` (67108864) | Size at which a position delete file is closed. | Experimental |
| `write.delete.granularity` | `file` | Version 2 position deletes: `file` writes one file per data file, `partition` one per partition. Version 3 always uses one deletion vector per data file. | Stable |
| `write.distribution-mode` | see below | How insert rows are spread over writers: `none`, `hash` (by partition) or `range` (by sort order). Unset: `range` if sorted, `hash` if partitioned, else `none`. | Stable |
| `write.delete.distribution-mode` | `hash` | The same for `DELETE`. | Stable |
| `write.update.distribution-mode` | `hash` | The same for `UPDATE`. | Stable |
| `write.merge.distribution-mode` | see below | The same for `MERGE`. Unset: `hash` if partitioned. Copy-on-write on an unpartitioned table uses the insert rule. | Stable |
| `write.spark.fanout.enabled` | `true` | Keeps a file open per partition, so rows need not be clustered by partition. The `fanout-enabled` write option overrides it. | Stable |
| `write.parquet.compression-codec` | `zstd` | `zstd`, `snappy`, `gzip`, `lz4` or `uncompressed` (`none`). `CREATE TABLE` sets `zstd` on new tables. | Stable |
| `write.parquet.compression-level` | `3` for zstd | Level of `zstd` or `gzip`. | Stable |
| `write.parquet.row-group-size-bytes` | `128 MiB` (134217728) | Most bytes in a row group of a data file. | Stable |
| `write.parquet.page-size-bytes` | `1 MiB` (1048576) | Size limit of a data page. | Experimental |
| `write.parquet.page-row-limit` | `20000` | Most rows in a data page. | Experimental |
| `write.parquet.dict-size-bytes` | `2 MiB` (2097152) | Size limit of a column chunk's dictionary page. Beyond it, the column falls back to plain values. | Stable |
| `write.parquet.bloom-filter-enabled.column.<name>` | unset | `true` writes a Bloom filter for the column (dotted path for a nested field). `false` excludes it from the default filters. See [Bloom filters](#bloom-filters). | Stable |
| `write.parquet.bloom-filter-fpp.column.<name>` | `0.01` | False positive probability of the column's filter, above 0 and below 1. | Stable |
| `write.parquet.bloom-filter-max-bytes` | `1 MiB` (1048576) | Most bytes of one column's filter in one row group. | Stable |
| `write.parquet.shred-variants` | `false` | Writes `variant` columns shredded, with a schema inferred from the first rows. The `shred-variants` write option overrides it. | Experimental |
| `write.parquet.variant-inference-buffer-size` | `100` | Rows buffered to infer the shredding schema. The `variant-inference-buffer-size` write option overrides it. | Experimental |
| `write.metadata.metrics.default` | `truncate(16)` | Column metrics kept in manifests: `none`, `counts`, `full` or `truncate(N)`. An invalid value is logged and the default used. | Stable |
| `write.metadata.metrics.column.<name>` | unset | Metrics mode of one column. | Stable |
| `write.metadata.metrics.max-inferred-column-defaults` | `100` | If `write.metadata.metrics.default` is unset and the table has more fields, only this many get `truncate(16)` and the rest `none`. Sort order columns always keep bounds. | Stable |
| `write.data.path` | `<table location>/data` | Where data files are written. | Stable |
| `write.folder-storage.path` | unset | Older name of `write.data.path`, used when that is unset. | Stable |
| `write.metadata.compression-codec` | `none` | `none` or `gzip` (written as `.gz.metadata.json`) for new metadata files. | Stable |
| `write.metadata.previous-versions-max` | `100` | Earlier metadata files kept in the metadata log. | Stable |
| `write.metadata.delete-after-commit.enabled` | `false` | `true` deletes the metadata files a commit drops from the metadata log. | Stable |
| `commit.retry.num-retries` | `4` | Retries after a commit conflict. | Stable |
| `commit.retry.min-wait-ms` | `100` | First wait before a retry, doubled each retry, with jitter. | Stable |
| `commit.retry.max-wait-ms` | `60000` | Longest wait between retries. | Stable |
| `commit.retry.total-timeout-ms` | `1800000` | Time after which a write stops retrying. | Stable |
| `commit.manifest-merge.enabled` | `true` | Whether a commit merges small manifests. | Stable |
| `commit.manifest.target-size-bytes` | `8 MiB` (8388608) | Target size of merged manifests. | Stable |
| `commit.manifest.min-count-to-merge` | `100` | Manifests a partition spec needs before they are merged. | Stable |
| `schema.name-mapping.default` | unset | JSON name mapping for data files without field IDs. | Stable |
| `history.expire.max-snapshot-age-ms` | `432000000` (5 days) | Age past which `expire_snapshots` expires a snapshot, when `older_than` is not given. A branch's own snapshot age limit replaces it. | Experimental |
| `history.expire.min-snapshots-to-keep` | `1` | Newest snapshots of each branch that `expire_snapshots` keeps whatever their age, when `retain_last` is not given. A branch's own count replaces it. | Experimental |
| `history.expire.max-ref-age-ms` | unlimited | Age of a branch's or tag's snapshot past which `expire_snapshots` drops the branch or tag. A limit the branch or tag sets itself (`RETAIN`) replaces it. `main` is never dropped. | Experimental |
| `gc.enabled` | `true` | `false` makes `expire_snapshots` and `DROP TABLE ... PURGE` fail. Set it on a table that shares files with another table. In an `iceberg_local` catalog, `DROP TABLE` without `PURGE` deletes the directory anyway. | Experimental |
| `write.wap.enabled` | `false` | `true` makes every write fail with an error naming the property. | Not implemented |

`commit.retry.*` applies to writes and to `ALTER TABLE` on tables in a catalog. The snapshot
procedures (`rollback_to_snapshot` and the others) and `ALTER TABLE` on a path table retry a
conflict five times without waiting, whatever these properties say.

These keys are reserved and not stored as properties: `uuid`, `snapshot-count`,
`current-snapshot-id`, `current-snapshot-summary`, `current-snapshot-timestamp-ms`,
`current-schema`, `default-partition-spec`, `default-sort-order`, `metadata-location`,
`metadata_location` and `previous_metadata_location` (in any case), and keys starting with
`metadata.` or `__lakeserve.`. `format-version` sets the table's version instead.

`OPTIONS` given to `CREATE TABLE` are stored as `option.<key>` properties. None is read back
from them.

### Standard properties without effect

Lakeserve stores and ignores these. Other engines apply them as Iceberg defines.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `write.format.default` | `parquet` | Data file format. Lakeserve always writes Parquet. The value only labels the table in `DESCRIBE`. | Not implemented |
| `write.delete.format.default` | `parquet` | Delete file format. | Not implemented |
| `write.parquet.bloom-filter-ndv.column.<name>` | unset | Expected distinct values of a column's Bloom filter. Lakeserve sizes filters from `write.parquet.bloom-filter-max-bytes`. | Not implemented |
| `write.parquet.stats-enabled.column.<name>` | unset | Whether a column's Parquet statistics are written. Lakeserve writes them for every column. Renamed with its column. | Not implemented |
| `write.parquet.row-group-check-min-record-count`, `write.parquet.row-group-check-max-record-count` | Iceberg's | Row group size checks. | Not implemented |
| `write.delete.parquet.*` | Iceberg's | Parquet settings of delete files (row group, page and dictionary size, codec, level, row group checks). | Not implemented |
| `write.avro.*`, `write.delete.avro.*` | Iceberg's | Avro data and delete files. | Not implemented |
| `write.orc.*`, `write.delete.orc.*` | Iceberg's | ORC data and delete files. | Not implemented |
| `write.manifest.compression-codec`, `write.manifest.compression-level`, `write.manifest-lists.enabled` | Iceberg's | Manifest file compression. | Not implemented |
| `write.metadata.path` | `<table location>/metadata` | Where metadata files are written. | Not implemented |
| `write.object-storage.enabled`, `write.object-storage.partitioned-paths`, `write.object-storage.path` | Iceberg's | Hashed object-storage file layout. | Not implemented |
| `write.location-provider.impl` | unset | Custom location provider. | Not implemented |
| `write.summary.partition-limit` | `0` | Partition summaries in snapshot summaries. | Not implemented |
| `write.upsert.enabled` | `false` | Upsert writes. | Not implemented |
| `write.spark.accept-any-schema`, `write.spark.auto-schema-evolution.enabled`, `write.spark.advisory-partition-size-bytes` | Iceberg's | Spark write behaviour. Use the `mergeSchema` write option for schema evolution. | Not implemented |
| `commit.status-check.num-retries`, `commit.status-check.min-wait-ms`, `commit.status-check.max-wait-ms`, `commit.status-check.total-timeout-ms` | Iceberg's | Checks of an unknown commit outcome. | Not implemented |
| `read.split.target-size`, `read.split.metadata-target-size`, `read.split.planning-lookback`, `read.split.open-file-cost`, `read.split.adaptive-size.enabled` | Iceberg's | Scan split planning. Lakeserve plans splits its own way. | Not implemented |
| `read.parquet.vectorization.enabled`, `read.parquet.vectorization.batch-size`, `read.orc.vectorization.enabled`, `read.orc.vectorization.batch-size` | Iceberg's | Vectorized reads. | Not implemented |
| `read.data-planning-mode`, `read.delete-planning-mode` | Iceberg's | Local or distributed planning. | Not implemented |
| `identifier-fields.rely` | `false` | Identifier fields as an optimizer hint. | Not implemented |
| `compatibility.snapshot-id-inheritance.enabled` | `false` | Snapshot ID inheritance. | Not implemented |
| `engine.hive.enabled`, `engine.hive.lock-enabled` | Iceberg's | Hive integration. | Not implemented |
| `encryption.key-id`, `encryption.data-key-length` | unset | Table encryption. | Not implemented |

### Lakeserve extensions

These properties are Lakeserve's own. Other engines ignore them, and the files that the
`write.parquet.` ones shape are ordinary Parquet.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `write.parquet.bloom-filter-enabled.default` | `true` | Writes Bloom filters for up to 32 top-level `int`, `long`, `string`, `uuid`, `fixed` and `binary` columns, except the leading sort column and identity partition sources. `false` writes filters only for columns named by `write.parquet.bloom-filter-enabled.column.<name>`. | Experimental |
| `write.parquet.bloom-filter-workload-aware` | `false` | `true` picks the default filter columns from recent point lookups on the table, instead of schema order. What the server learns is lost on restart. | Experimental |
| `write.parquet.adaptive-compression.enabled` | `true` | Writes uncompressed the columns that the table's codec barely shrinks. | Experimental |
| `lakeserve.maintenance.enabled` | unset | `true` has a coordinator with `maintenance.enabled` maintain the table in the background. `lakeserve.maintenance.<name>` properties tune how; see [background table maintenance](maintenance.md#table-properties). | Experimental |
| `write.parquet.delta-encoding.enabled` | `true` | Lets data files use Parquet's DELTA encodings. `false` writes plain values for columns without a dictionary, for Iceberg readers before 1.10, which cannot vectorize DELTA. | Experimental |

`compute_table_stats` also writes two Lakeserve Puffin blob types, both Experimental:

- `lakeserve-frequent-items-v1`: the most frequent values of each column. Planning reads them
  when it resolves the table, to estimate equality filters and the rows of joins whose keys a
  few values dominate.
- `lakeserve-column-group-theta-v1`: distinct counts of the column groups named by the
  procedure's `column_groups` argument.

They are listed only in the Puffin file's footer, not in the table's metadata, so other readers
are unaffected.

### Bloom filters

A Bloom filter lets a scan skip row groups that cannot hold a value looked up by equality: `=`,
`IN`, and join keys passed from a join's selective side. Unlike min/max statistics, it helps on
columns that are not sorted or clustered. Lakeserve writes filters by default. Iceberg Java and
Spark write none unless the table names columns.

- Each filter covers one column chunk and shrinks to its row group's distinct values: about 1.2
  bytes per value, up to `write.parquet.bloom-filter-max-bytes`.
- A default filter is skipped for a row group where the column repeats each value 100 times or
  more on average.

Cost and benefit of the defaults on 100 GB across eight tables, 16 cores:

| | Default filters | No filters |
|---|---|---|
| Size of the 8 tables | 26.4 GB | 22.7 GB |
| Write CPU of the 8 tables | 829 s | 652 s |
| Warm point lookups on high-cardinality columns (free-text comments, part and order keys, a join filtered by part name) | 23 to 86 ms | 100 to 1,375 ms |
| 22 analytical queries over the tables, warm | 18.2 s | 18.4 s |

To turn them off, set `'write.parquet.bloom-filter-enabled.default' = 'false'`. To choose
columns, set `write.parquet.bloom-filter-enabled.column.<name>` to `true` or `false`. Changes
apply to files written later. Existing files keep their filters.

## Read and write options

Option names are case-insensitive.

### Read options

| Option | Default | Meaning | Status |
|---|---|---|---|
| `snapshot-id` (`snapshotId`, `snapshot_id`, `versionAsOf`, `version_as_of`) | unset | Reads the snapshot with this ID. | Stable |
| `branch` (`tag`, `ref`, `use_ref`, `iceberg.ref`) | unset | Reads the snapshot that this branch or tag names. `main` is the current snapshot. | Stable |
| `timestampAsOf` (`timestamp_as_of`) | unset | Reads the snapshot current at this time: RFC 3339 (`2024-01-02T03:04:05Z`), or `yyyy-MM-dd HH:mm:ss[.SSS]` with a space or `T`, as UTC. Not epoch milliseconds. | Experimental |
| `as-of-timestamp` | unset | The same, in epoch milliseconds, as in Iceberg. Not allowed with `snapshot-id`, a branch or tag, or `timestampAsOf`. | Experimental |
| `metadata_as_data_read` (`metadataAsDataRead`; table property `option.metadata_as_data_read`) | `false` | No effect. Scans list their snapshot's files in the plan, and read them as they are listed when they are not cached (see `iceberg.stream_files`). Accepted so that reads and tables that set it keep working. | Not implemented |
| storage options (`s3.*`, `gcs.*`, `adls.*`) | unset | Credentials of the read. See [Storage credentials](#storage-credentials). | Experimental |

### Write options

| Option | Default | Meaning | Status |
|---|---|---|---|
| `mergeSchema` (`merge-schema`, `merge_schema`) | `false` | `true` adds the input's new columns to the table and widens types as Iceberg allows. | Stable |
| `overwriteSchema` (`overwrite_schema`) | `false` | `true` lets an overwrite replace the table's schema with the input's. | Stable |
| `overwrite-mode` | `static` | `dynamic` makes a full overwrite replace only the partitions the input has rows for. | Stable |
| `isolation-level` | unset | `serializable` or `snapshot`. Checks an overwrite against commits since `validate-from-snapshot-id`, or since the table's start. Unset, overwrites are not checked. | Experimental |
| `validate-from-snapshot-id` | unset | Snapshot from which `isolation-level` checks commits. | Experimental |
| `target-file-size-bytes` | `write.target-file-size-bytes` | Overrides the table's target data file size. | Stable |
| `distribution-mode` | `write.distribution-mode` | Overrides the table's distribution mode: `none`, `hash` or `range`. | Stable |
| `fanout-enabled` | `write.spark.fanout.enabled` | Overrides whether writers keep a file open for every partition. | Stable |
| `compression-codec` | `write.parquet.compression-codec` | Overrides the table's codec for this write. | Stable |
| `compression-level` | `write.parquet.compression-level` | Overrides the table's compression level for this write. | Stable |
| `shred-variants` (`shredVariants`, `shred_variants`) | `write.parquet.shred-variants` | Overrides whether `variant` columns are written shredded. | Experimental |
| `variant-inference-buffer-size` (`variantInferenceBufferSize`, `variant_inference_buffer_size`) | `write.parquet.variant-inference-buffer-size` | Overrides the rows buffered to infer the shredding schema. | Experimental |
| `branch`, `wap-id` | unset | Rejected. See [Rejected options](#rejected-options). | Not implemented |

### Rejected options

Ignoring these would change a result, so a read or write that sets one fails at planning with an
`invalid option` error naming it. A table property with the same name is stored and ignored.

| Option | Scope | Iceberg meaning | Status |
|---|---|---|---|
| `start-snapshot-id`, `end-snapshot-id` | read | Incremental reads of the rows appended after one snapshot, up to another. | Not implemented |
| `start-timestamp`, `end-timestamp` | read | Changelog reads between two times. | Not implemented |
| `scan-task-set-id` | read | Reads a scan task set that a Spark procedure planned. | Not implemented |
| `branch` | write | Writes to a branch. | Not implemented |
| `wap-id` | write | Stages the write for write-audit-publish. | Not implemented |
| `snapshot-property.<key>` | write | Custom snapshot summary properties. | Not implemented |
| `rewritten-file-scan-task-set-id` | write | Files that a rewrite replaces. | Not implemented |
| `output-spec-id` | write | Partition spec of the written files. | Not implemented |

### Options without effect

Lakeserve accepts and ignores these.

| Option | Scope | Iceberg meaning | Status |
|---|---|---|---|
| `split-size`, `lookback`, `file-open-cost` | read | Split planning. | Not implemented |
| `vectorization-enabled`, `batch-size` | read | Vectorized reads. | Not implemented |
| `aggregate-push-down-enabled` | read | Aggregate pushdown. | Not implemented |
| `locality` | read | Locality-aware split planning. | Not implemented |
| `streaming-skip-delete-snapshots`, `streaming-skip-overwrite-snapshots`, `stream-from-timestamp`, `streaming-max-files-per-micro-batch`, `streaming-max-rows-per-micro-batch`, `streaming-snapshot-polling-interval-ms`, `async-micro-batch-planning-enabled`, `async-queue-preload-file-limit`, `async-queue-preload-row-limit` | read | Streaming reads. | Not implemented |
| `write-format`, `delete-format` | write | Data and delete file format. Lakeserve writes Parquet. | Not implemented |
| `target-delete-file-size-bytes` | write | Delete file size. Use the `write.delete.target-file-size-bytes` property. | Not implemented |
| `delete-granularity` | write | Delete granularity. Use the `write.delete.granularity` property. | Not implemented |
| `check-nullability`, `check-ordering` | write | Input schema checks. | Not implemented |
| `output-sort-order-id` | write | Sort order recorded for the written files. | Not implemented |
| `use-table-distribution-and-ordering` | write | Whether the table's distribution and ordering apply. | Not implemented |
| `compression-strategy`, `advisory-partition-size` | write | ORC strategy, Spark partition size. | Not implemented |

## Procedures

Call a procedure as `CALL [catalog.]system.<name>(...)`, with positional or named
(`name => value`) arguments:

```sql
CALL spark_catalog.system.rollback_to_snapshot(table => 'events', snapshot_id => 42);
```

`ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS` runs `compute_table_stats`.

| Procedure | Arguments | Meaning | Status |
|---|---|---|---|
| `rollback_to_snapshot` | `table`, `snapshot_id` | Makes an ancestor of the current snapshot current. Returns `previous_snapshot_id`, `current_snapshot_id`. | Stable |
| `rollback_to_timestamp` | `table`, `timestamp` | Makes current the snapshot that was current at the timestamp. Returns the same columns. | Stable |
| `set_current_snapshot` | `table`, `snapshot_id` or `ref` (exactly one) | Makes any snapshot, or the one a branch or tag names, current. Returns the same columns. | Stable |
| `fast_forward` | `table`, `branch`, `to` | Moves `branch` to the head of `to`, which must descend from it. Returns `branch_updated`, `previous_ref`, `updated_ref`. | Stable |
| `ancestors_of` | `table`, `snapshot_id` (optional) | Lists the snapshot (default current) and its ancestors. Returns `snapshot_id`, `timestamp` (milliseconds). | Stable |
| `compute_table_stats` | `table`, `snapshot_id`, `columns`, `column_groups` (all but `table` optional) | Writes and registers a statistics file for the snapshot (default current). It sketches `columns` (default every primitive top-level column) and `column_groups` (`array('a,b', 'c,d')`). Returns `statistics_file`. | Experimental |
| `rewrite_data_files` | `table`, `strategy`, `sort_order`, `options`, `where`, `files` (all but `table` optional) | Replaces data files of the current snapshot with files of the same rows, in one `replace` snapshot. See [`rewrite_data_files`](#rewrite_data_files). Returns `rewritten_data_files_count`, `added_data_files_count`, `rewritten_bytes_count`, `failed_data_files_count` (always 0) and `removed_delete_files_count`. | Experimental |
| `expire_snapshots` | `table`, `older_than`, `retain_last`, `max_concurrent_deletes`, `stream_results`, `snapshot_ids`, `clean_expired_metadata` (all but `table` optional) | Removes snapshots by Iceberg's retention rules, then deletes the files that only they reached. See [Snapshot expiry](#snapshot-expiry). Returns `deleted_data_files_count`, `deleted_position_delete_files_count`, `deleted_equality_delete_files_count`, `deleted_manifest_files_count`, `deleted_manifest_lists_count`, `deleted_statistics_files_count`. | Experimental |
| `remove_orphan_files` | `table`, `older_than`, `location`, `dry_run`, `equal_schemes`, `equal_authorities`, `prefix_mismatch_mode` (all but `table` optional) | Lists or deletes old files that no snapshot names. See [orphan file safety](#remove_orphan_files). | Experimental |

These procedures are Not implemented:

- `rewrite_manifests` and `rewrite_position_delete_files` fail with an
  error pointing to Spark or the catalog's table optimizers.
- `cherrypick_snapshot`, `publish_changes`, `add_files`, `migrate`, `snapshot`, `register_table`,
  `create_changelog_view`, `compute_partition_stats` and `rewrite_table_path` are rejected.

Any other name in the `system` namespace is an unknown procedure.

### `remove_orphan_files`

```sql
CALL local.system.remove_orphan_files(table => 'default.events', dry_run => true);
```

Returns one `orphan_file_location` per file listed or successfully deleted. `older_than` defaults to three days ago;
files modified at or after the cutoff are excluded. `location` restricts the listing to a
directory inside the table or its configured `write.data.path`. The procedure checks **all** snapshots, not just the current
branch. It excludes their manifests, data and delete files, statistics, the current metadata
file and its metadata-log entries. Hadoop-layout tables also retain numbered metadata versions
and the version hint. An unpublished UUID metadata file can be reclaimed like an abandoned data
file. Unreadable manifests fail the call; `gc.enabled=false` disables it.

`equal_schemes` and `equal_authorities` map comma-separated aliases to one name
(e.g. `map('s3a,s3n', 's3')`, the default scheme mapping). For paths with conflicting URI
prefixes, `prefix_mismatch_mode` is `ERROR` by default; `IGNORE` skips them and `DELETE`
includes them as candidates. None of these options authorizes unsafe deletion.

In a local warehouse the default is to **delete**. The sweep holds the same warehouse and
table locks as publication, reads the catalog head under the lock, and holds the locks until
the deletes finish. Local writers have one hour from the start of their uploads to publish,
including retries and time asleep. A writer suspended inside publication holds the lock;
a writer waiting outside it must pass the deadline check after acquiring it. A destructive
local sweep rejects cutoffs less than 25 hours old. Readers and writers must use the
[local catalog's locking protocol](#iceberg_local-catalogs).

On Glue or REST the default is to **list, not delete**. Setting the table property
`lakeserve.maintenance.orphan-delete-without-lock=true` enables destructive sweeps on its
object store. Only enable this if **all** of the following hold:

- The catalog applies or definitively rejects a submitted commit within one hour. An HTTP
  timeout alone does **not** provide this guarantee: a timed-out request may still publish.
- Every writer, including external engines, finishes publishing before its files can age
  into the sweep; none imports or revives an old unreferenced file during the sweep.
  This is the [Iceberg orphan-file retention contract](https://iceberg.apache.org/docs/latest/maintenance/#delete-orphan-files).
- Storage and writer clocks differ by less than a day. Destructive remote sweeps enforce
  a minimum interval of 26 hours: the writer's hour, the catalog's hour, and a day for skew.

Without that guarantee, leave the property unset. `dry_run => true` always lists; an explicit
`dry_run => false` fails if deletion is not enabled. Deletions are restricted to the table
directory, not a separate data directory. Do not share that directory or files with another
table unless garbage collection is disabled (`gc.enabled=false`).

### `rewrite_data_files`

```sql
CALL spark_catalog.system.rewrite_data_files(
  table => 'events',
  options => map('target-file-size-bytes', '268435456', 'min-input-files', '2'),
  where => 'day = 20261201');
```

The call selects and groups data files as Iceberg's Spark procedure does, reads them with the
snapshot's position deletes, deletion vectors and equality deletes applied, and writes their rows
with the table's write properties. It reads Parquet data files only, and the current snapshot of
`main`.

- `strategy` is `binpack` (default) or `sort`. `binpack` writes rows as an insert does, in the
  table's sort order if it has one. `sort` sorts the rows of each writer by the table's sort
  order, or by `sort_order`: columns with an optional direction and null order, such as
  `'day DESC NULLS LAST, id'`. An order the table does not have sorts the rows, and the files
  then name no sort order. `zorder` and sort orders with transforms are Not implemented.
- `where` keeps the files that may hold a matching row, judged by partition values and column
  bounds. A file is rewritten whole. Expressions the planner cannot translate to an Iceberg
  predicate, such as a comparison between two columns, are rejected.
- `files`, an array of data file paths, rewrites exactly those files, whatever their sizes, the
  files of each partition together. A path that is not a data file
  of the current snapshot is skipped, and so is a partition left with one file and no deletes to
  apply. [Background table maintenance](maintenance.md) compacts this way.
- The new files keep the data sequence number of the snapshot the call read, so deletes
  committed while it runs still apply to their rows. In format version 3 the rows keep their
  row IDs and last-updated sequence numbers.
- A concurrent append is no conflict: the commit is retried on the new snapshot. If another
  commit removed one of the rewritten files, or added a position delete or deletion vector for
  one, the call fails, deletes the files it wrote and leaves the table as it was. A new
  equality delete is no conflict unless rewriting into another partition spec can change
  which rows its partition covers.
- Position deletes and deletion vectors that name a rewritten file are removed with it. Other
  delete files stay unless `remove-dangling-deletes` is set.
- The replaced files are not deleted: earlier snapshots still read them.

| Option | Default | Meaning |
|---|---|---|
| `target-file-size-bytes` | `write.target-file-size-bytes` | Size at which a writer closes a file. |
| `min-file-size-bytes` | 75% of the target | Smaller files are candidates. |
| `max-file-size-bytes` | 180% of the target | Larger files are candidates. |
| `min-input-files` | `5` | A group of this many candidates is rewritten. A group is also rewritten if it has two or more files that together exceed the target, if it exceeds `max-file-size-bytes`, or if a file in it passes a delete threshold. |
| `rewrite-all` | `false` | Makes every file a candidate and rewrites every group. |
| `max-file-group-size-bytes` | `100 GiB` | Largest group of one partition's candidates. |
| `max-concurrent-file-group-rewrites` | `5` | Number of writers, at most one per group. In a partitioned table the rows of a partition go to one writer, so the groups of a partition share output files. |
| `delete-file-threshold` | unlimited | A file with at least this many delete files is a candidate. Must be positive. Use `rewrite-all=true` to include files with no deletes. |
| `delete-ratio-threshold` | `0.3` | A file is a candidate if position deletes or a deletion vector that name it remove this share of its rows. |
| `remove-dangling-deletes` | `false` | Also removes the delete files that can apply to no data file after the rewrite: those older than every data file of their partition. It runs even when no data file is rewritten. |

Parallel rewrite scans and sorts share one limit for fallible reservations: half the
query pool’s current size, when known. A shrinking limit does not revoke existing reservations.

Any other option is an error. That includes Iceberg's `partial-progress.enabled`,
`partial-progress.max-commits`, `use-starting-sequence-number`, `rewrite-job-order`,
`output-spec-id`, `max-files-to-rewrite`, `compression-factor` and
`shuffle-partitions-per-file`.

## Maintenance and file deletion

Lakeserve compacts data files when [`rewrite_data_files`](#rewrite_data_files) is called and
expires snapshots when [`expire_snapshots`](#snapshot-expiry) is called, and a coordinator with
[background table maintenance](maintenance.md) calls both for the tables that set
`lakeserve.maintenance.enabled`. Rewrites do not delete the files they replace: snapshot expiry
does.

Lakeserve deletes files only in these cases, and when it drops a table in an
[`iceberg_local` catalog](#iceberg_local-catalogs):

- `expire_snapshots` deletes the files that only the snapshots it expired reached. See
  [Snapshot expiry](#snapshot-expiry).
- A failed or stopped write deletes the files it wrote, unless it may have committed.
- With `write.metadata.delete-after-commit.enabled`, a commit deletes the metadata files it drops
  from the metadata log.
- `compute_table_stats` and `ANALYZE TABLE ... FOR COLUMNS` replace statistics entries. A sweep
  can reclaim a superseded file once it is old enough and no snapshot names it. Cancellation
  before publication removes the new file; an unknown commit outcome keeps it.
- `DROP TABLE ... PURGE` drops the table from the catalog, then deletes every file its metadata
  versions reach (data, delete, manifest, manifest list, statistics and metadata files). A table
  with `gc.enabled=false` is not dropped.

During `PURGE`, a file that cannot be deleted stays, with a warning in the server log, and the
statement succeeds. Everything the current snapshots reach must be readable. Missing manifests and
manifest lists that only earlier metadata names (as after `expire_snapshots`) are skipped.

### Snapshot expiry

```sql
CALL spark_catalog.system.expire_snapshots(
  table => 'events', older_than => TIMESTAMP '2026-12-01 00:00:00', retain_last => 10);
```

What expires follows Iceberg's rules:

- A branch keeps its newest snapshots: `retain_last` of them (default
  `history.expire.min-snapshots-to-keep`), then every older one that is not older than
  `older_than` (default `history.expire.max-snapshot-age-ms` ago), up to the first that is.
  A count or an age that the branch sets itself (`WITH SNAPSHOT RETENTION`) replaces the
  argument and the property.
- A tag keeps its snapshot, and not that snapshot's ancestors.
- A branch or tag other than `main` is dropped when its snapshot is older than its own
  `RETAIN` age, or else than `history.expire.max-ref-age-ms`. Its snapshots then expire like
  any that nothing names.
- A snapshot that no branch or tag reaches, such as one that a rollback left behind, expires when
  it is older than `older_than`.
- `snapshot_ids` expires the snapshots it lists as well, whatever their age. Listing the
  snapshot of a branch or tag, or the current snapshot, is an error.
- The current snapshot never expires.
- `iceberg_local` retries if the base metadata changed. On REST, expiry asserts the table
  UUID and each ref it read. The [REST commit requirements](../crates/lakeserve-catalog-iceberg/spec/iceberg-rest-catalog.yaml)
  include `assert-ref-snapshot-id` for one named ref, not an assertion on the entire ref
  set or metadata location. A catalog can therefore accept a new tag on a selected snapshot
  and then [remove both](https://github.com/apache/iceberg/blob/212aa894e919ff9fdf89160da4aadcbe6858ac01/core/src/main/java/org/apache/iceberg/TableMetadata.java#L1429-L1469).
  After committing, Lakeserve checks the last
  `metadata-log` entry in the **commit response**, not a later table load. For a URI in the
  table's store it accepts equivalent unscoped schemes such as `s3` and `s3a`, but the rest of the
  location must match byte for byte. A query or fragment makes the identity unverifiable.
  If Lakeserve cannot establish that the selected base was the immediate predecessor, it reports that expiry
  committed but deletes **no files**. If the predecessor is readable, the error names any
  unexpectedly lost refs and their snapshot IDs. Coordinate ref creation with expiry on
  REST to prevent losing the ref itself.
- A branch keeps its table statistics. When the snapshot that holds a branch's newest statistics
  expires, its statistics entry moves to the oldest snapshot the branch keeps, counting the rows
  that the snapshots in between changed as rows the statistics do not reflect. So a table whose
  current snapshot is a `rewrite_data_files` commit, which writes no statistics, keeps those of
  the appends before it, and later appends merge into them. An entry is not carried if a
  field it sketches changed type or disappeared: later appends cannot merge those sketches.

The other arguments:

- `clean_expired_metadata => true` also removes the schemas and partition specs that no
  remaining snapshot uses.
- `max_concurrent_deletes` is how many files are deleted at once: 16 unless set, at most 256.
- `stream_results` is accepted and has no effect.

The procedure commits the new metadata first, and deletes files only after that:

- It deletes data files, position and equality delete files, deletion vector files, manifests,
  manifest lists and statistics files that no remaining snapshot reaches. A file that an expired
  snapshot shares with a remaining snapshot, branch or tag stays.
- It takes the table's commit turn, reloads metadata, and holds the turn through the last
  delete. A snapshot committed since expiry keeps its files; writers sharing the server's
  turn cannot commit between that read and a delete. Other processes do not share the turn.
  Write new files at fresh paths: Iceberg [discourages but does not forbid adding deleted
  files back](https://iceberg.apache.org/spec/#deleting-files). Reimporting a path with
  another engine is not atomic with object deletion. Disable GC before sharing files or
  reimporting old paths. This includes catalog aliases: set `gc.enabled=false` on **every**
  table that shares the files, including the source. A catalog entry registered over existing
  metadata does not copy or independently own its files.
- It reads the manifest list of every remaining snapshot, and the manifests that only expired
  snapshots named. If those manifests name files, it reads every remaining manifest too.
- If it cannot read what the remaining snapshots reach, or the server stops between the commit
  and the deletes, the snapshots are expired and their files stay. The server log has a warning.
  A file that cannot be deleted stays the same way, and is not counted.
- It never deletes a file whose location is in another bucket or store than the table's.

A query that is still reading an expired snapshot fails when the snapshot's files are deleted.
Time travel to an expired snapshot fails. A commit conflict is retried five times, selecting
again what expires. A table with `gc.enabled=false` or with encryption keys is refused, and
nothing changes.

In a REST or Glue catalog:

- `DROP TABLE ... PURGE` deletes the files from Lakeserve and never asks the catalog to purge
  (`purgeRequested=false`). If the files cannot be listed, the table is dropped, nothing is
  deleted and the server logs a warning.
- `DROP TABLE` without `PURGE` and `DROP DATABASE ... CASCADE` only remove tables from the
  catalog. No files are deleted.
- S3 Tables (`sigv4_service = "s3tables"`) drops a table only with its files, so every
  `DROP TABLE` there asks it to purge (`purgeRequested=true`) and the service deletes them.

### `iceberg_local` catalogs

`lakeserve start` creates an `iceberg_local` catalog. A table is its directory
`<warehouse>/<namespace>/<table>`, as in Iceberg's Hadoop catalog.

Lakeserve writers that use the same local warehouse lock each table across processes while
checking its UUID and version, publishing metadata and removing old versions. A drop takes
the same lock; a process exit releases it. Leave the `.lakeserve-*.lock` files in the warehouse
root in place.
Spark's `HadoopCatalog` can still read the table directories. Do not write directly to those
directories or from a catalog that does not take the same locks.

An `iceberg_local` warehouse on object storage is read-only. Creating one metadata object
conditionally cannot also check that a different object still belongs to the same table, and
an object used as a lock does not disappear when its writer dies. Use a Glue or Iceberg REST
catalog to write tables on object storage.

Keep the warehouse under a path without spaces if other engines are to read its tables. Lakeserve
records a table's location and its files' as `file:` URLs, in which a space is `%20`
(`file:///data/my%20lake/...`). Lakeserve reads them back; Spark and other readers that take a
location as a plain path look for a directory named `my%20lake` and do not find the files.

- `DROP TABLE`, with or without `PURGE`, deletes the directory and everything in it, data files
  included. The table cannot be recovered.
- Without `PURGE`, this ignores `gc.enabled` and deletes nothing outside the directory, such as
  data files under a `write.data.path` elsewhere.
- `PURGE` also deletes files outside the directory that the table's metadata reaches. A table with
  `gc.enabled=false`, or whose files cannot be listed, is not dropped.
- Metadata files are deleted first. A drop that fails partway leaves either the table as it was,
  or a directory that is no longer a table, whose files are listed as a namespace.
- `DROP DATABASE ... CASCADE` drops each table as `DROP TABLE` does, then deletes the namespace's
  directory.
