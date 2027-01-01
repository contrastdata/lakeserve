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
> Unimplemented options that would change a result fail the statement.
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
| Equality delete files | Stable | Read and applied. Never written. A server finds the rows that they delete of a data file once, from its key columns, and keeps their positions for later queries in the cache of `iceberg.position_delete_cache.size_limit`. |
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
| Writes to a branch | Experimental | `INSERT`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE` and `TRUNCATE` of `table.branch_<name>`, and the `branch` write option. See [Branches](#branches). |
| Write-audit-publish | Experimental | `spark.wap.branch` and `spark.wap.id` for tables with `write.wap.enabled=true`, `publish_changes` and `cherrypick_snapshot`. See [Write-audit-publish](#write-audit-publish). |
| Name mapping | Stable | `schema.name-mapping.default` resolves columns of data files without field IDs. Schema changes update the mapping. |
| Sort order and distribution | Stable | `ALTER TABLE ... WRITE ORDERED BY`, `LOCALLY ORDERED BY`, `DISTRIBUTED BY PARTITION` and `UNORDERED`. Writes follow `write.distribution-mode` as Iceberg's Spark integration does. |
| Copy-on-write and merge-on-read | Stable | Per command, with `write.delete.mode`, `write.update.mode` and `write.merge.mode`. Copy-on-write unless set. |
| Isolation levels | Stable | `serializable` (default) or `snapshot`, per command with `write.delete.isolation-level`, `write.update.isolation-level` and `write.merge.isolation-level`. Appends never conflict. `INSERT OVERWRITE` and dynamic overwrites are checked only when the `isolation-level` write option is set. |
| Table statistics (Puffin) | Experimental | `compute_table_stats` and `ANALYZE TABLE ... FOR COLUMNS` write theta sketches (`apache-datasketches-theta-v1`) with `ndv`, which planning reads. Also two [Lakeserve blob types](#lakeserve-extensions). No partition statistics. |
| Metadata tables | Stable | `entries`, `files`, `data_files`, `delete_files`, `history`, `manifests`, `metadata_log_entries`, `partitions`, `position_deletes`, `refs`, `snapshots`, and `statistics` (Lakeserve's own), read as `<table>.<name>`. `all_entries`, `all_files`, `all_data_files`, `all_delete_files` and `all_manifests` cover every retained snapshot. The `row` column of `position_deletes` is always NULL. |
| Change feed | Experimental | `<table>.changes`: the rows that each snapshot inserted and deleted. See [Changes](#changes). |
| Metadata columns | Stable | `_file`, `_pos`, `_spec_id` and `_partition` of each row and, in format version 3, `_row_id` and `_last_updated_sequence_number`. A query reads them by name, as in `SELECT *, _file FROM t`; `*` leaves them out. Not in the conditions and assignments of `UPDATE`, `DELETE` and `MERGE`. `_deleted`, which also returns deleted rows, is not supported. |
| Time travel on metadata tables | Experimental | `<table>.files VERSION AS OF ...` and the read options of [time travel](#time-travel). `history`, `metadata_log_entries`, `refs` and `snapshots` are the same as of any snapshot, as in Spark. The `all_` tables and `statistics` are rejected. |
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

### Branches

```sql
ALTER TABLE events CREATE BRANCH audit;
INSERT INTO events.branch_audit SELECT * FROM staged_events;
SELECT count(*) FROM events.branch_audit;
CALL system.fast_forward('events', 'main', 'audit');
```

- `table.branch_<name>` reads and writes the branch. `table.tag_<name>`, `table.snapshot_id_<id>`
  and `table.at_timestamp_<milliseconds>` can only be read: a write fails with `Cannot write to
  table with time travel`. The prefixes are lowercase, and a name with one cannot be combined with
  `VERSION AS OF` or `TIMESTAMP AS OF`.
- Every statement that writes rows takes a branch: `INSERT`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`,
  `MERGE` and `TRUNCATE`. So does a DataFrame write with the option `branch`. The branch must exist.
- A write reads, checks for conflicts and commits against the branch alone: commits to `main`
  neither conflict with it nor appear in it.
- The schema, partitioning and properties belong to the table, so all branches share them.

### Write-audit-publish

Statements that name only the table can write to a branch, or stage their snapshots, for checks before
others see the rows. The table takes part with the property `write.wap.enabled=true`; others ignore
the two settings.

```sql
ALTER TABLE events SET TBLPROPERTIES ('write.wap.enabled' = 'true');

-- On a branch
SET spark.wap.branch = audit;
INSERT INTO events SELECT * FROM staged_events;
SELECT count(*) FROM events;
RESET spark.wap.branch;
CALL system.fast_forward('events', 'main', 'audit');

-- Or as a staged snapshot
SET spark.wap.id = load_17;
INSERT INTO events SELECT * FROM staged_events;
RESET spark.wap.id;
CALL system.publish_changes('events', 'load_17');
```

- With `spark.wap.branch`, every write goes to that branch, and the first creates it from `main`.
  Reads use the branch once it exists. A branch, tag or snapshot that the statement names goes first.
- With `spark.wap.id`, a write adds its snapshot to the table without making it current: reads do not
  see it. `spark.wap.id` together with `spark.wap.branch` is an error.
- `publish_changes` applies the snapshot staged under an ID, and `cherrypick_snapshot` one by its
  snapshot ID. A snapshot made from the current one becomes current itself. Otherwise a new snapshot
  applies its changes, which must be an append, or replaced partitions that nothing was added to since.
  Each ID can be published once.
- `DELETE` of whole files and `TRUNCATE` are staged like other writes. Iceberg's Spark integration
  applies these to the table at once.
- `CREATE TABLE ... AS SELECT` of a table that sets `write.wap.enabled=true` fails while one of the
  settings is set. Create the table first.

### Changes

`<table>.changes` has a row for each row that a snapshot of the table's history inserted or deleted:

```sql
SELECT id, _change_type, _commit_snapshot_id FROM events.changes ORDER BY _change_ordinal;
```

Beside the columns that the table has now, it has `_change_type` (`INSERT` or `DELETE`),
`_change_ordinal` (the place of the snapshot among those read, from 0) and `_commit_snapshot_id`.

- The read options `start-snapshot-id` (exclusive) and `end-snapshot-id`, or `start-timestamp`
  (exclusive) and `end-timestamp` in epoch milliseconds, choose the snapshots:
  `spark.read.option("start-snapshot-id", id).table("db.events.changes")`.
- An update is a `DELETE` and an `INSERT`. Copy-on-write rewrites whole files, so the rows that it
  only copies appear as both too, as in Spark.
- Snapshots that only rewrite files, such as those of `rewrite_data_files`, change no row.
- Tables whose snapshots have delete files (`merge-on-read`) fail with an error, as in Spark.

`create_changelog_view` makes a temporary view of the changes without the rows that were only
copied:

```sql
CALL system.create_changelog_view(table => 'events', identifier_columns => array('id'));
SELECT * FROM events_changes ORDER BY _change_ordinal;
```

- The view is named after the table, `events_changes`, or as `changelog_view` says. A view of that
  name is replaced.
- `options` has the read options above, as in
  `options => map('start-snapshot-id', '42')`.
- With `identifier_columns`, or the table's identifier fields and `compute_updates => true`, a row
  that a snapshot deletes and one that it inserts with the same identifier are an `UPDATE_BEFORE`
  and an `UPDATE_AFTER`. Reading the view fails if a snapshot has several rows of one identifier.
- With `net_changes => true` the view has only what is left of all changes together: a row that one
  snapshot inserts and a later one deletes does not appear.
- The view reads the table when it is queried, so it also has the changes of later snapshots unless
  `options` ends it.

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

### Sorted tables

A table with a sort order (`ALTER TABLE ... WRITE ORDERED BY`) writes each data file in that
order, records it in the file's Parquet footer as sorting columns, and sets the file's
`sort_order_id`. A query that orders the table by its leading sort columns with a `LIMIT`, in
either direction, then reads the files in order and stops after the rows it needs, as
[sorted Parquet files](sql-data-sources.md#sorted-files) do.

Reads trust the footers, not `sort_order_id`, and check them against the row groups' statistics,
so files that other engines wrote sorted also qualify when their footers declare it. Files whose
rows do not follow the sort order, such as those a merge-on-read `UPDATE` writes in the order of
its position deletes, have no `sort_order_id` and keep the sort. Files whose sort columns overlap
keep the sort when they form more chains of files that do not overlap than the query's target
partitions. Only identity sort fields on top-level columns are recorded in footers. Files that
earlier versions of Lakeserve wrote declare no sorting columns;
[`rewrite_data_files`](#rewrite_data_files) rewrites them with them.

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
| `write.target-file-size-bytes` | `512 MiB` (536870912), `128 MiB` (134217728) when building [text indexes](#text-indexes) | Size at which a writer closes a data file and starts another. | Stable |
| `write.delete.target-file-size-bytes` | `64 MiB` (67108864) | Size at which a position delete file is closed. | Experimental |
| `write.delete.granularity` | `file` | Version 2 position deletes: `file` writes one file per data file, `partition` one per partition. Version 3 always uses one deletion vector per data file. | Stable |
| `write.distribution-mode` | see below | How insert rows are spread over writers: `none`, `hash` (by partition) or `range` (by sort order). Unset: `range` if sorted, `hash` if partitioned, else `none`. | Stable |
| `write.delete.distribution-mode` | `hash` | The same for `DELETE`. | Stable |
| `write.update.distribution-mode` | `hash` | The same for `UPDATE`. | Stable |
| `write.merge.distribution-mode` | see below | The same for `MERGE`. Unset: `hash` if partitioned. Copy-on-write on an unpartitioned table uses the insert rule. | Stable |
| `write.spark.fanout.enabled` | [automatic](#buffered-writes) | `true` keeps files open across partitions. `false` requests clustering. The `fanout-enabled` write option takes precedence. | Stable |
| `write.parquet.compression-codec` | `zstd` | `zstd`, `snappy`, `gzip`, `lz4` or `uncompressed` (`none`). `CREATE TABLE` sets `zstd` on new tables. | Stable |
| `write.parquet.compression-level` | `3` for zstd | Level of `zstd` or `gzip`. An explicit level overrides [adaptive level selection](#buffered-writes). | Stable |
| `write.parquet.row-group-size-bytes` | `128 MiB` (134217728) | Most bytes in a row group of a data file. | Stable |
| `write.parquet.page-size-bytes` | `1 MiB` (1048576), `64 KiB` when building [text indexes](#text-indexes) | Size limit of a data page. | Experimental |
| `write.parquet.page-row-limit` | `20000`, `1024` when building text indexes, except in [narrow columns](#text-indexes) | Most rows in a data page. | Experimental |
| `write.parquet.dict-size-bytes` | `2 MiB` (2097152), `32 KiB` for some strings when building text indexes | Size limit of a column chunk's dictionary page. Beyond it, the column falls back to plain values. | Stable |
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
| `write.object-storage.enabled` | `false` | `true` puts new data and delete files below directories named by a hash of the file's name, as Iceberg does: `0110/0001/1010/11011000/<partition>/<file>`. An object store limits the requests for keys that start alike, and this spreads them. Files written before stay where they are. Writes fail if the older `write.object-storage.path` is set too. | Experimental |
| `write.object-storage.partitioned-paths` | `true` | `false` leaves the partition out of the hashed paths. | Experimental |
| `write.metadata.compression-codec` | `none` | `none` or `gzip` (written as `.gz.metadata.json`) for new metadata files. | Stable |
| `write.metadata.previous-versions-max` | `100` | Earlier metadata files kept in the metadata log. | Stable |
| `write.metadata.delete-after-commit.enabled` | `false` | `true` deletes the metadata files a commit drops from the metadata log. | Stable |
| `write.manifest.compression-codec` | `uncompressed` | `uncompressed`, `gzip`, `zstd` or `snappy` for new manifests. Manifests and manifest lists of each of these are read, whatever the property says. Iceberg's default is `gzip`; a manifest takes a third less space in it and a fifth longer to read. Manifest lists are not compressed. | Stable |
| `write.manifest.compression-level` | fastest for `gzip`, `1` for `zstd` | Level of `gzip` (0 to 9) or `zstd` (1 to 22). | Stable |
| `write.summary.partition-limit` | `0` | A snapshot that changes at most this many partitions describes what it adds to and removes from each of them in its summary, as `partitions.<path>`. | Stable |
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
| `write.wap.enabled` | `false` | Whether the table follows `spark.wap.branch` and `spark.wap.id`. See [Write-audit-publish](#write-audit-publish). | Experimental |

`commit.retry.*` applies to writes, to `ALTER TABLE` and to the procedures that commit to a table.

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
| `write.manifest-lists.enabled` | `true` | Whether a version 1 snapshot has a manifest list. Lakeserve always writes one. | Not implemented |
| `write.metadata.path` | `<table location>/metadata` | Where metadata files are written. | Not implemented |
| `write.object-storage.path` | unset | Older name of a data location. Writes of a table with `write.object-storage.enabled` fail if it is set, as in Iceberg. Use `write.data.path`. | Not implemented |
| `write.location-provider.impl` | unset | Custom location provider. | Not implemented |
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
| `write.parquet.bloom-filter-enabled.default` | `true` | Writes Bloom filters for up to 32 top-level `int`, `long`, `string`, `uuid`, `fixed` and `binary` columns, except the leading sort column, identity partition sources and columns for which the writer builds a text index. `false` writes filters only for columns named by `write.parquet.bloom-filter-enabled.column.<name>`. | Experimental |
| `write.parquet.bloom-filter-workload-aware` | `false` | `true` picks the default filter columns from recent point lookups on the table, instead of schema order. What the server learns is lost on restart. | Experimental |
| `write.parquet.adaptive-compression.enabled` | `true` | Skips compression where it saves little and can choose a faster default Zstd level for [buffered writes](#buffered-writes). | Experimental |
| `write.parquet.bytes-per-encoder` | unset | Positive bytes of top-level strings and binary values per busy encoder before another may start. Adds a trigger to the row threshold for unordered, unpartitioned writes. More parallelism can make smaller row groups. See [insertion benchmarks](ingest.md#measuring-a-workload). | Experimental |
| `lakeserve.indexes.<name>` | unset | The column of a named [text index](#text-indexes). Managed by `CREATE INDEX` and `DROP INDEX`. | Experimental |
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

### Buffered writes

Before distributing an insert whose rows are already in memory, Lakeserve samples
up to 32,768 partition keys across 64 runs. It samples values across 16 runs,
up to 4,096 rows for compression or 8,192 when the same sample also determines
range boundaries. Each sample has a 4 MiB data limit.
The planner uses the table's partition transforms and the same hash as the exchange.
A writer can keep 32 files open by default. When more keys than that recur across
a cut in the sample on one writer, Lakeserve can sort by partition and write one
partition at a time. Many distinct keys in disjoint runs can still use fanout.
The optional sort needs room in the query memory budget. Table sort orders and
explicit distribution settings still apply.

For a range write, the planner can keep whole partitions together when the
ordering starts with partition transforms. It uses a bounded sample and
looks for a partition boundary near each even split. For example, four writers
can each take two of eight equally busy days and still sort each day by ID.
If a day is too busy for this, the planner can split it using the full sort
order. Each writer still sorts its rows by the table order. For balanced
ranges, the exchange targets a writer's share of a batch to avoid copying
rows into larger batches just before the sort. File size limits
and separate write jobs can still produce several files for one partition.

The planner uses the value sample to estimate compressed size and to set range
boundaries when it needs the full sort order. For a sampled write,
`write.parquet.adaptive-compression.enabled` makes one choice per column.
When an exchange needs that choice, the planner makes it before the exchange.
For a small append that needs only one writer, the
[writer can run the compression trial](ingest.md#where-a-cluster-buffers).
Before splitting rows by partition, Lakeserve can also drop a
byte array dictionary if the sampled values take no more space without it.
Samples below 4,096 rows keep the table codec. For larger samples, a column
that saves less than 5% stays uncompressed.

For strings and binary data with the default Zstd level, Lakeserve also tries
level 1 when the uncompressed sample for that column is at least 256 KiB
and level 3 still leaves at least half the original bytes. It uses
level 1 only if the sample is within 2% of the level 3 size and still saves
at least 5%. Actual file sizes can vary with partitioning and row groups.
Set a compression level explicitly to skip the level comparison. To keep
the configured codec and level for every column, set
`write.parquet.adaptive-compression.enabled` to `false`. File scans and inputs
requiring query evaluation keep their existing per-file compression decisions.

These choices affect physical layout within a write. They leave snapshot timing,
commit validation and acknowledgement unchanged.

### Text indexes

**Experimental, enabled by default.** Only columns you name in
`CREATE INDEX ... USING text` get an index. A table with no declarations
uses the ordinary Parquet layout and does no index I/O. The index type
is required. No background job backfills historical files.
Currently only `text` is supported, with a fixed tokenizer. The definition
applies to new files. You can [index older files](#materializing-an-index)
in batches or let normal compaction cover them over time.

To disable index use and construction, set `iceberg.text_indexes = false`
in the [server configuration](configuration.md#iceberg) or start Lakeserve
with `LAKESERVE_ICEBERG__TEXT_INDEXES=false`. Restart after changing it.
On upgrade, existing declarations take effect unless you disable them.
Use the same version and setting on all nodes. Exact selections require
the updated worker protocol. Upgrade the coordinator and workers together.
The coordinator sends its write setting with the plan.

With the setting off, `CREATE INDEX` explains how to enable it. Scans skip
index files and writes use the ordinary Parquet defaults. Existing
definitions are preserved. You can still use `SHOW INDEXES`, `DROP INDEX`
and the token and phrase functions. Turning the setting back on lets
scans use existing indexes alongside files written while it was off.

```sql
CREATE TABLE tickets (id BIGINT, team STRING, message STRING) USING iceberg;
CREATE INDEX words ON tickets USING text (message);
CREATE INDEX routing ON tickets USING text (team);

INSERT INTO tickets VALUES
    (1, 'support', 'request-timeout'), (2, 'billing', 'timeouts'), (3, 'support', NULL);

SELECT id FROM tickets
WHERE has_token(message, 'timeout') AND team = 'support';
-- 1

SELECT id FROM tickets
WHERE has_token_prefix(message, 'time') ORDER BY id;
-- 1, 2

SELECT id FROM tickets
WHERE has_phrase(message, 'request timeout');
-- 1

SHOW INDEXES FROM tickets;
-- index_name  index_type  column_name
-- routing     text        team
-- words       text        message
```

Names are local to a table. Each index covers one top-level `STRING`, `INT`
or `BIGINT` column. Up to 16 columns can be indexed, once each.
`CREATE INDEX IF NOT EXISTS words ON tickets USING text (message)` checks
the name after validating the type. If you omit the type or specify an
unsupported one, the error suggests a statement with `USING text`.
Options, expressions, composite indexes and uniqueness constraints are unsupported.

`SHOW INDEXES FROM tickets` (also `SHOW INDEXES ON tickets`) lists named
declarations in index name order. It reads table metadata and does not
inspect the data or index files. Ask about the table itself. A temporary
view over an indexed table has no declarations of its own.
`SHOW TBLPROPERTIES` still includes the underlying properties.

#### Checking coverage

```sql
SHOW INDEXES EXTENDED FROM tickets;
SHOW INDEXES EXTENDED VERIFY FROM tickets;
```

`EXTENDED` reads the current snapshot's data manifests. It opens no
Parquet, delete or index files. Each declaration gets these extra columns.

| Columns | Meaning |
|---|---|
| `snapshot_id`, `enabled` | Snapshot inspected (null before the first write) and whether this session can use text indexes. |
| `total_files`, `indexed_files`, `missing_files`, `unknown_files` | Live data files, files with recorded coverage of this field and analyzer, files without coverage and older marked files whose coverage is uncertain. The last three counts sum to the first. |
| `total_rows`, `indexed_rows` | Physical rows in all files and covered files, including rows hidden by deletes. |
| `data_bytes`, `indexed_data_bytes`, `coverage_pct` | Physical bytes of all files and covered files, and the covered share as a percentage. The share is null for zero bytes. |
| `index_bytes` | Bytes of companions covering this field. A companion shared by two columns counts toward both. |
| `unreadable_files` | Null without `VERIFY`. With verification, the number of missing files whose expected companion could not be opened, included in `missing_files`. |

Use `VERIFY` to check storage after a suspected failure. This requires
`iceberg.text_indexes = true` and can issue a range request or more per
companion. It checks the directory, checksum, data file identity and
analyzer without using previously cached successes. It reports the
coverage it found and leaves the table unchanged. A later read still
checks the postings it needs. A timeout can look like a missing object.

To check whether a search used the index, run the query with
`EXPLAIN ANALYZE`. Compare a count with a query that returns a column
from the matching rows.

```sql
EXPLAIN ANALYZE SELECT count(*) FROM tickets
WHERE has_token(message, 'timeout');

EXPLAIN ANALYZE SELECT id FROM tickets
WHERE has_token(message, 'timeout') LIMIT 20;
```

The count can avoid every Parquet read. The second query needs data
pages for `id` when it finds matches. A search that returns many
scattered rows can still read most pages of the requested columns.
On object storage, filter on partitions or time first when possible.
Each remaining file may need a separate index lookup, even for a miss.
Reads with their own [storage credentials](#storage-credentials) skip
the index.

To measure the storage cost, run the same query on the same snapshot with
the setting off and on. Compare the increases in
[`lakeserve_object_store_get_requests_total` and
`lakeserve_object_store_get_bytes_total`](monitoring.md#object-storage-and-block-cache)
across the coordinator and all workers. Check both the first query with
empty caches and a repeated query. A warm scan can need fewer requests
than looking up an index for the first time.

Compare `index_bytes` with `indexed_data_bytes` in `SHOW INDEXES EXTENDED`
before indexing the rest of a large table. Unique terms and consecutive
integer IDs can produce a larger index than the compressed Parquet data.
Test a representative partition first, especially for narrow tables.
Count a shared companion only once when estimating storage.

#### Building and removing an index

Creating an index commits a definition to the table metadata. It leaves
the existing files in place. Inserts and rewrites collect values from each
Parquet writer in physical row order. The writer builds one Tantivy
segment for **all** indexed columns. It can compress large inputs in
runs and merge them in row order at file close. It attempts to upload
one sibling `.puffin` file before committing the data. Each document ID
is the corresponding Parquet row number, including rows with nulls.
Compaction rebuilds from the output rows, so sorting and deletes get
the new positions automatically.

A column rename follows its Iceberg field ID. Dropping the column clears
its definition. `DROP INDEX IF EXISTS routing ON tickets` stops building
and probing that column and preserves the other definitions. Existing
companions stay with the files that own them, including files retained
by old snapshots. Keep the same access controls and retention as the
data files. An index can expose words and values from those files.

#### Materializing an index

Use `MATERIALIZE INDEX` to cover existing Parquet files without rewriting
them. This requires the experimental setting and an existing declaration.
No job starts automatically. Preview a batch, run it and check the result.

```sql
CALL system.materialize_index(
    table => 'tickets', index_name => 'words',
    where => 'id >= 1000', max_files => 8, dry_run => true);

ALTER TABLE tickets MATERIALIZE INDEX words WHERE id >= 1000 LIMIT 8;
SHOW INDEXES EXTENDED FROM tickets;
```

The `WHERE` clause and `LIMIT` are optional. The filter selects whole
files using partitions and bounds. A file can qualify when it has no
matching rows. Each selected file is indexed in full, in physical order,
for the declared columns together. The procedure matches columns by
Iceberg field ID. For a field missing from an older file, it uses the
identity partition value, then the field's initial default, then null
for an optional field. Reusing a dropped column's name never reuses its
old values. Older valid companions can be reused
after a directory read. A file with recorded coverage is skipped by
default, even if its companion has since disappeared.

```sql
CALL system.materialize_index(
    table => 'tickets', index_name => 'words',
    max_files => 4, max_bytes => 536870912, verify => true);
```

- `max_files` defaults to 32, from 1 to 1,024. `LIMIT` sets this value.
  `max_bytes` is a positive budget on the sum of selected Parquet file
  sizes, default 1 GiB. The builder projects indexed columns. It selects
  files in manifest order and builds at most two files at a time, even
  when those files belong to different manifests. These limits do
  not bound metadata reads or the optional checks of existing
  companions in the filter's scope. Narrow `where` to a date or partition
  when repairing a large table. Reuse the same server for consecutive
  batches so it can reuse cached manifests. Each successful batch adds
  a snapshot and can require new metadata reads.
- `dry_run` and `verify` default to false. A dry run reports the selection
  without building or committing. With `verify`, the procedure rechecks
  recorded coverage and selects files with unreadable companions for
  repair. Check transient storage errors before repairing many files.
- `selected_files` and `selected_bytes` count the files chosen for this
  batch, including any later skipped. `built_files`, `reused_files` and
  `written_index_bytes` count only published work. `snapshot_id` is null
  for a preview or when nothing was published.
- `skipped_files` includes files outside the individual limits, unsupported
  formats, encrypted files and unsupported locations. A row count mismatch,
  ambiguous or absent Parquet field IDs, or an index that exceeds token,
  size or memory limits skips that file and logs the reason. Other files
  can still be indexed. A storage read or upload failure aborts the batch.
- `deferred_files` counts eligible files that did not fit this batch.
  Repeat while making progress. If the same skipped files use the budget
  each time, narrow `WHERE` to other files, adjust the budget or use
  [a rewrite](#rewrite_data_files) to update the file layout.
- Selection uses the snapshot current when execution starts. The
  coordinator publishes up to one Iceberg v2 or v3 `replace` snapshot.
  It changes only affected data manifests, preserving data files, row
  IDs, sequence numbers and deletes. A new companion has a unique name
  under `metadata/`. Readers of older snapshots keep their old references.
- Appends can continue during a build. If manifests merge, the coordinator
  locates the same files in the new manifests without rereading Parquet.
  The snapshot summary records the number of such manifests rewritten in
  `lakeserve.materialized-index-rebased-manifests`. Files removed, replaced
  or already covered by another build count as skipped. Changes to the
  schema or index declarations require retrying the operation.
- Successful uploads are recorded in an optional, versioned Avro
  manifest header, `lakeserve.text-index.v1`. Other Iceberg readers can
  ignore it. If another writer replaces a manifest without preserving
  the header, readers can still discover original filename-marked
  companions. Run the coverage check again after external maintenance.
  Lakeserve keeps companions reachable from retained snapshots during
  expiry and orphan cleanup, even with indexing disabled. Older versions
  and other engines may treat materialized companions as orphans. Run
  cleanup with a version that understands them. If an index goes missing,
  queries can still scan Parquet and `verify => true` can repair it.

#### Queries

- `has_token(message, 'timeout')` matches a complete, case-sensitive run
  of Unicode letters or numbers. Punctuation and underscores separate
  tokens. An empty or multi-token needle returns false. A null argument
  returns null. The function also works on unindexed data. There is no
  stemming or ranking.
- `has_token_prefix(message, 'time')` matches the beginning of any token.
  It finds both `request-timeout` and `timeouts`. It misses `uptime`. Case,
  null and invalid-needle rules match `has_token`. The function is available
  without an index. A constant prefix can use the existing text index.
  Each row counts once even if several words share the prefix.
- `has_phrase(message, 'request timeout')` requires adjacent, complete
  tokens in the specified order. Both arguments use the same case-sensitive
  tokenizer. It matches `request-timeout` and `request / timeout` but misses
  `request handler timeout`, `timeout request` and `request timeouts`.
  Repeated words require separate occurrences. A null argument returns
  null and a phrase with no words returns false. A single word is a token
  lookup. A literal phrase can use word positions when available. With
  older files or a large phrase the engine verifies the phrase in SQL,
  using a required word to narrow the scan when possible.
- `=` and `IN` on signed integer columns use exact postings. If every
  non-null string in a file is one complete word, the writer records
  that fact. The same postings then prove string equality and literal
  string prefixes such as `team LIKE 'sup%'` and `startswith(team, 'sup')`.
  For free text these two expressions still test the start of the entire
  value.
- `message LIKE '%timeout%'`, `contains(message, 'timeout')` and
  `instr(message, 'timeout') > 0` can look through an index's word list if the
  search text has at least 3 bytes, all in letters or numbers. So can an `RLIKE`
  pattern made of letters, numbers and simple classes such as `[0-9]`, with or
  without guards such as `(^|[^a-z])` and `([^a-z]|$)` at its ends. The results
  stay those of the SQL expression. SQL checks files whose word list is too large
  and searches that match too many words. Other patterns, `ILIKE` and negated
  searches always use SQL.
  An index with a long word list also records which pairs of letters occur in each
  group of 256 words, so such a search reads only the groups that hold every pair of its
  text. Files indexed before this was added have their whole word list read until
  compaction rewrites them.
- On mixed columns the writer can also prove that a frequent word only
  ever appears as a complete value. If a file has `checkout`, `cart` and
  `valkey-cart`, the index can answer `service = 'checkout'` directly
  when this proof is present. It must still verify `service = 'cart'`
  against the original values.
- Other string equalities use a required word to find candidates, then
  SQL checks the full value. For `'production-4837'` the reader can pick
  `4837` when it occurs less often. A missing required word rules out the
  literal. A literal without words, such as `'!!!'`, uses ordinary SQL.
- `AND` intersects matching positions. `OR` and `IN` can combine positions
  across columns when every alternative is supported. This includes
  conditions such as `(a AND b) OR (a AND c)`. Overlapping rows count once.
  A positive token match also proves the value is non-null, so
  `has_token(message, 'error') AND NOT has_token(message, 'retry')`
  can subtract matches on that column. A standalone negation stays in SQL.
- An unsupported disjunction stays in SQL. A separate indexed
  conjunct can still narrow the scan. For instance, older files that
  cover only `message` can use it for `message AND team` filters after
  a `team` index is added. The SQL filter checks both columns.

With complete, exact coverage a planned scan can skip reading a column
used only in the indexed filter. Other conditions and Iceberg deletes
still apply. On a cluster the coordinator sends the exact row positions
as runs or packed bits. Ranges of a file in one task share the same
selection. The worker must receive every required selection, including
when work moves to another worker. If coverage is incomplete, verification
is needed or the selections exceed the 2 MiB budget, the planner keeps
the SQL filter. Streamed scans also keep their SQL checks.

On writes, compaction and backfill, LakeServe can record the size of the
Parquet page indexes and footer in an optional Puffin blob property.
When every remaining file has a row selection, a planned scan can use
this hint to shrink a bounded read and skip adjacent Bloom filters.
For exact selections without this hint, a coordinator that reads the
footer can pass its length to workers. This saves a request for the
length while workers can still read just the page indexes they need.
The decoder always uses the offsets in the Parquet footer. Older
companions work without the hint, and older readers can ignore it.

For `COUNT(*)`, LakeServe can use document frequencies or count combined
positions in files with no deletes. Any remaining filters must be true
for every row in that file. For example, a time window can use the index
alone for files wholly inside the window and check timestamps in files
crossing its boundaries. Missing bounds or possible nulls may require
reading those timestamps. This shortcut can prove conditions among the
first 64 conjuncts. With partial coverage, it can combine exact counts
with a scan of the files that still need verification. On a cluster,
the coordinator resolves these exact counts before distributing any
remaining files. A missing companion or a position delete restricted to
one file only requires scanning that file on this path.

An unordered `LIMIT` of up to 1,024 rows can stop after enough exact
matches and read just those positions. These decisions happen before
files go to workers. When a remaining SQL filter can
reject matches, the reader keeps all candidates and can open fewer files
at once. On a single server it then searches the index of the first file
alone. If that file has at least `LIMIT` candidates for every file of the
scan, the index of each other file waits until the scan opens the file,
and a scan that finds enough rows first never searches it. An index that
cannot be read by then costs a scan of its file with the whole filter.
An ordered query keeps the full selections. For a small top-N
on an integer, date or timestamp, bounds can prove that a file sorts
strictly after enough verified hits in another file. Ties, overlapping
ranges and missing bounds remain eligible. Deletes disable these shortcuts.

With an additional SQL filter, an exact hit can still be rejected. For
a small ordered result on well-separated files with many hits, a reader
can start with the most promising ranges. As soon as one finishes, even
with no matches, the remaining ranges can run in parallel. Only the
sort's filter on rows already found can rule out later ranges.

`EXPLAIN ANALYZE` retains the existing counter names. Look for
`equality_index_files_pruned`, `equality_index_files_matched`,
`equality_index_files_fallback`, `equality_index_files_direct` and
`equality_index_candidate_rows`. `equality_index_files_late` counts files
whose index was searched only when the scan opened them. On a mixed scan,
`equality_index_files_counted` reports files that contributed matches
without opening Parquet. An index-only count or a verified miss
can remove the scan altogether. The writer reports `equality_indexes_written`,
`equality_index_bytes` and `equality_indexes_skipped` per physical file.

#### Layout and limits

- Each lookup still checks files left after normal Iceberg pruning.
  Partition filters and compaction matter. The reader starts with a
  32 KiB suffix, reduced to 16 KiB for a single indexed column when the
  Parquet file is at most 32 KiB. When a manifest records a larger
  directory, the first request includes it in full. Without that hint,
  the reader can fetch the remaining bytes in a second request.
  It fetches checksummed directory,
  dictionary and posting ranges as needed. Only multi-word phrase
  probes request position lists. A bounded cache shares readers and
  compressed ranges before applying deletes. Sparse positions use runs
  and fragmented positions can use a bitmap. The reader can keep a
  decoded selection for a frequent word if a bitmap fits in 16 KiB or
  twice the size of its compressed postings. Otherwise it reuses the
  compressed bytes. Index requests bypass scan-cache block rounding.
  The coordinator starts the cache on the first eligible lookup. Its
  limit is the smallest of 64 MiB, a quarter of the manifest allowance
  and 1/64 of the server memory left after other metadata limits.
  It reserves no space up front. Workers retain no index pages.
- One lookup budgets 16 search terms per file, including up to four
  required words per string equality. One can be a prefix. It reads a
  dictionary interval of at most 256 KiB and combines at most 512
  words in one contiguous posting span. The span can use 1/256 of
  the Parquet file size, with a minimum allowance of 256 KiB and a
  maximum of 2 MiB. Multiple prefix matches can include up to
  1,048,576 document hits before deduplication. The reader discards
  the entire expansion if it is too broad. A single matching word
  uses the normal single-list limits.
- A single posting list can decode up to 4,194,304 documents and read
  up to 2 MiB of compressed data. A count from a dictionary frequency
  needs no posting list. A phrase shares the document limit across
  its words and can use up to 4 MiB per position list. Combined posting
  and position bytes for one phrase are limited to 1/32 of the Parquet
  file size, with a minimum allowance of 2 MiB and a maximum of 12 MiB.
  Over budget, SQL verifies the phrase. These limits apply before
  rounding ranges to 16 KiB pages. The reader opens up to four distinct
  phrase words at once and shares their compressed buffers across
  repeated words. A scan allows four concurrent large decodes.
  A count combining individual posting lists can use half a slot when
  its postings and bitmap fit within half their respective limits.
  Probes still have two seconds and 2 MiB of retained selections per scan.
- A text column with multi-word values can store Tantivy word positions.
  For files built in runs, the first run chooses the posting format for
  the file. If it has only single-word values, later multi-word values
  still contribute every word, and phrase queries on that file use SQL
  to check adjacency. A file can reserve up to one eighth of a finite
  query memory pool, with a 768 MiB ceiling for building runs. Each
  run targets the smaller of 96 MiB of uncompressed values and one
  sixth of the file's allowance, or 2,097,152 rows. Runs end at row
  group boundaries. The builder keeps at most 64 compressed runs.
  At file close it merges the dictionaries in term order. For each
  term it appends the postings in run order, adding the number of rows
  in earlier runs to each row ID. This needs one row offset per run.
  Only the final merge can reserve additional memory alongside the
  compressed input. The serializer grows one component at a time.
  To allow for old and new buffers overlapping, the reservation includes
  the largest compressed component of each run. Merge scratch is limited
  to one eighth of the pool. Together the input and scratch can consume at
  most one sixth of the pool or 1.25 GiB, whichever is smaller.
  If a reservation fails, the data write can continue without that
  file's index.
- Automatic planning can check cold manifests up front for an exact filter when the
  listing fits one round of requests and the data manifests total at
  most 8 MiB. This applies to unlimited scans and to limits up to 1,024
  rows without delete manifests. Explicit streaming still applies.
- Without a disk cache, adjacent Parquet pages of up to 4 KiB each can
  share a GET of up to 512 KiB. An ordinary scan skips gaps and pages
  already in memory. With text indexes enabled, a scan with an explicit
  Parquet row selection can also bridge gaps of up to 4 KiB each,
  totaling at most half the requested payload plus 4 KiB per GET.
  Only the requested pages enter the cache. Both paths retain the
  usual sharing of reads within a distributed statement.
- The writer skips automatic Parquet Bloom filters on indexed columns.
  An explicit `write.parquet.bloom-filter-enabled.column.<name>` still
  applies. If building the companion fails, standard Parquet statistics
  and SQL checks remain available.
- While building text indexes, writes and compaction target 128 MiB
  data files by default. Smaller files leave room to merge each file's
  compressed index in memory. More files can mean more object requests.
  `write.target-file-size-bytes` and explicit write or rewrite options
  still take precedence. The default stays out of table metadata.
  Dropping the last index or disabling indexing restores the ordinary
  512 MiB default for future writes. Existing data files keep their size.
  Materializing an index never splits a file.
- New indexed files default to 64 KiB pages with up to 1,024 rows each.
  Smaller pages let sparse matches read less of a projected column, but
  can make the Parquet file larger. Top-level columns that take only a
  few bits a row, such as a severity, a service name or ordered
  timestamps, get pages of about 8 KiB with up to 20,000 rows, as judged
  by the first 4,096 to 16,384 rows of each file. To measure the
  storage increase, compare the combined Parquet and Puffin bytes with
  the same rows written without an index. Indexed strings use a 32 KiB
  dictionary limit unless an initial sample indicates enough repetition
  to keep the usual 2 MiB. Explicit Parquet page and dictionary settings
  take precedence. The Parquet row group target stays the same, though
  the writer can finish a group earlier at an index run boundary.
- The index is optional. Memory pressure, oversized tokens, more than
  16,777,216 rows in one file, a compressed payload above 256 MiB or a
  failed upload can leave a file unindexed.
  Missing, damaged or incompatible companions use the normal scan. The
  Iceberg snapshot remains authoritative. Other readers can ignore the
  companions, and external cleanup of a companion only removes acceleration.
- A companion holds one `lakeserve-inverted-v1` blob for a single column or
  `lakeserve-inverted-v2` for multiple columns. The latter binds each field
  ID in the directory. Existing pre-DDL column properties retain their
  original token or whole-value semantics on new writes, using Tantivy.
  Legacy fingerprint files use ordinary Parquet reads until rewritten.
- The optional `lakeserve.frequent-v1` directory entry caches exact
  frequencies, posting offsets and position offsets for up to 256
  frequent words across the file. For a single run, one flag can prove
  that the word fills every value in its posting list. Merged runs
  retain only file-wide proofs. A miss always checks the full dictionary.
- For a single field, the writer can also keep the dictionary pages in
  the checked directory as a compressed copy (`lakeserve.terms-v1`).
  It tries this when the pages exceed the initial read and total at most
  512 KiB. The copy must fit in a quarter of their size. The reader
  expands it on demand, verifies every page against the original
  checksums and charges the bytes to the normal range cache. This helps
  with small files whose terms share many prefixes.
- Both optional entries share an 8 KiB payload budget. The writer omits
  entries to avoid an extra directory read. Older readers use the regular
  dictionary. Neither addition requires an extra object, a table setting
  or a rebuild.
- The table property `lakeserve.indexes.<name>` keeps the column name
  for a text index. Future index types need a separate namespace so
  these definitions retain their current meaning.
  Readers check the data file identity, field IDs and analyzer version,
  including the tokenizer's Unicode version. A change to tokenization
  or required encoding needs a distinct version that older readers can
  reject safely.

The [lookup benchmarks](../bench/lookups/equality.md) cover text search,
multiple indexed columns and point reads against ClickHouse on the same rows.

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
| `start-snapshot-id` | unset | An incremental read: only the rows that `append` snapshots after this one added, as they were added. Rows deleted or overwritten later are read too; what an `overwrite` or `delete` snapshot wrote is not. Ends at the current snapshot, or at the head of `branch`. The start must be an ancestor of the end. | Experimental |
| `end-snapshot-id` | unset | The last snapshot of an incremental read. | Experimental |
| `start-timestamp`, `end-timestamp` | unset | Only for [`<table>.changes`](#changes): the changes of snapshots after the one time, up to the other, in epoch milliseconds. | Experimental |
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
| `branch` | `main` | Branch the write commits to, which must exist. See [Branches](#branches). | Experimental |
| `snapshot-property.<key>` | unset | Adds `<key>`, in lower case, to the summary of the write's snapshot, which `table.snapshots` shows. A key that Iceberg sets itself, such as `added-records`, is an error. | Experimental |
| `wap-id`, `wap-branch` | `spark.wap.id`, `spark.wap.branch` | See [Write-audit-publish](#write-audit-publish). | Experimental |

### Rejected options

Ignoring these would change a result, so a read or write that sets one fails at planning with an
`invalid option` error naming it. A table property with the same name is stored and ignored.

| Option | Scope | Iceberg meaning | Status |
|---|---|---|---|
| `scan-task-set-id` | read | Reads a scan task set that a Spark procedure planned. | Not implemented |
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
| `cherrypick_snapshot` | `table`, `snapshot_id` | Applies the changes of a snapshot that is not in the current history. See [Write-audit-publish](#write-audit-publish). Returns `source_snapshot_id`, `current_snapshot_id`. | Experimental |
| `publish_changes` | `table`, `wap_id` | `cherrypick_snapshot` of the snapshot staged under `wap_id`. | Experimental |
| `fast_forward` | `table`, `branch`, `to` | Moves `branch` to the head of `to`, which must descend from it. Returns `branch_updated`, `previous_ref`, `updated_ref`. | Stable |
| `ancestors_of` | `table`, `snapshot_id` (optional) | Lists the snapshot (default current) and its ancestors. Returns `snapshot_id`, `timestamp` (milliseconds). | Stable |
| `create_changelog_view` | `table`, `changelog_view`, `options`, `compute_updates`, `identifier_columns`, `net_changes` (all but `table` optional) | Creates a temporary view of the rows that changed. See [Changes](#changes). Returns `changelog_view`. | Experimental |
| `compute_table_stats` | `table`, `snapshot_id`, `columns`, `column_groups` (all but `table` optional) | Writes and registers a statistics file for the snapshot (default current). It sketches `columns` (default every primitive top-level column) and `column_groups` (`array('a,b', 'c,d')`). Returns `statistics_file`. | Experimental |
| `materialize_index` | `table`, `index_name`, `where`, `max_files`, `max_bytes`, `dry_run`, `verify` (first two required) | [Builds missing text indexes](#materializing-an-index) for a bounded batch of Parquet files. | Experimental |
| `rewrite_data_files` | `table`, `strategy`, `sort_order`, `options`, `where`, `files` (all but `table` optional) | Replaces data files of the current snapshot with files of the same rows, in one `replace` snapshot. See [`rewrite_data_files`](#rewrite_data_files). Returns `rewritten_data_files_count`, `added_data_files_count`, `rewritten_bytes_count`, `failed_data_files_count` (always 0) and `removed_delete_files_count`. | Experimental |
| `rewrite_position_delete_files` | `table`, `options`, `where` (all but `table` optional) | Replaces the position delete files of the current snapshot with few files of the same deletes, in one `replace` snapshot. See [`rewrite_position_delete_files`](#rewrite_position_delete_files). Returns `rewritten_delete_files_count`, `added_delete_files_count`, `rewritten_bytes_count`, `added_bytes_count`. | Experimental |
| `add_files` | `table`, `source_table`, `partition_filter`, `check_duplicate_files`, `parallelism` (first two required) | Lists existing Parquet files in the table, without moving or rewriting them. See [`add_files`](#add_files). Returns `added_files_count`, `changed_partition_count`. | Experimental |
| `rewrite_manifests` | `table`, `use_caching`, `spec_id`, `sort_by` (all but `table` optional) | Lists the files of the current snapshot in new manifests of about `commit.manifest.target-size-bytes`, ordered by their partitions, in one `replace` snapshot. It rewrites the manifests of the partition spec `spec_id` (default the table's current one) and orders by the partition fields `sort_by` first. Files keep their sequence numbers and row IDs. With nothing to improve, it adds no snapshot. `use_caching` has no effect. Returns `rewritten_manifests_count`, `added_manifests_count`. | Experimental |
| `register_table` | `table`, `metadata_file` | Creates `table` in the catalog from the metadata file of an Iceberg table in storage, such as one whose catalog entry was dropped. See [`register_table`](#register_table). Returns `current_snapshot_id`, `total_records_count`, `total_data_files_count`. | Experimental |
| `expire_snapshots` | `table`, `older_than`, `retain_last`, `max_concurrent_deletes`, `stream_results`, `snapshot_ids`, `clean_expired_metadata` (all but `table` optional) | Removes snapshots by Iceberg's retention rules, then deletes the files that only they reached. See [Snapshot expiry](#snapshot-expiry). Returns `deleted_data_files_count`, `deleted_position_delete_files_count`, `deleted_equality_delete_files_count`, `deleted_manifest_files_count`, `deleted_manifest_lists_count`, `deleted_statistics_files_count`. | Experimental |
| `remove_orphan_files` | `table`, `older_than`, `location`, `dry_run`, `equal_schemes`, `equal_authorities`, `prefix_mismatch_mode` (all but `table` optional) | Lists or deletes old files that no snapshot names. See [orphan file safety](#remove_orphan_files). | Experimental |

These procedures are Not implemented:

- `migrate`, `snapshot`, `compute_partition_stats` and `rewrite_table_path` are rejected.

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

On local, Glue and REST catalogs the default is to **delete** unreferenced files older than
`older_than` (3 days by default, and at least 3 days for any destructive sweep), matching
Spark's `remove_orphan_files` and Iceberg's
[orphan-file retention contract](https://iceberg.apache.org/docs/latest/maintenance/#delete-orphan-files):

- Every writer (including external engines) finishes publishing well within the 3-day cutoff.
  Lakeserve writers enforce a 1-day publish deadline from their first upload and never delete
  files owned by in-flight writes in the same process.
- No writer imports or revives an old unreferenced file path during a sweep.

On local catalogs, the sweep lists files and scans manifests without holding the publication
lock, acquires the lock only briefly to recheck the current head version (re-reading only
snapshots added since), and deletes with the lock released.

`dry_run => true` lists candidates without deleting them. `gc.enabled=false` disables the
procedure. Deletions are restricted to the table directory, not a separate data directory. Do
not share that directory or files with another table unless garbage collection is disabled
(`gc.enabled=false`).

### `add_files`

```sql
CALL system.add_files(
  table => 'db.events',
  source_table => '`parquet`.`s3://bucket/exports/events`',
  partition_filter => map('day', '2026-01-05'));
```

Lists the Parquet files of a directory in the table, in one `append` snapshot. Only their footers
are read: the files stay where they are and are not rewritten. `source_table` is `` `parquet` `` and
the directory, which must be in the table's store (the same bucket), or a Parquet table of a catalog.
Files whose names start with `_` or `.` are left out.

- A file without Iceberg field IDs is read by its column names. For that the table gets the property
  `schema.name-mapping.default`, unless it has one. A column that a file does not have is NULL.
- The table's partitions come from directories such as `day=2026-01-05`, so the table needs a
  partition spec of the same columns with the `identity` transform. `partition_filter` adds the files
  of some partitions only.
- The bounds in the files' footers are kept, so queries skip added files as they do others.
- A call that names a file which is already in the table fails, unless `check_duplicate_files` is
  `false`. `parallelism` (default 32) is how many footers are read at once.

The files belong to the table from then on: once no snapshot has them,
[snapshot expiry](#snapshot-expiry) **deletes** them. Do not add the files of another table that is
still in use.

### `register_table`

```sql
CALL glue.system.register_table(
  table => 'sales.orders',
  metadata_file => 's3://bucket/sales/orders/metadata/00042-5f0c.metadata.json');
```

The table continues from that file, whose last snapshot becomes the current one. Give the newest
file: an older one leaves out what was committed after it. The database must exist, and the table
must not. Glue, REST and in-memory catalogs can register tables. One in memory keeps only the
location of the table and reads the newest metadata file there. An `iceberg_local` catalog finds its
tables by their directories and refuses.

Do not register a table that another catalog still has. Commits through one are not seen by the
other, and its maintenance deletes files that the other still needs.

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

### `rewrite_position_delete_files`

```sql
CALL spark_catalog.system.rewrite_position_delete_files(
  table => 'events',
  options => map('min-input-files', '2'),
  where => 'day = 20261201');
```

Merge-on-read `DELETE`, `UPDATE` and `MERGE` leave small delete files, which every read of their
partition opens. The call replaces them, as Iceberg's Spark procedure does, and leaves data files
alone. To apply the deletes to the data as well, call [`rewrite_data_files`](#rewrite_data_files).

- Files are selected and grouped by partition with the sizing options of `rewrite_data_files`, from
  `target-file-size-bytes` to `max-concurrent-file-group-rewrites`. The target defaults to
  `write.delete.target-file-size-bytes`.
- `where` selects partitions. A condition on other columns selects them all.
- `write.delete.granularity` decides whether a new file holds the deletes of one data file (`file`,
  the default) or of a partition (`partition`).
- Deletes from data files that are no longer in the table are dropped.
- In format version 3, deletion vectors need no rewrite. The Parquet delete files of a table that
  was upgraded become deletion vectors, those of a partition all at once.
- Equality delete files stay as they are.
- If another commit replaces some of the files meanwhile, the call starts over, at most three times.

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
