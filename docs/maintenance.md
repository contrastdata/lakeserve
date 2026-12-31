# Background table maintenance

A coordinator can maintain the Iceberg tables it writes on its own: it merges their small data
files, rewrites the files that many deletes apply to, expires old snapshots and keeps the
tables' statistics current, so that nobody needs to call `rewrite_data_files`,
`expire_snapshots` or `ANALYZE`. `lakeserve start` turns it on for its `local` catalog. A
`lakeserve coordinator` has it off unless `maintenance.enabled` is set, and workers never
maintain tables. The feature is Experimental; the Status column is defined in
[README.md](README.md#status).

Each action is the SQL procedure that does the same by hand, run in a session of the server's
own: [`rewrite_data_files`](iceberg.md#rewrite_data_files),
[`expire_snapshots`](iceberg.md#snapshot-expiry), [`remove_orphan_files`](iceberg.md#remove_orphan_files)
and `compute_table_stats`. Tables stay
ordinary Iceberg tables that other engines read and write as before, and a compacted file is
written as an insert writes one: with the table's write properties, sort order, column bounds and
Bloom filters.

Compaction builds [text indexes](iceberg.md#text-indexes) for declared
columns on its output files unless `iceberg.text_indexes = false`. The
service never starts a historical backfill. Use
[`MATERIALIZE INDEX`](iceberg.md#materializing-an-index) to cover existing
files in batches.

## Which tables

A table is maintained when its table property `lakeserve.maintenance.enabled` is `true` and it
is in a catalog of `maintenance.catalogs`. Empty, the default, means every `iceberg_local`
catalog. A catalog entry of type `iceberg_local` can set properties for the tables it creates
with `table_defaults`; `lakeserve start` sets `lakeserve.maintenance.enabled = true` there, so its
new tables are maintained and its existing ones are not.

```toml
[maintenance]
enabled = true

[catalog]
list = [
  { name = "local", type = "iceberg_local", warehouse = "/data/warehouse", table_defaults = { "lakeserve.maintenance.enabled" = "true" } },
]
```

A new maintained table also gets `write.metadata.delete-after-commit.enabled = true` unless its
statement sets it, so that its commits do not leave metadata files behind without bound.

```sql
CREATE TABLE events (id BIGINT, day INT) USING iceberg PARTITIONED BY (day)
  TBLPROPERTIES ('lakeserve.maintenance.enabled' = 'false');            -- left alone
ALTER TABLE logs SET TBLPROPERTIES ('lakeserve.maintenance.enabled' = 'true');  -- maintained
```

Leave a table out when another tool maintains it, such as a catalog's table optimizer. Two
Lakeserve servers may maintain one table: their commits conflict at worst, and the one that loses
deletes the files it wrote and tries again later.

## When it looks at a table

The service reads table metadata to learn of changes. Every 60 seconds it lists the
catalogs for maintained tables. It compares each table's current snapshot with the last one it
saw, every 2 seconds for a table that changed recently and up to every 60 seconds for one that
has not changed for a while. When the snapshot moved, it reads only the manifests added since,
and the whole table again when its counts are not cached, its size threshold changed, or the
snapshot it saw is no longer in the table's history. The cache starts empty, keeps at most 256
tables, and forgets tables not checked for an hour. A refresh shares the partition index with
the previous count and copies only the changed partitions and their paths through the index.
If overlapping catalog reads return different versions, the late reader
checks the head again before changing the cache.

A server that has just started waits `maintenance.startup_delay_secs` (60) before its first look,
so that a compaction does not compete with the first queries, which read their data from storage.
A server that never runs that long compacts only the tables that inserts put under pressure.

When an insert sees enough small files to slow or refuse writes, it also schedules a check
of that table on the next maintenance tick (every 500 ms). A newly created table can get
this check before the next catalog listing. Only maintained tables in the configured catalogs
qualify. Repeated signals for a snapshot share a check. The service still observes concurrency
limits and retry delays, and checks the current table before choosing a rewrite.
When ready tables have the same priority, the scheduler checks the least recently
scheduled tables first. This lets several busy tables share a maintenance slot even
when a compaction leaves its table ready for more work.

## What runs

A table runs one action at a time, and `maintenance.concurrency` (2) limits the actions running
over all tables. Actions run as [background queries](capacity.md#background-queries).

| Action | When | What it does |
|---|---|---|
| Compaction | A partition has a run of unfinished files worth merging (below). | `rewrite_data_files` of exactly those files, with `strategy => 'sort'` when the table has a sort order. |
| Reclustering | An idle, sorted table has overlapping finished files under repeated selective reads. | `rewrite_data_files` of one group with `strategy => 'sort'` and one ordered output stream. |
| Delete clean-up | A partition has `delete-files` (16) delete files, or they delete `delete-ratio` (30%) of its rows; at most every `delete-min-interval-ms` (10 minutes). | `rewrite_data_files` with Iceberg's delete thresholds and `remove-dangling-deletes`. |
| Snapshot expiry | The table holds a tenth more snapshots than `max-snapshots` (500), or a snapshot is older than `history.expire.max-snapshot-age-ms` (5 days, checked hourly). Never with `gc.enabled=false`. | `expire_snapshots`, down to `max-snapshots` snapshots when the count asks. Iceberg's retention rules, branches and tags hold. |
| Statistics | The table has rows and no statistics, or row-level changes and appends since its statistics reach `stats-changed-ratio` (10%) of its rows; at most every `stats-min-interval-ms` (5 minutes). | `compute_table_stats` of the current snapshot. |
| Orphan check | Once per day per table, including idle tables, unless `gc.enabled=false`. First run after startup is spread randomly across the interval; compaction of tables that need it takes priority. Override with `lakeserve.maintenance.orphan-interval-ms`. | `remove_orphan_files` deletes unreferenced files older than three days on local, Glue and REST catalogs (under Iceberg's standard orphan-retention contract). `lakeserve_maintenance_orphan_candidates_total`, `lakeserve_maintenance_orphan_bytes_found_total` and `lakeserve_maintenance_orphan_bytes_deleted_total` track what sweeps find and reclaim. Failed checks also wait for the interval. |

A partition under pressure (below) is compacted before anything else of its table.

Refreshing statistics replaces entries in metadata without deleting the superseded Puffin
files. An expiry being prepared by another server may still carry a file to a kept snapshot.
On REST, expiry makes a fresh copy before submitting the metadata update; garbage collection
of the old path cannot invalidate a delayed commit. If the source is unavailable in the
table's store, expiry fails before committing. Catalogs that can require the exact base
metadata file carry the original path without a copy.
Snapshot expiry collects files named by expired snapshots, not all past versions of table
metadata. A superseded Puffin no longer listed by any snapshot is a candidate for
`remove_orphan_files` after its `older_than` cutoff, subject to the catalog's deletion policy.

An append planned before a column group was adopted counts its rows as unreflected if it
could not update that group's sketch.

A standalone `CREATE TABLE` that has to upload metadata before registering the table
writes it under `metadata/lakeserve-create/`. The catalog uses the exact file URI;
schema-less registration by directory only considers immediate children of `metadata/`,
so it cannot adopt another creator's pending file.

A first `CREATE TABLE` can be killed after writing that JSON but before the catalog
records the table. A successful retry at the same location puts that file
within the table's orphan sweep: it can be reclaimed after the age cutoff under the
[usual catalog deletion policy](iceberg.md#remove_orphan_files). CREATE itself doesn't
delete old metadata just because a table name is absent; another table could use the
same location. If no table is ever created there again, one small metadata file remains
per interrupted attempt. It affects storage use, not table correctness.

### Compaction

A data file is unfinished while it is smaller than `min-file-size-bytes`, by default 75% of
`write.target-file-size-bytes`. The target defaults to 512 MiB, or 128 MiB when building
[text indexes](iceberg.md#text-indexes). In that case files of 96 MiB or more are finished
by default. Compaction and insert pressure use the same threshold.
Within a partition, the service picks the run of consecutive unfinished files, oldest first, that
removes the most files for the bytes it rewrites, as ClickHouse's merge selector does:

- A run is weighed as its bytes plus `file-cost-bytes` (4 MiB) per file, so that tiny files are
  neither free to keep nor free to merge.
- It may be merged only if that weight is at least `base` (8) times its largest file's, so that
  each byte is rewritten few times. Many unfinished files (`urgent-files-from` 16 to
  `urgent-files-to` 64) or a youngest file that has waited (`urgent-age-from-ms` 10 seconds to
  `urgent-age-to-ms` 1 hour) lower the base linearly towards `min-base` (2).
- A partition with no append for `idle-after-ms` (1 hour) may merge any run, so a partition that
  stops receiving writes converges to few files. When all its unfinished files fit the run
  limits and their total size is at most `min-file-size-bytes`, the service
  selects them together. A partial merge would leave a small file for another pass.
- A run reads at most `max-files-per-compaction` (100) files and `max-bytes-per-compaction`
  (4 GiB). One compaction takes the best run of several partitions within that size, so a table
  whose inserts each write to many partitions is kept up with.

A table of 1,024 partitions holding one small file each has nothing to merge, and is under no
pressure.

The sequence order above is among unfinished files. A finished file between two inputs stays in
place: the rewrite reads each input with its applicable deletes and gives the output the starting
snapshot's data sequence number. An old equality delete is not reapplied to a later insert.

### Reclustering

Eight sorted files can each span the entire customer ID range. A lookup then opens
all eight files. An ordered merge can put most IDs in just one file, even when
there are still eight files. It costs a rewrite and can make filters on other
columns more expensive.

On a maintained table the service considers this only after the current snapshot
has been idle for `idle-after-ms` and all other actions have caught up. It skips
snapshots with delete manifests. The existing file and byte caps apply. The
service sorts one group from one partition, using a single writer so that parallel
sorts merge in order. Equal keys can still straddle file boundaries. The action is
called `recluster` in status and included in the compaction counters. It creates
no insert pressure.

The scan planner observes point and narrow range predicates on the first field
of the declared sort order. It uses identity transforms with integer or temporal
bounds. A range must be inside each file's bounds and span at most an eighth of
its interval. The planner samples up to 16 candidate files and remembers one
group per cached snapshot. At least eight finished Parquet files in the current
spec and sort order must share at least half their combined key span.

The planner estimates matches from the fraction of each key interval covered.
It counts only lookups expected to fit in one default execution batch (8,192
rows) across the sample. This protects parallel reads of broader ranges. The
estimate assumes uniform keys, so skew can still make a lookup expensive.

Only a move to a different part of the key interval counts after the first
lookup. The planner distinguishes 64 regions and stores no query literals.
It requires 256 qualifying plans per row group, 32,768 rows or
`file-cost-bytes` of file size, using the largest of those counts across the
inputs. A zero file cost disables reclustering. Full scans and competing
filters discount 16 plans each. The cost estimate assumes a similar read mix
will continue. It cannot guarantee that the rewrite will pay for itself.

Plan reuse and streaming scans can leave some reads uncounted. Observations
belong to the cached snapshot. A new snapshot starts without them, and cache
eviction can discard them. The service does not keep snapshots alive to check
for overlap.

Set `lakeserve.maintenance.recluster` to `false` to keep size-based compaction
without this extra work.

### Pressure

Pressure is counted per partition, from the unfinished files that a compaction could merge:

| Level | Mergeable files of one partition | Meaning |
|---|---|---|
| `compact` | more than `urgent-files-from` (16) | Its compaction runs before the table's other actions. |
| `slow` | `slow-inserts-files` (150) | Inserts should wait up to `slow-inserts-max-delay-ms` (2 seconds) longer between commits. |
| `reject` | `reject-inserts-files` (300) | Inserts should be rejected, to be retried after `reject-retry-after-ms` (10 seconds). |

Buffered inserts refresh the file counts in the background when a table's pressure is unknown
(accepting the insert rather than blocking on a manifest scan) and recheck the backlog before
accepting rows when the last known pressure was `reject`. The insert path keeps at most
256 last-known pressures and forgets those idle for an hour, independently of the scheduler.

## Table properties

Every number above is the server's default policy, which a maintained table can override with
the table property `lakeserve.maintenance.<name>`. A value that does not parse keeps the
default.

| Property | Default | Meaning |
|---|---|---|
| `lakeserve.maintenance.enabled` | unset | `true` to maintain the table. |
| `lakeserve.maintenance.min-file-size-bytes` | 75% of the target | Size from which a data file is finished. |
| `lakeserve.maintenance.recluster` | `true` | Let repeated selective reads trigger an ordered merge of overlapping finished files. |
| `lakeserve.maintenance.max-files-per-compaction` | `100` | Most files one compaction reads; at least 2. |
| `lakeserve.maintenance.max-bytes-per-compaction` | `4294967296` | Most bytes one compaction reads. |
| `lakeserve.maintenance.base` | `8` | How much larger than its largest file a run must be to merge. |
| `lakeserve.maintenance.min-base` | `2` | The base that urgency lowers it to. |
| `lakeserve.maintenance.file-cost-bytes` | `4194304` | Bytes added to each file when runs are weighed. |
| `lakeserve.maintenance.urgent-files-from`, `-to` | `16`, `64` | Unfinished files of a partition over which the base falls. |
| `lakeserve.maintenance.urgent-age-from-ms`, `-to-ms` | `10000`, `3600000` | Ages of a run's youngest file over which the base falls. |
| `lakeserve.maintenance.idle-after-ms` | `3600000` | Time without an append after which any run of a partition may merge. |
| `lakeserve.maintenance.slow-inserts-files` | `150` | Mergeable files of a partition for `slow` pressure. |
| `lakeserve.maintenance.reject-inserts-files` | `300` | Mergeable files of a partition for `reject` pressure. |
| `lakeserve.maintenance.slow-inserts-max-delay-ms` | `2000` | Longest wait `slow` pressure adds between insert commits. |
| `lakeserve.maintenance.reject-retry-after-ms` | `10000` | Retry hint of a rejected insert. |
| `lakeserve.maintenance.max-snapshots` | `500` | Snapshots kept however young they are. |
| `lakeserve.maintenance.expire-interval-ms` | `3600000` | Least time between expiries by age. |
| `lakeserve.maintenance.orphan-interval-ms` | `86400000` | Least time between checks for orphan files. |
| `lakeserve.maintenance.stats-changed-ratio` | `0.1` | Share of rows changed since the statistics that has them computed again. |
| `lakeserve.maintenance.stats-min-interval-ms` | `300000` | Least time between two computations of statistics. |
| `lakeserve.maintenance.delete-files` | `16` | Delete files of a partition that have its files rewritten. |
| `lakeserve.maintenance.delete-ratio` | `0.3` | Share of a partition's rows deleted that has its files rewritten. |
| `lakeserve.maintenance.delete-min-interval-ms` | `600000` | Least time between two delete clean-ups. |

Iceberg's `write.target-file-size-bytes`, `history.expire.max-snapshot-age-ms`,
`history.expire.min-snapshots-to-keep` and `gc.enabled` apply as they do to the procedures.

## Seeing what it does

`GET /v1/maintenance` on the [HTTP endpoint](http-api.md) returns the service's status as JSON:
`enabled`, `catalogs`, `running` and, for each maintained table, `table`, `snapshot_id`,
`running` (the action running, if any), `backlog` (its partitions, data files, unfinished and
mergeable files, the most mergeable files of one partition, `pressure`, snapshots, delete files
and whether its statistics are stale), `next`, `consecutive_failures` and `last_error`.

```sh
curl -s http://127.0.0.1:15080/v1/maintenance
```

The [metrics endpoint](monitoring.md#table-maintenance) counts what it did. Its log lines come
from `lakeserve_maintenance_service`.

## Failures, conflicts and stopping

- A commit that loses to another commit of the table is tried again 2 seconds later, planned
  afresh. Other failures wait 5 seconds, doubling up to 5 minutes, and show in `last_error`.
- Cancellation does not roll back a commit that already reached the catalog. See
  [commit state unknown](consistency.md) for commits whose outcome cannot be confirmed.
  Cancelling a statistics computation before publication removes its uploaded statistics file.
- A stopping server starts no new action and gives running ones up to
  `maintenance.shutdown_grace_secs` (5) to finish, counted from the signal, then cancels them.
- The service keeps nothing that a restart needs: it rebuilds what it knows from table metadata.
  A server killed during a compaction leaves the table at its last commit, plus the files that
  compaction had written. A local sweep removes abandoned uploads after the retention period;
  an ordinary remote sweep reports them without deleting them.

Every setting is listed under [Maintenance](configuration.md#maintenance).
