# Automatic table maintenance

A coordinator can keep its Iceberg tables fast to read on its own: it merges the small data
files that frequent writes leave, expires old snapshots, which deletes the files that only they
reached, and rewrites manifests. `lakeserve start` has this on. A `lakeserve coordinator` has it
off unless `maintenance.enabled` is set. Workers never schedule maintenance. The feature is
Experimental; the Status column is defined in [README.md](README.md#status).

Maintenance calls the same [procedures](iceberg.md#procedures) that you can call by hand, so the
tables stay standard Iceberg tables and other engines read them as before.

## Which tables

`maintenance.catalogs` names the catalogs whose tables are maintained. Empty, the default, means
every `iceberg_local` catalog, such as `local` of `lakeserve start`.

| Table | Maintained |
|---|---|
| In a listed `iceberg_local` catalog | Yes, unless its table property `lakeserve.maintenance.enabled` is `false`. |
| In a listed catalog of another type | Only if its property `lakeserve.maintenance.enabled` is `true`. |
| In a catalog that is not listed | Never, whatever its property says. |
| Read by its path, or of another format | Never. |

```sql
ALTER TABLE events SET TBLPROPERTIES ('lakeserve.maintenance.enabled' = 'false');
```

A change of the property, a new table and a dropped table are picked up within
`maintenance.sweep_interval_ms` (a minute). Leave a table out when something else maintains it,
such as a catalog's table optimizer: two maintainers waste work and make each other's commits
fail.

## What runs

Each action is one procedure call in a session of the coordinator. It runs at the priority of
[background queries](capacity.md#background-queries), and on a cluster it is planned like any statement, so workers
read and write the files. A table runs one action at a time. While it runs, the table may run
one side pass beside it: a merge of small fresh files that the action does not read, in another
partition or of other sizes, so that a long rewrite does not let small files pile up behind it
(`maintenance.side_passes`). `maintenance.max_concurrent_jobs` (2) actions and side passes run
over all tables.

| Action | When | What it does |
|---|---|---|
| `rewrite_data_files` of the small files of one partition | The partition has 32 files below 1/16 of the table's target file size (`maintenance.l0_soft_files`), or such files add up to 1/16 of the target. | Merges them into one file. Files are merged with files of similar size, so a row is not rewritten each time a file arrives. |
| `rewrite_data_files` of the mid-size files of one partition | Files below 75% of the target add up to the target. | Merges them into files of the target size. |
| `rewrite_data_files` of a partition that went quiet | The partition got no new file for `maintenance.settle_after_secs` (10 minutes) and has small files left. | Merges what is left. |
| `rewrite_data_files` of files with many deletes | 30% of a file's rows are deleted (`maintenance.delete_ratio_percent`), or 8 delete files apply to it (`maintenance.delete_file_threshold`). | Writes the file without its deleted rows. |
| `expire_snapshots` | 100 snapshots can expire (`maintenance.soft_expirable_snapshots`). See [Snapshots that are kept](#snapshots-that-are-kept). | Removes them and deletes the files that only they reached. |
| `rewrite_manifests` | The table has 200 manifests and at least twice as many as their bytes need. | Rewrites them at `commit.manifest.target-size-bytes`. Commits merge manifests themselves, so this is rare. |

The target file size is the table's `write.target-file-size-bytes` (512 MiB). One rewrite reads
at most `maintenance.max_rewrite_files` (512) files and `maintenance.max_rewrite_bytes` (2 GiB). A
merge of small files reads at most 64 files and 256 MiB, so that it takes seconds however many
wait; the next merge starts as soon as it commits. A merge of a sorted table's files sorts them
on every core and writes sorted files of disjoint ranges of the sort order, as few as keep each
at twice the size below which files are merged.
A rewrite names its partition with a filter on the partition's source columns. For a partition
by `bucket`, by `truncate` of a string, or by a column of a type other than boolean, integer,
string, date or timestamp, it cannot, and one rewrite then covers the partitions that the rest of
the filter selects.

Maintenance never calls `remove_orphan_files`. See
[orphan file removal](iceberg.md#orphan-file-removal).

## Snapshots that are kept

- A table that sets `history.expire.max-snapshot-age-ms` keeps snapshots for that long, however
  many they are.
- Any other table keeps snapshots for 5 days (`maintenance.snapshot_max_age_secs`), but at most
  its newest 500 (`maintenance.max_snapshots`). A table that commits once a second would
  otherwise list 432,000 snapshots in every metadata file.
- No snapshot younger than 5 minutes is expired (`maintenance.snapshot_grace_secs`), so that a
  running query keeps its files.
- `history.expire.min-snapshots-to-keep`, branches and tags are kept as
  [`expire_snapshots`](iceberg.md#snapshot-expiry) keeps them.
- A table with `gc.enabled=false` keeps every snapshot.

Time travel to an expired snapshot fails. To keep more history for a table, set its
`history.expire.max-snapshot-age-ms`.

## What it costs

- **Disk.** A rewrite does not delete the files it replaces: the snapshots before it still read
  them. They are deleted when those snapshots expire. A table that is written all the time
  therefore holds its current files plus what was replaced within the snapshots it keeps: with
  the defaults, the last 500 to 600 commits, and at least the last 5 minutes.
- **Writes.** A row appended in a small file is written about three times in all: by its
  append, into a mid-size file and into a file of the target size.
- **CPU and memory.** Rewrites run on the background runtime, whose threads give way to short
  queries, and take memory from the same pool as queries.

## Writes during maintenance

Appends never conflict with maintenance. A rewrite that an `UPDATE`, `DELETE` or `MERGE`
overtakes commits nothing, deletes the files it wrote and is planned again from the new
snapshot. An `UPDATE`, `DELETE` or `MERGE` that a rewrite of the same files overtakes fails
as it does behind any concurrent writer, and can be run again. See
[consistency](consistency.md).

## Ingest

A table whose maintenance is far behind is under hard pressure: a partition with 128 small
files (`maintenance.hard_small_files`) or 8 target sizes of them, or 5,000 snapshots that can
expire. [Buffered ingest](ingest.md) then commits to that table less often, in larger commits
(`ingest.throttled_publish_interval_ms`, 4 seconds): each commit leaves one file per partition,
so fewer commits leave fewer files to merge, and rows still become visible within seconds. At
four times as many small files, snapshots or manifests the pressure is stop (bytes below full
size alone never stop ingest): ingest commits nothing to the table until
maintenance has caught up below it, while it keeps accepting rows into its journal. While the
work that would relieve the pressure is set aside, because it made no progress, the pressure
counts as soft and ingest commits again: maintenance that cannot catch up never holds ingest
back for good.

## Seeing what it does

`GET /v1/maintenance` on the [HTTP endpoint](http-api.md) returns the scheduler's state as JSON,
or `503` when maintenance is off:

```sh
curl -s http://127.0.0.1:15080/v1/maintenance
```

| Field | Meaning | Status |
|---|---|---|
| `catalogs` | The catalogs in scope. | Experimental |
| `running` | Tables whose state is being read or whose action runs. | Experimental |
| `counters` | The counters of the [metrics](monitoring.md#table-maintenance), all tables together. | Experimental |
| `tables[].table` | The table's name. | Experimental |
| `tables[].pressure` | `none`, `soft` (work is scheduled), `hard` (ingest commits less often) or `stop` (ingest commits nothing). | Experimental |
| `tables[].phase` | `idle`, `queued`, `running` or `backoff` (waiting after a failure). | Experimental |
| `tables[].debt` | The table at its last read: files and bytes per size tier (`l0`, `l1`, `l2`), delete files, snapshots, snapshots that can expire, manifests. | Experimental |
| `tables[].last_error`, `consecutive_failures` | The last failure, if the table is failing. | Experimental |
| `tables[].recent_runs` | The last 8 actions, newest first: the `statement` that ran, its `reason`, whether it was a `side` pass, when it started, how long it took, its `result` (`done`, `no_progress`, `conflict`, `failed`) and what the procedure returned. | Experimental |
| `tables[].counters` | Counters of the table since the server started. `write_amplification` is bytes written per byte appended. | Experimental |

Nothing is kept between runs of a server: at a start, the scheduler reads every table in scope
and works off what it finds.

## Turning it off

- For a server: `maintenance.enabled = false`, or `LAKESERVE_MAINTENANCE__ENABLED=false`.
- For a table: `'lakeserve.maintenance.enabled' = 'false'`.

The procedures keep working when called by hand.

## Stopping

A stopping server starts no new action and gives a running one
`maintenance.shutdown_grace_secs` (5) from the signal to commit, while the sessions have their
own grace. An action that takes longer is stopped like a
cancelled statement: it deletes the files it wrote and leaves the table as it was. Allow for
this time before the service manager kills the server.

Every setting is listed under [Maintenance](configuration.md#maintenance).
