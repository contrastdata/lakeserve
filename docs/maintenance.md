# Automatic table maintenance

A coordinator can keep its Iceberg tables fast to read on its own: it compacts small data files,
rewrites files with accumulated deletes, and expires old snapshots (deleting storage files no
remaining snapshot reaches). `lakeserve start` has this on. A `lakeserve coordinator` has it off
unless `maintenance.enabled` is set. Workers never schedule maintenance. The feature is
Experimental; the Status column is defined in [README.md](README.md#status).

Maintenance uses the same Iceberg rewrite and snapshot-expiry engine behind `rewrite_data_files`
and `expire_snapshots`, so tables stay standard Iceberg tables that other engines read as before.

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

Commits from this server trigger immediate assessment; new tables, dropped tables, and external
changes are also discovered periodically every 5 minutes. Leave a table out when another tool
maintains it (such as a catalog's table optimizer) so two maintainers do not compete.

## What runs

Each action executes directly through a background coordinator session at
[background query](capacity.md#background-queries) priority (and uses cluster workers when
clustered). A table runs at most one action at a time, and `maintenance.max_concurrent_jobs` (2)
limits concurrent actions across all tables.

| Action | When | What it does |
|---|---|---|
| L0 compaction (`compact_l0`) | A partition has >= 32 files below 1/16 of `write.target-file-size-bytes`, or >= 2 such files totaling >= 1/16 of target. | Merges up to 64 similar-size small files without sorting. |
| Delete cleanup (`compact_deletes`) | A data file has >= 30% deleted rows or >= 8 delete files applying to it, or >= 8 dangling delete files exist. | Rewrites affected files and drops dangling deletes. |
| L1 compaction (`compact_l1`) | A partition has >= 2 mid-size files (< 75% of target) totaling >= target size. | Merges them into target-sized files, sorting if the table defines a default sort order. |
| Snapshot expiry (`expire_snapshots`) | Snapshots exceed age or `maintenance.max_snapshots`. | Expires snapshots and deletes files no remaining snapshot reaches. |

## Snapshots that are kept

- A table's `history.expire.max-snapshot-age-ms` overrides `maintenance.snapshot_max_age_secs`
  (default 5 days).
- `maintenance.max_snapshots` (default 500) caps snapshot count on busy tables while protecting
  snapshots newer than a 5-minute grace window (capped by the table's max age).
- `history.expire.min-snapshots-to-keep`, branches, and tags are preserved using Iceberg's
  `expire_snapshots` retention rules.
- A table with `gc.enabled=false` keeps every snapshot.

## Ingest backpressure

When a table's file, delete, snapshot, or manifest debt passes hard thresholds, maintenance raises
`hard` pressure and [buffered ingest](ingest.md) throttles commits into fewer, larger appends
(every 4 seconds or 128 MiB). At extreme debt (`stop` pressure), ingest pauses commits for that
table while continuing to journal incoming rows up to `ingest.max_journal_bytes`.

## Seeing what it does

`GET /v1/maintenance` on the [HTTP endpoint](http-api.md) returns JSON with `enabled`, `catalogs`,
`running`, and per-table `tables` (`table`, `pressure`, `running`, `debt`, `consecutive_failures`,
`last_error`):

```sh
curl -s http://127.0.0.1:15080/v1/maintenance
```

## Stopping

A stopping server starts no new action and gives running actions up to
`maintenance.shutdown_grace_secs` (5) to commit before cancelling them.

Every setting is listed under [Maintenance](configuration.md#maintenance).
