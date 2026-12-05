# Maintenance fuzz

A model-based fuzz of the Iceberg maintenance procedures (`rewrite_data_files`, `rewrite_manifests`,
`expire_snapshots`, `remove_orphan_files`) on a real `lakeserve start`: after whatever random
history, every snapshot the procedures were to keep still returns the rows it had, to Lakeserve and
to other Iceberg readers, and the files they were to delete are gone and no others.

| File | Holds |
|---|---|
| `fuzz.py` | one run of a seed: the server, the steps, the checks, replay and shrinking |
| `run.py` | many seeds at three sizes, a few at once, with a record of each |
| `model.py` | the oracle: what each row holds, as SQL and as Arrow, and the comparison |
| `metadata.py` | the table's metadata read from its directory, the Iceberg rules it must keep, and Iceberg's snapshot retention |
| `readers.py` | pyiceberg and DuckDB reading the warehouse directory |
| `test_model.py` | the oracle against itself (`pytest`) |

## The model

A row is its `id` and the stamp `v` of the statement that last wrote it; every other column is a
function of the two, written once as SQL, which Lakeserve evaluates when it writes, and once with
numpy and pyarrow, which the checks compare with what a reader returns. A column added later is null
in rows written before it. So the model of a snapshot is one small integer per id and a list of
columns, at 50 million rows as at 50, and a comparison is of every column of every row: no counts or
checksums. The columns are `int`, `bigint`, `float`, `double`, `decimal`, `string`, `timestamp`,
`timestamp_ntz`, `date`, `binary`, `boolean`, `struct`, `array`, `map` and, in version 3 tables of the
small size, `variant`, most with nulls.

## Steps

A run creates tables of random shape (format version 2 or 3; unpartitioned or by identity, `days`,
`months`, `years`, `bucket`, `truncate`, one field or two; a sort order or none; copy-on-write or
merge-on-read per command; small file and manifest targets, metadata log limits and expiry
properties) and then applies steps, each to one table:

- `INSERT`, `DELETE`, `UPDATE`, `MERGE` (with matched update, matched delete and insert clauses);
- `ALTER TABLE`: add (also into a struct and `AFTER`), drop, rename and move columns, promote
  `int`, `float` and `decimal`; add and drop partition fields; sort orders; write modes and other
  properties; the upgrade to format version 3;
- tags and branches with retention clauses, replaced, dropped and fast-forwarded;
  `rollback_to_snapshot` and `set_current_snapshot`;
- `rewrite_data_files` with random valid arguments: both strategies, `sort_order`, `where`, the size
  options, the delete thresholds, `remove-dangling-deletes` and the `lakeserve.input-*` range;
- `rewrite_manifests`, also of an older partition spec;
- `expire_snapshots` with `older_than` at, before and after a snapshot's time, `retain_last`,
  `snapshot_ids` (sometimes a branch's or tag's, which must be refused) and the other arguments;
- `remove_orphan_files`, as a dry run and for real, on the table or one directory of it, with files
  planted in visible and hidden directories and, to pass the 24 hour limit, every file's
  modification time set four days back;
- `compute_table_stats`, so that expiry has statistics files to keep or delete;
- a restart of the server, by a clean stop or `kill -9`, and a `kill -9` at a random moment of a
  procedure or a write;
- a race: a write in one session while a procedure runs in another.

## Checks

After every step, main is exported through Lakeserve (`INSERT OVERWRITE DIRECTORY`: `/v1/query`
returns at most 10,000 rows) and compared with the model, and filtered aggregates are compared, which
read through file bounds and partition values. After every step that should not change data, so are
the snapshots, branches and tags the model expects to remain, by time travel, and the metadata:

- every file a snapshot names exists, with the size its manifest says; no data file is live in two
  manifests of a snapshot, no delete file twice;
- sequence numbers: a file's is not after its snapshot's, a manifest's least is not above its files',
  snapshots have distinct ones, after their parents';
- a position delete or deletion vector applies to the file it names (same partition, not an older
  sequence number, positions the file has), a file has one deletion vector at most, and the data
  files' records less the deleted positions are the model's row count;
- version 3: row id ranges of a snapshot's files are apart and below `next-row-id`; and from the data
  files themselves, after every step of the small size, row ids are unique, a row that the step did
  not write keeps its row id and last-updated sequence number (through rewrites and other rows'
  changes), and a row that an `UPDATE` or `MERGE` wrote again keeps its row id and has a later
  sequence number;
- after a `rewrite_data_files`: its counts are the files that left and came, nothing outside the input
  size range was rewritten, `rewrite-all` leaves no old data file, and no position delete file or
  deletion vector that names a replaced file remains;
- after an `expire_snapshots`: the snapshots, branches and tags that remain are those that Iceberg's
  rules keep (`metadata.retained`, after `RemoveSnapshots` of the reference implementation), every
  file that only expired snapshots reached is gone, no other file is, and the counts add up;
- after a `remove_orphan_files`: it returned exactly the old, visible files that the metadata does not
  name, deleted them unless it was a dry run, and nothing else; and at the end of a run, after an
  expiry and an orphan removal with every file old enough, nothing unnamed remains;
- after a kill: the statement took effect whole or not at all, and every retained snapshot reads.

Every few steps, and twice at the end, pyiceberg and DuckDB's iceberg extension read main and some
snapshots from the table's metadata file in the warehouse directory, and their rows are compared
with the model in the same way; pyiceberg's branches and tags and DuckDB's snapshot list are compared
with the metadata. Spark is not used.

What is sampled: when a table has more snapshots than a size checks at once (30, 3, 1), a random
subset is read by time travel after each step, twice as many when the other readers read too, and
at the end all of them (`large`: 6). Above a size's row
limit (4 million at `medium`, always at `large`), a time travel read exports `id` and `v` only, which
are compared with the model exactly, and Lakeserve itself counts the rows whose other columns are not
what the two give (maps and variants are skipped there); main is compared in full by all three
readers at the independent checks.

## Running

It needs a `lakeserve` binary and [uv](https://docs.astral.sh/uv/), and DuckDB downloads its iceberg
extension once. One seed:

```
uv run --with-requirements bench/verify/maintenance/requirements.txt \
  bench/verify/maintenance/fuzz.py target/fast-release/lakeserve --size small --seed 7
```

A failure prints the check, the seed, the step and a command that replays the run up to that step,
and leaves the data directory (`--data DIR`, else a temporary one) with `steps.log`, every statement
in order, and `server/server.log`. Step N draws from a generator seeded by the seed and N alone, so
`--skip 3,7-9` replays the run without those steps, and `--shrink` searches for a shorter run that fails
the same check at the same step (by halving, within `--shrink-budget` seconds) and prints its command.
Kills and races depend on timing: their replay takes the same decisions and may not fail again.
`--avoid KINDS` leaves out kinds of step (`race`, `kill`, ...) or the `where` argument, for a known
failure that would hide others.

A campaign, here an hour with two small workers and one each of the others:

```
uv run --with-requirements bench/verify/maintenance/requirements.txt \
  bench/verify/maintenance/run.py target/fast-release/lakeserve --out /tmp/maintenance \
  --data /scratch/maintenance --minutes 60 --small 2 --medium 1 --large 1
```

| Size | Tables | Rows | Steps |
|---|---|---|---|
| `small` | 2 | thousands, in inserts of 1 to 3,000 | 160 |
| `medium` | 1 | millions, in inserts of 150,000 to 900,000 | 36 |
| `large` | 1 | 50 million loaded in 25 inserts into 8 partitions, then more | 12 |

A server takes 6, 10 and 20 GiB of memory at most (`memory.limit`) and runs at a lower priority.

## Not covered

Equality deletes (no SQL engine writes them), writes by other engines between Lakeserve's, object
stores (the warehouse is a local directory), REST and Glue catalogs, `zorder`, `uuid`, `fixed`, `time`
and nanosecond timestamps, tables with encryption keys or `gc.enabled=false`, and more than one
writer at a time besides the race step.

Two things the suite steps around, which are Lakeserve's to fix:

- `UPDATE` and `MERGE` cannot write a variant computed from a row (`Unsupported CAST from
  Struct(...)`). A variant column is therefore written by `INSERT` alone, its value a function of
  the row's id, never added by `ALTER TABLE`, and a table with one gets no `MERGE` that inserts.
- With `write.delete.granularity=partition`, a position delete file names no data file in the
  metadata, so `rewrite_data_files` leaves it when it replaces the files whose rows it deletes
  (as Iceberg's does), and `remove-dangling-deletes` does not take it either, since the new files
  keep the sequence number of the snapshot that was read. Reads are right, and the file goes
  when the partition is rewritten again after a later commit with `remove-dangling-deletes`. A run
  notes how often it saw this.
