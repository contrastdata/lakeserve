# Write suite

`run.py` checks that Lakeserve writes Iceberg tables as Spark does. Each scenario in
`scenarios.py` runs the same statements on two copies of a table: Spark writes one, Lakeserve
the other, after Spark has set both up alike. Then it compares the copies:

| Check | What it compares |
|---|---|
| `contents` | Spark reading Lakeserve's copy against Spark reading its own |
| `read-spark`, `read-own` | Lakeserve reading Spark's copy, and its own, against Spark |
| `ryw` | Lakeserve reading its copy right after each of its writes |
| `statement`, `error`, `error-class` | a statement fails on one engine only; the error classes differ |
| `result` | the rows a statement returns (procedures), where they are deterministic |
| `format-version`, `schema`, `spec`, `sort-order`, `properties`, `refs`, `exists` | the tables' metadata (field ids, transforms, refs by ordinal) |
| `summary.*` | the snapshots the statements added: count, operation, row counters; file counters as zero or not; standard keys present |
| `files.*`, `partitions`, `metrics`, `metrics.nan` | kinds of data and delete files, sort order ids, files outside the table location, per-partition record counts, column metrics present |
| `statistics` | the statistics files' framing and sketches; distinct counts against Spark's statistics, or, for those only Lakeserve's writes keep, against `count(DISTINCT)` of the snapshot |
| `parquet.footer` | a sampled footer could not be read; reports the engine, file kind, path and error, and still compares the readable samples |
| `parquet.types`, `parquet.field-ids`, `parquet.codec` | the sampled files' Parquet schemas: repetition, physical and logical types, field ids, codec |
| `lineage` | v3 row lineage: row ids unique and kept by updates, sequence numbers |
| `spark` | Spark did not do what the scenario expects of it: a suite bug |

File and row-group layout may differ; nothing compared depends on it. A scenario is `PASS`,
`FAIL`, `XFAIL` (expected, with a reason in `scenarios.py`), `XPASS` (expected to fail but
passed: remove the mark) or `ERROR` (the setup or the harness failed). Checks in `KNOWN` fail
across the matrix for one reason each; they are counted in the summary and do not fail a
scenario. The exit status is 1 on any `FAIL` or `ERROR`.

## Running

It needs a Lakeserve server and a Spark Connect reference (`../spark-connect.sh`) on the same
Glue catalog, Python with pyspark and pyarrow, and the AWS CLI for credentials. Lakeserve reaches
Glue as the Spark reference does, through a `glue` catalog (`ci/glue-catalog.env`): Glue's
Iceberg REST endpoint cannot create a table with its first snapshot, rename a table or keep the
case of column names. `WAREHOUSE` and `AWS_REGION` name the Glue catalog, as for
`ci/glue-catalog.env`:

```
python bench/verify/writes/run.py --lakeserve sc://localhost:15002 \
  --spark sc://localhost:15003 --database lakeserve_w_<name> --out /tmp/writes
```

For a cluster, start `ci/mini-cluster.sh BINARY` and pass `--lakeserve sc://127.0.0.1:15022
--mode cluster`. The suite creates the database, its fixtures and two tables per scenario, and
drops them with `DROP TABLE ... PURGE` and the files left under the database's prefix in the
warehouse at the end; `--keep` keeps them. It refuses the shared databases.

Options: `--only REGEX` selects scenarios, `--list` lists them, `--jobs N` runs N at once (6
take about 8 minutes for the whole matrix), `--timeout S` bounds each statement,
`--scenario-timeout S` ends a run in which no scenario finishes for S seconds (printing every
thread's stack; `kill -USR1` prints them at any time), `--staleness S` is how long Lakeserve may
take to see Spark's commits, `--out PREFIX` writes `PREFIX.csv`, `PREFIX.json` (every check's
details and each statement's outcome on both engines), `PREFIX.jsonl` (the same, as scenarios
finish) and `PREFIX.txt` (the summary).

## Adding a scenario

Add it to `scenarios.py` with `add(Scenario(...))`: a name `group/case`, Spark's `setup`
statements and the `steps` both engines run (SQL with `{t}`, `{u}`, `{db}`, `{src}`, `{more}`,
`{types}`, `{location}`, or a function of the session and the context). A step that Spark
rejects names Spark's error class in `Step(..., error=...)`. Mark what fails today with `xfail`
and a reason that names the gap.

## Not covered

`remove_orphan_files` (covered by the maintenance integration tests), setting column defaults
(Spark rejects it on Iceberg; the `defaults/` scenarios add them through the REST catalog instead),
nanosecond timestamps (Spark cannot read them), geometry and geography,
equality deletes (no SQL engine writes them) and streaming writes. Concurrent writers, a write
whose server is killed, `DROP TABLE ... PURGE` and renames are checked by `../lifecycle.py`.
