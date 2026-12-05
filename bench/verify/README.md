# Validation suites

Each suite runs against a Lakeserve server over Spark Connect and exits non-zero on a failure,
so that a scheduler (cron, CI) can run them on fixed hardware after every change to `main`.

| Suite | Checks | Needs |
|---|---|---|
| `compare.py SUITE` | TPC-H, TPC-DS and ClickBench answers equal Spark's | Spark Connect reference (`spark-connect.sh`) |
| `fuzz.py [N] [SEED]` | generated queries answer as Spark does, over TPC-H, TPC-DS or a table of edge values (`DATASET`), each in a random session time zone | Spark Connect reference, TPC-H SF1, TPC-DS SF1 |
| `join_fuzz.py [N] [SEED] [--start INDEX]` | exact ordered rows and column types across multiple sales channels, returns, grouping sets and windows | Spark Connect reference, TPC-DS SF1 |
| `variants.py [VARIANT...]` | the fuzzers' queries and a benchmark suite answer the same, and in time, on a one-node server and on servers pinned to each way a query may plan or run: without the history, without the joins it observed, with all of it, without shared subplans, fanned out over workers | the binary (`BINARY`), a local warehouse (`MODES_WAREHOUSE`), TPC-DS SF1 |
| `cases.py check` | the gold-data cases of `lakeserve-spark-connect` (function examples, statements, expressions, types) behave as Spark 4.2.1's recorded outcomes in `cases/spark-reference.json`; `cases.py record` re-records them on Spark 4.2.1 (port 15004) | Spark 4.2.1 for `record` only |
| `approx.py` | `approx_percentile` by default (t-digest) and with `spark.lakeserve.sql.exactSparkCompatibility`: small groups answer as Spark's, larger ones within the rank error, over TPC-H and the edge table | Spark Connect reference, TPC-H SF1 |
| `tuple.py` | the tuple sketch functions build, combine and read sketches as Spark's, and each engine reads the other's sketches | a Spark 4.2 Spark Connect reference (`SPARK`) |
| `concurrency.py [N] [CLIENTS]` | answers under concurrency equal answers alone | TPC-H SF1 |
| `freshness.py [COMMITS]` | no torn or backward reads; commits visible within the staleness bound | Spark Connect reference as the writer |
| `deletes.py [ROWS]` | answers over tables with deletion vectors and position delete files equal Spark's | Spark Connect reference as the writer |
| `writes/run.py` | Iceberg writes (DML, DDL, DataFrame writers, procedures) leave tables as Spark's do | Spark Connect reference; see `writes/README.md` |
| `maintenance/run.py BINARY` | `rewrite_data_files`, `rewrite_manifests`, `expire_snapshots` and `remove_orphan_files` keep every retained snapshot's rows through random histories, restarts, kills and races on a `lakeserve start`, as Lakeserve, pyiceberg and DuckDB read them, and delete the files they should and no others | the binary, uv; see `maintenance/README.md` |
| `faults.py [SCENARIO...]` | lost workers, packet loss, catalog outage, overload | a cluster and fault hooks (see its docstring) |
| `local.py BINARY` | `lakeserve start`: the HTTP endpoint and web UI, sessions, errors and limits, the password on both endpoints, `lakeserve client` | the binary; pyspark for the Spark Connect password checks |
| `column_groups.py [CHECK...]` | the counts of distinct combinations of groups of columns that statistics keep are those of the table's rows through `compute_table_stats`, appends, deletes, `ANALYZE` and overwrites; planning adopts the groups it wanted; estimates use them, and answers are the same, with `lakeserve.optimizer.column_group_statistics` on and off | nothing but a catalog (`DATABASE`) |
| `estimates.py` | estimated against actual rows per operator | TPC-H |
| `work.py [check\|record]` | each ClickBench and TPC-H query's scans read no more bytes than `work.json` records (25% and 16 MiB of slack) | ClickBench, TPC-H SF1; a server without the decoded page cache |

`ci/nightly.sh` runs `compare.py tpch` and `tpcds`, `fuzz.py` over TPC-H, TPC-DS and the edge
table (reported only), `cases.py`, `approx.py`, `tuple.py` (against Spark 4.2.1 at `SPARK42_HOME`,
which `spark-connect.sh` starts on port 15004 with `SPARK_HOME` and `CATALOG=none`),
`concurrency.py`, `freshness.py`, `deletes.py`, `writes/run.py`, `column_groups.py` and `work.py` (its TPC-H suite on the local catalog) every night; see it for
their parameters. `faults.py` needs `KILL_WORKER`, `START_WORKER`, `LOSS_ON`/`OFF`
and `CATALOG_DOWN`/`UP` set.

A fuzz failure prints its seed and index; `python fuzz.py N SEED` reproduces the same queries.

For an ordered join mismatch, replay just that query with
`python join_fuzz.py 1 SEED --start INDEX`. The JSONL file at `OUT` records the SQL,
column type differences, and the first differing row. An `order` failure means both
engines returned the same rows with the same multiplicities.

A maintenance fuzz failure prints its seed, step and a `maintenance/fuzz.py` command that replays
it; `--shrink` looks for a shorter run that fails the same way.
