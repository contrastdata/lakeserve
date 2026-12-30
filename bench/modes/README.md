# Single node against cluster: measuring a change in both

A change to planning or execution can help one node and do nothing, or harm, on a cluster, or the
other way around. These scripts measure a base and a candidate binary in each topology, on one
host, and gate a change on what they find.

Topologies (`servers.py`):

- `local`: one process with every core.
- `cluster`: a coordinator and two workers, each worker pinned with `taskset` to half the cores, so
  that both topologies have the same compute. The coordinator is not pinned.
- `fanout` (`plans.py` only): the cluster with `lakeserve.distributed.single_worker_threshold = 0`,
  so that every query that can run on workers runs on all of them.

One host has no network: anything that trades network for CPU needs a run on separate hosts too.

## Plans: `plans.py`

For a change that should plan nothing differently (a refactor), the plans of every query must be
identical:

```
plans.py dump BINARY TOPOLOGY SUITE OUT [--analyze]
plans.py diff OUT_A OUT_B [--ignore PREFIX]...
```

`--ignore` leaves out the lines that start with a prefix, for a change that adds a line to every
plan, such as `--ignore Placement:`.

`dump` writes the `EXPLAIN` text of each query, and with `--analyze` the structure of its
`EXPLAIN ANALYZE`: operators with their modes and join types, and the sections of the jobs, tasks
and exchanges that ran, which shows what workers did to their stages. What a run observes is left
out: metrics, the contents of dynamic filters, the order in which sections ran, column ids drawn
from a counter. History statistics are off, since what they hold when a query is planned depends
on when workers' reports arrive. With that, two dumps of one binary are identical; check it before
reading a diff between two binaries.

## Time: `run.py` and `compare.py`

```
run.py --binary base=PATH --binary cand=PATH --suite tpch:tpch_sf10 --suite tpcds:tpcds_sf1 \
       --suite json:small.json --rounds 2 --passes 3 --out DIR
compare.py DIR [--p90]
```

Each round starts fresh servers for each binary in turn, in alternating order, and runs every query
once to warm up and `--passes` times timed. Per query it records the wall times, the CPU of each
server process, an order-insensitive digest of the answer (floats to 9 significant digits), and the
CPU that other processes on the host used meanwhile.

`compare.py` prints, per topology and suite, the geometric mean of the wall and CPU ratios, and
fails (non-zero exit) when:

- a query is more than 10% slower in wall time and in CPU, and slower in every round;
- a query errs in one binary only, or the answers differ (queries named with a trailing `~`, which
  return any rows of a set, are not compared);
- a run had other load on the host (more than a quarter of a core while it ran): rerun it.

`small.json` holds short queries whose latency matters on their own: metadata answers, catalog
commands, point lookups, small joins and previews. Run it with many passes (`--passes 10`) and
`compare.py --p90`. A change that helps large queries must not cost these.

`grouping.json` groups TPC-H SF1 sales by dimension labels. It covers one label, a large
combination of labels, a rollup across two joins and a selective fact filter where carrying
codes may cost more than it saves. Check the answers as well as the times. Use
`EXPLAIN ANALYZE` to see where `DictionaryEncodeExec` and `DictionaryDecodeExec` ran.

`repeated-scans.json` compares aggregates on the same TPC-DS SF10 columns with different CPU
costs. Use `--passes 7` and inspect the individual runs as well as the median. On a cluster, the
first executions can teach the coordinator to spread later ones. The first spread may need
file metadata on several workers. Run with reuse off and at defaults, and check the cheaper
queries that read the same columns. The files must span several ranges for placement to matter.

`values.json` joins TPC-H tables to `VALUES` lists: as a join's build side (inner, semi, cross, a
mapping, a few thousand keys), as the side a left join keeps, and as a `UNION ALL` branch. It
measures what a stage that carries rows held in memory changes.

Suites: `tpch:DATABASE` (the queries of `bench/tpch`), `tpcds:DATABASE` (DataFusion's TPC-DS queries;
`TPCDS_QUERIES` names their directory), `json:FILE` (a list of `[name, sql]`). Environment:
`MODES_WAREHOUSE` (the local Iceberg warehouse that holds the databases), `MODES_LOCK` (a file every
benchmark on the host locks, so that only one runs at a time).

## Testing a change on new inputs

For a change to Parquet scans, text filters or grouping, try a seed while developing it. Freeze
both binaries before choosing another seed for confirmation. Keep all the results, including
controls and any slower cases. If you tune on the second set, confirm again on fresh data.

`scan_cases.py` needs Python 3.9+ and PyArrow. It writes the same data with plain strings,
dictionary encoding enabled (the writer can fall back to plain pages), and delta-length strings.
Plain pages interleave lengths and text. Delta-length pages keep the text contiguous. Seeds vary
the length of runs, the shift from popular to less common keys, nulls, text lengths and row groups.
The queries cover short and long strings, Unicode, a match that would cross a value boundary,
grouping, a semi join with duplicate build keys and a numeric control.

Run from this directory with `MODES_WAREHOUSE` set as above. Use new output directories each time.

```sh
python3 scan_cases.py sample --seed 17 --rows 262144
python3 run.py --binary base="$BASE" --binary cand="$CAND" --suite json:sample/checks.json \
    --rounds 1 --passes 1 --out answers
python3 compare.py answers
python3 run.py --binary base="$BASE" --binary cand="$CAND" --suite json:sample/queries.json \
    --env LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED=false --rounds 4 --passes 3 --out scans
python3 compare.py scans --p90
```

The checks assert answers computed in Python from the generated rows. Use the separate queries
for timing. Repeat at defaults and with a different row count. Inspect individual queries and
all three layouts. For a change to cache admission, also time the first scan on a fresh server.
The timed passes here follow a warm-up, and queries in a suite can share cached columns.
