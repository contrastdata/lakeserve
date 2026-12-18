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
