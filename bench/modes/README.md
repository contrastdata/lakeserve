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

## Trying a different function layout on Linux

`layout.py` builds a second executable for an A/B test. It samples the server processes
during a training workload, lists the sampled functions in their original address order and
asks LLVM lld to place their sections together. The idea is to reduce the number of code pages
needed on common paths, as with [Chromium order files](https://chromium.googlesource.com/chromium/src/+/main/docs/orderfile.md).
The compiler runs once. The regular build, release and scoreboard are unchanged.

Use Linux ELF, Python 3.11+, GCC, GNU binutils, the Rust toolchain's ld.lld, and `perf` with
permission to record user CPU samples on the servers. Use a private directory with space for
the linker inputs and several copies of the binary. Only extract and replay a trusted local
build. A response file is a linker command and the archive can contain private build inputs.
Use trusted read-only training queries on a benchmark warehouse.

From the repository root, set `MODES_WAREHOUSE` to an absolute path as above. The example
training workload uses `tpch_sf1`. Supply a representative `--suite` for your target, keeping
the queries used for evaluation separate. Both local and cluster servers run by default, with
result reuse disabled. Pass `--mode local` or `--mode cluster` to train on just one.

```sh
set -eu
work=$(mktemp -d)
export CARGO_INCREMENTAL=0
export LLD="$(rustc --print sysroot)/lib/rustlib/$(rustc -vV | sed -n 's/^host: //p')/bin/gcc-ld/ld.lld"
cargo rustc --locked --profile fast-release -p lakeserve --bin lakeserve -- \
    -C "link-arg=-B$(dirname "$LLD")" -C link-arg=-fuse-ld=lld \
    -C "link-arg=-Wl,--reproduce=$work/link.tar"
cp "${CARGO_TARGET_DIR:-target}/fast-release/lakeserve" "$work/base"
tar -xf "$work/link.tar" -C "$work"
python3 bench/modes/layout.py --binary "$work/base" --repro "$work/link" --lld "$LLD" \
    --suite json:bench/modes/layout-training.json --passes 100 --out "$work/cand"
```

The control link must reproduce the input byte for byte. Each executable must have the same
`.text` address, size and contents as its own unstripped counterpart. The tool requires 10,000
samples from the executable with at least 95% matched to text symbols. Increase `--passes`
if the sample is too small. It rejects a layout that loses a sampled name or fails to reduce
the number of pages spanned by the matched functions. lld can warn about shared or discarded
definitions of a name that also occurs in the executable. The report counts the spans of
matching symbols in the linked images, including duplicate local names. These are static
spans. A reduction does not establish a speedup or a change in cache misses.

The new directory contains `lakeserve`, `functions.order` and `layout.json` with hashes,
sample coverage and page counts. Regenerate the order for each build and target. Compare
the binaries with the same inputs, including the longer suites and the short queries with
reuse on and off. The following short test uses `tpch_sf1` and `tpch_sf10` in the warehouse.

```sh
for mode in local cluster; do
    for label in base cand; do
        binary="$work/base"
        if [ "$label" = cand ]; then binary="$work/cand/lakeserve"; fi
        python3 bench/modes/plans.py dump "$binary" "$mode" json:bench/modes/small.json "$work/plans-$label"
    done
done
python3 bench/modes/plans.py diff "$work/plans-base" "$work/plans-cand"
for reuse in true false; do
    python3 bench/modes/run.py --binary "base=$work/base" --binary "cand=$work/cand/lakeserve" \
        --suite json:bench/modes/small.json --rounds 4 --passes 12 \
        --session "lakeserve.reuse.enabled=$reuse" --out "$work/results-$reuse"
    python3 bench/modes/compare.py "$work/results-$reuse" --p90
done
```

The client starts a new process for each query in `run.py`. Also measure HTTP latency with
the [scoreboard](../scoreboard) before drawing conclusions about server latency. Keep the
original for comparison and fallback. To test the linker checks without recording a profile,
run `python3 bench/modes/test_layout.py` with `LLD` set as above.
