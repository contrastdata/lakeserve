# Narrow projections of wide Parquet files

Measures what a scan of a few columns pays for the width of the Parquet files it reads: footer
and page index decoding, the metadata requests and the allocations, cold and warm.

## Method

`crates/lakeserve-storage/tests/wide_footers.rs` is an ignored test. It writes files of `W`
columns, Int64 and string alternating, with a page index and a Bloom filter on `c0`, then scans
them as an Iceberg scan plans them, through Lakeserve's reader factory and the block cache. The
store is in memory, behind `object_store`'s `ThrottledStore`, with a latency per GET and a
bandwidth per request.

The queries:

* `narrow`: `c0, c1`, no filter;
* `range`: `c0, c1` of 16 rows of `c0` within one row group, so the page index prunes;
* `point`: `c0, c1` of one value of `c0`, so Bloom filters and the page index prune;
* `full`: every column, no filter (a control);
* `range-half`, `range-fifth`: the `range` filter, projecting every other or every fifth column;
* `scatter`, `scatter-half`, `scatter-fifth`: 4 rows of each row group, so no row group is
  pruned, projecting `c0, c1`, every other or every fifth column.

Each run scans with empty caches (`cold`), then `WIDE_WARM` more times (`warm`). Each scan prints
one line: wall and CPU time, allocations, GET requests and bytes, the footer cache's size, and a
row count and checksum.

The header of `wide_footers.rs` lists the variables that change the shape: `WIDE_COLUMNS`,
`WIDE_ROW_GROUPS`, `WIDE_ROWS`, `WIDE_FILES`, `WIDE_PAGE_ROWS`, `WIDE_LATENCY_MS`,
`WIDE_MB_PER_SECOND`, `WIDE_CASES`, `WIDE_RUNS` and `WIDE_WARM`. `WIDE_DATA` keeps the files
between runs.

## Running

One build:

```
WIDE_DATA=/tmp/wide TMPDIR=$PWD/target/tmp cargo test --profile fast-profiling \
  -p lakeserve-storage --test wide_footers -- --ignored --nocapture
```

To compare two builds, build the test binary in each checkout with `--no-run`, then alternate
them with `ab.py`, which prints the medians and p95 of each row for both sides and whether both
returned the same rows:

```
BASE=path/to/base/wide_footers-... CAND=path/to/candidate/wide_footers-... \
  bench/footers/ab.py OUT_DIR 5 -- WIDE_WARM=3
```
