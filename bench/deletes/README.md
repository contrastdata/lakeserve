# Delete manifests of selective Iceberg scans

Measures the delete manifests a scan of a merge-on-read table reads, and how long it takes,
when it selects a few partitions or all of them, with empty and warm metadata caches.

## Workload

`crates/lakeserve-iceberg/src/datasource/scan/delete_manifest_bench.rs` builds three tables in an
in-memory store that adds a latency to every GET and counts GETs and bytes:

- large: 256 identity partitions of `p`, each appended by a commit of its own (one data
  manifest and one Parquet file of 2,000 rows), then given a delete commit of file-scoped
  position deletes of 2% of its rows. Every fourth partition also has an equality delete of 10
  IDs, and the table has one global equality delete of 3 IDs under its earlier unpartitioned
  spec: 256 data manifests and 321 delete manifests.
- small: the same with 4 partitions (5 delete manifests).
- spark: the large table's appends, then one delete commit of all partitions as a Spark `MERGE`
  writes it: one delete manifest of 4,096 partition-scoped position delete files, 16 of each
  partition; then small delete commits of partitions 0 to 3, one manifest each.

Each case starts from an empty metadata cache and runs its scans in order on one cache:

| Case | Scans |
| --- | --- |
| `selective` | `p = 7` cold, `p = 7` again, then `p = 130` |
| `selective_one_target` | `selective` with one target partition |
| `full` | all partitions, twice |
| `selective_after_full` | all partitions, then `p = 7` |
| `selective_prefetch` | `p = 7` with `manifest_prefetch` on, a 3 s pause, then `p = 130` |
| `small_selective`, `small_full` | the small table, `p = 2` and all partitions, twice each |
| `spark_warm` | the spark table: `p = 100` cold, then each of `p = 101` to `116` (`warm_other`), `p = 1` to `3` (`warm_other_small`, with delete commits of their own) and `p = 101` again (`warm_same`) |
| `spark_small_cache` | `spark_warm` with a 64 KiB manifest cache, smaller than its delete manifest of every partition |
| `spark_full` | the spark table, all partitions, twice |

Every scan checks the count and sum of `v` of each partition against the rows that the table's
deletes leave, and prints a digest of them; `ab.py` compares the digests of the two sides.
`DELETE_BENCH_LATENCY_MS`, `DELETE_BENCH_PARTITIONS`, `DELETE_BENCH_REPEAT` and
`DELETE_BENCH_CASES` change the latency, the size of the large table, the repetitions and the
cases.

## Running

One build:

```text
cargo test --profile fast-release -p lakeserve-iceberg --lib delete_manifest_bench -- \
    --ignored --nocapture --test-threads=1
```

To compare two builds, build the test binary in each checkout with
`cargo test --profile fast-release -p lakeserve-iceberg --lib --no-run`, then:

```text
bench/deletes/ab.py BASE_BIN CAND_BIN OUT_DIR 10,0,20 5 3
```

`ab.py` alternates the two binaries over 5 runs per side and latency, each running every case 3
times, and reports medians and p95 over the samples of each side and scan. With 0 runs it
summarizes the runs in `OUT_DIR` again.
