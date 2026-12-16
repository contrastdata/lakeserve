# Point lookups with and without Bloom filters

Lakeserve writes Parquet Bloom filters by default (`write.parquet.bloom-filter-enabled.default`,
see [docs/iceberg.md](../../docs/iceberg.md)). `lookups.py` measures what they save on point lookups, against what they
cost in size, on two copies of TPC-H tables written by the server under test: one with the default
filters, one with `'write.parquet.bloom-filter-enabled.default' = 'false'`.

For experimental Iceberg text indexes, see [indexed lookups](equality.md).
The separate scripts there measure point lookups, token searches, index
construction and compaction on generated rows.

## Method

The script copies `lineitem`, `orders`, `customer`, `partsupp` and `part` from a TPC-H namespace
into `lakeserve_lookups_on` and `lakeserve_lookups_off`. It then picks values from the copy with
filters: those held by the rows of nine order keys, customers and parts. For each of them it makes
a value that lies inside the column's bounds but is not held, so that only a filter can rule a row
group out:

* the ninth key of a block of 32 order keys, which TPC-H never uses;
* a customer key divisible by 3, as no such customer placed an order;
* a comment or part name with a suffix.

The lookups are `COUNT(*)` of one value of `l_orderkey`, `l_partkey`, `l_suppkey`, `l_comment`,
`o_orderkey`, `o_custkey`, `o_clerk`, `o_comment`, `ps_suppkey`, `c_phone` and `p_name`, held
and not held. There are also `IN` lists of three supplier keys, and a join of `lineitem` to the
`part` that one `p_name` selects, which narrows the `lineitem` scan through the join's keys.

In each round the copies take turns, in alternating order:

1. `first`: the first value of each kind, on what the server holds. With `--restart`, the
   server starts each turn with empty caches.
2. Every looked-up column is read once by aggregates that statistics cannot answer, so both
   copies find their data cached.
3. `warm`: the other eight values of each kind, none looked up before. Repeating a value would
   measure the condition cache, which remembers the row groups in which a predicate matched no
   row, rather than the filters.

## Running

```
python bench/lookups/lookups.py --remote sc://HOST:PORT --source lakeserve_tpch_sf100 \
    --metrics http://HOST:9464 [--restart 'CMD'] [--rounds 2] [--out lookups.csv] [--keep]
```

It prints the median latency of each kind per copy, first and warm, and the bytes the warm
lookups read from the object store. It also lists any lookups whose answers differ between the
copies; there should be none. `--keep` keeps the copies for another run, and a later run with
`--keep` reuses them. `lookups.csv` holds every lookup.

## Results

TPC-H SF100 (Spark-written source), copies written by Lakeserve `86e0caa9`, single node with 16
cores and 30 GiB, `--restart` with empty caches, 2 rounds, 2026-12-02. Medians in milliseconds:

| lookup | warm, with filters | warm, without |
|---|---|---|
| `l_comment =` | 66 | 1,375 |
| `l_comment =`, not held | 57 | 1,330 |
| `l_orderkey =` | 23 | 108 |
| `l_orderkey =`, not held | 22 | 84 |
| `l_partkey =` | 39 | 100 |
| `o_comment =` | 86 | 358 |
| `o_comment =`, not held | 80 | 246 |
| `o_orderkey =` | 11 | 29 |
| `o_custkey =`, held and not | 10 to 14 | 29 |
| join filtered by one `p_name` | 29 | 132 |
| `l_suppkey =` | 77 | 95 |
| `o_clerk`, `ps_suppkey`, `c_phone`, `p_name`, `l_suppkey IN (...)` | about equal | |

The warm lookups took 15.4 s in all with filters and 66.7 s without. No answer differed between
the copies. The five tables took 25.9 GB with filters and 22.7 GB without, and copying them took
68.7 s and 49.2 s. The `first` lookups run in sequence on a server that starts empty, so each
finds what earlier kinds cached: compare them between copies, not between kinds.
