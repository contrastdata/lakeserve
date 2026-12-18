# Indexed lookups on append-ordered tables

[`equality.py`](equality.py) runs Lakeserve and ClickHouse locally, one fresh server per
variant. Both read the same generated Parquet files and materialize query results over
loopback HTTP. The script checks every answer against the generated event IDs and bodies,
including the absence of duplicate rows.

These scripts set `LAKESERVE_ICEBERG__TEXT_INDEXES=true` explicitly so that
older versions can run the same comparison. [Text indexes](../../docs/iceberg.md#text-indexes)
are experimental and enabled by default. Only the indexed variants declare them.

## Run

Use Python 3.10+ with PyArrow, a release build of Lakeserve and the standalone ClickHouse
binary (tested with 26.10.31.19). Set `SCRATCH` for the temporary data directory if needed.
The servers bind to loopback on ephemeral ports. Data directories are removed on exit.

```sh
python bench/lookups/equality.py --lakeserve target/release/lakeserve \
    --clickhouse /path/to/clickhouse --out equality.json
```

For a quick Lakeserve-only check, omit ClickHouse and select the variants to run.

```sh
python bench/lookups/equality.py --lakeserve target/release/lakeserve \
    --variants ls_plain ls_bloom ls_index --rows 16384 --samples 10
```

Add `--verify-iceberg` to check each Lakeserve table after its server exits. DuckDB
reads every snapshot's row count via `iceberg_scan` and compares all columns in the
latest snapshot with the source Parquet files. This optional check needs the DuckDB
Python package and its matching `avro` and `iceberg` extensions (tested with 2.0.1).
Install them once with `python -c "import duckdb; duckdb.sql('INSTALL avro; INSTALL iceberg')"`.
Set `DUCKDB_EXTENSION_DIRECTORY` to use a local extension cache instead of the default.

| Variant | Access path for `trace_id` |
|---|---|
| `ls_plain` | Iceberg with Parquet statistics |
| `ls_bloom` | Parquet Bloom filter on this column only |
| `ls_bloom_small` | Same Bloom filter with the smaller pages used for indexed tables |
| `ls_index_small` | Same small pages and dictionaries as `ls_bloom_small`, with a text index on `trace_id` |
| `ls_index_bulk` | Text index with the ordinary Parquet layout |
| `ls_index` | Text index in a Puffin file beside each Parquet file, using indexed table defaults |
| `ch_plain` | MergeTree ordered by `event_id` |
| `ch_bloom` | `bloom_filter(0.01) GRANULARITY 1` |
| `ch_projection` | [Lightweight projection](https://clickhouse.com/blog/projections-secondary-indices) ordered by `trace_id` with `_part_offset` |
| `ch_text` | [Whole-value postings](https://clickhouse.com/docs/engines/table-engines/mergetree-family/textindexes#direct-read) using `text(tokenizer = array)` |

The `ls_index` and `ls_text` variants leave the automatic Parquet Bloom policy
at its default. The other Lakeserve variants turn automatic filters off. For
controlled comparisons use the same page sizes and Bloom settings.

| Variants | Rows per page, up to | Dictionary limit | Data page limit |
|---|---:|---:|---:|
| `ls_plain`, `ls_bloom`, `ls_index_bulk` | 20,000 | 2 MiB | 1 MiB |
| `ls_bloom_small`, `ls_index_small` | 1,024 | 32 KiB | 64 KiB |
| `ls_index` | 1,024 | Adaptive on the key, 2 MiB elsewhere | 64 KiB |

`ls_bloom_small`, `ls_index_small` and `ls_index_bulk` override `write.parquet.page-row-limit`,
`write.parquet.dict-size-bytes` and `write.parquet.page-size-bytes`. Each indexed variant runs
`CREATE INDEX by_trace ON spans USING text (trace_id)` before loading. It must produce one
sidecar per data file. The adjacent and scattered hit plans must report eight
direct matches and zero fallback files.

In ClickHouse, `min_table_rows_to_use_projection_index=0` allows projection
filtering even in small runs. The script checks the adjacent-hit plan for the ClickHouse
index and verifies the direct-read column in the text index plan. That path can evaluate
the equality from the index. The generated hexadecimal IDs are each a single complete
token. Lakeserve can prove their equality from the same postings it uses
for `has_token` and skip the ID column when projecting other columns.

## Workload

By default eight inserts of 131,072 events each create 1,048,576 rows. Each trace has eight
events with a 32-character hexadecimal ID, an increasing integer event ID and a 131-byte
JSON string. Half the rows in each file belong to traces stored consecutively. The other
half are interleaved, with successive events separated by one eighth of the interleaved
rows across the table. At the default size this puts one event in each file. Use
`--parts` and `--rows` (per part, a multiple of 16) to vary the file count and size.

```sql
SELECT event_id, body FROM spans WHERE trace_id = '...'
```

The three cases are an adjacent hit, an interleaved hit (`scattered`) and an absent ID
drawn from the same hash distribution. Each sees the same keys across variants. The
timed mixes use fresh IDs in a deterministic shuffle, with Lakeserve reuse, ClickHouse
query caching and both engines' condition caches off. File, index and OS caches stay enabled.

## Reading the output

* **Writes** measure serial synchronous `INSERT INTO ... SELECT` calls including source
  decoding, compression, index construction and commit. Both engines use Zstandard
  level 3 for the table columns, one writer partition or insert thread, and default read
  parallelism. Background maintenance and merges are off. Each insert must produce one
  data file or active part.
* **Bytes** include Lakeserve Parquet files and their Puffin sidecars, or ClickHouse
  active parts including projections. They exclude catalog history and caches. JSON
  reports sidecar bytes separately for Lakeserve and secondary index bytes (or
  projection part bytes) for ClickHouse. The difference between `ls_bloom` and
  `ls_plain` gives the cost of embedded Bloom filters with ordinary page sizes.
* **First** is a single adjacent hit after loading. It includes first-use costs with a
  potentially warm filesystem. Warm-up queries (`--warmup 4` per case) and example
  plans precede the measured mixes. JSON includes Lakeserve `EXPLAIN ANALYZE` and
  ClickHouse `EXPLAIN` for each case.
* **Reads** report median and nearest-rank p95 latency in milliseconds, including
  response decoding, and aggregate queries per second for the mix. Each concurrency
  level (`--clients 1 8`) runs `--samples 100` requests per case split across those
  clients. Each client keeps a connection open with one request in flight. On Linux
  the JSON includes CPU seconds for the server and the rest of the host, including
  the load generator, to help identify contention.
* **Full scan** measures five consecutive requests from one client after the lookups.
  Each runs `SELECT sum(event_id), sum(length(trace_id)), sum(length(body)) FROM spans`.
  The script verifies all three sums each time and reports the median latency. The JSON
  includes the sums, all five latencies and, on Linux, total CPU seconds across the five scans.

These are local, small-result measurements. Remote storage latency, compaction,
concurrent writers, and a much larger index working set can change the trade-offs.
Repeat on a quiet host with the variant order reversed before drawing conclusions
from small differences.

## Text search

The [text benchmark](text.py) generates customer support tickets and checks
rare identifiers, missing tokens, two different word frequencies, intersecting
and overlapping token sets, numeric filters, a ubiquitous term and counts
without payload columns. The counts include two overlapping disjunctions
combined with `AND`. Source rows determine the expected results. The
ASCII fixture uses separators on which both tokenizers agree.

```sh
python bench/lookups/text.py --lakeserve target/fast-release/lakeserve \
    --clickhouse /path/to/clickhouse --variants ls_plain_small ls_text_small ch_text \
    --verify-iceberg --require-direct --out text.json
```

Use `ls_text` to test the indexed writer defaults. The two small variants
pin identical page and dictionary settings for a controlled comparison.
The direct check requires the exact local scan path on this fixture.
Use an engine with index DDL support for the indexed variants. DuckDB
verification, SQL warmups and EXPLAIN run outside the timed intervals. Each output includes the individual
timings, CPU consumed by the server, plans and storage sizes.

### Multiple columns

`ls_text_small` creates `CREATE INDEX by_message ON tickets USING text (message)`.
`ls_text_pair` also creates `CREATE INDEX by_team ON tickets USING text (team)`. Both
columns share one physical companion per data file. Use `--cross-column` to
measure `AND` and `OR` on those columns, each as a count and as a count with
a sum. The script also measures selective case lookups on `message` alone.
The single-column variants serve as controls. The direct-read check for the
cross-column filters applies to the fully indexed Lakeserve table.

```sh
python bench/lookups/text.py --lakeserve target/fast-release/lakeserve \
    --clickhouse /path/to/clickhouse --cross-column --aggregate-clients 8 \
    --variants ls_text_small ls_text_pair ch_text ch_text_pair \
    --verify-iceberg --require-direct --out pair.json
```

### Index construction and compaction

The [construction benchmark](construction.py) loads the same tickets, then
merges all inputs into a single output by default. It tests plain tables, a message
index, both message and team indexes, and adding both definitions **after**
loading. In that last case it checks that adding the definitions leaves
the input data files and indexes unchanged. All Lakeserve runs verify the
Puffin footer and field IDs on each file. Optional DuckDB verification also
checks the snapshot after the rewrite.

```sh
python bench/lookups/construction.py --lakeserve target/fast-release/lakeserve \
    --clickhouse /path/to/clickhouse --verify-iceberg --out construction.json
```

The insert timer includes synchronous commits. The separate merge timer
covers Lakeserve's `CALL system.rewrite_data_files` with `rewrite-all` or
ClickHouse's `SYSTEM START MERGES` and `OPTIMIZE TABLE tickets FINAL`.
Lakeserve builds from the output rows. ClickHouse can merge existing
dictionaries and remap the postings. Definitions added after loading are
timed separately from the merge. The script checks the final active file
count, total rows, index bytes and four cross-column results. Choose a
fixture small enough for a single output file.

### Backfill without compaction

To compare the cost of adding both declarations to existing data, include
the two materialization variants. The `*_add_pair` runs give the cost of
building the same indexes during compaction.

```sh
python bench/lookups/construction.py --lakeserve target/fast-release/lakeserve \
    --clickhouse /path/to/clickhouse --verify-iceberg --out materialize.json \
    --variants ls_materialize_pair ch_materialize_pair ls_add_pair ch_add_pair
```

Each `*_materialize_pair` run starts with plain data, adds both definitions
and keeps the file or part count constant. The `materialize` timer covers
one synchronous build. Lakeserve calls `system.materialize_index` for
`by_message` with the source file count and byte size as limits. This
builds one companion per file for both fields. Use at most 1,024 files.
ClickHouse starts the merge scheduler with ordinary merges limited to one
byte and runs both `MATERIALIZE INDEX` actions in one mutation with
`mutations_sync=1`.

Outside the timer, the script checks row counts, both indexes and the four
cross-column queries and their plans. For Lakeserve it also compares the
Parquet paths and SHA-256 hashes, checks each Puffin footer, runs
`SHOW INDEXES EXTENDED VERIFY` and confirms that materializing `by_team`
again creates no snapshot. With `--verify-iceberg`, DuckDB reads every
snapshot and compares the final rows with the generated input.
