# Ingest benchmark: agent traces into Lakeserve and ClickHouse

Measures buffered ingest (`POST /v1/ingest`), plain `INSERT` through `POST /v1/query`, and
ClickHouse async insert on a synthetic OpenTelemetry/GenAI span table: ingest throughput and
acknowledgement latency, visibility lag, efficiency over long runs (CPU, write amplification,
storage, files, snapshots, RSS), query latency at 1M / 10M / 100M rows with maintenance on and off,
and a fuzzed load. Every run ends with an exact correctness check.

## Pieces

- `lakeserve-bench ingest` (crate `crates/lakeserve-bench`, module `ingest`): the load generator.
  - Rows are a pure function of `--seed` and the row index (`ingest/data.rs`): trace_id, span_id,
    parent_span_id, name, service (16, skewed), kind, start_time, duration_ns (log-normal, median
    50 ms), status (1.5-6% errors), model and tokens and cost (LLM spans), attributes (a JSON
    string), and, for wide rows, input/output text sliced from a seeded pseudo-word corpus with a
    total size drawn from a log-normal truncated to 16 B..200 KB (median 1 KB, p90 about 20 KB,
    mean about 7.5 KB). One wide row in a thousand has the token `zebracorn` in its input, for the
    text search query. Narrow rows have no text columns.
  - `start_time` is simulated: row `i` is at `t0 + i / density` (default 2,000 rows per second),
    so a table's time range depends on its row count, not on how fast it was loaded.
  - Targets: `ls-ingest` (NDJSON, `--wait` for `wait=published`), `ls-insert`
    (`INSERT INTO ... VALUES` in `/v1/query`, split into statements of at most `--max-body-bytes`,
    since `/v1/query` takes at most 1 MiB), `ch-async` (`INSERT ... FORMAT JSONEachRow`,
    `async_insert=1`, `--wait` for `wait_for_async_insert=1`), `ch-sync`.
  - Modes: `closed` (each client sends when its previous request is answered), `open` (requests
    due at a fixed rate per step, served by `--clients` connections; latency counts from the due
    time, so queueing shows; a step ends early when 10 s of requests wait), `fuzz` (seeded: batch
    sizes log-uniform 1..5,000, narrow/wide/mixed requests, think times, bursts, idle phases,
    clients joining and leaving).
  - A refused request with a retry delay (Lakeserve `429`, or `503` with `retry_after_ms`) is
    sent again after the delay; its latency counts from the first attempt. A request without an
    answer is counted as `unknown` (may or may not be in the table).
  - The prober (`--probe-interval-ms`) sends a one-row request to a far-future day partition
    (2100-01-01, service `~probe`) and polls `count(*)` for its span_id every 20 ms: lag = start of
    the first query that sees it minus the acknowledgement.
  - Every acknowledged row is summed (rows, sum(duration_ns), sum(input_tokens), rows per service)
    and written in the run's `summary` line, with the next row index.
- `lib.py`: servers (pinned with `taskset`), schema, sampling of `/proc/<pid>` and disk,
  correctness check, page-cache eviction (`posix_fadvise(DONTNEED)`, no root needed).
- `q1.py`: ingest matrix (clients x batch x width, closed loop) and open-loop ramps.
- `q23.py`: long steady runs (Q2) and the query suite at three sizes (Q3).
- `q4.py`: fuzzed load with correctness check.
- `report.py`: tables from the JSON lines.

## Host layout

- Engines under test: `taskset -c 0-7`, memory 24 GiB each (Lakeserve `memory.limit`, which
  `lakeserve start` takes half of for its pool; ClickHouse `max_server_memory_usage`).
- Load generator: `taskset -c 8-11`, 4 Tokio threads.
- Lakeserve: `lakeserve start` with defaults (`ingest.*` and `maintenance.*` defaults; maintenance
  off only through `LAKESERVE_MAINTENANCE__ENABLED=false`), HTTP on 127.0.0.1:18080 and, for
  a binary with the PostgreSQL endpoint, PostgreSQL on 127.0.0.1:18432.
- ClickHouse: the `config.xml` and `users.xml` that `clickhouse install` writes, with paths,
  ports (HTTP 18123, TCP 19000), `max_server_memory_usage`, log level `information` (shipped:
  `trace`), `max_threads` 8 (it otherwise sizes from all 16 host cores, not its affinity) and the
  watchdog off (`CLICKHOUSE_WATCHDOG_ENABLE=0`, so the measured pid is the server).

## Tables

- Lakeserve: Iceberg, `PARTITIONED BY (days(start_time))`, `WRITE ORDERED BY service, start_time`.
- ClickHouse: `MergeTree PARTITION BY toDate(start_time) ORDER BY (service, start_time)`.

## Running

```sh
source "$HOME/.config/research-box/storage.sh"
cargo build --profile fast-release -p lakeserve-bench   # copy the binary to $LSIM_BENCH_ROOT/bin
cd bench/ingest
python3 q1.py --out RESULTS/q1
python3 q23.py --phases small,steady,large --out RESULTS/q23
python3 q4.py --out RESULTS/q4
python3 report.py RESULTS
```

`LSIM_BENCH_ROOT` (default `/mnt/flowbuild/agents/$USER/lsim-bench`) holds `bin/` (server
binaries named `lakeserve-<commit>`, `lakeserve-bench`), `chinst/` (`clickhouse install --prefix`
output) and `data/` (deleted after each run).
