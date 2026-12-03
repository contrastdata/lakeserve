# History-based statistics: measuring them

`optimizer.history_statistics` keeps the rows that queries' scans and joins output and plans later
queries with them (see `crates/lakeserve-common-datafusion/src/history`). These scripts measure it on
`lakeserve start` servers, with the same binary in every arm, so that only the setting differs.

- `run.py load DATA_DIR SUITE DATABASE SRC` loads Parquet tables into a local warehouse.
- `run.py measure DATA_DIR SUITE DATABASE OUT` runs each arm on a fresh server (an empty history):
  one pass to learn, then `--passes` timed passes, for `--rounds` rounds with the arms in turn so
  that drift of the machine falls on all of them. It records every run's time and an
  order-insensitive digest of its answer (`runs.csv`), each arm's plans once it has learned
  (`plans/`), its peak resident memory (`peaks.csv`) and, with `--explain-analyze`, every
  operator's estimated and actual rows (`qerror.csv`). `--arm NAME:KEY=VALUE,...` defines more
  arms of server settings than `off` and `on`.
- `summarize.py OUT` compares each arm against `off`: medians, the queries whose runs do not overlap
  between the arms, plans that changed, answers that differ, errors, memory and join q-errors.
- `drift.py` learns on one snapshot of TPC-H, appends a share of rows to the fact tables as new
  snapshots, and times the queries with the history that holds the old snapshots only.

Suites: `tpch` (the 22 queries of `bench/tpch`), `tpcds` (DataFusion's TPC-DS queries) and `job`
(the Join Order Benchmark over IMDB; `JOB_QUERIES` names the directory of its `.sql` files, such as a
checkout of `gregrahn/join-order-benchmark`). Environment: `LAKESERVE` (the binary), `PORT`.

Answers are checked between runs and arms only. For JOB, compare against another engine too: a
plan that a different join order picks can expose a wrong answer that no arm would show alone.
