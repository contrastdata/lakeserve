# Changing-table benchmark

Lakeserve serves a fixed query mix while Spark keeps changing the Iceberg table under it: small
appends (a manifest per commit), now and then row-level updates and deletes (merge-on-read, so
deletion vectors on format 3 and position delete files on format 2), then compaction and
snapshot expiry. Static ClickBench scores never show how a realtime table's serving cost grows
with its files, manifests and deletes; this does.

- `spark-connect.sh` starts the Spark Connect server (port 15003) that owns every write, so the
  suite does not depend on Lakeserve's write path. It needs Spark 4.1 with the Iceberg Spark runtime
  and AWS bundle jars, and Java 17.
- `run.py setup` creates the table (one row in ten of `lakeserve_clickbench.hits`) and the pool
  that appends draw from; `run.py run` runs the phases (churn, maintenance, recovery) and writes
  every query, commit and sample to `OUT/events.jsonl`; `run.py drop` drops the database.
- `report.py OUT` summarises a run over time: table shape, queries per second, latency
  percentiles per query, object store GETs per query, errors, maintenance.
- `campaign.sh NAME BINARY` runs one campaign on a fresh table and a cold server, with perf
  snapshots of the server at 300, 1500 and 3000 s.
- `ab.sh NAME ROUNDS SECS BINARY...` compares servers on the table as it stands, with no writer
  (interleaved rounds, warm block cache), and `compare.py` summarises the runs, with result
  fingerprints across servers.

A frozen churned state for A/B comparisons: `run.py setup`, then `run.py run --readers 0
--files-per-commit 2 --commit-interval 0 --no-maintain --recovery-secs 0`, stopped when the
sampled table reaches the file count wanted.

The default database is `lakeserve_churn` (`DATABASE` overrides it). Drop it when done.
