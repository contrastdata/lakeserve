"""Measure cross-query pruning reuse on Iceberg TPC-H and TPC-DS.

Run against an existing Spark Connect coordinator with --tpch naming its many-file orders
and lineitem namespace and --tpcds its date-ordered store_sales namespace. Each template
keeps its dimension filters and varies a fact filter. --mode base runs the same workload and
settings on a binary predating pruning-key reuse. CSV records seeds, result digests,
wall time, pruning-stage time, build reads, and pruning hits for each request.
"""

import argparse
import csv
from pathlib import Path

from common import custom_queries, metrics, run_query, session

QUERIES = Path(__file__).parent / "queries"
PREFIX = "lakeserve_join_pruning_"


def workload(tpch, tpcds):
    for name, sql in custom_queries(QUERIES / "tpch_many.sql", tpch):
        yield f"tpch-{name}", sql + " AND l_quantity >= {threshold}"
    for name, sql in custom_queries(QUERIES / "tpcds_cluster.sql", tpcds):
        before, group = sql.split("group by", 1)
        yield f"tpcds-{name}", before + " AND ss_quantity >= {threshold} GROUP BY" + group


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tpch", required=True)
    parser.add_argument("--tpcds", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--port", type=int, default=15122)
    parser.add_argument("--metrics-port", type=int, default=15190)
    parser.add_argument("--rounds", type=int, default=9)
    parser.add_argument("--mode", choices=("paired", "base", "on", "off"), default="paired")
    args = parser.parse_args()
    configs = ("off", "on") if args.mode == "paired" else (args.mode,)
    clients = {}
    for config in configs:
        spark = session(args.port)
        spark.sql(f"USE {args.tpcds}").collect()
        # Isolate this change. Both arms can reuse ordinary join hash tables.
        for k, v in {"distributed.join_pruning": "true", "reuse.enabled": "true",
                     "reuse.rows": "false", "reuse.subplans": "false",
                     "reuse.join_builds": "true"}.items():
            spark.conf.set("lakeserve." + k, v)
        if config != "base":
            spark.conf.set("lakeserve.reuse.pruning_keys", str(config == "on").lower())
        clients[config] = spark
    try:
        with args.out.open("w", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(["query", "round", "config", "seconds", "rows", "digest",
                             "evaluated", "reused", "build_us", "pruned_bytes"])
            for i in range(args.rounds + 1):
                for name, sql in workload(args.tpch, args.tpcds):
                    expected = None
                    for config in configs if i % 2 == 0 else reversed(configs):
                        before = metrics(args.metrics_port)
                        seconds, rows, digest, _ = run_query(
                            clients[config], sql.format(threshold=1 + i % 40), 180)
                        after = metrics(args.metrics_port)
                        if not before or not after:
                            raise RuntimeError("coordinator metrics unavailable")
                        if expected is not None and expected != (rows, digest):
                            raise ValueError(f"results differ for {name}, round {i}")
                        expected = rows, digest
                        counters = [after.get(PREFIX + k, 0) - before.get(PREFIX + k, 0)
                                    for k in ("joins_evaluated_total", "builds_reused_total",
                                              "build_micros_total", "bytes_pruned_total")]
                        writer.writerow([name, i, config, seconds, rows, digest, *counters])
                        output.flush()
    finally:
        for spark in clients.values():
            spark.stop()


if __name__ == "__main__":
    main()
