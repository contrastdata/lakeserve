"""Runs EXPLAIN ANALYZE of each query under each configuration on a server this script starts,
keeps the plans, and sums the metrics of each query's scans: what the counters say regardless of
the host's other load. Also records the join-pruning counters of /metrics around each run.

Usage: python analyze.py --suite tpch|tpcds|custom --db DB --binary BIN --data-dir DIR --out DIR
         [--query-file F] [--config NAME:K=V,...]... [--queries "q1 q2"] [--port P --http-port H]
Writes DIR/QUERY.CONFIG.txt and DIR/scans.csv (one row per query, configuration and scan).
"""

import argparse
import os
import csv
import json
import pathlib
import re

from common import (Server, apply_settings, counter_deltas, error_text, log_offset, metrics,
                    prepare, pruning_lines, queries, session)
from run import parse_config

SCALE = {"": 1, "K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12, "KB": 1e3, "MB": 1e6, "GB": 1e9}
METRICS = ["output_rows", "bytes_scanned", "files_ranges_pruned_statistics",
           "row_groups_pruned_statistics", "row_groups_matched_statistics",
           "page_index_rows_pruned", "page_index_pages_pruned", "pushdown_rows_pruned",
           "files_opened", "file_open_errors"]


def pruned(line, name):
    """`(total, matched)` of a pruning metric such as `row_groups_pruned_statistics=100 total →
    10 matched`, or `(None, None)`."""
    found = re.search(rf"\b{name}=([0-9.]+)\s?([KMBT]?) total → ([0-9.]+)\s?([KMBT]?) matched",
                      line)
    if not found:
        return None, None
    return (float(found.group(1)) * SCALE[found.group(2)],
            float(found.group(3)) * SCALE[found.group(4)])


PRUNED = ["files_ranges_pruned_statistics", "row_groups_pruned_statistics",
          "page_index_pages_pruned", "page_index_rows_pruned"]


def metric(line, name):
    found = re.search(rf"\b{name}=([0-9.]+)\s?(KB|MB|GB|[KMBT]?)\b", line)
    if not found:
        found = re.search(rf"\b{name}=([0-9.]+) total", line)
        return float(found.group(1)) if found else None
    return float(found.group(1)) * SCALE[found.group(2)]


def units(line):
    """The units of a DataSourceExec line: entries of its file groups."""
    m = re.search(r"file_groups=\{(\d+) groups?: \[(.*?)\]\}", line)
    if not m:
        return None, None
    groups = int(m.group(1))
    return groups, None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", required=True, choices=["tpch", "tpcds", "custom"])
    p.add_argument("--db", required=True)
    p.add_argument("--binary", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--query-file", default=None)
    p.add_argument("--config", action="append", default=[])
    p.add_argument("--queries", default="")
    p.add_argument("--port", type=int, default=15002)
    p.add_argument("--http-port", type=int, default=15080)
    p.add_argument("--env", action="append", default=[])
    args = p.parse_args()
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    configs = [parse_config(c) for c in (args.config or ["default"])]
    keys = sorted({k for _, s in configs for k in s})
    server = Server(args.binary, args.data_dir, dict(e.split("=", 1) for e in args.env),
                    port=args.port, http_port=args.http_port).start()
    spark = session(args.port)
    defaults = {}
    for key in keys:
        try:
            rows = spark.sql(f"SET {key}").collect()
            defaults[key] = rows[0][1] if rows else None
        except Exception:  # noqa: BLE001 - not every option can be shown
            defaults[key] = None
    prepare(spark, args.suite, args.db)
    wanted = set(args.queries.split())
    try:
        run_all(args, out, configs, keys, defaults, spark, server, wanted)
    finally:
        try:
            spark.stop()
        except Exception:  # noqa: BLE001
            pass
        server.stop()
        os._exit(0)


def run_all(args, out, configs, keys, defaults, spark, server, wanted):
    with open(out / "scans.csv", "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["query", "config", "scan", "table", "groups"] + METRICS
                        + [f"{m}_{k}" for m in PRUNED for k in ("total", "matched")]
                        + ["counters"])
        for name, sql in queries(args.suite, args.db, args.query_file):
            if wanted and name not in wanted:
                continue
            for config, settings in configs:
                apply_settings(spark, {k: settings.get(k, defaults[k]) for k in keys
                                       if settings.get(k, defaults[k]) is not None})
                before = metrics(args.http_port)
                offset = log_offset(server)
                try:
                    text = "\n".join(r[-1] for r in spark.sql(f"EXPLAIN ANALYZE {sql}").collect())
                except Exception as e:  # noqa: BLE001
                    text = f"error: {error_text(e)}"
                counters = counter_deltas(before, metrics(args.http_port))
                lines = pruning_lines(server, offset)
                if lines:
                    counters["log"] = lines
                (out / f"{name}.{config}.txt").write_text(text + "\n")
                scan = 0
                for line in text.splitlines():
                    if "DataSourceExec" not in line or "file_groups" not in line:
                        continue
                    table = (re.search(r"/warehouse/[^/]+/([^/]+)/", line)
                             or re.search(r"/([^/]+)/data/", line))
                    groups, _ = units(line)
                    writer.writerow([name, config, scan, table.group(1) if table else "", groups]
                                    + [metric(line, m) for m in METRICS]
                                    + [v for m in PRUNED for v in pruned(line, m)]
                                    + [json.dumps(counters) if scan == 0 else ""])
                    scan += 1
                f.flush()
                print(f"{name} {config}: {scan} scans {json.dumps(counters)}", flush=True)


if __name__ == "__main__":
    main()
