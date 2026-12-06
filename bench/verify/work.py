"""Checks that the benchmark queries read no more than they did: the bytes each query's scans
read, under EXPLAIN ANALYZE, against those recorded in work.json.

Elapsed time is too noisy to fail a night on, and caches hide what a plan reads, but a plan
that stops pruning reads more bytes on any hardware, while its answers stay right. The server
should run without the decoded page cache, whose hits the scans do not count, and each query runs
twice without result reuse, the lesser count standing, as dynamic filters tighten at their own
pace.

Usage:
  work.py check [SUITE...]    fail on a query that reads more than allowed (default: all suites)
  work.py record [SUITE...]   re-record the queries' bytes after an intended change

Suites: clickbench (ClickBench's 43 queries) and tpch (TPC-H's 22 on lakeserve_tpch_sf1).
Environment: LAKESERVE (sc://localhost:15002), OUT (CSV path for every query's bytes).
"""

import csv
import json
import os
import pathlib
import re
import sys

from pyspark.sql import SparkSession

from compare import clickbench_queries, tpch_queries

HERE = pathlib.Path(__file__).resolve().parent
RECORD = HERE / "work.json"
SUITES = {
    "clickbench": clickbench_queries,
    "tpch": lambda: tpch_queries("lakeserve_tpch_sf1"),
}
# A query fails when it reads more than this share above its record, and by more than SLACK
# bytes: small scans vary with the moment a dynamic filter tightens.
SHARE = 0.25
SLACK = 16 << 20
# EXPLAIN ANALYZE shows byte counts as DataFusion's `human_readable_size` does: a value with one
# decimal and a binary unit.
UNITS = {"B": 1, "KB": 1 << 10, "MB": 1 << 20, "GB": 1 << 30, "TB": 1 << 40}
SCANNED = re.compile(r"\bbytes_scanned=([0-9.]+) (B|KB|MB|GB|TB)\b")


def scanned(plan):
    """The bytes that the scans of an EXPLAIN ANALYZE plan read, to the precision it shows."""
    return sum(round(float(value) * UNITS[unit]) for value, unit in SCANNED.findall(plan))


def measure(spark, sql):
    return min(scanned(spark.sql("EXPLAIN ANALYZE " + sql).first()[0]) for _ in range(2))


def main():
    mode, *suites = sys.argv[1:] or ["check"]
    if mode not in ("check", "record") or not set(suites) <= SUITES.keys():
        sys.exit(__doc__)
    record = json.loads(RECORD.read_text()) if RECORD.exists() else {}
    spark = SparkSession.builder.remote(
        os.environ.get("LAKESERVE", "sc://localhost:15002")
    ).getOrCreate()
    spark.conf.set("lakeserve.reuse.enabled", "false")
    rows, failures = [], []
    for suite in suites or SUITES:
        for name, sql in SUITES[suite]():
            bytes_read = measure(spark, sql)
            recorded = record.get(name)
            rows.append((name, recorded, bytes_read))
            if mode == "record":
                record[name] = bytes_read
            elif recorded is None:
                print(f"{name}: {bytes_read} bytes, not recorded")
            elif bytes_read > max(recorded * (1 + SHARE), recorded + SLACK):
                failures.append(name)
                print(f"{name}: FAIL, read {bytes_read} bytes against {recorded}")
    if out := os.environ.get("OUT"):
        with open(out, "w", newline="") as f:
            csv.writer(f).writerows([("query", "recorded", "bytes"), *rows])
    if mode == "record":
        RECORD.write_text(json.dumps(record, indent=1, sort_keys=True) + "\n")
    print(f"{len(rows)} queries, {len(failures)} reading more than recorded")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
