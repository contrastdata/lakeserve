"""TPC-DS on Lakeserve: the 99 queries in order, in each of PASSES passes, recording time, rows and
errors. A test of the planner and the executor's coverage rather than a comparison.

The query text is not kept here: QUERIES_DIR holds 1.sql to 99.sql, as DataFusion's
`datafusion/core/tests/tpc-ds` does. A file with several statements (queries 14, 23, 24 and 39)
runs each, as parts a, b. Aliases quoted there with double or single quotes are quoted with
backticks, as Spark SQL quotes identifiers.

Usage: python run.py DATABASE QUERIES_DIR OUT.csv
Environment: REMOTE (sc://localhost:15002), PASSES (1), QUERIES (a space-separated subset).
"""

import csv
import os
import pathlib
import sys
import time

from pyspark.sql import SparkSession

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from workloads import tpcds  # noqa: E402

DB, QUERIES_DIR, OUT = sys.argv[1], sys.argv[2], sys.argv[3]
PASSES = int(os.environ.get("PASSES", "1"))
NUMBERS = [int(n) for n in os.environ.get("QUERIES", " ".join(map(str, range(1, 100)))).split()]


def main():
    spark = SparkSession.builder.remote(
        os.environ.get("REMOTE", "sc://localhost:15002")
    ).getOrCreate()
    spark.conf.set("lakeserve.reuse.enabled", "false")
    spark.sql(f"USE {DB}").collect()
    new_file = not os.path.exists(OUT)
    with open(OUT, "a", newline="") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["database", "pass", "query", "seconds", "rows", "error"])
        for p in range(1, PASSES + 1):
            for number in NUMBERS:
                for name, sql in tpcds(QUERIES_DIR, number):
                    start = time.perf_counter()
                    try:
                        rows, error = len(spark.sql(sql).collect()), ""
                    except Exception as e:  # noqa: BLE001 - a failure is a result here
                        message = str(e).strip().splitlines()
                        rows, error = 0, (message[0] if message else type(e).__name__)[:300]
                    seconds = time.perf_counter() - start
                    writer.writerow([DB, p, name, f"{seconds:.4f}", rows, error])
                    f.flush()
                    print(f"pass {p} q{name}: {seconds:.3f} s rows={rows} {error}", flush=True)


if __name__ == "__main__":
    main()
