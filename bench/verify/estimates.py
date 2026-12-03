"""Records the planner's estimated row counts against the actual ones, per operator, for each query.

EXPLAIN ANALYZE prints each operator's statistics (Rows=Exact(n) or Inexact(n)) beside its metrics
(output_rows). The q-error of an operator is max(estimate, actual) / min(estimate, actual), with
both at least one row.

Usage: python estimates.py tpch DATABASE OUT.csv
       python estimates.py tpcds DATABASE QUERIES_DIR OUT.csv
Environment: REMOTE (sc://localhost:15002).
"""

import csv
import os
import pathlib
import re
import sys

from pyspark.sql import SparkSession

HERE = pathlib.Path(__file__).resolve().parent
SCALE = {"": 1, "K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}
OPERATOR = re.compile(r"^(\s*)(\w+Exec)\b")
ACTUAL = re.compile(r"\boutput_rows=([0-9.]+)\s?([KMBT]?)\b")
ESTIMATE = re.compile(r"statistics=\[Rows=(Exact|Inexact|Absent)(?:\((\d+)\))?")


def queries(suite, db, rest):
    if suite == "tpch":
        sys.argv = ["run.py", "lakeserve", db, os.devnull]
        namespace = {"__file__": str(HERE.parent / "tpch" / "run.py")}
        source = (HERE.parent / "tpch" / "run.py").read_text()
        exec(source.split("class Lakeserve")[0], namespace)
        yield from ((f"q{n}", sql) for n, sql in namespace["queries"](db + ".{}"))
    else:
        sys.argv = ["run.py", db, rest[0], os.devnull]
        namespace = {"__file__": str(HERE.parent / "tpcds" / "run.py")}
        source = (HERE.parent / "tpcds" / "run.py").read_text()
        exec(source.split("def main")[0], namespace)
        for number in range(1, 100):
            yield from ((f"q{name}", sql) for name, sql in namespace["statements"](number))


def operators(plan):
    """(depth, operator, estimate kind, estimate, actual) for each operator line with both."""
    for line in plan.splitlines():
        operator, actual, estimate = OPERATOR.match(line), ACTUAL.search(line), ESTIMATE.search(line)
        if operator and actual and estimate:
            rows = float(actual.group(1)) * SCALE[actual.group(2)]
            value = int(estimate.group(2)) if estimate.group(2) else None
            yield len(operator.group(1)) // 2, operator.group(2), estimate.group(1), value, rows


def main():
    suite, db, *rest = sys.argv[1:]
    out = rest[-1]
    spark = SparkSession.builder.remote(
        os.environ.get("REMOTE", "sc://localhost:15002")
    ).getOrCreate()
    if suite == "tpcds":
        spark.sql(f"USE {db}").collect()
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["query", "depth", "operator", "kind", "estimate", "actual", "q_error"])
        for name, sql in list(queries(suite, db, rest)):
            try:
                plan = "\n".join(r[0] for r in spark.sql(f"EXPLAIN ANALYZE {sql}").collect())
            except Exception as e:  # noqa: BLE001
                print(f"{name}: {str(e).splitlines()[0][:200]}", flush=True)
                continue
            worst = 1.0
            for depth, operator, kind, estimate, actual in operators(plan):
                q_error = None
                if estimate is not None:
                    hi, lo = max(estimate, actual, 1), min(estimate, actual)
                    q_error = hi / max(lo, 1)
                    worst = max(worst, q_error)
                writer.writerow([name, depth, operator, kind, estimate, int(actual),
                                 "" if q_error is None else f"{q_error:.2f}"])
            f.flush()
            print(f"{name}: worst q-error {worst:.1f}", flush=True)


if __name__ == "__main__":
    main()
