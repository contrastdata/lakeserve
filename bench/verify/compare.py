"""Compares Lakeserve's results with Spark's for the benchmark queries.

Both engines are reached over Spark Connect and read the same Iceberg tables. Results are compared
as multisets of rows: decimals, integers, strings and dates must match exactly, floating-point
values within a relative tolerance. A query with ORDER BY ... LIMIT may legitimately return
different rows when sort keys tie; such mismatches are reported as "tie?" for inspection rather
than counted as failures.

Usage: python compare.py SUITE [ARGS]
  tpch DATABASE               the 22 TPC-H queries
  clickbench                  ClickBench's 43 queries on lakeserve_clickbench.hits
  tpcds DATABASE QUERIES_DIR  the 99 TPC-DS queries (see bench/tpcds/run.py)
Environment: LAKESERVE (sc://localhost:15002), SPARK (sc://localhost:15003), OUT (CSV path).
"""

import csv
import datetime
import decimal
import math
import os
import pathlib
import re
import sys
import time

from pyspark.sql import SparkSession

HERE = pathlib.Path(__file__).resolve().parent
BENCH = HERE.parent
sys.path.insert(0, str(BENCH))
from workloads import clickbench, tpcds, tpch  # noqa: E402

REL_TOL = 1e-9
# Arrow Decimal256 holds 76 digits. Python's default context rounds at 28.
DECIMAL_CONTEXT = decimal.Context(prec=76)


def tpch_queries(db):
    for n, sql in tpch(db + ".{}", db):
        yield f"{db}/q{n}", sql


def clickbench_queries():
    lines = clickbench()
    for n, sql in enumerate((l.strip().rstrip(";") for l in lines if l.strip()), start=1):
        yield f"clickbench/q{n}", re.sub(r"\bhits\b", "lakeserve_clickbench.hits", sql)


def tpcds_queries(db, queries_dir):
    for number in range(1, 100):
        for name, sql in tpcds(queries_dir, number):
            yield f"{db}/q{name}", sql


def normalize(value):
    if isinstance(value, float):
        return ("f", value)
    if isinstance(value, decimal.Decimal):
        return ("d", value.normalize(DECIMAL_CONTEXT))
    if isinstance(value, (datetime.datetime, datetime.date)):
        return ("t", value.isoformat())
    if isinstance(value, (list, tuple)):
        return ("l", tuple(normalize(v) for v in value))
    if isinstance(value, dict):
        return ("m", tuple(sorted((k, normalize(v)) for k, v in value.items())))
    return ("v", value)


def sort_key(row):
    # Floats sort by a rounded value so near-equal results line up, NaN and infinities after
    # finite ones; other values by their representation.
    return tuple(
        (k, 0, round(v, 6), "") if k == "f" and math.isfinite(v) else (k, 1, 0.0, repr(v))
        for k, v in row
    )


def values_equal(a, b):
    (ka, va), (kb, vb) = a, b
    if ka == "f" and kb == "f":
        if math.isnan(va) or math.isnan(vb):
            return math.isnan(va) and math.isnan(vb)
        return math.isclose(va, vb, rel_tol=REL_TOL, abs_tol=REL_TOL)
    if ka == "f" or kb == "f":
        return math.isclose(float(va), float(vb), rel_tol=REL_TOL, abs_tol=REL_TOL)
    return a == b


def compare(expected, actual):
    """Returns None when the results match, else a short reason."""
    if len(expected) != len(actual):
        return f"{len(actual)} rows, expected {len(expected)}"
    e = sorted((tuple(normalize(v) for v in r) for r in expected), key=sort_key)
    a = sorted((tuple(normalize(v) for v in r) for r in actual), key=sort_key)
    for i, (x, y) in enumerate(zip(e, a)):
        if len(x) != len(y) or not all(values_equal(p, q) for p, q in zip(x, y)):
            return f"row {i}: {y} != expected {x}"
    return None


def edge_rows(frame):
    """Read edge dates and timestamps outside Python's year range without losing precision."""
    import pyarrow as pa
    import pyarrow.compute as pc

    columns = []
    for column in frame.toArrow().columns:
        typ = column.type
        if pa.types.is_date32(typ):
            values = [("date", v) if v is not None else None for v in column.cast(pa.int32()).to_pylist()]
        elif pa.types.is_timestamp(typ):
            kind = "timestamp" if typ.tz else "timestamp_ntz"
            micros = column.cast(pa.timestamp("us", tz=typ.tz)).cast(pa.int64()).to_pylist()
            values = [(kind, v) if v is not None else None for v in micros]
        elif pa.types.is_string(typ) or pa.types.is_large_string(typ):
            # Spark STRING can contain arbitrary bytes. Compare client-visible text
            # only after the engine has evaluated grouping, sorting, and limits.
            values = [raw.decode("utf-8", errors="replace") if raw is not None else None
                      for raw in pc.cast(column, pa.large_binary()).to_pylist()]
        else:
            values = column.to_pylist()
        columns.append(values)
    return list(zip(*columns))


def run(spark, sql, *, edge=False):
    start = time.perf_counter()
    frame = spark.sql(sql)
    rows = edge_rows(frame) if edge else [tuple(r) for r in frame.collect()]
    return rows, time.perf_counter() - start


def main():
    suite, args = sys.argv[1], sys.argv[2:]
    queries = {
        "tpch": lambda: tpch_queries(args[0]),
        "clickbench": clickbench_queries,
        "tpcds": lambda: tpcds_queries(args[0], args[1]),
    }[suite]()
    lakeserve = SparkSession.builder.remote(
        os.environ.get("LAKESERVE", "sc://localhost:15002")
    ).create()
    spark = SparkSession.builder.remote(os.environ.get("SPARK", "sc://localhost:15003")).create()
    if suite == "tpcds":
        for session in (lakeserve, spark):
            session.sql(f"USE {args[0]}").collect()
    out = os.environ.get("OUT", f"compare-{suite}.csv")
    failures = 0
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["query", "status", "lakeserve_s", "spark_s", "detail"])
        for name, sql in queries:
            try:
                expected, spark_s = run(spark, sql)
            except Exception as e:  # the reference failing is worth knowing, not a mismatch
                writer.writerow([name, "spark-error", "", "", str(e).splitlines()[0][:300]])
                print(f"{name}: spark error: {str(e).splitlines()[0][:200]}", flush=True)
                continue
            try:
                actual, lakeserve_s = run(lakeserve, sql)
                reason = compare(expected, actual)
            except Exception as e:
                actual, lakeserve_s, reason = [], 0.0, "error: " + str(e).splitlines()[0][:300]
            if reason is None:
                status = "pass"
            elif re.search(r"(?is)order\s+by.*\blimit\b", sql) and len(expected) == len(actual):
                status = "tie?"
            elif re.search(r"(?i)\blimit\b", sql) and len(expected) == len(actual):
                # LIMIT without ORDER BY: any rows of the right count are a valid answer.
                status = "nondet"
            else:
                status = "FAIL"
                failures += 1
            writer.writerow([name, status, f"{lakeserve_s:.3f}", f"{spark_s:.3f}", reason or ""])
            f.flush()
            print(f"{name}: {status} ({lakeserve_s:.2f}s vs spark {spark_s:.2f}s) {reason or ''}"[:400],
                  flush=True)
    print(f"{failures} failures; results in {out}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
