"""Checks approx_percentile against Spark, in Lakeserve's default (t-digest) and exact modes.

For each column, grouping, set of percentages and accuracy, the query runs on Spark and on
Lakeserve in both modes (`spark.lakeserve.sql.exactSparkCompatibility`), and every group's answer
is checked:

  - with exact compatibility, a group of at most 1 / (2 * relative error) values (5,000 at the
    default accuracy) answers as Spark does, value for value; a larger one answers within Spark's
    rank error of the true rank (Spark's own answers may differ, as partitions merge differently);
  - by default, small groups answer as Spark does too, and larger ones within TOLERANCE of the
    true rank.

The true rank of an answer is the share of the group's values at most the answer, computed in
Lakeserve with a join. NaN is above every other value, as Spark orders it.

Usage: python approx.py   Environment: LAKESERVE (sc://localhost:15002), SPARK (sc://localhost:15003),
TOLERANCE (0.01), ONLY (a regular expression of case names).
"""

import decimal
import math
import os
import re
import sys

from pyspark.sql import SparkSession

LAKESERVE = os.environ.get("LAKESERVE", "sc://localhost:15002")
SPARK = os.environ.get("SPARK", "sc://localhost:15003")
TOLERANCE = float(os.environ.get("TOLERANCE", "0.01"))
EXACT = "spark.lakeserve.sql.exactSparkCompatibility"

LINEITEM = "lakeserve_tpch_sf1.lineitem"
EDGE = "lakeserve_verify.fuzz_edge_v1"

# (name, table, value expression, group expression or None)
CASES = [
    ("price", LINEITEM, "l_extendedprice", None),
    ("quantity", LINEITEM, "l_quantity", None),
    ("discount", LINEITEM, "CAST(l_discount AS DOUBLE)", None),
    ("shipdate", LINEITEM, "l_shipdate", None),
    ("orderkey bigint", LINEITEM, "l_orderkey", None),
    ("price by flag", LINEITEM, "l_extendedprice", "l_returnflag"),
    ("price by supplier", LINEITEM, "l_extendedprice", "l_suppkey"),
    ("quantity by part", LINEITEM, "l_quantity", "l_partkey"),
    ("price by order", LINEITEM, "l_extendedprice", "l_orderkey"),
    ("receipt by mode", LINEITEM, "l_receiptdate", "l_shipmode"),
    ("edge double", EDGE, "f", None),
    ("edge double by bool", EDGE, "f", "b"),
    ("edge bigint", EDGE, "l", None),
    ("edge int by s", EDGE, "i", "s"),
    ("edge decimal", EDGE, "d38", None),
    ("edge small decimal", EDGE, "d5", None),
    ("edge date", EDGE, "dt", None),
    ("edge timestamp", EDGE, "ts", None),
]
PERCENTAGES = ["0.5", "array(0.0, 0.01, 0.25, 0.5, 0.75, 0.99, 1.0)"]
ACCURACIES = [None, 100]


def session(url, exact=None):
    s = SparkSession.builder.remote(url).create()
    s.conf.set("spark.sql.session.timeZone", "UTC")
    s.conf.set("spark.sql.ansi.enabled", "true")
    if exact is not None:
        s.conf.set(EXACT, str(exact).lower())
    return s


# Answers of these types are compared as strings: Python's datetime cannot hold every timestamp.
AS_STRING = ("timestamp",)


def query(table, value, group, percentage, accuracy, value_type):
    args = f"{value}, {percentage}" + (f", {accuracy}" if accuracy else "")
    answer = f"approx_percentile({args})"
    if value_type.startswith(AS_STRING):
        if percentage.startswith("array"):
            answer = f"transform({answer}, x -> CAST(x AS STRING))"
        else:
            answer = f"CAST({answer} AS STRING)"
    key = group or "0"
    return f"SELECT {key} AS k, {answer} AS p, count({value}) AS n FROM {table} GROUP BY 1"


def answers(spark, sql):
    """{group: (answers, count)}, answers as a list."""
    out = {}
    for k, p, n in spark.sql(sql).collect():
        out[k] = ([p] if not isinstance(p, list) else p, n)
    return out


def ordered(v):
    """A sort key that puts NaN above everything, as Spark does."""
    if isinstance(v, float) and math.isnan(v):
        return (1, 0.0)
    return (0, v)


def literal(a):
    """An answer as a string its column type casts back from: plain notation for decimals."""
    if isinstance(a, decimal.Decimal):
        return format(a, "f")
    return str(a)


def nan_placement(got, expected):
    """Whether two answers differ only where Spark's merge put NaN or infinity.

    Spark compares samples with `<`, which is false for NaN, so where a NaN lands among the
    infinities depends on how partitions merged; Lakeserve orders NaN above every value.
    """
    special = lambda v: isinstance(v, float) and (math.isnan(v) or math.isinf(v))
    if len(got) != len(expected) or not any(special(v) for v in got + expected):
        return False
    if not any(isinstance(v, float) and math.isnan(v) for v in got + expected):
        return False
    return all(ordered(a) == ordered(b) or special(a) or special(b) for a, b in zip(got, expected))


def true_ranks(lakeserve, table, value, group, got):
    """{(group, answer): (share of the group's values below the answer, share at most it)}."""
    pairs = {(k, a) for k, (ps, _) in got.items() for a in ps if a is not None}
    if not pairs:
        return {}
    key = group or "0"
    lakeserve.createDataFrame([(k, a) for k, a in pairs], "k string, a string").createOrReplaceTempView("approx_answers")
    sql = f"""
        SELECT x.k, x.a,
               avg(CASE WHEN t.v < CAST(x.a AS {value_type(lakeserve, table, value)}) THEN 1.0 ELSE 0.0 END),
               avg(CASE WHEN t.v <= CAST(x.a AS {value_type(lakeserve, table, value)}) THEN 1.0 ELSE 0.0 END)
        FROM approx_answers x JOIN (SELECT CAST({key} AS STRING) AS k, {value} AS v FROM {table} WHERE {value} IS NOT NULL) t
          ON x.k = t.k
        GROUP BY x.k, x.a"""
    return {(k, a): (float(below), float(at_most)) for k, a, below, at_most in lakeserve.sql(sql).collect()}


_types = {}


def value_type(s, table, value):
    if (table, value) not in _types:
        _types[(table, value)] = s.sql(f"SELECT {value} FROM {table} LIMIT 0").schema.fields[0].dataType.simpleString()
    return _types[(table, value)]


def check(name, spark, lakeserve_exact, lakeserve_fast, table, value, group, percentage, accuracy):
    sql = query(table, value, group, percentage, accuracy, value_type(lakeserve_fast, table, value))
    relative_error = 1.0 / (accuracy or 10_000)
    exact_count = math.ceil(1 / (2 * relative_error))
    reference = answers(spark, sql)
    failures, known = [], []
    pcts = [float(x) for x in re.findall(r"[0-9.]+", percentage)]
    for mode, s, tolerance in (("exact", lakeserve_exact, relative_error), ("fast", lakeserve_fast, TOLERANCE)):
        got = answers(s, sql)
        if set(got) != set(reference):
            failures.append(f"{mode}: groups differ")
            continue
        big = {k: v for k, v in got.items() if v[1] > exact_count}
        ranks = true_ranks(s, table, value, group, {k: ([literal(a) for a in v[0]], v[1]) for k, v in big.items()}) if big else {}
        for k, (ps, n) in got.items():
            expected, _ = reference[k]
            if n <= exact_count:
                if [ordered(a) for a in ps] != [ordered(a) for a in expected]:
                    if nan_placement(ps, expected):
                        known.append(f"{mode} group {k} (n={n}): NaN and infinity placed as Spark's merge did not")
                    else:
                        failures.append(f"{mode} group {k} (n={n}): {ps} != Spark {expected}")
                continue
            for p, a in zip(pcts, ps):
                rank = ranks.get((str(k), literal(a)))
                if rank is None:
                    continue
                # The answer's rank may sit anywhere within its run of equal values.
                below, at_most = rank
                slack = tolerance + 1.0 / n
                if not below - slack <= p <= at_most + slack:
                    failures.append(f"{mode} group {k} (n={n}) p={p}: {a} ranks {below:.4f}..{at_most:.4f}")
    status = "FAIL" if failures else "pass"
    print(f"{status} {name} [{percentage}, accuracy {accuracy or 'default'}] {len(reference)} groups", flush=True)
    for f in failures[:5]:
        print("    " + f, flush=True)
    for f in known[:2]:
        print("    known: " + f, flush=True)
    return not failures


def main():
    only = os.environ.get("ONLY", "")
    spark = session(SPARK)
    exact, fast = session(LAKESERVE, True), session(LAKESERVE, False)
    results = []
    for name, table, value, group in CASES:
        if only and not re.search(only, name):
            continue
        for percentage in PERCENTAGES:
            for accuracy in ACCURACIES:
                results.append(check(name, spark, exact, fast, table, value, group, percentage, accuracy))
    print(f"{sum(results)} of {len(results)} checks pass")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
