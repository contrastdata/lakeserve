"""Checks Spark's tuple sketch functions (Spark 4.2) against Spark.

Every query runs on Spark and on Lakeserve. Sketches are compared decoded: their theta, whether
they are empty, and their entries (hash, summary, mode) in any order, sums of doubles to a
relative 1e-12, as partitions add them in different orders. Estimates, thetas and summaries are
compared to the same tolerance. Errors must be errors on both, of the same class.

Each engine's sketches are then given to the other: Spark must read Lakeserve's sketches as its
own, and the other way around.

Usage: python tuple.py   Environment: LAKESERVE (sc://localhost:15002), SPARK (sc://localhost:15004,
a Spark 4.2), ONLY (a regular expression of query names).
"""

import math
import os
import re
import struct
import sys

from pyspark.sql import SparkSession

LAKESERVE = os.environ.get("LAKESERVE", "sc://localhost:15002")
SPARK = os.environ.get("SPARK", "sc://localhost:15004")
TOLERANCE = 1e-12

# Differences that are not the tuple sketches': query name to reason.
KNOWN = {}

KINDS = {"double": ("d", 8, "1.0D"), "integer": ("i", 4, "1")}
MODES = ["sum", "min", "max", "alwaysone"]


def decode(data, kind):
    """(theta, empty, sorted entries) of a compact tuple sketch, or the bytes if not one."""
    if data is None:
        return None
    data = bytes(data)
    fmt, size, _ = KINDS[kind]
    pre, flags = data[0], data[5]
    empty = bool(flags & 4)
    theta, offset, count = (1 << 63) - 1, 8, 0
    if not empty:
        if pre == 1:
            count = 1
        else:
            count = struct.unpack_from("<i", data, 8)[0]
            offset = 16
            if pre > 2:
                theta = struct.unpack_from("<q", data, 16)[0]
                offset = 24
    entries = []
    for i in range(count):
        o = offset + i * (9 + size)
        (h,) = struct.unpack_from("<q", data, o)
        (v,) = struct.unpack_from("<" + fmt, data, o + 8)
        entries.append((h, v, data[o + 8 + size]))
    return (theta, empty, sorted(entries))


def close(a, b):
    if isinstance(a, float) and isinstance(b, float):
        if math.isnan(a) or math.isnan(b):
            return math.isnan(a) and math.isnan(b)
        return a == b or abs(a - b) <= TOLERANCE * max(abs(a), abs(b))
    return a == b


def same(a, b):
    if isinstance(a, tuple) and isinstance(b, tuple) and len(a) == len(b):
        return all(same(x, y) for x, y in zip(a, b))
    if isinstance(a, list) and isinstance(b, list) and len(a) == len(b):
        return all(same(x, y) for x, y in zip(a, b))
    return close(a, b)


def run(session, sql, kinds):
    """Rows of `sql`, sketch columns (by `kinds`, column index to summary kind) decoded."""
    try:
        rows = session.sql(sql).collect()
    except Exception as e:  # noqa: BLE001
        m = re.search(r"\[([A-Z_.]+)\]", str(e))
        return "ERROR " + (m.group(1) if m else str(e).splitlines()[0][:100])
    out = []
    for r in rows:
        out.append(tuple(decode(v, kinds[i]) if i in kinds else v for i, v in enumerate(r)))
    return sorted(out, key=repr)


def hexes(session, sql):
    return [bytes(r[0]).hex().upper() if r[0] is not None else None for r in session.sql(sql).collect()]


# Tables of both engines, built from the same rows.
SETUP = [
    """CREATE OR REPLACE TEMP VIEW t AS SELECT id, id % 7 AS g, id % 1000 AS k, CAST(id % 97 AS INT) AS i,
         CAST(id % 13 AS DOUBLE) / 4 AS d, CAST(id AS STRING) AS s, id % 3 = 0 AS b FROM range(20000)""",
    """CREATE OR REPLACE TEMP VIEW e AS SELECT * FROM VALUES
         (1, 1.5D, 'a', X'01', array(1, 2), array(1L, 2L), 1),
         (1, -0.0D, '', X'', array(1, NULL), array(), 2),
         (2, CAST('NaN' AS DOUBLE), 'b', X'02', CAST(array() AS ARRAY<INT>), array(3L), NULL),
         (2, CAST('Infinity' AS DOUBLE), NULL, NULL, NULL, NULL, 4),
         (3, 0.0D, 'a', X'01', array(2, 1), array(2L, 1L), 2147483647),
         (3, NULL, 'c', X'03', array(1, 2), array(1L, 2L), 2147483647)
         AS e(g, d, s, x, ai, al, i)""",
]


def queries():
    q = []
    for kind, (_, _, one) in KINDS.items():
        agg = f"tuple_sketch_agg_{kind}"
        est, summ, theta = (f"tuple_sketch_estimate_{kind}", f"tuple_sketch_summary_{kind}", f"tuple_sketch_theta_{kind}")
        value = "d" if kind == "double" else "i"
        for key in ["id", "k", "i", "d", "s", "b", "CAST(i AS SMALLINT)", "CAST(d AS DECIMAL(10, 2))", "CAST(i AS FLOAT)", "date_add(DATE'2024-01-01', i)", "array(i, k)", "array(id, k)"]:
            q.append((f"{kind} key {key}", f"SELECT {agg}({key}, {value}) FROM t", {0: kind}))
        for lg in [4, 5, 12, 16]:
            for mode in MODES:
                q.append((f"{kind} lg {lg} {mode}", f"SELECT g, {agg}(k, {value}, {lg}, '{mode}') FROM t GROUP BY g", {1: kind}))
        q.append((f"{kind} large", f"SELECT {agg}(id, {value}) FROM t", {0: kind}))
        q.append((f"{kind} filter", f"SELECT g, {agg}(k, {value}) FILTER (WHERE b) FROM t GROUP BY g", {1: kind}))
        q.append((f"{kind} no rows", f"SELECT {agg}(k, {value}) FROM t WHERE id < 0", {0: kind}))
        for key in ["d", "s", "x", "ai", "al", "g"]:
            q.append((f"{kind} edge key {key}", f"SELECT g, {agg}({key}, i) FROM e GROUP BY g", {1: kind}))
        q.append((f"{kind} edge summary", f"SELECT {agg}(g, d) FROM e", {0: kind}))
        # Derived values.
        for mode in MODES:
            q.append((f"{kind} summary {mode}", f"SELECT g, {summ}({agg}(k, {value}), '{mode}'), {est}({agg}(k, {value})), {theta}({agg}(k, {value}, 5)) FROM t GROUP BY g", {}))
        # Set operations of a group's sketch with the next group's.
        pairs = f"""(SELECT a.g, a.s AS s1, b.s AS s2, a.th AS t1 FROM
            (SELECT g, {agg}(k, {value}, 6) s, theta_sketch_agg(k) th FROM t GROUP BY g) a JOIN
            (SELECT g, {agg}(k + 300, {value}, 5, 'max') s FROM t GROUP BY g) b ON b.g = (a.g + 1) % 7)"""
        for mode in MODES:
            q.append((f"{kind} union {mode}", f"SELECT g, tuple_union_{kind}(s1, s2, 7, '{mode}') FROM {pairs}", {1: kind}))
            q.append((f"{kind} intersection {mode}", f"SELECT g, tuple_intersection_{kind}(s1, s2, '{mode}') FROM {pairs}", {1: kind}))
            q.append((f"{kind} union theta {mode}", f"SELECT g, tuple_union_theta_{kind}(s1, t1, 12, '{mode}') FROM {pairs}", {1: kind}))
            q.append((f"{kind} intersection theta {mode}", f"SELECT g, tuple_intersection_theta_{kind}(s2, t1, '{mode}') FROM {pairs}", {1: kind}))
            q.append((f"{kind} union agg {mode}", f"SELECT tuple_union_agg_{kind}(s, 6, '{mode}') FROM (SELECT g, {agg}(k * g, {value}) s FROM t GROUP BY g)", {0: kind}))
            q.append((f"{kind} intersection agg {mode}", f"SELECT tuple_intersection_agg_{kind}(s, '{mode}') FROM (SELECT g, {agg}(k % (g + 50), {value}, 5) s FROM t GROUP BY g)", {0: kind}))
        q.append((f"{kind} difference", f"SELECT g, tuple_difference_{kind}(s1, s2), tuple_difference_{kind}(s2, s1) FROM {pairs}", {1: kind, 2: kind}))
        q.append((f"{kind} difference theta", f"SELECT g, tuple_difference_theta_{kind}(s2, t1) FROM {pairs}", {1: kind}))
        q.append((f"{kind} intersection agg one", f"SELECT tuple_intersection_agg_{kind}(s) FROM (SELECT {agg}(k, {value}) s FROM t)", {0: kind}))
        q.append((f"{kind} intersection agg null", f"SELECT tuple_intersection_agg_{kind}(CAST(NULL AS BINARY))", {0: kind}))
        q.append((f"{kind} union agg null", f"SELECT tuple_union_agg_{kind}(CAST(NULL AS BINARY))", {0: kind}))
        empty = "X'01030901000ECC93'"
        q.append((f"{kind} empty", f"SELECT {est}({empty}), {theta}({empty}), {summ}({empty}, 'min'), tuple_union_{kind}({empty}, {empty}), tuple_intersection_{kind}({empty}, {agg}(1, {one})), tuple_difference_{kind}({agg}(1, {one}), {empty})", {3: kind, 4: kind, 5: kind}))
        q.append((f"{kind} nulls", f"SELECT {est}(NULL), tuple_union_{kind}(NULL, {agg}(1, {one})), tuple_difference_{kind}({agg}(1, {one}), NULL)", {}))
        # Errors.
        for name, sql in [
            ("lg 3", f"SELECT {agg}(k, {value}, 3) FROM t"),
            ("lg 27", f"SELECT {agg}(k, {value}, 27) FROM t"),
            ("lg column", f"SELECT {agg}(k, {value}, i) FROM t"),
            ("lg null", f"SELECT {agg}(k, {value}, NULL) FROM t"),
            ("mode", f"SELECT {agg}(k, {value}, 12, 'avg') FROM t"),
            ("mode null", f"SELECT {agg}(k, {value}, 12, NULL) FROM t"),
            ("buffer", f"SELECT {est}(X'0102')"),
            ("family", f"SELECT {est}(theta_sketch_agg(k)) FROM t"),
            ("theta buffer", f"SELECT tuple_union_theta_{kind}(s, X'0102') FROM (SELECT {agg}(k, {value}) s FROM t)"),
            ("theta family", f"SELECT tuple_intersection_theta_{kind}(s, s) FROM (SELECT {agg}(k, {value}) s FROM t)"),
            ("theta of tuple", f"SELECT theta_sketch_estimate({agg}(k, {value})) FROM t"),
            ("struct key", f"SELECT {agg}(named_struct('a', k), {value}) FROM t"),
        ]:
            q.append((f"{kind} error {name}", sql, {}))
    return q


def main():
    only = os.environ.get("ONLY", "")
    spark = SparkSession.builder.remote(SPARK).create()
    lakeserve = SparkSession.builder.remote(LAKESERVE).create()
    for s in (spark, lakeserve):
        for sql in SETUP:
            s.sql(sql)
    passed = failed = 0
    for name, sql, kinds in queries():
        if only and not re.search(only, name):
            continue
        a, b = run(spark, sql, kinds), run(lakeserve, sql, kinds)
        if same(a, b):
            passed += 1
            continue
        if name in KNOWN and isinstance(a, str) and isinstance(b, str):
            print(f"known {name}: {KNOWN[name]}", flush=True)
            passed += 1
            continue
        failed += 1
        print(f"FAIL {name}\n    {sql}\n    spark {str(a)[:400]}\n    lake  {str(b)[:400]}", flush=True)

    # Each engine reads the other's sketches.
    for kind in KINDS:
        sql = f"SELECT tuple_sketch_agg_{kind}(k, {'d' if kind == 'double' else 'i'}, 5, 'max') FROM t GROUP BY g ORDER BY g"
        for writer, reader, label in ((lakeserve, spark, "spark reads lakeserve"), (spark, lakeserve, "lakeserve reads spark")):
            for h in hexes(writer, sql):
                probe = f"SELECT tuple_sketch_estimate_{kind}(X'{h}'), tuple_sketch_summary_{kind}(X'{h}', 'sum'), tuple_union_{kind}(X'{h}', X'{h}', 12, 'min')"
                a, b = run(spark, probe, {2: kind}), run(lakeserve, probe, {2: kind})
                if same(a, b) and not isinstance(a, str):
                    passed += 1
                else:
                    failed += 1
                    print(f"FAIL {label} {kind}\n    spark {str(a)[:300]}\n    lake  {str(b)[:300]}", flush=True)
    print(f"{passed} of {passed + failed} checks pass")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
