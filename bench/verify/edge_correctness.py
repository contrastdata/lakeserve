"""Differential checks for Spark array membership, BIGINT SUM decimal-to-float casts and timestamp truncation."""

import os
import random
import struct
import sys
from pyspark.errors import PySparkException
from pyspark.sql import SparkSession


def rows(session, sql):
    try:
        return [tuple(row) for row in session.sql(sql).collect()]
    except PySparkException as exc:
        if "[ARITHMETIC_OVERFLOW]" in str(exc):
            return "overflow"
        raise


def check(spark, lake, query):
    expected = rows(spark, query)
    actual = rows(lake, query)
    assert expected == actual, (query[:230], expected, actual)


def main():
    spark, lake = [
        SparkSession.builder.remote(os.getenv(name, default)).create()
        for name, default in [
            ("SPARK", "sc://localhost:15003"),
            ("LAKESERVE", "sc://localhost:15002"),
        ]
    ]
    seed = int(sys.argv[1]) if len(sys.argv) > 1 else 587491
    print(f"Decimal sample seed {seed}", flush=True)
    rng = random.Random(seed)
    for dtype, a, b in [
        ("int", "1", "2"),
        ("string", "'a'", "'b'"),
        ("double", "double('NaN')", "1D"),
        ("array<int>", "array(1)", "array(2)"),
    ]:
        nil = f"cast(null as {dtype})"
        arrays = [
            f"cast(null as array<{dtype}>)",
            f"cast(array() as array<{dtype}>)",
            f"array({nil})",
            f"array({nil},{a})",
            f"array({a},{nil})",
            f"array({a},{a})",
        ]
        vals = ",".join(f"({i},{x})" for i, x in enumerate(arrays))
        for v in (a, b, nil):
            check(
                spark,
                lake,
                f"select array_contains(x,{v}) from values {vals} t(i,x) order by i",
            )
        needles = ",".join(f"({j},{v})" for j, v in enumerate((a, b, nil)))
        check(
            spark,
            lake,
            f"select array_contains(x,y),array_position(x,y) from values {vals} t(i,x) "
            f"cross join (values {needles}) n(j,y) order by i,j",
        )
    for zone in ("UTC", "America/Los_Angeles", "Australia/Lord_Howe"):
        for session in (spark, lake):
            session.conf.set("spark.sql.session.timeZone", zone)
        for typ in ("date", "timestamp_ntz", "timestamp"):
            for unit in ("hour", "day", "month"):
                query = f"""SELECT i, typeof(t), unix_micros(t) FROM (
                    SELECT i, date_trunc('{unit}', cast(v as {typ})) t FROM VALUES
                    (1, '2024-11-03 01:45:00'), (2, '2024-03-10 02:30:00'),
                    (3, '2024-10-06 02:15:00'), (4, NULL) AS inputs(i,v)
                ) ORDER BY i"""
                check(spark, lake, query)
    for ansi in ("true", "false"):
        for s in (spark, lake):
            s.conf.set("spark.sql.ansi.enabled", ansi)
        check(
            spark,
            lake,
            "SELECT 123456789.98765433D = 123456789.98765433, "
            "-123456789.98765433 < -123456789.98765433D",
        )
        for numbers in [
            [None, None],
            [2**63 - 1, 1],
            [-(2**63), -1],
            [2**63 - 2, 1],
            [3, 3, None, -7],
            [2**63 - 1, -1, 2],
        ]:
            vals = ",".join(
                f"({i},cast('{v}' as bigint))"
                if v is not None
                else f"({i},cast(null as bigint))"
                for i, v in enumerate(numbers)
            )
            for expr in ["sum(x)", "sum(distinct x)", "sum(x) filter(where i=0)"]:
                check(spark, lake, f"select {expr} from values {vals} t(i,x)")
            check(
                spark,
                lake,
                f"select i % 2, sum(x) from values {vals} t(i,x) group by 1 order by 1",
            )
            check(
                spark,
                lake,
                f"select sum(x) over(order by i rows between 1 preceding and current row) from values {vals} t(i,x) order by i",
            )
    for p, s in [(17, 0), (7, 3), (16, 7), (17, 8), (18, 18), (20, 4), (32, 20), (38, 37)]:
        vals = [rng.randrange(-(10**p) + 1, 10**p) for _ in range(50)]
        vals.append(12345678998765433 if p >= 17 else 123)
        if s == 0:
            midpoint = (1 << 56) + (1 << 32)
            vals.extend(sign * (midpoint + delta) for sign in (1, -1) for delta in (-1, 0, 1))
        data = ",".join(f"({i},'{v}E-{s}')" for i, v in enumerate(vals))
        for typ, bits in [("float", "f"), ("double", "d")]:
            sql = f"select cast(cast(x as decimal({p},{s})) as {typ}) from values {data} t(i,x) order by i"
            left, right = [rows(db, sql) for db in (spark, lake)]
            assert len(left) == len(right)
            for i, (a, b) in enumerate(zip(left, right)):
                assert struct.pack(bits, a[0]) == struct.pack(bits, b[0]), (
                    p,
                    s,
                    typ,
                    vals[i],
                    a,
                    b,
                )
    print("All differential checks passed")


if __name__ == "__main__":
    main()
