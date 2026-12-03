"""Check decimal ABS against exact arithmetic and Spark's pre-SPARK-45438 rounding."""
import os
import random
from collections import Counter
from decimal import Context, Decimal, ROUND_HALF_EVEN

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession

CONTEXT = Context(prec=34, rounding=ROUND_HALF_EVEN)
EXACT_SPARK = "spark.lakeserve.sql.exactSparkCompatibility"


def check(session):
    rng = random.Random(118)
    for precision, scale in [(18, 2), (34, 34), (35, 0), (36, 10), (37, 37), (38, 18)]:
        dtype = f"DECIMAL({precision},{scale})"
        limit = 10**precision
        magnitudes = [0, 1, limit // 10 - 1] + [rng.randrange(limit // 2) for _ in range(32)]
        if precision > 34:
            unit = 10 ** (precision - 34)
            for prefix in (10**33, 10**33 + 1):
                magnitudes.extend(prefix * unit + unit // 2 + delta for delta in (-1, 0, 1))
        values = [None] + [Decimal(f"{sign * m}e-{scale}") for m in magnitudes for sign in (-1, 1)]
        rows = ", ".join("(NULL)" if v is None else f"('{v}')" for v in values)
        sql = f"SELECT x, abs(x) FROM (SELECT CAST(v AS {dtype}) AS x FROM VALUES {rows} AS t(v))"
        for compat in (False, True):
            session.conf.set(EXACT_SPARK, str(compat).lower())
            actual = session.sql(sql)
            assert actual.schema.fields[1].dataType == actual.schema.fields[0].dataType
            results = actual.collect()
            assert Counter(row[0] for row in results) == Counter(values)
            for x, result in results:
                expected = None if x is None else x.copy_abs()
                if compat and x is not None and x < 0:
                    expected = CONTEXT.plus(expected)
                assert result == expected, (dtype, compat, x, result, expected)


    for ansi in ("false", "true"):
        session.conf.set("spark.sql.ansi.enabled", ansi)
        maximum = Decimal("9" * 38)
        sql = f"SELECT abs(CAST('-{maximum}' AS DECIMAL(38,0)))"
        session.conf.set(EXACT_SPARK, "false")
        assert session.sql(sql).first()[0] == maximum
        session.conf.set(EXACT_SPARK, "true")
        try:
            session.sql(sql).collect()
        except PySparkException as exc:
            assert "NUMERIC_VALUE_OUT_OF_RANGE" in str(exc), str(exc)
        else:
            raise AssertionError("Rounded ABS must overflow DECIMAL(38,0)")


if __name__ == "__main__":
    session = SparkSession.builder.remote(os.environ.get("LAKESERVE", "sc://localhost:15002")).create()
    check(session)
