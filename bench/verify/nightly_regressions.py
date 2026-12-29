"""Replay fixed edge failures and the cluster semi-join deadline against Spark."""

import argparse
import os
from collections import Counter

from pyspark.sql import SparkSession

from fuzz import DATASET, DATABASE, EDGE_TABLE, ensure_edge_table, timed_run


def check(spark, lake, name, query, *, ordered=False):
    expected, _ = timed_run(spark, query, 180)
    actual, elapsed = timed_run(lake, query, 60)
    match = actual == expected if ordered else Counter(actual) == Counter(expected)
    if not match:
        raise AssertionError(f"{name}: expected {expected!r}, got {actual!r}")
    if elapsed > 60:
        raise AssertionError(f"{name}: exceeded the 60s deadline ({elapsed:.3f}s)")
    print(f"{name}: {len(actual)} rows in {elapsed:.3f}s", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tpch", action="store_true")
    args = parser.parse_args()
    if DATASET != "edge":
        parser.error("set DATASET=edge to use the edge fixture")
    spark = SparkSession.builder.remote(os.getenv("SPARK", "sc://localhost:15003")).create()
    lake = SparkSession.builder.remote(os.getenv("LAKESERVE", "sc://localhost:15002")).create()
    ensure_edge_table(spark)
    table = f"{DATABASE}.{EDGE_TABLE}"
    for session in (spark, lake):
        session.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    check(spark, lake, "edge 3", f"""
        SELECT trunc(dt,'MM'), min(length(bin)), sum(quarter(dt)), count(DISTINCT mp['k']), count(*)
        FROM {table} WHERE NOT (dt BETWEEN DATE '1970-01-01' AND DATE '2024-03-10' AND id <=> 12)
        GROUP BY trunc(dt,'MM')""")
    for session in (spark, lake):
        session.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")
    check(spark, lake, "edge 91", f"""
        SELECT DISTINCT base64(bin), double(id) FROM {table}
        WHERE f > cast(123456789.98765433 AS double) ORDER BY 1, 2 LIMIT 1""", ordered=True)
    check(spark, lake, "edge 144",
          f"SELECT DISTINCT f + d38 FROM {table} ORDER BY 1 LIMIT 6", ordered=True)
    check(spark, lake, "edge 193", f"""
        SELECT initcap(s), min(int(b)), count(DISTINCT int(b)) FROM {table}
        WHERE i <=> 2147483646 GROUP BY initcap(s)""")
    check(spark, lake, "Unicode titlecase", """
        SELECT s, initcap(s) FROM VALUES ('A-B two.WORDS'), ('ßß ﬃABC ǳEN'), ('ΣΟΣ ΟΣ'),
        ('  .FOO  BAR'), (concat('a',chr(9),'BC')), (cast(null as string)) t(s)""")
    check(spark, lake, "calendar boundaries and per-row units", """
        SELECT d, u, unix_date(trunc(date_from_unix_date(d), u))
        FROM VALUES (-719162), (-25508), (-1), (0), (11016), (2932896), (cast(null as int)) t(d)
        CROSS JOIN (VALUES ('week'), ('mon'), ('MM'), ('quarter'), ('yyyy'), ('day'),
                           (cast(null as string))) units(u)""")
    check(spark, lake, "invalid units skip date evaluation", """
        SELECT d, u, trunc(d, u), trunc('invalid', 'day'), initcap(123) FROM VALUES
        ('invalid', 'bad'), ('invalid', cast(null as string)), ('2024-02-29', 'mon') t(d,u)""")
    for zone in ("America/Los_Angeles", "Asia/Kolkata", "UTC"):
        for session in (spark, lake):
            session.conf.set("spark.sql.session.timeZone", zone)
        check(spark, lake, f"timestamp month in {zone}", """
            SELECT unix_date(trunc(timestamp_micros(1709253000000000L), 'MM'))""")
    check(spark, lake, "substring intervals and nulls", """
        SELECT s, p, n, substring(s,p,n), substring(s,p) FROM
        VALUES ('🌑海a',-5,3), ('x',-3,2), ('abcd',-7,5), ('a',0,-1),
               ('abc',cast(null as int),2), ('abc',2,cast(null as int)) t(s,p,n)""")
    check(spark, lake, "extended year at the time zone boundary", """
        SELECT date_format(timestamp'10000-01-01 00:00:00','yyyy-MM-dd')""")
    check(spark, lake, "binary cast raw byte order", f"""
        SELECT cast(bin AS STRING) AS s FROM {table} ORDER BY s LIMIT 81""", ordered=True)
    check(spark, lake, "explicit UTF-8 repair sorts displayed strings", f"""
        SELECT make_valid_utf8(cast(bin AS STRING)) AS s, hex(bin) AS h
        FROM {table} ORDER BY s DESC NULLS LAST, h""", ordered=True)
    # The distinct accumulators, which a busy server keeps, counted -0.0 and +0.0 (and NaNs of
    # other bits) apart, and the GROUP BY that an idle server rewrites them into together: 28
    # and 27 values for edge 263 of seed 4242.
    for session in (spark, lake):
        session.conf.set("spark.sql.session.timeZone", "UTC")
    check(spark, lake, "distinct floats, rewritten",
          f"SELECT count(DISTINCT i * f) FROM {table} WHERE id >= 31")
    check(spark, lake, "distinct floats, accumulators",
          f"SELECT count(DISTINCT i * f), count(DISTINCT id) FROM {table} WHERE id >= 31")
    check(spark, lake, "distinct floats in arrays",
          f"SELECT count(DISTINCT array(i * f)), count(DISTINCT id) FROM {table}")
    check(spark, lake, "zeros and NaNs of every sign", """
        SELECT count(DISTINCT v), count(DISTINCT k), avg(DISTINCT if(isnan(v), NULL, v)),
               count(DISTINCT array(v))
        FROM VALUES (1, 0.0D), (2, -0.0D), (3, double('NaN')), (4, -double('NaN')), (5, 1.5D),
                    (6, -0.0D) t(k, v)""")
    check(spark, lake, "groups of zeros and NaNs", """
        SELECT string(v), count(*) FROM VALUES (0.0D), (-0.0D), (double('NaN')),
        (-double('NaN')) t(v) GROUP BY v""")
    if args.tpch:
        check(spark, lake, "TPC-H 90", """
            SELECT n_regionkey, s_nationkey, min(s_nationkey), count(DISTINCT n_nationkey), count(*)
            FROM lakeserve_tpch_sf1.customer JOIN lakeserve_tpch_sf1.nation ON c_nationkey=n_nationkey
            LEFT JOIN lakeserve_tpch_sf1.supplier ON n_nationkey=s_nationkey
            WHERE s_suppkey IN (SELECT l_suppkey FROM lakeserve_tpch_sf1.lineitem
                                WHERE l_linestatus IN ('F','F','F','F','F'))
            GROUP BY n_regionkey,s_nationkey""")
        # Query 32 of seed 20261229: the two plans disagreed on whether the second CASE is NULL.
        check(spark, lake, "DISTINCT over a CASE on a scalar subquery", """
            SELECT DISTINCT CASE WHEN NOT (l_suppkey BETWEEN 7256 AND 6673)
                                 THEN l_suppkey ELSE 4638 END,
                   CASE WHEN l_quantity < (SELECT avg(o_custkey) FROM lakeserve_tpch_sf1.orders
                                           WHERE o_shippriority <= 0)
                        THEN l_quantity ELSE 45.00 END,
                   substring(l_shipinstruct, 1, 3)
            FROM lakeserve_tpch_sf1.lineitem
            LEFT JOIN lakeserve_tpch_sf1.part ON l_partkey = p_partkey
            WHERE l_shipmode IN ('SHIP', 'SHIP')
               OR (l_suppkey = 4135 AND p_name NOT IN ('cornflower lime midnight plum forest',
                                                       'smoke sky bisque ghost black'))
            ORDER BY 1, 2, 3 LIMIT 21""", ordered=True)


if __name__ == "__main__":
    main()
