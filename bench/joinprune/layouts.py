"""Loads the benchmark layouts of the join-pruning measurement into a running `lakeserve start`
warehouse (PORT, default 15002), from generated Parquet:

  many DB SRC COMMITS      orders and lineitem of TPC-H SRC appended in COMMITS commits of
                           consecutive order keys (the shape of a CDC table before compaction)
  cdc DB SRC COMMITS       as many, but each commit read and written by one partition, so that
                           its rows keep their order-key order within files, row groups and
                           pages (the order a CDC table receives rows in)
  bucketed DB SRC          orders and lineitem partitioned by bucket(64, orderkey)
  dated DB SRC COMMITS     the TPC-DS sales tables appended in COMMITS commits of consecutive
                           sold dates (TABLE.parquet files in SRC)

Every table's row count is checked against its source.
"""

import os
import pathlib
import sys
import time

from common import session

TPCH = {"orders": "o_orderkey", "lineitem": "l_orderkey"}
TPCDS = {"store_sales": "ss_sold_date_sk", "catalog_sales": "cs_sold_date_sk",
         "web_sales": "ws_sold_date_sk"}


def source(src, table):
    path = src / table if (src / table).is_dir() else src / f"{table}.parquet"
    return f"parquet.`{path}`"


def check(spark, db, table, src):
    rows = spark.sql(f"SELECT count(*) FROM {db}.{table}").collect()[0][0]
    expected = spark.sql(f"SELECT count(*) FROM {src}").collect()[0][0]
    status = "ok" if rows == expected else f"MISMATCH (source {expected})"
    print(f"{db}.{table}: {rows} rows, {status}", flush=True)
    if rows != expected:
        sys.exit(1)


def appended(spark, db, src_dir, tables, commits):
    for table, key in tables.items():
        src = source(src_dir, table)
        lo, hi = spark.sql(f"SELECT min({key}), max({key}) FROM {src}").collect()[0]
        step = (hi - lo) // commits + 1
        start = time.perf_counter()
        spark.sql(f"DROP TABLE IF EXISTS {db}.{table}").collect()
        # NULL keys (TPC-DS sold dates) go with the first commit.
        spark.sql(f"CREATE TABLE {db}.{table} USING iceberg AS SELECT * FROM {src} "
                  f"WHERE {key} < {lo + step} OR {key} IS NULL").collect()
        for i in range(1, commits):
            a, b = lo + i * step, lo + (i + 1) * step
            spark.sql(f"INSERT INTO {db}.{table} SELECT * FROM {src} "
                      f"WHERE {key} >= {a} AND {key} < {b}").collect()
            if i % 25 == 0:
                print(f"  {table}: {i}/{commits} commits, {time.perf_counter() - start:.0f} s",
                      flush=True)
        check(spark, db, table, src)


def main():
    layout, db, src_dir, *rest = sys.argv[1:]
    src_dir = pathlib.Path(src_dir).resolve()
    spark = session(int(os.environ.get("PORT", "15002")))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}").collect()
    if layout == "many":
        appended(spark, db, src_dir, TPCH, int(rest[0]))
    elif layout == "cdc":
        # One partition reads and one writer writes each commit: an ORDER BY alone does not
        # survive the writer's parallel partitions.
        spark.sql("SET datafusion.execution.target_partitions=1").collect()
        appended(spark, db, src_dir, TPCH, int(rest[0]))
    elif layout == "dated":
        # The sales tables in many files by sold date; the others copied from the database
        # COPY_FROM (default tpcds_sf10) as they are.
        appended(spark, db, src_dir, TPCDS, int(rest[0]))
        origin = rest[1] if len(rest) > 1 else "tpcds_sf10"
        for path in sorted(src_dir.iterdir()):
            table = path.name.removesuffix(".parquet")
            if table in TPCDS:
                continue
            spark.sql(f"DROP TABLE IF EXISTS {db}.{table}").collect()
            spark.sql(f"CREATE TABLE {db}.{table} USING iceberg AS "
                      f"SELECT * FROM {origin}.{table}").collect()
            check(spark, db, table, f"{origin}.{table}")
    elif layout == "bucketed":
        only = set(rest)
        for table, key in TPCH.items():
            if only and table not in only:
                continue
            src = source(src_dir, table)
            spark.sql(f"DROP TABLE IF EXISTS {db}.{table}").collect()
            spark.sql(f"CREATE TABLE {db}.{table} USING iceberg "
                      f"PARTITIONED BY (bucket(64, {key})) AS SELECT * FROM {src}").collect()
            check(spark, db, table, src)
    else:
        sys.exit(f"unknown layout {layout}")


if __name__ == "__main__":
    main()
