"""Loads Parquet tables into a local Lakeserve warehouse: one Iceberg table per table directory or
file of SRC, written by Lakeserve's own writer with CREATE TABLE AS SELECT, then counted.

The official loads (bench/datagen) go through Spark, Glue and S3; this is the local equivalent for
a `lakeserve start` warehouse. It writes no Puffin distinct counts: Lakeserve reads them but does
not write them, so the tables carry the row counts and column bounds of their manifests only.

Usage: python load.py DATABASE SRC [TABLE...]
  SRC holds TABLE/ directories of Parquet files (tpchgen-cli --parts) or TABLE.parquet files.
Environment: PORT (15002).
"""

import os
import pathlib
import sys
import time

from common import session


def main():
    database, src, *only = sys.argv[1:]
    src = pathlib.Path(src).resolve()
    spark = session(int(os.environ.get("PORT", "15002")))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}").collect()
    tables = sorted({p.name.removesuffix(".parquet") for p in src.iterdir()
                     if p.is_dir() or p.suffix == ".parquet"})
    for table in only or tables:
        path = src / table if (src / table).is_dir() else src / f"{table}.parquet"
        start = time.perf_counter()
        spark.sql(f"DROP TABLE IF EXISTS {database}.{table}").collect()
        spark.sql(f"CREATE TABLE {database}.{table} AS SELECT * FROM parquet.`{path}`").collect()
        rows = spark.sql(f"SELECT count(*) FROM {database}.{table}").collect()[0][0]
        source = spark.sql(f"SELECT count(*) FROM parquet.`{path}`").collect()[0][0]
        status = "ok" if rows == source else f"MISMATCH (source {source})"
        print(f"{database}.{table}: {rows} rows in {time.perf_counter() - start:.0f} s, {status}",
              flush=True)


if __name__ == "__main__":
    main()
