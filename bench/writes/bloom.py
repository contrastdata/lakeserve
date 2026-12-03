"""Point lookups on tables written with and without Parquet Bloom filters, by Lakeserve and Spark.

Each engine writes ClickBench `hits` twice, once with a Bloom filter on `UserID`
(`write.parquet.bloom-filter-enabled.column.UserID`), and both engines look up user ids that the
table holds and ids it does not hold in every copy. Min/max statistics cannot rule out a random
id, so without filters a lookup reads the column of every row group. For Lakeserve the script
reports the object store reads of the lookups, summed over the nodes' metrics endpoints.

Usage: bloom.py --lakeserve sc://HOST:PORT --spark sc://HOST:PORT [--metrics http://HOST:PORT,...]
       [--out FILE.csv] [--keep]
"""

import argparse
import csv
import os
import random
import statistics
import sys
import time

from pyspark.sql import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import after_write  # noqa: E402
import run  # noqa: E402

DATABASE = after_write.DATABASE
BLOOM = "'write.parquet.bloom-filter-enabled.column.UserID'='true'"
LOOKUPS = 15


def make(session, name, bloom):
    table = f"{DATABASE}.bloom_{name}_{'on' if bloom else 'off'}"
    session.sql(f"DROP TABLE IF EXISTS {table} PURGE").collect()
    properties = "'format-version'='2'" + (f", {BLOOM}" if bloom else "")
    select = run.lakeserve_hits_select(after_write.Engine(session))
    if name == "spark":
        # Spark reads S3 through Iceberg's file IO only: it copies the same rows from the
        # typed table.
        select = "SELECT * FROM lakeserve_clickbench.hits"
    start = time.perf_counter()
    session.sql(f"CREATE TABLE {table} USING iceberg TBLPROPERTIES ({properties}) AS {select}").collect()
    seconds = time.perf_counter() - start
    size = session.sql(f"SELECT SUM(file_size_in_bytes) FROM {table}.files").collect()[0][0]
    print(f"{name:<9} bloom {'on ' if bloom else 'off'} CTAS {seconds:6.1f} s, {size / 1e9:.3f} GB", flush=True)
    return table, seconds, size


def lookups(session, table, ids, endpoints):
    """The median latency of looking up each of `ids`, the rows found, and the reads made."""
    before = after_write.object_store_reads(endpoints) if endpoints else None
    times, found = [], 0
    for user in ids:
        seconds, rows = after_write.timed(session, f"SELECT COUNT(*) FROM {table} WHERE UserID = {user}")
        times.append(seconds)
        found += rows[0][0]
    reads = [a - b for a, b in zip(after_write.object_store_reads(endpoints), before)] if endpoints else ["", ""]
    return statistics.median(times), found, reads


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--lakeserve", required=True)
    parser.add_argument("--spark", required=True)
    parser.add_argument("--metrics", default="")
    parser.add_argument("--out", default="bloom.csv")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    endpoints = [e for e in args.metrics.split(",") if e]
    sessions = {"lakeserve": SparkSession.builder.remote(args.lakeserve).create(),
                "spark": SparkSession.builder.remote(args.spark).create()}
    sessions["lakeserve"].conf.set("lakeserve.reuse.enabled", "false")
    tables = {}
    with open(args.out, "w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=["writer", "bloom", "reader", "ids", "step", "seconds",
                                                 "rows", "gets", "get_bytes", "bytes"])
        writer.writeheader()
        for name, session in sessions.items():
            for bloom in (False, True):
                table, seconds, size = make(session, name, bloom)
                tables[(name, bloom)] = table
                writer.writerow({"writer": name, "bloom": bloom, "step": "ctas",
                                 "seconds": f"{seconds:.3f}", "bytes": size})
        sample = sessions["spark"].sql(
            f"SELECT DISTINCT UserID FROM {tables[('spark', False)]} WHERE UserID % 1000003 = 7 LIMIT {LOOKUPS}"
        ).collect()
        present = [row[0] for row in sample]
        absent = [random.Random(7).getrandbits(62) * 2 + 1 for _ in range(LOOKUPS)]
        for (name, bloom), table in tables.items():
            for reader, session in sessions.items():
                for kind, ids in (("present", present), ("absent", absent)):
                    median, found, reads = lookups(session, table, ids,
                                                   endpoints if reader == "lakeserve" else [])
                    print(f"{name:<9} bloom {'on ' if bloom else 'off'} read by {reader:<9} {kind:<7} "
                          f"median {median * 1000:7.1f} ms, {found} rows, gets {reads[0]!s:>6}, "
                          f"{(reads[1] or 0) / 1e6:8.1f} MB", flush=True)
                    writer.writerow({"writer": name, "bloom": bloom, "reader": reader, "ids": kind,
                                     "step": "lookup", "seconds": f"{median:.4f}", "rows": found,
                                     "gets": reads[0], "get_bytes": reads[1]})
    if not args.keep:
        for (name, _), table in tables.items():
            sessions[name].sql(f"DROP TABLE IF EXISTS {table} PURGE").collect()


if __name__ == "__main__":
    main()
