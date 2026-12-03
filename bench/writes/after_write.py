"""The first queries after a bulk write, and the table's statistics, on Lakeserve and on Spark.

Each engine loads ClickBench `hits` by CTAS, then runs each query twice: right after the write,
and again. For Lakeserve it reports what each run read from the object store, summed over the
nodes' metrics endpoints, so that a write whose files went to the caches that scans read shows no
reads. Then each engine computes the table's statistics with `compute_table_stats`, and the
script compares the distinct counts of the Puffin files they wrote.

Usage: after_write.py --lakeserve sc://HOST:PORT [--spark sc://HOST:PORT]
       [--metrics http://HOST:PORT,...] [--label LABEL] [--out FILE.csv] [--keep]
"""

import argparse
import csv
import json
import os
import re
import sys
import time
import urllib.request

from pyspark.sql import SparkSession

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
# After this directory: the suite has a `run` module of its own.
sys.path.append(os.path.join(HERE, "..", "verify", "writes"))
import aws  # noqa: E402
import checks  # noqa: E402
import run  # noqa: E402

DATABASE = "lakeserve_w_ddlbench"
QUERIES = {
    "count": "SELECT COUNT(*) FROM {t}",
    "sums": "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM {t}",
    "users": "SELECT COUNT(DISTINCT UserID) FROM {t}",
    "phrases": "SELECT SearchPhrase, COUNT(*) AS c FROM {t} WHERE SearchPhrase <> '' "
               "GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    "urls": "SELECT COUNT(*) FROM {t} WHERE URL LIKE '%google%'",
    "point": "SELECT COUNT(*) FROM {t} WHERE UserID = 435090932899640449",
}
READS = ("lakeserve_object_store_get_requests_total", "lakeserve_object_store_get_bytes_total")


class Engine:
    def __init__(self, session):
        self.session = session


def object_store_reads(endpoints):
    """GET requests and bytes the nodes sent to the object store so far."""
    totals = [0, 0]
    for endpoint in endpoints:
        with urllib.request.urlopen(f"{endpoint.rstrip('/')}/metrics", timeout=10) as response:
            for line in response.read().decode().splitlines():
                name, _, value = line.partition(" ")
                if name in READS:
                    totals[READS.index(name)] += int(float(value))
    return totals


def timed(session, sql):
    start = time.perf_counter()
    rows = session.sql(sql).collect()
    return time.perf_counter() - start, rows


def statistics(spark, table):
    """The ndv of each field of the current snapshot's statistics, by field id."""
    location = spark.sql(f"SELECT file FROM {table}.metadata_log_entries "
                         "ORDER BY timestamp DESC LIMIT 1").collect()[0][0]
    metadata = json.loads(aws.s3_get(location))
    current = len(checks.snapshots_by_sequence(metadata)) - 1
    found, errors = checks.describe_statistics(metadata, aws.s3_get)
    ndvs = {fields[0]: ndv for (ordinal, kind, fields), ndv in found.items()
            if ordinal == current and kind == checks.THETA_BLOB and len(fields) == 1}
    names = {f["id"]: f["name"] for s in metadata["schemas"]
             if s["schema-id"] == metadata["current-schema-id"] for f in s["fields"]}
    return {names.get(k, k): v for k, v in ndvs.items()}, errors


def measure(name, url, endpoints, spark, writer, where=None):
    session = SparkSession.builder.remote(url).create()
    if name != "spark":
        session.conf.set("lakeserve.reuse.enabled", "false")
    table = f"{DATABASE}.after_{re.sub(r'[^a-z0-9]+', '_', name.lower())}"
    session.sql(f"DROP TABLE IF EXISTS {table} PURGE").collect()
    select = run.lakeserve_hits_select(Engine(session))
    if name == "spark":
        # Spark reads S3 through Iceberg's file IO only: it copies the same rows from the
        # typed table.
        select = "SELECT * FROM lakeserve_clickbench.hits"
    if where:
        select = f"{select} WHERE {where}"
    seconds, _ = timed(session, f"CREATE TABLE {table} USING iceberg "
                                f"TBLPROPERTIES ('format-version'='2') AS {select}")
    files = session.sql(f"SELECT COUNT(*), SUM(file_size_in_bytes) FROM {table}.files").collect()[0]
    print(f"{name:<9} CTAS {seconds:7.1f} s, {files[0]} files, {files[1] / 1e9:.2f} GB", flush=True)
    writer.writerow({"engine": name, "step": "ctas", "seconds": f"{seconds:.3f}",
                     "files": files[0], "bytes": files[1]})
    for query, sql in QUERIES.items():
        for attempt in ("first", "second"):
            before = object_store_reads(endpoints) if endpoints else None
            seconds, rows = timed(session, sql.format(t=table))
            reads = [a - b for a, b in zip(object_store_reads(endpoints), before)] if endpoints else ["", ""]
            print(f"{name:<9} {query:<8} {attempt:<6} {seconds * 1000:9.1f} ms  "
                  f"gets {reads[0]!s:>6}  {reads[1] / 1e6 if reads[1] != '' else 0:9.1f} MB  {rows[0][:2]}",
                  flush=True)
            writer.writerow({"engine": name, "step": f"{query}-{attempt}", "seconds": f"{seconds:.3f}",
                             "gets": reads[0], "get_bytes": reads[1]})
    seconds, rows = timed(session, f"CALL glue.system.compute_table_stats(table => '{table}')")
    print(f"{name:<9} compute_table_stats {seconds:7.1f} s -> {rows[0][0]}", flush=True)
    writer.writerow({"engine": name, "step": "compute_table_stats", "seconds": f"{seconds:.3f}"})
    ndvs, errors = statistics(spark or session, table)
    for error in errors:
        print(f"{name:<9} statistics: {error}", flush=True)
    return session, table, ndvs


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--lakeserve", required=True)
    parser.add_argument("--spark")
    parser.add_argument("--metrics", default="", help="Lakeserve metrics endpoints, comma-separated")
    parser.add_argument("--label", default="lakeserve")
    parser.add_argument("--out", default="after_write.csv")
    parser.add_argument("--keep", action="store_true", help="keep the tables")
    parser.add_argument("--where", help="a predicate on hits that selects the rows to write")
    args = parser.parse_args()
    endpoints = [e for e in args.metrics.split(",") if e]
    spark = SparkSession.builder.remote(args.spark).create() if args.spark else None
    fields = ["engine", "step", "seconds", "files", "bytes", "gets", "get_bytes"]
    with open(args.out, "w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=fields)
        writer.writeheader()
        made = [measure(args.label, args.lakeserve, endpoints, spark, writer, args.where)]
        if args.spark:
            made.append(measure("spark", args.spark, [], spark, writer, args.where))
    if len(made) == 2:
        ours, theirs = made[0][2], made[1][2]
        worst = 0.0
        for column in sorted(set(ours) | set(theirs), key=str):
            a, b = ours.get(column), theirs.get(column)
            if a is None or b is None:
                print(f"ndv {column}: {args.label} {a}, spark {b}")
                continue
            worst = max(worst, abs(a - b) / max(a, b, 1))
        print(f"ndv: {len(ours)} columns from {args.label}, {len(theirs)} from Spark, "
              f"largest difference {worst:.2%}")
    if not args.keep:
        for session, table, _ in made:
            session.sql(f"DROP TABLE IF EXISTS {table} PURGE").collect()


if __name__ == "__main__":
    main()
