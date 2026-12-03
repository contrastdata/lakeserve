"""Times TPC-H or TPC-DS queries on a server this script starts, under one or more configurations
interleaved query by query and run by run, so that a configuration and its alternative see the
same state of the host. Each run records the time, the rows, a digest of the answer and the
server's peak resident memory during the query.

A configuration is NAME or NAME:KEY=VALUE,KEY=VALUE of session settings (SET) applied before each
of its runs, so all configurations run on one server and one binary. A variant
NAME:DIR runs, for each query with a file DIR/QUERY.sql, that text instead (hand rewrites); its
other queries are skipped.

Usage: python run.py --suite tpch|tpcds --db DATABASE --binary BIN --data-dir DIR --out OUT.csv
         [--config NAME[:K=V,...]]... [--variant NAME:DIR]... [--queries "q1 q5"]
         [--runs 5] [--warmup 1] [--timeout 600] [--env K=V]...
"""

import argparse
import csv
import os
import pathlib
import time

import json

from common import (Server, Timeout, apply_settings, counter_deltas, error_text, io_deltas,
                    log_offset, metrics, prepare, process_io, pruning_lines, queries, run_query,
                    session)
from workloads import qualify  # noqa: E402 - common puts bench/ on the path


def parse_config(text):
    name, _, rest = text.partition(":")
    settings = {}
    for item in filter(None, rest.split(",")):
        key, _, value = item.partition("=")
        settings[key.strip()] = value.strip()
    return name, settings


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", required=True, choices=["tpch", "tpcds", "custom"])
    p.add_argument("--query-file", default=None)
    p.add_argument("--http-port", type=int, default=15080)
    p.add_argument("--db", required=True)
    p.add_argument("--binary", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--config", action="append", default=[])
    p.add_argument("--variant", action="append", default=[])
    p.add_argument("--queries", default="")
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--warmup", type=int, default=1)
    p.add_argument("--timeout", type=float, default=600)
    p.add_argument("--env", action="append", default=[])
    p.add_argument("--port", type=int, default=15002)
    p.add_argument("--views", default=None,
                   help="a directory of Parquet tables to query as temporary views (--db views:SF)")
    args = p.parse_args()

    configs = [parse_config(c) for c in (args.config or ["default"])]
    # Every configuration resets what the others set: DataFusion's and Lakeserve's own defaults.
    all_keys = sorted({k for _, s in configs for k in s})
    variants = []
    for v in args.variant:
        name, _, directory = v.partition(":")
        variants.append((name, pathlib.Path(directory)))
    env = dict(e.split("=", 1) for e in args.env)
    server = Server(args.binary, args.data_dir, env, port=args.port,
                    http_port=args.http_port).start()
    spark = session(args.port)
    defaults = {}
    for key in all_keys:
        # A key that some configuration leaves out keeps the server's value for it, if the
        # server shows it.
        try:
            rows = spark.sql(f"SET {key}").collect()
            defaults[key] = rows[0][1] if rows else None
        except Exception:  # noqa: BLE001
            defaults[key] = None
    prepare(spark, args.suite, args.db, args.views)
    wanted = set(args.queries.split())
    plan = [(n, s) for n, s in queries(args.suite, args.db, args.query_file)
            if not wanted or n in wanted]

    runs = []  # (config name, settings, sql override dir)
    for name, settings in configs:
        runs.append((name, settings, None))
    for name, directory in variants:
        runs.append((name, {}, directory))

    new_file = not os.path.exists(args.out)
    with open(args.out, "a", newline="") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["suite", "db", "query", "config", "run", "seconds", "rows", "digest",
                             "peak_bytes", "error", "counters"])
        for query, base_sql in plan:
            timed_out = set()
            for run in range(-args.warmup + 1, args.runs + 1):
                for name, settings, directory in runs:
                    if name in timed_out:
                        continue
                    sql = base_sql
                    if directory is not None:
                        path = directory / f"{query}.sql"
                        if not path.exists():
                            continue
                        sql = path.read_text().strip().rstrip(";")
                        if args.suite == "tpch" and not args.db.startswith("views:"):
                            sql = qualify(sql, args.db + ".{}")
                    if not server.alive():
                        server.start()
                        spark = session(args.port, spark)
                        prepare(spark, args.suite, args.db, args.views)
                    apply_settings(spark, {k: settings.get(k, defaults[k]) for k in all_keys
                                           if settings.get(k, defaults[k]) is not None})
                    before = metrics(args.http_port)
                    offset = log_offset(server)
                    io = process_io(server)
                    try:
                        seconds, rows, dig, peak = run_query(spark, sql, args.timeout, server)
                        error = ""
                    except Timeout as e:
                        seconds, rows, dig, peak, error = args.timeout, 0, "", None, str(e)
                        timed_out.add(name)
                    except Exception as e:  # noqa: BLE001 - a failure is a result here
                        seconds, rows, dig, peak, error = getattr(e, "seconds", 0), 0, "", None, error_text(e)
                        if not server.alive():
                            error = "server died: " + error
                    label = "warmup" if run <= 0 else run
                    counters = counter_deltas(before, metrics(args.http_port))
                    counters.update(io_deltas(io, process_io(server)))
                    lines = pruning_lines(server, offset)
                    if lines:
                        counters["log"] = lines
                    writer.writerow([args.suite, args.db, query, name, label, f"{seconds:.4f}",
                                     rows, dig, peak or "", error, json.dumps(counters)])
                    f.flush()
                    print(f"{query} {name} {label}: {seconds:.3f} s rows={rows} {dig} "
                          f"peak={(peak or 0) / 2**30:.2f} GiB {error}", flush=True)
                    if error.startswith("timed out") and "did not stop" in error:
                        server.stop()
    try:
        spark.stop()
    except Exception:  # noqa: BLE001
        pass
    server.stop()


if __name__ == "__main__":
    main()
