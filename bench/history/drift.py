"""Whether what the history learned of one snapshot serves later ones: on a copy of a TPC-H warehouse,
a server with the history on runs QUERIES once to learn; then rows are appended to the fact tables,
SHARE of each, as new snapshots; then the queries are timed on that server, whose history holds the
old snapshots only, and on a fresh server with the history off. Plans are recorded for both.

Usage: python drift.py DATA_DIR DATABASE OUT [--share 0.05] [--passes 5] [--queries q9 q17 q20]
Environment: LAKESERVE (the binary), PORT (15002).
"""

import argparse
import csv
import pathlib
import statistics

from run import ARMS, Server, plan_text, queries, timed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("data_dir")
    parser.add_argument("database")
    parser.add_argument("out")
    parser.add_argument("--share", type=float, default=0.05)
    parser.add_argument("--passes", type=int, default=5)
    parser.add_argument("--queries", nargs="+", default=["q9", "q17", "q20"])
    args = parser.parse_args()
    out = pathlib.Path(args.out)
    (out / "plans").mkdir(parents=True, exist_ok=True)
    work = [(n, s) for n, s in queries("tpch", args.database) if n in args.queries]
    times = {}
    with Server(args.data_dir, ARMS["on"], str(out / "server-on.log")) as server:
        spark = server.spark
        for name, sql in work:
            timed(spark, sql, 600)
        before = {name: plan_text(spark, sql) for name, sql in work}
        for table, key in [("lineitem", "l_orderkey"), ("orders", "o_orderkey")]:
            rows = spark.sql(f"SELECT count(*) FROM {args.database}.{table}").collect()[0][0]
            spark.sql(f"INSERT INTO {args.database}.{table} SELECT * FROM {args.database}.{table} "
                      f"ORDER BY {key} LIMIT {int(rows * args.share)}").collect()
            after = spark.sql(f"SELECT count(*) FROM {args.database}.{table}").collect()[0][0]
            print(f"{table}: {rows} -> {after} rows", flush=True)
        for name, sql in work:
            (out / "plans" / f"on-before-{name}.txt").write_text(before[name])
            (out / "plans" / f"on-after-{name}.txt").write_text(plan_text(spark, sql))
            times[("on", name)] = [timed(spark, sql, 600)[0] for _ in range(args.passes)]
    with Server(args.data_dir, ARMS["off"], str(out / "server-off.log")) as server:
        spark = server.spark
        for name, sql in work:
            timed(spark, sql, 600)
            (out / "plans" / f"off-after-{name}.txt").write_text(plan_text(spark, sql))
            times[("off", name)] = [timed(spark, sql, 600)[0] for _ in range(args.passes)]
    with open(out / "drift.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["query", "off_median", "on_median", "on_over_off", "on_plan_kept"])
        for name, _ in work:
            off, on = statistics.median(times[("off", name)]), statistics.median(times[("on", name)])
            kept = (out / "plans" / f"on-before-{name}.txt").read_text() == (
                out / "plans" / f"on-after-{name}.txt").read_text()
            writer.writerow([name, f"{off:.3f}", f"{on:.3f}", f"{on / off:.3f}", kept])
            print(f"{name}: off {off:.3f} s, on {on:.3f} s ({on / off:.3f}), "
                  f"plan learned before the appends kept: {kept}", flush=True)


if __name__ == "__main__":
    main()
