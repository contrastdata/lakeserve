"""Runs EXPLAIN ANALYZE of each query on a server this script starts and keeps the plans, then
derives from them (1) the planner's estimated rows against the actual rows per operator, with the
q-error of each (as bench/verify/estimates.py defines it), and (2) an audit of the joins' dynamic
filters: for each hash join, its type, build and probe rows, and whether its probe side's scans
carry a dynamic filter, and for each scan with one, the rows it read against the rows it output.

Usage: python plans.py --suite tpch|tpcds --db DATABASE --binary BIN --data-dir DIR --out DIR
         [--queries "q5 q9"] [--config NAME:K=V,...] [--env K=V]... [--views DIR]
Writes DIR/QUERY.txt, DIR/qerrors.csv, DIR/joins.csv and DIR/scans.csv.
"""

import argparse
import csv
import os
import pathlib
import re
import sys

from common import Server, apply_settings, error_text, prepare, queries, session
from run import parse_config

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "verify"))
from estimates import operators  # noqa: E402

SCALE = {"": 1, "K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}


def metric(line, name):
    found = re.search(rf"\b{name}=([0-9.]+)\s?([KMBT]?)\b", line)
    return float(found.group(1)) * SCALE[found.group(2)] if found else None


def nodes(plan):
    """(depth, operator, line) of each operator line of an indented plan."""
    out = []
    for line in plan.splitlines():
        m = re.match(r"^(\s*)(\w+Exec)\b", line)
        if m:
            out.append((len(m.group(1)) // 2, m.group(2), line))
    return out


def subtree(items, index):
    depth = items[index][0]
    end = index + 1
    while end < len(items) and items[end][0] > depth:
        end += 1
    return items[index + 1:end]


def children(items, index):
    depth = items[index][0]
    return [i for i in range(index + 1, index + 1 + len(subtree(items, index)))
            if items[i][0] == depth + 1]


def audit(query, plan, joins, scans):
    items = nodes(plan)
    for i, (depth, op, line) in enumerate(items):
        if op == "HashJoinExec":
            kids = children(items, i)
            if len(kids) != 2:
                continue
            join_type = re.search(r"join_type=(\w+)", line).group(1)
            mode = re.search(r"mode=(\w+)", line).group(1)
            build_rows = metric(line, "build_input_rows")
            probe_rows = metric(line, "input_rows")
            out_rows = metric(line, "output_rows")
            probe = [items[kids[1]]] + subtree(items, kids[1])
            filtered = [l for _, o, l in probe if o == "DataSourceExec" and "DynamicFilter" in l]
            joins.writerow([query, depth, join_type, mode, build_rows, probe_rows, out_rows,
                            len(filtered), "dynamic_filter_pushdown" in line])
        if op == "DataSourceExec":
            table = re.search(r"/warehouse/[^/]+/([^/]+)/", line) or re.search(r"/([^/]+)/[^/]*\.parquet", line)
            dynamic = len(re.findall(r"DynamicFilter \[", line))
            empty = len(re.findall(r"DynamicFilter \[ empty \]", line))
            scans.writerow([query, depth, table.group(1) if table else "", dynamic, empty,
                            metric(line, "output_rows"),
                            metric(line, "pushdown_rows_pruned"),
                            metric(line, "pushdown_rows_matched"),
                            metric(line, "row_groups_pruned_statistics"),
                            metric(line, "page_index_rows_pruned")])


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", required=True, choices=["tpch", "tpcds"])
    p.add_argument("--db", required=True)
    p.add_argument("--binary", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--queries", default="")
    p.add_argument("--config", default="default")
    p.add_argument("--env", action="append", default=[])
    p.add_argument("--views", default=None)
    p.add_argument("--port", type=int, default=15002)
    args = p.parse_args()
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    env = dict(e.split("=", 1) for e in args.env)
    server = Server(args.binary, args.data_dir, env, port=args.port).start()
    spark = session(args.port)
    prepare(spark, args.suite, args.db, args.views)
    apply_settings(spark, parse_config(args.config)[1])
    wanted = set(args.queries.split())
    with open(out / "qerrors.csv", "w", newline="") as q, \
            open(out / "joins.csv", "w", newline="") as j, \
            open(out / "scans.csv", "w", newline="") as s:
        qerrors, joins, scans = csv.writer(q), csv.writer(j), csv.writer(s)
        qerrors.writerow(["query", "depth", "operator", "kind", "estimate", "actual", "q_error"])
        joins.writerow(["query", "depth", "join_type", "mode", "build_rows", "probe_rows",
                        "output_rows", "probe_scans_with_dynamic_filter", "unused"])
        scans.writerow(["query", "depth", "table", "dynamic_filters", "empty_dynamic_filters",
                        "output_rows", "pushdown_rows_pruned", "pushdown_rows_matched",
                        "row_groups_pruned_statistics", "page_index_rows_pruned"])
        for name, sql in queries(args.suite, args.db):
            if wanted and name not in wanted:
                continue
            try:
                plan = "\n".join(r[0] for r in spark.sql(f"EXPLAIN ANALYZE {sql}").collect())
            except Exception as e:  # noqa: BLE001
                print(f"{name}: {error_text(e)}", flush=True)
                if not server.alive():
                    server.start()
                    spark = session(args.port)
                    prepare(spark, args.suite, args.db, args.views)
                    apply_settings(spark, parse_config(args.config)[1])
                continue
            (out / f"{name}.txt").write_text(plan)
            worst = 1.0
            for depth, operator, kind, estimate, actual in operators(plan):
                q_error = None
                if estimate is not None:
                    q_error = max(estimate, actual, 1) / max(min(estimate, actual), 1)
                    worst = max(worst, q_error)
                qerrors.writerow([name, depth, operator, kind, estimate, int(actual),
                                  "" if q_error is None else f"{q_error:.2f}"])
            audit(name, plan, joins, scans)
            for f in (q, j, s):
                f.flush()
            print(f"{name}: worst q-error {worst:.1f}", flush=True)
    try:
        spark.stop()
    except Exception:  # noqa: BLE001
        pass
    server.stop()


if __name__ == "__main__":
    main()
