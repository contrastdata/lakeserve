"""Summaries of the plans that plans.py kept: q-errors of the joins' estimates, and an audit of the
joins' dynamic filters.

The actual rows of an operator are after the runtime filters that reached it, so the q-error of a
scan or a join mixes estimation error with what the filters removed; joins are reported apart
from aggregations, whose group counts are estimated without distinct counts here.

Usage: python audit.py DIR...   (each a plans.py output directory)
"""

import collections
import csv
import pathlib
import statistics
import sys


def pct(values, p):
    s = sorted(values)
    return s[int(p * (len(s) - 1))] if s else float("nan")


def main():
    for directory in map(pathlib.Path, sys.argv[1:]):
        print(f"## {directory.name}\n")
        worst = collections.defaultdict(lambda: collections.defaultdict(lambda: 1.0))
        all_joins = []
        with open(directory / "qerrors.csv") as f:
            for r in csv.DictReader(f):
                if not r["q_error"]:
                    continue
                q = float(r["q_error"])
                kind = {"HashJoinExec": "join", "AggregateExec": "aggregate",
                        "DataSourceExec": "scan"}.get(r["operator"])
                if kind:
                    worst[kind][r["query"]] = max(worst[kind][r["query"]], q)
                if kind == "join":
                    all_joins.append(q)
        print("| operator | queries | median of worst | 90th pct of worst | max | queries worst >= 10 | >= 100 |")
        print("|---|---|---|---|---|---|---|")
        for kind in ["join", "aggregate", "scan"]:
            v = list(worst[kind].values())
            if v:
                print(f"| {kind} | {len(v)} | {statistics.median(v):.1f} | {pct(v, .9):.1f} | "
                      f"{max(v):.0f} | {sum(x >= 10 for x in v)} | {sum(x >= 100 for x in v)} |")
        if all_joins:
            print(f"\nAll {len(all_joins)} hash joins: q-error median {statistics.median(all_joins):.1f}, "
                  f"90th pct {pct(all_joins, .9):.1f}, share >= 10: "
                  f"{sum(x >= 10 for x in all_joins) / len(all_joins):.0%}\n")
        joins = list(csv.DictReader(open(directory / "joins.csv")))
        by_type = collections.Counter(j["join_type"] for j in joins)
        with_filter = sum(1 for j in joins if int(j["probe_scans_with_dynamic_filter"]) > 0)
        print(f"Hash joins: {len(joins)} ({', '.join(f'{k} {v}' for k, v in by_type.most_common())}); "
              f"with a dynamic filter in a probe-side scan: {with_filter}.")
        bigger_build = [j for j in joins if j["build_rows"] and j["probe_rows"]
                        and float(j["build_rows"]) > float(j["probe_rows"])]
        print(f"Joins whose build side had more rows than their probe side: {len(bigger_build)} "
              f"(in {len({j['query'] for j in bigger_build})} queries); their build rows total "
              f"{sum(float(j['build_rows']) for j in bigger_build) / 1e6:.1f} M.")
        scans = list(csv.DictReader(open(directory / "scans.csv")))
        dyn = [s for s in scans if int(s["dynamic_filters"]) > 0]
        pruned = sum(float(s["pushdown_rows_pruned"] or 0) for s in dyn)
        matched = sum(float(s["pushdown_rows_matched"] or 0) for s in dyn)
        print(f"Scans: {len(scans)}, with a dynamic filter {len(dyn)} (still empty at the end: "
              f"{sum(1 for s in dyn if int(s['empty_dynamic_filters']) > 0)}); rows those filters "
              f"removed while decoding {pruned / 1e6:.1f} M, kept {matched / 1e6:.1f} M.\n")


if __name__ == "__main__":
    main()
