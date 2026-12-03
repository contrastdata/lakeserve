"""Splits a run.py comparison by whether the option changes the query's plan: the queries whose
plan it leaves alone show the noise of the host, which bounds what the others can show.

Usage: python split.py RUNS.csv EXPLAIN_ON_DIR [--base off --other on]
"""

import csv
import math
import pathlib
import statistics
import sys
from collections import defaultdict


def main():
    runs, explain = sys.argv[1], pathlib.Path(sys.argv[2])
    base, other = "off", "on"
    times = defaultdict(list)
    for r in csv.DictReader(open(runs)):
        if r["run"] != "warmup" and not r["error"]:
            times[(r["query"], r["config"])].append(float(r["seconds"]))
    changed = {p.stem for p in explain.glob("*.txt") if "PredicateTransferExec" in p.read_text()}
    groups = {"plan changed": [], "plan unchanged": []}
    for (q, c), v in times.items():
        if c != other or (q, base) not in times:
            continue
        ratio = statistics.median(v) / statistics.median(times[(q, base)])
        groups["plan changed" if q in changed else "plan unchanged"].append((q, ratio))
    for name, items in groups.items():
        if not items:
            continue
        ratios = sorted(r for _, r in items)
        g = math.exp(sum(map(math.log, ratios)) / len(ratios))
        print(f"{name}: {len(ratios)} queries, geomean on/off {g:.3f}, median {statistics.median(ratios):.3f}, "
              f"p10 {ratios[int(0.1 * (len(ratios) - 1))]:.2f}, p90 {ratios[int(0.9 * (len(ratios) - 1))]:.2f}, "
              f"min {ratios[0]:.2f}, max {ratios[-1]:.2f}")
        if name == "plan changed":
            print("  " + ", ".join(f"{q} {r:.2f}" for q, r in sorted(items, key=lambda x: -x[1])))


if __name__ == "__main__":
    main()
