"""Summarizes a cluster4_run.py CSV: answers against `off`, the join-pruning counters of each
configuration from the coordinator's lines, placement decisions, and time ratios (direction only).

Usage: python clus_summary.py OUT.csv
"""

import collections
import csv
import json
import math
import re
import sys

rows = list(csv.DictReader(open(sys.argv[1])))
by = collections.defaultdict(dict)
for r in rows:
    by[r["query"]][r["config"]] = r
configs = []
for r in rows:
    if r["config"] not in configs:
        configs.append(r["config"])
print("statements", len(by), "configs", configs)
diff = [q for q, c in by.items()
        if len({x["digest"] for x in c.values() if not x["error"]}) > 1]
errors = [(q, k, x["error"][:80]) for q, c in by.items() for k, x in c.items() if x["error"]]
print("answers differ:", diff)
print("errors:", errors)
LINE = re.compile(r"(\d+) joins selected, (\d+) evaluated, (\d+) abandoned; builds (\d+) rows")
for config in configs:
    total = collections.Counter()
    selected_nothing_pruned = 0
    ratios = []
    for q, c in by.items():
        x = c.get(config)
        if not x:
            continue
        lines = json.loads(x["log"] or "[]")
        pruned_any = False
        selected = 0
        for line in lines:
            m = LINE.search(line)
            if m:
                selected += int(m[1])
                total["queries with joins selected"] += 1
                total["joins selected"] += int(m[1])
                total["evaluated"] += int(m[2])
                total["abandoned"] += int(m[3])
            m = re.search(r"summary only (\d+); rows in plan (\d+) bytes", line)
            if m:
                total["summary only"] += int(m[1])
                total["rows in plan bytes"] += int(m[2])
            for a, b in re.findall(r"units (\d+)->(\d+)", line):
                total["units before"] += int(a)
                total["units after"] += int(b)
                pruned_any |= int(b) < int(a)
            if ": single worker;" in line:
                total["pruned queries on one worker"] += 1
            if ": fanned out;" in line:
                total["pruned queries fanned out"] += 1
        if selected and not pruned_any:
            selected_nothing_pruned += 1
        base = c.get("off")
        if base and not x["error"] and not base["error"] and float(base["seconds"]) > 0:
            ratios.append(float(x["seconds"]) / float(base["seconds"]))
    total["statements selected, nothing pruned"] = selected_nothing_pruned
    gm = math.exp(sum(map(math.log, ratios)) / len(ratios)) if ratios else float("nan")
    print(f"{config}: time geomean vs off {gm:.3f} (1 run, jp-build: direction only)")
    for k, v in total.items():
        print(f"   {k}: {v}")
