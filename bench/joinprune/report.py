"""Markdown tables of a join-pruning run (run.py CSV): per query and configuration, the pass's
units and bytes before and after (from its log line), build rows and time, the server's bytes read
(/proc rchar) and read calls, the median and minimum time of the timed runs, and whether every
answer equals the first configuration's.

Usage: python report.py OUT.csv [--base CONFIG]
"""

import argparse
import collections
import csv
import json
import math
import re
import statistics

LINE = re.compile(r"(\d+) joins selected, (\d+) evaluated, (\d+) abandoned; builds (\d+) rows in "
                  r"(\d+) ms, keys \[([^\]]*)\]; pass (\d+) ms")
SCAN = re.compile(r"units (\d+)->(\d+) \(bounds -(\d+), buckets -(\d+), row groups -(\d+)\), "
                  r"bytes (\d+)->(\d+)")


def mib(b):
    return f"{b / 2**20:,.0f}"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("csv", nargs="+")
    p.add_argument("--base", default=None)
    p.add_argument("--timings-only", action="store_true")
    args = p.parse_args()
    rows = []
    for path in args.csv:
        rows.extend(csv.DictReader(open(path)))
    configs, queries = [], []
    for r in rows:
        if r["config"] not in configs:
            configs.append(r["config"])
        if r["query"] not in queries:
            queries.append(r["query"])
    base = args.base or configs[0]
    times = collections.defaultdict(list)
    digests = collections.defaultdict(set)
    errors = collections.Counter()
    io = collections.defaultdict(list)
    calls = collections.defaultdict(list)
    log = {}
    for r in rows:
        key = (r["query"], r["config"])
        if r["error"]:
            errors[key] += 1
            continue
        digests[key].add(r["digest"])
        counters = json.loads(r.get("counters") or "{}")
        if r["run"] == "warmup":
            continue
        times[key].append(float(r["seconds"]))
        if "io_rchar" in counters:
            io[key].append(counters["io_rchar"])
            calls[key].append(counters.get("io_syscr", 0))
        if counters.get("log"):
            log[key] = counters["log"][-1]
    if not args.timings_only:
        print("| query | config | selected/evaluated/abandoned | build rows | build ms | pass ms | units before → after | pruned by bounds / buckets / row groups | MiB before → after | MiB read (rchar, median) | read calls (median) |")
        print("|---|---|---|---|---|---|---|---|---|---|---|")
        for q in queries:
            for c in configs:
                key = (q, c)
                cells = ["", "", "", "", "", "", ""]
                if key in log:
                    m = LINE.search(log[key])
                    scans = SCAN.findall(log[key])
                    cells[0] = f"{m[1]}/{m[2]}/{m[3]}" if m else ""
                    cells[1] = m[4] if m else ""
                    cells[2] = m[5] if m else ""
                    cells[3] = m[7] if m else ""
                    if scans:
                        cells[4] = "; ".join(f"{s[0]} → {s[1]}" for s in scans)
                        cells[5] = "; ".join(f"{s[2]} / {s[3]} / {s[4]}" for s in scans)
                        cells[6] = "; ".join(f"{mib(int(s[5]))} → {mib(int(s[6]))}" for s in scans)
                    else:
                        cells[4] = "none reached"
                rchar = mib(statistics.median(io[key])) if io[key] else ""
                syscr = f"{statistics.median(calls[key]):,.0f}" if calls[key] else ""
                print(f"| {q} | {c} | " + " | ".join(cells) + f" | {rchar} | {syscr} |")
        print()
    head = "| query | " + " | ".join(f"{c} median s | {c} min s" for c in configs)
    head += " | " + " | ".join(f"{c}/{base}" for c in configs if c != base) + " | answers |"
    print(head)
    print("|---" * (1 + 2 * len(configs) + len(configs) - 1 + 1) + "|")
    ratios = collections.defaultdict(list)
    for q in queries:
        cells = []
        for c in configs:
            t = times[(q, c)]
            cells += [f"{statistics.median(t):.3f}" if t else "err", f"{min(t):.3f}" if t else "err"]
        for c in configs:
            if c == base:
                continue
            a, b = times[(q, c)], times[(q, base)]
            if a and b:
                ratio = statistics.median(a) / statistics.median(b)
                ratios[c].append(ratio)
                cells.append(f"{ratio:.2f}")
            else:
                cells.append("")
        same = all(digests[(q, c)] == digests[(q, base)] and len(digests[(q, c)]) == 1
                   for c in configs) and not any(errors[(q, c)] for c in configs)
        cells.append("same" if same else "**DIFFERENT or error**")
        print(f"| {q} | " + " | ".join(cells) + " |")
    for c, values in ratios.items():
        geo = math.exp(sum(map(math.log, values)) / len(values))
        print(f"\nGeometric mean of {c}/{base} medians over {len(values)} queries: {geo:.3f}; "
              f"slower by >10%: {sum(v > 1.10 for v in values)}; faster by >10%: "
              f"{sum(v < 1 / 1.10 for v in values)}")


if __name__ == "__main__":
    main()
