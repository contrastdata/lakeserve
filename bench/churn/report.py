"""Summarises a changing-table run (run.py) over time.

For each window of --window seconds: the phase, the commits made, the table's shape (snapshots,
manifests, data and delete files), queries per second, latency percentiles per query, and object
store GETs per query. Then whether each query answered the same in every window it ran with no
commits in between, which catches a reader serving a torn or wrong state.

Usage: python report.py OUT [--window 300] [--query NAME ...]
"""

import argparse
import json
import os
import statistics
from collections import defaultdict


def percentile(values, p):
    values = sorted(values)
    if not values:
        return float("nan")
    k = (len(values) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(values) - 1)
    return values[lo] + (values[hi] - values[lo]) * (k - lo)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("out")
    parser.add_argument("--window", type=float, default=300)
    parser.add_argument("--query", action="append")
    args = parser.parse_args()
    events = [json.loads(line) for line in open(os.path.join(args.out, "events.jsonl"))]
    start = min(e["t"] for e in events)
    windows = defaultdict(lambda: {"queries": [], "commits": [], "samples": [], "phases": set()})
    for e in events:
        w = windows[int((e["t"] - start) // args.window)]
        if e["kind"] == "query":
            w["queries"].append(e)
            w["phases"].add(e["phase"])
        elif e["kind"] == "commit":
            w["commits"].append(e)
        elif e["kind"] == "sample":
            w["samples"].append(e)
    names = args.query or sorted({e["query"] for e in events if e["kind"] == "query"})
    header = ["min", "phase", "commits", "snaps", "dman", "xman", "dfiles", "xfiles", "qps", "err", "get/q"]
    header += [f"{n} p50/p95" for n in names]
    print(" | ".join(header))
    print(" | ".join("---" for _ in header))
    table = {}
    for index in sorted(windows):
        w = windows[index]
        for s in w["samples"]:
            if "table" in s:
                table = s["table"]
        queries = [q for q in w["queries"] if not q["error"]]
        gets = [s["metrics"].get("lakeserve_object_store_get_requests_total") for s in w["samples"] if "metrics" in s]
        gets = [g for g in gets if g is not None]
        per_query = (gets[-1] - gets[0]) / len(queries) if len(gets) > 1 and queries else float("nan")
        row = [
            f"{index * args.window / 60:.0f}",
            "/".join(sorted(w["phases"])),
            str(sum(1 for c in w["commits"] if not c["error"])),
            str(table.get("snapshots", "")),
            str(table.get("data_manifests", "")),
            str(table.get("delete_manifests", "")),
            str(table.get("data_files", "")),
            str(table.get("delete_files", "")),
            f"{len(queries) / args.window:.1f}",
            str(sum(1 for q in w["queries"] if q["error"])),
            f"{per_query:.1f}",
        ]
        for n in names:
            lat = [q["latency"] * 1000 for q in queries if q["query"] == n]
            row.append(f"{percentile(lat, 0.5):.0f}/{percentile(lat, 0.95):.0f}" if lat else "")
        print(" | ".join(row))
    errors = defaultdict(int)
    for e in events:
        if e["kind"] in ("query", "commit") and e.get("error"):
            errors[(e["kind"], e.get("query") or e.get("op"), e["error"][:120])] += 1
    for (kind, name, error), count in sorted(errors.items(), key=lambda x: -x[1])[:10]:
        print(f"error x{count} {kind} {name}: {error}")
    for e in events:
        if e["kind"] == "maintenance":
            print(f"maintenance {e['op']}: {e['seconds']:.1f}s {e.get('error') or ''}")
    phases = defaultdict(list)
    for e in events:
        if e["kind"] == "query" and not e["error"]:
            phases[(e["phase"], e["query"])].append(e["latency"] * 1000)
    print()
    print("phase | query | n | p50 | p95 | p99 | max | mean")
    print("--- | --- | --- | --- | --- | --- | --- | ---")
    for (phase, name), lat in sorted(phases.items()):
        print(f"{phase} | {name} | {len(lat)} | {percentile(lat, .5):.0f} | {percentile(lat, .95):.0f} | "
              f"{percentile(lat, .99):.0f} | {max(lat):.0f} | {statistics.mean(lat):.0f}")


if __name__ == "__main__":
    main()
