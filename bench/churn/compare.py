"""Compares the servers of an ab.sh campaign: for each query, the median over rounds of each
server's per-run p50 and p95 latency, the spread of the per-run p50s, and queries per second;
then whether every server gave each stable query one answer.

Usage: python compare.py OUT   (OUT holds ab.sh's LABEL-ROUND run directories)
"""

import json
import os
import re
import statistics
import sys
from collections import defaultdict

from report import percentile


def main():
    out = sys.argv[1]
    runs = defaultdict(list)
    for name in sorted(os.listdir(out)):
        match = re.fullmatch(r"(.+)-(\d+)", name)
        path = os.path.join(out, name, "events.jsonl")
        if not match or name.startswith("warm-") or not os.path.exists(path):
            continue
        events = [json.loads(line) for line in open(path)]
        runs[match.group(1)].append(events)
    labels = sorted(runs)
    names = sorted({e["query"] for r in runs.values() for ev in r for e in ev if e["kind"] == "query"})
    print("query | " + " | ".join(f"{label} p50 (min-max) | {label} p95" for label in labels))
    print(" | ".join("---" for _ in range(1 + 2 * len(labels))))
    fingerprints = defaultdict(set)
    qps = defaultdict(list)
    errors = defaultdict(int)
    for label in labels:
        for events in runs[label]:
            queries = [e for e in events if e["kind"] == "query"]
            ok = [e for e in queries if not e["error"]]
            errors[label] += len(queries) - len(ok)
            span = max(e["t"] + e["latency"] for e in ok) - min(e["t"] for e in ok)
            qps[label].append(len(ok) / span)
            for e in ok:
                if e["fingerprint"]:
                    fingerprints[e["query"]].add(e["fingerprint"])
    for name in names:
        row = [name]
        for label in labels:
            p50s, p95s = [], []
            for events in runs[label]:
                lat = [e["latency"] * 1000 for e in events if e["kind"] == "query" and e["query"] == name and not e["error"]]
                if lat:
                    p50s.append(percentile(lat, 0.5))
                    p95s.append(percentile(lat, 0.95))
            if not p50s:
                row += ["", ""]
                continue
            row.append(f"{statistics.median(p50s):.1f} ({min(p50s):.1f}-{max(p50s):.1f})")
            row.append(f"{statistics.median(p95s):.1f}")
        print(" | ".join(row))
    print()
    for label in labels:
        q = qps[label]
        print(f"{label}: {len(q)} runs, qps median {statistics.median(q):.1f} ({min(q):.1f}-{max(q):.1f}), errors {errors[label]}")
    differing = {name: len(f) for name, f in fingerprints.items() if len(f) > 1}
    print("answers identical across runs and servers" if not differing else f"answers differ: {differing}")


if __name__ == "__main__":
    main()
