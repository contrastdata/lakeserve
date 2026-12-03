#!/usr/bin/env python3
"""Alternating A/B runs of the delete-manifest benchmark: base and candidate test binaries.

Usage: bench/deletes/ab.py BASE_BIN CAND_BIN OUT_DIR [latencies] [runs] [repeat]

BASE_BIN and CAND_BIN are lakeserve-iceberg test binaries built with
`cargo test --profile fast-release -p lakeserve-iceberg --lib --no-run`, each with
`crates/lakeserve-iceberg/src/datasource/scan/delete_manifest_bench.rs`. Latencies default to
10,5,20,0 ms per GET, runs per side to 5 and iterations per run to 3.
"""
import json
import os
import statistics
import subprocess
import sys
from collections import defaultdict

base, cand, out = sys.argv[1], sys.argv[2], sys.argv[3]
latencies = [int(x) for x in (sys.argv[4] if len(sys.argv) > 4 else "10,5,20,0").split(",")]
runs = int(sys.argv[5]) if len(sys.argv) > 5 else 5
repeat = sys.argv[6] if len(sys.argv) > 6 else "3"
os.makedirs(out, exist_ok=True)
for latency in latencies:
    for run in range(runs):
        order = [("base", base), ("cand", cand)] if run % 2 == 0 else [("cand", cand), ("base", base)]
        for side, binary in order:
            env = dict(os.environ, DELETE_BENCH_LATENCY_MS=str(latency), DELETE_BENCH_REPEAT=repeat)
            result = subprocess.run(
                [binary, "delete_manifest_bench", "--ignored", "--nocapture", "--test-threads=1"],
                env=env, capture_output=True, text=True, check=True)
            with open(f"{out}/{side}-{latency}ms-run{run}.jsonl", "w") as f:
                f.write(result.stdout)
            print(f"latency {latency} run {run} {side} done", file=sys.stderr, flush=True)

# The samples of every run in OUT_DIR; with 0 runs, only those of earlier runs are summarized.
samples = defaultdict(list)  # (latency, case, group, side) -> [(ms, gets, bytes, digest)]
for name in sorted(os.listdir(out)):
    if not name.endswith(".jsonl"):
        continue
    side, latency = name.split("-")[0], int(name.split("-")[1].removesuffix("ms"))
    for line in open(f"{out}/{name}"):
        # The test harness prints the test's name on the line of its first output.
        if "{" not in line:
            continue
        r = json.loads(line[line.index("{"):])
        samples[(latency, r["case"], str(r.get("group", r["scan"])), side)].append(
            (r["ms"], r["gets"], r["bytes"], r["digest"]))


def p95(xs):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(0.95 * (len(xs) - 1))))]


rows = []
for (latency, case, scan, side) in sorted(samples):
    if side != "base":
        continue
    b = samples[(latency, case, scan, "base")]
    c = samples[(latency, case, scan, "cand")]
    # Each scan of a group reads its own rows, so compare the digests as sets.
    same = sorted({d for *_, d in b}) == sorted({d for *_, d in c})
    rows.append({
        "latency_ms": latency, "case": case, "scan": scan, "n": [len(b), len(c)],
        "base_p50": statistics.median(x[0] for x in b), "cand_p50": statistics.median(x[0] for x in c),
        "base_p95": p95([x[0] for x in b]), "cand_p95": p95([x[0] for x in c]),
        "base_gets": statistics.median(x[1] for x in b), "cand_gets": statistics.median(x[1] for x in c),
        "base_bytes": statistics.median(x[2] for x in b), "cand_bytes": statistics.median(x[2] for x in c),
        "identical": same,
    })
with open(f"{out}/summary.json", "w") as f:
    json.dump(rows, f, indent=1)
print("| GET latency | case | scan | samples | base p50 / p95 ms | cand p50 / p95 ms | GETs base → cand | KiB base → cand | results identical |")
print("|---|---|---|---|---|---|---|---|---|")
for r in rows:
    print(f"| {r['latency_ms']} ms | {r['case']} | {r['scan']} | {r['n'][0]} / {r['n'][1]} | {r['base_p50']:.1f} / {r['base_p95']:.1f} | "
          f"{r['cand_p50']:.1f} / {r['cand_p95']:.1f} | {r['base_gets']:.0f} → {r['cand_gets']:.0f} | "
          f"{r['base_bytes']/1024:.0f} → {r['cand_bytes']/1024:.0f} | {'yes' if r['identical'] else 'NO'} |")
