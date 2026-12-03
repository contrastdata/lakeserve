#!/usr/bin/env python3
"""Alternating paired A/B runs of the wide_footers harness; prints median/p95 tables.

Usage: ab.py OUT_DIR PAIRS -- ENV=VALUE...   (BASE and CAND binaries from env)
"""
import os, subprocess, sys, statistics, collections, json

out, pairs = sys.argv[1], int(sys.argv[2])
extra = dict(kv.split("=", 1) for kv in sys.argv[4:]) if len(sys.argv) > 3 else {}
os.makedirs(out, exist_ok=True)
bins = {"base": os.environ["BASE"], "cand": os.environ["CAND"]}
env = dict(os.environ, **extra)
for pair in range(pairs):
    order = ["base", "cand"] if pair % 2 == 0 else ["cand", "base"]
    for side in order:
        path = f"{out}/{side}-{pair}.tsv"
        if os.path.exists(path):
            continue
        r = subprocess.run([bins[side], "--ignored", "--nocapture"], env=env,
                           capture_output=True, text=True, timeout=3600)
        lines = [l for l in r.stdout.splitlines() if l.startswith("wide\t")]
        if r.returncode != 0 or not lines:
            print(r.stdout[-2000:], r.stderr[-2000:]); sys.exit(1)
        open(path, "w").write("\n".join(lines) + "\n")
        print(f"pair {pair} {side} done", flush=True)

rows = collections.defaultdict(lambda: collections.defaultdict(list))
checks = collections.defaultdict(set)
for f in sorted(os.listdir(out)):
    if not f.endswith(".tsv"): continue
    side = f.split("-")[0]
    for line in open(f"{out}/{f}"):
        p = line.rstrip("\n").split("\t")
        _, width, case, state, wall, cpu, allocs, abytes, gets, gbytes, cache, nrows, ck = p
        key = (int(width), case, state)
        rows[key][side].append(dict(wall=float(wall), cpu=float(cpu), allocs=int(allocs),
                                    abytes=int(abytes), gets=int(gets), gbytes=int(gbytes),
                                    cache=int(cache)))
        checks[key].add((nrows, ck))

def med(v): return statistics.median(v)
def p95(v):
    v = sorted(v); return v[min(len(v) - 1, int(round(0.95 * (len(v) - 1))))]

print("| width | case | state | n | wall ms base → cand (median) | p95 base → cand | CPU ms base → cand | allocs base → cand | GET MB base → cand | footer cache MB | identical |")
print("|---:|---|---|---:|---|---|---|---|---|---|---|")
for key in sorted(rows):
    b, c = rows[key]["base"], rows[key]["cand"]
    if not b or not c: continue
    f = lambda side, k: [x[k] for x in side]
    ident = "yes" if len(checks[key]) == 1 else "NO"
    print(f"| {key[0]} | {key[1]} | {key[2]} | {len(b)}/{len(c)} "
          f"| {med(f(b,'wall')):.1f} → {med(f(c,'wall')):.1f} ({med(f(c,'wall'))/med(f(b,'wall')):.2f}x) "
          f"| {p95(f(b,'wall')):.1f} → {p95(f(c,'wall')):.1f} "
          f"| {med(f(b,'cpu')):.1f} → {med(f(c,'cpu')):.1f} "
          f"| {med(f(b,'allocs'))/1e3:.0f}k → {med(f(c,'allocs'))/1e3:.0f}k "
          f"| {med(f(b,'gbytes'))/1e6:.1f} → {med(f(c,'gbytes'))/1e6:.1f} "
          f"| {med(f(b,'cache'))/1e6:.1f} → {med(f(c,'cache'))/1e6:.1f} | {ident} |")
