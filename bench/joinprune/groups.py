"""Ratios of a run.py CSV grouped by what the pass did in each query: not selected, selected but
pruned nothing, pruned something. Usage: python groups.py OUT.csv CONFIG [BASE]"""
import collections, csv, json, math, re, statistics, sys

path, config = sys.argv[1], sys.argv[2]
base = sys.argv[3] if len(sys.argv) > 3 else "off"
times = collections.defaultdict(list)
digests = collections.defaultdict(set)
logs = {}
errors = []
for r in csv.DictReader(open(path)):
    key = (r["query"], r["config"])
    if r["error"]:
        errors.append(key)
        continue
    digests[key].add(r["digest"])
    if r["run"] == "warmup":
        continue
    times[key].append(float(r["seconds"]))
    log = [l for l in json.loads(r["counters"] or "{}").get("log", []) if " ms; scans: " in l]
    if log:
        logs[key] = log[-1]
queries = sorted({q for q, _ in times})
groups = collections.defaultdict(list)
build_ms = collections.defaultdict(list)
for q in queries:
    a, b = times.get((q, config)), times.get((q, base))
    if not a or not b:
        continue
    log = logs.get((q, config))
    if not log:
        group = "not selected"
    else:
        scans = re.findall(r"units (\d+)->(\d+)", log)
        pruned = any(int(x) > int(y) for x, y in scans)
        group = "pruned" if pruned else "selected, nothing pruned"
        build_ms[group].append(int(re.search(r"pass (\d+) ms", log)[1]))
    groups[group].append((q, statistics.median(a) / statistics.median(b),
                          statistics.median(b)))
mismatch = [q for q in queries if digests[(q, config)] != digests[(q, base)]
            or len(digests[(q, config)]) != 1]
print(f"{config} vs {base}: answers differ in {len(mismatch)} queries {mismatch}; errors {errors}")
print("| group | queries | geomean ratio | median ratio | >10% slower | >10% faster | pass ms median | base time sum s |")
print("|---|---|---|---|---|---|---|---|")
for g in ["not selected", "selected, nothing pruned", "pruned"]:
    v = groups.get(g, [])
    if not v:
        continue
    rs = [x[1] for x in v]
    geo = math.exp(sum(map(math.log, rs)) / len(rs))
    pm = statistics.median(build_ms[g]) if build_ms[g] else 0
    print(f"| {g} | {len(v)} | {geo:.3f} | {statistics.median(rs):.3f} | {sum(r > 1.1 for r in rs)} | "
          f"{sum(r < 1 / 1.1 for r in rs)} | {pm} | {sum(x[2] for x in v):.1f} |")
if len(sys.argv) > 4:
    for g, v in groups.items():
        for q, r, t in sorted(v, key=lambda x: -x[1])[:int(sys.argv[4])]:
            print(g, q, f"{r:.2f}", f"{t:.3f}", (logs.get((q, config)) or "")[:200])
