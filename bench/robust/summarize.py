"""Summaries of the harness's CSVs, as Markdown tables.

  python summarize.py runs OUT.csv... [--base NAME]
      Per query and configuration: median and minimum of the timed runs, the spread
      (max/min - 1) of the runs, peak memory; the geometric mean of the medians; with --base, each
      configuration's ratio to it, and whether every answer matched the base's.
  python summarize.py sweep OUT.csv... [--config NAME]
      Per query: permutations, fastest and slowest median time, robustness factor (slowest over
      fastest), timeouts, wrong answers and errors; then the median and the geometric mean of the
      factors and the total time of all permutations. With --timeout, a failed permutation
      counts as the timeout.
"""

import argparse
import collections
import csv
import math
import statistics


def read(paths):
    rows = []
    for path in paths:
        with open(path) as f:
            rows.extend(csv.DictReader(f))
    return rows


def geomean(values):
    values = [v for v in values if v > 0]
    return math.exp(sum(map(math.log, values)) / len(values)) if values else float("nan")


def order_key(query):
    digits = "".join(c for c in query if c.isdigit())
    return (int(digits) if digits else 0, query)


def runs(rows, base):
    data = collections.defaultdict(list)
    digests = collections.defaultdict(set)
    peaks = collections.defaultdict(list)
    errors = collections.Counter()
    configs = []
    for r in rows:
        if r["config"] not in configs:
            configs.append(r["config"])
        if r["run"] == "warmup":
            continue
        key = (r["query"], r["config"])
        if r["error"]:
            errors[key] += 1
            continue
        data[key].append(float(r["seconds"]))
        digests[key].add(r["digest"])
        if r["peak_bytes"]:
            peaks[key].append(int(r["peak_bytes"]))
    queries = sorted({q for q, _ in data} | {q for q, _ in errors}, key=order_key)
    header = ["query"]
    for c in configs:
        header += [f"{c} median", f"{c} min", f"{c} spread"]
        if base and c != base:
            header += [f"{c}/{base}"]
    header += [f"{c} peak GiB" for c in configs]
    print("| " + " | ".join(header) + " |")
    print("|" + "---|" * len(header))
    medians = collections.defaultdict(dict)
    mismatches = []
    for q in queries:
        cells = [q]
        for c in configs:
            values = data.get((q, c), [])
            if values:
                m = statistics.median(values)
                medians[c][q] = m
                cells += [f"{m:.3f}", f"{min(values):.3f}", f"{max(values) / min(values) - 1:.0%}"]
            else:
                cells += [f"error x{errors[(q, c)]}", "", ""]
            if base and c != base:
                b = medians[base].get(q)
                cells.append(f"{medians[c][q] / b:.2f}" if b and q in medians[c] else "")
                if digests.get((q, c)) and digests.get((q, base)) and digests[(q, c)] != digests[(q, base)]:
                    mismatches.append((q, c))
        for c in configs:
            p = peaks.get((q, c))
            cells.append(f"{max(p) / 2**30:.2f}" if p else "")
        print("| " + " | ".join(cells) + " |")
    print()
    common = set.intersection(*(set(medians[c]) for c in configs)) if configs else set()
    for c in configs:
        g = geomean([medians[c][q] for q in common])
        total = sum(medians[c][q] for q in common)
        line = f"- {c}: geometric mean {g:.4f} s, sum of medians {total:.2f} s over {len(common)} queries"
        if base and c != base:
            gb = geomean([medians[base][q] for q in common])
            line += f", ratio of geometric means {g / gb:.3f}"
        line += f", failed runs {sum(v for (q, cc), v in errors.items() if cc == c)}"
        print(line)
    for q, c in mismatches:
        print(f"- ANSWER MISMATCH: {q} under {c}")
    spreads = [max(v) / min(v) - 1 for v in data.values() if len(v) > 1]
    if spreads:
        print(f"- run-to-run spread (max/min - 1) over all query-configurations: median "
              f"{statistics.median(spreads):.1%}, 90th percentile "
              f"{sorted(spreads)[int(0.9 * (len(spreads) - 1))]:.1%}")


def sweep(rows, config, timeout=None, no_cross=False):
    by_perm = collections.defaultdict(list)
    timeouts, wrong, errors = collections.Counter(), collections.Counter(), collections.Counter()
    perms = collections.defaultdict(set)
    for r in rows:
        if config and r["config"] != config:
            continue
        if no_cross and r.get("cross_join") == "1":
            continue
        q = r["query"]
        perms[q].add(r["perm"])
        if r["error"].startswith("timed out"):
            timeouts[q] += 1
            by_perm[(q, r["perm"])].append(float(r["seconds"]))
        elif r["error"] == "WRONG ANSWER":
            wrong[q] += 1
            by_perm[(q, r["perm"])].append(float(r["seconds"]))
        elif r["error"]:
            errors[q] += 1
            # A permutation that fails (out of memory or of spill space) counts as the timeout,
            # as one that does not finish in time does.
            if timeout:
                by_perm[(q, r["perm"])].append(timeout)
        else:
            by_perm[(q, r["perm"])].append(float(r["seconds"]))
    queries = sorted(perms, key=order_key)
    print("| query | perms | fastest | slowest | robustness | timeouts | wrong | errors |")
    print("|---|---|---|---|---|---|---|---|")
    factors, total = [], 0.0
    for q in queries:
        times = [statistics.median(by_perm[(q, p)]) for p in perms[q] if by_perm.get((q, p))]
        if not times:
            print(f"| {q} | {len(perms[q])} | | | | {timeouts[q]} | {wrong[q]} | {errors[q]} |")
            continue
        f = max(times) / min(times)
        factors.append(f)
        total += sum(times)
        print(f"| {q} | {len(perms[q])} | {min(times):.3f} | {max(times):.3f} | {f:.2f} | "
              f"{timeouts[q]} | {wrong[q]} | {errors[q]} |")
    print()
    if factors:
        s = sorted(factors)
        print(f"- {len(factors)} queries: robustness factor median {statistics.median(s):.2f}, "
              f"geometric mean {geomean(s):.2f}, 90th percentile {s[int(0.9 * (len(s) - 1))]:.2f}, "
              f"max {s[-1]:.2f}; queries above 2: {sum(f > 2 for f in s)}, above 10: "
              f"{sum(f > 10 for f in s)}")
        print(f"- total time over all permutations (medians, timeouts at the timeout): {total:.1f} s; "
              f"timeouts {sum(timeouts.values())}, wrong answers {sum(wrong.values())}, "
              f"errors {sum(errors.values())}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("kind", choices=["runs", "sweep"])
    p.add_argument("files", nargs="+")
    p.add_argument("--base", default=None)
    p.add_argument("--config", default=None)
    p.add_argument("--no-cross", action="store_true",
                   help="sweep: leave out the permutations whose plans hold a cross product")
    p.add_argument("--timeout", type=float, default=None,
                   help="sweep: count a failed permutation as this many seconds")
    args = p.parse_args()
    rows = read(args.files)
    if args.kind == "runs":
        runs(rows, args.base)
    else:
        sweep(rows, args.config, args.timeout, args.no_cross)


if __name__ == "__main__":
    main()
