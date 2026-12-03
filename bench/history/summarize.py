"""Summarizes a run.py measurement: per query, the median of each arm's timed passes over all rounds,
on against off; the geometric mean and total; the queries whose timings do not overlap between the
arms (all of one arm's runs faster than all of the other's); the plans that changed; answers that
differ; errors. Usage: python summarize.py OUT
"""

import collections
import csv
import math
import pathlib
import statistics
import sys


def main():
    out = pathlib.Path(sys.argv[1])
    rows = list(csv.DictReader(open(out / "runs.csv")))
    arms = sys.argv[2:] or sorted({row["arm"] for row in rows} - {"off"})
    for arm in arms:
        summarize(out, [row for row in rows if row["arm"] in ("off", arm)], arm)


def summarize(out, rows, arm):
    """Writes summary.md (for the arm `on`) or summary-ARM.md comparing `arm` against `off`."""
    rows = [{**row, "arm": "on" if row["arm"] == arm else row["arm"]} for row in rows]
    timed = collections.defaultdict(list)
    first = {}
    digests = collections.defaultdict(set)
    errors = collections.Counter()
    order = []
    for row in rows:
        key = (row["arm"], row["query"])
        if row["query"] not in order:
            order.append(row["query"])
        if row["error"]:
            errors[key] += 1
            continue
        digests[row["query"]].add(row["digest"])
        if row["pass"] == "0":
            first.setdefault(key, []).append(float(row["seconds"]))
        else:
            timed[key].append(float(row["seconds"]))

    lines = ["| query | off median s | on median s | on/off | off range | on range | plan |",
             "|---|---:|---:|---:|---|---|---|"]
    ratios, total = [], {"off": 0.0, "on": 0.0}
    wins, losses, changed = [], [], []
    for query in order:
        off, on = timed.get(("off", query)), timed.get(("on", query))
        plan_off = out / "plans" / f"off-{query}.txt"
        plan_on = out / "plans" / f"{arm}-{query}.txt"
        differs = (plan_off.exists() and plan_on.exists()
                   and plan_off.read_text() != plan_on.read_text())
        if differs:
            changed.append(query)
        if not off or not on:
            lines.append(f"| {query} | | | | | | {'changed' if differs else ''} errors "
                         f"off {errors[('off', query)]} on {errors[('on', query)]} |")
            continue
        m_off, m_on = statistics.median(off), statistics.median(on)
        ratio = m_on / m_off
        ratios.append(ratio)
        total["off"] += m_off
        total["on"] += m_on
        if max(on) < min(off) and ratio < 0.95:
            wins.append((query, ratio))
        if min(on) > max(off) and ratio > 1.05:
            losses.append((query, ratio))
        lines.append(f"| {query} | {m_off:.3f} | {m_on:.3f} | {ratio:.3f} | "
                     f"{min(off):.3f}–{max(off):.3f} | {min(on):.3f}–{max(on):.3f} | "
                     f"{'changed' if differs else ''} |")

    geomean = math.exp(sum(map(math.log, ratios)) / len(ratios)) if ratios else float("nan")
    wrong = [query for query, seen in digests.items() if len(seen) > 1]
    learn = [(q, statistics.median(first[("on", q)]) / statistics.median(first[("off", q)]))
             for q in order if ("on", q) in first and ("off", q) in first]
    learn_geomean = (math.exp(sum(math.log(r) for _, r in learn) / len(learn))
                     if learn else float("nan"))
    head = [
        f"# History-based statistics: {arm} against off ({out.name})",
        "",
        f"- Queries timed in both arms: {len(ratios)}; geometric mean of on/off medians: "
        f"**{geomean:.3f}**; total of medians: off {total['off']:.1f} s, on {total['on']:.1f} s "
        f"({total['on'] / total['off']:.3f}).",
        f"- Faster with every run of one arm beyond every run of the other (>5%): "
        f"{', '.join(f'{q} {r:.2f}' for q, r in wins) or 'none'}.",
        f"- Slower likewise: {', '.join(f'{q} {r:.2f}' for q, r in losses) or 'none'}.",
        f"- Plans that changed once the history learned: {len(changed)} "
        f"({', '.join(changed) or 'none'}).",
        f"- Answers that differ between runs: {', '.join(wrong) or 'none'}.",
        f"- Errors (off/on): {sum(n for (a, _), n in errors.items() if a == 'off')}/"
        f"{sum(n for (a, _), n in errors.items() if a == 'on')}"
        + (f" ({', '.join(f'{a} {q} x{n}' for (a, q), n in sorted(errors.items()))})"
           if errors else "") + ".",
        f"- First pass (pass 0: a fresh server, whose history holds only what earlier queries of "
        f"the pass observed) on/off geometric mean: {learn_geomean:.3f}.",
        "",
    ]
    # The queries whose peak memory grew most, by the most any run of the arm reached.
    by_query = collections.defaultdict(lambda: collections.defaultdict(int))
    for row in rows:
        if row.get("peak") not in (None, "", "None"):
            key = (row["arm"], row["query"])
            by_query[key[1]][key[0]] = max(by_query[key[1]][key[0]], int(row["peak"]))
    grown = sorted(
        ((q, v["on"] / v["off"]) for q, v in by_query.items() if v.get("off") and v.get("on")),
        key=lambda item: -item[1],
    )
    if grown:
        head.append("- Peak memory per query, on/off, largest: " + ", ".join(
            f"{q} {r:.2f} ({by_query[q]['on'] / 2**30:.1f} GiB)" for q, r in grown[:5]) + ".")
    peaks = out / "peaks.csv"
    if peaks.exists():
        by_arm = collections.defaultdict(list)
        for line in peaks.read_text().splitlines():
            name, _, peak = line.split(",")
            if peak != "None" and name in ("off", arm):
                by_arm[name].append(int(peak))
        head.append("- Peak resident memory per server run: " + "; ".join(
            f"{arm} {max(v) / 2**30:.1f} GiB" for arm, v in by_arm.items()) + ".")
        head.append("")
    qerror = out / "qerror.csv"
    if qerror.exists():
        by_arm = collections.defaultdict(list)
        for row in csv.DictReader(open(qerror)):
            if row["operator"] != "HashJoinExec" or row["arm"] not in ("off", arm):
                continue
            estimate, actual = float(row["estimate"]), float(row["actual"])
            by_arm[row["arm"]].append(max(estimate, actual, 1) / max(min(estimate, actual), 1))
        for name, errors_ in sorted(by_arm.items()):
            errors_.sort()
            p = lambda q: errors_[min(len(errors_) - 1, int(q * len(errors_)))]  # noqa: E731
            head.append(f"- Hash join q-error once learned, {name}: median {p(0.5):.2f}, p90 "
                        f"{p(0.9):.1f}, max {errors_[-1]:.0f}, over 10: "
                        f"{sum(e > 10 for e in errors_)} of {len(errors_)}.")
        head.append("")
    name = "summary.md" if arm == "on" else f"summary-{arm}.md"
    (out / name).write_text("\n".join(head + lines) + "\n")
    print("\n".join(head))


if __name__ == "__main__":
    main()
