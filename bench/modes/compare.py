"""Compare two labels from run.py output: per mode and suite, per-query median wall and CPU.

compare.py DIR [--base base --cand cand --threshold 0.10]
A query regresses when its median wall ratio exceeds 1 + threshold, its CPU ratio exceeds
1 + threshold, and the candidate is slower in every round. Answers must match.
"""
import argparse, collections, json, os, pathlib, statistics as st


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('dir')
    ap.add_argument('--base', default='base')
    ap.add_argument('--cand', default='cand')
    ap.add_argument('--threshold', type=float, default=0.10)
    ap.add_argument('--show', type=int, default=8)
    ap.add_argument('--p90', action='store_true', help='print p50 and p90 per query')
    a = ap.parse_args()
    rows = [json.loads(l) for l in open(pathlib.Path(a.dir) / 'runs.jsonl')]
    g = collections.defaultdict(lambda: collections.defaultdict(list))
    for r in rows:
        g[(r['mode'], r['suite'], r['query'])][r['label']].append(r)
    groups = collections.defaultdict(list)
    for (mode, suite, q), by in g.items():
        groups[(mode, suite)].append((q, by))
    status = 0
    # A query that ran beside other load measures the load, not the binary: other processes took
    # more than a quarter of a core on average while it ran.
    noisy = sorted({(r['label'], r['mode'], r['suite'], r['round'], r['query']) for r in rows
                    if r.get('foreign_cpu', 0) > max(0.25 * r.get('elapsed', 0), 0.5)})
    if noisy:
        print(f'NOISY: {len(noisy)} query runs had other load on the host; rerun them')
        for n in noisy[:10]:
            print('  ', n)
        status = 2
    for (mode, suite), items in sorted(groups.items()):
        ratios, cpu_ratios, regress, improve, errors, mismatched, tb, tc = [], [], [], [], [], [], 0, 0
        for q, by in items:
            B, C = by.get(a.base, []), by.get(a.cand, [])
            if not B or not C:
                continue
            eb = [r['error'] for r in B if r['error']]
            ec = [r['error'] for r in C if r['error']]
            if eb or ec:
                errors.append((q, len(eb), len(ec), (ec or eb)[0][:100]))
                continue
            # A query named with a trailing `~` returns any rows of a set, such as LIMIT without
            # ORDER BY: its answers are not compared.
            if not q.endswith('~') and {r['answer'] for r in B} != {r['answer'] for r in C}:
                mismatched.append(q)
            wb = st.median(x for r in B for x in r['runs'])
            wc = st.median(x for r in C for x in r['runs'])
            if a.p90:
                xb = sorted(x for r in B for x in r['runs'])
                xc = sorted(x for r in C for x in r['runs'])
                p90 = lambda xs: xs[min(len(xs) - 1, int(0.9 * len(xs)))]
                print(f'   {mode:7} {q:18} p50 {wb*1000:7.1f} -> {wc*1000:7.1f} ms   '
                      f'p90 {p90(xb)*1000:7.1f} -> {p90(xc)*1000:7.1f} ms')
            cb = st.median(sum(r['cpu']) for r in B)
            cc = st.median(sum(r['cpu']) for r in C)
            ratio, cratio = wc / wb, (cc / cb if cb > 0.05 else 1.0)
            ratios.append(ratio)
            cpu_ratios.append(cratio)
            tb, tc = tb + wb, tc + wc
            per_round = collections.defaultdict(dict)
            for r in B + C:
                per_round[r['round']][r['label']] = st.median(r['runs'])
            slower_every_round = all(v.get(a.cand, 0) > v.get(a.base, 1e9) for v in per_round.values())
            faster_every_round = all(v.get(a.cand, 1e9) < v.get(a.base, 0) for v in per_round.values())
            if ratio > 1 + a.threshold and cratio > 1 + a.threshold and slower_every_round and wb > 0.05:
                regress.append((q, wb, wc, cb, cc))
            if ratio < 1 - a.threshold and faster_every_round:
                improve.append((q, wb, wc, cb, cc))
        if not ratios:
            continue
        print(f'== {mode} {suite}: n={len(ratios)} geomean wall {st.geometric_mean(ratios):.3f} '
              f'cpu {st.geometric_mean(cpu_ratios):.3f} total {tb:.2f}s -> {tc:.2f}s')
        for q, wb, wc, cb, cc in sorted(regress, key=lambda x: -x[2] / x[1])[:a.show]:
            print(f'   REGRESSION {q}: {wb:.3f}s -> {wc:.3f}s, cpu {cb:.1f} -> {cc:.1f}')
        for q, wb, wc, cb, cc in sorted(improve, key=lambda x: x[2] / x[1])[:a.show]:
            print(f'   improved   {q}: {wb:.3f}s -> {wc:.3f}s, cpu {cb:.1f} -> {cc:.1f}')
        for e in errors:
            print(f'   ERROR {e[0]}: base {e[1]} cand {e[2]}: {e[3]}')
        if mismatched:
            print(f'   ANSWERS DIFFER: {", ".join(mismatched)}')
        status |= bool(regress or errors or mismatched)
    raise SystemExit(status)


if __name__ == '__main__':
    main()
