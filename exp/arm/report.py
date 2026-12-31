"""report.py NAME ARM0,ARM1,..: per arm totals, events by query, queries off by more than 5% in every round and not so in the control (exp2)"""
import bisect, calendar, collections, glob, json, statistics as st, sys, time
name, arms = sys.argv[1], sys.argv[2].split(','); base = arms[0]
CONTROL = next((a for a in ('exp2', 'candb', 'base2') if a in arms), 'none')
R = [json.loads(l) for l in open(f'.context/results/tp/{name}.jsonl')]
rounds = sorted({r['round'] for r in R})
X = [r for r in R if r['query'] != '__end__']; E = [r for r in R if r['query'] == '__end__']
by = collections.defaultdict(list)
for x in X:
    if x['pass'] > 0 and not x['error']: by[x['arm'], x['query'], x['round']].append(x)
m = lambda a, q, r, k: st.median(x[k] for x in by[a, q, r])
qs = [q for q in dict.fromkeys(x['query'] for x in X) if all(by.get((a, q, r)) for a in arms for r in rounds)]
print(f'{name}: {len(qs)} of {len({x["query"] for x in X})} queries in every arm and round, {len(rounds)} rounds, {len(X)} executions')
print('| arm | wall sum | wall geomean | cpu sum | cpu geomean | wall s | cpu s |\n|' + '---|' * 7)
f = lambda v: f'{st.median(v):.3f} [{min(v):.3f}..{max(v):.3f}]'
for a in arms:
    c = []
    for k in ('wall', 'cpu'):
        c += [f([sum(m(a, q, r, k) for q in qs) / sum(m(base, q, r, k) for q in qs) for r in rounds]), f([st.geometric_mean(m(a, q, r, k) / m(base, q, r, k) for q in qs) for r in rounds])]
    print(f'| {a} | ' + ' | '.join(c) + ' | ' + ' | '.join(f"{st.median(sum(m(a, q, r, k) for q in qs) for r in rounds):.1f}" for k in ('wall', 'cpu')) + ' |')
ev = collections.defaultdict(collections.Counter); EV = dict(cancelled='cancelled the query that holds the most', rerun='running a query again', refused='governor refused', hard='memory above the hard limit: queries may not grow', panic='panicked')
for a in arms:
    for r in rounds:
        xs = sorted((x for x in X if x['arm'] == a and x['round'] == r), key=lambda x: x['at']); at = [x['at'] for x in xs]
        for g in glob.glob(f'.context/results/tp/logs/{name}-{a}-r{r}-*.log'):
            for l in open(g, errors='replace'):
                for k, t in EV.items():
                    if t in l:
                        try: w = calendar.timegm(time.strptime(l[1:20], '%Y-%m-%dT%H:%M:%S')) + .5
                        except ValueError: w = None
                        i = bisect.bisect_right(at, w) - 1 if w else -1
                        ev[a, k][xs[i]['query'] if i >= 0 else '?'] += 1
print('\n| arm | cancelled by the governor | reruns | refusals | above hard limit | GB written | spilled executions | errors | peak MiB by process | minor faults by process, M (median) | disturbed |\n|' + '---|' * 11)
s = lambda c: f'{sum(c.values())} ' + (', '.join(f'{q} {n}' for q, n in c.most_common(8)) if c else '')
for a in arms:
    x = [r for r in X if r['arm'] == a]; e = [r for r in E if r['arm'] == a]
    print(f'| {a} | ' + ' | '.join(s(ev[a, k]) for k in ('cancelled', 'rerun', 'refused', 'hard')) + f" | {sum(sum(r['wrote']) for r in x) / 1e9:.2f} | {s(collections.Counter(r['query'] for r in x if r['spilled']))} | {s(collections.Counter(r['query'] for r in x if r['error']))} | {[max(v) for v in zip(*(r['peak_mib'] for r in e))]} | {[round(st.median(v) / 1e6, 2) for v in zip(*(r['minflt'] for r in e))]} | {sum(r['foreign'] > max(.5, 2 * r['wall']) for r in x)} |")
    if ev[a, 'panic']: print('PANICS', a, ev[a, 'panic'])
print('\nqueries off by more than 5% in every round, in one direction, and not in the control:')
ctl = [a for a in arms[1:] if a.startswith(CONTROL)]
def off(a, q, k):
    v = [m(a, q, r, k) / m(base, q, r, k) for r in rounds]
    return v if min(v) > 1.05 or max(v) < .95 else None
for a in arms[1:]:
    for q in qs:
        for k in ('wall', 'cpu'):
            v = off(a, q, k)
            if v and (a in ctl or not any(off(c, q, k) for c in ctl)):
                print(f"{a} {q} {k} {f(v)} {st.median(m(base, q, r, k) for r in rounds) * 1e3:.0f} -> {st.median(m(a, q, r, k) for r in rounds) * 1e3:.0f} ms")
print('\nmedian over rounds off by more than 5%:')
for a in arms[1:]:
    o = []
    for q in qs:
        v = {k: st.median(m(a, q, r, k) / m(base, q, r, k) for r in rounds) for k in ('wall', 'cpu')}
        if any(abs(x - 1) > .05 for x in v.values()): o.append(f"{q} {v['wall']:.2f}/{v['cpu']:.2f}")
    print(a, '(wall/cpu):', ', '.join(o) or 'none')
ans = collections.defaultdict(lambda: collections.defaultdict(set))
for x in X:
    if x['answer']: ans[x['query']][x['answer']].add(x['arm'])
print('\nanswers compared:', sum(1 for x in X if x['answer']), 'of', len(X), 'nonempty', sum(1 for x in X if x['rows']), '; queries with more than one answer:', {q: [sorted(v) for v in d.values()] for q, d in ans.items() if len(d) > 1} or 'none')
