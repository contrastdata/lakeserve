"""cold.py NAME ARM0,ARM1,..: the first pass on fresh servers, whose caches are empty, against that of ARM0"""
import collections, json, statistics as st, sys
name, arms = sys.argv[1], sys.argv[2].split(',')
X = [r for r in map(json.loads, open(f'.context/results/tp/{name}.jsonl')) if r['query'] != '__end__']
first = min(r['pass'] for r in X); by = {(r['arm'], r['round'], r['query']): r for r in X if r['pass'] == first and not r['error']}
rounds = sorted({r['round'] for r in X}); qs = [q for q in dict.fromkeys(r['query'] for r in X) if all((a, r, q) in by for a in arms for r in rounds)]
print(f'\nfirst pass on fresh servers, {len(qs)} queries: ratio of sums to {arms[0]} by round, and seconds')
for a in arms:
    s = {k: [sum(by[a, r, q][k] for q in qs) for r in rounds] for k in ('wall', 'cpu')}; b = {k: [sum(by[arms[0], r, q][k] for q in qs) for r in rounds] for k in s}
    print(a, {k: [round(x / y, 3) for x, y in zip(s[k], b[k])] for k in s}, {k: [round(x, 1) for x in s[k]] for k in s})
