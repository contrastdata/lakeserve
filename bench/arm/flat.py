#!/usr/bin/env python3
"""Which functions a query spends its CPU time in, on several binaries with symbols, in turn.

Usage: flat.py QUERY RUNS DATA_DIR NAME=BINARY...
"""
import bisect, collections, os, pathlib, re, signal, statistics, subprocess, sys, tempfile, time
here = pathlib.Path(__file__).resolve().parent
sys.path[:0] = [str(here), str(here.parent)]
import paired, workloads
q, runs, data = int(sys.argv[1]), int(sys.argv[2]), pathlib.Path(sys.argv[3]).resolve()
arms = {n: os.path.abspath(b) for n, b in (a.split("=", 1) for a in sys.argv[4:])}
sql = open(here / "hits_columns.txt").read().format(data=data) + "\n" + [x.strip().rstrip(";") for x in workloads.clickbench() if x.strip()][q]
got = {n: collections.Counter() for n in arms}; times = {n: [] for n in arms}
for turn in range(3):
    for name, binary in arms.items():
        with tempfile.TemporaryDirectory() as home:
            s = paired.Server(name, binary, home, 27300)
            exe = os.readlink(f"/proc/{s.process.pid}/exe")
            base = min(int(l.split("-")[0], 16) for l in open(f"/proc/{s.process.pid}/maps") if l.rstrip().endswith(exe))
            for _ in range(6): s.ask(sql)
            perf = subprocess.Popen(["perf", "record", "-q", "-e", "cpu-clock:u", "-F", "2999", "-o", f"{home}/p", "-p", str(s.process.pid)])
            time.sleep(1)
            for _ in range(runs): times[name].append(s.ask(sql)[0])
            perf.send_signal(signal.SIGINT); perf.wait(); t = time.time()
            raw = subprocess.run(["perf", "script", "-i", f"{home}/p", "-F", "ip"], capture_output=True, text=True).stdout
            got[name].update(int(a, 16) - base for a in raw.split())
            print(name, f"{time.time() - t:.0f} s of perf script", sum(got[name].values()), flush=True)
            s.process.terminate(); s.process.wait(60)
names = list(arms); per = 2.999 * 3 * runs
by = {n: collections.Counter() for n in arms}; at = {n: collections.defaultdict(collections.Counter) for n in arms}
for n, b in arms.items():
    table = sorted((int(f[0], 16), int(f[1], 16), f[3].strip()) for f in (l.split(" ", 3) for l in subprocess.check_output(["nm", "-SC", "--defined-only", b], text=True).splitlines()) if len(f) == 4 and f[2] in "tTwW")
    starts = [a for a, _, _ in table]
    for a, c in got[n].items():
        i = bisect.bisect_right(starts, a) - 1
        f = table[i][2] if i >= 0 and a < table[i][0] + table[i][1] else "elsewhere"
        by[n][f] += c; at[n][f][a] += c
print(f"q{q}: " + ", ".join(f"{n} {1e3*statistics.median(times[n]):.1f} ms, CPU {sum(got[n].values())/per:.0f}" for n in names))
for f in sorted(set().union(*by.values()), key=lambda f: -max(by[n][f] for n in names))[:30]:
    print("  ".join(f"{by[n][f]/per:7.1f}" for n in names), f[:260])
for n, b in arms.items():
    for f, c in by[n].most_common(3):
        if f == "elsewhere": continue
        low, high = min(at[n][f]), max(at[n][f])
        print(f"--- {n}: {f[:120]}: {c/per:.1f} ms")
        text = subprocess.check_output(["objdump", "-d", "--no-show-raw-insn", f"--start-address={low}", f"--stop-address={high + 16}", b], text=True).splitlines()
        shown = 0
        lines = [(int(m[1], 16), m[2]) for l in text if (m := re.match(r"\s+([0-9a-f]+):\s+(.*)", l))]
        hot = {i for i, (a, _) in enumerate(lines) if at[n][f][a] >= c * .015}
        for i, (a, l) in enumerate(lines):
            if any(j in hot for j in range(i - 4, i + 5)) and shown < 70:
                print(f"{at[n][f][a]/per:6.2f} {a:x} {re.sub(r'<.*', '', l)[:80]}"); shown += 1
