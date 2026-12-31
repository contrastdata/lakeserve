#!/usr/bin/env python3
"""Which functions a query spends its CPU time in, on several binaries with symbols, in turn.

Usage: flat.py QUERY RUNS DATA_DIR NAME=BINARY...
"""
import collections, os, pathlib, re, signal, statistics, subprocess, sys, tempfile, time
here = pathlib.Path(__file__).resolve().parent
sys.path[:0] = [str(here), str(here.parent)]
import paired, workloads
q, runs, data = int(sys.argv[1]), int(sys.argv[2]), pathlib.Path(sys.argv[3]).resolve()
arms = dict(a.split("=", 1) for a in sys.argv[4:])
sql = open(here / "hits_columns.txt").read().format(data=data) + "\n" + [x.strip().rstrip(";") for x in workloads.clickbench() if x.strip()][q]
got = {n: collections.Counter() for n in arms}; times = {n: [] for n in arms}
for turn in range(3):
    for name, binary in arms.items():
        with tempfile.TemporaryDirectory() as home:
            s = paired.Server(name, binary, home, 27300)
            for _ in range(6): s.ask(sql)
            perf = subprocess.Popen(["perf", "record", "-q", "-e", "cpu-clock:u", "-F", "2999", "-o", f"{home}/p", "-p", str(s.process.pid)])
            time.sleep(1)
            for _ in range(runs): times[name].append(s.ask(sql)[0])
            perf.send_signal(signal.SIGINT); perf.wait()
            t = time.time()
            out = subprocess.run(["timeout", "120", "perf", "report", "-i", f"{home}/p", "--stdio", "--no-inline", "-F", "sample,sym", "-g", "none"], capture_output=True, text=True).stdout
            for l in out.splitlines():
                if f := re.match(r"\s*(\d+)\s+\[.\] (.*\S)", l): got[name][re.sub(r"::h[0-9a-f]{16}$", "", f[2])] += int(f[1])
            if turn == 2:
                top = max(got[name], key=got[name].get)
                hot = collections.Counter()
                for l in subprocess.run(["timeout", "60", "perf", "script", "-i", f"{home}/p", "-F", "ip", "--no-inline"], capture_output=True, text=True).stdout.split(): hot[l] += 1
                print(name, "hottest addresses:", " ".join(f"{a}:{n}" for a, n in hot.most_common(24)))
            print(name, f"{time.time() - t:.0f} s of perf report", sum(got[name].values()), flush=True)
            s.process.terminate(); s.process.wait(60)
names = list(arms); ms = lambda n, f: got[n][f] / 2.999 / (3 * runs)
print(f"q{q}: " + ", ".join(f"{n} {1e3*statistics.median(times[n]):.1f} ms, CPU {sum(got[n].values())/2.999/(3*runs):.0f}" for n in names))
every = set().union(*got.values())
for f in sorted(every, key=lambda f: -max(ms(n, f) for n in names))[:32]:
    print("  ".join(f"{ms(n, f):7.1f}" for n in names), f[:230])
