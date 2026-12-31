#!/usr/bin/env python3
"""Where the page faults of a query's first run that read the disk are. faults.py BINARY DATA_DIR QUERIES..."""
import collections, os, pathlib, re, subprocess, sys, tempfile, time
here = pathlib.Path(__file__).resolve().parent
sys.path[:0] = [str(here), str(here.parent)]
import cold, workloads
binary, data = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]).resolve()
queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
for f in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
    queries = [q.replace(f.format("EventTime"), f.format("CAST(EventTime AS TIMESTAMP)")) for q in queries]
prefix = open(here / "hits_columns.txt").read().strip().format(data=data) + "\n"
sections = []
for line in subprocess.check_output(["readelf", "-SW", binary], text=True).splitlines():
    m = re.match(r" *\[ *\d+\] (\S+) +\S+ +([0-9a-f]+) ([0-9a-f]+) ([0-9a-f]+)", line)
    if m and int(m[2], 16): sections.append((int(m[2], 16), int(m[2], 16) + int(m[4], 16), m[1]))
def section(a): return next((f"{n}+{a - s:x}" for s, e, n in sections if s <= a < e), f"?{a:x}")
for q in sys.argv[3:]:
    with tempfile.TemporaryDirectory(dir=".") as home:
        home = os.path.abspath(home)
        env = dict(os.environ, HOME=home, LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED="false", LAKESERVE_PARQUET__BINARY_AS_STRING="true")
        subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null", shell=True, check=True)
        server = subprocess.Popen([binary, "coordinator", "--address", f"127.0.0.1:{cold.PORT + 1}", "--http-address", f"127.0.0.1:{cold.PORT}"], env=env, cwd=home, stdout=open(f"{home}/log", "w"), stderr=subprocess.STDOUT)
        while True:
            try: cold.ask("SELECT 1"); break
            except OSError: time.sleep(.01)
        perf = subprocess.Popen(["sudo", "perf", "record", "-q", "-e", "major-faults", "-c", "1", "-d", "-g", "-o", f"{home}/perf", "-p", str(server.pid)])
        time.sleep(1.5); before = cold.faults(server); cold.ask(prefix + queries[int(q)]); n = cold.faults(server) - before
        subprocess.run(["sudo", "pkill", "-INT", "-x", "perf"]); perf.wait(30)
        maps = [l.split() for l in open(f"/proc/{server.pid}/maps")]
        text = subprocess.run(["sudo", "perf", "script", "-i", f"{home}/perf", "-F", "comm,addr,ip", "--no-demangle"], capture_output=True, text=True).stdout
        base = next(int(m[0].split("-")[0], 16) - int(m[2], 16) for m in maps if m[-1].endswith("/lakeserve"))
        def place(a):
            for m in maps:
                lo, hi = (int(x, 16) for x in m[0].split("-"))
                if lo <= a < hi: return section(a - base) if m[-1].endswith("/lakeserve") else (m[-1] if len(m) > 5 else "anonymous")
            return f"unmapped {a:x}"
        print(f"== q{q}: {n} faults, base {base:x}")
        for sample in text.split("\n\n"):
            lines = sample.strip().splitlines()
            if not lines: continue
            ips = [int(l.split()[0], 16) for l in lines[1:] if re.match(r"\s*[0-9a-f]+", l)]
            head = lines[0].split(); addr = int(head[-1].rstrip(":"), 16)
            print("  ", " ".join(head[:-1])[:24], place(addr), "| from", ", ".join(place(i) for i in ips[:5]))
        server.terminate(); server.wait(60)
        subprocess.run(["sudo", "rm", "-f", f"{home}/perf"])
