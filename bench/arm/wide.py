#!/usr/bin/env python3
"""What the first run of a short query waits for, over a native table of all columns.

Usage: wide.py DATA_DIR BINARY SLOTS,...    (needs sudo and systemd; from the repository root)
"""

import collections
import os
import re
import statistics
import subprocess
import sys
import time

import coldio

QUERIES = [int(q) for q in os.environ["QUERIES"].split()]
ROUNDS = 5


def main():
    data, binary, slots = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3].split(",")
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    home = os.path.abspath("wide")
    os.makedirs(home)
    server = coldio.Server(binary, home, "8", False)
    names = [c["name"] for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"]]
    begun = time.time()
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(n, n) for n in names)
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    print(f"loaded {len(names)} columns in {time.time() - begun:.0f} s", flush=True)
    server.stop()
    coldio.sh(f"rm -rf {data}; sync")
    coldio.sh("echo 128 | sudo tee /sys/block/%s/queue/read_ahead_kb" % coldio.DEVICE)
    print(coldio.sh(f"find {home} -type f -size +0 -printf '%s %p\\n' | sort -n | awk '{{print $1, $2}}' | sed 's/.*parquet$/&/' | tail -400 | awk '{{n=split($2,a,\".\"); k[a[n]]++; s[a[n]]+=$1}} END {{for (e in k) print e, k[e], s[e]}}'"))
    before = {"alone": None, "after count": "SELECT count(*) FROM hits", "after one column": "SELECT max(OpenstatServiceName) FROM hits"}

    def run(q, s, cached, first, trace=None):
        coldio.sh("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
        if cached:
            coldio.sh(f"find {home} -type f -print0 | xargs -0 cat > /dev/null; cat {binary} > /dev/null")
        server = coldio.Server(binary, home, s, True)
        time.sleep(1.5)
        if first:
            coldio.ask(first)
        tracer = None
        if trace:
            tracer = subprocess.Popen(["sudo", "strace", "-f", "-ttt", "-T", "-y", "-e", "trace=pread64,preadv,preadv2,openat,open,statx,fadvise64,getdents64", "-o", trace, "-p", server.pid], stderr=subprocess.DEVNULL)
            time.sleep(1.5)
        took = []
        for _ in range(3):
            a, begun = coldio.disk(), time.perf_counter()
            coldio.ask(lines[q])
            took.append((1000 * (time.perf_counter() - begun), *(y - x for x, y in zip(a, coldio.disk()))))
            if tracer:
                break
        if tracer:
            coldio.sh("sudo pkill -INT strace")
            tracer.wait()
        server.stop()
        return took

    for s in slots:
        print(f"\n| slots {s}, query | case | first ms | reads | MB | second | third |\n|---|---|---|---|---|---|---|")
        for q in QUERIES:
            for cached in (True, False):
                for name, first in before.items():
                    t = [run(q, s, cached, first) for _ in range(ROUNDS)]
                    m = lambda i, k: statistics.median(x[i][k] for x in t)  # noqa: E731
                    print(f"| {q} | {'cached' if cached else 'disk'}, {name} | {m(0, 0):.1f} | {m(0, 1):.0f} | {m(0, 3):.1f} | {m(1, 0):.1f} | {m(2, 0):.1f} |", flush=True)
        for q in QUERIES:
            took = run(q, s, False, None, f"trace{s}-{q}")
            coldio.sh(f"sudo chmod a+r trace{s}-{q}")
            calls = []
            for line in open(f"trace{s}-{q}"):
                if m := re.match(r"(\d+) +([\d.]+) (\w+)\((.*)\) += (-?\d+).*<([\d.]+)>$", line):
                    calls.append((float(m[2]), m[1], m[3], m[4], int(m[5]), float(m[6])))
            print(f"\nquery {q}, slots {s}, traced: {took[0][0]:.0f} ms, {took[0][1]} reads, {len(calls)} calls")
            if not calls:
                continue
            t0 = min(c[0] for c in calls)
            groups = collections.defaultdict(lambda: [0, 0, 0.0, 1e9, 0.0])
            for at, _, what, args, result, dur in calls:
                name = re.search(r"([^/<>\"]+)[>\"]", args)
                name = name[1] if name else "?"
                kind = name.rsplit(".", 1)[-1] if "." in name else name
                g = groups[(what, kind)]
                g[0] += 1
                g[1] += max(0, result)
                g[2] += dur
                g[3] = min(g[3], at - t0)
                g[4] = max(g[4], at - t0 + dur)
            for (what, kind), (n, size, dur, begin, end) in sorted(groups.items(), key=lambda x: x[1][3]):
                print(f"  {what:10} {kind[:30]:30} {n:5} calls {size / 1e6:8.2f} MB {1000 * dur:8.1f} ms in calls, from {1000 * begin:6.1f} to {1000 * end:6.1f} ms")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
