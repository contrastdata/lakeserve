#!/usr/bin/env python3
"""Where a fresh server's CPU goes in the first run of a query, with every file in the page cache.

Usage: firstprof.py DATA_DIR BINARY SLOTS QUERY...    (needs sudo and systemd; from the repository root)
"""

import bisect
import collections
import os
import re
import statistics
import subprocess
import sys
import time

import coldio

RUNS = 5


class Names:
    """The functions at addresses of the server and the kernel."""

    def __init__(self, binary):
        lines = subprocess.check_output(["nm", "-C", "--defined-only", binary], text=True).splitlines()
        self.user = sorted((int(f[0], 16), re.sub(r"::h[0-9a-f]{16}$", "", f[2])) for f in (x.split(" ", 2) for x in lines) if len(f) == 3 and f[1] in "tTwW")
        lines = subprocess.check_output(["sudo", "cat", "/proc/kallsyms"], text=True).splitlines()
        self.kernel = sorted((int(f[0], 16), "[k] " + f[2]) for f in (x.split() for x in lines) if f[1] in "tTwW")
        self.starts = {id(t): [a for a, _ in t] for t in (self.user, self.kernel)}
        self.known = {}

    def at(self, address, base, end):
        table, address = (self.kernel, address) if address >> 63 else (self.user, address - base) if base <= address < end else (None, 0)
        if table is None:
            return "[lib]"
        i = bisect.bisect_right(self.starts[id(table)], address) - 1
        return table[i][1] if i >= 0 else "?"


def main():
    data, binary, slots = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3]
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    home = os.path.abspath("wide")
    os.makedirs(home)
    # `perf script` then looks for no symbols, which takes it minutes with this binary.
    os.makedirs("none")
    server = coldio.Server(binary, home, "8", False)
    names = [c["name"] for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"]]
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(n, n) for n in names)
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    server.stop()
    names = Names(binary)
    for q in sys.argv[4:]:
        for kind, before in (("first", 0), ("fifth", 4)):
            total, own, threads, starts, took = collections.Counter(), collections.Counter(), collections.Counter(), collections.defaultdict(list), []
            keeping = collections.Counter()
            for i in range(RUNS):
                coldio.sh(f"find {home} -type f -print0 | xargs -0 cat > /dev/null; cat {binary} > /dev/null")
                server = coldio.Server(binary, home, slots, False)
                time.sleep(1)
                for _ in range(before):
                    coldio.ask(lines[int(q)])
                perf = subprocess.Popen(["sudo", "perf", "record", "-q", "-k", "CLOCK_MONOTONIC", "-F", "5000", "-g", "-m", "4M", "-o", "perf.data", "-p", server.pid],
                                        stderr=subprocess.DEVNULL)
                time.sleep(1)
                begun = time.perf_counter()
                coldio.ask(lines[int(q)])
                took.append(1000 * (time.perf_counter() - begun))
                end = begun + took[-1] / 1000
                coldio.sh("sudo pkill -INT -x perf")
                perf.wait()
                maps = [x.split()[0].split("-") for x in coldio.sh(f"sudo cat /proc/{server.pid}/maps").splitlines() if x.rstrip().endswith(binary)]
                base, top = min(int(a, 16) for a, _ in maps), max(int(b, 16) for _, b in maps)
                server.stop()
                text = subprocess.run("sudo perf script --no-inline --symfs none -F comm,tid,time,ip -i perf.data 2>/dev/null", shell=True, capture_output=True, text=True, timeout=600).stdout
                if i == 0:
                    print("samples", text.count("\n\n"), text[:300], flush=True)
                seen = {}
                for sample in text.split("\n\n"):
                    rows = sample.strip().split("\n")
                    m = re.match(r"(.*?)\s+(\d+)\s+([\d.]+):", rows[0])
                    if not m or not begun <= float(m[3]) <= end:
                        continue
                    frames = [names.at(int(x.split()[0], 16), base, top) for x in rows[1:] if x.strip()]
                    threads[m[1]] += 1
                    if frames:
                        own[frames[0]] += 1
                    # What keeping a batch costs, by the function at work and the first of ours above it.
                    at = next((i for i, f in enumerate(frames) if "as ArrayCache>::offer" in f or "FileBatches" in f and "offer" in f), None)
                    if at is not None:
                        ours = next((f for f in frames[:at + 1] if "decompressed_pages" in f), "?")
                        keeping[("kernel" if frames[0].startswith("[k]") else frames[0][:90]) + "  <-  " + ours[:120]] += 1
                    for f in set(frames):
                        total[f] += 1
                        seen.setdefault(f, 1000 * (float(m[3]) - begun))
                for f, t in seen.items():
                    starts[f].append(t)
            ms = 1 / 5 / RUNS
            print(f"\n==== query {q}, {kind} run: median {statistics.median(took):.1f} ms, CPU {sum(threads.values()) * ms:.1f} ms")
            print("threads:", {t: round(n * ms, 1) for t, n in threads.most_common(12)})
            print("-- inclusive ms a run, median of when first seen, runs seen in")
            for f, n in total.most_common(420):
                if not re.search(r"tokio|std::|core::|^\?$|futures_util", f.split(" as ")[0].lstrip("<")[:14]):
                    print(f"  {n * ms:7.2f} {statistics.median(starts[f]):7.1f} {len(starts[f]):3} {f[:230]}")
            print("-- own ms a run")
            for f, n in own.most_common(45):
                print(f"  {n * ms:7.2f} {f[:180]}")
            print(f"-- keeping batches, {sum(keeping.values()) * ms:.1f} ms a run")
            for f, n in keeping.most_common(40):
                print(f"  {n * ms:7.2f} {f}")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
