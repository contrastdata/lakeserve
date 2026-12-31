#!/usr/bin/env python3
"""Where a fresh server's CPU goes in the first run of a query, with every file in the page cache.

Usage: firstprof.py DATA_DIR BINARY SLOTS QUERY...    (needs sudo and systemd; from the repository root)
"""

import collections
import os
import re
import statistics
import subprocess
import sys
import time

import coldio

RUNS = 30


def main():
    data, binary, slots = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3]
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    home = os.path.abspath("wide")
    os.makedirs(home)
    server = coldio.Server(binary, home, "8", False)
    names = [c["name"] for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"]]
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(n, n) for n in names)
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    server.stop()
    for q in sys.argv[4:]:
        for kind, before in (("first", 0), ("fifth", 4)):
            total, own, threads, starts, took = collections.Counter(), collections.Counter(), collections.Counter(), collections.defaultdict(list), []
            kernel = 0
            for i in range(RUNS):
                coldio.sh(f"find {home} -type f -print0 | xargs -0 cat > /dev/null; cat {binary} > /dev/null")
                server = coldio.Server(binary, home, slots, False)
                time.sleep(1)
                for _ in range(before):
                    coldio.ask(lines[int(q)])
                perf = subprocess.Popen(["sudo", "perf", "record", "-q", "-k", "CLOCK_MONOTONIC", "-F", "5000", "--call-graph", "dwarf,24576", "-m", "8M", "-o", "perf.data", "-p", server.pid],
                                        stderr=subprocess.DEVNULL)
                time.sleep(1)
                begun = time.perf_counter()
                coldio.ask(lines[int(q)])
                took.append(1000 * (time.perf_counter() - begun))
                end = begun + took[-1] / 1000
                coldio.sh("sudo pkill -INT -x perf")
                perf.wait()
                server.stop()
                text = subprocess.run("sudo perf script --no-inline -F comm,tid,time,ip,sym -i perf.data 2>/dev/null", shell=True, capture_output=True, text=True, timeout=600).stdout
                seen = {}
                for sample in text.split("\n\n"):
                    rows = sample.strip().split("\n")
                    m = re.match(r"(.*?)\s+(\d+)\s+([\d.]+):", rows[0])
                    if not m or not begun <= float(m[3]) <= end:
                        continue
                    frames = [re.sub(r"^\s*[0-9a-f]+\s+", "", r).strip() for r in rows[1:]]
                    frames = [re.sub(r"\+0x[0-9a-f]+$", "", re.sub(r"::h[0-9a-f]{16}", "", f)) for f in frames]
                    threads[m[1]] += 1
                    if frames:
                        own[frames[0]] += 1
                    for f in set(frames):
                        total[f] += 1
                        seen.setdefault(f, 1000 * (float(m[3]) - begun))
                for f, t in seen.items():
                    starts[f].append(t)
            ms = 1 / 5 / RUNS
            print(f"\n==== query {q}, {kind} run: median {statistics.median(took):.1f} ms, CPU {sum(threads.values()) * ms:.1f} ms")
            print("threads:", {t: round(n * ms, 1) for t, n in threads.most_common(12)})
            print("-- inclusive ms a run, median of when first seen, runs seen in")
            for f, n in total.most_common(330):
                if re.search(r"lakeserve|datafusion|parquet|arrow|iceberg|avro|serde|object_store|sqlparser|chumsky|regex|LazyLock|Once|do_page_fault|do_mem_abort|filemap|mmap|page_fault|unwind|jemalloc|malloc|futex", f):
                    print(f"  {n * ms:7.2f} {statistics.median(starts[f]):7.1f} {len(starts[f]):3} {f[:210]}")
            print("-- own ms a run")
            for f, n in own.most_common(45):
                print(f"  {n * ms:7.2f} {f[:180]}")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
