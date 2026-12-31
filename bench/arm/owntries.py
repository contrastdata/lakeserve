#!/usr/bin/env python3
"""Tries 1 to 4 after a restart and a dropped page cache, each binary over a table that it loaded and maintains.

Usage: owntries.py OUT DATA_DIR BINARY ROUNDS "NAME[@BIN]:KEY=value,...;NAME:..."    (QUERIES in the environment; from the repository root)

The first arm is the baseline. All read one table of all columns under a limit of 250 MB/s and 3,000 reads a second.
"""

import json
import math
import os
import random
import statistics
import sys
import time

import coldio


def main():
    out, data, binary, rounds = sys.argv[1], os.path.abspath(sys.argv[2]), os.path.abspath(sys.argv[3]), int(sys.argv[4])
    arms, binaries = {}, {}
    for arm in sys.argv[5].split(";"):
        name, _, pairs = arm.partition(":")
        name, _, of = name.partition("@")
        binaries[name] = os.path.abspath(f"bin/{of}/lakeserve") if of else binary
        arms[name] = dict(p.split("=") for p in pairs.split(",") if p)
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    queries = [int(q) for q in os.environ["QUERIES"].split()]
    coldio.sh(f"echo 128 | sudo tee /sys/block/{coldio.DEVICE}/queue/read_ahead_kb; echo 256 | sudo tee /sys/block/{coldio.DEVICE}/queue/max_sectors_kb")
    # Each binary loads its own table, and maintains it as it does by default.
    homes = {}
    for n in arms:
        homes[n] = home = os.path.abspath(f"table-{n}")
        os.makedirs(home)
        server = coldio.Server(binaries[n], home, "4", False, LAKESERVE_MAINTENANCE__ENABLED="true")
        kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
        columns = ", ".join(kinds.get(c["name"], c["name"]) for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
        begun = time.time()
        coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
        print(f"{n}: loaded in {time.time() - begun:.1f} s, {coldio.sh(f'du -sm {home}')}", flush=True)
        server.stop()
        arms[n] = {"LAKESERVE_MAINTENANCE__ENABLED": "true", **arms[n]}
    coldio.sh(f"rm -rf {data}; sync")
    seen = {}
    for r in range(rounds):
        for q in random.Random(r).sample(queries, len(queries)):
            for n in random.Random(f"{r} {q}").sample(list(arms), len(arms)):
                coldio.sh("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
                server = coldio.Server(binaries[n], homes[n], "4", True, **arms[n])
                time.sleep(.5)
                tries = []
                for _ in range(4):
                    a, held, begun = coldio.disk(), coldio.gauges(server.pid), time.perf_counter()
                    coldio.ask(lines[q])
                    took, now = time.perf_counter() - begun, coldio.gauges(server.pid)
                    tries.append([took, coldio.disk()[2] - a[2], now[2], *(y - x for x, y in zip(held[3:], now[3:]))])
                server.stop()
                seen.setdefault(f"{q} {n}", []).append(tries)
        print(f"round {r + 1} done", flush=True)
        json.dump(seen, open(out, "w"))
    base, picks = next(iter(arms)), range(rounds)
    kinds = {"first": lambda t: t[0][0], "better of 2 and 3": lambda t: min(t[1][0], t[2][0]), "fourth": lambda t: t[3][0]}

    def score(n, of, picks):
        return math.exp(statistics.mean(math.log((.01 + statistics.median(of(seen[f"{q} {n}"][i]) for i in picks)) / (.01 + statistics.median(of(seen[f"{q} {base}"][i]) for i in picks))) for q in queries))
    for n in list(arms)[1:]:
        for what, of in kinds.items():
            drawn = sorted(score(n, of, [random.randrange(rounds) for _ in picks]) for _ in range(1000))
            print(f"{what}: {n} / {base} {score(n, of, picks):.3f} ({drawn[25]:.3f}..{drawn[975]:.3f})")
    print("\nms of tries 1 to 4, MB read by tries 2 and 3, peak MB\n| query | " + " | ".join(arms) + " |\n|" + "---|" * (len(arms) + 1))
    for q in queries:
        cells = []
        for n in arms:
            t = seen[f"{q} {n}"]
            m = lambda i, j: statistics.median(x[i][j] for x in t)
            cells.append(" ".join(f"{1000 * m(i, 0):.0f}" for i in range(4)) + f", {m(1, 1):.0f} {m(2, 1):.0f}, {m(3, 2):.0f}")
        print(f"| {q} | " + " | ".join(cells) + " |")
    print("\nfirst run: MB read, thousand page faults, ms of CPU in user mode and in the kernel\n| query | " + " | ".join(arms) + " |\n|" + "---|" * (len(arms) + 1))
    for q in queries:
        print(f"| {q} | " + " | ".join(" ".join(f"{statistics.median(x[0][j] for x in seen[f'{q} {n}']) / d:.0f}" for j, d in ((1, 1), (3, 1000), (4, 1), (5, 1))) for n in arms) + " |")


if __name__ == "__main__":
    main()
