#!/usr/bin/env python3
"""Runs of a query on a warm server, over the files as they are, by binary: time, CPU and page faults of runs 5 to TRIES.

Usage: warm.py OUT DATA_DIR ROUNDS TRIES "NAME@BIN;..."    (QUERIES in the environment; from the repository root)
"""

import json
import os
import random
import re
import statistics
import sys
import time

import coldio


def main():
    out, data, rounds, tries = sys.argv[1], os.path.abspath(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
    arms = {n: os.path.abspath(f"bin/{b}/lakeserve") for n, b in (a.split("@") for a in sys.argv[5].split(";"))}
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    queries = [int(q) for q in os.environ["QUERIES"].split()]
    home = os.path.abspath("table")
    os.makedirs(home)
    server = coldio.Server(next(iter(arms.values())), home, "4", False)
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(c["name"], c["name"]) for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
    server.stop()
    view = f"(SELECT {columns} FROM parquet.`{data}/*.parquet`) hits"
    seen = {}
    for r in range(rounds):
        for q in random.Random(r).sample(queries, len(queries)):
            sql = re.sub(r"\bFROM hits\b", lambda _: "FROM " + view, lines[q])
            for n in random.Random(f"{r} {q}").sample(list(arms), len(arms)):
                server = coldio.Server(arms[n], home, "4", False)
                time.sleep(.5)
                runs = []
                for _ in range(tries):
                    held, begun = coldio.gauges(server.pid), time.perf_counter()
                    coldio.ask(sql)
                    took, now = time.perf_counter() - begun, coldio.gauges(server.pid)
                    runs.append([took, now[0], *(y - x for x, y in zip(held[3:], now[3:]))])
                server.stop()
                seen.setdefault(f"{q} {n}", []).append(runs)
        json.dump(seen, open(out, "w"))
    base = next(iter(arms))
    print("\nruns 5 and on: ms, ratio to the first arm by round, user ms, system ms, thousand faults, MB of memory\n| query | " + " | ".join(arms) + " |\n|" + "---|" * (len(arms) + 1))
    for q in queries:
        cells = []
        for n in arms:
            of = lambda j, k=n: [statistics.median(x[j] for x in runs[4:]) for runs in seen[f"{q} {k}"]]
            ratios = sorted(a / b for a, b in zip(of(0), of(0, base)))
            m = [statistics.median(of(j)) for j in range(5)]
            cells.append(f"{1000 * m[0]:.0f}, {statistics.median(ratios):.3f} ({ratios[0]:.3f}..{ratios[-1]:.3f}), {m[3]:.0f}, {m[4]:.0f}, {m[2] / 1000:.0f}, {m[1]:.0f}")
        print(f"| {q} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
