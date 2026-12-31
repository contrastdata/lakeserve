#!/usr/bin/env python3
"""Page faults and kernel time of each try after a restart. Usage: faults.py DATA_DIR BINARY SLOTS,... ROUNDS (QUERIES in the environment; from the repository root)"""
import collections
import os
import random
import statistics
import sys
import time

import coldio


def main():
    data, binary, plans, rounds = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3].split(","), int(sys.argv[4])
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    queries = [int(q) for q in os.environ["QUERIES"].split()]
    home = os.path.abspath("table")
    os.makedirs(home)
    server = coldio.Server(binary, home, "4", False)
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(c["name"], c["name"]) for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    server.stop()
    coldio.sh(f"rm -rf {data}; cat $(find {home} -name '*.parquet') > /dev/null")
    seen = collections.defaultdict(list)
    for r in range(rounds):
        cases = [(p, q) for p in plans for q in queries]
        for p, q in random.Random(r).sample(cases, len(cases)):
            server = coldio.Server(binary, home, p, False)
            time.sleep(.5)
            for t in range(8):
                a, begun = coldio.gauges(server.pid), time.perf_counter()
                coldio.ask(lines[q])
                took, b = time.perf_counter() - begun, coldio.gauges(server.pid)
                seen[p, q, t].append((1000 * took, b[3] - a[3], b[4] - a[4], b[5] - a[5], b[2]))
            server.stop()
    for p in plans:
        print(f"\n{p} slots: ms, minor faults, user ms, system ms by try; peak MB\n| query | " + " | ".join(f"try {t + 1}" for t in (0, 1, 2, 3, 7)) + " | peak |\n|" + "---|" * 7)
        for q in queries:
            m = {t: [statistics.median(x[i] for x in seen[p, q, t]) for i in range(5)] for t in range(8)}
            print(f"| {q} | " + " | ".join("%.0f, %.0f, %.0f, %.0f" % tuple(m[t][:4]) for t in (0, 1, 2, 3, 7)) + f" | {m[7][4]:.0f} |", flush=True)


if __name__ == "__main__":
    main()
