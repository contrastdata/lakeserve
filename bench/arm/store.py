#!/usr/bin/env python3
"""What table properties do to a native table: its size, its load, and first and hot runs of queries.

Usage: store.py OUT DATA_DIR BINARY SLOTS ROUNDS "NAME:key=value,...;NAME:..."    (needs sudo, systemd and pyarrow; from the repository root)

The first arm is the baseline. The server that reads runs under a limit of 250 MB/s and 3,000 reads a second.
"""

import collections
import json
import math
import os
import pathlib
import random
import statistics
import sys
import time

import coldio
import pyarrow.parquet as pq


def main():
    out, data, binary, plans, rounds = sys.argv[1], os.path.abspath(sys.argv[2]), os.path.abspath(sys.argv[3]), sys.argv[4].split(","), int(sys.argv[5])
    arms = {}
    for arm in sys.argv[6].split(";"):
        name, _, pairs = arm.partition(":")
        arms[name] = dict(p.split("=") for p in pairs.split(",") if p)
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    queries = [int(q) for q in os.environ["QUERIES"].split()]
    coldio.sh(f"echo 128 | sudo tee /sys/block/{coldio.DEVICE}/queue/read_ahead_kb")
    coldio.sh(f"echo 256 | sudo tee /sys/block/{coldio.DEVICE}/queue/max_sectors_kb")  # as EBS volumes
    home = os.path.abspath("names")
    os.makedirs(home)
    server = coldio.Server(binary, home, "4", False)
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(c["name"], c["name"]) for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
    server.stop()
    loads, sizes = collections.defaultdict(list), {}
    for r in range(3):
        for n in random.Random(r).sample(list(arms), len(arms)):
            home = os.path.abspath(f"table-{n}")
            coldio.sh(f"sudo rm -rf {home}; mkdir {home}; cat {data}/* > /dev/null; sync")
            server = coldio.Server(binary, home, "4", False)
            options = ", ".join(f"'{k}'='{v}'" for k, v in arms[n].items())
            begun = time.perf_counter()
            coldio.ask(f"CREATE TABLE hits USING iceberg {f'TBLPROPERTIES ({options})' if options else ''} AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
            took = time.perf_counter() - begun
            cpu = sum(coldio.gauges(server.pid)[4:]) / 1000
            server.stop()
            loads[n].append((took, cpu))
    base = next(iter(arms))
    print("| arm | MB | files | load s | load CPU s |\n|---|---|---|---|---|")
    for n in arms:
        files = list(pathlib.Path(f"table-{n}").rglob("*.parquet"))
        chunks, whole = collections.Counter(), collections.Counter()
        for f in files:
            m = pq.read_metadata(f)
            for g in range(m.num_row_groups):
                for c in range(m.num_columns):
                    column = m.row_group(g).column(c)
                    chunks[column.path_in_schema] += column.total_compressed_size
        sizes[n] = chunks
        print(f"| {n} | {sum(f.stat().st_size for f in files) / 1e6:.0f} | {len(files)} | " + " | ".join(f"{statistics.median(x[i] for x in loads[n]):.1f}" for i in (0, 1)) + " |")
    print("\nMB by column:\n| column | " + " | ".join(arms) + " |\n|" + "---|" * (len(arms) + 1))
    for c, _ in sizes[base].most_common(24):
        print(f"| {c} | " + " | ".join(f"{sizes[n][c] / 1e6:.1f}" for n in arms) + " |")
    sys.stdout.flush()
    coldio.sh(f"rm -rf {data}; sync")
    seen = {}
    for r in range(rounds):
        cases = [(p, q) for p in plans for q in queries]
        for p, q in random.Random(r).sample(cases, len(cases)):
            for n in random.Random(f"{r} {p} {q}").sample(list(arms), len(arms)):
                coldio.sh("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
                server = coldio.Server(binary, os.path.abspath(f"table-{n}"), p, True)
                time.sleep(.5)
                tries = []
                for _ in range(5):
                    a, begun = coldio.disk(), time.perf_counter()
                    coldio.ask(lines[q])
                    tries.append([time.perf_counter() - begun, coldio.disk()[2] - a[2]])
                server.stop()
                seen.setdefault(f"{p} {q} {n}", []).append(tries)
        print(f"round {r + 1} done", flush=True)
        json.dump({"loads": loads, "sizes": sizes, "times": seen}, open(out, "w"))
    first, hot = (lambda t: t[0][0]), (lambda t: min(x[0] for x in t[1:]))

    def score(n, p, of, picks):
        return math.exp(statistics.mean(math.log((.01 + statistics.median(of(seen[f"{p} {q} {n}"][i]) for i in picks))
                                                 / (.01 + statistics.median(of(seen[f"{p} {q} {base}"][i]) for i in picks))) for q in queries))
    for p in plans:
        for what, of in (("first", first), ("hot", hot)):
            for n in list(arms)[1:]:
                drawn = sorted(score(n, p, of, [random.randrange(rounds) for _ in range(rounds)]) for _ in range(1000))
                print(f"{p} slots, {what}: {n} / {base} {score(n, p, of, range(rounds)):.3f} ({drawn[25]:.3f}..{drawn[975]:.3f})")
        print("\n| query | " + " | ".join(f"{n} first ms, MB, hot ms" for n in arms) + " |\n|" + "---|" * (len(arms) + 1))
        for q in queries:
            cells = []
            for n in arms:
                t = seen[f"{p} {q} {n}"]
                cells.append(f"{1000 * statistics.median(map(first, t)):.0f}, {statistics.median(x[0][1] for x in t):.0f}, {1000 * statistics.median(map(hot, t)):.1f}")
            print(f"| {q} | " + " | ".join(cells) + " |")
        print()


if __name__ == "__main__":
    main()
