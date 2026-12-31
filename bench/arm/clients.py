#!/usr/bin/env python3
"""Queries a minute of 8 clients that ask random queries over one table, by server.

Usage: clients.py DATA_DIR ROUNDS SECONDS "NAME@BIN:KEY=value,...;NAME@BIN:..."    (from the repository root)
"""

import collections
import json
import os
import random
import statistics
import sys
import threading
import time

import coldio

CLIENTS = 8


def main():
    data, rounds, seconds = os.path.abspath(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3])
    arms = {}
    for arm in sys.argv[4].split(";"):
        name, _, pairs = arm.partition(":")
        name, _, of = name.partition("@")
        arms[name] = os.path.abspath(f"bin/{of}/lakeserve"), dict(p.split("=") for p in pairs.split(",") if p)
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    home = os.path.abspath("table")
    os.makedirs(home)
    server = coldio.Server(next(iter(arms.values()))[0], home, "4", False)
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(c["name"], c["name"]) for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    server.stop()
    coldio.sh(f"rm -rf {data}; sync")
    done, failed = collections.defaultdict(list), collections.Counter()
    for r in range(rounds):
        for n in random.Random(r).sample(list(arms), len(arms)):
            coldio.sh("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
            server = coldio.Server(arms[n][0], home, "4", True, **arms[n][1])
            counts, stop, lock = [0], time.time() + seconds, threading.Lock()

            def client(c):
                # Every client and arm of a round has the same sequence of queries.
                order = random.Random(f"{r} {c}")
                while time.time() < stop:
                    q = order.randrange(len(lines))
                    try:
                        coldio.ask(lines[q])
                        ok = 1
                    except Exception as e:
                        failed[f"{n}: Q{q}: {str(e)[:160]}"] += 1
                        ok = 0
                        time.sleep(.2)
                    with lock:
                        counts[0] += ok

            threads = [threading.Thread(target=client, args=(c,)) for c in range(CLIENTS)]
            begun = time.time()
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            peak = coldio.gauges(server.pid)[2]
            done[n].append((60 * counts[0] / (time.time() - begun), peak))
            print(f"round {r + 1} {n}: {done[n][-1][0]:.0f} queries a minute, peak {peak:.0f} MB", flush=True)
            server.stop()
    base = next(iter(arms))
    for n in list(arms)[1:]:
        ratios = [a[0] / b[0] for a, b in zip(done[n], done[base])]
        drawn = sorted(statistics.geometric_mean(random.choices(ratios, k=len(ratios))) for _ in range(2000))
        print(f"{n} / {base}: {statistics.geometric_mean(ratios):.3f} ({drawn[50]:.3f}..{drawn[1950]:.3f})", [round(x, 3) for x in ratios])
    print("failed:", dict(failed))
    json.dump(done, open("out.json", "w"))


if __name__ == "__main__":
    main()
