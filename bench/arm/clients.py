#!/usr/bin/env python3
"""Queries a minute of 8 clients that take a round's queries, the same for each server, from one queue.

Usage: clients.py DATA_DIR ROUNDS TIMES "NAME@BIN:KEY=value,...;NAME@BIN:..."    (from the repository root)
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


def held():
    """What the machine and the server did so far: MB read and written, MB of dropped file pages read again."""
    disk = next(f for f in map(str.split, open("/proc/diskstats")) if f[2] == coldio.DEVICE)
    again = next(int(x.split()[1]) for x in open("/proc/vmstat") if x.startswith("workingset_refault_file"))
    return [int(disk[5]) / 2048, int(disk[9]) / 2048, again / 256]


def main():
    data, rounds, times = os.path.abspath(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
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
            counts, lock = [0], threading.Lock()
            left = [q for q in range(len(lines)) for _ in range(times)]
            random.Random(f"order {r}").shuffle(left)

            def client():
                while True:
                    with lock:
                        if not left:
                            return
                        q = left.pop()
                    try:
                        asked = time.time()
                        coldio.ask(lines[q])
                        with lock:
                            counts[0] += 1
                            took[q].append(time.time() - asked)
                    except Exception as e:
                        failed[f"{n}: Q{q}: {str(e)[:160]}"] += 1

            threads = [threading.Thread(target=client) for _ in range(CLIENTS)]
            before, begun, took = held(), time.time(), collections.defaultdict(list)
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            wall, now, work = time.time() - begun, coldio.gauges(server.pid), [b - a for a, b in zip(before, held())]
            peak = now[2]
            done[n].append((60 * counts[0] / wall, peak, *work, now[3], now[4], now[5], took))
            print(f"round {r + 1} {n}: {done[n][-1][0]:.0f} queries a minute, peak {peak:.0f} MB, read {work[0]:.0f} MB, written {work[1]:.0f}, "
                  f"reread {work[2]:.0f}, {now[3] / 1e6:.1f} M faults, {now[4] / 1000:.0f} s user, {now[5] / 1000:.0f} s kernel", flush=True)
            server.stop()
    base = next(iter(arms))
    for n in list(arms)[1:]:
        ratios = [a[0] / b[0] for a, b in zip(done[n], done[base])]
        drawn = sorted(statistics.geometric_mean(random.choices(ratios, k=len(ratios))) for _ in range(2000))
        print(f"{n} / {base}: {statistics.geometric_mean(ratios):.3f} ({drawn[50]:.3f}..{drawn[1950]:.3f})", [round(x, 3) for x in ratios])
    total = {n: collections.Counter() for n in arms}
    for n in arms:
        for round_ in done[n]:
            for q, t in round_[-1].items():
                total[n][q] += sum(t) / rounds
    print("\nseconds a round in each query, most first\n| query | " + " | ".join(arms) + " |\n|" + "---|" * (len(arms) + 1))
    for q, _ in total[base].most_common(25):
        print(f"| {q} | " + " | ".join(f"{total[n][q]:.1f}" for n in arms) + " |")
    print("failed:", dict(failed))
    json.dump(done, open("out.json", "w"))


if __name__ == "__main__":
    main()
