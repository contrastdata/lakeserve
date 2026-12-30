#!/usr/bin/env python3
"""Times clients that run all ClickBench queries at once, on one binary at a time.

Usage: clients.py ROUNDS CLIENTS OUT.json DATA_DIR BASE=PATH BASE2=PATH NEW=PATH   (from the repository root)
Each round runs every arm once, in random order: a fresh server, each query once alone, then all clients at once,
each with every query once in an order of its own, the same for all arms of a round.
"""

import json
import math
import os
import pathlib
import random
import shutil
import statistics
import sys
import tempfile
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import http.client  # noqa: E402

from paired import Server, workloads  # noqa: E402


def main():
    rounds, clients, out = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]
    data = pathlib.Path(sys.argv[4]).resolve()
    arms = dict(a.split("=", 1) for a in sys.argv[5:])
    queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    for function in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
        queries = [q.replace(function.format("EventTime"), function.format("CAST(EventTime AS TIMESTAMP)")) for q in queries]
    rng, walls, all_errors, peaks = random.Random(43), {n: [] for n in arms}, {n: [] for n in arms}, {n: [] for n in arms}
    for r in range(rounds):
        orders = [rng.sample(range(len(queries)), len(queries)) for _ in range(clients)]
        for name in rng.sample(list(arms), len(arms)):
            with tempfile.TemporaryDirectory() as home:
                s = Server(name, shutil.copy(arms[name], f"{home}/lakeserve"), home, 26000)
                try:
                    columns = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
                    columns = ["date_from_unix_date(CAST(EventDate AS INT)) AS EventDate" if c == "EventDate" else c
                               for c in columns]
                    prefix = f"WITH hits AS (SELECT {', '.join(columns)} FROM '{data}/*.parquet')\n"
                    errors = []

                    def client(order):
                        connection = http.client.HTTPConnection("127.0.0.1", 26000, timeout=600)
                        for q in order:
                            try:
                                connection.request("POST", "/v1/query", json.dumps({"sql": prefix + queries[q]}))
                                answer = json.loads(connection.getresponse().read())
                                if "error" in answer:
                                    errors.append((q, str(answer["error"])[:200]))
                            except (OSError, http.client.HTTPException, ValueError) as e:
                                errors.append((q, repr(e)))
                                connection = http.client.HTTPConnection("127.0.0.1", 26000, timeout=600)

                    client(range(len(queries)))
                    threads = [threading.Thread(target=client, args=(o,)) for o in orders]
                    started = time.perf_counter()
                    for t in threads:
                        t.start()
                    for t in threads:
                        t.join()
                    walls[name].append(time.perf_counter() - started)
                    all_errors[name].append(errors)
                    peaks[name].append(next(int(x.split()[1]) // 1024 for x in open(f"/proc/{s.process.pid}/status")
                                            if x.startswith("VmHWM")))
                    print(f"round {r + 1} {name}: {walls[name][-1]:.1f} s, {len(errors)} errors {errors[:2]}, "
                          f"peak RSS {peaks[name][-1]} MB, exit {s.process.poll()}", flush=True)
                finally:
                    s.process.terminate()
                    s.process.wait(60)
    json.dump({"walls": walls, "errors": all_errors, "peaks": peaks}, open(out, "w"))
    names = list(arms)

    def ratio(new, olds, picks):
        return math.exp(statistics.fmean(math.log(walls[new][i] / statistics.fmean(walls[o][i] for o in olds)) for i in picks))

    for new, olds in [(names[1], names[:1])] + [(x, names[:2]) for x in names[2:]]:
        draws = sorted(ratio(new, olds, rng.choices(range(rounds), k=rounds)) for _ in range(2000))
        print(f"{new}/{'+'.join(olds)}: {ratio(new, olds, range(rounds)):.3f} ({draws[50]:.3f}..{draws[1949]:.3f})")


main()
