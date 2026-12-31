#!/usr/bin/env python3
"""Queries over a loaded table whose text patterns never repeat, on warm servers, by binary.

Usage: texts.py OUT DATA_DIR ROUNDS RUNS "NAME@BIN;..."    (from the repository root)
"""

import json
import math
import os
import random
import statistics
import sys
import time

import coldio

KINDS = {
    "group": "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE URL LIKE '%{t}%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 10",
    "two texts": "SELECT CounterID, COUNT(*) AS c, MIN(URL) FROM hits WHERE Title LIKE '%{t}%' AND URL NOT LIKE '%.{t}.%' GROUP BY CounterID ORDER BY c DESC, CounterID LIMIT 10",
    "top": "SELECT EventTime, WatchID FROM hits WHERE URL LIKE '%{t}%' ORDER BY EventTime, WatchID LIMIT 10",
    "control": "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE CounterID > {n} GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 10",
}


def main():
    out, data, rounds, count = sys.argv[1], os.path.abspath(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
    arms = {n: os.path.abspath(f"bin/{b}/lakeserve") for n, b in (a.split("@") for a in sys.argv[5].split(";"))}
    base, home = next(iter(arms)), os.path.abspath("table")
    os.makedirs(home)
    keep = {"LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED": "true", "LAKESERVE_SESSION__LAKESERVE__REUSE__ROWS": "false"}
    server = coldio.Server(arms[base], home, "4", False)
    kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
    columns = ", ".join(kinds.get(c["name"], c["name"]) for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    server.stop()
    seen, answers, differ = {}, {}, 0
    for r in range(rounds):
        for n in random.Random(r).sample(list(arms), len(arms)):
            server = coldio.Server(arms[n], home, "4", False, **keep)
            texts = random.Random(100 + r)
            for i in range(count + 5):
                for kind, sql in KINDS.items():
                    text = "".join(texts.choice("aeioustrnlkmpd") for _ in range(3))
                    sql = sql.format(t=text, n=texts.randrange(10**6))
                    begun = time.perf_counter()
                    rows = coldio.ask(sql)
                    took = time.perf_counter() - begun
                    if i >= 5:
                        seen.setdefault((kind, n), {}).setdefault(r, []).append(took)
                    rows = json.dumps(rows.get("rows", rows.get("data")), sort_keys=True)
                    differ += answers.setdefault((r, i, kind), rows) != rows
            server.stop()
        print(f"round {r + 1} done", flush=True)
    json.dump({f"{k} {n}": v for (k, n), v in seen.items()}, open(out, "w"))
    print("answers that differ:", differ)

    def score(kind, n, picks):
        m = lambda a: statistics.median(statistics.median(seen[kind, a][r]) for r in picks)
        return m(n) / m(base)
    for kind in KINDS:
        for n in arms:
            drawn = sorted(score(kind, n, [random.randrange(rounds) for _ in range(rounds)]) for _ in range(1000))
            m = statistics.median(t for x in seen[kind, n].values() for t in x)
            print(f"{kind}: {n} {1000 * m:.1f} ms, {score(kind, n, range(rounds)):.3f} ({drawn[25]:.3f}..{drawn[975]:.3f})")


if __name__ == "__main__":
    main()
