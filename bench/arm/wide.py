#!/usr/bin/env python3
"""Where a top-N over all columns of a native table spends its time, by number of slots.

Usage: wide.py DATA_DIR BINARY SLOTS,...    (needs sudo and systemd; from the repository root)
"""

import os
import statistics
import sys
import time

import coldio


def main():
    data, binary, slots = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3].split(",")
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    home = os.path.abspath("wide")
    os.makedirs(home)
    server = coldio.Server(binary, home, "8", False)
    names = [c["name"] for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"]]
    begun = time.time()
    columns = ", ".join("timestamp_seconds(EventTime) AS EventTime" if n == "EventTime" else n for n in names)
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
    print(f"loaded {len(names)} columns in {time.time() - begun:.0f} s", flush=True)
    server.stop()
    top = lines[23]
    cases = {"all columns": top, "two columns": top.replace("SELECT *", "SELECT URL, EventTime"),
             "no filter": "SELECT * FROM hits ORDER BY EventTime LIMIT 10", "count": lines[20]}
    for s in slots:
        server = coldio.Server(binary, home, s, False)
        for name, sql in cases.items():
            times = []
            for _ in range(24):
                begun = time.perf_counter()
                coldio.ask(sql)
                times.append(1000 * (time.perf_counter() - begun))
            print(f"slots {s}, {name}: first {times[0]:.0f}, second {times[1]:.0f}, median of the last 16 {statistics.median(times[8:]):.1f}, least {min(times):.1f} ms", flush=True)
        for sql in (top, cases["no filter"]):
            print(f"\nslots {s}: {sql}")
            for row in coldio.ask("EXPLAIN ANALYZE " + sql)["rows"]:
                print("\n".join(str(v)[:60000] for v in (row.values() if isinstance(row, dict) else row)))
        sys.stdout.flush()
        server.stop()


if __name__ == "__main__":
    main()
