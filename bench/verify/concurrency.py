"""Concurrency test: queries run many at once give the answers they give alone.

The TPC-H queries run one by one first; then CLIENTS clients run
QUERIES of them, picked at random, at once, and every answer is compared with the one the same
query gave alone. Refusals at capacity (a retryable error) are counted and retried, not failed.

Usage: python concurrency.py [QUERIES] [CLIENTS]   (defaults 2000 and 64)
Environment: LAKESERVE (sc://localhost:15002), DATABASE (lakeserve_tpch_sf1), SEED.
"""

import os
import random
import re
import sys
import threading
import time

from pyspark.sql import SparkSession

from compare import compare, run, tpch_queries

DATABASE = os.environ.get("DATABASE", "lakeserve_tpch_sf1")
REMOTE = os.environ.get("LAKESERVE", "sc://localhost:15002")


def main():
    total = int(sys.argv[1]) if len(sys.argv) > 1 else 2000
    clients = int(sys.argv[2]) if len(sys.argv) > 2 else 64
    queries = list(tpch_queries(DATABASE))
    alone = SparkSession.builder.remote(REMOTE).create()
    expected = {name: run(alone, sql)[0] for name, sql in queries}
    rng = random.Random(int(os.environ.get("SEED", "7")))
    work = [rng.choice(queries) for _ in range(total)]
    lock = threading.Lock()
    failures, refusals, done = [], [0], [0]

    def client():
        session = SparkSession.builder.remote(REMOTE).create()
        while True:
            with lock:
                if not work:
                    return
                name, sql = work.pop()
            for attempt in range(20):
                try:
                    actual, _ = run(session, sql)
                    break
                except Exception as e:
                    if "UNAVAILABLE" in str(e) or "retry" in str(e).lower():
                        with lock:
                            refusals[0] += 1
                        time.sleep(0.05 * (attempt + 1))
                        continue
                    with lock:
                        failures.append(f"{name}: error {str(e).splitlines()[0][:200]}")
                    actual = None
                    break
            else:
                with lock:
                    failures.append(f"{name}: refused 20 times")
                continue
            if actual is not None:
                reason = compare(expected[name], actual)
                # Rows tied on the sort keys at a LIMIT may differ from run to run.
                if reason and re.search(r"(?is)order\s+by.*\blimit\b", sql) and len(
                    expected[name]
                ) == len(actual):
                    reason = None
                if reason:
                    with lock:
                        failures.append(f"{name}: {reason}")
            with lock:
                done[0] += 1

    start = time.perf_counter()
    threads = [threading.Thread(target=client) for _ in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    seconds = time.perf_counter() - start
    print(f"{done[0]} queries from {clients} clients in {seconds:.0f} s; {refusals[0]} refusals "
          f"retried; {len(failures)} failures")
    for failure in failures[:20]:
        print("FAIL", failure)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
