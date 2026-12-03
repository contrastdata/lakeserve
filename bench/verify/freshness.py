"""Freshness and snapshot tests: Spark commits to an Iceberg table while Lakeserve reads it.

The writer appends one row per commit (k = 1, 2, ...), now and then deletes earlier rows, and
once compacts the table. After each commit it records the table's state: the largest k, the row
count and the sum of k. A reader on Lakeserve queries the same three numbers in a loop. Checks:

  - every answer is a state some commit left, never a mix of two;
  - a session never sees the table go back: its largest k never decreases, nor does the
    commit its answers match;
  - each commit becomes visible within the staleness bound; the lags are reported.

Usage: python freshness.py [COMMITS]   (default 60)
Environment: LAKESERVE (sc://localhost:15002), SPARK (sc://localhost:15003, the writer),
TABLE (lakeserve_verify.freshness), STALENESS (60), READERS (2).
"""

import os
import statistics
import sys
import threading
import time

from pyspark.sql import SparkSession

TABLE = os.environ.get("TABLE", "lakeserve_verify.freshness")
STALENESS = float(os.environ.get("STALENESS", "60"))


def main():
    commits = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    spark = SparkSession.builder.remote(os.environ.get("SPARK", "sc://localhost:15003")).create()
    namespace = TABLE.rsplit(".", 1)[0]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}").collect()
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE").collect()
    spark.sql(f"CREATE TABLE {TABLE} (k BIGINT, payload STRING) USING iceberg").collect()
    spark.sql(f"INSERT INTO {TABLE} VALUES (0, 'start')").collect()

    states = [(0, 1, 0)]  # (max k, count, sum k) after each commit
    committed_at = [time.time()]
    done = threading.Event()
    rows = {0}

    def writer():
        for k in range(1, commits + 1):
            spark.sql(f"INSERT INTO {TABLE} VALUES ({k}, 'row {k}')").collect()
            rows.add(k)
            record()
            if k % 10 == 0:
                gone = {r for r in rows if r % 7 == 3 and r < k - 5}
                if gone:
                    spark.sql(f"DELETE FROM {TABLE} WHERE k % 7 = 3 AND k < {k - 5}").collect()
                    rows.difference_update(gone)
                    record()
            if k == commits // 2:
                spark.sql(f"CALL bench.system.rewrite_data_files(table => '{TABLE}', "
                          "options => map('rewrite-all', 'true'))").collect()
                record()
        done.set()

    def record():
        states.append((max(rows), len(rows), sum(rows)))
        committed_at.append(time.time())

    lakeserve_url = os.environ.get("LAKESERVE", "sc://localhost:15002")
    problems = []
    seen = {}  # commit index -> first time any reader saw it (or a later one)

    def reader(index):
        session = SparkSession.builder.remote(lakeserve_url).create()
        latest = -1
        while not done.is_set() or time.time() - committed_at[-1] < STALENESS + 5:
            row = session.sql(f"SELECT MAX(k), COUNT(*), SUM(k) FROM {TABLE}").collect()[0]
            now = time.time()
            observed = (row[0], row[1], row[2])
            matches = [i for i, state in enumerate(states) if state == observed]
            if not matches:
                # The writer records a state just after its commit returns.
                time.sleep(1)
                matches = [i for i, state in enumerate(states) if state == observed]
            if not matches:
                problems.append(f"reader {index}: {observed} is no committed state")
            else:
                # Repeated states (a compaction) match several commits: take the latest one
                # not older than what this session saw.
                current = max(matches)
                if current < latest and latest not in matches:
                    problems.append(f"reader {index}: went back from commit {latest} to {current}")
                latest = max(latest, current)
                for i in range(latest + 1):
                    seen.setdefault(i, now)
            if done.is_set() and latest == len(states) - 1:
                break
            time.sleep(0.2)

    readers = [threading.Thread(target=reader, args=(i,))
               for i in range(int(os.environ.get("READERS", "2")))]
    for t in readers:
        t.start()
    writer()
    for t in readers:
        t.join()

    lags = [seen[i] - committed_at[i] for i in range(1, len(states)) if i in seen]
    unseen = [i for i in range(1, len(states)) if i not in seen]
    if unseen:
        problems.append(f"{len(unseen)} commits never became visible, e.g. {unseen[:3]}")
    late = [lag for lag in lags if lag > STALENESS]
    if late:
        problems.append(f"{len(late)} commits became visible after more than {STALENESS:.0f} s")
    if lags:
        print(f"{len(states) - 1} commits; visible after median {statistics.median(lags):.1f} s, "
              f"p90 {sorted(lags)[int(0.9 * (len(lags) - 1))]:.1f} s, max {max(lags):.1f} s")
    for problem in problems[:20]:
        print("FAIL", problem)
    print(f"{len(problems)} problems")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE").collect()
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
