"""Join pruning on the two-worker cluster of cluster.sh: for each configuration, a cold start of
the cluster, then each query once cold and RUNS times warm, recording per process (coordinator,
w1, w2) the bytes read (/proc rchar) and read calls, the time, the answer, and the coordinator's
join-pruning and placement log lines.

Usage: python cluster_run.py BINARY QUERY_FILE DB OUT.csv [RUNS]
"""

import csv
import json
import pathlib
import subprocess
import sys
import time

from common import custom_queries, run_query, session

DIR = pathlib.Path.home() / "lsdata-prune" / "cluster"
HERE = pathlib.Path(__file__).resolve().parent
CONFIGS = {"off": "false", "on": "true"}


def pids():
    return [int(p) for p in (DIR / "pids").read_text().split()]


def io(pid):
    out = {}
    with open(f"/proc/{pid}/io") as f:
        for line in f:
            key, _, value = line.partition(":")
            if key in ("rchar", "syscr"):
                out[key] = int(value)
    return out


def main():
    binary, query_file, db, out, *rest = sys.argv[1:]
    runs = int(rest[0]) if rest else 3
    queries = custom_queries(query_file, db)
    # Statements may name their tables unqualified, in DB.
    names = ["coord", "w1", "w2"]
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["query", "config", "run", "seconds", "rows", "digest"]
                        + [f"{n}_{k}" for n in names for k in ("rchar", "syscr")] + ["log"])
        for config, value in CONFIGS.items():
            subprocess.run([str(HERE / "cluster.sh"), binary], check=True)
            spark = session(15122)
            spark.sql(f"USE {db}").collect()
            spark.sql(f"SET lakeserve.distributed.join_pruning={value}").collect()
            for run in ["cold"] + list(range(1, runs + 1)):
                for name, sql in queries:
                    before = [io(p) for p in pids()]
                    offset = (DIR / "coord.log").stat().st_size
                    seconds, rows, digest, _ = run_query(spark, sql, 600)
                    time.sleep(0.2)
                    after = [io(p) for p in pids()]
                    with open(DIR / "coord.log", "rb") as log:
                        log.seek(offset)
                        lines = [l for l in log.read().decode(errors="replace").splitlines()
                                 if "join pruning" in l or "fanning out" in l or "single" in l]
                    deltas = [a[k] - b[k] for b, a in zip(before, after) for k in ("rchar", "syscr")]
                    writer.writerow([name, config, run, f"{seconds:.4f}", rows, digest] + deltas
                                    + [json.dumps([l[l.find("]") + 2:][:400] for l in lines])])
                    f.flush()
                    print(name, config, run, f"{seconds:.3f}", digest,
                          [f"{d / 2**20:.0f}MiB" for d in deltas[::2]], flush=True)
            try:
                spark.stop()
            except Exception:  # noqa: BLE001
                pass
    subprocess.run([str(HERE / "cluster.sh"), "stop"], check=True)


if __name__ == "__main__":
    main()
