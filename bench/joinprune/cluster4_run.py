"""Join pruning on the four-worker cluster of cluster4.sh: one cluster for BINARY, and each
statement of a suite under each configuration, interleaved statement by statement, RUNS times,
recording the time, the answer, and the coordinator's join-pruning and placement lines.

Usage: python cluster4_run.py BINARY SUITE DB OUT.csv RUNS NAME:K=V,... [NAME:K=V,...]...
  SUITE is tpch, tpcds or a query file.
"""

import csv
import json
import os
import pathlib
import re
import subprocess
import sys

from common import custom_queries, run_query, session, tpcds_queries, tpch_queries
from run import parse_config

HERE = pathlib.Path(__file__).resolve().parent
DIR = pathlib.Path(os.environ.get("DATA", pathlib.Path.home() / "lsdata-prune")) / "cluster"


def worker_cpu():
    """The CPU seconds the cluster's four workers used so far, together."""
    pids = [int(p) for p in (DIR / "pids").read_text().split()][1:]
    ticks = os.sysconf("SC_CLK_TCK")
    total = 0
    for pid in pids:
        fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
        total += int(fields[11]) + int(fields[12])
    return total / ticks


def worker_memory():
    """What the four workers' queries hold and the bytes they allocated, together, from their
    metrics."""
    import urllib.request

    reserved = allocated = 0
    for port in range(15191, 15195):
        try:
            text = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5).read().decode()
        except Exception:  # noqa: BLE001
            continue
        for line in text.splitlines():
            if line.startswith("lakeserve_query_memory_reserved_bytes"):
                reserved += float(line.split()[-1])
            elif line.startswith("lakeserve_memory_allocated_bytes"):
                allocated += float(line.split()[-1])
    return int(reserved), int(allocated)


PAGE_METRICS = ("lakeserve_parquet_decompressed_pages_hit_bytes_total",
                "lakeserve_parquet_decompressed_pages_decompressed_bytes_total")


def worker_pages():
    """The page bytes each worker's scans decoded or found decoded so far."""
    import urllib.request

    pages = []
    for port in range(15191, 15195):
        total = 0.0
        try:
            text = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5).read().decode()
        except Exception:  # noqa: BLE001
            pages.append(0.0)
            continue
        for line in text.splitlines():
            if line.startswith(PAGE_METRICS):
                total += float(line.split()[-1])
        pages.append(total)
    return pages


def main():
    binary, suite, db, out, runs, *configs = sys.argv[1:]
    configs = [parse_config(c) for c in configs]
    keys = sorted({k for _, s in configs for k in s})
    if suite == "tpcds":
        queries = tpcds_queries()
    elif suite == "tpch":
        queries = tpch_queries(db)
    else:
        queries = custom_queries(suite, db)
    wanted = set(os.environ.get("QUERIES", "").split())
    if wanted:
        queries = [(name, sql) for name, sql in queries if name in wanted]
    subprocess.run([str(HERE / "cluster4.sh"), binary], check=True)
    spark = session(15122)
    spark.sql(f"USE {db}").collect()
    defaults = {}
    for key in keys:
        try:
            rows = spark.sql(f"SET {key}").collect()
            defaults[key] = rows[0][1] if rows else None
        except Exception:  # noqa: BLE001 - not every option can be shown
            defaults[key] = None
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["query", "config", "run", "seconds", "rows", "digest", "error",
                         "worker_cpu", "plan_bytes", "worker_reserved", "worker_allocated",
                         "worker_pages", "log"])
        for run in range(int(runs)):
            for name, sql in queries:
                for config, settings in configs:
                    for key in keys:
                        value = settings.get(key, defaults[key])
                        if value is not None:
                            spark.sql(f"SET {key}={value}").collect()
                    offset = (DIR / "coord.log").stat().st_size
                    cpu = worker_cpu()
                    pages = worker_pages()
                    error = ""
                    try:
                        seconds, rows, digest, _ = run_query(spark, sql, 600)
                    except Exception as e:  # noqa: BLE001
                        seconds, rows, digest, error = 0, 0, "", str(e)[:300]
                    cpu = worker_cpu() - cpu
                    pages = [int(b - a) for a, b in zip(pages, worker_pages())]
                    with open(DIR / "coord.log", "rb") as log:
                        log.seek(offset)
                        text = log.read().decode(errors="replace").splitlines()
                    lines = [l[l.find("]") + 2:][:1500] for l in text if "join pruning" in l]
                    plan_bytes = sum(int(a) + int(b) for a, b in re.findall(
                        r"plans of (\d+) bytes, producers' plans of (\d+) bytes", "\n".join(text)))
                    reserved, allocated = worker_memory()
                    writer.writerow([name, config, run, f"{seconds:.4f}", rows, digest, error,
                                     f"{cpu:.2f}", plan_bytes, reserved, allocated,
                                     " ".join(map(str, pages)), json.dumps(lines)])
                    f.flush()
                    print(name, config, run, f"{seconds:.3f}", digest[:8], error[:60], flush=True)
    try:
        spark.stop()
    except Exception:  # noqa: BLE001
        pass
    subprocess.run([str(HERE / "cluster4.sh"), "stop"], check=True)


if __name__ == "__main__":
    main()
