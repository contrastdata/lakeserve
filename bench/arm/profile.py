#!/usr/bin/env python3
"""Profiles each hot ClickBench query on one server.

Usage: profile.py SECONDS OUT_DIR DATA_DIR BINARY   (from the repository root)

Writes OUT_DIR/flat.md (time and CPU of each query, and its top symbols) and OUT_DIR/qNN.txt.gz (folded stacks).
"""

import collections
import gzip
import json
import os
import pathlib
import re
import statistics
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from paired import Server, workloads  # noqa: E402


def cpu(pid):
    fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def short(symbol):
    return re.sub(r"::h[0-9a-f]{16}$", "", symbol)


def main():
    seconds, out, data, binary = float(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3]).resolve(), sys.argv[4]
    out.mkdir(parents=True, exist_ok=True)
    queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    for function in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
        queries = [q.replace(function.format("EventTime"), function.format("CAST(EventTime AS TIMESTAMP)")) for q in queries]
    total = collections.Counter()
    with tempfile.TemporaryDirectory() as home, open(out / "flat.md", "w") as report:
        s = Server("P", binary, home, 26000)
        columns = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
        columns = ["date_from_unix_date(CAST(EventDate AS INT)) AS EventDate" if c == "EventDate" else c for c in columns]
        s.prefix = f"WITH hits AS (SELECT {', '.join(columns)} FROM '{data}/*.parquet')\n"
        for sql in queries:
            for _ in range(6):
                s.ask(sql)
        for q, sql in enumerate(queries):
            record = f"{home}/perf.data"
            perf = subprocess.Popen(["perf", "record", "-q", "-e", "cpu-clock", "-F", "999", "-g", "-p", str(s.process.pid), "-o", record],
                                    stderr=subprocess.DEVNULL)
            time.sleep(0.4)
            times, started, before = [], time.perf_counter(), cpu(s.process.pid)
            while time.perf_counter() - started < seconds or len(times) < 5:
                times.append(s.ask(sql)[0])
            used = (cpu(s.process.pid) - before) / len(times)
            perf.send_signal(2)
            perf.wait()
            text = subprocess.run(["perf", "script", "-i", record, "--no-inline", "-F", "ip,sym"], capture_output=True, text=True).stdout
            stacks, leaves = collections.Counter(), collections.Counter()
            for block in text.split("\n\n"):
                frames = [short(line.strip().split(" ", 1)[1]) for line in block.strip().splitlines() if " " in line.strip()]
                if frames:
                    stacks[";".join(reversed(frames))] += 1
                    leaves[frames[0]] += 1
            with gzip.open(out / f"q{q:02}.txt.gz", "wt") as f:
                f.writelines(f"{k} {v}\n" for k, v in stacks.most_common())
            n = sum(leaves.values()) or 1
            ms = 1000 * statistics.median(times)
            print(f"\n## Q{q}: {ms:.1f} ms, CPU {1000 * used:.1f} ms, {len(times)} runs, {n} samples\n", file=report)
            for name, count in leaves.most_common(14):
                print(f"- {1000 * used * count / n:7.2f} ms {100 * count / n:5.1f} % `{name[:170]}`", file=report)
            # What each symbol is of the time that the score sees, summed over the queries.
            for name, count in leaves.items():
                total[name] += count / n * ms / (ms + 10)
        print("\n# Share of the score, all queries\n", file=report)
        for name, share in total.most_common(70):
            print(f"- {share / len(queries):.4f} `{name[:200]}`", file=report)
        s.process.terminate()
        s.process.wait(60)


if __name__ == "__main__":
    main()
