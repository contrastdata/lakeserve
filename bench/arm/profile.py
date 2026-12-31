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
import coldio  # noqa: E402


def cpu(pid):
    fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def short(symbol):
    return re.sub(r"::h[0-9a-f]{16}$", "", symbol)


def main():
    seconds, out, data, binary = float(sys.argv[1]), pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3]).resolve(), sys.argv[4]
    out.mkdir(parents=True, exist_ok=True)
    queries = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    # The two queries over text lengths, counted in bytes.
    queries += [queries[q].replace("length(", "octet_length(") for q in (27, 28)]
    with tempfile.TemporaryDirectory(dir=".") as home:
        home = os.path.abspath(home)
        class S(coldio.Server):
            def ask(self, sql):
                started = time.perf_counter()
                coldio.ask(sql)
                return (time.perf_counter() - started,)
        slots = os.environ.get("SLOTS", "0")
        s = S(os.path.abspath(binary), home, slots, False, LAKESERVE_MEMORY__FRACTION="0.75")
        kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
        columns = ", ".join(kinds.get(c["name"], c["name"]) for c in coldio.ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
        coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
        for sql in queries:
            for _ in range(6):
                s.ask(sql)
        record = f"{home}/perf.data"
        perf = subprocess.Popen(["perf", "record", "-q", "-e", "cpu-clock", "-F", "499", "-g", "-k", "CLOCK_MONOTONIC",
                                 "-p", str(s.pid), "-o", record])
        time.sleep(3)
        runs = []
        for sql in queries:
            times, started, before = [], time.monotonic(), cpu(s.pid)
            while time.monotonic() - started < seconds or len(times) < 5:
                times.append(s.ask(sql)[0])
            runs.append((started, time.monotonic(), 1000 * statistics.median(times),
                         1000 * (cpu(s.pid) - before) / len(times), len(times)))
        perf.send_signal(2)
        perf.wait()
        s.stop()
        print("recorded", os.path.getsize(record) >> 20, "MB", flush=True)
        stacks = [collections.Counter() for _ in queries]
        leaves = [collections.Counter() for _ in queries]
        script = subprocess.Popen(["perf", "script", "-i", record, "--no-inline", "-F", "time,ip,sym"], stdout=subprocess.PIPE, text=True)
        q, frames, at = 0, [], None

        def keep():
            nonlocal q
            if at is None or not frames:
                return
            # The samples of several threads are nearly in order.
            q = next((i for i in (*range(max(q - 1, 0), len(runs)), *range(q)) if runs[i][0] <= at <= runs[i][1]), None)
            if q is None:
                q = 0
                return
            stacks[q][";".join(reversed(frames))] += 1
            leaves[q][frames[0]] += 1

        for line in script.stdout:
            line = line.strip()
            if not line:
                keep()
                frames, at = [], None
            elif at is None:
                at = float(line.split(":")[0].split()[-1])
            else:
                frames.append(short(line.split(" ", 1)[1]) if " " in line else "[unknown]")
        keep()
    total = collections.Counter()
    with open(out / "flat.md", "w") as report:
        for q, (_, _, ms, used, count) in enumerate(runs):
            with gzip.open(out / f"q{q:02}.txt.gz", "wt") as f:
                f.writelines(f"{k} {v}\n" for k, v in stacks[q].most_common())
            n = sum(leaves[q].values()) or 1
            print(f"\n## Q{q}: {ms:.1f} ms, CPU {used:.1f} ms, {count} runs, {n} samples\n", file=report)
            for name, c in leaves[q].most_common(14):
                print(f"- {used * c / n:7.2f} ms {100 * c / n:5.1f} % `{name[:170]}`", file=report)
            # What each symbol is of the time that the score sees, summed over the queries.
            for name, c in leaves[q].items():
                total[name] += c / n * ms / (ms + 10)
        print("\n# Share of the score, all queries\n", file=report)
        for name, share in total.most_common(100):
            print(f"- {share / len(queries):.4f} `{name[:200]}`", file=report)


if __name__ == "__main__":
    main()
