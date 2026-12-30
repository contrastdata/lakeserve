#!/usr/bin/env python3
"""Counts the atomic operations of each hot ClickBench query by the memory they are on (ARM, as root for bpftrace).

Usage: atomics.py OUT_DIR DATA_DIR BINARY   (from the repository root)

ARM builds do each atomic operation in one of the functions __aarch64_*, which are probed here. A cache line with a
great part of a query's operations is one that all its tasks share, whatever the number of cores that run them.
"""

import collections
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

TOP = 300
# The argument that is the address, by operation.
SCRIPT = """
uprobe:BIN:__aarch64_ldadd*, uprobe:BIN:__aarch64_ldset*, uprobe:BIN:__aarch64_ldclr*, uprobe:BIN:__aarch64_ldeor*,
uprobe:BIN:__aarch64_swp* { @n[arg1 >> 6, reg("r30")] = count(); @all = count(); }
uprobe:BIN:__aarch64_cas* { @n[arg2 >> 6, reg("r30")] = count(); @all = count(); }
interval:ms:200 { if (@ready == 0) { @ready = 1; printf("ready\\n"); } }
END { print(@n, TOP); print(@all); clear(@n); clear(@all); clear(@ready); }
"""


def main():
    out, data, binary = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve(), sys.argv[3]
    out.mkdir(parents=True, exist_ok=True)
    queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    for function in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
        queries = [q.replace(function.format("EventTime"), function.format("CAST(EventTime AS TIMESTAMP)")) for q in queries]
    runs = []
    with tempfile.TemporaryDirectory() as home:
        s = Server("P", binary, home, 26000)
        path = os.path.realpath(f"/proc/{s.process.pid}/exe")
        base = min(int(line.split("-")[0], 16) for line in open(f"/proc/{s.process.pid}/maps") if line.rstrip().endswith(path))
        columns = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
        columns = ["date_from_unix_date(CAST(EventDate AS INT)) AS EventDate" if c == "EventDate" else c for c in columns]
        s.prefix = f"WITH hits AS (SELECT {', '.join(columns)} FROM '{data}/*.parquet')\n"
        script = f"{home}/script.bt"
        open(script, "w").write(SCRIPT.replace("BIN", path).replace("TOP", str(TOP)))
        keys = {"BPFTRACE_MAP_KEYS_MAX": "3000000", "BPFTRACE_MAX_MAP_KEYS": "3000000", "BPFTRACE_MAX_PROBES": "2000"}
        for q, sql in enumerate(queries):
            alone = 1000 * statistics.median(s.ask(sql)[0] for _ in range(4))
            trace = subprocess.Popen(["sudo", "env", *(f"{k}={v}" for k, v in keys.items()), "bpftrace", "-p",
                                      str(s.process.pid), script],
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            seen = []
            for line in trace.stdout:
                seen.append(line)
                if line.startswith("ready"):
                    break
            else:
                sys.exit("bpftrace: " + "".join(seen)[-3000:])
            probed = 1000 * s.ask(sql)[0]
            subprocess.run(["sudo", "pkill", "-INT", "-x", "bpftrace"], check=False)
            text = trace.stdout.read()
            trace.wait()
            rows = [(int(a), int(b), int(c)) for a, b, c in re.findall(r"@n\[(\d+), (\d+)\]: (\d+)", text)]
            total = re.search(r"@all: (\d+)", text)
            if not rows or not total:
                print(f"Q{q}: nothing counted", text[-600:], flush=True)
            runs.append({"query": q, "ms": alone, "probed": probed, "all": int(total[1]) if total else 0, "rows": rows})
            print(f"Q{q}: {alone:.1f} ms, {probed:.0f} ms probed, {runs[-1]['all']} operations", flush=True)
        s.process.terminate()
        s.process.wait(60)
    # The callers with what is inlined into them. The return address is one instruction after the call.
    places = sorted({row[1] - 4 - base for run in runs for row in run["rows"]})
    names = {}
    if places:
        text = subprocess.run(["addr2line", "-a", "-f", "-i", "-C", "-e", binary], text=True, capture_output=True,
                              input="".join(f"{p:#x}\n" for p in places)).stdout.splitlines()
        at, frames = None, []
        for line in [*text, "0x0"]:
            if re.fullmatch(r"0x[0-9a-f]+", line):
                if at is not None:
                    pairs = list(zip(frames[::2], frames[1::2]))
                    names[at] = [f"{re.sub(r'::h[0-9a-f]{16}$', '', f)} {'/'.join(w.split('/')[-3:])}" for f, w in pairs]
                at, frames = int(line, 16), []
            else:
                frames.append(line)
    with open(out / "atomics.md", "w") as report:
        for run in runs:
            print(f"\n## Q{run['query']}: {run['ms']:.1f} ms, {run['all']} operations\n", file=report)
            lines = collections.defaultdict(collections.Counter)
            for line, caller, count in run["rows"]:
                lines[line][caller - 4 - base] += count
            for line, callers in sorted(lines.items(), key=lambda t: -t[1].total())[:14]:
                print(f"- {callers.total()} on line {line:#x}", file=report)
                for caller, count in callers.most_common(5):
                    print(f"  - {count}: {' < '.join(names.get(caller, ['?'])[:6])[:420]}", file=report)
    json.dump({"runs": runs, "names": {str(k): v for k, v in names.items()}, "base": base}, open(out / "atomics.json", "w"))


if __name__ == "__main__":
    main()
