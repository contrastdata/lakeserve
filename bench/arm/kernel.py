#!/usr/bin/env python3
"""Counts what the kernel does for each hot ClickBench query: CPU time, page faults, switches and system calls.

Usage: kernel.py OUT.json DATA_DIR BINARY   (from the repository root; sudo and bpftrace for the system calls)
"""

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

RUNS = 5
SCRIPT = """
tracepoint:raw_syscalls:sys_enter /pid == PID/ { @calls[args.id] = count(); }
interval:ms:200 { if (@ready == 0) { @ready = 1; printf("ready\\n"); } }
END { print(@calls); clear(@calls); clear(@ready); }
"""


def usage(pid):
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    ticks = os.sysconf("SC_CLK_TCK") / 1000
    out = {"user": int(f[11]) / ticks, "sys": int(f[12]) / ticks, "minor": int(f[7]), "major": int(f[9])}
    waits = forced = 0
    for task in pathlib.Path(f"/proc/{pid}/task").iterdir():
        try:
            text = (task / "status").read_text()
        except OSError:
            continue
        waits += int(re.search(r"\nvoluntary_ctxt_switches:\s+(\d+)", text)[1])
        forced += int(re.search(r"\nnonvoluntary_ctxt_switches:\s+(\d+)", text)[1])
    return out | {"waits": waits, "forced": forced}


def main():
    out, data, binary = sys.argv[1], pathlib.Path(sys.argv[2]).resolve(), sys.argv[3]
    print("huge pages:", open("/sys/kernel/mm/transparent_hugepage/enabled").read().strip(), os.uname().release)
    queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    for function in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
        queries = [q.replace(function.format("EventTime"), function.format("CAST(EventTime AS TIMESTAMP)")) for q in queries]
    names = {}
    unistd = subprocess.run("echo '#include <sys/syscall.h>' | cpp -dM", shell=True, text=True, capture_output=True).stdout
    for name, value in re.findall(r"#define __NR_(\w+) (\d+)\n", unistd):
        names[int(value)] = name
    runs = []
    with tempfile.TemporaryDirectory() as home:
        s = Server("P", binary, home, 26000)
        columns = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
        columns = ["date_from_unix_date(CAST(EventDate AS INT)) AS EventDate" if c == "EventDate" else c for c in columns]
        s.prefix = f"WITH hits AS (SELECT {', '.join(columns)} FROM '{data}/*.parquet')\n"
        script = f"{home}/script.bt"
        open(script, "w").write(SCRIPT.replace("PID", str(s.process.pid)))
        print("| Q | ms | user ms | sys ms | faults | waits | forced | calls | most of them |")
        print("|---|---|---|---|---|---|---|---|---|")
        for q, sql in enumerate(queries):
            s.ask(sql)
            before = usage(s.process.pid)
            ms = [1000 * s.ask(sql)[0] for _ in range(RUNS)]
            after = usage(s.process.pid)
            row = {k: (after[k] - before[k]) / RUNS for k in before}
            trace = subprocess.Popen(["sudo", "bpftrace", script], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            seen = []
            for line in trace.stdout:
                seen.append(line)
                if line.startswith("ready"):
                    break
            else:
                sys.exit("bpftrace: " + "".join(seen)[-3000:])
            for _ in range(2):
                s.ask(sql)
            subprocess.run(["sudo", "pkill", "-INT", "-x", "bpftrace"], check=False)
            text = trace.stdout.read()
            trace.wait()
            calls = {names.get(int(a), a): int(b) / 2 for a, b in re.findall(r"@calls\[(\d+)\]: (\d+)", text)}
            runs.append({"query": q, "ms": statistics.median(ms), **row, "calls": calls})
            most = sorted(calls.items(), key=lambda t: -t[1])[:6]
            print(f"| {q} | {statistics.median(ms):.1f} | {row['user']:.0f} | {row['sys']:.0f} | {row['minor']:.0f} | "
                  f"{row['waits']:.0f} | {row['forced']:.0f} | {sum(calls.values()):.0f} | "
                  f"{', '.join(f'{k} {v:.0f}' for k, v in most)} |", flush=True)
            time.sleep(0.1)
        s.process.terminate()
        s.process.wait(60)
    json.dump(runs, open(out, "w"))


main()
