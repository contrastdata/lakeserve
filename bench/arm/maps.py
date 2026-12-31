#!/usr/bin/env python3
"""Memory mapping calls of hot runs. Usage: maps.py DATA_DIR BINARY SLOTS,... (QUERIES in the environment; needs bpftrace; from the repository root)"""
import os
import re
import subprocess
import sys
import threading
import time

import coldio

PROGRAM = """
tracepoint:syscalls:sys_enter_mmap, tracepoint:syscalls:sys_enter_munmap, tracepoint:syscalls:sys_enter_mremap, tracepoint:syscalls:sys_enter_madvise,
tracepoint:syscalls:sys_enter_mincore, tracepoint:syscalls:sys_enter_futex /pid == %s/ { @at[tid] = nsecs; }
tracepoint:syscalls:sys_exit_mmap /@at[tid]/ { @n["mmap"] = count(); @us["mmap"] = sum((nsecs - @at[tid]) / 1000); delete(@at[tid]); }
tracepoint:syscalls:sys_exit_munmap /@at[tid]/ { @n["munmap"] = count(); @us["munmap"] = sum((nsecs - @at[tid]) / 1000); delete(@at[tid]); }
tracepoint:syscalls:sys_exit_mremap /@at[tid]/ { @n["mremap"] = count(); @us["mremap"] = sum((nsecs - @at[tid]) / 1000); delete(@at[tid]); }
tracepoint:syscalls:sys_exit_madvise /@at[tid]/ { @n["madvise"] = count(); @us["madvise"] = sum((nsecs - @at[tid]) / 1000); delete(@at[tid]); }
tracepoint:syscalls:sys_exit_mincore /@at[tid]/ { @n["mincore"] = count(); @us["mincore"] = sum((nsecs - @at[tid]) / 1000); delete(@at[tid]); }
tracepoint:syscalls:sys_exit_futex /@at[tid]/ { @n["futex"] = count(); delete(@at[tid]); }
END { clear(@at); }
"""


def main():
    data, binary, plans = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2]), sys.argv[3].split(",")
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    home = os.path.abspath("table")
    if not os.path.exists(home):
        os.makedirs(home)
        server = coldio.Server(binary, home, "4", False)
        columns = "timestamp_seconds(EventTime) AS EventTime, CounterID, ClientIP, RegionID, UserID, URL, Title, Referer, WatchID, IsRefresh, ResolutionWidth, AdvEngineID, SearchEngineID, SearchPhrase, MobilePhone, MobilePhoneModel"
        coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`")
        server.stop()
        coldio.sh(f"rm -rf {data}")
    for p in plans:
        print(f"\n{p} slots, a hot run: ms, minor faults, user ms, system ms, then calls (ms in them, over all threads)", flush=True)
        for q in map(int, os.environ["QUERIES"].split()):
            server = coldio.Server(binary, home, p, False)
            for _ in range(4):
                coldio.ask(lines[q])
            done, stop = [0], threading.Event()

            def run():
                while not stop.is_set():
                    coldio.ask(lines[q])
                    done[0] += 1
            thread = threading.Thread(target=run, daemon=True)
            thread.start()
            tracer = subprocess.Popen(["sudo", "bpftrace", "-e", PROGRAM % server.pid], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            time.sleep(5)
            a, n, begun = coldio.gauges(server.pid), done[0], time.perf_counter()
            time.sleep(5)
            took, b, runs = time.perf_counter() - begun, coldio.gauges(server.pid), max(1, done[0] - n)
            whole = done[0]
            coldio.sh("sudo pkill -INT bpftrace")
            text = tracer.communicate()[0]
            stop.set()
            thread.join()
            server.stop()
            # The tracer starts within a second or two: its own calls to SELECT are not in it, so scale by the runs of its time.
            calls = dict(re.findall(r"@n\[(\w+)\]: (\d+)", text))
            us = dict(re.findall(r"@us\[(\w+)\]: (\d+)", text))
            print(f"q{q}: {1000 * took / runs:.0f}, {(b[3] - a[3]) / runs:.0f}, {(b[4] - a[4]) / runs:.0f}, {(b[5] - a[5]) / runs:.0f} | runs in all {whole} | "
                  + ", ".join(f"{k} {int(v) / whole:.0f} ({int(us.get(k, 0)) / 1000 / whole:.1f})" for k, v in sorted(calls.items())), flush=True)
            if not calls:
                print(text[-600:], flush=True)


if __name__ == "__main__":
    main()
