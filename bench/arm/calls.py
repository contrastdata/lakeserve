#!/usr/bin/env python3
"""File calls of hot runs, by binary. Usage: calls.py DATA_DIR NAME=BINARY,... (QUERIES in the environment; needs bpftrace; from the repository root)"""
import os
import re
import subprocess
import sys
import threading
import time

import coldio

NAMES = ("openat", "preadv2", "pread64", "read", "fadvise64", "readahead", "io_uring_enter", "mmap", "munmap", "madvise")
PROGRAM = "\n".join(f"tracepoint:syscalls:sys_enter_{n} /pid == PID/ {{ @[\"{n}\"] = count(); }}" for n in NAMES)


def main():
    data, arms = os.path.abspath(sys.argv[1]), dict(a.split("=") for a in sys.argv[2].split(","))
    lines = [q.strip().rstrip(";") for q in coldio.workloads.clickbench() if q.strip()]
    print("| query | arm | runs traced | " + " | ".join(NAMES) + " |\n|" + "---|" * (len(NAMES) + 3))
    home = os.path.abspath("table")
    os.makedirs(home)
    server = coldio.Server(os.path.abspath(next(iter(arms.values()))), home, "4", False)
    coldio.ask(f"CREATE TABLE hits USING iceberg AS SELECT * FROM parquet.`{data}/*.parquet`")
    server.stop()
    for q in map(int, os.environ["QUERIES"].split()):
        for name, binary in arms.items():
            server = coldio.Server(os.path.abspath(binary), home, "4", False)
            for _ in range(20):
                coldio.ask(lines[q])
            done, stop = [0], threading.Event()

            def run():
                while not stop.is_set():
                    coldio.ask(lines[q])
                    done[0] += 1
            thread = threading.Thread(target=run, daemon=True)
            tracer = subprocess.Popen(["sudo", "bpftrace", "-e", PROGRAM.replace("PID", str(server.pid))], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            time.sleep(4)
            thread.start()
            time.sleep(4)
            stop.set()
            thread.join()
            coldio.sh("sudo pkill -INT bpftrace")
            text = tracer.communicate()[0]
            server.stop()
            n = dict(re.findall(r"@\[(\w+)\]: (\d+)", text))
            print(f"| {q} | {name} | {done[0]} | " + " | ".join(f"{int(n.get(c, 0)) / done[0]:.2f}" for c in NAMES) + " |", flush=True)
            if not n:
                print(text[-400:], flush=True)


if __name__ == "__main__":
    main()
