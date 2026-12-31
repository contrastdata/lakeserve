#!/usr/bin/env python3
"""What first runs read from the disk, over a table that many or few writers loaded.

Usage: coldio.py OUT DATA_DIR NAME=BINARY,... LAYOUTS PLANS ROUNDS    (needs sudo and systemd; from the repository root)

LAYOUTS and PLANS are comma-separated numbers of slots: those of the load, and those of the reads. The server that reads runs under a
limit of 250 MB/s and 3,000 reads a second, as a 500 GB gp2 volume has. QUERIES are the numbers of the queries.
"""

import http.client
import json
import math
import os
import pathlib
import random
import statistics
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import workloads  # noqa: E402

HTTP = 15080


def sh(command):
    return subprocess.run(command, shell=True, check=True, capture_output=True, text=True).stdout.strip()


def ask(sql, timeout=1800):
    connection = http.client.HTTPConnection("127.0.0.1", HTTP, timeout=timeout)
    connection.request("POST", "/v1/query", json.dumps({"sql": sql}))
    answer = json.loads(connection.getresponse().read())
    if "error" in answer:
        raise RuntimeError(str(answer["error"])[:600])
    return answer


DEVICE = sh("lsblk -no PKNAME $(findmnt -no SOURCE -T .) | head -1") or os.path.basename(sh("findmnt -no SOURCE -T ."))


def disk():
    for line in open("/proc/diskstats"):
        f = line.split()
        if f[2] == DEVICE:
            return [int(f[3]), int(f[4]), int(f[5]) / 2048, int(f[6]), int(f[12])]
    raise SystemExit(f"no device {DEVICE}")


GAUGES = ("RssAnon", "RssFile", "VmHWM", "minor faults", "user ms", "system ms")


def gauges(pid):
    status = dict(x.split(":", 1) for x in open(f"/proc/{pid}/status").read().splitlines() if ":" in x)
    stat = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return [*(int(status[g].split()[0]) / 1024 for g in GAUGES[:3]), int(stat[7]), 10 * int(stat[11]), 10 * int(stat[12])]


class Server:
    def __init__(self, binary, home, slots, limited, **more):
        self.log = f"{home}/log"
        env = {"HOME": home, "LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED": "false", "LAKESERVE_PARQUET__BINARY_AS_STRING": "true",
               "LAKESERVE_EXECUTION__DEFAULT_PARALLELISM": slots, "LAKESERVE_MAINTENANCE__ENABLED": "false",
               **({"TOKIO_WORKER_THREADS": t} if limited and (t := os.environ.get("THREADS")) else {}), **more}
        limits = ["-p", f"IOReadBandwidthMax=/dev/{DEVICE} 250M", "-p", f"IOReadIOPSMax=/dev/{DEVICE} 3000"] if limited else []
        subprocess.run(["sudo", "systemd-run", "-q", "--unit=ls", "--collect", f"--uid={os.getuid()}", "-p", "LimitNOFILE=1000000",
                        "-p", f"StandardOutput=append:{self.log}", "-p", f"StandardError=append:{self.log}", *limits,
                        *(x for k, v in env.items() for x in ("-E", f"{k}={v}")), binary, "start", "--data-dir", f"{home}/data"], check=True)
        begun = time.time()
        while True:
            try:
                ask("SELECT 1")
                break
            except OSError:
                if time.time() - begun > 90:
                    raise SystemExit("no answer: " + open(self.log).read()[-3000:])
                time.sleep(.02)
        self.pid = sh("systemctl show -p MainPID --value ls")

    def stop(self):
        subprocess.run(["sudo", "systemctl", "stop", "ls"], check=False)
        while sh("systemctl is-active ls || true") not in ("inactive", "failed"):
            time.sleep(.05)


def copied(layout):
    """A fresh copy of a loaded table, which maintenance may change, where it was loaded, as its metadata holds paths:
    data files are linked, the rest copied."""
    home = os.path.abspath(layout)
    sh(f"[ -e {home}.loaded ] || {{ mv {home} {home}.loaded; sudo chown -R $(id -u) {home}.loaded; }}; rm -rf {home}; cp -al {home}.loaded {home}")
    sh(f"cd {home} && find . -type f ! -name '*.parquet' -print0 | xargs -0 -I@ sh -c 'cp -p \"$1\" \"$1.tmp\" && mv -f \"$1.tmp\" \"$1\"' _ @")
    return home


def data_files(home):
    return sum(1 for _ in pathlib.Path(home).rglob("*.parquet"))


def main():
    out, data, binary = sys.argv[1], os.path.abspath(sys.argv[2]), None
    layouts, plans, rounds = sys.argv[4].split(","), sys.argv[5].split(","), int(sys.argv[6])
    arms = {n: os.path.abspath(b) for n, b in (a.split("=") for a in sys.argv[3].split(","))}
    binary = next(iter(arms.values()))
    # MORE: "NAME:KEY=value NAME:KEY=value", settings of the server for one arm.
    more = {}
    for m in os.environ.get("MORE", "").split():
        name, _, pair = m.partition(":")
        more.setdefault(name, {}).update([pair.split("=", 1)])
    assert set(more) <= set(arms), more
    lines = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    queries = [int(q) for q in os.environ["QUERIES"].split()]
    print("device", DEVICE, sh(f"cat /sys/block/{DEVICE}/queue/read_ahead_kb /sys/block/{DEVICE}/queue/max_sectors_kb").split(), flush=True)
    sh(f"echo 128 | sudo tee /sys/block/{DEVICE}/queue/read_ahead_kb")
    sh(f"echo 256 | sudo tee /sys/block/{DEVICE}/queue/max_sectors_kb")  # as EBS volumes
    # The columns that the queries read, as 192 writers of all 105 take more memory than the runner has.
    columns = ("WatchID, Title, timestamp_seconds(EventTime) AS EventTime, CounterID, ClientIP, RegionID, UserID, URL, Referer, "
               "IsRefresh, ResolutionWidth, AdvEngineID, SearchEngineID, SearchPhrase, MobilePhone, MobilePhoneModel")
    if os.environ.get("ALL_COLUMNS"):
        home = os.path.abspath("names")
        os.makedirs(home)
        server = Server(binary, home, "4", False)
        kinds = {"EventTime": "timestamp_seconds(EventTime) AS EventTime", "EventDate": "date_add(DATE '1970-01-01', CAST(EventDate AS INT)) AS EventDate"}
        columns = ", ".join(kinds.get(c["name"], c["name"]) for c in ask(f"SELECT * FROM parquet.`{data}/*.parquet` LIMIT 1")["columns"])
        server.stop()
    load = f"CREATE TABLE hits USING iceberg AS SELECT {columns} FROM parquet.`{data}/*.parquet`"
    for slots in layouts:
        home = os.path.abspath(f"layout{slots}")
        os.makedirs(home)
        server, begun = Server(binary, home, slots, False), time.time()
        ask(load)
        print(f"layout {slots}: loaded in {time.time() - begun:.0f} s", flush=True)
        server.stop()
        sizes = sorted(p.stat().st_size for p in pathlib.Path(home).rglob("*.parquet"))
        print(f"  {len(sizes)} files, {sum(sizes) / 1e9:.2f} GB, smallest {sizes[0]}, median {sizes[len(sizes) // 2]}, largest {sizes[-1]}", flush=True)
    sh(f"rm -rf {data}; sync")
    held = {}
    seen, written, maintained = {}, {}, os.environ.get("MAINTAINED", "").split()
    for r in range(rounds):
        cases = [(l, p, q, n) for l in layouts for p in plans for q in queries for n in arms]
        for l, p, q, n in random.Random(r).sample(cases, len(cases)):
            home = copied(f"layout{l}") if maintained else os.path.abspath(f"layout{l}")
            before = data_files(home)
            sh("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches")
            server = Server(arms[n], home, p, True, **more.get(n, {}), **({"LAKESERVE_MAINTENANCE__ENABLED": "true"} if n in maintained else {}))
            time.sleep(1)
            tries = []
            tracer = None
            if r == 0 and os.environ.get("TRACE"):
                tracer = subprocess.Popen(["sudo", "bpftrace", "-e", "tracepoint:block:block_rq_issue { @kb[comm] = hist(args.bytes / 1024); @reads[comm] = count(); }"],
                                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
                time.sleep(4)
            for _ in range(3):
                if tracer and tries:
                    sh("sudo pkill -INT bpftrace")
                    print(f"trace {l} {p} {q} {n}\n" + tracer.communicate()[0], flush=True)
                    tracer = None
                a, begun = disk(), time.perf_counter()
                ask(lines[q].replace("SELECT *", "SELECT URL, EventTime"))
                took, b = time.perf_counter() - begun, disk()
                tries.append([took, *(y - x for x, y in zip(a, b))])
                if os.environ.get("GAUGES"):
                    held.setdefault(f"{l} {p} {q} {n}", [[], [], []])[len(tries) - 1].append(gauges(server.pid))
            seen.setdefault(f"{l} {p} {q} {n}", []).append(tries)
            server.stop()
            written.setdefault(n, []).append(data_files(home) - before)
        print(f"round {r + 1} done", flush=True)
        json.dump(seen, open(out, "w"))
    print("\n| query | layout | plan | arm | first s | reads | merged | MB | kB a read | second s | MB | third s | MB |\n|" + "---|" * 13)
    for q in queries:
        for l in layouts:
            for p in plans:
                for n in arms:
                    t = seen[f"{l} {p} {q} {n}"]
                    m = [[statistics.median(x[i][k] for x in t) for k in range(6)] for i in range(3)]
                    print(f"| {q} | {l} | {p} | {n} | {m[0][0]:.3f} | {m[0][1]:.0f} | {m[0][2]:.0f} | {m[0][3]:.0f} | {m[0][3] * 1024 / max(1, m[0][1]):.0f} "
                          f"| {m[1][0]:.3f} | {m[1][3]:.1f} | {m[2][0]:.3f} | {m[2][3]:.1f} |")
    print("\nfiles written by maintenance per server, mean:", {n: statistics.mean(w) for n, w in written.items()})
    for n in maintained:
        home = copied(f"layout{layouts[0]}")
        server, counts = Server(arms[n], home, plans[0], True, LAKESERVE_MAINTENANCE__ENABLED="true"), []
        for _ in range(8):
            counts.append(data_files(home))
            time.sleep(25)
        server.stop()
        print(f"{n} left alone, data files every 25 s: {counts}", flush=True)
    for case, runs in held.items():
        for i, values in enumerate(runs):
            print(f"{case} after run {i + 1}:", ", ".join(f"{g} {statistics.median(v):.0f}" for g, v in zip(GAUGES, zip(*values))))
    base = next(iter(arms))
    for p in plans:
        for l in layouts:
            for n in list(arms)[1:]:
                for i, what in ((0, "first"), (2, "third")):
                    r = [math.log((.01 + statistics.median(x[i][0] for x in seen[f"{l} {p} {q} {n}"]))
                                  / (.01 + statistics.median(x[i][0] for x in seen[f"{l} {p} {q} {base}"]))) for q in queries]
                    print(f"layout {l}, plan {p}, {what} run: {n} / {base} = {math.exp(statistics.mean(r)):.3f}")


if __name__ == "__main__":
    main()
