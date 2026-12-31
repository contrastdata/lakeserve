#!/usr/bin/env python3
"""Hot TPC-H or TPC-DS queries over Parquet files on several binaries, one server at a time.

Usage: tpc.py h|ds SESSIONSxROUNDS OUT DATA_DIR NAME=BINARY...   (from the repository root)

DATA_DIR/TABLE/*.parquet are the tables, read through temporary views. TPCDS names the directory of its 99 queries.
WORKERS starts that many workers on this machine beside the coordinator, all with the same settings.
The first two binaries are the baseline and its copy. A query that fails counts as such, with its message for an answer.
"""

import hashlib
import http.client
import json
import math
import os
import pathlib
import random
import secrets
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import workloads  # noqa: E402
from paired import Server  # noqa: E402


def ask(server, sql, session=None):
    body = {"sql": sql} | ({"session": session} if session else {})
    started = time.perf_counter()
    server.connection.request("POST", "/v1/query", json.dumps(body))
    answer = json.loads(server.connection.getresponse().read())
    return time.perf_counter() - started, answer


def cluster(name, binary, home, count):
    """A coordinator, and `count` workers if any; the processes, the coordinator's first."""
    if not count:
        s = Server(name, binary, home, 26000)
        return s, [s.process]
    secret = pathlib.Path(home) / "secret"
    secret.write_text(secrets.token_hex(32))
    secret.chmod(0o600)
    s = Server(name, binary, home, 26000, ["--mesh-address", "127.0.0.1:26010", "--mesh-secret-file", str(secret)])
    processes = [s.process]
    for i in range(count):
        spill = json.dumps([f"{home}/spill{i}"])
        env = dict(os.environ, HOME=home, LAKESERVE_PARQUET__BINARY_AS_STRING="true",
                   LAKESERVE_RUNTIME__TEMPORARY_FILES__PATHS=spill, RUST_LOG="info,lakeserve_distributed=debug")
        log = open(f"{home}/worker{i}", "w")
        processes.append(subprocess.Popen(
            [binary, "worker", "--coordinator", "127.0.0.1:26010", "--mesh-secret-file", str(secret), "--id", f"w{i}",
             "--mesh-address", f"127.0.0.1:{26020 + i}"], env=env, cwd=home, stdout=log, stderr=log))
    for _ in range(300):
        if all("registered with the coordinator" in open(f"{home}/worker{i}").read() for i in range(count)):
            return s, processes
        time.sleep(0.1)
    sys.exit(f"{name}: the workers did not register: {open(s.log.name).read()[-2000:]} {open(f'{home}/worker0').read()[-2000:]}")


def digest(answer):
    """The rows in any order; numbers to 9 digits, since the order of addition changes the last ones of a float."""
    if "error" in answer:
        return "ERROR " + str(answer["error"])[:160]

    def value(v):
        try:
            return f"{float(v):.9g}"
        except (TypeError, ValueError):
            return json.dumps(v)

    rows = sorted("|".join(map(value, row)) for row in answer.get("rows", []))
    return f"{len(rows)} rows " + hashlib.sha256("\n".join(rows).encode()).hexdigest()[:12]


def main():
    kind, (sessions, rounds) = sys.argv[1], map(int, sys.argv[2].split("x"))
    out, data = sys.argv[3], pathlib.Path(sys.argv[4]).resolve()
    arms = dict(a.split("=", 1) for a in sys.argv[5:])
    if kind == "h":
        scale = os.environ.get("SCALE", "10")
        queries = [(str(n), sql) for n, sql in workloads.tpch("{}", f"sf{scale}")]
    else:
        queries = [q for n in range(1, 100) for q in workloads.tpcds(os.environ["TPCDS"], n)]
    if picked := os.environ.get("QUERIES", "").split():
        queries = [(q, sql) for q, sql in queries if q in picked]
    tables = sorted(p.name for p in data.iterdir() if p.is_dir())
    times = {name: {q: [] for q, _ in queries} for name in arms}
    found = {name: {q: set() for q, _ in queries} for name in arms}
    peaks, rng = {name: [] for name in arms}, random.Random(41)
    for number in range(sessions):
        for name, binary in rng.sample(list(arms.items()), len(arms)):
            with tempfile.TemporaryDirectory() as home:
                s, processes = cluster(name, shutil.copy(binary, f"{home}/lakeserve"), home, int(os.environ.get("WORKERS", "0")))
                try:
                    session = ask(s, "SELECT 1")[1]["session"]
                    for t in tables:
                        answer = ask(s, f"CREATE OR REPLACE TEMPORARY VIEW {t} AS SELECT * FROM parquet.`{data}/{t}`", session)[1]
                        if "error" in answer:
                            sys.exit(f"{t}: {answer}")
                    # The first pass warms up and is not timed.
                    for r in range(rounds + 1):
                        for q, sql in rng.sample(queries, len(queries)):
                            seconds, answer = ask(s, sql, session)
                            found[name][q].add(digest(answer))
                            if r:
                                times[name][q].append(seconds if "error" not in answer else None)
                    peaks[name].append(sum(int(x.split()[1]) // 1024 for p in processes for x in open(f"/proc/{p.pid}/status")
                                           if x.startswith("VmHWM")))
                    for log in sorted(pathlib.Path(home).glob("worker*")) if number == 0 else ():
                        text = log.read_text()
                        print(name, log.name, "log lines:", text.count("\n"), "exchanges written:", text.count(" inputs in "))
                except (OSError, http.client.HTTPException) as e:
                    print(f"LOST {name}: {e!r}, exit code {s.process.poll()}")
                    print(open(s.log.name).read()[-3000:], flush=True)
                    raise
                finally:
                    for p in processes:
                        p.terminate()
                    for p in processes:
                        p.wait(60)
        print(f"session {number + 1}: peak RSS, MB: { {n: p[-1] for n, p in peaks.items()} }", flush=True)
    json.dump({"sessions": sessions, "rounds": rounds, "times": times, "peaks": peaks,
               "found": {n: {q: sorted(v) for q, v in f.items()} for n, f in found.items()}}, open(out, "w"))
    report(times, found, sessions, rounds)


def report(times, found, sessions, rounds):
    names = list(times)
    whole = [q for q in times[names[0]] if all(None not in times[n][q] for n in names)]
    print("failed (runs per arm):", {q: {n: times[n][q].count(None) for n in names} for q in times[names[0]] if q not in whole})
    for q in whole:
        if len(set().union(*(found[n][q] for n in names))) > 1:
            print(f"answers of q{q}:", {n: sorted(found[n][q]) for n in names})

    def ratio(new, olds, q, picks):
        a, b = (statistics.median(times[n][q][i] for n in group for i in picks) for group in ([new], olds))
        return (0.01 + a) / (0.01 + b)

    def over(new, olds, qs, picks):
        return math.exp(statistics.fmean(math.log(ratio(new, olds, q, picks)) for q in qs))

    def interval(new, olds, qs):
        rng = random.Random(7)
        draws = sorted(over(new, olds, qs, [s * rounds + i for s in rng.choices(range(sessions), k=sessions)
                                            for i in rng.choices(range(rounds), k=rounds)]) for _ in range(200))
        return over(new, olds, qs, range(sessions * rounds)), draws[5], draws[194]

    pairs = [(names[1], names[:1])] + [(n, names[:2]) for n in names[2:]]
    for new, olds in pairs:
        r, lo, hi = interval(new, olds, whole)
        totals = [sum(statistics.median(times[n][q]) for q in whole) for n in (new, olds[0])]
        print(f"{new}/{'+'.join(olds)}: {r:.3f} ({lo:.3f}..{hi:.3f}), total {totals[0]:.2f} s to {totals[1]:.2f} s")
    print("| q | " + " | ".join(f"{n} ms" for n in names) + " | " + " | ".join(f"{n} (95%)" for n, _ in pairs) + " |")
    print("|---" * (1 + len(names) + len(pairs)) + "|")
    for q in whole:
        cells = ["{:.3f} ({:.3f}..{:.3f})".format(*interval(n, olds, [q])) for n, olds in pairs]
        print(f"| {q} | " + " | ".join(f"{1000 * statistics.median(times[n][q]):.1f}" for n in names) + " | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
