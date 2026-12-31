#!/usr/bin/env python3
"""Hot ClickBench queries on several binaries at once, in random order within each round.

Usage: paired.py SESSIONSxROUNDS OUT DATA_DIR NAME=BINARY...   (from the repository root)

The first two binaries are the baseline and its copy; every other one is compared with both. Every session starts fresh servers, in random order; the intervals draw sessions,
and rounds within them, since a process keeps the luck of its start.
"""

import hashlib
import http.client
import json
import math
import os
import pathlib
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import workloads  # noqa: E402


class Server:
    def __init__(self, name, binary, home, port, more=()):
        env = dict(os.environ, HOME=home, LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED="false",
                   LAKESERVE_PARQUET__BINARY_AS_STRING="true",
                   LAKESERVE_RUNTIME__TEMPORARY_FILES__PATHS=json.dumps([f"{home}/spill"]))
        self.name, self.port, self.prefix = name, port, ""
        self.log = open(f"{home}/log", "w")
        self.process = subprocess.Popen(
            [os.path.abspath(binary), "coordinator", "--address", f"127.0.0.1:{port + 1}",
             "--http-address", f"127.0.0.1:{port}", *more], env=env, cwd=home, stdout=self.log, stderr=self.log)
        for _ in range(300):
            try:
                self.connection = http.client.HTTPConnection("127.0.0.1", port, timeout=600)
                self.ask("SELECT 1")
                return
            except OSError:
                time.sleep(0.2)
        sys.exit(f"{name} did not answer: {open(f'{home}/log').read()[-2000:]}")

    def ask(self, sql):
        # A session of its own for each request, as LakeServe's ClickBench entry has it.
        body = {"sql": self.prefix + sql}
        started = time.perf_counter()
        try:
            self.connection.request("POST", "/v1/query", json.dumps(body))
            answer = self.connection.getresponse().read()
        except OSError:
            # While it starts, nothing is there to answer yet.
            if self.prefix:
                time.sleep(1)
                print(f"LOST {self.name}, exit code {self.process.poll()}, asked {sql[:200]}")
                print(open(self.log.name).read()[-3000:])
                subprocess.run("free -m; sudo dmesg | tail -15", shell=True)
                sys.stdout.flush()
            raise
        seconds = time.perf_counter() - started
        answer = json.loads(answer)
        if "error" in answer:
            raise RuntimeError(f"{self.name}: {answer['error'][:300]}")
        return seconds, answer


def main():
    sessions, rounds = map(int, sys.argv[1].split("x"))
    out, data = sys.argv[2], pathlib.Path(sys.argv[3]).resolve()
    arms = dict(a.split("=", 1) for a in sys.argv[4:])
    queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    # The files hold EventTime as a number of seconds, as LakeServe's ClickBench entry reads it.
    for function in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
        queries = [q.replace(function.format("EventTime"), function.format("CAST(EventTime AS TIMESTAMP)"))
                   for q in queries]
    # SQL: a file of other statements over the same table.
    if own := os.environ.get("SQL"):
        queries = [q.strip() for q in open(own).read().split(";") if q.strip()]
    # QUERIES: the numbers of the queries to time, all if none are given. The report has their places.
    if picked := os.environ.get("QUERIES", "").split():
        queries = [queries[int(q)] for q in picked]
        print("The rows of the table, in order, are queries", ", ".join(picked))
    times = {name: [[] for _ in queries] for name in arms}
    differ, rng = {}, random.Random(41)
    for session in range(sessions):
        found, peaks = one_session(arms, queries, data, rounds, rng, times)
        for q, seen in enumerate(found):
            first = seen[list(arms)[0]]
            other = [name for name, v in seen.items() if not v <= first]
            if other or len(first) > 1:
                differ.setdefault(q, []).append({"base": len(first), "other": other})
        print(f"session {session + 1}: peak RSS, MB: {peaks}", flush=True)
    json.dump({"sessions": sessions, "times": times, "differ": differ}, open(out, "w"))
    report(times, differ, sessions, rounds)


def one_session(arms, queries, data, rounds, rng, times):
    # ALONE: the arms' servers run one after the other, so that each has the machine's memory to itself.
    if os.environ.get("ALONE") and len(arms) > 1:
        found, peaks = [{} for _ in queries], {}
        for name, binary in rng.sample(list(arms.items()), len(arms)):
            seen, peak = one_session({name: binary}, queries, data, rounds, rng, times)
            peaks.update(peak)
            for q, v in enumerate(seen):
                found[q].update(v)
        return found, peaks
    servers = []
    with tempfile.TemporaryDirectory() as root:
        try:
            for i, (name, binary) in enumerate(rng.sample(list(arms.items()), len(arms))):
                home = f"{root}/{name}"
                os.mkdir(home)
                # A file of its own for each arm and session, all written in the same way.
                binary = shutil.copy(binary, f"{home}/lakeserve")
                servers.append(Server(name, binary, home, 26000 + 10 * i))
            for s in servers:
                columns = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
                columns = ["date_from_unix_date(CAST(EventDate AS INT)) AS EventDate" if c == "EventDate" else c
                           for c in columns]
                s.prefix = f"WITH hits AS (SELECT {', '.join(columns)} FROM '{data}/*.parquet')\n"
            found = answers(servers, queries, rng)
            for _ in range(rounds):
                for q in rng.sample(range(len(queries)), len(queries)):
                    for s in rng.sample(servers, len(servers)):
                        # TRIES: that many runs in a row, of which the best but the first counts, as in ClickBench.
                        tries = [s.ask(queries[q])[0] for _ in range(int(os.environ.get("TRIES", "1")))]
                        times[s.name][q].append(min(tries[1:] or tries))
            peaks = {s.name: next(int(x.split()[1]) // 1024 for x in open(f"/proc/{s.process.pid}/status")
                                  if x.startswith("VmHWM")) for s in servers}
        finally:
            for s in servers:
                s.process.terminate()
            for s in servers:
                s.process.wait(60)
    return found, peaks


def answers(servers, queries, rng):
    """Warms every query up with 4 runs; the hashes of each server's answers to each query."""
    found = []
    for sql in queries:
        seen = {}
        for s in rng.sample(servers, len(servers)):
            for _ in range(4):
                rows = sorted(json.dumps(r) for r in s.ask(sql)[1].get("rows", []))
                seen.setdefault(s.name, set()).add(hashlib.sha256("\n".join(rows).encode()).hexdigest())
        found.append(seen)
    return found


def report(times, differ, sessions, rounds):
    names = list(times)
    base, copy = names[0], names[1]
    n = len(times[base])

    def ratios(new, olds, picks):
        out = []
        for q in range(n):
            a = statistics.median(times[new][q][i] for i in picks)
            b = statistics.median(times[o][q][i] for o in olds for i in picks)
            out.append((0.01 + a) / (0.01 + b))
        return out

    def geomean(v):
        return math.exp(sum(map(math.log, v)) / len(v))

    def interval(new, olds, pick=lambda v: geomean(v)):
        rng = random.Random(7)
        draws = sorted(
            pick(ratios(new, olds, [s * rounds + i for s in rng.choices(range(sessions), k=sessions)
                                    for i in rng.choices(range(rounds), k=rounds)]))
            for _ in range(400))
        return pick(ratios(new, olds, range(sessions * rounds))), draws[10], draws[389]

    print(f"{n} queries, {sessions} sessions of {rounds} rounds, {os.cpu_count()} CPUs. Medians, geomean of ratios of (10 ms + time)\n")
    print("| | ratio | 95% |\n|---|---|---|")
    pairs = [(copy, [base])] + [(x, [base, copy]) for x in names[2:]]
    for new, olds in pairs:
        r, lo, hi = interval(new, olds)
        print(f"| {new}/{'+'.join(olds)} | {r:.3f} | {lo:.3f}..{hi:.3f} |")
    for new, olds in pairs:
        by = [geomean(ratios(new, olds, range(s * rounds, (s + 1) * rounds))) for s in range(sessions)]
        print(f"\n{new}/{'+'.join(olds)} by session: {', '.join(f'{x:.3f}' for x in by)}")
    slow = [(q, *(round(x, 3) for x in interval(new, olds, lambda v, q=q: v[q])))
            for new, olds in pairs[1:] for q in range(n)]
    print("\nslower, interval above 1:", [x for x in slow if x[2] > 1])
    print(f"\nanswers that differ from {base}'s, or within it: {json.dumps(differ)}\n")
    print("| Q | " + " | ".join(f"{x} ms" for x in names) + " | " + " | ".join(names[2:]) + " |")
    print("|---" * (1 + len(names) + len(names[2:])) + "|")
    single = {x: ratios(x, [base, copy], range(sessions * rounds)) for x in names[2:]}
    for q in range(n):
        ms = [f"{1000 * statistics.median(times[x][q]):.1f}" for x in names]
        print(f"| {q} | " + " | ".join(ms) + " | " + " | ".join(f"{single[x][q]:.3f}" for x in names[2:]) + " |")


if __name__ == "__main__":
    main()
