#!/usr/bin/env python3
"""ClickBench's cold time of several binaries: a start with nothing in the page cache, and the query's first run.

Usage: cold.py ROUNDS OUT DATA_DIR NAME=BINARY...   (from the repository root; needs sudo to drop the page cache)

Every round runs every query once on a fresh server of each arm, in random order. The first two binaries are the baseline and its copy.
"""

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

PORT = 26100


def ask(sql):
    connection = http.client.HTTPConnection("127.0.0.1", PORT, timeout=600)
    connection.request("POST", "/v1/query", json.dumps({"sql": sql}))
    answer = json.loads(connection.getresponse().read())
    if "error" in answer:
        raise RuntimeError(answer["error"][:300])
    return answer


def faults(process):
    # Those of the server itself: comm may hold spaces, but no closing bracket after it.
    fields = open(f"/proc/{process.pid}/stat").read().rsplit(")", 1)[1].split()
    return int(fields[9])


def run(binary, home, prefix, sql):
    """The seconds of the start and of the first run, and the page faults of the latter that read the disk."""
    env = dict(os.environ, HOME=home, LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED="false",
               LAKESERVE_PARQUET__BINARY_AS_STRING="true",
               LAKESERVE_RUNTIME__TEMPORARY_FILES__PATHS=json.dumps([f"{home}/spill"]))
    subprocess.run("sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null", shell=True, check=True)
    if "cached" in home:
        subprocess.run(["cat", binary], stdout=subprocess.DEVNULL, check=True)
    with open(f"{home}/log", "w") as log:
        begun = time.perf_counter()
        process = subprocess.Popen([binary, "coordinator", "--address", f"127.0.0.1:{PORT + 1}",
                                    "--http-address", f"127.0.0.1:{PORT}"], env=env, cwd=home, stdout=log, stderr=log)
        try:
            while True:
                try:
                    ask("SELECT 1")
                    break
                except OSError:
                    if process.poll() is not None or time.perf_counter() - begun > 60:
                        sys.exit(f"no answer: {open(f'{home}/log').read()[-2000:]}")
                    time.sleep(0.005)
            ready = time.perf_counter()
            if "wait" in home:
                time.sleep(0.6)
            before, started = faults(process), time.perf_counter()
            ask(prefix + sql)
            return ready - begun, time.perf_counter() - started, faults(process) - before
        finally:
            process.terminate()
            process.wait(60)


def main():
    rounds, out, data = int(sys.argv[1]), sys.argv[2], pathlib.Path(sys.argv[3]).resolve()
    arms = dict(a.split("=", 1) for a in sys.argv[4:])
    queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    for function in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
        queries = [q.replace(function.format("EventTime"), function.format("CAST(EventTime AS TIMESTAMP)"))
                   for q in queries]
    # QUERIES: the numbers of the queries to run, all if none are given.
    if picked := os.environ.get("QUERIES", "").split():
        queries = [queries[int(q)] for q in picked]
    rng, seen = random.Random(43), {name: [[] for _ in queries] for name in arms}
    prefix = open(sys.argv[0].replace("cold.py", "hits_columns.txt")).read().strip().format(data=data) + "\n"
    with tempfile.TemporaryDirectory(dir=".") as root:
        root = os.path.abspath(root)
        for r in range(rounds):
            # Files of their own, written anew, so that no arm keeps a lucky place on the disk.
            for name, binary in rng.sample(list(arms.items()), len(arms)):
                os.makedirs(f"{root}/{name}", exist_ok=True)
                pathlib.Path(f"{root}/{name}/lakeserve").unlink(missing_ok=True)
                shutil.copy(binary, f"{root}/{name}/lakeserve")
            for q in rng.sample(range(len(queries)), len(queries)):
                for name in rng.sample(list(arms), len(arms)):
                    seen[name][q].append(run(f"{root}/{name}/lakeserve", f"{root}/{name}", prefix, queries[q]))
            print(f"round {r + 1}: median start, s: " + ", ".join(
                f"{n} {statistics.median(v[r][0] for v in seen[n]):.3f}" for n in arms), flush=True)
    json.dump({"rounds": rounds, "seen": seen}, open(out, "w"))
    base = list(arms)[:2]

    def score(name, pick, value):
        logs = []
        for q in range(len(queries)):
            pooled = [value(seen[b][q][r]) for b in (base if name != base[1] else base[:1]) for r in pick]
            logs.append(math.log((.01 + statistics.median(value(seen[name][q][r]) for r in pick))
                                 / (.01 + statistics.median(pooled))))
        return math.exp(statistics.mean(logs))

    for i, q in enumerate(picked):
        print(f"q{q}: " + ", ".join(f"{n} {statistics.median(x[1] for x in seen[n][i]) * 1e3:.1f} ms "
                                    f"{statistics.median(x[2] for x in seen[n][i]):.0f} faults" for n in arms))
    for what, value in (("start + first run", lambda x: x[0] + x[1]), ("start", lambda x: x[0]), ("first run", lambda x: x[1])):
        for name in list(arms)[1:]:
            drawn = sorted(score(name, [rng.randrange(rounds) for _ in range(rounds)], value) for _ in range(1000))
            print(f"{what}: {name} {score(name, range(rounds), value):.3f} ({drawn[25]:.3f}..{drawn[974]:.3f}), median "
                  f"{statistics.median(value(x) for q in seen[name] for x in q):.3f} s, of {base[0]} "
                  f"{statistics.median(value(x) for q in seen[base[0]] for x in q):.3f} s")


if __name__ == "__main__":
    main()
