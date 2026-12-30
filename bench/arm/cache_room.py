#!/usr/bin/env python3
"""What the cache of decoded batches holds, finds and misses: cache_room.py OUT DATA_DIR NAME=BINARY..."""
import json, os, pathlib, random, shutil, statistics as st, subprocess, sys, tempfile, time, urllib.request
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import paired
import workloads

KEYS = {"held": "decoded_batches_bytes", "capacity": "decoded_batches_capacity_bytes", "hits": "decoded_batches_hits_total",
        "hit_bytes": "decoded_batches_hit_bytes_total", "misses": "decoded_batches_misses_total", "admitted": "decoded_batches_admitted_total"}


def stats(port):
    text = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=30).read().decode()
    found = {}
    for line in text.splitlines():
        for k, name in KEYS.items():
            if line.split("{")[0].split(" ")[0] == "lakeserve_parquet_" + name:
                found[k] = float(line.split()[-1])
    return found


def main():
    out, data = sys.argv[1], pathlib.Path(sys.argv[2]).resolve()
    arms = dict(a.split("=", 1) for a in sys.argv[3:])
    queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
    for f in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
        queries = [q.replace(f.format("EventTime"), f.format("CAST(EventTime AS TIMESTAMP)")) for q in queries]
    rng, result = random.Random(5), []
    for only in (None, 22, 20):
        for session in range(3 if only is None else 1):
            for name, binary in rng.sample(list(arms.items()), len(arms)):
                with tempfile.TemporaryDirectory() as home:
                    port = 26000
                    wrapper = pathlib.Path(home, "run")
                    wrapper.write_text(f'#!/bin/sh\nexec {os.path.abspath(binary)} "$@" --metrics-address 127.0.0.1:{port + 5}\n')
                    wrapper.chmod(0o755)
                    s = paired.Server(name, str(wrapper), home, port)
                    try:
                        cs = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
                        cs = ["date_from_unix_date(CAST(EventDate AS INT)) AS EventDate" if c == "EventDate" else c for c in cs]
                        s.prefix = f"WITH hits AS (SELECT {', '.join(cs)} FROM '{data}/*.parquet')\n"
                        order = range(len(queries)) if only is None else [only]
                        rows, before = [], stats(port + 5)
                        for turn, tries in [(0, 8 if only else 4)] + ([(r, 3) for r in (1, 2, 3)] if only is None else []):
                            for q in rng.sample(list(order), len(order)):
                                for t in range(tries):
                                    seconds = s.ask(queries[q])[0]
                                    now = stats(port + 5)
                                    rows.append([turn, q, t, seconds] + [now[k] - before[k] for k in ("hits", "misses", "admitted", "hit_bytes")] + [now["held"], now["capacity"]])
                                    before = now
                        result.append({"arm": name, "only": only, "session": session, "rows": rows})
                    finally:
                        s.process.terminate(); s.process.wait(60)
                show(result[-1])
    json.dump(result, open(out, "w"))


def show(r):
    rows = r["rows"]
    if r["only"] is not None:
        print(f"\n{r['arm']} q{r['only']} alone: try, ms, hits, misses, admitted, held MB")
        for x in rows:
            print("  %d %7.1f %6d %6d %6d %7.1f" % (x[2] + 1, 1e3 * x[3], x[4], x[5], x[6], x[8] / 1e6))
        return
    end = rows[-1]
    print(f"\n{r['arm']} session {r['session']}: held {end[8] / 1e6:.0f} of {end[9] / 1e6:.0f} MB; tries 2 and 3 of the rounds:")
    late = [x for x in rows if x[0] and x[2]]
    print("  all: hits %d misses %d admitted %d, hit MB %.0f" % (sum(x[4] for x in late), sum(x[5] for x in late), sum(x[6] for x in late), sum(x[7] for x in late) / 1e6))
    by = {q: [x for x in late if x[1] == q] for q in range(43)}
    for q in sorted(by, key=lambda q: -sum(x[5] for x in by[q]))[:8] + [20, 22]:
        v = by[q]
        print("  q%-2d %7.1f ms, hits %6.0f misses %6.0f admitted %5.0f" % (q, 1e3 * st.median(x[3] for x in v), *(st.mean(x[i] for x in v) for i in (4, 5, 6))))
    sys.stdout.flush()


main()
