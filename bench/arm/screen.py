"""Screens ways to compute Q9 on one server: screen.py ROUNDS DATA_DIR BINARY."""
import os
import pathlib
import random
import statistics
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from paired import Server  # noqa: E402

def forms(key):
    order = "ORDER BY c DESC, u DESC LIMIT 10"
    sums = "SUM(AdvEngineID) AS s, COUNT(*) AS c, SUM(ResolutionWidth) AS r"
    pairs = f"(SELECT {key}, COUNT(UserID) AS u FROM (SELECT {key}, UserID FROM hits GROUP BY {key}, UserID) GROUP BY {key})"
    return {
        "planned": f"SELECT {key}, SUM(AdvEngineID) AS s, COUNT(*) AS c, AVG(ResolutionWidth) AS w, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY {key} {order}",
        "pairs carry": f"SELECT {key}, SUM(s) AS s, SUM(c) AS c, SUM(r) / SUM(c) AS w, COUNT(UserID) AS u FROM (SELECT {key}, UserID, {sums} FROM hits GROUP BY {key}, UserID) GROUP BY {key} {order}",
        "union": f"SELECT {key}, SUM(s) AS s, SUM(c) AS c, SUM(r) / SUM(c) AS w, SUM(u) AS u FROM (SELECT {key}, {sums}, CAST(0 AS BIGINT) AS u FROM hits GROUP BY {key} UNION ALL SELECT {key}, CAST(0 AS BIGINT), CAST(0 AS BIGINT), CAST(0 AS BIGINT), u FROM {pairs}) GROUP BY {key} {order}",
        "join": f"SELECT a.{key}, s, c, r / c AS w, u FROM (SELECT {key}, {sums} FROM hits GROUP BY {key}) a JOIN {pairs} b ON a.{key} <=> b.{key} {order}",
    }


QUERIES = {f"{key}: {form}": sql for key in ("RegionID", "CounterID", "SearchPhrase", "ClientIP") for form, sql in forms(key).items()}


def cpu(pid):
    fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


rounds, data, binary = int(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve(), sys.argv[3]
with tempfile.TemporaryDirectory() as home:
    s = Server("BASE", binary, home, 26000)
    columns = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
    s.prefix = f"WITH hits AS (SELECT {', '.join(columns)} FROM '{data}/*.parquet')\n"
    for name, sql in QUERIES.items():
        for _ in range(5):
            rows = s.ask(sql)[1]["rows"]
        print(name, rows[:2])
        if name.startswith("RegionID"):
            view, s.prefix = s.prefix, "EXPLAIN " + s.prefix
            print("\n".join(r[-1] for r in s.ask(sql)[1]["rows"]))
            s.prefix = view
    wall, used = {n: [] for n in QUERIES}, {n: 0.0 for n in QUERIES}
    for _ in range(rounds):
        for name in random.sample(list(QUERIES), len(QUERIES)):
            before = cpu(s.process.pid)
            wall[name].append(s.ask(QUERIES[name])[0])
            used[name] += cpu(s.process.pid) - before
    print("\n| | wall ms, median | CPU ms, mean |\n|---|---|---|")
    for name in QUERIES:
        print(f"| {name} | {1000 * statistics.median(wall[name]):.1f} | {1000 * used[name] / rounds:.0f} |")
    s.process.terminate()
    s.process.wait(60)
