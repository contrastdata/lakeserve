"""Screens ways to compute Q9 on one server: screen.py ROUNDS DATA_DIR BINARY."""
import os
import pathlib
import random
import statistics
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from paired import Server  # noqa: E402

PAIRS = """SELECT RegionID, SUM(s) AS s, SUM(c) AS c, SUM(r) / SUM(c) AS w, COUNT(UserID) AS u FROM (
  SELECT RegionID, UserID, SUM(AdvEngineID) AS s, COUNT(*) AS c, SUM(ResolutionWidth) AS r FROM hits GROUP BY RegionID, UserID)
GROUP BY RegionID ORDER BY c DESC LIMIT 10"""
APART = """SELECT RegionID, SUM(s) AS s, SUM(c) AS c, SUM(r) / SUM(c) AS w, SUM(u) AS u FROM (
  SELECT RegionID, SUM(AdvEngineID) AS s, COUNT(*) AS c, SUM(ResolutionWidth) AS r, CAST(0 AS BIGINT) AS u FROM hits GROUP BY RegionID
  UNION ALL
  SELECT RegionID, CAST(0 AS BIGINT), CAST(0 AS BIGINT), CAST(0 AS BIGINT), COUNT(UserID) FROM (SELECT RegionID, UserID FROM hits GROUP BY RegionID, UserID) GROUP BY RegionID)
GROUP BY RegionID ORDER BY c DESC LIMIT 10"""
KEYS = """SELECT RegionID, COUNT(UserID) AS u FROM (SELECT RegionID, UserID FROM hits GROUP BY RegionID, UserID)
GROUP BY RegionID ORDER BY u DESC LIMIT 10"""
SUMS = """SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth) FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10"""
Q9 = """SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10"""
QUERIES = {"Q9 as planned here": Q9, "pairs carry the sums (official plan)": PAIRS, "sums apart, united": APART,
           "pairs alone (Q8)": KEYS, "sums alone": SUMS}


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
        print(name, rows[:3])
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
