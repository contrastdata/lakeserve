"""Screens ways to compute Q9 on one server: screen.py ROUNDS DATA_DIR BINARY."""
import os
import pathlib
import random
import statistics
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from paired import Server  # noqa: E402

def forms(keys, where):
    each = ", ".join(keys)
    on = " AND ".join(f"h.{k} = t.{k}" for k in keys)
    mine = ", ".join(f"h.{k}" for k in keys)
    rest = "SUM(IsRefresh) AS r, AVG(ResolutionWidth) AS w"
    return {
        "planned": f"SELECT {each}, COUNT(*) AS c, {rest} FROM hits {where} GROUP BY {each} ORDER BY c DESC LIMIT 10",
        "counts alone": f"SELECT {each}, COUNT(*) AS c FROM hits {where} GROUP BY {each} ORDER BY c DESC LIMIT 10",
        "late": f"SELECT {mine}, COUNT(*) AS c, {rest} FROM hits h JOIN (SELECT {each}, COUNT(*) AS n FROM hits {where} GROUP BY {each} ORDER BY n DESC LIMIT 10) t ON {on} {where} GROUP BY {mine} ORDER BY c DESC LIMIT 10",
    }


SHAPES = {"Q30": (["SearchEngineID", "ClientIP"], "WHERE SearchPhrase <> ''"), "Q31": (["WatchID", "ClientIP"], "WHERE SearchPhrase <> ''"),
          "Q32": (["WatchID", "ClientIP"], "")}
QUERIES = {f"{q}: {form}": sql for q, shape in SHAPES.items() for form, sql in forms(*shape).items()}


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
        if name == "Q32: late":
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
