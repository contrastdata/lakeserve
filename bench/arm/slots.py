"""CPU and wall time of the hot queries by slots, on one binary: slots.py ROUNDS DATA_DIR BINARY SLOTS..."""
import json
import os
import pathlib
import random
import statistics
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from paired import Server, workloads  # noqa: E402


def cpu(pid):
    fields = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return int(fields[11]) / 100, int(fields[12]) / 100


rounds, data, binary = int(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve(), sys.argv[3]
queries = [q.strip().rstrip(";") for q in workloads.clickbench() if q.strip()]
for function in ("extract(minute FROM {})", "DATE_TRUNC('minute', {})"):
    queries = [q.replace(function.format("EventTime"), function.format("CAST(EventTime AS TIMESTAMP)")) for q in queries]
out = {}
for slots in sys.argv[4:]:
    os.environ["LAKESERVE_EXECUTION__DEFAULT_PARALLELISM"] = slots
    with tempfile.TemporaryDirectory() as home:
        s = Server(slots, binary, home, 26000)
        columns = [c["name"] for c in s.ask(f"SELECT * FROM '{data}/*.parquet' LIMIT 1")[1]["columns"]]
        columns = ["date_from_unix_date(CAST(EventDate AS INT)) AS EventDate" if c == "EventDate" else c for c in columns]
        s.prefix = f"WITH hits AS (SELECT {', '.join(columns)} FROM '{data}/*.parquet')\n"
        out[slots] = []
        for q in queries:
            for _ in range(4):
                s.ask(q)
            before, wall = cpu(s.process.pid), []
            for _ in range(rounds):
                wall.append(1000 * s.ask(q)[0])
            after = cpu(s.process.pid)
            out[slots].append((statistics.median(wall), *(1000 * (b - a) / rounds for a, b in zip(before, after))))
        s.process.terminate()
        s.process.wait(60)
json.dump(out, open("slots.json", "w"))
print("| Q | " + " | ".join(f"{n} slots: wall, user, system ms" for n in out) + " |\n" + "|---" * (1 + len(out)) + "|")
for q in range(len(queries)):
    print(f"| {q} | " + " | ".join("{:.0f}, {:.0f}, {:.0f}".format(*v[q]) for v in out.values()) + " |")
