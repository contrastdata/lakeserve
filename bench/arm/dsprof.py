"""EXPLAIN ANALYZE and a profile of some TPC-DS queries at several batch sizes, one server each.
Usage: dsprof.py OUT_DIR DATA_DIR BINARY "3 4 .." SIZE...   (perf; TPCDS names the queries' directory)"""
import collections
import gzip
import json
import os
import pathlib
import re
import statistics
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import workloads  # noqa: E402
from paired import Server  # noqa: E402
from tpc import ask  # noqa: E402

out, data, binary, wanted = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve(), sys.argv[3], sys.argv[4].split()
out.mkdir()
for size in sys.argv[5:]:
    os.environ["LAKESERVE_EXECUTION__BATCH_SIZE"] = size
    with tempfile.TemporaryDirectory() as home:
        s = Server(size, binary, home, 26000)
        session = ask(s, "SELECT 1")[1]["session"]
        for t in sorted(p.name for p in data.iterdir()):
            ask(s, f"CREATE OR REPLACE TEMPORARY VIEW {t} AS SELECT * FROM parquet.`{data}/{t}`", session)
        for n in wanted:
            for q, sql in workloads.tpch("{}", "sf10", [int(n)]) if "TPCDS" not in os.environ else workloads.tpcds(os.environ["TPCDS"], int(n)):
                for _ in range(4):
                    ask(s, sql, session)
                plan = ask(s, "EXPLAIN ANALYZE " + sql, session)[1]
                (out / f"q{q}-{size}.txt").write_text(plan.get("error") or "\n".join("\n".join(str(v) for v in row) for row in plan["rows"]))
                record = f"{home}/perf.data"
                perf = subprocess.Popen(["perf", "record", "-q", "-e", "cpu-clock", "-F", "499", "-g", "-p", str(s.process.pid), "-o", record])
                time.sleep(1)
                times, started = [], time.monotonic()
                while time.monotonic() - started < 8 or len(times) < 5:
                    times.append(ask(s, sql, session)[0])
                perf.send_signal(2)
                perf.wait()
                # The server closes a connection that idles for 30 seconds; the next request opens another.
                s.connection.close()
                script = subprocess.run(["perf", "script", "-i", record, "--no-inline", "-F", "ip,sym"], stdout=subprocess.PIPE, text=True).stdout
                stacks, leaves, total = collections.Counter(), collections.Counter(), 0
                for block in script.split("\n\n"):
                    frames = [re.sub(r"::h[0-9a-f]{16}$", "", line.strip().split(" ", 1)[1]) for line in block.splitlines() if " " in line.strip()]
                    if frames:
                        stacks[";".join(reversed(frames))] += 1
                        leaves[frames[0]] += 1
                        total += 1
                with gzip.open(out / f"q{q}-{size}.gz", "wt") as f:
                    f.writelines(f"{k} {v}\n" for k, v in stacks.most_common())
                cpu = total / 499 * 1000 / len(times)
                print(f"## q{q} at {size}: {1000 * statistics.median(times):.1f} ms, CPU about {cpu:.0f} ms, {len(times)} runs", flush=True)
                for name, c in leaves.most_common(22):
                    print(f"- {cpu * c / total:8.1f} ms {name[:170]}")
        s.process.terminate()
        s.process.wait(60)
