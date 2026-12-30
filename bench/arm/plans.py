"""EXPLAIN ANALYZE of every TPC-DS query, warm, per binary. Usage: plans.py OUT_DIR DATA_DIR NAME=BINARY..."""
import os
import pathlib
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import workloads  # noqa: E402
from paired import Server  # noqa: E402
from tpc import ask  # noqa: E402

out, data = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]).resolve()
out.mkdir()
for arm in sys.argv[3:]:
    name, binary = arm.split("=", 1)
    with tempfile.TemporaryDirectory() as home:
        s = Server(name, binary, home, 26000)
        session = ask(s, "SELECT 1")[1]["session"]
        for t in sorted(p.name for p in data.iterdir()):
            ask(s, f"CREATE OR REPLACE TEMPORARY VIEW {t} AS SELECT * FROM parquet.`{data}/{t}`", session)
        for n in range(1, 100):
            for q, sql in workloads.tpcds(os.environ["TPCDS"], n):
                for _ in range(2):
                    ask(s, sql, session)
                plan = ask(s, "EXPLAIN ANALYZE " + sql, session)[1]
                (out / f"q{q}-{name}.txt").write_text(str(plan.get("error") or "\n".join("\n".join(str(v) for v in row) for row in plan["rows"])))
        s.process.terminate()
        s.process.wait(60)
