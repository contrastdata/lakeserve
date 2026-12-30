"""Plan and times of Q9: plans.py DATA_DIR BINARY..."""
import pathlib
import statistics
import sys
import tempfile

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from paired import Server  # noqa: E402

data = pathlib.Path(sys.argv[1]).resolve()
Q9 = """SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID)
FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10"""
for binary in sys.argv[2:]:
    with tempfile.TemporaryDirectory() as home:
        s = Server(binary, binary, home, 26000)
        view = f"WITH hits AS (SELECT RegionID, UserID, AdvEngineID, ResolutionWidth FROM '{data}/*.parquet')\n"
        s.prefix = view
        times = [1000 * s.ask(Q9)[0] for _ in range(30)][5:]
        print("=====", binary, f"{statistics.median(times):.1f} ms")
        for how in ("EXPLAIN ", "EXPLAIN ANALYZE "):
            s.prefix = how + view
            for row in s.ask(Q9)[1]["rows"]:
                for line in row[-1].split("\n"):
                    head, _, tail = line.partition("file_groups={")
                    print(head + ("scan " + tail.partition("projection=")[2] if tail else ""))
        s.process.terminate()
        s.process.wait(60)
