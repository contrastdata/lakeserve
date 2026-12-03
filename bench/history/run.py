"""Measures history-based statistics: the same binary with `optimizer.history_statistics` off and on,
each on a fresh `lakeserve start` server, so that the history starts empty.

Each arm runs every query once to learn (with the history off, a warm-up), then PASSES timed passes,
and records the physical plan of each query after the learning pass. Arms alternate for ROUNDS
rounds (off, on, off, on, ...) so that drift of the machine falls on both. The answers of the arms
are compared by an order-insensitive digest; a query whose answer differs fails the comparison.

The output directory holds runs.csv (one row per arm, round, pass and query), plans/ARM-QUERY.txt
and summary.md, which summarize.py writes again from runs.csv.

Usage:
  python run.py load DATA_DIR SUITE DATABASE SRC     load SRC's Parquet tables into DATABASE
  python run.py measure DATA_DIR SUITE DATABASE OUT  [--passes 3] [--rounds 2] [--timeout 300]
SUITE is tpch, tpcds or job (the Join Order Benchmark over IMDB, whose queries are the .sql files of
JOB_QUERIES). With --explain-analyze, each arm also records, once it has learned, the estimated and
actual rows of every operator in qerror.csv. Environment: LAKESERVE (the binary), PORT (15002).
"""

import argparse
import csv
import hashlib
import math
import os
import pathlib
import re
import signal
import socket
import subprocess
import sys
import threading
import time

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from workloads import tpcds, tpch  # noqa: E402

TPCDS_QUERIES = HERE.parents[2] / "datafusion" / "datafusion" / "core" / "tests" / "tpc-ds"
ARMS = {
    # A binary without the history, such as main before it: no setting of it.
    "plain": {},
    "off": {"LAKESERVE_OPTIMIZER__HISTORY_STATISTICS__ENABLED": "false"},
    "on": {"LAKESERVE_OPTIMIZER__HISTORY_STATISTICS__ENABLED": "true"},
}


class Server:
    """`lakeserve start` on DATA_DIR with `env`."""

    def __init__(self, data_dir, env, log):
        self.data_dir, self.log = data_dir, log
        self.port = int(os.environ.get("PORT", "15002"))
        self.env = {**os.environ, **env}
        self.env.pop("LAKESERVE_PASSWORD", None)
        self.process = None

    def __enter__(self):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", self.port)) == 0:
                raise RuntimeError(f"port {self.port} is taken")
        out = open(self.log, "a")
        out.write(f"\n== {time.strftime('%H:%M:%S')} start {self.env['LAKESERVE']} "
                  f"{ {k: v for k, v in self.env.items() if k.startswith('LAKESERVE_')} }\n")
        out.flush()
        self.process = subprocess.Popen(
            [self.env["LAKESERVE"], "start", "--data-dir", self.data_dir,
             "--address", f"127.0.0.1:{self.port}",
             "--http-address", f"127.0.0.1:{self.port + 78}"],
            stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=self.env)
        deadline = time.time() + 180
        while time.time() < deadline:
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    break
            if self.process.poll() is not None:
                raise RuntimeError(f"the server exited; see {self.log}")
            time.sleep(0.2)
        self.connect()
        return self

    def connect(self, database=None):
        """A new session on the server, in `database` if given."""
        from pyspark.sql import SparkSession
        from pyspark.sql.connect.client.reattach import ExecutePlanResponseReattachableIterator
        # Closing a client shuts down the pool that every client releases its executions with,
        # and waits for its threads; one releasing an execution of a server already stopped can
        # wait forever, leaving the shut-down pool to the next server's queries, which then fail
        # ("cannot schedule new futures after shutdown") or hang. One pool serves the process.
        ExecutePlanResponseReattachableIterator.shutdown = classmethod(lambda cls: None)
        self.spark = SparkSession.builder.remote(f"sc://127.0.0.1:{self.port}").create()
        self.spark.conf.set("lakeserve.reuse.enabled", "false")
        self.spark.sql("SELECT 1").collect()
        if database:
            self.spark.sql(f"USE {database}").collect()
        return self.spark

    def __exit__(self, *_):
        try:
            self.spark.client.close()
        except Exception:  # noqa: BLE001
            pass
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(60)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()

    def reset_peak(self):
        """Resets the server's peak resident memory (VmHWM), as /proc/PID/clear_refs allows."""
        try:
            with open(f"/proc/{self.process.pid}/clear_refs", "w") as f:
                f.write("5")
        except OSError:
            pass

    def peak_bytes(self):
        try:
            for line in open(f"/proc/{self.process.pid}/status"):
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) * 1024
        except OSError:
            return None


def queries(suite, database):
    if suite == "job":
        files = pathlib.Path(os.environ["JOB_QUERIES"]).glob("[0-9]*.sql")
        key = lambda p: (int(re.match(r"\d+", p.stem).group()), p.stem)  # noqa: E731
        return [(p.stem, p.read_text().strip().rstrip(";")) for p in sorted(files, key=key)]
    if suite == "tpch":
        return [(f"q{n}", sql) for n, sql in tpch(database + ".{}", database)]
    out = []
    for number in range(1, 100):
        out.extend((f"q{name}", sql) for name, sql in tpcds(TPCDS_QUERIES, number))
    return out


def cell(value):
    """A value as the digest sees it: floats to 9 significant digits, so that sums in another
    order compare equal."""
    if isinstance(value, float):
        return "nan" if math.isnan(value) else f"{value:.9g}"
    if hasattr(value, "quantize"):  # Decimal
        return str(value.normalize()) if value == value else "nan"
    return repr(value)


def digest(table):
    rows = sorted("|".join(cell(v) for v in row.values()) for row in table.to_pylist())
    h = hashlib.sha256()
    for row in rows:
        h.update(row.encode() + b"\n")
    return h.hexdigest()[:16]


def timed(spark, sql, timeout):
    """(seconds, rows, digest, error) of `sql`, interrupted after `timeout` seconds."""
    result = {}

    def target():
        try:
            result["table"] = spark.sql(sql).toArrow()
        except Exception as e:  # noqa: BLE001
            result["error"] = str(e).splitlines()[0][:300] if str(e) else type(e).__name__

    start = time.perf_counter()
    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    seconds = time.perf_counter() - start
    if thread.is_alive():
        try:
            spark.interruptAll()
        except Exception:  # noqa: BLE001
            pass
        thread.join(60)
        # A query the server did not stop holds its session: the caller opens another.
        return seconds, None, None, "stuck" if thread.is_alive() else "timeout"
    if "error" in result:
        return seconds, None, None, result["error"]
    table = result["table"]
    return seconds, table.num_rows, digest(table), None


def plan_text(spark, sql):
    try:
        text = "\n".join(r[0] for r in spark.sql(f"EXPLAIN {sql}").collect())
    except Exception as e:  # noqa: BLE001
        return f"error: {e}"
    # Without the parts that change from run to run, file lists, and with the keys of a join or a
    # hash partitioning in one order: their order among equals is arbitrary.
    text = re.sub(r"file_groups=\{[^}]*\}", "file_groups=…", text)
    text = re.sub(r"on=\[(\(.*?\))\]", lambda m: "on=[" + ", ".join(
        sorted(re.findall(r"\([^()]*\)", m.group(1)))) + "]", text)
    text = re.sub(r"Hash\(\[([^\]]*)\]", lambda m: "Hash([" + ", ".join(
        sorted(m.group(1).split(", "))) + "]", text)
    return text


OPERATOR = re.compile(r"^(\s*)(\w+Exec)\b")
ACTUAL = re.compile(r"\boutput_rows=([0-9.]+)\s?([KMBT]?)\b")
ESTIMATE = re.compile(r"statistics=\[Rows=(Exact|Inexact|Absent)(?:\((\d+)\))?")
SCALE = {"": 1, "K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}


def estimates(spark, sql):
    """(depth, operator, estimate, actual) of each operator of `sql` run, as bench/verify/estimates.py
    reads them from EXPLAIN ANALYZE."""
    try:
        plan = "\n".join(r[0] for r in spark.sql(f"EXPLAIN ANALYZE {sql}").collect())
    except Exception:  # noqa: BLE001
        return []
    out = []
    for line in plan.splitlines():
        operator, actual, estimate = OPERATOR.match(line), ACTUAL.search(line), ESTIMATE.search(line)
        if operator and actual and estimate and estimate.group(2):
            rows = float(actual.group(1)) * SCALE[actual.group(2)]
            out.append((len(operator.group(1)) // 2, operator.group(2), int(estimate.group(2)), rows))
    return out


def load(args):
    src = pathlib.Path(args.out_or_src).resolve()
    with Server(args.data_dir, ARMS["off"], os.path.join(args.data_dir, "load.log")) as server:
        spark = server.spark
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {args.database}").collect()
        for path in sorted(src.iterdir()):
            if not (path.is_dir() or path.suffix == ".parquet"):
                continue
            table = path.name.removesuffix(".parquet")
            start = time.perf_counter()
            spark.sql(f"DROP TABLE IF EXISTS {args.database}.{table}").collect()
            spark.sql(f"CREATE TABLE {args.database}.{table} AS "
                      f"SELECT * FROM parquet.`{path}`").collect()
            rows = spark.sql(f"SELECT count(*) FROM {args.database}.{table}").collect()[0][0]
            print(f"{table}: {rows} rows in {time.perf_counter() - start:.0f} s", flush=True)


def measure(args):
    out = pathlib.Path(args.out_or_src)
    (out / "plans").mkdir(parents=True, exist_ok=True)
    work = queries(args.suite, args.database)
    if args.queries:
        work = [(name, sql) for name, sql in work if name in args.queries]
    fields = ["arm", "round", "pass", "query", "seconds", "rows", "digest", "error", "peak"]
    runs = open(out / "runs.csv", "a", newline="")
    writer = csv.DictWriter(runs, fields)
    if runs.tell() == 0:
        writer.writeheader()
    peaks = open(out / "peaks.csv", "a")
    qerror = open(out / "qerror.csv", "a", newline="") if args.explain_analyze else None
    if qerror is not None and qerror.tell() == 0:
        qerror.write("arm,query,depth,operator,estimate,actual\n")
    for round_ in range(1, args.rounds + 1):
        for arm in args.arms:
            log = out / f"server-{arm}.log"
            with Server(args.data_dir, ARMS[arm], str(log)) as server:
                spark = server.spark
                if args.suite in ("tpcds", "job"):
                    spark.sql(f"USE {args.database}").collect()
                for pass_ in range(0, args.passes + 1):
                    for name, sql in work:
                        server.reset_peak()
                        seconds, rows, dig, error = timed(spark, sql, args.timeout)
                        writer.writerow({"arm": arm, "round": round_, "pass": pass_,
                                         "query": name, "seconds": f"{seconds:.4f}",
                                         "rows": rows, "digest": dig, "error": error or "",
                                         "peak": server.peak_bytes()})
                        runs.flush()
                        print(f"{arm} r{round_} p{pass_} {name}: {seconds:.3f} s "
                              f"{error or ''}", flush=True)
                        if error == "stuck":
                            spark = server.connect(
                                args.database if args.suite in ("tpcds", "job") else None)
                    if pass_ == 0 and round_ == 1:
                        # The plans the arm runs once it has learned from one pass.
                        for name, sql in work:
                            (out / "plans" / f"{arm}-{name}.txt").write_text(plan_text(spark, sql))
                        if qerror is not None:
                            for name, sql in work:
                                server.reset_peak()
                                for depth, operator, estimate, actual in estimates(spark, sql):
                                    qerror.write(f"{arm},{name},{depth},{operator},"
                                                 f"{estimate},{actual:.0f}\n")
                                qerror.flush()
                peaks.write(f"{arm},{round_},{server.peak_bytes()}\n")
                peaks.flush()
    runs.close()
    subprocess.run([sys.executable, str(HERE / "summarize.py"), str(out)], check=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["load", "measure"])
    parser.add_argument("data_dir")
    parser.add_argument("suite", choices=["tpch", "tpcds", "job"])
    parser.add_argument("database")
    parser.add_argument("out_or_src")
    parser.add_argument("--passes", type=int, default=3)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--arms", nargs="+", default=["off", "on"])
    parser.add_argument("--arm", action="append", default=[],
                        help="NAME:KEY=VALUE,... defines an arm of server settings, such as "
                             "guard:LAKESERVE_OPTIMIZER__HISTORY_STATISTICS__SWITCH_MARGIN=2, "
                             "over the settings of the arm --arm-base names; LAKESERVE=PATH "
                             "runs the arm on another binary")
    parser.add_argument("--arm-base", default="on")
    parser.add_argument("--queries", nargs="*")
    parser.add_argument("--explain-analyze", action="store_true")
    args = parser.parse_args()
    for arm in args.arm:
        name, _, settings = arm.partition(":")
        settings = dict(kv.split("=", 1) for kv in re.split(r",(?=[A-Z_]+=)", settings) if kv)
        if "LAKESERVE" in settings:
            settings["LAKESERVE"] = os.path.expanduser(settings["LAKESERVE"])
        ARMS[name] = {**ARMS[args.arm_base], **settings}
    (load if args.command == "load" else measure)(args)


if __name__ == "__main__":
    main()
