"""Shared pieces of the robustness harness: a `lakeserve start` server that the harness starts and
stops itself, so that each run names its server configuration; the TPC-H and TPC-DS queries; and
a query runner that times a query, digests its answer and records the server's peak memory.

Scripts in bench/robust import this module from their own directory.
"""

import hashlib
import math
import os
import pathlib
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


def wait_port(port, seconds=180):
    deadline = time.time() + seconds
    while time.time() < deadline:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return True
        time.sleep(0.2)
    return False


class Server:
    """`lakeserve start` on a data directory, with `env` added to its environment (server
    configuration such as LAKESERVE_OPTIMIZER__ENABLE_JOIN_REORDER)."""

    def __init__(self, binary, data_dir, env=None, port=15002, http_port=15080, log=None):
        self.binary, self.data_dir, self.port, self.http_port = binary, data_dir, port, http_port
        self.env = dict(os.environ)
        self.env.pop("LAKESERVE_PASSWORD", None)
        self.env.update(env or {})
        self.log = log or os.path.join(data_dir, "server.log")
        self.process = None

    def start(self):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", self.port)) == 0:
                raise RuntimeError(f"port {self.port} is taken: another server is running")
        out = open(self.log, "a")
        out.write(f"\n== {time.strftime('%H:%M:%S')} start {self.binary} "
                  f"{ {k: v for k, v in self.env.items() if k.startswith('LAKESERVE_')} }\n")
        out.flush()
        self.process = subprocess.Popen(
            [self.binary, "start", "--data-dir", self.data_dir,
             "--address", f"127.0.0.1:{self.port}", "--http-address", f"127.0.0.1:{self.http_port}"],
            stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=self.env)
        if not wait_port(self.port) or not self.alive():
            raise RuntimeError(f"the server did not start; see {self.log}")
        return self

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGINT)
            try:
                self.process.wait(30)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()
        self.process = None

    def alive(self):
        return self.process is not None and self.process.poll() is None

    @property
    def pid(self):
        return self.process.pid

    def reset_peak(self):
        """Resets the process's peak resident set (VmHWM), as `/proc/PID/clear_refs` allows."""
        try:
            with open(f"/proc/{self.pid}/clear_refs", "w") as f:
                f.write("5")
        except OSError:
            pass

    def peak_bytes(self):
        try:
            with open(f"/proc/{self.pid}/status") as f:
                for line in f:
                    if line.startswith("VmHWM:"):
                        return int(line.split()[1]) * 1024
        except OSError:
            pass
        return None


def session(port=15002, old=None):
    """A new Spark Connect session; `old`, the session of a server that stopped, is let go
    without waiting on it."""
    from pyspark.sql import SparkSession

    if old is not None:
        try:
            old.client.close()
        except Exception:  # noqa: BLE001
            pass
    spark = SparkSession.builder.remote(f"sc://127.0.0.1:{port}").create()
    spark.conf.set("lakeserve.reuse.enabled", "false")
    spark.sql("SELECT 1").collect()
    return spark


def apply_settings(spark, settings):
    for key, value in settings.items():
        spark.sql(f"SET {key}={value}").collect()


def tpch_queries(database):
    """(name, sql) of the 22 TPC-H queries over `database`, or over unqualified names (the
    session's temporary views) when `database` is "views:SF"."""
    if database.startswith("views:"):
        return [(f"q{n}", sql) for n, sql in tpch("{}", "sf" + database[6:])]
    return [(f"q{n}", sql) for n, sql in tpch(database + ".{}", database)]


def tpcds_queries():
    """(name, sql) of the TPC-DS statements, over the current database."""
    out = []
    for number in range(1, 100):
        out.extend((f"q{name}", sql) for name, sql in tpcds(TPCDS_QUERIES, number))
    return out


def queries(suite, database):
    return tpch_queries(database) if suite == "tpch" else tpcds_queries()


def prepare(spark, suite, database, views=None):
    """Makes `spark` ready for the suite's queries: the TPC-DS database in use, and with `views`, a
    temporary view over each TABLE/ directory or TABLE.parquet file there. Views over Parquet read
    as listing tables, which have no statistics when the server's
    LAKESERVE_EXECUTION__COLLECT_STATISTICS is false: the no-statistics run."""
    if views:
        root = pathlib.Path(views).resolve()
        for path in sorted(root.iterdir()):
            if not (path.is_dir() or path.suffix == ".parquet"):
                continue
            name = path.name.removesuffix(".parquet")
            spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {name} AS "
                      f"SELECT * FROM parquet.`{path}`").collect()
    elif suite == "tpcds":
        spark.sql(f"USE {database}").collect()


def _cell(value):
    """A value as the digest sees it: floats rounded to 9 significant digits, so that answers
    that differ only by the order of a floating-point sum compare equal."""
    if isinstance(value, float):
        if math.isnan(value):
            return "nan"
        return f"{value:.9g}"
    if hasattr(value, "is_finite") and hasattr(value, "quantize"):  # Decimal
        return str(value.normalize()) if value == value else "nan"
    return repr(value)


def digest(table):
    """An order-insensitive digest of an Arrow table's rows."""
    rows = sorted("|".join(_cell(v) for v in row.values()) for row in table.to_pylist())
    h = hashlib.sha256()
    for row in rows:
        h.update(row.encode())
        h.update(b"\n")
    return h.hexdigest()[:16]


class Timeout(Exception):
    pass


def run_query(spark, sql, timeout=None, server=None):
    """Runs `sql`, returning (seconds, rows, digest, peak bytes of the server or None). After
    `timeout` seconds the query is interrupted and Timeout raised."""
    if server is not None:
        server.reset_peak()
    result, error = {}, {}

    def target():
        try:
            result["table"] = spark.sql(sql).toArrow()
        except Exception as e:  # noqa: BLE001 - reported to the caller
            error["e"] = e

    start = time.perf_counter()
    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    # Wait for the query, but not for a server that died under it: its client retries for long.
    deadline = start + timeout if timeout else None
    while thread.is_alive() and (deadline is None or time.perf_counter() < deadline):
        thread.join(0.2)
        if server is not None and not server.alive():
            thread.join(1)
            if thread.is_alive():
                seconds = time.perf_counter() - start
                e = RuntimeError("server died")
                e.seconds = seconds
                raise e
    seconds = time.perf_counter() - start
    if thread.is_alive():
        def interrupt():
            try:
                spark.interruptAll()
            except Exception:  # noqa: BLE001
                pass

        threading.Thread(target=interrupt, daemon=True).start()
        thread.join(60)
        raise Timeout(f"timed out after {timeout} s" + ("" if not thread.is_alive() else
                                                         ", and did not stop"))
    if "e" in error:
        error["e"].seconds = seconds
        raise error["e"]
    table = result["table"]
    peak = server.peak_bytes() if server is not None else None
    return seconds, table.num_rows, digest(table), peak


def error_text(e):
    message = str(e).strip().splitlines()
    return (message[0] if message else type(e).__name__)[:300]
