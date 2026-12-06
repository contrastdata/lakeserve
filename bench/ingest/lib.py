"""Shared pieces of the ingest benchmark: servers, schema, queries, sampling, correctness.

Every engine runs pinned to CPUs 0-7, the load generator to 8-11 (see README.md).
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

USER = os.environ.get("USER", "capy-jacob")
ROOT = Path(os.environ.get("LSIM_BENCH_ROOT", f"/mnt/flowbuild/agents/{USER}/lsim-bench"))
BIN = ROOT / "bin"
CLICKHOUSE = Path(os.environ.get("CLICKHOUSE_BIN", f"/mnt/flowbuild/agents/{USER}/tools/clickhouse/clickhouse"))
CH_ETC = ROOT / "chinst" / "etc" / "clickhouse-server"
GEN = Path(os.environ.get("LSIM_BENCH_GEN", str(BIN / "lakeserve-bench")))
ENGINE_CPUS = "0-7"
GEN_CPUS = "8-11"
MEMORY_LIMIT = int(os.environ.get("LSIM_MEMORY_LIMIT", str(24 << 30)))
LS_BRANCH_BIN = os.environ.get("LSIM_LS_BRANCH_BIN", "lakeserve-a7a4bdd")
LS_METRICS = 18090
LS_HTTP = 18080
LS_SPARK = 18002
LS_PG = 18432
CH_HTTP = 18123
CH_TCP = 19000

LS_DDL = """CREATE TABLE {table} (
  trace_id STRING, span_id STRING, parent_span_id STRING, name STRING, service STRING, kind STRING,
  start_time TIMESTAMP, duration_ns BIGINT, status STRING, model STRING, input_tokens INT,
  output_tokens INT, cost DOUBLE, attributes STRING, input STRING, output STRING
) USING iceberg PARTITIONED BY (days(start_time))"""
LS_SORT = "ALTER TABLE {table} WRITE ORDERED BY service, start_time"

CH_DDL = """CREATE TABLE {table} (
  trace_id String, span_id String, parent_span_id Nullable(String), name String, service String,
  kind String, start_time DateTime64(6, 'UTC'), duration_ns Int64, status String,
  model Nullable(String), input_tokens Int32, output_tokens Int32, cost Float64, attributes String,
  input Nullable(String), output Nullable(String)
) ENGINE = MergeTree PARTITION BY toDate(start_time) ORDER BY (service, start_time)"""


def sh(cmd: str) -> str:
    return subprocess.run(cmd, shell=True, capture_output=True, text=True).stdout.strip()


def uptime() -> str:
    return sh("uptime")


def loadavg() -> tuple[float, float, float]:
    a = Path("/proc/loadavg").read_text().split()
    return float(a[0]), float(a[1]), float(a[2])


def http(url: str, body: bytes | None = None, timeout: float = 600.0) -> tuple[int, bytes]:
    req = urllib.request.Request(url, data=body, method="POST" if body is not None else "GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


@dataclass
class Server:
    engine: str  # "ls" or "ch"
    label: str
    data_dir: Path
    proc: subprocess.Popen | None = None
    log: Path | None = None
    url: str = ""
    extra: dict = field(default_factory=dict)

    @property
    def pid(self) -> int:
        assert self.proc is not None
        return self.proc.pid

    # Queries -------------------------------------------------------------------------------
    def query(self, sql: str, timeout: float = 600.0) -> list[list]:
        """Runs sql and returns its rows as lists of strings (None for NULL). Lakeserve queries of
        one thread share a session (a sessionless request makes a new one each time)."""
        if self.engine == "ls":
            import uuid
            key = threading.get_ident()
            sessions = self.extra.setdefault("sessions", {})
            if key not in sessions:
                sessions[key] = self._new_session()
            session = sessions[key]
            status, body = http(f"{self.url}/v1/query", json.dumps({"sql": sql, "session": session}).encode(), timeout)
            value = json.loads(body or b"{}")
            if status == 400 and "SESSION_CLOSED" in str(value.get("error", "")):
                # Idle past spark.session_timeout_secs: start another session.
                session = self.extra["sessions"][key] = self._new_session()
                status, body = http(f"{self.url}/v1/query", json.dumps({"sql": sql, "session": session}).encode(), timeout)
                value = json.loads(body or b"{}")
            if status != 200:
                raise RuntimeError(f"lakeserve {status}: {value.get('error', body[:500])}")
            if value.get("truncated"):
                raise RuntimeError("result truncated")
            return value["rows"]
        status, body = http(f"{self.url}/", (sql + " FORMAT JSONCompact").encode(), timeout)
        if status != 200:
            raise RuntimeError(f"clickhouse {status}: {body[:500]!r}")
        if not body.strip():
            return []
        value = json.loads(body)
        return [[None if v is None else str(v) for v in row] for row in value["data"]]

    def _new_session(self) -> str:
        """A session with result reuse off, so that repeated queries are computed again (as
        ClickHouse's query cache is off by default)."""
        import uuid
        session = str(uuid.uuid4())
        status, body = http(f"{self.url}/v1/query", json.dumps({"sql": "SET lakeserve.reuse.enabled = false", "session": session}).encode(), 60)
        if status != 200:
            raise RuntimeError(f"lakeserve {status} on SET: {body[:300]!r}")
        return session

    def scalar(self, sql: str):
        rows = self.query(sql)
        return rows[0][0] if rows else None

    def create_table(self, table: str = "spans") -> None:
        if self.engine == "ls":
            self.query(LS_DDL.format(table=table))
            self.query(LS_SORT.format(table=table))
        else:
            self.query(CH_DDL.format(table=table))

    # Lifecycle -------------------------------------------------------------------------------
    def stop(self, timeout: float = 180.0) -> float:
        """Stops the server; returns seconds the stop took."""
        if self.proc is None:
            return 0.0
        t = time.time()
        self.proc.send_signal(signal.SIGTERM)
        try:
            self.proc.wait(timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
            print(f"[{self.label}] killed after {timeout}s", flush=True)
        self.proc = None
        return time.time() - t

    def wait_ready(self, timeout: float = 300.0) -> None:
        t = time.time()
        while time.time() - t < timeout:
            if self.proc is not None and self.proc.poll() is not None:
                raise RuntimeError(f"{self.label} exited with {self.proc.returncode}; see {self.log}")
            try:
                if self.engine == "ls":
                    if self.query("SELECT 1", timeout=5) == [["1"]]:
                        return
                else:
                    if self.query("SELECT 1", timeout=5) == [["1"]]:
                        return
            except Exception:
                pass
            time.sleep(0.5)
        raise RuntimeError(f"{self.label} not ready after {timeout}s")


def start_lakeserve(binary: str, data_dir: Path, label: str, maintenance: bool = True, log_dir: Path | None = None, extra_env: dict | None = None) -> Server:
    data_dir.mkdir(parents=True, exist_ok=True)
    log = (log_dir or data_dir.parent) / f"{label}.server.log"
    env = dict(os.environ)
    env.update({
        "TZ": "UTC",
        "LAKESERVE_MEMORY__LIMIT": str(MEMORY_LIMIT),
    })
    if not maintenance:
        env["LAKESERVE_MAINTENANCE__ENABLED"] = "false"
    env.update(extra_env or {})
    cmd = ["taskset", "-c", ENGINE_CPUS, str(BIN / binary), "start", "--data-dir", str(data_dir),
           "--address", f"127.0.0.1:{LS_SPARK}", "--http-address", f"127.0.0.1:{LS_HTTP}"]
    metrics = binary not in ("lakeserve-b3d87ed", "lakeserve-a08afac")
    if metrics:
        cmd += ["--metrics-address", f"127.0.0.1:{LS_METRICS}"]
    # A binary with the PostgreSQL endpoint listens on 15432 unless told otherwise.
    usage = subprocess.run([str(BIN / binary), "start", "--help"], capture_output=True, text=True).stdout
    if "--pg-address" in usage:
        cmd += ["--pg-address", f"127.0.0.1:{LS_PG}"]
    f = open(log, "ab")
    proc = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=env)
    s = Server("ls", label, data_dir, proc, log, f"http://127.0.0.1:{LS_HTTP}", {"binary": binary, "maintenance": maintenance, "metrics": metrics})
    s.wait_ready()
    return s


CH_OVERRIDE = """<clickhouse>
    <path>{data}/</path>
    <tmp_path>{data}/tmp/</tmp_path>
    <user_files_path>{data}/user_files/</user_files_path>
    <format_schema_path>{data}/format_schemas/</format_schema_path>
    <user_directories replace="1"><users_xml><path>{etc}/users.xml</path></users_xml><local_directory><path>{data}/access/</path></local_directory></user_directories>
    <logger replace="1">
        <level>information</level>
        <log>{logs}/clickhouse-server.log</log>
        <errorlog>{logs}/clickhouse-server.err.log</errorlog>
        <size>1000M</size>
        <count>3</count>
    </logger>
    <http_port>{http}</http_port>
    <tcp_port>{tcp}</tcp_port>
    <mysql_port remove="1"/>
    <postgresql_port remove="1"/>
    <interserver_http_port>{inter}</interserver_http_port>
    <max_server_memory_usage>{memory}</max_server_memory_usage>
</clickhouse>
"""


def start_clickhouse(data_dir: Path, label: str, log_dir: Path | None = None) -> Server:
    """ClickHouse with its shipped config.xml (from `clickhouse install`) plus paths, ports,
    log level `information` and max_server_memory_usage."""
    data_dir.mkdir(parents=True, exist_ok=True)
    conf = data_dir / "etc"
    if not conf.exists():
        shutil.copytree(CH_ETC, conf)
        subprocess.run(["chmod", "-R", "u+w", str(conf)], check=True)
        for f in (conf / "config.d").glob("*.xml"):
            if f.name in ("data-paths.xml", "logger.xml", "user-directories.xml"):
                f.unlink()
    logs = (log_dir or data_dir.parent) / f"{label}.chlogs"
    logs.mkdir(parents=True, exist_ok=True)
    (conf / "config.d" / "bench.xml").write_text(CH_OVERRIDE.format(
        data=data_dir / "data", etc=conf, logs=logs, http=CH_HTTP, tcp=CH_TCP, inter=19009, memory=MEMORY_LIMIT))
    # ClickHouse sizes max_threads from all 16 host cores, not the 8 it is pinned to; Lakeserve
    # sizes its runtime from its CPU affinity. Give ClickHouse what it would pick on 8 cores.
    (conf / "users.d").mkdir(exist_ok=True)
    (conf / "users.d" / "bench.xml").write_text(
        "<clickhouse><profiles><default><max_threads>8</max_threads></default></profiles></clickhouse>\n")
    log = logs / "stdout.log"
    f = open(log, "ab")
    env = dict(os.environ, TZ="UTC", CLICKHOUSE_WATCHDOG_ENABLE="0")
    cmd = ["taskset", "-c", ENGINE_CPUS, str(CLICKHOUSE), "server", "--config-file", str(conf / "config.xml")]
    proc = subprocess.Popen(cmd, stdout=f, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, env=env, cwd=data_dir)
    s = Server("ch", label, data_dir, proc, log, f"http://127.0.0.1:{CH_HTTP}")
    s.wait_ready()
    return s


# Load generator ----------------------------------------------------------------------------
def gen(args: list[str], out: Path, log: Path | None = None, holder: list | None = None) -> list[dict]:
    """Runs the load generator on the generator CPUs; returns its JSON lines."""
    out.parent.mkdir(parents=True, exist_ok=True)
    before = out.read_text().count("\n") if out.exists() else 0
    cmd = ["taskset", "-c", GEN_CPUS, str(GEN), "ingest", "--out", str(out), *args]
    import resource
    ru0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    with open(log or out.with_suffix(".gen.log"), "ab") as f:
        f.write(("$ " + " ".join(cmd) + "\n").encode())
        f.flush()
        r = subprocess.Popen(cmd, stdout=f, stderr=f, env=dict(os.environ, TOKIO_WORKER_THREADS="4"))
        if holder is not None:
            holder.append(r)
        r.wait()
    ru1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    gen_cpu = (ru1.ru_utime - ru0.ru_utime) + (ru1.ru_stime - ru0.ru_stime)
    lines = out.read_text().splitlines()[before:]
    if r.returncode != 0:
        raise RuntimeError(f"generator failed ({r.returncode}): {' '.join(cmd)}")
    parsed = [json.loads(l) for l in lines if l.strip()]
    for l in parsed:
        if l.get("type") == "summary":
            l["gen_cpu_s"] = gen_cpu
    return parsed


def target_args(server: Server, mode: str) -> list[str]:
    """mode: durable | published | insert | async1 | async0 | sync"""
    if server.engine == "ls":
        return {
            "durable": ["--target", "ls-ingest", "--url", server.url],
            "published": ["--target", "ls-ingest", "--url", server.url, "--wait"],
            "insert": ["--target", "ls-insert", "--url", server.url, "--max-body-bytes", "1040000"],
        }[mode]
    return {
        "async1": ["--target", "ch-async", "--url", server.url, "--wait"],
        "async0": ["--target", "ch-async", "--url", server.url],
        "sync": ["--target", "ch-sync", "--url", server.url],
    }[mode]


# Process and host sampling -----------------------------------------------------------------
CLK = os.sysconf("SC_CLK_TCK")


def proc_cpu(pid: int) -> float:
    f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / CLK


def proc_io(pid: int) -> dict:
    out = {}
    for line in Path(f"/proc/{pid}/io").read_text().splitlines():
        k, v = line.split(":")
        out[k.strip()] = int(v)
    return out


def proc_rss(pid: int) -> int:
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    return 0


def host_cpu(cpus=range(12)) -> tuple[float, float]:
    """(busy seconds, total seconds) since boot over the CPUs this benchmark uses (0-11: the
    engine's and the generator's), so that "other load" is what other processes ran there."""
    busy = total = 0
    want = {f"cpu{i}" for i in cpus}
    for line in Path("/proc/stat").read_text().splitlines():
        parts = line.split()
        if parts and parts[0] in want:
            f = [int(x) for x in parts[1:9]]
            idle = f[3] + f[4]
            busy += sum(f) - idle
            total += sum(f)
    return busy / CLK, total / CLK


def du(path: Path) -> int:
    out = sh(f"du -sb {path} 2>/dev/null | cut -f1")
    return int(out) if out else 0


def count_files(path: Path, pattern: str) -> int:
    out = sh(f"find {path} -name '{pattern}' -type f 2>/dev/null | wc -l")
    return int(out or 0)


class Sampler(threading.Thread):
    """Samples the server every `interval` seconds into a JSON-lines file: CPU, I/O, RSS, disk,
    files, snapshots and the host's CPU used by other processes."""

    def __init__(self, server: Server, out: Path, interval: float = 60.0, table: str = "spans", my_pids=None, deep: bool = True):
        super().__init__(daemon=True)
        self.server, self.out, self.interval, self.table = server, out, interval, table
        self.my_pids = my_pids or (lambda: [])
        self.deep = deep
        self.stop_event = threading.Event()
        self.samples: list[dict] = []
        self.low_disk_bytes = float(os.environ.get("LSIM_LOW_DISK_BYTES", 20e9))
        self.low_disk = False

    def sample(self) -> dict:
        s = self.server
        pid = s.pid
        busy, total = host_cpu()
        mine = 0.0
        for p in self.my_pids():
            try:
                mine += proc_cpu(p)
            except Exception:
                pass
        row = {"t": time.time(), "load1": loadavg()[0], "host_busy_s": busy, "host_total_s": total,
               "gen_cpu_s": mine, "cpu_s": proc_cpu(pid), "rss": proc_rss(pid)}
        row.update({f"io_{k}": v for k, v in proc_io(pid).items()})
        row["disk_bytes"] = du(s.data_dir)
        if s.engine == "ls" and s.extra.get("metrics"):
            try:
                row["memory_areas"] = memory_areas()
            except Exception as e:
                row["memory_areas_error"] = str(e)[:200]
        if s.engine == "ls":
            wh = s.data_dir / "warehouse"
            row["table_bytes"] = du(wh)
            row["journal_bytes"] = du(s.data_dir / "ingest")
            row["parquet_files_on_disk"] = count_files(wh, "*.parquet")
            if self.deep:
                try:
                    row["live_files"] = int(s.scalar(f"SELECT count(*) FROM {self.table}.files"))
                    row["snapshots"] = int(s.scalar(f"SELECT count(*) FROM {self.table}.snapshots"))
                except Exception as e:
                    row["meta_error"] = str(e)[:200]
        else:
            row["table_bytes"] = du(s.data_dir / "data" / "store")
            if self.deep:
                try:
                    r = s.query(f"SELECT count(), sum(bytes_on_disk) FROM system.parts WHERE active AND table = '{self.table}' AND database = 'default'")
                    row["live_files"] = int(r[0][0])
                    row["live_bytes"] = int(r[0][1])
                    row["system_db_bytes"] = int(s.scalar("SELECT sum(bytes_on_disk) FROM system.parts WHERE database = 'system'") or 0)
                except Exception as e:
                    row["meta_error"] = str(e)[:200]
        return row

    def run(self) -> None:
        with open(self.out, "a") as f:
            while True:
                try:
                    row = self.sample()
                    row["fs_free"] = shutil.disk_usage(self.server.data_dir).free
                    if row["fs_free"] < self.low_disk_bytes and not self.low_disk:
                        # Stop the load generator rather than fill a shared disk.
                        self.low_disk = True
                        row["low_disk_stop"] = True
                        sh(f"pkill -TERM -f '{GEN} ingest'")
                    self.samples.append(row)
                    f.write(json.dumps(row) + "\n")
                    f.flush()
                except Exception as e:
                    f.write(json.dumps({"t": time.time(), "error": str(e)[:300]}) + "\n")
                if self.stop_event.wait(self.interval):
                    break

    def finish(self) -> dict:
        self.stop_event.set()
        self.join()
        return self.sample()


def memory_areas() -> dict:
    """lakeserve_memory_area_bytes and _adopted_bytes by area, from the metrics endpoint."""
    status, body = http(f"http://127.0.0.1:{LS_METRICS}/metrics", timeout=10)
    out: dict = {}
    for line in body.decode(errors="replace").splitlines():
        for name in ("lakeserve_memory_area_bytes", "lakeserve_memory_area_adopted_bytes"):
            if line.startswith(name + "{"):
                labels, value = line[len(name) + 1:].rsplit("}", 1)
                area = dict(kv.split("=", 1) for kv in labels.split(",") if "=" in kv).get("area", "?").strip('"')
                out[f"{name.removeprefix('lakeserve_memory_')}:{area}"] = float(value.split()[0])
    return out


class IngestPoller(threading.Thread):
    """Polls GET /v1/ingest and GET /v1/maintenance every second: whether publication is paused,
    what is buffered, the maintenance pressure and what runs."""

    def __init__(self, server: Server, out: Path, interval: float = 1.0):
        super().__init__(daemon=True)
        self.server, self.out, self.interval = server, out, interval
        self.stop_event = threading.Event()
        self.rows: list[dict] = []

    def run(self) -> None:
        with open(self.out, "a") as f:
            while not self.stop_event.is_set():
                row: dict = {"t": time.time()}
                try:
                    st, body = http(self.server.url + "/v1/ingest", timeout=5)
                    for t in json.loads(body).get("tables", []):
                        if t["table"].endswith(".spans"):
                            row.update({k: t.get(k) for k in ("paused", "stalled", "buffered_rows", "buffered_bytes",
                                                             "published_sequence", "accepted_sequence", "journal_bytes", "last_error")})
                    st, body = http(self.server.url + "/v1/maintenance", timeout=5)
                    m = json.loads(body)
                    for t in m.get("tables", []):
                        if t["table"].endswith(".spans"):
                            d = t.get("debt") or {}
                            runs = t.get("recent_runs") or []
                            row.update({"pressure": t.get("pressure"), "phase": t.get("phase"),
                                        "l0_files": (d.get("l0") or {}).get("files"), "l1_files": (d.get("l1") or {}).get("files"),
                                        "l2_files": (d.get("l2") or {}).get("files"), "worst_small_files": d.get("worst_partition_small_files"),
                                        "snapshots": d.get("snapshots"),
                                        "last_run": [runs[0].get("reason"), runs[0].get("duration_ms"), runs[0].get("result")] if runs else None,
                                        "hard_pressure_raised": (m.get("counters") or {}).get("hard_pressure_raised")})
                except Exception as e:
                    row["error"] = str(e)[:200]
                self.rows.append(row)
                f.write(json.dumps(row) + "\n")
                f.flush()
                self.stop_event.wait(self.interval)

    def finish(self) -> dict:
        self.stop_event.set()
        self.join()
        return pause_summary(self.rows)


def pause_summary(rows: list[dict]) -> dict:
    """Intervals where /v1/ingest showed the table paused: count, total and longest seconds."""
    spans, start = [], None
    for r in rows:
        if r.get("paused") and start is None:
            start = r["t"]
        elif not r.get("paused") and start is not None:
            spans.append(r["t"] - start)
            start = None
    if start is not None and rows:
        spans.append(rows[-1]["t"] - start)
    hard = sum(1 for r in rows if r.get("pressure") == "hard")
    return {"pauses": len(spans), "paused_s": round(sum(spans), 1), "longest_pause_s": round(max(spans), 1) if spans else 0.0,
            "samples": len(rows), "hard_pressure_samples": hard,
            "max_buffered_rows": max((r.get("buffered_rows") or 0 for r in rows), default=0),
            "max_l0_files": max((r.get("l0_files") or 0 for r in rows), default=0)}


def other_load(first: dict, last: dict) -> float:
    """Average cores the host spent outside the server and the generator between two samples."""
    dt = last["t"] - first["t"]
    if dt <= 0:
        return 0.0
    busy = last["host_busy_s"] - first["host_busy_s"]
    mine = (last["cpu_s"] - first["cpu_s"]) + (last["gen_cpu_s"] - first["gen_cpu_s"])
    return max(0.0, (busy - mine) / dt)


# Correctness -------------------------------------------------------------------------------
def table_sums(server: Server, table: str = "spans") -> dict:
    distinct = "uniqExact(span_id)" if server.engine == "ch" else "count(DISTINCT span_id)"
    r = server.query(f"SELECT count(*), {distinct}, sum(duration_ns), sum(CAST(input_tokens AS BIGINT)) FROM {table}")[0]
    by = server.query(f"SELECT service, count(*) FROM {table} GROUP BY service ORDER BY service")
    return {"rows": int(r[0]), "distinct_span_ids": int(r[1]), "sum_duration_ns": int(r[2] or 0),
            "sum_input_tokens": int(r[3] or 0), "by_service": {k: int(v) for k, v in by}}


def add_expected(acc: dict, summary: dict) -> dict:
    a = summary["acked"]
    acc["rows"] = acc.get("rows", 0) + a["rows"]
    acc["ndjson_bytes"] = acc.get("ndjson_bytes", 0) + a["ndjson_bytes"]
    acc["sum_duration_ns"] = acc.get("sum_duration_ns", 0) + a["sum_duration_ns"]
    acc["sum_input_tokens"] = acc.get("sum_input_tokens", 0) + a["sum_input_tokens"]
    bs = acc.setdefault("by_service", {})
    for k, v in a["by_service"].items():
        bs[k] = bs.get(k, 0) + v
    acc["unknown_rows"] = acc.get("unknown_rows", 0) + summary["unknown"]["rows"]
    return acc


def check(server: Server, expected: dict, table: str = "spans") -> dict:
    got = table_sums(server, table)
    exact = (got["rows"] == expected.get("rows", 0) and got["distinct_span_ids"] == got["rows"]
             and got["sum_duration_ns"] == expected.get("sum_duration_ns", 0)
             and got["sum_input_tokens"] == expected.get("sum_input_tokens", 0)
             and got["by_service"] == expected.get("by_service", {}))
    unknown = expected.get("unknown_rows", 0)
    within = expected.get("rows", 0) <= got["rows"] <= expected.get("rows", 0) + unknown
    return {"pass": exact or (unknown > 0 and within and got["distinct_span_ids"] == got["rows"]),
            "exact": exact, "got": got, "expected": {k: v for k, v in expected.items()}}


def wait_published(server: Server, expected_rows: int, table: str = "spans", timeout: float = 300.0) -> float:
    """Waits until the table holds expected_rows (ingest publishes within about a second)."""
    t = time.time()
    while time.time() - t < timeout:
        n = int(server.scalar(f"SELECT count(*) FROM {table}") or 0)
        if n >= expected_rows:
            return time.time() - t
        time.sleep(0.5)
    return -1.0


def evict_page_cache(path: Path) -> int:
    """Drops the page cache of every file under path (posix_fadvise DONTNEED; no root needed)."""
    n = 0
    for root, _, files in os.walk(path):
        for name in files:
            p = os.path.join(root, name)
            try:
                fd = os.open(p, os.O_RDONLY)
                try:
                    os.fsync(fd) if False else None
                    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
                    n += 1
                finally:
                    os.close(fd)
            except OSError:
                pass
    return n


def log(msg: str) -> None:
    print(time.strftime("%H:%M:%S "), msg, flush=True)
