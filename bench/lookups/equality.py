"""Measure trace lookups and synchronous writes on local engines. See equality.md."""

import argparse
import hashlib
import http.client
import json
import os
import platform
import random
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from math import ceil
from pathlib import Path
from statistics import median
from xml.sax.saxutils import escape

import pyarrow as pa
import pyarrow.parquet as pq

BLOOM = {"write.parquet.bloom-filter-enabled.column.trace_id": "true"}
SMALL = {
    "write.parquet.page-row-limit": "1024",
    "write.parquet.dict-size-bytes": "32768",
    "write.parquet.page-size-bytes": "65536",
}
LS_PROPERTIES = {
    "ls_plain": {},
    "ls_bloom": BLOOM,
    "ls_bloom_small": {**BLOOM, **SMALL},
    "ls_index_bulk": {
        "write.parquet.page-row-limit": "20000",
        "write.parquet.dict-size-bytes": "2097152",
        "write.parquet.page-size-bytes": "1048576",
    },
    "ls_index_small": SMALL,
    "ls_index": {},
}
INDEXED = {"ls_index", "ls_index_small", "ls_index_bulk"}
CH_INDEXES = {
    "ch_plain": "",
    "ch_bloom": ", INDEX by_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 1",
    "ch_projection": ", PROJECTION by_trace (SELECT trace_id, _part_offset ORDER BY trace_id)",
    "ch_text": ", INDEX by_trace trace_id TYPE text(tokenizer = array)",
}
VARIANTS = (*LS_PROPERTIES, *CH_INDEXES)
SPANS = 8
KINDS = ("adjacent", "scattered", "miss")


def trace_id(key):
    return hashlib.blake2b(str(key).encode(), digest_size=16).hexdigest()


def body(event):
    value = hashlib.shake_128(str(event).encode()).hexdigest(48)
    return '{"type":"tool.response","value":"' + value + '"}'


def generate(inputs, parts, rows):
    """Each source file has half adjacent spans and half one stripe of scattered spans."""
    half = rows // 2
    per_kind = parts * half // SPANS
    for part in range(parts):
        ids = []
        for i in range(half // SPANS):
            ids.extend([trace_id(part * (half // SPANS) + i)] * SPANS)
        ids.extend(
            trace_id(per_kind + (part * half + i) % per_kind) for i in range(half)
        )
        events = range(part * rows, (part + 1) * rows)
        table = pa.table(
            {"event_id": events, "trace_id": ids, "body": [body(i) for i in events]}
        )
        pq.write_table(
            table,
            inputs / f"part{part}.parquet",
            row_group_size=8192,
            compression="zstd",
        )


def workload(args):
    half = args.rows // 2
    per_kind = args.parts * half // SPANS
    rng = random.Random(2026)
    # Each phase uses new keys. The expected rows come from the layout, independent of SQL.
    keys = iter(
        rng.sample(range(per_kind), 1 + args.warmup + args.samples * len(args.clients))
    )

    def probe(kind, i):
        if kind == "adjacent":
            part, local = divmod(i, half // SPANS)
            events = [part * args.rows + local * SPANS + s for s in range(SPANS)]
            key = trace_id(i)
        elif kind == "scattered":
            positions = [divmod(i + s * per_kind, half) for s in range(SPANS)]
            events = [part * args.rows + half + offset for part, offset in positions]
            key = trace_id(per_kind + i)
        else:
            events = []
            key = trace_id(2 * per_kind + i)
        sql = f"SELECT event_id, body FROM spans WHERE trace_id = '{key}'"
        return kind, sql, sorted([[str(event), body(event)] for event in events])

    def mix(size):
        probes = []
        for _ in range(size):
            i = next(keys)
            probes.extend(probe(kind, i) for kind in KINDS)
        rng.shuffle(probes)
        return probes

    return mix(1), mix(args.warmup), [mix(args.samples) for _ in args.clients]


class Client:
    def __init__(self, port, ch):
        self.ch = ch
        self.conn = http.client.HTTPConnection("127.0.0.1", port, timeout=180)
        self.session = None

    def query(self, sql, *, named=False):
        if self.ch:
            if named:
                raise ValueError("Only the Lakeserve client requests column names")
            self.conn.request("POST", "/?wait_end_of_query=1", sql)
        else:
            self.conn.request(
                "POST", "/v1/query", json.dumps({"sql": sql, "session": self.session})
            )
        resp = self.conn.getresponse()
        data = resp.read().decode()
        if resp.status != 200:
            raise RuntimeError(f"{sql}: HTTP {resp.status} {data[:1000]}")
        if self.ch:
            return [line.split("\t") for line in data.splitlines()]
        result = json.loads(data)
        self.session = result["session"]
        if result["truncated"]:
            raise RuntimeError(f"truncated result: {sql}")
        if named:
            names = [column["name"] for column in result["columns"]]
            return [dict(zip(names, row, strict=True)) for row in result["rows"]]
        return result["rows"]


def ports():
    with socket.socket() as a, socket.socket() as b, socket.socket() as c:
        for sock in (a, b, c):
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in (a, b, c)]


@contextmanager
def server(root, binary, ch, inputs):
    http, spark, pg = ports()
    env = {k: v for k, v in os.environ.items() if not k.startswith("LAKESERVE_")}
    if ch:
        (root / "config.xml").write_text(f"""<clickhouse>
          <path>{escape(str(root))}/</path><user_files_path>{escape(str(inputs))}/</user_files_path>
          <listen_host>127.0.0.1</listen_host><http_port>{http}</http_port>
          <logger><level>warning</level><console>true</console></logger>
          <background_schedule_pool_size>8</background_schedule_pool_size>
          <profiles><default>
            <use_query_cache>0</use_query_cache><use_query_condition_cache>0</use_query_condition_cache>
            <min_table_rows_to_use_projection_index>0</min_table_rows_to_use_projection_index>
            <max_insert_threads>1</max_insert_threads>
          </default></profiles>
          <users><default><password/><networks><ip>127.0.0.1</ip></networks>
          <profile>default</profile><quota>default</quota></default></users>
          <quotas><default/></quotas>
        </clickhouse>""")
        cmd = [binary, "server", "--config-file=config.xml"]
        env["CLICKHOUSE_WATCHDOG_ENABLE"] = "0"
    else:
        cmd = [
            binary,
            "start",
            "--data-dir",
            str(root),
            "--address",
            f"127.0.0.1:{spark}",
            "--http-address",
            f"127.0.0.1:{http}",
            "--pg-address",
            f"127.0.0.1:{pg}",
        ]
        if queue_ms := os.getenv("LAKESERVE_ADMISSION__QUEUE_TIMEOUT_MS"):
            env["LAKESERVE_ADMISSION__QUEUE_TIMEOUT_MS"] = queue_ms
        env["LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED"] = "false"
        env["LAKESERVE_ICEBERG__TEXT_INDEXES"] = "true"
        env["LAKESERVE_PARQUET__CONDITION_CACHE_SIZE_LIMIT"] = "0"
    log = root / "server.log"
    with log.open("wb") as out:
        process = subprocess.Popen(
            cmd, cwd=root, env=env, stdout=out, stderr=subprocess.STDOUT
        )
    try:
        deadline = time.monotonic() + 45
        while process.poll() is None and time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", http), timeout=1):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError(f"Failed to start {binary}: {log.read_text()[-3000:]}")
        yield http, process.pid
    finally:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


@contextmanager
def cpu_seconds(pid):
    """Track host contention using the same Linux counters as bench/scoreboard."""
    if not Path("/proc/stat").exists():
        yield {}
        return

    def sample():
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        with open("/proc/stat") as stat:
            host = [int(x) for x in stat.readline().split()[1:9]]
        return int(f[11]) + int(f[12]), sum(host) - host[3] - host[4]

    server, busy = sample()
    result = {}
    yield result
    end_server, end_busy = sample()
    ticks = os.sysconf("SC_CLK_TCK")
    result["server_cpu_s"] = (end_server - server) / ticks
    result["other_cpu_s"] = (end_busy - busy - end_server + server) / ticks


def verify_companions(paths, fields):
    """Check the physical mapping outside the insert timer. IDs follow the fixture schema."""
    companions = []
    for path in paths:
        companion = path.with_suffix(".puffin")
        if companion.is_file() != bool(fields):
            raise RuntimeError(f"Unexpected index coverage for {path.name}")
        if fields:
            companions.append(companion)
    return verify_puffins(companions, fields)


def verify_puffins(companions, fields):
    """Check both write-time siblings and materialized files in the metadata directory."""
    size = 0
    expected = "lakeserve-inverted-v2" if len(fields) > 1 else "lakeserve-inverted-v1"
    for companion in companions:
        with companion.open("rb") as f:
            if f.read(4) != b"PFA1":
                raise RuntimeError(f"Bad Puffin header for {companion.name}")
            f.seek(-12, os.SEEK_END)
            length = int.from_bytes(f.read(4), "little")
            if f.read(8) != b"\0\0\0\0PFA1":
                raise RuntimeError(f"Unexpected Puffin trailer for {companion.name}")
            f.seek(-12 - length, os.SEEK_END)
            blobs = json.loads(f.read(length))["blobs"]
        if (
            len(blobs) != 1
            or blobs[0]["fields"] != fields
            or blobs[0]["type"] != expected
        ):
            raise RuntimeError(f"Wrong index fields for {companion.name}: {blobs}")
        size += companion.stat().st_size
    return {
        "sidecars": len(companions),
        "sidecar_bytes": size,
        "index_fields": fields,
    }


def load(client, variant, inputs, root, args, pid):
    run = client.query
    if client.ch:
        run(f"""CREATE TABLE spans (event_id Int64 CODEC(ZSTD(3)), trace_id String CODEC(ZSTD(3)),
               body String CODEC(ZSTD(3)) {CH_INDEXES[variant]}) ENGINE = MergeTree ORDER BY event_id""")
        run("SYSTEM STOP MERGES spans")
    else:
        options = {"lakeserve.maintenance.enabled": "false", **LS_PROPERTIES[variant]}
        if variant != "ls_index":
            options["write.parquet.bloom-filter-enabled.default"] = "false"
        props = ", ".join(f"'{k}'='{v}'" for k, v in options.items())
        run(
            f"CREATE TABLE spans (event_id BIGINT, trace_id STRING, body STRING) USING iceberg TBLPROPERTIES ({props})"
        )
        if variant in INDEXED:
            run("CREATE INDEX by_trace ON spans USING text (trace_id)")
        run("SET datafusion.execution.target_partitions=1")
    inserts = []
    with cpu_seconds(pid) as cpu:
        for i in range(args.parts):
            path = inputs / f"part{i}.parquet"
            src = f"file('{path.name}', Parquet)" if client.ch else f"parquet.`{path}`"
            start = time.perf_counter()
            run(f"INSERT INTO spans SELECT * FROM {src}")
            inserts.append(time.perf_counter() - start)
    if client.ch:
        files, rows, size, index = map(
            int,
            run("""
            SELECT count(), sum(rows), sum(bytes_on_disk),
                   sum(secondary_indices_compressed_bytes + secondary_indices_marks_bytes)
            FROM system.parts WHERE active AND table='spans'""")[0],
        )
        if variant == "ch_projection":
            query = "SELECT sum(bytes_on_disk) FROM system.projection_parts WHERE active AND table='spans'"
            index = int(run(query)[0][0])
        extra = {"index_bytes": index}
    else:
        paths = list((root / "warehouse").rglob("*.parquet"))
        files = len(paths)
        rows = sum(pq.read_metadata(path).num_rows for path in paths)
        extra = verify_companions(paths, [2] if variant in INDEXED else [])
        size = sum(path.stat().st_size for path in paths) + extra["sidecar_bytes"]
    if files != args.parts or rows != args.parts * args.rows:
        raise RuntimeError(f"Unexpected layout: {files} files and {rows} rows")
    return dict(
        insert_seconds=inserts,
        insert_cpu=cpu,
        rows_per_second=rows / sum(inserts),
        bytes=size,
        rows=rows,
        files=files,
        **extra,
    )


def lookup(client, probe):
    kind, sql, expected = probe
    start = time.perf_counter_ns()
    rows = client.query(sql)
    ms = (time.perf_counter_ns() - start) / 1e6
    if sorted(rows) != expected:
        raise RuntimeError(f"{sql}: got {rows[:10]}, expected {expected}")
    return kind, ms


def measure(port, ch, clients, probes, pid):
    def begin():
        nonlocal start
        start = time.perf_counter()

    start = 0
    ready = threading.Barrier(clients, action=begin, timeout=30)

    def worker(i):
        client = Client(port, ch)
        try:
            client.query("SELECT 1")
            ready.wait()
            return [lookup(client, probe) for probe in probes[i::clients]]
        except BaseException:
            ready.abort()
            raise
        finally:
            client.conn.close()

    with cpu_seconds(pid) as cpu, ThreadPoolExecutor(max_workers=clients) as pool:
        tasks = [pool.submit(worker, i) for i in range(clients)]
        results = [sample for task in tasks for sample in task.result()]
        seconds = time.perf_counter() - start
    times = {kind: sorted(ms for k, ms in results if k == kind) for kind in KINDS}
    qps = len(results) / seconds
    detail = "  ".join(
        f"{k} {median(t):.2f}/{t[ceil(len(t) * 0.95) - 1]:.2f}"
        for k, t in times.items()
    )
    print(f"  {clients} clients  {qps:.0f} qps  p50/p95 ms  {detail}", flush=True)
    return {"clients": clients, "qps": qps, "cpu": cpu, "ms": times}


def full_scans(client, rows, pid):
    """Measure the cost of reading every column without an indexable predicate."""
    sql = "SELECT sum(event_id), sum(length(trace_id)), sum(length(body)) FROM spans"
    sums = [rows * (rows - 1) // 2, rows * len(trace_id(0)), rows * len(body(0))]
    probe = ("scan", sql, [[str(value) for value in sums]])
    client.query("SELECT 1")
    with cpu_seconds(pid) as cpu:
        times = [lookup(client, probe)[1] for _ in range(5)]
    print(f"  full scan median {median(times):.2f} ms", flush=True)
    return {"ms": times, "sums": sums, "cpu": cpu}


def benchmark(variant, binary, inputs, root, probes, args):
    ch = variant in CH_INDEXES
    with server(root, binary, ch, inputs) as (http, pid):
        client = Client(http, ch)
        result = load(client, variant, inputs, root, args, pid)
        client.conn.close()
        # Use a fresh session so the writer's single-partition setting cannot affect reads.
        client = Client(http, ch)
        client.query("SELECT 1")
        examples, warmup, mixes = probes
        first = next(p for p in examples if p[0] == "adjacent")
        result["first_ms"] = lookup(client, first)[1]
        print(
            f"{variant}  {result['rows_per_second']:,.0f} rows/s  "
            f"{result['bytes'] / result['rows']:.1f} B/row  first {result['first_ms']:.2f} ms",
            flush=True,
        )
        for probe in warmup:
            lookup(client, probe)
        explain = "EXPLAIN indexes=1, projections=1 " if ch else "EXPLAIN ANALYZE "
        result["plans"] = {
            kind: "\n".join(row[0] for row in client.query(explain + sql))
            for kind, sql, _ in examples
        }
        client.conn.close()
        plan = result["plans"]["adjacent"]
        if ch and CH_INDEXES[variant] and "by_trace" not in plan:
            raise RuntimeError(f"{variant} index absent from EXPLAIN:\n{plan}")
        if variant == "ch_text" and "__text_index_by_trace_equals" not in plan:
            raise RuntimeError(f"No direct read in EXPLAIN:\n{plan}")
        if variant in INDEXED:
            for kind in ("adjacent", "scattered"):
                hit = result["plans"][kind]
                candidates = re.search(rf"equality_index_candidate_rows={SPANS}\b", hit)
                if (
                    "equality_index_files_fallback=0" not in hit
                    or not candidates
                    or not re.search("equality_index_files_direct=[1-9]", hit)
                ):
                    raise RuntimeError(
                        f"Expected {SPANS} direct matches without fallback for {kind}:\n{hit}"
                    )
        result["reads"] = [
            measure(http, ch, n, mix, pid)
            for n, mix in zip(args.clients, mixes, strict=True)
        ]
        client = Client(http, ch)
        result["scan"] = full_scans(client, result["rows"], pid)
        client.conn.close()
        return result


def verify_iceberg(inputs, root, args, table="spans", *, rewritten=False):
    """Read the committed table with an independent Iceberg reader after server shutdown."""
    import duckdb

    config = {
        "threads": 2,
        "memory_limit": "1GB",
        "temp_directory": str(root / "duckdb-spill"),
    }
    if directory := os.getenv("DUCKDB_EXTENSION_DIRECTORY"):
        config["extension_directory"] = str(Path(directory).absolute())
    metadata = root / "warehouse/default" / table / "metadata"
    latest = max(
        metadata.glob("v*.metadata.json"),
        key=lambda path: int(path.name.split(".")[0][1:]),
    )
    snapshots = sorted(
        json.loads(latest.read_text())["snapshots"], key=lambda s: s["sequence-number"]
    )
    with duckdb.connect(config=config) as db:
        db.execute("LOAD avro")
        db.execute("LOAD iceberg")
        query = "SELECT count(*) FROM iceberg_scan(?, snapshot_from_id=?)"
        counts = [
            db.execute(query, [str(latest), s["snapshot-id"]]).fetchone()[0]
            for s in snapshots
        ]
        expected = [args.rows * (i + 1) for i in range(args.parts)]
        if rewritten:
            expected.append(expected[-1])
        if counts != expected:
            raise RuntimeError(f"Unexpected Iceberg snapshot row counts: {counts}")
        # Each source event_id is unique. Equal counts plus a full join also catch duplicate rows.
        left, right = {"spans": ("body", "trace_id"), "tickets": ("message", "team")}[
            table
        ]
        mismatches = db.execute(
            f"""
            SELECT count(*) FROM read_parquet(?) s FULL OUTER JOIN iceberg_scan(?) i USING (event_id)
            WHERE s.event_id IS NULL OR i.event_id IS NULL OR s.{left} IS DISTINCT FROM i.{left}
               OR s.{right} IS DISTINCT FROM i.{right}
        """,
            [str(inputs / "*.parquet"), str(latest)],
        ).fetchone()[0]
        if mismatches:
            raise RuntimeError(f"DuckDB iceberg_scan returned {mismatches} mismatches")
        # This includes retained snapshots for the separate rewrite benchmark.
        files = [str(path) for path in metadata.parent.rglob("*.parquet")]
        blooms = db.execute(
            """
            SELECT path_in_schema, count(bloom_filter_offset), coalesce(sum(bloom_filter_length), 0)
            FROM parquet_metadata(?) GROUP BY path_in_schema ORDER BY path_in_schema
        """,
            [files],
        ).fetchall()
    print(
        f"  DuckDB {duckdb.__version__} checked {len(counts)} snapshots and all {counts[-1]:,} rows",
        flush=True,
    )
    return {
        "version": duckdb.__version__,
        "snapshot_counts": counts,
        "mismatches": mismatches,
        "bloom_filters": {
            name: {"chunks": n, "bytes": size} for name, n, size in blooms
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lakeserve", default="lakeserve")
    parser.add_argument("--clickhouse", default="clickhouse")
    parser.add_argument("--variants", nargs="+", choices=VARIANTS, default=VARIANTS)
    parser.add_argument("--parts", type=int, default=8)
    parser.add_argument("--rows", type=int, default=131072, help="Rows per input file")
    parser.add_argument(
        "--warmup", type=int, default=4, help="Untimed probes per shape"
    )
    parser.add_argument(
        "--samples",
        type=int,
        default=100,
        help="Timed probes per shape and concurrency",
    )
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 8])
    parser.add_argument(
        "--verify-iceberg",
        action="store_true",
        help="Check each Lakeserve table with DuckDB",
    )
    parser.add_argument("--out", type=Path, default=Path("equality.json"))
    args = parser.parse_args()
    if (
        args.rows % (2 * SPANS)
        or min(args.rows, args.parts, args.samples, args.warmup, *args.clients) < 1
    ):
        parser.error("Rows per part must be a multiple of 16 and all counts positive")
    if max(args.clients) > args.samples * len(KINDS):
        parser.error("Too few queries to give each client at least one")
    if len(set(args.variants)) < len(args.variants):
        parser.error("Each variant must be listed once")
    if args.parts * args.rows // (2 * SPANS) < 1 + args.warmup + args.samples * len(
        args.clients
    ):
        parser.error("Too few keys for distinct probes, increase the data size")
    report = {
        "options": vars(args),
        "platform": platform.platform(),
        "cpus": os.cpu_count(),
        "pyarrow": pa.__version__,
        "variants": {},
    }
    binaries = {}
    for variant in args.variants:
        name = args.clickhouse if variant in CH_INDEXES else args.lakeserve
        found = shutil.which(name)
        if not found:
            parser.error(f"Missing executable {name}")
        binaries[variant] = Path(found).absolute()
    probes = workload(args)
    with tempfile.TemporaryDirectory(dir=os.getenv("SCRATCH")) as tmp:
        tmp = Path(tmp).absolute()
        inputs = tmp / "inputs"
        inputs.mkdir()
        generate(inputs, args.parts, args.rows)
        for variant in args.variants:
            binary = binaries[variant]
            with tempfile.TemporaryDirectory(dir=tmp) as work:
                version = subprocess.check_output(
                    [binary, "--version"], text=True
                ).strip()
                before = os.getloadavg()
                result = benchmark(variant, binary, inputs, Path(work), probes, args)
                result.update(
                    version=version,
                    loadavg_before=before,
                    loadavg_after=os.getloadavg(),
                )
                if args.verify_iceberg and variant in LS_PROPERTIES:
                    result["duckdb"] = verify_iceberg(inputs, Path(work), args)
                report["variants"][variant] = result
                args.out.write_text(json.dumps(report, default=str, indent=2) + "\n")


if __name__ == "__main__":
    main()
