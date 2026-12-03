"""Write benchmarks: Lakeserve over Spark Connect and ClickHouse over its native protocol.

  W1  bulk load: ClickBench `hits` from its 100 Parquet files, TPC-H lineitem from the SF100
      table's data files
  W2  small appends: ROWS rows per INSERT ... VALUES, CLIENTS concurrent clients, SECONDS long
  W3  transforming writes: `hits` partitioned by day and sorted by CounterID; an aggregate;
      lineitem partitioned by year or sorted by l_orderkey
  W4  DELETE and UPDATE on lineitem, on a clustered (l_shipdate) or scattered (l_orderkey)
      predicate selecting a fraction of the rows
  W5  ClickBench's 43 queries over the table W1 wrote

Every step is timed by the client from the statement to its completion: the Iceberg commit for
Lakeserve, and for ClickHouse the statement followed by `sync`, as ClickBench's load is timed.
For each step the CSV records rows per second, the server's CPU seconds (from /proc), its peak
resident memory (sampled), the bytes and files the step added to the table, and the object
storage requests made (Lakeserve's own counters; ClickHouse's S3 profile events). ClickHouse's
background merges in the minute after a load are recorded on a row of their own.

The driver runs on the engine's host. Lakeserve tables are created and dropped with Spark (the
SPARK endpoint, an Iceberg catalog shared with Lakeserve); Lakeserve itself only writes.

Usage: python run.py lakeserve|clickhouse STEP OUT.csv [ARGS...]
  setup                                 ClickHouse: create the database (Lakeserve: nothing)
  w1 hits|hits_lz4|lineitem|...         load one table (ClickHouse: hits, hits_unsorted,
                                        hits_s3, hits_local, lineitem)
  w1ctas hits|hits_lz4|lineitem         Lakeserve: load it by CREATE TABLE AS SELECT instead
  w2 ROWS CLIENTS SECONDS [async]       appends into a new table (async: ClickHouse async_insert)
  w3 part|partonly|agg|lpart|lsort      write a partitioned and sorted, partitioned or aggregated
                                        `hits`, or a partitioned or sorted lineitem
  w4 MODE [OPS]                         DML on lineitem, restoring it after each statement;
                                        Lakeserve MODE cow-v2|mor-v2|mor-v3, ClickHouse
                                        lightweight|mutation; OPS like delete:scattered:0.01,...
  w5 TABLE [RUNS]                       ClickBench queries over TABLE, RUNS times each (3)
Environment: LAKESERVE (sc://localhost:15402), SPARK (the Spark Connect endpoint for DDL),
LAKESERVE_PID_FILE (~/wb/ls.pid), LAKESERVE_METRICS (http://localhost:9474/metrics), DATABASE
(lakeserve_w_bench; ClickHouse wb), BUCKET (the tables are under s3://BUCKET/iceberg), AWS_REGION
(its region), LABEL (written to every row).
"""

import csv
import json
import os
import re
import resource
import subprocess
import sys
import threading
import time
import urllib.request

BENCH = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BENCH)
from workloads import clickbench  # noqa: E402

DATABASE = os.environ.get("DATABASE")
LABEL = os.environ.get("LABEL", "")
HITS_FILES = "lakeserve_w_bench.db/input/hits_parquet"
LINEITEM_FILES = "lakeserve_tpch_sf100.db/lineitem/data"

# Rows of lineitem SF100 shipped before these dates: 0.1%, 1% and 10% of the table.
SHIPDATE_BEFORE = {0.001: "1992-01-25", 0.01: "1992-03-17", 0.1: "1992-10-28"}
# Every K-th order: about 0.1%, 1% and 10% of the rows, spread over every file.
ORDERKEY_MODULUS = {0.001: 1000, 0.01: 100, 0.1: 10}
DEFAULT_OPS = [f"{op}:{pattern}:{fraction}" for op in ("delete", "update")
               for pattern in ("clustered", "scattered") for fraction in (0.001, 0.01, 0.1)]

FIELDS = ["label", "engine", "workload", "variant", "step", "seconds", "rows", "rows_per_s",
          "server_cpu_s", "cores", "client_cpu_s", "peak_rss_mb", "bytes_added", "files_added",
          "files_total", "bytes_total", "requests_write", "requests_read", "errors", "notes"]


def sh(command, **kwargs):
    return subprocess.run(command, shell=True, check=True, capture_output=True, text=True,
                          **kwargs).stdout


REGION = os.environ["AWS_REGION"]
BUCKET = os.environ["BUCKET"]
WAREHOUSE = f"s3://{BUCKET}/iceberg"
HTTPS = f"https://{BUCKET}.s3.{REGION}.amazonaws.com/iceberg"


class Process:
    """CPU and memory of a server process, read from /proc."""

    def __init__(self, pid, sudo=False):
        self.pid = pid
        self.sudo = sudo
        self.ticks = os.sysconf("SC_CLK_TCK")

    def read(self, name):
        path = f"/proc/{self.pid}/{name}"
        return sh(f"sudo cat {path}") if self.sudo else open(path).read()

    def cpu_seconds(self):
        fields = self.read("stat").rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / self.ticks

    def rss_bytes(self):
        found = re.search(r"VmRSS:\s+(\d+) kB", self.read("status"))
        return int(found.group(1)) * 1024 if found else 0

    def written_bytes(self):
        found = re.search(r"write_bytes: (\d+)", sh(f"sudo cat /proc/{self.pid}/io"))
        return int(found.group(1))


class Sampler:
    """Peak resident memory of a process while a step runs."""

    def __init__(self, process):
        self.process = process
        self.peak = 0
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)

    def run(self):
        while not self.done.is_set():
            try:
                self.peak = max(self.peak, self.process.rss_bytes())
            except Exception:
                pass
            self.done.wait(0.25)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.done.set()
        self.thread.join()


def client_cpu():
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


class Lakeserve:
    name = "lakeserve"

    def __init__(self):
        from pyspark.sql import SparkSession

        self.SparkSession = SparkSession
        self.remote = os.environ.get("LAKESERVE", "sc://localhost:15402")
        self.database = DATABASE or "lakeserve_w_bench"
        self.metrics = os.environ.get("LAKESERVE_METRICS", "http://localhost:9474/metrics")
        pid_file = os.path.expanduser(os.environ.get("LAKESERVE_PID_FILE", "~/wb/ls.pid"))
        self.process = Process(int(open(pid_file).read()))
        self.session = self.connect()
        self._spark = None

    def connect(self):
        session = self.SparkSession.builder.remote(self.remote).create()
        session.conf.set("lakeserve.reuse.enabled", "false")
        return session

    @property
    def spark(self):
        """The Spark reference that creates, alters and drops the tables."""
        if self._spark is None:
            self._spark = self.SparkSession.builder.remote(os.environ["SPARK"]).create()
        return self._spark

    def ddl(self, *statements):
        for statement in statements:
            self.spark.sql(statement).collect()

    def sql(self, statement, session=None):
        return (session or self.session).sql(statement).collect()

    def table(self, name):
        return name if "." in name else f"{self.database}.{name}"

    def create(self, name, select, properties=None, extra=()):
        """Drops and creates `name` with Spark, with the schema of `select`."""
        props = {"format-version": "2", **(properties or {})}
        options = ", ".join(f"'{k}'='{v}'" for k, v in props.items())
        table = self.table(name)
        self.ddl(f"CREATE NAMESPACE IF NOT EXISTS {self.database}",
                 f"DROP TABLE IF EXISTS {table} PURGE")
        partition = ""
        for clause in extra:
            if clause.startswith("PARTITIONED BY"):
                partition = clause
        self.ddl(f"CREATE TABLE {table} USING iceberg {partition} TBLPROPERTIES ({options}) "
                 f"AS SELECT * FROM ({select}) LIMIT 0")
        for clause in extra:
            if not clause.startswith("PARTITIONED BY"):
                self.ddl(f"ALTER TABLE {table} {clause}")

    def counters(self):
        text = urllib.request.urlopen(self.metrics, timeout=10).read().decode()
        out = {}
        for line in text.splitlines():
            m = re.match(r"lakeserve_object_store_(\w+?)_(requests|bytes)_total(?:\{[^}]*\})? (\S+)",
                         line)
            if m:
                key = f"{m.group(1)}_{m.group(2)}"
                out[key] = out.get(key, 0) + float(m.group(3))
        return out

    @staticmethod
    def requests(before, after):
        delta = {k: after.get(k, 0) - before.get(k, 0) for k in after}
        return (int(delta.get("write_requests", 0)),
                int(sum(v for k, v in delta.items() if k.endswith("_requests")
                        and k != "write_requests")),
                {k: int(v) for k, v in delta.items() if v})

    def storage(self, name):
        """(objects, bytes) under the table's data and metadata directories."""
        out = {"data": [0, 0], "metadata": [0, 0]}
        location = f"{WAREHOUSE}/{self.database}.db/{name}/"
        listing = subprocess.run(["aws", "s3", "ls", "--recursive", location],
                                 capture_output=True, text=True).stdout
        for line in listing.splitlines():
            parts = line.split()
            if len(parts) == 4:
                kind = "metadata" if "/metadata/" in parts[3] else "data"
                out[kind][0] += 1
                out[kind][1] += int(parts[2])
        return out

    def metadata(self, name):
        """The table's current metadata JSON, from the catalog's pointer."""
        location = json.loads(sh(
            f"aws glue get-table --region {REGION} --database-name {self.database} "
            f"--name {name} --query Table.Parameters.metadata_location --output json"))
        return json.loads(sh(f"aws s3 cp {location} -"))

    def snapshot_summary(self, name):
        meta = self.metadata(name)
        current = meta.get("current-snapshot-id")
        snapshots = meta.get("snapshots", [])
        for snapshot in snapshots:
            if snapshot["snapshot-id"] == current:
                return current, len(snapshots), snapshot.get("summary", {})
        return current, len(snapshots), {}

    def close(self):
        self.session.stop()
        if self._spark is not None:
            self._spark.stop()


class ClickHouse:
    name = "clickhouse"

    def __init__(self):
        from clickhouse_driver import Client

        self.Client = Client
        self.database = DATABASE or "wb"
        pid = int(sh("sudo cat /var/run/clickhouse-server/clickhouse-server.pid"))
        self.process = Process(pid, sudo=False)
        self.client = self.connect()

    def connect(self, **settings):
        return self.Client("localhost", settings={"use_query_cache": 0,
                                                  "use_query_condition_cache": 0, **settings},
                           send_receive_timeout=7200, sync_request_timeout=7200)

    def sql(self, statement, client=None, **settings):
        return (client or self.client).execute(statement, settings=settings or None)

    def table(self, name):
        return name if "." in name else f"{self.database}.{name}"

    def counters(self):
        rows = self.sql("SELECT event, value FROM system.events WHERE event LIKE 'S3%' "
                        "OR event LIKE 'DiskS3%' OR event IN ('MergedRows', 'Merge')")
        out = dict(rows)
        out["io_write_bytes"] = self.process.written_bytes()
        return out

    @staticmethod
    def requests(before, after):
        delta = {k: after.get(k, 0) - before.get(k, 0) for k in after}
        writes = sum(v for k, v in delta.items() if k in (
            "S3PutObject", "S3UploadPart", "S3CreateMultipartUpload",
            "S3CompleteMultipartUpload", "S3DeleteObjects", "S3CopyObject"))
        reads = sum(v for k, v in delta.items() if k in (
            "S3GetObject", "S3HeadObject", "S3ListObjects"))
        return int(writes), int(reads), {k: int(v) for k, v in delta.items() if v}

    def parts(self, name):
        rows = self.sql(
            "SELECT count(), sum(rows), sum(bytes_on_disk), sum(data_compressed_bytes), "
            "sum(data_uncompressed_bytes) FROM system.parts "
            f"WHERE database = '{self.database}' AND table = '{name}' AND active")
        return rows[0]

    def merges_since(self, name, since):
        rows = self.sql(
            "SELECT count(), sum(duration_ms) FROM system.part_log "
            f"WHERE database = '{self.database}' AND table = '{name}' "
            f"AND event_type = 'MergeParts' AND event_time >= toDateTime({int(since)})")
        return rows[0]

    def sync(self):
        subprocess.run(["sync"], check=True)

    def close(self):
        self.client.disconnect()


class Recorder:
    def __init__(self, engine, out):
        self.engine = engine
        new = not os.path.exists(out)
        self.file = open(out, "a", newline="")
        self.writer = csv.DictWriter(self.file, FIELDS)
        if new:
            self.writer.writeheader()

    def measure(self, workload, variant, step, run, rows=None):
        """Runs `run()` and records one row; `run` returns the rows written if `rows` is None."""
        engine = self.engine
        before = engine.counters()
        cpu0, client0 = engine.process.cpu_seconds(), client_cpu()
        error = ""
        start = time.perf_counter()
        with Sampler(engine.process) as sampler:
            try:
                result = run()
            except Exception as e:  # record the failure and continue, as ClickBench does
                result, error = None, str(e).strip().splitlines()[0][:400] if str(e) else repr(e)
        seconds = time.perf_counter() - start
        cpu = engine.process.cpu_seconds() - cpu0
        client = client_cpu() - client0
        after = engine.counters()
        writes, reads, delta = engine.requests(before, after)
        if rows is None:
            rows = result if isinstance(result, int) else 0
        row = {
            "label": LABEL, "engine": engine.name, "workload": workload, "variant": variant,
            "step": step, "seconds": f"{seconds:.3f}", "rows": rows,
            "rows_per_s": f"{rows / seconds:.0f}" if seconds and rows else "",
            "server_cpu_s": f"{cpu:.2f}", "cores": f"{cpu / seconds:.2f}" if seconds else "",
            "client_cpu_s": f"{client:.2f}", "peak_rss_mb": f"{sampler.peak / 2**20:.0f}",
            "requests_write": writes, "requests_read": reads, "errors": error,
        }
        return row, delta, result

    def write(self, row, **notes):
        row["notes"] = json.dumps(notes, default=str, sort_keys=True) if notes else ""
        self.writer.writerow(row)
        self.file.flush()
        shown = {k: row.get(k) for k in ("workload", "variant", "step", "seconds", "rows_per_s",
                                         "server_cpu_s", "cores", "peak_rss_mb", "bytes_added",
                                         "files_added", "errors")}
        print(json.dumps(shown), flush=True)


# --- Lakeserve -------------------------------------------------------------------------------

def lakeserve_hits_select(engine):
    """ClickBench's raw files to the typed `hits` schema, as bench/datagen/clickbench.sql does."""
    schema = engine.session.table("lakeserve_clickbench.hits").schema
    columns = []
    for field in schema.fields:
        name, kind = field.name, field.dataType.simpleString()
        if kind == "string":
            columns.append(f"CAST({name} AS STRING) AS {name}")
        elif kind.startswith("timestamp"):
            columns.append(f"CAST(timestamp_seconds({name}) AS TIMESTAMP) AS {name}")
        elif kind == "date":
            columns.append(f"date_add(DATE '1970-01-01', CAST({name} AS INT)) AS {name}")
        else:
            columns.append(f"CAST({name} AS {kind.upper()}) AS {name}")
    return f"SELECT {', '.join(columns)} FROM parquet.`s3://{BUCKET}/iceberg/{HITS_FILES}/`"


def lakeserve_storage_row(engine, recorder, row, delta, name, before, **notes):
    after = engine.storage(name)
    row["bytes_added"] = sum(after[k][1] - before[k][1] for k in after)
    row["files_added"] = after["data"][0] - before["data"][0]
    row["files_total"] = after["data"][0]
    row["bytes_total"] = after["data"][1]
    try:
        snapshot, snapshots, summary = engine.snapshot_summary(name)
    except Exception as e:
        snapshot, snapshots, summary = None, None, {"error": str(e)[:200]}
    if not row["rows"] and summary.get("added-records") and row["workload"] != "W4":
        # The rows the commit added; a count right after it can see the table's previous state.
        row["rows"] = int(summary["added-records"])
        row["rows_per_s"] = f"{row['rows'] / float(row['seconds']):.0f}"
    recorder.write(row, requests=delta, metadata_objects=after["metadata"][0],
                   metadata_bytes=after["metadata"][1], snapshots=snapshots, snapshot=snapshot,
                   summary=summary, **notes)


LAKESERVE_W1 = {
    "hits": ({}, None),
    "hits_lz4": ({"write.parquet.compression-codec": "lz4"}, None),
    "lineitem": ({}, "SELECT * FROM lakeserve_tpch_sf100.lineitem"),
}


def lakeserve_w1(engine, recorder, name):
    properties, select = LAKESERVE_W1[name]
    hits = select is None
    engine.create(name, "SELECT * FROM lakeserve_clickbench.hits" if hits else select, properties)
    select = lakeserve_hits_select(engine) if hits else select
    before = engine.storage(name)
    table = engine.table(name)

    row, delta, _ = recorder.measure("W1", name, "insert-select",
                                     lambda: engine.sql(f"INSERT INTO {table} {select}"), rows=0)
    lakeserve_storage_row(engine, recorder, row, delta, name, before, properties=properties)


def lakeserve_w1_ctas(engine, recorder, name):
    """W1 as one CREATE TABLE AS SELECT by Lakeserve: the table appears with its data."""
    properties, select = LAKESERVE_W1[name]
    hits = select is None
    select = lakeserve_hits_select(engine) if hits else select
    table = engine.table(f"{name}_ctas")
    engine.ddl(f"CREATE NAMESPACE IF NOT EXISTS {engine.database}", f"DROP TABLE IF EXISTS {table} PURGE")
    props = {"format-version": "2", **properties}
    options = ", ".join(f"'{k}'='{v}'" for k, v in props.items())
    before = {"data": [0, 0], "metadata": [0, 0]}
    row, delta, _ = recorder.measure(
        "W1", f"{name}_ctas", "ctas",
        lambda: engine.sql(f"CREATE TABLE {table} USING iceberg TBLPROPERTIES ({options}) AS {select}"),
        rows=0)
    lakeserve_storage_row(engine, recorder, row, delta, f"{name}_ctas", before, properties=properties)


def lakeserve_w3(engine, recorder, kind):
    source = engine.table("hits")
    if kind in ("part", "partonly"):
        name = f"hits_{kind}"
        clauses = ["PARTITIONED BY (days(EventDate))"]
        if kind == "part":
            clauses.append("WRITE ORDERED BY CounterID")
        engine.create(name, "SELECT * FROM lakeserve_clickbench.hits", {}, clauses)
        statement = f"INSERT INTO {engine.table(name)} SELECT * FROM {source}"
    elif kind in ("lpart", "lsort"):
        name = f"lineitem_{kind[1:]}"
        clauses = (["PARTITIONED BY (years(l_shipdate))"] if kind == "lpart"
                   else ["WRITE ORDERED BY l_orderkey"])
        engine.create(name, "SELECT * FROM lakeserve_tpch_sf100.lineitem", {}, clauses)
        statement = (f"INSERT INTO {engine.table(name)} "
                     f"SELECT * FROM {engine.table('lineitem')}")
    else:
        name = "hits_agg"
        select = (f"SELECT CounterID, EventDate, count(*) AS hits, count(DISTINCT UserID) AS users, "
                  f"sum(ResolutionWidth) AS width, max(EventTime) AS last_event "
                  f"FROM {{}} GROUP BY CounterID, EventDate")
        engine.create(name, select.format("lakeserve_clickbench.hits"))
        # The column list is explicit: without it the aggregate's columns are written into the
        # wrong target columns.
        statement = (f"INSERT INTO {engine.table(name)} "
                     f"(CounterID, EventDate, hits, users, width, last_event) "
                     f"{select.format(source)}")
    before = engine.storage(name)

    row, delta, _ = recorder.measure("W3", kind, "insert-select", lambda: engine.sql(statement),
                                     rows=0)
    lakeserve_storage_row(engine, recorder, row, delta, name, before, source=source)


def lakeserve_w4(engine, recorder, mode, ops):
    name = "lineitem"
    table = engine.table(name)
    write_mode = "copy-on-write" if mode.startswith("cow") else "merge-on-read"
    version = mode.split("-")[1][1:]
    engine.ddl(f"ALTER TABLE {table} SET TBLPROPERTIES ('format-version'='{version}', "
               f"'write.delete.mode'='{write_mode}', 'write.update.mode'='{write_mode}')")
    base, _, _ = engine.snapshot_summary(name)
    for op in ops:
        kind, pattern, fraction = op.split(":")
        fraction = float(fraction)
        where = (f"l_shipdate < DATE '{SHIPDATE_BEFORE[fraction]}'" if pattern == "clustered"
                 else f"l_orderkey % {ORDERKEY_MODULUS[fraction]} = 0")
        statement = (f"DELETE FROM {table} WHERE {where}" if kind == "delete"
                     else f"UPDATE {table} SET l_comment = 'w4 update' WHERE {where}")
        before = engine.storage(name)
        row, delta, _ = recorder.measure(
            "W4", f"{mode}:{kind}:{pattern}:{fraction}", kind,
            lambda: engine.sql(statement), rows=0)
        lakeserve_storage_row(engine, recorder, row, delta, name, before, statement=statement)
        engine.ddl(f"CALL glue.system.rollback_to_snapshot('{table}', {base})")


def lakeserve_w5(engine, recorder, name, runs):
    queries = clickbench()
    for number, sql in enumerate((q.strip().rstrip(";") for q in queries if q.strip()), start=1):
        sql = re.sub(r"\bhits\b", engine.table(name), sql)
        for run in range(1, runs + 1):
            row, delta, result = recorder.measure(
                "W5", name, f"q{number}", lambda: len(engine.sql(sql)), rows=0)
            recorder.write(row, run=run, result_rows=result, requests=delta)


# --- ClickHouse ------------------------------------------------------------------------------

def clickhouse_hits_columns(engine):
    """ClickBench's `hits` columns, typed from its Parquet files as ClickBench's DDL types them."""
    described = engine.sql(f"DESCRIBE s3('{HTTPS}/{HITS_FILES}/hits_0.parquet')")
    columns = []
    for name, kind, *_ in described:
        kind = re.sub(r"^Nullable\((.*)\)$", r"\1", kind)
        if name in ("EventTime", "ClientEventTime", "LocalEventTime"):
            kind = "DateTime"
        elif name == "EventDate":
            kind = "Date"
        columns.append(f"{name} {kind}")
    return ", ".join(columns)


CLICKBENCH_KEY = "CounterID, EventDate, UserID, EventTime, WatchID"
LINEITEM_COLUMNS = (
    "l_orderkey Int64, l_partkey Int64, l_suppkey Int64, l_linenumber Int32, "
    "l_quantity Decimal(15, 2), l_extendedprice Decimal(15, 2), l_discount Decimal(15, 2), "
    "l_tax Decimal(15, 2), l_returnflag String, l_linestatus String, l_shipdate Date, "
    "l_commitdate Date, l_receiptdate Date, l_shipinstruct String, l_shipmode String, "
    "l_comment String")


def clickhouse_create(engine, name, columns, layout):
    engine.sql(f"DROP TABLE IF EXISTS {engine.table(name)} SYNC")
    engine.sql(f"CREATE TABLE {engine.table(name)} ({columns}) ENGINE = MergeTree {layout}")


def clickhouse_load(engine, recorder, workload, variant, name, statement, settings, **notes):
    since = time.time()
    io_before = engine.process.written_bytes()

    def run():
        engine.sql(statement, **settings)
        engine.sync()
        return engine.sql(f"SELECT count() FROM {engine.table(name)}")[0][0]

    row, delta, rows = recorder.measure(workload, variant, "insert-select", run)
    parts, _, on_disk, compressed, uncompressed = engine.parts(name)
    row["bytes_added"] = engine.process.written_bytes() - io_before
    row["files_added"] = row["files_total"] = parts
    row["bytes_total"] = on_disk
    merges = engine.merges_since(name, since)
    recorder.write(row, requests=delta, compressed=compressed, uncompressed=uncompressed,
                   merges_during=merges, statement=statement[:300], settings=settings, **notes)
    # Background merges after the statement, counted apart from it.
    cpu0, io0, since = engine.process.cpu_seconds(), engine.process.written_bytes(), time.time()
    time.sleep(60)
    parts_after = engine.parts(name)
    recorder.write({
        "label": LABEL, "engine": engine.name, "workload": workload, "variant": variant,
        "step": "merges-60s", "seconds": "60", "server_cpu_s":
        f"{engine.process.cpu_seconds() - cpu0:.2f}",
        "bytes_added": engine.process.written_bytes() - io0, "files_total": parts_after[0],
        "bytes_total": parts_after[2]}, merges=engine.merges_since(name, since))


def clickhouse_w1(engine, recorder, name):
    hits = name.startswith("hits")
    # Input read from S3 on every run, as Lakeserve's is: no filesystem cache for s3().
    settings = {"max_insert_threads": 4, "enable_filesystem_cache": 0}
    if hits:
        columns = clickhouse_hits_columns(engine)
        source = f"s3('{HTTPS}/{HITS_FILES}/hits_*.parquet')"
        if name == "hits_local":
            # user_files/hits links to the local copy of the same files.
            source = "file('hits/hits_*.parquet')"
        layout = {"hits_unsorted": "ORDER BY tuple()",
                  "hits_s3": f"PRIMARY KEY ({CLICKBENCH_KEY}) SETTINGS storage_policy = 's3wb'",
                  }.get(name, f"PRIMARY KEY ({CLICKBENCH_KEY}) SETTINGS storage_policy = 'nvme'")
        if name == "hits_unsorted":
            layout += " SETTINGS storage_policy = 'nvme'"
    else:
        columns = LINEITEM_COLUMNS
        source = f"s3('{HTTPS}/{LINEITEM_FILES}/*.parquet')"
        layout = ("ORDER BY (l_shipdate, l_orderkey, l_linenumber) "
                  "SETTINGS storage_policy = 'nvme'")
    clickhouse_create(engine, name, columns, layout)
    statement = f"INSERT INTO {engine.table(name)} SELECT * FROM {source}"
    clickhouse_load(engine, recorder, "W1", name, name, statement, settings, layout=layout)


def clickhouse_w3(engine, recorder, kind):
    source = engine.table("hits")
    columns = clickhouse_hits_columns(engine)
    if kind in ("part", "partonly"):
        name = f"hits_{kind}"
        order = "CounterID" if kind == "part" else "tuple()"
        clickhouse_create(engine, name, columns,
                          f"PARTITION BY toDate(EventDate) ORDER BY {order} "
                          "SETTINGS storage_policy = 'nvme'")
        statement = f"INSERT INTO {engine.table(name)} SELECT * FROM {source}"
    elif kind in ("lpart", "lsort"):
        name = f"lineitem_{kind[1:]}"
        layout = ("PARTITION BY toYear(l_shipdate) ORDER BY tuple()" if kind == "lpart"
                  else "ORDER BY l_orderkey")
        clickhouse_create(engine, name, LINEITEM_COLUMNS,
                          f"{layout} SETTINGS storage_policy = 'nvme'")
        statement = (f"INSERT INTO {engine.table(name)} "
                     f"SELECT * FROM {engine.table('lineitem')}")
    else:
        name = "hits_agg"
        clickhouse_create(engine, name,
                          "CounterID Int32, EventDate Date, hits UInt64, users UInt64, "
                          "width Int64, last_event DateTime",
                          "ORDER BY (CounterID, EventDate) SETTINGS storage_policy = 'nvme'")
        statement = (f"INSERT INTO {engine.table(name)} SELECT CounterID, EventDate, count(), "
                     f"uniqExact(UserID), sum(ResolutionWidth), max(EventTime) FROM {source} "
                     "GROUP BY CounterID, EventDate")
    clickhouse_load(engine, recorder, "W3", kind, name, statement, {"max_insert_threads": 4})


def clickhouse_w4(engine, recorder, mode, ops):
    base, name = engine.table("lineitem_w4base"), "lineitem_w4"
    table = engine.table(name)
    if not engine.sql(f"EXISTS TABLE {base}")[0][0]:
        # Lightweight updates need the block number and offset columns.
        engine.sql(f"CREATE TABLE {base} ({LINEITEM_COLUMNS}) ENGINE = MergeTree "
                   "ORDER BY (l_shipdate, l_orderkey, l_linenumber) SETTINGS "
                   "storage_policy = 'nvme', enable_block_number_column = 1, "
                   "enable_block_offset_column = 1")
        engine.sql(f"INSERT INTO {base} SELECT * FROM {engine.table('lineitem')}",
                   max_insert_threads=4)
        time.sleep(120)
    for op in ops:
        kind, pattern, fraction = op.split(":")
        fraction = float(fraction)
        where = (f"l_shipdate < '{SHIPDATE_BEFORE[fraction]}'" if pattern == "clustered"
                 else f"l_orderkey % {ORDERKEY_MODULUS[fraction]} = 0")
        engine.sql(f"DROP TABLE IF EXISTS {table} SYNC")
        engine.sql(f"CREATE TABLE {table} AS {base}")
        engine.sql(f"ALTER TABLE {table} ATTACH PARTITION tuple() FROM {base}")
        if mode == "lightweight":
            statement = (f"DELETE FROM {table} WHERE {where}" if kind == "delete" else
                         f"UPDATE {table} SET l_comment = 'w4 update' WHERE {where}")
            settings = {"lightweight_deletes_sync": 2, "allow_experimental_lightweight_update": 1}
        else:
            statement = (f"ALTER TABLE {table} DELETE WHERE {where}" if kind == "delete" else
                         f"ALTER TABLE {table} UPDATE l_comment = 'w4 update' WHERE {where}")
            settings = {"mutations_sync": 2}
        io_before = engine.process.written_bytes()
        parts_before = engine.parts(name)

        def run():
            engine.sql(statement, **settings)
            engine.sync()

        row, delta, _ = recorder.measure("W4", f"{mode}:{kind}:{pattern}:{fraction}", kind, run,
                                         rows=0)
        parts = engine.parts(name)
        row["bytes_added"] = engine.process.written_bytes() - io_before
        row["files_added"] = parts[0] - parts_before[0]
        row["files_total"], row["bytes_total"] = parts[0], parts[2]
        patches = engine.sql(f"SELECT count(), sum(rows) FROM system.parts WHERE active AND "
                             f"database = '{engine.database}' AND table LIKE '%{name}%' "
                             "AND name LIKE 'patch%'")[0]
        recorder.write(row, requests=delta, statement=statement, settings=settings,
                       patch_parts=patches)
    engine.sql(f"DROP TABLE IF EXISTS {table} SYNC")


def clickhouse_w5(engine, recorder, name, runs):
    queries = clickbench("clickhouse")
    for number, sql in enumerate((q.strip().rstrip(";") for q in queries if q.strip()), start=1):
        sql = re.sub(r"\bhits\b", engine.table(name), sql)
        for run in range(1, runs + 1):
            row, delta, result = recorder.measure(
                "W5", name, f"q{number}", lambda: len(engine.sql(sql)), rows=0)
            recorder.write(row, run=run, result_rows=result, requests=delta)


# --- W2: small appends -----------------------------------------------------------------------

def lineitem_rows(seed, count, clickhouse):
    """`count` lineitem-shaped rows as SQL VALUES text, the same rows for both dialects."""
    import random

    rng = random.Random(seed)
    date = (lambda d: f"'{d}'") if clickhouse else (lambda d: f"DATE'{d}'")
    flags, modes = "ANR", ["AIR", "MAIL", "SHIP", "TRUCK", "RAIL", "FOB", "REG AIR"]
    rows = []
    for i in range(count):
        key = seed * 10_000_000 + i
        day = f"199{rng.randint(2, 8)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}"
        rows.append(
            f"({key},{rng.randint(1, 20_000_000)},{rng.randint(1, 1_000_000)},{i % 7 + 1},"
            f"{rng.randint(1, 50)}.00,{rng.randint(90_000, 10_000_000) / 100:.2f},"
            f"0.0{rng.randint(0, 9)},0.0{rng.randint(0, 8)},'{flags[i % 3]}','{'OF'[i % 2]}',"
            f"{date(day)},{date(day)},{date(day)},'DELIVER IN PERSON','{modes[i % 7]}',"
            f"'synthetic row {key} for the append benchmark')")
    return ",".join(rows)


def w2(engine, recorder, rows, clients, seconds, async_insert):
    variant = f"{rows}x{clients}" + (":async" if async_insert else "")
    name = f"w2_{rows}_{clients}" + ("_async" if async_insert else "")
    clickhouse = engine.name == "clickhouse"
    if clickhouse:
        clickhouse_create(engine, name, LINEITEM_COLUMNS,
                          "ORDER BY (l_orderkey, l_linenumber) SETTINGS storage_policy = 'nvme'")
        settings = ({"async_insert": 1, "wait_for_async_insert": 1} if async_insert
                    else {"async_insert": 0})
        sessions = [engine.connect(**settings) for _ in range(clients)]
    else:
        engine.create(name, "SELECT * FROM lakeserve_tpch_sf1.lineitem")
        sessions = [engine.connect() for _ in range(clients)]
    table = engine.table(name)
    statements = [f"INSERT INTO {table} VALUES {lineitem_rows(seed, rows, clickhouse)}"
                  for seed in range(1, 1 + min(8, max(clients, 4)))]
    latencies, errors = [[] for _ in sessions], [[] for _ in sessions]
    before = engine.storage(name) if not clickhouse else None
    io_before = engine.process.written_bytes() if clickhouse else 0

    def client(index):
        deadline = time.perf_counter() + seconds
        n = index
        while time.perf_counter() < deadline:
            start = time.perf_counter()
            try:
                engine.sql(statements[n % len(statements)], sessions[index])
                latencies[index].append(time.perf_counter() - start)
            except Exception as e:
                errors[index].append(str(e).strip().splitlines()[0][:200] if str(e) else repr(e))
            n += clients

    def run():
        threads = [threading.Thread(target=client, args=(i,)) for i in range(clients)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if clickhouse:
            engine.sync()
        done = sum(len(x) for x in latencies)
        return done * rows

    row, delta, written = recorder.measure("W2", variant, "appends", run)
    done = sorted(x for xs in latencies for x in xs)
    failed = [e for es in errors for e in es]
    pct = (lambda p: f"{done[min(len(done) - 1, int(p * len(done)))] * 1000:.1f}") if done else (
        lambda p: "")
    count = engine.sql(f"SELECT count(*) FROM {table}")[0][0]
    row["errors"] = f"{len(failed)} failed" + (f": {failed[0]}" if failed else "")
    notes = dict(inserts=len(done), failed=len(failed), count=count, p50_ms=pct(0.5),
                 p90_ms=pct(0.9), p99_ms=pct(0.99), max_ms=pct(1.0),
                 distinct_errors=sorted(set(failed))[:5])
    if clickhouse:
        parts = engine.parts(name)
        row["bytes_added"] = engine.process.written_bytes() - io_before
        row["files_added"] = row["files_total"] = parts[0]
        row["bytes_total"] = parts[2]
        recorder.write(row, requests=delta, **notes)
    else:
        lakeserve_storage_row(engine, recorder, row, delta, name, before, **notes)
    # Reads after the appends, and for ClickHouse after compaction too: Lakeserve leaves compaction
    # to Spark or the catalog's table optimizers.
    probe = (f"SELECT count(*), sum(l_quantity), max(l_shipdate) FROM {table} "
             "WHERE l_shipmode = 'MAIL'")
    for step in ("read", "read"):
        r, d, _ = recorder.measure("W2", variant, step, lambda: engine.sql(probe), rows=0)
        recorder.write(r, requests=d)
    if clickhouse:
        compact = f"OPTIMIZE TABLE {table} FINAL"
        r, d, _ = recorder.measure("W2", variant, "compact", lambda: engine.sql(compact), rows=0)
        recorder.write(r, requests=d, statement=compact)
        for step in ("read-after-compact", "read-after-compact"):
            r, d, _ = recorder.measure("W2", variant, step, lambda: engine.sql(probe), rows=0)
            recorder.write(r, requests=d)
    else:
        recorder.write({"label": LABEL, "engine": engine.name, "workload": "W2", "variant": variant,
                        "step": "compact"},
                       skipped="Lakeserve leaves compaction to Spark or the catalog's table optimizers")
    for s in sessions:
        if clickhouse:
            s.disconnect()
        else:
            s.stop()


def main():
    engine_name, step, out = sys.argv[1:4]
    args = sys.argv[4:]
    engine = Lakeserve() if engine_name == "lakeserve" else ClickHouse()
    recorder = Recorder(engine, out)
    lake = engine_name == "lakeserve"
    if step == "setup":
        if not lake:
            engine.sql(f"CREATE DATABASE IF NOT EXISTS {engine.database}")
    elif step == "w1":
        (lakeserve_w1 if lake else clickhouse_w1)(engine, recorder, args[0])
    elif step == "w1ctas" and lake:
        lakeserve_w1_ctas(engine, recorder, args[0])
    elif step == "w2":
        w2(engine, recorder, int(args[0]), int(args[1]), float(args[2]),
           len(args) > 3 and args[3] == "async")
    elif step == "w3":
        (lakeserve_w3 if lake else clickhouse_w3)(engine, recorder, args[0])
    elif step == "w4":
        ops = args[1].split(",") if len(args) > 1 else DEFAULT_OPS
        (lakeserve_w4 if lake else clickhouse_w4)(engine, recorder, args[0], ops)
    elif step == "w5":
        runs = int(args[1]) if len(args) > 1 else 3
        (lakeserve_w5 if lake else clickhouse_w5)(engine, recorder, args[0], runs)
    else:
        raise SystemExit(f"unknown step {step}")
    engine.close()


if __name__ == "__main__":
    main()
