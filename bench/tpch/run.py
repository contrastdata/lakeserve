"""The 22 TPC-H queries in sequence, on Lakeserve or ClickHouse over the same Iceberg tables,
or on Snowflake over its own managed Iceberg copies.

The server restarts once with empty caches (Snowflake: the warehouse resumes once, with the
result cache off); then PASSES passes run all 22 queries in order (the first pass is cold, the
rest warm). Queries are DataFusion's benchmark queries (Q15 as a CTE, so no view is created in
the catalog), with table names qualified per engine. Each result is fetched whole; Lakeserve's as
Arrow and ClickHouse's as text lines, so that neither builds a Python object per row.

Usage: python run.py lakeserve|clickhouse|snowflake|trino|duckdb|datafusion DATABASE OUT.csv
  DATABASE is the Iceberg namespace (lakeserve_tpch_sf100), or for Snowflake the table prefix
  in BENCH_DB.ICE (tpch_sf100).
Environment: RESTART, REMOTE, URL, FMT (ClickHouse table names), PASSES (3), TIMEOUT (seconds per query, 900), QUERIES (a
space-separated subset, all 22 by default);
Snowflake: WAREHOUSE, SIZE, SF_ACCOUNT, SF_USER, SF_SCHEMA, SF_KEEP_RUNNING, SNOWFLAKE_KEY_FILE or
SF_KEY_SECRET; see snowflake/run_queries.py.
DuckDB and DataFusion read the tables' Parquet files from FILES/<table>/ on local NVMe; DATAFUSION_CLI, DATAFUSION_MEMORY (24G).
"""

import csv
import os
import pathlib
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request

ENGINE, DB, OUT = sys.argv[1], sys.argv[2], sys.argv[3]
PASSES = int(os.environ.get("PASSES", "3"))
QUERIES = [int(n) for n in os.environ.get("QUERIES", " ".join(map(str, range(1, 23)))).split()]
TIMEOUT = int(os.environ.get("TIMEOUT", "900"))
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from workloads import TPCH_TABLES, tpch  # noqa: E402


class Lakeserve:
    fmt = DB + ".{}"

    def __init__(self):
        from pyspark.sql import SparkSession

        subprocess.run(
            os.environ.get("RESTART", "~/run-lakeserve.sh --cold"), shell=True, check=True,
            capture_output=True,
        )
        self.spark = SparkSession.builder.remote(
            os.environ.get("REMOTE", "sc://localhost:15002")
        ).getOrCreate()
        self.spark.conf.set("lakeserve.reuse.enabled", "false")
        # Untimed, as ClickHouse's readiness check.
        self.spark.sql("SELECT 1").collect()

    def run(self, sql):
        return self.spark.sql(sql).toArrow().num_rows


class ClickHouse:
    # FMT reads the tables through a table function instead, e.g. icebergCluster over each table.
    fmt = os.environ.get("FMT", DB + ".{}")
    # Correlated subqueries (Q2, Q4, Q17, Q20, Q21, Q22) and SQL-standard outer-join NULLs (Q13).
    settings = {"allow_experimental_correlated_subqueries": "1", "join_use_nulls": "1"}

    def __init__(self):
        self.url = os.environ.get("URL", "http://localhost:8123/")
        subprocess.run(
            os.environ.get(
                "RESTART",
                "sudo systemctl stop clickhouse-server && sudo rm -rf /data/clickhouse-cache/* "
                "&& sudo systemctl start clickhouse-server",
            ),
            shell=True, check=True, capture_output=True,
        )
        for _ in range(300):
            try:
                self.run("SELECT 1")
                return
            except Exception:
                time.sleep(0.2)
        raise RuntimeError("ClickHouse did not start")

    def run(self, sql):
        url = self.url + "?" + urllib.parse.urlencode(self.settings)
        request = urllib.request.Request(url, data=sql.encode())
        return len(urllib.request.urlopen(request, timeout=TIMEOUT).read().decode().splitlines())


class Snowflake:
    fmt = "BENCH_DB." + os.environ.get("SF_SCHEMA", "ICE") + "." + DB.upper() + "_{}"

    def __init__(self):
        import snowflake.connector

        sys.path.insert(0, str(HERE.parent / "snowflake"))
        from run_queries import SCHEMA, private_key, resize, resume, suspend

        self.suspend = suspend
        self.warehouse = os.environ["WAREHOUSE"]
        self.connection = snowflake.connector.connect(
            account=os.environ["SF_ACCOUNT"], user=os.environ["SF_USER"],
            private_key=private_key(), role="BENCH_ROLE", database="BENCH_DB", schema=SCHEMA,
            warehouse=self.warehouse, login_timeout=60,
        )
        self.cursor = self.connection.cursor()
        self.cursor.execute("ALTER SESSION SET USE_CACHED_RESULT = FALSE")
        if os.environ.get("SIZE"):
            resize(self.cursor, self.warehouse, os.environ["SIZE"])
        suspend(self.cursor, self.warehouse)
        resume(self.cursor, self.warehouse)

    @staticmethod
    def dialect(sql):
        # Spark's interval '3' month and substring(x from 1 for 2) in Snowflake's spelling.
        sql = re.sub(r"(?i)interval\s+'(\d+)'\s+(year|month|day)", r"interval '\1 \2'", sql)
        return re.sub(
            r"(?i)substring\((\w+)\s+from\s+(\d+)\s+for\s+(\d+)\)", r"substring(\1, \2, \3)", sql
        )

    def run(self, sql):
        self.cursor.execute(self.dialect(sql), timeout=TIMEOUT)
        return len(self.cursor.fetchall())

    def close(self):
        self.suspend(self.cursor, self.warehouse)
        self.connection.close()


class Trino:
    """A Trino cluster over the same Iceberg tables through the Glue catalog."""

    fmt = "iceberg." + DB + ".{}"

    def __init__(self):
        import trino

        subprocess.run(
            os.environ.get("RESTART", "~/trino-cluster.sh restart --cold"), shell=True,
            check=True, capture_output=True,
        )
        self.cursor = trino.dbapi.connect(
            host=os.environ.get("TRINO_HOST", "localhost"), port=8080, user="bench",
            catalog="iceberg", schema=DB, request_timeout=TIMEOUT,
        ).cursor()

    def run(self, sql):
        self.cursor.execute(sql)
        return len(self.cursor.fetchall())


def drop_page_cache():
    subprocess.run("sync && echo 3 | sudo tee /proc/sys/vm/drop_caches", shell=True, check=True,
                   capture_output=True)


class DuckDB:
    """In process, over views of the tables' Parquet files; the page cache is dropped once."""

    fmt = "{}"

    def __init__(self):
        import duckdb

        drop_page_cache()
        root = os.environ["FILES"]
        self.connection = duckdb.connect()
        for table in TPCH_TABLES:
            self.connection.execute(
                f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{root}/{table}/*.parquet')"
            )

    def run(self, sql):
        return len(self.connection.execute(sql).fetchall())


class DataFusion:
    """datafusion-cli, one process per query over external tables of the Parquet files, timed by
    the CLI (which leaves out its start and the tables' creation); the page cache is dropped
    once. Returns (rows, seconds)."""

    fmt = "{}"

    def __init__(self):
        drop_page_cache()
        self.cli = os.environ.get("DATAFUSION_CLI", "datafusion-cli")
        root = os.environ["FILES"]
        self.setup = [
            f"CREATE EXTERNAL TABLE {table} STORED AS PARQUET LOCATION '{root}/{table}/'"
            for table in TPCH_TABLES
        ]
        self.memory = os.environ.get("DATAFUSION_MEMORY", "24G")

    def run(self, sql):
        args = [self.cli, "--maxrows", "0", "--memory-limit", self.memory]
        for command in self.setup + [sql]:
            args += ["-c", command]
        out = subprocess.run(args, capture_output=True, text=True, timeout=TIMEOUT)
        elapsed = re.findall(r"Elapsed ([0-9.]+) seconds", out.stdout)
        fetched = re.findall(r"([0-9]+) rows? (?:fetched|in set)", out.stdout)
        if len(elapsed) <= len(self.setup):
            error = (out.stderr.strip() or out.stdout.strip()).splitlines()
            raise RuntimeError(error[-1][:300] if error else "no output")
        # Creating a table reports no rows: the last count is the query's.
        return int(fetched[-1]) if fetched else 0, float(elapsed[len(self.setup)])


def main():
    engine = {"lakeserve": Lakeserve, "clickhouse": ClickHouse, "snowflake": Snowflake,
              "trino": Trino, "duckdb": DuckDB, "datafusion": DataFusion}[ENGINE]()
    try:
        run(engine)
    finally:
        if hasattr(engine, "close"):
            engine.close()


def run(engine):
    new_file = not os.path.exists(OUT)
    with open(OUT, "a", newline="") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(
                ["engine", "database", "pass", "query", "seconds", "rows", "error", "started"]
            )
        for p in range(1, PASSES + 1):
            total = 0.0
            for n, sql in tpch(engine.fmt, DB, QUERIES):
                started, start = time.time(), time.perf_counter()
                own = None
                try:
                    rows, error = engine.run(sql), ""
                    # An engine that times its own queries returns (rows, seconds).
                    if isinstance(rows, tuple):
                        rows, own = rows
                except Exception as e:
                    rows, error = 0, str(e).splitlines()[0][:300] if str(e) else type(e).__name__
                seconds = own if own is not None else time.perf_counter() - start
                total += seconds
                writer.writerow([ENGINE, DB, p, n, f"{seconds:.4f}", rows, error, f"{started:.3f}"])
                f.flush()
                print(f"pass {p} Q{n}: {seconds:.3f} s rows={rows} {error}", flush=True)
            print(f"pass {p} total: {total:.2f} s", flush=True)


if __name__ == "__main__":
    main()
