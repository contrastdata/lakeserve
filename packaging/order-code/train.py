#!/usr/bin/env python3
"""Runs the usual kinds of query on a lakeserve, for order-code.py to see which functions they call.

Usage: train.py BINARY DATA   (from the repository root, by a Python with duckdb, pyspark-client and
       psycopg)

DATA is a directory of TPC-H tables as TABLE.parquet, as tpchgen-cli writes them, and of the larger
large/lineitem and large/orders in several files each. The workload is TPC-H, a few statements of
every other kind, and the common operations on a column of every type, in files that the server
wrote and in one of another program. A part of it runs again on a cluster, from Spark Connect and
PostgreSQL clients, and on files in a bucket.
"""

import contextlib
import functools
import http.server
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

import duckdb

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "bench"))
import workloads  # noqa: E402

# The type of each column of the table that typed() asks, and how lineitem's columns fill it.
TYPES = {
    "TINYINT": "l_linenumber",
    "SMALLINT": "l_suppkey",
    "INT": "l_partkey",
    "BIGINT": "l_orderkey * 1000003",
    "FLOAT": "l_tax",
    "DOUBLE": "l_extendedprice",
    "DECIMAL(9, 2)": "l_quantity",
    "DECIMAL(25, 4)": "l_extendedprice",
    "DATE": "l_shipdate",
    "TIMESTAMP": "l_receiptdate",
    "BOOLEAN": "l_quantity > 25",
    "STRING": "l_comment",
    "BINARY": "l_shipmode",
}
# The same for the file of another program: DuckDB's types, which Spark reads as those on the right.
OTHER_TYPES = {
    "UTINYINT": ("l_linenumber", "SMALLINT"),
    "USMALLINT": ("l_suppkey", "INT"),
    "UINTEGER": ("l_partkey", "BIGINT"),
    "UBIGINT": ("l_orderkey", "DECIMAL(20, 0)"),
    "SMALLINT": ("l_suppkey", "SMALLINT"),
    "BIGINT": ("epoch(l_receiptdate)", "BIGINT"),
    "BLOB": ("encode(l_comment)", "STRING"),
}
NUMBERS = ("DECIMAL", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE")

GENERIC = """
SELECT 1
SELECT 'text' AS a, 1.5 AS b, CAST('2020-02-29' AS DATE) + INTERVAL 1 MONTH AS c, array(1, 2), map('k', 1)
SHOW TABLES
SHOW DATABASES
EXPLAIN SELECT l_shipmode, count(*) FROM {lineitem} GROUP BY l_shipmode
SELECT count(*) FROM {lineitem}
SELECT * FROM {lineitem} LIMIT 10
SELECT * FROM {orders} WHERE o_comment LIKE '%pinto%' ORDER BY o_orderdate LIMIT 10
SELECT count(DISTINCT o_clerk) FROM {orders}
SELECT l_suppkey, sum(l_quantity), count(*) AS n, avg(l_tax), count(DISTINCT l_partkey) FROM {lineitem} GROUP BY l_suppkey ORDER BY n DESC LIMIT 10
SELECT o_custkey, o_comment, count(*) FROM {orders} GROUP BY o_custkey, o_comment LIMIT 10
SELECT o_custkey, avg(length(o_comment)) AS l, count(*) AS n FROM {orders} GROUP BY o_custkey HAVING count(*) > 5 ORDER BY l DESC LIMIT 25
SELECT DISTINCT l_shipmode, l_returnflag FROM {lineitem} ORDER BY 1, 2
SELECT CASE WHEN l_returnflag = 'R' THEN l_shipmode ELSE '' END AS s, l_shipinstruct, count(*) AS n FROM {lineitem} WHERE l_suppkey IN (3, 5, 7, 11) GROUP BY 1, 2 ORDER BY n DESC LIMIT 10 OFFSET 5
SELECT date_trunc('month', l_shipdate) AS m, count(*) FROM {lineitem} GROUP BY 1 ORDER BY 1
SELECT o_orderkey, row_number() OVER (PARTITION BY o_custkey ORDER BY o_orderdate), lag(o_totalprice) OVER (PARTITION BY o_custkey ORDER BY o_orderdate), sum(o_totalprice) OVER (PARTITION BY o_custkey) FROM {orders} ORDER BY o_totalprice DESC LIMIT 100
SELECT o_orderpriority, percentile_approx(o_totalprice, 0.5), stddev(o_totalprice), approx_count_distinct(o_custkey), collect_set(o_orderstatus) FROM {orders} GROUP BY o_orderpriority
SELECT c_name FROM {customer} LEFT JOIN {orders} ON c_custkey = o_custkey WHERE o_orderkey IS NULL ORDER BY c_name LIMIT 5
SELECT n_name FROM {nation} UNION SELECT r_name FROM {region} EXCEPT SELECT 'ASIA' ORDER BY 1
SELECT n_name, (SELECT count(*) FROM {supplier} WHERE s_nationkey = n_nationkey) FROM {nation} ORDER BY 2 DESC
WITH big AS (SELECT o_custkey, sum(o_totalprice) AS s FROM {orders} GROUP BY ALL) SELECT a.o_custkey FROM big a JOIN big b ON a.o_custkey = b.o_custkey + 1 WHERE a.s > b.s ORDER BY a.s DESC LIMIT 3
SELECT o_orderstatus, o_orderpriority, count(*) FROM {orders} GROUP BY ROLLUP (o_orderstatus, o_orderpriority) ORDER BY 1, 2
SELECT regexp_replace(o_comment, '^([a-z]+) .*$', '$1') AS k, count(*) FROM {orders} GROUP BY 1 ORDER BY 2 DESC, 1 LIMIT 5
SELECT regexp_replace(o_comment, '(?<=e) (?=[a-m])', '_'), regexp_extract(o_comment, '([a-z]+)ly (\\\\w+)', 2), regexp_like(o_comment, '(\\\\w)\\\\1') FROM {orders} LIMIT 500
SELECT upper(o_comment), lower(o_clerk), trim(o_comment), substring(o_comment, 3, 5), concat(o_clerk, '-', o_comment), replace(o_comment, 'e', 'E'), split(o_comment, ' ')[0], instr(o_comment, 'q'), lpad(o_clerk, 20, '.'), reverse(o_clerk), md5(o_clerk) FROM {orders} LIMIT 500
SELECT count(*) FROM {orders} WHERE o_comment LIKE 'a%' OR o_comment LIKE '%s' OR o_comment LIKE '%a_e%i' OR o_comment ILIKE '%QUICK%' OR o_comment NOT LIKE '%the%'
SELECT year(l_shipdate), month(l_shipdate), dayofweek(l_shipdate), extract(DAY FROM l_shipdate), date_format(l_shipdate, 'yyyy-MM'), datediff(l_receiptdate, l_shipdate), date_add(l_shipdate, 3) FROM {lineitem} LIMIT 500
SELECT coalesce(NULL, l_tax), -l_tax, -l_linenumber, abs(l_tax - 1), round(l_tax, 1), floor(l_extendedprice), ceil(l_extendedprice), sqrt(l_quantity), power(l_quantity, 2), l_orderkey % 7, l_extendedprice / l_quantity, greatest(l_tax, l_discount), if(l_tax > 0.05, 1, 0) FROM {lineitem} LIMIT 500
SELECT o_custkey, o_orderdate, sum(o_totalprice) AS s, count(*) AS n FROM {orders} WHERE o_orderdate >= '1993-07-01' AND o_orderdate <= '1994-07-31' AND o_shippriority = 0 AND o_clerk <> '' GROUP BY o_custkey, o_orderdate ORDER BY n DESC, s LIMIT 100 OFFSET 5000
SELECT CASE WHEN o_shippriority = 0 AND o_custkey = 7 THEN o_clerk ELSE '' END AS a, date_trunc('minute', CAST(o_orderdate AS TIMESTAMP)) AS b, count(*) FROM {orders} GROUP BY a, b HAVING count(*) > 1 ORDER BY date_trunc('minute', b), a LIMIT 10 OFFSET 20
SELECT explode(split('a b c', ' '))
SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(x, y) JOIN range(3) AS r ON t.x = r.id
""".strip().splitlines()


def typed(table, kinds):
    """The common operations on a column of each of `kinds`, with and without nulls."""
    for i, kind in enumerate(kinds):
        for column in (f"c{i}", f"n{i}"):
            some = f"(SELECT max({column}) FROM {table})"
            yield f"SELECT min({column}), max({column}), count({column}), count(DISTINCT {column}) FROM {table}"
            yield f"SELECT {column}, count(*) AS n FROM {table} GROUP BY {column} ORDER BY n DESC, {column} LIMIT 10"
            yield f"SELECT {column}, k, c11, count(*) AS n FROM {table} GROUP BY {column}, k, c11 ORDER BY n DESC LIMIT 10"
            yield f"SELECT {column}, k, count(*) AS n, sum(k), avg(k) FROM {table} WHERE {column} IS NOT NULL GROUP BY {column}, k LIMIT 10"
            yield f"SELECT * FROM {table} ORDER BY {column}, k LIMIT 10"
            yield f"SELECT count(*) FROM {table} WHERE {column} = {some} OR {column} <> {some} AND {column} < {some}"
            yield f"SELECT a.k FROM {table} a JOIN {table} b ON a.{column} = b.{column} AND a.k = b.k + 1 LIMIT 10"
            yield f"SELECT first({column}), CAST(max({column}) AS STRING), lead(max({column})) OVER (ORDER BY k) FROM {table} GROUP BY k"
        text = {"BOOLEAN": "true", "DATE": "1995-03-04", "TIMESTAMP": "1995-03-04 05:06:07", "STRING": "a", "BINARY": "AIR"}.get(kind, "17")
        literal = f"CAST('{text}' AS {kind})"
        for test in ("=", "<>", "<", ">="):
            yield f"SELECT count(*) FROM {table} WHERE c{i} {test} {literal}"
        yield f"SELECT n{i}, k FROM {table} WHERE n{i} <> {literal} AND k > 5 ORDER BY k LIMIT 10"
        yield f"SELECT count(*) FROM {table} WHERE c{i} IN ({literal}, {some}) OR c{i} NOT IN ({literal})"
        yield f"SELECT CAST(CAST(c{i} AS STRING) AS {kind}) FROM {table} LIMIT 500"
        if kind.startswith(NUMBERS):
            yield f"SELECT sum(c{i}), avg(c{i}), sum(n{i} + 1), avg(n{i}), sum(c{i} * 2), count(*) FROM {table}"
            yield f"SELECT k, sum(c{i}), avg(n{i}), min(c{i}), max(n{i}), count(*) FROM {table} GROUP BY k ORDER BY 2 DESC LIMIT 10"
            yield f"SELECT c{i} + 1, c{i} - k, c{i} * 1.5, c{i} / 3, CAST(c{i} AS DOUBLE), CAST(c{i} AS BIGINT) FROM {table} LIMIT 500"
        if kind in ("DATE", "TIMESTAMP"):
            yield f"SELECT date_trunc('hour', c{i}), extract(minute FROM c{i}), extract(year FROM n{i}), count(*) FROM {table} GROUP BY 1, 2, 3 ORDER BY 4 DESC LIMIT 10"
            yield f"SELECT CAST(c{i} AS DATE), CAST(c{i} AS TIMESTAMP), c{i} + INTERVAL 1 DAY FROM {table} WHERE c{i} BETWEEN '1994-01-01' AND '1995-01-01' LIMIT 500"


def queries(tables):
    for sql in GENERIC:
        yield sql.format(**tables) if "{" in sql else sql
    for i in range(1, 23):
        yield tpch(i, tables)


def tpch(i, tables):
    sql = (workloads.BENCH / "tpch" / "queries" / f"q{i}.sql").read_text()
    sql = workloads.qualify(sql, "@{}@")
    for name, table in tables.items():
        sql = sql.replace(f"@{name}@", table)
    return sql


def in_memory(data, tables, files):
    """On a server whose catalog is in memory: writes the files of the typed table, and reads them."""
    yield from queries(tables)
    large = {name: f"parquet.`{data}/large/{name}/*.parquet`" for name in ("lineitem", "orders")}
    yield from queries({**tables, **large})
    columns = ", ".join(
        f"CAST({value} AS {kind}) AS c{i}, CASE WHEN l_linenumber % 3 > 0 THEN CAST({value} AS {kind}) END AS n{i}"
        for i, (kind, value) in enumerate(TYPES.items())
    )
    files.mkdir()
    # Two files, and two codecs.
    for part, codec in enumerate(("snappy", "zstd")):
        yield (
            f"CREATE TABLE typed{part} USING parquet OPTIONS (compression '{codec}') LOCATION '{files}{part}' AS"
            f" SELECT CAST(l_orderkey % 100 AS INT) AS k, {columns} FROM {tables['lineitem']} WHERE l_orderkey % 8 = {part}"
        )
        for i, file in enumerate(sorted(pathlib.Path(f"{files}{part}").glob("*.parquet"))):
            file.rename(files / f"{part}-{i}.parquet")
    yield f"SELECT count(*) FROM read_files('{files}/*.parquet')"
    yield from typed(f"parquet.`{files}/*.parquet`", TYPES)
    other = files.with_name("other.parquet")
    written_by_another(data, other)
    yield f"SELECT * FROM parquet.`{other}` LIMIT 10"
    yield f"SELECT min(date_from_unix_date(CAST(c1 AS INT))), max(CAST(c5 AS TIMESTAMP)), count(*) FROM parquet.`{other}`"
    yield from typed(f"parquet.`{other}`", [kind for _, kind in OTHER_TYPES.values()])


def written_by_another(data, file):
    """Writes types that Spark has not, in larger row groups and without a page index."""
    columns = ", ".join(
        f"CAST({value} AS {kind}) AS c{i}, CASE WHEN l_linenumber % 3 > 0 THEN CAST({value} AS {kind}) END AS n{i}"
        for i, (kind, (value, _)) in enumerate(OTHER_TYPES.items())
    )
    duckdb.sql(
        f"COPY (SELECT CAST(l_orderkey % 100 AS INTEGER) AS k, {columns}, encode(l_shipmode) AS c11"
        f" FROM '{data}/lineitem.parquet' WHERE l_orderkey % 4 = 0) TO '{file}' (FORMAT parquet)"
    )


def in_a_directory(tables, files):
    """On a server that keeps its tables in its data directory."""
    yield f"CREATE TABLE made AS SELECT * FROM '{files}/*.parquet'"
    yield "SHOW TABLES"
    yield "DESCRIBE TABLE made"
    yield "INSERT INTO made SELECT * FROM made WHERE k < 5"
    yield "DELETE FROM made WHERE k = 7"
    yield "UPDATE made SET c11 = 'other' WHERE k = 8"
    yield "SELECT c11, count(*) FROM made WHERE k BETWEEN 3 AND 20 GROUP BY c11 ORDER BY 2 DESC LIMIT 5"
    yield from queries(tables)
    yield from by_other_clients(tables, files)
    yield "DROP TABLE made"


def on_a_cluster(data):
    """On a coordinator with two workers: Iceberg tables, which are read on the workers."""
    yield "CREATE DATABASE default"
    yield "CREATE DATABASE tpch"
    for file in sorted(data.glob("*.parquet")):
        yield f"CREATE TABLE tpch.{file.stem} USING iceberg AS SELECT * FROM parquet.`{file}`"
    # Of several files, so that their scans, joins and groups are spread over both workers.
    for name in ("lineitem", "orders"):
        yield f"CREATE TABLE tpch.large_{name} USING iceberg AS SELECT * FROM parquet.`{data}/large/{name}/*.parquet`"
    yield "SHOW TABLES IN tpch"
    yield "DESCRIBE tpch.orders"
    tables = {file.stem: f"tpch.{file.stem}" for file in data.glob("*.parquet")}
    yield from short_queries(tables)
    yield from queries(tables)
    large = {name: f"tpch.large_{name}" for name in ("lineitem", "orders")}
    yield from queries({**tables, **large})
    yield "INSERT INTO tpch.large_orders SELECT * FROM tpch.orders WHERE o_orderkey < 1000"
    yield "DELETE FROM tpch.large_orders WHERE o_orderkey = 7"
    yield "SELECT count(*), sum(o_totalprice) FROM tpch.large_orders"


def short_queries(tables):
    """What dashboards and applications ask of tables, beside reports."""
    for sql in (
        "SELECT * FROM {nation}",
        "SELECT n_name, r_name FROM {nation} JOIN {region} ON n_regionkey = r_regionkey",
        "SELECT n_regionkey, count(*) FROM {nation} GROUP BY n_regionkey ORDER BY 1",
        "SELECT min(o_orderdate), max(o_orderdate) FROM {orders}",
        "SELECT * FROM {orders} WHERE o_orderkey = 7",
        "SELECT o_custkey, o_totalprice FROM {orders} WHERE o_orderkey IN (1, 7, 39) ORDER BY o_orderkey",
        "SELECT count(*) FROM {lineitem} WHERE l_orderkey < 1000",
    ):
        yield sql.format(**tables)


def in_a_bucket(data):
    """On a server that reads files through S3's protocol."""
    tables = {file.stem: f"parquet.`s3://training/{file.name}`" for file in data.glob("*.parquet")}
    tables["orders"] = "parquet.`s3://training/large/orders/`"
    yield from short_queries(tables)
    for i in (1, 3, 6, 13):
        yield tpch(i, tables)


@contextlib.contextmanager
def bucket(directory):
    """The settings of a server that finds `directory` in S3 buckets of every name."""

    class Bucket(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def do_HEAD(self):
            self.do_GET()

        def do_GET(self):
            url = urllib.parse.urlsplit(self.path)
            key = urllib.parse.unquote(url.path).lstrip("/").partition("/")[2]
            if not key:
                return self.list(dict(urllib.parse.parse_qsl(url.query)))
            file = directory / key
            if not file.is_file():
                return self.answer(404, b"", {})
            size, asked = file.stat().st_size, self.headers.get("Range")
            first, end = 0, size
            if asked:
                low, _, high = asked.removeprefix("bytes=").partition("-")
                first = int(low) if low else size - int(high)
                end = min(int(high) + 1, size) if low and high else size
            headers = {"ETag": '"1"', "Last-Modified": "Thu, 01 Jan 2026 00:00:00 GMT"}
            if asked:
                headers["Content-Range"] = f"bytes {first}-{end - 1}/{size}"
            if self.command == "HEAD":
                return self.answer(200, b"", {**headers, "Content-Length": size})
            with open(file, "rb") as content:
                content.seek(first)
                self.answer(206 if asked else 200, content.read(end - first), headers)

        def list(self, query):
            prefix = query.get("prefix", "")
            found = sorted(p for p in directory.rglob("*") if p.is_file())
            found = [(str(p.relative_to(directory)), p.stat().st_size) for p in found]
            items = "".join(
                f"<Contents><Key>{key}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                f"<ETag>&quot;1&quot;</ETag><Size>{size}</Size></Contents>"
                for key, size in found
                if key.startswith(prefix)
            )
            self.answer(200, f"<ListBucketResult><IsTruncated>false</IsTruncated>{items}</ListBucketResult>".encode(), {})

        def answer(self, status, body, headers):
            self.send_response(status)
            for name, value in {"Content-Length": len(body), **headers}.items():
                self.send_header(name, str(value))
            self.end_headers()
            self.wfile.write(body)

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Bucket)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        yield {
            "AWS_ENDPOINT_URL": f"http://127.0.0.1:{server.server_port}",
            "AWS_ALLOW_HTTP": "true",
            "AWS_REGION": "us-east-1",
            "AWS_ACCESS_KEY_ID": "training",
            "AWS_SECRET_ACCESS_KEY": "training",
        }
    finally:
        server.shutdown()


def by_other_clients(tables, files):
    """Asks a server as Spark and PostgreSQL clients do."""
    yield from by_spark(tables, files)
    yield from by_postgres()


def by_spark(tables, files):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as f

    spark = SparkSession.builder.remote(f"sc://{SPARK}").getOrCreate()
    for sql in [*short_queries(tables), *(tpch(i, tables) for i in (1, 3, 5, 13, 18))]:
        yield functools.partial(lambda sql: spark.sql(sql).collect(), sql)
    orders = spark.sql(f"SELECT * FROM {tables['orders']}")
    yield lambda: orders.schema
    yield lambda: orders.show(5)
    yield lambda: orders.count()
    yield lambda: orders.limit(1000).toPandas()
    yield lambda: (
        orders.filter(f.col("o_totalprice") > 1000)
        .withColumn("month", f.date_trunc("month", "o_orderdate"))
        .groupBy("month")
        .agg(f.count("*").alias("n"), f.sum("o_totalprice"), f.avg("o_totalprice"))
        .orderBy(f.desc("n"))
        .collect()
    )
    yield lambda: orders.join(orders.select("o_orderkey", "o_clerk"), "o_orderkey").limit(10).collect()
    yield lambda: orders.createOrReplaceTempView("some_orders")
    yield lambda: spark.table("some_orders").select("o_orderstatus").distinct().collect()
    yield lambda: spark.createDataFrame([(1, "a", 1.5), (2, "b", None)], ["i", "s", "d"]).collect()
    yield lambda: spark.read.parquet(f"{files}/0-0.parquet").select("k", "c11").limit(10).collect()
    yield lambda: spark.catalog.listTables()
    yield lambda: spark.stop()


def by_postgres():
    import psycopg

    with psycopg.connect(f"postgres://{POSTGRES}/default", autocommit=True) as connection:
        typed_columns = ", ".join(f"c{i}" for i in range(len(TYPES)))
        for sql in (
            "SELECT 1",
            "SELECT version()",
            "SHOW server_version",
            "SELECT n.nspname, c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'v') ORDER BY 1, 2",
            "SELECT table_name, column_name, data_type FROM information_schema.columns ORDER BY 1, 2 LIMIT 20",
            f"SELECT k, {typed_columns} FROM made LIMIT 100",
            "SELECT c11, count(*) AS n, sum(c3), avg(c5) FROM made GROUP BY c11 ORDER BY n DESC",
        ):
            # Unprepared in the text format, and prepared in the binary one.
            yield functools.partial(lambda sql: connection.execute(sql).fetchall(), sql)
            yield functools.partial(
                lambda sql: connection.cursor(binary=True).execute(sql, prepare=True).fetchall(), sql
            )
        yield lambda: connection.execute("SELECT count(*) FROM made WHERE k = %s AND c11 <> %s", (3, "x")).fetchall()


def serve(binary, arguments, settings, statements, workers=0):
    with tempfile.TemporaryDirectory() as home, contextlib.ExitStack() as started_nodes:
        env = dict(os.environ, HOME=home, **settings)

        def start(name, arguments):
            command = [binary, *(a.format(home=home) for a in arguments)]
            log = f"{home}/log-{name}"
            with open(log, "w") as output:
                node = subprocess.Popen(command, env=env, stdout=output, stderr=output)
            started_nodes.callback(node.wait, 120)
            started_nodes.callback(node.terminate)
            return node, pathlib.Path(log)

        if workers:
            secret = pathlib.Path(home) / "secret"
            secret.touch(0o600)
            secret.write_text("of this training only, on a loopback address")
            arguments = [*arguments, "--mesh-secret-file", str(secret), "--mesh-address", MESH]
        server, log = start("server", [*arguments, "--http-address", HTTP])
        failed = asked = 0
        for _ in range(600):
            if server.poll() is not None:
                sys.exit(f"the server stopped with {server.returncode}: {log.read_text()[-2000:]}")
            try:
                run("SELECT 1")
                break
            except (urllib.error.URLError, ConnectionError):
                time.sleep(0.1)
        for i in range(workers):
            mesh = ["--coordinator", MESH, "--mesh-secret-file", str(secret), "--mesh-address", f"127.0.0.1:{25311 + i}"]
            start(f"worker-{i}", ["worker", "--id", f"w{i}", *mesh])
        for _ in range(600):
            if len(re.findall("mesh worker .* registered", log.read_text())) >= workers:
                break
            time.sleep(0.1)
        else:
            sys.exit(f"the workers did not register: {log.read_text()[-2000:]}")
        started = time.monotonic()
        for statement in statements:
            # Twice, as a repeated query takes other paths.
            text = isinstance(statement, str)
            for _ in range(2 if text and statement.startswith(("SELECT", "WITH")) else 1):
                asked += 1
                try:
                    run(statement) if text else statement()
                except Exception as e:
                    failed += 1
                    why = e.read()[60:360] if isinstance(e, urllib.error.HTTPError) else str(e)[:300]
                    print(f"FAILED {statement if text else asked}: {why!r}"[:600], flush=True)
                    break
        print(f"{asked} statements in {time.monotonic() - started:.1f} s, {failed} failed", flush=True)
    return failed


def run(sql):
    request = urllib.request.Request(
        f"http://{HTTP}/v1/query", json.dumps({"sql": sql.strip().rstrip(";")}).encode()
    )
    with urllib.request.urlopen(request, timeout=900) as answer:
        answer.read()


HTTP = "127.0.0.1:25380"
SPARK = "127.0.0.1:25302"
POSTGRES = "127.0.0.1:25432"
MESH = "127.0.0.1:25310"


def main():
    binary, data = sys.argv[1], pathlib.Path(sys.argv[2]).resolve()
    tables = {p.stem: f"parquet.`{p}`" for p in data.glob("*.parquet")}
    with tempfile.TemporaryDirectory() as shared:
        files = pathlib.Path(shared) / "typed"
        settings = {
            "LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED": "false",
            "LAKESERVE_PARQUET__BINARY_AS_STRING": "true",
            # Queries over lineitem run in the background, as those over more than 1 GiB do.
            "LAKESERVE_ADMISSION__BACKGROUND_SCAN_BYTES": "10000000",
        }
        arguments = ["coordinator", "--address", SPARK]
        failed = serve(binary, arguments, settings, in_memory(data, tables, files))
        start = ["start", "--data-dir", "{home}/data", "--address", SPARK, "--pg-address", POSTGRES]
        failed += serve(binary, start, {}, in_a_directory(tables, files))
        with bucket(data) as settings:
            failed += serve(binary, arguments, settings, in_a_bucket(data))
        config = pathlib.Path(shared) / "cluster.toml"
        config.write_text(
            f'[catalog]\nlist = [{{ name = "local", type = "iceberg_local", warehouse = "file://{shared}/warehouse" }}]\n'
            'default_catalog = "local"\n'
        )
        cluster = ["--config", str(config), *arguments]
        failed += serve(binary, cluster, {}, on_a_cluster(data), workers=2)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
