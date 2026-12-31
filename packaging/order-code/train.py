#!/usr/bin/env python3
"""Runs the usual kinds of query on a lakeserve, for order-code.py to see which functions they call.

Usage: train.py BINARY DATA   (from the repository root, by a Python with duckdb)

DATA is a directory of TPC-H tables as TABLE.parquet, as tpchgen-cli writes them, and of the larger
large/lineitem and large/orders in several files each. The workload is TPC-H, a few statements of
every other kind, and the common operations on a column of every type, in files that the server
wrote and in one of another program. It has no query of ClickBench, which releases are measured
with.
"""

import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time
import urllib.error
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
        sql = (workloads.BENCH / "tpch" / "queries" / f"q{i}.sql").read_text()
        sql = workloads.qualify(sql, "@{}@")
        for name, table in tables.items():
            sql = sql.replace(f"@{name}@", table)
        yield sql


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
    yield "DROP TABLE made"


def serve(binary, arguments, settings, statements):
    with tempfile.TemporaryDirectory() as home:
        env = dict(os.environ, HOME=home, **settings)
        command = [binary, *(a.format(home=home) for a in arguments)]
        with open(f"{home}/log", "w") as log:
            server = subprocess.Popen(command + ["--http-address", HTTP], env=env, stdout=log, stderr=log)
        failed = asked = 0
        try:
            for _ in range(600):
                if server.poll() is not None:
                    sys.exit(f"the server stopped with {server.returncode}: {open(f'{home}/log').read()[-2000:]}")
                try:
                    run("SELECT 1")
                    break
                except (urllib.error.URLError, ConnectionError):
                    time.sleep(0.1)
            started = time.monotonic()
            for sql in statements:
                # Twice, as a repeated query takes other paths.
                for _ in range(2 if sql.startswith(("SELECT", "WITH")) else 1):
                    asked += 1
                    try:
                        run(sql)
                    except urllib.error.HTTPError as e:
                        failed += 1
                        print(f"FAILED {sql[:200]!r}: {e.read()[60:360]!r}", flush=True)
                        break
            print(f"{asked} statements in {time.monotonic() - started:.1f} s, {failed} failed", flush=True)
        finally:
            server.terminate()
            server.wait(120)
    return failed


def run(sql):
    request = urllib.request.Request(
        f"http://{HTTP}/v1/query", json.dumps({"sql": sql.strip().rstrip(";")}).encode()
    )
    with urllib.request.urlopen(request, timeout=900) as answer:
        answer.read()


HTTP = "127.0.0.1:25380"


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
        arguments = ["coordinator", "--address", "127.0.0.1:25302"]
        failed = serve(binary, arguments, settings, in_memory(data, tables, files))
        arguments = ["start", "--data-dir", "{home}/data", "--address", "127.0.0.1:25302"]
        failed += serve(binary, arguments, {}, in_a_directory(tables, files))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
