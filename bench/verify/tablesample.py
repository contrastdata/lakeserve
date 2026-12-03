"""TABLESAMPLE: SYSTEM samples a table's data files, BERNOULLI its rows, as Spark 4.2 names them.

A local server (`lakeserve start`) holds an Iceberg table written as many small files, some of
whose rows are deleted, and a directory of Parquet files, which a server without a configured
catalog also reads as a catalog table. The checks:

- SYSTEM keeps whole files or nothing of them, with their deleted rows still deleted, and each
  file with the sample's probability: across repeated queries the share of files kept is within
  four standard deviations of it, and the queries keep different files.
- 0 and 100 PERCENT keep no file and every file, including for a COUNT(*) that the table's
  metadata could answer, so that the snapshot's row count is not taken for the sample's.
- Filters, limits and time travel apply to the sampled files.
- BERNOULLI is TABLESAMPLE's default row sample: the same rows for the same seed.
- What SYSTEM cannot sample fails with Spark's error classes: views, CTEs, subqueries and
  metadata tables; REPEATABLE, ROWS and BUCKET.

Usage: python tablesample.py BINARY [--keep]
"""

import os
import random
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from local import Server, free_port  # noqa: E402

FILES = 50
ROWS_PER_FILE = 1000
RUNS = 20

failures = []


def check(name, condition, detail=""):
    print(("ok    " if condition else "FAIL  ") + name + (f": {detail}" if detail and not condition else ""))
    if not condition:
        failures.append(name)


def error_class(spark, sql):
    try:
        spark.sql(sql).collect()
    except Exception as e:  # noqa: BLE001
        match = re.search(r"\[([A-Z_][A-Z0-9_.]*)\]", str(e))
        return match.group(1) if match else str(e).splitlines()[0][:120]
    return None


def counts_by_file(spark, sql):
    return {row[0]: row[1] for row in spark.sql(sql).collect()}


def file_checks(spark, name, table, files, where=""):
    """`table` sampled again and again: whole files of `files`, a file's rows by its path."""
    by_file = f"SELECT input_file_name() AS f, count(*) FROM {table} {{sample}} {where} GROUP BY f"
    check(f"{name}: 0 PERCENT keeps no file",
          counts_by_file(spark, by_file.format(sample="TABLESAMPLE SYSTEM (0 PERCENT)")) == {})
    check(f"{name}: 100 PERCENT keeps every file",
          counts_by_file(spark, by_file.format(sample="TABLESAMPLE SYSTEM (100 PERCENT)")) == files)
    for percent in (10, 30, 50, 80):
        kept, samples, partial = 0, set(), []
        for _ in range(RUNS):
            sampled = counts_by_file(spark, by_file.format(sample=f"TABLESAMPLE SYSTEM ({percent} PERCENT)"))
            partial += [f for f, rows in sampled.items() if files.get(f) != rows]
            kept += len(sampled)
            samples.add(frozenset(sampled))
        draws = RUNS * len(files)
        expected = draws * percent / 100
        sigma = (draws * percent / 100 * (1 - percent / 100)) ** 0.5
        check(f"{name}: {percent} PERCENT keeps files whole", not partial, partial[:3])
        check(f"{name}: {percent} PERCENT keeps {expected:.0f} of {draws} files within 4 sigma",
              abs(kept - expected) <= 4 * sigma, kept)
        check(f"{name}: {percent} PERCENT keeps other files in other queries", len(samples) > RUNS // 2,
              len(samples))


def iceberg_checks(spark):
    spark.sql("CREATE NAMESPACE IF NOT EXISTS db").collect()
    spark.sql("""CREATE TABLE db.events (id BIGINT, bucket INT, name STRING) USING iceberg
        TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')""").collect()
    for i in range(FILES):
        start = i * ROWS_PER_FILE
        spark.sql(f"""INSERT INTO db.events SELECT id, CAST(id % 7 AS INT), concat('n', id)
            FROM range({start}, {start + ROWS_PER_FILE})""").collect()
    first = spark.sql("SELECT snapshot_id FROM db.events.snapshots ORDER BY committed_at LIMIT 1").collect()[0][0]
    spark.sql("DELETE FROM db.events WHERE id % 13 = 0").collect()
    deletes = spark.sql("SELECT count(*) FROM db.events.files WHERE content = 1").collect()[0][0]
    check("the Iceberg table has delete files", deletes > 0, deletes)

    files = counts_by_file(spark, "SELECT input_file_name() AS f, count(*) FROM db.events GROUP BY f")
    check(f"the Iceberg table has {FILES} data files", len(files) == FILES, len(files))
    total = sum(files.values())
    file_checks(spark, "iceberg", "db.events", files)

    count = "SELECT count(*) FROM db.events TABLESAMPLE SYSTEM ({p} PERCENT)"
    check("iceberg: COUNT(*) of 0 PERCENT is 0", spark.sql(count.format(p=0)).collect()[0][0] == 0)
    check("iceberg: COUNT(*) of 100 PERCENT is every live row",
          spark.sql(count.format(p=100)).collect()[0][0] == total)
    counts = [spark.sql(count.format(p=50)).collect()[0][0] for _ in range(RUNS)]
    # The mean of the counts: each file's rows with probability 1/2, in RUNS queries.
    sigma = (sum(rows * rows for rows in files.values()) * 0.25 / RUNS) ** 0.5
    check("iceberg: COUNT(*) of 50 PERCENT counts the sample's rows",
          all(c < total for c in counts) and len(set(counts)) > 1
          and abs(sum(counts) / RUNS - total / 2) <= 4 * sigma, counts)
    aggregate = "SELECT min(id), max(id), count(*) FROM db.events TABLESAMPLE SYSTEM (100 PERCENT)"
    check("iceberg: MIN, MAX and COUNT of 100 PERCENT are the table's",
          tuple(spark.sql(aggregate).collect()[0]) == tuple(
              spark.sql("SELECT min(id), max(id), count(*) FROM db.events").collect()[0]))

    filtered = counts_by_file(
        spark, "SELECT input_file_name() AS f, count(*) FROM db.events WHERE bucket = 3 GROUP BY f")
    file_checks(spark, "iceberg filtered", "db.events", filtered, where="WHERE bucket = 3")
    limited = spark.sql("SELECT * FROM db.events TABLESAMPLE SYSTEM (50 PERCENT) LIMIT 7").collect()
    check("iceberg: a limit applies to the sample", len(limited) == 7, len(limited))
    before = counts_by_file(
        spark, f"SELECT input_file_name() AS f, count(*) FROM db.events VERSION AS OF {first} GROUP BY f")
    sampled = counts_by_file(
        spark, f"""SELECT input_file_name() AS f, count(*) FROM db.events VERSION AS OF {first}
        TABLESAMPLE SYSTEM (100 PERCENT) GROUP BY f""")
    check("iceberg: time travel reads the sample's files of that snapshot", sampled == before and len(before) == 1,
          (len(before), len(sampled)))
    check("iceberg: a metadata table is not sampled",
          error_class(spark, "SELECT * FROM db.events.files TABLESAMPLE SYSTEM (10 PERCENT)")
          == "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN")


def parquet_checks(spark, data):
    path = os.path.join(data, "files")
    for i in range(FILES):
        spark.range(i * ROWS_PER_FILE, (i + 1) * ROWS_PER_FILE, 1, 1).write.mode("append").parquet(path)
    files = counts_by_file(spark, f"SELECT input_file_name() AS f, count(*) FROM parquet.`{path}` GROUP BY f")
    check(f"the Parquet path has {FILES} files", len(files) == FILES, len(files))
    file_checks(spark, "parquet path", f"parquet.`{path}`", files)
    file_checks(spark, "parquet path filtered", f"parquet.`{path}`", counts_by_file(
        spark, f"SELECT input_file_name() AS f, count(*) FROM parquet.`{path}` WHERE id % 3 = 0 GROUP BY f"),
        where="WHERE id % 3 = 0")
    return path


def catalog_table_checks(binary, data, path):
    """A Parquet table of the files at `path`, in the catalog of a server without a configured one:
    the local server's catalog creates only Iceberg tables."""
    port = free_port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("LAKESERVE_CATALOG")}
    log = open(os.path.join(data, "catalog-free.log"), "w")
    process = subprocess.Popen([binary, "coordinator", "--address", f"127.0.0.1:{port}"], env=env,
                               stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    try:
        deadline = time.time() + 120
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", port), timeout=1).close()
                break
            except OSError:
                time.sleep(0.2)
        spark = SparkSession.builder.remote(f"sc://127.0.0.1:{port}").create()
        spark.sql(f"CREATE TABLE plain (id BIGINT) USING parquet LOCATION '{path}'").collect()
        files = counts_by_file(spark, "SELECT input_file_name() AS f, count(*) FROM plain GROUP BY f")
        check(f"the Parquet table has {FILES} files", len(files) == FILES, len(files))
        file_checks(spark, "parquet table", "plain", files)
    finally:
        process.terminate()
        process.wait(30)


def bernoulli_checks(spark):
    spark.sql("CREATE TEMPORARY VIEW numbers AS SELECT id FROM range(0, 100000)").collect()
    seed = random.randrange(1 << 30)
    rows = {}
    for name, sample in [("default", "TABLESAMPLE"), ("BERNOULLI", "TABLESAMPLE BERNOULLI")]:
        rows[name] = sorted(r[0] for r in spark.sql(
            f"SELECT id FROM numbers {sample} (10 PERCENT) REPEATABLE ({seed})").collect())
    check("BERNOULLI samples the rows TABLESAMPLE does", rows["default"] == rows["BERNOULLI"])
    check("BERNOULLI samples about the fraction of rows", 9000 < len(rows["BERNOULLI"]) < 11000,
          len(rows["BERNOULLI"]))
    bucket = spark.sql("SELECT count(*) FROM numbers TABLESAMPLE BERNOULLI (BUCKET 1 OUT OF 10)").collect()[0][0]
    check("BERNOULLI takes BUCKET", 9000 < bucket < 11000, bucket)


def error_checks(spark):
    no_scan = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_NO_SCAN"
    repeatable = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_REPEATABLE"
    method = "UNSUPPORTED_FEATURE.TABLESAMPLE_SYSTEM_SAMPLE_METHOD"
    # The classes Spark 4.2.1 reports for these statements.
    cases = [
        ("a temporary view", "SELECT * FROM numbers TABLESAMPLE SYSTEM (10 PERCENT)", no_scan),
        ("a CTE", "WITH c AS (SELECT * FROM db.events) SELECT * FROM c TABLESAMPLE SYSTEM (10 PERCENT)", no_scan),
        ("a subquery", "SELECT * FROM (SELECT * FROM db.events) TABLESAMPLE SYSTEM (10 PERCENT)", no_scan),
        ("REPEATABLE", "SELECT * FROM db.events TABLESAMPLE SYSTEM (10 PERCENT) REPEATABLE (1)", repeatable),
        ("REPEATABLE before the method", "SELECT * FROM db.events TABLESAMPLE SYSTEM (5 ROWS) REPEATABLE (1)",
         repeatable),
        ("ROWS", "SELECT * FROM db.events TABLESAMPLE SYSTEM (5 ROWS)", method),
        ("BUCKET", "SELECT * FROM db.events TABLESAMPLE SYSTEM (BUCKET 1 OUT OF 10)", method),
    ]
    for name, sql, expected in cases:
        actual = error_class(spark, sql)
        check(f"SYSTEM of {name} fails with {expected}", actual == expected, actual)
    actual = error_class(spark, "SELECT * FROM db.events TABLESAMPLE SYSTEM (150 PERCENT)")
    check("SYSTEM of more than 100 PERCENT fails", actual is not None, actual)
    spark.sql("CREATE TEMPORARY VIEW events_view AS SELECT * FROM db.events").collect()
    actual = error_class(spark, "SELECT * FROM events_view TABLESAMPLE SYSTEM (10 PERCENT)")
    check(f"SYSTEM of a view of a table fails with {no_scan}", actual == no_scan, actual)


def main():
    binary = os.path.abspath(sys.argv[1])
    keep = "--keep" in sys.argv
    data = tempfile.mkdtemp(prefix="lakeserve-tablesample-")
    server = Server(binary, os.path.join(data, "server"))
    os.makedirs(server.data)
    try:
        server.start()
        spark = SparkSession.builder.remote(f"sc://127.0.0.1:{server.spark}").create()
        iceberg_checks(spark)
        path = parquet_checks(spark, data)
        catalog_table_checks(binary, data, path)
        bernoulli_checks(spark)
        error_checks(spark)
    finally:
        server.stop()
        if not keep and not failures:
            shutil.rmtree(data, ignore_errors=True)
    print(f"{len(failures)} failed" if failures else "all passed")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
