"""Runs a query file on Snowflake-managed Iceberg tables: every query RUNS times in order, after
one warehouse resume, with the result cache off. Records client wall time and Snowflake's own
elapsed time from query history.

Each warehouse resume bills at least a minute, so unlike the Lakeserve and ClickHouse runners
this one does not restart before each query: a query's first run is "cold" only in that it is
the first time the data is read since the warehouse resumed.

Usage: python run_queries.py QUERIES.sql OUT.csv WAREHOUSE SIZE [FROM=TO ...]
  FROM=TO pairs rewrite table names (whole words), e.g. hits=BENCH_DB.ICE.HITS.
Environment: SF_ACCOUNT (the Snowflake account identifier), SF_USER (a user with key-pair
authentication), SNOWFLAKE_KEY_FILE (its private key, PEM) or SF_KEY_SECRET (an AWS Secrets Manager
secret holding it, in SF_KEY_SECRET_REGION, the AWS default region by default), SF_SCHEMA (ICE),
SF_KEEP_RUNNING (see below).
"""

import csv
import os
import re
import sys
import time

import boto3
import snowflake.connector
from cryptography.hazmat.primitives import serialization


def private_key() -> bytes:
    path = os.environ.get("SNOWFLAKE_KEY_FILE")
    if path:
        pem = open(path, "rb").read()
    else:
        secrets = boto3.client("secretsmanager", region_name=os.environ.get("SF_KEY_SECRET_REGION"))
        pem = secrets.get_secret_value(SecretId=os.environ["SF_KEY_SECRET"])["SecretString"].encode()
    key = serialization.load_pem_private_key(pem, password=None)
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


# The schema of the tables: BENCH_DB.ICE holds managed Iceberg tables, BENCH_DB.INTER interactive
# tables, which only an interactive warehouse reads.
SCHEMA = os.environ.get("SF_SCHEMA", "ICE")
# An interactive warehouse bills an hour from each resume and serves the tables attached to it from
# a cache it warms once, so with SF_KEEP_RUNNING=1 the runners leave the warehouse as their caller
# resumed it: they neither resize, suspend nor resume it.
KEEP_RUNNING = os.environ.get("SF_KEEP_RUNNING") == "1"


def resize(cur, warehouse: str, size: str) -> None:
    if not KEEP_RUNNING:
        cur.execute(f"ALTER WAREHOUSE {warehouse} SET WAREHOUSE_SIZE = '{size}'")


def resume(cur, warehouse: str) -> None:
    if not KEEP_RUNNING:
        cur.execute(f"ALTER WAREHOUSE {warehouse} RESUME IF SUSPENDED")


def suspend(cur, warehouse: str) -> None:
    if KEEP_RUNNING:
        return
    try:
        cur.execute(f"ALTER WAREHOUSE {warehouse} SUSPEND")
    except snowflake.connector.errors.ProgrammingError as e:
        if "cannot be suspended" not in str(e):
            raise


def main() -> None:
    queries_file, out, warehouse, size = sys.argv[1:5]
    renames = dict(pair.split("=", 1) for pair in sys.argv[5:])
    runs = int(os.environ.get("RUNS", "3"))
    queries = [q.strip().rstrip(";") for q in open(queries_file).read().split(";\n") if q.strip()]
    if len(queries) == 1:
        queries = [q.strip().rstrip(";") for q in open(queries_file) if q.strip()]
    for old, new in renames.items():
        queries = [re.sub(rf"\b{re.escape(old)}\b", new, q) for q in queries]
    conn = snowflake.connector.connect(
        account=os.environ["SF_ACCOUNT"], user=os.environ["SF_USER"],
        private_key=private_key(), role="BENCH_ROLE", database="BENCH_DB", schema=SCHEMA,
        warehouse=warehouse, login_timeout=60,
    )
    cur = conn.cursor()
    cur.execute("ALTER SESSION SET USE_CACHED_RESULT = FALSE")
    resize(cur, warehouse, size)
    suspend(cur, warehouse)
    resume(cur, warehouse)
    measured = []
    try:
        for number, sql in enumerate(queries, start=1):
            for run in range(1, runs + 1):
                start = time.perf_counter()
                error = ""
                try:
                    cur.execute(sql)
                    rows = len(cur.fetchall())
                except snowflake.connector.errors.Error as e:
                    rows, error = 0, str(e).splitlines()[0][:300]
                seconds = time.perf_counter() - start
                measured.append([warehouse, size, number, run, f"{seconds:.4f}", cur.sfqid, rows, error])
                print(f"Q{number} run {run}: {seconds:.3f} s rows={rows} {error}", flush=True)
    finally:
        suspend(cur, warehouse)
    # Snowflake's own elapsed times; query history lags by a few seconds.
    ids = {m[5] for m in measured}
    elapsed = {}
    for _ in range(30):
        cur.execute(
            "SELECT QUERY_ID, TOTAL_ELAPSED_TIME FROM TABLE("
            "INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION(RESULT_LIMIT => 10000))"
        )
        elapsed = {q: t for q, t in cur.fetchall() if q in ids}
        if len(elapsed) >= len(ids):
            break
        time.sleep(10)
    new_file = not os.path.exists(out)
    with open(out, "a", newline="") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["engine", "warehouse", "size", "query", "run", "seconds", "server_ms", "rows", "error"])
        for m in measured:
            writer.writerow(["snowflake", *m[:5], elapsed.get(m[5], ""), *m[6:]])
    conn.close()


if __name__ == "__main__":
    main()
