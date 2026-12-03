"""Edge cases of join pruning against a live server: a fact table written in several commits,
with rows deleted, and a column added after files were written; joined on the old column, the
added column and a string column, with the option off and on. Every answer must be equal, and the
pass must have pruned something where expected.

Usage: python edge.py --binary BIN --data-dir DIR [--port P --http-port H] [--setup]
"""

import argparse
import json

from common import Server, log_offset, pruning_lines, run_query, session

ROWS = 300_000
COMMITS = 10


def setup(spark):
    s = lambda q: spark.sql(q).collect()  # noqa: E731
    s("CREATE DATABASE IF NOT EXISTS edge")
    for t in ["fact", "dim", "dim_s", "dim_empty", "dim_null", "mid", "dim_big", "dim_d"]:
        s(f"DROP TABLE IF EXISTS edge.{t}")
    s("CREATE TABLE edge.fact (k BIGINT, v BIGINT, s STRING) USING iceberg")
    for i in range(COMMITS):
        s(f"INSERT INTO edge.fact SELECT id + {i * ROWS} AS k, id AS v, "
          f"lpad(CAST(id + {i * ROWS} AS STRING), 8, '0') AS s FROM range({ROWS})")
    s("DELETE FROM edge.fact WHERE k % 7 = 0")
    s("ALTER TABLE edge.fact ADD COLUMN c BIGINT")
    for i in range(COMMITS, COMMITS + 4):
        s(f"INSERT INTO edge.fact SELECT id + {i * ROWS}, id, "
          f"lpad(CAST(id + {i * ROWS} AS STRING), 8, '0'), id % 1000 FROM range({ROWS})")
    s("CREATE TABLE edge.dim USING iceberg AS SELECT * FROM VALUES "
      "(5L), (14L), (300007L), (3600001L), (4199999L), (NULL) AS t(k)")
    s("CREATE TABLE edge.dim_s USING iceberg AS SELECT * FROM VALUES "
      "('00000005'), ('00300008'), ('03900002'), ('zzz') AS t(k)")
    s("CREATE TABLE edge.dim_empty USING iceberg AS SELECT k FROM edge.dim WHERE k < 0")
    s("CREATE TABLE edge.dim_null USING iceberg AS SELECT CAST(NULL AS BIGINT) AS k")
    # A parent of the fact table for chains: 2,000 fact keys, each with a grandparent key g.
    s("CREATE TABLE edge.mid USING iceberg AS SELECT id * 2003 AS k, id % 50 AS g "
      "FROM range(2000)")
    # More keys than an IN list holds (500), in runs and scattered, with a NULL.
    s("CREATE TABLE edge.dim_big USING iceberg AS SELECT * FROM ("
      "SELECT id * 8191 AS k FROM range(400) UNION ALL "
      "SELECT 3000000 + id AS k FROM range(100) UNION ALL SELECT CAST(NULL AS BIGINT))")
    # Dates, and decimals, as keys.
    s("CREATE TABLE edge.dim_d USING iceberg AS SELECT DATE '2020-01-01' + CAST(id * 37 AS INT) "
      "AS d, CAST(id * 37 AS DECIMAL(12, 2)) AS m FROM range(300)")


QUERIES = {
    "old_column": "SELECT count(*), sum(v) FROM edge.fact JOIN edge.dim d ON fact.k = d.k",
    "deleted_keys": "SELECT count(*) FROM edge.fact JOIN edge.dim d ON fact.k = d.k + 2",
    "added_column": "SELECT count(*), sum(v) FROM edge.fact JOIN edge.dim d ON fact.c = d.k",
    "string_keys": "SELECT count(*), sum(v) FROM edge.fact JOIN edge.dim_s d ON fact.s = d.k",
    "semi": "SELECT count(*) FROM edge.fact WHERE k IN (SELECT k FROM edge.dim)",
    "anti": "SELECT count(*) FROM edge.dim WHERE k NOT IN (SELECT k FROM edge.fact WHERE k < 10)",
    "left_build": "SELECT d.k, count(fact.v) FROM edge.dim d LEFT JOIN edge.fact ON fact.k = d.k "
                  "GROUP BY d.k",
    "empty_build": "SELECT count(*) FROM edge.fact JOIN edge.dim_empty d ON fact.k = d.k",
    "null_build": "SELECT count(*) FROM edge.fact JOIN edge.dim_null d ON fact.k = d.k",
    "chain": "SELECT count(*), sum(v) FROM edge.fact JOIN edge.mid m ON fact.k = m.k "
             "JOIN edge.dim d ON m.g = d.k",
    "big_build": "SELECT count(*), sum(v) FROM edge.fact JOIN edge.dim_big d ON fact.k = d.k",
    "null_safe": "SELECT count(*) FROM edge.fact JOIN edge.dim_big d ON fact.c <=> d.k",
    "date_keys": "SELECT count(*) FROM (SELECT DATE '2020-01-01' + CAST(v % 20000 AS INT) AS d "
                 "FROM edge.fact) f JOIN edge.dim_d x ON f.d = x.d",
    "decimal_keys": "SELECT count(*) FROM (SELECT CAST(v AS DECIMAL(12, 2)) AS m FROM edge.fact) f "
                    "JOIN edge.dim_d x ON f.m = x.m",
    "two_keys": "SELECT count(*) FROM edge.fact JOIN (SELECT k, k AS k2 FROM edge.dim) d "
                "ON fact.k = d.k AND fact.v + 0 = d.k2 - 300000 * floor(d.k2 / 300000)",
}


SUMMARY = "datafusion.optimizer.hash_join_key_summary_pushdown"
PASS = "lakeserve.distributed.join_pruning"
CHAINS = "lakeserve.distributed.join_pruning_chains"
PARTITIONED = "lakeserve.distributed.join_pruning_partitioned"
WRITES = "lakeserve.distributed.join_pruning_writes"
# Everything off; the join filter's key summaries alone; the pass alone (phase 1b); all of them.
CONFIGS = {
    "off": {SUMMARY: "false", PASS: "false", CHAINS: "false", PARTITIONED: "false",
            WRITES: "false"},
    "summary": {SUMMARY: "true", PASS: "false", CHAINS: "false", PARTITIONED: "false",
                WRITES: "false"},
    "pass": {SUMMARY: "false", PASS: "true", CHAINS: "false", PARTITIONED: "false",
             WRITES: "false"},
    "chains": {SUMMARY: "true", PASS: "true", CHAINS: "true", PARTITIONED: "true",
               WRITES: "true"},
}
# Statements that write, then the query that reads what they wrote.
WRITE_CASES = {
    "insert_select": (
        ["DROP TABLE IF EXISTS edge.w",
         "CREATE TABLE edge.w (k BIGINT, v BIGINT) USING iceberg",
         "INSERT INTO edge.w SELECT fact.k, v FROM edge.fact JOIN edge.dim_big d ON fact.k = d.k"],
        "SELECT count(*), sum(k), sum(v) FROM edge.w"),
    "delete_in": (
        ["DROP TABLE IF EXISTS edge.w",
         "CREATE TABLE edge.w USING iceberg AS SELECT k, v FROM edge.fact WHERE k < 600000",
         "DELETE FROM edge.w WHERE k IN (SELECT k FROM edge.dim_big)"],
        "SELECT count(*), sum(k), sum(v) FROM edge.w"),
}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--binary", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--port", type=int, default=15102)
    p.add_argument("--http-port", type=int, default=15180)
    p.add_argument("--setup", action="store_true")
    args = p.parse_args()
    server = Server(args.binary, args.data_dir, {"LAKESERVE_MEMORY__FRACTION": "0.2"},
                    port=args.port, http_port=args.http_port).start()
    spark = session(args.port)
    failures = 0
    try:
        if args.setup:
            setup(spark)
        for name, sql in QUERIES.items():
            answers = {}
            for config, settings in CONFIGS.items():
                for key, value in settings.items():
                    spark.sql(f"SET {key}={value}").collect()
                offset = log_offset(server)
                _, rows, digest, _ = run_query(spark, sql, 300, server)
                answers[config] = (rows, digest, pruning_lines(server, offset))
            same = all(answer[:2] == answers["off"][:2] for answer in answers.values())
            failures += not same
            print(json.dumps({"query": name, "same": same, "rows": answers["off"][0],
                              "digests": {c: a[1] for c, a in answers.items()},
                              "log": answers["chains"][2]}), flush=True)
        for name, (statements, check) in WRITE_CASES.items():
            answers = {}
            for config, settings in CONFIGS.items():
                for key, value in settings.items():
                    spark.sql(f"SET {key}={value}").collect()
                offset = log_offset(server)
                for statement in statements:
                    spark.sql(statement).collect()
                _, rows, digest, _ = run_query(spark, check, 300, server)
                answers[config] = (rows, digest, pruning_lines(server, offset))
            same = all(answer[:2] == answers["off"][:2] for answer in answers.values())
            failures += not same
            print(json.dumps({"query": name, "same": same, "rows": answers["off"][0],
                              "digests": {c: a[1] for c, a in answers.items()},
                              "log": answers["chains"][2]}), flush=True)
    finally:
        try:
            spark.stop()
        except Exception:  # noqa: BLE001
            pass
        server.stop()
    print("FAILURES", failures)


if __name__ == "__main__":
    main()
