"""Deletes: Lakeserve reads Iceberg tables whose rows Spark deleted without rewriting their files.

Spark writes the same rows to a table of format version 3, whose deleted rows are deletion
vectors, and to one of version 2, whose deleted rows are position delete files, both
merge-on-read. After each of DELETE, UPDATE and MERGE, Lakeserve answers a set of queries as
Spark does: scans with and without filters, aggregates, COUNT(*), MIN and MAX, limits and joins.
A step that leaves no delete file of the table's kind fails the suite, as it would compare
nothing.

Usage: python deletes.py [ROWS]   (default 200000)
Environment: LAKESERVE (sc://localhost:15002), SPARK (sc://localhost:15003, the writer and the
reference), DATABASE (lakeserve_verify), STALENESS (60).
"""

import os
import sys
import time

from pyspark.sql import SparkSession

DATABASE = os.environ.get("DATABASE", "lakeserve_verify")
STALENESS = float(os.environ.get("STALENESS", "60"))
LABELS = f"{DATABASE}.deletes_labels"

# Small files, row groups and pages, so that deletes fall in many of each.
PROPERTIES = {
    "write.delete.mode": "merge-on-read",
    "write.update.mode": "merge-on-read",
    "write.merge.mode": "merge-on-read",
    "write.target-file-size-bytes": str(1 << 20),
    "write.parquet.row-group-size-bytes": str(256 << 10),
    "write.parquet.page-size-bytes": str(16 << 10),
}

ROW = """id, CAST(id % 4 AS INT) AS bucket, DATE_ADD(DATE '2024-01-01', CAST(id % 365 AS INT)) AS day,
CAST((id % 10007) / 100.0 AS DECIMAL(12, 2)) AS amount, CONCAT('name-', id % 1000) AS name,
CASE WHEN id % 11 = 0 THEN NULL ELSE CONCAT('note ', id) END AS note"""


def steps(rows):
    """The statements that delete rows of a table `{t}` of `rows` rows, by step."""
    return [
        ("delete", ["DELETE FROM {t} WHERE id % 97 = 3"]),
        ("update", ["UPDATE {t} SET amount = amount + 1, note = 'updated' WHERE id % 53 = 7"]),
        ("delete again", [
            f"DELETE FROM {{t}} WHERE id BETWEEN {rows // 4} AND {rows // 4 + rows // 40}",
            "DELETE FROM {t} WHERE id % 97 = 4",
        ]),
        ("merge", [
            f"""MERGE INTO {{t}} AS t USING (SELECT {ROW} FROM range({rows - rows // 100}, {rows + rows // 100})) AS s
            ON t.id = s.id
            WHEN MATCHED AND s.id % 3 = 0 THEN DELETE
            WHEN MATCHED THEN UPDATE SET t.amount = s.amount + 2, t.note = 'merged'
            WHEN NOT MATCHED THEN INSERT *""",
        ]),
    ]


def queries(rows):
    """The queries over a table `{t}` whose answers the engines must agree on."""
    return {
        "scan": "SELECT id, bucket, day, amount, name, note FROM {t}",
        "columns": "SELECT id, note FROM {t}",
        "range": f"SELECT id, amount, name FROM {{t}} WHERE id BETWEEN {rows // 4 - 500} AND {rows // 4 + 500}",
        "deleted row": "SELECT id, amount FROM {t} WHERE id = 100",
        "kept row": "SELECT id, bucket, day, amount, name, note FROM {t} WHERE id = 101",
        "string filter": "SELECT id, day FROM {t} WHERE name = 'name-77'",
        "filters": "SELECT id, amount FROM {t} WHERE day = DATE '2024-03-05' AND amount > 50",
        "partition filter": "SELECT id FROM {t} WHERE bucket = 2 AND id % 10 = 0",
        "null filter": "SELECT COUNT(*) FROM {t} WHERE note IS NULL",
        "updated": "SELECT note, COUNT(*), SUM(amount) FROM {t} WHERE note IN ('updated', 'merged') GROUP BY note",
        "count": "SELECT COUNT(*) FROM {t}",
        "filtered count": "SELECT COUNT(*) FROM {t} WHERE bucket = 1",
        "bounds": "SELECT MIN(id), MAX(id), MIN(day), MAX(day), MIN(amount), MAX(amount), MIN(name) FROM {t}",
        "aggregates": "SELECT SUM(amount), COUNT(note), COUNT(DISTINCT name), SUM(id) FROM {t}",
        "groups": "SELECT bucket, COUNT(*), SUM(amount), MIN(id), MAX(id) FROM {t} GROUP BY bucket",
        "first rows": "SELECT id, amount FROM {t} ORDER BY id LIMIT 20",
        "last rows": "SELECT id, amount FROM {t} ORDER BY id DESC LIMIT 20",
        "limited count": "SELECT COUNT(*) FROM (SELECT id FROM {t} LIMIT 1000)",
        "join": f"""SELECT l.label, COUNT(*), SUM(t.amount) FROM {{t}} AS t
            JOIN {LABELS} AS l ON t.bucket = l.bucket GROUP BY l.label""",
        "self join": "SELECT COUNT(*), SUM(a.amount) FROM {t} AS a JOIN {t} AS b ON a.id = b.id + 1 WHERE b.id % 5 = 0",
    }


def answer(session, sql):
    return sorted((tuple(row) for row in session.sql(sql).collect()), key=repr)


def wait_for_state(lakeserve, spark, table):
    """Whether Lakeserve reads the state Spark left `table` in within the staleness bound."""
    state = f"SELECT COUNT(*), SUM(id), SUM(amount), COUNT(note) FROM {table}"
    want = answer(spark, state)
    deadline = time.time() + STALENESS + 10
    while time.time() < deadline:
        if answer(lakeserve, state) == want:
            return True
        time.sleep(0.5)
    return False


def compare(lakeserve, spark, table, step, rows, problems):
    """Compares the engines' answers over `table` after `step`; returns the queries compared."""
    for name, sql in queries(rows).items():
        sql = sql.format(t=table)
        try:
            got = answer(lakeserve, sql)
        except Exception as error:  # noqa: BLE001 - any failure of a query is a problem
            problems.append(f"{table} after {step}, {name}: {str(error).splitlines()[0][:200]}")
            continue
        want = answer(spark, sql)
        if got != want:
            differing = next((pair for pair in zip(got, want) if pair[0] != pair[1]), None)
            problems.append(f"{table} after {step}, {name}: {len(got)} rows, Spark {len(want)}; "
                            f"first difference {differing}")
    # Without an order any rows of the table answer a limit: as many as asked, none deleted.
    ids = {row[0] for row in spark.sql(f"SELECT id FROM {table}").collect()}
    limited = [row[0] for row in lakeserve.sql(f"SELECT id FROM {table} LIMIT 500").collect()]
    if len(limited) != min(500, len(ids)) or not set(limited) <= ids:
        problems.append(f"{table} after {step}, limit: {len(limited)} rows, "
                        f"{len(set(limited) - ids)} of them deleted")
    return len(queries(rows)) + 1


def main():
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    spark = SparkSession.builder.remote(os.environ.get("SPARK", "sc://localhost:15003")).create()
    lakeserve = SparkSession.builder.remote(
        os.environ.get("LAKESERVE", "sc://localhost:15002")).create()
    tables = {f"{DATABASE}.deletes_v3": ("3", "PUFFIN"), f"{DATABASE}.deletes_v2": ("2", "PARQUET")}

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {DATABASE}").collect()
    for table in [*tables, LABELS]:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE").collect()
    spark.sql(f"CREATE TABLE {LABELS} USING iceberg AS "
              "SELECT CAST(id AS INT) AS bucket, CONCAT('label-', id % 3) AS label FROM range(4)").collect()
    properties = ", ".join(f"'{key}' = '{value}'" for key, value in PROPERTIES.items())
    for table, (version, _) in tables.items():
        spark.sql(f"""CREATE TABLE {table}
            (id BIGINT, bucket INT, day DATE, amount DECIMAL(12, 2), name STRING, note STRING)
            USING iceberg PARTITIONED BY (bucket)
            TBLPROPERTIES ('format-version' = '{version}', {properties})""").collect()
        for low, high in [(0, rows // 2), (rows // 2, rows)]:
            spark.sql(f"INSERT INTO {table} SELECT {ROW} FROM range({low}, {high})").collect()

    problems = []
    compared = 0
    for table, (_, delete_format) in tables.items():
        for step, statements in steps(rows):
            for statement in statements:
                spark.sql(statement.format(t=table)).collect()
            delete_files = spark.sql(
                f"SELECT COUNT(*) FROM {table}.delete_files WHERE file_format = '{delete_format}'"
            ).collect()[0][0]
            if delete_files == 0:
                problems.append(f"{table} after {step}: no {delete_format} delete files")
            if not wait_for_state(lakeserve, spark, table):
                problems.append(f"{table} after {step}: its rows never matched Spark's")
                continue
            compared += compare(lakeserve, spark, table, step, rows, problems)
            print(f"{table} after {step}: {delete_files} delete files", flush=True)

    for problem in problems[:20]:
        print("FAIL", problem)
    print(f"{compared} answers compared, {len(problems)} problems")
    for table in [*tables, LABELS]:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE").collect()
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
