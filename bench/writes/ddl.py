"""Statement latency: the statements of a table's life timed on Lakeserve and on Spark, over one
catalog.

Each round creates a table, writes it (INSERT VALUES and SELECT, CTAS, RTAS, DELETE, UPDATE,
MERGE), reads it and its metadata, alters it, renames it and drops it with PURGE, on each engine in
turn, so both see the same catalog and storage at the same time.
The CSV has one row per engine, statement and round; the summary prints medians.

Usage: python ddl.py OUT.csv [ROUNDS]
Environment: LAKESERVE (sc://localhost:15102), SPARK (sc://localhost:15103), DATABASE
(lakeserve_w_ddlbench), ROWS (rows of the CTAS source, 100000), MARK (mark statements in the
server's log for ddl_profile.py).
"""

import csv
import os
import statistics
import sys
import time
import uuid

from pyspark.sql import SparkSession

ENGINES = {
    "lakeserve": os.environ.get("LAKESERVE", "sc://localhost:15102"),
    "spark": os.environ.get("SPARK", "sc://localhost:15103"),
}
DATABASE = os.environ.get("DATABASE", "lakeserve_w_ddlbench")
ROWS = int(os.environ.get("ROWS", "100000"))
# With MARK set, each Lakeserve statement follows a query of MARK_BASE + its index rows, so the
# server's log can be split by statement (bench/writes/ddl_profile.py).
MARK = bool(os.environ.get("MARK"))
MARK_BASE = 1000


def statements(t, u):
    source = f"SELECT id, CAST(id % 97 AS STRING) AS cat, id * 2 AS v FROM range({ROWS})"
    return [
        ("create", f"CREATE TABLE {t} (id BIGINT, cat STRING, v BIGINT) USING iceberg"),
        ("insert-values", f"INSERT INTO {t} VALUES (1, 'a', 2), (2, 'b', 4)"),
        ("insert", f"INSERT INTO {t} {source}"),
        ("drop", f"DROP TABLE {t} PURGE"),
        ("ctas", f"CREATE TABLE {t} USING iceberg PARTITIONED BY (bucket(4, id)) AS {source}"),
        ("rtas", f"CREATE OR REPLACE TABLE {t} USING iceberg AS {source} WHERE id % 2 = 0"),
        ("describe", f"DESCRIBE TABLE EXTENDED {t}"),
        ("show-tables", f"SHOW TABLES IN {DATABASE} LIKE 't_*'"),
        ("count", f"SELECT COUNT(*) FROM {t}"),
        ("point-select", f"SELECT * FROM {t} WHERE id = 4242"),
        ("snapshots", f"SELECT COUNT(*) FROM {t}.snapshots"),
        ("delete", f"DELETE FROM {t} WHERE id % 1000 = 0"),
        ("update", f"UPDATE {t} SET v = v + 1 WHERE id % 1000 = 2"),
        ("merge", f"MERGE INTO {t} AS t USING (SELECT id, 'm' AS cat, id AS v FROM range(100)) AS s "
                  f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *"),
        ("alter-add", f"ALTER TABLE {t} ADD COLUMN extra STRING"),
        ("alter-props", f"ALTER TABLE {t} SET TBLPROPERTIES ('k' = 'v')"),
        ("rename", f"ALTER TABLE {t} RENAME TO {u}"),
        ("drop-purge", f"DROP TABLE {u} PURGE"),
    ]


def main():
    out = sys.argv[1]
    rounds = int(sys.argv[2]) if len(sys.argv) > 2 else 5
    # create(), not getOrCreate(), which would hand every engine the first session.
    sessions = {name: SparkSession.builder.remote(url).create() for name, url in ENGINES.items()}
    sessions["lakeserve"].conf.set("lakeserve.reuse.enabled", "false")
    versions = {name: s.sql("SELECT version()").collect()[0][0] for name, s in sessions.items()}
    print("versions:", versions, flush=True)
    if len(set(versions.values())) < len(versions):
        raise SystemExit("the engines answer as the same server: check LAKESERVE and SPARK")
    sessions["spark"].sql(f"CREATE NAMESPACE IF NOT EXISTS {DATABASE}")
    rows = []
    for round_ in range(rounds):
        # Alternate which engine goes first, so neither always meets a colder catalog or store.
        order = list(sessions.items())
        if round_ % 2:
            order.reverse()
        for engine, session in order:
            suffix = uuid.uuid4().hex[:8]
            t, u = f"{DATABASE}.t_{engine}_{suffix}", f"{DATABASE}.u_{engine}_{suffix}"
            for index, (name, sql) in enumerate(statements(t, u)):
                if MARK and engine == "lakeserve":
                    # A query whose row count names the statement that follows, in the server log.
                    session.sql(f"SELECT id FROM range({MARK_BASE + index})").collect()
                start = time.perf_counter()
                error = ""
                try:
                    session.sql(sql).collect()
                except Exception as e:  # the row records the failure
                    error = str(e).splitlines()[0][:200]
                seconds = time.perf_counter() - start
                rows.append({"engine": engine, "statement": name, "round": round_,
                             "seconds": round(seconds, 4), "error": error})
                if error:
                    print(f"{engine} {name}: {error}", flush=True)
            for name in (t, u):
                try:
                    session.sql(f"DROP TABLE IF EXISTS {name} PURGE").collect()
                except Exception:
                    pass
    with open(out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    names = [name for name, _ in statements("t", "u")]
    print(f"{'statement':<14}{'lakeserve':>10}{'spark':>10}{'ratio':>8}   (median s; min in brackets)")
    for name in names:
        cells, medians = [], []
        for engine in sessions:
            ok = [r["seconds"] for r in rows if r["engine"] == engine and r["statement"] == name
                  and not r["error"]]
            medians.append(statistics.median(ok) if ok else None)
            cells.append(f"{statistics.median(ok):>6.3f} [{min(ok):.3f}]" if ok else f"{'error':>14}")
        ratio = (f"{medians[0] / medians[1]:>8.2f}" if None not in medians and medians[1] else "")
        print(f"{name:<14}" + "".join(cells) + ratio)

if __name__ == "__main__":
    main()
