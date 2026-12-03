"""Table lifecycle under concurrency and failure, against Spark on the same catalog.

Each check prints PASS or FAIL with what it saw; the exit status is 1 on any FAIL.

  ctas-race        CLIENTS sessions CTAS one name at once: one wins, the others fail, the table
                   holds the winner's rows, and no loser's files remain
  append-race      Lakeserve and Spark sessions append to one table at once: every append
                   commits, the row count is their sum, and each engine reads the other's rows
  alter-race       sessions add different columns at once: every column is added
  fanout           an INSERT and a MERGE that write thousands of partitions at once commit
  ctas-killed      a CTAS whose server is killed while it writes leaves no table
  drop-purge       DROP TABLE PURGE leaves no object under the table location
  rename           a renamed table answers to its new name only, on both engines
  recreate         a name dropped without PURGE can be created again at the same location

Usage: python lifecycle.py [CHECK ...]   (default: all but ctas-killed)
Environment: LAKESERVE (sc://localhost:15102), SPARK (sc://localhost:15103), DATABASE
(lakeserve_w_lifecycle), CLIENTS (8), SERVER_PID_FILE (for ctas-killed: the pid of the server to
kill; the caller restarts it), WAREHOUSE (the catalog's warehouse: with Glue, its s3:// warehouse
in AWS_REGION; with REST_URI, the local catalog's).
"""

import os
import sys
import threading
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET

from pyspark.sql import SparkSession

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "writes"))
import aws  # noqa: E402

LAKESERVE = os.environ.get("LAKESERVE", "sc://localhost:15102")
SPARK = os.environ.get("SPARK", "sc://localhost:15103")
DATABASE = os.environ.get("DATABASE", "lakeserve_w_lifecycle")
CLIENTS = int(os.environ.get("CLIENTS", "8"))
WAREHOUSE = aws.default_warehouse()
results = []


SESSIONS = []


def session(remote):
    created = SparkSession.builder.remote(remote).create()
    SESSIONS.append(created)
    return created


def name(kind):
    return f"{DATABASE}.{kind}_{uuid.uuid4().hex[:8]}"


def check(label, ok, detail=""):
    results.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {label}{': ' + detail if detail else ''}", flush=True)


def objects(prefix_uri):
    """The keys under a file: or s3:// prefix."""
    local = aws.local_path(prefix_uri)
    if local is not None:
        # Hadoop's local file system writes a hidden .crc beside each file; those are not objects.
        return [os.path.join(d, f) for d, _, files in os.walk(local.rstrip("/")) for f in files
                if not f.endswith(".crc")]
    bucket, prefix = prefix_uri.removeprefix("s3://").split("/", 1)
    keys, token = [], None
    while True:
        query = {"list-type": "2", "prefix": prefix.rstrip("/") + "/"}
        if token:
            query["continuation-token"] = token
        url = f"https://{bucket}.s3.{aws.REGION}.amazonaws.com/?{urllib.parse.urlencode(query)}"
        status, _, body = aws.request("GET", url, "s3")
        if status != 200:
            raise RuntimeError(f"list {prefix_uri}: {status} {body[:200]!r}")
        root = ET.fromstring(body)
        ns = {"s3": root.tag.split("}")[0].strip("{")}
        keys += [e.text for e in root.findall("s3:Contents/s3:Key", ns)]
        token_el = root.find("s3:NextContinuationToken", ns)
        if token_el is None:
            return keys
        token = token_el.text


# Contention retries: many writers commit to one table at once, more than Iceberg's default
# four retries absorb (Spark's writers fail the same way under them).
RETRIES = "TBLPROPERTIES ('commit.retry.num-retries' = '30', 'commit.retry.min-wait-ms' = '50', " \
          "'commit.retry.max-wait-ms' = '2000')"


def fresh(spark, table):
    """Catalogs hold tables for a while: read what the other engine committed."""
    spark.sql(f"REFRESH TABLE {table}").collect()
    return spark


def location(spark, table):
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    return next(r[1] for r in rows if r[0] == "Location")


def run_all(sessions, work):
    """Runs work(i, session) on each session at once; returns the exceptions by index."""
    errors = {}
    barrier = threading.Barrier(len(sessions))

    def worker(i, s):
        barrier.wait()
        try:
            work(i, s)
        except Exception as e:  # recorded per worker
            errors[i] = e

    threads = [threading.Thread(target=worker, args=(i, s)) for i, s in enumerate(sessions)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return errors


def ctas_race(spark):
    t = name("race")
    sessions = [session(LAKESERVE) for _ in range(CLIENTS)]
    errors = run_all(sessions, lambda i, s: s.sql(
        f"CREATE TABLE {t} USING iceberg AS SELECT id, {i} AS writer FROM range(1000)").collect())
    winners = [i for i in range(CLIENTS) if i not in errors]
    check("ctas-race: exactly one CTAS commits", len(winners) == 1,
          f"{len(winners)} committed; errors: {sorted({str(e).splitlines()[0][:400] for e in errors.values()})}")
    rows = fresh(spark, t).sql(f"SELECT writer, COUNT(*) FROM {t} GROUP BY writer").collect()
    check("ctas-race: the table holds only the winner's rows",
          len(winners) == 1 and [(r[0], r[1]) for r in rows] == [(winners[0], 1000)], str(rows))
    files = [k for k in objects(location(spark, t)) if "/data/" in k]
    live = spark.sql(f"SELECT COUNT(*) FROM {t}.files").collect()[0][0]
    check("ctas-race: the losers' data files are removed", len(files) == live,
          f"{len(files)} data objects, {live} live files")
    spark.sql(f"DROP TABLE {t} PURGE")


def append_race(spark):
    t = name("append")
    spark.sql(f"CREATE TABLE {t} (id BIGINT, writer STRING) USING iceberg {RETRIES}").collect()
    sessions = [session(LAKESERVE) for _ in range(CLIENTS)] + [session(SPARK) for _ in range(4)]
    errors = run_all(sessions, lambda i, s: s.sql(
        f"INSERT INTO {t} SELECT id, 'w{i}' FROM range(100)").collect())
    check("append-race: every append commits", not errors,
          str({i: str(e).splitlines()[0][:160] for i, e in errors.items()}))
    expected = 100 * len(sessions)
    for engine, remote in (("spark", SPARK), ("lakeserve", LAKESERVE)):
        # Each engine reads the other's commits after a refresh, as Spark's users do.
        count = fresh(session(remote), t).sql(f"SELECT COUNT(DISTINCT writer), COUNT(*) FROM {t}").collect()[0]
        check(f"append-race: {engine} reads every append",
              (count[0], count[1]) == (len(sessions), expected), str(count))
    spark.sql(f"DROP TABLE {t} PURGE")


def alter_race(spark):
    t = name("alter")
    spark.sql(f"CREATE TABLE {t} (id BIGINT) USING iceberg {RETRIES}").collect()
    sessions = [session(LAKESERVE) for _ in range(CLIENTS)]
    errors = run_all(sessions, lambda i, s: s.sql(f"ALTER TABLE {t} ADD COLUMN c{i} STRING").collect())
    check("alter-race: every ALTER commits", not errors,
          str({i: str(e).splitlines()[0][:160] for i, e in errors.items()}))
    columns = set(fresh(spark, t).table(t).columns)
    check("alter-race: every column is added", columns == {"id", *(f"c{i}" for i in range(CLIENTS))},
          str(sorted(columns)))
    spark.sql(f"DROP TABLE {t} PURGE")


def fanout(spark):
    t = name("fanout")
    lakeserve = session(LAKESERVE)
    # Every writer keeps a file open for each partition it meets, as merge-on-read writes do.
    lakeserve.sql(f"CREATE TABLE {t} (id BIGINT, v STRING) USING iceberg PARTITIONED BY (id) "
                  f"TBLPROPERTIES ('write.spark.fanout.enabled' = 'true', 'write.distribution-mode' = 'none')").collect()
    lakeserve.sql(f"INSERT INTO {t} SELECT id, CAST(id AS STRING) FROM range(2000)").collect()
    lakeserve.sql(f"MERGE INTO {t} AS t USING (SELECT id, 'm' AS v FROM range(1000, 3000)) AS s "
                  f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
                  f"WHEN NOT MATCHED THEN INSERT *").collect()
    row = fresh(spark, t).sql(f"SELECT COUNT(*), COUNT(DISTINCT id), SUM(CASE WHEN v = 'm' THEN 1 END) "
                              f"FROM {t}").collect()[0]
    check("fanout: an insert and a merge over thousands of partitions commit",
          (row[0], row[1], row[2]) == (3000, 3000, 2000), str(row))
    spark.sql(f"DROP TABLE {t} PURGE").collect()


def ctas_killed(spark):
    pid_file = os.environ["SERVER_PID_FILE"]
    t = name("killed")
    lakeserve = session(LAKESERVE)

    def ctas():
        try:
            lakeserve.sql(f"CREATE TABLE {t} USING iceberg AS SELECT id, repeat('x', 100) AS s "
                          f"FROM range(200000000)").collect()
        except Exception:
            pass

    thread = threading.Thread(target=ctas)
    thread.start()
    time.sleep(8)
    os.kill(int(open(pid_file).read().strip()), 9)
    thread.join(timeout=60)
    exists = spark.sql(f"SHOW TABLES IN {DATABASE} LIKE '{t.split('.')[1]}'").count() > 0
    check("ctas-killed: no table appears", not exists)
    if exists:
        spark.sql(f"DROP TABLE {t} PURGE")


def drop_purge(spark):
    t = name("purge")
    lakeserve = session(LAKESERVE)
    lakeserve.sql(f"CREATE TABLE {t} USING iceberg PARTITIONED BY (bucket(4, id)) AS "
                  f"SELECT id FROM range(10000)").collect()
    lakeserve.sql(f"DELETE FROM {t} WHERE id % 7 = 0").collect()
    where = location(spark, t)
    before = len(objects(where))
    lakeserve.sql(f"DROP TABLE {t} PURGE").collect()
    after = objects(where)
    check("drop-purge: no object remains under the location", before > 0 and not after,
          f"{before} objects before, {len(after)} after")


def rename(spark):
    t, u = name("from"), name("to")
    lakeserve = session(LAKESERVE)
    lakeserve.sql(f"CREATE TABLE {t} USING iceberg AS SELECT id FROM range(10)").collect()
    lakeserve.sql(f"ALTER TABLE {t} RENAME TO {u}").collect()
    for engine, s in (("spark", spark), ("lakeserve", lakeserve)):
        count = s.sql(f"SELECT COUNT(*) FROM {u}").collect()[0][0]
        gone = s.sql(f"SHOW TABLES IN {DATABASE} LIKE '{t.split('.')[1]}'").count() == 0
        check(f"rename: {engine} reads the new name and not the old", count == 10 and gone,
              f"count {count}, old name gone {gone}")
    lakeserve.sql(f"INSERT INTO {u} SELECT id FROM range(5)").collect()
    count = fresh(spark, u).sql(f"SELECT COUNT(*) FROM {u}").collect()[0][0]
    check("rename: the renamed table takes writes", count == 15, f"count {count}")
    spark.sql(f"DROP TABLE {u} PURGE")


def recreate(spark):
    t = name("again")
    lakeserve = session(LAKESERVE)
    lakeserve.sql(f"CREATE TABLE {t} USING iceberg AS SELECT id FROM range(10)").collect()
    where = location(spark, t)
    lakeserve.sql(f"DROP TABLE {t}").collect()
    lakeserve.sql(f"CREATE TABLE {t} (id BIGINT, s STRING) USING iceberg LOCATION '{where}'").collect()
    lakeserve.sql(f"INSERT INTO {t} VALUES (1, 'a')").collect()
    rows = fresh(spark, t).sql(f"SELECT * FROM {t}").collect()
    check("recreate: the new table starts empty at the old location",
          [(r[0], r[1]) for r in rows] == [(1, "a")], str(rows))
    spark.sql(f"DROP TABLE {t} PURGE")


CHECKS = {"ctas-race": ctas_race, "append-race": append_race, "alter-race": alter_race,
          "fanout": fanout, "ctas-killed": ctas_killed, "drop-purge": drop_purge, "rename": rename,
          "recreate": recreate}


def main():
    selected = sys.argv[1:] or [c for c in CHECKS if c != "ctas-killed"]
    spark = session(SPARK)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {DATABASE}").collect()
    for check_name in selected:
        try:
            CHECKS[check_name](spark)
        except Exception as e:  # a check that cannot finish fails
            check(f"{check_name}: finished", False, str(e).splitlines()[0][:300])
    for created in SESSIONS:
        try:
            created.stop()
        except Exception:
            pass
    # The client's threads can outlive their sessions and hold the interpreter open.
    sys.stdout.flush()
    os._exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
