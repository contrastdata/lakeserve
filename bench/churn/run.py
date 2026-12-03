"""Changing-table benchmark: Lakeserve serves a fixed query mix while Spark keeps changing the table.

Spark (over Spark Connect) owns every write, so the suite does not depend on Lakeserve's write
path. A run has three phases:

  churn        a writer appends a small batch of hits rows per commit (fast appends, so every
               commit adds a manifest), now and then updates recent rows and deletes rows across
               the table (merge-on-read: deletion vectors on format 3, position delete files on
               format 2), while readers run the query mix in a closed loop;
  maintenance  the writer stops; Spark compacts data files, rewrites delete files and manifests,
               and expires snapshots while the readers keep going;
  recovery     readers alone, on the maintained table.

With --churn-secs 0 --no-maintain the readers run alone on the table as it stands (phase static),
which ab.sh uses to compare servers on one frozen churned state.

Every query, commit and sample lands in OUT/events.jsonl; report.py OUT summarises them over
time. Samples hold the server's metrics (object store requests, cache sizes) and, every
--stats-every seconds, the table's snapshot, manifest, data file and delete file counts.

Usage:
  python run.py setup [--format-version 3] [--rows-mod 10]   create the table and the append pool
  python run.py run [--churn-secs 3600] [--readers 4] ...    run the phases
  python run.py drop                                         drop the database and purge its files
Environment: LAKESERVE (sc://localhost:15002), SPARK (sc://localhost:15003), METRICS
(http://127.0.0.1:9464/metrics), DATABASE (lakeserve_churn), SOURCE (lakeserve_clickbench.hits),
LOCATION (the catalog warehouse's default when unset).
"""

import argparse
import hashlib
import json
import os
import random
import sys
import threading
import time
import urllib.request

from pyspark.sql import SparkSession

DATABASE = os.environ.get("DATABASE", "lakeserve_churn")
SOURCE = os.environ.get("SOURCE", "lakeserve_clickbench.hits")
LOCATION = os.environ.get("LOCATION")
TABLE = f"{DATABASE}.hits"
POOL = f"{DATABASE}.pool"
POOL_BUCKETS = 1000

PROPERTIES = {
    "write.delete.mode": "merge-on-read",
    "write.update.mode": "merge-on-read",
    "write.merge.mode": "merge-on-read",
    # Streaming writers append without merging manifests, so manifests pile up between
    # maintenance runs, as they do under Flink or Kafka Connect.
    "commit.manifest-merge.enabled": "false",
    "write.parquet.compression-codec": "zstd",
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "100",
}

# The mix readers cycle through. {t} is the table; {recent} the start of the last five minutes,
# which only appended rows reach.
QUERIES = {
    "count": "SELECT COUNT(*) FROM {t}",
    "recent": "SELECT COUNT(*), SUM(ResolutionWidth), MAX(EventTime) FROM {t} WHERE EventTime >= TIMESTAMP '{recent}'",
    "agg": "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM {t}",
    "adv": "SELECT AdvEngineID, COUNT(*) FROM {t} WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
    "phone": "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM {t} WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10",
    "search": "SELECT SearchPhrase, COUNT(*) AS c FROM {t} WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
    "point": "SELECT WatchID, URL FROM {t} WHERE UserID = 435090932899640449 ORDER BY WatchID",
    "counter": "SELECT URL, COUNT(*) AS c FROM {t} WHERE CounterID = 62 AND IsRefresh = 0 AND URL <> '' GROUP BY URL ORDER BY c DESC LIMIT 10",
    "plan": "EXPLAIN SELECT MobilePhoneModel, COUNT(*) FROM {t} WHERE EventTime >= TIMESTAMP '{recent}' GROUP BY MobilePhoneModel",
}
# Queries whose answers do not depend on the clock, so equal tables give equal fingerprints.
STABLE = {"count", "agg", "adv", "phone", "search", "point", "counter"}


def spark_session():
    return SparkSession.builder.remote(os.environ.get("SPARK", "sc://localhost:15003")).create()


def lakeserve_session():
    session = SparkSession.builder.remote(os.environ.get("LAKESERVE", "sc://localhost:15002")).create()
    session.conf.set("lakeserve.reuse.enabled", "false")
    return session


def sql(session, text):
    return session.sql(text).collect()


def setup(args):
    spark = spark_session()
    location = f" LOCATION '{LOCATION}'" if LOCATION else ""
    sql(spark, f"CREATE NAMESPACE IF NOT EXISTS {DATABASE}{location}")
    sql(spark, f"DROP TABLE IF EXISTS {TABLE} PURGE")
    sql(spark, f"DROP TABLE IF EXISTS {POOL} PURGE")
    properties = dict(PROPERTIES, **{"format-version": str(args.format_version)})
    props = ", ".join(f"'{k}' = '{v}'" for k, v in properties.items())
    sql(
        spark,
        f"CREATE TABLE {TABLE} USING iceberg TBLPROPERTIES ({props}) AS "
        f"SELECT * FROM {SOURCE} WHERE pmod(WatchID, {args.rows_mod}) = 0",
    )
    sql(
        spark,
        f"CREATE TABLE {POOL} USING iceberg AS SELECT *, CAST(pmod(UserID, {POOL_BUCKETS}) AS INT) AS bucket "
        f"FROM {SOURCE} WHERE pmod(WatchID, {args.pool_mod}) = 1",
    )
    print(json.dumps(table_stats(spark)))


def drop(_args):
    spark = spark_session()
    sql(spark, f"DROP TABLE IF EXISTS {TABLE} PURGE")
    sql(spark, f"DROP TABLE IF EXISTS {POOL} PURGE")
    sql(spark, f"DROP NAMESPACE IF EXISTS {DATABASE}")


def table_stats(spark):
    return sql(
        spark,
        f"""SELECT
          (SELECT COUNT(*) FROM {TABLE}.snapshots) AS snapshots,
          (SELECT COUNT(*) FROM {TABLE}.manifests WHERE content = 0) AS data_manifests,
          (SELECT COUNT(*) FROM {TABLE}.manifests WHERE content = 1) AS delete_manifests,
          (SELECT COUNT(*) FROM {TABLE}.data_files) AS data_files,
          (SELECT COALESCE(SUM(record_count), 0) FROM {TABLE}.data_files) AS data_rows,
          (SELECT COUNT(*) FROM {TABLE}.delete_files) AS delete_files,
          (SELECT COALESCE(SUM(record_count), 0) FROM {TABLE}.delete_files) AS deleted_positions,
          (SELECT COUNT(*) FROM {TABLE}.metadata_log_entries) AS metadata_log""",
    )[0].asDict()


def scrape_metrics():
    url = os.environ.get("METRICS", "http://127.0.0.1:9464/metrics")
    out = {}
    with urllib.request.urlopen(url, timeout=5) as response:
        for line in response.read().decode().splitlines():
            if line.startswith("lakeserve_") and " " in line:
                name, value = line.rsplit(" ", 1)
                try:
                    out[name] = float(value)
                except ValueError:
                    pass
    return out


class Log:
    def __init__(self, path):
        self.file = open(path, "a", buffering=1)
        self.lock = threading.Lock()

    def write(self, **record):
        with self.lock:
            self.file.write(json.dumps(record, default=str) + "\n")


def fingerprint(rows):
    return hashlib.sha256(repr([tuple(r) for r in rows]).encode()).hexdigest()[:16]


def reader(index, args, phase, stop, log):
    session = lakeserve_session()
    names = args.query or list(QUERIES)
    random.Random(index).shuffle(names)
    i = 0
    while not stop.is_set():
        name = names[i % len(names)]
        i += 1
        recent = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(time.time() - 300))
        start = time.time()
        try:
            rows = sql(session, QUERIES[name].format(t=TABLE, recent=recent))
            error = None
        except Exception as e:  # noqa: BLE001 - a failed query is a result
            rows, error = [], str(e).splitlines()[0][:300]
        log.write(
            kind="query",
            t=start,
            phase=phase[0],
            reader=index,
            query=name,
            latency=time.time() - start,
            rows=len(rows),
            fingerprint=fingerprint(rows) if name in STABLE else None,
            error=error,
        )
        if args.think_ms:
            stop.wait(args.think_ms / 1000)


def append_statement(spark, files):
    # The writer's session keeps the pool in memory, so that an append reads nothing from S3.
    sql(spark, f"CACHE TABLE churn_pool AS SELECT * FROM {POOL}")
    columns = []
    for row in sql(spark, f"DESCRIBE {TABLE}"):
        if not row[0] or row[0].startswith("#"):
            break
        columns.append(row[0])
    replaced = {"EventTime": "current_timestamp() AS EventTime", "EventDate": "current_date() AS EventDate"}
    select = ", ".join(replaced.get(c, c) for c in columns)
    return f"INSERT INTO {TABLE} SELECT /*+ REPARTITION({files}) */ {select} FROM churn_pool WHERE bucket = {{bucket}}"


def writer(args, stop, log, counters):
    spark = spark_session()
    insert = append_statement(spark, args.files_per_commit)
    commit = 0
    while not stop.is_set():
        started = time.time()
        commit += 1
        statements = [("append", insert.format(bucket=commit % POOL_BUCKETS))]
        if args.update_every and commit % args.update_every == 0:
            # Late corrections reach recent rows, so mostly recently appended files.
            statements.append((
                "update",
                f"UPDATE {TABLE} SET IsRefresh = 1 - IsRefresh WHERE EventTime >= "
                f"current_timestamp() - INTERVAL 10 MINUTES AND pmod(WatchID, 7) = {commit % 7}",
            ))
        if args.delete_every and commit % args.delete_every == 0:
            # Erasure requests reach rows anywhere in the table, so every data file.
            statements.append(("delete", f"DELETE FROM {TABLE} WHERE pmod(UserID, 1009) = {commit % 1009}"))
        for kind, text in statements:
            t = time.time()
            try:
                sql(spark, text)
                error = None
            except Exception as e:  # noqa: BLE001 - a failed commit is a result
                error = str(e).splitlines()[0][:300]
            log.write(kind="commit", t=t, op=kind, seconds=time.time() - t, error=error)
            counters[kind] = counters.get(kind, 0) + (error is None)
        left = args.commit_interval - (time.time() - started)
        if left > 0:
            stop.wait(left)


def sampler(args, phase, stop, log):
    spark = spark_session()
    last_stats = 0.0
    while not stop.is_set():
        record = {"kind": "sample", "t": time.time(), "phase": phase[0]}
        try:
            record["metrics"] = scrape_metrics()
        except Exception as e:  # noqa: BLE001
            record["metrics_error"] = str(e)[:200]
        if time.time() - last_stats >= args.stats_every:
            last_stats = time.time()
            try:
                record["table"] = table_stats(spark)
            except Exception as e:  # noqa: BLE001
                record["table_error"] = str(e).splitlines()[0][:200]
        log.write(**record)
        stop.wait(args.sample_every)


def maintain(log):
    spark = spark_session()
    t = f"glue.{TABLE}"
    steps = [
        ("rewrite_data_files", f"CALL glue.system.rewrite_data_files(table => '{t}', options => map("
         "'rewrite-all', 'true', 'target-file-size-bytes', '268435456', "
         "'max-file-group-size-bytes', '10995116277760'))"),
        ("rewrite_position_delete_files", f"CALL glue.system.rewrite_position_delete_files(table => '{t}')"),
        ("rewrite_manifests", f"CALL glue.system.rewrite_manifests(table => '{t}')"),
        ("expire_snapshots", f"CALL glue.system.expire_snapshots(table => '{t}', "
         "older_than => TIMESTAMP '9999-12-31 00:00:00', retain_last => 1)"),
    ]
    for name, text in steps:
        start = time.time()
        try:
            result, error = [r.asDict() for r in sql(spark, text)], None
        except Exception as e:  # noqa: BLE001
            result, error = None, str(e).splitlines()[0][:300]
        log.write(kind="maintenance", t=start, op=name, seconds=time.time() - start, result=result, error=error)
        print(name, round(time.time() - start, 1), error or result, flush=True)


def run(args):
    os.makedirs(args.out, exist_ok=True)
    log = Log(os.path.join(args.out, "events.jsonl"))
    log.write(kind="config", t=time.time(), table=TABLE, args=vars(args), queries=QUERIES)
    phase = ["churn" if args.churn_secs else "static"]
    stop_readers, stop_writer, stop_sampler = threading.Event(), threading.Event(), threading.Event()
    counters = {}
    threads = [
        threading.Thread(target=reader, args=(i, args, phase, stop_readers, log), daemon=True)
        for i in range(args.readers)
    ]
    threads.append(threading.Thread(target=sampler, args=(args, phase, stop_sampler, log), daemon=True))
    for thread in threads:
        thread.start()
    write_thread = threading.Thread(target=writer, args=(args, stop_writer, log, counters), daemon=True)
    if args.churn_secs:
        write_thread.start()
    deadline = time.time() + args.churn_secs
    while time.time() < deadline:
        time.sleep(min(60.0, max(0.0, deadline - time.time())))
        print(f"churn {args.churn_secs - int(deadline - time.time())}s commits {counters}", flush=True)
    stop_writer.set()
    if args.churn_secs:
        write_thread.join()
    if args.maintain:
        phase[0] = "maintenance"
        maintain(log)
    if args.churn_secs or args.maintain:
        phase[0] = "recovery"
    time.sleep(args.recovery_secs)
    stop_readers.set()
    stop_sampler.set()
    for thread in threads:
        thread.join(timeout=120)
    print("done", counters, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("setup")
    p.add_argument("--format-version", type=int, default=3)
    p.add_argument("--rows-mod", type=int, default=10, help="keep one source row in N for the initial table")
    p.add_argument("--pool-mod", type=int, default=50, help="draw appends from one source row in N")
    p.set_defaults(func=setup)
    p = sub.add_parser("run")
    p.add_argument("--out", default=f"results/{time.strftime('%Y%m%d-%H%M%S')}")
    p.add_argument("--readers", type=int, default=4)
    p.add_argument("--think-ms", type=int, default=0)
    p.add_argument("--query", action="append", choices=list(QUERIES), help="run only these queries")
    p.add_argument("--churn-secs", type=int, default=3600)
    p.add_argument("--commit-interval", type=float, default=2.0, help="seconds from one commit's start to the next")
    p.add_argument("--files-per-commit", type=int, default=1, help="data files each append writes")
    p.add_argument("--update-every", type=int, default=20, help="commits between updates of recent rows; 0 for none")
    p.add_argument("--delete-every", type=int, default=100, help="commits between deletes across the table; 0 for none")
    p.add_argument("--maintain", action=argparse.BooleanOptionalAction, default=True)
    p.add_argument("--recovery-secs", type=int, default=600, help="readers alone after the writer and maintenance; "
                   "with --churn-secs 0 --no-maintain, how long they read the table as it stands")
    p.add_argument("--sample-every", type=float, default=10)
    p.add_argument("--stats-every", type=float, default=60)
    p.set_defaults(func=run)
    p = sub.add_parser("drop")
    p.set_defaults(func=drop)
    args = parser.parse_args()
    args.func(args)
    # Spark Connect sessions close their gRPC channels in finalizers, which can wait forever at
    # interpreter exit; every result is already written.
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
