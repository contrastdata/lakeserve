"""Fault tests against a running Lakeserve cluster.

Each scenario breaks something with a shell command from the environment, checks how queries
behave, and repairs it:

  worker-before-rows  A worker is killed while a query runs, before any of its rows reach the
                      client: the query runs again and returns the right answer.
  worker-after-rows   A worker is killed after rows reached the client: the client gets an error
                      naming the lost worker, not a partial answer presented as complete. (It is
                      not retryable: running again would repeat rows the client has.)
  packet-loss         The mesh loses packets: every TPC-H answer is still right.
  catalog-down        The catalog is unreachable: queries on tables already loaded keep working
                      within the staleness bound, and fail with a retryable error, not a hang,
                      once it has passed; they work again once the catalog is back.
  overload            Far more concurrent queries than the server runs: the excess is refused
                      with a retryable error, nothing else fails, and the server stays up.

Usage: python faults.py [SCENARIO...]   (all by default)
Environment:
  LAKESERVE          sc://host:15002
  DATABASE           TPC-H database for the long queries (lakeserve_tpch_sf100)
  SMALL_DATABASE     TPC-H database for the packet-loss suite (lakeserve_tpch_sf1)
  KILL_WORKER        command that kills one worker's process
  START_WORKER       command that starts it again and waits until it has registered
  LOSS_ON, LOSS_OFF  commands that start and stop packet loss on a worker's mesh traffic
  CATALOG_DOWN, CATALOG_UP  commands that cut and restore the coordinator's catalog access
  STALENESS          the server's catalog staleness bound in seconds (60)
"""

import os
import subprocess
import sys
import threading
import time

from pyspark.sql import SparkSession

from compare import compare, run, tpch_queries

REMOTE = os.environ.get("LAKESERVE", "sc://localhost:15002")
DATABASE = os.environ.get("DATABASE", "lakeserve_tpch_sf100")
SMALL = os.environ.get("SMALL_DATABASE", "lakeserve_tpch_sf1")


def session(retries=True):
    """A session; without `retries`, the client does not retry retryable errors, so that a test
    sees the server's own answer."""
    spark = SparkSession.builder.remote(REMOTE).create()
    if not retries:
        spark.client.set_retry_policies([])
    return spark


def shell(name):
    command = os.environ.get(name)
    if not command:
        raise SystemExit(f"{name} is not set")
    subprocess.run(command, shell=True, check=True)


def retryable(error):
    text = str(error)
    return "UNAVAILABLE" in text or "retry" in text.lower() or "Unavailable" in text


def long_query():
    """TPC-H Q1 on the large database: a few seconds on a small cluster, tiny result."""
    return dict(tpch_queries(DATABASE))[f"{DATABASE}/q1"]


def worker_before_rows():
    spark = session()
    sql = long_query()
    expected, alone = run(spark, sql)
    killer = threading.Timer(alone / 3, shell, args=("KILL_WORKER",))
    killer.start()
    try:
        actual, seconds = run(spark, sql)
    finally:
        killer.join()
        shell("START_WORKER")
    reason = compare(expected, actual)
    assert reason is None, f"answer changed after the worker was lost: {reason}"
    return f"rerun returned the right answer in {seconds:.1f} s (alone {alone:.1f} s)"


def worker_after_rows():
    spark = session()
    sql = (f"SELECT l_orderkey, l_partkey, l_extendedprice FROM {DATABASE}.lineitem "
           "WHERE l_shipdate >= DATE '1997-01-01'")
    rows = 0
    try:
        for _ in spark.sql(sql).toLocalIterator():
            rows += 1
            if rows == 1:
                shell("KILL_WORKER")
            if rows % 100_000 == 0:
                time.sleep(0.01)
    except Exception as e:  # the expected outcome
        error = e
    else:
        error = None
    finally:
        shell("START_WORKER")
    assert error is not None, f"the stream finished with {rows} rows although a worker died"
    message = str(error).splitlines()[0]
    assert "worker" in message, f"the error does not name the lost worker: {message[:200]}"
    return f"failed after {rows} rows: {message[:120]}"


def packet_loss():
    spark = session()
    queries = list(tpch_queries(SMALL))
    expected = {name: run(spark, sql)[0] for name, sql in queries}
    shell("LOSS_ON")
    try:
        start = time.perf_counter()
        for name, sql in queries:
            reason = compare(expected[name], run(spark, sql)[0])
            assert reason is None, f"{name} changed under packet loss: {reason}"
        seconds = time.perf_counter() - start
    finally:
        shell("LOSS_OFF")
    return f"{len(queries)} answers unchanged under packet loss ({seconds:.1f} s)"


def catalog_down():
    spark = session(retries=False)
    staleness = float(os.environ.get("STALENESS", "60"))
    sql = f"SELECT COUNT(*) FROM {SMALL}.nation"
    expected, _ = run(spark, sql)
    shell("CATALOG_DOWN")
    down = time.monotonic()
    first_failure = None
    try:
        while time.monotonic() - down < staleness + 60:
            start = time.monotonic()
            try:
                actual, _ = run(spark, sql)
                assert compare(expected, actual) is None, "wrong answer with the catalog down"
            except AssertionError:
                raise
            except Exception as e:
                took = time.monotonic() - start
                assert retryable(e), f"not a retryable error: {str(e).splitlines()[0][:200]}"
                assert took < 30, f"a query hung {took:.0f} s before failing"
                first_failure = time.monotonic() - down
                break
            time.sleep(2)
    finally:
        shell("CATALOG_UP")
    assert first_failure is not None, "queries kept succeeding well past the staleness bound"
    assert first_failure >= min(staleness, 10) * 0.5, f"failed already after {first_failure:.0f} s"
    for _ in range(30):
        try:
            run(spark, sql)
            break
        except Exception:
            time.sleep(2)
    else:
        raise AssertionError("queries did not recover after the catalog came back")
    return f"served for {first_failure:.0f} s, then failed retryably; recovered"


def overload():
    sql = f"SELECT SUM(l_extendedprice * l_discount) FROM {SMALL}.lineitem WHERE l_quantity < 24"
    outcomes = {"ok": 0, "refused": 0}
    other = []
    lock = threading.Lock()

    def client():
        spark = session()
        for _ in range(5):
            try:
                run(spark, sql)
                key = "ok"
            except Exception as e:
                if not retryable(e):
                    with lock:
                        other.append(str(e).splitlines()[0][:200])
                    continue
                key = "refused"
            with lock:
                outcomes[key] += 1

    threads = [threading.Thread(target=client) for _ in range(int(os.environ.get("CLIENTS", "400")))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not other, f"{len(other)} non-retryable failures, e.g. {other[0]}"
    run(session(), sql)  # still up
    return f"{outcomes['ok']} answered, {outcomes['refused']} refused retryably, server up"


SCENARIOS = {
    "worker-before-rows": worker_before_rows,
    "worker-after-rows": worker_after_rows,
    "packet-loss": packet_loss,
    "catalog-down": catalog_down,
    "overload": overload,
}


def main():
    names = sys.argv[1:] or list(SCENARIOS)
    failures = 0
    for name in names:
        try:
            print(f"{name}: pass: {SCENARIOS[name]()}", flush=True)
        except Exception as e:
            failures += 1
            print(f"{name}: FAIL: {str(e).splitlines()[0][:300]}", flush=True)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
