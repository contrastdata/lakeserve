"""Point lookups on two copies of TPC-H tables: one written with Lakeserve's default Parquet Bloom
filters, one without.

The script copies `lineitem`, `orders`, `customer`, `partsupp` and `part` from SOURCE twice, picks
values the tables hold and values inside their columns' bounds that they do not hold, and looks
each up in each copy, the copies in turn:

1. `first`: the first value of each kind, on whatever the server holds (a server with empty
   caches with --restart).
2. Every looked-up column read once, so that both copies find their data cached.
3. `warm`: the other values, none looked up before. Repeating a value would measure the
   condition cache, which remembers the row groups in which a predicate matched no row.

It prints each kind's median latency and object store reads per copy, and the lookups whose
answers differ between the copies (there should be none).

Usage: lookups.py --remote sc://HOST:PORT --source lakeserve_tpch_sf100
       [--metrics http://HOST:PORT,...] [--restart CMD] [--rounds N] [--out lookups.csv] [--keep]
"""

import argparse
import csv
import statistics
import subprocess
import time
import urllib.request

from pyspark.sql import SparkSession

COPIES = {
    "on": "lakeserve_lookups_on",
    "off": "lakeserve_lookups_off",
}
WITHOUT_FILTERS = "'write.parquet.bloom-filter-enabled.default' = 'false'"
TABLES = ["lineitem", "orders", "customer", "partsupp", "part"]
READS = ["lakeserve_object_store_get_requests_total", "lakeserve_object_store_get_bytes_total"]
# TPC-H order keys are sparse: of every 32, the first 8 are used (key % 32 < 8). These are held, and
# pick the lineitem and orders rows whose values the other lookups use.
ORDER_KEYS = [1_234_567, 33_333_315, 98_765_412, 166_666_658, 233_445_667, 310_000_002,
              401_202_403, 512_345_666, 587_654_017]
CUSTOMER_KEYS = [1_000_001, 2_222_221, 3_333_331, 4_567_892, 5_555_554, 7_777_778, 8_888_887,
                 11_111_110, 14_000_002]
PART_KEYS = [123_457, 1_111_112, 2_345_678, 4_444_444, 6_543_211, 9_999_998, 11_223_344,
             15_151_515, 19_000_001]


def literal(value):
    return "'" + value.replace("'", "''") + "'" if isinstance(value, str) else str(value)


def object_store_reads(endpoints):
    """GET requests and bytes the nodes sent to the object store so far."""
    totals = [0, 0]
    for endpoint in endpoints:
        with urllib.request.urlopen(f"{endpoint.rstrip('/')}/metrics", timeout=10) as response:
            for line in response.read().decode().splitlines():
                name, _, value = line.partition(" ")
                if name in READS:
                    totals[READS.index(name)] += int(float(value))
    return totals


def connect(remote):
    session = SparkSession.builder.remote(remote).create()
    session.conf.set("lakeserve.reuse.enabled", "false")
    session.sql("SELECT 1").collect()
    return session


def copy(session, source, keep):
    for name, database in COPIES.items():
        session.sql(f"CREATE DATABASE IF NOT EXISTS {database}").collect()
        properties = f"TBLPROPERTIES ({WITHOUT_FILTERS})" if name == "off" else ""
        existing = {row[1] for row in session.sql(f"SHOW TABLES IN {database}").collect()}
        for table in TABLES:
            target = f"{database}.{table}"
            if keep and table in existing:
                continue
            session.sql(f"DROP TABLE IF EXISTS {target} PURGE").collect()
            start = time.perf_counter()
            session.sql(f"CREATE TABLE {target} USING iceberg {properties} "
                        f"AS SELECT * FROM {source}.{table}").collect()
            size = session.sql(f"SELECT SUM(file_size_in_bytes) FROM {target}.files").collect()[0][0]
            print(f"{target}: {time.perf_counter() - start:.1f} s, {size / 1e9:.2f} GB", flush=True)


def values(session):
    """Per kind, the values to look up: the first for the first touch, the rest warm."""
    database = COPIES["on"]
    first = lambda sql: session.sql(sql).collect()[0]
    lines = [first(f"SELECT l_partkey, l_suppkey, l_comment FROM {database}.lineitem "
                   f"WHERE l_orderkey = {key} LIMIT 1") for key in ORDER_KEYS]
    orders = [first(f"SELECT o_custkey, o_clerk, o_comment FROM {database}.orders "
                    f"WHERE o_orderkey = {key}") for key in ORDER_KEYS]
    phones = [first(f"SELECT c_phone FROM {database}.customer WHERE c_custkey = {key}")[0]
              for key in CUSTOMER_KEYS]
    names = [first(f"SELECT p_name FROM {database}.part WHERE p_partkey = {key}")[0]
             for key in PART_KEYS]
    return {
        "l_orderkey": ORDER_KEYS,
        # The ninth of every 32 keys is held by no order.
        "l_orderkey_absent": [key - key % 32 + 9 for key in ORDER_KEYS],
        "l_partkey": [row[0] for row in lines],
        "l_suppkey": [row[1] for row in lines],
        "l_comment": [row[2] for row in lines],
        "l_comment_absent": [row[2] + " zq" for row in lines],
        "o_orderkey": ORDER_KEYS,
        "o_custkey": [row[0] for row in orders],
        # Customers whose key is a multiple of 3 placed no order.
        "o_custkey_absent": [row[0] - row[0] % 3 for row in orders],
        "o_clerk": [row[1] for row in orders],
        "o_comment": [row[2] for row in orders],
        "o_comment_absent": [row[2] + " zq" for row in orders],
        "ps_suppkey": [row[1] for row in lines],
        "c_phone": phones,
        "p_name": names,
        "p_name_absent": [name + " zq" for name in names],
    }


def lookups(database, values):
    """(kind, index, SQL) of every lookup, in the order they run."""
    columns = {
        "l_orderkey": ("lineitem", "l_orderkey"), "l_orderkey_absent": ("lineitem", "l_orderkey"),
        "l_partkey": ("lineitem", "l_partkey"), "l_suppkey": ("lineitem", "l_suppkey"),
        "l_comment": ("lineitem", "l_comment"), "l_comment_absent": ("lineitem", "l_comment"),
        "o_orderkey": ("orders", "o_orderkey"), "o_custkey": ("orders", "o_custkey"),
        "o_custkey_absent": ("orders", "o_custkey"), "o_clerk": ("orders", "o_clerk"),
        "o_comment": ("orders", "o_comment"), "o_comment_absent": ("orders", "o_comment"),
        "ps_suppkey": ("partsupp", "ps_suppkey"), "c_phone": ("customer", "c_phone"),
        "p_name": ("part", "p_name"), "p_name_absent": ("part", "p_name"),
    }
    found = []
    for kind, (table, column) in columns.items():
        for index, value in enumerate(values[kind]):
            found.append((kind, index, f"SELECT COUNT(*) FROM {database}.{table} "
                                       f"WHERE {column} = {literal(value)}"))
    keys = values["l_suppkey"]
    for index in range(len(keys) // 3):
        listed = ", ".join(map(str, keys[3 * index:3 * index + 3]))
        found.append(("l_suppkey_in", index, f"SELECT COUNT(*) FROM {database}.lineitem "
                                             f"WHERE l_suppkey IN ({listed})"))
    for index, name in enumerate(values["p_name"]):
        found.append(("join_p_name", index, f"SELECT SUM(l_quantity), COUNT(*) FROM "
                                            f"{database}.lineitem JOIN {database}.part "
                                            f"ON l_partkey = p_partkey WHERE p_name = {literal(name)}"))
    return found


def warm_up(session, database):
    """Reads every looked-up column once: aggregates that statistics cannot answer."""
    for sql in [
        "SELECT SUM(l_orderkey), SUM(l_partkey), SUM(l_suppkey), MAX(LENGTH(l_comment)), "
        "SUM(l_quantity) FROM {d}.lineitem",
        "SELECT SUM(o_orderkey), SUM(o_custkey), MAX(LENGTH(o_clerk)), MAX(LENGTH(o_comment)) "
        "FROM {d}.orders",
        "SELECT SUM(ps_suppkey) FROM {d}.partsupp",
        "SELECT MAX(LENGTH(c_phone)) FROM {d}.customer",
        "SELECT SUM(p_partkey), MAX(LENGTH(p_name)) FROM {d}.part",
    ]:
        session.sql(sql.format(d=database)).collect()


def measure(session, endpoints, copy_name, round_index, phase, lookup, writer, answers):
    kind, index, sql = lookup
    before = object_store_reads(endpoints) if endpoints else [0, 0]
    start = time.perf_counter()
    rows = session.sql(sql).collect()
    seconds = time.perf_counter() - start
    after = object_store_reads(endpoints) if endpoints else [0, 0]
    answer = repr([tuple(row) for row in rows])
    answers.setdefault((kind, index), set()).add(answer)
    writer.writerow({"copy": copy_name, "round": round_index, "phase": phase, "kind": kind,
                     "index": index, "seconds": f"{seconds:.4f}", "answer": answer,
                     "gets": after[0] - before[0], "get_bytes": after[1] - before[1]})
    return kind, phase, seconds, after[0] - before[0], after[1] - before[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--remote", required=True)
    parser.add_argument("--source", required=True, help="TPC-H namespace to copy from")
    parser.add_argument("--metrics", default="", help="metrics endpoints, comma-separated")
    parser.add_argument("--restart", default="", help="shell command run before each copy's turn")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--out", default="lookups.csv")
    parser.add_argument("--keep", action="store_true", help="reuse copies a previous run kept")
    args = parser.parse_args()
    endpoints = [e for e in args.metrics.split(",") if e]
    session = connect(args.remote)
    copy(session, args.source, args.keep)
    picked = values(session)
    results, answers = [], {}
    with open(args.out, "w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=["copy", "round", "phase", "kind", "index",
                                                 "seconds", "answer", "gets", "get_bytes"])
        writer.writeheader()
        for round_index in range(args.rounds):
            names = list(COPIES) if round_index % 2 == 0 else list(COPIES)[::-1]
            for name in names:
                if args.restart:
                    subprocess.run(args.restart, shell=True, check=True, capture_output=True)
                    session = connect(args.remote)
                planned = lookups(COPIES[name], picked)
                for lookup in [lookup for lookup in planned if lookup[1] == 0]:
                    results.append((name,) + measure(session, endpoints, name, round_index,
                                                     "first", lookup, writer, answers))
                warm_up(session, COPIES[name])
                for lookup in [lookup for lookup in planned if lookup[1] > 0]:
                    results.append((name,) + measure(session, endpoints, name, round_index,
                                                     "warm", lookup, writer, answers))
    kinds = list(dict.fromkeys(kind for _, kind, *_ in results))
    print(f"{'lookup':18} {'first ms on/off':>17} {'warm ms on/off':>16} {'warm MB read on/off':>21}")
    for kind in kinds:
        def median(copy_name, phase, field):
            found = [r[field] for r in results if r[0] == copy_name and r[1] == kind and r[2] == phase]
            return statistics.median(found) if found else float("nan")
        print(f"{kind:18} {median('on', 'first', 3) * 1e3:8.0f} {median('off', 'first', 3) * 1e3:8.0f} "
              f"{median('on', 'warm', 3) * 1e3:7.0f} {median('off', 'warm', 3) * 1e3:8.0f} "
              f"{median('on', 'warm', 5) / 1e6:10.1f} {median('off', 'warm', 5) / 1e6:10.1f}")
    for name in COPIES:
        warm = [r for r in results if r[0] == name and r[2] == "warm"]
        print(f"{name}: warm lookups {sum(r[3] for r in warm):.1f} s, "
              f"{sum(r[5] for r in warm) / 1e9:.2f} GB read")
    differing = sorted(key for key, found in answers.items() if len(found) > 1)
    print("lookups whose answers differ between the copies:", differing or "none")
    if not args.keep:
        for database in COPIES.values():
            for table in TABLES:
                session.sql(f"DROP TABLE IF EXISTS {database}.{table} PURGE").collect()
            session.sql(f"DROP DATABASE IF EXISTS {database}").collect()


if __name__ == "__main__":
    main()
