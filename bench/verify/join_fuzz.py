"""Compare exact ordered TPC-DS results. Each seed/index pair reproduces one query."""
import argparse
import json
import os
import random
import time
from collections import Counter
from itertools import zip_longest

from pyspark.sql import SparkSession

from fuzz import timed_run


CHANNELS = [("store", "ss"), ("catalog", "cs"), ("web", "ws")]


def query(seed, index):
    rng = random.Random(f"{seed}:{index}")
    channel, p = rng.choice(CHANNELS)
    other, q = rng.choice([pair for pair in CHANNELS if pair[0] != channel])
    buckets = rng.choice([7, 13, 31, 67])
    start = rng.randint(1180, 1215)
    end = start + rng.randint(3, 14)
    join = rng.choice(["LEFT", "INNER"])

    if index % 6 == 5:
        r = {"ss": "sr", "ws": "wr", "cs": "cr"}[p]
        ticket = "ticket_number" if p == "ss" else "order_number"
        flavor = rng.choice(["INNER", "LEFT", "LEFT SEMI", "LEFT ANTI"])
        rollup = (index // 6) % 2 == 0
        group = "ROLLUP (m, category)" if rollup else "m, category"
        return f"""WITH x AS (
            SELECT d.d_month_seq m, i.i_category category, s.{p}_ext_sales_price amount
            FROM {channel}_sales s JOIN date_dim d ON s.{p}_sold_date_sk=d.d_date_sk
            {join} JOIN item i ON i.i_item_sk=s.{p}_item_sk
            {flavor} JOIN {channel}_returns r ON s.{p}_{ticket}=r.{r}_{ticket}
                AND s.{p}_item_sk=r.{r}_item_sk AND r.{r}_return_quantity>{rng.randint(1,18)}
            WHERE d.d_month_seq BETWEEN {start} AND {end}),
            totals AS (SELECT m, category, count(*) n, sum(amount) revenue,
                {"grouping_id(m,category)" if rollup else "0"} gid
                FROM x GROUP BY {group}),
            ranked AS (SELECT *,dense_rank() OVER (PARTITION BY gid,m ORDER BY revenue DESC) rk
                FROM totals)
            SELECT * FROM ranked WHERE rk <= {rng.randint(2,8)} ORDER BY gid,m,category"""

    def sales(name, prefix):
        cust = "customer" if name == "store" else "bill_customer"
        return f"""
          SELECT i.i_category category, d.d_month_seq m,
                 s.{prefix}_{cust}_sk % {buckets} k,
                 count(*) n, sum(s.{prefix}_ext_sales_price) amount
          FROM {name}_sales s
          JOIN date_dim d ON s.{prefix}_sold_date_sk = d.d_date_sk
          {join} JOIN item i ON s.{prefix}_item_sk = i.i_item_sk
          WHERE d.d_month_seq BETWEEN {start} AND {end}
          GROUP BY i.i_category, d.d_month_seq, s.{prefix}_{cust}_sk % {buckets}"""

    cond = "a.m=b.m AND a.k <=> b.k AND a.category <=> b.category"
    shape = index % 5
    if shape == 0:
        base = f"""SELECT coalesce(a.m,b.m) m, coalesce(a.category,b.category) category,
            count(*) n, sum(a.n) na, sum(b.n) nb, sum(a.amount) amount
            FROM a FULL OUTER JOIN b ON {cond} GROUP BY 1,2"""
    elif shape == 1:
        how = rng.choice(["SEMI", "ANTI"])
        base = f"""SELECT a.m,a.category,count(*) n,sum(a.amount) amount
            FROM a LEFT {how} JOIN b ON {cond} AND a.n >= b.n GROUP BY 1,2"""
    elif shape == 2:
        base = """SELECT m,category,k,n,sum(n) OVER (PARTITION BY category,k ORDER BY m
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) rolling FROM
            (SELECT m,category,k,sum(n) n FROM (SELECT * FROM a UNION ALL SELECT * FROM b)
             GROUP BY m,category,k)"""
    elif shape == 3:
        base = f"""SELECT a.m,a.category,count(*) n,count(DISTINCT a.k) keys,sum(b.n) nb
            FROM a LEFT JOIN b ON a.category=b.category AND a.k=b.k
            AND b.m BETWEEN a.m-2 AND a.m GROUP BY 1,2"""
    else:
        base = f"""SELECT a.m,a.category,count(*) n,sum(a.n) na FROM a WHERE EXISTS
            (SELECT 1 FROM b WHERE {cond}) GROUP BY 1,2"""
    return f"""WITH a AS ({sales(channel,p)}), b AS ({sales(other,q)})
        SELECT * FROM ({base}) results ORDER BY m,category{',k' if shape == 2 else ''}"""


def check(sessions, sql, timeout):
    results = []
    for engine, session in sessions:
        try:
            rows, _ = timed_run(session, sql, timeout)
            types = session.sql(sql).dtypes
        except Exception as exc:
            return {"status": f"{engine}-error", "error": f"{type(exc).__name__}: {exc}"[:1500]}
        results.append((rows, types))
    (expected, spark_types), (actual, lakeserve_types) = results
    if spark_types != lakeserve_types:
        return {"status": "schema", "expected": spark_types, "actual": lakeserve_types}
    if expected == actual:
        return {"status": "pass", "rows": len(actual)}
    order_only = Counter(expected) == Counter(actual)
    index, pair = next((i, pair) for i, pair in enumerate(zip_longest(expected, actual))
                       if pair[0] != pair[1])
    return {"status": "order" if order_only else "values", "expected_rows": len(expected),
            "actual_rows": len(actual), "first_difference": index, "expected": pair[0],
            "actual": pair[1]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("count", type=int, nargs="?", default=30)
    parser.add_argument("seed", type=int, nargs="?", default=int(time.time()))
    parser.add_argument("--start", type=int, default=0)
    args = parser.parse_args()
    if args.count <= 0 or args.start < 0:
        parser.error("count must be positive and start must be non-negative")
    sessions = []
    for name, port in [("spark", 15003), ("lakeserve", 15002)]:
        url = os.environ.get(name.upper(), f"sc://localhost:{port}")
        session = SparkSession.builder.remote(url).create()
        session.catalog.setCurrentDatabase(os.environ.get("DATABASE", "lakeserve_tpcds_sf1"))
        sessions.append((name, session))
    timeout = float(os.environ.get("TIMEOUT", "60"))
    failures = 0
    with open(os.environ.get("OUT", "join-fuzz.jsonl"), "w") as out:
        for index in range(args.start, args.start + args.count):
            sql = query(args.seed, index)
            result = check(sessions, sql, timeout)
            record = dict(seed=args.seed, index=index, sql=sql, **result)
            print(json.dumps(record, default=str), file=out, flush=True)
            if result["status"] != "pass":
                failures += 1
                print(f"[{args.seed}:{index}] {result}\n{sql}", flush=True)
    print(f"{args.count} ordered TPC-DS queries, seed {args.seed}, {failures} failures")
    return int(failures > 0)


if __name__ == "__main__":
    raise SystemExit(main())
