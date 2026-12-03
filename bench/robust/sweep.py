"""The join-order sweep: each multi-join query under K permutations of its FROM lists, on a server
started with cost-based join reordering and join swapping off, so that the order written is the
order run. The robustness factor of a query is its slowest permutation's time over its fastest
(Zhao et al., SIGMOD 2025); a timed-out permutation counts as the timeout, a lower bound.

A FROM list is permuted where a SELECT joins three or more relations by commas only; explicit
JOINs keep their order. Permutation 0 is the query as sqlglot writes it back unpermuted, and every
permutation must return the answer of the original text, which is checked: the sweep doubles as a
test that the plans of every order agree.

Usage: python sweep.py --suite tpch|tpcds --db DATABASE --binary BIN --data-dir DIR --out OUT.csv
         [--k 10] [--seed 7] [--runs 1] [--timeout 120] [--queries "q5 q9"]
         [--config NAME[:K=V,...]]... [--env K=V]... [--server-defaults]
  --config as in run.py: every permutation runs under each configuration, interleaved.
  --server-defaults keeps reordering and swapping on (to sweep the default optimizer).
"""

import argparse
import csv
import itertools
import os
import pathlib
import random

import sqlglot
from sqlglot import exp

from common import (Server, Timeout, apply_settings, error_text, prepare, queries, run_query,
                    session)
from run import parse_config
from workloads import qualify


def comma_selects(tree):
    """The SELECTs of `tree` that join three or more relations with commas only."""
    found = []
    for select in tree.find_all(exp.Select):
        source = select.args.get("from") or select.args.get("from_")
        joins = select.args.get("joins") or []
        if source is None or len(joins) < 2:
            continue
        if all(not j.args.get("on") and not j.args.get("using") and j.args.get("kind") in (None, "CROSS")
               and not j.args.get("side") and not j.args.get("method") for j in joins):
            found.append(select)
    return found


def permute(sql, k, seed):
    """Up to `k` distinct (index, sql) permutations of `sql`'s comma FROM lists, the first the
    identity; [] if it has none."""
    tree = sqlglot.parse_one(sql, read="spark")
    selects = comma_selects(tree)
    if not selects:
        return []
    sizes = [1 + len(s.args["joins"]) for s in selects]
    rng = random.Random(seed)
    total = 1
    for n in sizes:
        total *= min(720, len(list(itertools.permutations(range(n)))) if n <= 6 else 10**9)
    orders, seen = [], set()
    identity = tuple(tuple(range(n)) for n in sizes)
    orders.append(identity)
    seen.add(identity)
    attempts = 0
    while len(orders) < min(k, total) and attempts < 10000:
        attempts += 1
        order = tuple(tuple(rng.sample(range(n), n)) for n in sizes)
        if order not in seen:
            seen.add(order)
            orders.append(order)
    out = []
    for index, order in enumerate(orders):
        copy = tree.copy()
        for select, perm in zip(comma_selects(copy), order):
            source = select.args.get("from") or select.args.get("from_")
            relations = [source.this] + [j.this for j in select.args["joins"]]
            relations = [relations[i].copy() for i in perm]
            key = "from" if "from" in select.args and select.args.get("from") is not None else "from_"
            select.set(key, exp.From(this=relations[0]))
            select.set("joins", [exp.Join(this=r) for r in relations[1:]])
        out.append((index, "/".join(",".join(map(str, p)) for p in order),
                    copy.sql(dialect="spark")))
    return out


def has_cross_join(spark, sql):
    """Whether the physical plan of `sql` joins two inputs without a join condition: a
    permutation whose prefix is not connected, which DataFusion leaves a cross product."""
    try:
        plan = "\n".join(r[0] for r in spark.sql(f"EXPLAIN {sql}").collect())
    except Exception:  # noqa: BLE001
        return ""
    return int("CrossJoinExec" in plan or
               any("NestedLoopJoinExec" in line and "filter=" not in line
                   for line in plan.splitlines()))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", required=True, choices=["tpch", "tpcds"])
    p.add_argument("--db", required=True)
    p.add_argument("--binary", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--k", type=int, default=10)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--runs", type=int, default=1)
    p.add_argument("--timeout", type=float, default=120)
    p.add_argument("--queries", default="")
    p.add_argument("--config", action="append", default=[])
    p.add_argument("--env", action="append", default=[])
    p.add_argument("--server-defaults", action="store_true")
    p.add_argument("--port", type=int, default=15002)
    p.add_argument("--variant", action="append", default=[],
                   help="NAME:DIR: DIR/QUERY.sql, permuted alike, runs as configuration NAME")
    p.add_argument("--views", default=None,
                   help="a directory of Parquet tables to query as temporary views (--db views:SF)")
    args = p.parse_args()

    env = {} if args.server_defaults else {
        "LAKESERVE_OPTIMIZER__ENABLE_JOIN_REORDER": "false",
        "LAKESERVE_OPTIMIZER__ENABLE_JOIN_SWAP": "false",
    }
    env.update(dict(e.split("=", 1) for e in args.env))
    configs = [parse_config(c) for c in (args.config or ["default"])]
    keys = sorted({k for _, s in configs for k in s})
    server = Server(args.binary, args.data_dir, env, port=args.port).start()
    spark = session(args.port)

    def reconnect():
        nonlocal spark
        if not server.alive():
            server.start()
        spark = session(args.port, spark)
        prepare(spark, args.suite, args.db, args.views)

    prepare(spark, args.suite, args.db, args.views)
    wanted = set(args.queries.split())
    new_file = not os.path.exists(args.out)
    with open(args.out, "a", newline="") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["suite", "db", "query", "config", "perm", "order", "run", "seconds",
                             "rows", "digest", "reference", "peak_bytes", "error", "cross_join"])
        for query, sql in queries(args.suite, args.db):
            if wanted and query not in wanted:
                continue
            try:
                perms = permute(sql, args.k, args.seed)
            except Exception as e:  # noqa: BLE001
                print(f"{query}: cannot permute: {error_text(e)}", flush=True)
                continue
            if not perms:
                continue
            # The reference answer: the original text, under the first configuration.
            apply_settings(spark, configs[0][1])
            try:
                _, _, reference, _ = run_query(spark, sql, args.timeout * 2, server)
            except Exception as e:  # noqa: BLE001
                reference = ""
                print(f"{query}: reference failed: {error_text(e)}", flush=True)
                if not server.alive():
                    reconnect()
            cross = {}
            for index, _, text in perms:
                cross[index] = has_cross_join(spark, text)
            # Each configuration with the permuted texts it runs.
            runs = [(name, settings, {i: t for i, _, t in perms}) for name, settings in configs]
            for variant in args.variant:
                name, _, directory = variant.partition(":")
                path = pathlib.Path(directory) / f"{query}.sql"
                if path.exists():
                    text = path.read_text().strip().rstrip(";")
                    if args.suite == "tpch" and not args.db.startswith("views:"):
                        text = qualify(text, args.db + ".{}")
                    variant_perms = permute(text, args.k, args.seed)
                    if [o for _, o, _ in variant_perms] != [o for _, o, _ in perms]:
                        print(f"{query}: {name} does not permute alike; skipped", flush=True)
                        continue
                    runs.append((name, {}, {i: t for i, _, t in variant_perms}))
            timed_out = set()
            for run in range(1, args.runs + 1):
                for index, order, _ in perms:
                    for name, settings, texts in runs:
                        text = texts[index]
                        if (name, index) in timed_out:
                            continue
                        apply_settings(spark, {k: settings[k] for k in keys if k in settings})
                        try:
                            seconds, rows, dig, peak = run_query(spark, text, args.timeout, server)
                            error = "" if not reference or dig == reference else "WRONG ANSWER"
                        except Timeout as e:
                            seconds, rows, dig, peak, error = args.timeout, 0, "", None, str(e)
                            timed_out.add((name, index))
                        except Exception as e:  # noqa: BLE001
                            seconds, rows, dig, peak, error = getattr(e, "seconds", 0), 0, "", None, error_text(e)
                        if not server.alive() or "did not stop" in error:
                            server.stop()
                            error = ("server died: " + error) if "did not stop" not in error else error
                            reconnect()
                        writer.writerow([args.suite, args.db, query, name, index, order, run,
                                         f"{seconds:.4f}", rows, dig, reference, peak or "", error,
                                         cross[index]])
                        f.flush()
                        print(f"{query} perm {index} [{order}] {name} run {run}: {seconds:.3f} s "
                              f"rows={rows} {error}", flush=True)
    try:
        spark.stop()
    except Exception:  # noqa: BLE001
        pass
    server.stop()


if __name__ == "__main__":
    main()
