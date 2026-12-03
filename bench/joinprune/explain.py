"""Writes the EXPLAIN of every query on a server this script starts, one file per query, so
that the plans of two binaries or configurations can be compared with diff.

Usage: python explain.py --suite tpch|tpcds --db DATABASE --binary BIN --data-dir DIR --out DIR
         [--config NAME:K=V,...] [--env K=V]...
"""

import argparse
import pathlib

from common import Server, apply_settings, error_text, prepare, queries, session
from run import parse_config


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--suite", required=True, choices=["tpch", "tpcds"])
    p.add_argument("--db", required=True)
    p.add_argument("--binary", required=True)
    p.add_argument("--data-dir", required=True)
    p.add_argument("--out", required=True)
    p.add_argument("--config", default="default")
    p.add_argument("--env", action="append", default=[])
    p.add_argument("--port", type=int, default=15002)
    p.add_argument("--http-port", type=int, default=15080)
    args = p.parse_args()
    out = pathlib.Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    server = Server(args.binary, args.data_dir, dict(e.split("=", 1) for e in args.env),
                    port=args.port, http_port=args.http_port).start()
    spark = session(args.port)
    prepare(spark, args.suite, args.db)
    apply_settings(spark, parse_config(args.config)[1])
    for name, sql in queries(args.suite, args.db):
        try:
            text = "\n".join(r[0] for r in spark.sql(f"EXPLAIN {sql}").collect())
        except Exception as e:  # noqa: BLE001
            text = f"error: {error_text(e)}"
        (out / f"{name}.txt").write_text(text + "\n")
    try:
        spark.stop()
    except Exception:  # noqa: BLE001
        pass
    server.stop()


if __name__ == "__main__":
    main()
