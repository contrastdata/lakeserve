"""Writes TPC-H or TPC-DS tables as Parquet with DuckDB. Usage: generate.py h|ds SCALE OUT_DIR"""
import os
import sys

import duckdb

kind, scale, out = sys.argv[1], sys.argv[2], sys.argv[3]
name = {"h": "tpch", "ds": "tpcds"}[kind]
con = duckdb.connect("scratch.db", config={"memory_limit": "9GB"})
con.execute(f"INSTALL {name}; LOAD {name}; CALL {'dbgen' if kind == 'h' else 'dsdgen'}(sf={scale})")
for (table,) in con.execute("SELECT table_name FROM information_schema.tables").fetchall():
    os.makedirs(f"{out}/{table}")
    con.execute(f"COPY {table} TO '{out}/{table}/{table}.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)")
con.close()
os.remove("scratch.db")
