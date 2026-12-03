"""The least a statistics filter can keep of a probe table: for each build key set, the row groups
of the probe's current Parquet files whose bounds of the key column hold at least one key. Read
with DuckDB from the files' footers, independently of Lakeserve.

Usage: python optimal.py WAREHOUSE DB PROBE_TABLE PROBE_COLUMN BUILD_SQL...
  BUILD_SQL is DuckDB SQL over `read_parquet('{DB}/TABLE/data/*.parquet')` placeholders
  {TABLE}, giving one column of keys. Only files of the table's current snapshot count; files
  of earlier snapshots that a later one removed must not be in data/ (this holds for the
  append-only layouts).
"""

import json
import sys

import duckdb


def main():
    warehouse, db, table, column, *builds = sys.argv[1:]
    con = duckdb.connect()
    files = f"{warehouse}/{db}/{table}/data/*.parquet"
    groups = con.execute(
        f"SELECT file_name, row_group_id, stats_min_value, stats_max_value "
        f"FROM parquet_metadata('{files}') WHERE path_in_schema = ?", [column]).fetchall()
    bounds = [(f, g, int(lo), int(hi)) for f, g, lo, hi in groups if lo is not None]
    for build in builds:
        sql = build.replace("{", f"read_parquet('{warehouse}/{db}/").replace("}", "/data/*.parquet')")
        keys = sorted({k for (k,) in con.execute(sql).fetchall() if k is not None})
        import bisect
        kept = 0
        for _, _, lo, hi in bounds:
            i = bisect.bisect_left(keys, lo)
            kept += i < len(keys) and keys[i] <= hi
        print(json.dumps({"build": build, "keys": len(keys), "row_groups": len(bounds),
                          "optimal_row_groups": kept}), flush=True)


if __name__ == "__main__":
    main()
