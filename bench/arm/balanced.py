"""Rewrites hits files with regions of equal size: balanced.py COLUMN FROM_DIR TO_DIR."""
import pathlib
import sys

import duckdb

column, source, target = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
target.mkdir()
for file in sorted(source.glob("*.parquet")):
    duckdb.sql(f"""COPY (SELECT WatchID, EventTime, EventDate, UserID, AdvEngineID, ResolutionWidth,
        CAST(abs(CAST({column} AS HUGEINT)) % 1000 AS INTEGER) AS RegionID FROM '{file}')
        TO '{target / file.name}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)""")
