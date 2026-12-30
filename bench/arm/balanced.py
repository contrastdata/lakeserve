"""Rewrites hits files with regions of equal size: balanced.py COLUMN FROM_DIR TO_DIR."""
import pathlib
import sys

import duckdb

column, source, target = sys.argv[1], pathlib.Path(sys.argv[2]), pathlib.Path(sys.argv[3])
target.mkdir()
for number, file in enumerate(sorted(source.glob("*.parquet"))):
    # "Ids": about four rows for each of many random ids, each id of one of 1000 regions.
    user = f"CAST(hash(abs(CAST(WatchID AS HUGEINT)) % 250000 + {number} * 250000) >> 1 AS BIGINT)" if column == "Ids" else "UserID"
    region = user if column == "Ids" else column
    duckdb.sql(f"""COPY (SELECT WatchID, EventTime, EventDate, {user} AS UserID, AdvEngineID, ResolutionWidth,
        CAST(abs(CAST({region} AS HUGEINT)) % 1000 AS INTEGER) AS RegionID FROM '{file}')
        TO '{target / file.name}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 500000)""")
    print(duckdb.sql(f"""SELECT path_in_schema, sum(total_compressed_size) / sum(num_values) AS bytes_a_row, any_value(stats_null_count)
        FROM parquet_metadata('{target / file.name}') WHERE path_in_schema IN ('UserID', 'RegionID') GROUP BY 1""") if number == 0 else "")
