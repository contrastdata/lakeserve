"""Readers of a table that share no code with Lakeserve: pyiceberg and DuckDB's iceberg extension,
each given the table's current metadata file in the warehouse directory, and Lakeserve itself
through an export to Parquet. Each yields the record batches of one snapshot.
"""

import glob
import os
import shutil
import threading

import pyarrow.parquet as pq

_duckdb = threading.local()


def pyiceberg_batches(metadata_path, snapshot_id=None):
    """The rows of a snapshot in its schema, or of the current one in the table's schema."""
    from pyiceberg.table import StaticTable

    table = StaticTable.from_metadata(metadata_path)
    scan = table.scan() if snapshot_id is None else table.scan(snapshot_id=snapshot_id)
    yield from scan.to_arrow_batch_reader()


def pyiceberg_refs(metadata_path):
    """The table's branches and tags as pyiceberg reads them: name to snapshot id."""
    from pyiceberg.table import StaticTable

    return {name: ref.snapshot_id for name, ref in StaticTable.from_metadata(metadata_path).refs().items()}


def duckdb_connection():
    if not hasattr(_duckdb, "connection"):
        import duckdb

        connection = duckdb.connect()
        connection.execute("INSTALL iceberg")
        connection.execute("LOAD iceberg")
        connection.execute("SET threads = 4")
        connection.execute("SET memory_limit = '4GB'")
        _duckdb.connection = connection
    return _duckdb.connection


def duckdb_batches(metadata_path, snapshot_id=None):
    """The rows of a snapshot in its schema, or of the current one in the table's schema."""
    version = "" if snapshot_id is None else f", snapshot_from_id = {snapshot_id}"
    relation = duckdb_connection().sql(f"SELECT * FROM iceberg_scan('{metadata_path}'{version})")
    yield from relation.to_arrow_reader(65536)


def duckdb_snapshots(metadata_path):
    """The table's snapshot ids as DuckDB lists them."""
    rows = duckdb_connection().execute(f"SELECT snapshot_id FROM iceberg_snapshots('{metadata_path}')").fetchall()
    return {row[0] for row in rows}


def exported_batches(directory):
    """The batches of the Parquet files that INSERT OVERWRITE DIRECTORY wrote, deleting them as read."""
    try:
        for path in sorted(glob.glob(os.path.join(directory, "*.parquet"))):
            with pq.ParquetFile(path) as file:
                yield from file.iter_batches(batch_size=262144)
    finally:
        shutil.rmtree(directory, ignore_errors=True)
