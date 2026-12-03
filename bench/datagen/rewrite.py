"""Rewrites benchmark tables with Lakeserve's own Iceberg writer.

The *-all.sh scripts write each table with Spark first, into DB_spark; this writes it into DB
through a running Lakeserve, so that benchmarks read the encodings Lakeserve chooses rather than
parquet-mr's (PLAIN integers under zstd). Each table keeps its source's schema, sort order and
write.* properties. A sorted table is written in ranges of its leading sort column, one INSERT
each, so that every sort fits in memory and spill; in order, the ranges are the table's global
sort. Lakeserve then computes each table's statistics with `compute_table_stats` (distinct counts and
the frequent values that its filter estimates read), and every column's checksum is compared with
the source's.

Lakeserve must run with ci/glue-catalog.env (Glue's REST endpoint cannot keep case-sensitive
column names such as ClickBench's) or ci/local-catalog.env, with REST_URI set here too.

Usage: python rewrite.py SRC_DB DST_DB TABLE...
Environment: REST_URI (an Iceberg REST catalog) or AWS_REGION (the Glue catalog's), LAKESERVE
(sc://localhost:15002), CHUNK_ROWS (100000000).
"""

import math
import os
import sys
import time

from pyiceberg.catalog import load_catalog
from pyspark.sql import SparkSession

CHUNK_ROWS = int(os.environ.get("CHUNK_ROWS", "100000000"))


def create(catalog, source, target):
    """An empty table at TARGET with the source table's schema, sort order and write properties."""
    namespace = target.split(".")[0]
    if namespace not in [n[0] for n in catalog.list_namespaces()]:
        catalog.create_namespace(namespace)
    if catalog.table_exists(target):
        catalog.drop_table(target)
    properties = {k: v for k, v in source.properties.items() if k.startswith("write.")}
    location = f"{source.location().rsplit('/', 2)[0]}/{namespace}.db/{target.split('.')[1]}"
    catalog.create_table(target, schema=source.schema(), sort_order=source.sort_order(),
                         location=location, properties=properties)


def sort_columns(table):
    schema = table.schema()
    return [schema.find_column_name(field.source_id) for field in table.sort_order().fields]


def ranges(spark, source, column):
    """Predicates on COLUMN that split the source into ranges of about CHUNK_ROWS rows. Bounds are
    approximate percentiles of the column as a number: days for dates, seconds for timestamps."""
    rows = spark.sql(f"SELECT count(*) FROM {source}").collect()[0][0]
    parts = math.ceil(rows / CHUNK_ROWS)
    if parts <= 1:
        return [None]
    kind = spark.table(source).schema[column].dataType.typeName()
    number, value = {
        "date": (f"datediff({column}, DATE '1970-01-01')", "date_add(DATE '1970-01-01', {})"),
        "timestamp": (f"unix_seconds({column})", "timestamp_seconds({})"),
    }.get(kind, (column, "{}"))
    percentiles = ", ".join(f"percentile_approx(CAST({number} AS DOUBLE), {i / parts})" for i in range(1, parts))
    bounds = sorted({int(b) for b in spark.sql(f"SELECT {percentiles} FROM {source}").collect()[0]})
    edges = [None] + [value.format(b) for b in bounds] + [None]
    return [" AND ".join(c for c in [lo and f"{column} >= {lo}", hi and f"{column} < {hi}"] if c)
            for lo, hi in zip(edges, edges[1:])]


def write(spark, source_name, target_name, columns):
    order = f" ORDER BY {', '.join(columns)}" if columns else ""
    for where in ranges(spark, source_name, columns[0]) if columns else [None]:
        condition = f" WHERE {where}" if where else ""
        spark.sql(f"INSERT INTO {target_name} SELECT * FROM {source_name}{condition}{order}").collect()


def checksums(spark, name, columns):
    sums = ", ".join(f"sum(cast(xxhash64(`{c}`) AS decimal(38, 0)))" for c in columns)
    return tuple(spark.sql(f"SELECT count(*), {sums} FROM {name}").collect()[0])


def main():
    source_db, target_db, tables = sys.argv[1], sys.argv[2], sys.argv[3:]
    if os.environ.get("REST_URI"):
        catalog = load_catalog("bench", **{"type": "rest", "uri": os.environ["REST_URI"]})
    else:
        catalog = load_catalog("bench", **{"type": "glue", "glue.region": os.environ["AWS_REGION"]})
    spark = SparkSession.builder.remote(os.environ.get("LAKESERVE", "sc://localhost:15002")).getOrCreate()
    for table in tables:
        source_name, target_name = f"{source_db}.{table}", f"{target_db}.{table}"
        source = catalog.load_table(source_name)
        start = time.perf_counter()
        create(catalog, source, target_name)
        write(spark, source_name, target_name, sort_columns(source))
        spark.sql(f"CALL bench.system.compute_table_stats(table => 'bench.{target_name}')").collect()
        columns = spark.table(source_name).columns
        if checksums(spark, source_name, columns) != checksums(spark, target_name, columns):
            sys.exit(f"{target_name}: rows differ from {source_name}")
        print(f"{target_name}: written in {time.perf_counter() - start:.0f} s, rows identical", flush=True)


if __name__ == "__main__":
    main()
