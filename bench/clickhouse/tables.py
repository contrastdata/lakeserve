"""Prints the DDL for the ClickHouse baseline: one database per Iceberg namespace with an
IcebergS3 table over each table's location, as its current metadata in Glue records it, plus the
Glue catalog as `glue` for comparison.

The IcebergS3 tables read each table's latest metadata from S3 and, with
`iceberg_metadata_staleness_ms` (users.xml), reuse it for up to 60 s, the bound Lakeserve uses.

Usage: WAREHOUSE=s3://BUCKET/PREFIX AWS_REGION=REGION python tables.py | clickhouse-client --multiquery
"""

import os
import urllib.parse

import boto3

REGION = os.environ["AWS_REGION"]
BUCKET = urllib.parse.urlsplit(os.environ["WAREHOUSE"]).netloc
HTTPS = f"https://{BUCKET}.s3.{REGION}.amazonaws.com/"
TPCH = ["customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier"]
TABLES = {
    "lakeserve_clickbench": ["hits"],
    "lakeserve_tpch_sf1": TPCH,
    "lakeserve_tpch_sf100": TPCH,
    "lakeserve_tpch_sf1_snappy": ["lineitem"],
    "lakeserve_tpch_sf1_uncompressed": ["lineitem"],
}



def location(glue, database, table):
    """The table's root, from the metadata file Glue points at: a table rewritten under its name
    keeps the files of the namespace it was written in."""
    found = glue.get_table(DatabaseName=database, Name=table)["Table"]["Parameters"]["metadata_location"]
    return found.rsplit("/metadata/", 1)[0].replace(f"s3://{BUCKET}/", HTTPS)


glue = boto3.client("glue", region_name=REGION)
print("CREATE DATABASE IF NOT EXISTS glue ENGINE = DataLakeCatalog "
      f"SETTINGS catalog_type = 'glue', region = '{REGION}';")
for database, tables in TABLES.items():
    print(f"CREATE DATABASE IF NOT EXISTS {database};")
    for table in tables:
        print(f"CREATE TABLE IF NOT EXISTS {database}.{table} "
              f"ENGINE = IcebergS3('{location(glue, database, table)}/');")
