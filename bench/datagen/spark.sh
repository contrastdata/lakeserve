#!/usr/bin/env bash
# Runs spark-sql against the benchmark Iceberg catalog `bench` with Spark 4.1 and Iceberg 1.12.
# Iceberg has no Spark 4.3 runtime yet, so tables are written with Spark 4.1. The catalog is AWS
# Glue (CATALOG=glue) or the Iceberg REST catalog at REST_URI (CATALOG=rest, as
# ci/local-catalog.sh starts one), over WAREHOUSE; rest when REST_URI is set, else glue.
# Usage: spark.sh -f FILE.sql [--hivevar name=value ...]
set -euo pipefail
SPARK_HOME=${SPARK_HOME:?set SPARK_HOME to a Spark 4.1 installation}
CATALOG=${CATALOG:-$([ -n "${REST_URI:-}" ] && echo rest || echo glue)}
CORES=${CORES:-$(nproc)}
MEM_GB=${MEM_GB:-$(( $(awk '/MemTotal/{print int($2/1048576)}' /proc/meminfo) * 3 / 4 ))}
LOCAL_DIR=${SPARK_LOCAL_DIR:-$HOME/spark-tmp}
mkdir -p "$LOCAL_DIR"
if [ "$CATALOG" = rest ]; then
  CATALOG_CONF=(
    --conf spark.sql.catalog.bench.type=rest
    --conf spark.sql.catalog.bench.uri="${REST_URI:?REST_URI names the REST catalog}"
    --conf spark.sql.catalog.bench.warehouse="${WAREHOUSE:?WAREHOUSE names the warehouse of the catalog}"
  )
else
  : "${WAREHOUSE:?set WAREHOUSE to the s3:// warehouse of the Glue catalog}"
  REGION=${AWS_REGION:?set AWS_REGION to the region of the Glue catalog}
  CATALOG_CONF=(
    --conf spark.sql.catalog.bench.type=glue
    --conf spark.sql.catalog.bench.warehouse="$WAREHOUSE"
    --conf spark.sql.catalog.bench.io-impl=org.apache.iceberg.aws.s3.S3FileIO
    --conf spark.sql.catalog.bench.client.region="$REGION"
    --conf spark.sql.catalog.bench.http-client.apache.max-connections=$(( CORES * 4 ))
  )
fi
# spark-sql keeps a Hive metastore, which Iceberg does not use: in LOCAL_DIR, not the working directory.
exec "$SPARK_HOME/bin/spark-sql" \
  --driver-java-options "-Dderby.system.home=$LOCAL_DIR" \
  --conf spark.hadoop.javax.jdo.option.ConnectionURL="jdbc:derby:;databaseName=$LOCAL_DIR/metastore_db;create=true" \
  --master "local[$CORES]" \
  --driver-memory "${MEM_GB}g" \
  --conf spark.local.dir="$LOCAL_DIR" \
  --conf spark.sql.shuffle.partitions=$(( CORES * 4 )) \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.ansi.enabled=true \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.bench=org.apache.iceberg.spark.SparkCatalog \
  "${CATALOG_CONF[@]}" \
  --conf spark.sql.defaultCatalog=bench \
  --conf spark.ui.enabled=false \
  "$@"
