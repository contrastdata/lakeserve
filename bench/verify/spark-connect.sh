#!/usr/bin/env bash
# Starts Spark 4.1's Spark Connect server over the benchmark Iceberg catalog `bench`, as the
# reference engine for result comparison. Usage: [MEM_GB=N] spark-connect.sh [PORT]   (default 15003;
# the driver gets MEM_GB GiB, half of physical memory by default). SPARK_HOME is the Spark to run;
# CATALOG selects the catalog: glue (AWS Glue), rest (the Iceberg REST catalog at REST_URI over
# WAREHOUSE, as ci/local-catalog.sh starts one; the default when REST_URI is set), or none, for a
# Spark without Iceberg's jars. A Spark other than 4.1 keeps its process id apart, so that starting
# it leaves a running 4.1 alone. With glue, WAREHOUSE is the catalog's s3:// warehouse and
# AWS_REGION its region.
set -euo pipefail
SPARK_HOME=${SPARK_HOME:?set SPARK_HOME to a Spark installation}
CATALOG=${CATALOG:-$([ -n "${REST_URI:-}" ] && echo rest || echo glue)}
PORT=${1:-15003}
MEM_GB=${MEM_GB:-$(( $(awk '/MemTotal/{print int($2/1048576)}' /proc/meminfo) / 2 ))}
case $(basename "$SPARK_HOME") in spark-4.1.*) ;; *) export SPARK_PID_DIR=${SPARK_PID_DIR:-/tmp/spark-$(basename "$SPARK_HOME")} ;; esac
CATALOG_CONF=(
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
  --conf spark.sql.catalog.bench=org.apache.iceberg.spark.SparkCatalog
  --conf spark.sql.defaultCatalog=bench
)
case $CATALOG in
glue)
  : "${WAREHOUSE:?set WAREHOUSE to the s3:// warehouse of the Glue catalog}"
  : "${AWS_REGION:?set AWS_REGION to the region of the Glue catalog}"
  CATALOG_CONF+=(
    --conf spark.sql.catalog.bench.type=glue
    --conf spark.sql.catalog.bench.warehouse="$WAREHOUSE"
    --conf spark.sql.catalog.bench.io-impl=org.apache.iceberg.aws.s3.S3FileIO
    --conf spark.sql.catalog.bench.client.region="$AWS_REGION"
  ) ;;
rest)
  CATALOG_CONF+=(
    --conf spark.sql.catalog.bench.type=rest
    --conf spark.sql.catalog.bench.uri="${REST_URI:?REST_URI names the REST catalog}"
    --conf spark.sql.catalog.bench.warehouse="${WAREHOUSE:?WAREHOUSE names the warehouse of the catalog}"
  ) ;;
none) CATALOG_CONF=() ;;
*) echo "CATALOG is glue, rest or none, not $CATALOG" >&2; exit 2 ;;
esac
"$SPARK_HOME/sbin/stop-connect-server.sh" >/dev/null 2>&1 || true
exec "$SPARK_HOME/sbin/start-connect-server.sh" \
  --master "local[*]" \
  --driver-memory "${MEM_GB}g" \
  --conf spark.connect.grpc.binding.port="$PORT" \
  --conf spark.local.dir="${SPARK_LOCAL_DIR:-/tmp}" \
  --conf spark.sql.ansi.enabled=true \
  --conf spark.sql.session.timeZone=UTC \
  "${CATALOG_CONF[@]}" \
  --conf spark.ui.enabled=false
