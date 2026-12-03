#!/usr/bin/env bash
# (Re)starts the Spark Connect server that run.py writes through, on port 15003, with the Iceberg
# runtime and AWS bundle jars in $SPARK_HOME/jars and the Glue Iceberg catalog as the default.
# Usage: spark-connect.sh [WAREHOUSE]   (default $WAREHOUSE, the Glue catalog's s3:// warehouse,
# in AWS_REGION)
#
# SPARK_HOME is a Spark 4.1 installation; SCRATCH, a directory on a local disk, holds its local
# directory.
#
# local[*,4] lets a task fail four times before its job fails: with the instance profile, tasks
# that open S3 clients at once can be throttled by IMDS, which fails a lone attempt.
set -eu
: "${SPARK_HOME:?set SPARK_HOME to a Spark 4.1 installation}"
SPARK_TMP=${SCRATCH:?set SCRATCH to a directory on a local disk}/spark-tmp
WAREHOUSE=${1:-${WAREHOUSE:?pass or set WAREHOUSE, the s3:// warehouse of the Glue catalog}}
: "${AWS_REGION:?set AWS_REGION to the region of the Glue catalog}"
"$SPARK_HOME/sbin/stop-connect-server.sh" >/dev/null 2>&1 || true
mkdir -p "$SPARK_TMP"
"$SPARK_HOME/sbin/start-connect-server.sh" \
  --master 'local[*,4]' \
  --conf spark.driver.memory=10g \
  --conf spark.local.dir="$SPARK_TMP" \
  --conf spark.ui.enabled=false \
  --conf spark.connect.grpc.binding.port=15003 \
  --conf spark.sql.ansi.enabled=true \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.defaultCatalog=glue \
  --conf spark.sql.catalog.glue=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.glue.type=glue \
  --conf spark.sql.catalog.glue.client.region="$AWS_REGION" \
  --conf spark.sql.catalog.glue.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.glue.warehouse="$WAREHOUSE"
for _ in $(seq 1 120); do
  (exec 3<>/dev/tcp/127.0.0.1/15003) 2>/dev/null && { echo "Spark Connect listening on 15003"; exit 0; }
  sleep 1
done
echo "Spark Connect did not start; see $SPARK_HOME/logs" >&2
exit 1
