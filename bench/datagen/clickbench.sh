#!/usr/bin/env bash
# Downloads ClickBench's hits.parquet and writes the well-kept Iceberg copy: Spark lays out and
# maintains lakeserve_clickbench_spark.hits, and rewrite.py writes lakeserve_clickbench.hits from it
# with Lakeserve's writer (LAKESERVE: the Spark Connect address of a Lakeserve on
# ci/glue-catalog.env).
set -euo pipefail
cd "$(dirname "$0")"
DATA_DIR=${DATA_DIR:-$HOME/data}
src=$DATA_DIR/clickbench/hits.parquet
if [ ! -f "$src" ]; then
  mkdir -p "$(dirname "$src")"
  curl -sSfL --retry 5 -o "$src.part" https://datasets.clickhouse.com/hits_compatible/hits.parquet
  mv "$src.part" "$src"
fi
# Every column gets statistics (hits has 105 columns, above Iceberg's default of 100).
PROPS="'format-version'='2', 'write.parquet.compression-codec'='zstd', 'write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='1', 'write.target-file-size-bytes'='268435456', 'write.metadata.metrics.max-inferred-column-defaults'='200'"
./spark.sh --conf spark.sql.parquet.binaryAsString=true -f clickbench.sql \
  --hivevar db=lakeserve_clickbench_spark --hivevar src="$src" --hivevar props="$PROPS"
./spark.sh -f maintain.sql --hivevar table=lakeserve_clickbench_spark.hits
"${PYTHON:-python3}" rewrite.py lakeserve_clickbench_spark lakeserve_clickbench hits
