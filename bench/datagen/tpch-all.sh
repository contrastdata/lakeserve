#!/usr/bin/env bash
# Generates TPC-H at the given scale factors and writes the well-kept Iceberg copies: Spark lays
# out and maintains DB_spark, and rewrite.py writes DB from it with Lakeserve's writer.
# Usage: tpch-all.sh [--bucketed] SF...   (needs tpchgen-cli; scratch space under $DATA_DIR;
# LAKESERVE: the Spark Connect address of a Lakeserve on ci/glue-catalog.env)
# --bucketed writes lakeserve_tpch_sfSF_bucketed instead (tpch-bucketed.sql): orders and lineitem
# in BUCKETS (64) buckets of their order key, for storage-partitioned joins. SPARK names the
# spark-sql wrapper to run the SQL with (./spark.sh, over Glue).
set -euo pipefail
cd "$(dirname "$0")"
DATA_DIR=${DATA_DIR:-$HOME/data}
SPARK=${SPARK:-./spark.sh}
PROPS="'format-version'='2', 'write.parquet.compression-codec'='zstd', 'write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='1', 'write.target-file-size-bytes'='268435456'"
suffix='' sql=tpch.sql buckets=()
if [ "${1:-}" = --bucketed ]; then
  shift
  suffix=_bucketed sql=tpch-bucketed.sql buckets=(--hivevar buckets="${BUCKETS:-64}")
fi
for sf in "$@"; do
  src=$DATA_DIR/tpch-sf$sf
  if [ ! -f "$src/.done" ]; then
    rm -rf "$src"; mkdir -p "$src"
    # With --parts, each table is written to its own directory: $src/TABLE/TABLE.N.parquet.
    tpchgen-cli parquet --scale-factor "$sf" --parts $(( sf > 4 ? sf / 4 : 1 )) --output-dir "$src"
    touch "$src/.done"
  fi
  db=lakeserve_tpch_sf$sf$suffix
  echo "== $db from $src"
  "$SPARK" -f $sql --hivevar db=${db}_spark --hivevar src="$src" --hivevar props="$PROPS" "${buckets[@]}"
  for t in supplier customer part partsupp; do
    "$SPARK" -f compact.sql --hivevar table=${db}_spark.$t
  done
  for t in region nation supplier customer part partsupp orders lineitem; do
    "$SPARK" -f maintain.sql --hivevar table=${db}_spark.$t
  done
  "${PYTHON:-python3}" rewrite.py ${db}_spark $db region nation supplier customer part partsupp orders lineitem
done
