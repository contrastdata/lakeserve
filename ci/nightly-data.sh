#!/usr/bin/env bash
# Writes the tables that the nightly checks read into the local REST catalog of
# ci/local-catalog.env, unless they are there already: TPC-H at scale factor 1 as Lakeserve's
# writer rewrites it (lakeserve_tpch_sf1, bench/datagen/tpch-all.sh) and TPC-DS at scale factor 1
# as Spark writes it (lakeserve_tpcds_sf1, tpcds-all.sh). The generators are tpchgen-cli and
# DuckDB's tpcds extension, from ci/requirements.txt.
# Usage: ci/nightly-data.sh BINARY   (DATA_DIR: scratch for the generated Parquet, $SCRATCH/data)
set -euo pipefail
cd "$(dirname "$0")/.."
BIN=$1
source ci/local-catalog.env
export DATA_DIR=${DATA_DIR:-$SCRATCH/data} PYTHON=${PYTHON:-python3}
exists() { curl -fs -o /dev/null "$REST_URI/v1/namespaces/$1/tables/$2"; }
listening() { (echo > "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }
if ! exists lakeserve_tpch_sf1 lineitem; then
  # rewrite.py writes through a Lakeserve on the catalog.
  LAKESERVE_MEMORY__LIMIT=$(( $(awk '/MemTotal/ {print $2}' /proc/meminfo) * 1024 * 2 / 5 )) \
    LAKESERVE_BLOCK_CACHE__DISK__PATH= "$BIN" coordinator --address 127.0.0.1:15009 \
    > "$SCRATCH/data-server.log" 2>&1 &
  server=$!
  trap 'kill $server 2> /dev/null' EXIT
  for _ in $(seq 1 120); do listening 15009 && break; sleep 1; done
  (cd bench/datagen && LAKESERVE=sc://127.0.0.1:15009 ./tpch-all.sh 1)
fi
exists lakeserve_tpcds_sf1 web_site || (cd bench/datagen && ./tpcds-all.sh 1)
