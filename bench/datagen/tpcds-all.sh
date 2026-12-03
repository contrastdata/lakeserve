#!/usr/bin/env bash
# Generates TPC-DS at the given scale factors with DuckDB's tpcds extension and writes them as
# Iceberg tables. Usage: tpcds-all.sh SF...   (needs Python with duckdb; scratch under $DATA_DIR)
set -euo pipefail
cd "$(dirname "$0")"
DATA_DIR=${DATA_DIR:-$HOME/data}
PYTHON=${PYTHON:-python3}
PROPS="'format-version'='2', 'write.parquet.compression-codec'='zstd', 'write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='1', 'write.target-file-size-bytes'='268435456'"
for sf in "$@"; do
  src=$DATA_DIR/tpcds-sf$sf
  if [ ! -f "$src/.done" ]; then
    rm -rf "$src"; mkdir -p "$src"
    "$PYTHON" - "$sf" "$src" <<'PY'
import os, sys
import duckdb

sf, out = sys.argv[1], sys.argv[2]
con = duckdb.connect()
con.execute("FORCE INSTALL tpcds; LOAD tpcds")
con.execute(f"CALL dsdgen(sf={sf})")
for (table,) in con.execute("SELECT table_name FROM information_schema.tables").fetchall():
    os.makedirs(f"{out}/{table}", exist_ok=True)
    con.execute(
        f"COPY {table} TO '{out}/{table}/{table}.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
PY
    touch "$src/.done"
  fi
  db=lakeserve_tpcds_sf$sf
  echo "== $db from $src"
  ./spark.sh -f tpcds.sql --hivevar db=$db --hivevar src="$src" --hivevar props="$PROPS"
done
