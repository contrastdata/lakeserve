#!/usr/bin/env bash
# The nightly checks: a fast-release build, then the validation suites in bench/verify against a
# server without workers and against a local cluster of two, with Spark as the reference. Run from
# the repository root, with the DataFusion fork's TPC-DS queries at
# ../datafusion/datafusion/core/tests/tpc-ds.
#
# The catalog is CATALOG_ENV: ci/local-catalog.env (the default; ci/local-catalog.sh starts it and
# ci/nightly-data.sh writes its tables) or ci/glue-catalog.env. Spark 4.1 is SPARK_HOME (Spark 4.2,
# for the tuple sketches, SPARK42_HOME), Python with the packages of ci/requirements.txt is PYTHON,
# and SCRATCH holds the caches, Spark's spill and the mini cluster's directories.
#
# Usage: ci/nightly.sh   (CARGO_TARGET_DIR is honoured)
set -uo pipefail

PY=${PYTHON:-python3}
export SCRATCH=${SCRATCH:?set SCRATCH to a directory on a local disk}
export CATALOG_ENV=${CATALOG_ENV:-$PWD/ci/local-catalog.env}
# The suites and the Spark reference read the catalog's variables (REST_URI, WAREHOUSE, CATALOG);
# the servers source it themselves, and those without a catalog do not.
source "$CATALOG_ENV"
unset LAKESERVE_CATALOG__LIST LAKESERVE_CATALOG__DEFAULT_CATALOG
REFERENCE_MEM_GB=${REFERENCE_MEM_GB:-10}
# ClickBench's table is too large to generate for a run; the local catalog has TPC-H's only.
WORK_SUITES=${WORK_SUITES:-$([ -n "${REST_URI:-}" ] && echo tpch)}
TARGET=${CARGO_TARGET_DIR:-target}
OUT=${NIGHTLY_OUT:-/tmp/nightly}
SEED=$(date -u +%Y%m%d)
failures=0
step() { echo "== $(date -u +%H:%M:%S) $*"; }
# A check that runs longer than CHECK_TIMEOUT seconds fails, so that one that hangs leaves the
# others their time.
CHECK_TIMEOUT=${CHECK_TIMEOUT:-3600}
limited() { # COMMAND...: a shell function as it is, anything else under the time limit
  if declare -F "$1" > /dev/null; then "$@"; else timeout "$CHECK_TIMEOUT" "$@"; fi
}
check() { # NAME COMMAND...
  local name=$1; shift
  revive
  step "$name"
  if limited "$@"; then echo "-- $name: pass"; else echo "-- $name: FAIL"; failures=$((failures + 1)); fi
}
report() { # NAME COMMAND...: a check whose differences are reported without failing the night
  local name=$1; shift
  revive
  step "$name"
  if limited "$@"; then echo "-- $name: pass"; else echo "-- $name: differences (reported)"; fi
}
wait_port() { for _ in $(seq 1 120); do (echo > "/dev/tcp/127.0.0.1/$1") 2> /dev/null && return 0; sleep 1; done; return 1; }
# PERCENT of the host's memory, in bytes. The servers and the Spark references share the host:
# each server's memory limit is its part, so that its hard limit, where it cancels the query that
# holds the most, comes before the kernel's.
part() { echo $(( $(awk '/MemTotal/ {print $2}' /proc/meminfo) * 1024 * $1 / 100 )); }
REFERENCE_LAUNCHER=$PWD/bench/verify/spark-connect.sh
start_reference() {
  MEM_GB=$REFERENCE_MEM_GB SPARK_LOCAL_DIR=$SCRATCH/spark-tmp \
    "$REFERENCE_LAUNCHER" 15003 >> "$OUT/spark.log" 2>&1 && wait_port 15003
}
with_reference() {
  if ! (: > /dev/tcp/127.0.0.1/15003) 2>/dev/null; then
    echo "-- Spark reference exited: restarting it"
    failures=$((failures + 1))
    start_reference || { echo "-- Spark reference did not restart"; return 1; }
  fi
  timeout "$CHECK_TIMEOUT" "$@"
}
server=
serve() { # the one-node server, on 15002
  ( source "$CATALOG_ENV"
    LAKESERVE_MEMORY__LIMIT=$(part 33) LAKESERVE_BLOCK_CACHE__DISK__PATH=$SCRATCH/nightly-cache \
      exec "$BIN" coordinator --address 127.0.0.1:15002 ) >> "$OUT/server.log" 2>&1 &
  server=$!
  wait_port 15002
}
revive() { # restarts the one-node server if it exited, so that a crash fails only its own check
  if [ -n "$server" ] && ! kill -0 "$server" 2> /dev/null; then
    wait "$server"
    echo "-- the one-node server exited with status $?: restarting it"
    serve || { echo "-- the one-node server did not restart"; server=; }
  fi
}

mkdir -p "$OUT"
step build
# LAKESERVE_BIN, an absolute path, runs a binary built already.
[ -n "${LAKESERVE_BIN:-}" ] || cargo build --profile fast-release -p lakeserve || exit 1
# Absolute, so that a server can be restarted from any directory.
BIN=${LAKESERVE_BIN:-$(cd "$TARGET" && pwd)/fast-release/lakeserve}

if [ -n "${REST_URI:-}" ]; then
  step data
  ci/nightly-data.sh "$BIN" || exit 1
fi

step reference
: > "$OUT/spark.log"
start_reference || exit 1
# The edge table, which suites read before fuzz.py's edge run would create it.
(cd bench/verify && DATASET=edge "$PY" -c 'import fuzz; from pyspark.sql import SparkSession
fuzz.ensure_edge_table(SparkSession.builder.remote("sc://localhost:15003").getOrCreate())') || exit 1

step one node
# The block cache leaves alone files it did not name, such as those of earlier layouts: remove
# them.
[ -d $SCRATCH/nightly-cache ] && LC_ALL=C find $SCRATCH/nightly-cache -mindepth 1 -maxdepth 2 -type f -regextype posix-extended ! -regex '.*/[0-9a-f]{3}/[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{1,8}' -delete
: > "$OUT/server.log"
serve || exit 1
# The Spark cases were recorded without a catalog, so they run against a server without one.
LAKESERVE_MEMORY__LIMIT=$(part 10) "$BIN" coordinator --address 127.0.0.1:15005 > "$OUT/server-cases.log" 2>&1 &
cases_server=$!
cd bench/verify
check "result comparison" "$PY" -m unittest test_compare test_work
check "write verifier" "$PY" -m unittest discover -s writes
check "tpch, one node" with_reference env OUT="$OUT/tpch-one.csv" "$PY" compare.py tpch lakeserve_tpch_sf1
check "fuzz, seed $SEED" with_reference env OUT="$OUT/fuzz.csv" \
  "$PY" fuzz.py 300 "$SEED"
check "tpcds, one node" with_reference env OUT="$OUT/tpcds-one.csv" \
  "$PY" compare.py tpcds lakeserve_tpcds_sf1 ../../../datafusion/datafusion/core/tests/tpc-ds
check "fuzz tpcds, seed $SEED" with_reference env DATASET=tpcds OUT="$OUT/fuzz-tpcds.csv" \
  "$PY" fuzz.py 200 "$SEED"
check "ordered TPC-DS joins, seed $SEED" with_reference env OUT="$OUT/joins-one.jsonl" "$PY" join_fuzz.py 30 "$SEED"
if wait_port 15005; then
  check "spark cases" env OUT="$OUT/cases" "$PY" cases.py check sc://localhost:15005
else
  echo "-- spark cases: FAIL (no server without a catalog)"; failures=$((failures + 1))
fi
kill $cases_server
check "decimal abs" "$PY" decimal_abs.py
check "array membership, integer sum and decimal casts" with_reference "$PY" edge_correctness.py "$SEED"
check "fixed edge regressions" with_reference env DATASET=edge "$PY" nightly_regressions.py
check approx_percentile with_reference "$PY" approx.py
# The tuple sketches are Spark 4.2's: a second reference, without the catalog, for tuple.py.
SPARK42=${SPARK42_HOME:?set SPARK42_HOME to a Spark 4.2 installation}
if SPARK_HOME=$SPARK42 CATALOG=none MEM_GB=${SPARK42_MEM_GB:-4} SPARK_LOCAL_DIR=$SCRATCH/spark-tmp \
    ./spark-connect.sh 15004 > "$OUT/spark-4.2.log" 2>&1 && wait_port 15004; then
  check "tuple sketches" env SPARK=sc://localhost:15004 "$PY" tuple.py
else
  echo "-- tuple sketches: FAIL (no Spark 4.2 reference)"; failures=$((failures + 1))
fi
SPARK_PID_DIR=/tmp/spark-$(basename "$SPARK42") "$SPARK42/sbin/stop-connect-server.sh" > /dev/null 2>&1
# Report the remaining edge differences separately.
report "fuzz edge, seed $SEED" with_reference env DATASET=edge OUT="$OUT/fuzz-edge.csv" \
  "$PY" fuzz.py 200 "$SEED"
check concurrency "$PY" concurrency.py 1000 32
check freshness with_reference "$PY" freshness.py 30
check "deletes, one node" with_reference "$PY" deletes.py
check "writes, one node" with_reference "$PY" writes/run.py --lakeserve sc://localhost:15002 --spark sc://localhost:15003 \
  --database lakeserve_w_nightly --out "$OUT/writes-one"
check "lifecycle, one node" with_reference env LAKESERVE=sc://localhost:15002 SPARK=sc://localhost:15003 \
  DATABASE=lakeserve_w_nightly_lifecycle "$PY" lifecycle.py
check "column groups, one node" env DATABASE=lakeserve_cgv_nightly "$PY" column_groups.py
cd ../..
kill $server
server=

step scan work
# The bytes each benchmark query's scans read, against a server without the decoded page cache,
# whose hits the scans do not count.
rm -rf $SCRATCH/nightly-work-cache
( source "$CATALOG_ENV"
  LAKESERVE_MEMORY__LIMIT=$(part 33) LAKESERVE_PARQUET__DECOMPRESSED_PAGES__ENABLED=false \
    LAKESERVE_BLOCK_CACHE__DISK__PATH=$SCRATCH/nightly-work-cache \
    exec "$BIN" coordinator --address 127.0.0.1:15006 ) > "$OUT/server-work.log" 2>&1 &
work_server=$!
if wait_port 15006; then
  check "scan work" env LAKESERVE=sc://localhost:15006 OUT="$OUT/work.csv" "$PY" bench/verify/work.py check $WORK_SUITES
else
  echo "-- scan work: FAIL (no server)"; failures=$((failures + 1))
fi
kill $work_server

step local
check local "$PY" bench/verify/local.py "$BIN"

step cluster
if ci/mini-cluster.sh "$BIN"; then
  check "array membership, integer sum and decimal casts, cluster" with_reference env LAKESERVE=sc://127.0.0.1:15022 \
    "$PY" bench/verify/edge_correctness.py "$SEED"
  check "fixed edge and TPC-H regressions, cluster" with_reference env DATASET=edge LAKESERVE=sc://127.0.0.1:15022 \
    "$PY" bench/verify/nightly_regressions.py --tpch
  check "tpch, cluster" with_reference env LAKESERVE=sc://127.0.0.1:15022 OUT="$OUT/tpch-cluster.csv" \
    "$PY" bench/verify/compare.py tpch lakeserve_tpch_sf1
  check "fuzz, cluster, seed $SEED" with_reference env LAKESERVE=sc://127.0.0.1:15022 OUT="$OUT/fuzz-cluster.csv" \
    "$PY" bench/verify/fuzz.py 100 "$SEED"
  check "ordered TPC-DS joins, cluster, seed $SEED" with_reference env LAKESERVE=sc://127.0.0.1:15022 OUT="$OUT/joins-cluster.jsonl" \
    "$PY" bench/verify/join_fuzz.py 30 "$SEED"
  check "deletes, cluster" with_reference env LAKESERVE=sc://127.0.0.1:15022 "$PY" bench/verify/deletes.py
  check "writes, cluster" with_reference "$PY" bench/verify/writes/run.py --lakeserve sc://127.0.0.1:15022 \
    --spark sc://localhost:15003 --mode cluster --database lakeserve_w_nightly --out "$OUT/writes-cluster"
  check "lifecycle, cluster" with_reference env LAKESERVE=sc://127.0.0.1:15022 SPARK=sc://localhost:15003 \
    DATABASE=lakeserve_w_nightly_lifecycle "$PY" bench/verify/lifecycle.py
  check "column groups, cluster" env LAKESERVE=sc://127.0.0.1:15022 DATABASE=lakeserve_cgv_nightly \
    "$PY" bench/verify/column_groups.py
else
  echo "-- cluster: FAIL"; failures=$((failures + 1))
fi
ci/mini-cluster.sh stop

step done
echo "$failures failures"
exit $(( failures > 0 ))
