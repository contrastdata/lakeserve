#!/usr/bin/env bash
# A coordinator and two workers on this host, for distributed correctness checks; the coordinator
# serves Spark Connect on 127.0.0.1:15022. Catalog settings come from CATALOG_ENV. Fails unless both
# workers register within a minute.
# Usage: ci/mini-cluster.sh BINARY | ci/mini-cluster.sh stop
# CORES_PER_WORKER pins worker i to cores [i * N, (i + 1) * N) with taskset, so that a comparison
# with one node of WORKERS * N cores gives both the same compute.
set -euo pipefail
BIN=$1
DIR=${MINI_CLUSTER_DIR:-${SCRATCH:?set SCRATCH or MINI_CLUSTER_DIR}/mc}
WORKERS=2

# Runs COMMAND... every 100 ms until it succeeds, for up to a minute.
wait_for() { for _ in $(seq 1 600); do "$@" && return 0; sleep 0.1; done; return 1; }
stopped() { ! kill -0 "$1" 2> /dev/null; }
listening() { (echo > "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }
registered() { [ "$(grep -c registered /tmp/mc-coord.log)" -ge "$WORKERS" ]; }

for p in $(cat ~/mc.pids 2> /dev/null); do
  kill "$p" 2> /dev/null || true
  wait_for stopped "$p" || kill -9 "$p" 2> /dev/null || true
done
rm -f ~/mc.pids
[ "$BIN" = stop ] && exit 0
source "${CATALOG_ENV:-$(dirname "$0")/local-catalog.env}"
# The block cache leaves alone files it did not name, such as those of earlier layouts: remove
# them.
for node in coord $(seq -f w%g 1 $WORKERS); do
  mkdir -p "$DIR/$node"
  LC_ALL=C find "$DIR/$node" -mindepth 1 -maxdepth 2 -type f -regextype posix-extended ! -regex '.*/[0-9a-f]{3}/[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{1,8}' -delete
done
[ -f ~/mc-secret ] || head -c 32 /dev/urandom | base64 > ~/mc-secret
# Each node takes a sixth of the host's memory as its own, so that with the other two and a Spark
# reference beside it, its hard limit, where it cancels the query that holds the most, comes
# before the kernel's.
export LAKESERVE_MEMORY__LIMIT=${LAKESERVE_MEMORY__LIMIT:-$(( $(awk '/MemTotal/ {print $2}' /proc/meminfo) * 1024 / 6 ))}
LAKESERVE_BLOCK_CACHE__DISK__PATH=$DIR/coord $BIN coordinator --address 127.0.0.1:15022 \
  --metrics-address 127.0.0.1:9474 --mesh-address 127.0.0.1:15030 --mesh-secret-file ~/mc-secret \
  > /tmp/mc-coord.log 2>&1 &
echo $! >> ~/mc.pids
if ! wait_for listening 15030; then
  echo "the coordinator did not open its mesh port; see /tmp/mc-coord.log" >&2
  exit 1
fi
for i in $(seq 1 $WORKERS); do
  pin=()
  if [ -n "${CORES_PER_WORKER:-}" ]; then
    pin=(taskset -c "$(( (i - 1) * CORES_PER_WORKER ))-$(( i * CORES_PER_WORKER - 1 ))")
  fi
  LAKESERVE_BLOCK_CACHE__DISK__PATH=$DIR/w$i "${pin[@]}" $BIN worker --coordinator 127.0.0.1:15030 \
    --mesh-secret-file ~/mc-secret --id w$i --mesh-address 127.0.0.1:1504$i \
    --metrics-address 127.0.0.1:948$i > /tmp/mc-w$i.log 2>&1 &
  echo $! >> ~/mc.pids
done
if ! wait_for registered; then
  echo "fewer than $WORKERS workers registered; see /tmp/mc-*.log" >&2
  exit 1
fi
grep registered /tmp/mc-coord.log | tail -n "$WORKERS"
