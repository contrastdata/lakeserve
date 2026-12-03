#!/usr/bin/env bash
# Restarts the Lakeserve coordinator in the background.
# Usage: run-lakeserve.sh [--cold] [BINARY] [ENVFILE]   (--cold also empties the block cache)
# BINARY defaults to `lakeserve` on the PATH and ENVFILE to ci/glue-catalog.env. The block cache
# is SCRATCH/cache, SCRATCH being a directory on a local disk.
COLD=0
if [ "${1:-}" = --cold ]; then COLD=1; shift; fi
BIN=${1:-lakeserve}
ENVFILE=${2:-$(cd "$(dirname "$0")/../.." && pwd)/ci/glue-catalog.env}
CACHE=${SCRATCH:?set SCRATCH to a directory on a local disk}/cache
if [ -f ~/lakeserve.pid ]; then
  kill "$(cat ~/lakeserve.pid)" 2>/dev/null
  while kill -0 "$(cat ~/lakeserve.pid)" 2>/dev/null; do sleep 0.1; done
fi
[ $COLD = 1 ] && rm -rf "$CACHE"
# The block cache leaves alone files it did not name, such as those of earlier layouts: remove
# them.
[ -d "$CACHE" ] && LC_ALL=C find "$CACHE" -mindepth 1 -maxdepth 2 -type f -regextype posix-extended ! -regex '.*/[0-9a-f]{3}/[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{1,8}' -delete
source "$ENVFILE"
LAKESERVE_BLOCK_CACHE__DISK__PATH=$CACHE LAKESERVE_BLOCK_CACHE__DISK__SIZE=$((200 << 30)) \
  nohup "$BIN" coordinator --metrics-address 127.0.0.1:9464 > ~/lakeserve.log 2>&1 &
echo $! > ~/lakeserve.pid
for i in $(seq 1 50); do grep -q "Spark Connect endpoint listening" ~/lakeserve.log && break; sleep 0.2; done
tail -1 ~/lakeserve.log
