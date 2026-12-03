#!/usr/bin/env bash
# A coordinator and four workers on this host over the local Iceberg warehouse of $DATA (default
# $HOME/lsdata-prune), for counting what join pruning does with workers. Spark Connect on
# 127.0.0.1:15122, coordinator metrics on 127.0.0.1:15190, worker metrics on 127.0.0.1:1519{1..4}.
# Usage: cluster4.sh BINARY | cluster4.sh stop
set -euo pipefail
umask 077
BIN=$1
DATA=${DATA:-$HOME/lsdata-prune}
DIR=$DATA/cluster
PIDS=$DIR/pids
mkdir -p $DIR
wait_for() { for _ in $(seq 1 600); do "$@" && return 0; sleep 0.1; done; return 1; }
listening() { (echo > "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }
registered() { [ "$(grep -c registered $DIR/coord.log)" -ge 4 ]; }
for p in $(cat $PIDS 2> /dev/null); do kill -INT "$p" 2> /dev/null || true; done
for p in $(cat $PIDS 2> /dev/null); do
  for _ in $(seq 1 100); do kill -0 "$p" 2> /dev/null || break; sleep 0.1; done
  kill -9 "$p" 2> /dev/null || true
done
rm -f $PIDS
[ "$BIN" = stop ] && exit 0
[ -f $DIR/secret ] || head -c 32 /dev/urandom | base64 > $DIR/secret
cat > $DIR/lakeserve.toml <<TOML
[catalog]
list = [{ name = "local", type = "iceberg_local", warehouse = "$DATA/warehouse" }]
default_catalog = "local"
TOML
# A share of the host's memory each: the coordinator's, and each worker's. Together they stay
# below the host's memory, so that no process runs short because the others hold it.
COORD_FRACTION=${COORD_FRACTION:-0.12}
WORKER_FRACTION=${WORKER_FRACTION:-0.17}
export RUST_LOG=${RUST_LOG:-info}
mkdir -p $DIR/coord $DIR/w1 $DIR/w2 $DIR/w3 $DIR/w4
LAKESERVE_MEMORY__FRACTION=$COORD_FRACTION \
  LAKESERVE_BLOCK_CACHE__DISK__PATH=$DIR/coord LAKESERVE_BLOCK_CACHE__DISK__SIZE=1073741824 \
  $BIN coordinator --config $DIR/lakeserve.toml --address 127.0.0.1:15122 \
  --metrics-address 127.0.0.1:15190 --mesh-address 127.0.0.1:15130 --mesh-secret-file $DIR/secret \
  > $DIR/coord.log 2>&1 &
echo $! >> $PIDS
wait_for listening 15130 || { echo "no coordinator; see $DIR/coord.log" >&2; exit 1; }
for i in 1 2 3 4; do
  LAKESERVE_MEMORY__FRACTION=$WORKER_FRACTION \
    LAKESERVE_BLOCK_CACHE__DISK__PATH=$DIR/w$i LAKESERVE_BLOCK_CACHE__DISK__SIZE=1073741824 \
    $BIN worker --config $DIR/lakeserve.toml --coordinator 127.0.0.1:15130 \
    --mesh-secret-file $DIR/secret --id w$i --mesh-address 127.0.0.1:1514$i \
    --metrics-address 127.0.0.1:1519$i > $DIR/w$i.log 2>&1 &
  echo $! >> $PIDS
done
wait_for registered || { echo "fewer than 4 workers registered; see $DIR/*.log" >&2; exit 1; }
grep registered $DIR/coord.log | tail -n 4
