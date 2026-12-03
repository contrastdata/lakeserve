#!/usr/bin/env bash
# A coordinator and two workers on this host over the local Iceberg warehouse of ~/lsdata-prune,
# for the placement measurements of join pruning. Spark Connect on 127.0.0.1:15122, coordinator
# metrics on 127.0.0.1:15190, worker metrics on 127.0.0.1:1519{1,2}.
# Usage: cluster.sh BINARY | cluster.sh stop
set -euo pipefail
umask 077
BIN=$1
DIR=$HOME/lsdata-prune/cluster
PIDS=$DIR/pids
wait_for() { for _ in $(seq 1 600); do "$@" && return 0; sleep 0.1; done; return 1; }
listening() { (echo > "/dev/tcp/127.0.0.1/$1") 2> /dev/null; }
registered() { [ "$(grep -c registered $DIR/coord.log)" -ge 2 ]; }
for p in $(cat $PIDS 2> /dev/null); do kill -INT "$p" 2> /dev/null || true; done
for p in $(cat $PIDS 2> /dev/null); do
  for _ in $(seq 1 100); do kill -0 "$p" 2> /dev/null || break; sleep 0.1; done
  kill -9 "$p" 2> /dev/null || true
done
rm -f $PIDS
[ "$BIN" = stop ] && exit 0
[ -f $DIR/secret ] || head -c 32 /dev/urandom | base64 > $DIR/secret
export LAKESERVE_MEMORY__FRACTION=0.1
export RUST_LOG=${RUST_LOG:-info,lakeserve_distributed=debug}
mkdir -p $DIR/coord $DIR/w1 $DIR/w2
LAKESERVE_BLOCK_CACHE__DISK__PATH=$DIR/coord LAKESERVE_BLOCK_CACHE__DISK__SIZE=1073741824 \
  $BIN coordinator --config $DIR/lakeserve.toml --address 127.0.0.1:15122 \
  --metrics-address 127.0.0.1:15190 --mesh-address 127.0.0.1:15130 --mesh-secret-file $DIR/secret \
  > $DIR/coord.log 2>&1 &
echo $! >> $PIDS
wait_for listening 15130 || { echo "no coordinator; see $DIR/coord.log" >&2; exit 1; }
for i in 1 2; do
  LAKESERVE_BLOCK_CACHE__DISK__PATH=$DIR/w$i LAKESERVE_BLOCK_CACHE__DISK__SIZE=1073741824 \
    $BIN worker --config $DIR/lakeserve.toml --coordinator 127.0.0.1:15130 \
    --mesh-secret-file $DIR/secret --id w$i --mesh-address 127.0.0.1:1514$i \
    --metrics-address 127.0.0.1:1519$i > $DIR/w$i.log 2>&1 &
  echo $! >> $PIDS
done
wait_for registered || { echo "fewer than 2 workers registered; see $DIR/*.log" >&2; exit 1; }
grep registered $DIR/coord.log | tail -n 2
