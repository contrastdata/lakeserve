#!/usr/bin/env bash
# Compares Lakeserve binaries on the table as it stands, with no writer: ROUNDS rounds, each of
# which restarts the server on every binary in turn (interleaved, ABAB...), warms it with one
# short read, then runs the readers for SECS seconds. compare.py summarises the runs.
# Usage: ab.sh NAME ROUNDS SECS BINARY... [-- run.py run options]
# The block cache stays warm across restarts; set COLD=1 to empty it before every run.
set -u
NAME=$1; ROUNDS=$2; SECS=$3; shift 3
BINS=()
while [ $# -gt 0 ] && [ "$1" != -- ]; do BINS+=("$1"); shift; done
[ "${1:-}" = -- ] && shift
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE"
mkdir -p "results/$NAME"
for round in $(seq 1 "$ROUNDS"); do
  for bin in "${BINS[@]}"; do
    label=$(basename "$bin")
    if [ "${COLD:-0}" = 1 ]; then bash "$HERE/run-lakeserve.sh" --cold "$bin"; else bash "$HERE/run-lakeserve.sh" "$bin"; fi
    sleep 2
    python3.12 run.py run --out "results/$NAME/warm-$label-$round" --churn-secs 0 --no-maintain --recovery-secs 20 "$@" > /dev/null 2>&1
    python3.12 run.py run --out "results/$NAME/$label-$round" --churn-secs 0 --no-maintain --recovery-secs "$SECS" "$@" \
      > "results/$NAME/$label-$round.log" 2>&1
    echo "round $round $label done"
  done
done
kill "$(cat ~/lakeserve.pid)" 2>/dev/null
python3.12 compare.py "results/$NAME" | tee "results/$NAME/compare.md"
