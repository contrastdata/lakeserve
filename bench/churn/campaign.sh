#!/usr/bin/env bash
# One campaign: fresh table, fresh Lakeserve server with an empty block cache, a churn run with
# perf snapshots of the server, then the report.
# Usage: campaign.sh NAME LAKESERVE_BINARY [run.py run options...]
# Environment: FORMAT (table format version, 3), PERF_AT (seconds into the run to profile the
# server for 30 s, "300 1500 3000"; empty for none), PERF_DIR (SCRATCH by default).
set -u
NAME=$1; BIN=$2; shift 2
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE"
mkdir -p results
python3.12 run.py setup --format-version "${FORMAT:-3}" > "results/$NAME.setup.log" 2>&1
bash "$HERE/run-lakeserve.sh" --cold "$BIN"
sleep 2
( prev=0
  for at in ${PERF_AT-300 1500 3000}; do
    sleep $(( at - prev )); prev=$at
    sudo perf record -F 499 -g -p "$(cat ~/lakeserve.pid)" -o "${PERF_DIR:-${SCRATCH:?set SCRATCH or PERF_DIR}}/perf-$NAME-$at.data" -- sleep 30 >/dev/null 2>&1
  done ) &
python3.12 run.py run --out "results/$NAME" "$@" > "results/$NAME.log" 2>&1
python3.12 report.py "results/$NAME" --window 300 > "results/$NAME.report.md" 2>&1
cp ~/lakeserve.log "results/$NAME.server.log"
echo FINISHED >> "results/$NAME.log"
