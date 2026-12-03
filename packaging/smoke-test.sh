#!/usr/bin/env bash
# Installs the archive that packaging/release.sh built in DIR through packaging/install.sh, as
# `curl -fsSL https://lakeserve.contrastdb.com | sh` would, then runs a local database from it:
# SQL through `lakeserve client` and the HTTP endpoint, and the same table after a restart. With
# SERVICE=1 it also runs the database as a service of the current user with `lakeserve install`.
#
# Usage: packaging/smoke-test.sh DIR   (from the repository root)
set -euo pipefail

dist=$(cd "$1" && pwd)
work=$(mktemp -d)
pid=
cleanup() {
  [ -z "$pid" ] || kill "$pid" 2> /dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "smoke test failed: $*" >&2
  [ ! -f "$work/start.log" ] || tail -n 40 "$work/start.log" >&2
  exit 1
}

mkdir -p "$work/site/latest"
cp "$dist"/lakeserve-*.tar.gz "$dist"/lakeserve-*.tar.gz.sha256 "$work/site/latest/"
LAKESERVE_DOWNLOAD="file://$work/site" LAKESERVE_BIN="$work/bin" sh packaging/install.sh
lakeserve=$work/bin/lakeserve
# Listed whole first: a grep that leaves at its match would close the pipe on tar.
files=$(tar -tzf "$dist"/lakeserve-*.tar.gz)
for file in LICENSE NOTICE THIRD-PARTY-LICENSES.txt; do
  grep -qx "$file" <<< "$files" || fail "the archive has no $file"
done

# `lakeserve local`: a statement, data on standard input, and a file by its path, with nothing
# but the results on standard output and nothing on standard error, as scripts need.
local_sql() { "$lakeserve" local "$@" 2> "$work/local.err"; }
got=$(local_sql -q "SELECT 1 + 1")
[ "$got" = 2 ] || fail "lakeserve local returned: $got"
got=$(printf 'city,fare\nOslo,12.5\nLima,7.0\n' | local_sql -q "SELECT sum(fare) FROM stdin")
[ "$got" = 19.5 ] || fail "lakeserve local read standard input as: $got"
printf 'id,city\n1,Oslo\n2,Lima\n' > "$work/trips.csv"
got=$(local_sql -q "SELECT city FROM '$work/trips.csv' WHERE id = 2")
[ "$got" = Lima ] || fail "lakeserve local read a CSV file as: $got"
[ ! -s "$work/local.err" ] || fail "lakeserve local wrote to standard error: $(cat "$work/local.err")"

serving() {
  for _ in $(seq 1 240); do
    curl -fsS -o /dev/null "http://$1/" 2> /dev/null && return 0
    sleep 0.5
  done
  return 1
}

start() {
  "$lakeserve" start --data-dir "$work/data" --address 127.0.0.1:25002 \
    --http-address 127.0.0.1:25080 >> "$work/start.log" 2>&1 &
  pid=$!
  serving 127.0.0.1:25080 || fail "lakeserve start did not serve HTTP"
}

stop() {
  kill "$pid"
  wait "$pid" || true
  pid=
}

client() { "$lakeserve" client --host 127.0.0.1:25080 --query "$1"; }

start
client "CREATE TABLE trips (id BIGINT, city STRING, fare DOUBLE)" > /dev/null
client "INSERT INTO trips VALUES (1, 'Oslo', 12.5), (2, 'Lima', 7.0)" > /dev/null
query="SELECT city, sum(fare) FROM trips GROUP BY city ORDER BY city"
client "$query" > /dev/null
got=$(client "$query")
[ "$got" = "$(printf 'Lima\t7.0\nOslo\t12.5')" ] || fail "client returned: $got"
hits=$(client "SELECT count(*) FROM system.reuse.entries WHERE kind = 'result' AND hits > 0")
[ "$hits" -gt 0 ] || fail "expected a complete result hit from the default configuration"
# Planned scan files are kept by default (lakeserve.reuse.scan_files): they are no rows.
parts=$(client "SELECT count(*) FROM system.reuse.entries WHERE kind NOT IN ('result', 'scan_files')")
[ "$parts" = 0 ] || fail "default configuration cached intermediate artifacts"
got=$(curl -fsS http://127.0.0.1:25080/v1/query -d '{"sql": "SELECT count(*) AS n FROM trips"}')
case "$got" in *'"rows":[["2"]]'*) ;; *) fail "POST /v1/query returned: $got" ;; esac
stop

start
got=$(client "SELECT sum(id) FROM trips")
[ "$got" = 3 ] || fail "after a restart the table holds: $got"
stop

if [ "${SERVICE:-0}" = 1 ]; then
  "$lakeserve" install --data-dir "$work/service" --address 127.0.0.1:25102 \
    --http-address 127.0.0.1:25180
  serving 127.0.0.1:25180 || {
    "$lakeserve" uninstall || true
    fail "lakeserve install did not serve HTTP"
  }
  got=$("$lakeserve" client --host 127.0.0.1:25180 --query "SELECT 41 + 1")
  "$lakeserve" uninstall
  [ "$got" = 42 ] || fail "the service returned: $got"
fi

echo "smoke test passed: $("$lakeserve" --version)"
