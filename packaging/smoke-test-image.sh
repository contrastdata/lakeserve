#!/usr/bin/env bash
# Runs a local database from the container image IMAGE, as its user and with its data directory,
# and checks that it serves SQL over HTTP behind a password, stops when Docker asks it to, keeps
# a table across a restart of the container, and holds the license files and the certificate
# authorities.
#
# Usage: packaging/smoke-test-image.sh IMAGE   (needs docker and curl)
set -euo pipefail

image=$1
name=lakeserve-smoke-$$
volume=$name-data
password=smoke-test-password
port=25280

cleanup() {
  docker rm -f "$name" > /dev/null 2>&1 || true
  docker volume rm "$volume" > /dev/null 2>&1 || true
}
trap cleanup EXIT

fail() {
  echo "image smoke test failed: $*" >&2
  docker logs "$name" 2>&1 | tail -n 40 >&2 || true
  exit 1
}

for file in LICENSE NOTICE THIRD-PARTY-LICENSES.txt; do
  docker run --rm --entrypoint /bin/sh "$image" -c "test -s /usr/share/doc/lakeserve/$file" \
    || fail "the image has no $file"
done
docker run --rm --entrypoint /bin/sh "$image" -c 'test -s /etc/ssl/certs/ca-certificates.crt' \
  || fail "the image has no certificate authorities"

# `lakeserve local` as the image's user, with data on standard input and nothing on standard
# error.
got=$(printf 'city,fare\nOslo,12.5\nLima,7.0\n' \
  | docker run --rm -i "$image" local -q "SELECT sum(fare) FROM stdin" 2> /tmp/$name-local.err) \
  || fail "lakeserve local failed: $(cat /tmp/$name-local.err)"
[ "$got" = 19.5 ] || fail "lakeserve local returned: $got"
[ ! -s /tmp/$name-local.err ] || fail "lakeserve local wrote to standard error: $(cat /tmp/$name-local.err)"
rm -f /tmp/$name-local.err

# A named volume takes the ownership of the image's /data, which the image's user can write.
start() {
  docker run -d --name "$name" -e LAKESERVE_PASSWORD="$password" \
    -v "$volume:/data" -p "127.0.0.1:$port:15080" "$image" \
    start --data-dir /data --address 0.0.0.0:15002 --http-address 0.0.0.0:15080 > /dev/null
  # The page answers 401 without the password once the server listens.
  for _ in $(seq 1 240); do
    code=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/" || true)
    [ "$code" = 401 ] && return 0
    [ "$(docker inspect -f '{{.State.Running}}' "$name" 2> /dev/null)" = true ] \
      || fail "the container stopped"
    sleep 0.5
  done
  fail "the server did not serve HTTP"
}

query() {
  curl -fsS --max-time 60 -u "lakeserve:$password" "http://127.0.0.1:$port/v1/query" \
    -d "{\"sql\": \"$1\"}"
}

start
[ "$(docker exec "$name" id -u)" = 65534 ] || fail "the server does not run as user 65534"
query "CREATE TABLE trips (id BIGINT, city STRING)" > /dev/null
query "INSERT INTO trips VALUES (1, 'Oslo'), (2, 'Lima')" > /dev/null
got=$(query "SELECT count(*) AS n FROM trips")
case "$got" in *'"rows":[["2"]]'*) ;; *) fail "POST /v1/query returned: $got" ;; esac
code=$(curl -s --max-time 5 -o /dev/null -w '%{http_code}' "http://127.0.0.1:$port/v1/query" -d '{"sql": "SELECT 1"}')
[ "$code" = 401 ] || fail "a request without the password got $code"
# The server is the container's first process: it has to stop on Docker's SIGTERM itself, well
# within the time a deployment gives it, and not wait to be killed.
docker stop -t 30 "$name" > /dev/null
code=$(docker inspect -f '{{.State.ExitCode}}' "$name")
[ "$code" != 137 ] || fail "the server did not stop on SIGTERM and was killed"
docker rm "$name" > /dev/null

start
got=$(query "SELECT sum(id) AS s FROM trips")
case "$got" in *'"rows":[["3"]]'*) ;; *) fail "after a restart the table holds: $got" ;; esac

echo "image smoke test passed: $(docker exec "$name" /usr/local/bin/lakeserve --version)"
