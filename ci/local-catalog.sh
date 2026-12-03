#!/usr/bin/env bash
# Starts a local Iceberg REST catalog (Iceberg's REST fixture, in Docker) whose warehouse is the
# directory WAREHOUSE_DIR of ci/local-catalog.env, mounted at the same path so that the catalog
# and every engine on the host name its files alike. `ci/local-catalog.sh stop` removes it and
# its tables' entries; the warehouse's files stay.
set -euo pipefail
source "$(dirname "$0")/local-catalog.env"
docker rm -f lakeserve-bench-catalog > /dev/null 2>&1 || true
[ "${1:-}" = stop ] && exit 0
image=${REST_IMAGE:-apache/iceberg-rest-fixture:1.10.1}
mkdir -p "$WAREHOUSE_DIR"
# The catalog runs as this user, so that the files it writes are the engines' to change, and with
# a passwd entry for it: Hadoop's file system refuses a user that has no name.
passwd=$(dirname "$WAREHOUSE_DIR")/catalog-passwd
docker run --rm --entrypoint cat "$image" /etc/passwd > "$passwd"
echo "$(id -un):x:$(id -u):$(id -g)::/tmp:/bin/sh" >> "$passwd"
docker run -d --name lakeserve-bench-catalog --user "$(id -u):$(id -g)" -p "${REST_URI##*:}:8181" \
  -v "$passwd:/etc/passwd:ro" -v "$WAREHOUSE_DIR:$WAREHOUSE_DIR" -e CATALOG_WAREHOUSE="$WAREHOUSE" \
  -e JAVA_TOOL_OPTIONS="-Xmx${REST_HEAP:-512m}" \
  "$image" > /dev/null
for _ in $(seq 1 60); do curl -fs "$REST_URI/v1/config" > /dev/null && exit 0; sleep 1; done
echo "the REST catalog did not start: $(docker logs lakeserve-bench-catalog 2>&1 | tail -5)" >&2
exit 1
