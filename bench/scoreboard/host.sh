#!/usr/bin/env bash
# What the scoreboard's host does, start to end, as root on a fresh Ubuntu instance with an NVMe
# instance store: takes its inputs from s3://$BUCKET/$RUN/input, the tables from
# s3://$BUCKET/data/<version> (writing them first if this data version has none yet, see seed.py),
# runs run.py, puts the results under s3://$BUCKET/$RUN/output and, last, the object DONE or
# FAILED there, which `nightly.py wait` waits for. Then it shuts down, which terminates it.
#
# Environment: BUCKET, RUN (the run's prefix in the bucket), and AWS credentials of the
# instance's role, which reads and writes that bucket only.
set -uo pipefail
exec >> /var/log/scoreboard.log 2>&1
# cloud-init runs this without a home directory, which DuckDB's extensions need.
export PATH=$PATH:/snap/bin HOME=/root
out=s3://$BUCKET/$RUN/output

finish() { # MARKER [REASON]
  trap - ERR
  tar -czf /tmp/logs.tgz -C /data/out logs 2> /dev/null && aws s3 cp --quiet /tmp/logs.tgz "$out/logs.tgz"
  aws s3 cp --quiet /var/log/scoreboard.log "$out/host.log"
  echo "${2:-ok}" | aws s3 cp --quiet - "$out/$1"
  shutdown -h now
  exit 0
}
trap 'finish FAILED "host.sh failed at line $LINENO"' ERR
set -E

aws configure set default.s3.max_concurrent_requests 32
device=$(lsblk -dno NAME,MODEL | awk '/Instance Storage/ { print "/dev/" $1; exit }')
[ -n "$device" ] || finish FAILED "no instance store"
mkfs.xfs -q -f "$device"
mkdir -p /data && mount -o noatime "$device" /data
mkdir -p /data/input /data/out /data/work /data/warehouse
aws s3 cp --quiet --recursive "s3://$BUCKET/$RUN/input" /data/input
tar -xzf /data/input/bundle.tar.gz -C /data/input
board=/data/input/bench/scoreboard
version=$(python3 -c "import json; print(json.load(open('$board/config.json'))['data']['version'])")
plan=$(python3 -c "import json; print(json.load(open('/data/input/meta.json'))['plan'])")
for archive in /data/input/arms/*/lakeserve-linux-aarch64.tar.gz; do
  tar -xzf "$archive" -C "$(dirname "$archive")"
done

# The tables: the same files every night, at the path their Iceberg metadata names.
data=s3://$BUCKET/data/$version
expected=/data/warehouse/FILES.txt
if [ "$plan" = smoke ]; then
  # Both smoke suites use only the two TPC-H databases. Check their files against the
  # same list as the nightly run, without copying ClickBench or TPC-DS to this host.
  aws s3 sync --quiet "$data/warehouse" /data/warehouse --exclude '*' \
    --include FILES.txt --include MANIFEST.json --include 'tpch_sf1/*' --include 'tpch_sf10/*'
  expected=/data/work/smoke-files.txt
  grep -E '^(MANIFEST\.json |tpch_sf(1|10)/)' /data/warehouse/FILES.txt > "$expected"
elif aws s3 ls "$data/warehouse/MANIFEST.json" > /dev/null 2>&1; then
  aws s3 sync --quiet "$data/warehouse" /data/warehouse
else
  apt-get update -q && DEBIAN_FRONTEND=noninteractive apt-get install -q -y python3-venv
  python3 -m venv /data/work/venv && /data/work/venv/bin/pip install -q duckdb
  tar -xzf /data/input/writer/lakeserve-linux-aarch64.tar.gz -C /data/input/writer
  /data/work/venv/bin/python "$board/seed.py" /data/input/writer/lakeserve /data/warehouse /data/work
  (cd /data/warehouse && find . -type f ! -name FILES.txt -printf '%P %s\n' | sort) > "$expected"
  aws s3 sync --quiet /data/warehouse "$data/warehouse" --exclude MANIFEST.json
  aws s3 cp --quiet /data/warehouse/MANIFEST.json "$data/warehouse/MANIFEST.json"
fi
(cd /data/warehouse && find . -type f ! -name FILES.txt -printf '%P %s\n' | sort | diff -q - "$expected") \
  || finish FAILED "the tables differ from those of data $version"

token=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 300')
imds() { curl -s -H "X-aws-ec2-metadata-token: $token" "http://169.254.169.254/latest/meta-data/$1"; }
python3 - > /data/out/host.json << EOF
import json, os
print(json.dumps({
    'instance_type': '$(imds instance-type)', 'instance_id': '$(imds instance-id)',
    'lifecycle': '$(imds instance-life-cycle)', 'image': '$(imds ami-id)', 'kernel': os.uname().release,
    'cores': os.cpu_count(), 'memory_gib': round(os.sysconf('SC_PAGE_SIZE') * os.sysconf('SC_PHYS_PAGES') / 2**30, 1),
    'transparent_hugepages': open('/sys/kernel/mm/transparent_hugepage/enabled').read().strip(),
    'data': json.load(open('/data/warehouse/MANIFEST.json'))['writer'], 'data_version': '$version'}))
EOF

arms=$(python3 -c "
import json
for label, arm in json.load(open('/data/input/meta.json'))['arms'].items():
    print(f'--arm {label}=/data/input/arms/{arm[\"binary\"]}/lakeserve', end=' ')")
# shellcheck disable=SC2086
python3 "$board/run.py" $arms --plan "$plan" --bench /data/input/bench --tpcds-queries /data/input/tpc-ds \
  --warehouse /data/warehouse --out /data/out > /data/out/run.log 2>&1
aws s3 cp --quiet --recursive /data/out "$out" --exclude 'scratch/*' --exclude 'logs/*'
if [ "$plan" = nightly ] && [ -d /data/input/arms/baseline ]; then
  # Follow up on a separate series of server starts. Never include these in the suite totals.
  # shellcheck disable=SC2086
  python3 "$board/diagnose.py" --completed "$out" $arms --warehouse /data/warehouse --out /data/out > /data/out/probes.log 2>&1
  aws s3 cp --quiet --recursive /data/out "$out" --exclude 'scratch/*' --exclude 'logs/*'
fi
finish DONE
