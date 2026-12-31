#!/bin/bash
# Starts MinIO on 127.0.0.1:9100; DELAY (ms), if set, holds back each packet that it sends, as a store across a network would
set -euo pipefail
C=$PWD/.context; mkdir -p $C/minio ~/share/minio-data; cd $C/minio
printf '%s\n' AWS_ACCESS_KEY_ID=benchbench AWS_SECRET_ACCESS_KEY=benchbench AWS_REGION=us-east-1 AWS_ENDPOINT=http://127.0.0.1:9100 AWS_ALLOW_HTTP=true > env
MINIO_ROOT_USER=benchbench MINIO_ROOT_PASSWORD=benchbench MINIO_PROMETHEUS_AUTH_TYPE=public MINIO_BROWSER=off MINIO_UPDATE=off MINIO_CALLHOME_ENABLE=off \
  setsid nohup ~/share/minio server --address 127.0.0.1:9100 ~/share/minio-data > minio.log 2>&1 < /dev/null &
echo $! > pid
for _ in $(seq 60); do curl -fs http://127.0.0.1:9100/minio/health/live && break; sleep .5; done
curl -fs http://127.0.0.1:9100/minio/health/live
if [ -n "${DELAY:-}" ]; then
  sudo modprobe sch_netem || { sudo apt-get update -q; sudo apt-get install -yq "linux-modules-extra-$(uname -r)"; sudo modprobe sch_netem; }
  sudo tc qdisc add dev lo root handle 1: prio bands 4 priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1
  sudo tc qdisc add dev lo parent 1:4 handle 40: netem delay "${DELAY}ms" limit 1000000
  sudo tc filter add dev lo parent 1: protocol ip prio 1 u32 match ip sport 9100 0xffff flowid 1:4
fi
for _ in 1 2 3; do curl -s -o /dev/null -w 'object store answers in %{time_total} s (connect %{time_connect})\n' http://127.0.0.1:9100/minio/health/live; done
