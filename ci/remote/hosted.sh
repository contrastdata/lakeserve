set -euo pipefail
echo "Warehouse and layouts"
python3 bench/seed.py mini partial tiny adjacent dense tails sparse singlekey big widekey medium uneven off shorts mostly wrinkles longtails
python3 bench/layout.py
export SIDES=base,cand PRIME=1
function compare_remote_filters() {
  name=$1
  shift
  echo "$(date -u +%T)" "$name"
  python3 bench/run.py "$name" "$@" > "$R/logs/$name" 2>&1 || {
    tail -20 "$R/logs/$name"
    grep -hE 'ERROR|^error:' "$R/logs/$name"-*.log | tail -12 || true
    exit 1
  }
  python3 bench/report.py "$name"
  echo "DATA-$name"
  gzip -c "$R/ev/$name.jsonl" | base64 -w 3000
  echo "END-$name"
}
lookups='sparse:miss,sparse:hit60,tails:miss,tails:hit,partial:tail,partial:text_miss,medium:miss,medium:hit,tiny:miss,tiny:hit,dense:miss,dense:hit60,mini:both_miss,off:miss'
warm='sparse:miss,sparse:hit60,sparse:hit,sparse:eight,sparse:limit,tails:miss,tails:hit,tails:text_miss,tails:eight_hit,tails:tail,partial:tail,partial:text_miss,partial:both,partial:hit,medium:miss,medium:hit,medium:hit60,tiny:miss,tiny:hit,tiny:text_miss,shorts:limit,shorts:hit,dense:miss,dense:hit60,dense:hit,dense:eight,mini:both_miss,uneven:hit60,uneven:miss,uneven:hit,mostly:hit60,mostly:hit90,off:miss,off:hit'
compare_remote_filters cold 4 4 "$lookups" local,fanout on _
WARM=1 compare_remote_filters warm 4 10 "$warm" local,fanout on _
WARM=1 compare_remote_filters defaults 4 8 "$warm" local,cluster default _
WARM=1 compare_remote_filters nodisk 3 6 'partial:miss,partial:tail,tiny:hit,medium:miss,mini:hit,mini:eight,off:miss' local,fanout off _
DELAY=1 compare_remote_filters fast 3 3 'sparse:miss,tails:miss,medium:hit,medium:miss,partial:tail,dense:hit60' fanout on _
DELAY=30 compare_remote_filters slow 3 3 'sparse:miss,tails:miss,medium:hit,medium:miss,partial:tail,dense:hit60' fanout on _
SLOTS=8 compare_remote_filters narrow 3 3 'sparse:miss,tails:miss,mostly:hit60,tails:tail' fanout on _
