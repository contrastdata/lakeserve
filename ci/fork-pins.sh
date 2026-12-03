#!/usr/bin/env bash
# Prints the fork commits that Cargo.lock resolves the DataFusion and arrow-rs pins of Cargo.toml
# to, one line per fork: NAME URL COMMIT (datafusion, then arrow-rs).
# Usage: ci/fork-pins.sh [CARGO_LOCK]   (default Cargo.lock)
set -euo pipefail
lock=${1:-Cargo.lock}
for pair in datafusion:datafusion arrow-rs:arrow; do
  name=${pair%%:*} crate=${pair#*:}
  source=$(awk -v crate="$crate" '
    $0 == "name = \"" crate "\"" { found = 1; next }
    found && /^source = / { print; exit }
    /^$/ { found = 0 }' "$lock")
  [[ $source =~ ^source\ =\ \"git\+([^?#\"]+)[^#]*#([0-9a-f]{40})\"$ ]] \
    || { echo "no git source for $crate in $lock" >&2; exit 1; }
  echo "$name ${BASH_REMATCH[1]} ${BASH_REMATCH[2]}"
done
