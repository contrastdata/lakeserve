#!/usr/bin/env bash
# Run only on the temporary validation branch, with the benchmark binaries in a private directory.
set -euo pipefail
test "${GITHUB_EVENT_NAME:-}" = workflow_dispatch
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
export R="$scratch" CARGO_TARGET_DIR="$scratch/target" CARGO_PROFILE_FAST_RELEASE_LTO=false
export CARGO_PROFILE_FAST_RELEASE_OPT_LEVEL=2 CARGO_PROFILE_FAST_RELEASE_INCREMENTAL=false
export TMPDIR="$R/tmp" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
mkdir -p "$R/ev" "$R/tmp" "$R/logs"
cat ci/remote-versions
lscpu | head -25
df -h .
git archive HEAD | tar -x -C "$scratch"
(
  cd "$scratch"
  cp ci/remote/*.py bench/
  git apply -R ci/remote.patch
  cargo build -q --locked --profile fast-release -p lakeserve
  cp target/fast-release/lakeserve base
  echo 'Base ready'
  git apply ci/remote.patch
  cargo build -q --locked --profile fast-release -p lakeserve
  cp target/fast-release/lakeserve cand
  echo 'Candidate ready'
  sha256sum base cand
  df -h .
  python3 -m pip install --target "$scratch/lib" --quiet aiohttp==3.14.5 duckdb==2.0.1
  export PYTHONPATH="$scratch/lib"
  bash ci/remote/hosted.sh
)
