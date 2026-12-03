#!/usr/bin/env bash
# The checks a change to the DataFusion fork passes before it merges: formatting, the tests of the
# crates Lakeserve changes, the plan serialization tests, every SQL logic test, and then
# Lakeserve's own checks against the new fork. Run from this repository's root, with the fork
# checked out at ../datafusion.
#
# Usage: ci/check-fork.sh   (CARGO_TARGET_DIR is honoured)
set -euo pipefail

step() { echo "== $(date -u +%H:%M:%S) $*"; }
lakeserve=$(pwd)

cd ../datafusion
step fork format
cargo fmt --all --check

step fork tests
cargo test --lib \
  -p datafusion-common -p datafusion-expr -p datafusion-optimizer \
  -p datafusion-physical-expr -p datafusion-physical-plan -p datafusion-physical-optimizer \
  -p datafusion-datasource -p datafusion-datasource-parquet -p datafusion-execution

step fork plan serialization tests
cargo test -p datafusion-proto

step fork sql logic tests
cargo test -p datafusion-sqllogictest --test sqllogictests

cd "$lakeserve"
LOCAL_FORKS=1 ci/check.sh
