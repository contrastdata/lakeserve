#!/usr/bin/env bash
# The checks a change to the arrow-rs fork passes before it merges: formatting, the Parquet
# crate's lints and tests, and then the DataFusion fork's and Lakeserve's checks against it. Run
# from this repository's root, with the forks checked out at ../arrow-rs and ../datafusion.
#
# Usage: ci/check-arrow.sh   (CARGO_TARGET_DIR is honoured)
set -euo pipefail

step() { echo "== $(date -u +%H:%M:%S) $*"; }
lakeserve=$(pwd)

cd ../arrow-rs
step arrow-rs format
cargo fmt --all --check

step arrow-rs parquet lint
cargo clippy -p parquet --all-targets --all-features -- -D warnings

step arrow-rs parquet tests
cargo test -p parquet --all-features --lib

cd "$lakeserve"
ci/check-fork.sh
