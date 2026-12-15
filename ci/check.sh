#!/usr/bin/env bash
# The checks a change to Lakeserve passes before it merges: formatting, lints and tests of
# the whole workspace, against the fork commits that Cargo.toml pins. With LOCAL_FORKS=1 (as
# ci/check-fork.sh sets it), against the DataFusion and arrow-rs checkouts beside this repository
# instead, through ci/local-forks.toml.
#
# Usage: ci/check.sh   (CARGO_TARGET_DIR is honoured)
set -euo pipefail

step() { echo "== $(date -u +%H:%M:%S) $*"; }
forks=()
[ "${LOCAL_FORKS:-}" = 1 ] && forks=(--config ci/local-forks.toml)

step format
cargo +nightly fmt --all --check

if [[ ${GITHUB_EVENT_NAME:-} == workflow_dispatch ]]; then
  bash ci/isolated.sh
fi

step lint
cargo clippy ${forks[@]+"${forks[@]}"} --workspace --all-targets -- -D warnings

step test
# The block cache's page cache tests need a file system that reads without waiting, as XFS and
# ext4 do and tmpfs does not: they run in the target directory, and fail rather than skip here.
export TMPDIR="${CARGO_TARGET_DIR:-$PWD/target}/tmp" LAKESERVE_TEST_PAGE_CACHE=1
mkdir -p "$TMPDIR"
cargo test ${forks[@]+"${forks[@]}"} --workspace --no-fail-fast

step done
