#!/usr/bin/env bash
# Puts the license files that go with a lakeserve binary into DIR: LICENSE, NOTICE and
# THIRD-PARTY-LICENSES.txt, the licenses of the crates the binary links, which cargo-about writes
# from Cargo.lock with about.toml. packaging/release.sh adds them to each archive and
# packaging/Dockerfile to the image.
#
# Usage: packaging/licenses.sh DIR   (from the repository root; needs cargo-about:
#        cargo install --locked --features cli cargo-about@0.9.3)
set -euo pipefail

dir=$1
if ! cargo about --version > /dev/null 2>&1; then
  echo "packaging/licenses.sh needs cargo-about: cargo install --locked --features cli cargo-about@0.9.3" >&2
  exit 1
fi
mkdir -p "$dir"
cp LICENSE NOTICE "$dir/"
cargo about generate --locked --fail -m crates/lakeserve/Cargo.toml \
  -o "$dir/THIRD-PARTY-LICENSES.txt" packaging/third-party-licenses.hbs
