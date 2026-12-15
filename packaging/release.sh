#!/usr/bin/env bash
# Builds the release binary of this host's target as OUT/lakeserve-<target>.tar.gz with its .sha256,
# the files packaging/install.sh downloads. The archive holds the binary and its license files
# (packaging/licenses.sh, which needs cargo-about). The Release workflow (.github/workflows/release.yml)
# runs it on each kind of host and publishes a version tag's builds with packaging/publish.sh.
#
# Usage: packaging/release.sh   (from the repository root; CARGO_TARGET_DIR is honoured).
#        OUT names another directory than `dist`, and
#        PROFILE another Cargo profile than `release`, such as `fast-release`, whose thin LTO fits
#        hosts with less memory.
set -euo pipefail

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) target=macos-aarch64 ;;
  Linux-aarch64) target=linux-aarch64 ;;
  Linux-x86_64) target=linux-x86_64 ;;
  *) echo "no release target for $(uname -s) on $(uname -m)" >&2; exit 1 ;;
esac
version=$(cargo metadata --no-deps --format-version 1 \
  | python3 -c 'import json, sys; print(next(p["version"] for p in json.load(sys.stdin)["packages"] if p["name"] == "lakeserve"))')
out=${OUT:-dist}
profile=${PROFILE:-release}

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
# Before the build, so that a host without cargo-about fails at once.
packaging/licenses.sh "$stage"
cargo build --profile "$profile" -p lakeserve
cp "${CARGO_TARGET_DIR:-target}/$profile/lakeserve" "$stage/"
mkdir -p "$out"
archive=$out/lakeserve-$target.tar.gz
tar -czf "$archive" -C "$stage" lakeserve LICENSE NOTICE THIRD-PARTY-LICENSES.txt
if command -v sha256sum > /dev/null; then
  sha256sum "$archive" | cut -d ' ' -f 1 > "$archive.sha256"
else
  shasum -a 256 "$archive" | cut -d ' ' -f 1 > "$archive.sha256"
fi
echo "built $archive ($version)"

# This temporary benchmark branch compares b4062c7d with the proposed Bloom
# delta on the same base. Both builds use the same checkout and release settings.
test "$target" = linux-aarch64
test "$(git write-tree --prefix=crates/)" = 49b0103fc775d3a64a1921581c5c57982f8b3445
base="$out/baseline-lakeserve-$target.tar.gz"
mv "$archive" "$base"
mv "$archive.sha256" "$base.sha256"
git apply --index bench/scoreboard/remote-bloom.patch
test "$(git write-tree --prefix=crates/)" = 7485788600d8f5d2794357fbb6081b3afa465ec3
cargo build --profile "$profile" -p lakeserve
binary="${CARGO_TARGET_DIR:-target}/$profile/lakeserve"
if cmp -s "$stage/lakeserve" "$binary"; then
  echo 'Expected distinct executables' >&2
  exit 1
fi
echo 'Binary hashes, main then main with the Bloom change'
sha256sum "$stage/lakeserve" "$binary"
cp "$binary" "$stage/lakeserve"
tar -czf "$archive" -C "$stage" lakeserve LICENSE NOTICE THIRD-PARTY-LICENSES.txt
sha256sum "$archive" | cut -d ' ' -f 1 > "$archive.sha256"
