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
#
# Most of the time that a server takes to start after a reboot goes into reading its executable from
# the disk. So the Linux binaries have one codegen unit per crate and one copy of functions with the
# same code, and are linked twice, the second time with the code that queries run in one place
# (packaging/order-code/order-code.py). That needs lld, a C compiler, Python 3.10 or later with venv
# (PYTHON names another than python3), and the network for tpchgen-cli, DuckDB and the clients of
# Spark Connect and PostgreSQL.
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
if [[ $target = linux-* ]]; then
  export CARGO_PROFILE_FAST_RELEASE_CODEGEN_UNITS=1
  flags=(-C link-arg=-Wl,--icf=all -C "link-arg=-Wl,--reproduce=$stage/link.tar")
  if [ "$target" = linux-x86_64 ]; then
    # Rust's own lld is its default linker here.
    lld="$(rustc --print sysroot)/lib/rustlib/x86_64-unknown-linux-gnu/bin/rust-lld"
  else
    lld=lld
    flags+=(-C linker=clang -C link-arg=-fuse-ld=lld)
  fi
  cargo rustc --profile "$profile" -p lakeserve --bin lakeserve -- "${flags[@]}"
  mkdir "$stage/link"
  tar -xf "$stage/link.tar" -C "$stage/link" --strip-components=1
  "${PYTHON:-python3}" -m venv "$stage/venv"
  "$stage/venv/bin/pip" install --quiet duckdb==1.4.5 tpchgen-cli==4.0.0 pyspark-client==4.1.4 \
    'psycopg[binary]==3.3.11'
  "$stage/venv/bin/tpchgen-cli" parquet --scale-factor 0.1 --output-dir "$stage/tpch"
  "$stage/venv/bin/tpchgen-cli" parquet --scale-factor 1 --tables lineitem,orders --parts 10 \
    --output-dir "$stage/tpch/large"
  LLD=$lld "$stage/venv/bin/python" packaging/order-code/order-code.py \
    "$stage/link" "$stage/tpch" "$stage/lakeserve"
else
  cargo build --profile "$profile" -p lakeserve
  cp "${CARGO_TARGET_DIR:-target}/$profile/lakeserve" "$stage/"
fi
mkdir -p "$out"
archive=$out/lakeserve-$target.tar.gz
tar -czf "$archive" -C "$stage" lakeserve LICENSE NOTICE THIRD-PARTY-LICENSES.txt
if command -v sha256sum > /dev/null; then
  sha256sum "$archive" | cut -d ' ' -f 1 > "$archive.sha256"
else
  shasum -a 256 "$archive" | cut -d ' ' -f 1 > "$archive.sha256"
fi
echo "built $archive ($version)"
