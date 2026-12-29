#!/usr/bin/env bash
# Records the profile that a profile-guided build of lakeserve uses, as DIR/merged.profdata: builds
# an instrumented binary with the profile PROFILE and runs packaging/pgo-train.py on it.
#
# Usage: packaging/pgo-profile.sh DIR   (from the repository root; needs rustup, python3 with venv)
#
# The build that uses the profile must be given the same target (`--target`) and Cargo profile:
# Rust's symbols, which the profile names, hash both. With `--target`, RUSTFLAGS leave build
# scripts and procedural macros alone.
set -euo pipefail

dir=$1
profile=${PROFILE:-fast-release}
triple=$(rustc -vV | sed -n 's/^host: //p')
target=${CARGO_TARGET_DIR:-target}/profile-generate
mkdir -p "$dir/raw"

rustup component add llvm-tools
profdata=$(rustc --print sysroot)/lib/rustlib/$triple/bin/llvm-profdata

flags="-Cprofile-generate=$dir/raw"
# The code of the instrumented binary is larger than a call reaches on ARM. lld puts stubs in its
# midst for that, GNU ld, Rust's default there, does not.
[ "$(uname -m)" != aarch64 ] || flags+=" -Clink-arg=-fuse-ld=lld"
RUSTFLAGS=$flags CARGO_TARGET_DIR=$target \
  cargo build --profile "$profile" --target "$triple" -p lakeserve
mv "$target/$triple/$profile/lakeserve" "$dir/lakeserve"
# Hosted runners have no room for two such builds.
rm -rf "$target"

python3 -m venv "$dir/venv"
"$dir/venv/bin/pip" install --quiet tpchgen-cli==4.0.0
for scale in 1 0.05; do
  "$dir/venv/bin/tpchgen-cli" parquet --scale-factor "$scale" --output-dir "$dir/sf$scale"
done
# Large tables for the operators, small ones for planning and the start of a query.
python3 packaging/pgo-train.py "$dir/lakeserve" "$dir/sf1" 5
python3 packaging/pgo-train.py "$dir/lakeserve" "$dir/sf0.05" 30

ls -l "$dir/raw"
"$profdata" merge -o "$dir/merged.profdata" "$dir/raw"
"$profdata" show "$dir/merged.profdata" | head -20
rm -rf "$dir/raw" "$dir/lakeserve" "$dir"/sf*
