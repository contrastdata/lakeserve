#!/bin/sh
set -eu

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/build" "$work/download/latest"

fail() {
  echo "test-install failed: $*" >&2
  cat "$work/out" >&2
  exit 1
}

build() {
  printf '#!/bin/sh\n%s\n' "$1" > "$work/build/lakeserve"
  for target in macos-aarch64 linux-aarch64 linux-x86_64; do
    archive="$work/download/latest/lakeserve-$target.tar.gz"
    tar -czf "$archive" -C "$work/build" lakeserve
    openssl dgst -sha256 -r "$archive" > "$archive.sha256"
  done
}

install() {
  LAKESERVE_DOWNLOAD="file://$work/download" LAKESERVE_VERSION=latest LAKESERVE_BIN="$work/bin" \
    packaging/install.sh > "$work/out" 2>&1
}

printf '#!/bin/sh\necho "lakeserve 1.0.0"\n' > "$work/bin/lakeserve"
chmod 755 "$work/bin/lakeserve"

build 'exit 1'
if install; then
  fail "the installer reported success for a binary that failed to start"
fi
[ "$("$work/bin/lakeserve" --version)" = "lakeserve 1.0.0" ] || fail "the working binary was replaced"
grep -q 'could not run' "$work/out" || fail "the installer did not explain the failure"
[ -z "$(find "$work/bin" -name '.lakeserve.*')" ] || fail "the failed install left a staging directory"

build 'echo "lakeserve 2.0.0"'
install || fail "the working upgrade failed"
[ "$("$work/bin/lakeserve" --version)" = "lakeserve 2.0.0" ] || fail "the new binary was not installed"
grep -q '^Installed lakeserve 2.0.0 in ' "$work/out" || fail "the success message omitted the version"
[ -z "$(find "$work/bin" -name '.lakeserve.*')" ] || fail "the successful install left a staging directory"

mv "$work/bin/lakeserve" "$work/previous"
mkdir "$work/bin/lakeserve"
if install; then
  fail "the installer reported success with a directory at the installation path"
fi
[ -z "$(ls -A "$work/bin/lakeserve")" ] || fail "a binary was installed inside the directory"

echo "install tests passed"
