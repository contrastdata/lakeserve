#!/bin/sh
# Installs Lakeserve for the current user, the way ClickHouse's installer does:
#
#   curl -fsSL https://lakeserve.contrastdb.com | sh
#
# Downloads the latest build for this host (macOS on Apple silicon, Linux on x86-64 or ARM64),
# checks its SHA-256, and puts `lakeserve` in ~/.local/bin (LAKESERVE_BIN). LAKESERVE_DOWNLOAD
# names another download location, LAKESERVE_VERSION a version other than the latest.
set -eu

base=${LAKESERVE_DOWNLOAD:-https://lakeserve.contrastdb.com}
version=${LAKESERVE_VERSION:-latest}
bin=${LAKESERVE_BIN:-$HOME/.local/bin}

case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) target=macos-aarch64 ;;
  Linux-aarch64 | Linux-arm64) target=linux-aarch64 ;;
  Linux-x86_64 | Linux-amd64) target=linux-x86_64 ;;
  *)
    echo "Lakeserve has no build for $(uname -s) on $(uname -m)" >&2
    exit 1
    ;;
esac

# The Linux builds need glibc 2.34 or later, as Amazon Linux 2023, RHEL 9, Debian 12 and
# Ubuntu 22.04 have, and not musl. A host that reports no glibc version is left to try.
if [ "$(uname -s)" = Linux ]; then
  if ls /lib/ld-musl-* > /dev/null 2>&1; then
    echo "Lakeserve's Linux builds need glibc, and this host uses musl." >&2
    echo "Run the container image instead, or build from source: https://github.com/contrastdata/lakeserve" >&2
    exit 1
  fi
  glibc=$(getconf GNU_LIBC_VERSION 2> /dev/null | cut -d ' ' -f 2 || true)
  major=${glibc%%.*}
  minor=${glibc#*.}
  minor=${minor%%.*}
  case "$major$minor" in
    '' | *[!0-9]*) ;;
    *)
      if [ "$major" -lt 2 ] || { [ "$major" -eq 2 ] && [ "$minor" -lt 34 ]; }; then
        echo "Lakeserve needs glibc 2.34 or later, and this host has $glibc." >&2
        echo "Run the container image instead, or build from source: https://github.com/contrastdata/lakeserve" >&2
        exit 1
      fi
      ;;
  esac
fi

if command -v sha256sum > /dev/null; then
  sha256() { sha256sum "$1" | cut -d ' ' -f 1; }
else
  sha256() { shasum -a 256 "$1" | cut -d ' ' -f 1; }
fi

tmp=$(mktemp -d)
staging=
trap 'rm -rf "$tmp" ${staging:+"$staging"}' EXIT
archive=lakeserve-$target.tar.gz
echo "Downloading $base/$version/$archive"
curl -fsSL "$base/$version/$archive" -o "$tmp/$archive"
curl -fsSL "$base/$version/$archive.sha256" -o "$tmp/$archive.sha256"
if [ "$(sha256 "$tmp/$archive")" != "$(cut -d ' ' -f 1 < "$tmp/$archive.sha256")" ]; then
  echo "the download's SHA-256 does not match; nothing was installed" >&2
  exit 1
fi
tar -xzf "$tmp/$archive" -C "$tmp"
mkdir -p "$bin"
if [ -d "$bin/lakeserve" ]; then
  echo "the installation path $bin/lakeserve is a directory; nothing was installed" >&2
  exit 1
fi
staging=$(mktemp -d "$bin/.lakeserve.XXXXXX")
mv "$tmp/lakeserve" "$staging/lakeserve"
chmod 755 "$staging/lakeserve"
if ! installed_version=$("$staging/lakeserve" --version); then
  echo "the downloaded Lakeserve binary could not run; nothing was installed" >&2
  exit 1
fi
mv -f "$staging/lakeserve" "$bin/lakeserve"

echo
echo "Installed $installed_version in $bin"
case ":$PATH:" in
  *":$bin:"*) ;;
  *) echo "Add $bin to your PATH, for example: echo 'export PATH=\"$bin:\$PATH\"' >> ~/.profile" ;;
esac
echo
echo "Run it:                 lakeserve start      (web UI at http://127.0.0.1:15080)"
echo "Or run it at every login: lakeserve install"
echo "Query it from a shell:  lakeserve client"
echo "Or query files without a server: lakeserve local -q \"SELECT * FROM 'data.parquet'\""
