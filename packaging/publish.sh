#!/usr/bin/env bash
# Publishes one version's release files to s3://BUCKET/VERSION/, which
# https://lakeserve.contrastdb.com/VERSION/ serves, write-once: each key is created with
# If-None-Match: *, so S3 never replaces a file a published version holds. A key that already holds
# the same bytes (a rerun of the publish job on the same build artifacts) is left as it is; a key that
# holds other bytes fails the publication, since a correction is a new version. Each archive is
# checked against its .sha256 before anything is uploaded.
#
# Usage: BUCKET=<bucket> packaging/publish.sh VERSION FILE...   (AWS credentials that may write the
#        bucket; FILE is lakeserve-<target>.tar.gz or its .sha256)
set -euo pipefail

fail() {
  echo "::error::$*" >&2
  exit 1
}

[ -n "${BUCKET:-}" ] || fail "BUCKET names no bucket"
[ "$#" -ge 2 ] || fail "usage: packaging/publish.sh VERSION FILE..."
version=$1
shift

if command -v sha256sum > /dev/null; then
  sha256() { sha256sum "$1" | cut -d ' ' -f 1; }
else
  sha256() { shasum -a 256 "$1" | cut -d ' ' -f 1; }
fi

for file; do
  [ -f "$file" ] || fail "$file does not exist"
  case "$file" in
    *.tar.gz)
      [ -f "$file.sha256" ] || fail "$file has no .sha256"
      [ "$(sha256 "$file")" = "$(cut -d ' ' -f 1 < "$file.sha256")" ] || fail "$file does not match its .sha256"
      ;;
    *.tar.gz.sha256) ;;
    *) fail "$file is not a release archive or its .sha256" ;;
  esac
done

for file; do
  key=$version/$(basename "$file")
  case "$file" in
    *.sha256) type=text/plain ;;
    *) type=application/x-tar ;;
  esac
  checksum=$(openssl dgst -sha256 -binary "$file" | base64)
  if error=$(aws s3api put-object --bucket "$BUCKET" --key "$key" --body "$file" --if-none-match '*' \
    --checksum-algorithm SHA256 --checksum-sha256 "$checksum" --content-type "$type" 2>&1 > /dev/null); then
    echo "published s3://$BUCKET/$key"
    continue
  fi
  case "$error" in
    *PreconditionFailed*) ;;
    *) fail "uploading s3://$BUCKET/$key: $error" ;;
  esac
  existing=$(aws s3api head-object --bucket "$BUCKET" --key "$key" --checksum-mode ENABLED \
    --query ChecksumSHA256 --output text)
  [ "$existing" = "$checksum" ] \
    || fail "s3://$BUCKET/$key already holds other bytes; a published version is never replaced, so publish a new version"
  echo "already published s3://$BUCKET/$key"
done
