#!/usr/bin/env bash
# Checks packaging/publish.sh against a fake `aws` whose bucket is a directory and which, like S3,
# refuses a put-object with If-None-Match: * on a key that exists: a first publication creates every
# key, a rerun with the same files changes nothing and succeeds, and other bytes at a published key,
# a published key without a SHA-256 checksum, a refused upload, an archive that does not match its
# .sha256 or a missing .sha256 fail.
#
# Usage: packaging/test-publish.sh   (from the repository root)
set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/bin" "$work/bucket" "$work/dist"

cat > "$work/bin/aws" << 'EOF'
#!/usr/bin/env bash
set -euo pipefail
[ "$1 $2" = "s3api put-object" ] || [ "$1 $2" = "s3api head-object" ] || { echo "fake aws: unexpected $*" >&2; exit 2; }
command=$2
shift 2
key= body= if_none_match= checksum= query= checksum_mode=
while [ "$#" -gt 0 ]; do
  case "$1" in
    --key) key=$2; shift ;;
    --body) body=$2; shift ;;
    --if-none-match) if_none_match=$2; shift ;;
    --checksum-sha256) checksum=$2; shift ;;
    --query) query=$2; shift ;;
    --checksum-mode) checksum_mode=$2; shift ;;
    --bucket | --checksum-algorithm | --content-type | --output) shift ;;
    *) echo "fake aws: unexpected argument $1" >&2; exit 2 ;;
  esac
  shift
done
object=$FAKE_BUCKET/$key
echo "$command $key" >> "$FAKE_BUCKET.log"
if [ "$command" = head-object ]; then
  [ "$query" = ChecksumSHA256 ] || { echo "fake aws: unexpected query $query" >&2; exit 2; }
  [ "$checksum_mode" = ENABLED ] || { echo "fake aws: head-object without --checksum-mode ENABLED" >&2; exit 2; }
  [ -f "$object" ] || { echo "An error occurred (404) when calling the HeadObject operation: Not Found" >&2; exit 254; }
  cat "$object.checksum" 2> /dev/null || echo None
  exit 0
fi
[ "$if_none_match" = '*' ] || { echo "fake aws: put-object without --if-none-match '*'" >&2; exit 2; }
if [ -n "${FAKE_DENY:-}" ]; then
  echo "An error occurred (AccessDenied) when calling the PutObject operation: Access Denied" >&2
  exit 254
fi
if [ -f "$object" ]; then
  echo "An error occurred (PreconditionFailed) when calling the PutObject operation: At least one of the pre-conditions you specified did not hold" >&2
  exit 254
fi
[ "$checksum" = "$(openssl dgst -sha256 -binary "$body" | base64)" ] || { echo "An error occurred (BadDigest)" >&2; exit 254; }
mkdir -p "$(dirname "$object")"
cp "$body" "$object"
echo "$checksum" > "$object.checksum"
EOF
chmod +x "$work/bin/aws"
export PATH="$work/bin:$PATH" BUCKET=releases FAKE_BUCKET="$work/bucket"

fail() {
  echo "test-publish failed: $*" >&2
  exit 1
}

build() {
  for target in linux-aarch64 macos-aarch64; do
    printf '%s %s' "$target" "$1" > "$work/dist/lakeserve-$target.tar.gz"
    sha256sum "$work/dist/lakeserve-$target.tar.gz" | cut -d ' ' -f 1 > "$work/dist/lakeserve-$target.tar.gz.sha256"
  done
}
files() { echo "$work"/dist/lakeserve-*; }
publish() { packaging/publish.sh 1.2.3 $(files) > "$work/out" 2>&1; }

build first
publish || fail "a first publication failed: $(cat "$work/out")"
for file in $(files); do
  cmp -s "$file" "$work/bucket/1.2.3/$(basename "$file")" || fail "$(basename "$file") was not published"
done

publish || fail "a rerun with the same files failed: $(cat "$work/out")"
[ "$(grep -c '^already published' "$work/out")" = 4 ] || fail "a rerun did not find every file published: $(cat "$work/out")"

build second
! publish || fail "other bytes at a published version were accepted"
grep -q "1.2.3/lakeserve-linux-aarch64.tar.gz already holds other bytes" "$work/out" || fail "the refusal does not name the key: $(cat "$work/out")"
grep -q 'linux-aarch64 first' "$work/bucket/1.2.3/lakeserve-linux-aarch64.tar.gz" || fail "a published file was replaced"

: > "$work/bucket.log"
echo tampered >> "$work/dist/lakeserve-linux-aarch64.tar.gz"
! packaging/publish.sh 1.2.4 $(files) > "$work/out" 2>&1 || fail "an archive that does not match its .sha256 was published"
[ ! -s "$work/bucket.log" ] || fail "files were uploaded before every archive was checked"

build third
mkdir -p "$work/bucket/1.2.6"
cp "$work/dist/lakeserve-linux-aarch64.tar.gz" "$work/bucket/1.2.6/"
! packaging/publish.sh 1.2.6 $(files) > "$work/out" 2>&1 || fail "a published key without a SHA-256 checksum was taken for the same bytes"
grep -q "1.2.6/lakeserve-linux-aarch64.tar.gz already holds other bytes" "$work/out" || fail "the refusal does not name the key: $(cat "$work/out")"

! FAKE_DENY=1 packaging/publish.sh 1.2.7 $(files) > "$work/out" 2>&1 || fail "a refused upload passed"
grep -q "uploading s3://releases/1.2.7/.*AccessDenied" "$work/out" || fail "a refused upload does not say why: $(cat "$work/out")"

: > "$work/bucket.log"
rm "$work/dist/lakeserve-macos-aarch64.tar.gz.sha256"
! packaging/publish.sh 1.2.5 $(files) > "$work/out" 2>&1 || fail "an archive without its .sha256 was published"
[ ! -s "$work/bucket.log" ] || fail "files were uploaded before every archive was checked"

echo "test-publish passed"
