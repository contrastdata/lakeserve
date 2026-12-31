# Releasing

A release is a tag `vX.Y.Z` on `main`. The [Release workflow](../.github/workflows/release.yml)
builds and publishes it. Nothing is built by hand.

## Release contents

| Part | Where it comes from |
|---|---|
| `lakeserve-<target>.tar.gz` and its `.sha256` for macOS on Apple silicon, Linux on x86-64 and Linux on ARM64 | `packaging/release.sh`, run by the workflow on a host of each kind. Each archive holds the binary, `LICENSE`, `NOTICE` and `THIRD-PARTY-LICENSES.txt`. |
| The files `packaging/install.sh` downloads, and a GitHub release | `packaging/publish.sh`, for a version tag. A version's files are write-once. |
| A record of which workflow run built each archive | The workflow's attestation step, once the repository is public. Verify a download with `gh attestation verify lakeserve-<target>.tar.gz --repo contrastdata/lakeserve`. |
| The container image `ghcr.io/contrastdata/lakeserve` for linux/amd64 and linux/arm64 | The workflow's `image` job, built from the two Linux archives with `packaging/Dockerfile.release` after they are published. It pushes the version tag, and moves `MAJOR.MINOR` and `latest` when the release is the newest stable one of its line or overall. |

The Linux binaries are built on Amazon Linux 2023, so they need glibc 2.34 or later. Every
workflow run, including on pull requests, builds the image and checks that it serves queries
(`packaging/smoke-test-image.sh`). Only a version tag pushes it.

A release's source is the tag, plus `Cargo.lock`, the toolchain in `rust-toolchain.toml`, and the
DataFusion and arrow-rs fork commits pinned in `Cargo.toml`.

## Version numbers

The binary and every crate share one version, set in `[workspace.package]` of `Cargo.toml`. The
workflow refuses a tag that does not match it. [docs/README.md](README.md#versions) says what a
version covers. Until 1.0, changes to Stable behaviour bump the second number. A release that
bumps only the third number contains only fixes.

## Before you tag

1. `ci/check.sh` passes on the commit: format, workspace Clippy and every test.
2. A Spark client works: run the README quick start with a current PySpark.
3. Upgrades work: stop a server of the previous release, start this one on the same data
   directory and catalog, and read its tables. List anything that does not carry over (for
   example, an emptied cache or a file that must be rewritten) in the changelog under
   "Before you upgrade".
4. `CHANGELOG.md` has the release's section with its date, covering every change to a Stable item.
5. The version in `Cargo.toml` is the release's, and `Cargo.lock` is updated to match
   (`cargo metadata` rewrites it).

## Tag and publish

1. Tag the commit `vX.Y.Z` and push the tag. The workflow builds the three archives, installs each
   with `packaging/install.sh`, checks that it serves queries and holds the license files, then
   publishes them and the image. The first push creates the `lakeserve` package in the
   organisation's packages as private. Make it public once in the package settings.
2. In each fork, tag the commit pinned in `Cargo.toml` as `lakeserve-vX.Y.Z` and push the tag.
   The release's source then keeps a name even if the `lakeserve` branch changes or is deleted.
3. To fix an earlier release, cut a branch `release-X.Y` from its tag and tag the fix there. Create
   such a branch only when you need one.

## AWS

The workflow publishes to the bucket behind `lakeserve.contrastdb.com` through a role that GitHub
Actions assumes with OIDC. [packaging/aws](../packaging/aws) has its policies as templates,
filled in with `envsubst` (`ACCOUNT_ID`, `REPOSITORY`, `BUCKET`, `DISTRIBUTION_ID`):

| Template | What it allows |
|---|---|
| `release-trust.json` | Only workflow runs for a `v*` tag of `REPOSITORY`. If the publishing jobs move into a GitHub environment, the subject becomes `repo:REPOSITORY:environment:NAME` and the trust must say so. |
| `release-policy.json` | Writing each version's six archive and checksum files once (`If-None-Match`, as `publish.sh` sends it) and reading them back; replacing only `index.html` and the files under `latest/`; and invalidating the distribution's cache for the installer. |

The workflow reads the role, the bucket and the distribution from the repository secrets
`LAKESERVE_RELEASE_ROLE`, `LAKESERVE_BUCKET` and `LAKESERVE_DISTRIBUTION`, and the region from the
variable `LAKESERVE_REGION` (default `us-east-1`).

To run `packaging/release.sh` on your own host, install `cargo-about`
(`cargo install --locked --features cli cargo-about@0.9.3`). On Linux it also needs `lld`, a C
compiler, `readelf` and Python 3.10 or later with `venv` (`PYTHON` names another than `python3`): the
script links the binary twice, the second time with the functions that usual queries call in one
place, so that a server on a host that just booted is ready before it has read the rest of its code.
`packaging/order-code/train.py` has those queries, and asks them of one server and of a cluster, as
the HTTP endpoint's, Spark's and PostgreSQL's clients do.
