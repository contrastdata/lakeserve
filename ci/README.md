# Continuous integration

Every change must pass `ci/check.sh` to merge. Run it from the repository root before you open a
pull request. It checks formatting, workspace lints (warnings as errors) and workspace tests,
against the DataFusion and arrow-rs fork commits pinned in `Cargo.toml`.

## Fork changes

A fork change reaches Lakeserve through a pull request that moves its pin in `Cargo.toml`. To
test it before then, check the forks out beside this repository and run:

- `ci/check-fork.sh`: the DataFusion fork's own tests and SQL logic tests
- `ci/check-arrow.sh`: the Parquet crate's lints and tests

Each then runs `ci/check.sh` against the local forks through `ci/local-forks.toml`.

`Cargo.toml` pins each fork at a tag, `contrast-<upstream version>-<n>`, on its `lakeserve` branch.
To move a pin, tag the fork's merged commit with the next n, point `Cargo.toml` at the tag and
let Cargo update `Cargo.lock`. `ci/fork-pins.sh` prints the commits `Cargo.lock` resolves the pins
to, which the nightly and scoreboard workflows read.

## GitHub

The `Check` workflow (`.github/workflows/check.yml`) runs `ci/check.sh` on every pull request and
every push to main, on a GitHub-hosted runner (`ubuntu-24.04-arm`) that restores the dependencies
main cached; only main saves the cache.

While the repository is private, setting the repository variable `CHECK_RUNNER` to `build-host`
runs the checks on a self-hosted runner labelled `lakeserve-build-host` instead, which keeps its
target directory between checks beside the runner's work directory. A public repository always
uses GitHub-hosted runners: a pull request from a fork could otherwise run its code on the
self-hosted runner.

## Benchmarks and the nightly checks

The benchmarks and the suites that check Lakeserve's answers against Spark are in
[bench](../bench/README.md). Every night the `Scoreboard` workflow
(`.github/workflows/scoreboard.yml`) measures main against the last release and the last main that
passed, on a host it starts for the run, and fails when main lost ground: see
[bench/scoreboard](../bench/scoreboard/README.md). The `Nightly` workflow
(`.github/workflows/nightly.yml`) runs `ci/nightly.sh` every night on a GitHub runner: a
`fast-release` build, then the validation suites of `bench/verify` against a server without
workers and against a local cluster of two (`ci/mini-cluster.sh`), with Spark as the reference.
The tables are TPC-H and TPC-DS at scale factor 1, which `ci/nightly-data.sh` writes into a local
Iceberg REST catalog (`ci/local-catalog.sh`); `CATALOG_ENV=ci/glue-catalog.env` runs the same
suites against an AWS Glue catalog instead (`WAREHOUSE` and `AWS_REGION` name it). A night that fails opens the issue
labelled `nightly`.
