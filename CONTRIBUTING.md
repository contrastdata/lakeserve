# Contributing to Lakeserve

Bug reports and pull requests are welcome. For a large change, open an
[issue](https://github.com/contrastdata/lakeserve/issues) first so we can agree on the design.
Report security problems privately, as described in [SECURITY.md](SECURITY.md).
Everyone taking part follows the [code of conduct](CODE_OF_CONDUCT.md); questions go to
[support@contrastdb.com](mailto:support@contrastdb.com).

New to the code? Start with the [code map](docs/architecture.md).

## Building

You need Rust (rustup installs the toolchain pinned in `rust-toolchain.toml`), a C/C++ compiler,
CMake and protoc.

```sh
git clone https://github.com/contrastdata/lakeserve.git
cd lakeserve
cargo build --release -p lakeserve
./target/release/lakeserve start
```

Releases publish a container image (see [deploying](docs/deploying.md#container-image)). To build
one from source:

```sh
docker build -f packaging/Dockerfile -t lakeserve .
```

Lakeserve builds against its own forks of
[DataFusion](https://github.com/contrastdata/contrast-datafusion) and
[arrow-rs](https://github.com/contrastdata/contrast-arrow-rs), at the tags pinned in `Cargo.toml`. To
use local checkouts of the forks next to this repository, add `--config ci/local-forks.toml` to
any Cargo command.

## Checks

Run `ci/check.sh` before opening a pull request. CI runs the same script. It runs:

```sh
cargo +nightly fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

It needs the nightly rustfmt and a target directory on a regular file system such as ext4 or XFS
(not tmpfs). The workspace lints deny `unwrap`, `expect`, `panic!`, `todo!` and `dbg!`.

## Pull requests

- Fill in the parts of the pull request template that apply. For planning or execution changes,
  say whether the change applies on one node, a cluster or both (see
  [docs/cluster.md](docs/cluster.md)). For performance changes, include before and after numbers.
- A change that also needs a fork change takes two pull requests: one to the `lakeserve` branch
  of [contrastdata/contrast-datafusion](https://github.com/contrastdata/contrast-datafusion) or
  [contrastdata/contrast-arrow-rs](https://github.com/contrastdata/contrast-arrow-rs), and one here that moves the
  pin in `Cargo.toml` to a new tag of the fork, `contrast-<upstream version>-<n>` with the next
  n, which a maintainer creates on the merged commit.
- A maintainer can measure a pull request's performance against `main` by adding the label
  `can be tested`: the scoreboard then comments its table on the pull request
  ([bench/scoreboard](bench/scoreboard/README.md#pull-requests)). Each new commit needs the label
  again.
- Pull requests are squash-merged.

## License

Lakeserve is licensed under [Apache-2.0](LICENSE). Under section 5 of the license, your
contributions are under the same license. There is no separate contributor agreement. Only
contribute code you have the right to license this way. Code copied from another project keeps
its license header, names its source in a comment, and gets an entry in [NOTICE](NOTICE).
