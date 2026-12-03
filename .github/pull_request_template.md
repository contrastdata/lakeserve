## What and why

<!-- The change, and the problem it solves. -->

## Where it runs

<!-- For a change to planning or execution; see docs/cluster.md.
- Planning (which classes: one process, one worker, fanned out), a preparation step (`prepare.rs`),
  an operator (its `portability.rs` entry), or state of one process?
- On a cluster: the same as on one node, different by design (why), or not yet (the gap). -->

## Measured

<!-- For a performance change: `bench/modes` (`run.py`, `compare.py`) in one process and on the
cluster, with reuse off and at the defaults, `small.json` included; plans with `plans.py` for a
change that should plan nothing differently. The tables, and anything measured on separate hosts.
For a change of a default, or of what runs without being asked for: the scoreboard on the branch
(`gh workflow run scoreboard.yml --ref BRANCH`, see bench/scoreboard), whose table has every cell
and not only the one the change was made for; a loss it accepts goes into the ledger there. -->

## Tests

<!-- `ci/check.sh`: nightly rustfmt, workspace clippy `-D warnings`, `cargo test --workspace`. -->
