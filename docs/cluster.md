# One node and a cluster

A plan may run whole in one process, whole on one worker, split into stages over several workers,
or partly on the coordinator above the stages it gathers. An optimization written for one of these
is easily lost in the others, because it reads the planning process's cores or memory, or lives
in one of several hand-kept lists. Put each change where this page says, so it applies wherever
the plan runs.

## Placement and topology

- `lakeserve_common_datafusion::session::topology` defines:
  - `Topology`: the planning process, the deployment and the workers' resources.
  - `PlacementClass`: `Local`, `SingleWorker`, `FanOut { workers }`.
  - `Role` and `Site`: what one piece of a plan has where it runs.

  Planning reads these, not `std::thread::available_parallelism` or the planning process's memory
  pool. Clippy refuses both (`clippy.toml`). Code that must read this process's resources says
  why with `#[expect(clippy::disallowed_methods, reason = "...")]`.
- `JobRunner::classify` predicts where a plan runs. `planner::kept_here` holds the reasons a plan
  stays whole on the coordinator by design: no workers, scoped credentials, a small write, no table
  files. Placement and classification share it, so a query the coordinator answers itself is
  planned and placed that way.

## Operator portability

`lakeserve-distributed/src/planner/portability.rs` has one entry per physical operator, recording:

- how the operator runs in a stage split between workers
- its effects
- whether two processes running it over the same rows return the same rows
- whether it computes

A new operator needs an entry; the coverage test there fails, naming it, until it has one. A
subtree that every worker of a stage runs whole must be repeatable.

## Preparation steps

`lakeserve-distributed/src/prepare.rs` lists, in order, the steps a piece of a plan goes through
before it runs (scans in parts, spilling joins, ...). For each step and `Role` it records whether
the step applies, and why not when it does not. Add a new step there, not to one role's code path.

## Query policy

`lakeserve_common_datafusion::session::policy::QueryPolicy` (memory retry, priority, analysis)
goes to the workers with every task, along with the session's options and the task's role. Policy
that one process keeps to itself makes workers run the query differently.

## Seeing where a query ran

On a coordinator with workers, `EXPLAIN` starts its distributed plan with a `Placement:` line. It
shows the class, the operators left on the coordinator beyond gathering and finishing rows, the
dynamic filters the scans lost, or why the query runs whole on the coordinator.
`lakeserve_query_placements_total` and `lakeserve_stripped_dynamic_filters_total` count the same
things.

## Measuring both

`bench/modes` runs a base and a candidate binary in one process, on a coordinator with two
workers, and with every plan fanned out: `plans.py` for plans that must not change, `run.py` and
`compare.py` for time, with `small.json` for the short queries whose latency matters on their own.
Measure with reuse off (`--env LAKESERVE_MEMORY__REUSE_FRACTION=0`) as well as at the defaults:
reuse can hide a change in how a query runs.
