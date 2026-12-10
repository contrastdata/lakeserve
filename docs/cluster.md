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

## Placement under load

A stage whose scans are split between workers is placed when its query starts: each 64 MiB file
range goes to the worker that rendezvous hashing prefers for it, which caches it, within
`lakeserve.distributed.fanout_load_bound` of the worker's share of the stage. Every worker reports
to its coordinators, about once a second, how busy its CPU has been over the last two seconds or so,
the host's or, under a cgroup quota, the quota's (`worker/cpu.rs`). Where the kernel counts how
long runnable tasks wait for a CPU (`/proc/schedstat`), a worker also reports its CPU's demand: the
busy share plus the tasks that waited, per core, as the load average counts them (under a quota,
its own threads' waits, throttled ones too, per core of the quota). It is about the busy share until the CPU saturates
and goes on beyond it, so that under load, with the median worker near saturation, a worker that
another program keeps busy still leads it: Lakeserve's threads wait behind that program's. Other
processes' waits count only as far as Lakeserve's threads wait alike, so that a niced or
low-weight job, which yields to them, does not. Leads are of the demand when every worker reports
one, and of the busy share otherwise. With
`lakeserve.distributed.fanout_load_aware`, a worker whose CPU has stayed much busier than the
workers' median sheds (`shedding.rs`): whatever keeps it busy, it takes three quarters, half or a
quarter of its share, until its lead has stayed well below that for 10 seconds, longer if it sheds
again soon after. Weighted rendezvous hashing makes it give up the same ranges whatever the query,
each to the worker next in that range's ranking, so its cache moves to one other worker per range
and comes back when it recovers. The other workers take shed ranges only within their own bound;
what they have no room for stays with its owner. Stages too small to shed a few ranges of, and
stages that write, are placed by cores. Single-worker queries go by counts of running work,
which already hold Lakeserve's own work on a worker; with `lakeserve.distributed.single_load_aware`
they count a shedding worker as its share of its cores only when its own process would not lead the
median by a step, that is when something the counts do not see, as another program, keeps it busy. Placement never changes
once a stage starts: load that arrives later is not seen. `lakeserve_fanout_placed_bytes_total` and
`lakeserve_fanout_stages_total` show how often load moved ranges, and the coordinator logs each
change of a worker's share.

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
that one process keeps to itself makes workers run the query differently. Its memory grants are
the exception: `memory_grant` is what the process that holds it admitted the query with, and
`worker_grant` is sent to each worker as that worker's `memory_grant` (`encode_policy`).

## Memory admission

The coordinator admits each query on memory once, in `execute_at_priority`
(`lakeserve-distributed/src/runner/admission`), before it is placed, against the memory of every
process the query will run in. Admission reads processes through its `Sites`: `LocalSites` for a
single node, `ClusterSites` for the coordinator's own pool and its workers' last reports. A plan's
need is kept under keys that include where it runs (local, one worker or fanned out), as the most
it held here and on the worker that held the most.

- A query that runs on the coordinator takes its need of the coordinator's memory. One that fans
  out takes its worker need of every worker that reports its memory, and one that runs on one
  worker takes it of the worker with the most free; `Cluster::start_single` then prefers, in their
  ranking, the workers whose reported free memory holds the grant.
- `GatherExec` sends each worker the grant with its `StartTask` and notes the workers it reached
  (`Cluster::grant_sent`). The worker registers it with the query's pool (`worker/grants.rs`)
  under an id of its own, since two coordinators number their grants alike, and tells each
  coordinator only of the grants of its own queries.
- Each worker's heartbeat (`WorkerRouting.memory`, `worker/routing.rs`) reports its free memory,
  room, budget, floor, the grants it holds and the grants that ended since its last report
  with what their queries held, to each coordinator that sent it a grant. A heartbeat carries the
  cached builds whole too, so one goes out for memory alone at most every 100 ms: once a grant
  starts or ends or free memory moves by a 64th of the budget, and at least every second.
- A grant counts against a worker until the worker's report shows it. A worker that does not
  report memory, or whose report is older than three seconds, is not waited for, and what queries
  were to take of it stays to take until it reports again. What queries were to take of a worker
  that left is forgotten.
- A query's need is kept once it ended here and on every worker it reached (that reports its
  memory or registered a budget), or a minute after it ended with what reported by then. A query
  whose output did not end and that did not fail for want of memory is not kept.
- A run again after a lost worker holds the same grants; what its first run held here no longer
  counts. A run again after running out of memory is granted what the plan needs once the failed
  run is kept, here and on the workers.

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
