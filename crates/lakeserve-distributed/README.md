# lakeserve-distributed

Distributed execution. On a coordinator, this crate decides where each physical plan runs, cuts it
into stages, places the stages' tasks on workers, and gathers their output into the part of the
plan the coordinator keeps. On a worker, it runs those tasks and the exchanges between them. Its
public surface is small: `DistributedJobRunnerFactory`, `Cluster`, and `run_worker` /
`run_worker_until` with `WorkerOptions`, which `crates/lakeserve/src/coordinator.rs` and
`worker.rs` call. It does not own the TCP mesh, framing or membership (`lakeserve-mesh`), running
a plan in one process, the memory pool or its own session options (`lakeserve-execution`), or
the `Topology` and `PlacementClass` types (`lakeserve_common_datafusion::session::topology`).
Read [One node and a cluster](../../docs/cluster.md) before changing planning here: it says where
a change goes so it applies in every topology.

## Layout

Visit in this order.

- `runner/mod.rs`: `DistributedJobRunner`, the session's `JobRunner`. Entry for every query.
- `planner/mod.rs`: `distribute`, `kept_here`, `classify` and `StagePlanner`, which cuts plans.
- `planner/qualify.rs`: whether a subtree can be a leaf or intermediate stage, and `WhyNot`.
- `planner/portability.rs`: one `Entry` per physical operator, read by the qualify checks.
- `planner/split.rs`, `planner/placement.rs`: file byte ranges placed by rendezvous hashing.
- `planner/stages.rs`: `leaf_gather` and `intermediate_gather` build each worker's `StageTask`.
- `steer/`: steered scans, whose pieces move between a stage's workers as it runs. `mod.rs`
  explains the scheme; `model.rs` is the cost model, `broker.rs` the coordinator's ledger and
  requests, `worker.rs` a worker's queue, and `planner/steering.rs` which scans are steered.
- `gather.rs`: `GatherExec`, the coordinator's end of a stage, one partition per task.
- `prepare.rs`: the ordered `Step`s every piece of a plan goes through, per `Role`.
- `worker/`: the worker role. `mod.rs` serves frames, `task.rs` runs a task, `stage.rs` decodes.
- `shuffle/`: exchanges. `writer.rs` (`ShuffleWriter`), `reader.rs` (`ShuffleReaderExec`),
  `registry.rs`, and `buffer.rs` / `router.rs` for coalescing rows per partition.
- `runtime_filter/`: Bloom filters from join builds, applied by the probe side's producers.
- `codec.rs`, `extension.rs`, `proto/`: `ExecutionCodecs` wraps `proto::RemoteExecutionCodec`
  and handles operators registered by the embedding server.
- Rewrites at planning: `planner/join_distribution.rs` (costed join distribution),
  `planner/partition_collected_joins.rs`, `planner/exchange_unions.rs`,
  `planner/runtime_filters.rs`, `planner/manifest.rs` (streaming Iceberg scans),
  `planner/write.rs` (writes in stages).
- Passes before placement: `runner/join_pruning.rs` with `shared_build.rs`,
  `runner/group_limits.rs` with `key_outcomes.rs`, `runner/ranked_distinct/`.
- Running a query: `runner/rerun.rs`, `runner/background.rs`, `priority.rs`, `query.rs`
  (`QueryEnd`), `load.rs` (single-worker placement with bounded loads), `shedding.rs` (workers
  whose CPU stays much busier take a smaller share; the CPU comes from `worker/cpu.rs` in each
  worker's routing report), `cluster.rs`, `peers.rs`.
- Preparation steps: `parts/`, `large_scans.rs`, `spilling.rs`, `orderings.rs`,
  `repeated_reads.rs`; and `resize.rs` for plans that fall back to the coordinator.
- Observation: `history.rs`, `reports.rs`, `analyze.rs` (EXPLAIN ANALYZE), `placements.rs`.
- Also: `ipc.rs` (batch encoding on the mesh), `warm.rs` (warming written files),
  `options.rs`, `fingerprint.rs`, `topology.rs`.

## How it works

### On the coordinator

1. `DistributedJobRunnerFactory::create` gives each session a `DistributedJobRunner`. Without a
   `Cluster`, every query runs whole in this process through `LocalJobRunner`.
2. `execute_job` wraps a read-only query in result reuse (`reusing_rows`). `run_job` then runs
   the passes that execute part of the query first. With a cluster: `evaluate_scalar_subqueries`
   (each subquery is a query of its own) and `admit_group_limits`. Always:
   `prune_joins_reporting` (join pruning, off by default).
3. `execute_at_priority` picks the interactive or background runtime (`QueryPriority::of`).
4. `execute_placed` calls `place`, which calls `planner::distribute`. That:
   - keeps only `compatible_workers` (same `build_fingerprint`);
   - returns `Distributed::Unplaced` if `kept_here` gives a reason (no workers, scoped store,
     small write, no table files);
   - tries `StagePlanner::single_worker_plan`: the whole query as one task, placed with
     `Placement::Balanced` through `load.rs`;
   - else tries the `PartitionCollectedJoins` rewrite, then the plan as is, through
     `cut_checked`, then `exchanged_unions`.
5. `StagePlanner::cut` walks down from the root. At each gathering node (`GatherMode::of`:
   `CoalescePartitionsExec`, `SortPreservingMergeExec`, hash `RepartitionExec`) it tries
   `gather_stage` on the child. The highest subtree that qualifies wins. `stage_plan` makes it a
   leaf stage (scans whose files are split between workers) or an intermediate stage (reading
   co-partitioned exchanges, whose inputs are planned as stages in turn).
6. `leaf_gather` makes one task per worker, `Placement::Fixed` with fallback workers.
   `steer_leaf` steers the scans that may be: it holds back a tail of each task's pieces in a
   `ScanBroker`, which grants them, or pieces other workers give up, as workers ask for more.
   `intermediate_gather` makes one task per worker, which owns a share of the exchange
   partitions and carries the `ShuffleStage` producers it runs, plus runtime filter builds and
   uses. Each stage is encoded by `encode_stage` with `StageCodec`. A stage that does not encode
   is refused (`Reason::Unencodable`) and stays on the coordinator.
7. `place` prepares what stays above the gathers (`prepare_here`, `Role::CoordinatorRemainder`)
   and runs it locally. `GatherExec::execute` sends `StartTask` and decodes the task's batches.
8. If a worker is lost before any output passed on, `TaskStream::retry` moves the task once to
   another worker (`Placement::next`). Tasks of a stage with exchanges have no fallback: `rerun_once` runs the whole query again
   (`Rerun::WorkerLost`, and `Rerun::OutOfMemory` from `run_job`). Dropping `QueryEnd` sends
   `EndQuery` to the workers.

`JobRunner::explain` runs the same `distribute` and prints the `Placement:` line and each stage.
`classify` predicts the placement class from `kept_here` without cutting.

### On a worker

1. `run_worker_until` registers with each coordinator (`serve_coordinator`) and accepts peer
   connections (`serve_peers`) for `ShuffleRead` and `RuntimeFilter` frames.
2. `serve` handles `StartTask`, `EndQuery` and `WarmFiles`. A task gets its query's shared
   `TaskContext` (`Worker::query`) and runs in `task::run_task`.
3. `run_plan` starts a `ShuffleWriter` for each producer stage (`start_writer`), then
   `prepare_stage` decodes the task's own stage and applies the `prepare.rs` steps for its role.
   After them, `steer::install` gives each steered scan a queue its streams share, which asks
   the coordinator for more as it runs low and gives unstarted pieces up when asked
   (`WorkRequest` and `WorkRelease` frames). `send_output` streams the result to the coordinator.
4. A `ShuffleReaderExec` opens one mesh stream per producer and partition. Writers outlive their
   task until the query ends.

## Adding something

**A physical operator in an embedding server.** Register an
[execution codec](../../docs/cluster.md#extension-operators) for a scan or partition-local operator.

**A built-in physical operator that runs on workers.**

1. Add an `Entry` to `OPERATORS` in `planner/portability.rs`: its `Split`, `Effects`, whether it
   is repeatable, whether it computes. `every_operator_has_an_entry` fails, naming it, until then.
2. If DataFusion's codec does not know it, encode it. Operators of `lakeserve-execution` and this
   crate go in `StageNode` (`crates/lakeserve-mesh/proto/mesh.proto`) and `ExecutionCodecs` in
   `codec.rs`. Others go in `ExtendedPhysicalPlanNode` (`proto/lakeserve/plan/physical.proto`),
   `proto/codec/plan_encode.rs` and `proto/codec/plan_decode.rs`. Without this, any stage that
   holds the operator stays on the coordinator, and `EXPLAIN` shows `unencodable`.
3. Add a round trip to `proto/codec/tests.rs`, a placement test to `planner/tests.rs`, and a
   case to `CASES` in `tests/topology_parity.rs` if the operator changes where a query runs.

**A Spark function.** List it in `encode_udf` (or `encode_udaf`, `encode_udwf`) in
`proto/codec/functions.rs`. A function without state uses `UdfKind::Standard` and is rebuilt by
name in `decode_udf`. Add a round trip to `proto/codec/tests.rs`.

**A preparation step.** Add a `Step` to `prepare.rs`, place it in `Step::ORDER`, and decide it for
every `Role` in `Step::applies`. The match does not compile until each pair is decided.

**An option.** `DistributedOptions` lives in `crates/lakeserve-execution/src/options.rs`. Workers
receive only the options a session changed (`options.rs`, `Cluster::changed_options`).

## Tests

```sh
cargo test -p lakeserve-distributed
```

- Unit tests sit beside the code. `planner/*_worker_tests.rs`, `runner/reuse_tests.rs` and
  `runner/write_tests.rs` start real workers in this process. `src/test.rs` builds workers,
  scans and joins for unit tests.
- `tests/` holds integration tests over a cluster in this process (`common::start_cluster`).
  `topology_parity.rs` runs one suite locally, on one worker and fanned out over two, and checks
  rows and placement. Its `KNOWN_GAPS` ledger lists expected failures; a fixed gap fails until
  its entry is removed.
- The coverage test in `planner/portability.rs` reads the DataFusion fork's source: a checkout
  at `../datafusion` beside the repository, or else the pinned one from `cargo metadata`.
- There are no gold files. The shuffle writer benchmark is an ignored test in
  `shuffle/bench.rs`; its doc comment gives the command and its `SHUFFLE_BENCH_*` variables.

## Links

- [One node and a cluster](../../docs/cluster.md): topology, portability, preparation steps.
- [Deploying](../../docs/deploying.md): coordinators, workers and the mesh.
- [Performance tuning](../../docs/performance-tuning.md): parallelism, join distribution.
- [Session settings](../../docs/sql-settings.md#parallelism-and-placement): the
  `lakeserve.distributed.*` keys, in this and the following join sections.
- [Monitoring](../../docs/monitoring.md#distributed-placement): placement and join pruning metrics.
- [Architecture](../../docs/architecture.md): where this crate sits in a query.
