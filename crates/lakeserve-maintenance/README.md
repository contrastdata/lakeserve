# lakeserve-maintenance

Automatic maintenance of Iceberg tables that take a stream of small appends. This crate holds
the compaction policy, which decides from a table's files, snapshots and manifests what to merge
and what to expire, and the background scheduler, which decides when to look at each table and
runs one action at a time per table. Its public surface is `Policy`, `Scheduler`,
`PressureHandle` and the `MaintenanceBackend` trait with its types (`TableState`, `Action`,
`Outcome`). It does not own the work itself: every `Action` is one call of an Iceberg procedure
(`rewrite_data_files`, `expire_snapshots`, `rewrite_manifests` in `lakeserve-iceberg`), and the
server reaches those through its own `MaintenanceBackend`. The crate depends on no engine crate,
so the policy runs against a model table and the scheduler against a fake backend under tokio's
paused clock.

## Layout

Visit in this order.

- `table.rs`: what the policy reads. `TableId`, `TableState` (data files with partition, size,
  rows, deletes and age; snapshots; manifests), `TableProperties` and the partition types.
- `action.rs`: what the policy asks for. `Action`, `Outcome`, and `Action::procedure_call`,
  which renders an action as a procedure name and named arguments (`ProcedureCall`, `Argument`,
  `Predicate`) with no SQL in it.
- `config.rs`: `PolicyConfig` and `SchedulerConfig`. Every threshold, with its default.
- `policy/mod.rs`: `Policy::assess`, from a `TableState` to an `Assessment`: `Debt`,
  `Pressure`, `Headroom` and the candidate actions, most urgent first.
- `policy/tiers.rs`: `Tier`, `TierBounds`, the choice of a pass's input files (`prefixes`) and
  of its output file size (`balanced_target`).
- `backend.rs`: the `MaintenanceBackend` and `Clock` traits.
- `scheduler/mod.rs`: `Scheduler` (the handle) and `Driver` (the one task that decides).
- `scheduler/pressure.rs`: `PressureHandle` and `PressureWatch`, which ingest reads.
- `scheduler/status.rs`: `Status`, `TableStatus`, `RunRecord`, `Metrics`.
- `testing.rs`, `simulation.rs` (tests only): the model table, the fake backend and the
  simulated append streams.

## The policy

Data files are tiered by size against the table's target file size
(`write.target-file-size-bytes`), per partition:

| Tier | Size | Leaves the tier when |
|---|---|---|
| L0 | below target / `l1_fanout` | the partition's L0 files add up to an L1 file |
| L1 | up to `full_file_percent` of the target | the partition's L1 files add up to the target |
| L2 | above that | deletes pass `delete_ratio_percent` or `delete_file_threshold` |

A pass rewrites one tier of one partition. An L1 pass asks for a file size that splits its input
evenly (`balanced_target`), so that it leaves no small remainder to rewrite again. A byte is
therefore written at most three times: by the append, into L1 and into L2. That holds for
appended files of at least target / (`l1_fanout` × `l0_soft_files`), 1 MiB with the defaults. A
partition that collects `l0_soft_files` smaller files merges them early, and then only files of
similar size (`similar_size_ratio`), so that each such merge multiplies the size of the file a
row lives in instead of rewriting one growing file again and again.

Besides the two size passes there are: a delete pass for files that deletes have hollowed out, of
any size; a settle pass for a partition that got no new file for `settle_after`; snapshot
expiry; and a manifest rewrite.

`history.expire.max-snapshot-age-ms` and `history.expire.min-snapshots-to-keep` decide what
expiry removes when the table sets them. A table that sets no age keeps `snapshot_max_age` of
history (5 days, the property's own default), but no more than its newest `max_snapshots`
snapshots (500): at one commit a second, five days are 432,000 snapshots in every metadata
file. The cut-off of such a table is the time of the oldest of those newest snapshots, when
that is later than `snapshot_max_age` ago. A table that sets its own age is not capped.
`snapshot_grace` is a floor under every cut-off, so that a running query keeps its files, and
snapshots that a branch or tag names are never counted. `gc.enabled=false` turns expiry off. A
table therefore holds at most `max_snapshots` + `soft_expirable_snapshots` snapshots, or the
commits of one `snapshot_grace` if those are more.

Debt past a soft threshold schedules a pass and makes the table's pressure `Soft`. A partition
with `hard_small_files` files or `hard_small_bytes_targets` targets below full size, or expiry or
manifests far behind, makes it `Hard`; `stop_multiple` (4) times the hard threshold of files,
expirable snapshots or excess manifests makes it `Stop`. Bytes below full size raise no `Stop`:
reads open files whatever their size, and late merge work alone is no reason to hold ingest. `PolicyConfig::validate` keeps the hard thresholds far
enough above the soft ones that hard pressure always comes with a pass to run. Only debt the
policy can pay counts: snapshots a table's own retention keeps raise nothing.

An L0 pass reads at most `max_l0_rewrite_files` (64) files and `max_l0_rewrite_bytes` (256
MiB), so that it takes seconds however many files wait; a backlog is worked off by many short
passes rather than one that grows with it.

A pass names its input by partition and size range, never by file. Its inputs are the smallest
files of the tier, and the range ends below the first file left out, so files of one size cannot
be split between two passes and a pass may exceed `max_rewrite_files` for that reason.

## The scheduler

The driver keeps one cell per table: the appends reported since its last look, the debt and
headroom of its last assessment, its failures, and when it is next due. A table is due

- at start and when the backend first lists it;
- when `Scheduler::notify_commit` has reported more files or bytes than the last assessment's
  `Headroom`, at most once per `min_check_interval`;
- at the sweep (`sweep_interval`) when it reported any commit, or was not looked at for
  `idle_recheck_interval`;
- at once after an action or a conflict, and after the backoff that follows a failure.

A job reads the table's state, publishes the assessment (debt, pressure), and runs the first
candidate. `max_concurrent_jobs` jobs run at a time, side passes included. While a table's action
runs, its side lane may run one L0 pass that selects none of that action's files
(`Assessment::next_beside`, `Planned::disjoint`: another partition both name, or sizes that do not
overlap), so that a long rewrite does not let small files pile up behind it. It is due at once
when the assessment that chose the action already shows such a pass, when reported commits use
up the headroom, and again after each side pass that made progress. No new action of the table
starts while a side pass runs. Among due tables,
ones never assessed go first, then the highest pressure, then the longest wait.

After a job:

- an outcome that made progress (`Outcome::made_progress`) makes the table due again, until
  the policy has nothing left;
- an outcome without progress sets that action's `PlanKey` aside with a growing backoff, while
  the table's other work goes on;
- `MaintenanceError::Conflict` is retried on fresh state, `max_conflict_retries` times in a row;
- any other error backs the table off, doubling from `backoff_base` to `backoff_max`, with the
  wait drawn from the upper half of each step.

Nothing is persisted. `Scheduler::shutdown` lets running actions finish within
`shutdown_grace`, cancels the rest by dropping their futures, and sets every pressure to `None`.

## Implementing the backend

- `tables`: the tables under automatic maintenance. The scheduler asks again at every sweep.
- `table_state`: the live data files of the current snapshot with their partition tuple and
  spec id, the partition specs those ids name, the snapshots, the manifest count and bytes, and
  the properties (`TableProperties::from_properties` reads a property map and refuses values
  that do not parse). `DataFile::added_at_ms` is optional; without it partitions are never
  settled.
- `run`: call the procedure `Action::procedure_call` names, with its arguments plus `table`.
  `Argument::Predicate` is a conjunction over table columns for the `where` argument;
  `Predicate::exact` is false when a bucket or a truncated string could not be written as a
  comparison, in which case the call covers more partitions and asks for as many input files
  as the planned partition has. Other partitions are then merged before they are ready, which
  costs rewrites (3.9 bytes written per byte appended in the bucketed stream of
  `simulation.rs`, against 3.0). A `PartitionValue::Date` bound compared with a timestamp
  column means midnight UTC of that day.
- Report a commit conflict as `MaintenanceError::Conflict`, and the procedure's output columns
  as the matching `Outcome`.

The rendered `rewrite_data_files` options assume this candidate rule: a file is a candidate when
it matches `where`, its size is in `[lakeserve.input-min-file-size-bytes,
lakeserve.input-max-file-size-bytes)`, and Iceberg's own rule picks it (below
`min-file-size-bytes`, above `max-file-size-bytes`, or past `delete-file-threshold` or
`delete-ratio-threshold`). A size pass sets `min-file-size-bytes` to the top of its range. A
delete pass sets `min-file-size-bytes` to 0 and `max-file-size-bytes` to the largest value, so
that only the delete thresholds pick files. `testing.rs` carries the same rule in its model.

## Extending

A new threshold or budget is a field of `PolicyConfig` with its default and, if other fields
depend on it, a check in `validate`.

A new kind of data pass:

1. Add a `Pass` and a `Reason` variant in `policy/mod.rs`.
2. Plan it in the per-partition loop of `Policy::assess` with a priority class. If it should
   count as scheduled work, it makes pressure `Soft` like every class but settling.
3. If it needs an option that `RewriteDataFiles` does not carry, add the field and render it in
   `RewriteDataFiles::options`. The procedure must already accept the option: unknown options
   are errors there.
4. Teach `ModelTable::rewrite_data_files` in `testing.rs` the option, unit test the plan in
   `policy/tests.rs`, and add a stream to `simulation.rs` that makes the pass run.

A new kind of action:

1. Add the `Action` and `Outcome` variants, the rendering in `Action::procedure_call`, and
   what counts as progress in `Outcome::made_progress`. An action whose outcome cannot show
   progress would be repeated forever.
2. Add a `PlanKey` and `Reason`, the debt it pays to `Debt`, and plan it in `Policy::assess`.
3. Count its outcome in `Driver::count` and `Metrics`, and model it in `ModelTable::run`.

A new input of the policy is a field of `TableState` that the server's backend fills.

## Tests

- Unit tests sit next to the code. `cargo test -p lakeserve-maintenance` runs everything in
  about half a minute.
- `policy/tests.rs` covers tier selection, thresholds, budgets, expiry rules and priorities on
  hand-made states with a 1600-byte target.
- `scheduler/tests.rs` runs the scheduler against `FakeBackend` with `start_paused = true`:
  ordering, one job per table, the concurrency limit, backoff, conflicts, work without
  progress, pressure, shutdown. Wall-clock time comes from `TestClock`, which follows tokio's
  clock.
- `simulation.rs` feeds seeded append streams of up to 40,000 commits through `Policy` and
  `ModelTable`, which carries out each action from its rendered procedure call. It checks the
  file count bound per partition, write amplification, that full files are not rewritten
  without deletes, the snapshot and manifest bounds, and that every pass makes progress. Its
  module comment states the bounds.

## Links

- [Iceberg](../../docs/iceberg.md): table properties and procedures.
- [Architecture](../../docs/architecture.md): where this crate sits.
