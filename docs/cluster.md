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
  files. Classification and placement first check for a [buffered Iceberg
  writer](ingest.md#where-a-cluster-buffers) eligible for one worker. Its
  coordinator streams the input and keeps the commit. The small write rule
  still covers ordinary in-memory writes.

A grouping runs twice on a cluster: each worker reduces the rows it reads, and the workers that
own the groups finish them. Where the history of row counts says that the same grouping made at
least three groups of every four rows, and a row is no wider than its aggregation states, the
workers send the rows and only the owners group (`planner/group_once.rs`). `EXPLAIN` then shows
one `SinglePartitioned` aggregation above the exchange. One process needs no such choice: its
fused aggregation decides as it reads.

## Placement under load

For a split stage, rendezvous hashing gives each 64 MiB file range a preferred worker, its
owner. For unbucketed S3 scans with peer reads, the coordinator estimates when each
worker will finish. It uses this placement for large scans with at least four ranges
per worker and for small scans spread using [measured CPU costs](performance-tuning.md).
When rates are equal, the queues have no estimated wait and there is no
measured CPU price, the coordinator checks a stable split. It first assigns
ranges in proportion to cores. Adjusting this split for load requires at
least one piece per configured scan stream across the workers. With fewer
pieces, a single slow read can dominate the stage, so under sustained
pressure the coordinator prices pieces individually.
With load awareness on and enough pieces, it estimates the
CPU left by other processes in quarter steps (eighths below half capacity), with a floor of one quarter.
It applies that estimate to workers shedding load. Before shedding starts it
can also use it if every worker reports both CPU readings and other processes
use a quarter of the CPU or more on a minority of workers. This lets the
first few scans warm the readers that will keep their ranges. It changes
neither the hold times nor exchange ownership.
It then moves surplus ranges from workers with reduced capacity, largest
first, to workers with room in their new shares. A move must bring the
receiver's finish below the sender's previous finish. Reserving the
original split first keeps the displaced ranges from moving other workers'
ranges in turn. If the original split is fully warm, a move to a new reader
must also justify the risk of a store miss. The coordinator compares one
store wait with the time saved by moving the surplus, estimated from the
projection's decoded bytes.

A partial hit still waits for the store even if the known columns
arrive from a peer during the fetch. If a previous reader holds a complete
range and the assigned reader lacks it, the split holds only if the owner
can supply it. Both the added transfer time and the CPU time to serve the
bytes must be less than
the owner's time to scan the range locally.

Otherwise it first reserves each range on its owner, or on a previous reader that
holds all requested columns if the owner does not. It then considers the largest ranges
first. The receiving worker and any third worker serving it must finish ahead of
the source by the same margin used during execution, after paying for the extra
work. The source must save that margin on the range itself. This lets several
ranges together relieve a long queue even if no one range accounts for two
percent of it.

Each worker's estimate includes its queued ranges, available streams and the cost of
reading the requested columns. Columns are weighted equally within a range. The
coordinator uses recent rates for local cache reads, transfers from a peer and reads
through an owner fetching from S3. For a column with no recorded reader, even a
read through an owner pays the full store cost. The coordinator charges the peer
for CPU spent serving bytes. Among moves that save enough time on the source,
it prefers the earliest finish after accounting for work added on busy peers.

When a worker sheds load and other processes consume enough CPU to reduce its
available scan capacity, the coordinator compares recent queue delays across
workers. A burst of LakeServe queries can trigger shedding even while the
process has all its cores. In that case the coordinator keeps the stable
split eligible and prices the new stage without carrying over previous waits.
Steering can still move work during execution.

The coordinator divides measured CPU work among ranges in proportion to their bytes
and among the scan streams on each core. These samples apply only when the workers have
no outstanding tasks and queries have not overlapped in the last five seconds. Planning
uses existing worker reports and the coordinator's record of reads. It sends no probes.

A positive `lakeserve.distributed.fanout_load_bound` requests placement by bytes, as
a multiple of each worker's share. Writes, scoped stores, bucket groups and other
split stages outside the model keep their default bound of one share with peer reads
and 1.25 shares without.

Every worker reports to its coordinators about once a second how busy its CPU has been
over the last two seconds or so,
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
again soon after. For placement by finish time the coordinator scales the streams of
workers under outside load by that share, counting at least the CPU the worker is already
getting plus any idle CPU.
With a byte bound, weighted rendezvous hashing gives up the same ranges across queries, each
to the next worker with room for it. Stages too small to shed a few ranges of, and
stages that write, are placed by cores. Single-worker queries go by counts of running work,
which already hold Lakeserve's own work on a worker; with `lakeserve.distributed.single_load_aware`
they count a shedding worker as its share of its cores only when its own process would not lead the
median by a step, that is when something the counts do not see, as another program, keeps it busy.
`lakeserve_fanout_placed_bytes_total` and `lakeserve_fanout_stages_total` show how often load moved
ranges, and the coordinator logs each change of a worker's share.

## Moving work as a stage runs

Placement sees the load when a stage starts. A worker that turns slow later, or that drew ranges
that read slower than their bytes say, would still set the stage's end while the others idle. With
`lakeserve.distributed.dynamic_scans`, the unstarted pieces of a stage's scans move between its
workers as it runs (`lakeserve-distributed/src/steer/`):

- Each worker gets its placed pieces in its plan, as before, but for a tail of its smallest ones
  (`dynamic_scans_tail` of its bytes), which the coordinator holds. Its scan's streams share one
  queue; once that holds no more than one piece per stream, or a stream waits, the worker asks
  the coordinator for more, while its streams still read.
- The coordinator gives the worker its own tail first. Otherwise it gives a piece of another
  worker's tail if the asker would finish it before that worker would, by more than the work
  the move adds (weighed as below). Only once the asker has nothing queued
  does it ask the worker expected to end last to give up unstarted pieces. That worker decides,
  with its queue and what its streams read: pieces move only if the asker, reached a round trip
  later and reading them locally, from the owner's cache or from the store, ends sooner
  with them than the giver would, net of the work the move adds. With `peer_cache_reads`, the
  coordinator tells the asker who owns each piece it grants. A piece of the asker's own tail
  is read from its owner as any piece a plan places is. A piece moved
  from another task is one its owner, mostly the busy giver, has not started, which it holds only
  if an earlier query read it there: the asker reads from the owner only the blocks it holds,
  and the rest from the object store, so the owner fetches nothing for it and no block is fetched
  twice. Without `peer_cache_reads`, cache misses go to the object store. What that
  adds on the asker is taken from its other queries in the share its CPU is busy (its CPU demand
  as it last reported, up to a saturated CPU). The giver's rate counts
  only once its streams finished a piece and ran 50 ms: a scan that has not read yet, as one
  whose streams wait for another input, shows no slowness and gives up nothing. The asker is
  taken to read the giver's pieces no faster than the median of the scan's measured rates, or
  than the giver would without the CPU demand it has beyond the asker's (a stream gets the share
  of a CPU that its demand leaves), whichever is higher, as its own rate was measured on its own
  pieces, which may be smaller or prune more. So a worker slowed by load, or by ranges slower
  than their bytes, gives pieces up whatever the load, as the asker reads them in less time than
  it would; streams that end a little apart, as in any balanced scan, keep theirs while the
  cluster is busy. A piece a stream took stays.
- Until a worker first reports, the coordinator estimates how long its queue will take from
  the bytes assigned to it. On a selective scan, cached filters can let each stream cover
  those bytes much faster than the default rate suggests. For the first 500 ms after that
  worker starts, the coordinator uses the asker's higher measured rate for this estimate
  if the asker would read the piece cold. A long enough queue can still justify a move.
  A progress report replaces the estimate immediately. Setting `dynamic_scans_prior_rate`
  to a non-default value keeps the configured rate until the first report.
- Before recording the new placements, the coordinator looks up which workers previously read
  all the requested columns of each range. It prices each move as local if the asker did, as a
  peer read if the owner did and peer reads are enabled, and otherwise at the configured store
  cost. This history estimates residency, not availability: eviction, worker-bit collisions and
  reads still in flight can make it wrong. Both tail grants and worker releases use these prices.
  Workers consider local candidates first, then peer, then store, from the back within each tier.
  Release messages name only local ranges and exceptions to the common remote tier by a short
  hash. The full range identity still determines which pieces can move.
- On scans that can read peers, the coordinator uses the asking worker's recent read times.
  Once a second its existing load report can include the mean time and bytes per second of
  reads that peers held and answered in time, and the median time to the store's first byte.
  Each estimate needs eight reads in the last ten seconds. One held read prices the initial
  wait. The extra time per byte is the ratio of the prior scan rate to the measured transfer
  rate, relative to a warm read. The store wait is four first-byte times (the default 100 ms
  at 25 ms per round trip). A peer costs no more than the store. Missing or
  stale measurements fall back independently to the configured store cost and the peer
  estimates of 2 ms and 20% extra time. Setting either cold cost to a non-default value
  keeps the fixed model.
- The coordinator checks for a possible gain at the cheapest plausible tier before it asks,
  using the worker's last report of its queue (the bytes of each piece queued and when each
  stream is free of its current one). It projects the queue forward, allowing for the worker
  to have read 10% slower. If the estimated gain is less than half what the worker requires,
  the coordinator skips to the next worker. A worker reports progress once its rate is measured,
  after it is given pieces,
  and whenever its queue would end more than 10% later than it last told, so the coordinator holds
  to a report until it hears otherwise (for 500 ms at most).
- A worker's request waits at the coordinator while pieces may still move to it. The coordinator
  answers that none come once its tail is empty and every other worker of the scan holds none that
  could move. If the coordinator suggests a retry time while the worker still has
  pieces queued, the worker asks again as soon as the queue empties or the time
  arrives, whichever comes first.

Each piece is held by one worker or the coordinator at a time; the coordinator keeps the ledger, so
a task rerun on another worker reads what its first run held. Scans are steered only when they read
their files in any order, outside writes and bucket groups, in stages of several workers with at
least `dynamic_scans_min_bytes` per worker and more pieces than streams. EXPLAIN shows `steered=` on
the gathers of steered stages, and `lakeserve_steered_*` counts what moved. A steered scan has no
fingerprint by its files: no worker keeps or reuses its rows. Moving pieces trades object store
reads for time: a moved piece that its owner does not hold yet is read from the store, and both
workers may then cache it.
On the bench clusters under mixed concurrent load, the cluster read 10-35% more bytes from the
store with steering on; scans that move nothing read the same.

For scans using the block cache, EXPLAIN ANALYZE counts demand lookups by source:
`cache_memory` (bytes in memory), `cache_disk` (a local file, including OS page-cache hits),
`cache_peer_held`, `cache_peer_fetching` and `cache_store` (direct object storage). A shared
fetch counts for each reader; a prefetch counts when consumed, against its source. These are
blocks or slices requested, not bytes or network requests. `moved_owner_miss` counts a scan
reader once if it falls back to the store after the owner explicitly reports missing data on
a held-only request. A busy peer, a timeout or a store hedge winning alone is not such a miss.
The corresponding process counters are `lakeserve_<name>_total`.

A stage above an exchange cannot move its partitions this way. An exchange streams: a partition
ends only when every producer ends, and a producer stops feeding all partitions while one's queue
is full, so no worker can take a partition after finishing another; every owner reads its
partitions from the start. Moving them would need the exchange written to disk first. Instead,
with `lakeserve.distributed.weighted_shuffle_ownership`, placement weighs each worker's partitions
by its share of the cores, or of the memory where that is smaller, and by its shedding share
(`fanout_load_aware`), when the stage starts
(`lakeserve-distributed/src/ownership.rs`). Owners interleave over the partitions, so that equal
weights own them round robin as before, and every worker owns at least one, so that each builds its
part of a partitioned join's runtime filter. A filter's use carries the owner of each partition, by
which producers check a row against its owner's part, and an owner of more partitions may hold
proportionally more keys in its part. Stages that write own their partitions equally, so that their
files are of even size. The scans under an exchange are steered like any other.

## Operator portability

`lakeserve-distributed/src/planner/portability.rs` has one entry per built-in physical operator, recording:

- how the operator runs in a stage split between workers
- its effects
- whether two processes running it over the same rows return the same rows
- whether it computes

The coverage test names any missing built-in operator. A subtree that every worker of a
stage runs whole must be repeatable.

### Extension operators

A server embedding Lakeserve can register one `ExecutionCodec` per physical operator through
`Server::with_execution_codec`. A single process still executes the original DataFusion plan.
On a cluster, the coordinator sends tasks only to workers with the same set of operator names
and versions. Registration order is immaterial. Change the version when the encoding or its
meaning changes. Duplicate names and built-in names are rejected at startup.

The codec checks each plan instance in `placement`. Return `None` to keep that instance on
the coordinator. For a read-only operator that can safely be retried, it can return either of
the following.

- `Scan` exposes one `ScanUnit` per DataFusion output partition. Put every fragment needed
  together in the same unit. For example, a unit can cover a range of keys with the complete
  ordered history of each key. A locality key only hints where to run a unit. Two units with
  the same hint can run on different workers. The planner balances estimated bytes, breaking
  ties by estimated rows.
- `PerPartition` processes each input partition independently. It must tolerate the worker
  renumbering partitions and must preserve their count. A sequence operator can use this when
  its input already groups and orders each key's rows.

The planner can place the whole query on one worker or split a leaf stage at the scan's unit
boundaries. The latter can feed a hash exchange. It accepts several extension scans if they all
report `Partitioning::KeyGrouped` with the same schemes and partition count. Unit `i` of each scan
then goes to the same worker, so joins and aggregations on the keys of the groups need no exchange.
A join that would have collected one of these scans on the coordinator reads both in place instead.
Name the scheme after everything that decides which keys a partition holds, such as the snapshot,
the filter and the ranges, because equal schemes promise that partition `i` holds the same keys.
Scans that do not match run in stages of their own.
The scan's `with_units` rebuilds the assigned subset at the original snapshot, with the same
schema and per-partition ordering. Report the actual partitioning and order in DataFusion's
`PlanProperties`. Global order still requires a merge. File-range steering does not split these
units.

A scan that finds rows by key can also take the filters of joins above it. Return the conjuncts
that the scan accepted from DataFusion's filter pushdown from `predicates` (an empty list if there
are none yet), and rebuild the scan with others in `with_predicates`. Lakeserve carries them
beside the codec's payload. From then on, the scan takes part in
[runtime filters](internal-settings.md#joins-runtime-filters) as a Parquet scan does. A join on
any worker sends its build keys to the workers that run the scan, and they fill the dynamic filter
among the scan's conjuncts. A build with at most
`datafusion.optimizer.hash_join_inlist_pushdown_max_distinct_values` keys per worker arrives as an
`IN` list of the keys, which the scan can look up in an index. A larger one arrives as a test of
each row. The workers wait a little for the filter before the scan runs. A later filter is
applied as it arrives, so read the filter's current value again as the scan reads on. Report the
scan's rows in its statistics too, as only a build with an estimate is waited for. See the
[keyed scan test](../crates/lakeserve-distributed/tests/topology_parity/scan_filters.rs).

Encode only the operator's own portable state, such as a snapshot ID and ranges. Lakeserve
carries the children separately. Resolve stores and credentials on the worker. A stage that
cannot be encoded stays on the coordinator. See the
[ordered scan and sequence operator test](../crates/lakeserve-distributed/tests/topology_parity/extensions.rs).

## Preparation steps

`lakeserve-distributed/src/prepare.rs` lists, in order, the steps a piece of a plan goes through
before it runs (scans in parts, spilling joins, ...). For each step and `Role` it records whether
the step applies, and why not when it does not. Add a new step there, not to one role's code path.

The coordinator identifies repeated subplans before encoding so each shared producer still
runs once. Encoding leaves shared producers alone and runs after placement so a dictionary
belongs to one process and one attempt. The column walk in
`lakeserve-execution/src/optimizer/columns.rs` also drives late materialization. It tracks aliases
and marks columns whose values an operator reads. Unknown operators end the walk.
A hash join can carry integer IDs for build labels used only as grouping keys. The build
must be small relative to the probe input and, when known, the estimated join output. Each stage
restores strings before its groups leave the process. A whole plan can also keep IDs through
the local exchange and final grouping when no parent needs the original hash partitioning.
For a top-N ordered by an eligible integer aggregate, DataFusion can discard completed
groups before decoding. The sort still uses the original strings to break ties.
The history of scan and join row counts follows the original column identities through both
endpoints. `EXPLAIN ANALYZE` shows the endpoints and the affected columns.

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
  with what their queries held. A worker with a memory budget reports its capacity from the
  first heartbeat. Otherwise a new worker can lose every placement to a worker already known
  to fit the grant. Each coordinator sees only its own grant IDs. A heartbeat carries the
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
