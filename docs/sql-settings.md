# Session settings

Session settings control how a session's queries are planned and run. Keys are Lakeserve's
(`lakeserve.*`), Apache DataFusion's (`datafusion.*`) or Spark's (`spark.*`).

```sql
SET lakeserve.reuse.enabled = false;
RESET lakeserve.reuse.enabled;
```

In SQL, including over HTTP, use `SET key = value`, `RESET key`, or `RESET` for all keys. Spark
clients use `spark.conf.set` and `spark.conf.unset`. To set them for every session, use the
`session` section of the [server configuration](configuration.md):

```toml
[session.lakeserve.reuse]
enabled = false
```

```sh
LAKESERVE_SESSION__LAKESERVE__REUSE__ENABLED=false
```

In the Applies to column, "One process" means `lakeserve start` or a coordinator without a mesh
secret. "Cluster" means a coordinator with a mesh secret, whose queries run on workers. Keys for
developers' testing and tuning are on [internal settings](internal-settings.md).

## How settings are applied

- A session starts from DataFusion's defaults, then the server's `execution.*`, `parquet.*` and
  `optimizer.*` keys, then its `session` section. A coordinator with a mesh secret also presets the
  two collected-join thresholds, unless the `session` section sets them.
- The `session` section takes only `datafusion.*` and `lakeserve.*` keys. Startup fails on an
  unknown key, a bad value or a `spark.*` key.
- `SET` lasts until `RESET` or the session ends. A query uses the settings in force when it is
  planned.
- `RESET key` returns a `datafusion.*` or `lakeserve.*` key to the server's preset, not the built-in
  default. `RESET` alone also unsets every Spark key and restores the server's time zone.
- Workers run each query with the coordinator's settings, not their own `session` section.
- Keys are case-sensitive. An unknown `datafusion.*` or `lakeserve.*` key fails the statement
  (`Config value "foo" not found on DistributedOptions`), as does a value of the wrong type
  (`Error parsing 'soon' as u64`); the setting keeps its value. Booleans accept any case. String
  values may be quoted.
- A key whose first part differs from `datafusion` or `lakeserve` only in case
  (`Lakeserve.reuse.enabled`) fails with `... is not a setting: setting names are case-sensitive`.
- Any other key is stored as a Spark setting; only the [Spark keys listed below](#spark-settings)
  have an effect. Reading a key never set and not defined by Spark fails with
  `configuration not found`.
- A `spark.conf.set` of several keys sets all its Spark keys or none. Its `datafusion.*` and
  `lakeserve.*` keys are set one by one after the Spark values are checked. A silent set (PySpark
  uses one for session builder options) skips keys that cannot be set, as Spark does.
- `${name}` in the text of a statement is the value of the setting `name`, as in Spark, wherever it
  is in the text: `SET day = 2026-01-01`, then `SELECT * FROM events WHERE date = '${day}'`. A
  setting that is not set is empty text. `${hiveconf:name}`, `${hivevar:name}`, `${spark:name}` and
  `${sparkconf:name}` are the same. `${env:...}` and `${system:...}` stay as they are.
  `SET spark.sql.variable.substitute = false` turns this off. It does not apply to PostgreSQL
  clients.
- A session cannot set or reset `datafusion.runtime.*` keys (`... is a setting of the server and
  cannot be changed by a session`). Set them in the server configuration.

## Parallelism and placement

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.single_worker_threshold` | `128 MiB` (134217728) | Cluster | A query whose scans decode at most this many bytes may run whole on one worker, as may one of up to 4x this with no more file ranges than a worker has cores (see `spread_by_cost`). A file-based write of at most this many bytes runs on the coordinator. | Stable |
| `lakeserve.distributed.buffered_write_min_size` | unset | Cluster | Minimum fitted bytes per buffered Iceberg job for worker placement. Set on the server only with [shared storage](ingest.md#where-a-cluster-buffers). Zero includes small jobs. Unset keeps buffered writes on the coordinator. | Experimental |
| `lakeserve.distributed.spread_by_cost` | `true` | Cluster | Whether a query or stage small enough for one worker is spread over the workers that own its file ranges when that is estimated to cost less: when those workers read the columns it reads of its ranges, and recent tasks on them waited little enough that waiting for the slowest of them costs less than reading the ranges elsewhere. Otherwise it runs whole on the worker where it is expected to finish first, weighing the ranges each holds against how busy it is. See [performance tuning](performance-tuning.md#small-queries-on-a-cluster). | Stable |
| `lakeserve.distributed.peer_cache_reads` | `true` | Cluster | Whether a worker reads the blocks of file ranges that another worker owns from that worker's block cache, over the mesh, rather than from object storage: each range is then fetched and cached once in the cluster, on its owner, and work may run on any worker at little more cost than on the owner. A worker that reads a file for the first time also asks the coordinator that planned the scan for the footer. A read that the owner does not answer within an object store request's time also asks object storage. See [performance tuning](performance-tuning.md#small-queries-on-a-cluster). | Stable |
| `lakeserve.distributed.replicated_scan_max_size` | `2 GiB` (2147483648) | Cluster | Most bytes a stage may decode in scans that every worker reads whole, such as a collected join's build side. Larger parts of a plan do not run that way. | Stable |
| `lakeserve.distributed.scan_partitions_per_core` | `4` | Cluster | Partitions per core for a worker's share of a stage's files, and at most for each scan that every worker of the stage reads whole. A stage that writes uses one per core. | Stable |
| `lakeserve.distributed.fanout_load_aware` | `true` | Cluster | Whether a stage whose scans are split between the workers gives a smaller share of its bytes to a worker whose host has stayed much busier than the others' (by about a quarter of its CPU time for 3 seconds: three quarters of its share; by almost a half: half; by two thirds: a quarter), as the workers report their hosts' CPU, counting beyond a busy CPU, where the kernel counts run-queue waits, the tasks that wait for it (other programs' only as far as Lakeserve's wait alike), so that a worker still leads a median worker near saturation. For [timed scans](cluster.md#placement-under-load) without measured CPU costs and at least one piece per scan stream, the coordinator estimates available CPU in quarter steps (eighths below half capacity). It can use external load before the hold expires if all workers report it and only a minority face it. Measured scans count at least the CPU the worker already uses plus any idle CPU. With a byte bound, the worker gives up the same ranges across queries, each to the next worker with room for it. Stages that write, that fit one worker, or that split into fewer than 4 ranges per worker follow cores. | Stable |
| `lakeserve.distributed.fanout_load_bound` | `0` | Cluster | At `0`, large unbucketed S3 scans with peer caches and at least four ranges per worker, and smaller ones split using measured CPU costs, place ranges by estimated finish time. Other split stages bound each worker's bytes at its share with peer reads or 1.25 times its share without. A positive value always uses a byte bound, as a multiple of that share (at least 1). See [placement under load](cluster.md#placement-under-load). | Stable |
| `lakeserve.distributed.dynamic_scans` | `true` | Cluster | Whether the unstarted file ranges of a stage's scans move between its workers as it runs, so that a worker that turns slow, or drew slower ranges, gives some to the others. Scans that read their files in an order, by buckets, under a row limit, in a write, or that are too small to gain keep their placement. A moved piece is read from the object store by a worker whose cache does not hold it, so the cluster reads more from the store; turn it off where store reads cost more than tail latency. See [cluster](cluster.md#moving-work-as-a-stage-runs). | Experimental |
| `lakeserve.distributed.weighted_shuffle_ownership` | `true` | Cluster | Whether the workers own the partitions of an exchange in proportion to their cores (or their memory, where that is the smaller share), and with `fanout_load_aware` to the share of them their load leaves, rather than in equal numbers: a worker of more cores, or one that is not shedding, runs more of the stage that reads the exchange. Every worker owns at least one partition. Stages that write own them equally. See [cluster](cluster.md#moving-work-as-a-stage-runs). | Experimental |
| `lakeserve.distributed.steal_partitioned_joins` | `true` | Cluster | Whether a worker runs a partitioned hash join whose output comes from its probe side (inner, right, right semi, right anti and right mark joins) with cores that help each other: each core probes its own partition's table with its own partition's probe rows, and while it waits for more of them, probes other partitions' tables with the probe rows those have already waiting, once a partition has handed out 16 batches: helping with a smaller one costs more than it saves. A partition that a hot key or a few colliding keys make several times the others is then probed by every core that waits for rows of its own rather than by one, while each partition still builds its own table. A core takes only rows that wait, and is not woken by another partition's rows until its own partition has ended, so a partition whose core keeps up is probed on that core; nothing reads ahead, and with partitions of even size the join runs as without it. Joins that read a scan of their stage, whose output partitioning or order a node above relies on, that are null-aware or have a limit keep their partitions. | Experimental |
| `lakeserve.distributed.single_load_aware` | `true` | Cluster | Whether a query that runs whole on one worker counts a worker that sheds split stages (`fanout_load_aware`) for work outside Lakeserve's counts, as another program's, as having that share of its cores, so that fewer such queries go to it before they go to the next worker of their ranking. A worker busy with Lakeserve's own work keeps its room. | Stable |

`datafusion.execution.target_partitions` sets how many partitions a query is planned in; see
[DataFusion settings](#datafusion-settings-that-lakeserve-changes).

## Joins: distribution

On a cluster, the collected-join thresholds
(`datafusion.optimizer.hash_join_single_partition_threshold` and `..._rows`, see
[below](#datafusion-settings-that-lakeserve-changes)) propose which hash joins collect their build
side, which then runs whole on every worker. The coordinator then prices each join. It partitions
a collected join when repeating the build costs more than exchanging both sides. It collects a
partitioned inner join when that is cheaper and the build fits a per-worker budget.

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.costed_join_distribution` | `true` | Cluster | Whether the coordinator prices each hash join's distribution. With `false`, or either threshold `0`, the thresholds alone decide. | Stable |
| `lakeserve.distributed.adaptive_join_distribution` | `true` | Cluster | Whether a partitioned inner or right semi hash join with an estimated probe side of at least `adaptive_join_min_probe_bytes` runs its build first. The build is collected if it stays within the collected-join thresholds and sending it moves less than half what exchanging the probe would; otherwise the join runs as planned. | Stable |
| `lakeserve.distributed.build_once` | `true` | Cluster | Whether a collected build that saves at least `build_once_min_bytes` is run once before placement and its rows sent to each worker, instead of every worker building it. Needs `join_pruning_share_builds`; works with or without `join_pruning`. | Stable |

## Joins: runtime filters

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.enable_runtime_filters` | `true` | Cluster | Whether hash joins send their build keys to the workers producing their probe side, so unmatched rows stay off the network. In one process, DataFusion's dynamic filters do this. | Stable |
| `lakeserve.distributed.runtime_filter_max_size` | `512 MiB` (536870912) | Cluster | Most memory one runtime filter takes on a worker. No filter is built for a larger build side. | Stable |

## Joins: pruning

By default a cluster can skip probe files before assigning work to workers when
`build_once` or `adaptive_join_distribution` already computed and kept the build rows.
For scans of at least two units and 8 MiB, the coordinator checks the keys against
bounds and buckets in the plan. Unknown bounds cannot exclude a file. For a layout
with N buckets, the coordinator hashes at most N values. When the build has more than
N rows, an exact summary of at most N distinct non-null integer-backed keys lets
it hash each key once. Repeated values, hash collisions and row order do not affect
the result. Otherwise it skips the bucket test for that layout.

The coordinator usually requires a saving of at least half the estimated work, using
each unit's scan cost or its byte size. A quarter is enough when the same exact bucket
test covers every unit. This can avoid reading files whose bounds overlap all the keys.
If file bounds exclude a unit, bucket information is missing or the tested layout
changes, the usual threshold applies. A single surviving unit costing more than half
the scan always keeps the original scan. To compare with the same build decisions and
runtime filters alone, set `lakeserve.distributed.prune_evaluated_builds=false`.

The broader `join_pruning` option takes precedence. It also runs small builds specifically
to prune, can use cached row group statistics and drops even a single excluded file.
This can help when the large table groups the selected keys together, but waiting for a
build can add latency when most files still have to be read. To try it:

```sql
SET lakeserve.distributed.join_pruning=true;
```

For a small local probe, publishing a runtime join filter can cost more than looking up
the rows in the hash table. The server setting `optimizer.skip_small_join_filters` lets
the planner omit that filter when every hash join qualifies. The join still checks every
key. A probe scan with a predicate keeps its filter because rejecting a row group can
save the cost of evaluating that predicate. Remote scans, plans with nested loop joins,
and probes with unknown size or variable-width keys retain the usual policy.
See [configuration](configuration.md) for the size limits and how to disable this optimization.

Runtime pruning by the summaries of join keys (`datafusion.optimizer.hash_join_key_summary_pushdown`)
is on by default. A hash join keeps its summaries only where a scan its filter reaches has files
whose bounds on the key tell them apart, and only as fine as that scan's pages, so tables whose
files each hold the key's whole range pay nothing for it. On a cluster, a join's runtime filter
carries the summaries to the scans of the stages that feed it, a partitioned join's too: each
worker summarizes the keys of its partitions, the producers unite them, and their scans skip row
groups and pages before they read. A summary whose gaps rule out little is not sent.

With join pruning off, `build_once` and `adaptive_join_distribution` still use
`join_pruning_max_build_rows`, `join_pruning_max_build_bytes`, `join_pruning_share_builds`,
`join_pruning_share_up_to_collected`, `join_pruning_max_shared_bytes`,
`join_pruning_computing_builds_at_once` and `join_pruning_retry_builds_alone`.
`join_pruning_placement` affects every query on a cluster. The internal ones among these are on
[internal settings](internal-settings.md#joins-pruning).

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.prune_evaluated_builds` | `true` | Cluster | When `join_pruning` is off, prune scans from builds already kept for sharing or adaptive join distribution. | Experimental |
| `lakeserve.distributed.join_pruning` | `false` | Both | Whether queries run the small build sides of their collected hash joins first and prune the scans their filters reach. `EXPLAIN ANALYZE` shows the builds run and scan units kept under "Join pruning". | Experimental |
| `lakeserve.distributed.join_pruning_partitioned` | `false` | Both | With `join_pruning`, whether partitioned inner and right semi hash joins are pruned too, collecting their build instead of partitioning it. | Experimental |
| `lakeserve.distributed.join_pruning_writes` | `false` | Both | With `join_pruning`, whether joins in statements that write rows (such as `INSERT ... SELECT`) are pruned too. | Experimental |
| `lakeserve.distributed.join_pruning_max_build_rows` | `1000000` | Both | Most rows of a build run first; past it the build is abandoned and the join runs as planned. On a cluster with `join_pruning_share_up_to_collected`, the larger of this and `hash_join_single_partition_threshold_rows`. | Experimental |
| `lakeserve.distributed.join_pruning_max_build_bytes` | `8 MiB` (8388608) | Both | Most Arrow bytes of a build run first. On a cluster with `join_pruning_share_up_to_collected`, the larger of this and `hash_join_single_partition_threshold`. | Experimental |

## Reuse of results

By default, a query reuses the complete result of an earlier query over the same data, and hash
joins reuse recurring build tables. A session takes what another kept only if all their settings
match except `datafusion.execution.batch_size`, `datafusion.execution.target_partitions`,
`lakeserve.reuse.*` and `lakeserve.max_staleness_secs`. Each process reuses only what it computed.
Statements that write neither keep nor take rows. Memory for reuse is set in the server
configuration.

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.reuse.enabled` | `true` | Both | Whether queries keep what their plans compute (results, join tables, planned files) and reuse what earlier queries kept for the same plan and data. `false` turns off every other `lakeserve.reuse.*` key except `shared_subplans`. | Stable |
| `lakeserve.reuse.rows` | `true` | Both | Whether queries keep and reuse their result rows, so a repeat over the same data runs nothing. Also controls [live aggregate sharing](capacity.md#live-aggregate-sharing) in the default `auto` mode. | Stable |
| `lakeserve.reuse.rows_max_size` | `8 MiB` (8388608) | Both | Most bytes of rows a query keeps; a query returning more keeps none. | Stable |
| `lakeserve.reuse.scan_files` | `true` | Both | Whether Iceberg scans reuse their planned files when the snapshot, files, filters, limit and columns are the same. | Stable |
| `lakeserve.reuse.shared_subplans` | `true` | Both | Whether a query computes repeated parts of its plan once, such as a CTE referred to twice. Nothing is kept beyond the query. Works even with `enabled = false`. | Stable |
| `lakeserve.reuse.shared_subplans_max_size` | `64 MiB` (67108864) | Both | Most bytes of rows a query holds of one shared part; copies that start after it returned more compute their own. | Stable |
| `lakeserve.reuse.join_builds` | `auto` | Both | Whether hash joins keep and reuse build tables: `auto` once a build has recurred, `true` every eligible build at once, `false` none. | Experimental |
| `lakeserve.reuse.join_builds_max_size` | `256 MiB` (268435456) | Both | Most bytes of tables one hash join keeps, all partitions together; a join building more keeps none. | Experimental |
| `lakeserve.reuse.subplans` | `false` | Both | Whether queries keep and reuse rows of plan parts, such as an aggregation a join reads, so a query that differs elsewhere runs only what differs. | Experimental |
| `lakeserve.reuse.subplans_max_size` | `16 MiB` (16777216) | Both | Most bytes of rows a query keeps of one part of its plan. | Experimental |
| `lakeserve.reuse.pagination_window` | `100` | Both | With `subplans` on, pages (`LIMIT n OFFSET m`) are cut from a shared window of this many rows starting at the multiple below `m`. `0` computes each page alone. | Experimental |

## Group and window limits

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.optimizer.window_group_limit` | `true` | Both | Whether a filter keeping the first K rows per window partition by `ROW_NUMBER`, `RANK` or `DENSE_RANK` (`rn <= K`, `rn < K`, `rn = 1`, alone or ANDed, K at most 1000) drops non-qualifying rows before the sort and exchange. Uses at most 16 MiB per task and passes rows through when it cannot get memory. With `datafusion.optimizer.enable_window_topn` on, that rule's top-K takes over. | Stable |
| `lakeserve.optimizer.group_limit_max_groups` | `1000` | Both | For a grouped aggregation under `LIMIT` without `ORDER BY`, the most groups for which only the first groups seen are aggregated (each over all its rows). `0` aggregates every group. On a cluster it bounds `group_limit_key_query`. | Experimental |
| `lakeserve.distributed.group_limit_key_query` | `true` | Cluster | Whether such an aggregation across several workers first queries for its group keys and aggregates only those. It aggregates every group unless the key query finds at least 4x as many groups as the limit keeps, and at least 1,024. When off, every group is built. | Experimental |

## Inserts

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.async_insert` | `true` | Both | Whether the session's `INSERT ... VALUES` statements and inserts of local relations into Iceberg tables are buffered and committed with other sessions' inserts into the same table (see [inserting rows](ingest.md)). With `false`, each commits on its own when it runs. | Experimental |

## Staleness and consistency

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.max_staleness_secs` | (none) | Both | Most seconds the session's tables may lag their catalogs. With none, the catalog's limits apply. `0` asks the catalog on every read. | Stable |

With this key set, a session reads each table in a state at most that many seconds old without
asking the catalog, even past the catalog entry's limits (see
[configuration](configuration.md#table-state-limits)). Sessions with the same value share one
state per table, which changes at most once per interval, so they read the same files and share
reused results. Exceptions: a session sees its own writes at once, a writing
statement reads its tables as they are, and `VERSION AS OF` or `TIMESTAMP AS OF` asks the catalog.
No value means unset; run `RESET lakeserve.max_staleness_secs` to return to the catalog's limits.

## Optimizer rules

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.optimizer.enable_eager_aggregation` | `true` | Both | Whether aggregations are partly computed below joins that multiply their input, or below the joins of dimensions whose join keys they group by. | Stable |
| `lakeserve.optimizer.keep_plans.enabled` | `true` | Both | Whether a query of tables, or of files by their paths, takes the optimized logical plan that the server kept of an equal query that ran before, in any session with the same user, settings and current database. Each run asks the catalog for the tables and reads the schema of the files again, and plans anew if one changed. See [Repeated queries](performance-tuning.md#repeated-queries). | Stable |
| `lakeserve.optimizer.keep_plans.physical` | `true` | Both | Whether a single-process server also keeps the physical plan of a query whose optimized plan it keeps, and runs a copy of it while the files, their statistics and the query history say the same. Needs `lakeserve.optimizer.keep_plans.enabled`. See [Repeated queries](performance-tuning.md#repeated-queries). | Stable |
| `lakeserve.optimizer.materialize_ctes` | `true` | Both | Whether a common table expression that a query reads in several places, and whose body ends in an aggregation, a `DISTINCT` or windows over one, is computed once when its references read different rows of it: the body reads the rows that any reference reads, filtered on the columns it groups by, and each reference filters those rows. A CTE whose references read the same rows, or filter on a value it computes, such as a total, is planned in each place, with the filters and runtime filters of each. On a cluster the body runs first, split between the workers. | Stable |
| `lakeserve.optimizer.fuse_scalar_aggregates` | `true` | Both | Whether aggregates without `GROUP BY` over the same tables, as the scalar subqueries of a `SELECT` list or cross joined subqueries are, are computed in one pass when only their filters on the same columns differ. See [aggregates over the same rows](performance-tuning.md#aggregates-over-the-same-rows). | Stable |
| `lakeserve.optimizer.duplicate_insensitive_joins` | `true` | Both | Whether, under `SELECT DISTINCT`, a `GROUP BY` with only `MIN`, `MAX` or `DISTINCT` aggregates, and on the side of an `INTERSECT`, `EXCEPT`, `IN` or `EXISTS` that only filters, an inner join that returns the columns of one side only becomes a semi join, and the filtering side of a semi or anti join drops duplicate keys in each partition before it is shuffled or broadcast. | Stable |
| `lakeserve.optimizer.dictionary_encoding` | `true` | Both | Use compact integer keys for string labels carried from a small hash join build into a grouped aggregation. The labels must only be passed through on that path. Each process restores strings before returning groups. Disabled on a retry after running out of memory. | Experimental |
| `lakeserve.optimizer.late_materialization_max_rows` | `1000` | Both | Most rows of a top-N (`ORDER BY ... LIMIT`, with or without `OFFSET`) for which the Parquet scans under it, through filters, projections, hash joins and exchanges, first read the sort keys, filters, join keys and inputs to expressions evaluated in the scan, then fetch the remaining columns for the rows the top-N returns. A computed column such as a cast stays in the scan. A column returned under several names is fetched once. With result reuse, a top-level query with a mixed projection can narrow its scan on a cache miss, after checking the original plan’s result key. Use `EXPLAIN ANALYZE` to see this fetch. A scan is narrowed only if its statistics show that it saves a fraction of the bytes it would read (see the next setting). `0` reads every column in the scans. | Stable |
| `lakeserve.optimizer.late_materialization_min_bytes` | `16777216` | Both | Fewest compressed bytes of the columns a scan would read late for which it does: below, reading them in the scan costs less than the round trip that reads them late. `0` reads them late whatever the scan. | Stable |
| `lakeserve.optimizer.bucket_aware_joins` | `true` | Both | Whether joins and aggregations on the bucket columns of `bucket(n, column)` tables read each bucket in its own partition instead of hashing. Different bucket counts meet in their greatest common divisor when that is at least a quarter of the target partitions. Turn it off if a few large buckets leave too little parallelism. | Stable |
| `lakeserve.optimizer.column_group_statistics` | `true` | Both | Whether estimates on several columns of one table use the joint distinct counts in the table's statistics (`compute_table_stats(column_groups => ...)`) instead of treating the columns as independent. | Stable |
| `lakeserve.optimizer.predicate_transfer` | `false` | One process | Whether inputs of a tree of inner and semi hash joins pass Bloom filters of their keys to each other before the joins run, so a join order chosen from a wrong estimate costs less. No effect on a cluster. | Experimental |

## Diagnostics and failure handling

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.rerun_stall_timeout_secs` | `600` | Both | How long a query rerun alone after running out of memory may go without any operator returning a batch. It then fails with a retryable error, releasing its memory and exclusive run. `0` waits forever. | Stable |

## DataFusion settings that Lakeserve changes

Lakeserve runs on its own branch of Apache DataFusion 55.2. Every `datafusion.*` session setting
works as in DataFusion's
[configuration settings](https://datafusion.apache.org/user-guide/configs.html). This table lists
only those whose default or behaviour Lakeserve changes. A server configuration key named in a row
presets the setting for every session (see [configuration](configuration.md)), and the `session`
section overrides it.

| Property | DataFusion default | Lakeserve default | Meaning | Status |
|---|---|---|---|---|
| `datafusion.execution.target_partitions` | the cores of the process | the cores of the processes that run the query | Automatic [parallelism](performance-tuning.md#parallelism) follows the executing process's cores and can use fewer partitions for local grouping, small top-K, and partitioned semi or anti joins. A session `SET`, a `session` entry or a positive `execution.default_parallelism` fixes the target on all processes. `RESET` restores the server default. | Stable |
| `datafusion.optimizer.hash_join_single_partition_threshold` | `1 MiB` (1048576) | `128 MiB` (134217728) on a cluster, else `1 MiB` | Estimated build-side bytes below which a hash join collects its build. On a cluster it proposes joins for pricing; `0` turns pricing off. | Stable |
| `datafusion.optimizer.hash_join_single_partition_threshold_rows` | `131072` | `2000000` on a cluster, else `131072` | The same in rows, used when the byte estimate is missing. | Stable |
| `datafusion.optimizer.enable_single_distinct_to_group_by` | `true` | automatic | With `optimizer.enable_single_distinct_to_group_by = "auto"`, Lakeserve decides per query whether to rewrite a distinct aggregate into a grouping. A session value applies to every query until `RESET`. | Stable |
| `datafusion.execution.time_zone` | none | the server's time zone | Follows `spark.sql.session.timeZone`. Setting it sets the session time zone; `RESET` returns to the server's. | Stable |
| `datafusion.optimizer.use_statistics_registry` | `false` | `true` | Join reordering and join input selection use Lakeserve's statistics. Preset by `optimizer.use_statistics_registry`. | Stable |
| `datafusion.optimizer.expand_views_at_output` | `false` | `true` | Results return `Utf8View` and `BinaryView` columns as `LargeUtf8` and `LargeBinary`. Preset by `optimizer.expand_views_at_output`. | Stable |
| `datafusion.execution.fused_aggregation` | none | `true` | Added in Lakeserve's DataFusion branch: a hash aggregation of fixed-width keys, such as integers, dates and timestamps, and at most one string key, whose aggregates are `count`, `sum`, `avg`, `min` or `max` of numbers runs as one operator in place of its partial aggregation, exchange and final aggregation, which it hands over to when memory runs out. Plans do not change; `EXPLAIN ANALYZE` shows its `fused_*` metrics. | Stable |
| `datafusion.optimizer.hash_join_key_summary_pushdown` | `false` | `true` | Added in Lakeserve's DataFusion branch: scans prune by summaries of join keys as the joins build them, where the scanned files' bounds on the key tell them apart. Preset by `optimizer.hash_join_key_summary_pushdown`. See [join pruning](#joins-pruning). | Stable |
| `datafusion.execution.meta_fetch_concurrency` | `32` | `512` | Files whose metadata a scan reads at once while planning. Preset by `execution.meta_fetch_concurrency`. | Stable |
| `datafusion.execution.spill_compression` | `uncompressed` | `lz4_frame` | Preset by `runtime.temporary_files.compression`. | Stable |
| `datafusion.execution.listing_table_ignore_subdirectory` | `true` | `false` | Listing a directory of files reads its subdirectories too. | Stable |
| `datafusion.execution.parquet.metadata_size_hint` | `512 KiB` (524288) | `64 KiB` (65536) | Preset by `parquet.metadata_size_hint`. | Stable |
| `datafusion.execution.parquet.max_predicate_cache_size` | none | `100 MiB` (104857600) | Preset by `parquet.max_predicate_cache_size`. | Stable |
| `datafusion.execution.parquet.coerce_int96` | none | `us` | Parquet INT96 timestamps are read as microseconds. | Stable |
| `datafusion.execution.parquet.bloom_filter_fpp` | none | `0.05` | Preset by `parquet.bloom_filter_fpp`. | Stable |
| `datafusion.execution.parquet.maximum_parallel_row_group_writers` | `1` | `2` | Preset by `parquet.maximum_parallel_row_group_writers`. | Stable |
| `datafusion.execution.parquet.maximum_buffered_record_batches_per_stream` | `2` | `16` | Preset by `parquet.maximum_buffered_record_batches_per_stream`. | Stable |
| `datafusion.execution.parquet.created_by` | `datafusion version ...` | `lakeserve version ...` | The writer name recorded in Parquet files. | Stable |
| `datafusion.execution.parquet.adaptive_row_filters` | `false` | `true` | Added in Lakeserve's DataFusion branch: the Parquet reader filters while decoding only where measured to pay. Preset by `parquet.adaptive_row_filters`. | Experimental |
| `datafusion.execution.parquet.verified_join_probe` | `true` | `false` | Added in Lakeserve's DataFusion branch: a scan with adaptive row filters may test a completed hash join's build keys exactly. Preset by `parquet.verified_join_probe`. | Experimental |
| `datafusion.runtime.*` | | | Server settings: a session cannot set or reset them. | Stable |

## Spark settings

Spark keys set with `spark.conf.set` or `SET spark...` are kept per session. `spark.conf.get`
returns them, with Spark 4.2's defaults for unset keys. Only the keys below have an effect; others
are stored and returned as given.

A value of the wrong form for a key below fails the `SET` or `spark.conf.set`, and the key keeps
its value: `SET spark.sql.ansi.enabled = maybe` fails with
`spark.sql.ansi.enabled should be boolean, but was maybe`. Booleans and named values (`ANSI`,
`STRICT`, ...) are accepted in any case.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `spark.sql.session.timeZone` | the server's time zone | The session time zone, as in Spark; an invalid zone fails the `SET` or `spark.conf.set`. `SET TIME ZONE` and `datafusion.execution.time_zone` set it too. | Stable |
| `spark.sql.ansi.enabled` | `true` | ANSI mode: errors on overflow, invalid casts and the like, as in Spark. | Stable |
| `spark.sql.storeAssignmentPolicy` | `ANSI` | How values are coerced when written into table columns: `ANSI`, `STRICT` or `LEGACY`. | Stable |
| `spark.sql.defaultColumn.useNullsForMissingDefaultValues` | `true` | Whether an `INSERT` with a column list or `BY NAME` writes NULL for a nullable column that it leaves out and that has no default. | Stable |
| `spark.sql.sources.partitionOverwriteMode` | `STATIC` | Whether `INSERT OVERWRITE` of a partitioned table replaces all partitions (`STATIC`) or only those it writes (`DYNAMIC`); a write's own option takes precedence. | Stable |
| `spark.wap.branch`, `spark.wap.id` | unset | The branch that reads and writes of Iceberg tables with `write.wap.enabled=true` use, or the ID that writes to them are staged under. See [Write-audit-publish](iceberg.md#write-audit-publish). | Experimental |
| `spark.sql.iceberg.snapshot-property.<key>` | unset | Adds `<key>` to the summary of the snapshots that the session's writes commit, as the write option `snapshot-property.<key>` does. | Experimental |
| `spark.sql.iceberg.distribution-mode`, `spark.sql.iceberg.compression-codec`, `spark.sql.iceberg.compression-level`, `spark.sql.iceberg.merge-schema`, `spark.sql.iceberg.shred-variants`, `spark.sql.iceberg.variant-inference-buffer-size` | unset | The session's value of the [Iceberg write option](iceberg.md#write-options) of that name. It goes before the table's property, and a write's own option goes before it. | Experimental |
| `spark.sql.sources.partitionColumnTypeInference.enabled` | `true` | Whether the partition columns of files read by their path, such as `day` in `day=2024-01-02`, have the type of their values. `false` makes them strings. | Stable |
| `spark.sql.sources.default` | `parquet` | The data source format used when a read or write names none. | Stable |
| `spark.sql.mapKeyDedupPolicy` | `EXCEPTION` | What map functions do with duplicate keys: `EXCEPTION` or `LAST_WIN`. | Stable |
| `spark.sql.groupByAliases` | `true` | Whether `GROUP BY` may name select-list aliases. | Stable |
| `spark.sql.groupByOrdinal` | `true` | Whether `GROUP BY 1` refers to the first select-list item. | Stable |
| `spark.sql.legacy.allowParameterlessCount` | `false` | Whether `COUNT()` with no argument is accepted. | Stable |
| `spark.sql.legacy.sizeOfNull` | `true` | Whether `size` and `cardinality` of NULL return -1 when ANSI mode is off. | Stable |
| `spark.sql.execution.arrow.useLargeVarTypes` | `false` | Whether string and binary columns use Arrow's large types. | Stable |
| `spark.sql.caseSensitive` | `false` | Whether the names of columns, common table expressions and DataFrame parameters are matched case-sensitively. | Experimental |
| `spark.sql.timestampType` | `TIMESTAMP_LTZ` | The type of `TIMESTAMP` without a qualifier: `TIMESTAMP_LTZ` or `TIMESTAMP_NTZ`. | Experimental |
| `spark.sql.variable.substitute` | `true` | Whether `${name}` in the text of a statement is the value of the setting `name`. | Stable |
| `spark.sql.crossJoin.enabled` | `true` | Whether a join without a condition is allowed without `CROSS JOIN`. | Experimental |
| `spark.sql.orderByOrdinal` | `true` | Whether `ORDER BY 1` refers to the first select-list item. | Experimental |
| `spark.sql.pivotMaxValues` | `10000` | The most distinct values a `PIVOT` without a value list collects; more is an error. A negative count fails the `SET`. | Experimental |
| `spark.sql.transposeMaxValues` | `500` | The most rows that `transpose` of a DataFrame makes columns of; more is an error. A negative count fails the `SET`. | Experimental |
| `spark.sql.cteRecursionLevelLimit` | `100` | The levels a recursive common table expression may reach when it has no `MAX RECURSION LEVEL`; more is an error. `-1` removes the limit. | Experimental |
| `spark.sql.cteRecursionRowLimit` | `1000000` | The rows at which a recursive common table expression fails, unless a `LIMIT` is directly on it. `-1` removes the limit. | Experimental |
| `spark.sql.legacy.typeCoercion.datetimeToString.enabled` | `false` | Whether non-ANSI comparisons of dates or timestamps with strings cast them to strings. | Experimental |
| `spark.sql.warehouse.dir` | (none; `spark-warehouse` is used) | The default location of managed databases and tables. Unlike Spark, a session may set it. | Experimental |
| `spark.sql.redaction.options.regex` | `(?i)url` | Table property keys whose values are redacted when shown. | Experimental |
| `spark.redaction.regex` | `(?i)secret\|password\|token\|access[.]?key` | Property keys and values that are redacted when shown. | Experimental |
| `spark.lakeserve.sql.exactSparkCompatibility` | `false` | Whether functions with a faster algorithm than Spark's use Spark's, to match exactly: `approx_percentile` uses Spark's quantile summaries instead of a t-digest, and `abs` of negative decimals wider than 34 digits rounds as Spark 4.1 does. | Experimental |
| `spark.sql.shuffle.partitions` | `200` | Accepted and checked to be a positive integer, but unused: joins and aggregations need no shuffle partition count. See `datafusion.execution.target_partitions`. | Not implemented |
| `lakeserve.capabilities.view_storage_credentials` | `true` | Read-only: reports that `CREATE TEMPORARY VIEW ... USING iceberg OPTIONS (...)` reads with the storage credentials its options give. Setting or unsetting it fails. | Stable |
