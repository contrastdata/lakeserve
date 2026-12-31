# Internal settings

These settings exist for testing, diagnostics and tuning by Lakeserve developers. They are not
part of the supported surface and may change or disappear in any release. The supported settings
are on [session settings](sql-settings.md) and [server configuration](configuration.md), which
explain how to set a key.

## Session settings

### Parallelism and placement

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.replicated_rows_inline_max_size` | `256 KiB` (262144) | Cluster | Most Arrow bytes of in-memory build rows (a `VALUES` list, local relation or pruned build) a stage's plan carries to every worker. Larger rows stay on the coordinator or are sent to each worker once. | Internal |
| `lakeserve.distributed.top_n_scan_parts` | `8` | Both | Parts a scan below a top-N splits each file range into, reading likely first rows first and skipping the rest by the top-N's filter. Below 2, ranges are read whole. | Internal |
| `lakeserve.distributed.dynamic_scans_tail` | `0.25` | Cluster | Share of each worker's pieces of a steered scan, by bytes, its smallest, that the coordinator holds back and grants as workers ask; a worker starts with at least two pieces per stream. | Internal |
| `lakeserve.distributed.dynamic_scans_min_bytes` | `64 MiB` (67108864) | Cluster | Fewest bytes per worker of a split scan for its pieces to move. | Internal |
| `lakeserve.distributed.dynamic_scans_cold_us` | `100000` | Cluster | Store wait in microseconds until the worker measures it on scans with peer reads. Changing either cold setting fixes the prices, with at most 2000 µs for a held peer read. | Internal |
| `lakeserve.distributed.dynamic_scans_cold_percent` | `200` | Cluster | Store read time as a percentage of warm read time, excluding the fixed wait. Held peers use measured rates, or at most 120% without measurements or with fixed prices. | Internal |
| `lakeserve.distributed.dynamic_scans_prior_rate` | `128 MiB` (134217728) | Cluster | Bytes per second a scan's stream is taken to read until it has measured its own rate. | Internal |
| `lakeserve.distributed.scan_bytes_in_flight` | `0` | Both | Bytes a Parquet scan through the block cache keeps in flight. `0` uses twice the store's measured delivery rate times its first-byte latency, at least 16 MiB. No effect without a block cache. | Internal |

### Joins: distribution

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.costed_join_max_build_bytes` | `0` | Cluster | Estimated hash-table bytes a collected build may take per worker. `0` uses 1/256 of the smallest worker memory limit (512 MiB if none is reported), at least `hash_join_single_partition_threshold`. | Internal |
| `lakeserve.distributed.costed_join_demotion_margin` | `0` | Cluster | How many times costlier repeating a collected build must be than exchanging both sides before pricing partitions it. `0` (or any value not above 0) uses 2. | Internal |
| `lakeserve.distributed.costed_join_exchange_bytes` | `0` | Cluster | Extra cost, in bytes, that pricing charges each exchanged input beyond its size. `0` uses 128 MiB. | Internal |
| `lakeserve.distributed.costed_join_every_replicated_build` | `true` | Cluster | Whether pricing also considers builds other than filtered scans (aggregations, unions, joins) and those of right, right semi, right anti and right mark joins. | Internal |
| `lakeserve.distributed.costed_join_filter_groups` | `true` | Cluster | Whether a selective inner-join dimension also filters the probe before a DISTINCT or grouping on its keys, when pricing says it saves work and the keys fit the budget. | Internal |
| `lakeserve.distributed.costed_join_grouping_locality` | `true` | Cluster | Whether pricing credits an exchanged inner join with the groups that the aggregation above it need not send between workers, because the join's exchange brings their rows together. | Internal |
| `lakeserve.distributed.costed_join_grouping_margin` | `0` | Cluster | How many times the price of exchanging a join the groups it spares must be worth for `costed_join_grouping_locality`. `0` (or any value not above 0) uses 0.5. | Internal |
| `lakeserve.distributed.adaptive_join_min_probe_bytes` | `1 GiB` (1073741824) | Cluster | Least estimated probe-side bytes for which `adaptive_join_distribution` runs a build first. | Internal |
| `lakeserve.distributed.build_once_min_bytes` | `256 MiB` (268435456) | Cluster | Least saving, in decoded bytes times the workers beyond the first, for `build_once`. Each row counts as at least 16 bytes, however narrow its columns. | Internal |
| `lakeserve.distributed.build_once_weigh_sending` | `true` | Cluster | Whether a build chosen only by `build_once` is dropped once sending its rows would cost more bytes than it saves. | Internal |
| `lakeserve.distributed.repeated_parts` | `true` | Cluster | Whether a part that a query computes more than once (a common table expression read in several places) is evaluated once before the rest of the query and its rows sent to each worker in place of every copy, where the copies it saves read at least `build_once_min_bytes` and a tenth of the query's scans, it reads no runtime filter filled outside it, and its rows stay within `repeated_parts_max_bytes`. | Internal |
| `lakeserve.distributed.repeated_parts_max_bytes` | `256 MiB` (268435456) | Cluster | Most bytes of rows of a part that `repeated_parts` evaluates first; past it, the part is let go and its copies run as planned. | Internal |

### Joins: runtime filters

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.runtime_filter_scan_wait_ms` | `500` | Cluster | How long a producer waits for the filter of a small collected join (no exchange under its build, at most `runtime_filter_scan_max_rows` rows) before reading, so its scans can prune. `0` leaves scans unfiltered. | Internal |
| `lakeserve.distributed.runtime_filter_scan_max_rows` | `1048576` | Cluster | Most rows, by file statistics, such a build may read for producers to wait. The build must also keep at most half the rows it reads, by estimate. | Internal |
| `lakeserve.distributed.runtime_filter_scan_partitioned_wait_ms` | `100` | Cluster | How long a producer waits for the filter of a partitioned join with a small build (at most `runtime_filter_scan_partitioned_max_rows` estimated rows). A later filter whose summaries likely rule out most of the probe side (see below) is applied as it arrives, to the files and row groups the scans have yet to read; any other is left to the writer. `0` leaves such scans unfiltered. | Internal |
| `lakeserve.distributed.runtime_filter_scan_partitioned_max_rows` | `8388608` | Cluster | Most estimated build rows of a partitioned join whose filter producers wait for. | Internal |
| `lakeserve.distributed.runtime_filter_scan_summary_wait_ms` | `1000` | Cluster | How long a producer waits at least for a filter it waits for at all (the two waits above) whose summaries of its keys likely rule out most of the probe side: its join keeps them only where the scans have files whose bounds on the key tell them apart, and its build is estimated at no more than one key for every four pages of the probe side (about 20,000 rows each), since more keys likely hit most pages. The scans then skip whole files, row groups and pages. A build that gives up on its filter ends the wait at once; such a filter, later, is applied as it arrives. A build estimated past the rows its workers summarize (about a million each) waits as one without summaries. [Registered scans](cluster.md#extension-operators) wait as long for a build that reads at most `runtime_filter_scan_max_rows` rows and keeps at most half of them, as they may look its keys up. | Internal |
| `lakeserve.distributed.runtime_filter_scan_inject` | `true` | Cluster | Whether a runtime filter is placed in the scans its keys come from when no dynamic filter reached them (semi and anti joins, joins above an aggregate or another join). | Internal |
| `lakeserve.distributed.runtime_filter_scan_forwarded_wait_ms` | `10000` | Cluster | How long the producers of a stage that a join's probe stage reads wait for the join's filter when its keys reach their scans through it (an aggregate grouped by them, as `x IN (SELECT k ... GROUP BY k HAVING ...)`). Not forwarded when the build side aggregates a table those scans read by the same keys (or joins such aggregations on them), or would itself wait for them. A later filter is applied by the probe exchange's writer alone. `0` forwards none. | Internal |
| `lakeserve.distributed.runtime_filter_scan_forwarded_min_ratio` | `64` | Cluster | How many times the build side's estimated rows those producers must read, by file statistics, for the filter to be forwarded to their scans. | Internal |

### Joins: pruning

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.join_pruning_max_summary_rows` | `67108864` | Both | Most rows of a build past the caps still read into a pruning key summary; past this the build is abandoned. | Internal |
| `lakeserve.distributed.join_pruning_max_shared_bytes` | `64 MiB` (67108864) | Cluster | Most bytes of evaluated builds a query sends its workers in total (rows times workers). A build past it keeps only its key summary if that prunes, else is dropped. | Internal |
| `lakeserve.distributed.join_pruning_computing_builds_at_once` | `0` | Both | Most builds that join, aggregate, sort or window evaluated at once. `0` means no limit. | Internal |
| `lakeserve.distributed.join_pruning_share_builds` | `true` | Cluster | Whether an evaluated build larger than `replicated_rows_inline_max_size` is sent to each worker once. When off, workers build it as planned and `build_once` selects nothing. | Internal |
| `lakeserve.distributed.join_pruning_share_up_to_collected` | `true` | Cluster | With `join_pruning_share_builds`, whether builds keep rows up to the collected-join thresholds, not just the `join_pruning_max_build_*` caps. | Internal |
| `lakeserve.distributed.join_pruning_retry_builds_alone` | `true` | Both | Whether a build that ran out of memory beside others is retried alone. | Internal |
| `lakeserve.distributed.join_pruning_summarize_past_caps` | `true` | Both | Whether a build past the caps is read on into a pruning key summary rather than abandoned. | Internal |
| `lakeserve.distributed.join_pruning_early_exit` | `true` | Both | Whether a build read only to prune stops once its keys rule out nothing (tested at 65,536 rows, at the caps, and every 1,048,576 rows). | Internal |
| `lakeserve.distributed.join_pruning_skip_unprunable` | `true` | Both | Whether joins are selected only for scans whose units' key bounds differ, or that are bucketed on a key. | Internal |
| `lakeserve.distributed.join_pruning_row_groups` | `true` | Both | Whether pruning also tests row-group bounds from footers cached at planning. | Internal |
| `lakeserve.distributed.join_pruning_chains` | `true` | Both | Whether a join reading another selected join's filter runs after it, using key summaries. In one process with `predicate_transfer` on, that rule passes such filters instead. | Internal |
| `lakeserve.distributed.join_pruning_placement` | `true` | Cluster | Whether a pruned query is placed by its pre-pruning work, with pruned scan ranges split at row groups to fill the workers' cores. Also makes every query's worker estimate ignore the few-ranges rule of `single_worker_threshold`. | Internal |
| `lakeserve.distributed.join_pruning_replicate_by_bytes_before` | `true` | Cluster | Whether a pruned scan is weighed against `replicated_scan_max_size` by its bytes before pruning. | Internal |
| `lakeserve.distributed.key_summary_follows_pruning` | `true` | Cluster | With `datafusion.optimizer.hash_join_key_summary_pushdown` on, whether joins' own key summaries are kept only in queries join pruning acted on. Runtime filters summarize keys for the scans of other stages either way. | Internal |

### Reuse of results

For tests and for join pruning.

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.reuse.verify` | `false` | Both | For tests: a query that reuses a result also recomputes it and fails if the rows differ (in any order). Saves no time. | Internal |
| `lakeserve.reuse.pruning_keys` | `true` | Both | With `join_pruning` on and `join_builds = true` (not `auto`), whether a deterministic build's pruning keys are reused across queries. | Internal |

### Group and window limits

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.distributed.group_limit_key_rows` | `8192` | Cluster | Most rows the key query reads per input partition: eight per wanted key over all partitions, at least 256 and at most this. | Internal |
| `lakeserve.distributed.group_limit_key_query_ms` | `250` | Cluster | Milliseconds the key query may run before it stops and every group is aggregated. | Internal |
| `lakeserve.distributed.group_limit_key_memory_secs` | `900` | Cluster | Seconds a coordinator remembers that a key query found too few keys or timed out, so a later query grouping the same rows the same way skips it. `0` remembers nothing. | Internal |

### Optimizer rules

Keys of predicate transfer.

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.optimizer.predicate_transfer_max_held_bytes` | `1 GiB` (1073741824) | One process | Most bytes of rows one input holds while building its filter; past it, it passes no filter. | Internal |
| `lakeserve.optimizer.predicate_transfer_max_bloom_bytes` | `64 MiB` (67108864) | One process | Largest Bloom filter one input passes on; past it, the filter holds only key bounds. | Internal |
| `lakeserve.optimizer.predicate_transfer_max_eager_share` | `0.3` | One process | Largest size, as a share of the input it joins with, at which an input may run ahead to pass a filter. | Internal |
| `lakeserve.optimizer.listed_join_scan_min_files` | `0` | One process | Fewest data files at which a scan in a read-only query of several tables reads its files as they are listed, as a single-table query does, instead of from a list chosen at planning. Such a scan starts sooner, but planning-time join pruning and reuse by files do not see it. `0` turns this off. | Internal |

### Diagnostics and failure handling

Diagnostic keys.

| Property | Default | Applies to | Meaning | Status |
|---|---|---|---|---|
| `lakeserve.optimizer.keep_plans.verify` | `false` | Both | For tests: a query whose optimized plan was kept (`lakeserve.optimizer.keep_plans.enabled`) is resolved and optimized all the same, and fails if that gives another plan or other column names; so is one that runs a copy of a kept physical plan (`lakeserve.optimizer.keep_plans.physical`). Saves no time. | Internal |
| `lakeserve.optimizer.history_plan` | `auto` | Both | How queries use `optimizer.history_statistics`: `auto` (the server decides, timing alternatives with `validate_plans`), or pinned to `with_history`, `without_observed_joins` or `without_history` to reproduce or test a plan. EXPLAIN shows the next run's plan. | Internal |
| `lakeserve.optimizer.log_wanted_column_groups` | `false` | Both | Whether planning logs, once per scan, each column group it estimated a join or aggregation on without a joint count: `wanted column group: table=<location> columns=<a,b> use=<join\|aggregate>`. | Internal |

## Server configuration

### Execution

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `execution.repartition_buffer_size` | `16` | Batches buffered for each output partition of a round-robin repartition. | Internal |

### Optimizer

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `optimizer.history_statistics.max_drift` | `0.2` | Share by which a table's rows may have changed for an observation to serve. | Internal |
| `optimizer.history_statistics.switch_margin` | `1.5` | How many times cheaper a history-corrected join order must be predicted for the reorder to take it; `0` takes any cheaper one. | Internal |
| `optimizer.history_statistics.join_reorder` | `true` | Whether join reorder uses the rows observed of joins. | Internal |

### Iceberg

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `iceberg.manifest_prefetch_on_refresh` | `true` | Whether a background refresh that finds a new manifest list for a previously read table loads it and its data manifests. | Internal |

### Memory

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `memory.huge_page_min_allocation` | `8388608` (8 MiB) | Allocations of at least this many bytes, and at least 2 MiB, get their own mappings that ask for huge pages, under every `huge_pages` but `never`. | Internal |
| `memory.huge_page_slack_fraction` | `0.2` | Under `auto`, share of the server's memory huge-page slack may reach near the budget before falling back to `advised`; above 0 and at most 1. | Internal |

### Block cache

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `block_cache.fetch_concurrency` | from the read budget: 128 to 256 | Blocks' worth of bytes (2 MiB each) fetched from object storage at once; at least 1. | Internal |
| `block_cache.disk.write_queue_size` | twice the fetch window's bytes, at least 256 MiB | Bytes of fetched blocks waiting to be written; blocks beyond it are not written. The default gives what it takes beyond a third of the read budget back to queries that need the memory; a size set here does not. `0` writes none. | Internal |
| `block_cache.disk.writer_threads` | `4` | Threads that write fetched blocks; `0` uses the I/O runtime's blocking threads. | Internal |
| `block_cache.disk.index_share` | `0.1` | Share of `size` reserved for footers, page indexes, Bloom filters and object metadata, which data blocks do not evict; between 0 and 1. | Internal |
| `block_cache.prefetch.speculative_chunk_bytes` | `8388608` (8 MiB) | With the columns a decoder reads first, its row group's other columns of up to this many bytes are prefetched; `0` for none. | Internal |
| `block_cache.prefetch.read_ahead_bytes` | `33554432` (32 MiB) | Bytes of later row groups of a file kept prefetched; `0` for none. | Internal |
| `block_cache.prefetch.files_ahead` | `2` | Files, or parts of files, a scan plans ahead of the one it reads; at least 1. | Internal |
| `block_cache.prefetch.complete_blocks` | `true` | Whether the rest of a partly fetched block is fetched when there is spare room. | Internal |

### Admission

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `admission.background_max_queued` | `4` | Background queries that may wait for a place or an exclusive memory retry. | Internal |
| `admission.cpu_slots.slots` | `0` | CPU slots; `0` for one per core. | Internal |
| `admission.cpu_slots.weight_half_ms` | `500` | Milliseconds per slot after which a query's weight is half a new query's. | Internal |
| `admission.cpu_slots.weight_exponent` | `1.0` | How steeply a query's weight falls after that. | Internal |
| `admission.cpu_slots.weight_floor` | `0.0625` | Least weight of a query, relative to a new one's. | Internal |
| `admission.cpu_slots.tick_us` | `1000` | Microseconds between divisions of the slots while queries want more than there are; at least 100. | Internal |
| `admission.cpu_slots.demand_hold_ms` | `5` | Milliseconds a query's demand is held at its peak. | Internal |
| `admission.cpu_slots.fair_floor` | `0.5` | Share of an equal division that every query wanting slots keeps. | Internal |
| `admission.cpu_slots.older_ratio` | `8.0` | Weight ratio past which a query counts as older and gives way; at least 1.5. | Internal |
| `admission.cpu_slots.memory_yield` | `budget` | Memory pressure at which slots stop limiting, so waiting tasks can release memory: `budget`, `hard_limit` or `never`. | Internal |

### Mesh

| Property | Default | Meaning | [Status](README.md#status) |
|---|---|---|---|
| `mesh.connections_per_peer` | `8` | Connections a worker keeps to each other worker, over which it spreads exchange streams. | Internal |
| `mesh.threads` | `8` | Threads that drive a node's mesh connections. | Internal |
