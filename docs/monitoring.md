# Monitoring

A Lakeserve server exposes:

- Prometheus metrics, when started with `--metrics-address`
- logs on standard error, optionally exported through OpenTelemetry (`telemetry.*` settings or
  `LAKESERVE_TELEMETRY__*` environment variables)
- Lakeserve sections in `EXPLAIN` output
- system tables you query with SQL

See [Status](README.md#status) for the Status column.

## Metrics endpoint

`lakeserve coordinator` and `lakeserve worker` serve Prometheus text format at `GET /metrics`
when given `--metrics-address ADDR`:

```sh
lakeserve coordinator --metrics-address 0.0.0.0:9464
curl -s http://127.0.0.1:9464/metrics
```

- There is no default address. `lakeserve start` has no metrics endpoint.
- No password, no TLS. Other paths return `404`.
- `Content-Type: text/plain; version=0.0.4; charset=utf-8`.
- Up to 64 connections at once. A connection that sends no request headers for 30 seconds is
  closed.

Metrics have no labels unless the Labels column lists some. Counters start at process start. A
group whose condition does not hold on a node is absent from that node's output.

### Queries and admission

Present on coordinators only.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_queries_total` | counter | `outcome`: `finished`, `failed`, `cancelled` | Queries the coordinator answered, by outcome. | Stable |
| `lakeserve_query_seconds_total` | counter | | Time from request to last response, summed over queries. | Stable |
| `lakeserve_admission_admitted_total` | counter | | Admissions granted, at once or after waiting. An HTTP insert that yields its slot during upload counts again when it resumes. | Stable |
| `lakeserve_admission_waited_total` | counter | | Queries admitted after waiting for a place. | Stable |
| `lakeserve_admission_wait_seconds_total` | counter | | Total time queries spent waiting. | Stable |
| `lakeserve_admission_refused_total` | counter | `reason`: `queue_full`, `expected_wait`, `timeout`, `shed` | Queries refused with a retryable error: full queue, expected wait too long, wait timed out, or shed under overload. | Stable |
| `lakeserve_admission_running` | gauge | | Queries that hold a place to run. | Stable |
| `lakeserve_admission_queued` | gauge | | Queries waiting for a place. | Stable |
| `lakeserve_admission_overloaded` | gauge | | `1` while the queue is overloaded (newest waiters go first, old ones are shed), else `0`. | Stable |
| `lakeserve_memory_admission_wait_seconds` | histogram | `priority`: `interactive`, `background` | Time queries waited for the memory their plans need before they started (see [capacity](capacity.md#waiting-for-memory)). | Experimental |
| `lakeserve_memory_admission_needs_total` | counter | `source`: `exact`, `shape`, `prior`, `small` | Queries admitted on memory, by where their need came from: runs of the same plan, runs of the plan with other literals, or for a plan never seen, a guess for one that holds state or little for one that streams. | Experimental |
| `lakeserve_memory_admission_waiting` | gauge | `priority`: `interactive`, `background` | Queries waiting for memory. | Experimental |
| `lakeserve_memory_admission_progress_starts_total` | counter | | Queries that started without room for their need, as the first to wait while no query admitted on memory ran. | Experimental |
| `lakeserve_memory_admission_overdue_starts_total` | counter | | Queries that started without room for their need, as the first to wait after waiting 60 seconds. At most one starts so every 5 seconds. | Experimental |

### Memory

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_process_resident_bytes` | gauge | | Resident memory of the process. Absent where the OS figure cannot be read. | Stable |
| `lakeserve_process_anonymous_resident_bytes` | gauge | | Resident memory not mapped from files. | Stable |
| `lakeserve_process_swapped_bytes` | gauge | | Anonymous memory swapped out by the kernel. | Stable |
| `lakeserve_memory_allocated_bytes` | gauge | | Bytes held through the allocator, as it counts them. | Stable |
| `lakeserve_memory_allocated_peak_bytes` | gauge | | Peak of `lakeserve_memory_allocated_bytes`. | Stable |
| `lakeserve_memory_slack_bytes` | gauge | | Bytes held beyond the allocator's count, such as freed pages it keeps. | Stable |
| `lakeserve_query_memory_held_bytes` | gauge | | Bytes running queries hold, including others' allocations they hold. | Stable |
| `lakeserve_query_memory_adopted_bytes` | gauge | | Bytes running queries hold that other threads allocated for them, such as block cache reads. | Stable |
| `lakeserve_query_memory_reserved_bytes` | gauge | | Bytes running queries have reserved from the query memory pool. The server's own [insert reservations](#inserts) are reported separately. | Stable |
| `lakeserve_query_memory_granted_bytes` | gauge | | Bytes running queries were granted when admitted on memory, which the budget counts as theirs until they end. | Experimental |
| `lakeserve_heavy_queries` | gauge | | Running queries that hold more memory than a light query may. | Stable |
| `lakeserve_scan_gate_waiting_reads` | gauge | | Scan reads waiting for memory to fall below the budget. | Stable |
| `lakeserve_memory_reclaims_total` | counter | | Times the server made operators spill to free memory. | Stable |
| `lakeserve_memory_reclaimed_bytes_total` | counter | | Bytes freed by making operators spill. | Stable |
| `lakeserve_memory_reclaim_waits_total` | counter | | Memory requests that waited for a reclaim. | Stable |
| `lakeserve_memory_cancelled_queries_total` | counter | | Queries cancelled to stay below the hard limit, largest holder first. | Stable |

No metric reports spill files. The reclaim counters count only spilling the server asks for.

### CPU slots

Present when `admission.cpu_slots.mode` is not `off` (on by default).

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_cpu_slots_divisions_total` | counter | | Divisions of the CPU slots between queries. | Experimental |
| `lakeserve_cpu_slots_contended_divisions_total` | counter | | Divisions that limited a query because demand exceeded the node's slots. | Experimental |
| `lakeserve_cpu_slots_parks_total` | counter | | Times a task of a query waited for a CPU slot. | Experimental |
| `lakeserve_cpu_slots_waited_seconds_total` | counter | | Time tasks of queries waited for a CPU slot. | Experimental |
| `lakeserve_cpu_slots_memory_yields_total` | counter | | Times memory pressure lifted every CPU slot limit. | Experimental |
| `lakeserve_cpu_slots_long_polls_total` | counter | | Polls that held a CPU slot for 10 ms or longer. | Experimental |
| `lakeserve_cpu_slots_longest_poll_seconds` | gauge | | The longest such poll. | Experimental |
| `lakeserve_cpu_slots_queries` | gauge | | Queries the CPU slots know. | Experimental |
| `lakeserve_cpu_slots_waiting_tasks` | gauge | | Tasks waiting for a CPU slot at the last division. | Experimental |
| `lakeserve_cpu_slots_contended` | gauge | | `1` if the last division limited a query, else `0`. | Experimental |

### Inserts

Present on a server that buffers inserts (see [inserting rows](ingest.md)).

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_insert_statements_total` | counter | | Inserts whose rows were buffered to be committed together. | Experimental |
| `lakeserve_insert_rows_total` | counter | | Rows of those inserts. | Experimental |
| `lakeserve_insert_commits_total` | counter | `outcome`: `committed`, `failed` | Commits of buffered inserts. | Experimental |
| `lakeserve_insert_refused_total` | counter | | Inserts refused with a retryable error, as the buffer or the table's backlog of small files was full. | Experimental |
| `lakeserve_insert_table_full_total` | counter | | Refusals due to a table's buffer limit, included in refused inserts. | Experimental |
| `lakeserve_insert_backlog_total` | counter | | Refusals due to a table's small files, included in refused inserts. | Experimental |
| `lakeserve_insert_writer_jobs_total` | counter | | Successful writer jobs that prepared files ahead of publication. | Experimental |
| `lakeserve_insert_staged_files_total` | counter | | Data files prepared by those jobs, including files whose publication later fails. | Experimental |
| `lakeserve_insert_staged_input_bytes_total` | counter | | Fitted Arrow bytes consumed by completed staged writer jobs. | Experimental |
| `lakeserve_insert_staged_data_bytes_total` | counter | | Encoded data file bytes from those jobs, including Parquet footers. | Experimental |
| `lakeserve_insert_staged_commits_total` | counter | | Snapshots published separately from their writer jobs. | Experimental |
| `lakeserve_insert_combined_commits_total` | counter | | Successful snapshots that combined at least two writer jobs. | Experimental |
| `lakeserve_insert_writer_seconds_total` | counter | | Time in separate writer jobs, including admission and failures. | Experimental |
| `lakeserve_insert_collection_seconds_total` | counter | | Time waiting for more rows between file production and publication. | Experimental |
| `lakeserve_insert_publish_seconds_total` | counter | | Time publishing prepared files, including admission, retries and failures. | Experimental |
| `lakeserve_insert_queue_seconds_total` | counter | | Time from the first waiting statement of each group to the start of its commit, summed over groups. | Experimental |
| `lakeserve_insert_commit_seconds_total` | counter | | Time from the first writer through publication, including admission, collection between jobs and failures. | Experimental |
| `lakeserve_insert_buffered_bytes` | gauge | | Bytes reserved for inserts, including HTTP uploads, pressure checks, running writes and retained writer output. | Experimental |
| `lakeserve_insert_overlap_bytes` | gauge | | Additional query pool bytes reserved while [converting input](ingest.md#upload-memory). Add to `lakeserve_insert_buffered_bytes` for the combined reservation. | Experimental |
| `lakeserve_insert_tables` | gauge | | Tables whose inserts the server buffers. | Experimental |

On a steady workload, divide the rate of buffered statements by the rate of commits
across both outcomes to estimate statements per group. Divide the queue and commit time
rates by the same commit rate to see how long the oldest statement waits before
work starts and how long the whole commit takes. Use an interval spanning several complete groups.
These group measurements cover all tables on this coordinator and exclude direct commits.

Compare the rates of [staged and combined commits](ingest.md#writing-files-before-publishing).
Automatic batching keeps groups ending in a small statement on the ordinary
write path. It publishes a staged job immediately unless a second job
is ready and fits the time, size and memory limits. Only explicit writer
triggers can spend time collecting more input between jobs. High collection
time with few combined commits can mean producers are waiting for replies.
Compare a shorter window or more concurrent requests. On a
run without failures, divide the publication time rate by the staged commit rate
to measure the average cost of publishing prepared files.

Divide the rate of `lakeserve_insert_staged_data_bytes_total` by the rate of
`lakeserve_insert_staged_files_total` to get the mean size of a staged file.
Dividing the staged input byte rate by the data byte rate instead estimates how
many fitted bytes are needed per encoded byte. Both ratios cover completed writer
jobs across the coordinator, including jobs whose publication later fails.
Single-job appends that write and publish together contribute to neither ratio.

### Object storage and block cache

Object store counters count requests to remote (S3) stores.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_object_store_get_requests_total` | counter | | GET requests that reached remote object stores after cache lookups. | Stable |
| `lakeserve_object_store_get_bytes_total` | counter | | Bytes requested from remote object stores. | Stable |
| `lakeserve_object_store_head_requests_total` | counter | | HEAD requests sent. | Stable |
| `lakeserve_object_store_list_requests_total` | counter | | LIST requests sent. | Stable |
| `lakeserve_object_store_write_requests_total` | counter | | Write requests sent. | Stable |
| `lakeserve_block_cache_disk_read_bytes_total` | counter | | Bytes the block cache read from its files, through the page cache. | Stable |
| `lakeserve_block_cache_disk_blocking_read_bytes_total` | counter | | Bytes of those reads done on blocking threads, mostly page cache misses. | Stable |
| `lakeserve_block_cache_disk_blocking_opens_total` | counter | | Cache files opened on blocking threads because opening them had to wait for the disk. | Stable |
| `lakeserve_block_cache_disk_write_bytes_total` | counter | | Bytes the block cache wrote to its files. | Stable |
| `lakeserve_block_cache_disk_dropped_bytes_total` | counter | | Bytes of fetched blocks not written because the write queue was full, or because queries needed the memory they waited in. | Stable |
| `lakeserve_block_cache_prefetch_fetched_bytes_total` | counter | | Bytes of blocks fetched ahead of reads. | Stable |
| `lakeserve_block_cache_prefetch_advised_bytes_total` | counter | | Bytes of block files the page cache was asked to read ahead. | Stable |
| `lakeserve_block_cache_prefetch_skipped_bytes_total` | counter | | Bytes not fetched ahead: the write queue was too full, or enough fetches were already ahead. | Stable |
| `lakeserve_block_cache_completed_bytes_total` | counter | | Bytes fetched to complete partly fetched blocks while no other fetch was in flight. | Stable |
| `lakeserve_block_cache_peer_reads_total` | counter | | Reads of blocks of ranges other workers own, asked of those workers' caches (`peer_cache_reads`). | Stable |
| `lakeserve_block_cache_peer_read_bytes_total` | counter | | Bytes other workers' caches returned to those reads. | Stable |
| `lakeserve_block_cache_peer_admitted_bytes_total` | counter | | Of those, bytes the block cache kept, as blocks read from peers a second time lately. | Stable |
| `lakeserve_block_cache_peer_held_reads_total` | counter | | Reads from other workers' caches of blocks they held, answered before object storage was asked. | Stable |
| `lakeserve_block_cache_peer_held_read_bytes_total` | counter | | Bytes of those reads. | Stable |
| `lakeserve_block_cache_peer_held_read_micros_total` | counter | | Microseconds from asking for those reads to their last byte; with the reads and bytes, the latency and rate of reads from peers' caches. | Stable |
| `lakeserve_block_cache_peer_read_failures_total` | counter | | Reads from other workers' caches that failed, or returned other bytes than asked, and went to object storage. | Stable |
| `lakeserve_block_cache_peer_read_declines_total` | counter | | Reads from other workers' caches that the owner declined, as it could not serve them without waiting, and that went to object storage at once. | Stable |
| `lakeserve_block_cache_peer_read_hedges_total` | counter | | Reads from other workers' caches not answered within an object store request's time, which then asked object storage as well. | Stable |
| `lakeserve_block_cache_peer_read_store_wins_total` | counter | | Of those, reads that object storage answered first. | Stable |
| `lakeserve_block_cache_peer_served_total` | counter | | Reads of blocks this worker owns served to other workers. | Stable |
| `lakeserve_block_cache_peer_served_bytes_total` | counter | | Bytes served to other workers. | Stable |
| `lakeserve_block_cache_peer_served_micros_total` | counter | | Microseconds the block cache took to read what it served to other workers, from asking for it to its last byte. | Stable |
| `lakeserve_block_cache_peer_served_cpu_nanos_total` | counter | | Thread CPU nanoseconds polling cache reads for peers on Linux, excluding waiting and transport. | Stable |
| `lakeserve_block_cache_peer_fetching_reads_total` | counter | | Reads answered by a peer that had to fetch the data. | Stable |
| `lakeserve_block_cache_peer_fetching_read_bytes_total` | counter | | Bytes read from peers that had to fetch the data. | Stable |
| `lakeserve_block_cache_peer_fetching_read_micros_total` | counter | | Microseconds waiting for reads answered by peers that had to fetch the data. | Stable |
| `lakeserve_block_cache_peer_refused_total` | counter | | Reads from other workers that the cache declined: it could not serve them without waiting for its fetches, or serves as many as it may at once. | Stable |
| `lakeserve_block_cache_peer_refused_late_total` | counter | | Of those, reads of blocks the cache held whose bytes, behind those it was already sending that worker, would have arrived after the worker asked object storage as well. The worker reads them from object storage at once. | Experimental |
| `lakeserve_block_cache_peer_slice_reads_total` | counter | | Of the reads asked of other servers' caches, those of footers, page indexes and other small reads: of a worker that read the file before, or of the coordinator that planned its scan. | Stable |
| `lakeserve_block_cache_peer_slice_held_reads_total` | counter | | Of those, reads that the server asked held, answered before object storage was asked. The `peer_held` metrics do not count them. | Stable |
| `lakeserve_block_cache_read_buffer_bytes` | gauge | | Bytes held by ranged reads until their readers release them. | Stable |
| `lakeserve_block_cache_prefetch_held_bytes` | gauge | | Bytes of prefetched blocks kept in memory for their first reads. | Stable |

### Catalog and table metadata

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_iceberg_manifest_cache_bytes` | gauge | | Estimated bytes of decoded Iceberg manifests held. | Stable |
| `lakeserve_iceberg_manifest_cache_limit_bytes` | gauge | | Size limit of the manifest cache. | Stable |
| `lakeserve_iceberg_position_delete_cache_bytes` | gauge | | Estimated bytes of decoded Iceberg deletes held, and of the keys of equality deletes while data files are looked up in them, which the limit does not count. | Stable |
| `lakeserve_iceberg_position_delete_cache_limit_bytes` | gauge | | Size limit of the position delete cache. | Stable |
| `lakeserve_parquet_metadata_cache_bytes` | gauge | | Estimated bytes of decoded Parquet footers and page indexes held. | Stable |
| `lakeserve_parquet_metadata_cache_limit_bytes` | gauge | | Size limit of the Parquet metadata cache. | Stable |

#### Decompressed Parquet pages

Present when `parquet.decompressed_pages.enabled` is true (default) and the node has a block
cache or a single-process server enables `parquet.decompressed_pages.local`. The counters cover
both kinds of reads. To measure the share of bytes served from memory, divide the increase in
`hit_bytes_total` by the combined increases in `hit_bytes_total` and `decompressed_bytes_total`.
A hit still reads the compressed file data. A scan that finds a column among the
[decoded batches](#decoded-parquet-batches) asks for none of its pages.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_parquet_decompressed_pages_hits_total` | counter | | Pages read decompressed from the cache. | Stable |
| `lakeserve_parquet_decompressed_pages_hit_bytes_total` | counter | | Bytes of those pages. | Stable |
| `lakeserve_parquet_decompressed_pages_misses_total` | counter | | Pages not in the cache, so decompressed. | Stable |
| `lakeserve_parquet_decompressed_pages_decompressed_bytes_total` | counter | | Bytes decompressed on a miss. | Stable |
| `lakeserve_parquet_decompressed_pages_decompress_nanoseconds_total` | counter | | Nanoseconds spent decompressing on a miss. | Stable |
| `lakeserve_parquet_decompressed_pages_admitted_total` | counter | | Pages kept because they were read at least twice recently. | Stable |
| `lakeserve_parquet_decompressed_pages_declined_total` | counter | | Pages skipped on first read, when the page cannot fit or when the scan bypasses admission. | Stable |
| `lakeserve_parquet_decompressed_pages_bytes` | gauge | | Bytes of decompressed pages held. | Stable |
| `lakeserve_parquet_decompressed_pages_capacity_bytes` | gauge | | Current capacity: the lower of the target and what queries leave. | Stable |
| `lakeserve_parquet_decompressed_pages_target_bytes` | gauge | | Target based on measured savings and recent page fills. | Stable |

#### Decoded Parquet batches

Present on a single-process server that keeps decoded columns of local Parquet files
(`parquet.decoded_batches.enabled`, on by default). A batch is up to `execution.batch_size` rows
of one column. Scans that an index or page statistics narrow to some pages keep the batches they
fetched all pages of. A batch of up to 256 distinct strings, as of a dictionary-encoded page, is
held as those strings and a byte per row.

Once they no longer fit, the server simulates two rules on a few of the batches and follows the
one that has saved more decoding lately. One keeps the batches with the shortest time between
reads, which suits a query that is repeated. The other keeps those read most often, which suits
many queries that take turns. If `admitted` grows about as fast as `hits`, neither helps much, and
a larger `parquet.decoded_batches.size_limit` may.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_parquet_decoded_batches_hits_total` | counter | | Batches found decoded in the cache. | Experimental |
| `lakeserve_parquet_decoded_batches_hit_bytes_total` | counter | | Bytes of those batches, as decoded: a batch of few distinct strings is held in less. | Experimental |
| `lakeserve_parquet_decoded_batches_misses_total` | counter | | Batches the cache did not have when a scan read them. | Experimental |
| `lakeserve_parquet_decoded_batches_admitted_total` | counter | | Batches kept: from their first read while the cache is less than three eighths full, then from their second recent one. | Experimental |
| `lakeserve_parquet_decoded_batches_bytes` | gauge | | Bytes of decoded batches held. | Experimental |
| `lakeserve_parquet_decoded_batches_capacity_bytes` | gauge | | Current capacity: what queries leave, less what the OS page cache needs for files. | Experimental |

#### History statistics

Present on coordinators while `optimizer.history_statistics.enabled` is true (default).

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_history_statistics_lookups_total` | counter | | Scans and joins whose row counts planning looked up from earlier queries. | Stable |
| `lakeserve_history_statistics_exact_total` | counter | | Lookups answered with an observed row count. | Stable |
| `lakeserve_history_statistics_lower_bounds_total` | counter | | Lookups answered with a lower bound, observed below a probe side or limit. | Stable |
| `lakeserve_history_statistics_scaled_total` | counter | | Answers scaled from earlier table snapshots. | Stable |
| `lakeserve_history_statistics_drifted_total` | counter | | Lookups not answered because the tables changed too much since. | Stable |
| `lakeserve_history_statistics_recorded_total` | counter | | Scan and join row counts kept from completed queries. | Stable |
| `lakeserve_history_statistics_evicted_total` | counter | | Observations dropped to stay within the size limit. | Stable |
| `lakeserve_history_statistics_bytes` | gauge | | Bytes the observations hold. | Stable |
| `lakeserve_history_statistics_limit_bytes` | gauge | | Bytes the observations may hold. | Stable |
| `lakeserve_history_statistics_entries` | gauge | | Scans and joins the history holds. | Stable |

### Distributed placement

Present on coordinators started with `--mesh-secret-file`.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_query_placements_total` | counter | `placement`: `workers_full`, `workers_partial`, `coordinator`; with `coordinator`, `reason`: `no_workers`, `scoped_store`, `small_write`, `no_files`, `not_staged` | Queries by where they ran. `workers_full`: the coordinator only gathers and finishes. `workers_partial`: the coordinator runs more. `coordinator` reasons, in order: no live worker runs its build, it reads with its own storage credentials, a write that reads no more than one worker would, no table files, nothing can run on workers. | Stable |
| `lakeserve_stripped_dynamic_filters_total` | counter | | Dynamic filters lost on workers because the filter's producer and its scan ran in different plan pieces. | Stable |
| `lakeserve_fanout_placed_bytes_total` | counter | `worker`: `owner`, `other` | File bytes of the stages whose scans the workers split, by whether each range went to the worker that caches it when no worker is loaded (`owner`) or elsewhere (`other`): past its worker's bound, or away from a loaded worker. A rising `other` share means more reads miss the block cache. | Stable |
| `lakeserve_fanout_stages_total` | counter | `placement`: `shed`, `cores` | Stages whose scans the workers split, by whether placement took sustained CPU load or early external pressure into account (`shed`, see `lakeserve.distributed.fanout_load_aware`) or cores alone placed them (`cores`). | Stable |

### Table maintenance

Present on coordinators that run [background table maintenance](maintenance.md).

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_maintenance_checks_total` | counter | | Looks at a table's current snapshot. | Experimental |
| `lakeserve_maintenance_compactions_total` | counter | | Compactions committed. | Experimental |
| `lakeserve_maintenance_compacted_files_total` | counter | | Data files that compactions replaced. | Experimental |
| `lakeserve_maintenance_compacted_bytes_total` | counter | | Bytes of the data files that compactions replaced. | Experimental |
| `lakeserve_maintenance_delete_rewrites_total` | counter | | Rewrites of data files for their deletes. | Experimental |
| `lakeserve_maintenance_expiries_total` | counter | | Snapshot expiries run. | Experimental |
| `lakeserve_maintenance_orphan_candidates_total` | counter | | Candidate files returned by successful maintenance orphan sweeps, whether deleted or only listed. A file listed again counts again. | Experimental |
| `lakeserve_maintenance_orphan_bytes_found_total` | counter | | Bytes of candidate orphan files found by maintenance orphan sweeps. | Experimental |
| `lakeserve_maintenance_orphan_bytes_deleted_total` | counter | | Bytes of orphan files deleted by maintenance orphan sweeps. | Experimental |
| `lakeserve_orphan_bytes_found_total` | counter | | Bytes of candidate orphan files found by `remove_orphan_files` sweeps on this node (manual and maintenance). | Experimental |
| `lakeserve_orphan_bytes_deleted_total` | counter | | Bytes of orphan files deleted by `remove_orphan_files` sweeps on this node (manual and maintenance). | Experimental |
| `lakeserve_maintenance_statistics_total` | counter | | Statistics computations run. | Experimental |
| `lakeserve_maintenance_conflicts_total` | counter | | Actions whose commit lost to another commit; they are tried again. | Experimental |
| `lakeserve_maintenance_failures_total` | counter | | Actions that failed otherwise. | Experimental |
| `lakeserve_maintenance_cancelled_total` | counter | | Actions cancelled by a stopping server. | Experimental |
| `lakeserve_maintenance_tables` | gauge | | Tables that maintenance looks after. | Experimental |
| `lakeserve_maintenance_running` | gauge | | Maintenance actions running now. | Experimental |
| `lakeserve_maintenance_unfinished_files` | gauge | | Data files below the size at which a file is done, over the maintained tables. | Experimental |
| `lakeserve_maintenance_peak_mergeable_files` | gauge | | The most unfinished files that compaction could merge in one partition of a maintained table; [pressure](maintenance.md#pressure) follows it. | Experimental |
| `lakeserve_maintenance_snapshots` | gauge | | Snapshots of the maintained tables. | Experimental |

### Join pruning

Present on every node. These counters cover builds evaluated before placement for sharing,
adaptive join distribution or explicit join pruning. A cluster can prune files from builds
it already kept even when `lakeserve.distributed.join_pruning` is off.

Scan counters describe the rewrite that passed the plan sanity check. Pruned bytes count
whole units removed from the plan. Runtime filters, column projection and caches can already
avoid reads. To measure the storage effect, compare changes in
`lakeserve_object_store_get_requests_total` and `lakeserve_object_store_get_bytes_total`
across the coordinator and workers with `prune_evaluated_builds` on and off.

Automatic pruning normally stops when the surviving units cost more than half the scan.
For [one exact bucket layout](sql-settings.md#joins-pruning) the limit is three quarters.
A single survivor costing more than half the scan still stops the check, as does any
survivor when the total cost is zero. The coordinator then keeps the original scan.
`EXPLAIN ANALYZE` shows the estimated work known to survive and how many units were ruled
out before the check stopped. That count is a lower bound and contributes only to
`units_retained_by_cost`, never to the pruned totals.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_join_pruning_queries_total` | counter | | Queries that evaluated a join's build side first. | Experimental |
| `lakeserve_join_pruning_joins_selected_total` | counter | | Joins whose build sides were evaluated first. | Experimental |
| `lakeserve_steered_scans_total` | counter | | Scans planned so that their pieces move between the workers that run them (`lakeserve.distributed.dynamic_scans`). | Experimental |
| `lakeserve_steered_requests_total` | counter | | Requests for more pieces that this process's workers sent. | Experimental |
| `lakeserve_steered_reports_total` | counter | | Progress this process's workers told their coordinators unasked: once a queue's rate is measured, after it is given pieces, and when it would end later than it last told. | Experimental |
| `lakeserve_steered_granted_pieces_total` | counter | | Pieces the coordinator granted to workers that asked. | Experimental |
| `lakeserve_steered_home_pieces_total` | counter | | Of those, pieces it held back for the worker that asked. | Experimental |
| `lakeserve_steered_remote_pieces_total` | counter | | Of those, pieces it held back for another worker. | Experimental |
| `lakeserve_steered_stolen_pieces_total` | counter | | Of those, pieces another worker gave up from its queue. | Experimental |
| `lakeserve_steered_moved_bytes_total` | counter | | Bytes of granted pieces read by a worker other than their own. | Experimental |
| `lakeserve_steered_releases_total` | counter | | Asks to a worker to give up unstarted pieces. | Experimental |
| `lakeserve_steered_releases_empty_total` | counter | | Of those, asks answered with none. | Experimental |
| `lakeserve_steered_releases_skipped_total` | counter | | Asks the coordinator did not send, as by what the workers last reported no move could save more than it costs. | Experimental |
| `lakeserve_steered_released_pieces_total` | counter | | Pieces this process's workers gave up. | Experimental |
| `lakeserve_repeated_parts_evaluated_total` | counter | | Parts that a query computes more than once, evaluated once first on a cluster (`lakeserve.distributed.repeated_parts`). | Experimental |
| `lakeserve_repeated_parts_copies_replaced_total` | counter | | Copies of those parts that read the evaluated rows in place of running. | Experimental |
| `lakeserve_repeated_parts_bytes_total` | counter | | Bytes of the rows of repeated parts evaluated first. | Experimental |
| `lakeserve_repeated_parts_let_go_total` | counter | | Repeated parts evaluated first whose rows passed a cap or that failed; their copies ran as planned. | Experimental |
| `lakeserve_join_pruning_joins_evaluated_total` | counter | | Build sides evaluated first that replaced their subplans. | Experimental |
| `lakeserve_join_pruning_joins_abandoned_total` | counter | | Build sides that passed a cap or failed, so their joins ran as planned. | Experimental |
| `lakeserve_join_pruning_joins_summary_only_total` | counter | | Builds whose key summaries pruned while their joins built as planned. | Experimental |
| `lakeserve_join_pruning_builds_reused_total` | counter | | Coordinator build evaluations skipped by using cached pruning keys. | Experimental |
| `lakeserve_join_pruning_build_rows_total` | counter | | Rows of the build sides evaluated first. | Experimental |
| `lakeserve_join_pruning_build_micros_total` | counter | | Microseconds queries waited for those build sides. | Experimental |
| `lakeserve_join_pruning_scans_considered_total` | counter | | Probe scans checked for pruning, including scans left intact. | Experimental |
| `lakeserve_join_pruning_scan_micros_total` | counter | | Microseconds spent checking and regrouping those scans. | Experimental |
| `lakeserve_join_pruning_scans_cost_limited_total` | counter | | Probe scans left intact at the automatic cost cutoff. | Experimental |
| `lakeserve_join_pruning_units_retained_by_cost_total` | counter | | Units already ruled out at the cutoff but kept in the plan. | Experimental |
| `lakeserve_join_pruning_units_considered_total` | counter | | Units (files or row groups) of scans that pruning joins reached. | Experimental |
| `lakeserve_join_pruning_bytes_considered_total` | counter | | Bytes of those units. | Experimental |
| `lakeserve_join_pruning_units_pruned_bounds_total` | counter | | Units dropped because their file bounds held no build key. | Experimental |
| `lakeserve_join_pruning_units_pruned_buckets_total` | counter | | Units dropped because their bucket held no build key. | Experimental |
| `lakeserve_join_pruning_units_pruned_row_groups_total` | counter | | Units dropped because their row group bounds held no build key. | Experimental |
| `lakeserve_join_pruning_bytes_pruned_total` | counter | | Bytes of the units dropped. | Experimental |
| `lakeserve_join_pruning_scans_unprunable_total` | counter | | Scans that could not be pruned because every unit's key bounds span the whole range. | Experimental |
| `lakeserve_join_pruning_plans_rejected_total` | counter | | Rewritten plans that failed the sanity check and ran as planned. | Experimental |
| `lakeserve_join_pruning_shipped_bytes_total` | counter | | Bytes of evaluated build rows put in plans in place of builds. | Experimental |
| `lakeserve_join_pruning_shared_builds_total` | counter | | Evaluated builds sent once to each worker of their query. | Experimental |
| `lakeserve_join_pruning_shared_builds_sent_total` | counter | | Shared builds sent to a worker. | Experimental |
| `lakeserve_join_pruning_shared_bytes_sent_total` | counter | | Bytes of the shared builds sent to workers. | Experimental |
| `lakeserve_join_pruning_shared_over_budget_total` | counter | | Builds that passed their query's `join_pruning_max_shared_bytes`. | Experimental |
| `lakeserve_join_pruning_build_once_selected_total` | counter | | Joins selected to evaluate their builds once. | Experimental |
| `lakeserve_join_pruning_build_once_not_kept_total` | counter | | Builds selected to be built once whose rows were not kept. | Experimental |
| `lakeserve_join_pruning_single_worker_total` | counter | | Pruned queries placed on a single worker. | Experimental |
| `lakeserve_join_pruning_fanned_out_total` | counter | | Pruned queries fanned out over the workers. | Experimental |

### Reuse

The reuse cache holds results, plan parts and join tables that later queries reuse. Present on
nodes with a cache (`memory.reuse_fraction` above zero, the default). `system.reuse.summary` shows
the same counts.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_reuse_hits_total` | counter | | Artifacts taken from the cache. | Experimental |
| `lakeserve_reuse_misses_total` | counter | | Artifacts asked for and not found. | Experimental |
| `lakeserve_reuse_stored_total` | counter | | Artifacts the cache kept. | Experimental |
| `lakeserve_reuse_evicted_total` | counter | | Artifacts evicted for more valuable ones or to free memory for queries. | Experimental |
| `lakeserve_reuse_declined_size_total` | counter | | Artifacts not kept because they exceed a quarter of the limit. | Experimental |
| `lakeserve_reuse_declined_room_total` | counter | | Artifacts not kept because they save less than they would evict, or queries leave no room. | Experimental |
| `lakeserve_reuse_saved_seconds_total` | counter | | Compute time of the artifacts taken: what queries saved. | Experimental |
| `lakeserve_reuse_stored_seconds_total` | counter | | Compute time of the artifacts kept. | Experimental |
| `lakeserve_reuse_entries` | gauge | | Artifacts held. | Experimental |
| `lakeserve_reuse_bytes` | gauge | | Bytes held. Can exceed capacity while queries use what it would evict. | Experimental |
| `lakeserve_reuse_capacity_bytes` | gauge | | Current capacity: what queries leave of the limit. | Experimental |
| `lakeserve_reuse_limit_bytes` | gauge | | Capacity when queries leave room. | Experimental |

The mesh between coordinators and workers exports no metrics.

## Logs

Every role logs to standard error, one line per record: `[TIMESTAMP LEVEL target] message`.
`RUST_LOG` sets the levels in `env_logger` syntax. The default is `info`.

| Setting | Meaning |
|---|---|
| `RUST_LOG=info` | The default: startup, listeners, sessions created and removed, failed and cancelled queries. |
| `RUST_LOG=info,lakeserve::query=debug` | Also every finished query, with its operation ID, session, time and row count. |
| `RUST_LOG=info,lakeserve_distributed=debug` | Also where a coordinator with workers placed each query, and why. |

## OpenTelemetry export

Nothing is exported by default. Traces and logs go to an OTLP collector when the matching
`export_*` setting is true and `telemetry.exporter.otlp.endpoint` is set. Logs still go to
standard error.

```toml
[telemetry]
export_traces = true
export_logs = true
exporter.otlp.endpoint = "http://collector:4317"
```

Startup validates the exporter settings even when export is off. It fails on an endpoint that
is not `http://` or `https://`, an `https://` endpoint with an HTTP protocol, or a zero timeout,
queue or batch size.

| Property | Default | Meaning | Status |
|---|---|---|---|
| `telemetry.export_traces` | `false` | Export trace spans to the OTLP endpoint. | Experimental |
| `telemetry.export_logs` | `false` | Export log records to the OTLP endpoint. | Experimental |
| `telemetry.exporter.otlp.endpoint` | `""` (none) | The OTLP collector's `http://` or `https://` URL. Required for export. | Experimental |
| `telemetry.exporter.otlp.protocol` | `grpc` | `grpc` sends to the endpoint as given (`http://collector:4317`). `http-binary` and `http-json` send protobuf or JSON to `/v1/traces` and `/v1/logs` under it (`http://collector:4318`), plain `http://` only. | Experimental |
| `telemetry.exporter.otlp.timeout_secs` | `10` | Seconds an export may take. Must be positive. | Experimental |
| `telemetry.traces_export_interval_secs` | `5` | Seconds between trace exports. | Experimental |
| `telemetry.logs_export_interval_secs` | `1` | Seconds between log exports. | Experimental |
| `telemetry.logs_export_max_queue_size` | `65536` | Log records queued between exports. More are dropped. Must be positive. | Experimental |
| `telemetry.logs_export_batch_size` | `512` | Log records per export batch. Must be positive. | Experimental |

The service name is `lakeserve`.

## EXPLAIN output

`EXPLAIN` and `EXPLAIN ANALYZE` (or `df.explain()` in Spark Connect) print sections headed
`== Name ==`. Besides the logical and physical plans, Lakeserve adds:

| Section or line | When | Meaning | Status |
|---|---|---|---|
| `== Distributed Plan ==` | `EXPLAIN` on a coordinator with workers (not in `COST` mode); `EXPLAIN ANALYZE` when one of the three `ANALYZE` entries below applies | `EXPLAIN`: where the query would run, the plan above the stages, then each stage (`Stage of GatherExec...`). `EXPLAIN ANALYZE`: the entries below. | Stable |
| `Placement: fan_out(N)`, `single_worker` or `coordinator`, then `, full` or `, partial (Operator, ...)` | First line of the distributed plan | Worker count, and whether the coordinator only gathers and finishes (`full`) or also runs the named operators (`partial`). Ends with `; N dynamic filters stripped` when scans lost dynamic filters. | Stable |
| `Placement: coordinator (REASON)` or `(REASON: DETAIL)` | A query the coordinator keeps whole | Why, with the reasons of `lakeserve_query_placements_total`. | Stable |
| `Placement: decided once its scalar subqueries are evaluated` | A query with uncorrelated scalar subqueries | `EXPLAIN` does not run them, so placement is unknown. | Stable |
| `Join pruning:` | `EXPLAIN ANALYZE` of a query whose joins' build sides were evaluated first | A summary, then `build N (wave W, REASON): OUTCOME, ROWS rows, BYTES bytes, MS ms, keys ...` per build and `scan TABLE: units A->B (bounds -x, buckets -y, row groups -z), bytes C->D, T us` per checked scan, with the cost cutoff when reached. A rejected rewrite reports that it kept the original plan. | Experimental |
| `Job I of N, before the last (...)` | `EXPLAIN ANALYZE` of a query that ran more than one job | Plan and metrics of each earlier job: a scalar subquery, a build evaluated first, a group limit's keys, or a failed run that was retried. | Stable |
| `Stages of query ID on workers:` | `EXPLAIN ANALYZE` on a coordinator with workers | Each stage's plan with its worker's metrics, as `Task on worker W` or `Exchange E written by worker W`, plus `, attempt N` and `, stopped before its end` where they apply. | Stable |
| `== Physical Plan (with fingerprints) ==` | `EXPLAIN VERBOSE` while `lakeserve.reuse.enabled` is true (the default) | Each node's reuse fingerprint, or why it has none. | Experimental |
| `== Codegen ==` | `EXPLAIN CODEGEN` | A note that whole-stage code generation is not supported, then the plan steps and physical plan. | Stable |

## System tables

The `system` catalog holds read-only tables about the server:

```sql
SELECT * FROM system.session.sessions;
```

Each table describes the process that runs the query. Filters on the key column (`key`,
`session_id`) are applied by the table itself.

### `system.session.options`

The loaded server configuration, one row per setting. Secrets show as `[REDACTED]`.

| Column | Type | Meaning | Status |
|---|---|---|---|
| `key` | `STRING` | The configuration key, in dotted form. | Experimental |
| `value` | `STRING` | The value as TOML text. | Experimental |

### `system.session.sessions`

Open sessions of every user, plus the last 1,000 closed, without those that the HTTP endpoint
[closes with their only response](http-api.md#sessions). With `catalog.system.store = "disk"`,
rows from earlier processes are kept.

| Column | Type | Meaning | Status |
|---|---|---|---|
| `session_id` | `STRING` | The session's ID. | Experimental |
| `user_id` | `STRING` | The user the session was created for (`http` for HTTP sessions), or empty. | Experimental |
| `status` | `STRING` | `RUNNING`, or `DELETED` when closed. A session that failed to be created has no row. | Experimental |
| `created_at` | `TIMESTAMP_LTZ(6)` | When the session was created. | Experimental |
| `deleted_at` | `TIMESTAMP_LTZ(6)`, nullable | When its client removed it or it timed out idle. | Experimental |

### `system.reuse.entries`

One row per artifact in the process's reuse cache. On a coordinator, it shows only the
coordinator's cache.

| Column | Type | Meaning | Status |
|---|---|---|---|
| `kind` | `STRING` | `result` (a query's rows), `part` (a part of a plan), `join_table` (a hash join's built table), `join_tables` (those of all partitions of a partitioned hash join), `pruning_keys` (a join build's keys kept for join pruning), `scan_files` (a scan's planned file list) or `other`. | Experimental |
| `fingerprint` | `STRING` | Hex key: a fingerprint of the plan part, its input files and the kind. | Experimental |
| `bytes` | `BIGINT` | Bytes the entry takes in the cache. | Experimental |
| `cost_seconds` | `DOUBLE` | Compute time, saved by each use. | Experimental |
| `hits` | `BIGINT` | Times queries took it. | Experimental |
| `last_used` | `TIMESTAMP_LTZ(6)` | When a query last took it, or when it was kept. | Experimental |
| `benefit` | `DOUBLE` | Seconds saved per byte, halved every five minutes. Lowest is evicted first. | Experimental |

### `system.reuse.summary`

One row for the whole reuse cache. All zero on a node without one.

| Column | Type | Meaning | Status |
|---|---|---|---|
| `limit_bytes` | `BIGINT` | The most the cache holds. | Experimental |
| `capacity_bytes` | `BIGINT` | The most the memory governor lets it hold now. | Experimental |
| `held_bytes` | `BIGINT` | What it holds. | Experimental |
| `entries` | `BIGINT` | Entries held. | Experimental |
| `hits`, `misses`, `stored`, `evicted`, `declined_size`, `declined_room` | `BIGINT` | The counts of the `lakeserve_reuse_*_total` metrics. | Experimental |
| `saved_seconds`, `stored_seconds` | `DOUBLE` | As `lakeserve_reuse_saved_seconds_total` and `lakeserve_reuse_stored_seconds_total`. | Experimental |
