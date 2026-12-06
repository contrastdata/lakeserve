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
| `lakeserve_admission_admitted_total` | counter | | Queries admitted, at once or after waiting. | Stable |
| `lakeserve_admission_waited_total` | counter | | Queries admitted after waiting for a place. | Stable |
| `lakeserve_admission_wait_seconds_total` | counter | | Total time queries spent waiting. | Stable |
| `lakeserve_admission_refused_total` | counter | `reason`: `queue_full`, `expected_wait`, `timeout`, `shed` | Queries refused with a retryable error: full queue, expected wait too long, wait timed out, or shed under overload. | Stable |
| `lakeserve_admission_running` | gauge | | Queries that hold a place to run. | Stable |
| `lakeserve_admission_queued` | gauge | | Queries waiting for a place. | Stable |
| `lakeserve_admission_overloaded` | gauge | | `1` while the queue is overloaded (newest waiters go first, old ones are shed), else `0`. | Stable |

### Ingest

Present on a coordinator with [buffered ingest](ingest.md) on. All tables together;
`GET /v1/ingest` has the same per table.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_ingest_appends_total` | counter | | Requests acknowledged. | Experimental |
| `lakeserve_ingest_rows_appended_total`, `lakeserve_ingest_bytes_appended_total` | counter | | Rows, and bytes of their Arrow encoding, in acknowledged requests. | Experimental |
| `lakeserve_ingest_appends_busy_total` | counter | | Requests refused with `429`. | Experimental |
| `lakeserve_ingest_appends_rejected_total` | counter | | Requests refused because their rows did not fit the table, or their JSON could not be read. | Experimental |
| `lakeserve_ingest_appends_failed_total` | counter | | Requests that failed on the journal. | Experimental |
| `lakeserve_ingest_commit_groups_total`, `lakeserve_ingest_journal_syncs_total` | counter | | Journal writes, each holding the requests that arrived together, and journal syncs. | Experimental |
| `lakeserve_ingest_journal_bytes_written_total` | counter | | Bytes written to journals. | Experimental |
| `lakeserve_ingest_journal_errors_total` | counter | | Journal writes or syncs that failed. | Experimental |
| `lakeserve_ingest_segments_created_total`, `lakeserve_ingest_segments_deleted_total` | counter | | Journal files created, and deleted after their rows were committed. | Experimental |
| `lakeserve_ingest_frames_replayed_total` | counter | | Acknowledged requests found uncommitted in a journal at a start, and committed after it. | Experimental |
| `lakeserve_ingest_torn_bytes_truncated_total` | counter | | Bytes of unfinished writes cut from journals at a start. | Experimental |
| `lakeserve_ingest_frames_read_back_total` | counter | | Requests read back from a journal for their commit, having been dropped from memory. | Experimental |
| `lakeserve_ingest_publications_total` | counter | | Commits to tables. | Experimental |
| `lakeserve_ingest_frames_published_total`, `lakeserve_ingest_rows_published_total`, `lakeserve_ingest_bytes_published_total` | counter | | Requests, rows and encoded bytes in those commits. | Experimental |
| `lakeserve_ingest_publish_failures_total` | counter | | Commit attempts that failed. They are retried. | Experimental |
| `lakeserve_ingest_publish_recovered_total` | counter | | Failed commit attempts that the table turned out to hold. | Experimental |
| `lakeserve_ingest_columns_dropped_total` | counter | | Columns left out of a commit because the table no longer has them. | Experimental |
| `lakeserve_ingest_publish_pauses_total` | counter | | Times a commit waited for table maintenance to catch up. | Experimental |
| `lakeserve_ingest_tables` | gauge | | Tables that have a journal. | Experimental |
| `lakeserve_ingest_buffered_rows`, `lakeserve_ingest_buffered_bytes` | gauge | | Rows, and bytes of their encoding, acknowledged and not yet committed. | Experimental |
| `lakeserve_ingest_memory_bytes` | gauge | | Bytes of encoded rows held in memory. | Experimental |
| `lakeserve_ingest_journal_bytes` | gauge | | Bytes of journal files on disk. | Experimental |
| `lakeserve_ingest_paused_tables` | gauge | | Tables whose commits wait for maintenance. | Experimental |
| `lakeserve_ingest_throttled_tables` | gauge | | Tables committed less often, in larger commits, while maintenance is far behind. | Experimental |
| `lakeserve_ingest_stalled_tables` | gauge | | Tables whose commits are stopped until someone acts. Alert on a value above 0. | Experimental |
| `lakeserve_ingest_failing_tables` | gauge | | Tables whose last commit or journal read failed. | Experimental |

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
| `lakeserve_query_memory_reserved_bytes` | gauge | | Bytes running queries have reserved from the query memory pool. | Stable |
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

### Object storage and block cache

Object store counters count requests to remote (S3) stores.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_object_store_get_requests_total` | counter | | GET requests sent to remote object stores. A warm query sends none. | Stable |
| `lakeserve_object_store_get_bytes_total` | counter | | Bytes requested from remote object stores. | Stable |
| `lakeserve_object_store_head_requests_total` | counter | | HEAD requests sent. | Stable |
| `lakeserve_object_store_list_requests_total` | counter | | LIST requests sent. | Stable |
| `lakeserve_object_store_write_requests_total` | counter | | Write requests sent. | Stable |
| `lakeserve_block_cache_disk_read_bytes_total` | counter | | Bytes the block cache read from its files, through the page cache. | Stable |
| `lakeserve_block_cache_disk_blocking_read_bytes_total` | counter | | Bytes of those reads done on blocking threads, mostly page cache misses. | Stable |
| `lakeserve_block_cache_disk_blocking_opens_total` | counter | | Cache files opened on blocking threads because opening them had to wait for the disk. | Stable |
| `lakeserve_block_cache_disk_write_bytes_total` | counter | | Bytes the block cache wrote to its files. | Stable |
| `lakeserve_block_cache_disk_dropped_bytes_total` | counter | | Bytes of fetched blocks not written because the write queue was full. | Stable |
| `lakeserve_block_cache_prefetch_fetched_bytes_total` | counter | | Bytes of blocks fetched ahead of reads. | Stable |
| `lakeserve_block_cache_prefetch_advised_bytes_total` | counter | | Bytes of block files the page cache was asked to read ahead. | Stable |
| `lakeserve_block_cache_prefetch_skipped_bytes_total` | counter | | Bytes not fetched ahead: the write queue was too full, or enough fetches were already ahead. | Stable |
| `lakeserve_block_cache_completed_bytes_total` | counter | | Bytes fetched to complete partly fetched blocks while no other fetch was in flight. | Stable |
| `lakeserve_block_cache_read_buffer_bytes` | gauge | | Bytes held by ranged reads until their readers release them. | Stable |
| `lakeserve_block_cache_prefetch_held_bytes` | gauge | | Bytes of prefetched blocks kept in memory for their first reads. | Stable |

### Catalog and table metadata

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_iceberg_manifest_cache_bytes` | gauge | | Estimated bytes of decoded Iceberg manifests held. | Stable |
| `lakeserve_iceberg_manifest_cache_limit_bytes` | gauge | | Size limit of the manifest cache. | Stable |
| `lakeserve_iceberg_position_delete_cache_bytes` | gauge | | Estimated bytes of decoded Iceberg position deletes held. | Stable |
| `lakeserve_iceberg_position_delete_cache_limit_bytes` | gauge | | Size limit of the position delete cache. | Stable |
| `lakeserve_parquet_metadata_cache_bytes` | gauge | | Estimated bytes of decoded Parquet footers and page indexes held. | Stable |
| `lakeserve_parquet_metadata_cache_limit_bytes` | gauge | | Size limit of the Parquet metadata cache. | Stable |

#### Decompressed Parquet pages

Present on nodes with a block cache while `parquet.decompressed_pages.enabled` is true (default).

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_parquet_decompressed_pages_hits_total` | counter | | Pages read decompressed from the cache. | Stable |
| `lakeserve_parquet_decompressed_pages_hit_bytes_total` | counter | | Bytes of those pages. | Stable |
| `lakeserve_parquet_decompressed_pages_misses_total` | counter | | Pages not in the cache, so decompressed. | Stable |
| `lakeserve_parquet_decompressed_pages_decompressed_bytes_total` | counter | | Bytes decompressed on a miss. | Stable |
| `lakeserve_parquet_decompressed_pages_decompress_nanoseconds_total` | counter | | Nanoseconds spent decompressing on a miss. | Stable |
| `lakeserve_parquet_decompressed_pages_admitted_total` | counter | | Pages kept because they were read at least twice recently. | Stable |
| `lakeserve_parquet_decompressed_pages_declined_total` | counter | | Pages not kept: read once recently, or by a scan that does not fill the cache. | Stable |
| `lakeserve_parquet_decompressed_pages_bytes` | gauge | | Bytes of decompressed pages held. | Stable |
| `lakeserve_parquet_decompressed_pages_capacity_bytes` | gauge | | Current capacity: the lower of the target and what queries leave. | Stable |
| `lakeserve_parquet_decompressed_pages_target_bytes` | gauge | | Size that saves the most time, as last measured. | Stable |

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

### Table maintenance

Present on a coordinator with [automatic table maintenance](maintenance.md) on. All tables
together; `GET /v1/maintenance` has the same per table.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_maintenance_state_reads_total`, `lakeserve_maintenance_state_read_failures_total` | counter | | Reads of a table's current snapshot, and those that failed. | Experimental |
| `lakeserve_maintenance_table_list_failures_total` | counter | | Listings of the tables in scope that failed. | Experimental |
| `lakeserve_maintenance_actions_started_total`, `lakeserve_maintenance_actions_succeeded_total`, `lakeserve_maintenance_actions_failed_total` | counter | | Procedure calls started, committed, and failed for another reason than a conflict. Failed ones are retried with backoff. | Experimental |
| `lakeserve_maintenance_conflicts_total` | counter | | Calls that lost to a concurrent write and were planned again. | Experimental |
| `lakeserve_maintenance_stalls_total` | counter | | Calls that committed without leaving the table better off. Their work is set aside for a while. | Experimental |
| `lakeserve_maintenance_rewritten_data_files_total`, `lakeserve_maintenance_added_data_files_total`, `lakeserve_maintenance_rewritten_bytes_total` | counter | | Data files that rewrites replaced, files they wrote, and bytes of the replaced files. | Experimental |
| `lakeserve_maintenance_removed_delete_files_total` | counter | | Delete files that rewrites removed. | Experimental |
| `lakeserve_maintenance_expired_snapshots_total` | counter | | Snapshots expired. | Experimental |
| `lakeserve_maintenance_rewritten_manifests_total` | counter | | Manifests replaced by manifest rewrites. | Experimental |
| `lakeserve_maintenance_notified_commits_total`, `lakeserve_maintenance_notified_files_total`, `lakeserve_maintenance_notified_bytes_total` | counter | | Commits of this server's sessions to maintained tables, and the data files and bytes they added. `rewritten_bytes` over `notified_bytes` is what maintenance writes per byte appended. | Experimental |
| `lakeserve_maintenance_hard_pressure_raised_total` | counter | | Times a table's debt passed a hard threshold. | Experimental |
| `lakeserve_maintenance_stop_pressure_raised_total` | counter | | Times a table's debt passed four times a hard threshold, which stops buffered ingest. | Experimental |
| `lakeserve_maintenance_side_actions_started_total` | counter | | Merges of small files started beside a running action of the same table. | Experimental |
| `lakeserve_maintenance_tables` | gauge | | Tables under maintenance. | Experimental |
| `lakeserve_maintenance_running` | gauge | | Tables whose state is being read or whose action runs. | Experimental |
| `lakeserve_maintenance_hard_pressure_tables` | gauge | | Tables under hard or stop pressure, which slows buffered ingest's commits. | Experimental |
| `lakeserve_maintenance_stop_pressure_tables` | gauge | | Tables under stop pressure, which holds buffered ingest back. | Experimental |
| `lakeserve_maintenance_failing_tables` | gauge | | Tables whose last read or action failed. Alert on a value that stays above 0. | Experimental |
| `lakeserve_maintenance_small_files`, `lakeserve_maintenance_snapshots` | gauge | | Data files below full size, and snapshots, at the last read of each table. | Experimental |

### Distributed placement

Present on coordinators started with `--mesh-secret-file`.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_query_placements_total` | counter | `placement`: `workers_full`, `workers_partial`, `coordinator`; with `coordinator`, `reason`: `no_workers`, `scoped_store`, `small_write`, `no_files`, `not_staged` | Queries by where they ran. `workers_full`: the coordinator only gathers and finishes. `workers_partial`: the coordinator runs more. `coordinator` reasons, in order: no live worker runs its build, it reads with its own storage credentials, a write that reads no more than one worker would, no table files, nothing can run on workers. | Stable |
| `lakeserve_stripped_dynamic_filters_total` | counter | | Dynamic filters lost on workers because the filter's producer and its scan ran in different plan pieces. | Stable |

### Join pruning

Present on every node. The counters move only when `lakeserve.distributed.join_pruning` (off by
default) evaluates a join's build side first to prune the probe side.

| Metric | Type | Labels | Meaning | Status |
|---|---|---|---|---|
| `lakeserve_join_pruning_queries_total` | counter | | Queries that evaluated a join's build side first. | Experimental |
| `lakeserve_join_pruning_joins_selected_total` | counter | | Joins whose build sides were evaluated first. | Experimental |
| `lakeserve_join_pruning_joins_evaluated_total` | counter | | Build sides evaluated first that replaced their subplans. | Experimental |
| `lakeserve_join_pruning_joins_abandoned_total` | counter | | Build sides that passed a cap or failed, so their joins ran as planned. | Experimental |
| `lakeserve_join_pruning_joins_summary_only_total` | counter | | Builds whose key summaries pruned while their joins built as planned. | Experimental |
| `lakeserve_join_pruning_builds_reused_total` | counter | | Coordinator build evaluations skipped by using cached pruning keys. | Experimental |
| `lakeserve_join_pruning_build_rows_total` | counter | | Rows of the build sides evaluated first. | Experimental |
| `lakeserve_join_pruning_build_micros_total` | counter | | Microseconds queries waited for those build sides. | Experimental |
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
| `Join pruning:` | `EXPLAIN ANALYZE` of a query whose joins' build sides were evaluated first | A summary, then `build N (wave W, REASON): OUTCOME, ROWS rows, BYTES bytes, MS ms, keys ...` per build and `scan TABLE: units A->B (bounds -x, buckets -y, row groups -z), bytes C->D` per pruned scan. | Experimental |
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

Open sessions of every user, plus the last 1,000 closed. With `catalog.system.store = "disk"`,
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
