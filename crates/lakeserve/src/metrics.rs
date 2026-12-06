//! A Prometheus text endpoint (`GET /metrics`) for process counters and memory gauges.

use std::convert::Infallible;
use std::fmt::{Display, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use datafusion::execution::cache::Cache as _;
use http_body_util::Full;
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use lakeserve_distributed::{JOIN_PRUNING, Placements};
use lakeserve_execution::admission::Admission;
use lakeserve_execution::memory_pool::ServerMemoryPool;
use lakeserve_execution::reuse::{ArtifactCache, ArtifactCacheStats};
use lakeserve_memory::{Area, SERVER, ScanGate};
use lakeserve_spark_connect::http::http1_builder;
use lakeserve_spark_connect::ingest::{IngestService, RunningIngest};
use lakeserve_spark_connect::query_events::QueryCounters;
use lakeserve_storage::{BlockCache, ObjectStoreCounters};
use log::{info, warn};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;

use crate::metadata::DecodedMetadata;
use crate::os::ProcessMemory;

/// The most connections the endpoint serves at once; further scrapers wait to be accepted.
const MAX_CONNECTIONS: usize = 64;

/// The media type of Prometheus's text exposition format.
const EXPOSITION: &str = "text/plain; version=0.0.4; charset=utf-8";

/// The response to `GET /metrics`: `text`, in the text exposition format.
fn exposition(text: String) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(text)));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static(EXPOSITION));
    response
}

/// What the endpoint reports.
pub(crate) struct Metrics {
    pub cache: Arc<BlockCache>,
    pub pool: Arc<ServerMemoryPool>,
    /// What the process holds beyond what its allocator counts, as the governor last measured.
    pub slack: Arc<dyn Fn() -> usize + Send + Sync>,
    pub scan_gate: Arc<ScanGate>,
    pub object_stores: Arc<ObjectStoreCounters>,
    pub metadata: DecodedMetadata,
    /// The artifacts kept for later queries, if the node keeps any.
    pub artifacts: Option<Arc<ArtifactCache>>,
    /// What a coordinator served.
    pub served: Option<Served>,
}

/// What a coordinator serves: the queries it answered, the admission they passed and, with
/// workers, where they ran.
pub(crate) struct Served {
    /// Table maintenance, once the endpoints have started it.
    pub maintenance: Arc<lakeserve_spark_connect::maintenance::RunningMaintenance>,
    pub queries: Arc<QueryCounters>,
    pub admission: Arc<Admission>,
    pub placements: Option<Arc<Placements>>,
    /// Buffered ingest, once the endpoints have started it.
    pub ingest: Arc<RunningIngest>,
}

impl Metrics {
    /// Every counter and gauge in the Prometheus text exposition format.
    fn render(&self) -> String {
        let mut out = String::new();
        self.render_counters(&mut out);
        self.render_gauges(&mut out);
        if let Some(served) = &self.served {
            if let Some(maintenance) = served.maintenance.get() {
                render_maintenance(&mut out, maintenance);
            }
            render_queries(&mut out, &served.queries);
            render_admission(&mut out, &served.admission);
            if let Some(placements) = &served.placements {
                render_placements(&mut out, placements);
            }
            if let Some(ingest) = served.ingest.get() {
                render_ingest(&mut out, ingest);
            }
        }
        out
    }

    fn render_counters(&self, out: &mut String) {
        let requests = self.object_stores.snapshot();
        let cache = &self.cache;
        for (name, help, value) in [
            (
                "lakeserve_object_store_get_requests_total",
                "GET requests sent to remote object stores.",
                requests.get_requests,
            ),
            (
                "lakeserve_object_store_get_bytes_total",
                "Bytes requested from remote object stores.",
                requests.get_bytes,
            ),
            (
                "lakeserve_object_store_head_requests_total",
                "HEAD requests sent to remote object stores.",
                requests.head_requests,
            ),
            (
                "lakeserve_object_store_list_requests_total",
                "LIST requests sent to remote object stores.",
                requests.list_requests,
            ),
            (
                "lakeserve_object_store_write_requests_total",
                "Write requests sent to remote object stores.",
                requests.write_requests,
            ),
            (
                "lakeserve_block_cache_disk_read_bytes_total",
                "Bytes the block cache read from its files, through the page cache.",
                cache.disk_read_bytes(),
            ),
            (
                "lakeserve_block_cache_disk_blocking_read_bytes_total",
                "Bytes of the block cache's file reads done on blocking threads: of what the page cache did not hold, of files not yet open that the kernel could not open without waiting, and all reads where files cannot be read without waiting.",
                cache.disk_blocking_read_bytes(),
            ),
            (
                "lakeserve_block_cache_disk_blocking_opens_total",
                "Files of the block cache's blocks and objects' metadata opened on blocking threads, as the kernel could not open them without waiting for the disk.",
                cache.disk_blocking_opens(),
            ),
            (
                "lakeserve_block_cache_disk_write_bytes_total",
                "Bytes the block cache wrote to its files.",
                cache.disk_write_bytes(),
            ),
            (
                "lakeserve_block_cache_disk_dropped_bytes_total",
                "Bytes of fetched blocks the block cache did not write: its queue of writes was full.",
                cache.disk_dropped_bytes(),
            ),
            (
                "lakeserve_block_cache_prefetch_fetched_bytes_total",
                "Bytes of blocks the block cache fetched ahead of reads.",
                cache.prefetch_fetched_bytes(),
            ),
            (
                "lakeserve_block_cache_prefetch_advised_bytes_total",
                "Bytes of block files the block cache asked the page cache to read ahead of reads.",
                cache.prefetch_advised_bytes(),
            ),
            (
                "lakeserve_block_cache_completed_bytes_total",
                "Bytes of blocks that reads fetched in part the block cache fetched to complete them while no other fetch was in flight.",
                cache.completed_bytes(),
            ),
            (
                "lakeserve_block_cache_prefetch_skipped_bytes_total",
                "Bytes of blocks the block cache did not fetch ahead of reads: its queue of writes had too little room, or enough fetches were ahead of reads.",
                cache.prefetch_skipped_bytes(),
            ),
            (
                "lakeserve_memory_reclaims_total",
                "Times the server took memory back from operators by having them spill.",
                self.pool.reclaim_counters().0,
            ),
            (
                "lakeserve_memory_reclaimed_bytes_total",
                "Bytes the server took back from operators by having them spill.",
                self.pool.reclaim_counters().1,
            ),
            (
                "lakeserve_memory_reclaim_waits_total",
                "Requests for memory that waited for what the server took back from operators.",
                self.pool.reclaim_counters().2,
            ),
            (
                "lakeserve_memory_cancelled_queries_total",
                "Queries the server cancelled, each the one that held the most, to stay below its hard limit.",
                self.pool.cancelled_queries(),
            ),
        ] {
            write_metric(out, "counter", name, help, value);
        }
        if let Some(slots) = lakeserve_memory::slots::stats() {
            for (name, help, value) in [
                (
                    "lakeserve_cpu_slots_divisions_total",
                    "Divisions of the CPU slots between queries.",
                    slots.divisions,
                ),
                (
                    "lakeserve_cpu_slots_contended_divisions_total",
                    "Divisions that limited a query: queries wanted more CPU slots than the node has and some had done much more than others.",
                    slots.contended_divisions,
                ),
                (
                    "lakeserve_cpu_slots_parks_total",
                    "Times a task of a query waited for a CPU slot.",
                    slots.parks,
                ),
                (
                    "lakeserve_cpu_slots_memory_yields_total",
                    "Times memory pressure lifted every CPU slot limit.",
                    slots.memory_yields,
                ),
                (
                    "lakeserve_cpu_slots_long_polls_total",
                    "Polls of queries' spawned work that held a CPU slot for 10 ms or longer.",
                    slots.long_polls,
                ),
            ] {
                write_metric(out, "counter", name, help, value);
            }
            write_metric(
                out,
                "gauge",
                "lakeserve_cpu_slots_longest_poll_seconds",
                "The longest poll of a query's spawned work that held a CPU slot.",
                slots.longest_poll_ns as f64 / 1e9,
            );
            write_metric(
                out,
                "counter",
                "lakeserve_cpu_slots_waited_seconds_total",
                "Time tasks of queries waited for a CPU slot.",
                slots.waited_ns as f64 / 1e9,
            );
            for (name, help, value) in [
                (
                    "lakeserve_cpu_slots_queries",
                    "Queries the CPU slots know.",
                    slots.queries,
                ),
                (
                    "lakeserve_cpu_slots_waiting_tasks",
                    "Tasks waiting for a CPU slot at the last division.",
                    slots.waiting,
                ),
                (
                    "lakeserve_cpu_slots_contended",
                    "Whether the last division limited a query (1) or not (0).",
                    usize::from(slots.contended),
                ),
            ] {
                write_metric(out, "gauge", name, help, value);
            }
        }
        let pruning = &JOIN_PRUNING;
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        for (name, help, value) in [
            (
                "lakeserve_join_pruning_queries_total",
                "Queries that evaluated a join's build side first to prune its probe side's scans.",
                load(&pruning.queries),
            ),
            (
                "lakeserve_join_pruning_joins_selected_total",
                "Joins whose build sides queries evaluated first.",
                load(&pruning.joins_selected),
            ),
            (
                "lakeserve_join_pruning_joins_evaluated_total",
                "Build sides evaluated first that replaced their subplans.",
                load(&pruning.joins_evaluated),
            ),
            (
                "lakeserve_join_pruning_builds_reused_total",
                "Coordinator build evaluations skipped using cached pruning keys.",
                load(&pruning.builds_reused),
            ),
            (
                "lakeserve_join_pruning_joins_abandoned_total",
                "Build sides evaluated first that passed a cap or failed: their joins ran as planned.",
                load(&pruning.joins_abandoned),
            ),
            (
                "lakeserve_join_pruning_build_rows_total",
                "Rows of the build sides evaluated first.",
                load(&pruning.build_rows),
            ),
            (
                "lakeserve_join_pruning_build_micros_total",
                "Microseconds queries waited for the build sides they evaluated first.",
                load(&pruning.build_micros),
            ),
            (
                "lakeserve_join_pruning_units_considered_total",
                "Units (files or row groups) of the scans that pruning joins reached.",
                load(&pruning.units_considered),
            ),
            (
                "lakeserve_join_pruning_bytes_considered_total",
                "Bytes of the units of the scans that pruning joins reached.",
                load(&pruning.bytes_considered),
            ),
            (
                "lakeserve_join_pruning_units_pruned_bounds_total",
                "Units dropped because their file bounds held no build key.",
                load(&pruning.units_pruned_bounds),
            ),
            (
                "lakeserve_join_pruning_units_pruned_buckets_total",
                "Units dropped because their bucket held no build key.",
                load(&pruning.units_pruned_buckets),
            ),
            (
                "lakeserve_join_pruning_units_pruned_row_groups_total",
                "Units dropped because the bounds of their row groups held no build key.",
                load(&pruning.units_pruned_row_groups),
            ),
            (
                "lakeserve_join_pruning_bytes_pruned_total",
                "Bytes of the units dropped.",
                load(&pruning.bytes_pruned),
            ),
            (
                "lakeserve_join_pruning_plans_rejected_total",
                "Rewritten plans that failed the sanity check and ran as planned.",
                load(&pruning.plans_rejected),
            ),
            (
                "lakeserve_join_pruning_joins_summary_only_total",
                "Evaluated builds whose keys' summaries pruned while their joins built as planned.",
                load(&pruning.joins_summary_only),
            ),
            (
                "lakeserve_join_pruning_shipped_bytes_total",
                "Bytes of evaluated build rows put in plans in place of their builds.",
                load(&pruning.shipped_bytes),
            ),
            (
                "lakeserve_join_pruning_scans_unprunable_total",
                "Scans reached by a join's filter whose units' key bounds each span the whole range.",
                load(&pruning.scans_unprunable),
            ),
            (
                "lakeserve_join_pruning_shared_builds_total",
                "Evaluated builds sent to each worker of their query once, beside its tasks.",
                load(&pruning.shared_builds),
            ),
            (
                "lakeserve_join_pruning_shared_builds_sent_total",
                "Shared builds sent to a worker.",
                load(&pruning.shared_builds_sent),
            ),
            (
                "lakeserve_join_pruning_shared_bytes_sent_total",
                "Bytes of the shared builds sent to workers.",
                load(&pruning.shared_bytes_sent),
            ),
            (
                "lakeserve_join_pruning_build_once_selected_total",
                "Joins selected for the work that evaluating their builds once saves.",
                load(&pruning.build_once_selected),
            ),
            (
                "lakeserve_join_pruning_build_once_not_kept_total",
                "Builds selected to be built once whose rows were not kept.",
                load(&pruning.build_once_not_kept),
            ),
            (
                "lakeserve_join_pruning_shared_over_budget_total",
                "Builds that passed their query's join_pruning_max_shared_bytes.",
                load(&pruning.shared_over_budget),
            ),
            (
                "lakeserve_join_pruning_single_worker_total",
                "Pruned queries placed on a single worker.",
                load(&pruning.single_worker),
            ),
            (
                "lakeserve_join_pruning_fanned_out_total",
                "Pruned queries fanned out over the workers.",
                load(&pruning.fanned_out),
            ),
        ] {
            write_metric(out, "counter", name, help, value);
        }
        if let Some(pages) = &self.metadata.pages {
            let stats = pages.stats();
            for (name, help, value) in [
                (
                    "lakeserve_parquet_decompressed_pages_hits_total",
                    "Pages scans read decompressed from the cache.",
                    stats.hits,
                ),
                (
                    "lakeserve_parquet_decompressed_pages_hit_bytes_total",
                    "Bytes of the pages scans read decompressed from the cache.",
                    stats.hit_bytes,
                ),
                (
                    "lakeserve_parquet_decompressed_pages_misses_total",
                    "Compressed pages scans did not find in the cache and decompressed.",
                    stats.misses,
                ),
                (
                    "lakeserve_parquet_decompressed_pages_decompressed_bytes_total",
                    "Bytes of the pages scans decompressed on a miss.",
                    stats.decompressed_bytes,
                ),
                (
                    "lakeserve_parquet_decompressed_pages_decompress_nanoseconds_total",
                    "Time scans spent decompressing pages on a miss.",
                    stats.decompress_nanos,
                ),
                (
                    "lakeserve_parquet_decompressed_pages_admitted_total",
                    "Decompressed pages the cache kept: read at least twice recently.",
                    stats.admitted,
                ),
                (
                    "lakeserve_parquet_decompressed_pages_declined_total",
                    "Decompressed pages the cache did not keep: read once recently, or by a scan that does not fill it.",
                    stats.declined,
                ),
            ] {
                write_metric(out, "counter", name, help, value);
            }
        }
        if let Some(artifacts) = &self.artifacts {
            render_reuse_counters(out, &artifacts.stats());
        }
        if let Some(history) = &self.metadata.history {
            let counters = &history.counters;
            let load = |counter: &std::sync::atomic::AtomicU64| {
                counter.load(std::sync::atomic::Ordering::Relaxed)
            };
            for (name, help, value) in [
                (
                    "lakeserve_history_statistics_lookups_total",
                    "Scans and joins whose rows planning looked up in what earlier queries observed.",
                    load(&counters.lookups),
                ),
                (
                    "lakeserve_history_statistics_exact_total",
                    "Lookups answered with the rows a query observed.",
                    load(&counters.exact),
                ),
                (
                    "lakeserve_history_statistics_lower_bounds_total",
                    "Lookups answered with a lower bound: rows a query observed below a probe side or a limit.",
                    load(&counters.lower_bounds),
                ),
                (
                    "lakeserve_history_statistics_scaled_total",
                    "Answers scaled from observations of earlier snapshots of the tables.",
                    load(&counters.scaled),
                ),
                (
                    "lakeserve_history_statistics_drifted_total",
                    "Lookups not answered because the tables changed too much since the observation.",
                    load(&counters.drifted),
                ),
                (
                    "lakeserve_history_statistics_recorded_total",
                    "Rows of scans and joins kept from queries that ran to their end.",
                    load(&counters.recorded),
                ),
                (
                    "lakeserve_history_statistics_evicted_total",
                    "Observations forgotten to stay within the history's size.",
                    load(&counters.evicted),
                ),
            ] {
                write_metric(out, "counter", name, help, value);
            }
        }
    }

    fn render_gauges(&self, out: &mut String) {
        let memory = ProcessMemory::read();
        let queries = self.pool.query_memory();
        let iceberg = &self.metadata.iceberg;
        let footers = &self.metadata.footers;
        let pages = self.metadata.pages.as_ref().map(|pages| pages.stats());
        let artifacts = self.artifacts.as_ref().map(|artifacts| artifacts.stats());
        for (name, help, value) in [
            (
                "lakeserve_process_resident_bytes",
                "Resident memory of the process.",
                memory.map(|memory| memory.resident),
            ),
            (
                "lakeserve_process_anonymous_resident_bytes",
                "Resident memory of the process that is not mapped from files.",
                memory.map(|memory| memory.anonymous),
            ),
            (
                "lakeserve_process_swapped_bytes",
                "Memory of the process that is not mapped from files and that the kernel swapped out.",
                memory.map(|memory| memory.swapped),
            ),
            (
                "lakeserve_block_cache_read_buffer_bytes",
                "Bytes that ranged reads hold, from before they read until their readers let them go.",
                Some(self.cache.read_buffer_bytes() as usize),
            ),
            (
                "lakeserve_block_cache_prefetch_held_bytes",
                "Bytes of prefetched blocks the block cache keeps in memory for their first reads.",
                Some(self.cache.prefetch_held_bytes() as usize),
            ),
            (
                "lakeserve_memory_allocated_bytes",
                "Bytes the process holds through its allocator, as the allocator counts them.",
                Some(SERVER.used()),
            ),
            (
                "lakeserve_memory_allocated_peak_bytes",
                "The most bytes the process has held through its allocator.",
                Some(SERVER.tracker().peak()),
            ),
            (
                "lakeserve_memory_slack_bytes",
                "Bytes the process holds beyond what its allocator counts: freed pages it keeps and memory allocated around it.",
                Some((self.slack)()),
            ),
            (
                "lakeserve_query_memory_held_bytes",
                "Bytes running queries hold: what they allocated, and what they hold of others' allocations.",
                Some(queries.iter().map(|query| query.held()).sum()),
            ),
            (
                "lakeserve_query_memory_adopted_bytes",
                "Bytes running queries hold that other threads allocated for them, such as what reads through the block cache returned.",
                Some(queries.iter().map(|query| query.adopted()).sum()),
            ),
            (
                "lakeserve_scan_gate_waiting_reads",
                "Reads of scans that wait for the server to fall below its budget.",
                Some(self.scan_gate.waiting()),
            ),
            (
                "lakeserve_iceberg_manifest_cache_bytes",
                "Bytes of decoded Iceberg manifests held, as estimated.",
                Some(iceberg.manifests_memory_used() as usize),
            ),
            (
                "lakeserve_iceberg_manifest_cache_limit_bytes",
                "Bytes of decoded Iceberg manifests the server may hold.",
                Some(iceberg.manifests_memory_limit() as usize),
            ),
            (
                "lakeserve_iceberg_table_metadata_cache_bytes",
                "Bytes of decoded Iceberg table metadata files held, as measured when each was decoded.",
                Some(iceberg.table_metadata_memory_used() as usize),
            ),
            (
                "lakeserve_iceberg_table_metadata_cache_limit_bytes",
                "Bytes of decoded Iceberg table metadata files the server may hold.",
                Some(iceberg.table_metadata_memory_limit() as usize),
            ),
            (
                "lakeserve_iceberg_position_delete_cache_bytes",
                "Bytes of decoded Iceberg position deletes held, as estimated.",
                Some(iceberg.position_deletes_memory_used() as usize),
            ),
            (
                "lakeserve_iceberg_position_delete_cache_limit_bytes",
                "Bytes of decoded Iceberg position deletes the server may hold.",
                Some(iceberg.position_deletes_memory_limit() as usize),
            ),
            (
                "lakeserve_parquet_metadata_cache_bytes",
                "Bytes of decoded Parquet footers and page indexes held, as estimated.",
                Some(footers.memory_used()),
            ),
            (
                "lakeserve_parquet_metadata_cache_limit_bytes",
                "Bytes of decoded Parquet footers and page indexes the server may hold.",
                Some(footers.cache_limit()),
            ),
            (
                "lakeserve_history_statistics_bytes",
                "Bytes the rows observed of scans and joins hold.",
                self.metadata.history.as_ref().map(|h| h.memory_used()),
            ),
            (
                "lakeserve_history_statistics_limit_bytes",
                "Bytes the rows observed of scans and joins may hold.",
                self.metadata.history.as_ref().map(|h| h.memory_limit()),
            ),
            (
                "lakeserve_history_statistics_entries",
                "Scans and joins whose rows the history holds.",
                self.metadata.history.as_ref().map(|h| h.len()),
            ),
            (
                "lakeserve_parquet_decompressed_pages_bytes",
                "Bytes of decompressed Parquet pages held.",
                pages.map(|stats| stats.held_bytes as usize),
            ),
            (
                "lakeserve_parquet_decompressed_pages_capacity_bytes",
                "Bytes of decompressed Parquet pages the server may hold now: the lower of their target and what queries leave.",
                pages.map(|stats| stats.capacity_bytes as usize),
            ),
            (
                "lakeserve_parquet_decompressed_pages_target_bytes",
                "Bytes of decompressed Parquet pages that save the most time, as last measured.",
                pages.map(|stats| stats.target_bytes as usize),
            ),
        ]
        .into_iter()
        .chain(reuse_gauges(artifacts.as_ref()))
        .chain([
            (
                "lakeserve_query_memory_reserved_bytes",
                "Bytes that running queries have reserved from the query memory pool.",
                Some(self.pool.reserved_by_queries()),
            ),
            (
                "lakeserve_heavy_queries",
                "Running queries that hold more memory than a light query may.",
                Some(self.pool.heavy_queries()),
            ),
        ]) {
            if let Some(value) = value {
                write_metric(out, "gauge", name, help, value);
            }
        }
        render_areas(out);
        let attributed = Area::ALL
            .into_iter()
            .map(Area::held)
            .chain(queries.iter().map(|query| query.held()))
            .fold(0usize, usize::saturating_add);
        for (name, help, value) in [
            (
                "lakeserve_memory_unattributed_bytes",
                "Bytes the allocator counts that neither a running query nor an area holds: the caches of decoded metadata and pages, and everything else.",
                SERVER.used().saturating_sub(attributed) as u64,
            ),
            (
                "lakeserve_iceberg_table_metadata_entries",
                "Iceberg metadata files held decoded.",
                iceberg.table_metadata_entries(),
            ),
            (
                "lakeserve_iceberg_snapshot_entries",
                "Iceberg snapshots whose manifest lists and files are held.",
                iceberg.snapshot_entries(),
            ),
        ] {
            write_metric(out, "gauge", name, help, value);
        }
    }

    /// Serves the endpoint until the listener fails.
    pub(crate) async fn serve(self: Arc<Self>, address: SocketAddr) -> std::io::Result<()> {
        let listener = TcpListener::bind(address).await?;
        info!("metrics endpoint listening on {}", listener.local_addr()?);
        let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            let connection = Arc::clone(&connections)
                .acquire_owned()
                .await
                .map_err(std::io::Error::other)?;
            let (stream, _) = listener.accept().await?;
            let metrics = Arc::clone(&self);
            tokio::spawn(async move {
                let service = service_fn(|request: Request<hyper::body::Incoming>| {
                    let metrics = Arc::clone(&metrics);
                    async move {
                        let response = if request.uri().path() == "/metrics" {
                            exposition(metrics.render())
                        } else {
                            let mut response =
                                Response::new(Full::new(Bytes::from_static(b"not found\n")));
                            *response.status_mut() = StatusCode::NOT_FOUND;
                            response
                        };
                        Ok::<_, Infallible>(response)
                    }
                });
                if let Err(e) = http1_builder()
                    .serve_connection(TokioIo::new(stream), service)
                    .await
                {
                    warn!("metrics connection failed: {e}");
                }
                drop(connection);
            });
        }
    }
}

/// The counters of the artifacts kept for later queries.
fn render_reuse_counters(out: &mut String, stats: &ArtifactCacheStats) {
    for (name, help, value) in [
        (
            "lakeserve_reuse_hits_total",
            "Artifacts (results of parts of plans) that queries took from the cache instead of computing them.",
            stats.hits,
        ),
        (
            "lakeserve_reuse_misses_total",
            "Artifacts that queries asked the cache for and it did not hold.",
            stats.misses,
        ),
        (
            "lakeserve_reuse_stored_total",
            "Artifacts the cache kept.",
            stats.stored,
        ),
        (
            "lakeserve_reuse_evicted_total",
            "Artifacts the cache evicted: for ones that save more, or to give memory back to queries.",
            stats.evicted,
        ),
        (
            "lakeserve_reuse_declined_size_total",
            "Artifacts the cache did not keep: larger than a quarter of its limit.",
            stats.declined_size,
        ),
        (
            "lakeserve_reuse_declined_room_total",
            "Artifacts the cache did not keep: they save less than what they would evict, or queries leave them no room.",
            stats.declined_room,
        ),
    ] {
        write_metric(out, "counter", name, help, value);
    }
    for (name, help, nanos) in [
        (
            "lakeserve_reuse_saved_seconds_total",
            "Time the artifacts taken from the cache took to compute: what queries saved.",
            stats.saved_nanos,
        ),
        (
            "lakeserve_reuse_stored_seconds_total",
            "Time the artifacts the cache kept took to compute.",
            stats.stored_nanos,
        ),
    ] {
        let seconds = format!("{:.6}", nanos as f64 / 1e9);
        write_metric(out, "counter", name, help, seconds);
    }
}

/// The gauges of the artifacts kept for later queries, of a node that keeps any.
fn reuse_gauges(
    stats: Option<&ArtifactCacheStats>,
) -> [(&'static str, &'static str, Option<usize>); 4] {
    [
        (
            "lakeserve_reuse_entries",
            "Artifacts the cache holds for later queries.",
            stats.map(|stats| stats.entries),
        ),
        (
            "lakeserve_reuse_bytes",
            "Bytes of the artifacts held for later queries: more than the server may hold now while queries use what it would evict.",
            stats.map(|stats| stats.held_bytes),
        ),
        (
            "lakeserve_reuse_capacity_bytes",
            "Bytes of artifacts the server may hold now: what queries leave of their limit.",
            stats.map(|stats| stats.capacity_bytes),
        ),
        (
            "lakeserve_reuse_limit_bytes",
            "Bytes of artifacts the server may hold when queries leave them room.",
            stats.map(|stats| stats.limit_bytes),
        ),
    ]
}

/// What table maintenance did, all tables together, and what its tables owe now.
fn render_maintenance(
    out: &mut String,
    maintenance: &lakeserve_spark_connect::maintenance::MaintenanceService,
) {
    for (name, help, value) in maintenance.counters() {
        let name = format!("lakeserve_maintenance_{name}_total");
        write_metric(out, "counter", &name, help, value);
    }
    let status = maintenance.status();
    let sum = |value: fn(&lakeserve_spark_connect::maintenance::TableStatus) -> u64| -> u64 {
        status.tables.iter().map(value).sum()
    };
    for (name, help, value) in [
        (
            "lakeserve_maintenance_tables",
            "Tables under automatic maintenance.",
            status.tables.len() as u64,
        ),
        (
            "lakeserve_maintenance_running",
            "Tables whose state is being read or whose maintenance action is running.",
            status.running as u64,
        ),
        (
            "lakeserve_maintenance_hard_pressure_tables",
            "Tables whose debt is past a hard threshold, which slows ingest's commits.",
            sum(|table| u64::from(matches!(table.pressure.as_str(), "hard" | "stop"))),
        ),
        (
            "lakeserve_maintenance_stop_pressure_tables",
            "Tables whose debt is past a hard threshold many times over, which stops ingest.",
            sum(|table| u64::from(table.pressure.as_str() == "stop")),
        ),
        (
            "lakeserve_maintenance_failing_tables",
            "Tables whose last state read or action failed and is being retried.",
            sum(|table| u64::from(table.consecutive_failures > 0)),
        ),
        (
            "lakeserve_maintenance_small_files",
            "Data files below full size at the last read of each table.",
            sum(|table| table.debt.map_or(0, |debt| debt.small_files())),
        ),
        (
            "lakeserve_maintenance_snapshots",
            "Snapshots at the last read of each table.",
            sum(|table| table.debt.map_or(0, |debt| debt.snapshots)),
        ),
    ] {
        write_metric(out, "gauge", name, help, value);
    }
}

/// What each part of the server that is not a query holds, by its area: what its work allocated
/// outside any query and has not freed, and what the values it holds count.
fn render_areas(out: &mut String) {
    for (name, help, value) in [
        (
            "lakeserve_memory_area_bytes",
            "Bytes a part of the server that is not a query holds: what its work allocated outside any query and has not freed, and what the values it holds count.",
            Area::held as fn(Area) -> usize,
        ),
        (
            "lakeserve_memory_area_adopted_bytes",
            "Bytes the values a part of the server holds count, such as the entries of its caches, as measured when they were made.",
            Area::adopted,
        ),
    ] {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
        for area in Area::ALL {
            let _ = writeln!(out, "{name}{{area=\"{}\"}} {}", area.name(), value(area));
        }
    }
}

/// Writes one metric of `kind` (counter or gauge) with its help text.
fn write_metric(out: &mut String, kind: &str, name: &str, help: &str, value: impl Display) {
    // Writing to a String cannot fail.
    let _ = writeln!(
        out,
        "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
    );
}

/// What admission did: the queries it admitted, those that waited and how long, those it refused
/// by why, and the queries running and waiting now.
fn render_admission(out: &mut String, admission: &Admission) {
    let s = admission.snapshot();
    let _ = writeln!(
        out,
        "# HELP lakeserve_admission_admitted_total Queries admitted to run, at once or after they waited.\n\
         # TYPE lakeserve_admission_admitted_total counter\n\
         lakeserve_admission_admitted_total {}\n\
         # HELP lakeserve_admission_waited_total Queries admitted after they waited for a place.\n\
         # TYPE lakeserve_admission_waited_total counter\n\
         lakeserve_admission_waited_total {}\n\
         # HELP lakeserve_admission_wait_seconds_total The time queries admitted after they waited waited, in all.\n\
         # TYPE lakeserve_admission_wait_seconds_total counter\n\
         lakeserve_admission_wait_seconds_total {}\n\
         # HELP lakeserve_admission_refused_total Queries refused with a retryable error, by why.\n\
         # TYPE lakeserve_admission_refused_total counter\n\
         lakeserve_admission_refused_total{{reason=\"queue_full\"}} {}\n\
         lakeserve_admission_refused_total{{reason=\"expected_wait\"}} {}\n\
         lakeserve_admission_refused_total{{reason=\"timeout\"}} {}\n\
         lakeserve_admission_refused_total{{reason=\"shed\"}} {}\n\
         # HELP lakeserve_admission_running Queries that hold a place to run.\n\
         # TYPE lakeserve_admission_running gauge\n\
         lakeserve_admission_running {}\n\
         # HELP lakeserve_admission_queued Queries waiting for a place.\n\
         # TYPE lakeserve_admission_queued gauge\n\
         lakeserve_admission_queued {}\n\
         # HELP lakeserve_admission_overloaded Whether the queue is overloaded, so that places go to the newest waiters and old ones are shed.\n\
         # TYPE lakeserve_admission_overloaded gauge\n\
         lakeserve_admission_overloaded {}",
        s.admitted,
        s.waited,
        s.wait_seconds,
        s.refused_full,
        s.refused_wait,
        s.refused_timeout,
        s.refused_shed,
        s.running,
        s.queued,
        u8::from(s.overloaded),
    );
}

/// What buffered ingest did, all tables together, and what its journals hold now.
fn render_ingest(out: &mut String, ingest: &IngestService) {
    for (name, help, value) in ingest.metrics().described() {
        let name = format!("lakeserve_ingest_{name}_total");
        write_metric(out, "counter", &name, help, value);
    }
    let tables = ingest.status();
    let sum = |value: fn(&lakeserve_spark_connect::ingest::TableStatus) -> u64| -> u64 {
        tables.iter().map(value).sum()
    };
    for (name, help, value) in [
        (
            "lakeserve_ingest_tables",
            "Tables that have an ingest journal.",
            tables.len() as u64,
        ),
        (
            "lakeserve_ingest_buffered_rows",
            "Rows acknowledged and not yet committed to their tables.",
            sum(|table| table.buffered_rows),
        ),
        (
            "lakeserve_ingest_buffered_bytes",
            "Bytes of encoded rows acknowledged and not yet committed to their tables.",
            sum(|table| table.buffered_bytes),
        ),
        (
            "lakeserve_ingest_memory_bytes",
            "Bytes of encoded rows that ingest holds in memory.",
            sum(|table| table.memory_bytes),
        ),
        (
            "lakeserve_ingest_journal_bytes",
            "Bytes of the ingest journals' segments on disk.",
            sum(|table| table.journal_bytes),
        ),
        (
            "lakeserve_ingest_paused_tables",
            "Tables whose publication waits for maintenance to catch up.",
            sum(|table| u64::from(table.paused)),
        ),
        (
            "lakeserve_ingest_throttled_tables",
            "Tables committed less often, in larger commits, while maintenance is far behind.",
            sum(|table| u64::from(table.throttled)),
        ),
        (
            "lakeserve_ingest_stalled_tables",
            "Tables whose publication is stopped until someone acts: see GET /v1/ingest.",
            sum(|table| u64::from(table.stalled)),
        ),
        (
            "lakeserve_ingest_failing_tables",
            "Tables whose last publication or recovery failed and is being retried.",
            sum(|table| u64::from(table.last_error.is_some())),
        ),
    ] {
        write_metric(out, "gauge", name, help, value);
    }
}

/// The queries a coordinator answered, by how they ended, and the time they took.
fn render_placements(out: &mut String, placements: &Placements) {
    let counts = placements.counts();
    let _ = writeln!(
        out,
        "# HELP lakeserve_query_placements_total Queries of a coordinator with workers by where \
         they ran: on the workers, with only the gathering and finishing of rows left on the \
         coordinator (workers_full) or more (workers_partial), or whole on the coordinator, by \
         why.\n\
         # TYPE lakeserve_query_placements_total counter\n\
         lakeserve_query_placements_total{{placement=\"workers_full\"}} {}\n\
         lakeserve_query_placements_total{{placement=\"workers_partial\"}} {}",
        counts.workers_full, counts.workers_partial
    );
    for (why, count) in counts.unplaced {
        let _ = writeln!(
            out,
            "lakeserve_query_placements_total{{placement=\"coordinator\",reason=\"{}\"}} {count}",
            why.label()
        );
    }
    let _ = writeln!(
        out,
        "# HELP lakeserve_stripped_dynamic_filters_total Dynamic filters that queries placed on \
         the workers lost, as their producer and their scan ran in different pieces of the plan.\n\
         # TYPE lakeserve_stripped_dynamic_filters_total counter\n\
         lakeserve_stripped_dynamic_filters_total {}",
        counts.stripped_filters
    );
}

fn render_queries(out: &mut String, queries: &QueryCounters) {
    let queries = queries.snapshot();
    let _ = writeln!(
        out,
        "# HELP lakeserve_queries_total Queries this server answered, by how they ended.\n\
         # TYPE lakeserve_queries_total counter\n\
         lakeserve_queries_total{{outcome=\"finished\"}} {}\n\
         lakeserve_queries_total{{outcome=\"failed\"}} {}\n\
         lakeserve_queries_total{{outcome=\"cancelled\"}} {}",
        queries.finished, queries.failed, queries.cancelled
    );
    write_metric(
        out,
        "counter",
        "lakeserve_query_seconds_total",
        "Time queries took, from request to their last response.",
        format_args!("{:.6}", queries.seconds),
    );
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use datafusion::physical_plan::fingerprint::Fingerprint;

    use super::*;

    /// What a node reports of its artifacts: the lines, and the metrics among them.
    fn reuse(artifacts: Option<&ArtifactCache>) -> (usize, Vec<String>) {
        let stats = artifacts.map(ArtifactCache::stats);
        let mut out = String::new();
        if let Some(stats) = &stats {
            render_reuse_counters(&mut out, stats);
        }
        for (name, help, value) in reuse_gauges(stats.as_ref()) {
            if let Some(value) = value {
                write_metric(&mut out, "gauge", name, help, value);
            }
        }
        let metrics = out.lines().filter(|line| !line.starts_with('#'));
        (out.lines().count(), metrics.map(str::to_string).collect())
    }

    #[test]
    fn metrics_are_sent_as_prometheus_text() {
        let response = exposition("lakeserve_up 1\n".to_string());
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[CONTENT_TYPE],
            "text/plain; version=0.0.4; charset=utf-8"
        );
    }

    #[test]
    fn a_node_reports_the_artifacts_it_keeps_and_a_node_that_keeps_none_reports_none() {
        assert_eq!(reuse(None), (0, vec![]));
        let artifacts = ArtifactCache::new(4096).unwrap();
        let key = |n: u8| Fingerprint::from_bytes([n; 16]);
        // One that took a second and a half is kept and used twice, one is asked for and not
        // held, and one is larger than the cache keeps.
        let cost = Duration::from_millis(1500);
        assert!(artifacts.insert(key(1), Arc::new(()), 100, cost));
        assert!(artifacts.get(&key(1)).is_some() && artifacts.get(&key(1)).is_some());
        assert!(artifacts.get(&key(2)).is_none());
        assert!(!artifacts.insert(key(3), Arc::new(()), 2048, cost));
        let (lines, metrics) = reuse(Some(&artifacts));
        assert_eq!(
            metrics,
            [
                "lakeserve_reuse_hits_total 2".to_string(),
                "lakeserve_reuse_misses_total 1".to_string(),
                "lakeserve_reuse_stored_total 1".to_string(),
                "lakeserve_reuse_evicted_total 0".to_string(),
                "lakeserve_reuse_declined_size_total 1".to_string(),
                "lakeserve_reuse_declined_room_total 0".to_string(),
                "lakeserve_reuse_saved_seconds_total 3.000000".to_string(),
                "lakeserve_reuse_stored_seconds_total 1.500000".to_string(),
                "lakeserve_reuse_entries 1".to_string(),
                format!("lakeserve_reuse_bytes {}", artifacts.held()),
                "lakeserve_reuse_capacity_bytes 4096".to_string(),
                "lakeserve_reuse_limit_bytes 4096".to_string(),
            ]
        );
        // Each with its help and its type.
        assert_eq!(lines, 3 * metrics.len());
        // What queries leave of the limit is what the server may hold now.
        artifacts.resize(1024);
        let metrics = reuse(Some(&artifacts)).1;
        assert_eq!(metrics[10], "lakeserve_reuse_capacity_bytes 1024");
        assert_eq!(metrics[11], "lakeserve_reuse_limit_bytes 4096");
    }
}

#[cfg(test)]
mod placement_tests {
    use super::*;

    #[test]
    fn placements_render_by_where_and_why() {
        let mut out = String::new();
        render_placements(&mut out, &Placements::default());
        let lines: Vec<_> = out.lines().filter(|line| !line.starts_with('#')).collect();
        assert_eq!(
            lines,
            [
                "lakeserve_query_placements_total{placement=\"workers_full\"} 0",
                "lakeserve_query_placements_total{placement=\"workers_partial\"} 0",
                "lakeserve_query_placements_total{placement=\"coordinator\",reason=\"no_workers\"} 0",
                "lakeserve_query_placements_total{placement=\"coordinator\",reason=\"scoped_store\"} 0",
                "lakeserve_query_placements_total{placement=\"coordinator\",reason=\"small_write\"} 0",
                "lakeserve_query_placements_total{placement=\"coordinator\",reason=\"no_files\"} 0",
                "lakeserve_query_placements_total{placement=\"coordinator\",reason=\"not_staged\"} 0",
                "lakeserve_stripped_dynamic_filters_total 0",
            ]
        );
    }
}
