//! A Prometheus text endpoint (`GET /metrics`) for process counters and memory gauges.

use std::convert::Infallible;
use std::fmt::{Display, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use datafusion::execution::cache::Cache as _;
use http_body_util::Full;
use hyper::header::{CONTENT_TYPE, HeaderValue};
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use lakeserve_distributed::{
    JOIN_PRUNING, MEMORY_ADMISSION, MemoryAdmissionCounters, Placements, REPEATED_PARTS, STEERING,
    WAIT_BUCKETS,
};
use lakeserve_execution::admission::Admission;
use lakeserve_execution::memory_pool::ServerMemoryPool;
use lakeserve_execution::reuse::{ArtifactCache, ArtifactCacheStats};
use lakeserve_maintenance_service::MaintenanceService;
use lakeserve_memory::{SERVER, ScanGate};
use lakeserve_spark_connect::http::http1_builder;
use lakeserve_spark_connect::insert::{AsyncInserts, BufferStats};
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
    pub queries: Arc<QueryCounters>,
    pub admission: Arc<Admission>,
    pub placements: Option<Arc<Placements>>,
    /// The buffer of inserts, once the coordinator has made it.
    pub inserts: Arc<OnceLock<Arc<AsyncInserts>>>,
    /// Table maintenance, once the server has started it.
    pub maintenance: Arc<OnceLock<Arc<MaintenanceService>>>,
}

impl Metrics {
    /// Every counter and gauge in the Prometheus text exposition format.
    fn render(&self) -> String {
        let mut out = String::new();
        self.render_counters(&mut out);
        self.render_gauges(&mut out);
        if let Some(served) = &self.served {
            render_queries(&mut out, &served.queries);
            render_admission(&mut out, &served.admission);
            render_memory_admission(&mut out, &MEMORY_ADMISSION);
            if let Some(placements) = &served.placements {
                render_placements(&mut out, placements);
            }
            if let Some(inserts) = served.inserts.get() {
                render_inserts(&mut out, &inserts.stats());
            }
            if let Some(maintenance) = served.maintenance.get() {
                render_maintenance(&mut out, maintenance);
            }
        }
        render_orphan_sweeps(&mut out, lakeserve_iceberg::process_orphan_sweep_stats());
        out
    }

    fn render_counters(&self, out: &mut String) {
        let requests = self.object_stores.snapshot();
        let cache = &self.cache;
        let peers = cache.peer_read_stats();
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
                "Bytes of fetched blocks the block cache did not write: its queue of writes was full, or queries needed the memory.",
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
                "lakeserve_block_cache_peer_reads_total",
                "Reads of blocks of ranges other workers own that the block cache asked of those workers' caches.",
                peers.reads,
            ),
            (
                "lakeserve_block_cache_peer_read_bytes_total",
                "Bytes that other workers' caches returned to the block cache's reads.",
                peers.read_bytes,
            ),
            (
                "lakeserve_block_cache_peer_admitted_bytes_total",
                "Bytes read from other workers' caches that the block cache kept, as blocks read from peers a second time lately.",
                peers.admitted_bytes,
            ),
            (
                "lakeserve_block_cache_peer_held_reads_total",
                "Reads from other workers' caches of blocks they held, answered before object storage was asked.",
                peers.held_reads,
            ),
            (
                "lakeserve_block_cache_peer_held_read_bytes_total",
                "Bytes of those reads.",
                peers.held_read_bytes,
            ),
            (
                "lakeserve_block_cache_peer_held_read_micros_total",
                "Microseconds from asking for those reads to their last byte.",
                peers.held_read_micros,
            ),
            (
                "lakeserve_block_cache_peer_read_failures_total",
                "Reads from other workers' caches that failed or returned other bytes than asked, and went to object storage.",
                peers.failed,
            ),
            (
                "lakeserve_block_cache_peer_read_declines_total",
                "Reads from other workers' caches that the owner declined, as it could not serve them without waiting, and that went to object storage at once.",
                peers.declined,
            ),
            (
                "lakeserve_block_cache_peer_read_hedges_total",
                "Reads from other workers' caches not answered within an object store request's time, which asked object storage as well.",
                peers.hedged,
            ),
            (
                "lakeserve_block_cache_peer_read_store_wins_total",
                "Hedged reads that object storage answered before the other worker's cache.",
                peers.store_won,
            ),
            (
                "lakeserve_block_cache_peer_served_total",
                "Reads of blocks this worker owns that the block cache served to other workers.",
                peers.served,
            ),
            (
                "lakeserve_block_cache_peer_served_bytes_total",
                "Bytes the block cache served to other workers.",
                peers.served_bytes,
            ),
            (
                "lakeserve_block_cache_peer_served_micros_total",
                "Microseconds the block cache took to read what it served to other workers, from asking for it to its last byte.",
                peers.served_micros,
            ),
            (
                "lakeserve_block_cache_peer_served_cpu_nanos_total",
                "Thread CPU nanoseconds polling cache reads for peers on Linux, excluding waiting and transport.",
                peers.served_cpu_nanos,
            ),
            (
                "lakeserve_block_cache_peer_fetching_reads_total",
                "Reads answered by a peer that had to fetch the data.",
                peers.fetching_reads,
            ),
            (
                "lakeserve_block_cache_peer_fetching_read_bytes_total",
                "Bytes read from peers that had to fetch the data.",
                peers.fetching_read_bytes,
            ),
            (
                "lakeserve_block_cache_peer_fetching_read_micros_total",
                "Microseconds waiting for reads answered by peers that had to fetch the data.",
                peers.fetching_read_micros,
            ),
            (
                "lakeserve_block_cache_peer_refused_total",
                "Reads from other workers that the block cache declined: it could not serve them without waiting for its fetches, or serves as many as it may.",
                peers.refused,
            ),
            (
                "lakeserve_block_cache_peer_refused_late_total",
                "Of the reads from other workers that the block cache declined, those of blocks it held whose bytes, behind those it was sending that worker, would have reached it after it asked the store as well.",
                peers.refused_late,
            ),
            (
                "lakeserve_block_cache_peer_slice_reads_total",
                "Of the reads asked of other servers' caches, those of footers, page indexes and other small reads.",
                peers.slice_reads,
            ),
            (
                "lakeserve_block_cache_peer_slice_held_reads_total",
                "Of those, reads that the server asked held, answered before object storage was asked.",
                peers.slice_held_reads,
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
                "Queries the server cancelled, each the one that held the most beyond its grant, to stay below its hard limit.",
                self.pool.cancelled_queries(),
            ),
        ].into_iter().chain(cache.lookup_metrics()) {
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
        let steering = &STEERING;
        for (name, help, value) in [
            (
                "lakeserve_steered_scans_total",
                "Scans planned so that their pieces move between the workers that run them.",
                load(&steering.scans),
            ),
            (
                "lakeserve_steered_requests_total",
                "Requests for more pieces that this process's workers sent their coordinators.",
                load(&steering.requests),
            ),
            (
                "lakeserve_steered_reports_total",
                "Progress that this process's workers told their coordinators unasked.",
                load(&steering.reports),
            ),
            (
                "lakeserve_steered_granted_pieces_total",
                "Pieces that this coordinator granted to workers that asked for more.",
                load(&steering.granted_pieces),
            ),
            (
                "lakeserve_steered_home_pieces_total",
                "Granted pieces that the coordinator held back for the worker that asked.",
                load(&steering.home_pieces),
            ),
            (
                "lakeserve_steered_remote_pieces_total",
                "Granted pieces that the coordinator held back for another worker.",
                load(&steering.remote_pieces),
            ),
            (
                "lakeserve_steered_stolen_pieces_total",
                "Granted pieces that another worker gave up from its queue.",
                load(&steering.stolen_pieces),
            ),
            (
                "lakeserve_steered_moved_bytes_total",
                "Bytes of granted pieces that a worker other than their own read.",
                load(&steering.moved_bytes),
            ),
            (
                "lakeserve_steered_releases_total",
                "Asks to a worker to give up unstarted pieces for another.",
                load(&steering.releases),
            ),
            (
                "lakeserve_steered_releases_empty_total",
                "Asks to give up pieces that a worker answered with none.",
                load(&steering.releases_empty),
            ),
            (
                "lakeserve_steered_releases_skipped_total",
                "Asks to give up pieces that the coordinator did not send, as none could pass.",
                load(&steering.releases_skipped),
            ),
            (
                "lakeserve_steered_released_pieces_total",
                "Pieces that this process's workers gave up for others.",
                load(&steering.released_pieces),
            ),
        ] {
            write_metric(out, "counter", name, help, value);
        }
        let flights = &lakeserve_execution::inflight::INFLIGHT;
        for (name, help, value) in [
            (
                "lakeserve_inflight_contended_total",
                "Live aggregate lookups that found the directory locked.",
                load(&flights.contended),
            ),
            (
                "lakeserve_inflight_busy_total",
                "Live aggregate lookups skipped because the directory stayed locked.",
                load(&flights.busy),
            ),
            (
                "lakeserve_inflight_offers_total",
                "Aggregates available to other running queries.",
                load(&flights.offers),
            ),
            (
                "lakeserve_inflight_joins_total",
                "Readers admitted to a live aggregate.",
                load(&flights.joins),
            ),
            (
                "lakeserve_inflight_replays_total",
                "Readers given a complete aggregate.",
                load(&flights.replays),
            ),
            (
                "lakeserve_inflight_projected_total",
                "Readers projecting a different list of measures.",
                load(&flights.projected),
            ),
            (
                "lakeserve_inflight_filtered_total",
                "Readers restricting a grouping key.",
                load(&flights.filtered),
            ),
            (
                "lakeserve_inflight_fallbacks_total",
                "Readers reverting to their own original plan.",
                load(&flights.fallbacks),
            ),
            (
                "lakeserve_inflight_timeouts_total",
                "Readers reaching the wait deadline.",
                load(&flights.timeouts),
            ),
            (
                "lakeserve_inflight_abandoned_total",
                "Aggregates abandoned with pending readers.",
                load(&flights.abandoned),
            ),
            (
                "lakeserve_inflight_declined_total",
                "Aggregates exceeding their reservation.",
                load(&flights.declined),
            ),
            (
                "lakeserve_inflight_cooldowns_total",
                "Attempts bypassed after a recent refusal.",
                load(&flights.cooldowns),
            ),
            (
                "lakeserve_inflight_oversized_total",
                "Aggregates bypassed by the size estimate.",
                load(&flights.oversized),
            ),
            (
                "lakeserve_inflight_refused_total",
                "Requests declined before waiting due to memory pressure.",
                load(&flights.refused),
            ),
            (
                "lakeserve_inflight_wait_ns_total",
                "Nanoseconds spent waiting for producers.",
                load(&flights.wait_ns),
            ),
            (
                "lakeserve_inflight_cancelled_total",
                "Readers dropped while waiting.",
                load(&flights.cancelled),
            ),
            (
                "lakeserve_inflight_observed_total",
                "Readers with an eligible live producer in observation mode.",
                load(&flights.observed),
            ),
            (
                "lakeserve_inflight_observed_compute_ns_total",
                "Operator compute time of shadow readers in nanoseconds.",
                load(&flights.observed_compute_ns),
            ),
            (
                "lakeserve_inflight_buffered_bytes_total",
                "Bytes of complete aggregate batches published.",
                load(&flights.buffered_bytes),
            ),
        ] {
            write_metric(out, "counter", name, help, value);
        }
        for (name, help, value) in [
            (
                "lakeserve_inflight_active",
                "Aggregates open to readers.",
                load(&flights.active),
            ),
            (
                "lakeserve_inflight_waiting",
                "Readers currently awaiting an aggregate.",
                load(&flights.waiting),
            ),
            (
                "lakeserve_inflight_reserved_bytes",
                "Memory reserved for live aggregate results.",
                load(&flights.reserved),
            ),
        ] {
            write_metric(out, "gauge", name, help, value);
        }
        let repeated = &REPEATED_PARTS;
        for (name, help, value) in [
            (
                "lakeserve_repeated_parts_evaluated_total",
                "Parts that a query computes more than once, evaluated once first on a cluster.",
                load(&repeated.evaluated),
            ),
            (
                "lakeserve_repeated_parts_copies_replaced_total",
                "Copies of repeated parts that read the evaluated rows in place of running.",
                load(&repeated.copies_replaced),
            ),
            (
                "lakeserve_repeated_parts_bytes_total",
                "Bytes of the rows of repeated parts evaluated first.",
                load(&repeated.bytes),
            ),
            (
                "lakeserve_repeated_parts_let_go_total",
                "Repeated parts evaluated first whose rows passed a cap or that failed: their copies ran as planned.",
                load(&repeated.let_go),
            ),
        ] {
            write_metric(out, "counter", name, help, value);
        }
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
                "lakeserve_join_pruning_scans_considered_total",
                "Probe scans checked for pruning in accepted plans.",
                load(&pruning.scans_considered),
            ),
            (
                "lakeserve_join_pruning_scan_micros_total",
                "Microseconds spent checking and regrouping those probe scans.",
                load(&pruning.scan_micros),
            ),
            (
                "lakeserve_join_pruning_scans_cost_limited_total",
                "Probe scans left intact at the automatic pruning cost cutoff.",
                load(&pruning.scans_cost_limited),
            ),
            (
                "lakeserve_join_pruning_units_retained_by_cost_total",
                "Units ruled out before the cost cutoff but left in the plan.",
                load(&pruning.units_retained_by_cost),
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
                    "Decompressed pages admitted to the cache.",
                    stats.admitted,
                ),
                (
                    "lakeserve_parquet_decompressed_pages_declined_total",
                    "Pages skipped by admission policy, capacity or scan settings.",
                    stats.declined,
                ),
            ] {
                write_metric(out, "counter", name, help, value);
            }
        }
        if let Some(batches) = &self.metadata.batches {
            let stats = batches.stats();
            for (name, help, value) in [
                (
                    "lakeserve_parquet_decoded_batches_hits_total",
                    "Batches of columns scans found decoded in the cache.",
                    stats.hits,
                ),
                (
                    "lakeserve_parquet_decoded_batches_hit_bytes_total",
                    "Bytes of the batches scans found decoded in the cache.",
                    stats.hit_bytes,
                ),
                (
                    "lakeserve_parquet_decoded_batches_misses_total",
                    "Lookups of batches that the cache did not have.",
                    stats.misses,
                ),
                (
                    "lakeserve_parquet_decoded_batches_admitted_total",
                    "Decoded batches admitted to the cache.",
                    stats.admitted,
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
        let batches = self
            .metadata
            .batches
            .as_ref()
            .map(|batches| batches.stats());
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
                "Target bytes of decompressed pages based on measured savings and recent local fills.",
                pages.map(|stats| stats.target_bytes as usize),
            ),
            (
                "lakeserve_parquet_decoded_batches_bytes",
                "Bytes of decoded batches of Parquet columns held.",
                batches.map(|stats| stats.held_bytes as usize),
            ),
            (
                "lakeserve_parquet_decoded_batches_capacity_bytes",
                "Bytes of decoded batches the server may hold now: what queries leave, less what the OS page cache needs.",
                batches.map(|stats| stats.capacity_bytes as usize),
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
                "lakeserve_query_memory_granted_bytes",
                "Bytes running queries were granted when they were admitted on memory, as the allocator counts them.",
                Some(
                    self.pool
                        .grants()
                        .iter()
                        .map(|grant| usize::try_from(grant.bytes).unwrap_or(usize::MAX))
                        .fold(0, usize::saturating_add),
                ),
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

/// What table maintenance did, and the backlog of the tables it maintains.
fn render_maintenance(out: &mut String, maintenance: &MaintenanceService) {
    for (name, help, value) in maintenance.counters().described() {
        write_metric(
            out,
            "counter",
            &format!("lakeserve_maintenance_{name}"),
            help,
            value,
        );
    }
    let status = maintenance.status();
    let backlogs: Vec<_> = status
        .tables
        .iter()
        .filter_map(|table| table.backlog.as_ref())
        .collect();
    let gauges: [(&str, &str, u64); 5] = [
        (
            "tables",
            "Tables that maintenance looks after.",
            status.tables.len() as u64,
        ),
        (
            "running",
            "Maintenance actions running now.",
            status.running as u64,
        ),
        (
            "unfinished_files",
            "Data files below the size at which a file is done, over the maintained tables.",
            backlogs.iter().map(|b| b.unfinished_files as u64).sum(),
        ),
        (
            "peak_mergeable_files",
            "The most unfinished files that compaction could merge in one partition of a maintained table.",
            backlogs
                .iter()
                .map(|b| b.peak_mergeable_files as u64)
                .max()
                .unwrap_or(0),
        ),
        (
            "snapshots",
            "Snapshots of the maintained tables.",
            backlogs.iter().map(|b| b.snapshots as u64).sum(),
        ),
    ];
    for (name, help, value) in gauges {
        write_metric(
            out,
            "gauge",
            &format!("lakeserve_maintenance_{name}"),
            help,
            value,
        );
    }
}

/// What `remove_orphan_files` found and deleted across all sweeps on this node.
fn render_orphan_sweeps(out: &mut String, stats: &lakeserve_iceberg::OrphanSweepStats) {
    for (name, help, value) in [
        (
            "lakeserve_orphan_bytes_found_total",
            "Bytes of candidate orphan files found by remove_orphan_files sweeps.",
            stats.bytes_found(),
        ),
        (
            "lakeserve_orphan_bytes_deleted_total",
            "Bytes of orphan files deleted by remove_orphan_files sweeps.",
            stats.bytes_deleted(),
        ),
    ] {
        write_metric(out, "counter", name, help, value);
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

/// What the buffer of inserts did: the statements and rows it took, the commits that held them
/// and the statements it refused, and what it holds now.
fn render_inserts(out: &mut String, stats: &BufferStats) {
    for (name, help, value) in [
        (
            "lakeserve_insert_writer_jobs_total",
            "Writer jobs completed before separate snapshot publication.",
            stats.writer_jobs,
        ),
        (
            "lakeserve_insert_staged_files_total",
            "Data files completed before separate snapshot publication.",
            stats.staged_files,
        ),
        (
            "lakeserve_insert_staged_input_bytes_total",
            "Fitted Arrow bytes consumed by completed staged writer jobs.",
            stats.staged_input_bytes,
        ),
        (
            "lakeserve_insert_staged_data_bytes_total",
            "Encoded data file bytes produced by completed staged writer jobs.",
            stats.staged_data_bytes,
        ),
        (
            "lakeserve_insert_staged_commits_total",
            "Snapshots published separately from their writer jobs.",
            stats.staged_commits,
        ),
        (
            "lakeserve_insert_combined_commits_total",
            "Snapshots published with files from multiple writer jobs.",
            stats.combined_commits,
        ),
    ] {
        write_metric(out, "counter", name, help, value);
    }
    write_metric(
        out,
        "counter",
        "lakeserve_insert_writer_seconds_total",
        "Time in jobs preparing files for separate publication.",
        stats.writer_time.as_secs_f64(),
    );
    write_metric(
        out,
        "counter",
        "lakeserve_insert_collection_seconds_total",
        "Time waiting for more rows between file production and publication.",
        stats.collection_time.as_secs_f64(),
    );
    write_metric(
        out,
        "counter",
        "lakeserve_insert_publish_seconds_total",
        "Time publishing prepared files, including admission.",
        stats.publish_time.as_secs_f64(),
    );
    let _ = writeln!(
        out,
        "# HELP lakeserve_insert_overlap_bytes Extra bytes reserved from query memory while converting insert input.\n\
         # TYPE lakeserve_insert_overlap_bytes gauge\n\
         lakeserve_insert_overlap_bytes {}\n\
         # HELP lakeserve_insert_statements_total Inserts whose rows were buffered to be committed together.\n\
         # TYPE lakeserve_insert_statements_total counter\n\
         lakeserve_insert_statements_total {}\n\
         # HELP lakeserve_insert_rows_total Rows of the inserts that were buffered.\n\
         # TYPE lakeserve_insert_rows_total counter\n\
         lakeserve_insert_rows_total {}\n\
         # HELP lakeserve_insert_commits_total Commits of buffered inserts, by how they ended.\n\
         # TYPE lakeserve_insert_commits_total counter\n\
         lakeserve_insert_commits_total{{outcome=\"committed\"}} {}\n\
         lakeserve_insert_commits_total{{outcome=\"failed\"}} {}\n\
         # HELP lakeserve_insert_refused_total Inserts refused with a retryable error, as the buffer or the table's backlog was full.\n\
         # TYPE lakeserve_insert_refused_total counter\n\
         lakeserve_insert_refused_total {}\n\
         # HELP lakeserve_insert_table_full_total Inserts refused for reaching one table's buffer limit.\n\
         # TYPE lakeserve_insert_table_full_total counter\n\
         lakeserve_insert_table_full_total {}\n\
         # HELP lakeserve_insert_backlog_total Inserts refused for their table's backlog of small files.\n\
         # TYPE lakeserve_insert_backlog_total counter\n\
         lakeserve_insert_backlog_total {}\n\
         # HELP lakeserve_insert_queue_seconds_total Time waiting for each group to start committing, from its oldest statement.\n\
         # TYPE lakeserve_insert_queue_seconds_total counter\n\
         lakeserve_insert_queue_seconds_total {}\n\
         # HELP lakeserve_insert_commit_seconds_total Time spent committing buffered inserts, including admission.\n\
         # TYPE lakeserve_insert_commit_seconds_total counter\n\
         lakeserve_insert_commit_seconds_total {}\n\
         # HELP lakeserve_insert_buffered_bytes Bytes reserved for inputs, buffered rows, prepared files and replies.\n\
         # TYPE lakeserve_insert_buffered_bytes gauge\n\
         lakeserve_insert_buffered_bytes {}\n\
         # HELP lakeserve_insert_tables Tables whose inserts the server buffers.\n\
         # TYPE lakeserve_insert_tables gauge\n\
         lakeserve_insert_tables {}",
        stats.overlap_bytes,
        stats.statements,
        stats.rows,
        stats.commits,
        stats.failed_commits,
        stats.refused,
        stats.table_full,
        stats.backlog,
        stats.queue_time.as_secs_f64(),
        stats.commit_time.as_secs_f64(),
        stats.buffered_bytes,
        stats.tables,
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

/// What memory admission did: how long queries waited for memory, by priority, where their needs
/// came from, the queries that wait now, and those that started as no granted query ran.
fn render_memory_admission(out: &mut String, admission: &MemoryAdmissionCounters) {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    let _ = writeln!(
        out,
        "# HELP lakeserve_memory_admission_wait_seconds How long queries waited for the memory \
         their plans need before they started, by priority.\n\
         # TYPE lakeserve_memory_admission_wait_seconds histogram"
    );
    for (priority, waits) in ["interactive", "background"].iter().zip(&admission.waits) {
        let mut count = 0;
        for (bucket, bound) in waits.buckets.iter().zip(
            WAIT_BUCKETS
                .iter()
                .map(|bound| bound.to_string())
                .chain(["+Inf".to_string()]),
        ) {
            count += load(bucket);
            let _ = writeln!(
                out,
                "lakeserve_memory_admission_wait_seconds_bucket{{priority=\"{priority}\",le=\"{bound}\"}} {count}"
            );
        }
        let _ = writeln!(
            out,
            "lakeserve_memory_admission_wait_seconds_sum{{priority=\"{priority}\"}} {:.6}\n\
             lakeserve_memory_admission_wait_seconds_count{{priority=\"{priority}\"}} {count}",
            load(&waits.micros) as f64 / 1e6,
        );
    }
    let _ = writeln!(
        out,
        "# HELP lakeserve_memory_admission_needs_total Queries admitted on memory, by where their \
         need came from: runs of the same plan (exact), of the plan with other literals (shape), \
         or for a plan never seen, a guess for one that holds state (prior) or little for one \
         that streams (small).\n\
         # TYPE lakeserve_memory_admission_needs_total counter"
    );
    for (source, count) in MemoryAdmissionCounters::need_sources()
        .iter()
        .zip(&admission.needs)
    {
        let _ = writeln!(
            out,
            "lakeserve_memory_admission_needs_total{{source=\"{source}\"}} {}",
            load(count)
        );
    }
    let _ = writeln!(
        out,
        "# HELP lakeserve_memory_admission_waiting Queries that wait for memory, by priority.\n\
         # TYPE lakeserve_memory_admission_waiting gauge\n\
         lakeserve_memory_admission_waiting{{priority=\"interactive\"}} {}\n\
         lakeserve_memory_admission_waiting{{priority=\"background\"}} {}",
        load(&admission.waiting[0]),
        load(&admission.waiting[1]),
    );
    write_metric(
        out,
        "counter",
        "lakeserve_memory_admission_progress_starts_total",
        "Queries that started without room for their need, as the first to wait while no query \
         admitted on memory ran.",
        load(&admission.progress_starts),
    );
    write_metric(
        out,
        "counter",
        "lakeserve_memory_admission_overdue_starts_total",
        "Queries that started without room for their need, as the first to wait after waiting 60 \
         seconds.",
        load(&admission.overdue_starts),
    );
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
    let _ = writeln!(
        out,
        "# HELP lakeserve_fanout_placed_bytes_total Split bytes of the stages whose scans the \
         workers split, by whether each went to the worker its range prefers when no worker is \
         loaded, which caches it (owner), or to another (other).\n\
         # TYPE lakeserve_fanout_placed_bytes_total counter\n\
         lakeserve_fanout_placed_bytes_total{{worker=\"owner\"}} {}\n\
         lakeserve_fanout_placed_bytes_total{{worker=\"other\"}} {}\n\
         # HELP lakeserve_fanout_stages_total Stages whose scans the workers split, by whether \
         a worker whose CPU stayed much busier than the others' took less of them (shed) or \
         cores alone placed them (cores).\n\
         # TYPE lakeserve_fanout_stages_total counter\n\
         lakeserve_fanout_stages_total{{placement=\"shed\"}} {}\n\
         lakeserve_fanout_stages_total{{placement=\"cores\"}} {}",
        counts.fanout_owner_bytes,
        counts.fanout_other_bytes,
        counts.fanout_shed_stages,
        counts
            .fanout_stages
            .saturating_sub(counts.fanout_shed_stages),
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
    fn memory_admission_renders_its_waits_as_a_histogram_by_priority() {
        let counters = MemoryAdmissionCounters::new();
        counters.waits[1].observe(std::time::Duration::from_millis(300));
        counters.waits[1].observe(std::time::Duration::from_secs(20));
        counters.needs[0].store(3, Ordering::Relaxed);
        let mut out = String::new();
        render_memory_admission(&mut out, &counters);
        let lines: Vec<_> = out.lines().filter(|line| !line.starts_with('#')).collect();
        for line in [
            "lakeserve_memory_admission_wait_seconds_bucket{priority=\"interactive\",le=\"+Inf\"} 0",
            "lakeserve_memory_admission_wait_seconds_bucket{priority=\"background\",le=\"0.1\"} 0",
            "lakeserve_memory_admission_wait_seconds_bucket{priority=\"background\",le=\"0.5\"} 1",
            "lakeserve_memory_admission_wait_seconds_bucket{priority=\"background\",le=\"30\"} 2",
            "lakeserve_memory_admission_wait_seconds_sum{priority=\"background\"} 20.300000",
            "lakeserve_memory_admission_wait_seconds_count{priority=\"background\"} 2",
            "lakeserve_memory_admission_needs_total{source=\"exact\"} 3",
            "lakeserve_memory_admission_needs_total{source=\"small\"} 0",
            "lakeserve_memory_admission_waiting{priority=\"background\"} 0",
            "lakeserve_memory_admission_progress_starts_total 0",
            "lakeserve_memory_admission_overdue_starts_total 0",
        ] {
            assert!(lines.contains(&line), "{line} in {lines:#?}");
        }
    }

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
                "lakeserve_fanout_placed_bytes_total{worker=\"owner\"} 0",
                "lakeserve_fanout_placed_bytes_total{worker=\"other\"} 0",
                "lakeserve_fanout_stages_total{placement=\"shed\"} 0",
                "lakeserve_fanout_stages_total{placement=\"cores\"} 0",
            ]
        );
    }
}
