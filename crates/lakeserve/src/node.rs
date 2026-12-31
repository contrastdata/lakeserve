//! What both roles run on: runtimes, telemetry, the block cache, the memory pool and its
//! governor, and the metrics endpoint.

use std::error::Error;
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::execution::cache::condition_cache::ConditionCache;
use datafusion::execution::memory_pool::MemoryLimit;
use lakeserve_catalog_glue::GlueCatalogFactory;
use lakeserve_common::config::AppConfig;
use lakeserve_common::runtime::{
    RuntimeHandle, RuntimeManager, runtime_builder, wake_idle_workers,
};
use lakeserve_common_datafusion::history::{CardinalityHistory, HistoryOptions};
use lakeserve_common_datafusion::scan::{
    CreateParquetReaderFactory, ParquetReaderFactoryProvider, ProbeCache,
};
use lakeserve_common_datafusion::session::topology::{Deployment, ProcessResources};
use lakeserve_execution::memory_pool::{
    MemoryArbiter, MemoryJoinSetTracer, ServerMemoryPool, SpillSharePool,
};
use lakeserve_execution::options::default_session_options;
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_memory::SERVER;
use lakeserve_mesh::Secret;
use lakeserve_object_store::{ObjectStoreLayers, cleanup};
use lakeserve_session::runtime::ServerResources;
use lakeserve_storage::file_metadata_cache::MokaFileMetadataCache;
use lakeserve_storage::{
    BlockCache, BlockCacheConfig, DecodedBatches, DecompressedPages, object_store_layers,
    parquet_reader_factory,
};
use lakeserve_telemetry::DefaultJoinSetTracer;
use lakeserve_telemetry::telemetry::{init_telemetry_with_tracer, shutdown_telemetry};
use log::{error, info, warn};
use tokio::runtime::{Handle, Runtime};

use crate::background::background_runtime;
use crate::budget::MemoryBudget;
use crate::governor::{GovernorHandle, MemoryGovernor};
use crate::huge_pages::HugePages;
use crate::metadata::DecodedMetadata;
use crate::metrics::{Metrics, Served};
use crate::os;
use crate::page_tuner::PageTuner;
use crate::spill::SpillPlacement;

/// The file descriptors a node reserves beside those of the files that its block cache keeps open:
/// for its sessions, connections, mesh streams and spill files.
const RESERVED_DESCRIPTORS: u64 = 4096;

/// The runtimes of a node: the sessions' and endpoints', the operators' of interactive queries,
/// the mesh's, and the background queries'.
pub(crate) struct Runtimes {
    queries: RuntimeManager,
    operators: Runtime,
    mesh: Runtime,
    background: Runtime,
    serving: Option<Runtime>,
}

/// The threads that serve other workers' reads of the block cache. A read of held bytes copies a
/// few megabytes from the page cache, so few threads keep up with many readers; that they are
/// idle when a read arrives is what makes it start at once.
const SERVING_THREADS: usize = 4;

impl Runtimes {
    /// The runtimes, with `mesh_threads` threads for the mesh's connections: they never wait for
    /// threads that query operators hold. Only a worker, which serves peers' reads of its block
    /// cache, has `serving` threads.
    pub(crate) fn try_new(
        config: &AppConfig,
        mesh_threads: usize,
        serving: bool,
    ) -> Result<Self, Box<dyn Error>> {
        let slice = config.runtime.latency_slice_us;
        let mesh = runtime_builder(slice)
            .worker_threads(mesh_threads.max(1))
            .thread_name("mesh")
            .enable_all()
            .build()?;
        let serving = match serving {
            true => Some(
                runtime_builder(slice)
                    .worker_threads(SERVING_THREADS)
                    .thread_name("peer-serve")
                    .enable_all()
                    .build()?,
            ),
            false => None,
        };
        let operators = runtime_builder(config.runtime.interactive_slice_us)
            .thread_stack_size(config.runtime.stack_size)
            .thread_name("operators")
            .enable_all()
            .build()?;
        Ok(Self {
            queries: RuntimeManager::try_new(&config.runtime)?,
            operators,
            mesh,
            background: background_runtime(config.runtime.stack_size)?,
            serving,
        })
    }

    pub(crate) fn handle(&self) -> RuntimeHandle {
        self.queries.handle()
    }

    /// Where the operators of interactive queries run, apart from the runtime that serves
    /// connections and their timers: an operator that keeps its thread busy delays neither.
    pub(crate) fn operators(&self) -> &Handle {
        self.operators.handle()
    }

    pub(crate) fn mesh(&self) -> &Handle {
        self.mesh.handle()
    }

    /// Where the block cache serves other workers' reads of its blocks, on a worker.
    pub(crate) fn serving(&self) -> Option<&Handle> {
        self.serving.as_ref().map(Runtime::handle)
    }

    /// Where queries that read much run, at a lower priority than short ones.
    pub(crate) fn background(&self) -> &Handle {
        self.background.handle()
    }

    /// Wakes the threads of all these runtimes that wait for work, to give back memory: see
    /// [`wake_idle_workers`].
    fn wake_idle(&self) -> impl Fn() + Send + use<> {
        let queries = self.queries.handle();
        let runtimes: Vec<Handle> = [
            queries.primary(),
            queries.io(),
            self.operators(),
            self.mesh(),
            self.background(),
        ]
        .into_iter()
        .chain(self.serving())
        .cloned()
        .collect();
        move || runtimes.iter().for_each(wake_idle_workers)
    }

    /// Runs `future` to completion on the queries' primary runtime.
    pub(crate) fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.queries.handle().primary().block_on(future)
    }
}

/// Initializes telemetry on creation and flushes it on drop.
pub(crate) struct TelemetryGuard;

/// What DataFusion spawns for a query counts toward its memory, and is traced.
static JOIN_SET_TRACER: MemoryJoinSetTracer = MemoryJoinSetTracer::new(&DefaultJoinSetTracer);

impl TelemetryGuard {
    pub(crate) fn try_new(config: &AppConfig) -> Result<Self, Box<dyn Error>> {
        init_telemetry_with_tracer(&config.telemetry, &config.catalog.system, &JOIN_SET_TRACER)?;
        Ok(Self)
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        shutdown_telemetry();
    }
}

/// What a node's sessions share, and the governor that keeps it within its memory budget.
pub(crate) struct Node {
    pub resources: ServerResources,
    pub block_cache: Arc<BlockCache>,
    /// Where queries spill, whose directories the node locks while it runs.
    _spill: SpillPlacement,
    _governor: GovernorHandle,
    _page_tuner: Option<PageTuner>,
    /// The executable, which the node reads as it starts, until someone waits for it.
    pub preload: Option<os::Preload>,
}

impl Node {
    /// What this node runs queries with, on `cores` cores: as planning sees a process.
    #[expect(
        clippy::disallowed_methods,
        reason = "the node describes its own memory"
    )]
    pub(crate) fn process_resources(&self, cores: usize) -> ProcessResources {
        let query_memory = match self.resources.memory_pool.memory_limit() {
            MemoryLimit::Finite(limit) => Some(limit as u64),
            MemoryLimit::Infinite | MemoryLimit::Unknown => None,
        };
        let spill_bytes = self
            .resources
            .disk_manager
            .as_ref()
            .filter(|disk| disk.tmp_files_enabled())
            .map(|disk| disk.max_temp_directory_size());
        ProcessResources {
            query_memory,
            spill_bytes,
            disk_cache_bytes: self.block_cache.disk_capacity(),
            ..ProcessResources::with_cores(cores)
        }
    }

    fn memory_pool(
        execution: usize,
        query_floor: usize,
        arbiter: Box<dyn MemoryArbiter>,
    ) -> Arc<ServerMemoryPool> {
        Arc::new(ServerMemoryPool::new(
            Arc::new(SpillSharePool::new(execution)),
            query_floor,
            Some(arbiter),
        ))
    }

    /// Preloads the executable, raises the limit of open files, and starts the block cache, the
    /// memory pool of queries and its governor, the cache of artifacts for later queries, the
    /// tuner of decompressed Parquet pages if the node keeps them, and the metrics endpoint if `metrics_address` is set; a coordinator's
    /// metrics report its `queries`. The block cache fetches and writes on the IO runtime of
    /// `runtimes`.
    #[expect(
        clippy::disallowed_methods,
        reason = "the node's own cores, when its configuration sets none"
    )]
    pub(crate) fn start(
        config: &AppConfig,
        block_cache: &BlockCacheConfig,
        deployment: Deployment,
        budget: &MemoryBudget,
        mut spill: SpillPlacement,
        runtimes: &Runtimes,
        metrics_address: Option<SocketAddr>,
        served: Option<Served>,
    ) -> Result<Self, Box<dyn Error>> {
        let disk = &block_cache.disk;
        let local_pages =
            deployment == Deployment::SingleProcess && config.parquet.decompressed_pages.local;
        spill.log();
        let preload = os::preload_executable();
        if let Err(e) = os::raise_open_file_limit() {
            warn!("{e}");
        }
        let open_file_limit = os::open_file_limit();
        // The block cache keeps up to this many files open, and sessions, connections and spill
        // files take more descriptors beside them, with the cache or without it.
        let cache_files = match disk.path {
            Some(_) => disk.files_kept_open(open_file_limit),
            None => 0,
        };
        os::reserve_file_descriptors(cache_files.saturating_add(RESERVED_DESCRIPTORS));
        info!(
            "memory: {} MiB for queries ({} MiB per query) and {} MiB of room for decoded \
             metadata, which holds up to {} MiB of Iceberg manifests, {} MiB of text index pages, {} MiB of Iceberg position \
             deletes, {} MiB of Iceberg table metadata and {} MiB of Parquet footers; up to {} MiB of decompressed Parquet pages; \
             {} MiB of reusable artifacts; {} MiB for what reads hold at once; block cache {:?} (path, open files); \
             {}",
            budget.execution >> 20,
            budget.query_floor >> 20,
            budget.metadata_room >> 20,
            budget.iceberg_manifests >> 20,
            budget.iceberg_text_indexes >> 20,
            budget.iceberg_position_deletes >> 20,
            budget.iceberg_table_metadata >> 20,
            budget.parquet_footers >> 20,
            budget.parquet_pages >> 20,
            budget.reuse >> 20,
            budget.reads() >> 20,
            disk.path
                .as_ref()
                .map(|path| (path, disk.files_kept_open(open_file_limit))),
            crate::spill::describe(config)
        );
        let batches = if local_pages && budget.parquet_pages > 0 {
            DecodedBatches::new(budget.parquet_batches as u64)
        } else {
            None
        };
        let metadata = DecodedMetadata {
            iceberg: Arc::new(IcebergMetadataCache::new(&budget.iceberg_cache(config))),
            footers: Arc::new(MokaFileMetadataCache::new(
                config.parquet.file_metadata_cache.ttl,
                Some(budget.parquet_footers as u64),
            )),
            history: (budget.cardinality_history > 0).then(|| {
                let history = &config.optimizer.history_statistics;
                Arc::new(CardinalityHistory::new(HistoryOptions {
                    size_limit: budget.cardinality_history,
                    max_drift: history.max_drift,
                    switch_margin: history.switch_margin,
                    join_reorder: history.join_reorder,
                    validate_plans: history.validate_plans,
                }))
            }),
            pages: if disk.path.is_some() || local_pages {
                DecompressedPages::with_batches(budget.parquet_pages as u64, batches.clone())
            } else {
                None
            },
            batches,
        };
        let artifacts = ArtifactCache::new(budget.reuse);
        let huge_pages = HugePages::resolve(budget.huge_pages)
            .apply(budget.huge_page_min_allocation, budget.memory as u64);
        let mut governor_options = budget.governor();
        governor_options.huge_page_slack =
            (huge_pages == HugePages::Auto).then_some(budget.huge_page_slack);
        let governor = MemoryGovernor::new(
            governor_options,
            &SERVER,
            metadata.clone(),
            artifacts.clone(),
        );
        let cache = Arc::new(
            BlockCache::try_new_with_read_budget(
                block_cache,
                open_file_limit,
                runtimes.handle().io().clone(),
                Some(budget.reads() as u64),
            )
            .map_err(|e| format!("cannot open the block cache: {e}"))?
            .with_scan_gate(governor.scan_gate()),
        );
        let disk_manager = lakeserve_session::runtime::disk_manager(config)?;
        let partitions = match config.execution.default_parallelism {
            0 => std::thread::available_parallelism().map_or(1, |n| n.get()),
            configured => configured,
        };
        // Concurrent external sorts each reserve a read buffer for every run in their merge.
        // With little memory per partition, merge a few runs at a time so peers can progress.
        if budget.execution / partitions <= 32 * 1024 * 1024 {
            disk_manager.set_max_spill_merge_fan_in(4);
        }
        spill.keep_sized(Arc::clone(&disk_manager), Arc::clone(&cache));
        if let Some(capacity) = cache.disk_capacity() {
            info!(
                "the block cache takes up to {} MiB in {:?}",
                capacity >> 20,
                cache.disk_dirs()
            );
        }
        crate::spill::keep_cache_limited(Arc::clone(&cache));
        let pool = Self::memory_pool(budget.execution, budget.query_floor, governor.arbiter());
        let slack = governor.slack();
        let scan_gate = governor.scan_gate();
        let governor = governor.start(Arc::clone(&pool), Box::new(runtimes.wake_idle()))?;
        let page_tuner = metadata
            .pages
            .as_ref()
            .map(|pages| PageTuner::start(Arc::clone(pages), metadata.batches.clone()))
            .transpose()?;
        let object_store_counters = Arc::default();
        if let Some(address) = metrics_address {
            let metrics = Arc::new(Metrics {
                cache: Arc::clone(&cache),
                pool: Arc::clone(&pool),
                slack,
                scan_gate,
                object_stores: Arc::clone(&object_store_counters),
                metadata: metadata.clone(),
                artifacts: artifacts.clone(),
                served,
            });
            tokio::spawn(async move {
                if let Err(e) = metrics.serve(address).await {
                    error!("metrics endpoint stopped: {e}");
                }
            });
        }
        Ok(Self {
            resources: ServerResources {
                memory_pool: pool,
                object_store_layers: ObjectStoreLayers {
                    http: config.runtime.read_http_urls,
                    ..object_store_layers(
                        Arc::clone(&cache),
                        object_store_counters,
                        config.iceberg.text_indexes,
                    )
                },
                local_parquet_reader_factory: metadata
                    .pages
                    .as_ref()
                    .filter(|_| local_pages)
                    .map(DecompressedPages::local_reader_factory),
                // Prefetches fill the block cache, so a node without one does not. A scan larger
                // than the cache would only evict what it holds: it reads without filling it.
                parquet_reader_factory: if disk.path.is_none() {
                    config
                        .iceberg
                        .text_indexes
                        .then(|| cache.memory_reader_factory())
                } else {
                    let factory = |fill| -> Arc<CreateParquetReaderFactory> {
                        let cache = Arc::clone(&cache);
                        let pages = metadata.pages.clone();
                        Arc::new(move |store, metadata_cache, condition_cache| {
                            parquet_reader_factory(
                                &cache,
                                store,
                                metadata_cache,
                                condition_cache,
                                pages.clone(),
                                fill,
                            )
                        })
                    };
                    Some(ParquetReaderFactoryProvider {
                        create: factory(true),
                        manages_io: true,
                        large_scans: Some((cache.large_scan_threshold(), factory(false))),
                        bytes_in_flight: Some({
                            let cache = Arc::clone(&cache);
                            Arc::new(move || cache.bytes_in_flight())
                        }),
                        read_room: Some({
                            let cache = Arc::clone(&cache);
                            Arc::new(move || cache.read_room())
                        }),
                        probe_cache: Some({
                            let cache = Arc::clone(&cache);
                            Arc::new(move |store| {
                                cache.served(store).map(|s| s as Arc<dyn ProbeCache>)
                            })
                        }),
                        cached_bytes: Some({
                            let cache = Arc::clone(&cache);
                            Arc::new(move |store, path, ranges| {
                                cache
                                    .served(store)
                                    .map_or(0, |served| served.cached_bytes(path, ranges))
                            })
                        }),
                    })
                },
                iceberg_cache: metadata.iceberg,
                file_metadata_cache: metadata.footers,
                plan_artifacts: artifacts,
                cardinality_history: metadata.history,
                condition_cache: (config.parquet.condition_cache_size_limit > 0).then(|| {
                    Arc::new(ConditionCache::new(
                        config.parquet.condition_cache_size_limit,
                    ))
                }),
                session_options: default_session_options(),
                extensions: Default::default(),
                catalog_factories: vec![Arc::new(GlueCatalogFactory)],
                disk_manager: Some(disk_manager),
            },
            block_cache: cache,
            _spill: spill,
            _governor: governor,
            _page_tuner: page_tuner,
            preload: Some(preload),
        })
    }
}

/// The shortest mesh secret a node accepts: the 32-byte output of SHA-256, below which RFC 2104
/// discourages HMAC keys.
const MIN_SECRET_LEN: usize = 32;

pub(crate) fn read_secret(path: &Path) -> Result<Secret, Box<dyn Error>> {
    let secret = std::fs::read(path)
        .map_err(|e| format!("cannot read the mesh secret from {}: {e}", path.display()))?;
    let secret = secret.trim_ascii();
    if secret.len() < MIN_SECRET_LEN {
        return Err(format!(
            "the mesh secret in {} is shorter than {MIN_SECRET_LEN} bytes; \
             write a random one with `head -c 32 /dev/urandom | base64`",
            path.display()
        )
        .into());
    }
    Ok(Secret::new(secret))
}

/// Completes once the process is told to stop: by SIGINT, or by SIGTERM, which service managers
/// and container runtimes send before they kill a process.
pub(crate) async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                warn!("cannot listen for SIGTERM: {error}");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
    info!("shutting down");
}

/// Waits for the process's cleanups of failed writes, at most [`CLEANUP_WAIT`], once the server
/// stopped its queries.
pub(crate) async fn finish_cleanups() {
    let started = Instant::now();
    let left = cleanup::process().finish(CLEANUP_WAIT).await;
    if left > 0 {
        warn!(
            "stopping with {left} cleanups of failed writes unfinished after {:?}",
            started.elapsed()
        );
    } else {
        info!("cleanups of failed writes done in {:?}", started.elapsed());
    }
}

/// How long a stopping server waits for its cleanups of failed writes.
const CLEANUP_WAIT: Duration = Duration::from_secs(10);

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool};
    use lakeserve_execution::memory_pool::QueryMemoryPool;
    use lakeserve_memory::QueryMemory;

    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn interactive_workers_use_their_own_slice() {
        use lakeserve_common::runtime::{ask_latency_slice, current_slice};

        let Some(default) = current_slice() else {
            return;
        };
        // Containers can deny sched_setattr, and older kernels ignore the request.
        let supported = std::thread::spawn(|| {
            ask_latency_slice(250);
            current_slice() == Some(250_000)
        })
        .join()
        .unwrap();
        if !supported {
            return;
        }
        let mut config = crate::config::tests::load().app;
        config.runtime.latency_slice_us = 0;
        config.runtime.interactive_slice_us = 250;
        let runtimes = Runtimes::try_new(&config, 1, false).unwrap();
        runtimes.block_on(async {
            // A worker first requests a slice when it parks between tasks.
            let handle = runtimes.handle();
            for pool in [handle.primary(), runtimes.operators()] {
                tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        if pool.spawn(async { current_slice() }).await.unwrap() == Some(250_000) {
                            break;
                        }
                    }
                })
                .await
                .unwrap();
            }
            for pool in [
                handle.io(),
                runtimes.mesh.handle(),
                runtimes.background.handle(),
            ] {
                assert_eq!(
                    pool.spawn(async { current_slice() }).await.unwrap(),
                    Some(default)
                );
            }
        });
    }

    struct Arbiter(Arc<AtomicBool>);

    impl MemoryArbiter for Arbiter {
        fn admit(
            &self,
            _held: lakeserve_execution::memory_pool::Held,
            _additional: usize,
            _can_spill: bool,
        ) -> bool {
            !self.0.load(Ordering::Relaxed)
        }

        fn light_allowance(&self) -> usize {
            0
        }
    }

    #[test]
    #[expect(
        clippy::disallowed_methods,
        reason = "the test reads the pool it built"
    )]
    fn spillers_take_what_the_query_and_server_pools_leave() {
        let mib = 1024 * 1024;
        let limit = 16 * mib;
        let denied = Arc::new(AtomicBool::new(false));
        let server = Node::memory_pool(limit, 4 * mib, Box::new(Arbiter(Arc::clone(&denied))));
        assert!(matches!(server.memory_limit(), MemoryLimit::Finite(bytes) if bytes == limit));
        let query: Arc<dyn MemoryPool> =
            QueryMemoryPool::new(Arc::clone(&server), QueryMemory::new());
        let first = MemoryConsumer::new("first sorter")
            .with_can_spill(true)
            .register(&query);
        let later = MemoryConsumer::new("later sorter")
            .with_can_spill(true)
            .register(&query);
        let floor = MemoryConsumer::new("merge floors").register(&query);
        floor.try_grow(128 * 1024).unwrap();
        // Alone at work, the first sorter takes what the floors leave; the later one finds the
        // rest too small until the first spills.
        first.try_grow(12 * mib).unwrap();
        assert!(later.try_grow(6 * mib).is_err());
        first.shrink(6 * mib);
        later.try_grow(6 * mib).unwrap();
        let held = 12 * mib + 128 * 1024;
        assert_eq!(query.reserved(), held);
        assert_eq!(server.reserved(), held);
        assert_eq!(server.reserved_by_queries(), held);
        assert!(floor.try_grow(limit).is_err());
        // The arbiter still decides on growth.
        denied.store(true, Ordering::Relaxed);
        assert!(later.try_grow(1).is_err());
        assert_eq!(query.reserved(), held);
        assert_eq!(server.reserved(), held);
        assert_eq!(server.reserved_by_queries(), held);
        denied.store(false, Ordering::Relaxed);
        later.try_grow(1).unwrap();
        drop((first, later, floor, query));
        assert_eq!(server.reserved(), 0);
        assert_eq!(server.reserved_by_queries(), 0);
    }

    #[test]
    fn engine_pool_preserves_query_floor_and_server_limit() {
        let server = Node::memory_pool(
            1000,
            300,
            Box::new(Arbiter(Arc::new(AtomicBool::new(false)))),
        );
        let queries: Vec<Arc<dyn MemoryPool>> = (0..5)
            .map(|_| {
                QueryMemoryPool::new(Arc::clone(&server), QueryMemory::new()) as Arc<dyn MemoryPool>
            })
            .collect();
        // The share bounds operators that spill.
        let consumers: Vec<_> = queries
            .iter()
            .map(|query| {
                MemoryConsumer::new("query")
                    .with_can_spill(true)
                    .register(query)
            })
            .collect();
        for consumer in &consumers[1..] {
            consumer.try_grow(10).unwrap();
        }
        consumers[0].try_grow(300).unwrap();
        assert!(consumers[0].try_grow(1).is_err());
        for consumer in &consumers[1..3] {
            consumer.try_grow(290).unwrap();
        }
        assert!(consumers[3].try_grow(100).is_err());
        drop((consumers, queries));
        assert_eq!(server.reserved(), 0);
        assert_eq!(server.reserved_by_queries(), 0);
    }

    #[test]
    fn a_mesh_secret_needs_32_bytes_once_trimmed() {
        let path =
            std::env::temp_dir().join(format!("lakeserve-test-secret-{}", std::process::id()));
        let read = |contents: &str| {
            std::fs::write(&path, contents).unwrap();
            read_secret(&path)
        };
        // 16 random bytes in hex, a UUID, and 32 in base64, as scripts write them.
        for accepted in [
            "0123456789abcdef0123456789abcdef",
            "2f1c7e0a-5b9d-4c3e-8a6f-1d2e3f405162\n",
            "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=\n",
        ] {
            assert!(read(accepted).is_ok(), "{accepted:?}");
        }
        for refused in [
            "0123456789abcdef0123456789abcde",
            "  0123456789abcdef0123456789abcde\n",
        ] {
            let error = read(refused).unwrap_err().to_string();
            assert!(error.contains("shorter than 32 bytes"), "{error}");
        }
        let _ = std::fs::remove_file(&path);
    }
}
