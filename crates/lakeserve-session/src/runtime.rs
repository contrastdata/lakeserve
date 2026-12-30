use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

use datafusion::config::ConfigOptions;
use datafusion::execution::cache::Cache as _;
use datafusion::execution::cache::cache_manager::{
    CacheManagerConfig, FileMetadataCache, FileStatisticsCache, ListFilesCache,
};
use datafusion::execution::cache::condition_cache::ConditionCache;
use datafusion::execution::disk_manager::DiskManagerMode;
use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{DiskManager, SessionStateDefaults};
use datafusion::optimizer::OptimizerRule;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_planner::ExtensionPlanner;
use datafusion::prelude::SessionContext;
use datafusion_common::{Result, plan_err};
use datafusion_expr::AggregateUDF;
use lakeserve_catalog::provider::CatalogProvider;
use lakeserve_common::config::{AppConfig, CacheType, TemporaryFilesMaxSize};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_common_datafusion::logical_rewriter::LogicalRewriter;
use lakeserve_common_datafusion::scan::{LocalParquetReaderFactory, ParquetReaderFactoryProvider};
use lakeserve_execution::options::default_session_options;
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_iceberg::cache::{IcebergMetadataCache, IcebergMetadataCacheOptions};
use lakeserve_object_store::{DynamicObjectStoreRegistry, ObjectStoreLayers};
use lakeserve_plan::function::is_built_in_function;
use lakeserve_source::datasource::DataSource;
use lakeserve_storage::file_listing_cache::MokaFileListingCache;
use lakeserve_storage::file_metadata_cache::MokaFileMetadataCache;
use lakeserve_storage::file_statistics_cache::MokaFileStatisticsCache;
use log::debug;

/// The most disk that temporary files take when the configuration leaves it at `auto` and no
/// server has chosen it from the disk.
pub const DEFAULT_MAX_TEMPORARY_FILES_BYTES: u64 = 64 << 30;

/// A final, fallible setup step for one session on the coordinator.
pub type SessionInitializer = Arc<dyn Fn(&SessionContext) -> Result<()> + Send + Sync>;

/// Additional providers and planning rules shared by all sessions on a coordinator.
#[derive(Clone, Default)]
pub struct SessionExtensions {
    /// Run in registration order before the session accepts statements.
    pub initializers: Vec<SessionInitializer>,
    pub sources: Vec<Arc<dyn DataSource>>,
    pub catalogs: Vec<Arc<dyn CatalogProvider>>,
    /// What they make of a plan may depend on nothing but the plan and the session's user and
    /// settings: a repeated query may run a copy of the physical plan of an earlier run.
    pub rewriters: Vec<Arc<dyn LogicalRewriter>>,
    pub planners: Vec<Arc<dyn ExtensionPlanner + Send + Sync>>,
    /// Further aggregate functions, called in SQL by their lowercase names. A worker needs the
    /// same ones, see [`check_aggregate_functions`].
    pub aggregate_functions: Vec<Arc<AggregateUDF>>,
    /// Further logical optimizer rules, for the server that composes the sessions: they run
    /// after the defaults and [`server_optimizer_rules`](crate::optimizer::server_optimizer_rules).
    pub optimizer_rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    /// Further physical optimizer rules that run before the filter pushdown that hands scans
    /// their dynamic filters, after
    /// [`server_physical_optimizer_rules`](crate::optimizer::server_physical_optimizer_rules).
    pub physical_optimizer_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    /// Further physical optimizer rules that run once joins have their modes, before the
    /// enforcement of distribution, after
    /// [`server_partitioning_rules`](crate::optimizer::server_partitioning_rules).
    pub partitioning_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
}

/// Fails for a function that SQL cannot call by its name, or whose name something else has.
/// Workers look functions up by name, so they check and register the same ones.
pub fn check_aggregate_functions(functions: &[Arc<AggregateUDF>]) -> Result<()> {
    let mut taken = SessionStateDefaults::default_aggregate_functions()
        .iter()
        .flat_map(|function| names(function).map(str::to_string).collect::<Vec<_>>())
        .collect::<HashSet<_>>();
    for name in functions.iter().flat_map(|function| names(function)) {
        if name.is_empty() || name != name.to_ascii_lowercase() {
            return plan_err!("the function name {name:?} is not lowercase");
        }
        if is_built_in_function(name) || !taken.insert(name.to_string()) {
            return plan_err!("there is already a function {name:?}");
        }
    }
    Ok(())
}

fn names(function: &AggregateUDF) -> impl Iterator<Item = &str> {
    std::iter::once(function.name()).chain(function.aliases().iter().map(String::as_str))
}

/// What every session of a server shares with the rest of the process.
#[derive(Clone)]
pub struct ServerResources {
    /// The pool of all sessions, so that its limit applies to the whole server.
    pub memory_pool: Arc<dyn MemoryPool>,
    /// Wrap the object stores of every session.
    pub object_store_layers: ObjectStoreLayers,
    /// Creates the readers of the local filesystem on a single-process server.
    pub local_parquet_reader_factory: Option<Arc<LocalParquetReaderFactory>>,
    /// Creates the reader factories of every session's Parquet scans.
    pub parquet_reader_factory: Option<ParquetReaderFactoryProvider>,
    /// The decoded Iceberg metadata of every session, on their configurations.
    pub iceberg_cache: Arc<IcebergMetadataCache>,
    /// The decoded Parquet footers and page indexes of every session, unless the configuration
    /// gives each session its own.
    pub file_metadata_cache: Arc<MokaFileMetadataCache>,
    /// The granules that every session's scan filters match no row of, if they are kept.
    pub condition_cache: Option<Arc<ConditionCache>>,
    /// What the plans of every session computed, for those of the sessions that reuse it.
    pub plan_artifacts: Option<Arc<ArtifactCache>>,
    /// The rows that the server's queries observed of their scans and joins, which planning
    /// takes in place of its estimates, if the server keeps them.
    pub cardinality_history: Option<Arc<CardinalityHistory>>,
    /// The options every session starts with, before the configuration's settings. The rules of
    /// every server session read Lakeserve's among them, which the default has.
    pub session_options: ConfigOptions,
    pub extensions: SessionExtensions,
    /// Creates the catalogs of the types that the server's composition supplies.
    pub catalog_factories: Vec<Arc<dyn crate::catalog::CatalogProviderFactory>>,
    /// The temporary files of every session, if the server made them (see [`disk_manager`]),
    /// so that it can resize them; else the sessions make their own from the configuration.
    pub disk_manager: Option<Arc<DiskManager>>,
}

impl Default for ServerResources {
    fn default() -> Self {
        Self {
            memory_pool: Arc::new(UnboundedMemoryPool::default()),
            object_store_layers: ObjectStoreLayers::default(),
            parquet_reader_factory: None,
            local_parquet_reader_factory: None,
            iceberg_cache: Arc::new(IcebergMetadataCache::new(
                &IcebergMetadataCacheOptions::default(),
            )),
            // DataFusion's default size.
            file_metadata_cache: Arc::new(MokaFileMetadataCache::new(None, Some(50 << 20))),
            condition_cache: None,
            plan_artifacts: None,
            cardinality_history: None,
            session_options: default_session_options(),
            extensions: SessionExtensions::default(),
            catalog_factories: vec![],
            disk_manager: None,
        }
    }
}

/// The temporary files of every session of a server of `config`.
pub fn disk_manager(config: &AppConfig) -> Result<Arc<DiskManager>> {
    let max_size = match config.runtime.temporary_files.max_size {
        TemporaryFilesMaxSize::Bytes(bytes) => bytes,
        // A server resolves `auto` from the disk at startup; this is the limit otherwise.
        TemporaryFilesMaxSize::Auto => DEFAULT_MAX_TEMPORARY_FILES_BYTES,
    };
    let paths = config.runtime.temporary_files.paths.as_slice();
    let mut builder = DiskManager::builder();
    builder.set_max_temp_directory_size(max_size);
    if max_size == 0 {
        builder.set_mode(DiskManagerMode::Disabled);
    } else if paths.is_empty() {
        builder.set_mode(DiskManagerMode::OsTmpDirectory);
    } else {
        let paths = paths.iter().map(|x| x.into()).collect();
        builder.set_mode(DiskManagerMode::Directories(paths));
    }
    Ok(Arc::new(builder.build()?))
}

pub struct RuntimeEnvFactory {
    config: Arc<AppConfig>,
    runtime: RuntimeHandle,
    resources: ServerResources,
    global_file_listing_cache: OnceLock<Arc<ListFilesCache>>,
    global_file_statistics_cache: OnceLock<Arc<FileStatisticsCache>>,
    /// The temporary files of every session, so that their limit applies to the whole server and
    /// a session does not create directories of its own.
    disk_manager: OnceLock<Arc<DiskManager>>,
}

impl RuntimeEnvFactory {
    pub fn new(config: Arc<AppConfig>, runtime: RuntimeHandle, resources: ServerResources) -> Self {
        let credentials = &config.iceberg.storage_credentials;
        lakeserve_object_store::scoped::set_scoped_store_policy(
            lakeserve_object_store::scoped::ScopedStorePolicy {
                max_per_session: usize::try_from(credentials.max_views_per_session)
                    .unwrap_or(usize::MAX),
                allowed_endpoint_hosts: credentials.allowed_endpoint_hosts(),
            },
        );
        Self {
            config,
            runtime,
            resources,
            global_file_listing_cache: OnceLock::new(),
            global_file_statistics_cache: OnceLock::new(),
            disk_manager: OnceLock::new(),
        }
    }

    pub fn create<M>(&self, mutator: M) -> Result<Arc<RuntimeEnv>>
    where
        M: FnOnce(RuntimeEnvBuilder) -> Result<RuntimeEnvBuilder>,
    {
        let registry = DynamicObjectStoreRegistry::new(
            self.runtime.clone(),
            self.resources.object_store_layers.clone(),
        );
        let cache_config = CacheManagerConfig::default()
            .with_file_statistics_cache(self.create_file_statistics_cache())
            .with_list_files_cache(self.create_file_listing_cache())
            .with_file_metadata_cache(Some(self.create_file_metadata_cache()))
            .with_condition_cache(self.resources.condition_cache.clone());
        let cache_config = match &self.config.parquet.file_statistics_cache.r#type {
            CacheType::None => cache_config.with_file_statistics_cache_limit(0),
            CacheType::Global | CacheType::Session => cache_config,
        };
        let cache_config = match &self.config.execution.file_listing_cache.r#type {
            CacheType::None => cache_config.with_list_files_cache_limit(0),
            CacheType::Global | CacheType::Session => cache_config,
        };
        let cache_config = match &self.config.parquet.file_metadata_cache.r#type {
            CacheType::None => cache_config.with_metadata_cache_limit(0),
            CacheType::Global | CacheType::Session => cache_config,
        };
        let disk_manager = match (&self.resources.disk_manager, self.disk_manager.get()) {
            (Some(disk_manager), _) | (None, Some(disk_manager)) => Arc::clone(disk_manager),
            (None, None) => {
                let disk_manager = disk_manager(&self.config)?;
                Arc::clone(self.disk_manager.get_or_init(|| disk_manager))
            }
        };
        let mut builder = RuntimeEnvBuilder::default()
            .with_object_store_registry(Arc::new(registry))
            .with_cache_manager(cache_config)
            .with_memory_pool(Arc::clone(&self.resources.memory_pool));
        builder.disk_manager = Some(disk_manager);
        let builder = mutator(builder)?;
        Ok(Arc::new(builder.build()?))
    }

    fn create_file_statistics_cache(&self) -> Option<Arc<FileStatisticsCache>> {
        let ttl = self.config.parquet.file_statistics_cache.ttl;
        let max_entries = self.config.parquet.file_statistics_cache.max_entries;
        match &self.config.parquet.file_statistics_cache.r#type {
            CacheType::None => {
                debug!("Not using file statistics cache");
                None
            }
            CacheType::Global => {
                debug!("Using global file statistics cache");
                Some(
                    self.global_file_statistics_cache
                        .get_or_init(|| {
                            Arc::new(MokaFileStatisticsCache::new(ttl, max_entries))
                                as Arc<FileStatisticsCache>
                        })
                        .clone(),
                )
            }
            CacheType::Session => {
                debug!("Using session file statistics cache");
                Some(Arc::new(MokaFileStatisticsCache::new(ttl, max_entries)))
            }
        }
    }

    fn create_file_listing_cache(&self) -> Option<Arc<ListFilesCache>> {
        let ttl = self.config.execution.file_listing_cache.ttl;
        let max_entries = self.config.execution.file_listing_cache.max_entries;
        match &self.config.execution.file_listing_cache.r#type {
            CacheType::None => {
                debug!("Not using file listing cache");
                None
            }
            CacheType::Global => {
                debug!("Using global file listing cache");
                Some(
                    self.global_file_listing_cache
                        .get_or_init(|| {
                            Arc::new(MokaFileListingCache::new(ttl, max_entries))
                                as Arc<ListFilesCache>
                        })
                        .clone(),
                )
            }
            CacheType::Session => {
                debug!("Using session file listing cache");
                Some(Arc::new(MokaFileListingCache::new(ttl, max_entries)))
            }
        }
    }

    fn create_file_metadata_cache(&self) -> Arc<FileMetadataCache> {
        let config = &self.config.parquet.file_metadata_cache;
        let shared = &self.resources.file_metadata_cache;
        match config.r#type {
            CacheType::None => {
                debug!("Not using file metadata cache");
                Arc::new(MokaFileMetadataCache::new(config.ttl, Some(0)))
            }
            CacheType::Global => {
                debug!("Using global file metadata cache");
                Arc::clone(shared) as Arc<FileMetadataCache>
            }
            CacheType::Session => {
                debug!("Using session file metadata cache");
                let size_limit = shared.cache_limit() as u64;
                Arc::new(MokaFileMetadataCache::new(config.ttl, Some(size_limit)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::DataType;
    use datafusion_common::not_impl_err;
    use datafusion_expr::{Volatility, create_udaf};

    use super::*;

    #[test]
    fn a_registered_aggregate_function_has_a_name_of_its_own() {
        let named = |name: &&str| {
            let integer = Arc::new(DataType::Int32);
            Arc::new(create_udaf(
                name,
                vec![],
                integer,
                Volatility::Immutable,
                Arc::new(|_| not_impl_err!("only its name matters")),
                Arc::default(),
            ))
        };
        let check = |names: &[&str]| {
            check_aggregate_functions(&names.iter().map(named).collect::<Vec<_>>()).is_ok()
        };
        assert!(check(&["highest", "lowest"]));
        assert!(!check(&["highest", "highest"]));
        // Functions of Lakeserve, of a worker, and one that SQL cannot call.
        for name in ["max", "upper", "explode", "approx_distinct", "Highest", ""] {
            assert!(!check(&[name]), "{name}");
        }
    }
}
