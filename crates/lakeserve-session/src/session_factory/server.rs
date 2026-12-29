use std::sync::Arc;

use datafusion::common::config::ConfigNonZeroUsize;
use datafusion::common::{Result, internal_err};
use datafusion::config::{ConfigOptions, ConfigTimeZone};
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::functions_aggregate::first_last::first_value_udaf;
use datafusion::optimizer::OptimizerRule;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::reuse::{PlanArtifacts, PlanReuse};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_expr::registry::FunctionRegistry;
use lakeserve_catalog::manager::pins::TablePins;
use lakeserve_catalog::provider::CatalogCacheManager;
use lakeserve_catalog::temp_view::TemporaryViewManager;
use lakeserve_catalog_iceberg::TableMetadataFiles;
use lakeserve_catalog_system::service::SystemTableService;
use lakeserve_common::actor::ActorHandle;
use lakeserve_common::config::{AppConfig, SingleDistinctToGroupByMode};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_common_datafusion::history::CardinalityHistory;
use lakeserve_common_datafusion::options::{
    AutoDistinctRewrite, SINGLE_DISTINCT_TO_GROUP_BY, SessionDefaults,
};
use lakeserve_common_datafusion::scan::{
    LocalParquetReaderFactory, ParquetReaderFactoryProvider, ScanBytes,
};
use lakeserve_common_datafusion::session::activity::ActivityTracker;
use lakeserve_common_datafusion::session::job::{JobRunner, JobService};
use lakeserve_common_datafusion::session::parallelism::{Parallelism, TARGET_PARTITIONS};
use lakeserve_common_datafusion::session::repartition::RepartitionBufferConfig;
use lakeserve_common_datafusion::session::topology::Deployment;
use lakeserve_common_datafusion::statistics::SessionRegistry;
use lakeserve_execution::options::LakeserveOptions;
use lakeserve_execution::reuse::ArtifactCache;
use lakeserve_iceberg::cache::IcebergMetadataCache;
use lakeserve_iceberg::operations::commit_retry::CommitTurns;
use lakeserve_iceberg::physical_plan::metadata_scan_exec::DistinctMetadataRows;
use lakeserve_object_store::DynamicObjectStoreRegistry;
use lakeserve_physical_optimizer::parallelism::local_parallelism;
use lakeserve_physical_optimizer::{
    ParallelDistinct, PhysicalOptimizerOptions, get_physical_optimizers,
    statistics_registry_with_history,
};
use lakeserve_source::datasource::DataSource;
use lakeserve_storage::remote_checkpoint::RemoteCheckpointRegistry;
use lakeserve_telemetry::telemetry::global_system_store_reader;

use crate::catalog::{SharedCatalogProviders, create_catalog_manager, prepare_catalogs};
use crate::formats::registry_with_sources;
use crate::optimizer::{
    default_analyzer_rules, optimizer_rules_for, server_optimizer_rules, server_partitioning_rules,
    server_physical_optimizer_rules,
};
use crate::planner::query_planner_with;
use crate::runtime::{RuntimeEnvFactory, ServerResources};
use crate::session_factory::SessionFactory;
use crate::session_manager::SessionManagerActor;

pub struct ServerSessionInfo {
    pub session_id: String,
    pub user_id: String,
    pub session_manager: ActorHandle<SessionManagerActor>,
    pub job_runner: Option<Box<dyn JobRunner>>,
}

pub trait ServerSessionMutator: Send + Sync {
    fn mutate_config(
        &self,
        config: SessionConfig,
        info: &ServerSessionInfo,
    ) -> Result<SessionConfig>;
    fn mutate_state(
        &self,
        builder: SessionStateBuilder,
        info: &ServerSessionInfo,
    ) -> Result<SessionStateBuilder>;
    fn mutate_runtime_env(
        &self,
        builder: RuntimeEnvBuilder,
        info: &ServerSessionInfo,
    ) -> Result<RuntimeEnvBuilder>;
}

pub struct ServerSessionFactory {
    config: Arc<AppConfig>,
    runtime: RuntimeHandle,
    mutator: Box<dyn ServerSessionMutator>,
    runtime_env: RuntimeEnvFactory,
    /// The options every session starts with.
    defaults: Arc<SessionDefaults>,
    /// Bare copy-on-write options, before attaching any session services.
    initial: Option<SessionConfig>,
    /// Whether the configuration sets the partitions queries are planned in.
    parallelism_configured: bool,
    catalog_cache_manager: Arc<CatalogCacheManager>,
    catalog_providers: SharedCatalogProviders,
    sources: Vec<Arc<dyn DataSource>>,
    query_planner: Arc<dyn QueryPlanner + Send + Sync>,
    global_temporary_views: Arc<TemporaryViewManager>,
    /// The states of tables that the queries of sessions with a maximum staleness read.
    table_pins: Arc<TablePins>,
    iceberg_cache: Arc<IcebergMetadataCache>,
    /// The turns of the sessions' commit attempts, so that the server commits to a table one
    /// attempt at a time.
    commit_turns: Arc<CommitTurns>,
    cardinality_history: Option<Arc<CardinalityHistory>>,
    parquet_reader_factory: Option<ParquetReaderFactoryProvider>,
    local_parquet_reader_factory: Option<Arc<LocalParquetReaderFactory>>,
    plan_artifacts: Option<Arc<ArtifactCache>>,
    /// Logical optimizer rules that run after the defaults: the server's, then the resources'.
    optimizer_rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
    /// Physical optimizer rules that run before the last filter pushdown: the server's, then the
    /// resources'.
    physical_optimizer_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    /// Physical optimizer rules that run before distribution enforcement: the server's, then the
    /// resources'.
    partitioning_rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
}

impl ServerSessionFactory {
    /// The factory of the server's sessions; fails if the configuration's session settings do.
    pub fn try_new(
        config: Arc<AppConfig>,
        runtime: RuntimeHandle,
        mut resources: ServerResources,
        mutator: Box<dyn ServerSessionMutator>,
    ) -> Result<Self> {
        let defaults = Arc::new(SessionDefaults::new(session_options(
            &config,
            std::mem::take(&mut resources.session_options),
        )?));
        let iceberg_cache = Arc::clone(&resources.iceberg_cache);
        let metadata_files = TableMetadataFiles {
            prefetch_on_refresh: config.iceberg.manifest_prefetch_on_refresh,
            object_stores: Arc::new(DynamicObjectStoreRegistry::new(
                runtime.clone(),
                resources.object_store_layers.clone(),
            )),
            cache: Arc::clone(&iceberg_cache),
        };
        let parquet_reader_factory = resources.parquet_reader_factory.take();
        let local_parquet_reader_factory = resources.local_parquet_reader_factory.take();
        let plan_artifacts = resources.plan_artifacts.take();
        let cardinality_history = resources.cardinality_history.clone();
        let mut extensions = std::mem::take(&mut resources.extensions);
        // Catch collisions at startup. Each session still owns its mutable registry.
        if !extensions.sources.is_empty() {
            registry_with_sources(&extensions.sources)?;
        }
        let mut optimizer_rules = server_optimizer_rules();
        optimizer_rules.append(&mut extensions.optimizer_rules);
        let mut physical_optimizer_rules = server_physical_optimizer_rules();
        physical_optimizer_rules.append(&mut extensions.physical_optimizer_rules);
        let mut partitioning_rules = server_partitioning_rules();
        partitioning_rules.append(&mut extensions.partitioning_rules);
        let catalog_factories = std::mem::take(&mut resources.catalog_factories);
        let runtime_env = RuntimeEnvFactory::new(config.clone(), runtime.clone(), resources);
        let catalog_cache_manager = Arc::new(CatalogCacheManager::new());
        let catalog_providers = SharedCatalogProviders::new(metadata_files, catalog_factories)
            .with_catalogs(&config, extensions.catalogs)?;
        prepare_catalogs(
            &config,
            &runtime,
            &catalog_cache_manager,
            &catalog_providers,
        )?;
        let parallelism_configured = config.execution.default_parallelism > 0
            || config.session.contains_key(TARGET_PARTITIONS);
        Ok(Self {
            config,
            runtime,
            mutator,
            runtime_env,
            defaults,
            initial: None,
            parallelism_configured,
            catalog_cache_manager,
            catalog_providers,
            sources: extensions.sources,
            query_planner: query_planner_with(extensions.rewriters, extensions.planners),
            global_temporary_views: Arc::default(),
            table_pins: Arc::default(),
            iceberg_cache,
            commit_turns: Arc::default(),
            cardinality_history,
            parquet_reader_factory,
            local_parquet_reader_factory,
            plan_artifacts,
            optimizer_rules,
            physical_optimizer_rules,
            partitioning_rules,
        })
    }
}

impl SessionFactory<ServerSessionInfo> for ServerSessionFactory {
    fn create(&self, mut info: ServerSessionInfo) -> Result<SessionContext> {
        let state = self.create_session_state(&mut info)?;
        let context = SessionContext::new_with_state(state);

        // The `replace_distinct_aggregate` optimizer rule assumes that the `first_value` UDAF is
        // in the function registry, and the session state has no default features (including
        // built-in functions), so register it here.
        //
        // See also: https://github.com/apache/datafusion/issues/10703
        context
            .state_ref()
            .write()
            .register_udaf(first_value_udaf())?;

        Ok(context)
    }
}

impl ServerSessionFactory {
    /// Preseed the local sessions' common time zone so their options and
    /// their cached fingerprint can remain shared. The mutator still sets
    /// each session's actual zone. RESET uses the original server defaults.
    pub fn with_initial_time_zone(mut self, zone: ConfigTimeZone) -> Self {
        self.initial = initial_config(self.defaults.options(), zone);
        self
    }

    fn create_session_config(&self, info: &mut ServerSessionInfo) -> Result<SessionConfig> {
        let Some(job_runner) = info.job_runner.take() else {
            return internal_err!("job runner is missing from server session information");
        };
        // scope: what the session can see of its queries depends on the deployment: without a
        // mesh, every read is this process's.
        let deployment = job_runner.topology().deployment();
        let initial = match (&self.initial, deployment) {
            (Some(initial), Deployment::SingleProcess) => initial.clone(),
            _ => SessionConfig::from(self.defaults.options().clone()),
        };
        let mut config = initial
            .with_extension(Arc::clone(&self.defaults))
            .with_extension(registry_with_sources(&self.sources)?)
            .with_extension(Arc::new(
                create_catalog_manager(
                    &self.config,
                    self.runtime.clone(),
                    self.catalog_cache_manager.clone(),
                    &self.catalog_providers,
                    &self.global_temporary_views,
                )?
                .with_table_pins(Arc::clone(&self.table_pins)),
            ))
            .with_extension(Arc::clone(&self.iceberg_cache))
            .with_extension(Arc::clone(&self.commit_turns))
            .with_extension(Arc::new(ActivityTracker::new()))
            .with_extension(Arc::new(JobService::new(job_runner)))
            .with_extension(Arc::new(Parallelism::new(self.parallelism_configured)))
            .with_extension(Arc::new(RemoteCheckpointRegistry::new(
                self.config.execution.checkpoint.path.clone(),
                info.session_id.clone(),
            )))
            .with_extension(Arc::new(RepartitionBufferConfig::new(
                self.config.execution.repartition_buffer_size,
            )))
            .with_extension(Arc::new(self.create_system_table_service(info)?));
        if self.config.optimizer.enable_single_distinct_to_group_by
            == SingleDistinctToGroupByMode::Auto
            && !self
                .config
                .session
                .contains_key(SINGLE_DISTINCT_TO_GROUP_BY)
        {
            config = config.with_extension(Arc::new(AutoDistinctRewrite::new(deployment)));
        }
        if let Some(provider) = self.parquet_reader_factory.clone() {
            config = config.with_extension(Arc::new(provider));
        }
        if let Some(artifacts) = &self.plan_artifacts {
            let artifacts = Arc::clone(artifacts) as Arc<dyn PlanArtifacts>;
            config = config.with_extension(Arc::new(PlanReuse(artifacts)));
        }
        // The job runner keeps what the session's queries observe in the history.
        if let Some(history) = &self.cardinality_history {
            config = config.with_extension(Arc::clone(history));
        }
        // What holds only the session's configuration estimates as its optimizer rules do.
        config = config.with_extension(Arc::new(SessionRegistry(
            statistics_registry_with_history(self.cardinality_history.clone()),
        )));
        if deployment == Deployment::SingleProcess {
            config = config.with_extension(Arc::new(ScanBytes::default()));
            if let Some(local) = &self.local_parquet_reader_factory {
                config = config.with_extension(Arc::clone(local));
            }
        }
        let config = self.mutator.mutate_config(config, info)?;
        Ok(config)
    }

    fn create_session_state(&self, info: &mut ServerSessionInfo) -> Result<SessionState> {
        let config = self.create_session_config(info)?;
        let registry = match config.get_extension::<SessionRegistry>() {
            Some(registry) => registry.0.clone(),
            None => statistics_registry_with_history(self.cardinality_history.clone()),
        };
        let runtime = self
            .runtime_env
            .create(|builder| self.mutator.mutate_runtime_env(builder, info))?;
        let mut optimizer_rules =
            optimizer_rules_for(config.get_extension::<AutoDistinctRewrite>());
        optimizer_rules.extend(self.optimizer_rules.iter().cloned());
        let mut physical = physical_optimizer_options(
            &self.config,
            self.physical_optimizer_rules.clone(),
            &self.partitioning_rules,
            self.cardinality_history.clone(),
        );
        physical.local_parallelism = local_parallelism(&config);
        if let Some(rule) = ParallelDistinct::for_session(&config) {
            physical.before_requirements.push(Arc::new(rule));
        }
        // We do not add default features to the session state,
        // since we manage data sources and functions ourselves.
        let builder = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_analyzer_rules(default_analyzer_rules())
            .with_optimizer_rules(optimizer_rules)
            .with_physical_optimizer_rules(get_physical_optimizers(physical))
            .with_statistics_registry(registry)
            .with_query_planner(Arc::clone(&self.query_planner));
        let builder = self.mutator.mutate_state(builder, info)?;
        Ok(builder.build())
    }

    fn create_system_table_service(&self, _info: &ServerSessionInfo) -> Result<SystemTableService> {
        let reader = global_system_store_reader().ok_or_else(|| {
            datafusion::common::DataFusionError::Internal(
                "telemetry is not initialized for system store".to_string(),
            )
        })?;
        let service = SystemTableService::new(reader, self.config.execution.batch_size);
        Ok(service.with_artifacts(self.plan_artifacts.clone()))
    }
}

/// The physical optimizer options of the sessions of a server of `config`: its join reorder, the
/// rules that run before the last filter pushdown, and `partitioning_rules` after the rule that
/// answers distinct values from metadata, where joins have their modes. The join reorder takes
/// the server's `history` if it is asked to.
pub(crate) fn physical_optimizer_options(
    config: &AppConfig,
    before_filter_pushdown: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
    partitioning_rules: &[Arc<dyn PhysicalOptimizerRule + Send + Sync>],
    history: Option<Arc<CardinalityHistory>>,
) -> PhysicalOptimizerOptions {
    PhysicalOptimizerOptions {
        enable_join_reorder: config.optimizer.enable_join_reorder,
        before_filter_pushdown,
        before_requirements: std::iter::once(Arc::new(DistinctMetadataRows) as _)
            .chain(partitioning_rules.iter().cloned())
            .collect(),
        history,
        ..Default::default()
    }
}

fn initial_config(defaults: &ConfigOptions, zone: ConfigTimeZone) -> Option<SessionConfig> {
    if !LakeserveOptions::can_share(defaults) {
        return None;
    }
    let mut options = defaults.clone();
    options.execution.time_zone = Some(zone);
    Some(SessionConfig::from(options))
}

/// The options every session of the server starts with: `options`, with the execution, Parquet
/// and optimizer settings of `config` and then its session settings.
pub(crate) fn session_options(
    config: &AppConfig,
    mut options: ConfigOptions,
) -> Result<ConfigOptions> {
    // We do not use the DataFusion catalog and schema since we manage catalogs ourselves.
    options.catalog.create_default_catalog_and_schema = false;
    options.catalog.information_schema = false;
    apply_execution_options(&mut options, config)?;
    for (key, value) in &config.session {
        options.set(key, value)?;
    }
    Ok(options)
}

fn apply_execution_options(options: &mut ConfigOptions, config: &AppConfig) -> Result<()> {
    let execution = &mut options.execution;
    execution.batch_size = ConfigNonZeroUsize::try_new(config.execution.batch_size)?;
    if config.execution.default_parallelism > 0 {
        execution.target_partitions = config.execution.default_parallelism;
    }
    execution.meta_fetch_concurrency =
        ConfigNonZeroUsize::try_new(config.execution.meta_fetch_concurrency)?;
    execution.collect_statistics = config.execution.collect_statistics;
    execution.spill_compression =
        super::temporary_file_compression(config.runtime.temporary_files.compression);
    execution.use_row_number_estimates_to_optimize_partitioning = config
        .execution
        .use_row_number_estimates_to_optimize_partitioning;
    execution.listing_table_ignore_subdirectory = false;
    super::apply_parquet_config(&mut execution.parquet, &config.parquet)?;

    let optimizer = &mut options.optimizer;
    optimizer.join_reordering = config.optimizer.enable_join_swap;
    optimizer.prefer_hash_join = config.optimizer.prefer_hash_join;
    optimizer.use_statistics_registry = config.optimizer.use_statistics_registry;
    optimizer.enable_window_topn = config.optimizer.enable_window_topn;
    optimizer.enable_single_distinct_to_group_by =
        config.optimizer.enable_single_distinct_to_group_by
            != SingleDistinctToGroupByMode::Explicit(false);
    optimizer.expand_views_at_output = config.optimizer.expand_views_at_output;
    optimizer.hash_join_key_summary_pushdown = config.optimizer.hash_join_key_summary_pushdown;
    Ok(())
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use datafusion::common::extensions_options;
    use datafusion::common::parquet_config::{DFParquetCompression, DFTimeUnit};
    use datafusion::config::ConfigExtension;

    use super::*;

    extensions_options! {
        struct TestOptions {
            threshold: u64, default = 0
        }
    }

    impl ConfigExtension for TestOptions {
        const PREFIX: &'static str = "test";
    }

    /// DataFusion's options and an extension's.
    fn base_options() -> ConfigOptions {
        let mut options = ConfigOptions::default();
        options.extensions.insert(TestOptions::default());
        options
    }

    #[test]
    fn initial_options_are_shared_until_a_write_but_services_are_private() {
        use lakeserve_execution::options::default_session_options;

        let defaults = default_session_options();
        let zone: ConfigTimeZone = "Asia/Tokyo".parse().unwrap();
        assert!(initial_config(&base_options(), zone.clone()).is_none());
        let initial = initial_config(&defaults, zone.clone()).unwrap();
        let mut a = initial.clone().with_extension(Arc::new(7_u32));
        let b = initial.clone();
        assert!(Arc::ptr_eq(a.options(), b.options()));
        assert!(b.get_extension::<u32>().is_none());
        assert_eq!(b.options().execution.time_zone.as_ref(), Some(&zone));
        a.options_mut().execution.time_zone = Some("UTC".parse().unwrap());
        assert!(!Arc::ptr_eq(a.options(), b.options()));
        assert_eq!(b.options().execution.time_zone.as_ref(), Some(&zone));
        assert_eq!(initial.options().execution.time_zone.as_ref(), Some(&zone));
        assert!(defaults.execution.time_zone.is_none());
    }

    #[test]
    fn sessions_start_with_the_configured_settings() {
        let mut config = AppConfig::load(None).unwrap();
        config.parquet.enable_page_index = false;
        config.parquet.metadata_size_hint = Some(32768);
        config.parquet.pushdown_filters = true;
        config.parquet.compression = "gzip(3)".to_string();
        config.session.insert(
            "datafusion.optimizer.hash_join_single_partition_threshold".to_string(),
            "1024".to_string(),
        );
        config
            .session
            .insert("test.threshold".to_string(), "2048".to_string());
        let options = session_options(&config, base_options()).unwrap();
        let parquet = &options.execution.parquet;
        assert!(!parquet.enable_page_index);
        assert_eq!(parquet.metadata_size_hint, Some(32768));
        assert!(parquet.pushdown_filters);
        assert_eq!(parquet.compression, Some(DFParquetCompression::Gzip(3)));
        assert_eq!(parquet.coerce_int96, Some(DFTimeUnit::Microsecond));
        assert_eq!(options.optimizer.hash_join_single_partition_threshold, 1024);
        assert_eq!(options.execution.meta_fetch_concurrency.get(), 512);
        let test = options.extensions.get::<TestOptions>().unwrap();
        assert_eq!(test.threshold, 2048);
    }

    #[test]
    fn distinct_rewrite_accepts_auto_and_existing_boolean_settings() {
        let key = "optimizer.enable_single_distinct_to_group_by";
        for (raw, mode, enabled) in [
            ("auto", SingleDistinctToGroupByMode::Auto, true),
            ("true", SingleDistinctToGroupByMode::Explicit(true), true),
            ("false", SingleDistinctToGroupByMode::Explicit(false), false),
        ] {
            let figment =
                AppConfig::figment("TEST_DISTINCT__", &[], &[(key, raw.to_string())], None)
                    .unwrap();
            let config = AppConfig::from_figment(&figment).unwrap();
            assert_eq!(config.optimizer.enable_single_distinct_to_group_by, mode);
            assert_eq!(
                session_options(&config, base_options())
                    .unwrap()
                    .optimizer
                    .enable_single_distinct_to_group_by,
                enabled
            );
        }
    }

    #[test]
    fn unknown_session_settings_are_rejected() {
        for key in ["test.unknown", "datafusion.runtime.memory_limit"] {
            let mut config = AppConfig::load(None).unwrap();
            config.session.insert(key.to_string(), "1".to_string());
            assert!(session_options(&config, base_options()).is_err(), "{key}");
        }
    }
}
