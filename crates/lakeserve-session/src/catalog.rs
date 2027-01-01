use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use datafusion::common::{Result, plan_datafusion_err};
use datafusion::execution::object_store::ObjectStoreRegistry;
use datafusion_common::plan_err;
use lakeserve_catalog::credentials::{
    CatalogCredentials, EmptyCatalogCredentials, FileCatalogCredentials, StaticCatalogCredentials,
};
use lakeserve_catalog::error::{CatalogError, CatalogResult};
use lakeserve_catalog::manager::{CatalogManager, CatalogManagerOptions};
use lakeserve_catalog::provider::{
    CachingCatalogProvider, CatalogCacheManager, CatalogProvider, RuntimeAwareCatalogProvider,
};
use lakeserve_catalog::temp_view::TemporaryViewManager;
use lakeserve_catalog_iceberg::{
    IcebergLocalCatalogOptions, IcebergLocalCatalogProvider, IcebergRestCatalogOptions,
    IcebergRestCatalogProvider, SigV4Options, TableMetadataFiles, TableStateOptions,
};
use lakeserve_catalog_memory::MemoryCatalogProvider;
use lakeserve_catalog_system::{SYSTEM_CATALOG_NAME, SystemCatalogProvider};
use lakeserve_common::config::{AppConfig, CacheType, CatalogCacheConfig, CatalogType};
use lakeserve_common::runtime::RuntimeHandle;
use lakeserve_iceberg::cache::IcebergMetadataCache;
use secrecy::{ExposeSecret, SecretString};

/// Remote catalog providers shared by every session of the server, so that a catalog's HTTP
/// connections, configuration and held table state outlive any one session.
#[derive(Default)]
pub struct SharedCatalogProviders {
    providers: Mutex<HashMap<String, Arc<dyn CatalogProvider>>>,
    additional: Vec<Arc<dyn CatalogProvider>>,
    /// How Iceberg catalogs read and write their tables' metadata files.
    metadata_files: Option<Arc<TableMetadataFiles>>,
    /// Creates the catalogs of the types that the server's composition supplies.
    factories: Vec<Arc<dyn CatalogProviderFactory>>,
}

/// Creates the providers of catalog types that the sessions do not create themselves, such as
/// the `glue` catalog: catalogs that plug in from outside, which the server that composes the
/// sessions supplies.
pub trait CatalogProviderFactory: Send + Sync {
    /// The provider of `catalog`, or `None` if this factory does not create its type.
    fn create(
        &self,
        catalog: &CatalogType,
        context: &CatalogFactoryContext<'_>,
    ) -> Option<CatalogResult<Arc<dyn CatalogProvider>>>;
}

/// What a catalog shares with the server.
pub struct CatalogFactoryContext<'a> {
    /// The runtime the catalog's requests run on.
    pub runtime: &'a RuntimeHandle,
    /// The server's object stores, through which metadata files are read.
    pub object_stores: Arc<dyn ObjectStoreRegistry>,
    /// The server's decoded Iceberg metadata.
    pub iceberg_cache: Arc<IcebergMetadataCache>,
    /// Whether a background revalidation that finds a new snapshot warms its manifests.
    pub prefetch_on_refresh: bool,
}

impl SharedCatalogProviders {
    pub fn new(
        metadata_files: TableMetadataFiles,
        factories: Vec<Arc<dyn CatalogProviderFactory>>,
    ) -> Self {
        Self {
            additional: vec![],
            providers: Mutex::default(),
            metadata_files: Some(Arc::new(metadata_files)),
            factories,
        }
    }

    pub(crate) fn with_catalogs(
        mut self,
        config: &AppConfig,
        additional: Vec<Arc<dyn CatalogProvider>>,
    ) -> Result<Self> {
        let mut names: HashSet<_> = config
            .catalog
            .list
            .iter()
            .map(|c| c.name().to_lowercase())
            .collect();
        names.insert(SYSTEM_CATALOG_NAME.to_lowercase());
        for provider in &additional {
            let name = provider.get_name();
            if name.trim().is_empty() || !names.insert(name.to_lowercase()) {
                return plan_err!("invalid or duplicate catalog name: '{name}'");
            }
        }
        self.additional = additional;
        Ok(self)
    }

    fn get_or_try_create(
        &self,
        name: &str,
        create: impl FnOnce() -> CatalogResult<Arc<dyn CatalogProvider>>,
    ) -> CatalogResult<Arc<dyn CatalogProvider>> {
        let mut providers = self
            .providers
            .lock()
            .map_err(|e| CatalogError::Internal(format!("catalog provider lock poisoned: {e}")))?;
        if let Some(provider) = providers.get(name) {
            return Ok(Arc::clone(provider));
        }
        let provider = create()?;
        providers.insert(name.to_string(), Arc::clone(&provider));
        Ok(provider)
    }
}

pub fn create_catalog_manager(
    config: &AppConfig,
    runtime: RuntimeHandle,
    cache_manager: Arc<CatalogCacheManager>,
    shared: &SharedCatalogProviders,
    global_temporary_views: &Arc<TemporaryViewManager>,
) -> Result<CatalogManager> {
    let mut catalogs = config
        .catalog
        .list
        .iter()
        .map(|catalog| catalog_provider(catalog, &runtime, &cache_manager, shared))
        .collect::<CatalogResult<HashMap<_, _>>>()
        .map_err(|e| plan_datafusion_err!("failed to create catalog: {e}"))?;
    // Extra catalogs do not make a single configured default ambiguous.
    let default_catalog = default_catalog_name(config, &catalogs)?;
    for provider in &shared.additional {
        catalogs.insert(provider.get_name().to_owned(), Arc::clone(provider));
    }
    if catalogs
        .insert(
            SYSTEM_CATALOG_NAME.to_string(),
            Arc::new(SystemCatalogProvider),
        )
        .is_some()
    {
        return Err(plan_datafusion_err!(
            "cannot define catalog with reserved name: {}",
            SYSTEM_CATALOG_NAME
        ));
    }
    let options = CatalogManagerOptions {
        catalogs,
        default_catalog,
        default_database: config.catalog.default_database.clone(),
        global_temporary_database: config.catalog.global_temporary_database.clone(),
        global_temporary_views: Arc::clone(global_temporary_views),
    };
    CatalogManager::try_new(options)
        .map_err(|e| plan_datafusion_err!("failed to create catalog manager: {e}"))
}

/// Creates the server's remote catalogs and has each prepare for its first request in the
/// background, so that the first query does not wait for credentials, connections and the
/// catalog's configuration.
pub fn prepare_catalogs(
    config: &AppConfig,
    runtime: &RuntimeHandle,
    cache_manager: &CatalogCacheManager,
    shared: &SharedCatalogProviders,
) -> Result<()> {
    let prepare = |name: String, provider: Arc<dyn CatalogProvider>| {
        runtime.io().spawn(async move {
            if let Err(e) = provider.prepare().await {
                log::warn!("catalog {name} is not prepared for its first request: {e}");
            }
        });
    };
    for provider in &shared.additional {
        prepare(provider.get_name().to_owned(), Arc::clone(provider));
    }
    for catalog in &config.catalog.list {
        if !matches!(
            catalog,
            CatalogType::IcebergRest { .. } | CatalogType::Glue { .. }
        ) {
            continue;
        }
        let (name, provider) = catalog_provider(catalog, runtime, cache_manager, shared)
            .map_err(|e| plan_datafusion_err!("failed to create catalog: {e}"))?;
        prepare(name, provider);
    }
    Ok(())
}

/// The provider of a configured catalog, with the catalog's name.
fn catalog_provider(
    catalog: &CatalogType,
    runtime: &RuntimeHandle,
    cache_manager: &CatalogCacheManager,
    shared: &SharedCatalogProviders,
) -> CatalogResult<(String, Arc<dyn CatalogProvider>)> {
    match catalog {
        CatalogType::Memory {
            name,
            initial_database,
            initial_database_comment,
        } => {
            let provider = MemoryCatalogProvider::new(
                name.clone(),
                initial_database.clone().try_into()?,
                initial_database_comment.clone(),
            );
            Ok((name.clone(), Arc::new(provider.of_one_session())))
        }
        CatalogType::IcebergRest {
            name,
            uri,
            warehouse,
            prefix,
            namespace_separator,
            oauth_access_token,
            bearer_access_token,
            bearer_access_token_file,
            sigv4_region,
            sigv4_service,
            warehouse_location,
            gzip,
            vended_credentials,
            cache,
        } => {
            let options = IcebergRestCatalogOptions {
                credentials: iceberg_rest_credentials(
                    bearer_access_token_file.as_ref(),
                    bearer_access_token.as_ref(),
                    oauth_access_token.as_ref(),
                ),
                properties: iceberg_rest_properties(
                    uri,
                    warehouse.as_ref(),
                    prefix.as_ref(),
                    namespace_separator.as_ref(),
                ),
                sigv4: sigv4_region.as_ref().map(|region| SigV4Options {
                    region: region.clone(),
                    service: sigv4_service.clone(),
                }),
                table_state: table_state_options(cache, ICEBERG_TABLE_LOAD_TIMEOUT),
                metadata_files: shared.metadata_files.clone(),
                warehouse_location: warehouse_location.clone(),
                gzip: *gzip,
                vended_credentials: *vended_credentials,
            };
            let provider = shared_catalog_provider(
                name,
                || IcebergRestCatalogProvider::try_new(name.to_string(), options),
                cache,
                runtime,
                cache_manager,
                shared,
            )?;
            Ok((name.to_string(), provider))
        }
        CatalogType::IcebergLocal {
            name,
            warehouse,
            table_defaults,
            cache,
        } => {
            let files = shared.metadata_files.clone().ok_or_else(|| {
                CatalogError::Internal(format!(
                    "catalog {name} needs the server's object stores, which this session has not"
                ))
            })?;
            let options = IcebergLocalCatalogOptions {
                warehouse: warehouse.clone(),
                table_state: table_state_options(cache, ICEBERG_TABLE_LOAD_TIMEOUT),
                files,
            };
            let provider = shared_catalog_provider(
                name,
                || {
                    Ok(
                        IcebergLocalCatalogProvider::try_new(name.to_string(), options)?
                            .with_table_defaults(
                                table_defaults
                                    .iter()
                                    .map(|(key, value)| (key.clone(), value.clone()))
                                    .collect(),
                            ),
                    )
                },
                cache,
                runtime,
                cache_manager,
                shared,
            )?;
            Ok((name.to_string(), provider))
        }
        CatalogType::Glue { name, cache, .. } => {
            let shared_provider = shared.get_or_try_create(name, || {
                let Some(metadata_files) = shared.metadata_files.as_ref() else {
                    return Err(CatalogError::InvalidArgument(format!(
                        "catalog {name} needs the server's object stores"
                    )));
                };
                let context = CatalogFactoryContext {
                    runtime,
                    object_stores: Arc::clone(&metadata_files.object_stores),
                    iceberg_cache: Arc::clone(&metadata_files.cache),
                    prefetch_on_refresh: metadata_files.prefetch_on_refresh,
                };
                shared
                    .factories
                    .iter()
                    .find_map(|factory| factory.create(catalog, &context))
                    .unwrap_or_else(|| {
                        Err(CatalogError::NotSupported(format!(
                            "catalog {name}: this server cannot create catalogs of its type"
                        )))
                    })
            })?;
            let provider = wrap_catalog_provider(shared_provider, name, cache, cache_manager)?;
            Ok((name.to_string(), provider))
        }
    }
}

/// The time limit of a table load in an `iceberg_rest` or `iceberg_local` catalog without
/// `request_timeout_secs`.
pub const ICEBERG_TABLE_LOAD_TIMEOUT: Duration = Duration::from_secs(10);

/// How a catalog of Iceberg tables holds the state of its tables. A table load has a time limit
/// of `request_timeout_secs`, or `default_request_timeout` without it.
pub fn table_state_options(
    cache: &CatalogCacheConfig,
    default_request_timeout: Duration,
) -> TableStateOptions {
    TableStateOptions {
        revalidate_after: Duration::from_secs(cache.table_revalidate_secs),
        max_staleness: Duration::from_secs(cache.table_max_staleness_secs),
        request_timeout: cache
            .request_timeout_secs
            .map_or(default_request_timeout, Duration::from_secs),
        max_tables: cache.table_max_entries,
    }
}

/// The catalog `name` that `create` creates, once per server, behind this session's caches.
fn shared_catalog_provider<P: CatalogProvider + 'static>(
    name: &str,
    create: impl FnOnce() -> CatalogResult<P>,
    cache: &CatalogCacheConfig,
    runtime: &RuntimeHandle,
    cache_manager: &CatalogCacheManager,
    shared: &SharedCatalogProviders,
) -> CatalogResult<Arc<dyn CatalogProvider>> {
    let shared = shared.get_or_try_create(name, || {
        let runtime_aware = RuntimeAwareCatalogProvider::try_new(create, runtime.io().clone())?;
        Ok(Arc::new(runtime_aware))
    })?;
    wrap_catalog_provider(shared, name, cache, cache_manager)
}

/// The properties of an Iceberg REST catalog client.
fn iceberg_rest_properties(
    uri: &str,
    warehouse: Option<&String>,
    prefix: Option<&String>,
    namespace_separator: Option<&String>,
) -> HashMap<String, String> {
    let mut properties = HashMap::new();
    properties.insert("uri".to_string(), uri.to_string());
    if let Some(warehouse) = warehouse {
        properties.insert("warehouse".to_string(), warehouse.to_string());
    }
    if let Some(prefix) = prefix {
        properties.insert("prefix".to_string(), prefix.to_string());
    }
    if let Some(namespace_separator) = namespace_separator {
        properties.insert(
            "namespace-separator".to_string(),
            namespace_separator.to_string(),
        );
    }
    properties
}

/// The configured default catalog, or else the only catalog defined.
fn default_catalog_name(
    config: &AppConfig,
    catalogs: &HashMap<String, Arc<dyn CatalogProvider>>,
) -> Result<String> {
    if let Some(name) = config.catalog.default_catalog.as_ref() {
        return Ok(name.clone());
    }
    let mut keys = catalogs.keys();
    if let Some(name) = keys.next() {
        if keys.next().is_none() {
            Ok(name.clone())
        } else {
            plan_err!("cannot infer default catalog when multiple catalogs are defined")
        }
    } else {
        plan_err!("no catalogs are defined to infer default catalog")
    }
}

fn wrap_catalog_provider(
    inner: Arc<dyn CatalogProvider>,
    name: &str,
    cache_config: &CatalogCacheConfig,
    cache_manager: &CatalogCacheManager,
) -> CatalogResult<Arc<dyn CatalogProvider>> {
    let has_global = matches!(cache_config.database_cache_type, CacheType::Global)
        || matches!(cache_config.table_cache_type, CacheType::Global)
        || matches!(cache_config.view_cache_type, CacheType::Global);

    let has_session = matches!(cache_config.database_cache_type, CacheType::Session)
        || matches!(cache_config.table_cache_type, CacheType::Session)
        || matches!(cache_config.view_cache_type, CacheType::Session);

    if !has_global && !has_session {
        return Ok(inner);
    }

    let global_bundle = if has_global {
        let mut bundle = cache_manager.get_cache(name)?;
        if bundle.is_none() {
            let new_bundle = Arc::new(lakeserve_catalog::provider::CatalogCacheBundle::new(
                cache_config,
            ));
            cache_manager.set_cache(name.to_string(), new_bundle.clone())?;
            bundle = Some(new_bundle);
        }
        bundle
    } else {
        None
    };

    let provider = CachingCatalogProvider::new(inner, cache_config.clone(), global_bundle);
    Ok(Arc::new(provider))
}

/// Credentials for an Iceberg REST catalog. A token file takes precedence over
/// a static token: its contents are re-read per request, so a rotated projected
/// service account token is picked up without a restart.
fn iceberg_rest_credentials(
    bearer_access_token_file: Option<&String>,
    bearer_access_token: Option<&SecretString>,
    oauth_access_token: Option<&SecretString>,
) -> Arc<dyn CatalogCredentials> {
    if let Some(path) = bearer_access_token_file {
        Arc::new(FileCatalogCredentials::new(path)) as Arc<dyn CatalogCredentials>
    } else {
        bearer_access_token
            .or(oauth_access_token)
            .map(|token| {
                Arc::new(StaticCatalogCredentials::new(
                    token.expose_secret().to_string(),
                )) as Arc<dyn CatalogCredentials>
            })
            .unwrap_or_else(|| Arc::new(EmptyCatalogCredentials))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use lakeserve_common::config::{AppConfig, CatalogCacheConfig, CatalogType};

    use super::*;

    #[test]
    fn added_catalogs_cannot_shadow_configured_system_or_other_added_catalogs() {
        let mut config = AppConfig::load(None).unwrap();
        config.catalog.list = vec![iceberg_rest_config("lake", CatalogCacheConfig::default())];
        let provider = |name: &str| -> Arc<dyn CatalogProvider> {
            Arc::new(MemoryCatalogProvider::new(
                name.into(),
                vec!["default"].try_into().unwrap(),
                None,
            ))
        };
        for extra in [
            vec![provider("Lake")],
            vec![provider("system")],
            vec![provider("other"), provider("other")],
        ] {
            assert!(
                SharedCatalogProviders::default()
                    .with_catalogs(&config, extra)
                    .is_err()
            );
        }
    }

    #[test]
    fn a_table_load_takes_the_catalog_types_time_limit_unless_one_is_set() {
        let glue = Duration::from_secs(60);
        let unset = CatalogCacheConfig::default();
        assert_eq!(
            table_state_options(&unset, ICEBERG_TABLE_LOAD_TIMEOUT).request_timeout,
            Duration::from_secs(10)
        );
        assert_eq!(table_state_options(&unset, glue).request_timeout, glue);
        let set = CatalogCacheConfig {
            request_timeout_secs: Some(5),
            ..Default::default()
        };
        assert_eq!(
            table_state_options(&set, glue).request_timeout,
            Duration::from_secs(5)
        );
    }

    fn iceberg_rest_config(name: &str, cache: CatalogCacheConfig) -> CatalogType {
        CatalogType::IcebergRest {
            name: name.to_string(),
            uri: "http://localhost:8181".to_string(),
            warehouse: None,
            prefix: None,
            namespace_separator: None,
            oauth_access_token: None,
            bearer_access_token: None,
            bearer_access_token_file: None,
            sigv4_region: None,
            sigv4_service: None,
            warehouse_location: None,
            gzip: true,
            vended_credentials: true,
            cache,
        }
    }

    #[tokio::test]
    async fn test_create_catalog_manager_with_cache() {
        let mut config = AppConfig::load(None).unwrap();
        config.catalog.list = vec![iceberg_rest_config(
            "hms",
            CatalogCacheConfig {
                database_cache_type: CacheType::Session,
                ..Default::default()
            },
        )];
        config.catalog.default_catalog = Some("hms".to_string());
        let handle = tokio::runtime::Handle::current();
        let runtime = RuntimeHandle::new(handle.clone(), handle);
        create_catalog_manager(
            &config,
            runtime,
            Arc::new(CatalogCacheManager::new()),
            &SharedCatalogProviders::default(),
            &Arc::default(),
        )
        .expect("catalog manager creation should succeed");
    }

    #[tokio::test]
    async fn test_shared_catalog_cache() {
        let mut config = AppConfig::load(None).unwrap();
        config.catalog.list = vec![iceberg_rest_config(
            "glue",
            CatalogCacheConfig {
                database_cache_type: CacheType::Global,
                ..Default::default()
            },
        )];

        let handle = tokio::runtime::Handle::current();
        let runtime = RuntimeHandle::new(handle.clone(), handle.clone());
        let cache_manager = Arc::new(CatalogCacheManager::new());

        // First session
        let _ = create_catalog_manager(
            &config,
            runtime.clone(),
            cache_manager.clone(),
            &SharedCatalogProviders::default(),
            &Arc::default(),
        )
        .expect("first creation should succeed");
        let bundle1 = cache_manager.get_cache("glue").unwrap().unwrap();

        // Second session
        let _ = create_catalog_manager(
            &config,
            runtime.clone(),
            cache_manager.clone(),
            &SharedCatalogProviders::default(),
            &Arc::default(),
        )
        .expect("second creation should succeed");
        let bundle2 = cache_manager.get_cache("glue").unwrap().unwrap();

        // Verify that both sessions reuse the exact same cache bundle rather than
        // creating independent bundles that merely both contain caches.
        assert!(
            Arc::ptr_eq(&bundle1, &bundle2),
            "catalog cache bundle should be shared across sessions"
        );
    }

    #[tokio::test]
    async fn test_session_catalog_cache() {
        let mut config = AppConfig::load(None).unwrap();
        config.catalog.list = vec![iceberg_rest_config(
            "glue",
            CatalogCacheConfig {
                database_cache_type: CacheType::Session,
                ..Default::default()
            },
        )];

        let handle = tokio::runtime::Handle::current();
        let runtime = RuntimeHandle::new(handle.clone(), handle.clone());
        let cache_manager = Arc::new(CatalogCacheManager::new());

        // Create manager
        let _ = create_catalog_manager(
            &config,
            runtime.clone(),
            cache_manager.clone(),
            &SharedCatalogProviders::default(),
            &Arc::default(),
        )
        .expect("creation should succeed");

        // Verify that NOTHING was stored in the global manager
        let bundle = cache_manager.get_cache("glue").unwrap();
        assert!(
            bundle.is_none(),
            "session cache should not be stored in global manager"
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_prefer_the_token_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "file-token\n").unwrap();
        let path = path.to_string_lossy().to_string();
        let static_token = SecretString::from("static-token".to_string());

        let credentials = iceberg_rest_credentials(Some(&path), Some(&static_token), None);
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("file-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_use_the_static_bearer_token() {
        let token = SecretString::from("static-token".to_string());
        let credentials = iceberg_rest_credentials(None, Some(&token), None);
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("static-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_fall_back_to_the_oauth_token() {
        let token = SecretString::from("oauth-token".to_string());
        let credentials = iceberg_rest_credentials(None, None, Some(&token));
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("oauth-token".to_string())
        );
    }

    #[tokio::test]
    async fn iceberg_credentials_are_empty_without_any_token() {
        let credentials = iceberg_rest_credentials(None, None, None);
        assert_eq!(credentials.retrieve().await.unwrap(), None);
    }
}
