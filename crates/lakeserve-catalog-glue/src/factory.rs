//! The `glue` catalog type of the server's configuration.

use std::sync::Arc;
use std::time::Duration;

use lakeserve_catalog::error::{CatalogError, CatalogResult};
use lakeserve_catalog::provider::{CatalogProvider, RuntimeAwareCatalogProvider};
use lakeserve_common::config::CatalogType;
use lakeserve_session::catalog::{
    CatalogFactoryContext, CatalogProviderFactory, table_state_options,
};

use crate::client::{DefaultGlueCredentials, GlueClient, GlueClientOptions};
use crate::provider::{GlueCatalogOptions, GlueCatalogProvider};

/// The time limit of a table load, also the one before a commit, without `request_timeout_secs`:
/// that of the Glue client's other calls. A throttled Glue answers slowly rather than failing, so
/// this is longer than an Iceberg catalog's 10 s.
const GLUE_TABLE_LOAD_TIMEOUT: Duration = Duration::from_secs(60);

/// Creates the configured `glue` catalogs, on the server's runtime and with the credentials of
/// the default AWS credential chain.
#[derive(Debug, Default)]
pub struct GlueCatalogFactory;

impl CatalogProviderFactory for GlueCatalogFactory {
    fn create(
        &self,
        catalog: &CatalogType,
        context: &CatalogFactoryContext<'_>,
    ) -> Option<CatalogResult<Arc<dyn CatalogProvider>>> {
        let CatalogType::Glue {
            name,
            region,
            catalog_id,
            warehouse,
            endpoint,
            skip_archive,
            cache,
        } = catalog
        else {
            return None;
        };
        let options = GlueCatalogOptions {
            warehouse: warehouse.clone(),
            skip_archive: *skip_archive,
            table_state: table_state_options(cache, GLUE_TABLE_LOAD_TIMEOUT),
            object_stores: Arc::clone(&context.object_stores),
            metadata_cache: Arc::clone(&context.iceberg_cache),
            prefetch_on_refresh: context.prefetch_on_refresh,
        };
        let client_options = GlueClientOptions {
            region: region.clone(),
            catalog_id: catalog_id.clone(),
            endpoint: endpoint.clone(),
        };
        let provider = RuntimeAwareCatalogProvider::try_new(
            || {
                let client =
                    GlueClient::new(client_options, Arc::new(DefaultGlueCredentials::default()))
                        .map_err(|e| CatalogError::External(e.to_string()))?;
                Ok(GlueCatalogProvider::new(name.clone(), client, options))
            },
            context.runtime.io().clone(),
        );
        Some(provider.map(|provider| Arc::new(provider) as Arc<dyn CatalogProvider>))
    }
}
