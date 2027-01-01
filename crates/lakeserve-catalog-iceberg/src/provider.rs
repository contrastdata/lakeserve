// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use datafusion::arrow::datatypes::{DataType, Field};
use lakeserve_catalog::credentials::CatalogCredentials;
use lakeserve_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use lakeserve_catalog::lakehouse::{
    BeginTableAccessRequest, LakehouseCapability, LakehouseCommitOutcome, LakehouseCommitRequest,
    LakehouseCreatePlan, LakehouseCreateRequest, TableAccessSession,
    plan_lakehouse_create_from_requirement,
};
use lakeserve_catalog::provider::{
    AlterDatabaseOptions, AlterTableOptions, CatalogPartitionField, CatalogProvider,
    CreateDatabaseOptions, CreateTableColumnOptions, CreateTableOptions, CreateViewColumnOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
    PartitionTransform, TableCreationDefaults,
};
use lakeserve_catalog::utils::{get_property, quote_name_if_needed, quote_namespace_if_needed};
use lakeserve_common::utils::http::LAKESERVE_USER_AGENT;
use lakeserve_common_datafusion::catalog::managed::METADATA_LOCATION_KEY;
use lakeserve_common_datafusion::catalog::{
    CapabilityFingerprint, CatalogTableBucketBy, CatalogTableConstraint, CatalogTableSort,
    DatabaseStatus, IcebergRestTableSessionRef, PublishDeadline, ScanAuthority,
    TableAccessSessionRef, TableColumnStatus, TableKind, TableStatus, VendedStorageCredentials,
    ViewOrigin,
};
use lakeserve_iceberg::operations::commit_retry::CommitRetryPolicy;
use lakeserve_iceberg::utils::partition_transform::{
    catalog_partition_field_from_iceberg, iceberg_transform_from_partition_field,
    partition_field_name,
};
use lakeserve_iceberg::{
    FormatVersion, NestedField, Type, arrow_field_to_iceberg, iceberg_type_to_arrow,
};
use percent_encoding::percent_decode_str;
use tokio::sync::OnceCell;

mod lifecycle;
mod schema_guard;
mod vended;

use self::lifecycle::create_table_request;
pub(crate) use self::lifecycle::{planned_table_status, table_definition};
use crate::r#gen::{ApiClient, ApiError, RequestSigner};
use crate::metadata_files::TableMetadataFiles;
use crate::sigv4::{SigV4Options, SigV4Signer};
use crate::table_state::{
    FetchError, Fetched, TableKey, TableStateOptions, TableStates, TableStatuses, hold_commit,
    table_states,
};

pub const REST_CATALOG_PROP_URI: &str = "uri";

pub const REST_CATALOG_PROP_WAREHOUSE: &str = "warehouse";

pub const REST_CATALOG_PROP_PREFIX: &str = "prefix";

pub const REST_CATALOG_PROP_NAMESPACE_SEPARATOR: &str = "namespace-separator";

const REST_CATALOG_DEFAULT_NAMESPACE_SEPARATOR: &str = "\x1F";
const REST_ACCESS_DELEGATION_VENDED_CREDENTIALS: &str = "vended-credentials";
const REST_TABLE_SCAN_PLANNING_MODE_KEY: &str = "scan-planning-mode";
const REST_REMOTE_SIGNING_ENABLED_KEY: &str = "s3.remote-signing-enabled";
/// Whether a server that does not list its endpoints supports the view endpoints.
const REST_VIEW_ENDPOINTS_SUPPORTED_KEY: &str = "view-endpoints-supported";
const V1_LIST_VIEWS: &str = "GET /v1/{prefix}/namespaces/{namespace}/views";
const V1_CREATE_VIEW: &str = "POST /v1/{prefix}/namespaces/{namespace}/views";
const V1_LOAD_VIEW: &str = "GET /v1/{prefix}/namespaces/{namespace}/views/{view}";
const V1_DELETE_VIEW: &str = "DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}";
/// Time limit of opening a connection to the catalog.
const REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Time limit of one catalog request that reads, from sending it to reading the whole response,
/// unless [`TableStateOptions::request_timeout`] is longer.
const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
/// Time limit of one catalog request that changes the catalog, such as a commit, from sending
/// it to reading the whole response. It is longer than the limit of reads because a write that
/// runs out of time may still be applied, and its outcome is then unknown.
const REST_WRITE_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Clone, Debug)]
pub struct CatalogConfig<'a> {
    properties: Cow<'a, HashMap<String, String>>,
    /// The endpoints the server lists in its configuration, if it lists them.
    endpoints: Option<HashSet<String>>,
}

impl CatalogConfig<'_> {
    /// Whether the server supports a view endpoint; a server that lists no endpoints supports
    /// the default set, which has no view endpoints unless configured otherwise.
    fn supports_view_endpoint(&self, endpoint: &str) -> bool {
        match &self.endpoints {
            Some(endpoints) => endpoints.contains(endpoint),
            None => self
                .properties
                .get(REST_VIEW_ENDPOINTS_SUPPORTED_KEY)
                .is_some_and(|value| value.trim().eq_ignore_ascii_case("true")),
        }
    }

    fn uri(&self) -> Option<String> {
        self.properties
            .get(REST_CATALOG_PROP_URI)
            .cloned()
            .map(|value| value.trim_end_matches('/').to_string())
            .filter(|value| !value.is_empty())
    }

    fn warehouse(&self) -> Option<String> {
        self.properties
            .get(REST_CATALOG_PROP_WAREHOUSE)
            .map(|value| value.trim_end_matches('/').to_string())
    }

    /// The path prefix, decoded since the client encodes it and a server may hand it out
    /// encoded already, as S3 Tables and Nessie do.
    fn prefix(&self) -> Option<String> {
        self.properties
            .get(REST_CATALOG_PROP_PREFIX)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| {
                percent_decode_str(value)
                    .decode_utf8()
                    .map_or_else(|_| value.to_string(), Cow::into_owned)
            })
    }

    fn namespace_separator(&self) -> CatalogResult<String> {
        let separator = self
            .properties
            .get(REST_CATALOG_PROP_NAMESPACE_SEPARATOR)
            .map(|value| value.trim());

        match separator {
            Some("") | None => Ok(REST_CATALOG_DEFAULT_NAMESPACE_SEPARATOR.to_string()),
            Some(separator) => percent_decode_str(separator)
                .decode_utf8()
                .map(|s| s.into_owned())
                .map_err(|e| {
                    CatalogError::InvalidArgument(format!(
                        "{REST_CATALOG_PROP_NAMESPACE_SEPARATOR} must be valid URL-encoded UTF-8: {e}"
                    ))
                }),
        }
    }

    /// Converts a `Namespace` into a string representation for the REST API URL.
    fn namespace_string(&self, database: &Namespace) -> CatalogResult<String> {
        let separator = self.namespace_separator()?;
        let mut result = database.head.to_string();
        for s in &database.tail {
            result.push_str(&separator);
            result.push_str(s.as_ref());
        }
        Ok(result)
    }
}

#[derive(Debug, Clone)]
pub struct IcebergRestCatalogOptions {
    pub credentials: Arc<dyn CatalogCredentials>,
    pub properties: HashMap<String, String>,
    /// Whether and how requests are signed with AWS SigV4.
    pub sigv4: Option<SigV4Options>,
    pub table_state: TableStateOptions,
    /// Reads the schemas from tables' metadata files, whose names the catalog may have changed.
    pub metadata_files: Option<Arc<TableMetadataFiles>>,
    /// Where tables of a namespace without a location are created (see
    /// [`IcebergRestCatalogProvider::default_table_location`]).
    pub warehouse_location: Option<String>,
    /// Whether requests ask for gzip-compressed answers.
    pub gzip: bool,
    /// Whether reads of tables' data use the storage credentials the catalog vends.
    pub vended_credentials: bool,
}

/// A catalog base URL with what each request needs to authenticate.
#[derive(Debug)]
struct Endpoint {
    publication: bool,
    base: String,
    credentials: Arc<dyn CatalogCredentials>,
    http_client: reqwest::Client,
    signer: Option<Arc<dyn RequestSigner>>,
    /// Set once the catalog answered a matching weak ETag in full, as one that compares
    /// `If-None-Match` exactly does behind a proxy that compresses (and so weakens the ETags of)
    /// its answers: `If-None-Match` then drops the `W/`.
    strong_etags: Arc<AtomicBool>,
}

#[derive(Debug)]
struct PublicationSigner {
    signer: Option<Arc<dyn RequestSigner>>,
    deadline: PublishDeadline,
}

#[async_trait::async_trait]
impl RequestSigner for PublicationSigner {
    async fn sign(
        &self,
        request: reqwest::Request,
    ) -> Result<reqwest::Request, Box<dyn std::error::Error + Send + Sync>> {
        let request = match &self.signer {
            Some(signer) => signer.sign(request).await?,
            None => request,
        };
        self.deadline.check()?;
        lakeserve_catalog::publication::submitting()?;
        Ok(request)
    }
}

fn before_publication(deadline: Option<PublishDeadline>, error: CatalogError) -> CatalogError {
    if deadline.is_some()
        && !matches!(
            error,
            CatalogError::Conflict(_)
                | CatalogError::NotSupported(_)
                | CatalogError::UnsupportedCapability(_)
        )
    {
        CatalogError::CommitRejected(error.to_string())
    } else {
        error
    }
}

impl Endpoint {
    /// Builds a client that sends the credential as it is now.
    async fn client(&self) -> CatalogResult<ApiClient> {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            reqwest::header::USER_AGENT,
            reqwest::header::HeaderValue::from_static(LAKESERVE_USER_AGENT),
        );
        if let Some(credential) = self.credentials.retrieve().await? {
            let header = reqwest::header::HeaderValue::from_str(&format!("Bearer {credential}"))
                .map_err(|e| {
                    CatalogError::External(format!("Failed to create header value from token: {e}"))
                })?;
            headers.insert(reqwest::header::AUTHORIZATION, header);
        }
        let client = ApiClient::new(self.base.clone(), self.http_client.clone(), headers);
        Ok(match &self.signer {
            Some(signer) => client.with_signer(Arc::clone(signer)),
            None => client,
        })
    }

    /// Runs one request, retrying it once if the server answers `401 Unauthorized`.
    /// Each attempt reloads the credential, so a token that rotated in between (such as a
    /// projected service account token) is picked up; the HTTP connection pool is shared.
    async fn with_auth_retry<T, E, F, Fut>(&self, call: F) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: Fn(ApiClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, ApiError<E>>>,
    {
        let result = call(self.client().await?).await;
        if matches!(&result, Err(e) if e.status() == Some(reqwest::StatusCode::UNAUTHORIZED)) {
            if self.publication {
                lakeserve_catalog::publication::preparing_retry();
            }
            return Ok(call(self.client().await?).await);
        }
        Ok(result)
    }
}

/// Provider for Apache Iceberg REST Catalog.
pub struct IcebergRestCatalogProvider {
    name: String,
    options: IcebergRestCatalogOptions,
    /// The HTTP client of requests that read from the catalog.
    http_client: reqwest::Client,
    /// The HTTP client of requests that change the catalog.
    write_http_client: reqwest::Client,
    resolved_catalog_config: OnceCell<CatalogConfig<'static>>,
    signer: Option<Arc<dyn RequestSigner>>,
    table_states: TableStates,
    table_statuses: TableStatuses,
    strong_etags: Arc<AtomicBool>,
    /// Set once the catalog was seen to vend storage credentials that `vended_credentials` leaves
    /// unused, which is logged once.
    unused_vended_credentials_logged: AtomicBool,
}

#[derive(Clone, Copy)]
enum TableLoad {
    Read,
    Snapshot(i64),
    Commit,
}

impl IcebergRestCatalogProvider {
    pub fn try_new(name: String, options: IcebergRestCatalogOptions) -> CatalogResult<Self> {
        let signer = options
            .sigv4
            .as_ref()
            .map(|sigv4| Arc::new(SigV4Signer::new(sigv4)) as Arc<dyn RequestSigner>);
        let http_client = rest_http_client(
            reqwest::Client::builder(),
            REST_REQUEST_TIMEOUT.max(options.table_state.request_timeout),
            options.gzip,
        )?;
        let write_http_client = rest_http_client(
            reqwest::Client::builder()
                .pool_max_idle_per_host(0)
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none()),
            REST_WRITE_REQUEST_TIMEOUT,
            options.gzip,
        )?;
        let table_states = table_states(options.table_state, options.metadata_files.clone());
        let table_statuses = TableStatuses::new(options.table_state.max_tables);
        Ok(Self {
            name,
            options,
            http_client,
            write_http_client,
            resolved_catalog_config: OnceCell::new(),
            signer,
            table_states,
            table_statuses,
            strong_etags: Arc::default(),
            unused_vended_credentials_logged: AtomicBool::new(false),
        })
    }

    /// Whether the catalog keeps its tables' files to itself, as S3 Tables does, so that dropping
    /// a table always deletes them.
    fn manages_table_files(&self) -> bool {
        self.options
            .sigv4
            .as_ref()
            .and_then(|sigv4| sigv4.service.as_deref())
            == Some("s3tables")
    }

    /// The endpoint of `config`, which builds a client with the current credential per request.
    fn endpoint(&self, config: &CatalogConfig<'_>) -> CatalogResult<Endpoint> {
        let base = config.uri().ok_or_else(|| {
            CatalogError::InvalidArgument(format!(
                "Iceberg REST catalog property '{REST_CATALOG_PROP_URI}' is required"
            ))
        })?;
        Ok(Endpoint {
            publication: false,
            base,
            credentials: Arc::clone(&self.options.credentials),
            http_client: self.http_client.clone(),
            signer: self.signer.clone(),
            strong_etags: Arc::clone(&self.strong_etags),
        })
    }

    /// Runs the bootstrap configuration request, retrying it once on `401 Unauthorized`.
    /// It uses the local properties because the resolved configuration depends on its response.
    async fn with_bootstrap_auth_retry<T, E, F, Fut>(
        &self,
        call: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: Fn(ApiClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, ApiError<E>>>,
    {
        let config = CatalogConfig {
            properties: Cow::Borrowed(&self.options.properties),
            endpoints: None,
        };
        self.endpoint(&config)?.with_auth_retry(call).await
    }

    /// Runs one request, retrying it once on `401 Unauthorized` (see [`Endpoint::with_auth_retry`]).
    async fn with_auth_retry<T, E, F, Fut>(&self, call: F) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: Fn(ApiClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, ApiError<E>>>,
    {
        let config = self.resolved_catalog_config().await?;
        self.endpoint(config)?.with_auth_retry(call).await
    }

    /// Runs one request that changes the catalog, with the time limit of writes, retrying it once
    /// on `401 Unauthorized` (see [`Endpoint::with_auth_retry`]).
    async fn with_publication_auth_retry<T, E, F, Fut>(
        &self,
        publish_deadline: Option<PublishDeadline>,
        call: F,
    ) -> CatalogResult<Result<T, ApiError<E>>>
    where
        F: Fn(ApiClient) -> Fut,
        Fut: std::future::Future<Output = Result<T, ApiError<E>>>,
    {
        let unsubmitted = |error| before_publication(publish_deadline, error);
        let config = self.resolved_catalog_config().await.map_err(unsubmitted)?;
        let mut endpoint = Endpoint {
            publication: publish_deadline.is_some(),
            http_client: self.write_http_client.clone(),
            ..self.endpoint(config).map_err(unsubmitted)?
        };
        if let Some(deadline) = publish_deadline {
            endpoint.signer = Some(Arc::new(PublicationSigner {
                signer: endpoint.signer.take(),
                deadline,
            }));
        }
        match endpoint.with_auth_retry(call).await.map_err(unsubmitted)? {
            Err(ApiError::Signing(e)) if publish_deadline.is_some() => {
                Err(CatalogError::CommitRejected(e.to_string()))
            }
            result => Ok(result),
        }
    }

    fn commit_state_is_unknown<E>(error: &ApiError<E>) -> bool {
        match error.status() {
            Some(status) => {
                status.is_success()
                    || status == reqwest::StatusCode::REQUEST_TIMEOUT
                    || (status.is_server_error() && status != reqwest::StatusCode::NOT_IMPLEMENTED)
            }
            // A malformed success response or a lost response may follow a successful commit.
            // Builder and connection failures happen before the request reaches the server.
            None => match error {
                ApiError::Request(error) => !error.is_builder() && !error.is_connect(),
                _ => false,
            },
        }
    }

    fn commit_definitely_rejected<E>(error: &ApiError<E>) -> bool {
        matches!(
            error.status().map(|status| status.as_u16()),
            Some(400 | 401 | 403 | 404 | 422 | 429 | 501)
        ) || matches!(error, ApiError::Request(err) if err.is_builder() || err.is_connect())
    }

    /// Sends `call` for each page of a listing until the catalog returns no `next-page-token`,
    /// and returns the items of every page. The first request sends an empty `pageToken`, as
    /// Iceberg Java does, so that a catalog which pages only when asked pages from the start.
    async fn list_all_pages<R, E, F, Fut>(
        &self,
        listing: &str,
        call: F,
    ) -> CatalogResult<Result<Vec<R::Item>, ApiError<E>>>
    where
        R: ListingPage,
        F: Fn(ApiClient, crate::r#gen::PageToken) -> Fut,
        Fut: std::future::Future<Output = Result<crate::r#gen::Response<R>, ApiError<E>>>,
    {
        let mut items = Vec::new();
        let mut sent = HashSet::new();
        let mut token = String::new();
        loop {
            let response = match self
                .with_auth_retry(|client| call(client, crate::r#gen::PageToken(token.clone())))
                .await?
            {
                Ok(response) => response,
                Err(e) => return Ok(Err(e)),
            };
            let (page, next) = response.inner.into_page();
            items.extend(page);
            sent.insert(token);
            match next {
                None => return Ok(Ok(items)),
                Some(next) if next.is_empty() => return Ok(Ok(items)),
                Some(next) if sent.contains(&next) => {
                    return Err(CatalogError::RemoteProtocol(format!(
                        "the Iceberg REST catalog returned a page token it had already \
                         returned while listing {listing}, so the listing cannot finish"
                    )));
                }
                Some(next) => token = next,
            }
        }
    }

    // Merge the local catalog config with the [`crate::r#gen::CatalogConfig`] fetched from the REST server.
    // This only happens once, then the result is cached.
    async fn resolved_catalog_config(&self) -> CatalogResult<&CatalogConfig<'static>> {
        self.resolved_catalog_config
            .get_or_try_init(|| async {
                let catalog_config = CatalogConfig {
                    properties: Cow::Borrowed(&self.options.properties),
                    endpoints: None,
                };
                let warehouse = catalog_config.warehouse();
                let config = self
                    .with_bootstrap_auth_retry(|client| {
                        let warehouse = warehouse.clone();
                        async move { client.get_config(warehouse).await }
                    })
                    .await?
                    .map(|response| response.inner)
                    .map_err(|e| read_error(&e, format!("Failed to load config: {e}")))?;

                let mut properties = config
                    .defaults
                    .into_iter()
                    .filter(|(key, _)| key != REST_CATALOG_PROP_URI)
                    .collect::<HashMap<_, _>>();
                properties.extend(self.options.properties.clone());
                properties.extend(config.overrides);

                Ok::<_, CatalogError>(CatalogConfig {
                    properties: Cow::Owned(properties),
                    endpoints: config
                        .endpoints
                        .map(|endpoints| endpoints.into_iter().collect()),
                })
            })
            .await
    }

    /// Loads the table with vended credentials, as the access session of a read does, so that
    /// resolving a table and beginning its access session make one catalog request. A catalog
    /// that does not vend credentials for the table is asked again without.
    async fn get_table_status(
        &self,
        database: &Namespace,
        table: &str,
        load: TableLoad,
    ) -> CatalogResult<TableStatus> {
        let result = match self
            .load_table_result(
                database,
                table,
                Some(REST_ACCESS_DELEGATION_VENDED_CREDENTIALS),
                load,
            )
            .await
        {
            Ok(result) => result,
            Err(e @ CatalogError::NotFound(..)) => return Err(e),
            Err(e) => {
                log::debug!("loading {table} without vended credentials after: {e}");
                self.load_table_result(database, table, None, load).await?
            }
        };
        let for_commit = matches!(load, TableLoad::Commit);
        self.table_statuses
            .get(&self.name, database, table, &result, for_commit)
    }

    /// The keys of a table's held state, with and without vended credentials.
    fn table_state_keys(&self, namespace: &str, table: &str) -> [TableKey; 2] {
        [None, Some(REST_ACCESS_DELEGATION_VENDED_CREDENTIALS)].map(|data_access| TableKey {
            namespace: namespace.to_string(),
            table: table.to_string(),
            data_access: data_access.map(ToOwned::to_owned),
        })
    }

    /// Drops the held state of a table that was created, replaced or dropped.
    async fn forget_table_state(&self, database: &Namespace, table: &str) -> CatalogResult<()> {
        let namespace = self
            .resolved_catalog_config()
            .await?
            .namespace_string(database)?;
        for key in &self.table_state_keys(&namespace, table) {
            self.table_states.invalidate(key);
        }
        Ok(())
    }

    /// Loads a table through the held table state (see [`TableStates`]), so that queries within
    /// the staleness window make no catalog request; a load for a commit always asks the
    /// catalog, conditionally on the held state.
    async fn load_table_result(
        &self,
        database: &Namespace,
        table: &str,
        access_delegation: Option<&str>,
        load: TableLoad,
    ) -> CatalogResult<Arc<crate::r#gen::LoadTableResult>> {
        let catalog_config = self.resolved_catalog_config().await?;
        let key = TableKey {
            namespace: catalog_config.namespace_string(database)?,
            table: table.to_string(),
            data_access: access_delegation.map(ToOwned::to_owned),
        };
        let cached = match load {
            TableLoad::Read => self.table_states.fresh(&key, None),
            TableLoad::Snapshot(id) => self.table_states.fresh(&key, Some(id)),
            TableLoad::Commit => None,
        };
        if let Some(result) = cached {
            return Ok(result);
        }
        let endpoint = Arc::new(self.endpoint(catalog_config)?);
        let prefix = catalog_config.prefix();
        let request = key.clone();
        let display = format!(
            "{}.{}",
            quote_namespace_if_needed(database),
            quote_name_if_needed(table)
        );
        let metadata_files = self.options.metadata_files.clone();
        let fetch = move |etag: Option<String>| {
            let endpoint = Arc::clone(&endpoint);
            let prefix = prefix.clone();
            let request = request.clone();
            let display = display.clone();
            let metadata_files = metadata_files.clone();
            async move { fetch_table(&endpoint, prefix, request, etag, display, metadata_files).await }
        };
        match load {
            TableLoad::Read => self.table_states.get(key, fetch).await,
            TableLoad::Snapshot(id) => {
                self.table_states
                    .get_for_snapshot(key, Some(id), fetch)
                    .await
            }
            TableLoad::Commit => self.table_states.current(key, fetch).await,
        }
    }

    fn normalize_scan_planning_mode(value: &str) -> CatalogResult<String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "client" => Ok("client".to_string()),
            "server" => Ok("server".to_string()),
            other => Err(CatalogError::InvalidArgument(format!(
                "Invalid Iceberg REST {REST_TABLE_SCAN_PLANNING_MODE_KEY}: {other}"
            ))),
        }
    }

    fn effective_scan_planning_mode(
        table_config: Option<&HashMap<String, String>>,
        catalog_config: &CatalogConfig<'_>,
    ) -> CatalogResult<Option<String>> {
        table_config
            .and_then(|config| config.get(REST_TABLE_SCAN_PLANNING_MODE_KEY))
            .or_else(|| {
                catalog_config
                    .properties
                    .get(REST_TABLE_SCAN_PLANNING_MODE_KEY)
            })
            .map(|value| Self::normalize_scan_planning_mode(value))
            .transpose()
    }

    fn remote_signing_enabled(
        table_config: Option<&HashMap<String, String>>,
        catalog_config: &CatalogConfig<'_>,
    ) -> bool {
        table_config
            .and_then(|config| config.get(REST_REMOTE_SIGNING_ENABLED_KEY))
            .or_else(|| {
                catalog_config
                    .properties
                    .get(REST_REMOTE_SIGNING_ENABLED_KEY)
            })
            .map(|value| value.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
    }

    fn hash_string_map<'a>(
        entries: impl IntoIterator<Item = (&'a String, &'a String)>,
        hasher: &mut impl Hasher,
    ) {
        let mut entries = entries.into_iter().collect::<Vec<_>>();
        entries.sort_by_key(|(key, _)| *key);
        for (key, value) in entries {
            key.hash(hasher);
            value.hash(hasher);
        }
    }

    fn rest_table_session_fingerprint(
        catalog: &str,
        database: &Namespace,
        table: &str,
        scan_planning_mode: Option<&str>,
        remote_signing_enabled: bool,
        result: &crate::r#gen::LoadTableResult,
    ) -> String {
        let mut hasher = DefaultHasher::new();
        catalog.hash(&mut hasher);
        let namespace: Vec<String> = database.clone().into();
        namespace.hash(&mut hasher);
        table.hash(&mut hasher);
        result.metadata_location.hash(&mut hasher);
        result.metadata.table_uuid.hash(&mut hasher);
        scan_planning_mode.hash(&mut hasher);
        remote_signing_enabled.hash(&mut hasher);
        if let Some(config) = result.config.as_ref() {
            Self::hash_string_map(config.iter(), &mut hasher);
        }
        if let Some(credentials) = result.storage_credentials.as_ref() {
            let mut summaries = credentials
                .iter()
                .map(|credential| {
                    let mut credential_hasher = DefaultHasher::new();
                    credential.prefix.hash(&mut credential_hasher);
                    Self::hash_string_map(credential.config.iter(), &mut credential_hasher);
                    (credential.prefix.as_str(), credential_hasher.finish())
                })
                .collect::<Vec<_>>();
            summaries.sort_by_key(|(prefix, _)| *prefix);
            summaries.hash(&mut hasher);
        }
        format!("iceberg-rest:{:016x}", hasher.finish())
    }

    fn rest_table_session_ref(
        catalog: &str,
        database: &Namespace,
        table: &str,
        catalog_config: &CatalogConfig<'_>,
        result: &crate::r#gen::LoadTableResult,
        use_vended_credentials: bool,
    ) -> CatalogResult<IcebergRestTableSessionRef> {
        let config = result.config.as_ref();
        let credentials = result.storage_credentials.as_deref();
        let scan_planning_mode = Self::effective_scan_planning_mode(config, catalog_config)?;
        let remote_signing_enabled = Self::remote_signing_enabled(config, catalog_config);
        let fingerprint = Self::rest_table_session_fingerprint(
            catalog,
            database,
            table,
            scan_planning_mode.as_deref(),
            remote_signing_enabled,
            result,
        );
        let display = format!(
            "{}.{}",
            quote_namespace_if_needed(database),
            quote_name_if_needed(table)
        );
        Ok(IcebergRestTableSessionRef {
            fingerprint,
            scan_planning_mode,
            storage_credential_count: credentials
                .map(|credentials| credentials.len())
                .unwrap_or(0),
            remote_signing_enabled,
            vended_credentials: VendedStorageCredentials::new(
                use_vended_credentials
                    .then(|| vended::vended_credentials(result, &display))
                    .flatten(),
            ),
        })
    }

    /// Converts an Iceberg REST API table load result into a catalog `TableStatus`.
    pub(crate) fn load_table_result_to_status(
        catalog: &str,
        database: &Namespace,
        table: &str,
        result: &crate::r#gen::LoadTableResult,
    ) -> CatalogResult<TableStatus> {
        Self::table_status(catalog, database, table, result, false)
    }

    pub(crate) fn table_status(
        catalog: &str,
        database: &Namespace,
        table: &str,
        result: &crate::r#gen::LoadTableResult,
        for_commit: bool,
    ) -> CatalogResult<TableStatus> {
        log::trace!(
            "Iceberg REST table load result: catalog={}, database={:?}, table={}, metadata.location={:?}, metadata-location={:?}",
            catalog,
            database,
            table,
            result.metadata.location,
            result.metadata_location,
        );
        // Table-specific config and storage credentials are access-session state, not
        // display table properties.
        let crate::r#gen::TableMetadata {
            format_version,
            table_uuid,
            location,
            last_updated_ms,
            next_row_id,
            properties,
            schemas,
            current_schema_id,
            last_column_id,
            partition_specs,
            default_spec_id,
            last_partition_id,
            sort_orders,
            default_sort_order_id,
            encryption_keys: _,
            snapshots: _,
            refs: _,
            current_snapshot_id,
            last_sequence_number,
            snapshot_log: _,
            metadata_log: _,
            statistics,
            partition_statistics,
        } = result.metadata.as_ref();

        let current_schema =
            find_by_id_or_last(schemas.as_ref(), *current_schema_id, |s| s.schema_id);
        let default_partition_spec =
            find_by_id_or_last(partition_specs.as_ref(), *default_spec_id, |s| s.spec_id);

        let partition_field_ids: std::collections::HashSet<i32> = default_partition_spec
            .map(|spec| spec.fields.iter().map(|f| f.source_id).collect())
            .unwrap_or_default();

        let bucket_field_ids: std::collections::HashSet<i32> = default_partition_spec
            .map(|spec| {
                spec.fields
                    .iter()
                    .filter(|f| f.transform.0.trim().to_lowercase().starts_with("bucket"))
                    .map(|f| f.source_id)
                    .collect()
            })
            .unwrap_or_default();

        let partition_by = match (current_schema, default_partition_spec) {
            (Some(schema), Some(spec)) => {
                let schema = lakeserve_iceberg::spec::Schema::try_from(schema.clone())?;
                let mut fields = Vec::with_capacity(spec.fields.len());
                for field in &spec.fields {
                    let transform = field.transform.0.parse().map_err(CatalogError::External)?;
                    if transform == lakeserve_iceberg::Transform::Void {
                        continue;
                    }
                    let source_column = schema
                        .name_by_field_id(field.source_id)
                        .ok_or_else(|| {
                            CatalogError::External(format!(
                                "Partition field source id {} not found in schema",
                                field.source_id
                            ))
                        })?
                        .to_string();
                    fields.push(
                        catalog_partition_field_from_iceberg(source_column, transform)
                            .map_err(CatalogError::External)?,
                    );
                }
                fields
            }
            _ => Vec::new(),
        };

        let columns = if let Some(schema) = current_schema {
            let mut cols = Vec::new();
            for field in &schema.fields {
                let iceberg_type =
                    lakeserve_iceberg::spec::types::Type::try_from(field.r#type.as_ref().clone())?;
                let data_type = iceberg_type_to_arrow(&iceberg_type).map_err(|e| {
                    CatalogError::External(format!(
                        "Failed to convert Iceberg type to Arrow type for field '{}': {e}",
                        field.name
                    ))
                })?;
                let field_id = field.id;
                cols.push(TableColumnStatus {
                    name: field.name.clone(),
                    data_type,
                    type_metadata: Default::default(),
                    nullable: !field.required,
                    comment: field.doc.clone(),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: partition_field_ids.contains(&field_id),
                    is_bucket: bucket_field_ids.contains(&field_id),
                    is_cluster: false,
                });
            }
            cols
        } else {
            Vec::new()
        };

        let default_sort_order =
            find_by_id_or_last(sort_orders.as_ref(), *default_sort_order_id, |o| {
                Some(o.order_id)
            });

        let sort_by: Vec<CatalogTableSort> = default_sort_order
            .map(|order| {
                order
                    .fields
                    .iter()
                    .filter_map(|sort_field| {
                        let field_id = sort_field.source_id;
                        current_schema.and_then(|schema| {
                            schema
                                .fields
                                .iter()
                                .find(|f| f.id == field_id)
                                .map(|field| {
                                    let ascending = match *sort_field.direction {
                                        crate::r#gen::SortDirection::Asc => true,
                                        crate::r#gen::SortDirection::Desc => false,
                                    };
                                    let nulls_first = matches!(
                                        *sort_field.null_order,
                                        crate::r#gen::NullOrder::NullsFirst
                                    );
                                    CatalogTableSort {
                                        column: field.name.clone(),
                                        ascending,
                                        nulls_first,
                                    }
                                })
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();

        let constraints = current_schema
            .and_then(|schema| {
                schema.identifier_field_ids.as_ref().and_then(|ids| {
                    if ids.is_empty() {
                        None
                    } else {
                        let pk_columns: Vec<String> = ids
                            .iter()
                            .filter_map(|id| {
                                schema
                                    .fields
                                    .iter()
                                    .find(|f| f.id == *id)
                                    .map(|f| f.name.clone())
                            })
                            .collect();
                        // A key of an identifier field that is not a top-level column (a
                        // field of a struct) is not a key of the columns alone.
                        if pk_columns.len() != ids.len() {
                            None
                        } else {
                            Some(vec![CatalogTableConstraint::PrimaryKey {
                                name: None,
                                columns: pk_columns,
                            }])
                        }
                    }
                })
            })
            .unwrap_or_default();

        let mut properties: HashMap<String, String> = properties
            .iter()
            .flatten()
            .filter(|(k, _)| !lakeserve_iceberg::producer::is_checkpoint_property(k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        let comment = get_property(&properties, "comment");

        if let Some(metadata_location) = &result.metadata_location {
            properties.insert(METADATA_LOCATION_KEY.to_string(), metadata_location.clone());
        }
        properties.insert(
            "metadata.format-version".to_string(),
            format_version.to_string(),
        );
        properties.insert("metadata.table-uuid".to_string(), table_uuid.clone());

        if let Some(v) = last_updated_ms {
            properties.insert("metadata.last-updated-ms".to_string(), v.to_string());
        }
        if let Some(v) = next_row_id {
            properties.insert("metadata.next-row-id".to_string(), v.to_string());
        }
        if let Some(v) = current_schema_id {
            properties.insert("metadata.current-schema-id".to_string(), v.to_string());
        }
        if let Some(v) = last_column_id {
            properties.insert("metadata.last-column-id".to_string(), v.to_string());
        }
        if let Some(v) = default_spec_id {
            properties.insert("metadata.default-spec-id".to_string(), v.to_string());
        }
        if let Some(v) = last_partition_id {
            properties.insert("metadata.last-partition-id".to_string(), v.to_string());
        }
        if let Some(v) = default_sort_order_id {
            properties.insert("metadata.default-sort-order-id".to_string(), v.to_string());
        }
        if let Some(v) = current_snapshot_id {
            properties.insert("metadata.current-snapshot-id".to_string(), v.to_string());
        }
        if let Some(v) = last_sequence_number {
            properties.insert("metadata.last-sequence-number".to_string(), v.to_string());
        }
        // Statistics are display properties. Writes read them from the versioned
        // metadata and must not carry every historical file through the plan.
        if for_commit {
            // A table can also have a stored property with one of these names.
            properties.remove("metadata.statistics");
            properties.remove("metadata.partition-statistics");
        } else {
            if let Some(v) = statistics {
                properties.insert(
                    "metadata.statistics".to_string(),
                    serde_json::to_string(&v).unwrap_or_default(),
                );
            }
            if let Some(v) = partition_statistics {
                properties.insert(
                    "metadata.partition-statistics".to_string(),
                    serde_json::to_string(&v).unwrap_or_default(),
                );
            }
        }

        let properties: Vec<_> = properties.into_iter().collect();

        Ok(TableStatus {
            catalog: Some(catalog.to_string()),
            database: database.clone().into(),
            name: table.to_string(),
            kind: TableKind::Table {
                columns,
                comment,
                constraints,
                location: location.clone(),
                format: "iceberg".to_string(),
                partition_by,
                sort_by,
                bucket_by: None,
                properties,
                is_external: true,
            },
        })
    }

    fn load_view_result_to_status(
        catalog: &str,
        database: &Namespace,
        view: &str,
        result: crate::r#gen::LoadViewResult,
    ) -> CatalogResult<TableStatus> {
        let crate::r#gen::ViewMetadata {
            view_uuid,
            format_version,
            location,
            current_version_id,
            versions,
            version_log: _,
            schemas,
            properties,
        } = *result.metadata;

        let current_version = versions.iter().find(|v| v.version_id == current_version_id);

        let current_schema = if let Some(version) = current_version {
            schemas
                .iter()
                .find(|s| s.schema_id == Some(version.schema_id))
        } else {
            schemas.last()
        };

        let columns = if let Some(schema) = current_schema {
            let mut cols = Vec::new();
            for field in &schema.fields {
                let iceberg_type =
                    lakeserve_iceberg::spec::types::Type::try_from(field.r#type.as_ref().clone())?;
                let data_type = iceberg_type_to_arrow(&iceberg_type).map_err(|e| {
                    CatalogError::External(format!(
                        "Failed to convert Iceberg type to Arrow type for field '{}': {e}",
                        field.name
                    ))
                })?;
                cols.push(TableColumnStatus {
                    name: field.name.clone(),
                    data_type,
                    type_metadata: Default::default(),
                    nullable: !field.required,
                    comment: field.doc.clone(),
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                });
            }
            cols
        } else {
            Vec::new()
        };

        let definition = current_version
            .and_then(|v| {
                v.representations
                    .iter()
                    .find(|r| match r {
                        crate::r#gen::ViewRepresentation::SqlViewRepresentation(r) => {
                            r.dialect.trim().to_lowercase() == "spark"
                        }
                    })
                    .or_else(|| v.representations.last())
            })
            .map(|r| match r {
                crate::r#gen::ViewRepresentation::SqlViewRepresentation(r) => r.sql.clone(),
            })
            .unwrap_or_default();

        let mut properties: HashMap<String, String> = properties.unwrap_or_default();

        let comment = get_property(&properties, "comment");

        properties.insert(METADATA_LOCATION_KEY.to_string(), result.metadata_location);
        properties.insert("metadata.view-uuid".to_string(), view_uuid);
        properties.insert(
            "metadata.format-version".to_string(),
            format_version.to_string(),
        );
        properties.insert("metadata.location".to_string(), location);
        properties.insert(
            "metadata.current-version-id".to_string(),
            current_version_id.to_string(),
        );

        let mut properties: Vec<_> = properties.into_iter().collect();
        let mut origin = ViewOrigin::take_from(&mut properties);
        // Another engine may have created the view, and may call this catalog otherwise.
        if let Some(version) = current_version
            && !version.default_namespace.0.is_empty()
        {
            let names_of = version.default_catalog.as_deref().unwrap_or(catalog);
            origin.namespace = vec![names_of.to_string()];
            origin
                .namespace
                .extend(version.default_namespace.0.iter().cloned());
        }

        Ok(TableStatus {
            catalog: Some(catalog.to_string()),
            database: database.clone().into(),
            name: view.to_string(),
            kind: TableKind::View {
                definition,
                columns,
                comment,
                properties,
                origin,
            },
        })
    }
}

#[async_trait::async_trait]
impl CatalogProvider for IcebergRestCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    /// Loads the catalog's configuration, which also loads the credentials that sign requests
    /// and opens a connection the first query reuses.
    async fn prepare(&self) -> CatalogResult<()> {
        self.resolved_catalog_config().await.map(|_| ())
    }

    fn lakehouse_capabilities(&self) -> Vec<LakehouseCapability> {
        vec![
            LakehouseCapability::TableAccessSessions,
            LakehouseCapability::IcebergRestCommit,
        ]
    }

    fn table_creation_defaults(&self) -> TableCreationDefaults {
        TableCreationDefaults {
            format: Some("iceberg".to_string()),
            assigns_location: true,
            properties: vec![],
        }
    }

    /// Lakeserve deletes a purged table's files itself, as Spark does with an Iceberg catalog,
    /// since a REST catalog need not delete them (AWS Glue rejects `purgeRequested`).
    /// S3 Tables manages its tables' files and only drops a table with them.
    fn purges_dropped_tables(&self) -> bool {
        self.manages_table_files()
    }

    async fn plan_lakehouse_create(
        &self,
        database: &Namespace,
        table: &str,
        mut request: LakehouseCreateRequest,
    ) -> CatalogResult<LakehouseCreatePlan> {
        if request.options.phase.precedes_write() && request.options.location.is_none() {
            request.options.location = Some(
                self.new_table_location(database, table, &request.options)
                    .await?,
            );
        }
        let requirement = self.create_table_metadata_requirement(&request.options)?;
        Ok(plan_lakehouse_create_from_requirement(
            self.get_name(),
            request.catalog_table,
            &request.options,
            requirement,
            &self.lakehouse_capabilities(),
        ))
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<lakeserve_catalog::provider::CreateTableMetadataRequirement> {
        use lakeserve_catalog::provider::{
            CreateTableMetadataRequirement, LakeSourceCreateMetadataMode,
        };
        if !options.format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg REST catalog cannot create '{}' tables",
                options.format
            )));
        }
        if options.columns.is_empty()
            && options.location.is_some()
            && !options.phase.precedes_write()
        {
            Ok(CreateTableMetadataRequirement::LakeSource {
                mode: LakeSourceCreateMetadataMode::CatalogCoordinated,
            })
        } else {
            Ok(CreateTableMetadataRequirement::None)
        }
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let catalog_config = self.resolved_catalog_config().await?;

        let CreateDatabaseOptions {
            if_not_exists,
            comment,
            location,
            properties,
        } = options;

        let mut props: HashMap<String, String> = properties.into_iter().collect();
        if let Some(c) = comment {
            props.insert("comment".to_string(), c);
        }
        if let Some(l) = location {
            props.insert("location".to_string(), l);
        }

        let request = crate::r#gen::CreateNamespaceRequest {
            namespace: Box::new(database.clone().into()),
            properties: if props.is_empty() { None } else { Some(props) },
        };
        let prefix = catalog_config.prefix();

        let result = self
            .with_publication_auth_retry(None, |client| {
                let prefix = prefix.clone();
                let request = request.clone();
                async move { client.create_namespace(prefix, request).await }
            })
            .await?
            .map(|response| response.inner);

        match result {
            Ok(result) => {
                let comment = result
                    .properties
                    .as_ref()
                    .and_then(|p| get_property(p, "comment"));
                let location = result
                    .properties
                    .as_ref()
                    .and_then(|p| get_property(p, "location"));
                let properties: Vec<_> =
                    result.properties.unwrap_or_default().into_iter().collect();

                Ok(DatabaseStatus {
                    catalog: self.name.clone(),
                    database: (*result.namespace).into(),
                    comment,
                    location,
                    properties,
                })
            }
            Err(e) if e.status() == Some(reqwest::StatusCode::CONFLICT) && if_not_exists => {
                self.get_database(database).await
            }
            Err(e) => Err(CatalogError::External(format!(
                "Failed to create namespace: {e}"
            ))),
        }
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        let catalog_config = self.resolved_catalog_config().await?;
        let namespace = catalog_config.namespace_string(database)?;
        let prefix = catalog_config.prefix();

        let result = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                async move { client.load_namespace_metadata(prefix, namespace).await }
            })
            .await?
            .map(|response| response.inner)
            .map_err(|e| match e {
                e if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => CatalogError::NotFound(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ),
                _ => read_error(
                    &e,
                    format!(
                        "Failed to load namespace {}: {e}",
                        quote_namespace_if_needed(database)
                    ),
                ),
            })?;

        let comment = result
            .properties
            .as_ref()
            .and_then(|p| get_property(p, "comment"));
        let location = result
            .properties
            .as_ref()
            .and_then(|p| get_property(p, "location"));
        let properties: Vec<_> = result.properties.unwrap_or_default().into_iter().collect();

        Ok(DatabaseStatus {
            catalog: self.name.clone(),
            database: (*result.namespace).into(),
            comment,
            location,
            properties,
        })
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        let catalog_config = self.resolved_catalog_config().await?;
        let parent = prefix
            .map(|namespace| catalog_config.namespace_string(namespace))
            .transpose()?;
        let request_prefix = catalog_config.prefix();

        let namespaces = self
            .list_all_pages("namespaces", |client, page_token| {
                let request_prefix = request_prefix.clone();
                let parent = parent.clone();
                async move {
                    client
                        .list_namespaces(request_prefix, Some(page_token), None, parent)
                        .await
                }
            })
            .await?
            .map_err(|e| read_error(&e, format!("Failed to list namespaces: {e}")))?;

        Ok(namespaces
            .into_iter()
            .map(|namespace| DatabaseStatus {
                catalog: self.get_name().to_string(),
                database: namespace.into(),
                comment: None,
                location: None,
                properties: Vec::new(),
            })
            .collect())
    }

    async fn alter_database(
        &self,
        database: &Namespace,
        options: AlterDatabaseOptions,
    ) -> CatalogResult<()> {
        let of = |key: &str, value| HashMap::from([(key.to_string(), value)]);
        let (updates, removals) = match options {
            AlterDatabaseOptions::SetComment {
                comment: Some(comment),
            } => (of("comment", comment), vec![]),
            AlterDatabaseOptions::SetComment { comment: None } => {
                (HashMap::new(), vec!["comment".to_string()])
            }
            AlterDatabaseOptions::SetLocation { location } => (of("location", location), vec![]),
            AlterDatabaseOptions::SetProperties { properties } => {
                (properties.into_iter().collect(), vec![])
            }
            AlterDatabaseOptions::UnsetProperties { keys } => (HashMap::new(), keys),
        };
        let request = crate::r#gen::UpdateNamespacePropertiesRequest {
            removals: (!removals.is_empty()).then_some(removals),
            updates: (!updates.is_empty()).then_some(updates),
        };
        let catalog_config = self.resolved_catalog_config().await?;
        let namespace = catalog_config.namespace_string(database)?;
        let prefix = catalog_config.prefix();
        let result = self
            .with_publication_auth_retry(None, |client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let request = request.clone();
                async move { client.update_properties(prefix, namespace, request).await }
            })
            .await?;
        match result {
            Ok(_) => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                Err(CatalogError::NotFound(
                    CatalogObject::Namespace,
                    quote_namespace_if_needed(database),
                ))
            }
            Err(e) => Err(CatalogError::External(format!(
                "Failed to change the properties of namespace {}: {e}",
                quote_namespace_if_needed(database)
            ))),
        }
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let catalog_config = self.resolved_catalog_config().await?;

        let DropDatabaseOptions { if_exists, cascade } = options;
        let prefix = catalog_config.prefix();
        let ns_string = catalog_config.namespace_string(database)?;
        let drop_namespace = || async {
            match self
                .with_publication_auth_retry(None, |client| {
                    let prefix = prefix.clone();
                    let ns_string = ns_string.clone();
                    async move { client.drop_namespace(prefix, ns_string).await }
                })
                .await?
            {
                Ok(_) => Ok(()),
                Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => Ok(()),
                Err(e) => Err(match e.status() {
                    Some(reqwest::StatusCode::NOT_FOUND) => CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    ),
                    Some(reqwest::StatusCode::CONFLICT) => {
                        CatalogError::SchemaNotEmpty(quote_namespace_if_needed(database))
                    }
                    _ => CatalogError::External(format!("Failed to drop namespace: {e}")),
                }),
            }
        };

        if cascade {
            // For CASCADE, first drop all tables and views in the namespace before dropping the namespace.
            // Each request re-reads the credential and retries once on a 401, so a token that rotates
            // partway through the cascade is recovered per request instead of leaving a partial drop.
            // Every page of the tables, and then of the views, is listed before any of them is
            // dropped, since a drop can move the remaining objects between pages.
            match self
                .list_all_pages("tables", |client, page_token| {
                    let prefix = prefix.clone();
                    let ns_string = ns_string.clone();
                    async move {
                        client
                            .list_tables(prefix, ns_string, Some(page_token), None)
                            .await
                    }
                })
                .await?
            {
                Ok(tables) => {
                    // Each table is dropped as `DROP TABLE` drops it, without purging and with
                    // its held state forgotten. A table that a concurrent drop already removed
                    // is an acceptable outcome for a cascade.
                    for identifier in tables {
                        let options = DropTableOptions {
                            if_exists: true,
                            purge: false,
                        };
                        self.drop_table(database, &identifier.name, options).await?;
                    }
                }
                // The namespace itself is already gone. Skip the optional views endpoint and
                // fall through to drop_namespace, which applies canonical if_exists handling.
                Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                    return drop_namespace().await;
                }
                Err(e) => {
                    return Err(CatalogError::External(format!(
                        "Failed to list tables while cascading namespace drop: {e}"
                    )));
                }
            }
            if !catalog_config.supports_view_endpoint(V1_LIST_VIEWS) {
                return drop_namespace().await;
            }
            match self
                .list_all_pages("views", |client, page_token| {
                    let prefix = prefix.clone();
                    let ns_string = ns_string.clone();
                    async move {
                        client
                            .list_views(prefix, ns_string, Some(page_token), None)
                            .await
                    }
                })
                .await?
            {
                Ok(views) => {
                    for identifier in views {
                        match self
                            .with_publication_auth_retry(None, |client| {
                                let prefix = prefix.clone();
                                let ns_string = ns_string.clone();
                                let name = identifier.name.clone();
                                async move { client.drop_view(prefix, ns_string, name).await }
                            })
                            .await?
                        {
                            Ok(_) => {}
                            // The view was already removed (a concurrent drop), which is
                            // an acceptable outcome for a cascade, so keep going.
                            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {}
                            Err(e) => {
                                return Err(CatalogError::External(format!(
                                    "Failed to drop view '{}' while cascading namespace drop: {e}",
                                    identifier.name
                                )));
                            }
                        }
                    }
                }
                // The namespace itself is already gone; fall through to drop_namespace,
                // which applies the canonical if_exists handling below.
                Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {}
                // The views endpoint is optional in the Iceberg REST spec, so a catalog
                // that does not implement it answers 405, 406 or 501. There are then no views
                // to cascade, so tolerate it and continue to the namespace drop. The tables
                // endpoint is mandatory, so the list_tables arm above does not tolerate these
                // statuses and such an answer there is surfaced as a genuine failure.
                Err(e) if is_unsupported_operation(&e) => {}
                Err(e) => {
                    return Err(CatalogError::External(format!(
                        "Failed to list views while cascading namespace drop: {e}"
                    )));
                }
            }
        }

        drop_namespace().await
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        if !options.format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg REST catalog cannot create '{}' tables",
                options.format
            )));
        }
        let metadata_location =
            lakeserve_common_datafusion::catalog::managed::metadata_location_value(
                options
                    .properties
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            );
        if !options.phase.precedes_write()
            && metadata_location.is_some()
            && options.publish_deadline.is_some()
        {
            lakeserve_catalog::publication::preparing();
        }
        let catalog_config = self.resolved_catalog_config().await?;

        if options.mode.ignore_if_exists()
            && let Ok(existing) = self.get_table(database, table).await
        {
            return Ok(existing);
        }
        if options.phase.precedes_write() {
            // The write commits the table together with its first snapshot.
            return Ok(planned_table_status(&self.name, database, table, options));
        }

        if let Some(metadata_location) = metadata_location {
            self.validate_glue_metadata_location(metadata_location)
                .await?;
            let request = crate::r#gen::RegisterTableRequest {
                name: table.to_string(),
                metadata_location: metadata_location.to_string(),
                overwrite: Some(false),
            };
            let prefix = catalog_config.prefix();
            let namespace = catalog_config.namespace_string(database)?;
            let result = self
                .with_publication_auth_retry(options.publish_deadline, |client| {
                    let prefix = prefix.clone();
                    let namespace = namespace.clone();
                    let request = request.clone();
                    async move { client.register_table(prefix, namespace, request).await }
                })
                .await?;
            let result = match result {
                Ok(response) => response,
                Err(error) => {
                    if Self::commit_state_is_unknown(&error) {
                        return Err(CatalogError::CommitStateUnknown(
                            format!("registration of {table} may have succeeded: {error}").into(),
                        ));
                    }
                    let status = error.status().map(|status| status.as_u16());
                    if options.publish_deadline.is_some()
                        && (Self::commit_definitely_rejected(&error)
                            || matches!(status, Some(409 | 419)))
                    {
                        lakeserve_catalog::publication::preparing_retry();
                    }
                    if status == Some(409) {
                        if options.mode.ignore_if_exists() {
                            return self.get_table_for_commit(database, table).await;
                        }
                        return Err(CatalogError::AlreadyExists(
                            CatalogObject::Table,
                            format!(
                                "{}.{}",
                                quote_namespace_if_needed(database),
                                quote_name_if_needed(table)
                            ),
                        ));
                    }
                    return Err(CatalogError::External(format!(
                        "Failed to register Iceberg table: {error}"
                    )));
                }
            };
            self.forget_table_state(database, table).await?;
            return Self::load_table_result_to_status(&self.name, database, table, &result.inner);
        }

        if options.mode.is_replace() {
            match self
                .load_table_result(database, table, None, TableLoad::Commit)
                .await
            {
                Ok(base) => return self.replace_table(database, table, &base, options).await,
                Err(CatalogError::NotFound(..)) if !options.mode.replace_requires_existing() => {}
                Err(e) => return Err(e),
            }
        }

        let publish_deadline = options.publish_deadline;
        let mut request = create_table_request(table, options)?;
        if request.location.is_none() {
            request.location = self.default_table_location(database, table).await?;
        }
        let result = self
            .send_create_table(database, &request, publish_deadline)
            .await?;
        self.forget_table_state(database, table).await?;
        Self::load_table_result_to_status(&self.name, database, table, &result)
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        self.get_table_status(database, table, TableLoad::Read)
            .await
    }

    async fn get_table_for_snapshot(
        &self,
        database: &Namespace,
        table: &str,
        snapshot_id: i64,
    ) -> CatalogResult<TableStatus> {
        self.get_table_status(database, table, TableLoad::Snapshot(snapshot_id))
            .await
    }

    async fn get_table_for_commit(
        &self,
        database: &Namespace,
        table: &str,
    ) -> CatalogResult<TableStatus> {
        self.get_table_status(database, table, TableLoad::Commit)
            .await
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let catalog_config = self.resolved_catalog_config().await?;
        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;

        let tables = self
            .list_all_pages("tables", |client, page_token| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                async move {
                    client
                        .list_tables(prefix, namespace, Some(page_token), None)
                        .await
                }
            })
            .await?
            .map_err(|e| read_error(&e, format!("Failed to list tables: {e}")))?;

        Ok(tables
            .into_iter()
            .map(|identifier| TableStatus {
                catalog: Some(self.name.clone()),
                database: (*identifier.namespace).into(),
                name: identifier.name,
                kind: TableKind::Table {
                    columns: Vec::new(),
                    comment: None,
                    constraints: Vec::new(),
                    location: None,
                    format: "iceberg".to_string(),
                    partition_by: Vec::new(),
                    sort_by: Vec::new(),
                    bucket_by: None,
                    properties: Vec::new(),
                    is_external: true,
                },
            })
            .collect())
    }

    async fn refresh_table(&self, database: &Namespace, table: &str) -> CatalogResult<()> {
        self.forget_table_state(database, table).await
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let catalog_config = self.resolved_catalog_config().await?;
        // The caller deletes a purged table's files (see `purges_dropped_tables`).
        let DropTableOptions {
            if_exists,
            purge: _,
        } = options;
        let purge = self.manages_table_files();
        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;
        let table_name = table.to_string();
        match self
            .with_publication_auth_retry(None, |client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let table_name = table_name.clone();
                async move {
                    client
                        .drop_table(prefix, namespace, table_name, Some(purge))
                        .await
                }
            })
            .await?
        {
            Ok(_) => self.forget_table_state(database, table).await,
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => {
                self.forget_table_state(database, table).await
            }
            Err(e) => Err(CatalogError::External(format!(
                "Failed to drop table '{table}': {e}"
            ))),
        }
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let config = self.resolved_catalog_config().await?;
        let prefix = config.prefix();
        let body = crate::r#gen::RenameTableRequest {
            source: Box::new(crate::r#gen::TableIdentifier {
                name: table.into(),
                namespace: Box::new(crate::r#gen::Namespace(database.clone().into())),
            }),
            destination: Box::new(crate::r#gen::TableIdentifier {
                name: destination_table.into(),
                namespace: Box::new(crate::r#gen::Namespace(destination_database.clone().into())),
            }),
        };
        self.with_publication_auth_retry(None, |client| {
            let prefix = prefix.clone();
            let body = body.clone();
            async move { client.rename_table(prefix, body).await }
        })
        .await?
        .map_err(|e| match e.status() {
            // AWS Glue answers 406: its Iceberg REST endpoint cannot rename tables.
            _ if is_unsupported_operation(&e) => {
                CatalogError::NotSupported(format!("rename table in this catalog ({e})"))
            }
            Some(reqwest::StatusCode::NOT_FOUND) => CatalogError::NotFound(
                CatalogObject::Table,
                format!(
                    "{}.{}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(table)
                ),
            ),
            Some(reqwest::StatusCode::CONFLICT) => CatalogError::AlreadyExists(
                CatalogObject::Table,
                format!(
                    "{}.{}",
                    quote_namespace_if_needed(destination_database),
                    quote_name_if_needed(destination_table)
                ),
            ),
            _ => CatalogError::External(format!("Failed to rename Iceberg table: {e}")),
        })?;
        self.forget_table_state(database, table).await?;
        self.forget_table_state(destination_database, destination_table)
            .await
    }

    /// Commits the change with requirements and updates derived from the table's current
    /// metadata, deriving them again from reloaded metadata after a conflict.
    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        if options.publish_deadline().is_some() {
            lakeserve_catalog::publication::preparing();
        }
        let mut attempts = None;
        loop {
            let result = self
                .load_table_result(database, table, None, TableLoad::Commit)
                .await?;
            let metadata = serde_json::to_vec(result.metadata.as_ref())
                .map_err(|error| CatalogError::External(error.to_string()))?;
            let metadata = lakeserve_iceberg::spec::TableMetadata::from_json(&metadata)
                .map_err(|error| CatalogError::External(error.to_string()))?;
            let attempts = match &mut attempts {
                Some(attempts) => attempts,
                None => attempts.insert(
                    CommitRetryPolicy::from_properties(&metadata.properties)
                        .map_err(CatalogError::InvalidArgument)?
                        .start(),
                ),
            };
            let (requirements, updates) =
                lakeserve_iceberg::ddl::catalog_alter_updates(&metadata, &(&options).into())?;
            if updates.is_empty() {
                return Ok(());
            }
            let status = Self::load_table_result_to_status(&self.name, database, table, &result)?;
            let mut catalog_table = vec![self.name.clone()];
            catalog_table.extend(Vec::<String>::from(database.clone()));
            catalog_table.push(table.to_string());
            let mut context = lakeserve_catalog::lakehouse::resolve_lakehouse_table_status(
                self.name.clone(),
                catalog_table,
                &status,
                lakeserve_common_datafusion::catalog::LakehouseOperation::Alter,
                &self.lakehouse_capabilities(),
            )
            .execution;
            context.publish_deadline = options.publish_deadline();
            let outcome = self
                .commit_lakehouse_table(
                    database,
                    table,
                    LakehouseCommitRequest {
                        context,
                        format: "iceberg".to_string(),
                        requirements: requirements
                            .into_iter()
                            .map(serde_json::to_value)
                            .collect::<Result<_, _>>()
                            .map_err(|error| CatalogError::External(error.to_string()))?,
                        updates: updates
                            .into_iter()
                            .map(serde_json::to_value)
                            .collect::<Result<_, _>>()
                            .map_err(|error| CatalogError::External(error.to_string()))?,
                        expected_local_metadata_location: None,
                        metadata_location_only: false,
                        payload: None,
                    },
                )
                .await;
            let conflict = match outcome {
                Ok(
                    LakehouseCommitOutcome::Committed { .. } | LakehouseCommitOutcome::Noop { .. },
                ) => {
                    return Ok(());
                }
                Ok(LakehouseCommitOutcome::StateUnknown { message }) => {
                    return Err(CatalogError::CommitStateUnknown(message.into()));
                }
                Ok(LakehouseCommitOutcome::Rejected { message }) => {
                    return Err(CatalogError::CommitRejected(message));
                }
                Ok(LakehouseCommitOutcome::RetryableConflict { message })
                | Err(CatalogError::Conflict(message)) => message,
                Err(error) => return Err(error),
            };
            if !attempts.retry().await {
                return Err(CatalogError::Conflict(format!(
                    "{conflict} (after {} attempts)",
                    attempts.failed()
                )));
            }
            log::debug!("retrying ALTER TABLE after a commit conflict: {conflict}");
        }
    }

    async fn commit_lakehouse_table(
        &self,
        database: &Namespace,
        table: &str,
        request: LakehouseCommitRequest,
    ) -> CatalogResult<LakehouseCommitOutcome> {
        if request.context.publish_deadline.is_some() {
            lakeserve_catalog::publication::preparing();
        }
        let LakehouseCommitRequest {
            context,
            format,
            metadata_location_only,
            requirements,
            updates,
            payload,
            ..
        } = request;
        if !format.eq_ignore_ascii_case("iceberg") {
            return Err(CatalogError::NotSupported(format!(
                "Iceberg REST catalog cannot commit '{format}' tables",
            )));
        }

        let unsubmitted = |error| before_publication(context.publish_deadline, error);
        let catalog_config = self.resolved_catalog_config().await.map_err(unsubmitted)?;
        let namespace = catalog_config
            .namespace_string(database)
            .map_err(unsubmitted)?;
        let requirements = requirements
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<crate::r#gen::TableRequirement>, _>>()
            .map_err(|e| {
                unsubmitted(CatalogError::External(format!(
                    "Failed to parse Iceberg REST commit requirements: {e}"
                )))
            })?;
        let updates = updates
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<Vec<crate::r#gen::TableUpdate>, _>>()
            .map_err(|e| {
                unsubmitted(CatalogError::External(format!(
                    "Failed to parse Iceberg REST commit updates: {e}"
                )))
            })?;
        let creates_table = requirements
            .iter()
            .any(|r| matches!(r, crate::r#gen::TableRequirement::AssertCreate));
        let mut request = crate::r#gen::CommitTableRequest {
            identifier: Some(Box::new(crate::r#gen::TableIdentifier {
                namespace: Box::new(database.clone().into()),
                name: table.to_string(),
            })),
            requirements,
            updates,
        };
        self.validate_glue_commit(database, table, &mut request)
            .await
            .map_err(unsubmitted)?;
        let prefix = catalog_config.prefix();
        let table_name = table.to_string();
        let response = self
            .with_publication_auth_retry(context.publish_deadline, |client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let table_name = table_name.clone();
                let request = request.clone();
                async move {
                    client
                        .update_table(prefix, namespace, table_name, request)
                        .await
                }
            })
            .await?;
        let state_keys = self.table_state_keys(&namespace, table);
        if response.is_err() {
            // The next attempt must see the catalog's current state, not the held one.
            for key in &state_keys {
                self.table_states.invalidate(key);
            }
        }
        if let Err(error) = &response
            && Self::commit_state_is_unknown(error)
        {
            return Ok(LakehouseCommitOutcome::StateUnknown {
                message: format!(
                    "Iceberg REST catalog commit for {}.{} may have succeeded: {error}. Check the table state before retrying",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(table)
                ),
            });
        }
        let response = response
            .map(|response| {
                let etag = response
                    .headers
                    .get(reqwest::header::ETAG)
                    .and_then(|value| value.to_str().ok())
                    .map(ToOwned::to_owned);
                (response.inner, etag)
            })
            .map_err(|e| match e {
                e if creates_table && e.status() == Some(reqwest::StatusCode::NOT_FOUND) => {
                    CatalogError::UnsupportedCapability(
                        "the catalog rejected atomic table creation; create an empty table explicitly before inserting".to_string(),
                    )
                }
                e if context.publish_deadline.is_some() && Self::commit_definitely_rejected(&e) => {
                    CatalogError::CommitRejected(e.to_string())
                }
                e if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => CatalogError::NotFound(
                    CatalogObject::Table,
                    format!(
                        "{}.{}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ),
                ),
                e if e.status() == Some(reqwest::StatusCode::CONFLICT) => {
                    CatalogError::Conflict(format!(
                        "Iceberg REST catalog commit conflict for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status() == Some(reqwest::StatusCode::UNAUTHORIZED) => {
                    CatalogError::Unauthorized(format!(
                        "Iceberg REST catalog commit unauthorized for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status() == Some(reqwest::StatusCode::FORBIDDEN) => {
                    CatalogError::Forbidden(format!(
                        "Iceberg REST catalog commit forbidden for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => {
                    CatalogError::RateLimited(format!(
                        "Iceberg REST catalog commit rate limited for {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(table)
                    ))
                }
                e if e.status().is_some() => CatalogError::External(format!(
                    "Failed to commit Iceberg table {}.{}: {e}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(table)
                )),
                e => CatalogError::External(format!("Failed to commit table: {e}")),
            })?;
        let (mut response, etag) = response;
        if let Some(files) = &self.options.metadata_files {
            files
                .apply(&response.metadata_location, &mut response.metadata)
                .await;
        }
        for key in &state_keys {
            hold_commit(
                &self.table_states,
                key,
                &response.metadata_location,
                &response.metadata,
                etag.clone(),
            );
        }
        let payload = match payload {
            Some(payload) => Some(payload),
            None if metadata_location_only => {
                Some(serde_json::json!({"metadata-location": response.metadata_location}))
            }
            None => Some(serde_json::to_value(response).map_err(|e| {
                CatalogError::External(format!("Failed to serialize commit response: {e}"))
            })?),
        };
        Ok(LakehouseCommitOutcome::Committed { context, payload })
    }

    async fn begin_table_access(
        &self,
        database: &Namespace,
        table: &str,
        request: BeginTableAccessRequest,
    ) -> CatalogResult<TableAccessSession> {
        let BeginTableAccessRequest {
            mut context,
            purpose: _,
        } = request;
        let catalog_config = self.resolved_catalog_config().await?;
        let mut result = self
            .load_table_result(
                database,
                table,
                Some(REST_ACCESS_DELEGATION_VENDED_CREDENTIALS),
                TableLoad::Read,
            )
            .await?;
        // Held state may be revalidated by 304s long after the catalog sent its credentials:
        // credentials about to expire are replaced by loading the table again, in full.
        let key = TableKey {
            namespace: catalog_config.namespace_string(database)?,
            table: table.to_string(),
            data_access: Some(REST_ACCESS_DELEGATION_VENDED_CREDENTIALS.to_string()),
        };
        if self.options.vended_credentials
            && vended::needs_fresh_credentials(&result, self.table_states.loaded_at(&key, &result))
        {
            self.table_states.invalidate(&key);
            result = self
                .load_table_result(
                    database,
                    table,
                    Some(REST_ACCESS_DELEGATION_VENDED_CREDENTIALS),
                    TableLoad::Read,
                )
                .await?;
        }
        // The session carries the vended credentials, which reads of the table's data use (see
        // `lakeserve_iceberg`'s `build_iceberg_scan`).
        let rest_session = Self::rest_table_session_ref(
            &self.name,
            database,
            table,
            catalog_config,
            &result,
            self.options.vended_credentials,
        )?;
        if !self.options.vended_credentials
            && rest_session.storage_credential_count > 0
            && !self
                .unused_vended_credentials_logged
                .swap(true, Ordering::Relaxed)
        {
            log::warn!(
                "Iceberg REST catalog {} vends storage credentials, which Lakeserve leaves unused and reads its tables with the server's own; set the catalog's vended_credentials = true to read with them",
                self.name
            );
        }
        if rest_session.scan_planning_mode.as_deref() == Some("server") {
            context.scan = ScanAuthority::IcebergRestServerSide;
        } else {
            context.scan = ScanAuthority::ClientLakeSource;
        }
        let reference = TableAccessSessionRef {
            fingerprint: rest_session.fingerprint.clone(),
        };
        context.access_session = Some(reference.clone());
        context.rest_session = Some(rest_session.clone());
        context.capability_fingerprint = CapabilityFingerprint(format!(
            "{}:{}",
            context.capability_fingerprint.0, rest_session.fingerprint
        ));
        let credential_scope = (rest_session.storage_credential_count > 0).then(|| {
            format!(
                "iceberg-rest:{}.{}",
                quote_namespace_if_needed(database),
                table
            )
        });
        Ok(TableAccessSession {
            reference,
            context: context.clone(),
            expires_at_ms: None,
            credential_scope,
            capability_fingerprint: context.capability_fingerprint,
        })
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let catalog_config = self.resolved_catalog_config().await?;
        if !catalog_config.supports_view_endpoint(V1_CREATE_VIEW) {
            return Err(CatalogError::NotSupported("create view".to_string()));
        }

        let CreateViewOptions {
            columns,
            definition,
            if_not_exists,
            replace,
            comment,
            properties,
            origin,
        } = options;

        if (if_not_exists || replace)
            && let Ok(existing) = self.get_view(database, view).await
        {
            if if_not_exists {
                return Ok(existing);
            }
            if replace {
                return Err(CatalogError::NotSupported(
                    "Replace view is not supported yet".to_string(),
                ));
            }
        }

        let mut fields = Vec::new();
        for col in columns.iter() {
            let CreateViewColumnOptions {
                name,
                data_type,
                type_metadata: _,
                nullable,
                comment,
            } = col;
            let field_type = column_type(name, data_type, *nullable)?;
            // Use a placeholder field id of 0; after all fields are collected,
            // `SchemaEvolver::assign_schema_field_ids` assigns unique IDs
            // including for nested struct/list/map children.
            let mut field = NestedField::new(0, name.clone(), field_type, !nullable);
            if let Some(comment) = comment {
                field = field.with_doc(comment);
            }
            fields.push(Arc::new(field));
        }

        let schema = lakeserve_iceberg::spec::Schema::builder()
            .with_fields(fields)
            .build()
            .map_err(|e| CatalogError::External(format!("Failed to build schema: {e}")))?;
        let schema = lakeserve_iceberg::SchemaEvolver::assign_schema_field_ids(&schema)
            .map_err(|e| CatalogError::External(format!("Failed to assign field ids: {e}")))?;
        let schema = crate::r#gen::Schema::try_from(schema)?;

        let sql_representation = crate::r#gen::SqlViewRepresentation {
            r#type: "sql".to_string(),
            sql: definition,
            dialect: "spark".to_string(),
        };

        let timestamp_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        // The catalog of the names is left out if it is this one, which others may call
        // otherwise.
        let (default_catalog, default_namespace) = match origin.namespace.split_first() {
            Some((catalog, namespace)) if !namespace.is_empty() => {
                let catalog = Some(catalog).filter(|catalog| **catalog != self.name);
                (catalog.cloned(), namespace.to_vec())
            }
            _ => (None, database.clone().into()),
        };
        let view_version = crate::r#gen::ViewVersion {
            version_id: 1, // FIXME: When `replace` is supported and used, this should be a new version id.
            timestamp_ms,
            schema_id: -1,
            summary: HashMap::new(),
            representations: vec![crate::r#gen::ViewRepresentation::SqlViewRepresentation(
                Box::new(sql_representation),
            )],
            default_catalog,
            default_namespace: Box::new(crate::r#gen::Namespace(default_namespace)),
        };

        let mut props = HashMap::new();
        let mut path = None;
        let mut location = None;
        for (k, v) in properties.into_iter().chain(origin.into_properties()) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                if k.eq_ignore_ascii_case("path") {
                    path = Some(trimmed.to_string());
                } else if k.eq_ignore_ascii_case("location") {
                    location = Some(trimmed.to_string());
                }
            }
            props.insert(k, v);
        }
        if let Some(c) = comment {
            props.insert("comment".to_string(), c);
        }

        if location.is_none()
            && let Some(path) = path
        {
            props.insert("location".to_string(), path.clone());
            location = Some(path);
        }
        let request = crate::r#gen::CreateViewRequest {
            name: view.to_string(),
            location,
            schema: Box::new(schema),
            view_version: Box::new(view_version),
            properties: props,
        };

        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;
        let result = self
            .with_publication_auth_retry(None, |client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let request = request.clone();
                async move { client.create_view(prefix, namespace, request).await }
            })
            .await?
            .map(|response| response.inner)
            .map_err(|e| CatalogError::External(format!("Failed to create view: {e}")))?;

        Self::load_view_result_to_status(&self.name, database, view, result)
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        let catalog_config = self.resolved_catalog_config().await?;
        let not_found = || {
            CatalogError::NotFound(
                CatalogObject::View,
                format!(
                    "{}.{}",
                    quote_namespace_if_needed(database),
                    quote_name_if_needed(view)
                ),
            )
        };
        if !catalog_config.supports_view_endpoint(V1_LOAD_VIEW) {
            return Err(not_found());
        }
        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;
        let view_name = view.to_string();
        let result = self
            .with_auth_retry(|client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let view_name = view_name.clone();
                async move { client.load_view(prefix, namespace, view_name).await }
            })
            .await?
            .map(|response| response.inner)
            .map_err(|e| match e {
                e if is_unsupported_operation(&e) => {
                    CatalogError::NotSupported("get view".to_string())
                }
                e if e.status() == Some(reqwest::StatusCode::NOT_FOUND) => not_found(),
                _ => read_error(
                    &e,
                    format!(
                        "Failed to load view {}.{}: {e}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(view)
                    ),
                ),
            })?;
        Self::load_view_result_to_status(&self.name, database, view, result)
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        let catalog_config = self.resolved_catalog_config().await?;
        if !catalog_config.supports_view_endpoint(V1_LIST_VIEWS) {
            return Ok(Vec::new());
        }
        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;

        let views = self
            .list_all_pages("views", |client, page_token| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                async move {
                    client
                        .list_views(prefix, namespace, Some(page_token), None)
                        .await
                }
            })
            .await?
            .map_err(|e| match e {
                e if matches!(e.status(), Some(reqwest::StatusCode::NOT_FOUND)) => {
                    CatalogError::NotFound(
                        CatalogObject::Namespace,
                        quote_namespace_if_needed(database),
                    )
                }
                e if is_unsupported_operation(&e) => {
                    CatalogError::NotSupported("list views".to_string())
                }
                _ => read_error(&e, format!("Failed to list views: {e}")),
            })?;
        let catalog = &self.name;
        Ok(views
            .into_iter()
            .map(|identifier| TableStatus {
                catalog: Some(catalog.clone()),
                database: (*identifier.namespace).into(),
                name: identifier.name,
                kind: TableKind::View {
                    definition: String::new(),
                    columns: Vec::new(),
                    comment: None,
                    properties: Vec::new(),
                    origin: ViewOrigin::default(),
                },
            })
            .collect())
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let catalog_config = self.resolved_catalog_config().await?;
        let DropViewOptions { if_exists } = options;
        if !catalog_config.supports_view_endpoint(V1_DELETE_VIEW) {
            return if if_exists {
                Ok(())
            } else {
                Err(CatalogError::NotFound(
                    CatalogObject::View,
                    format!(
                        "{}.{}",
                        quote_namespace_if_needed(database),
                        quote_name_if_needed(view)
                    ),
                ))
            };
        }
        let prefix = catalog_config.prefix();
        let namespace = catalog_config.namespace_string(database)?;
        let view_name = view.to_string();
        match self
            .with_publication_auth_retry(None, |client| {
                let prefix = prefix.clone();
                let namespace = namespace.clone();
                let view_name = view_name.clone();
                async move { client.drop_view(prefix, namespace, view_name).await }
            })
            .await?
        {
            Ok(_) => Ok(()),
            Err(e) if e.status() == Some(reqwest::StatusCode::NOT_FOUND) && if_exists => Ok(()),
            Err(e) => Err(CatalogError::External(format!("Failed to drop view: {e}"))),
        }
    }
}

/// One page of a catalog listing.
trait ListingPage {
    type Item;

    /// The items of the page and the token of the next page, if the catalog returned one.
    fn into_page(self) -> (Vec<Self::Item>, Option<String>);
}

impl ListingPage for crate::r#gen::ListNamespacesResponse {
    type Item = crate::r#gen::Namespace;

    fn into_page(self) -> (Vec<Self::Item>, Option<String>) {
        (
            self.namespaces.unwrap_or_default(),
            self.next_page_token.map(|token| token.0),
        )
    }
}

impl ListingPage for crate::r#gen::ListTablesResponse {
    type Item = crate::r#gen::TableIdentifier;

    fn into_page(self) -> (Vec<Self::Item>, Option<String>) {
        (
            self.identifiers.unwrap_or_default(),
            self.next_page_token.map(|token| token.0),
        )
    }
}

/// The HTTP client of every catalog request, so that a catalog that stops answering fails the
/// request instead of holding it for ever.
fn rest_http_client(
    builder: reqwest::ClientBuilder,
    request_timeout: Duration,
    gzip: bool,
) -> CatalogResult<reqwest::Client> {
    builder
        // `loadTable` answers carry the whole table metadata, which grows with every snapshot
        // and compresses well.
        .gzip(gzip)
        .connect_timeout(REST_CONNECT_TIMEOUT)
        .timeout(request_timeout)
        .build()
        .map_err(|e| {
            CatalogError::Internal(format!(
                "cannot create the HTTP client of the Iceberg REST catalog: {e}"
            ))
        })
}

/// The error of a request that only reads from the catalog: one that timed out or could not
/// connect is retryable, any other is the catalog's answer.
fn read_error<E>(error: &ApiError<E>, message: String) -> CatalogError {
    match error {
        ApiError::Request(e) if e.is_timeout() || e.is_connect() => {
            CatalogError::Unavailable(message)
        }
        _ => CatalogError::External(message),
    }
}

/// Whether the server answered that it does not support the operation.
fn is_unsupported_operation<E>(error: &ApiError<E>) -> bool {
    matches!(
        error.status(),
        Some(
            reqwest::StatusCode::METHOD_NOT_ALLOWED
                | reqwest::StatusCode::NOT_ACCEPTABLE
                | reqwest::StatusCode::NOT_IMPLEMENTED
        )
    )
}

/// Finds an item by ID, falling back to the last item if not found or no ID is provided.
fn find_by_id_or_last<T, F>(items: Option<&Vec<T>>, id: Option<i32>, get_id: F) -> Option<&T>
where
    F: Fn(&T) -> Option<i32>,
{
    items.and_then(|items| {
        if let Some(id) = id {
            items
                .iter()
                .find(|item| get_id(item) == Some(id))
                .or_else(|| items.last())
        } else {
            items.last()
        }
    })
}

fn requested_iceberg_format_version(
    properties: &[(String, String)],
) -> CatalogResult<FormatVersion> {
    let Some((_, value)) = properties.iter().find(|(key, _)| {
        matches!(
            key.trim().to_ascii_lowercase().as_str(),
            "format-version"
                | "format_version"
                | "formatversion"
                | "metadata.format-version"
                | "metadata.format_version"
                | "metadata.formatversion"
        )
    }) else {
        return Ok(FormatVersion::default());
    };

    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "v1" => Ok(FormatVersion::V1),
        "2" | "v2" => Ok(FormatVersion::V2),
        "3" | "v3" => Ok(FormatVersion::V3),
        value => Err(CatalogError::InvalidArgument(format!(
            "unsupported Iceberg format-version: {value}"
        ))),
    }
}

/// Converts table column options to Iceberg nested fields.
///
/// Ensures all fields (top-level and nested) receive sequential, unique field
/// IDs starting at 1 via `SchemaEvolver::assign_schema_field_ids`. This is
/// required because Iceberg uses field IDs for schema indexing and column
/// identity, and nested children produced by `arrow_field_to_iceberg` would
/// otherwise default to id 0 since the source `CreateTableColumnOptions` carry
/// no Iceberg field-id metadata.
/// The Iceberg type of a column of `data_type`, converted as the Arrow field it is: the storage
/// struct of a variant is Iceberg's `variant`, not a struct.
fn column_type(name: &str, data_type: &DataType, nullable: bool) -> CatalogResult<Type> {
    let field =
        arrow_field_to_iceberg(&Field::new(name, data_type.clone(), nullable)).map_err(|e| {
            CatalogError::External(format!(
                "Failed to convert Arrow type to Iceberg type for column '{name}': {e}"
            ))
        })?;
    Ok(*field.field_type)
}

fn columns_to_nested_fields(
    columns: &[CreateTableColumnOptions],
) -> CatalogResult<Vec<Arc<NestedField>>> {
    let mut fields = Vec::new();
    for col in columns.iter() {
        let CreateTableColumnOptions {
            name,
            data_type,
            type_metadata: _,
            nullable,
            comment,
            default,
            generated_always_as,
            identity,
        } = col;

        // Every other way of creating an Iceberg table rejects these too: dropping one silently
        // would have later inserts write NULL for it.
        let unsupported = [
            (default.is_some(), "column DEFAULT"),
            (generated_always_as.is_some(), "generated columns"),
            (identity.is_some(), "identity columns"),
        ];
        if let Some((_, feature)) = unsupported.iter().find(|(used, _)| *used) {
            return Err(CatalogError::NotSupported(format!(
                "{feature} in Iceberg CREATE TABLE: column '{name}'"
            )));
        }

        let field_type = column_type(name, data_type, *nullable)?;

        // Use a placeholder field id of 0; after all fields are collected,
        // `SchemaEvolver::assign_schema_field_ids` assigns unique IDs including
        // for nested struct/list/map children.
        let mut field = NestedField::new(0, name.clone(), field_type, !nullable);
        if let Some(comment) = comment {
            field = field.with_doc(comment);
        }

        fields.push(Arc::new(field));
    }

    let temp_schema = lakeserve_iceberg::spec::Schema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| CatalogError::External(format!("Failed to build schema: {e}")))?;
    let assigned = lakeserve_iceberg::SchemaEvolver::assign_schema_field_ids(&temp_schema)
        .map_err(|e| CatalogError::External(format!("Failed to assign field ids: {e}")))?;
    Ok(assigned.fields().to_vec())
}

/// The partition fields of a table: `partition_by`, then a bucket field per bucket column.
fn partition_fields(
    partition_by: &[CatalogPartitionField],
    bucket_by: Option<&CatalogTableBucketBy>,
) -> CatalogResult<Vec<CatalogPartitionField>> {
    let mut fields = partition_by.to_vec();
    if let Some(bucket_by) = bucket_by {
        let num_buckets = u32::try_from(bucket_by.num_buckets)
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| {
                CatalogError::InvalidArgument(
                    "number of buckets must be a positive integer".to_string(),
                )
            })?;
        fields.extend(
            bucket_by
                .columns
                .iter()
                .map(|column| CatalogPartitionField {
                    column: column.clone(),
                    transform: Some(PartitionTransform::Bucket(num_buckets)),
                }),
        );
    }
    Ok(fields)
}

/// Builds an Iceberg partition spec from partition fields and their field ID mappings.
fn build_partition_spec(
    partition_by: &[CatalogPartitionField],
    name_to_id: &HashMap<String, i32>,
) -> CatalogResult<Option<Box<crate::r#gen::PartitionSpec>>> {
    if partition_by.is_empty() {
        return Ok(None);
    }
    let mut builder = lakeserve_iceberg::PartitionSpec::builder();
    for field in partition_by {
        let source_id = *name_to_id.get(&field.column).ok_or_else(|| {
            CatalogError::InvalidArgument(format!(
                "partition column not found in schema: {}",
                field.column
            ))
        })?;
        builder = builder.add_field(
            source_id,
            partition_field_name(field),
            iceberg_transform_from_partition_field(field),
        );
    }
    to_rest(&builder.build()).map(Some)
}

fn build_sort_order(
    sort_by: &[CatalogTableSort],
    name_to_id: &HashMap<String, i32>,
) -> CatalogResult<Option<Box<crate::r#gen::SortOrder>>> {
    let order = sort_order(sort_by, name_to_id)?;
    if order.fields.is_empty() {
        return Ok(None);
    }
    to_rest(&order).map(Some)
}

/// Builds the write order over the source ids in `name_to_id`; it is unsorted if `sort_by` is
/// empty.
fn sort_order(
    sort_by: &[CatalogTableSort],
    name_to_id: &HashMap<String, i32>,
) -> CatalogResult<lakeserve_iceberg::spec::sort::SortOrder> {
    use lakeserve_iceberg::spec::sort::{NullOrder, SortDirection, SortField, SortOrder};

    let fields = sort_by
        .iter()
        .map(|sort| {
            let (column, transform) = parse_sort_column(&sort.column)?;
            let source_id = *name_to_id.get(&column).ok_or_else(|| {
                CatalogError::InvalidArgument(format!("sort column not found in schema: {column}"))
            })?;
            Ok(SortField {
                source_id,
                source_ids: vec![],
                transform,
                direction: if sort.ascending {
                    SortDirection::Ascending
                } else {
                    SortDirection::Descending
                },
                null_order: if sort.nulls_first {
                    NullOrder::First
                } else {
                    NullOrder::Last
                },
            })
        })
        .collect::<CatalogResult<Vec<_>>>()?;
    Ok(SortOrder {
        order_id: if fields.is_empty() { 0 } else { 1 },
        fields,
    })
}

/// Converts an Iceberg value to the REST client's representation of it.
fn to_rest<T: serde::Serialize, U: serde::de::DeserializeOwned>(value: &T) -> CatalogResult<U> {
    serde_json::to_value(value)
        .and_then(serde_json::from_value)
        .map_err(|e| CatalogError::External(format!("Failed to convert Iceberg metadata: {e}")))
}

/// Parses a catalog sort column into the Iceberg source column and transform.
///
/// The input is either a plain column name or a transform expression such as
/// `years(ts)`, `bucket(16, id)`, or `truncate(4, category)`.
fn parse_sort_column(column: &str) -> CatalogResult<(String, lakeserve_iceberg::Transform)> {
    let column = column.trim();
    let Some((function, arguments)) = parse_transform_function(column) else {
        return Ok((column.to_string(), lakeserve_iceberg::Transform::Identity));
    };

    let arguments = arguments.split(',').map(str::trim).collect::<Vec<_>>();

    match function.to_ascii_lowercase().as_str() {
        "year" | "years" => {
            parse_unary_sort_transform(function, arguments, lakeserve_iceberg::Transform::Year)
        }
        "month" | "months" => {
            parse_unary_sort_transform(function, arguments, lakeserve_iceberg::Transform::Month)
        }
        "day" | "days" => {
            parse_unary_sort_transform(function, arguments, lakeserve_iceberg::Transform::Day)
        }
        "hour" | "hours" => {
            parse_unary_sort_transform(function, arguments, lakeserve_iceberg::Transform::Hour)
        }
        "bucket" => {
            let [num_buckets_str, column] = arguments.as_slice() else {
                return Err(CatalogError::InvalidArgument(
                    "bucket sort transform expects bucket count and column".to_string(),
                ));
            };
            let num_buckets = num_buckets_str.parse::<u32>().map_err(|_| {
                CatalogError::InvalidArgument(format!(
                    "bucket count for sort transform must be a valid unsigned integer: {num_buckets_str}"
                ))
            })?;
            if num_buckets == 0 {
                return Err(CatalogError::InvalidArgument(
                    "bucket count for sort transform must be a positive integer".to_string(),
                ));
            }
            Ok((
                column.to_string(),
                lakeserve_iceberg::Transform::Bucket(num_buckets),
            ))
        }
        "truncate" => {
            let [first, second] = arguments.as_slice() else {
                return Err(CatalogError::InvalidArgument(
                    "truncate sort transform expects width and column".to_string(),
                ));
            };
            let parse_positive_u32 =
                |s: &str| -> Option<u32> { s.parse::<u32>().ok().filter(|&w| w > 0) };
            if let Some(width) = parse_positive_u32(first) {
                Ok((
                    second.to_string(),
                    lakeserve_iceberg::Transform::Truncate(width),
                ))
            } else if let Some(width) = parse_positive_u32(second) {
                Ok((
                    first.to_string(),
                    lakeserve_iceberg::Transform::Truncate(width),
                ))
            } else {
                Err(CatalogError::InvalidArgument(format!(
                    "truncate sort transform requires one argument to be a positive integer width, got: {first}, {second}"
                )))
            }
        }
        _ => Err(CatalogError::InvalidArgument(format!(
            "Unsupported sort transform function: {function}"
        ))),
    }
}

fn parse_transform_function(column: &str) -> Option<(&str, &str)> {
    let column = column.strip_suffix(')')?;
    let (function, arguments) = column.split_once('(')?;
    Some((function.trim(), arguments))
}

fn parse_unary_sort_transform(
    function: &str,
    arguments: Vec<&str>,
    transform: lakeserve_iceberg::Transform,
) -> CatalogResult<(String, lakeserve_iceberg::Transform)> {
    let [column] = arguments.as_slice() else {
        return Err(CatalogError::InvalidArgument(format!(
            "{function} sort transform expects a single column"
        )));
    };
    Ok((column.to_string(), transform))
}

/// Sends one `loadTable` request, retried once on `401 Unauthorized`, and classifies its
/// outcome for [`TableStates`].
async fn fetch_table(
    endpoint: &Endpoint,
    prefix: Option<String>,
    key: TableKey,
    etag: Option<String>,
    display: String,
    metadata_files: Option<Arc<TableMetadataFiles>>,
) -> Result<Fetched, FetchError> {
    let sent = etag.map(|etag| match etag.strip_prefix("W/") {
        Some(strong) if endpoint.strong_etags.load(Ordering::Relaxed) => strong.to_string(),
        _ => etag,
    });
    let response = endpoint
        .with_auth_retry(|client| {
            let prefix = prefix.clone();
            let key = key.clone();
            let etag = sent.clone();
            async move {
                // Branch and tag snapshots are enough here; time travel and the metadata
                // tables read the metadata file, which lists every snapshot.
                client
                    .load_table(
                        prefix,
                        key.namespace,
                        key.table,
                        key.data_access,
                        etag,
                        Some("refs".to_string()),
                    )
                    .await
            }
        })
        .await
        .map_err(FetchError::Failed)?;
    match response {
        Ok(response) => {
            let etag = response
                .headers
                .get(reqwest::header::ETAG)
                .and_then(|value| value.to_str().ok())
                .map(ToOwned::to_owned);
            if let Some(sent) = sent
                && sent.starts_with("W/")
                && etag.as_deref() == Some(sent.as_str())
                && !endpoint.strong_etags.swap(true, Ordering::Relaxed)
            {
                log::info!(
                    "{display}: the catalog ignores matching weak ETags; sending them strong"
                );
            }
            let mut result = response.inner;
            if let Some(files) = metadata_files {
                files.apply_to_result(&mut result).await;
            }
            Ok(Fetched::Loaded { result, etag })
        }
        Err(e) => {
            let status = e.status();
            let error = CatalogError::External(format!("Failed to load table {display}: {e}"));
            match status.map(|s| s.as_u16()) {
                Some(304) => Ok(Fetched::NotModified),
                Some(404) => Err(FetchError::Gone(CatalogError::NotFound(
                    CatalogObject::Table,
                    display,
                ))),
                Some(401 | 403) => Err(FetchError::Gone(error)),
                Some(429) | Some(500..=599) | None => Err(FetchError::Unavailable(error)),
                Some(_) => Err(FetchError::Failed(error)),
            }
        }
    }
}

#[expect(clippy::unwrap_used, clippy::panic)]
#[cfg(test)]
mod tests;
