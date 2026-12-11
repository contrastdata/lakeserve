//! The AWS Glue Data Catalog API (AWS JSON 1.1 over HTTPS, SigV4-signed), limited to the
//! calls an Iceberg catalog makes.

use std::collections::HashMap;
use std::time::{Duration, SystemTime};

use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::client::identity::Identity;
use lakeserve_common_datafusion::catalog::PublishDeadline;
use lakeserve_object_store::AwsCredentials;
use reqwest::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

const SERVICE: &str = "glue";
const CONTENT_TYPE_JSON: &str = "application/x-amz-json-1.1";
/// Attempts of a call that failed for a reason worth retrying (throttling, 5xx, connection).
const ATTEMPTS: u32 = 4;
const FIRST_BACKOFF: Duration = Duration::from_millis(100);

/// An error that a Glue call answered, or why the call did not complete.
#[derive(Debug, thiserror::Error)]
pub enum GlueError {
    /// Glue answered with an error type such as `EntityNotFoundException`.
    #[error("{kind}: {message}")]
    Service {
        kind: String,
        message: String,
        status: u16,
    },
    /// The request may or may not have reached Glue.
    #[error("Glue request failed: {0}")]
    Transport(String),
    /// The credentials to sign the request with could not be fetched (an instance or
    /// container credential endpoint, or an STS refresh, did not answer); nothing was sent.
    #[error("cannot get AWS credentials to sign the Glue request: {0}")]
    Credentials(String),
    /// The request cannot be signed, however often it is tried.
    #[error("cannot sign Glue request: {0}")]
    Signing(String),
    #[error("{0}")]
    CommitRejected(String),
    #[error("unexpected Glue response: {0}")]
    Response(String),
}

impl GlueError {
    pub fn kind(&self) -> Option<&str> {
        match self {
            Self::Service { kind, .. } => Some(kind),
            _ => None,
        }
    }

    pub fn is(&self, kind: &str) -> bool {
        self.kind() == Some(kind)
    }

    pub fn is_not_found(&self) -> bool {
        self.is("EntityNotFoundException")
    }

    pub fn is_already_exists(&self) -> bool {
        self.is("AlreadyExistsException")
    }

    pub fn is_concurrent_modification(&self) -> bool {
        self.is("ConcurrentModificationException")
    }

    /// Whether a mutating call may have taken effect although it reported an error.
    pub fn state_unknown(&self) -> bool {
        self.ambiguous_transient()
            || matches!(self, Self::Response(_) | Self::Service { status: 408, .. })
    }

    pub(crate) fn retryable(&self) -> bool {
        // Credentials that could not be fetched are an outage, as an unreachable Glue is:
        // the request was not sent, so it is retried and held table state outlasts it.
        matches!(self, Self::Credentials(_))
            || self.ambiguous_transient()
            || matches!(
                self.kind(),
                Some("ThrottlingException" | "ResourceNotReadyException")
            )
    }

    fn ambiguous_transient(&self) -> bool {
        matches!(
            self,
            Self::Transport(_) | Self::Service { status: 500.., .. }
        ) || matches!(
            self.kind(),
            Some("InternalServiceException" | "OperationTimeoutException")
        )
    }
}

pub type GlueResult<T> = Result<T, GlueError>;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct Database {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location_uri: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub parameters: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct Column {
    pub name: String,
    #[serde(rename = "Type")]
    pub data_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub parameters: HashMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct StorageDescriptor {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<Column>,
}

/// A table as Glue returns it; the fields an Iceberg catalog reads.
#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct Table {
    pub name: String,
    #[serde(default)]
    pub database_name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub table_type: Option<String>,
    #[serde(default)]
    pub parameters: HashMap<String, String>,
    #[serde(default)]
    pub storage_descriptor: Option<StorageDescriptor>,
    #[serde(default)]
    pub version_id: Option<String>,
}

/// What `CreateTable` and `UpdateTable` set a table to.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
#[serde(rename_all = "PascalCase")]
pub struct TableInput {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_type: Option<String>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub parameters: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub storage_descriptor: Option<StorageDescriptor>,
}

/// Where Glue calls go and whose catalog they address.
#[derive(Debug, Clone)]
pub struct GlueClientOptions {
    pub region: String,
    /// The catalog id (an AWS account id); the caller's account when `None`.
    pub catalog_id: Option<String>,
    /// The API endpoint, `https://glue.<region>.amazonaws.com` when `None`.
    pub endpoint: Option<String>,
}

/// Credentials that sign Glue requests.
#[async_trait::async_trait]
pub trait GlueCredentials: Send + Sync + std::fmt::Debug {
    async fn identity(&self) -> GlueResult<Identity>;
}

/// The process's default AWS credential chain, which the S3 object stores share.
#[derive(Debug, Default)]
pub struct DefaultGlueCredentials {
    credentials: OnceCell<AwsCredentials>,
}

#[async_trait::async_trait]
impl GlueCredentials for DefaultGlueCredentials {
    async fn identity(&self) -> GlueResult<Identity> {
        let credentials = self
            .credentials
            .get_or_try_init(|| async {
                AwsCredentials::from_default_config()
                    .await
                    .map_err(|e| GlueError::Signing(e.to_string()))?
                    .ok_or_else(|| {
                        GlueError::Signing("no AWS credential provider is configured".to_string())
                    })
            })
            .await?;
        let credentials = credentials
            .credentials()
            .await
            .map_err(|e| GlueError::Credentials(e.to_string()))?;
        Ok(credentials.into())
    }
}

#[derive(Debug)]
pub struct GlueClient {
    options: GlueClientOptions,
    endpoint: String,
    http: reqwest::Client,
    publication_http: reqwest::Client,
    credentials: std::sync::Arc<dyn GlueCredentials>,
}

impl GlueClient {
    pub fn new(
        options: GlueClientOptions,
        credentials: std::sync::Arc<dyn GlueCredentials>,
    ) -> GlueResult<Self> {
        let endpoint = options
            .endpoint
            .clone()
            .unwrap_or_else(|| format!("https://glue.{}.amazonaws.com", options.region));
        let build = |builder: reqwest::ClientBuilder| {
            builder
                .no_gzip()
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(60))
                .build()
                .map_err(|e| GlueError::Transport(e.to_string()))
        };
        let http = build(reqwest::Client::builder())?;
        let publication_http = build(
            reqwest::Client::builder()
                .pool_max_idle_per_host(0)
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none()),
        )?;
        Ok(Self {
            options,
            endpoint: endpoint.trim_end_matches('/').to_string(),
            http,
            publication_http,
            credentials,
        })
    }

    pub fn catalog_id(&self) -> Option<&str> {
        self.options.catalog_id.as_deref()
    }

    pub async fn get_database(&self, name: &str) -> GlueResult<Database> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Output {
            database: Database,
        }
        let output: Output = self
            .call(
                "GetDatabase",
                serde_json::json!({ "CatalogId": self.catalog_id(), "Name": name }),
                None,
            )
            .await?;
        Ok(output.database)
    }

    pub async fn get_databases(&self) -> GlueResult<Vec<Database>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Output {
            #[serde(default)]
            database_list: Vec<Database>,
            next_token: Option<String>,
        }
        let mut databases = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let output: Output = self
                .call(
                    "GetDatabases",
                    serde_json::json!({
                        "CatalogId": self.catalog_id(),
                        "NextToken": token,
                        "MaxResults": 100,
                    }),
                    None,
                )
                .await?;
            databases.extend(output.database_list);
            match output.next_token {
                Some(next) if !next.is_empty() => token = Some(next),
                _ => return Ok(databases),
            }
        }
    }

    pub async fn create_database(&self, input: &Database) -> GlueResult<()> {
        self.call_unit(
            "CreateDatabase",
            serde_json::json!({ "CatalogId": self.catalog_id(), "DatabaseInput": input }),
            None,
        )
        .await
    }

    pub async fn update_database(&self, name: &str, input: &Database) -> GlueResult<()> {
        self.call_unit(
            "UpdateDatabase",
            serde_json::json!({
                "CatalogId": self.catalog_id(),
                "Name": name,
                "DatabaseInput": input,
            }),
            None,
        )
        .await
    }

    pub async fn delete_database(&self, name: &str) -> GlueResult<()> {
        self.call_unit(
            "DeleteDatabase",
            serde_json::json!({ "CatalogId": self.catalog_id(), "Name": name }),
            None,
        )
        .await
    }

    pub async fn get_table(&self, database: &str, name: &str) -> GlueResult<Table> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Output {
            table: Table,
        }
        let output: Output = self
            .call(
                "GetTable",
                serde_json::json!({
                    "CatalogId": self.catalog_id(),
                    "DatabaseName": database,
                    "Name": name,
                }),
                None,
            )
            .await?;
        Ok(output.table)
    }

    pub async fn get_tables(&self, database: &str) -> GlueResult<Vec<Table>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Output {
            #[serde(default)]
            table_list: Vec<Table>,
            next_token: Option<String>,
        }
        let mut tables = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let output: Output = self
                .call(
                    "GetTables",
                    serde_json::json!({
                        "CatalogId": self.catalog_id(),
                        "DatabaseName": database,
                        "NextToken": token,
                        "MaxResults": 100,
                    }),
                    None,
                )
                .await?;
            tables.extend(output.table_list);
            match output.next_token {
                Some(next) if !next.is_empty() => token = Some(next),
                _ => return Ok(tables),
            }
        }
    }

    pub async fn create_table(
        &self,
        database: &str,
        input: &TableInput,
        publish_deadline: Option<PublishDeadline>,
    ) -> GlueResult<()> {
        self.call_unit(
            "CreateTable",
            serde_json::json!({
                "CatalogId": self.catalog_id(),
                "DatabaseName": database,
                "TableInput": input,
            }),
            publish_deadline,
        )
        .await
    }

    /// Replaces a table's definition if its version is still `version_id`; Glue answers
    /// `ConcurrentModificationException` otherwise.
    pub async fn update_table(
        &self,
        database: &str,
        input: &TableInput,
        version_id: &str,
        skip_archive: bool,
        publish_deadline: Option<PublishDeadline>,
    ) -> GlueResult<()> {
        self.call_unit(
            "UpdateTable",
            serde_json::json!({
                "CatalogId": self.catalog_id(),
                "DatabaseName": database,
                "TableInput": input,
                "VersionId": version_id,
                "SkipArchive": skip_archive,
            }),
            publish_deadline,
        )
        .await
    }

    pub async fn delete_table(&self, database: &str, name: &str) -> GlueResult<()> {
        self.call_unit(
            "DeleteTable",
            serde_json::json!({
                "CatalogId": self.catalog_id(),
                "DatabaseName": database,
                "Name": name,
            }),
            None,
        )
        .await
    }

    async fn call_unit(
        &self,
        operation: &str,
        input: serde_json::Value,
        publish_deadline: Option<PublishDeadline>,
    ) -> GlueResult<()> {
        let _: serde_json::Value = self.call(operation, input, publish_deadline).await?;
        Ok(())
    }

    /// Retries throttling and transient failures, but never resends a table commit whose
    /// outcome is unknown: the name might now belong to a different table.
    async fn call<T: DeserializeOwned>(
        &self,
        operation: &str,
        input: serde_json::Value,
        publish_deadline: Option<PublishDeadline>,
    ) -> GlueResult<T> {
        let body = without_nulls(input).to_string().into_bytes();
        let mut backoff = FIRST_BACKOFF;
        let mut attempt = 1;
        loop {
            match self.send(operation, &body, publish_deadline).await {
                Ok(bytes) => {
                    return serde_json::from_slice(if bytes.is_empty() { b"{}" } else { &bytes })
                        .map_err(|e| GlueError::Response(format!("{operation}: {e}")));
                }
                Err(error) if !operation.starts_with("Get") && error.state_unknown() => {
                    return Err(error);
                }
                Err(error) if attempt < ATTEMPTS && error.retryable() => {
                    if publish_deadline.is_some() {
                        lakeserve_catalog::publication::preparing_retry();
                    }
                    log::debug!("retrying Glue {operation} after {error}");
                    tokio::time::sleep(jitter(backoff)).await;
                    backoff *= 2;
                    attempt += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn send(
        &self,
        operation: &str,
        body: &[u8],
        publish_deadline: Option<PublishDeadline>,
    ) -> GlueResult<bytes::Bytes> {
        let http = if operation.starts_with("Get") {
            &self.http
        } else {
            &self.publication_http
        };
        let mut request = http
            .post(format!("{}/", self.endpoint))
            .header(CONTENT_TYPE, CONTENT_TYPE_JSON)
            .header("x-amz-target", format!("AWSGlue.{operation}"))
            .body(body.to_vec())
            .build()
            .map_err(|e| GlueError::Transport(e.to_string()))?;
        self.sign(&mut request).await?;
        let started = std::time::Instant::now();
        if let Some(deadline) = publish_deadline {
            deadline
                .check()
                .map_err(|e| GlueError::CommitRejected(e.to_string()))?;
            lakeserve_catalog::publication::submitting()
                .map_err(|e| GlueError::CommitRejected(e.to_string()))?;
        }
        let response = http
            .execute(request)
            .await
            .map_err(|e| GlueError::Transport(e.to_string()))?;
        let status = response.status();
        let bytes = response
            .bytes()
            .await
            .map_err(|e| GlueError::Transport(e.to_string()))?;
        log::debug!(
            "Glue {operation}: {} in {} ms",
            status.as_u16(),
            started.elapsed().as_millis()
        );
        if status.is_success() {
            return Ok(bytes);
        }
        Err(service_error(status.as_u16(), &bytes))
    }

    async fn sign(&self, request: &mut reqwest::Request) -> GlueResult<()> {
        let identity = self.credentials.identity().await?;
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.options.region)
            .name(SERVICE)
            .time(SystemTime::now())
            .settings(SigningSettings::default())
            .build()
            .map_err(|e| GlueError::Signing(e.to_string()))?
            .into();
        let headers = request
            .headers()
            .iter()
            .map(|(name, value)| {
                value
                    .to_str()
                    .map(|value| (name.as_str(), value))
                    .map_err(|_| GlueError::Signing(format!("header {name} is not valid text")))
            })
            .collect::<GlueResult<Vec<_>>>()?;
        let body = request
            .body()
            .and_then(|body| body.as_bytes())
            .unwrap_or(&[]);
        let signable = SignableRequest::new(
            request.method().as_str(),
            request.url().as_str(),
            headers.into_iter(),
            SignableBody::Bytes(body),
        )
        .map_err(|e| GlueError::Signing(e.to_string()))?;
        let (instructions, _) = sign(signable, &params)
            .map_err(|e| GlueError::Signing(e.to_string()))?
            .into_parts();
        for (name, value) in instructions.headers() {
            request.headers_mut().insert(
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|e| GlueError::Signing(e.to_string()))?,
                HeaderValue::from_str(value).map_err(|e| GlueError::Signing(e.to_string()))?,
            );
        }
        Ok(())
    }
}

/// The error a failed response describes: `__type` names it, possibly after a `#`.
fn service_error(status: u16, body: &[u8]) -> GlueError {
    #[derive(Deserialize)]
    struct Body {
        #[serde(rename = "__type")]
        kind: Option<String>,
        #[serde(alias = "Message")]
        message: Option<String>,
    }
    let parsed = serde_json::from_slice::<Body>(body).ok();
    let kind = parsed
        .as_ref()
        .and_then(|b| b.kind.as_deref())
        .map(|kind| kind.rsplit('#').next().unwrap_or(kind).to_string())
        .unwrap_or_else(|| format!("HTTP {status}"));
    let message = parsed
        .and_then(|b| b.message)
        .unwrap_or_else(|| String::from_utf8_lossy(body).chars().take(500).collect());
    GlueError::Service {
        kind,
        message,
        status,
    }
}

/// Glue rejects explicit nulls for some optional members; leave them out.
fn without_nulls(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => serde_json::Value::Object(
            map.into_iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k, without_nulls(v)))
                .collect(),
        ),
        other => other,
    }
}

fn jitter(base: Duration) -> Duration {
    base + Duration::from_millis(rand::random::<u64>() % (base.as_millis() as u64 + 1))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn service_errors_take_the_type_after_the_namespace() {
        let error = service_error(
            400,
            br#"{"__type":"com.amazonaws.glue#EntityNotFoundException","Message":"Table t not found."}"#,
        );
        assert!(error.is_not_found());
        assert_eq!(
            error.to_string(),
            "EntityNotFoundException: Table t not found."
        );
        assert!(!error.state_unknown());
    }

    #[test]
    fn server_errors_leave_the_outcome_unknown() {
        let error = service_error(503, b"busy");
        assert!(error.state_unknown());
        assert!(error.retryable());
        assert_eq!(error.kind(), Some("HTTP 503"));
    }

    #[test]
    fn nulls_are_left_out() {
        let value = without_nulls(serde_json::json!({"a": null, "b": {"c": null, "d": 1}}));
        assert_eq!(value, serde_json::json!({"b": {"d": 1}}));
    }

    #[test]
    fn table_input_serializes_as_glue_expects() {
        let input = TableInput {
            name: "t".to_string(),
            table_type: Some("EXTERNAL_TABLE".to_string()),
            parameters: HashMap::from([("table_type".to_string(), "ICEBERG".to_string())]),
            storage_descriptor: Some(StorageDescriptor {
                location: Some("s3://b/t".to_string()),
                columns: vec![Column {
                    name: "id".to_string(),
                    data_type: "bigint".to_string(),
                    ..Default::default()
                }],
            }),
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_value(&input).unwrap(),
            serde_json::json!({
                "Name": "t",
                "TableType": "EXTERNAL_TABLE",
                "Parameters": {"table_type": "ICEBERG"},
                "StorageDescriptor": {
                    "Location": "s3://b/t",
                    "Columns": [{"Name": "id", "Type": "bigint"}],
                },
            })
        );
    }
}
