use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use educe::Educe;
use lakeserve_common::storage_credentials::StorageCredentials;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogProviderId(pub String);

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CatalogTableIdentity {
    pub table_id: Option<String>,
    pub table_uri: Option<String>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum LakehouseFormat {
    Iceberg,
    Other(String),
}

impl LakehouseFormat {
    pub fn from_format_name(format: &str) -> Self {
        if format.eq_ignore_ascii_case("iceberg") {
            Self::Iceberg
        } else {
            Self::Other(format.to_string())
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Iceberg => "iceberg",
            Self::Other(format) => format,
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum TableLifecycle {
    Managed,
    External,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum LakehouseOperation {
    #[default]
    Read,
    Write,
    Create,
    Register,
    Alter,
    Maintenance,
    WritePrecondition,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum MetadataPointerAuthority {
    #[default]
    StorageDiscovery,
    CatalogPropertyCas,
    IcebergRest,
    VersionedCatalog,
    ReadOnlyVirtual,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum CommitAuthority {
    #[default]
    Filesystem,
    IcebergMetadataLocationCas,
    IcebergRestCommit,
    VersionedCatalogCommit,
    ReadOnly,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum ScanAuthority {
    #[default]
    ClientLakeSource,
    IcebergRestServerSide,
    ProviderNative,
    ReadOnlyVirtual,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub enum CrossFormatWritePolicy {
    ReadOnly,
    NativeWriteThrough,
    ProviderMediatedWrite,
    Unsupported,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize, Default)]
pub enum LakehouseAuthority {
    #[default]
    PathManaged,
    CatalogRegistered {
        lifecycle: TableLifecycle,
        pointer: MetadataPointerAuthority,
        commit: CommitAuthority,
    },
    CatalogAuthoritative {
        lifecycle: TableLifecycle,
        pointer: MetadataPointerAuthority,
        commit: CommitAuthority,
    },
    ReadOnlyVirtualized {
        source_format: LakehouseFormat,
        exposed_format: LakehouseFormat,
        write_policy: CrossFormatWritePolicy,
    },
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct LakehouseStatusHints {
    pub lifecycle: TableLifecycle,
    pub format: LakehouseFormat,
    pub location: Option<String>,
    pub display_properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct TableAccessSessionRef {
    pub fingerprint: String,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct IcebergRestTableSessionRef {
    pub fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_planning_mode: Option<String>,
    #[serde(default)]
    pub storage_credential_count: usize,
    #[serde(default)]
    pub remote_signing_enabled: bool,
    /// The storage credentials that the catalog vended for this access, which reads of the
    /// table's data use instead of the server's own. Never serialized, so they stay in the
    /// process that began the access.
    #[serde(skip)]
    pub vended_credentials: VendedStorageCredentials,
}

/// Storage credentials that a catalog vended for one access to a table.
///
/// They are secrets of the operation, not part of what identifies it: every value compares
/// equal and hashes alike, as the session's fingerprint already covers what the catalog vended,
/// and `Debug` names no setting.
#[derive(Clone, Default)]
pub struct VendedStorageCredentials(Option<Arc<StorageCredentials>>);

impl VendedStorageCredentials {
    pub fn new(credentials: Option<StorageCredentials>) -> Self {
        Self(credentials.map(Arc::new))
    }

    pub fn get(&self) -> Option<&StorageCredentials> {
        self.0.as_deref()
    }
}

impl fmt::Debug for VendedStorageCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.get() {
            Some(credentials) => write!(f, "VendedStorageCredentials({})", credentials.options()),
            None => f.write_str("VendedStorageCredentials(None)"),
        }
    }
}

impl PartialEq for VendedStorageCredentials {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for VendedStorageCredentials {}

impl Hash for VendedStorageCredentials {
    fn hash<H: Hasher>(&self, _state: &mut H) {}
}

impl PartialOrd for VendedStorageCredentials {
    fn partial_cmp(&self, _other: &Self) -> Option<Ordering> {
        Some(Ordering::Equal)
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CapabilityFingerprint(pub String);

/// A table's ID, which a replacement does not keep, and the ID of its current schema.
pub type TableSchemaVersion = (uuid::Uuid, i32);

/// The last instant a writer's uploaded files may be submitted for publication (Unix millis).
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PublishDeadline(i64);

impl PublishDeadline {
    pub const MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);

    pub fn start() -> Self {
        Self(Utc::now().timestamp_millis() + Self::MAX_AGE.as_millis() as i64)
    }

    pub const fn from_unix_millis(millis: i64) -> Self {
        Self(millis)
    }

    pub const fn as_unix_millis(self) -> i64 {
        self.0
    }

    pub fn check(self) -> datafusion_common::Result<()> {
        if Utc::now().timestamp_millis() >= self.0 {
            return datafusion_common::exec_err!("Iceberg publish deadline exceeded");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, Educe, Serialize, Deserialize)]
#[educe(PartialEq, Hash, PartialOrd)]
pub struct LakehouseExecutionContext {
    pub catalog_provider_id: CatalogProviderId,
    pub catalog_table: Vec<String>,
    pub table_identity: CatalogTableIdentity,
    pub operation: LakehouseOperation,
    pub format: LakehouseFormat,
    pub authority: LakehouseAuthority,
    pub pointer: MetadataPointerAuthority,
    pub commit: CommitAuthority,
    pub scan: ScanAuthority,
    pub access_session: Option<TableAccessSessionRef>,
    pub rest_session: Option<IcebergRestTableSessionRef>,
    pub capability_fingerprint: CapabilityFingerprint,
    #[serde(skip)]
    pub schema_version: Option<TableSchemaVersion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[educe(PartialEq(ignore), Hash(ignore), PartialOrd(ignore))]
    pub publish_deadline: Option<PublishDeadline>,
}

/// Stable catalog/table binding captured in a logical plan.
///
/// Operation-scoped access and REST sessions are intentionally excluded and
/// must be reacquired immediately before execution.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct LakehouseTableBinding {
    pub catalog_provider_id: CatalogProviderId,
    pub catalog_table: Vec<String>,
    pub table_identity: CatalogTableIdentity,
    pub operation: LakehouseOperation,
    pub format: LakehouseFormat,
    pub authority: LakehouseAuthority,
    pub pointer: MetadataPointerAuthority,
    pub commit: CommitAuthority,
    pub scan: ScanAuthority,
    pub capability_fingerprint: CapabilityFingerprint,
}

impl LakehouseTableBinding {
    pub fn from_execution(context: &LakehouseExecutionContext) -> Self {
        Self {
            catalog_provider_id: context.catalog_provider_id.clone(),
            catalog_table: context.catalog_table.clone(),
            table_identity: context.table_identity.clone(),
            operation: context.operation,
            format: context.format.clone(),
            authority: context.authority.clone(),
            pointer: context.pointer,
            commit: context.commit,
            scan: context.scan,
            capability_fingerprint: context.capability_fingerprint.clone(),
        }
    }

    pub fn matches_execution(&self, context: &LakehouseExecutionContext) -> bool {
        self == &Self::from_execution(context)
    }

    /// Matches a context returned by an operation-scoped access session.
    ///
    /// Access acquisition may specialize scan routing and extend the capability
    /// fingerprint with session state. The remaining fields must still match the
    /// stable table binding captured before access was acquired.
    pub fn matches_access_context(&self, context: &LakehouseExecutionContext) -> bool {
        let mut access_binding = Self::from_execution(context);
        access_binding.scan = self.scan;
        access_binding.capability_fingerprint = self.capability_fingerprint.clone();
        self == &access_binding
    }
}

impl LakehouseExecutionContext {
    /// Whether the table's storage is read with credentials issued to the caller's session.
    pub fn has_session_credentials(&self) -> bool {
        self.rest_session.as_ref().is_some_and(|session| {
            session.storage_credential_count > 0 || session.vended_credentials.get().is_some()
        })
    }

    pub fn catalog_table_context(
        catalog_provider_id: CatalogProviderId,
        catalog_table: Vec<String>,
        table_identity: CatalogTableIdentity,
        operation: LakehouseOperation,
        format: LakehouseFormat,
        authority: LakehouseAuthority,
        scan: ScanAuthority,
    ) -> Self {
        let (pointer, commit) = match &authority {
            LakehouseAuthority::PathManaged => (
                MetadataPointerAuthority::StorageDiscovery,
                CommitAuthority::Filesystem,
            ),
            LakehouseAuthority::CatalogRegistered {
                pointer, commit, ..
            }
            | LakehouseAuthority::CatalogAuthoritative {
                pointer, commit, ..
            } => (*pointer, *commit),
            LakehouseAuthority::ReadOnlyVirtualized { .. } => (
                MetadataPointerAuthority::ReadOnlyVirtual,
                CommitAuthority::ReadOnly,
            ),
        };
        let fingerprint = format!(
            "{}:{}:{format:?}:{authority:?}",
            catalog_provider_id.0,
            catalog_table.join(".")
        );
        Self {
            catalog_provider_id,
            catalog_table,
            table_identity,
            operation,
            format,
            authority,
            pointer,
            commit,
            scan,
            access_session: None,
            rest_session: None,
            capability_fingerprint: CapabilityFingerprint(fingerprint),
            schema_version: None,
            publish_deadline: None,
        }
    }

    pub fn catalog_table(&self) -> &[String] {
        &self.catalog_table
    }

    pub fn for_operation(&self, operation: LakehouseOperation) -> Self {
        let mut context = self.clone();
        context.operation = operation;
        context
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct LakehouseRuntimeAccess {
    pub provider_id: CatalogProviderId,
    pub capability_key: CapabilityKey,
    pub access_session_key: Option<AccessSessionKey>,
}

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct CapabilityKey(pub String);

#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Serialize, Deserialize)]
pub struct AccessSessionKey(pub String);

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn publish_deadline_survives_transport_without_becoming_context_identity() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("catalog".into()),
            vec!["table".into()],
            CatalogTableIdentity {
                table_id: None,
                table_uri: None,
            },
            LakehouseOperation::Maintenance,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::PathManaged,
            ScanAuthority::ClientLakeSource,
        );
        let legacy = serde_json::to_value(&context).unwrap();
        assert!(legacy.get("publish_deadline").is_none());
        let original: LakehouseExecutionContext = serde_json::from_value(legacy).unwrap();
        let expired = PublishDeadline::from_unix_millis(0);
        context.publish_deadline = Some(expired);
        assert_eq!(context, original);
        let decoded: LakehouseExecutionContext =
            serde_json::from_value(serde_json::to_value(&context).unwrap()).unwrap();
        assert_eq!(decoded.publish_deadline, Some(expired));
        assert!(expired.check().is_err());
        assert!(PublishDeadline::start().check().is_ok());
    }

    #[test]
    fn stable_binding_excludes_operation_scoped_sessions() {
        let mut context = LakehouseExecutionContext::catalog_table_context(
            CatalogProviderId("catalog".to_string()),
            vec![
                "catalog".to_string(),
                "default".to_string(),
                "items".to_string(),
            ],
            CatalogTableIdentity {
                table_id: Some("items-id".to_string()),
                table_uri: Some("s3://bucket/items".to_string()),
            },
            LakehouseOperation::Maintenance,
            LakehouseFormat::Iceberg,
            LakehouseAuthority::CatalogAuthoritative {
                lifecycle: TableLifecycle::External,
                pointer: MetadataPointerAuthority::IcebergRest,
                commit: CommitAuthority::IcebergRestCommit,
            },
            ScanAuthority::ClientLakeSource,
        );
        let binding = LakehouseTableBinding::from_execution(&context);

        context.access_session = Some(TableAccessSessionRef {
            fingerprint: "access".to_string(),
        });
        context.rest_session = Some(IcebergRestTableSessionRef {
            fingerprint: "rest".to_string(),
            scan_planning_mode: Some("client".to_string()),
            storage_credential_count: 1,
            remote_signing_enabled: false,
            vended_credentials: VendedStorageCredentials::default(),
        });
        assert!(binding.matches_execution(&context));

        context.scan = ScanAuthority::IcebergRestServerSide;
        context.capability_fingerprint = CapabilityFingerprint("changed".to_string());
        assert!(!binding.matches_execution(&context));
        assert!(binding.matches_access_context(&context));

        context.table_identity.table_id = Some("other-id".to_string());
        assert!(!binding.matches_access_context(&context));
    }

    #[test]
    fn iceberg_rest_session_ref_decodes_legacy_fingerprint_only_json() {
        let session: IcebergRestTableSessionRef =
            serde_json::from_str(r#"{"fingerprint":"rest-session"}"#).unwrap();

        assert_eq!(session.fingerprint, "rest-session");
        assert_eq!(session.scan_planning_mode, None);
        assert_eq!(session.storage_credential_count, 0);
        assert!(!session.remote_signing_enabled);
        assert!(session.vended_credentials.get().is_none());
    }

    #[test]
    fn vended_credentials_are_neither_serialized_nor_printed() {
        let mut options = vec![
            ("s3.access-key-id".to_string(), "AKIA_VENDED".to_string()),
            (
                "s3.secret-access-key".to_string(),
                "VENDED_SECRET".to_string(),
            ),
            ("s3.session-token".to_string(), "VENDED_SESSION".to_string()),
        ];
        let credentials = StorageCredentials::extract(&mut options).unwrap();
        let session = IcebergRestTableSessionRef {
            fingerprint: "rest".to_string(),
            scan_planning_mode: None,
            storage_credential_count: 1,
            remote_signing_enabled: false,
            vended_credentials: VendedStorageCredentials::new(credentials),
        };
        for text in [
            serde_json::to_string(&session).unwrap(),
            format!("{session:?}"),
        ] {
            for secret in ["AKIA_VENDED", "VENDED_SECRET", "VENDED_SESSION"] {
                assert!(!text.contains(secret), "{text}");
            }
        }
        let decoded: IcebergRestTableSessionRef =
            serde_json::from_str(&serde_json::to_string(&session).unwrap()).unwrap();
        assert!(decoded.vended_credentials.get().is_none());
        assert!(session.vended_credentials.get().is_some());
    }
}
