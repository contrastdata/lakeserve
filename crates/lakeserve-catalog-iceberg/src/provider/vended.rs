//! The storage credentials that an Iceberg REST catalog vends with a table it loads
//! (`X-Iceberg-Access-Delegation: vended-credentials`), which reads of the table's data use
//! instead of the server's own.
//!
//! A catalog gives them as FileIO properties, in the table's `config` (as Polaris and Snowflake's
//! catalogs did before the spec had a field for them) or in `storage-credentials`, each for the
//! locations under a prefix. As Iceberg's clients do, the properties of `config` apply first and
//! those of the credential with the longest prefix of the table's location override them.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lakeserve_common::storage_credentials::{
    StorageCredentialError, StorageCredentials, canonical_store_scheme,
};
use tokio::time::Instant;

use crate::r#gen::LoadTableResult;

/// How long before they expire vended credentials are replaced: a query planned with them must
/// still be able to read its files.
const REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(5 * 60);

/// How long vended credentials that give no expiry are used after the catalog sent them. A
/// catalog that answers `If-None-Match` with 304 would otherwise keep serving the first ones.
const MAX_AGE_WITHOUT_EXPIRY: Duration = Duration::from_secs(10 * 60);

/// The properties that give when vended credentials expire, in epoch milliseconds. Azure gives
/// one per account host, under `adls.sas-token-expires-at-ms.<host>`.
const EXPIRY_KEYS: [&str; 3] = [
    "s3.session-token-expires-at-ms",
    "gcs.oauth2.token-expires-at",
    "expiration-time",
];
const ADLS_EXPIRY_PREFIX: &str = "adls.sas-token-expires-at-ms.";

/// The table's location, with its scheme as the store it names: `s3a://b/t` is `s3://b/t`.
fn store_location(location: &str) -> Option<String> {
    let (scheme, rest) = location.split_once("://")?;
    Some(format!("{}://{rest}", canonical_store_scheme(scheme)))
}

/// The FileIO properties that the catalog vended for the table in `result`, in the order they
/// apply.
fn vended_properties(result: &LoadTableResult) -> Vec<(&str, &str)> {
    let mut properties = result
        .config
        .iter()
        .flatten()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect::<Vec<_>>();
    let location = result.metadata.location.as_deref().and_then(store_location);
    let credential = result
        .storage_credentials
        .iter()
        .flatten()
        .filter(
            |credential| match (&location, store_location(&credential.prefix)) {
                (Some(location), Some(prefix)) => location.starts_with(&prefix),
                _ => credential.prefix.is_empty(),
            },
        )
        .max_by_key(|credential| credential.prefix.len());
    if let Some(credential) = credential {
        properties.extend(
            credential
                .config
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        );
    }
    properties
}

/// The storage credentials that the catalog vended for the table in `result`, for the store its
/// location names. Credentials that cannot be used, which the warning names without their
/// values, leave the read to the server's own.
pub(super) fn vended_credentials(
    result: &LoadTableResult,
    table: &str,
) -> Option<StorageCredentials> {
    match parse_vended_credentials(result) {
        Ok(credentials) => credentials,
        Err(error) => {
            log::warn!(
                "the storage credentials that the Iceberg REST catalog vended for {table} cannot be used, so it is read with the server's own: {error}"
            );
            None
        }
    }
}

fn parse_vended_credentials(
    result: &LoadTableResult,
) -> Result<Option<StorageCredentials>, StorageCredentialError> {
    let Some((scheme, _)) = result
        .metadata
        .location
        .as_deref()
        .and_then(|location| location.split_once("://"))
    else {
        return Ok(None);
    };
    StorageCredentials::from_vended(scheme, vended_properties(result))
}

/// When the vended credentials of `result` expire, in epoch milliseconds, if the catalog said.
fn expires_at_ms(result: &LoadTableResult) -> Option<i64> {
    vended_properties(result)
        .into_iter()
        .filter(|(key, _)| {
            let key = key.trim().to_ascii_lowercase();
            EXPIRY_KEYS.contains(&key.as_str()) || key.starts_with(ADLS_EXPIRY_PREFIX)
        })
        .filter_map(|(_, value)| value.trim().parse::<i64>().ok())
        .min()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Whether the credentials that `result`, sent in full by the catalog at `loaded_at`, vends are
/// to be replaced before an access uses them: they expire within [`REFRESH_BEFORE_EXPIRY`] or,
/// if the catalog gave no expiry, were sent more than [`MAX_AGE_WITHOUT_EXPIRY`] ago.
pub(super) fn needs_fresh_credentials(
    result: &LoadTableResult,
    loaded_at: Option<Instant>,
) -> bool {
    needs_fresh_credentials_at(result, loaded_at, now_ms())
}

fn needs_fresh_credentials_at(
    result: &LoadTableResult,
    loaded_at: Option<Instant>,
    now_ms: i64,
) -> bool {
    if !matches!(parse_vended_credentials(result), Ok(Some(_))) {
        return false;
    }
    match expires_at_ms(result) {
        Some(expires_at) => {
            let margin = i64::try_from(REFRESH_BEFORE_EXPIRY.as_millis()).unwrap_or(i64::MAX);
            expires_at.saturating_sub(now_ms) < margin
        }
        None => loaded_at.is_some_and(|loaded_at| loaded_at.elapsed() > MAX_AGE_WITHOUT_EXPIRY),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    fn result(value: serde_json::Value) -> LoadTableResult {
        let mut result = serde_json::json!({
            "metadata-location": "s3://bucket/warehouse/db/t/metadata/v1.metadata.json",
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789012",
                "location": "s3://bucket/warehouse/db/t",
                "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0, "fields": []}]
            }
        });
        for (key, value) in value.as_object().unwrap() {
            result[key] = value.clone();
        }
        serde_json::from_value(result).unwrap()
    }

    fn access_key(result: &LoadTableResult) -> Option<String> {
        match vended_credentials(result, "t")? {
            StorageCredentials::S3(s3) => Some(s3.access_key_id.expose().to_string()),
            _ => None,
        }
    }

    #[test]
    fn the_credential_with_the_longest_prefix_of_the_location_overrides_the_config() {
        let result = result(serde_json::json!({
            "config": {
                "s3.access-key-id": "AKIA_CONFIG",
                "s3.secret-access-key": "CONFIG",
                "client.region": "us-west-2",
                "token": "catalog-token"
            },
            "storage-credentials": [
                {"prefix": "s3://bucket/", "config": {
                    "s3.access-key-id": "AKIA_BUCKET", "s3.secret-access-key": "BUCKET"}},
                {"prefix": "s3a://bucket/warehouse/db/", "config": {
                    "s3.access-key-id": "AKIA_DB", "s3.secret-access-key": "DB",
                    "s3.session-token": "SESSION"}},
                {"prefix": "s3://bucket/warehouse/other/", "config": {
                    "s3.access-key-id": "AKIA_OTHER", "s3.secret-access-key": "OTHER"}}
            ]
        }));
        let Some(StorageCredentials::S3(s3)) = vended_credentials(&result, "t") else {
            panic!("expected S3 credentials");
        };
        assert_eq!(s3.access_key_id.expose(), "AKIA_DB");
        assert_eq!(s3.secret_access_key.expose(), "DB");
        assert_eq!(s3.session_token.unwrap().expose(), "SESSION");
        assert_eq!(s3.region.as_deref(), Some("us-west-2"));
    }

    #[test]
    fn credentials_in_the_config_alone_are_used() {
        let result = result(serde_json::json!({
            "config": {
                "s3.access-key-id": "AKIA_CONFIG",
                "s3.secret-access-key": "CONFIG",
                "s3.remote-signing-enabled": "false"
            },
            "storage-credentials": [
                {"prefix": "s3://elsewhere/", "config": {
                    "s3.access-key-id": "AKIA_ELSEWHERE", "s3.secret-access-key": "E"}}
            ]
        }));
        assert_eq!(access_key(&result).as_deref(), Some("AKIA_CONFIG"));
    }

    #[test]
    fn no_secret_or_unusable_credentials_leave_the_read_to_the_server() {
        let result_without = result(serde_json::json!({
            "config": {"client.region": "us-west-2", "s3.remote-signing-enabled": "true"}
        }));
        assert!(vended_credentials(&result_without, "t").is_none());
        let incomplete = result(serde_json::json!({
            "config": {"s3.session-token": "SESSION"}
        }));
        assert!(vended_credentials(&incomplete, "t").is_none());
        assert!(!needs_fresh_credentials(&incomplete, None));
    }

    #[test]
    fn credentials_are_replaced_before_they_expire() {
        let now = 1_800_000_000_000_i64;
        let expiring = |at: i64| {
            result(serde_json::json!({
                "storage-credentials": [{"prefix": "s3://bucket/", "config": {
                    "s3.access-key-id": "AKIA", "s3.secret-access-key": "S",
                    "s3.session-token-expires-at-ms": at.to_string()}}]
            }))
        };
        assert!(needs_fresh_credentials_at(
            &expiring(now + 60_000),
            None,
            now
        ));
        assert!(needs_fresh_credentials_at(&expiring(now - 1), None, now));
        assert!(!needs_fresh_credentials_at(
            &expiring(now + 3_600_000),
            None,
            now
        ));
        let azure = result(serde_json::json!({
            "metadata": {
                "format-version": 2,
                "table-uuid": "12345678-1234-1234-1234-123456789012",
                "location": "abfss://c@account.dfs.core.windows.net/t",
                "current-schema-id": 0,
                "schemas": [{"type": "struct", "schema-id": 0, "fields": []}]
            },
            "config": {
                "adls.sas-token.account.dfs.core.windows.net": "SAS",
                "adls.sas-token-expires-at-ms.account.dfs.core.windows.net": (now + 1_000).to_string()
            }
        }));
        assert!(needs_fresh_credentials_at(&azure, None, now));
    }

    #[tokio::test(start_paused = true)]
    async fn credentials_without_an_expiry_are_replaced_after_a_while() {
        let result = result(serde_json::json!({
            "config": {"s3.access-key-id": "AKIA", "s3.secret-access-key": "S"}
        }));
        let loaded_at = Instant::now();
        assert!(!needs_fresh_credentials(&result, Some(loaded_at)));
        tokio::time::advance(MAX_AGE_WITHOUT_EXPIRY + Duration::from_secs(1)).await;
        assert!(needs_fresh_credentials(&result, Some(loaded_at)));
        assert!(!needs_fresh_credentials(&result, None));
    }
}
