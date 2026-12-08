//! Storage credentials that a read gives with its options, under the names of Iceberg's FileIO
//! properties (`s3.*`, `gcs.oauth2.token`, `adls.*`), which Iceberg REST catalogs also use for the
//! credentials they vend.
//!
//! A read that gives any of them reads its table with those credentials alone: never with the
//! process's own (environment, instance profile) and never with a store that another read
//! registered. The values are secrets: they are kept in [`StorageSecret`], which neither prints
//! nor serializes them, and removed from the options before anything keeps or shows them.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use secrecy::{ExposeSecret, SecretString};

/// The prefixes of the option keys that name storage settings. A key with one of them that is
/// not understood fails the read, rather than being ignored, so that a misspelled credential
/// never falls back to the process's own.
pub const STORAGE_OPTION_PREFIXES: [&str; 5] = ["s3.", "gcs.", "adls.", "azure.", "client."];

const S3_ACCESS_KEY_ID: &str = "s3.access-key-id";
const S3_SECRET_ACCESS_KEY: &str = "s3.secret-access-key";
const S3_SESSION_TOKEN: &str = "s3.session-token";
const S3_REGION: &str = "s3.region";
const CLIENT_REGION: &str = "client.region";
const S3_ENDPOINT: &str = "s3.endpoint";
const S3_PATH_STYLE_ACCESS: &str = "s3.path-style-access";
const GCS_OAUTH2_TOKEN: &str = "gcs.oauth2.token";
const ADLS_TOKEN: &str = "adls.token";
const ADLS_SAS_TOKEN_PREFIX: &str = "adls.sas-token.";

/// Whether `key` names a storage setting, compared as Spark compares option keys: ignoring case.
pub fn is_storage_option_key(key: &str) -> bool {
    let key = key.trim();
    STORAGE_OPTION_PREFIXES.iter().any(|prefix| {
        key.get(..prefix.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
    })
}

/// A secret value: its `Debug` prints `***`, and it does not serialize.
#[derive(Clone)]
pub struct StorageSecret(SecretString);

impl StorageSecret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(SecretString::from(value.into()))
    }

    /// The secret, for the request that needs it.
    pub fn expose(&self) -> &str {
        self.0.expose_secret()
    }
}

impl fmt::Debug for StorageSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

/// Why the storage options of a read cannot be used. It names options, never their values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageCredentialError(String);

impl StorageCredentialError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for StorageCredentialError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for StorageCredentialError {}

/// Static S3 credentials: an access key, with a session token for temporary ones.
#[derive(Clone, Debug)]
pub struct S3Credentials {
    pub access_key_id: StorageSecret,
    pub secret_access_key: StorageSecret,
    pub session_token: Option<StorageSecret>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    /// Whether requests name the bucket in the path rather than the host; the store's default
    /// if not given.
    pub path_style_access: Option<bool>,
}

/// A Google Cloud Storage OAuth2 access token.
#[derive(Clone, Debug)]
pub struct GcsCredentials {
    pub token: StorageSecret,
}

/// An Azure AD bearer token, or shared access signatures by the account host they are for.
#[derive(Clone, Debug)]
pub struct AzureCredentials {
    pub token: Option<StorageSecret>,
    /// The SAS tokens by account host, such as `account.dfs.core.windows.net`, in lowercase.
    pub sas_tokens: BTreeMap<String, StorageSecret>,
}

impl AzureCredentials {
    /// The SAS token for the account at `host`, if there is one.
    pub fn sas_token(&self, host: &str) -> Option<&StorageSecret> {
        self.sas_tokens.get(&host.to_ascii_lowercase())
    }
}

/// The credentials that a read's storage options give, for one kind of store.
#[derive(Clone, Debug)]
pub enum StorageCredentials {
    S3(S3Credentials),
    Gcs(GcsCredentials),
    Azure(AzureCredentials),
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum StoreKind {
    S3,
    Gcs,
    Azure,
}

impl StoreKind {
    fn options(self) -> &'static str {
        match self {
            StoreKind::S3 => "s3.*",
            StoreKind::Gcs => "gcs.*",
            StoreKind::Azure => "adls.*",
        }
    }
}

impl StoreKind {
    /// The kind of store that `key`, a lowercase storage option, is for, if it is one that
    /// credentials are made of.
    fn of_option(key: &str) -> Option<Self> {
        match key {
            S3_ACCESS_KEY_ID | S3_SECRET_ACCESS_KEY | S3_SESSION_TOKEN | S3_REGION
            | CLIENT_REGION | S3_ENDPOINT | S3_PATH_STYLE_ACCESS => Some(StoreKind::S3),
            GCS_OAUTH2_TOKEN => Some(StoreKind::Gcs),
            ADLS_TOKEN => Some(StoreKind::Azure),
            key if key
                .strip_prefix(ADLS_SAS_TOKEN_PREFIX)
                .is_some_and(|host| !host.is_empty()) =>
            {
                Some(StoreKind::Azure)
            }
            _ => None,
        }
    }

    /// The kind of store that URLs with `scheme` name, if credentials can be given for it.
    fn of_scheme(scheme: &str) -> Option<Self> {
        match scheme.to_ascii_lowercase().as_str() {
            "s3" | "s3a" => Some(StoreKind::S3),
            "gs" => Some(StoreKind::Gcs),
            "abfs" | "abfss" => Some(StoreKind::Azure),
            _ => None,
        }
    }

    /// Whether `key`, a lowercase storage option of this kind, holds a secret.
    fn is_secret(key: &str) -> bool {
        matches!(
            key,
            S3_ACCESS_KEY_ID
                | S3_SECRET_ACCESS_KEY
                | S3_SESSION_TOKEN
                | GCS_OAUTH2_TOKEN
                | ADLS_TOKEN
        ) || key.starts_with(ADLS_SAS_TOKEN_PREFIX)
    }
}

impl StorageCredentials {
    /// The credentials that an Iceberg REST catalog vended for a table whose URL has `scheme`,
    /// from the FileIO properties it gave, later ones overriding earlier ones with the same key.
    ///
    /// Unlike a read's options, properties that credentials are not made of, or that are for
    /// another kind of store than the table's, are ignored: catalogs also give expiry times,
    /// flags such as `s3.remote-signing-enabled`, and settings of other stores. `None` if the
    /// properties hold no secret for the table's kind of store, or the scheme takes none.
    pub fn from_vended<'a>(
        scheme: &str,
        properties: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Result<Option<Self>, StorageCredentialError> {
        let Some(kind) = StoreKind::of_scheme(scheme) else {
            return Ok(None);
        };
        let mut storage = BTreeMap::<String, (String, String)>::new();
        for (key, value) in properties {
            let lower = key.trim().to_ascii_lowercase();
            if StoreKind::of_option(&lower) == Some(kind) {
                storage.insert(lower, (key.to_string(), value.to_string()));
            }
        }
        if !storage
            .iter()
            .any(|(key, (_, value))| StoreKind::is_secret(key) && !value.trim().is_empty())
        {
            return Ok(None);
        }
        Self::from_storage_options(storage)
    }

    /// Removes the storage options from `options` and returns the credentials they give, or
    /// `None` if there are none. Later options override earlier ones with the same key.
    pub fn extract(
        options: &mut Vec<(String, String)>,
    ) -> Result<Option<Self>, StorageCredentialError> {
        let mut storage = BTreeMap::<String, (String, String)>::new();
        options.retain(|(key, value)| {
            if is_storage_option_key(key) {
                storage.insert(
                    key.trim().to_ascii_lowercase(),
                    (key.clone(), value.clone()),
                );
                false
            } else {
                true
            }
        });
        Self::from_storage_options(storage)
    }

    /// The credentials that `options`, keyed by their lowercase names, give.
    fn from_storage_options(
        options: BTreeMap<String, (String, String)>,
    ) -> Result<Option<Self>, StorageCredentialError> {
        if options.is_empty() {
            return Ok(None);
        }
        let mut kinds = Vec::new();
        for (key, (original, _)) in &options {
            let Some(kind) = StoreKind::of_option(key) else {
                return Err(StorageCredentialError::new(format!(
                    "unsupported storage option '{original}'"
                )));
            };
            if !kinds.contains(&kind) {
                kinds.push(kind);
            }
        }
        kinds.sort();
        let kind = match kinds.as_slice() {
            [kind] => *kind,
            _ => {
                let names = kinds
                    .iter()
                    .map(|kind| kind.options())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(StorageCredentialError::new(format!(
                    "storage options must be for one kind of store, got {names}"
                )));
            }
        };
        // An empty value is the same as an absent one.
        let value = |key: &str| {
            options
                .get(key)
                .map(|(_, value)| value.trim())
                .filter(|value| !value.is_empty())
        };
        let secret = |key: &str| value(key).map(StorageSecret::new);
        let credentials = match kind {
            StoreKind::S3 => {
                let (Some(access_key_id), Some(secret_access_key)) =
                    (secret(S3_ACCESS_KEY_ID), secret(S3_SECRET_ACCESS_KEY))
                else {
                    return Err(StorageCredentialError::new(format!(
                        "S3 storage options need both '{S3_ACCESS_KEY_ID}' and '{S3_SECRET_ACCESS_KEY}'"
                    )));
                };
                let path_style_access = match value(S3_PATH_STYLE_ACCESS) {
                    None => None,
                    Some(value) if value.eq_ignore_ascii_case("true") => Some(true),
                    Some(value) if value.eq_ignore_ascii_case("false") => Some(false),
                    Some(_) => {
                        return Err(StorageCredentialError::new(format!(
                            "storage option '{S3_PATH_STYLE_ACCESS}' must be 'true' or 'false'"
                        )));
                    }
                };
                let endpoint = value(S3_ENDPOINT).map(str::to_string);
                if let Some(endpoint) = &endpoint {
                    validate_endpoint(endpoint)?;
                }
                StorageCredentials::S3(S3Credentials {
                    access_key_id,
                    secret_access_key,
                    session_token: secret(S3_SESSION_TOKEN),
                    region: value(S3_REGION)
                        .or_else(|| value(CLIENT_REGION))
                        .map(str::to_string),
                    endpoint,
                    path_style_access,
                })
            }
            StoreKind::Gcs => {
                let Some(token) = secret(GCS_OAUTH2_TOKEN) else {
                    return Err(StorageCredentialError::new(format!(
                        "storage option '{GCS_OAUTH2_TOKEN}' is empty"
                    )));
                };
                StorageCredentials::Gcs(GcsCredentials { token })
            }
            StoreKind::Azure => {
                let sas_tokens = options
                    .iter()
                    .filter_map(|(key, (_, value))| {
                        let host = key.strip_prefix(ADLS_SAS_TOKEN_PREFIX)?;
                        let value = value.trim();
                        (!value.is_empty()).then(|| (host.to_string(), StorageSecret::new(value)))
                    })
                    .collect::<BTreeMap<_, _>>();
                let token = secret(ADLS_TOKEN);
                if token.is_none() && sas_tokens.is_empty() {
                    return Err(StorageCredentialError::new(format!(
                        "Azure storage options need '{ADLS_TOKEN}' or '{ADLS_SAS_TOKEN_PREFIX}<account host>'"
                    )));
                }
                StorageCredentials::Azure(AzureCredentials { token, sas_tokens })
            }
        };
        Ok(Some(credentials))
    }

    /// Whether these credentials are for the stores that URLs with `scheme` name.
    pub fn supports_scheme(&self, scheme: &str) -> bool {
        let scheme = scheme.to_ascii_lowercase();
        match self {
            StorageCredentials::S3(_) => matches!(scheme.as_str(), "s3" | "s3a"),
            StorageCredentials::Gcs(_) => matches!(scheme.as_str(), "gs"),
            StorageCredentials::Azure(_) => matches!(scheme.as_str(), "abfs" | "abfss"),
        }
    }

    /// The options that give these credentials, for error messages.
    pub fn options(&self) -> &'static str {
        match self {
            StorageCredentials::S3(_) => StoreKind::S3.options(),
            StorageCredentials::Gcs(_) => StoreKind::Gcs.options(),
            StorageCredentials::Azure(_) => StoreKind::Azure.options(),
        }
    }

    /// The secret values, which errors from the store must not show.
    pub fn secrets(&self) -> Vec<&StorageSecret> {
        match self {
            StorageCredentials::S3(c) => {
                let mut secrets = vec![&c.access_key_id, &c.secret_access_key];
                secrets.extend(c.session_token.as_ref());
                secrets
            }
            StorageCredentials::Gcs(c) => vec![&c.token],
            StorageCredentials::Azure(c) => {
                let mut secrets = c.sas_tokens.values().collect::<Vec<_>>();
                secrets.extend(c.token.as_ref());
                secrets
            }
        }
    }
}

/// Rejects an endpoint that would carry credentials of its own.
fn validate_endpoint(endpoint: &str) -> Result<(), StorageCredentialError> {
    let (scheme, rest) = endpoint.split_once("://").unwrap_or(("", endpoint));
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if !matches!(scheme.to_ascii_lowercase().as_str(), "http" | "https") {
        return Err(StorageCredentialError::new(format!(
            "storage option '{S3_ENDPOINT}' must be an http or https URL"
        )));
    }
    if authority.contains('@') || rest.contains('?') {
        return Err(StorageCredentialError::new(format!(
            "storage option '{S3_ENDPOINT}' must not contain credentials or a query"
        )));
    }
    Ok(())
}

/// What separates the scheme of a table's store from the identity of the credentials that a
/// scoped URL reads it with, as in `s3+scoped-00000000000000a1://bucket/table/`.
const SCOPED_SCHEME_MARKER: &str = "+scoped-";

/// The scheme of a URL that names the store registered for one read with credentials of its
/// own, for a table whose URL has `scheme`. Nothing else serves such a URL: the registry of
/// another session, or of a worker, has no store for it and fails the read.
pub fn scoped_scheme(scheme: &str, id: u64) -> String {
    format!("{scheme}{SCOPED_SCHEME_MARKER}{id:016x}")
}

/// Whether `scheme` is that of a scoped URL.
pub fn is_scoped_scheme(scheme: &str) -> bool {
    scheme.contains(SCOPED_SCHEME_MARKER)
}

/// The scheme of the table's own URL, for a scoped scheme, or `scheme` itself.
pub fn unscoped_scheme(scheme: &str) -> &str {
    match scheme.find(SCOPED_SCHEME_MARKER) {
        Some(end) => &scheme[..end],
        None => scheme,
    }
}

/// The scheme that names the same store as `scheme`: `s3a` is `s3`, and `abfs` is `abfss`.
pub fn canonical_store_scheme(scheme: &str) -> String {
    let scheme = unscoped_scheme(scheme).to_ascii_lowercase();
    match scheme.as_str() {
        "s3a" => "s3".to_string(),
        "abfs" => "abfss".to_string(),
        _ => scheme,
    }
}

/// The store that a URL with `scheme` and `authority` names, as `scheme://authority`: the same
/// for a scoped URL and for every alias of its scheme. The authority is kept as written: S3
/// bucket names can be case-sensitive, and parsing already lowercases the hosts of `http` and
/// `https` URLs.
pub fn store_scope(scheme: &str, authority: &str) -> String {
    format!("{}://{authority}", canonical_store_scheme(scheme))
}

/// `text`, such as a request as it is logged, with the values of storage options replaced by
/// `***`. It finds the options as SQL (`'s3.secret-access-key' 'value'`,
/// `'key' = 'value'`) and debug output (`"key": "value"`, with or without escaped quotes) give
/// them.
pub fn redact_storage_options(text: &str) -> Cow<'_, str> {
    let bytes = text.as_bytes();
    let mut out: Option<String> = None;
    // The end of the text copied to `out` so far.
    let mut copied = 0;
    let mut i = 0;
    while i < bytes.len() {
        let at_boundary = i == 0 || !is_key_byte(bytes[i - 1]);
        let prefix = at_boundary
            .then(|| {
                STORAGE_OPTION_PREFIXES.iter().find(|prefix| {
                    text.get(i..i + prefix.len())
                        .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
                })
            })
            .flatten();
        let Some(prefix) = prefix else {
            i += 1;
            continue;
        };
        let mut j = i + prefix.len();
        while j < bytes.len() && is_key_byte(bytes[j]) {
            j += 1;
        }
        match find_value(bytes, j) {
            Some((start, end)) => {
                let out = out.get_or_insert_with(|| String::with_capacity(text.len()));
                out.push_str(&text[copied..start]);
                out.push_str("***");
                copied = end;
                i = end;
            }
            None => i = j,
        }
    }
    match out {
        Some(mut out) => {
            out.push_str(&text[copied..]);
            Cow::Owned(out)
        }
        None => Cow::Borrowed(text),
    }
}

fn is_key_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_')
}

/// The range of the value that follows a storage option key ending before `from`, if one does.
fn find_value(bytes: &[u8], from: usize) -> Option<(usize, usize)> {
    let mut i = from;
    // The quote that closes the key, escaped or not.
    if bytes.get(i) == Some(&b'\\') && matches!(bytes.get(i + 1), Some(b'"' | b'\'')) {
        i += 2;
    } else if matches!(bytes.get(i), Some(b'"' | b'\'' | b'`')) {
        i += 1;
    }
    let skip_space = |mut i: usize| {
        while bytes.get(i).is_some_and(|b| b.is_ascii_whitespace()) {
            i += 1;
        }
        i
    };
    i = skip_space(i);
    let mut separated = false;
    if bytes.get(i) == Some(&b'=') && bytes.get(i + 1) == Some(&b'>') {
        i += 2;
        separated = true;
    } else if matches!(bytes.get(i), Some(b'=' | b':')) {
        i += 1;
        separated = true;
    }
    i = skip_space(i);
    match (bytes.get(i), bytes.get(i + 1)) {
        (Some(b'\\'), Some(quote @ (b'"' | b'\''))) => {
            // A string within a string: it ends at the same escaped quote.
            let start = i + 2;
            let mut j = start;
            while j + 1 < bytes.len() {
                if bytes[j] == b'\\' && bytes[j + 1] == *quote {
                    return Some((start, j));
                }
                j += if bytes[j] == b'\\' { 2 } else { 1 };
            }
            Some((start, bytes.len()))
        }
        (Some(quote @ (b'"' | b'\'')), _) => {
            let quote = *quote;
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() {
                match bytes[j] {
                    b'\\' => j += 2,
                    // SQL doubles a quote within a string.
                    b if b == quote && bytes.get(j + 1) == Some(&quote) => j += 2,
                    b if b == quote => return Some((start, j)),
                    _ => j += 1,
                }
            }
            Some((start, bytes.len()))
        }
        (Some(_), _) if separated => {
            let start = i;
            let mut j = start;
            while j < bytes.len()
                && !bytes[j].is_ascii_whitespace()
                && !matches!(bytes[j], b',' | b')' | b'}' | b']' | b';' | b'&')
            {
                j += 1;
            }
            (j > start).then_some((start, j))
        }
        _ => None,
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    fn options(items: &[(&str, &str)]) -> Vec<(String, String)> {
        items
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn vended_properties_give_the_credentials_of_the_table_s_store_only() {
        let properties = [
            ("s3.access-key-id", "AKIA_VENDED"),
            ("s3.secret-access-key", "VENDED_SECRET"),
            ("s3.session-token", "VENDED_SESSION"),
            ("s3.session-token-expires-at-ms", "1700000000000"),
            ("s3.remote-signing-enabled", "false"),
            ("client.region", "us-west-2"),
            ("gcs.oauth2.token", "GCS_TOKEN"),
            (
                "adls.sas-token-expires-at-ms.account.dfs.core.windows.net",
                "1",
            ),
            ("token", "CATALOG_TOKEN"),
        ];
        let credentials = StorageCredentials::from_vended("s3a", properties)
            .unwrap()
            .unwrap();
        let StorageCredentials::S3(s3) = credentials else {
            panic!("expected S3 credentials");
        };
        assert_eq!(s3.access_key_id.expose(), "AKIA_VENDED");
        assert_eq!(s3.secret_access_key.expose(), "VENDED_SECRET");
        assert_eq!(s3.session_token.unwrap().expose(), "VENDED_SESSION");
        assert_eq!(s3.region.as_deref(), Some("us-west-2"));

        let credentials = StorageCredentials::from_vended("gs", properties)
            .unwrap()
            .unwrap();
        assert!(
            matches!(credentials, StorageCredentials::Gcs(gcs) if gcs.token.expose() == "GCS_TOKEN")
        );
    }

    #[test]
    fn vended_properties_without_a_secret_give_no_credentials() {
        let properties = [
            ("client.region", "us-west-2"),
            ("s3.endpoint", "https://s3.example.com"),
            ("s3.access-key-id", " "),
        ];
        assert!(
            StorageCredentials::from_vended("s3", properties)
                .unwrap()
                .is_none()
        );
        let properties = [("s3.access-key-id", "AKIA"), ("s3.secret-access-key", "S")];
        assert!(
            StorageCredentials::from_vended("file", properties)
                .unwrap()
                .is_none()
        );
        assert!(
            StorageCredentials::from_vended("abfss", properties)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn vended_properties_that_are_incomplete_fail_without_their_values() {
        let error = StorageCredentials::from_vended("s3", [("s3.session-token", "VENDED_SESSION")])
            .unwrap_err();
        assert!(error.to_string().contains("need both"));
        assert!(!error.to_string().contains("VENDED_SESSION"));
    }

    #[test]
    fn later_vended_properties_override_earlier_ones() {
        let properties = [
            ("s3.access-key-id", "AKIA_OLD"),
            ("s3.secret-access-key", "OLD"),
            ("S3.Access-Key-Id", "AKIA_NEW"),
            ("s3.secret-access-key", "NEW"),
        ];
        let Some(StorageCredentials::S3(s3)) =
            StorageCredentials::from_vended("s3", properties).unwrap()
        else {
            panic!("expected S3 credentials");
        };
        assert_eq!(s3.access_key_id.expose(), "AKIA_NEW");
        assert_eq!(s3.secret_access_key.expose(), "NEW");
    }

    #[test]
    fn no_storage_options_leave_the_options_unchanged() {
        let mut items = options(&[("path", "s3://b/t"), ("snapshot-id", "1")]);
        let before = items.clone();
        assert!(StorageCredentials::extract(&mut items).unwrap().is_none());
        assert_eq!(items, before);
    }

    #[test]
    fn s3_options_are_removed_and_parsed() {
        let mut items = options(&[
            ("path", "s3://b/t"),
            ("S3.Access-Key-Id", "AKIA_SECRET"),
            ("s3.secret-access-key", "SECRET_KEY"),
            ("s3.session-token", "SESSION"),
            ("client.region", "eu-west-1"),
            ("s3.endpoint", "https://minio.example.com"),
            ("s3.path-style-access", "TRUE"),
            ("metadata_location", "s3://b/t/metadata/1.metadata.json"),
        ]);
        let credentials = StorageCredentials::extract(&mut items).unwrap().unwrap();
        assert_eq!(
            items,
            options(&[
                ("path", "s3://b/t"),
                ("metadata_location", "s3://b/t/metadata/1.metadata.json"),
            ])
        );
        let StorageCredentials::S3(s3) = &credentials else {
            panic!("expected S3 credentials");
        };
        assert_eq!(s3.access_key_id.expose(), "AKIA_SECRET");
        assert_eq!(s3.secret_access_key.expose(), "SECRET_KEY");
        assert_eq!(s3.session_token.as_ref().unwrap().expose(), "SESSION");
        assert_eq!(s3.region.as_deref(), Some("eu-west-1"));
        assert_eq!(s3.endpoint.as_deref(), Some("https://minio.example.com"));
        assert_eq!(s3.path_style_access, Some(true));
        assert!(credentials.supports_scheme("s3a"));
        assert!(!credentials.supports_scheme("gs"));

        let debug = format!("{credentials:?}");
        for secret in ["AKIA_SECRET", "SECRET_KEY", "SESSION"] {
            assert!(!debug.contains(secret), "{debug}");
        }
        assert!(debug.contains("***"));
    }

    #[test]
    fn s3_region_wins_over_its_alias_and_static_keys_need_no_token() {
        let mut items = options(&[
            ("client.region", "eu-west-1"),
            ("s3.region", "us-east-2"),
            ("s3.access-key-id", "a"),
            ("s3.secret-access-key", "b"),
            ("s3.session-token", ""),
        ]);
        let Some(StorageCredentials::S3(s3)) = StorageCredentials::extract(&mut items).unwrap()
        else {
            panic!("expected S3 credentials");
        };
        assert_eq!(s3.region.as_deref(), Some("us-east-2"));
        assert!(s3.session_token.is_none());
    }

    #[test]
    fn gcs_and_azure_options_are_parsed() {
        let mut items = options(&[("gcs.oauth2.token", "ya29.token")]);
        let Some(StorageCredentials::Gcs(gcs)) = StorageCredentials::extract(&mut items).unwrap()
        else {
            panic!("expected GCS credentials");
        };
        assert_eq!(gcs.token.expose(), "ya29.token");

        let mut items = options(&[
            ("adls.token", "aad"),
            (
                "adls.sas-token.Account.dfs.core.windows.net",
                "sv=1&sig=abc",
            ),
        ]);
        let Some(StorageCredentials::Azure(azure)) =
            StorageCredentials::extract(&mut items).unwrap()
        else {
            panic!("expected Azure credentials");
        };
        assert_eq!(azure.token.as_ref().unwrap().expose(), "aad");
        assert_eq!(
            azure
                .sas_token("ACCOUNT.dfs.core.windows.net")
                .unwrap()
                .expose(),
            "sv=1&sig=abc"
        );
    }

    #[test]
    fn unknown_or_incomplete_storage_options_fail_without_their_values() {
        for (items, expected) in [
            (
                options(&[("s3.access-key-id", "a"), ("s3.secret-key", "LEAK")]),
                "unsupported storage option 's3.secret-key'",
            ),
            (
                options(&[("azure.account-key", "LEAK")]),
                "unsupported storage option 'azure.account-key'",
            ),
            (
                options(&[("client.credentials-provider", "LEAK")]),
                "unsupported storage option 'client.credentials-provider'",
            ),
            (
                options(&[("adls.sas-token.", "LEAK")]),
                "unsupported storage option 'adls.sas-token.'",
            ),
            (
                options(&[("s3.region", "us-east-1")]),
                "S3 storage options need both",
            ),
            (
                options(&[("s3.access-key-id", "LEAK")]),
                "S3 storage options need both",
            ),
            (
                options(&[
                    ("s3.access-key-id", "a"),
                    ("s3.secret-access-key", "LEAK"),
                    ("gcs.oauth2.token", "LEAK"),
                ]),
                "storage options must be for one kind of store, got s3.*, gcs.*",
            ),
            (
                options(&[
                    ("s3.access-key-id", "a"),
                    ("s3.secret-access-key", "LEAK"),
                    ("s3.path-style-access", "LEAK"),
                ]),
                "must be 'true' or 'false'",
            ),
            (
                options(&[
                    ("s3.access-key-id", "a"),
                    ("s3.secret-access-key", "LEAK"),
                    ("s3.endpoint", "https://user:LEAK@host"),
                ]),
                "must not contain credentials",
            ),
            (options(&[("gcs.oauth2.token", " ")]), "is empty"),
        ] {
            let mut items = items;
            let error = StorageCredentials::extract(&mut items)
                .unwrap_err()
                .to_string();
            assert!(error.contains(expected), "{error}");
            assert!(!error.contains("LEAK"), "{error}");
        }
    }

    #[test]
    fn storage_option_keys_are_recognized_ignoring_case() {
        assert!(is_storage_option_key("S3.endpoint"));
        assert!(is_storage_option_key("Client.Region"));
        assert!(is_storage_option_key("adls.sas-token.x"));
        assert!(!is_storage_option_key("s3"));
        assert!(!is_storage_option_key("path"));
        assert!(!is_storage_option_key("é"));
    }

    #[test]
    fn scoped_schemes_keep_the_table_scheme() {
        let scheme = scoped_scheme("s3a", 0xa1);
        assert_eq!(scheme, "s3a+scoped-00000000000000a1");
        assert!(url_scheme_is_valid(&scheme));
        assert!(is_scoped_scheme(&scheme));
        assert!(!is_scoped_scheme("s3"));
        assert_eq!(unscoped_scheme(&scheme), "s3a");
        assert_eq!(unscoped_scheme("gs"), "gs");
        assert_eq!(canonical_store_scheme(&scheme), "s3");
        assert_eq!(canonical_store_scheme("abfs"), "abfss");
    }

    #[test]
    fn store_scopes_ignore_scoping_and_scheme_aliases() {
        let scoped = scoped_scheme("s3a", 1);
        assert_eq!(store_scope(&scoped, "bucket"), store_scope("s3", "bucket"));
        assert_eq!(store_scope("s3", "bucket"), "s3://bucket");
        assert_ne!(store_scope(&scoped, "Bucket"), store_scope("s3", "bucket"));
        assert_ne!(store_scope("s3", "bucket"), store_scope("s3", "other"));
        assert_ne!(store_scope("s3", "bucket"), store_scope("gs", "bucket"));
    }

    fn url_scheme_is_valid(scheme: &str) -> bool {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    }

    #[test]
    fn storage_option_values_are_redacted_from_logged_text() {
        let sql = "CREATE TEMPORARY VIEW v USING iceberg OPTIONS (path 's3://b/t', \
                   's3.access-key-id' 'AKIA1', 's3.secret-access-key' = 'S3CR3T', \
                   \"s3.session-token\" \"TOK''EN\", client.region 'us-east-1', \
                   'adls.sas-token.acct.dfs.core.windows.net' 'sv=1&sig=SIG', \
                   'gcs.oauth2.token' 'ya29')";
        let redacted = redact_storage_options(sql);
        for secret in [
            "AKIA1",
            "S3CR3T",
            "TOK",
            "EN\"",
            "sig=SIG",
            "ya29",
            "us-east-1",
        ] {
            assert!(!redacted.contains(secret), "{secret}: {redacted}");
        }
        assert!(redacted.contains("path 's3://b/t'"), "{redacted}");
        assert!(
            redacted.contains("'s3.secret-access-key' = '***'"),
            "{redacted}"
        );

        // The same SQL as the debug output of a request shows it.
        let debug = format!("{:?}", sql);
        let redacted = redact_storage_options(&debug);
        for secret in ["AKIA1", "S3CR3T", "TOK", "sig=SIG", "ya29"] {
            assert!(!redacted.contains(secret), "{secret}: {redacted}");
        }

        let map =
            r#"DataSource { options: {"path": "s3://b/t", "s3.secret-access-key": "S3CR3T"} }"#;
        let redacted = redact_storage_options(map);
        assert_eq!(
            redacted,
            r#"DataSource { options: {"path": "s3://b/t", "s3.secret-access-key": "***"} }"#
        );

        let escaped = r#"query: "OPTIONS (\"s3.access-key-id\" \"AKIA1\", path \"x\")""#;
        let redacted = redact_storage_options(escaped);
        assert!(!redacted.contains("AKIA1"), "{redacted}");
        assert!(redacted.contains(r#"path \"x\""#), "{redacted}");

        let plain = "nothing to see: s3://bucket/s3.data, unsupported storage option 's3.x' here";
        assert!(matches!(redact_storage_options(plain), Cow::Borrowed(_)));
    }
}
