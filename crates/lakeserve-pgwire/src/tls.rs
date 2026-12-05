//! TLS for the endpoint: a certificate and key in PEM files, offered after a client's
//! `SSLRequest` or to a client that starts TLS directly, with ALPN `postgresql`.

use std::path::Path;
use std::sync::Arc;

use rustls::ServerConfig;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

/// The ALPN protocol of PostgreSQL.
pub const ALPN: &[u8] = b"postgresql";

/// The server's TLS configuration from a certificate chain and a private key in PEM files.
pub fn server_config(cert: &Path, key: &Path) -> Result<Arc<ServerConfig>, String> {
    let certs = CertificateDer::pem_file_iter(cert)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| format!("cannot read the certificate {}: {e}", cert.display()))?;
    if certs.is_empty() {
        return Err(format!("{} holds no certificate", cert.display()));
    }
    warn_if_exposed(key);
    let key = PrivateKeyDer::from_pem_file(key)
        .map_err(|e| format!("cannot read the private key {}: {e}", key.display()))?;
    let mut config =
        ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|e| format!("invalid certificate or key: {e}"))?;
    config.alpn_protocols = vec![ALPN.to_vec()];
    Ok(Arc::new(config))
}

/// Warns if users other than its owner may read or write the private key `path`, which would
/// let them impersonate the server or replace its identity.
fn warn_if_exposed(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let Ok(metadata) = std::fs::metadata(path) else {
        return;
    };
    let mode = metadata.permissions().mode();
    if is_exposed(mode) {
        log::warn!(
            "the TLS private key {} may be read or written by users other than its owner (mode \
             {:o}): make it readable by its owner only, as with `chmod 600`",
            path.display(),
            mode & 0o777
        );
    }
}

/// Whether a file of `mode` may be read or written by users other than its owner.
fn is_exposed(mode: u32) -> bool {
    mode & 0o077 != 0
}

#[cfg(test)]
mod tests {
    use super::is_exposed;

    #[test]
    fn a_private_key_is_exposed_unless_only_its_owner_has_it() {
        assert!(!is_exposed(0o600));
        assert!(!is_exposed(0o400));
        assert!(is_exposed(0o640));
        assert!(is_exposed(0o604));
        assert!(is_exposed(0o620));
    }
}
