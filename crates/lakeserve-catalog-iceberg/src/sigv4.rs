//! AWS SigV4 signing for Iceberg REST catalog endpoints that require it, such as AWS Glue
//! (`https://glue.<region>.amazonaws.com/iceberg`) and S3 Tables.

use std::time::SystemTime;

use aws_sigv4::http_request::{SignableBody, SignableRequest, SigningSettings, sign};
use aws_sigv4::sign::v4;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::identity::Identity;
use lakeserve_object_store::AwsCredentials;
use reqwest::header::{HeaderName, HeaderValue};
use tokio::sync::OnceCell;

use crate::r#gen::RequestSigner;

const DEFAULT_SIGNING_NAME: &str = "execute-api";

/// Where requests to a catalog are signed for.
#[derive(Debug, Clone)]
pub struct SigV4Options {
    pub region: String,
    /// The service name, `execute-api` if `None`.
    pub service: Option<String>,
}

/// Why a request could not be signed.
#[derive(Debug, thiserror::Error)]
enum SigningError {
    #[error("no AWS credential provider is configured")]
    NoCredentialProvider,
    #[error("failed to load AWS credentials: {0}")]
    Credentials(BoxError),
    #[error("invalid SigV4 signing parameters: {0}")]
    Parameters(#[from] v4::signing_params::BuildError),
    #[error("header {0} is not valid text")]
    Header(HeaderName),
    #[error("cannot sign request: {0}")]
    Sign(#[from] aws_sigv4::http_request::SigningError),
    #[error("invalid signed header name: {0}")]
    SignedHeaderName(#[from] reqwest::header::InvalidHeaderName),
    #[error("invalid signed header value: {0}")]
    SignedHeaderValue(#[from] reqwest::header::InvalidHeaderValue),
}

/// Signs requests with the credentials of the process's default AWS configuration, which the
/// S3 object stores share.
#[derive(Debug)]
pub(crate) struct SigV4Signer {
    region: String,
    service: String,
    credentials: OnceCell<AwsCredentials>,
}

impl SigV4Signer {
    pub(crate) fn new(options: &SigV4Options) -> Self {
        Self {
            region: options.region.clone(),
            service: options
                .service
                .clone()
                .unwrap_or_else(|| DEFAULT_SIGNING_NAME.to_string()),
            credentials: OnceCell::new(),
        }
    }

    async fn credentials(&self) -> Result<Identity, SigningError> {
        let credentials = self
            .credentials
            .get_or_try_init(|| async {
                AwsCredentials::from_default_config()
                    .await
                    .map_err(|e| SigningError::Credentials(Box::new(e)))?
                    .ok_or(SigningError::NoCredentialProvider)
            })
            .await?;
        let credentials = credentials
            .credentials()
            .await
            .map_err(SigningError::Credentials)?;
        Ok(credentials.into())
    }
}

impl SigV4Signer {
    async fn sign_request(
        &self,
        mut request: reqwest::Request,
    ) -> Result<reqwest::Request, SigningError> {
        let identity = self.credentials().await?;
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(&self.region)
            .name(&self.service)
            .time(SystemTime::now())
            .settings(SigningSettings::default())
            .build()?
            .into();
        let instructions = {
            let headers = request
                .headers()
                .iter()
                .map(|(name, value)| {
                    value
                        .to_str()
                        .map(|value| (name.as_str(), value))
                        .map_err(|_| SigningError::Header(name.clone()))
                })
                .collect::<Result<Vec<_>, _>>()?;
            let body = request
                .body()
                .and_then(|body| body.as_bytes())
                .unwrap_or(&[]);
            let signable = SignableRequest::new(
                request.method().as_str(),
                request.url().as_str(),
                headers.into_iter(),
                SignableBody::Bytes(body),
            )?;
            let (instructions, _signature) = sign(signable, &params)?.into_parts();
            instructions
        };
        for (name, value) in instructions.headers() {
            request.headers_mut().insert(
                HeaderName::from_bytes(name.as_bytes())?,
                HeaderValue::from_str(value)?,
            );
        }
        Ok(request)
    }
}

#[async_trait::async_trait]
impl RequestSigner for SigV4Signer {
    async fn sign(
        &self,
        request: reqwest::Request,
    ) -> Result<reqwest::Request, Box<dyn std::error::Error + Send + Sync>> {
        Ok(self.sign_request(request).await?)
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use aws_config::identity::IdentityCache;
    use aws_credential_types::Credentials;
    use aws_credential_types::provider::SharedCredentialsProvider;

    use super::*;

    #[tokio::test]
    async fn sigv4_signs_with_the_configured_service_and_region() {
        let mut signer = SigV4Signer::new(&SigV4Options {
            region: "us-west-2".to_string(),
            service: Some("glue".to_string()),
        });
        let credentials =
            Credentials::new("AKIDEXAMPLE", "secret", Some("token".into()), None, "test");
        signer.credentials = OnceCell::new_with(Some(
            AwsCredentials::try_new(
                SharedCredentialsProvider::new(credentials),
                IdentityCache::lazy().build(),
            )
            .unwrap(),
        ));
        let request = reqwest::Client::new()
            .get("https://glue.us-west-2.amazonaws.com/iceberg/v1/config?warehouse=123")
            .build()
            .unwrap();
        let request = signer.sign(request).await.unwrap();
        let authorization = request.headers()["authorization"].to_str().unwrap();
        assert!(authorization.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"));
        assert!(authorization.contains("/us-west-2/glue/aws4_request"));
        assert!(request.headers().contains_key("x-amz-date"));
        assert_eq!(request.headers()["x-amz-security-token"], "token");
    }
}
