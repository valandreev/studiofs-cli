//! HTTP transport shared by the mounted and maintenance S3 clients.

use opendal::services::S3;
use opendal::{Error, ErrorKind, HttpTransporter, OperationContext, Operator};
use opendal_http_transport_reqwest::ReqwestTransport;
use reqsign_aws_v4::StaticCredentialProvider;
use reqsign_core::ProvideCredentialChain;
use rustls::{ClientConfig, RootCertStore};

/// Use the same WebPKI roots and ring provider as the previous S3 clients.
pub fn client_tls_config() -> ClientConfig {
    let roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

pub(crate) fn s3_transport() -> opendal::Result<HttpTransporter> {
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(client_tls_config())
        .build()
        .map_err(|error| {
            Error::new(
                ErrorKind::ConfigInvalid,
                "could not construct S3 HTTP client",
            )
            .set_source(error.without_url())
        })?;
    Ok(HttpTransporter::new(ReqwestTransport::new(client)))
}

/// Build an S3 configuration that signs exclusively with the supplied credentials.
pub fn s3_static_builder(access_key_id: &str, secret_access_key: &str) -> S3 {
    S3::default()
        .disable_config_load()
        .disable_ec2_metadata()
        .credential_provider_chain(ProvideCredentialChain::new().push(
            StaticCredentialProvider::new(access_key_id, secret_access_key),
        ))
}

/// Build an S3 operator with its own HTTP connection pool.
pub fn s3_operator(builder: S3) -> opendal::Result<Operator> {
    let context = OperationContext::new().with_http_transport(s3_transport()?);
    Ok(Operator::new(builder)?.with_context(context))
}
