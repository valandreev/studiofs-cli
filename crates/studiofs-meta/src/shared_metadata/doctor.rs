//! Read-only service inspection. No engine, client registration or schema setup.
use crate::schema::{FormatInfo, MetadataBackend};

/// Closed diagnostic vocabulary. Never retain a backend error or an endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failure {
    /// No usable local binding.
    Configuration,
    /// Host resolution failed.
    Dns,
    /// Transport unavailable.
    Connection,
    /// Service deadline elapsed.
    Timeout,
    /// TLS setup or handshake failed.
    Tls,
    /// Credentials were rejected.
    Authentication,
    /// A read was denied.
    Permission,
    /// Service or volume does not match this client.
    Incompatible,
    /// Server fails required version, topology or durability checks.
    Unsupported,
    /// Only read-only admission can be established.
    ReadOnly,
    /// Volume record or required registry absent.
    Missing,
    /// Evidence is incomplete.
    Inconclusive,
}

/// Check only the configured authority. The caller owns the deadline and can
/// drop this future, including its socket driver, at any await point.
pub async fn inspect(info: &FormatInfo) -> Result<(), Failure> {
    match info.metadata.backend {
        #[cfg(feature = "postgres")]
        MetadataBackend::Postgres => crate::pg_transport::doctor::inspect(info).await,
        #[cfg(feature = "redis")]
        MetadataBackend::RedisCompatible => crate::redis_transport::inspect(info).await,
        _ => Err(Failure::Configuration),
    }
}

/// Resolver evidence from the existing connection attempt. Windows exposes
/// Winsock codes, while std on Unix wraps getaddrinfo in an opaque I/O error.
pub fn is_resolution_error(error: &std::io::Error) -> bool {
    matches!(error.raw_os_error(), Some(11001..=11004))
        || error.to_string().starts_with("failed to lookup address")
        || (error.kind() == std::io::ErrorKind::InvalidInput
            && error.to_string() == "could not resolve any addresses")
}

#[cfg(test)]
#[test]
fn doctor_dns_distinguishes_winsock_and_unix_lookup_from_refusal() {
    use std::io::{Error, ErrorKind};
    for code in 11001..=11004 {
        assert!(is_resolution_error(&Error::from_raw_os_error(code)));
    }
    assert!(is_resolution_error(&Error::other(
        "failed to lookup address information"
    )));
    assert!(is_resolution_error(&Error::new(
        ErrorKind::InvalidInput,
        "could not resolve any addresses"
    )));
    assert!(!is_resolution_error(&Error::from(
        ErrorKind::ConnectionRefused
    )));
}
