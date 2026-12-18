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
    /// Volume record absent.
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
