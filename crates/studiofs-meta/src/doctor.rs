//! Select the configured read-only service adapter.
use crate::schema::FormatInfo;
pub use crate::shared_metadata::doctor::{Failure, is_resolution_error};

/// Check only the configured authority. The caller owns the deadline and can
/// drop this future, including its socket driver, at any await point.
pub async fn inspect(info: &FormatInfo) -> Result<(), Failure> {
    match info.metadata.backend {
        #[cfg(feature = "postgres")]
        crate::schema::MetadataBackend::Postgres => {
            crate::pg_transport::doctor::inspect(info).await
        }
        #[cfg(feature = "redis")]
        crate::schema::MetadataBackend::RedisCompatible => {
            crate::redis_transport::inspect(info).await
        }
        _ => Err(Failure::Configuration),
    }
}
