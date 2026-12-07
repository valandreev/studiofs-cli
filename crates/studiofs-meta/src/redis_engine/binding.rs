//! Connects a volume's [`RedisConfig`] binding to an admitted adapter (SFS-1048).

use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::engine::{MetaError, MetaResult};
use crate::redis_transport::{RedisEndpoint, RedisPool, RedisPoolConfig};
use crate::schema::RedisConfig;

use super::keyspace::RedisKeyPrefix;
use super::shared_adapter::RedisEventLogAdapter;

/// Parses `url`, connects and admits an admitted pool, and wraps it in an
/// adapter under `key_prefix`. Errors never echo the URL or its credentials.
pub async fn connect_redis_adapter(
    url: &str,
    key_prefix: &str,
) -> MetaResult<Arc<RedisEventLogAdapter>> {
    let prefix = RedisKeyPrefix::new(key_prefix)?;
    let endpoint =
        RedisEndpoint::parse(url).map_err(|error| MetaError::Storage(error.to_string()))?;
    let pool = RedisPool::connect(
        endpoint,
        RedisPoolConfig::default(),
        &CancellationToken::new(),
    )
    .await
    .map_err(|error| MetaError::Storage(error.to_string()))?;
    Ok(Arc::new(RedisEventLogAdapter::from_pool(
        Arc::new(pool),
        prefix,
    )))
}

/// [`connect_redis_adapter`] for a volume's stored binding.
pub async fn connect_volume_adapter(config: &RedisConfig) -> MetaResult<Arc<RedisEventLogAdapter>> {
    connect_redis_adapter(&config.url, &config.key_prefix).await
}

/// Returns the volume's Redis binding, failing closed when it is missing.
pub fn volume_binding(format_info: &crate::schema::FormatInfo) -> MetaResult<&RedisConfig> {
    format_info
        .metadata
        .redis
        .as_ref()
        .ok_or_else(|| MetaError::Storage("this volume has no Redis authority binding".to_owned()))
}
