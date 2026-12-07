//! Connects a volume's [`RedisConfig`](crate::schema::RedisConfig) binding to an admitted adapter (SFS-1048).

use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::engine::{MetaError, MetaResult};
use crate::redis_transport::{RedisEndpoint, RedisPool, RedisPoolConfig};
use crate::schema::{FormatInfo, RedisConfig};
use crate::shared_metadata::error::SharedMetadataError;
use crate::shared_metadata::types::RemoteCallContext;

use super::keyspace::RedisKeyPrefix;
use super::settings::read_raw_format_info;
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

/// Builds the volume's adapter without contacting the server, so a local-first
/// mount opens while Redis is down. The first command connects and proves
/// admission; callers validate layout and library before remote use.
pub fn volume_adapter_lazy(config: &RedisConfig) -> MetaResult<Arc<RedisEventLogAdapter>> {
    let prefix = RedisKeyPrefix::new(&config.key_prefix)?;
    let endpoint =
        RedisEndpoint::parse(&config.url).map_err(|error| MetaError::Storage(error.to_string()))?;
    let pool = RedisPool::lazy(endpoint, RedisPoolConfig::default())
        .map_err(|error| MetaError::Storage(error.to_string()))?;
    Ok(Arc::new(RedisEventLogAdapter::from_pool(
        Arc::new(pool),
        prefix,
    )))
}

/// Returns the volume's Redis binding, failing closed when it is missing.
pub fn volume_binding(format_info: &crate::schema::FormatInfo) -> MetaResult<&RedisConfig> {
    format_info
        .metadata
        .redis
        .as_ref()
        .ok_or_else(|| MetaError::Storage("this volume has no Redis authority binding".to_owned()))
}

/// Bounded wait for the one-shot format read and connect (SFS-1048).
const FORMAT_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// [`connect_volume_adapter`] for synchronous callers, through the shared one-shot bridge.
pub fn connect_volume_adapter_blocking(
    config: &RedisConfig,
) -> MetaResult<Arc<RedisEventLogAdapter>> {
    let config = config.clone();
    crate::sync_bridge::run_async_once(async move { connect_volume_adapter(&config).await })
}

/// Reads the shared `format_info` published for `config`'s volume, or `None`
/// before the first publish. Decoding uses the same rules as PostgreSQL.
pub fn read_shared_format_info(config: &RedisConfig) -> MetaResult<Option<FormatInfo>> {
    let config = config.clone();
    crate::sync_bridge::run_async_once(async move {
        let adapter = connect_volume_adapter(&config).await?;
        let keys = adapter.volume_keys(config.volume_id)?;
        let ctx = RemoteCallContext::with_timeout(FORMAT_READ_TIMEOUT, CancellationToken::new());
        match read_raw_format_info(adapter.transport(), &keys, &ctx).await {
            Ok(bytes) => crate::decode_format_info(&bytes).map(Some),
            Err(SharedMetadataError::NotFound { .. }) => Ok(None),
            Err(error) => Err(error.into()),
        }
    })
}
