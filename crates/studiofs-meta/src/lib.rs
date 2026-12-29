//! StudioFS Metadata Engine
//!
//! Provides metadata storage for the virtual filesystem. Mounted foreground
//! operations use the local `redb` view. For PostgreSQL-backed volumes,
//! `PgMetaEngine` bootstraps and replicates shared state into that view;
//! PostgreSQL is not a foreground metadata read backend.
//! All filesystem structure (inodes, directory entries, chunk/slice mappings) is managed here.

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(
    not(feature = "postgres"),
    allow(
        dead_code,
        reason = "Keep shared replication policies compiled without an adapter caller"
    )
)]

pub(crate) mod allocator_state;

/// Async adapters for invoking synchronous metadata capabilities from Tokio.
pub mod async_engine;
/// Backend-neutral client session data.
pub mod client_sessions;
/// Platform-neutral invalidation intents for committed local metadata views.
pub mod coherence;
/// Pure capability evaluator deciding per-operation volume compatibility.
pub mod compat;
/// Fast Contract/Core fixtures and invariant checks for local tests.
pub mod contract_harness;
/// Backend-agnostic metadata contracts shared by all metadata engines.
pub mod engine;
mod mount_access;
pub use mount_access::MountAccess;
#[cfg(feature = "postgres")]
pub use mount_access::SnapshotAccessMonitor;
/// Online control of read-only external attachments.
pub mod attachments;
#[cfg(any(feature = "postgres", feature = "redis"))]
pub mod doctor;
/// Internal metadata event-log payloads used for replication and recovery.
pub mod events;
/// Metadata protection snapshots for standalone object cleanup.
pub mod janitor;
/// PostgreSQL DSN helpers for StudioFS metadata databases.
#[cfg(feature = "postgres")]
pub mod pg_dsn;
/// PostgreSQL-backed metadata engine implementation.
#[cfg(feature = "postgres")]
pub mod pg_engine;
/// TLS-aware PostgreSQL transport helpers.
#[cfg(feature = "postgres")]
pub mod pg_transport;
/// Local generation barrier notifications.
pub mod publication_progress;
/// Read-only metadata adapter used by immutable snapshot mounts.
pub mod read_only;
/// redb-backed metadata engine implementation.
pub mod redb_engine;
/// Redis-compatible shared metadata engine implementation.
#[cfg(feature = "redis")]
pub mod redis_engine;
/// Redis-compatible shared metadata transport.
#[cfg(feature = "redis")]
pub mod redis_transport;
#[cfg(feature = "postgres")]
pub mod s3_endpoint;
/// Internal on-disk metadata schema and replication model types.
pub mod schema;
/// Backend-neutral shared metadata protocol ports.
pub mod shared_metadata;
/// PostgreSQL-authoritative Snapshot v2 domain contracts.
pub mod snapshot;
/// Backend-agnostic Snapshot v2 application ports.
pub mod snapshot_ports;
/// One-shot sync-to-async bridge for PostgreSQL and Redis entry points.
#[cfg(any(feature = "postgres", feature = "redis"))]
pub(crate) mod sync_bridge;
pub mod tier;
/// Shared recoverable-trash retention policy.
pub mod trash;
/// Public metadata model types shared across engines and callers.
pub mod types;
/// Typed version identities of the persisted boundaries.
pub mod version;
/// Per-volume protocol policy and feature activation state.
pub mod volume_protocol;

/// Test-only successor change registry.
#[cfg(feature = "test-successor")]
pub mod test_successor;

use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::Arc;

pub use async_engine::{SyncMetaEngineAdapter, execute_sync_meta};
pub use engine::{
    BootstrapCheckpointDescriptor, CheckpointDescriptorFailure, CheckpointEncoding,
    LocalOutboundAckSnapshot, LocalStorageCompactionResult, LocalStorageCompactionSkipReason,
    LocalStorageDiagnostics, MetaAcl, MetaEngine, MetaEngineCore, MetaError, MetaFormat, MetaFsOps,
    MetaGc, MetaInodes, MetaNamespace, MetaPayloadObjects, MetaRecovery, MetaReplication,
    MetaResult, MetaSymlink, MetaXattr, MetadataBatchWriteObservability,
    MetadataCheckpointFreshnessDiagnostics, MetadataCheckpointRefreshReason,
    MetadataCoherenceProgress, MetadataWriteObservability, MetadataWriteStageTiming,
    NamespaceMutation, OrphanInodeFinalization, PgSyncDiagnostics, PgSyncFailure, PgSyncLifecycle,
    PgSyncPageDiagnostics, PgSyncStatus, PgSyncWriteAuthorityReason, RegularFileOverlayMutation,
    ScratchAutoPromoteResult, ScratchAuxTable, ScratchConflictRecord,
    ScratchConsistencyRepairSummary, ScratchConsistencyReport, ScratchDanglingDentry,
    ScratchOrphanAuxRow, ScratchOrphanEntry, ScratchOrphanInode, ScratchOrphanRecord,
    ScratchPayloadObjectRef, ScratchRenameResult, UpgradeRequiredReason,
};
pub use events::MetaEvent;
pub use janitor::{
    JANITOR_DELETION_CLAIM_LEASE_SECS, JanitorDeletionSettlement, JanitorEligibility,
    JanitorMetadataError, JanitorMetadataSession, JanitorProtection, JanitorRemoteBackend,
    JanitorSweepCheckpoint, JanitorSweepScope, MAX_JANITOR_ELIGIBILITY_BATCH,
};
#[cfg(feature = "postgres")]
pub use pg_dsn::{
    STUDIOFS_METADATA_DB, StudioPgDsns, ensure_studiofs_database, resolve_studiofs_pg_dsns,
};
#[cfg(feature = "postgres")]
pub use pg_engine::{PgMetaEngine, PgOpenOptions, PgSnapshotBackend, backup_source};
#[cfg(feature = "postgres")]
pub use pg_transport::connect_studiofs_postgres;
pub use read_only::ReadOnlyMetaEngine;
pub use redb_engine::{RedbMetaEngine, layout::fold_dentry_name};
pub use shared_metadata::replication::local_state::LOCAL_PG_RETAINED_RESTORE_OWNER_COUNTER;
pub use types::*;

/// Default number of PostgreSQL command connections per client.
pub const DEFAULT_PG_POOL_SIZE: usize = 4;

/// Errors preparing remote snapshot access for a local volume.
#[derive(Debug, thiserror::Error)]
pub enum RemoteSnapshotAccessError {
    /// The volume is local-only.
    #[error("snapshots require a PostgreSQL-backed volume")]
    LocalOnly,
    /// The volume has no remote connection metadata.
    #[error("PostgreSQL connection metadata is missing")]
    MissingBinding,
    /// The metadata backend failed to read the shared format or open snapshot access.
    #[error(transparent)]
    Backend(#[from] MetaError),
}

#[cfg(feature = "postgres")]
fn snapshot_postgres_binding(
    format_info: &schema::FormatInfo,
) -> Result<&schema::PostgresConfig, RemoteSnapshotAccessError> {
    format_info
        .metadata
        .postgres
        .as_ref()
        .ok_or(RemoteSnapshotAccessError::MissingBinding)
}

#[cfg(feature = "redis")]
fn snapshot_redis_binding(
    format_info: &schema::FormatInfo,
) -> Result<&schema::RedisConfig, RemoteSnapshotAccessError> {
    format_info
        .metadata
        .redis
        .as_ref()
        .ok_or(RemoteSnapshotAccessError::MissingBinding)
}

/// Reads authoritative format metadata without opening a snapshot command pool.
pub fn read_remote_snapshot_format_info(
    format_info: &schema::FormatInfo,
) -> Result<(i64, Option<schema::FormatInfo>), RemoteSnapshotAccessError> {
    match format_info.metadata.backend {
        MetadataBackend::RedbLocal => Err(RemoteSnapshotAccessError::LocalOnly),
        MetadataBackend::Postgres => {
            #[cfg(feature = "postgres")]
            {
                let pg = snapshot_postgres_binding(format_info)?;
                let shared = pg_engine::read_shared_volume_format_info(&pg.url, pg.volume_id)?;
                Ok((pg.volume_id, shared))
            }
            #[cfg(not(feature = "postgres"))]
            Err(MetaError::PostgresSupportDisabled.into())
        }
        MetadataBackend::RedisCompatible => {
            #[cfg(feature = "redis")]
            {
                let redis = snapshot_redis_binding(format_info)?;
                let shared = redis_engine::binding::read_shared_format_info(redis)?;
                Ok((redis.volume_id, shared))
            }
            #[cfg(not(feature = "redis"))]
            Err(MetaError::RedisSupportDisabled.into())
        }
    }
}

/// Opens a backend-neutral remote Snapshot v2 backend from `format_info`
/// without opening the volume's live local `redb` database.
pub fn open_remote_snapshot_backend(
    format_info: &schema::FormatInfo,
) -> Result<
    Arc<dyn shared_metadata::lifecycle::snapshot_policy::RemoteSnapshotBackend>,
    RemoteSnapshotAccessError,
> {
    match format_info.metadata.backend {
        MetadataBackend::RedbLocal => Err(RemoteSnapshotAccessError::LocalOnly),
        MetadataBackend::Postgres => {
            #[cfg(feature = "postgres")]
            {
                let pg = snapshot_postgres_binding(format_info)?;
                let backend = PgSnapshotBackend::open(&pg.url, pg.volume_id)?;
                Ok(backend)
            }
            #[cfg(not(feature = "postgres"))]
            Err(MetaError::PostgresSupportDisabled.into())
        }
        MetadataBackend::RedisCompatible => {
            #[cfg(feature = "redis")]
            {
                let redis = snapshot_redis_binding(format_info)?;
                let adapter = redis_engine::binding::connect_volume_adapter_blocking(redis)?;
                let backend: Arc<
                    dyn shared_metadata::lifecycle::snapshot_policy::RemoteSnapshotBackend,
                > = Arc::new(redis_engine::snapshots::backend::RedisSnapshotBackend::new(
                    adapter,
                    redis.volume_id,
                ));
                Ok(backend)
            }
            #[cfg(not(feature = "redis"))]
            Err(MetaError::RedisSupportDisabled.into())
        }
    }
}

/// Connects a shared volume admin session using a local volume's binding.
pub async fn open_shared_volume_admin_backend(
    format_info: &schema::FormatInfo,
) -> MetaResult<Box<dyn shared_metadata::lifecycle::volume_settings::SharedVolumeAdminBackend>> {
    match format_info.metadata.backend {
        schema::MetadataBackend::RedbLocal => Err(MetaError::Storage(
            "volume settings require a PostgreSQL-backed volume".to_owned(),
        )),
        schema::MetadataBackend::Postgres => {
            #[cfg(feature = "postgres")]
            {
                let pg = format_info.metadata.postgres.as_ref().ok_or_else(|| {
                    MetaError::Storage("This volume has no PostgreSQL authority binding".to_owned())
                })?;
                open_shared_volume_admin_backend_by_dsn(&pg.url).await
            }
            #[cfg(not(feature = "postgres"))]
            Err(MetaError::PostgresSupportDisabled)
        }
        schema::MetadataBackend::RedisCompatible => {
            #[cfg(feature = "redis")]
            {
                let binding = redis_engine::binding::volume_binding(format_info)?;
                Ok(Box::new(
                    redis_engine::volume_admin::RedisVolumeAdminBackend::connect(
                        &binding.url,
                        &binding.key_prefix,
                    )
                    .await?,
                ))
            }
            #[cfg(not(feature = "redis"))]
            Err(MetaError::RedisSupportDisabled)
        }
    }
}

/// Connects a shared volume admin session using a resolved metadata DSN.
///
/// `redis://` and `rediss://` select the Redis backend under the default key
/// prefix; any other DSN is a PostgreSQL metadata DSN.
pub async fn open_shared_volume_admin_backend_by_dsn(
    metadata_dsn: &str,
) -> MetaResult<Box<dyn shared_metadata::lifecycle::volume_settings::SharedVolumeAdminBackend>> {
    if is_redis_url(metadata_dsn) {
        #[cfg(feature = "redis")]
        {
            return Ok(Box::new(
                redis_engine::volume_admin::RedisVolumeAdminBackend::connect(
                    metadata_dsn,
                    redis_engine::keyspace::DEFAULT_REDIS_KEY_PREFIX,
                )
                .await?,
            ));
        }
        #[cfg(not(feature = "redis"))]
        return Err(MetaError::RedisSupportDisabled);
    }
    #[cfg(feature = "postgres")]
    {
        Ok(Box::new(
            pg_engine::PgVolumeAdminBackend::connect(metadata_dsn).await?,
        ))
    }
    #[cfg(not(feature = "postgres"))]
    {
        let _ = metadata_dsn;
        Err(MetaError::PostgresSupportDisabled)
    }
}

/// Resolves an operator-supplied shared metadata server DSN to the StudioFS
/// metadata DSN, creating the StudioFS metadata database when it is missing.
///
/// PostgreSQL is the default and only production shared backend; the returned
/// DSN may carry credentials and must not be printed.
pub async fn prepare_shared_metadata_dsn(server_dsn: &str) -> MetaResult<String> {
    if is_redis_url(server_dsn) {
        return validate_redis_url(server_dsn).map(|()| server_dsn.to_owned());
    }
    #[cfg(feature = "postgres")]
    {
        Ok(ensure_studiofs_database(server_dsn).await?.metadata_dsn)
    }
    #[cfg(not(feature = "postgres"))]
    {
        let _ = server_dsn;
        Err(MetaError::PostgresSupportDisabled)
    }
}

/// Whether `url` selects the Redis-compatible shared metadata backend.
fn is_redis_url(url: &str) -> bool {
    url.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("redis") || scheme.eq_ignore_ascii_case("rediss")
    })
}

/// Validates a Redis metadata URL without connecting. Errors never echo the URL.
#[cfg(feature = "redis")]
fn validate_redis_url(url: &str) -> MetaResult<()> {
    redis_transport::RedisEndpoint::parse(url)
        .map(drop)
        .map_err(|error| MetaError::Storage(error.to_string()))
}

#[cfg(not(feature = "redis"))]
fn validate_redis_url(_url: &str) -> MetaResult<()> {
    Err(MetaError::RedisSupportDisabled)
}

/// Resolves an operator-supplied shared metadata server DSN to the StudioFS
/// metadata DSN without contacting the server or creating anything.
///
/// The returned DSN may carry credentials and must not be printed.
pub fn resolve_shared_metadata_dsn(server_dsn: &str) -> MetaResult<String> {
    if is_redis_url(server_dsn) {
        return validate_redis_url(server_dsn).map(|()| server_dsn.to_owned());
    }
    #[cfg(feature = "postgres")]
    {
        Ok(resolve_studiofs_pg_dsns(server_dsn)?.metadata_dsn)
    }
    #[cfg(not(feature = "postgres"))]
    {
        let _ = server_dsn;
        Err(MetaError::PostgresSupportDisabled)
    }
}

/// A connected CLI admin session plus the resolved metadata DSN it uses.
///
/// Not `Debug`: `metadata_dsn` may carry credentials.
pub struct SharedMetadataAdminConnection {
    /// Resolved StudioFS metadata DSN, suitable for a local volume binding.
    pub metadata_dsn: String,
    /// Admin session on that DSN.
    pub backend: Box<dyn shared_metadata::admin::SharedMetadataAdminBackend>,
}

/// Resolves `server_dsn` with [`prepare_shared_metadata_dsn`] and opens a CLI
/// admin session on the result.
pub async fn connect_shared_metadata_admin(
    server_dsn: &str,
) -> MetaResult<SharedMetadataAdminConnection> {
    let metadata_dsn = prepare_shared_metadata_dsn(server_dsn).await?;
    let backend = open_shared_metadata_admin(&metadata_dsn).await?;
    Ok(SharedMetadataAdminConnection {
        metadata_dsn,
        backend,
    })
}

/// Opens a CLI admin session on an already resolved metadata DSN, such as the
/// binding stored in a local volume's [`FormatInfo`].
pub async fn open_shared_metadata_admin(
    metadata_dsn: &str,
) -> MetaResult<Box<dyn shared_metadata::admin::SharedMetadataAdminBackend>> {
    if is_redis_url(metadata_dsn) {
        return open_redis_metadata_admin(metadata_dsn, None).await;
    }
    #[cfg(feature = "postgres")]
    {
        Ok(Box::new(
            pg_engine::PgMetadataAdminBackend::connect(metadata_dsn).await?,
        ))
    }
    #[cfg(not(feature = "postgres"))]
    {
        let _ = metadata_dsn;
        Err(MetaError::PostgresSupportDisabled)
    }
}

/// Opens a CLI admin session for a volume's stored Redis binding, under the
/// binding's key prefix: a volume outside the default keyspace is invisible to
/// an admin session opened by [`open_shared_metadata_admin`].
pub async fn open_redis_volume_admin(
    config: &schema::RedisConfig,
) -> MetaResult<Box<dyn shared_metadata::admin::SharedMetadataAdminBackend>> {
    open_redis_metadata_admin(&config.url, Some(&config.key_prefix)).await
}

#[cfg(feature = "redis")]
async fn open_redis_metadata_admin(
    url: &str,
    key_prefix: Option<&str>,
) -> MetaResult<Box<dyn shared_metadata::admin::SharedMetadataAdminBackend>> {
    Ok(Box::new(
        redis_engine::metadata_admin::RedisMetadataAdminBackend::connect(
            url,
            key_prefix.unwrap_or(redis_engine::keyspace::DEFAULT_REDIS_KEY_PREFIX),
        )
        .await?,
    ))
}

#[cfg(not(feature = "redis"))]
async fn open_redis_metadata_admin(
    _url: &str,
    _key_prefix: Option<&str>,
) -> MetaResult<Box<dyn shared_metadata::admin::SharedMetadataAdminBackend>> {
    Err(MetaError::RedisSupportDisabled)
}

/// Checks the backend schema component revisions recorded in a metadata dump
/// against what this build can restore, before any connection is opened.
///
/// `source` is the backend the dump was read from: PostgreSQL revisions are
/// migration ledger versions, Redis revisions are layout registry versions.
pub fn validate_restore_schema_revisions(
    source: schema::MetadataBackend,
    revisions: &std::collections::BTreeMap<String, i32>,
) -> MetaResult<()> {
    match source {
        schema::MetadataBackend::RedisCompatible => validate_redis_layout_revisions(revisions),
        _ => {
            #[cfg(feature = "postgres")]
            {
                pg_engine::migrations::validate_restore_revisions(revisions)
            }
            #[cfg(not(feature = "postgres"))]
            {
                let _ = revisions;
                Err(MetaError::PostgresSupportDisabled)
            }
        }
    }
}

#[cfg(feature = "redis")]
fn validate_redis_layout_revisions(
    revisions: &std::collections::BTreeMap<String, i32>,
) -> MetaResult<()> {
    use redis_engine::keyspace::RedisLayoutComponent;

    for (component, &found) in revisions {
        // A component this build does not know was added by a newer release.
        let known = RedisLayoutComponent::from_name(component).map_or(0, |known| {
            i32::try_from(known.expected_version()).unwrap_or(i32::MAX)
        });
        if found > known {
            return Err(MetaError::UpgradeRequired {
                reason: UpgradeRequiredReason::SchemaComponentNewer {
                    component: component.clone(),
                    found,
                    known,
                },
            });
        }
        if found <= 0 {
            return Err(MetaError::Serialization(format!(
                "invalid Redis layout revision for {component}"
            )));
        }
    }
    for component in RedisLayoutComponent::ALL {
        if !revisions.contains_key(component.as_str()) {
            return Err(MetaError::Serialization(format!(
                "dump misses Redis layout revision for {}",
                component.as_str()
            )));
        }
    }
    Ok(())
}

#[cfg(not(feature = "redis"))]
fn validate_redis_layout_revisions(
    _revisions: &std::collections::BTreeMap<String, i32>,
) -> MetaResult<()> {
    Err(MetaError::RedisSupportDisabled)
}

/// Opens the shared-metadata side of a destructive Janitor session for a
/// local volume, adopting rotated S3 credentials from a matching shared format.
pub(crate) fn open_janitor_remote_backend(
    format_info: &mut FormatInfo,
) -> Result<Box<dyn JanitorRemoteBackend>, JanitorMetadataError> {
    match format_info.metadata.backend {
        #[cfg(feature = "postgres")]
        schema::MetadataBackend::Postgres => {
            let config = format_info.metadata.postgres.as_ref().ok_or(
                JanitorMetadataError::UnsafeToDelete(
                    "PostgreSQL metadata is required for destructive janitor work",
                ),
            )?;
            // Adopt rotated credentials and region only from a valid matching shared format.
            // The endpoint and bucket stay local so `validate_protection` still fails closed
            // while the local copy and the shared storage binding disagree.
            let (url, volume_id) = (config.url.clone(), config.volume_id);
            adopt_rotated_credentials(
                format_info,
                pg_engine::read_shared_volume_format_info(&url, volume_id),
            );
            Ok(Box::new(pg_engine::PgJanitorSession::new(url, volume_id)))
        }
        #[cfg(not(feature = "postgres"))]
        schema::MetadataBackend::Postgres => Err(MetaError::PostgresSupportDisabled.into()),
        schema::MetadataBackend::RedisCompatible => {
            #[cfg(feature = "redis")]
            {
                let config = format_info.metadata.redis.clone().ok_or(
                    JanitorMetadataError::UnsafeToDelete(
                        "Redis metadata is required for destructive janitor work",
                    ),
                )?;
                adopt_rotated_credentials(
                    format_info,
                    redis_engine::binding::read_shared_format_info(&config),
                );
                let adapter = redis_engine::binding::connect_volume_adapter_blocking(&config)
                    .map_err(|error| JanitorMetadataError::BackendUnavailable(error.to_string()))?;
                let backend = redis_engine::janitor_backend::RedisJanitorBackend::new(
                    adapter,
                    config.volume_id,
                )?;
                Ok(Box::new(backend))
            }
            #[cfg(not(feature = "redis"))]
            Err(JanitorMetadataError::BackendUnavailable(
                MetaError::RedisSupportDisabled.to_string(),
            ))
        }
        schema::MetadataBackend::RedbLocal => Err(JanitorMetadataError::UnsafeToDelete(
            "shared remote metadata is required for destructive janitor work",
        )),
    }
}

/// Adopts rotated S3 credentials and region from a valid shared format whose
/// identity matches the local volume. Read failures keep the local values.
fn adopt_rotated_credentials(format_info: &mut FormatInfo, shared: MetaResult<Option<FormatInfo>>) {
    if let Ok(Some(shared)) = shared
        && shared.uuid == format_info.uuid
        && shared.name == format_info.name
    {
        format_info.access_key = shared.access_key;
        format_info.secret_key = shared.secret_key;
        format_info.region = shared.region;
    }
}

#[derive(serde::Deserialize)]
struct FormatVersionOnly {
    format_version: u16,
}

/// Decode and validate shared [`FormatInfo`] while checking its version first.
///
/// The version-only pass preserves the actionable incompatibility error even when
/// an older format no longer satisfies the current JSON shape. An unknown field
/// or enum variant is a newer writer's addition and returns
/// [`MetaError::UpgradeRequired`] naming it.
pub fn decode_format_info(bytes: &[u8]) -> MetaResult<FormatInfo> {
    let version: FormatVersionOnly =
        serde_json::from_slice(bytes).map_err(|error| invalid_format_info_json(&error))?;
    check_volume_format(version.format_version)?;
    let info: FormatInfo = serde_json::from_slice(bytes).map_err(format_info_decode_error)?;
    info.validate_format_contract()?;
    Ok(info)
}

const LOCAL_REDB_REVISION: &str = "local_redb_revision";

fn decode_local_format_info(bytes: &[u8]) -> MetaResult<FormatInfo> {
    if !cfg!(feature = "test-successor") {
        return decode_format_info(bytes);
    }
    let mut header: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|error| invalid_format_info_json(&error))?;
    if let Some(revision) = header
        .as_object_mut()
        .and_then(|object| object.remove(LOCAL_REDB_REVISION))
    {
        let revision =
            serde_json::from_value(revision).map_err(|error| invalid_format_info_json(&error))?;
        version::LOCAL_METADATA_LAYOUT.check(revision)?;
        let bytes =
            serde_json::to_vec(&header).map_err(|error| invalid_format_info_json(&error))?;
        return decode_format_info(&bytes);
    }
    decode_format_info(bytes)
}

/// Maps serde's unknown field/variant errors to [`MetaError::UpgradeRequired`].
///
/// `serde_json::Error` exposes a data category for both cases. The pinned
/// decoder regression tests guard the Serde diagnostic syntax used here.
fn format_info_decode_error(error: serde_json::Error) -> MetaError {
    if !error.is_data() {
        return invalid_format_info_json(&error);
    }
    let message = error.to_string();
    let quoted = |prefix: &str| {
        let rest = message.strip_prefix(prefix)?;
        let (name, _) = rest.rsplit_once("`, expected ")?;
        let safe_name = if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            "<redacted>"
        } else {
            name
        };
        Some(safe_name.to_owned())
    };
    let reason = if let Some(field) = quoted("unknown field `") {
        UpgradeRequiredReason::UnknownFormatInfoField { field }
    } else if let Some(variant) = quoted("unknown variant `") {
        UpgradeRequiredReason::UnknownFormatInfoVariant { variant }
    } else {
        return invalid_format_info_json(&error);
    };
    MetaError::UpgradeRequired { reason }
}

fn invalid_format_info_json(error: &serde_json::Error) -> MetaError {
    // Serde's data errors can contain the original value of a malformed field.
    MetaError::Serialization(format!(
        "invalid FormatInfo JSON at line {}, column {}",
        error.line(),
        error.column(),
    ))
}

/// Validate the atomic PostgreSQL serving-checkpoint descriptor.
pub fn validate_checkpoint_descriptor(
    snapshot_bytes: &[u8],
    sha256: Option<&[u8]>,
    publication_state: Option<&str>,
    generation: Option<i64>,
) -> MetaResult<()> {
    if publication_state != Some("published") {
        return Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::PublicationState,
        });
    }
    if generation.unwrap_or_default() <= 0 {
        return Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::Generation,
        });
    }
    let Some(sha256) = sha256 else {
        return Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::Checksum,
        });
    };
    if sha256.len() != 32 || sha256 != Sha256::digest(snapshot_bytes).as_slice() {
        return Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::Checksum,
        });
    }
    Ok(())
}

/// Opens an immutable snapshot metadata artifact behind the read-only metadata
/// adapter used by snapshot mounts.
pub fn open_read_only_snapshot_meta(
    path: impl AsRef<Path>,
) -> MetaResult<Arc<ReadOnlyMetaEngine<RedbMetaEngine>>> {
    let path = path.as_ref();
    let format_info = RedbMetaEngine::read_format_info_readonly(path)?;
    ensure_supported_format_version(&format_info)?;
    let redb = Arc::new(RedbMetaEngine::open_read_only(path)?);
    let opened_format_info = redb.get_format_info()?;
    ensure_supported_format_version(&opened_format_info)?;
    if opened_format_info.format_version != format_info.format_version
        || opened_format_info.name != format_info.name
        || opened_format_info.uuid != format_info.uuid
        || opened_format_info.data_prefix != format_info.data_prefix
        || opened_format_info.block_size != format_info.block_size
    {
        return Err(MetaError::Storage(
            "snapshot metadata changed while opening".to_string(),
        ));
    }
    Ok(Arc::new(ReadOnlyMetaEngine::new(redb)))
}

#[derive(Debug, Clone, Copy)]
/// Runtime knobs that influence how a metadata engine instance is opened.
pub struct MetaOpenOptions {
    /// Whether remote-backed engines may start background polling workers.
    pub background_poll: bool,
    /// Whether this open is the checkpoint-first bootstrap of a newly
    /// discovered client.
    pub fresh_client: bool,
    /// Maximum number of PostgreSQL command connections for this client.
    /// Values above the runtime semaphore capacity are rejected.
    /// `STUDIOFS_PG_POOL_SIZE` overrides this value when set.
    pub pg_pool_size: usize,
    /// Whether to defer synchronous remote startup probes until replication runs.
    pub defer_remote_startup_probes: bool,
}

impl Default for MetaOpenOptions {
    fn default() -> Self {
        Self {
            background_poll: true,
            fresh_client: false,
            pg_pool_size: DEFAULT_PG_POOL_SIZE,
            defer_remote_startup_probes: false,
        }
    }
}

/// Validate shared [`FormatInfo`] against the shared volume format before
/// opening or importing it.
pub fn ensure_supported_format_version(info: &FormatInfo) -> MetaResult<()> {
    check_volume_format(info.format_version)?;
    info.validate_format_contract()?;
    Ok(())
}

/// Evaluate the persisted PostgreSQL shared volume format independently of its policy.
///
/// PostgreSQL stores this value as `SMALLINT`, so missing, negative, or
/// otherwise unrepresentable values are converted to the unsupported sentinel
/// instead of being accepted as a current format.
pub fn check_pg_volume_format(found: Option<i16>) -> MetaResult<()> {
    let found = found
        .and_then(|value| u16::try_from(value).ok())
        .unwrap_or_default();
    check_volume_format(found)
}

pub(crate) fn check_volume_format(found: u16) -> MetaResult<()> {
    let supported = version::SHARED_VOLUME_FORMAT;
    match compat::volume_format_refusal(supported, found) {
        None => Ok(()),
        Some(compat::ReasonCode::VolumeFormatNeedsMigration) => {
            Err(MetaError::NeedsMigration { found })
        }
        Some(_) => Err(MetaError::UnsupportedFormatVersion {
            found,
            expected: supported.current,
        }),
    }
}

/// Open metadata engine based on format settings.
pub fn open_meta_engine(path: impl AsRef<Path>) -> MetaResult<Arc<dyn MetaEngine>> {
    open_meta_engine_with_options(path, MetaOpenOptions::default())
}

/// Open metadata engine with runtime behavior overrides.
pub fn open_meta_engine_with_options(
    path: impl AsRef<Path>,
    options: MetaOpenOptions,
) -> MetaResult<Arc<dyn MetaEngine>> {
    open_meta_engine_inner(path.as_ref(), options, None)
}

/// Opens a mount with mandatory shared-controller admission. Local-only engines
/// have no controller. Administrative opens retain their existing offline policy.
pub fn open_meta_engine_for_mount(
    path: impl AsRef<Path>,
    options: MetaOpenOptions,
    access: Arc<MountAccess>,
) -> MetaResult<Arc<dyn MetaEngine>> {
    open_meta_engine_inner(path.as_ref(), options, Some(access))
}

fn open_meta_engine_inner(
    path: &Path,
    options: MetaOpenOptions,
    access: Option<Arc<MountAccess>>,
) -> MetaResult<Arc<dyn MetaEngine>> {
    #[cfg(not(feature = "postgres"))]
    let _ = options;
    #[cfg(feature = "postgres")]
    let open_shared = || {
        PgMetaEngine::open_inner(
            path,
            PgOpenOptions {
                background_poll: options.background_poll,
                fresh_client: options.fresh_client,
                pg_pool_size: options.pg_pool_size,
                defer_remote_startup_probes: options.defer_remote_startup_probes,
            },
            access.clone(),
        )
    };
    match RedbMetaEngine::read_format_info_readonly(path) {
        Ok(info) => match info.metadata.backend {
            #[cfg(feature = "postgres")]
            MetadataBackend::Postgres => {
                ensure_supported_format_version(&info)?;
                let pg = open_shared()?;
                let pg_info = pg.get_format_info()?;
                ensure_supported_format_version(&pg_info)?;
                if pg_info.metadata.backend != MetadataBackend::Postgres {
                    return Err(MetaError::Storage(
                        "metadata backend switched during PgMetaEngine open".to_string(),
                    ));
                }
                Ok(pg)
            }
            #[cfg(not(feature = "postgres"))]
            MetadataBackend::Postgres => Err(MetaError::PostgresSupportDisabled),
            #[cfg(all(feature = "postgres", feature = "redis"))]
            MetadataBackend::RedisCompatible => {
                ensure_supported_format_version(&info)?;
                let engine = open_shared()?;
                let opened_info = engine.get_format_info()?;
                ensure_supported_format_version(&opened_info)?;
                if opened_info.metadata.backend != MetadataBackend::RedisCompatible {
                    return Err(MetaError::Storage(
                        "metadata backend switched during Redis engine open".to_string(),
                    ));
                }
                Ok(engine)
            }
            #[cfg(not(all(feature = "postgres", feature = "redis")))]
            MetadataBackend::RedisCompatible => Err(MetaError::RedisMountUnsupported),
            MetadataBackend::RedbLocal => {
                ensure_supported_format_version(&info)?;
                let redb = RedbMetaEngine::open(path)?;
                let redb_info = redb.get_format_info()?;
                ensure_supported_format_version(&redb_info)?;
                if redb_info.metadata.backend != info.metadata.backend {
                    return Err(MetaError::Storage(
                        "metadata backend switched during RedbMetaEngine open".to_string(),
                    ));
                }
                Ok(Arc::new(redb))
            }
        },
        Err(MetaError::NotFormatted) => {
            let redb = RedbMetaEngine::open(path)?;
            Ok(Arc::new(redb))
        }
        // An interrupted create can leave a zero-byte file; let RedbMetaEngine::open
        // initialize it under its exclusive lock.
        Err(MetaError::RedbOpen(_))
            if std::fs::metadata(path)
                .is_ok_and(|metadata| metadata.is_file() && metadata.len() == 0) =>
        {
            let redb = RedbMetaEngine::open(path)?;
            Ok(Arc::new(redb))
        }
        Err(ref err) if err.is_redb_repair_needed() => {
            // ReadOnlyDatabase cannot repair an unclean shutdown. The writer
            // opens the existing file under the exclusive lock for recovery.
            tracing::warn!(
                "redb needs repair (read-only probe failed: {err}); \
                 attempting writable open for auto-recovery"
            );
            // Open writable to trigger redb auto-repair, read format info,
            // then drop before re-opening through the proper engine path.
            let info = {
                let redb = RedbMetaEngine::open(path)?;
                let info = redb.get_format_info()?;
                ensure_supported_format_version(&info)?;
                match info.metadata.backend {
                    // The writable open above already ran redb auto-repair, so
                    // the next open sees a clean file. Record the graph-repair
                    // decision now, even in a build that then refuses the
                    // PostgreSQL backend, or it is lost for later clients.
                    MetadataBackend::Postgres => {
                        mark_unclean_pg_local_graph(&redb, access.is_some())?;
                        #[cfg(not(feature = "postgres"))]
                        return Err(MetaError::PostgresSupportDisabled);
                    }
                    MetadataBackend::RedisCompatible => {
                        mark_unclean_pg_local_graph(&redb, access.is_some())?;
                        #[cfg(not(all(feature = "postgres", feature = "redis")))]
                        return Err(MetaError::RedisMountUnsupported);
                    }
                    MetadataBackend::RedbLocal => {}
                }
                info
                // redb dropped here — releases file lock
            };
            match info.metadata.backend {
                #[cfg(feature = "postgres")]
                MetadataBackend::Postgres => {
                    let pg = open_shared()?;
                    Ok(pg)
                }
                #[cfg(not(feature = "postgres"))]
                MetadataBackend::Postgres => Err(MetaError::PostgresSupportDisabled),
                #[cfg(all(feature = "postgres", feature = "redis"))]
                MetadataBackend::RedisCompatible => {
                    let engine = open_shared()?;
                    Ok(engine)
                }
                #[cfg(not(all(feature = "postgres", feature = "redis")))]
                MetadataBackend::RedisCompatible => Err(MetaError::RedisMountUnsupported),
                MetadataBackend::RedbLocal => {
                    let redb = RedbMetaEngine::open(path)?;
                    Ok(Arc::new(redb))
                }
            }
        }
        Err(err) => Err(err),
    }
}

/// Decide whether an unclean redb image needs the PostgreSQL graph repair.
///
/// redb recovers the last durable commit, a consistent prefix of local history.
/// That prefix stays authoritative when the publication fence was active and no
/// graph repair was in progress: every event this client published was durable
/// before publication, so the image is not older than this client's shared
/// history and serves (and later flushes) its unpublished journal like a clean
/// reopen. Otherwise the image may predate published local events, and repair
/// rebuilds it from PostgreSQL before any local authority is trusted.
fn mark_unclean_pg_local_graph(redb: &RedbMetaEngine, admission_pending: bool) -> MetaResult<()> {
    use shared_metadata::replication::local_state::{
        LOCAL_PG_NAMESPACE_VERSION_COUNTER, LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER,
        LOCAL_PG_VERSION_COUNTER, local_graph_survives_unclean_shutdown,
    };

    // The caller's writable open already cleared redb's unclean state, so a
    // failed classification must not return before the marker is stored: a
    // retry would take the clean-open path. Fall back to the repair.
    let survives = match local_graph_survives_unclean_shutdown(redb) {
        Ok(survives) => survives,
        Err(error) => {
            tracing::warn!(
                "could not classify the recovered redb image ({error}); \
                 scheduling PostgreSQL local graph repair"
            );
            false
        }
    };
    if survives {
        tracing::info!("redb recovered a fenced local graph; keeping local authority");
        return Ok(());
    }
    redb.set_counter(LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER, 1)?;
    // Auto-repair consumed the unclean signal. Persist its marker now, but let
    // open_inner reset mount cursors only after the controller admits the volume.
    if !admission_pending {
        redb.set_counter(LOCAL_PG_VERSION_COUNTER, 0)?;
        redb.set_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER, 0)?;
    }
    Ok(())
}

// A concurrent fork can retain another test's locked file description until exec,
// even with close-on-exec. Exclude child launches from immediate close/reopen checks.
#[cfg(test)]
fn test_process_guard() -> std::sync::MutexGuard<'static, ()> {
    static GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());
    GUARD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
fn test_child_output(
    command: &mut std::process::Command,
    deadline: std::time::Duration,
) -> std::process::Output {
    let _guard = test_process_guard();
    studiofs_test_support::output_within(command, deadline)
}

#[cfg(test)]
mod baseline_fixtures;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared_metadata::replication::local_state::{
        LOCAL_PG_NAMESPACE_VERSION_COUNTER, LOCAL_PG_VERSION_COUNTER,
    };

    #[test]
    fn rustcrypto_bootstrap_checkpoint_checksum() {
        let checksum = [
            0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
            0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
            0xf2, 0x00, 0x15, 0xad,
        ];
        super::validate_checkpoint_descriptor(b"abc", Some(&checksum), Some("published"), Some(1))
            .unwrap();
    }

    #[test]
    #[cfg(feature = "redis")]
    fn a_newer_redis_dump_does_not_name_postgresql() {
        let revisions = [("future-component".to_owned(), 1)].into();

        let error =
            validate_restore_schema_revisions(schema::MetadataBackend::RedisCompatible, &revisions)
                .unwrap_err()
                .to_string();

        assert!(
            error.contains("schema component `future-component` is at version 1, newer than 0"),
            "{error}"
        );
        assert!(!error.contains("PostgreSQL"), "{error}");
    }

    #[tokio::test]
    #[cfg(feature = "redis")]
    async fn redis_volume_admin_opens_under_the_binding_key_prefix() {
        let config = schema::RedisConfig {
            url: "redis://127.0.0.1:1/0".to_owned(),
            volume_id: 1,
            key_prefix: "not a valid prefix".to_owned(),
        };

        // The prefix is validated before any connection, so an error naming it
        // proves the binding's prefix, not the default one, reaches the backend.
        let error = open_redis_volume_admin(&config)
            .await
            .err()
            .expect("an invalid binding prefix must refuse");

        assert!(
            error.to_string().contains("invalid redis key prefix"),
            "{error}"
        );
    }

    #[test]
    #[cfg(not(feature = "postgres"))]
    fn postgres_factories_return_a_typed_refusal_without_support() {
        let dir = studiofs_test_support::workspace_target_tempdir("postgres-disabled-");
        let path = dir.path().join("meta.db");
        let mut format = contract_harness::contract_format_info("postgres-disabled");
        format.metadata.backend = MetadataBackend::Postgres;
        format.metadata.postgres = Some(schema::PostgresConfig {
            url: "not-loggable".into(),
            volume_id: 1,
        });
        {
            let local = RedbMetaEngine::open(&path).unwrap();
            local.set_format_info(&format).unwrap();
        }

        assert!(matches!(
            open_meta_engine(&path),
            Err(MetaError::PostgresSupportDisabled)
        ));
        assert!(matches!(
            open_remote_snapshot_backend(&format),
            Err(RemoteSnapshotAccessError::Backend(
                MetaError::PostgresSupportDisabled
            ))
        ));
        assert!(matches!(
            resolve_shared_metadata_dsn("not-loggable"),
            Err(MetaError::PostgresSupportDisabled)
        ));
        assert!(matches!(
            open_janitor_remote_backend(&mut format),
            Err(JanitorMetadataError::Backend(
                MetaError::PostgresSupportDisabled
            ))
        ));
    }

    /// An unclean PostgreSQL cache opened by a build without PostgreSQL
    /// support must still record the graph-repair marker before refusing:
    /// the writable open already ran redb auto-repair, so the next
    /// PostgreSQL-enabled open sees a clean file and cannot classify it again.
    #[test]
    #[cfg(not(feature = "postgres"))]
    fn postgres_disabled_build_marks_unclean_postgres_cache_before_refusing() {
        use crate::shared_metadata::replication::local_state::LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER;

        let dir = studiofs_test_support::workspace_target_tempdir("postgres-disabled-unclean-");
        let path = dir.path().join("meta.db");
        let mut format = contract_harness::contract_format_info("postgres-disabled-unclean");
        format.metadata.backend = MetadataBackend::Postgres;
        format.metadata.postgres = Some(schema::PostgresConfig {
            url: "not-loggable".into(),
            volume_id: 1,
        });
        {
            let local = RedbMetaEngine::open(&path).unwrap();
            local.set_format_info(&format).unwrap();
            local.set_counter(LOCAL_PG_VERSION_COUNTER, 42).unwrap();
            local
                .set_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER, 41)
                .unwrap();
            local.prepare_for_close().unwrap();
        }
        studiofs_test_support::mark_redb_repair_required(&path).unwrap();

        assert!(matches!(
            open_meta_engine(&path),
            Err(MetaError::PostgresSupportDisabled)
        ));

        let reopened = RedbMetaEngine::open(&path).unwrap();
        assert_eq!(
            (
                reopened
                    .get_counter(LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER)
                    .unwrap(),
                reopened.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(),
                reopened
                    .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
                    .unwrap(),
            ),
            (1, 0, 0),
            "the unfenced unclean image must stay marked for PostgreSQL graph repair"
        );
    }

    #[test]
    fn pg_sync_format_validator_rejects_missing_or_legacy_values() {
        assert!(check_pg_volume_format(Some(CURRENT_FORMAT_VERSION as i16,)).is_ok());

        for found in [None, Some(4), Some(-1)] {
            let err = check_pg_volume_format(found).unwrap_err();
            assert!(matches!(
                err,
                MetaError::UnsupportedFormatVersion {
                    expected: CURRENT_FORMAT_VERSION,
                    ..
                }
            ));
            let message = err.to_string();
            assert!(message.contains("preserve local caches and backups"));
            assert!(message.contains("matching StudioFS binary"));
        }
    }

    #[test]
    fn format_info_decode_reports_malformed_payloads() {
        for bytes in [
            b"".as_slice(),
            b"{".as_slice(),
            br#"{"name":"missing-version"}"#.as_slice(),
        ] {
            assert!(matches!(
                decode_format_info(bytes),
                Err(MetaError::Serialization(_))
            ));
        }
    }

    #[tokio::test]
    async fn shared_volume_admin_backend_rejects_local_only_volume_before_connecting() {
        let mut format_info = baseline_fixtures::fixture_format_info();
        format_info.metadata.backend = schema::MetadataBackend::RedbLocal;
        // An unparseable DSN would surface a different error if a connection were attempted.
        format_info.metadata.postgres = Some(schema::PostgresConfig {
            url: "not a dsn".to_owned(),
            volume_id: 1,
        });
        let Err(error) = open_shared_volume_admin_backend(&format_info).await else {
            panic!("local-only volume must be rejected");
        };
        assert!(
            matches!(&error, MetaError::Storage(message)
                if message == "volume settings require a PostgreSQL-backed volume"),
            "{error:?}"
        );
    }

    fn baseline_format_info_json() -> serde_json::Value {
        serde_json::to_value(baseline_fixtures::fixture_format_info()).unwrap()
    }

    fn assert_upgrade_required(bytes: &[u8], expected: &UpgradeRequiredReason) {
        let error = decode_format_info(bytes).unwrap_err();
        assert!(
            matches!(&error, MetaError::UpgradeRequired { reason } if reason == expected),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains("upgrade required"), "{message}");
        assert!(!message.contains("sfs-fixture-secret"), "{message}");
        assert!(!message.contains("postgres://"), "{message}");
    }

    #[test]
    fn format_info_decode_reports_unknown_field_as_upgrade_required() {
        let mut baseline = baseline_format_info_json();
        baseline["metadata"]["remote"] = serde_json::json!({
            "endpoint": "http://127.0.0.1:9000",
            "bucket": "metadata",
            "access_key": "fixture-access",
            "secret_key": "sfs-fixture-secret",
            "region": "us-east-1",
        });
        for pointer in [
            "",
            "/metadata",
            "/metadata/remote",
            "/metadata/postgres",
            "/encryption",
        ] {
            let mut json = baseline.clone();
            json.pointer_mut(pointer)
                .and_then(serde_json::Value::as_object_mut)
                .unwrap_or_else(|| panic!("object at {pointer:?}"))
                .insert("successor_field".to_string(), serde_json::json!(true));
            assert_upgrade_required(
                &serde_json::to_vec(&json).unwrap(),
                &UpgradeRequiredReason::UnknownFormatInfoField {
                    field: "successor_field".to_string(),
                },
            );
        }
    }

    #[test]
    fn format_info_decode_reports_unknown_backend_as_upgrade_required() {
        let mut json = baseline_format_info_json();
        json["metadata"]["backend"] = serde_json::json!("redis");
        assert_upgrade_required(
            &serde_json::to_vec(&json).unwrap(),
            &UpgradeRequiredReason::UnknownFormatInfoVariant {
                variant: "redis".to_string(),
            },
        );
    }

    /// 0.2.5/0.2.6 readers know only these backends; a Redis volume must reach
    /// them as a typed `UpgradeRequired`, not a generic decode error.
    #[test]
    fn redis_format_info_is_upgrade_required_for_pre_redis_readers() {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum PreRedisBackend {
            RedbLocal,
            Postgres,
        }
        #[derive(serde::Deserialize)]
        struct PreRedisMetadata {
            #[serde(rename = "backend")]
            _backend: PreRedisBackend,
        }

        let mut info: FormatInfo = serde_json::from_value(baseline_format_info_json()).unwrap();
        info.metadata = schema::MetadataConfig {
            backend: MetadataBackend::RedisCompatible,
            remote: None,
            postgres: None,
            redis: Some(schema::RedisConfig {
                url: "rediss://app:hunter2@cache.local:6380/0".to_string(),
                volume_id: 9,
                key_prefix: "sfs:v1".to_string(),
            }),
        };
        let bytes = serde_json::to_vec(&info).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let error = serde_json::from_value::<PreRedisMetadata>(json["metadata"].clone())
            .err()
            .expect("pre-Redis readers refuse the new backend");
        assert!(matches!(
            format_info_decode_error(error),
            MetaError::UpgradeRequired {
                reason: UpgradeRequiredReason::UnknownFormatInfoVariant { ref variant }
            } if variant == "redis_compatible"
        ));

        let decoded = decode_format_info(&bytes).expect("current readers decode Redis volumes");
        assert_eq!(decoded.metadata.shared_volume_id(), Some(9));
        assert!(decoded.metadata.backend.is_shared_remote());
        assert!(!format!("{:?}", decoded.metadata).contains("hunter2"));
    }

    #[test]
    fn postgres_format_info_omits_redis_binding() {
        let info: FormatInfo = serde_json::from_value(baseline_format_info_json()).unwrap();
        let json = serde_json::to_value(&info).unwrap();
        assert!(json["metadata"].get("redis").is_none());
    }

    #[test]
    fn format_info_decode_redacts_non_identifier_backend_names() {
        let mut json = baseline_format_info_json();
        json["metadata"]["backend"] = serde_json::json!("future\nbackend");
        assert_upgrade_required(
            &serde_json::to_vec(&json).unwrap(),
            &UpgradeRequiredReason::UnknownFormatInfoVariant {
                variant: "<redacted>".to_string(),
            },
        );
    }

    #[test]
    fn format_info_decode_redacts_malformed_field_values() {
        let mut json = baseline_format_info_json();
        json["metadata"]["postgres"]["volume_id"] = serde_json::json!("fixture-private-value");
        let error = decode_format_info(&serde_json::to_vec(&json).unwrap()).unwrap_err();
        assert!(matches!(error, MetaError::Serialization(_)));
        assert!(!format!("{error}").contains("fixture-private-value"));
        assert!(!format!("{error:?}").contains("fixture-private-value"));
    }

    #[test]
    fn format_info_version_is_checked_before_unknown_fields() {
        let mut json = baseline_format_info_json();
        json["format_version"] = serde_json::json!(5);
        json["successor_field"] = serde_json::json!(true);
        assert!(matches!(
            decode_format_info(&serde_json::to_vec(&json).unwrap()),
            Err(MetaError::NeedsMigration { found: 5 })
        ));
    }

    #[test]
    fn persisted_version_gates_distinguish_volume_and_checkpoint_fields() {
        use crate::snapshot::ServingCheckpoint;

        // A newer serving checkpoint format is still outside the serving schema
        // range, and a shared volume's version is outside both checkpoint ranges.
        let checkpoint_format = ServingCheckpoint::FORMAT_VERSION;
        let checkpoint_schema = ServingCheckpoint::SCHEMA_VERSION;
        let info = baseline_fixtures::fixture_format_info();
        let volume_format = i16::try_from(info.format_version).unwrap();
        assert!(ServingCheckpoint::supports_format_version(
            checkpoint_format
        ));
        assert!(ServingCheckpoint::supports_schema_version(
            checkpoint_schema
        ));
        assert!(!ServingCheckpoint::supports_schema_version(
            checkpoint_format
        ));
        assert!(!ServingCheckpoint::supports_format_version(volume_format));
        assert!(!ServingCheckpoint::supports_schema_version(volume_format));

        let dir = studiofs_test_support::workspace_target_tempdir("version-gates-");
        let path = dir.path().join("metadata.redb");
        let redb = RedbMetaEngine::open(&path).unwrap();
        redb.set_format_info(&info).unwrap();
        drop(redb);
        let local = RedbMetaEngine::read_format_info_readonly(&path).unwrap();
        assert_eq!(local.format_version, info.format_version);
        check_pg_volume_format(Some(volume_format)).unwrap();
        assert!(matches!(
            check_pg_volume_format(Some(checkpoint_format)),
            Err(MetaError::UnsupportedFormatVersion { .. } | MetaError::NeedsMigration { .. })
        ));
    }

    #[test]
    fn bootstrap_descriptor_keeps_format_info_upgrade_required() {
        let mut json = baseline_format_info_json();
        json["successor_field"] = serde_json::json!(true);
        let checkpoint_bytes = b"checkpoint".to_vec();
        let descriptor = BootstrapCheckpointDescriptor {
            volume_id: 1,
            volume_uuid: baseline_fixtures::fixture_format_info().uuid,
            format_info_bytes: serde_json::to_vec(&json).unwrap(),
            metadata_format_version: version::SHARED_VOLUME_FORMAT.current,
            remote_head_version: 1,
            checkpoint_version: 1,
            checkpoint_encoding: None,
            checkpoint_sha256: Sha256::digest(&checkpoint_bytes).to_vec(),
            checkpoint_bytes,
            publication_state: "published".to_string(),
            publication_generation: 1,
        };
        let error = descriptor.validate_and_decode().unwrap_err();
        assert!(
            matches!(
                error,
                MetaError::UpgradeRequired {
                    reason: UpgradeRequiredReason::UnknownFormatInfoField { .. }
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            PgSyncFailure::from_error(&error),
            PgSyncFailure::UpgradeRequired
        );
    }

    #[test]
    fn format_info_decode_rejects_zero_block_size() {
        let mut info = FormatInfo::new(
            "volume".to_string(),
            "volume-uuid".to_string(),
            FormatInfoDataStore {
                endpoint: String::new(),
                bucket: String::new(),
                access_key: String::new(),
                secret_key: String::new(),
                region: String::new(),
            },
            1,
        )
        .expect("construct format info");
        info.block_size = 0;
        let bytes = serde_json::to_vec(&info).expect("serialize format info");

        assert!(matches!(
            decode_format_info(&bytes),
            Err(MetaError::InvalidFormatConfig(
                FormatInfoError::ZeroBlockSize
            ))
        ));
    }

    #[test]
    fn format_info_decode_rejects_tiny_nonzero_block_size() {
        let mut info = FormatInfo::new(
            "volume".to_string(),
            "volume-uuid".to_string(),
            FormatInfoDataStore {
                endpoint: String::new(),
                bucket: String::new(),
                access_key: String::new(),
                secret_key: String::new(),
                region: String::new(),
            },
            1,
        )
        .expect("construct format info");
        info.block_size = 1;
        let bytes = serde_json::to_vec(&info).expect("serialize format info");

        assert!(matches!(
            decode_format_info(&bytes),
            Err(MetaError::InvalidFormatConfig(
                FormatInfoError::BlockSizeBelowMinimum {
                    block_size_bytes: 1,
                    ..
                }
            ))
        ));
    }

    #[test]
    fn format_info_decode_rejects_block_size_above_supported_maximum() {
        let mut info = FormatInfo::new(
            "volume".to_string(),
            "volume-uuid".to_string(),
            FormatInfoDataStore {
                endpoint: String::new(),
                bucket: String::new(),
                access_key: String::new(),
                secret_key: String::new(),
                region: String::new(),
            },
            4,
        )
        .expect("construct format info at maximum supported block size");
        info.block_size = 5 * 1024 * 1024;
        let bytes = serde_json::to_vec(&info).expect("serialize format info");

        assert!(matches!(
            decode_format_info(&bytes),
            Err(MetaError::InvalidFormatConfig(
                FormatInfoError::BlockSizeAboveMaximum {
                    block_size_bytes,
                    maximum_bytes,
                }
            )) if block_size_bytes == 5 * BYTES_PER_MIB
                && maximum_bytes == 4 * BYTES_PER_MIB
        ));
    }

    #[test]
    fn encryption_contract_errors_still_convert_to_meta_error() {
        let error = MetaError::from(schema::EncryptionContractError::Disabled);

        assert!(matches!(
            error,
            MetaError::InvalidFormatConfig(schema::FormatInfoError::Encryption(
                schema::EncryptionContractError::Disabled
            ))
        ));
    }

    #[test]
    fn checkpoint_descriptor_validator_reports_each_invalid_field() {
        let bytes = b"checkpoint";
        let digest = Sha256::digest(bytes);

        let cases = [
            (
                Some(1),
                Some(digest.as_slice()),
                Some("pending"),
                CheckpointDescriptorFailure::PublicationState,
            ),
            (
                Some(0),
                Some(digest.as_slice()),
                Some("published"),
                CheckpointDescriptorFailure::Generation,
            ),
            (
                Some(1),
                Some(&[0; 32][..]),
                Some("published"),
                CheckpointDescriptorFailure::Checksum,
            ),
        ];

        for (generation, checksum, publication_state, reason) in cases {
            let error =
                validate_checkpoint_descriptor(bytes, checksum, publication_state, generation)
                    .unwrap_err();
            assert!(matches!(
                error,
                MetaError::InvalidCheckpointDescriptor { reason: actual } if actual == reason
            ));
        }
    }

    #[test]
    fn checkpoint_descriptor_validator_rejects_missing_or_malformed_checksum() {
        let bytes = b"checkpoint";
        for checksum in [None, Some(&[0; 31][..])] {
            let error = validate_checkpoint_descriptor(bytes, checksum, Some("published"), Some(1))
                .unwrap_err();
            assert!(matches!(
                error,
                MetaError::InvalidCheckpointDescriptor {
                    reason: CheckpointDescriptorFailure::Checksum
                }
            ));
        }

        let digest = Sha256::digest(bytes);
        let error = validate_checkpoint_descriptor(
            bytes,
            Some(digest.as_slice()),
            Some("published"),
            Some(-1),
        )
        .unwrap_err();
        assert!(matches!(
            error,
            MetaError::InvalidCheckpointDescriptor {
                reason: CheckpointDescriptorFailure::Generation
            }
        ));
    }

    #[test]
    fn newer_format_error_includes_upgrade_guidance() {
        let error = MetaError::UnsupportedFormatVersion {
            found: CURRENT_FORMAT_VERSION + 1,
            expected: CURRENT_FORMAT_VERSION,
        };

        let message = error.to_string();
        assert!(message.contains("matching StudioFS binary"));
        assert!(message.contains("preserve local caches and backups"));
        assert!(!message.contains("recreate"));
    }

    #[test]
    fn test_open_meta_engine_missing_file_creates_redb() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let path = dir.path().join("missing-meta.db");
        assert!(!path.exists());

        let engine = open_meta_engine_with_options(
            &path,
            MetaOpenOptions {
                background_poll: false,
                ..Default::default()
            },
        )
        .expect("open missing metadata path");

        let info = engine.get_format_info();
        assert!(matches!(info, Err(MetaError::NotFormatted)));
    }

    #[test]
    fn pg_repair_reset_preserves_client_slot_and_local_flush_position() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let path = dir.path().join("pg-repair-reset.db");
        let redb = RedbMetaEngine::open(&path).expect("open redb");

        redb.set_counter(LOCAL_PG_VERSION_COUNTER, 42)
            .expect("seed pg replay position");
        redb.set_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER, 41)
            .expect("seed pg namespace position");
        redb.set_counter(crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ, 7)
            .expect("seed local flush position");
        redb.set_counter("pgClientSlotPlusOne", 3)
            .expect("seed client slot");

        redb.set_counter(LOCAL_PG_VERSION_COUNTER, 0)
            .expect("reset pg replay position");
        redb.set_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER, 0)
            .expect("reset pg namespace position");

        assert_eq!(
            redb.get_counter(LOCAL_PG_VERSION_COUNTER)
                .expect("pg replay position"),
            0
        );
        assert_eq!(
            redb.get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
                .expect("pg namespace position"),
            0
        );
        assert_eq!(
            redb.get_counter(crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ)
                .expect("local flush position"),
            7,
            "repair reset must not make already-flushed local events publish again"
        );
        assert_eq!(
            redb.get_counter("pgClientSlotPlusOne")
                .expect("client slot"),
            3,
            "repair reset must keep the stable client identity for self-batch detection"
        );
    }

    #[cfg(feature = "postgres")]
    fn unclean_pg_image(name: &str, fence: u64, repair: u64) -> (impl Sized, RedbMetaEngine) {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let redb = RedbMetaEngine::open(dir.path().join(name)).expect("open redb");
        redb.set_counter(crate::pg_engine::LOCAL_PG_PUBLICATION_FENCE_COUNTER, fence)
            .expect("seed publication fence");
        redb.set_counter(
            crate::pg_engine::LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER,
            repair,
        )
        .expect("seed repair marker");
        redb.set_counter(LOCAL_PG_VERSION_COUNTER, 42)
            .expect("seed pg replay position");
        redb.set_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER, 41)
            .expect("seed pg namespace position");
        (dir, redb)
    }

    #[cfg(feature = "postgres")]
    fn repair_state(redb: &RedbMetaEngine) -> (u64, u64, u64) {
        (
            redb.get_counter(crate::pg_engine::LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER)
                .unwrap(),
            redb.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(),
            redb.get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
                .unwrap(),
        )
    }

    #[test]
    #[cfg(feature = "postgres")]
    fn fenced_unclean_pg_image_keeps_local_graph_without_postgres_repair() {
        let (_dir, redb) = unclean_pg_image("fenced.db", 1, 0);
        mark_unclean_pg_local_graph(&redb, false).expect("classify unclean image");
        assert_eq!(
            repair_state(&redb),
            (0, 42, 41),
            "a fenced image must reopen from its own cursors, not wait for PostgreSQL"
        );
    }

    #[test]
    #[cfg(feature = "postgres")]
    fn unfenced_or_repairing_unclean_pg_image_still_requires_repair() {
        for (name, fence, repair) in [("legacy.db", 0, 0), ("repairing.db", 1, 1)] {
            let (_dir, redb) = unclean_pg_image(name, fence, repair);
            mark_unclean_pg_local_graph(&redb, true).expect("classify before mount admission");
            assert_eq!(repair_state(&redb), (1, 42, 41), "{name}");
            mark_unclean_pg_local_graph(&redb, false).expect("classify unclean image");
            assert_eq!(repair_state(&redb), (1, 0, 0), "{name}");
        }
    }

    #[test]
    fn storage_repair_text_is_not_treated_as_a_typed_repair_error() {
        assert!(!MetaError::Storage("Database repair aborted".to_string()).is_redb_repair_needed());
        assert!(!MetaError::RepairRequired("unrelated repair".to_owned()).is_redb_repair_needed());
        assert!(MetaError::RedbRepairRequired.is_redb_repair_needed());
    }
}

#[cfg(test)]
mod redis_url_dispatch_tests {
    use super::is_redis_url;

    #[test]
    fn is_redis_url_matches_redis_schemes_case_insensitively_only() {
        assert!(is_redis_url("redis://h:6379/0"));
        assert!(is_redis_url("rediss://h"));
        assert!(is_redis_url("REDIS://h"));
        assert!(is_redis_url("RedisS://h"));
        assert!(!is_redis_url("postgres://u:p@h/db"));
        assert!(!is_redis_url("redis:h"));
        assert!(!is_redis_url("host=h redis://x"));
        assert!(!is_redis_url(""));
    }
}
