//! Backend-neutral handle uniting PostgreSQL and Redis-compatible shared
//! metadata adapters behind the SFS-1034 port traits (SFS-1168).

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use crate::client_sessions::ClientSession;
use crate::compat::ClientCapabilities;
use crate::engine::{MetaError, MetaResult};
use crate::schema::{
    FileLockLease, FileLockLeaseAcquireOutcome, FileLockLeaseReleaseOutcome,
    FileLockLeaseRenewOutcome, FormatInfo, HardLockKind, MetadataBackend,
};
use crate::shared_metadata::capabilities::SharedBackendProfile;
#[cfg(feature = "redis")]
use crate::shared_metadata::error::SharedMetadataError;
use crate::shared_metadata::ports::{
    SharedAllocatorPort, SharedChangeNotificationPort, SharedChangeSubscription,
    SharedCheckpointPort, SharedEventLogPort, SharedFileLockPort, SharedMetadataFuture,
    SharedRetainedAuthorityPort, SharedSessionPort, SharedVolumeBootstrapPort,
    SharedVolumeSettingsPort,
};
use crate::shared_metadata::types::{
    AllocatorNamespacePair, ChangeNotificationScope, CheckpointPublishRequest,
    CheckpointPublishResponse, CompatibleCheckpointQuery, CompatibleCheckpointResult,
    EventLogPruneRequest, EventLogPruneResponse, LeaseToken, PayloadUploadWatermark,
    PublicationFence, PublishEventBatchRequest, PublishEventBatchResponse, RemoteCallContext,
    ReplayPage, ReplayPageRequest, SessionLease, SessionRegistrationRequest,
    SharedS3SettingsUpdateRequest, SharedVolumeIdentity, VolumeHeadState, VolumeSettingsCasOutcome,
    VolumeSettingsCasRequest,
};
use crate::trash::{RetainedEntry, VolumeSettings};
use crate::types::Ino;
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, VolumeProtocol,
};

use super::janitor::PgJanitorLock;
use super::runtime::PgConnectionPool;
use super::shared_adapter::PgSharedMetadataAdapter;
use super::{PgMetaEngine, StartupSchemaValidation};

/// Refuses a PostgreSQL-only operation on another shared backend.
pub(super) fn postgres_only(operation: &'static str) -> MetaError {
    MetaError::Storage(format!(
        "{operation} is only supported on PostgreSQL-backed volumes"
    ))
}

/// Held per-volume global janitor exclusion lock for either shared backend.
pub(super) enum SharedJanitorLock {
    Postgres(PgJanitorLock),
    #[cfg(feature = "redis")]
    Redis(super::janitor::HeldJanitorLease),
}

/// Unified handle to the active shared metadata backend adapter.
///
/// Implements every SFS-1034 port trait used by `PgMetaEngine`'s mount,
/// replication, checkpoint, session, file-lock, and notification paths.
#[derive(Clone)]
pub(super) enum SharedBackendHandle {
    Postgres {
        adapter: PgSharedMetadataAdapter,
        command_pool: Arc<PgConnectionPool>,
        connect_timeout: Duration,
        command_timeout: Duration,
    },
    #[cfg(feature = "redis")]
    Redis {
        adapter: Arc<crate::redis_engine::RedisEventLogAdapter>,
        command_timeout: Duration,
    },
}

impl SharedBackendHandle {
    pub(super) fn postgres(
        command_pool: Arc<PgConnectionPool>,
        connect_timeout: Duration,
        command_timeout: Duration,
    ) -> Self {
        let adapter = PgSharedMetadataAdapter::new(Arc::clone(&command_pool), command_timeout);
        Self::Postgres {
            adapter,
            command_pool,
            connect_timeout,
            command_timeout,
        }
    }

    #[cfg(feature = "redis")]
    pub(super) fn redis(
        adapter: Arc<crate::redis_engine::RedisEventLogAdapter>,
        command_timeout: Duration,
    ) -> Self {
        Self::Redis {
            adapter,
            command_timeout,
        }
    }

    pub(super) fn backend_kind(&self) -> MetadataBackend {
        match self {
            Self::Postgres { .. } => MetadataBackend::Postgres,
            #[cfg(feature = "redis")]
            Self::Redis { .. } => MetadataBackend::RedisCompatible,
        }
    }

    pub(super) fn port_deadline_budget(&self) -> Duration {
        match self {
            Self::Postgres {
                command_pool,
                command_timeout,
                ..
            } => command_pool.port_deadline_budget(*command_timeout),
            #[cfg(feature = "redis")]
            Self::Redis {
                command_timeout, ..
            } => *command_timeout,
        }
    }

    pub(super) fn postgres_pool(&self) -> Option<&Arc<PgConnectionPool>> {
        match self {
            Self::Postgres { command_pool, .. } => Some(command_pool),
            #[cfg(feature = "redis")]
            Self::Redis { .. } => None,
        }
    }

    /// The PostgreSQL DSN; a typed refusal on other backends.
    pub(super) fn postgres_url(&self, operation: &'static str) -> MetaResult<&str> {
        self.postgres_pool()
            .map(|pool| pool.postgres_url())
            .ok_or_else(|| postgres_only(operation))
    }

    #[cfg(feature = "redis")]
    pub(super) fn redis_adapter(&self) -> Option<&Arc<crate::redis_engine::RedisEventLogAdapter>> {
        match self {
            Self::Postgres { .. } => None,
            Self::Redis { adapter, .. } => Some(adapter),
        }
    }

    /// Builds the adapter used by the dedicated file-lock notification thread.
    ///
    /// PostgreSQL requires a private single-connection pool bound to that
    /// thread's Tokio runtime. Redis shares the engine adapter: its pooled
    /// connections live on the process-wide Redis connection runtime, not on
    /// the runtime that opened them (`redis_transport::connect`).
    pub(super) fn lock_notify_adapter(&self) -> MetaResult<Arc<Self>> {
        match self {
            Self::Postgres {
                command_pool,
                connect_timeout,
                command_timeout,
                ..
            } => {
                let pool = Arc::new(PgConnectionPool::new(
                    command_pool.postgres_url().to_owned(),
                    *connect_timeout,
                    *command_timeout,
                    1,
                )?);
                Ok(Arc::new(Self::postgres(
                    pool,
                    *connect_timeout,
                    *command_timeout,
                )))
            }
            #[cfg(feature = "redis")]
            Self::Redis { .. } => Ok(Arc::new(self.clone())),
        }
    }

    /// Validates remote schema/layout at mount time without installing anything.
    pub(super) fn validate_startup_schema(
        &self,
        volume_id: i64,
    ) -> MetaResult<StartupSchemaValidation> {
        match self {
            Self::Postgres {
                command_pool,
                connect_timeout,
                command_timeout,
                ..
            } => PgMetaEngine::validate_postgres_schema(
                command_pool.postgres_url(),
                volume_id,
                *connect_timeout,
                *command_timeout,
            ),
            #[cfg(feature = "redis")]
            Self::Redis {
                adapter,
                command_timeout,
            } => {
                let adapter = Arc::clone(adapter);
                let timeout = *command_timeout;
                PgMetaEngine::run_async_once(async move {
                    let ctx = RemoteCallContext::with_timeout(
                        timeout,
                        tokio_util::sync::CancellationToken::new(),
                    );
                    match adapter.validate_layout_and_library(&ctx).await {
                        Ok(()) => Ok(StartupSchemaValidation::Available),
                        Err(error) => {
                            let meta_error = error.into_meta_error();
                            if meta_error.is_reachability_error() {
                                Ok(StartupSchemaValidation::Fallback(meta_error))
                            } else {
                                Err(meta_error)
                            }
                        }
                    }
                })
            }
        }
    }

    /// Fail-closed check that the Redis layout and Lua library match this
    /// binary, run whenever remote format validation is (re)established.
    /// PostgreSQL keeps its existing startup-only schema check.
    pub(super) async fn revalidate_remote_layout(&self, ctx: &RemoteCallContext) -> MetaResult<()> {
        match self {
            Self::Postgres { .. } => {
                let _ = ctx;
                Ok(())
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter
                .validate_layout_and_library(ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error),
        }
    }

    /// Reads the authoritative remote volume UUID even before a checkpoint has
    /// populated shared `format_info`.
    pub(super) async fn fetch_remote_uuid(&self, volume_id: i64) -> MetaResult<String> {
        match self {
            Self::Postgres {
                command_pool,
                command_timeout,
                ..
            } => {
                PgMetaEngine::with_postgres_client_timeout(
                    Arc::clone(command_pool),
                    *command_timeout,
                    "fetch volume uuid",
                    move |client| {
                        Box::pin(async move {
                            let row = client
                                .query_opt("SELECT uuid FROM volumes WHERE vol = $1", &[&volume_id])
                                .await
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres volume uuid query failed",
                                        e,
                                    )
                                })?;
                            let row = row.ok_or_else(|| {
                                MetaError::Storage(format!(
                                    "volume id {} not found in postgres",
                                    volume_id
                                ))
                            })?;
                            Ok(row.get::<_, String>(0))
                        })
                    },
                )
                .await
            }
            #[cfg(feature = "redis")]
            Self::Redis {
                adapter,
                command_timeout,
            } => {
                let ctx = RemoteCallContext::with_timeout(
                    *command_timeout,
                    tokio_util::sync::CancellationToken::new(),
                );
                adapter
                    .fetch_volume_uuid(volume_id, &ctx)
                    .await
                    .map_err(SharedMetadataError::into_meta_error)
            }
        }
    }

    /// Ensures the Redis adapter has `(client_slot, last_acked_slot_seq)` bound
    /// for `volume_id`. No-op on PostgreSQL.
    pub(super) async fn ensure_client_slot_bound(
        &self,
        volume_id: i64,
        client_slot: u64,
        freshly_reserved: bool,
    ) -> MetaResult<()> {
        match self {
            Self::Postgres { .. } => {
                let _ = (volume_id, client_slot, freshly_reserved);
                Ok(())
            }
            #[cfg(feature = "redis")]
            Self::Redis {
                adapter,
                command_timeout,
            } => {
                if !freshly_reserved
                    && adapter
                        .next_batch_identity(volume_id)
                        .is_some_and(|identity| identity.client_slot == client_slot)
                {
                    return Ok(());
                }
                let last_acked_slot_seq = if freshly_reserved {
                    0
                } else {
                    let ctx = RemoteCallContext::with_timeout(
                        *command_timeout,
                        tokio_util::sync::CancellationToken::new(),
                    );
                    adapter
                        .read_client_ack_seq(volume_id, client_slot, &ctx)
                        .await
                        .map_err(SharedMetadataError::into_meta_error)?
                };
                adapter
                    .bind_client_slot(volume_id, client_slot, last_acked_slot_seq)
                    .map_err(SharedMetadataError::into_meta_error)
            }
        }
    }
}

impl SharedVolumeBootstrapPort for SharedBackendHandle {
    fn backend_profile(&self) -> SharedBackendProfile {
        match self {
            Self::Postgres { adapter, .. } => adapter.backend_profile(),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.backend_profile(),
        }
    }

    fn resolve_volume<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SharedVolumeIdentity> {
        match self {
            Self::Postgres { adapter, .. } => adapter.resolve_volume(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.resolve_volume(volume_id, ctx),
        }
    }

    fn read_volume_protocol<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<VolumeProtocol>> {
        match self {
            Self::Postgres { adapter, .. } => adapter.read_volume_protocol(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.read_volume_protocol(volume_id, ctx),
        }
    }

    fn inspect_cutover_dry_run<'a>(
        &'a self,
        volume_id: i64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.inspect_cutover_dry_run(volume_id, request, actor, local, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.inspect_cutover_dry_run(volume_id, request, actor, local, ctx)
            }
        }
    }

    fn execute_feature_cutover<'a>(
        &'a self,
        volume_id: i64,
        expected_epoch: u64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        actor_id: &'a str,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport> {
        match self {
            Self::Postgres { adapter, .. } => adapter.execute_feature_cutover(
                volume_id,
                expected_epoch,
                request,
                actor,
                actor_id,
                local,
                ctx,
            ),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.execute_feature_cutover(
                volume_id,
                expected_epoch,
                request,
                actor,
                actor_id,
                local,
                ctx,
            ),
        }
    }

    fn read_compatible_checkpoint<'a>(
        &'a self,
        volume_id: i64,
        query: &'a CompatibleCheckpointQuery,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CompatibleCheckpointResult> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.read_compatible_checkpoint(volume_id, query, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => SharedVolumeBootstrapPort::read_compatible_checkpoint(
                adapter.as_ref(),
                volume_id,
                query,
                ctx,
            ),
        }
    }
}

impl SharedEventLogPort for SharedBackendHandle {
    fn validate_publication_session<'a>(
        &'a self,
        volume_id: i64,
        fence: &'a PublicationFence,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.validate_publication_session(volume_id, fence, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.validate_publication_session(volume_id, fence, ctx)
            }
        }
    }

    fn publish_event_batch<'a>(
        &'a self,
        request: &'a PublishEventBatchRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, PublishEventBatchResponse> {
        match self {
            Self::Postgres { adapter, .. } => adapter.publish_event_batch(request, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.publish_event_batch(request, ctx),
        }
    }

    fn read_head_state<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeHeadState> {
        match self {
            Self::Postgres { adapter, .. } => adapter.read_head_state(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.read_head_state(volume_id, ctx),
        }
    }

    fn read_event_page<'a>(
        &'a self,
        request: &'a ReplayPageRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ReplayPage> {
        match self {
            Self::Postgres { adapter, .. } => adapter.read_event_page(request, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.read_event_page(request, ctx),
        }
    }
}

impl SharedCheckpointPort for SharedBackendHandle {
    fn claim_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.claim_checkpoint_lease(volume_id, owner, ttl, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.claim_checkpoint_lease(volume_id, owner, ttl, ctx)
            }
        }
    }

    fn release_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.release_checkpoint_lease(volume_id, lease, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.release_checkpoint_lease(volume_id, lease, ctx),
        }
    }

    fn publish_checkpoint<'a>(
        &'a self,
        request: &'a CheckpointPublishRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CheckpointPublishResponse> {
        match self {
            Self::Postgres { adapter, .. } => adapter.publish_checkpoint(request, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.publish_checkpoint(request, ctx),
        }
    }

    fn prune_event_log<'a>(
        &'a self,
        request: &'a EventLogPruneRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<EventLogPruneResponse>> {
        match self {
            Self::Postgres { adapter, .. } => adapter.prune_event_log(request, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.prune_event_log(request, ctx),
        }
    }
}

impl SharedSessionPort for SharedBackendHandle {
    fn register_session<'a>(
        &'a self,
        request: &'a SessionRegistrationRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        match self {
            Self::Postgres { adapter, .. } => adapter.register_session(request, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.register_session(request, ctx),
        }
    }

    fn renew_session<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a SessionLease,
        policy_epoch: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.renew_session(volume_id, lease, policy_epoch, ttl, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.renew_session(volume_id, lease, policy_epoch, ttl, ctx)
            }
        }
    }

    fn close_session<'a>(
        &'a self,
        volume_id: i64,
        session_id: Uuid,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.close_session(volume_id, session_id, owner, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.close_session(volume_id, session_id, owner, ctx),
        }
    }

    fn list_sessions<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<ClientSession>> {
        match self {
            Self::Postgres { adapter, .. } => adapter.list_sessions(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.list_sessions(volume_id, ctx),
        }
    }

    fn prune_expired_sessions<'a>(
        &'a self,
        volume_id: i64,
        retention: Duration,
        max_sessions: usize,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.prune_expired_sessions(volume_id, retention, max_sessions, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.prune_expired_sessions(volume_id, retention, max_sessions, ctx)
            }
        }
    }
}

impl SharedAllocatorPort for SharedBackendHandle {
    fn reserve_client_slot<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        match self {
            Self::Postgres { adapter, .. } => adapter.reserve_client_slot(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.reserve_client_slot(volume_id, ctx),
        }
    }

    fn reserve_allocator_namespaces<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, AllocatorNamespacePair> {
        match self {
            Self::Postgres { adapter, .. } => adapter.reserve_allocator_namespaces(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.reserve_allocator_namespaces(volume_id, ctx),
        }
    }

    fn advance_payload_upload_watermark<'a>(
        &'a self,
        volume_id: i64,
        watermark: PayloadUploadWatermark,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.advance_payload_upload_watermark(volume_id, watermark, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.advance_payload_upload_watermark(volume_id, watermark, ctx)
            }
        }
    }
}

impl SharedFileLockPort for SharedBackendHandle {
    fn read_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<FileLockLease>> {
        match self {
            Self::Postgres { adapter, .. } => adapter.read_file_lock(volume_id, ino, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.read_file_lock(volume_id, ino, ctx),
        }
    }

    fn acquire_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        kind: HardLockKind,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseAcquireOutcome> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.acquire_file_lock(volume_id, ino, owner, kind, ttl, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.acquire_file_lock(volume_id, ino, owner, kind, ttl, ctx)
            }
        }
    }

    fn renew_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        expected_generation: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseRenewOutcome> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.renew_file_lock(volume_id, ino, owner, expected_generation, ttl, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.renew_file_lock(volume_id, ino, owner, expected_generation, ttl, ctx)
            }
        }
    }

    fn release_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseReleaseOutcome> {
        match self {
            Self::Postgres { adapter, .. } => adapter.release_file_lock(volume_id, ino, owner, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.release_file_lock(volume_id, ino, owner, ctx),
        }
    }
}

impl SharedChangeNotificationPort for SharedBackendHandle {
    fn subscribe<'a>(
        &'a self,
        volume_id: i64,
        scope: ChangeNotificationScope,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Box<dyn SharedChangeSubscription>> {
        match self {
            Self::Postgres { adapter, .. } => adapter.subscribe(volume_id, scope, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.subscribe(volume_id, scope, ctx),
        }
    }
}

impl SharedRetainedAuthorityPort for SharedBackendHandle {
    fn list_retained_authority<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<RetainedEntry>> {
        match self {
            Self::Postgres { adapter, .. } => adapter.list_retained_authority(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.list_retained_authority(volume_id, ctx),
        }
    }

    fn read_retained_authority_receipts<'a>(
        &'a self,
        volume_id: i64,
        receipts: &'a [Ino],
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<RetainedEntry>> {
        match self {
            Self::Postgres { adapter, .. } => {
                adapter.read_retained_authority_receipts(volume_id, receipts, ctx)
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                adapter.read_retained_authority_receipts(volume_id, receipts, ctx)
            }
        }
    }
}

impl SharedVolumeSettingsPort for SharedBackendHandle {
    fn read_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettings> {
        match self {
            Self::Postgres { adapter, .. } => adapter.read_volume_settings(volume_id, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.read_volume_settings(volume_id, ctx),
        }
    }

    fn compare_and_set_volume_settings<'a>(
        &'a self,
        request: &'a VolumeSettingsCasRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettingsCasOutcome> {
        match self {
            Self::Postgres { adapter, .. } => adapter.compare_and_set_volume_settings(request, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.compare_and_set_volume_settings(request, ctx),
        }
    }

    fn update_shared_s3_settings<'a>(
        &'a self,
        request: &'a SharedS3SettingsUpdateRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FormatInfo> {
        match self {
            Self::Postgres { adapter, .. } => adapter.update_shared_s3_settings(request, ctx),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.update_shared_s3_settings(request, ctx),
        }
    }
}
