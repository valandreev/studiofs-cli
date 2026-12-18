//! Backend-neutral handle uniting PostgreSQL and Redis-compatible shared
//! metadata adapters behind the port traits.

use std::sync::Arc;
use std::time::Duration;

use crate::engine::{MetaError, MetaResult};
use crate::schema::MetadataBackend;
#[cfg(feature = "redis")]
use crate::shared_metadata::error::SharedMetadataError;
use crate::shared_metadata::ports::{
    SharedAllocatorPort, SharedChangeNotificationPort, SharedCheckpointPort, SharedEventLogPort,
    SharedFileLockPort, SharedRetainedAuthorityPort, SharedSessionPort, SharedVolumeBootstrapPort,
    SharedVolumeSettingsPort,
};
use crate::shared_metadata::types::RemoteCallContext;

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

/// Every port `PgMetaEngine`'s mount, replication, checkpoint,
/// session, file-lock, and notification paths use, on one adapter.
pub(super) trait MountPorts:
    SharedVolumeBootstrapPort
    + SharedEventLogPort
    + SharedCheckpointPort
    + SharedSessionPort
    + SharedAllocatorPort
    + SharedFileLockPort
    + SharedChangeNotificationPort
    + SharedRetainedAuthorityPort
    + SharedVolumeSettingsPort
{
}

impl<T> MountPorts for T where
    T: SharedVolumeBootstrapPort
        + SharedEventLogPort
        + SharedCheckpointPort
        + SharedSessionPort
        + SharedAllocatorPort
        + SharedFileLockPort
        + SharedChangeNotificationPort
        + SharedRetainedAuthorityPort
        + SharedVolumeSettingsPort
{
}

/// Unified handle to the active shared metadata backend adapter.
///
/// Serves the shared ports through [`Self::ports`] and keeps the few
/// backend-specific operations (startup schema, remote UUID, slot binding,
/// lock-notify adapter, PostgreSQL pool) as methods.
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

    /// The active adapter behind every shared port.
    pub(super) fn ports(&self) -> Arc<dyn MountPorts> {
        match self {
            Self::Postgres { adapter, .. } => Arc::new(adapter.clone()),
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter.clone(),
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
    pub(super) fn lock_notify_adapter(&self) -> MetaResult<Arc<dyn MountPorts>> {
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
                Ok(Self::postgres(pool, *connect_timeout, *command_timeout).ports())
            }
            #[cfg(feature = "redis")]
            Self::Redis { .. } => Ok(self.ports()),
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

    /// Called only for a writable live mount after successful admission.
    pub(super) async fn expand_on_mount(&self) -> MetaResult<()> {
        match self {
            Self::Postgres { command_pool, command_timeout, .. } => {
                PgMetaEngine::with_postgres_client_timeout(
                    Arc::clone(command_pool),
                    *command_timeout,
                    "rolling metadata expansion",
                    |client| Box::pin(super::migrations::expand_on_mount(client)),
                )
                .await
                .map_err(|error| match error {
                    MetaError::SchemaMigrationPending { .. } | MetaError::Timeout(_) | MetaError::RemoteUnavailable(_) => error,
                    _ => MetaError::RepairRequired(
                        "Rolling metadata expansion could not be confirmed. Ask an administrator to check schema history and DDL privileges with `studiofs mupdate <volume> --dry-run` before retrying.".into(),
                    ),
                })
            }
            // Supported Valkey peers require the exact registry and library.
            #[cfg(feature="redis")]
            Self::Redis { .. } => Ok(()),
        }
    }

    /// Check the required objects at admission and after losing remote validation.
    pub(super) async fn revalidate_remote_layout(
        &self,
        ctx: &RemoteCallContext,
        before_expansion: bool,
    ) -> MetaResult<()> {
        match self {
            Self::Postgres { command_pool, .. } => {
                let timeout = ctx.remaining().ok_or_else(|| {
                    MetaError::Timeout("schema validation deadline expired".into())
                })?;
                PgMetaEngine::with_postgres_client_timeout(
                    Arc::clone(command_pool),
                    timeout,
                    "validate mount schema",
                    move |client| {
                        Box::pin(async move {
                            PgMetaEngine::validate_mount_baseline(client, before_expansion).await
                        })
                    },
                )
                .await
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => adapter
                .validate_layout_and_library(ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error),
        }
    }

    /// Authenticate once on a new connection without disturbing the serving pool.
    pub(super) async fn recheck_mount_access(
        &self,
        volume_id: i64,
        timeout: Duration,
    ) -> MetaResult<()> {
        match self {
            Self::Postgres { command_pool, .. } => {
                let pool = PgConnectionPool::new(
                    command_pool.postgres_url().to_owned(),
                    timeout,
                    timeout,
                    1,
                )?;
                Self::postgres(Arc::new(pool), timeout, timeout)
                    .fetch_remote_uuid(volume_id)
                    .await
                    .map(|_| ())
            }
            #[cfg(feature = "redis")]
            Self::Redis { adapter, .. } => {
                let ctx = RemoteCallContext::with_timeout(
                    timeout,
                    tokio_util::sync::CancellationToken::new(),
                );
                adapter
                    .recheck_volume_access(volume_id, &ctx)
                    .await
                    .map_err(SharedMetadataError::into_meta_error)
            }
        }
    }

    /// Reads the authoritative remote volume UUID even before a checkpoint has
    /// populated shared `format_info`.
    pub(super) async fn fetch_remote_uuid(&self, volume_id: i64) -> MetaResult<String> {
        self.lookup_remote_uuid(volume_id)
            .await?
            .ok_or_else(|| match self {
                Self::Postgres { .. } => {
                    MetaError::Storage(format!("volume id {volume_id} not found in postgres"))
                }
                #[cfg(feature = "redis")]
                Self::Redis { .. } => SharedMetadataError::NotFound {
                    resource: "redis volume metadata",
                }
                .into_meta_error(),
            })
    }

    /// Only a successful lookup can establish that the volume disappeared.
    pub(super) async fn lookup_remote_uuid(&self, volume_id: i64) -> MetaResult<Option<String>> {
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
                            postgres_uuid(row)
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
                    .lookup_volume_uuid(volume_id, &ctx)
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

fn postgres_uuid(row: Option<tokio_postgres::Row>) -> MetaResult<Option<String>> {
    row.map(|row| {
        row.try_get(0)
            .map_err(|_| MetaError::Storage("invalid postgres volume uuid".into()))
    })
    .transpose()
}

#[test]
fn snapshot_uuid_absence_postgres() {
    crate::mount_access::assert_snapshot_absence(postgres_uuid(None));
}
