//! PostgreSQL adapter implementing the backend-neutral shared metadata ports.
//!
//! All `tokio_postgres` transport and SQL execution for the common replication
//! coordinator (`crate::shared_metadata::replication`) lives here and in its
//! sibling `pg_engine` SQL helpers.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use crate::allocator_state::MAX_NAMESPACE;
use crate::client_sessions::ClientSession;
use crate::compat::ClientCapabilities;
use crate::engine::{MetaError, MetaResult, UpgradeRequiredReason};
use crate::schema::FormatInfo;
use crate::shared_metadata::SharedBackendProfile;
use crate::shared_metadata::error::{
    MaintenanceFenceReason, PAYLOAD_PUBLICATION_FENCED_MESSAGE, PublicationFenceReason,
    RedactedBackendMessage, RetainedAuthorityRejection, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::{
    SharedAllocatorPort, SharedEventLogPort, SharedMetadataFuture, SharedRetainedAuthorityPort,
    SharedSessionPort, SharedVolumeBootstrapPort, SharedVolumeSettingsPort,
};
use crate::shared_metadata::types::{
    AllocatorNamespacePair, CompatibleCheckpointQuery, CompatibleCheckpointResult,
    PayloadUploadWatermark, PublicationFence, PublishEventBatchRequest, PublishEventBatchResponse,
    RemoteCallContext, ReplayPage, ReplayPageRequest, SessionLease, SessionRegistrationRequest,
    SharedS3SettingsUpdateRequest, SharedVolumeIdentity, VolumeHeadState, VolumeSettingsCasOutcome,
    VolumeSettingsCasRequest,
};
use crate::snapshot::ServingCheckpoint;
use crate::trash::{RetainedEntry, VolumeSettings, decode_retained_entry};
use crate::types::Ino;
use crate::version::{SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA};
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, ProtocolRejection, VolumeProtocol,
};

use super::client_sessions::{
    SELECT_VOLUME_PROTOCOL_FOR_SESSION, StampError, classify_session_pg_error, classify_stamp_row,
    close_session_row, encode_capabilities, prune_expired_client_sessions_with_limit,
    read_client_sessions, register_session_row, renew_session_row, stamp_publication_session,
};
use super::inode_allocator::reserve_client_slot_with_client;
use super::janitor::pg_event_log_prune_lock_key;
use super::metadata_io::{
    MISSING_RETAINED_PUBLICATION_STATE, checkpoint_freshness_observation_from_row,
    pg_rows_to_replayed_rows, read_compatible_checkpoint_with_query, row_i64,
};
use super::runtime::{self, PgClientFuture, PgConnectionPool};
use super::volume_protocol::PUBLICATION_WRITE_REQUIREMENT;
use super::volume_settings::{
    S3VolumeSettingsUpdate, compare_and_set_volume_settings_with_client,
    update_shared_s3_settings_with_fence,
};
use super::{
    PG_EVENT_INSERT_CHUNK_SIZE, PG_NEXT_ALLOCATOR_NAMESPACE_COUNTER, PG_RETIRED_INODE_COUNTER,
    PgMetaEngine, decode_shared_format_info, sql,
};

#[path = "shared_adapter/checkpoint_port.rs"]
mod checkpoint_port;
#[path = "shared_adapter/lock_and_notify_port.rs"]
mod lock_and_notify_port;

const MISSING_REPLAY_STATE: &str = "postgres metadata replay state row missing";

/// PostgreSQL adapter implementing the shared metadata ports over a [`PgConnectionPool`].
#[derive(Clone)]
pub(super) struct PgSharedMetadataAdapter {
    command_pool: Arc<PgConnectionPool>,
    command_timeout: Duration,
}

impl PgSharedMetadataAdapter {
    pub(super) fn new(command_pool: Arc<PgConnectionPool>, command_timeout: Duration) -> Self {
        Self {
            command_pool,
            command_timeout,
        }
    }

    fn effective_timeout(
        &self,
        ctx: &RemoteCallContext,
        operation: &'static str,
    ) -> SharedMetadataResult<Duration> {
        ctx.check(operation)?;
        ctx.remaining()
            .map(|remaining| remaining.min(self.command_timeout))
            .ok_or_else(|| SharedMetadataError::DeadlineExceeded {
                operation,
                detail: RedactedBackendMessage::new("operation deadline elapsed before execution"),
            })
    }

    async fn race_cancel<T, F>(
        ctx: &RemoteCallContext,
        operation: &'static str,
        fut: F,
    ) -> SharedMetadataResult<T>
    where
        F: std::future::Future<Output = SharedMetadataResult<T>>,
    {
        ctx.check(operation)?;
        tokio::select! {
            biased;
            () = ctx.cancel.cancelled() => Err(SharedMetadataError::Cancelled {
                operation,
                cause: ctx.cancel_cause,
            }),
            () = tokio::time::sleep_until(ctx.deadline.into()) => {
                Err(SharedMetadataError::DeadlineExceeded {
                    operation,
                    detail: RedactedBackendMessage::new("operation deadline elapsed"),
                })
            },
            result = fut => result,
        }
    }

    async fn with_port_client<T, E, F>(
        ctx: &RemoteCallContext,
        pool: Arc<PgConnectionPool>,
        timeout: Duration,
        command: &'static str,
        f: F,
    ) -> Result<T, E>
    where
        T: Send,
        E: From<MetaError> + Send,
        F: for<'a> FnOnce(&'a mut tokio_postgres::Client) -> PgClientFuture<'a, T, E>,
    {
        PgMetaEngine::with_pooled_command(pool, timeout, command, |client| {
            // Checkout can become ready in the same poll in which the deadline elapses.
            match ctx.check(command) {
                Ok(()) => f(client),
                Err(error) => Box::pin(async move { Err(E::from(error.into_meta_error())) }),
            }
        })
        .await
    }
}

fn stamp_fence_reason(error: &StampError) -> Option<PublicationFenceReason> {
    match *error {
        StampError::SessionInactive => Some(PublicationFenceReason::SessionFenceLost),
        StampError::PolicyStale { expected, found } => {
            Some(PublicationFenceReason::PolicyEpochStale {
                expected: u64::try_from(expected).ok()?,
                found: u64::try_from(found).ok()?,
            })
        }
        StampError::Other(_) => None,
    }
}

fn stamp_error_to_shared(operation: &'static str, error: StampError) -> SharedMetadataError {
    match stamp_fence_reason(&error) {
        Some(reason) => reason.into(),
        None => meta_error_to_shared(operation, error.into_meta_error()),
    }
}

/// Converts a PostgreSQL `MetaError` into the typed [`SharedMetadataError`] surface,
/// preserving every protocol, fencing, replay, and transport error category.
pub(super) fn meta_error_to_shared(
    operation: &'static str,
    error: MetaError,
) -> SharedMetadataError {
    match error {
        MetaError::UnsupportedFormatVersion { found, expected } => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::FormatMismatch {
                expected,
                found,
            })
        }
        MetaError::UpgradeRequired {
            reason: UpgradeRequiredReason::WriteRequirementNewer { found, supported },
        } => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::WriteRequirementNewer {
                found,
                supported,
            })
        }
        MetaError::UpgradeRequired { reason } => SharedMetadataError::UpgradeRequired { reason },
        MetaError::NeedsMigration { found } => SharedMetadataError::NeedsMigration { found },
        MetaError::RepairRequired(detail) => SharedMetadataError::RepairRequired {
            detail: RedactedBackendMessage::new(detail),
        },
        MetaError::InvalidCheckpointDescriptor { reason } => {
            SharedMetadataError::InvalidCheckpointDescriptor { reason }
        }
        MetaError::BootstrapCheckpointDescriptorMissing => SharedMetadataError::NotFound {
            resource: "bootstrap_checkpoint_descriptor",
        },
        MetaError::UnsupportedCheckpointEncoding { format, schema } => {
            SharedMetadataError::UnsupportedCheckpointEncoding { format, schema }
        }
        MetaError::InvalidFormatConfig(error) => SharedMetadataError::InvalidFormatConfig(error),
        MetaError::VolumeProtocolRejected(ProtocolRejection::EpochConflict { expected, found }) => {
            SharedMetadataError::PolicyEpochConflict { expected, found }
        }
        MetaError::VolumeProtocolRejected(ProtocolRejection::CutoverRefused(detail)) => {
            SharedMetadataError::CutoverRefused {
                detail: RedactedBackendMessage::new(detail),
            }
        }
        MetaError::VolumeProtocolRejected(ProtocolRejection::EventNotRepresentable {
            kind,
            capability,
        }) => {
            SharedMetadataError::PublicationFenced(PublicationFenceReason::EventNotRepresentable {
                kind,
                capability,
            })
        }
        MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden {
            reason: "maintenance_capability_missing",
            capability,
        }) => SharedMetadataError::MaintenanceFenced(MaintenanceFenceReason::CapabilityMissing {
            capability,
        }),
        MetaError::VolumeProtocolRejected(rejection) => {
            SharedMetadataError::ProtocolRejected(rejection)
        }
        MetaError::ReplayGap {
            local_version,
            first_available_version,
            target_version,
        } => SharedMetadataError::ReplayGap {
            local_version,
            first_available_version,
            target_version,
        },
        MetaError::RebootstrapRequired {
            local_version,
            retained_floor,
            checkpoint_version,
            target_version,
        } => SharedMetadataError::RebootstrapRequired {
            local_version,
            retained_floor,
            checkpoint_version,
            target_version,
        },
        MetaError::NeedCompatibleCheckpoint { replay_floor } => {
            SharedMetadataError::NeedCompatibleCheckpoint { replay_floor }
        }
        MetaError::EventTooLarge { estimated, limit } => {
            SharedMetadataError::EventTooLarge { estimated, limit }
        }
        MetaError::ControllerAccessDenied => SharedMetadataError::ControllerAccessDenied,
        MetaError::Timeout(detail) => SharedMetadataError::DeadlineExceeded {
            operation,
            detail: RedactedBackendMessage::new(detail),
        },
        MetaError::WorkerShutdownCancelled => SharedMetadataError::Cancelled {
            operation,
            cause: crate::shared_metadata::CancellationCause::WorkerShutdown,
        },
        MetaError::OperationCancelled { operation: op } => SharedMetadataError::Cancelled {
            operation: op,
            cause: crate::shared_metadata::CancellationCause::Caller,
        },
        MetaError::RemoteUnavailable(detail) => SharedMetadataError::Unavailable {
            operation,
            detail: RedactedBackendMessage::new(detail),
        },
        MetaError::Storage(detail) => {
            if detail == PAYLOAD_PUBLICATION_FENCED_MESSAGE {
                SharedMetadataError::PublicationFenced(PublicationFenceReason::PayloadObjectFenced)
            } else if let Some(reason) = RetainedAuthorityRejection::parse(&detail) {
                SharedMetadataError::PublicationFenced(
                    PublicationFenceReason::RetainedAuthorityRejected { reason },
                )
            } else {
                SharedMetadataError::Storage {
                    operation,
                    detail: RedactedBackendMessage::from_postgres_storage(detail),
                }
            }
        }
        MetaError::Serialization(detail) => SharedMetadataError::Integrity {
            operation,
            detail: RedactedBackendMessage::new(detail),
        },
        other => SharedMetadataError::Integrity {
            operation,
            detail: RedactedBackendMessage::new(other.to_string()),
        },
    }
}

impl SharedVolumeBootstrapPort for PgSharedMetadataAdapter {
    fn backend_profile(&self) -> SharedBackendProfile {
        SharedBackendProfile::postgres_baseline()
    }

    fn resolve_volume<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SharedVolumeIdentity> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "resolve_volume")?;
            Self::race_cancel(ctx, "resolve_volume", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read shared format info",
                    move |client| {
                        Box::pin(async move {
                            let row = client
                                .query_one(
                                    "SELECT v.uuid, ms.metadata_format_version, ms.format_info FROM volumes v JOIN metadata_state ms ON ms.vol=v.vol WHERE v.vol=$1",
                                    &[&volume_id],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error("read shared format info", error)
                                })?;
                            let uuid: String = row.get(0);
                            let format_version: Option<i16> = row.get(1);
                            let bytes: Vec<u8> = row.get(2);
                            let format_info = decode_shared_format_info(&uuid, &bytes)?;
                            Ok((uuid, format_version, format_info))
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("resolve_volume", error))
                .and_then(|(uuid, format_version, format_info)| {
                    let Some(format_info) = format_info else {
                        return Err(SharedMetadataError::NotFound {
                            resource: "shared_format_info",
                        });
                    };
                    let metadata_format_version = format_version
                        .and_then(|v| u16::try_from(v).ok())
                        .unwrap_or(format_info.format_version);
                    Ok(SharedVolumeIdentity {
                        volume_id,
                        volume_uuid: uuid,
                        metadata_format_version,
                        format_info,
                    })
                })
            })
            .await
        })
    }

    fn read_volume_protocol<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<VolumeProtocol>> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "read_volume_protocol")?;
            Self::race_cancel(ctx, "read_volume_protocol", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read volume protocol for session",
                    move |client| {
                        Box::pin(async move {
                            let row = client
                                .query_opt(SELECT_VOLUME_PROTOCOL_FOR_SESSION, &[&volume_id])
                                .await
                                .map_err(|error| {
                                    classify_session_pg_error(
                                        "read volume protocol for session",
                                        error,
                                    )
                                })?;
                            let Some(row) = row else {
                                return Ok(None);
                            };
                            let epoch: i64 = row.get(0);
                            let write_requirement: i16 = row.get(1);
                            let requirements: String = row.get(2);
                            let protocol =
                                VolumeProtocol::decode(epoch, write_requirement, &requirements)?;
                            Ok(Some(protocol))
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("read_volume_protocol", error))
            })
            .await
        })
    }

    fn inspect_cutover_dry_run<'a>(
        &'a self,
        volume_id: i64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport> {
        let pool = Arc::clone(&self.command_pool);
        let request = request.clone();
        let actor = actor.clone();
        let local = local.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "inspect_cutover_dry_run")?;
            Self::race_cancel(ctx, "inspect_cutover_dry_run", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "inspect cutover dry run",
                    move |client| {
                        Box::pin(async move {
                            super::volume_protocol::inspect_cutover_dry_run(
                                client, volume_id, &request, &actor, &local,
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("inspect_cutover_dry_run", error))
            })
            .await
        })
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
        let pool = Arc::clone(&self.command_pool);
        let request = request.clone();
        let actor = actor.clone();
        let actor_id = actor_id.to_owned();
        let local = local.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "execute_feature_cutover")?;
            Self::race_cancel(ctx, "execute_feature_cutover", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "execute feature cutover",
                    move |client| {
                        Box::pin(async move {
                            super::volume_protocol::execute_feature_cutover(
                                client,
                                volume_id,
                                Some(expected_epoch),
                                &request,
                                &actor,
                                &actor_id,
                                &local,
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("execute_feature_cutover", error))
            })
            .await
        })
    }

    fn read_compatible_checkpoint<'a>(
        &'a self,
        volume_id: i64,
        query: &'a CompatibleCheckpointQuery,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CompatibleCheckpointResult> {
        let pool = Arc::clone(&self.command_pool);
        let query = query.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "read_compatible_checkpoint")?;
            Self::race_cancel(ctx, "read_compatible_checkpoint", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read compatible checkpoint",
                    move |client| {
                        Box::pin(async move {
                            let tx = client
                                .build_transaction()
                                .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
                                .read_only(true)
                                .start()
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "bootstrap checkpoint descriptor",
                                        error,
                                    )
                                })?;
                            let read = async {
                                let compatible =
                                    read_compatible_checkpoint_with_query(&tx, volume_id, &query)
                                        .await?;
                                super::check_volume_read_policy(
                                    &tx,
                                    volume_id,
                                    Some(&compatible.descriptor),
                                )
                                .await?;
                                Ok(compatible)
                            }
                            .await;
                            runtime::finish_pooled_transaction(
                                tx,
                                read,
                                |error| {
                                    matches!(
                                        error,
                                        MetaError::InvalidCheckpointDescriptor { .. }
                                            | MetaError::BootstrapCheckpointDescriptorMissing
                                            | MetaError::NeedCompatibleCheckpoint { .. }
                                            | MetaError::UnsupportedCheckpointEncoding { .. }
                                    ) || super::volume_protocol::is_volume_read_policy_rejection(
                                        error,
                                    )
                                },
                                |error| {
                                    PgMetaEngine::classify_pg_error(
                                        "bootstrap checkpoint descriptor",
                                        error,
                                    )
                                },
                            )
                            .await
                        })
                    },
                )
                .await
                .and_then(|inner| inner)
                .map_err(|error| meta_error_to_shared("read_compatible_checkpoint", error))
            })
            .await
        })
    }
}

impl SharedEventLogPort for PgSharedMetadataAdapter {
    fn validate_publication_session<'a>(
        &'a self,
        volume_id: i64,
        fence: &'a PublicationFence,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        const OPERATION: &str = "validate_publication_session";
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            let epoch = i64::try_from(fence.policy_epoch).map_err(|_| {
                meta_error_to_shared(
                    OPERATION,
                    MetaError::Storage("shared policy epoch exceeds signed 64-bit range".into()),
                )
            })?;
            let session_id = fence.session_id.to_string();
            let owner = fence.session_owner.clone();
            let token = fence.session_fencing_token;
            Self::race_cancel(ctx, OPERATION, async move {
                let stamp = Self::with_port_client(
                    ctx,
                    Arc::clone(&self.command_pool),
                    timeout,
                    "validate PostgreSQL publication session",
                    move |client| {
                        Box::pin(async move {
                            let tx = client.transaction().await.map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "begin publication session check",
                                    error,
                                )
                            })?;
                            let stamp = stamp_publication_session(
                                &tx,
                                volume_id,
                                &session_id,
                                &owner,
                                token,
                                epoch,
                            )
                            .await;
                            if let Err(StampError::Other(error)) = stamp {
                                return Err(error);
                            }
                            tx.rollback().await.map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "finish publication session check",
                                    error,
                                )
                            })?;
                            Ok(stamp)
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))?;
                stamp.map_err(|error| stamp_error_to_shared(OPERATION, error))
            })
            .await
        })
    }

    fn publish_event_batch<'a>(
        &'a self,
        request: &'a PublishEventBatchRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, PublishEventBatchResponse> {
        let pool = Arc::clone(&self.command_pool);
        let request = request.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "publish_event_batch")?;
            let tier_head = crate::tier::publication_head(&request);
            let attachment_cut = request.attachment_cut;
            let volume_id = request.volume_id;
            let expected_metadata_format_version =
                i16::try_from(request.fence.expected_format_version).map_err(|_| {
                    SharedMetadataError::Integrity {
                        operation: "publish_event_batch",
                        detail: RedactedBackendMessage::new(
                            "metadata format version exceeds SMALLINT",
                        ),
                    }
                })?;
            let write_requirement = i16::try_from(request.fence.write_requirement)
                .unwrap_or(PUBLICATION_WRITE_REQUIREMENT);
            let write_requirement = if attachment_cut.is_none() {
                write_requirement.min(1)
            } else {
                write_requirement
            };
            let validated_epoch = i64::try_from(request.fence.policy_epoch).map_err(|_| {
                SharedMetadataError::Integrity {
                    operation: "publish_event_batch",
                    detail: RedactedBackendMessage::new("policy epoch exceeds BIGINT"),
                }
            })?;
            let session_id_text = request.fence.session_id.to_string();
            let session_owner = request.fence.session_owner.clone();
            let session_token = request.fence.session_fencing_token;
            let current_client_id = request.client_id.clone();
            let now_ms = request.client_timestamp_ms;
            let current_batches = request.batches;
            let current_retained_digest = request
                .retained_publication_digest
                .map(|digest| digest.to_vec());
            let payload_watermark = request.payload_watermark;

            Self::race_cancel(ctx, "publish_event_batch", async move {
                let result = Self::with_port_client(
                ctx,
                pool,
                timeout,
                "push event log batch",
                move |client| {
                    Box::pin(async move {
                        let tx = client.transaction().await.map_err(|e| {
                            PgMetaEngine::classify_pg_error("postgres begin tx failed", e)
                        })?;

                        let mut retry_fence: Option<PublicationFenceReason> = None;
                        let mut publication_conflict = None;
                        let outcome: MetaResult<PublishEventBatchResponse> = async {
                            let first_batch = current_batches.first().ok_or_else(|| {
                                MetaError::Storage("encoded event batches unexpectedly empty".into())
                            })?;

                            let stamp_params: [&(dyn tokio_postgres::types::ToSql + Sync); 5] = [
                                &volume_id,
                                &session_id_text,
                                &session_owner,
                                &session_token,
                                &validated_epoch,
                            ];
                            let stamp_row = if current_retained_digest.is_some() {
                                tx.query_opt(sql::STAMP_AND_LOCK_RETAINED_PUBLICATION, &stamp_params)
                                    .await
                            } else {
                                let params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![
                                    &volume_id,
                                    &session_id_text,
                                    &session_owner,
                                    &session_token,
                                    &validated_epoch,
                                    &expected_metadata_format_version,
                                    &first_batch.payload_bytes,
                                    &write_requirement,
                                ];
                                tx.query_opt(sql::STAMP_AND_BUMP_METADATA_VERSION, &params)
                                    .await
                            }
                            .map_err(|error| {
                                classify_session_pg_error(
                                    "stamp publication session and check publication state",
                                    error,
                                )
                            })?;

                            let stamp_row = match classify_stamp_row(stamp_row, validated_epoch) {
                                Ok(row) => row,
                                Err(error) => {
                                    retry_fence = stamp_fence_reason(&error);
                                    return Err(match error {
                                        StampError::PolicyStale { found, .. } if found < 0 => {
                                            MetaError::Storage("postgres policy epoch is negative".into())
                                        }
                                        error => error.into_meta_error(),
                                    });
                                }
                            };
                            let mut first_row = stamp_row
                                .get::<_, Option<i64>>("version")
                                .map(|_| stamp_row);

                            let mut last_batch_version = None;
                            let mut retained_locked = HashMap::new();
                            let mut last_observation = None;
                            if let Some(digest) = &current_retained_digest {
                                let row = first_row.take().ok_or_else(|| {
                                    MetaError::Storage(
                                        MISSING_RETAINED_PUBLICATION_STATE.to_owned(),
                                    )
                                })?;
                                crate::check_pg_volume_format(
                                    row.get::<_, Option<i16>>("metadata_format_version"),
                                )?;
                                if let Some(receipt) = tx
                                    .query_opt(
                                        "SELECT version FROM trash_publication_receipts WHERE vol=$1 AND digest=$2",
                                        &[&volume_id, digest],
                                    )
                                    .await
                                    .map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "read retained publication receipt",
                                            e,
                                        )
                                    })?
                                {
                                    let obs = checkpoint_freshness_observation_from_row(&row)?;
                                    let version: i64 = receipt.get(0);
                                    return Ok(PublishEventBatchResponse {
                                        last_batch_version: version,
                                        head_version: i64::try_from(obs.head_version)
                                            .unwrap_or(i64::MAX),
                                        checkpoint_version: i64::try_from(obs.checkpoint_version)
                                            .unwrap_or(i64::MAX),
                                        total_event_payload_bytes: i64::try_from(
                                            obs.total_event_payload_bytes,
                                        )
                                        .unwrap_or(i64::MAX),
                                        checkpoint_total_event_bytes: i64::try_from(
                                            obs.total_event_payload_bytes
                                                .saturating_sub(obs.event_payload_bytes),
                                        )
                                        .unwrap_or(i64::MAX),
                                        checkpoint_age_ms: i64::try_from(
                                            obs.checkpoint_age.as_millis(),
                                        )
                                        .unwrap_or(i64::MAX),
                                        deduplicated: true,
                                    });
                                }
                            }

                            for (index, batch) in current_batches.iter().enumerate() {
                                let batch_version_row =
                                    if index == 0 && current_retained_digest.is_none() {
                                        first_row.take()
                                    } else {
                                        tx.query_opt(
                                            sql::BUMP_METADATA_VERSION,
                                            &[
                                                &volume_id,
                                                &expected_metadata_format_version,
                                                &batch.payload_bytes,
                                                &write_requirement,
                                            ],
                                        )
                                        .await
                                        .map_err(|e| {
                                            PgMetaEngine::classify_pg_error(
                                                "postgres metadata_state bump failed",
                                                e,
                                            )
                                        })?
                                    };
                                let Some(batch_version_row) = batch_version_row else {
                                    let error =
                                        super::volume_protocol::refused_publication(&tx, volume_id)
                                            .await;
                                    if let MetaError::VolumeProtocolRejected(
                                        ProtocolRejection::EpochConflict { expected, found },
                                    ) = &error
                                    {
                                        retry_fence =
                                            Some(PublicationFenceReason::PolicyEpochStale {
                                                expected: *expected,
                                                found: *found,
                                            });
                                    }
                                    return Err(error);
                                };
                                let batch_version = row_i64(
                                    &batch_version_row,
                                    0,
                                    "postgres metadata batch version",
                                )?;
                                // The bump owns metadata_state until commit, including when
                                // there is no extension row yet. Read R in a fresh statement
                                // after waiting for any concurrent attachment transaction.
                                if index == 0
                                    && let Some(cut) = attachment_cut
                                    && let Some(conflict) = super::byos::check_publication(
                                        &tx, volume_id, batch_version, cut,
                                    ).await?
                                {
                                    publication_conflict = Some(conflict);
                                    return Err(MetaError::TargetChanged);
                                }
                                // The version increment and event insert share this transaction.
                                if let Some(expected) = tier_head {
                                    let found = u64::try_from(batch_version.saturating_sub(1))
                                        .map_err(|_| MetaError::TargetChanged)?;
                                    if expected != found {
                                        publication_conflict = Some(SharedMetadataError::CasConflict {
                                            resource: "tier_head",
                                            expected,
                                            found,
                                        });
                                        return Err(MetaError::TargetChanged);
                                    }
                                }
                                let batch_observation =
                                    checkpoint_freshness_observation_from_row(&batch_version_row)?;
                                last_observation = Some(batch_observation);

                                fn domain_event(row: &crate::shared_metadata::types::EncodedEvent) -> &crate::events::MetaEvent { &row.event }
                                let batch_domain_events = || batch.events.iter().map(domain_event);
                                super::retained::apply_retained_authority(
                                    &tx,
                                    volume_id,
                                    batch_domain_events(),
                                    true,
                                    &mut retained_locked,
                                )
                                .await?;

                                for chunk in batch.events.chunks(PG_EVENT_INSERT_CHUNK_SIZE) {
                                    let event_types: Vec<&str> =
                                        chunk.iter().map(|ev| ev.event.kind()).collect();
                                    let payloads: Vec<&[u8]> =
                                        chunk.iter().map(|ev| ev.payload.as_slice()).collect();
                                    tx.execute(
                                        sql::INSERT_EVENT_LOG_BATCH,
                                        &[
                                            &volume_id,
                                            &batch_version,
                                            &current_client_id,
                                            &now_ms,
                                            &event_types,
                                            &payloads,
                                        ],
                                    )
                                    .await
                                    .map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres event_log batch insert failed",
                                            e,
                                        )
                                    })?;
                                }

                                let acl_ops =
                                    crate::shared_metadata::lifecycle::acl::collect_acl_projection_ops(
                                        batch_domain_events(),
                                    );
                                super::acl_projection::apply_pg_acl_projection(
                                    &tx, volume_id, acl_ops,
                                )
                                .await?;

                                super::snapshot_reachability::apply_object_lifetime_changes(
                                    &tx,
                                    volume_id,
                                    batch_version,
                                    batch_domain_events(),
                                )
                                .await?;
                                last_batch_version = Some(batch_version);
                            }

                            let last_batch_version = last_batch_version.ok_or_else(|| {
                                MetaError::Storage(
                                    "encoded event batches unexpectedly empty".to_string(),
                                )
                            })?;

                            if let Some(digest) = &current_retained_digest {
                                tx.execute(
                                    "INSERT INTO trash_publication_receipts(vol,digest,version) VALUES($1,$2,$3)",
                                    &[&volume_id, digest, &last_batch_version],
                                )
                                .await
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "record retained publication receipt",
                                        e,
                                    )
                                })?;
                            }

                            if let Some(watermark) = payload_watermark {
                                let ns = i32::try_from(watermark.namespace).map_err(|_| {
                                    MetaError::Storage(
                                        "payload watermark namespace is invalid".to_owned(),
                                    )
                                })?;
                                let acked = i64::try_from(watermark.acked_through).map_err(|_| {
                                    MetaError::Storage("payload watermark exceeds BIGINT".to_owned())
                                })?;
                                tx.execute(
                                    "INSERT INTO snapshot_payload_upload_watermarks (vol, payload_namespace, acked_through) VALUES ($1, $2, $3) ON CONFLICT (vol, payload_namespace) DO UPDATE SET acked_through = GREATEST(snapshot_payload_upload_watermarks.acked_through, EXCLUDED.acked_through), updated_at = now()",
                                    &[&volume_id, &ns, &acked],
                                )
                                .await
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres payload upload watermark advance failed",
                                        e,
                                    )
                                })?;
                            }

                            let channel = PgMetaEngine::metadata_notify_channel(volume_id);
                            let _ = tx
                                .execute(
                                    "SELECT pg_notify($1, $2)",
                                    &[&channel, &last_batch_version.to_string()],
                                )
                                .await;

                            let obs = last_observation.ok_or_else(|| {
                                MetaError::Storage(
                                    "metadata publication did not return checkpoint freshness state"
                                        .to_string(),
                                )
                            })?;

                            Ok(PublishEventBatchResponse {
                                last_batch_version,
                                head_version: i64::try_from(obs.head_version).unwrap_or(i64::MAX),
                                checkpoint_version: i64::try_from(obs.checkpoint_version)
                                    .unwrap_or(i64::MAX),
                                total_event_payload_bytes: i64::try_from(
                                    obs.total_event_payload_bytes,
                                )
                                .unwrap_or(i64::MAX),
                                checkpoint_total_event_bytes: i64::try_from(
                                    obs.total_event_payload_bytes
                                        .saturating_sub(obs.event_payload_bytes),
                                )
                                .unwrap_or(i64::MAX),
                                checkpoint_age_ms: i64::try_from(obs.checkpoint_age.as_millis())
                                    .unwrap_or(i64::MAX),
                                deduplicated: false,
                            })
                        }
                        .await;

                        let finished = runtime::finish_pooled_transaction(
                            tx,
                            outcome,
                            |error| {
                                retry_fence.is_some()
                                    || publication_conflict.is_some()
                                    || super::volume_protocol::is_volume_read_policy_rejection(
                                        error,
                                    )
                                    || super::retained::is_retained_publication_rejection(error)
                                    || matches!(error, MetaError::Storage(message)
                                        if matches!(
                                            message.as_str(),
                                            super::snapshot_reachability::PAYLOAD_PUBLICATION_FENCED
                                                | MISSING_RETAINED_PUBLICATION_STATE
                                        ))
                            },
                            |error| {
                                PgMetaEngine::classify_pg_error(
                                    "finish PostgreSQL publication",
                                    error,
                                )
                            },
                        )
                        .await?;
                        Ok((finished, retry_fence, publication_conflict))
                    })
                },
            )
            .await;

            match result {
                Ok((Ok(response), _, _)) => Ok(response),
                Ok((Err(_), Some(fence_reason), _)) => {
                    Err(SharedMetadataError::PublicationFenced(fence_reason))
                }
                Ok((Err(_), None, Some(conflict))) => Err(conflict),
                Ok((Err(error), None, None)) => Err(meta_error_to_shared("publish_event_batch", error)),
                Err(error) => Err(meta_error_to_shared("publish_event_batch", error)),
            }
            })
            .await
        })
    }

    fn read_head_state<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeHeadState> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "read_head_state")?;
            Self::race_cancel(ctx, "read_head_state", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read volume head state",
                    move |client| {
                        Box::pin(async move {
                            let Some(row) = match client
                                .query_opt(
                                    sql::SELECT_METADATA_HEAD_STATE,
                                    &[
                                        &volume_id,
                                        &(SERVING_CHECKPOINT_FORMAT.min_supported as i16),
                                        &ServingCheckpoint::FORMAT_VERSION,
                                        &(SERVING_CHECKPOINT_SCHEMA.min_supported as i16),
                                        &ServingCheckpoint::SCHEMA_VERSION,
                                    ],
                                )
                                .await
                            {
                                Err(error)
                                    if error.code()
                                        == Some(
                                            &tokio_postgres::error::SqlState::UNDEFINED_TABLE,
                                        ) =>
                                {
                                    client
                                        .query_opt(
                                            sql::SELECT_METADATA_HEAD_STATE_BASELINE,
                                            &[&volume_id],
                                        )
                                        .await
                                }
                                result => result,
                            }
                            .map_err(|e| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres metadata replay state read failed",
                                    e,
                                )
                            })?
                            else {
                                return Ok(Err(MetaError::Storage(
                                    MISSING_REPLAY_STATE.to_owned(),
                                )));
                            };
                            let decode = (|| -> MetaResult<VolumeHeadState> {
                                let obs = checkpoint_freshness_observation_from_row(&row)?;
                                let format_version =
                                    row.get::<_, Option<i16>>("metadata_format_version");
                                let policy_epoch: Option<i64> = row.get("policy_epoch");
                                let policy_requirements: Option<&str> =
                                    row.get("policy_requirements");
                                // A missing volume_protocol row reports no policy, as
                                // read_volume_protocol does; a partial row still fails.
                                let policy =
                                    if policy_epoch.is_none() && policy_requirements.is_none() {
                                        crate::check_pg_volume_format(format_version)?;
                                        None
                                    } else {
                                        Some(super::volume_protocol::decode_volume_policy(
                                            format_version,
                                            policy_epoch,
                                            row.get("write_requirement"),
                                            policy_requirements,
                                        )?)
                                    };
                                let event_log_prune_floor: i64 = row.get("event_log_prune_floor");
                                let publication_state: String =
                                    row.get("checkpoint_publication_state");
                                let checkpoint_version: i64 =
                                    row.get("compatible_checkpoint_version");
                                let checkpoint_total_event_bytes = obs
                                    .total_event_payload_bytes
                                    .saturating_sub(obs.event_payload_bytes);
                                Ok(VolumeHeadState {
                                    metadata_format_version: format_version
                                        .and_then(|v| u16::try_from(v).ok())
                                        .unwrap_or(crate::version::SHARED_VOLUME_FORMAT.current),
                                    head_version: i64::try_from(obs.head_version)
                                        .unwrap_or(i64::MAX),
                                    checkpoint_version,
                                    checkpoint_published: publication_state == "published",
                                    format_info_present: obs.format_info_present,
                                    event_log_prune_floor,
                                    total_event_payload_bytes: i64::try_from(
                                        obs.total_event_payload_bytes,
                                    )
                                    .unwrap_or(i64::MAX),
                                    checkpoint_total_event_bytes: i64::try_from(
                                        checkpoint_total_event_bytes,
                                    )
                                    .unwrap_or(i64::MAX),
                                    checkpoint_age_ms: i64::try_from(
                                        obs.checkpoint_age.as_millis(),
                                    )
                                    .unwrap_or(i64::MAX),
                                    policy,
                                })
                            })();
                            Ok(decode)
                        })
                    },
                )
                .await
                .and_then(|inner| inner)
                .map_err(|error| meta_error_to_shared("read_head_state", error))
            })
            .await
        })
    }

    fn read_event_page<'a>(
        &'a self,
        request: &'a ReplayPageRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ReplayPage> {
        let pool = Arc::clone(&self.command_pool);
        let request = *request;
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "read_event_page")?;
            let max_batches =
                i64::try_from(request.max_batches).map_err(|_| SharedMetadataError::Integrity {
                    operation: "read_event_page",
                    detail: RedactedBackendMessage::new("max_batches exceeds BIGINT"),
                })?;
            let max_response_bytes = i64::try_from(request.max_response_bytes).map_err(|_| {
                SharedMetadataError::Integrity {
                    operation: "read_event_page",
                    detail: RedactedBackendMessage::new("max_response_bytes exceeds BIGINT"),
                }
            })?;
            let volume_id = request.volume_id;
            let last_batch_version = request.after_version;
            let target_version = request.target_version;

            Self::race_cancel(ctx, "read_event_page", async move {
                Self::with_port_client(
                ctx,
                pool,
                timeout,
                "pull foreign events",
                move |client| {
                    Box::pin(async move {
                        let tx = client.transaction().await.map_err(|e| {
                            PgMetaEngine::classify_pg_error(
                                "postgres begin pull transaction failed",
                                e,
                            )
                        })?;
                        let outcome = async {
                            let lock_key = pg_event_log_prune_lock_key(volume_id);
                            tx.query_one(sql::ACQUIRE_METADATA_REPLAY_ADVISORY_LOCK, &[&lock_key])
                                .await
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres metadata replay advisory lock failed",
                                        e,
                                    )
                                })?;
                            let replay_state = tx
                                .query_opt(sql::SELECT_METADATA_REPLAY_STATE, &[&volume_id])
                                .await
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres metadata replay state revalidation failed",
                                        e,
                                    )
                                })?
                                .ok_or_else(|| {
                                    MetaError::Storage(MISSING_REPLAY_STATE.to_owned())
                                })?;
                            let format_version = replay_state
                                .try_get::<_, Option<i16>>("metadata_format_version")
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres metadata format version read failed",
                                        e,
                                    )
                                })?;
                            let policy = super::volume_protocol::decode_volume_policy(
                                format_version,
                                replay_state.get("policy_epoch"),
                                replay_state.get("write_requirement"),
                                replay_state.get("policy_requirements"),
                            )?;
                            super::volume_protocol::check_read_operations(&policy, None)?;
                            let baseline_checkpoint_version = replay_state
                                .try_get::<_, i64>("checkpoint_version")
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres checkpoint version read failed",
                                        e,
                                    )
                                })?;
                            let retained_floor = replay_state
                                .try_get::<_, i64>("event_log_prune_floor")
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres event-log retention floor read failed",
                                        e,
                                    )
                                })?;
                            let publication_state = replay_state
                                .try_get::<_, String>("checkpoint_publication_state")
                                .map_err(|e| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres checkpoint publication state read failed",
                                        e,
                                    )
                                })?;
                            let mut effective_checkpoint = if publication_state == "published" {
                                baseline_checkpoint_version
                            } else {
                                -1
                            };
                            if effective_checkpoint < retained_floor {
                                let has_encodings = tx
                                    .query_one(sql::CHECKPOINT_ENCODINGS_AVAILABLE, &[])
                                    .await
                                    .map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres checkpoint encodings probe failed",
                                            e,
                                        )
                                    })?
                                    .try_get::<_, bool>(0)
                                    .map_err(|e| {
                                        PgMetaEngine::classify_pg_error(
                                            "postgres checkpoint encodings probe parse failed",
                                            e,
                                        )
                                    })?;
                                if has_encodings {
                                    let alt_version = tx
                                        .query_one(
                                            sql::SELECT_COMPATIBLE_CHECKPOINT_MAX_VERSION,
                                            &[
                                                &volume_id,
                                                &retained_floor,
                                                &(SERVING_CHECKPOINT_FORMAT.min_supported as i16),
                                                &ServingCheckpoint::FORMAT_VERSION,
                                                &(SERVING_CHECKPOINT_SCHEMA.min_supported as i16),
                                                &ServingCheckpoint::SCHEMA_VERSION,
                                            ],
                                        )
                                        .await
                                        .map_err(|e| {
                                            PgMetaEngine::classify_pg_error(
                                                "postgres compatible checkpoint version read failed",
                                                e,
                                            )
                                        })?
                                        .try_get::<_, Option<i64>>(0)
                                        .map_err(|e| {
                                            PgMetaEngine::classify_pg_error(
                                                "postgres compatible checkpoint version parse failed",
                                                e,
                                            )
                                        })?;
                                    if let Some(alt_version) = alt_version {
                                        effective_checkpoint = effective_checkpoint.max(alt_version);
                                    }
                                }
                                if effective_checkpoint < retained_floor
                                    && last_batch_version >= 0
                                    && retained_floor >= 0
                                    && target_version >= 0
                                    && last_batch_version < retained_floor
                                {
                                    return Err(MetaError::NeedCompatibleCheckpoint {
                                        replay_floor: retained_floor,
                                    });
                                }
                            }
                            let checkpoint_version = if effective_checkpoint >= 0 {
                                effective_checkpoint
                            } else {
                                baseline_checkpoint_version
                            };
                            PgMetaEngine::validate_replay_cursor_against_floor(
                                last_batch_version,
                                retained_floor,
                                checkpoint_version,
                                target_version,
                            )?;

                            let page = PgMetaEngine::query_foreign_event_page(
                                &tx,
                                volume_id,
                                last_batch_version,
                                target_version,
                                max_batches,
                                max_response_bytes,
                            )
                            .await?;
                            let rows = pg_rows_to_replayed_rows(page.rows)?;
                            Ok(ReplayPage {
                                rows,
                                first_batch_version: page.first_batch_version,
                                last_batch_version: page.last_batch_version,
                                batch_count: usize::try_from(page.batch_count).unwrap_or_default(),
                                response_bytes: usize::try_from(page.response_bytes)
                                    .unwrap_or_default(),
                                has_more: page.has_more,
                                oversized: page.oversized,
                                event_log_prune_floor: retained_floor,
                                checkpoint_version,
                            })
                        }
                        .await;
                        runtime::finish_pooled_transaction(
                            tx,
                            outcome,
                            |error| {
                                super::volume_protocol::is_volume_read_policy_rejection(error)
                                    || matches!(
                                        error,
                                        MetaError::NeedCompatibleCheckpoint { .. }
                                            | MetaError::RebootstrapRequired { .. }
                                            | MetaError::ReplayGap { .. }
                                    )
                                    || matches!(error, MetaError::Storage(message) if message == MISSING_REPLAY_STATE)
                            },
                            |e| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres pull transaction commit failed",
                                    e,
                                )
                            },
                        )
                        .await
                    })
                },
            )
            .await
            .map_err(|error| meta_error_to_shared("read_event_page", error))?
            .map_err(|error| meta_error_to_shared("read_event_page", error))
            })
            .await
        })
    }
}

impl SharedSessionPort for PgSharedMetadataAdapter {
    fn register_session<'a>(
        &'a self,
        request: &'a SessionRegistrationRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        let pool = Arc::clone(&self.command_pool);
        let request = request.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "register_session")?;
            let capabilities_json = serde_json::to_string(&request.capabilities).map_err(|e| {
                SharedMetadataError::Integrity {
                    operation: "register_session",
                    detail: RedactedBackendMessage::new(e.to_string()),
                }
            })?;
            let policy_epoch = i64::try_from(request.policy_epoch).map_err(|_| {
                SharedMetadataError::Integrity {
                    operation: "register_session",
                    detail: RedactedBackendMessage::new("policy epoch exceeds BIGINT"),
                }
            })?;
            let lease_seconds = i32::try_from(request.ttl.as_secs().max(1)).unwrap_or(60);
            let session_id = request.session_id;
            let session_id_text = session_id.to_string();
            let owner = request.owner;
            let owner_ret = owner.clone();
            let build = request.build;
            let volume_id = request.volume_id;

            Self::race_cancel(ctx, "register_session", async move {
                let outcome = Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "register client session",
                    move |client| {
                        Box::pin(async move {
                            register_session_row(
                                client,
                                volume_id,
                                &session_id_text,
                                &owner,
                                &build,
                                &capabilities_json,
                                policy_epoch,
                                lease_seconds,
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("register_session", error))?;

                let Some((fencing_token, returned_epoch, expires_at)) = outcome else {
                    return Err(SharedMetadataError::LeaseLost {
                        lease_kind: "client_session",
                        detail: RedactedBackendMessage::new("client session ownership changed"),
                    });
                };
                Ok(SessionLease {
                    session_id,
                    owner: owner_ret,
                    fencing_token,
                    policy_epoch: u64::try_from(returned_epoch).unwrap_or_default(),
                    expires_at,
                })
            })
            .await
        })
    }

    fn renew_session<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a SessionLease,
        policy_epoch: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        let pool = Arc::clone(&self.command_pool);
        let session_id = lease.session_id;
        let session_id_text = session_id.to_string();
        let owner = lease.owner.clone();
        let owner_ret = owner.clone();
        let expected_token = lease.fencing_token;
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "renew_session")?;
            let validated_epoch =
                i64::try_from(policy_epoch).map_err(|_| SharedMetadataError::Integrity {
                    operation: "renew_session",
                    detail: RedactedBackendMessage::new("policy epoch exceeds BIGINT"),
                })?;
            let lease_seconds = i32::try_from(ttl.as_secs().max(1)).unwrap_or(60);

            Self::race_cancel(ctx, "renew_session", async move {
                let outcome = Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "refresh client session",
                    move |client| {
                        Box::pin(async move {
                            renew_session_row(
                                client,
                                volume_id,
                                &session_id_text,
                                &owner,
                                expected_token,
                                validated_epoch,
                                lease_seconds,
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("renew_session", error))?;

                let Some((fencing_token, returned_epoch, expires_at)) = outcome else {
                    return Err(SharedMetadataError::LeaseLost {
                        lease_kind: "client_session",
                        detail: RedactedBackendMessage::new("client session ownership changed"),
                    });
                };
                Ok(SessionLease {
                    session_id,
                    owner: owner_ret,
                    fencing_token,
                    policy_epoch: u64::try_from(returned_epoch).unwrap_or_default(),
                    expires_at,
                })
            })
            .await
        })
    }

    fn close_session<'a>(
        &'a self,
        volume_id: i64,
        session_id: Uuid,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        let pool = Arc::clone(&self.command_pool);
        let session_id_text = session_id.to_string();
        let owner = owner.to_owned();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "close_session")?;
            let capabilities =
                encode_capabilities().map_err(|e| meta_error_to_shared("close_session", e))?;
            Self::race_cancel(ctx, "close_session", async move {
                Self::with_port_client(ctx, pool, timeout, "close client session", move |client| {
                    Box::pin(async move {
                        close_session_row(
                            client,
                            volume_id,
                            &session_id_text,
                            &owner,
                            crate::version::CLIENT_RELEASE,
                            &capabilities,
                        )
                        .await
                    })
                })
                .await
                .map_err(|error| meta_error_to_shared("close_session", error))
            })
            .await
        })
    }

    fn list_sessions<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<ClientSession>> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "list_sessions")?;
            Self::race_cancel(ctx, "list_sessions", async move {
                Self::with_port_client(ctx, pool, timeout, "read client sessions", move |client| {
                    Box::pin(async move { read_client_sessions(client, volume_id).await })
                })
                .await
                .map_err(|error| meta_error_to_shared("list_sessions", error))
            })
            .await
        })
    }

    fn prune_expired_sessions<'a>(
        &'a self,
        volume_id: i64,
        retention: Duration,
        max_sessions: usize,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "prune_expired_sessions")?;
            let retention_seconds = i32::try_from(retention.as_secs()).unwrap_or(i32::MAX);
            let limit = i64::try_from(max_sessions).unwrap_or(128);
            Self::race_cancel(ctx, "prune_expired_sessions", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "prune expired client sessions",
                    move |client| {
                        Box::pin(async move {
                            prune_expired_client_sessions_with_limit(
                                client,
                                volume_id,
                                retention_seconds,
                                limit,
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("prune_expired_sessions", error))
            })
            .await
        })
    }
}

impl SharedAllocatorPort for PgSharedMetadataAdapter {
    fn reserve_client_slot<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "reserve_client_slot")?;
            Self::race_cancel(ctx, "reserve_client_slot", async move {
                Self::with_port_client(ctx, pool, timeout, "reserve client slot", move |client| {
                    Box::pin(
                        async move { reserve_client_slot_with_client(client, volume_id).await },
                    )
                })
                .await
                .map_err(|error| meta_error_to_shared("reserve_client_slot", error))
            })
            .await
        })
    }

    fn reserve_allocator_namespaces<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, AllocatorNamespacePair> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "reserve_allocator_namespaces")?;
            Self::race_cancel(ctx, "reserve_allocator_namespaces", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "mint allocator namespaces",
                    move |client| {
                        Box::pin(async move {
                            let tx = client.transaction().await.map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres allocator transaction failed",
                                    error,
                                )
                            })?;
                            tx.execute(
                                "DELETE FROM counters WHERE vol = $1 AND name = $2",
                                &[&volume_id, &PG_RETIRED_INODE_COUNTER],
                            )
                            .await
                            .map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres retired allocator cleanup failed",
                                    error,
                                )
                            })?;
                            tx.execute(
                                "INSERT INTO counters (vol, name, value) VALUES ($1, $2, 1) ON CONFLICT (vol, name) DO NOTHING",
                                &[&volume_id, &PG_NEXT_ALLOCATOR_NAMESPACE_COUNTER],
                            )
                            .await
                            .map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres allocator namespace seed failed",
                                    error,
                                )
                            })?;
                            let row = tx
                                .query_one(
                                    "UPDATE counters SET value = value + 2 WHERE vol = $1 AND name = $2 RETURNING value - 2, value - 1",
                                    &[&volume_id, &PG_NEXT_ALLOCATOR_NAMESPACE_COUNTER],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres allocator namespace reservation failed",
                                        error,
                                    )
                                })?;
                            let inode: i64 = row.get(0);
                            let payload: i64 = row.get(1);
                            let inode_namespace = u32::try_from(inode).map_err(|_| {
                                MetaError::Storage("invalid allocator inode namespace".to_string())
                            })?;
                            let payload_namespace = u32::try_from(payload).map_err(|_| {
                                MetaError::Storage(
                                    "invalid allocator payload namespace".to_string(),
                                )
                            })?;
                            if inode_namespace == 0
                                || payload_namespace == 0
                                || inode_namespace > MAX_NAMESPACE
                                || payload_namespace > MAX_NAMESPACE
                            {
                                return Err(MetaError::Storage(
                                    "postgres allocator namespace exhausted".to_string(),
                                ));
                            }
                            tx.commit().await.map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres allocator namespace commit failed",
                                    error,
                                )
                            })?;
                            Ok(AllocatorNamespacePair {
                                inode_namespace,
                                payload_namespace,
                            })
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("reserve_allocator_namespaces", error))
            })
            .await
        })
    }

    fn advance_payload_upload_watermark<'a>(
        &'a self,
        volume_id: i64,
        watermark: PayloadUploadWatermark,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "advance_payload_upload_watermark")?;
            let payload_namespace =
                i32::try_from(watermark.namespace).map_err(|_| SharedMetadataError::Integrity {
                    operation: "advance_payload_upload_watermark",
                    detail: RedactedBackendMessage::new("payload watermark namespace is invalid"),
                })?;
            let acked_through = i64::try_from(watermark.acked_through).map_err(|_| {
                SharedMetadataError::Integrity {
                    operation: "advance_payload_upload_watermark",
                    detail: RedactedBackendMessage::new("payload watermark exceeds BIGINT"),
                }
            })?;
            Self::race_cancel(ctx, "advance_payload_upload_watermark", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "advance payload upload watermark",
                    move |client| {
                        Box::pin(async move {
                            let row = client
                                .query_one(
                                    "INSERT INTO snapshot_payload_upload_watermarks (vol, payload_namespace, acked_through) VALUES ($1, $2, $3) ON CONFLICT (vol, payload_namespace) DO UPDATE SET acked_through = GREATEST(snapshot_payload_upload_watermarks.acked_through, EXCLUDED.acked_through), updated_at = now() RETURNING acked_through",
                                    &[&volume_id, &payload_namespace, &acked_through],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres payload upload watermark advance failed",
                                        error,
                                    )
                                })?;
                            let persisted: i64 = row.get(0);
                            u64::try_from(persisted).map_err(|_| {
                                MetaError::Storage("negative payload upload watermark".to_owned())
                            })
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("advance_payload_upload_watermark", error))
            })
            .await
        })
    }
}

impl SharedVolumeSettingsPort for PgSharedMetadataAdapter {
    fn read_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettings> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "read_volume_settings")?;
            Self::race_cancel(ctx, "read_volume_settings", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read shared retention period",
                    move |client| {
                        Box::pin(async move {
                            let row = client
                                .query_opt(
                                    "SELECT volume_settings FROM metadata_state WHERE vol=$1",
                                    &[&volume_id],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "read shared retention period",
                                        error,
                                    )
                                })?
                                .ok_or_else(|| {
                                    MetaError::Storage(
                                        "read shared retention period: query returned an unexpected number of rows"
                                            .to_string(),
                                    )
                                })?;
                            let bytes: Option<Vec<u8>> = row.try_get(0).map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "read shared retention period",
                                    error,
                                )
                            })?;
                            Ok(bytes
                                .as_deref()
                                .map(VolumeSettings::decode_json)
                                .transpose()?
                                .unwrap_or_default())
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("read_volume_settings", error))
            })
            .await
        })
    }

    fn compare_and_set_volume_settings<'a>(
        &'a self,
        request: &'a VolumeSettingsCasRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettingsCasOutcome> {
        let pool = Arc::clone(&self.command_pool);
        let request = request.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "compare_and_set_volume_settings")?;
            Self::race_cancel(ctx, "compare_and_set_volume_settings", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "update volume settings",
                    move |client| {
                        Box::pin(async move {
                            compare_and_set_volume_settings_with_client(
                                client,
                                request.volume_id,
                                request.expected_revision,
                                request.next_settings,
                                &request.client_id,
                                request.client_timestamp_ms,
                                &request.fence,
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| stamp_error_to_shared("compare_and_set_volume_settings", error))
            })
            .await
        })
    }

    fn update_shared_s3_settings<'a>(
        &'a self,
        request: &'a SharedS3SettingsUpdateRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FormatInfo> {
        let pool = Arc::clone(&self.command_pool);
        let request = request.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "update_shared_s3_settings")?;
            Self::race_cancel(ctx, "update_shared_s3_settings", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "update shared S3 settings",
                    move |client| {
                        Box::pin(async move {
                            let update = S3VolumeSettingsUpdate {
                                endpoint: request.patch.endpoint.as_deref(),
                                bucket: request.patch.bucket.as_deref(),
                                access_key: request.patch.access_key.as_deref(),
                                secret_key: request.patch.secret_key.as_deref(),
                                region: request.patch.region.as_deref(),
                                trash_days: request.patch.trash_days,
                                expected_s3_target: request
                                    .expected_s3_target
                                    .as_ref()
                                    .map(|(endpoint, bucket)| (endpoint.as_str(), bucket.as_str())),
                            };
                            update_shared_s3_settings_with_fence(
                                client,
                                request.volume_id,
                                &request.expected_uuid,
                                update,
                                &request.client_id,
                                request.client_timestamp_ms,
                                Some(&request.fence),
                            )
                            .await
                        })
                    },
                )
                .await
                .map_err(|error| stamp_error_to_shared("update_shared_s3_settings", error))
            })
            .await
        })
    }
}

impl SharedRetainedAuthorityPort for PgSharedMetadataAdapter {
    fn list_retained_authority<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<RetainedEntry>> {
        let pool = Arc::clone(&self.command_pool);
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "list_retained_authority")?;
            Self::race_cancel(ctx, "list_retained_authority", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read retained lifecycle candidates",
                    move |client| {
                        Box::pin(async move {
                            let rows = client
                                .query(
                                    "SELECT receipt, record FROM trash_entry_authority WHERE vol=$1 ORDER BY receipt",
                                    &[&volume_id],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "read retained lifecycle candidates",
                                        error,
                                    )
                                })?;
                            let mut entries = Vec::with_capacity(rows.len());
                            for row in rows {
                                let receipt = Ino::try_from(row.get::<_, i64>(0)).map_err(|_| {
                                    MetaError::Storage("invalid shared trash receipt".into())
                                })?;
                                let bytes: Vec<u8> = row.get(1);
                                entries.push(decode_retained_entry(receipt, &bytes)?);
                            }
                            Ok(entries)
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("list_retained_authority", error))
            })
            .await
        })
    }

    fn read_retained_authority_receipts<'a>(
        &'a self,
        volume_id: i64,
        receipts: &'a [Ino],
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<RetainedEntry>> {
        let pool = Arc::clone(&self.command_pool);
        let receipts_i64: MetaResult<Vec<i64>> = receipts
            .iter()
            .map(|&receipt| {
                i64::try_from(receipt).map_err(|_| {
                    MetaError::Storage("trash receipt exceeds shared inode range".into())
                })
            })
            .collect();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, "read_retained_authority_receipts")?;
            let receipts = receipts_i64
                .map_err(|error| meta_error_to_shared("read_retained_authority_receipts", error))?;
            if receipts.is_empty() {
                return Ok(Vec::new());
            }
            Self::race_cancel(ctx, "read_retained_authority_receipts", async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "read retained authority conflicts",
                    move |client| {
                        Box::pin(async move {
                            let rows = client
                                .query(
                                    "SELECT receipt, record FROM trash_entry_authority WHERE vol=$1 AND receipt=ANY($2::BIGINT[])",
                                    &[&volume_id, &receipts],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "read retained authority conflicts",
                                        error,
                                    )
                                })?;
                            let mut entries = Vec::with_capacity(rows.len());
                            for row in rows {
                                let receipt = Ino::try_from(row.get::<_, i64>(0)).map_err(|_| {
                                    MetaError::Storage("invalid shared trash receipt".into())
                                })?;
                                let bytes: Vec<u8> = row.get(1);
                                entries.push(decode_retained_entry(receipt, &bytes)?);
                            }
                            Ok(entries)
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared("read_retained_authority_receipts", error))
            })
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{CheckpointDescriptorFailure, PgSyncFailure};
    use crate::pg_engine::volume_protocol::is_volume_read_policy_rejection;
    use crate::shared_metadata::error::{
        RETAINED_CONFLICTING_TRANSITION, RETAINED_NO_SHARED_ADMISSION, RETAINED_RECEIPT_REMOVAL,
        RETAINED_STALE_EXPIRY,
    };
    use crate::shared_metadata::replication::batching::is_retained_publication_rejection;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn meta_error_round_trip_preserves_classifiers_and_user_visible_text() {
        let cases: Vec<(&str, MetaError, bool)> = vec![
            (
                "unsupported_format",
                MetaError::UnsupportedFormatVersion {
                    found: 99,
                    expected: 7,
                },
                true,
            ),
            (
                "upgrade_write_requirement",
                MetaError::UpgradeRequired {
                    reason: UpgradeRequiredReason::WriteRequirementNewer {
                        found: 9,
                        supported: 1,
                    },
                },
                true,
            ),
            (
                "upgrade_protocol_unknown",
                MetaError::UpgradeRequired {
                    reason: UpgradeRequiredReason::VolumeProtocolUnknown {
                        detail: "unknown field `future_flag`".to_owned(),
                    },
                },
                true,
            ),
            (
                "upgrade_schema_component",
                MetaError::UpgradeRequired {
                    reason: UpgradeRequiredReason::SchemaComponentNewer {
                        component: "core".to_owned(),
                        found: 99,
                        known: 2,
                    },
                },
                true,
            ),
            (
                "upgrade_unknown_format_field",
                MetaError::UpgradeRequired {
                    reason: UpgradeRequiredReason::UnknownFormatInfoField {
                        field: "new_field".to_owned(),
                    },
                },
                true,
            ),
            (
                "protocol_missing",
                MetaError::VolumeProtocolRejected(ProtocolRejection::Missing),
                true,
            ),
            (
                "protocol_epoch_conflict",
                MetaError::VolumeProtocolRejected(ProtocolRejection::EpochConflict {
                    expected: 2,
                    found: 5,
                }),
                true,
            ),
            (
                "protocol_event_not_representable",
                MetaError::VolumeProtocolRejected(ProtocolRejection::EventNotRepresentable {
                    kind: "set_volume_settings_v3",
                    capability: "volume_settings_v3",
                }),
                true,
            ),
            (
                "protocol_maintenance_forbidden_default",
                MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden {
                    reason: "maintenance_capability_missing",
                    capability: "payload_gc_v2".to_owned(),
                }),
                true,
            ),
            (
                "protocol_maintenance_forbidden_other_reason",
                MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden {
                    reason: "unsupported_schema",
                    capability: "payload_gc".to_owned(),
                }),
                true,
            ),
            (
                "protocol_inconsistent",
                MetaError::VolumeProtocolRejected(ProtocolRejection::Inconsistent(
                    "cap_x".to_owned(),
                )),
                true,
            ),
            (
                "protocol_unknown_capability",
                MetaError::VolumeProtocolRejected(ProtocolRejection::UnknownCapability(
                    "future_cap".to_owned(),
                )),
                true,
            ),
            (
                "needs_migration",
                MetaError::NeedsMigration { found: 6 },
                true,
            ),
            (
                "repair_required",
                MetaError::RepairRequired("stored volume protocol: inconsistent".to_owned()),
                true,
            ),
            (
                "payload_publication_fenced",
                MetaError::Storage(PAYLOAD_PUBLICATION_FENCED_MESSAGE.to_owned()),
                true,
            ),
            (
                "retained_no_shared_admission",
                MetaError::Storage(RETAINED_NO_SHARED_ADMISSION.to_owned()),
                true,
            ),
            (
                "retained_conflicting_transition",
                MetaError::Storage(format!(
                    "retained entry 42 {RETAINED_CONFLICTING_TRANSITION}"
                )),
                true,
            ),
            (
                "retained_stale_expiry",
                MetaError::Storage(format!("retained entry 99 {RETAINED_STALE_EXPIRY}")),
                true,
            ),
            (
                "retained_receipt_removal",
                MetaError::Storage(format!("retained entry 7 {RETAINED_RECEIPT_REMOVAL}")),
                true,
            ),
            (
                "generic_storage",
                MetaError::Storage(MISSING_REPLAY_STATE.to_owned()),
                true,
            ),
            (
                "serialization_abort_storage",
                MetaError::Storage(
                    "postgres publish failed: injected serialization abort (sqlstate=40001)"
                        .to_owned(),
                ),
                true,
            ),
            (
                "constraint_storage",
                MetaError::Storage(
                    "postgres insert failed: duplicate key (vol)=(42); retry (sqlstate=23505)"
                        .to_owned(),
                ),
                true,
            ),
            (
                "missing_session_schema_storage",
                MetaError::Storage(
                    "read volume protocol for session failed: client_sessions schema is missing (SQLSTATE 42P01); stop mounts and janitors, then run `studiofs mupdate <volume> --dry-run` (add `--repair-schema` to restore dropped tables)".to_owned(),
                ),
                true,
            ),
            (
                "remote_unavailable",
                MetaError::RemoteUnavailable("connection refused".to_owned()),
                false,
            ),
            (
                "timeout",
                MetaError::Timeout("statement timed out".to_owned()),
                false,
            ),
            (
                "worker_shutdown_cancelled",
                MetaError::WorkerShutdownCancelled,
                true,
            ),
            (
                "operation_cancelled",
                MetaError::OperationCancelled {
                    operation: "read_head_state",
                },
                true,
            ),
            (
                "invalid_checkpoint_descriptor",
                MetaError::InvalidCheckpointDescriptor {
                    reason: CheckpointDescriptorFailure::Checksum,
                },
                true,
            ),
            (
                "bootstrap_checkpoint_missing",
                MetaError::BootstrapCheckpointDescriptorMissing,
                true,
            ),
            (
                "unsupported_checkpoint_encoding",
                MetaError::UnsupportedCheckpointEncoding {
                    format: 9,
                    schema: 9,
                },
                true,
            ),
            (
                "need_compatible_checkpoint",
                MetaError::NeedCompatibleCheckpoint { replay_floor: 12 },
                true,
            ),
            (
                "replay_gap",
                MetaError::ReplayGap {
                    local_version: 5,
                    first_available_version: 8,
                    target_version: 10,
                },
                true,
            ),
            (
                "rebootstrap_required",
                MetaError::RebootstrapRequired {
                    local_version: 1,
                    retained_floor: 5,
                    checkpoint_version: 6,
                    target_version: 10,
                },
                true,
            ),
            (
                "event_too_large",
                MetaError::EventTooLarge {
                    estimated: 10_000,
                    limit: 4_096,
                },
                true,
            ),
        ];

        for (label, original, expect_exact_text) in cases {
            let shared = meta_error_to_shared("test_op", original.clone());
            let round_tripped = shared.into_meta_error();

            assert_eq!(
                is_volume_read_policy_rejection(&round_tripped),
                is_volume_read_policy_rejection(&original),
                "is_volume_read_policy_rejection mismatch for {label}: {round_tripped:?}"
            );
            assert_eq!(
                is_retained_publication_rejection(&round_tripped),
                is_retained_publication_rejection(&original),
                "is_retained_publication_rejection mismatch for {label}: {round_tripped:?}"
            );
            assert_eq!(
                round_tripped.is_reachability_error(),
                original.is_reachability_error(),
                "is_reachability_error mismatch for {label}: {round_tripped:?}"
            );
            assert_eq!(
                PgSyncFailure::from_error(&round_tripped),
                PgSyncFailure::from_error(&original),
                "PgSyncFailure mismatch for {label}: {round_tripped:?}"
            );
            if expect_exact_text {
                assert_eq!(
                    round_tripped.to_string(),
                    original.to_string(),
                    "user-visible text changed for {label}"
                );
            }
        }

        // Verify secret redaction still holds for Storage / RepairRequired.
        let secret_storage = MetaError::Storage(
            "connect failed for postgres://user:supersecret@db.internal:5432/app".to_owned(),
        );
        let shared = meta_error_to_shared("test_op", secret_storage);
        let rendered = format!("{shared:?} {shared}");
        assert!(!rendered.contains("supersecret"));
        assert!(!rendered.contains("postgres://"));
    }

    #[tokio::test]
    async fn race_cancel_aborts_pending_future_on_cancellation() {
        let cancel = CancellationToken::new();
        let ctx = RemoteCallContext::with_timeout(Duration::from_secs(10), cancel.clone());
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            trigger.cancel();
        });
        let result: SharedMetadataResult<()> = PgSharedMetadataAdapter::race_cancel(
            &ctx,
            "test_cancel_op",
            std::future::pending::<SharedMetadataResult<()>>(),
        )
        .await;
        assert!(matches!(
            result,
            Err(SharedMetadataError::Cancelled {
                operation: "test_cancel_op",
                cause: crate::shared_metadata::CancellationCause::Caller,
            })
        ));
    }
}
