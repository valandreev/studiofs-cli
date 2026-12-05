//! PostgreSQL implementation of [`SharedCheckpointPort`] (SFS-1036).
//!
//! Checkpoint leases live in `bootstrap_checkpoint_leases`. Publication stamps
//! the caller's session (`STAMP_PUBLICATION_SESSION`) and runs the fenced
//! upsert in one transaction; the upsert matches only under the live lease and
//! an advancing checkpoint version, so a lost lease and a superseded version
//! both commit nothing and are reported as `LeaseLost`. Pruning serializes with
//! other pruners through `pg_try_advisory_xact_lock` and with replay readers
//! through their shared advisory lock on the same key, and fences maintenance
//! with `fence_maintenance` under the `metadata_state` row lock.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::engine::{MetaError, MetaResult};
use crate::shared_metadata::checkpoints::pruning::{
    calculate_safe_prune_floor, durable_prune_floor, should_skip_event_log_prune,
};
use crate::shared_metadata::error::{
    MaintenanceFenceReason, RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::{SharedCheckpointPort, SharedMetadataFuture};
use crate::shared_metadata::types::{
    CheckpointPublishRequest, CheckpointPublishResponse, EventLogPruneRequest,
    EventLogPruneResponse, LeaseToken, RemoteCallContext,
};

use super::super::checkpoint_coordinator::checkpoint_lease_millis;
use super::super::client_sessions::{StampError, stamp_publication_session};
use super::super::janitor::pg_event_log_prune_lock_key;
use super::super::metadata_io::checkpoint_freshness_observation_from_row;
use super::super::{PgMetaEngine, sql};
use super::{PgSharedMetadataAdapter, meta_error_to_shared, stamp_error_to_shared};

fn nonnegative(value: i64, name: &str) -> MetaResult<i64> {
    if value < 0 {
        return Err(MetaError::Storage(format!(
            "postgres {name} must be nonnegative"
        )));
    }
    Ok(value)
}

fn get_i64(row: &tokio_postgres::Row, index: usize, context: &'static str) -> MetaResult<i64> {
    row.try_get(index)
        .map_err(|error| PgMetaEngine::classify_pg_error(context, error))
}

fn to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or_default()
}

impl SharedCheckpointPort for PgSharedMetadataAdapter {
    fn claim_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        const OPERATION: &str = "claim_checkpoint_lease";
        let pool = Arc::clone(&self.command_pool);
        let owner = owner.to_owned();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            let lease_ms = checkpoint_lease_millis(ttl)
                .map_err(|error| meta_error_to_shared(OPERATION, error))?;
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "claim bootstrap checkpoint lease",
                    move |client| {
                        Box::pin(async move {
                            let row = client
                                .query_opt(
                                    sql::CLAIM_BOOTSTRAP_CHECKPOINT_LEASE,
                                    &[&volume_id, &owner, &lease_ms],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres bootstrap checkpoint lease claim failed",
                                        error,
                                    )
                                })?;
                            let Some(row) = row else {
                                return Ok(None);
                            };
                            let actual_owner = row.try_get::<_, String>(0).map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres bootstrap checkpoint lease owner parse failed",
                                    error,
                                )
                            })?;
                            if actual_owner != owner {
                                return Err(MetaError::Storage(
                                    "postgres bootstrap checkpoint lease owner changed during claim"
                                        .to_string(),
                                ));
                            }
                            let expires_at =
                                row.try_get::<_, DateTime<Utc>>(1).map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres bootstrap checkpoint lease expiry parse failed",
                                        error,
                                    )
                                })?;
                            let fencing_token = get_i64(
                                &row,
                                2,
                                "postgres bootstrap checkpoint lease fence parse failed",
                            )?;
                            Ok(Some(LeaseToken {
                                owner,
                                fencing_token,
                                expires_at,
                            }))
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))
            })
            .await
        })
    }

    fn release_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        const OPERATION: &str = "release_checkpoint_lease";
        let pool = Arc::clone(&self.command_pool);
        let owner = lease.owner.clone();
        let fencing_token = lease.fencing_token;
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "release bootstrap checkpoint lease",
                    move |client| {
                        Box::pin(async move {
                            client
                                .execute(
                                    sql::RELEASE_BOOTSTRAP_CHECKPOINT_LEASE,
                                    &[&volume_id, &owner, &fencing_token],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres bootstrap checkpoint lease release failed",
                                        error,
                                    )
                                })?;
                            Ok(())
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))
            })
            .await
        })
    }

    fn publish_checkpoint<'a>(
        &'a self,
        request: &'a CheckpointPublishRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CheckpointPublishResponse> {
        const OPERATION: &str = "publish_checkpoint";
        let pool = Arc::clone(&self.command_pool);
        // Cheap: the checkpoint payload is shared, not copied.
        let request = request.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            let invalid =
                |detail: &str| meta_error_to_shared(OPERATION, MetaError::Storage(detail.into()));
            let metadata_format_version = i16::try_from(request.metadata_format_version)
                .map_err(|_| invalid("metadata format version exceeds PostgreSQL SMALLINT"))?;
            let epoch = i64::try_from(request.fence.policy_epoch)
                .map_err(|_| invalid("shared policy epoch exceeds signed 64-bit range"))?;
            let session_id = request.fence.session_id.to_string();
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "publish fenced bootstrap checkpoint",
                    move |client| {
                        Box::pin(async move {
                            #[cfg(feature = "test-successor")]
                            let successor = SuccessorEncoding::encode(&request);
                            let tx = client.transaction().await.map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "begin bootstrap checkpoint publication",
                                    error,
                                )
                            })?;
                            match stamp_publication_session(
                                &tx,
                                request.volume_id,
                                &session_id,
                                &request.fence.session_owner,
                                request.fence.session_fencing_token,
                                epoch,
                            )
                            .await
                            {
                                Ok(()) => {}
                                Err(StampError::Other(error)) => return Err(error),
                                Err(stale) => {
                                    tx.rollback().await.map_err(|error| {
                                        PgMetaEngine::classify_pg_error(
                                            "rollback stale checkpoint publication",
                                            error,
                                        )
                                    })?;
                                    return Ok(Err(stamp_error_to_shared(OPERATION, stale)));
                                }
                            }
                            let sha_slice: &[u8] = &request.checkpoint_sha256;
                            let row = tx
                                .query_opt(
                                    sql::UPSERT_FENCED_METADATA_CHECKPOINT,
                                    &[
                                        &request.volume_id,
                                        &metadata_format_version,
                                        &request.head_version,
                                        &request.checkpoint_version,
                                        &request.total_event_payload_bytes,
                                        &*request.checkpoint_bytes,
                                        &sha_slice,
                                        &request.format_info_bytes,
                                        &request.lease.owner,
                                        &request.lease.fencing_token,
                                    ],
                                )
                                .await
                                .map_err(|error| {
                                    PgMetaEngine::classify_pg_error(
                                        "postgres fenced checkpoint upsert failed",
                                        error,
                                    )
                                })?;
                            let response = row
                                .as_ref()
                                .map(|row| {
                                    let observation =
                                        checkpoint_freshness_observation_from_row(row)?;
                                    let total =
                                        i64::try_from(observation.total_event_payload_bytes)
                                            .unwrap_or(i64::MAX);
                                    let covered = total.saturating_sub(
                                        i64::try_from(observation.event_payload_bytes)
                                            .unwrap_or(i64::MAX),
                                    );
                                    MetaResult::Ok(CheckpointPublishResponse {
                                        checkpoint_version: i64::try_from(
                                            observation.checkpoint_version,
                                        )
                                        .unwrap_or(i64::MAX),
                                        publication_generation: get_i64(
                                            row,
                                            7,
                                            "postgres checkpoint generation parse failed",
                                        )?,
                                        head_version: i64::try_from(observation.head_version)
                                            .unwrap_or(i64::MAX),
                                        total_event_payload_bytes: total,
                                        checkpoint_total_event_bytes: covered,
                                        checkpoint_age_ms: i64::try_from(
                                            observation.checkpoint_age.as_millis(),
                                        )
                                        .unwrap_or(i64::MAX),
                                        format_info_present: observation.format_info_present,
                                    })
                                })
                                .transpose()?;
                            #[cfg(feature = "test-successor")]
                            if response.is_some() {
                                successor.publish(&tx, &request).await?;
                            }
                            tx.commit().await.map_err(|error| {
                                PgMetaEngine::classify_pg_error(
                                    "commit bootstrap checkpoint publication",
                                    error,
                                )
                            })?;
                            Ok(response.ok_or_else(|| SharedMetadataError::LeaseLost {
                                lease_kind: "checkpoint",
                                detail: RedactedBackendMessage::new(
                                    "checkpoint lease lost or a newer checkpoint is published",
                                ),
                            }))
                        })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))?
            })
            .await
        })
    }

    fn prune_event_log<'a>(
        &'a self,
        request: &'a EventLogPruneRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<EventLogPruneResponse>> {
        const OPERATION: &str = "prune_event_log";
        let pool = Arc::clone(&self.command_pool);
        let request = request.clone();
        Box::pin(async move {
            let timeout = self.effective_timeout(ctx, OPERATION)?;
            let batch_limit = i64::try_from(request.max_batches)
                .ok()
                .filter(|limit| *limit > 0)
                .ok_or_else(|| {
                    meta_error_to_shared(
                        OPERATION,
                        MetaError::Storage(
                            "postgres event-log prune batch limit must be positive".to_string(),
                        ),
                    )
                })?;
            Self::race_cancel(ctx, OPERATION, async move {
                Self::with_port_client(
                    ctx,
                    pool,
                    timeout,
                    "prune postgres event log",
                    move |client| {
                        Box::pin(async move { prune_once(client, &request, batch_limit).await })
                    },
                )
                .await
                .map_err(|error| meta_error_to_shared(OPERATION, error))?
            })
            .await
        })
    }
}

/// One bounded prune transaction.
///
/// Retention pruning is non-publication maintenance: it deletes only
/// already-checkpointed `event_log` batches and advances
/// `metadata_state.event_log_prune_floor` / `event_log_pruned_rows` without
/// publishing versions, events, checkpoints, format headers, or settings, so
/// it does not stamp a publication session.
async fn prune_once(
    client: &mut tokio_postgres::Client,
    request: &EventLogPruneRequest,
    batch_limit: i64,
) -> MetaResult<SharedMetadataResult<Option<EventLogPruneResponse>>> {
    const OPERATION: &str = "prune_event_log";
    let volume_id = request.volume_id;
    let progress = if let Some(state) = client
        .query_opt(sql::SELECT_EVENT_LOG_PRUNE_PROGRESS, &[&volume_id])
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres event-log prune progress query failed", error)
        })? {
        Some((
            get_i64(
                &state,
                0,
                "postgres event-log checkpoint version parse failed",
            )?,
            get_i64(&state, 1, "postgres event-log prune floor parse failed")?,
        ))
    } else {
        None
    };
    if should_skip_event_log_prune(progress) {
        return Ok(Ok(None));
    }

    let tx = client.transaction().await.map_err(|error| {
        PgMetaEngine::classify_pg_error("postgres event-log prune transaction failed", error)
    })?;
    let lock_acquired = tx
        .query_one(
            sql::TRY_EVENT_LOG_PRUNE_ADVISORY_LOCK,
            &[&pg_event_log_prune_lock_key(volume_id)],
        )
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres event-log prune advisory lock failed", error)
        })?
        .try_get::<_, bool>(0)
        .map_err(|error| {
            PgMetaEngine::classify_pg_error(
                "postgres event-log prune advisory lock result parse failed",
                error,
            )
        })?;
    if !lock_acquired {
        return Ok(Ok(None));
    }

    let Some(state) = tx
        .query_opt(sql::SELECT_EVENT_LOG_PRUNE_STATE, &[&volume_id])
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres event-log prune state query failed", error)
        })?
    else {
        return Ok(Ok(None));
    };

    let capabilities: Vec<&str> = request
        .fence
        .capabilities
        .iter()
        .map(String::as_str)
        .collect();
    let fence =
        match super::super::volume_protocol::fence_maintenance_epoch(&tx, volume_id, &capabilities)
            .await
        {
            Ok(epoch) if epoch == request.fence.policy_epoch => Ok(()),
            Ok(found) => Err(SharedMetadataError::MaintenanceFenced(
                MaintenanceFenceReason::PolicyEpochStale {
                    expected: request.fence.policy_epoch,
                    found,
                },
            )),
            Err(error)
                if super::super::volume_protocol::is_volume_read_policy_rejection(&error) =>
            {
                Err(meta_error_to_shared(OPERATION, error))
            }
            Err(error) => return Err(error),
        };
    if let Err(rejection) = fence {
        tx.rollback().await.map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres event-log prune rollback failed", error)
        })?;
        return Ok(Err(rejection));
    }

    let checkpoint_version = nonnegative(
        get_i64(
            &state,
            0,
            "postgres event-log checkpoint version parse failed",
        )?,
        "checkpoint version",
    )?;
    let current_floor = nonnegative(
        get_i64(&state, 1, "postgres event-log prune floor parse failed")?,
        "event-log prune floor",
    )?;
    let source_floor = tx
        .query_one(sql::SELECT_EVENT_LOG_SOURCE_PRUNE_FLOOR, &[&volume_id])
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error(
                "postgres event-log snapshot retention query failed",
                error,
            )
        })?
        .try_get::<_, Option<i64>>(0)
        .map_err(|error| {
            PgMetaEngine::classify_pg_error(
                "postgres event-log snapshot retention parse failed",
                error,
            )
        })?
        .map(|floor| nonnegative(floor, "snapshot source prune floor"))
        .transpose()?;
    // metadata_state always holds the 0.2.5 encoding. A successor checkpoint
    // may be older after a baseline writer takes over, but every supported
    // decoder can rebootstrap from this same pruning anchor.
    let safe_floor = calculate_safe_prune_floor(checkpoint_version, source_floor, current_floor)?;
    if current_floor >= safe_floor {
        return Ok(Ok(None));
    }

    let deleted = tx
        .query_one(
            sql::DELETE_EVENT_LOG_PRUNE_BATCH,
            &[&volume_id, &safe_floor, &batch_limit],
        )
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres event-log prune delete failed", error)
        })?;
    let pruned_rows = nonnegative(
        get_i64(
            &deleted,
            0,
            "postgres event-log pruned-row count parse failed",
        )?,
        "pruned rows",
    )?;
    let max_deleted_batch = deleted
        .try_get::<_, Option<i64>>(1)
        .map_err(|error| {
            PgMetaEngine::classify_pg_error(
                "postgres event-log deleted batch version parse failed",
                error,
            )
        })?
        .map(|batch_version| nonnegative(batch_version, "deleted batch version"))
        .transpose()?;

    let has_remaining = tx
        .query_opt(
            sql::SELECT_EVENT_LOG_REMAINING_BELOW_FLOOR,
            &[&volume_id, &safe_floor],
        )
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres event-log remaining-row query failed", error)
        })?
        .is_some();
    let durable_floor =
        durable_prune_floor(current_floor, max_deleted_batch, has_remaining, safe_floor);
    let state = tx
        .query_one(
            sql::UPDATE_EVENT_LOG_PRUNE_STATE,
            &[&volume_id, &durable_floor, &pruned_rows],
        )
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres event-log prune state update failed", error)
        })?;
    let durable_floor = nonnegative(
        get_i64(
            &state,
            0,
            "postgres durable event-log prune floor parse failed",
        )?,
        "durable event-log prune floor",
    )?;
    let total_pruned_rows = nonnegative(
        get_i64(
            &state,
            1,
            "postgres total event-log pruned-row counter parse failed",
        )?,
        "total event-log pruned rows",
    )?;

    tx.commit().await.map_err(|error| {
        PgMetaEngine::classify_pg_error("postgres event-log prune commit failed", error)
    })?;
    Ok(Ok(Some(EventLogPruneResponse {
        pruned_rows: to_u64(pruned_rows),
        total_pruned_rows: to_u64(total_pruned_rows),
        new_prune_floor: durable_floor,
        safe_target_floor: safe_floor,
        more_remaining: has_remaining,
    })))
}

/// Test-only successor encoding published beside the baseline checkpoint.
#[cfg(feature = "test-successor")]
struct SuccessorEncoding {
    bytes: Vec<u8>,
    sha256: [u8; 32],
}

#[cfg(feature = "test-successor")]
impl SuccessorEncoding {
    fn encode(request: &CheckpointPublishRequest) -> Self {
        use sha2::{Digest, Sha256};
        let bytes = crate::snapshot::ServingCheckpoint::encode_successor(
            &request.checkpoint_bytes,
            request.volume_id,
            request.checkpoint_version,
        );
        let sha256 = Sha256::digest(&bytes).into();
        Self { bytes, sha256 }
    }

    async fn publish(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        request: &CheckpointPublishRequest,
    ) -> MetaResult<()> {
        use crate::snapshot::ServingCheckpoint;

        let classify =
            |error| PgMetaEngine::classify_pg_error("publish successor checkpoint encoding", error);
        if !tx
            .query_one(sql::CHECKPOINT_ENCODINGS_AVAILABLE, &[])
            .await
            .map_err(classify)?
            .try_get::<_, bool>(0)
            .map_err(classify)?
        {
            return Ok(());
        }
        let format = ServingCheckpoint::FORMAT_VERSION;
        let schema = ServingCheckpoint::SCHEMA_VERSION;
        let checksum = self.sha256.as_slice();
        let params: &[&(dyn tokio_postgres::types::ToSql + Sync)] = &[
            &request.volume_id,
            &request.checkpoint_version,
            &format,
            &schema,
            &self.bytes,
            &checksum,
        ];
        let inserted = tx
            .execute(sql::INSERT_CHECKPOINT_ENCODING, params)
            .await
            .map_err(classify)?;
        if inserted == 0
            && !tx
                .query_one(sql::CHECK_EXISTING_CHECKPOINT_ENCODING, params)
                .await
                .map_err(classify)?
                .try_get::<_, bool>(0)
                .map_err(classify)?
        {
            return Err(MetaError::InvalidCheckpointDescriptor {
                reason: crate::CheckpointDescriptorFailure::EnvelopeIdentity,
            });
        }
        match super::super::volume_protocol::fence_maintenance(tx, request.volume_id).await {
            Ok(()) => {
                tx.execute(
                    sql::DELETE_SUPERSEDED_CHECKPOINT_ENCODINGS,
                    &[
                        &request.volume_id,
                        &request.checkpoint_version,
                        &format,
                        &schema,
                    ],
                )
                .await
                .map_err(classify)?;
            }
            // Publishing a new encoding is safe even if pruning must wait.
            Err(MetaError::VolumeProtocolRejected(
                crate::volume_protocol::ProtocolRejection::MaintenanceForbidden { .. },
            )) => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }
}
