//! Owns remote metadata snapshot reads and local checkpoint import.

#[cfg(test)]
use super::RemoteApplyCoordinator;
use super::{
    PgMetaEngine, PgSnapshotBackend, SnapshotBackendAccess, StartupSnapshotImportMode, runtime, sql,
};
use crate::engine::{BootstrapCheckpointDescriptor, CheckpointEncoding, MetaError, MetaResult};
use crate::events::MetaEvent;
#[cfg(test)]
use crate::events::encode_event;
use crate::shared_metadata::checkpoints::bootstrap::{
    RemoteHeadCheckpointState, downloaded_checkpoint_replay_start,
    should_download_startup_checkpoint,
};
use crate::snapshot::ServingCheckpoint;
#[cfg(test)]
use crate::version::SHARED_VOLUME_FORMAT;
use crate::version::{SERVING_CHECKPOINT_FORMAT, SERVING_CHECKPOINT_SCHEMA};
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

pub(super) const MISSING_RETAINED_PUBLICATION_STATE: &str =
    "lock retained publication: metadata state missing";

fn descriptor_row_error(error: tokio_postgres::Error) -> MetaError {
    MetaError::Storage(format!(
        "postgres bootstrap checkpoint descriptor row is invalid: {error}"
    ))
}

fn try_descriptor_from_row(row: &tokio_postgres::Row) -> MetaResult<BootstrapCheckpointDescriptor> {
    Ok(BootstrapCheckpointDescriptor {
        volume_id: row
            .try_get::<_, Option<i64>>("vol")
            .map_err(descriptor_row_error)?
            .unwrap_or_default(),
        volume_uuid: row
            .try_get::<_, Option<String>>("uuid")
            .map_err(descriptor_row_error)?
            .unwrap_or_default(),
        metadata_format_version: row
            .try_get::<_, Option<i16>>("metadata_format_version")
            .map_err(descriptor_row_error)?
            .and_then(|version| u16::try_from(version).ok())
            .unwrap_or_default(),
        remote_head_version: row
            .try_get::<_, Option<i64>>("version")
            .map_err(descriptor_row_error)?
            .unwrap_or(-1),
        checkpoint_version: row
            .try_get::<_, Option<i64>>("checkpoint_version")
            .map_err(descriptor_row_error)?
            .unwrap_or(-1),
        checkpoint_encoding: row
            .try_get::<_, Option<i16>>("checkpoint_format")
            .map_err(descriptor_row_error)?
            .zip(
                row.try_get::<_, Option<i16>>("checkpoint_schema")
                    .map_err(descriptor_row_error)?,
            )
            .map(|(format, schema)| CheckpointEncoding { format, schema }),
        checkpoint_bytes: row
            .try_get::<_, Option<Vec<u8>>>("snapshot")
            .map_err(descriptor_row_error)?
            .unwrap_or_default(),
        checkpoint_sha256: row
            .try_get::<_, Option<Vec<u8>>>("checkpoint_sha256")
            .map_err(descriptor_row_error)?
            .unwrap_or_default(),
        format_info_bytes: row
            .try_get::<_, Option<Vec<u8>>>("format_info")
            .map_err(descriptor_row_error)?
            .unwrap_or_default(),
        publication_state: row
            .try_get::<_, Option<String>>("checkpoint_publication_state")
            .map_err(descriptor_row_error)?
            .unwrap_or_default(),
        publication_generation: row
            .try_get::<_, Option<i64>>("checkpoint_generation")
            .map_err(descriptor_row_error)?
            .unwrap_or_default(),
    })
}

use crate::shared_metadata::checkpoints::selection::{
    CheckpointSelection, check_bootstrap_descriptor_compatibility,
    read_serving_checkpoint_via_port, select_and_decode_checkpoint,
};

pub(super) async fn read_bootstrap_checkpoint_and_decode_with_pool(
    command_pool: Arc<runtime::PgConnectionPool>,
    volume_id: i64,
    command_timeout: std::time::Duration,
) -> MetaResult<(BootstrapCheckpointDescriptor, ServingCheckpoint)> {
    PgMetaEngine::with_postgres_client_timeout(
        command_pool,
        command_timeout,
        "bootstrap checkpoint descriptor",
        |client| {
            Box::pin(checkpoint_transaction(client, async move |tx| {
                let (descriptor, checkpoint) = read_checkpoint(tx, volume_id).await?;
                super::check_volume_read_policy(tx, volume_id, Some(&descriptor)).await?;
                Ok((descriptor, checkpoint))
            }))
        },
    )
    .await?
}

async fn checkpoint_transaction<T>(
    client: &mut tokio_postgres::Client,
    read: impl AsyncFnOnce(&tokio_postgres::Transaction<'_>) -> MetaResult<T>,
) -> MetaResult<MetaResult<T>> {
    let tx = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error(
                "postgres bootstrap checkpoint transaction start failed",
                error,
            )
        })?;
    let read = read(&tx).await;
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
            ) || super::volume_protocol::is_volume_read_policy_rejection(error)
        },
        |error| {
            PgMetaEngine::classify_pg_error(
                "postgres bootstrap checkpoint transaction finish failed",
                error,
            )
        },
    )
    .await
}

/// Select and validate a serving checkpoint using the caller's PostgreSQL snapshot.
pub async fn read_compatible_checkpoint<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    volume_id: i64,
) -> MetaResult<BootstrapCheckpointDescriptor> {
    let (descriptor, _) = read_checkpoint(client, volume_id).await?;
    super::check_volume_read_policy(client, volume_id, Some(&descriptor)).await?;
    Ok(descriptor)
}

/// Validate the frozen replay tail without advancing any local cursor.
pub async fn validate_checkpoint_replay(
    client: &tokio_postgres::Transaction<'_>,
    descriptor: &BootstrapCheckpointDescriptor,
) -> MetaResult<()> {
    let mut cursor = descriptor.checkpoint_version;
    let target = descriptor.remote_head_version;
    while cursor < target {
        let page = PgMetaEngine::query_foreign_event_page(
            client,
            descriptor.volume_id,
            cursor,
            target,
            64,
            8 * 1024 * 1024,
        )
        .await?;
        let replayed = pg_rows_to_replayed_rows(page.rows)?;
        cursor = super::RemoteApplyCoordinator::validated_tail_cursor(cursor, target, &replayed)?;
    }
    Ok(())
}

async fn checkpoint_encodings_available<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
) -> MetaResult<bool> {
    client
        .query_one(sql::CHECKPOINT_ENCODINGS_AVAILABLE, &[])
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error(
                "postgres checkpoint encoding availability query failed",
                error,
            )
        })?
        .try_get(0)
        .map_err(descriptor_row_error)
}

async fn read_checkpoint<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    volume_id: i64,
) -> MetaResult<(BootstrapCheckpointDescriptor, ServingCheckpoint)> {
    let has_encodings = checkpoint_encodings_available(client).await?;
    // Every candidate query shares the caller's read snapshot.
    select_and_decode_checkpoint(
        has_encodings,
        |selection| select_bootstrap_checkpoint(client, volume_id, selection),
        BootstrapCheckpointDescriptor::validate_and_decode,
    )
    .await
}

async fn select_bootstrap_checkpoint<C: tokio_postgres::GenericClient + Sync>(
    client: &C,
    volume_id: i64,
    selection: CheckpointSelection,
) -> MetaResult<BootstrapCheckpointDescriptor> {
    let row = checked_bootstrap_row(
        if let CheckpointSelection::Compatible { excluded } = selection {
            let excluded_formats: Vec<_> =
                excluded.iter().map(|item| item.encoding.format).collect();
            let excluded_schemas: Vec<_> =
                excluded.iter().map(|item| item.encoding.schema).collect();
            let excluded_versions: Vec<_> = excluded.iter().map(|item| item.version).collect();
            client
                .query_opt(
                    sql::SELECT_COMPATIBLE_CHECKPOINT_DESCRIPTOR,
                    &[
                        &volume_id,
                        &(SERVING_CHECKPOINT_FORMAT.min_supported as i16),
                        &ServingCheckpoint::FORMAT_VERSION,
                        &(SERVING_CHECKPOINT_SCHEMA.min_supported as i16),
                        &ServingCheckpoint::SCHEMA_VERSION,
                        &excluded_formats,
                        &excluded_schemas,
                        &excluded_versions,
                    ],
                )
                .await
        } else {
            client
                .query_opt(sql::SELECT_BOOTSTRAP_CHECKPOINT_DESCRIPTOR, &[&volume_id])
                .await
        },
    )?;
    let descriptor = try_descriptor_from_row(&row)?;
    let replay_floor: i64 = row
        .try_get("event_log_prune_floor")
        .map_err(descriptor_row_error)?;
    let incompatible_alternative: bool = row
        .try_get("incompatible_alternative_present")
        .map_err(descriptor_row_error)?;
    check_bootstrap_descriptor_compatibility(&descriptor, replay_floor, incompatible_alternative)?;
    Ok(descriptor)
}

pub(super) async fn read_compatible_checkpoint_with_query<
    C: tokio_postgres::GenericClient + Sync,
>(
    client: &C,
    volume_id: i64,
    query: &crate::shared_metadata::CompatibleCheckpointQuery,
) -> MetaResult<crate::shared_metadata::CompatibleCheckpointResult> {
    let has_encodings = checkpoint_encodings_available(client).await?;
    let row = checked_bootstrap_row(if has_encodings {
        let excluded_formats: Vec<i16> = query.excluded.iter().map(|item| item.0).collect();
        let excluded_schemas: Vec<i16> = query.excluded.iter().map(|item| item.1).collect();
        let excluded_versions: Vec<i64> = query.excluded.iter().map(|item| item.2).collect();
        client
            .query_opt(
                sql::SELECT_COMPATIBLE_CHECKPOINT_DESCRIPTOR,
                &[
                    &volume_id,
                    &query.min_format,
                    &query.max_format,
                    &query.min_schema,
                    &query.max_schema,
                    &excluded_formats,
                    &excluded_schemas,
                    &excluded_versions,
                ],
            )
            .await
    } else {
        client
            .query_opt(sql::SELECT_BOOTSTRAP_CHECKPOINT_DESCRIPTOR, &[&volume_id])
            .await
    })?;
    let descriptor = try_descriptor_from_row(&row)?;
    let replay_floor: i64 = row
        .try_get("event_log_prune_floor")
        .map_err(descriptor_row_error)?;
    let incompatible_alternative: bool = row
        .try_get("incompatible_alternative_present")
        .map_err(descriptor_row_error)?;
    check_bootstrap_descriptor_compatibility(&descriptor, replay_floor, incompatible_alternative)?;
    Ok(crate::shared_metadata::CompatibleCheckpointResult {
        descriptor,
        event_log_prune_floor: replay_floor,
    })
}

fn checked_bootstrap_row(
    row: Result<Option<tokio_postgres::Row>, tokio_postgres::Error>,
) -> MetaResult<tokio_postgres::Row> {
    row.map_err(|error| {
        PgMetaEngine::classify_pg_error("postgres bootstrap checkpoint select failed", error)
    })?
    .ok_or(MetaError::BootstrapCheckpointDescriptorMissing)
}

async fn read_bootstrap_checkpoint_with_pool(
    command_pool: Arc<runtime::PgConnectionPool>,
    volume_id: i64,
    command_timeout: std::time::Duration,
) -> MetaResult<BootstrapCheckpointDescriptor> {
    let (descriptor, _) =
        read_bootstrap_checkpoint_and_decode_with_pool(command_pool, volume_id, command_timeout)
            .await?;
    Ok(descriptor)
}

impl PgSnapshotBackend {
    /// Reads and validates the one-row PostgreSQL bootstrap checkpoint record.
    pub fn read_bootstrap_checkpoint(&self) -> MetaResult<BootstrapCheckpointDescriptor> {
        PgMetaEngine::run_async_once(read_bootstrap_checkpoint_with_pool(
            self.snapshot_command_pool()?,
            self.snapshot_volume_id(),
            self.snapshot_command_timeout(),
        ))
    }
}

pub(super) struct ForeignEventPage {
    pub(super) rows: Vec<tokio_postgres::Row>,
    pub(super) first_batch_version: Option<i64>,
    pub(super) last_batch_version: Option<i64>,
    pub(super) batch_count: i64,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "asserted by metadata_paging tests")
    )]
    pub(super) event_count: i64,
    pub(super) response_bytes: i64,
    pub(super) has_more: bool,
    pub(super) oversized: bool,
}

/// Converts PostgreSQL `event_log` rows into backend-neutral [`crate::shared_metadata::ReplayedEventRow`]s,
/// preserving mixed-client-identity validation (including NULL `client_id` rows).
pub(super) fn pg_rows_to_replayed_rows(
    rows: Vec<tokio_postgres::Row>,
) -> MetaResult<Vec<crate::shared_metadata::ReplayedEventRow>> {
    let mut out = Vec::with_capacity(rows.len());
    let mut current_batch_version: Option<i64> = None;
    let mut current_batch_client: Option<Option<String>> = None;

    // Decode each driver's row into an owned record, then release its buffers
    // before moving on to the next row.
    for row in rows {
        let batch_version: i64 = row.try_get("batch_version").map_err(|error| {
            MetaError::Storage(format!(
                "postgres foreign event batch_version decode failed: {error}"
            ))
        })?;
        let row_client: Option<String> = row.try_get("client_id").map_err(|error| {
            MetaError::Storage(format!(
                "postgres foreign event client_id decode failed: {error}"
            ))
        })?;
        if current_batch_version == Some(batch_version) {
            let expected = current_batch_client.as_ref().and_then(Option::as_deref);
            super::validate_event_batch_client(expected, row_client.as_deref())?;
        } else {
            current_batch_version = Some(batch_version);
            current_batch_client = Some(row_client.clone());
        }
        let seq_id: i64 = row.try_get("seq_id").map_err(|error| {
            MetaError::Storage(format!(
                "postgres foreign event seq_id decode failed: {error}"
            ))
        })?;
        let event_type: String = row.try_get("event_type").map_err(|error| {
            MetaError::Storage(format!(
                "postgres foreign event event_type decode failed: {error}"
            ))
        })?;
        let event_payload: Vec<u8> = row.try_get("event_payload").map_err(|error| {
            MetaError::Storage(format!(
                "postgres foreign event event_payload decode failed: {error}"
            ))
        })?;
        out.push(crate::shared_metadata::ReplayedEventRow {
            batch_version,
            seq_id,
            event_type,
            event_payload,
            client_id: row_client.unwrap_or_default(),
            client_timestamp: None,
        });
    }
    Ok(out)
}

async fn read_remote_metadata_head_version_with_pool(
    command_pool: Arc<runtime::PgConnectionPool>,
    volume_id: i64,
    command_timeout: std::time::Duration,
) -> MetaResult<i64> {
    PgMetaEngine::with_postgres_client_timeout(
        command_pool,
        command_timeout,
        "metadata head version",
        move |client| {
            Box::pin(async move {
                let row = client
                    .query_opt(sql::SELECT_METADATA_VERSION, &[&volume_id])
                    .await
                    .map_err(|e| {
                        PgMetaEngine::classify_pg_error(
                            "postgres metadata head version select failed",
                            e,
                        )
                    })?;
                let head = match row {
                    Some(row) => row
                        .try_get::<_, Option<i64>>(0)
                        .map_err(|e| {
                            PgMetaEngine::classify_pg_error(
                                "postgres metadata head version row parse failed",
                                e,
                            )
                        })?
                        .unwrap_or(0),
                    None => 0,
                };
                Ok(head)
            })
        },
    )
    .await
}

async fn read_remote_metadata_head_and_checkpoint_version_with_pool(
    command_pool: Arc<runtime::PgConnectionPool>,
    volume_id: i64,
    command_timeout: std::time::Duration,
) -> MetaResult<RemoteHeadCheckpointState> {
    PgMetaEngine::with_postgres_client_timeout(
        command_pool,
        command_timeout,
        "metadata head and checkpoint version",
        move |client| {
            Box::pin(async move {
                let row = match client
                    .query_opt(
                        sql::SELECT_METADATA_HEAD_AND_COMPATIBLE_CHECKPOINT_VERSION,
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
                            == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE) =>
                    {
                        client
                            .query_opt(
                                sql::SELECT_METADATA_HEAD_AND_CHECKPOINT_VERSION,
                                &[&volume_id],
                            )
                            .await
                            .map_err(|e| {
                                PgMetaEngine::classify_pg_error(
                                    "postgres metadata head and checkpoint version select failed",
                                    e,
                                )
                            })?
                    }
                    result => result.map_err(|e| {
                        PgMetaEngine::classify_pg_error(
                            "postgres metadata head and checkpoint version select failed",
                            e,
                        )
                    })?,
                };
                let Some(row) = row else {
                    return Ok(RemoteHeadCheckpointState {
                        remote_head_version: 0,
                        checkpoint_version: -1,
                        replay_floor: 0,
                    });
                };
                let head = row
                    .try_get::<_, Option<i64>>(0)
                    .map_err(|e| {
                        PgMetaEngine::classify_pg_error(
                            "postgres metadata head version row parse failed",
                            e,
                        )
                    })?
                    .unwrap_or(0);
                let checkpoint = row
                    .try_get::<_, Option<i64>>(1)
                    .map_err(|e| {
                        PgMetaEngine::classify_pg_error(
                            "postgres checkpoint version row parse failed",
                            e,
                        )
                    })?
                    .unwrap_or(-1);
                let replay_floor = row
                    .try_get::<_, Option<i64>>(2)
                    .map_err(|e| {
                        PgMetaEngine::classify_pg_error(
                            "postgres event-log prune floor row parse failed",
                            e,
                        )
                    })?
                    .unwrap_or(0);
                Ok(RemoteHeadCheckpointState {
                    remote_head_version: head,
                    checkpoint_version: checkpoint,
                    replay_floor,
                })
            })
        },
    )
    .await
}

pub(super) use crate::shared_metadata::checkpoints::freshness::CheckpointFreshnessObservation;

fn nonnegative_counter(value: i64, name: &str) -> MetaResult<u64> {
    u64::try_from(value)
        .map_err(|_| MetaError::Storage(format!("postgres {name} must be nonnegative")))
}

pub(super) fn row_i64(row: &tokio_postgres::Row, index: usize, name: &str) -> MetaResult<i64> {
    row.try_get(index).map_err(|error| {
        PgMetaEngine::classify_pg_error(format!("postgres {name} row parse failed"), error)
    })
}

pub(super) fn checkpoint_freshness_observation_from_row(
    row: &tokio_postgres::Row,
) -> MetaResult<CheckpointFreshnessObservation> {
    let head_version = nonnegative_counter(
        row_i64(row, 0, "checkpoint freshness head")?,
        "head version",
    )?;
    let checkpoint_version = nonnegative_counter(
        row_i64(row, 1, "checkpoint freshness checkpoint")?,
        "checkpoint version",
    )?;
    let total_event_payload_bytes = nonnegative_counter(
        row_i64(row, 2, "checkpoint freshness total byte counter")?,
        "total event payload bytes",
    )?;
    let checkpoint_total_event_bytes = nonnegative_counter(
        row_i64(row, 3, "checkpoint freshness checkpoint byte counter")?,
        "checkpoint total event payload bytes",
    )?;
    let event_payload_bytes = total_event_payload_bytes
        .checked_sub(checkpoint_total_event_bytes)
        .ok_or_else(|| {
            MetaError::Storage(
                "postgres checkpoint byte counters are not monotonically ordered".to_string(),
            )
        })?;
    let checkpoint_age_ms = nonnegative_counter(
        row_i64(row, 4, "checkpoint freshness age")?,
        "checkpoint age",
    )?;
    let format_info_present = row.try_get(5).map_err(|error| {
        PgMetaEngine::classify_pg_error(
            "postgres checkpoint freshness format-info flag parse failed",
            error,
        )
    })?;
    let metadata_format_version = row.try_get::<_, Option<i16>>(6).map_err(|error| {
        PgMetaEngine::classify_pg_error(
            "postgres checkpoint freshness format version parse failed",
            error,
        )
    })?;
    crate::check_pg_volume_format(metadata_format_version)?;

    Ok(CheckpointFreshnessObservation {
        head_version,
        checkpoint_version,
        total_event_payload_bytes,
        format_info_present,
        event_payload_bytes,
        checkpoint_age: std::time::Duration::from_millis(checkpoint_age_ms),
    })
}

async fn read_checkpoint_freshness_with_pool(
    command_pool: Arc<runtime::PgConnectionPool>,
    volume_id: i64,
    command_timeout: std::time::Duration,
) -> MetaResult<CheckpointFreshnessObservation> {
    let observation = PgMetaEngine::with_postgres_client_timeout(
        command_pool,
        command_timeout,
        "checkpoint freshness observation",
        move |client| {
            Box::pin(async move {
                let row = client
                    .query_opt(sql::SELECT_CHECKPOINT_FRESHNESS, &[&volume_id])
                    .await
                    .map_err(|e| {
                        PgMetaEngine::classify_pg_error(
                            "postgres checkpoint freshness select failed",
                            e,
                        )
                    })?;
                match row
                    .as_ref()
                    .map(checkpoint_freshness_observation_from_row)
                    .transpose()
                {
                    Err(
                        error @ (MetaError::NeedsMigration { .. }
                        | MetaError::UnsupportedFormatVersion { .. }),
                    ) => Ok(Err(error)),
                    result => Ok(Ok(result?)),
                }
            })
        },
    )
    .await??;
    observation.ok_or_else(|| {
        MetaError::Storage(
            "postgres metadata_state row missing during checkpoint freshness observation"
                .to_string(),
        )
    })
}

#[cfg(test)]
use crate::shared_metadata::replication::batching::{
    encoded_event_response_bytes, split_projected_event_batches,
};

impl ForeignEventPage {
    fn empty(rows: Vec<tokio_postgres::Row>) -> Self {
        Self {
            rows,
            first_batch_version: None,
            last_batch_version: None,
            batch_count: 0,
            event_count: 0,
            response_bytes: 0,
            has_more: false,
            oversized: false,
        }
    }
}

impl PgMetaEngine {
    pub(super) fn validate_replay_cursor_against_floor(
        local_version: i64,
        retained_floor: i64,
        checkpoint_version: i64,
        target_version: i64,
    ) -> MetaResult<()> {
        crate::shared_metadata::replication::coordinator::validate_replay_cursor_against_floor(
            "postgres",
            local_version,
            retained_floor,
            checkpoint_version,
            target_version,
        )
    }

    pub(super) fn read_remote_checkpoint_freshness(
        &self,
    ) -> MetaResult<CheckpointFreshnessObservation> {
        if let Some(pool) = self.backend.postgres_pool() {
            return self.run_async(read_checkpoint_freshness_with_pool(
                Arc::clone(pool),
                self.volume_id,
                self.command_timeout,
            ));
        }
        let state = self.read_head_state_via_port()?;
        let total = u64::try_from(state.total_event_payload_bytes.max(0)).unwrap_or_default();
        let checkpoint_bytes =
            u64::try_from(state.checkpoint_total_event_bytes.max(0)).unwrap_or_default();
        Ok(CheckpointFreshnessObservation {
            head_version: u64::try_from(state.head_version.max(0)).unwrap_or_default(),
            checkpoint_version: u64::try_from(state.checkpoint_version.max(0)).unwrap_or_default(),
            total_event_payload_bytes: total,
            format_info_present: state.format_info_present,
            event_payload_bytes: total.saturating_sub(checkpoint_bytes),
            checkpoint_age: std::time::Duration::from_millis(
                u64::try_from(state.checkpoint_age_ms.max(0)).unwrap_or_default(),
            ),
        })
    }

    /// Head state of a non-PostgreSQL backend. PostgreSQL keeps its narrower
    /// head and freshness queries, whose missing-row and baseline-checkpoint
    /// semantics the callers rely on.
    fn read_head_state_via_port(&self) -> MetaResult<crate::shared_metadata::VolumeHeadState> {
        let adapter = self.shared_adapter();
        let volume_id = self.volume_id;
        let deadline_budget = self.port_deadline_budget();
        self.run_async(async move {
            use crate::shared_metadata::{RemoteCallContext, SharedMetadataError};
            let ctx = RemoteCallContext::with_timeout(
                deadline_budget,
                tokio_util::sync::CancellationToken::new(),
            );
            adapter
                .read_head_state(volume_id, &ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error)
        })
    }

    pub(super) fn validate_foreign_event_page_limits(
        max_batch_count: i64,
        max_response_bytes: i64,
    ) -> MetaResult<()> {
        if max_batch_count <= 0 || max_response_bytes <= 0 {
            return Err(MetaError::Storage(
                "postgres foreign event page limits must be positive".to_string(),
            ));
        }
        Ok(())
    }

    pub(super) fn pull_snapshot_locked(
        &self,
        import_mode: StartupSnapshotImportMode,
    ) -> MetaResult<bool> {
        self.ensure_remote_format_validated()?;
        let result = self.pull_snapshot_locked_inner(import_mode);
        self.record_remote_operation_result(result)
    }

    fn pull_snapshot_locked_inner(
        &self,
        import_mode: StartupSnapshotImportMode,
    ) -> MetaResult<bool> {
        let local_version = self.local_version.load(Ordering::SeqCst);
        let head = self.read_remote_metadata_head_and_checkpoint_version_unrecorded()?;
        if !should_download_startup_checkpoint(local_version, head)? {
            return Ok(false);
        }
        let (descriptor, checkpoint) = {
            let adapter = self.shared_adapter();
            let volume_id = self.volume_id;
            let deadline_budget = self.port_deadline_budget();
            self.run_async(async move {
                let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                    deadline_budget,
                    tokio_util::sync::CancellationToken::new(),
                );
                read_serving_checkpoint_via_port(adapter.as_ref(), volume_id, &ctx).await
            })?
        };
        let Some(replay_start_version) = downloaded_checkpoint_replay_start(
            local_version,
            descriptor.remote_head_version,
            descriptor.checkpoint_version,
        ) else {
            return Ok(false);
        };
        self.import_serving_checkpoint_locked(import_mode, &checkpoint, replay_start_version)?;
        Ok(true)
    }

    pub(super) fn import_serving_checkpoint_locked(
        &self,
        import_mode: StartupSnapshotImportMode,
        checkpoint: &ServingCheckpoint,
        replay_start_version: i64,
    ) -> MetaResult<()> {
        let (_position_guard, _pending_state) = self
            .local_journal()
            .lock_local_position_and_pending_state()?;
        let _active_open_inodes_guard =
            if import_mode == StartupSnapshotImportMode::PreserveLocalState {
                Some(self.active_open_inodes.lock().map_err(|_| {
                    MetaError::Storage("pg active open inodes lock poisoned".to_string())
                })?)
            } else {
                None
            };
        let active_open_inodes = _active_open_inodes_guard
            .as_ref()
            .map(|active| active.keys().copied().collect::<HashSet<_>>())
            .unwrap_or_default();
        #[cfg(test)]
        self.run_snapshot_import_after_active_open_capture_hook();
        match import_mode {
            StartupSnapshotImportMode::ReplaceLocalState => {
                self.local.import_serving_checkpoint(checkpoint)?;
                self.local_journal()
                    .reset_local_event_progress_after_state_replacement_locked()?;
            }
            StartupSnapshotImportMode::ReplaceLocalStatePreservingEventLog => {
                self.local
                    .import_serving_checkpoint_preserving_local_event_log(checkpoint)?;
            }
            StartupSnapshotImportMode::PreserveLocalState => {
                self.local
                    .import_serving_checkpoint_preserving_local_state(
                        checkpoint,
                        &active_open_inodes,
                    )?;
            }
        }
        self.reconcile_imported_snapshot_regular_files_with_active_open_inodes(
            (import_mode == StartupSnapshotImportMode::PreserveLocalState)
                .then_some(&active_open_inodes),
        )?;
        self.local_journal()
            .persist_local_version_locked(replay_start_version)?;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn set_snapshot_import_after_active_open_capture_hook(
        &self,
        hook: Arc<dyn Fn() + Send + Sync>,
    ) {
        *self
            .snapshot_import_after_active_open_capture_hook
            .lock()
            .expect("snapshot import hook lock") = Some(hook);
    }

    #[cfg(test)]
    fn run_snapshot_import_after_active_open_capture_hook(&self) {
        let hook = self
            .snapshot_import_after_active_open_capture_hook
            .lock()
            .expect("snapshot import hook lock")
            .take();
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn read_remote_metadata_head_version_unrecorded(&self) -> MetaResult<i64> {
        if let Some(pool) = self.backend.postgres_pool() {
            return self.run_async(read_remote_metadata_head_version_with_pool(
                Arc::clone(pool),
                self.volume_id,
                self.command_timeout,
            ));
        }
        Ok(self.read_head_state_via_port()?.head_version)
    }

    fn read_remote_metadata_head_and_checkpoint_version_unrecorded(
        &self,
    ) -> MetaResult<RemoteHeadCheckpointState> {
        if let Some(pool) = self.backend.postgres_pool() {
            return self.run_async(read_remote_metadata_head_and_checkpoint_version_with_pool(
                Arc::clone(pool),
                self.volume_id,
                self.command_timeout,
            ));
        }
        let state = self.read_head_state_via_port()?;
        Ok(RemoteHeadCheckpointState {
            remote_head_version: state.head_version,
            checkpoint_version: state.checkpoint_version,
            replay_floor: state.event_log_prune_floor,
        })
    }

    pub(super) fn remote_metadata_head_version(&self) -> MetaResult<i64> {
        self.validate_remote_mount_policy(true)?.ok_or_else(|| {
            MetaError::Storage("postgres mount policy observation is missing the head".into())
        })
    }

    #[cfg(test)]
    pub(super) fn push_event_log_batch_locked(&self, events: &[MetaEvent]) -> MetaResult<i64> {
        let projected = RemoteApplyCoordinator::project_local_batch(events);
        let mut oversized_event_span = None;
        self.push_projected_event_log_batch_locked(
            projected.events,
            None,
            None,
            &mut oversized_event_span,
        )
    }

    pub(super) fn push_projected_event_log_batch_locked(
        &self,
        events: Vec<MetaEvent>,
        event_seqs: Option<&[u64]>,
        attachment_cut: Option<crate::shared_metadata::types::AttachmentCut>,
        oversized_event_span: &mut Option<std::ops::Range<usize>>,
    ) -> MetaResult<i64> {
        if events.is_empty() {
            return Ok(self.local_version.load(Ordering::SeqCst));
        }

        self.ensure_remote_format_validated()?;
        self.ensure_client_slot_bound_for_publication()?;

        let mut client_id = self.current_client_id()?;
        if let [event] = events.as_slice()
            && crate::tier::conditional_head(event).is_some()
        {
            // No corresponding local journal entry exists for a control CAS.
            client_id = format!("tier:{client_id}");
        }
        let adapter = self.shared_adapter();
        let result =
            crate::shared_metadata::replication::coordinator::publish_projected_event_batches_via_port(
                &self.local,
                adapter as Arc<dyn crate::shared_metadata::SharedEventLogPort>,
                self.volume_id,
                &client_id,
                Self::now_millis(),
                self.sync_max_response_bytes_per_page,
                self.port_deadline_budget(),
                events,
                event_seqs,
                None,
                attachment_cut,
                oversized_event_span,
                || self.acquire_publication_session(),
                |stale| self.force_refresh_publication_session(stale),
                |future| self.run_async(future),
                |remote| self.record_remote_operation_result(remote),
            );
        if let Ok(resp) = &result {
            self.record_publication_success();
            let total_bytes = u64::try_from(resp.total_event_payload_bytes.max(0)).unwrap_or(0);
            let checkpoint_bytes =
                u64::try_from(resp.checkpoint_total_event_bytes.max(0)).unwrap_or(0);
            self.record_checkpoint_freshness_observation(CheckpointFreshnessObservation {
                head_version: u64::try_from(resp.head_version.max(0)).unwrap_or(0),
                checkpoint_version: u64::try_from(resp.checkpoint_version.max(0)).unwrap_or(0),
                total_event_payload_bytes: total_bytes,
                format_info_present: true,
                event_payload_bytes: total_bytes.saturating_sub(checkpoint_bytes),
                checkpoint_age: std::time::Duration::from_millis(
                    u64::try_from(resp.checkpoint_age_ms.max(0)).unwrap_or(0),
                ),
            });
        }
        result.map(|resp| resp.last_batch_version)
    }

    #[cfg(test)]
    fn split_projected_event_batches(
        events: Vec<MetaEvent>,
        client_id: &str,
        max_response_bytes: i64,
        oversized_event_span: &mut Option<std::ops::Range<usize>>,
    ) -> MetaResult<Vec<crate::shared_metadata::EncodedEventBatch>> {
        split_projected_event_batches(
            events,
            client_id,
            max_response_bytes,
            oversized_event_span,
            false,
        )
    }

    fn validate_foreign_event_page_continuity(
        cursor_batch_version: i64,
        first_batch_version: i64,
        target_batch_version: i64,
    ) -> MetaResult<()> {
        let expected_first_batch_version =
            cursor_batch_version.checked_add(1).ok_or_else(|| {
                MetaError::Storage("postgres metadata replay cursor exceeds BIGINT".to_string())
            })?;
        if first_batch_version != expected_first_batch_version {
            return Err(MetaError::ReplayGap {
                local_version: cursor_batch_version,
                first_available_version: first_batch_version,
                target_version: target_batch_version,
            });
        }
        Ok(())
    }

    fn empty_foreign_event_page_gap<T>(
        cursor_batch_version: i64,
        target_batch_version: i64,
    ) -> MetaResult<T> {
        let first_available_version = cursor_batch_version.checked_add(1).ok_or_else(|| {
            MetaError::Storage("postgres metadata replay cursor exceeds BIGINT".to_string())
        })?;
        Err(MetaError::ReplayGap {
            local_version: cursor_batch_version,
            first_available_version,
            target_version: target_batch_version,
        })
    }

    pub(super) async fn query_foreign_event_page<C>(
        client: &C,
        volume_id: i64,
        cursor_batch_version: i64,
        target_batch_version: i64,
        max_batch_count: i64,
        max_response_bytes: i64,
    ) -> MetaResult<ForeignEventPage>
    where
        C: tokio_postgres::GenericClient + Sync,
    {
        Self::validate_foreign_event_page_limits(max_batch_count, max_response_bytes)?;
        if target_batch_version <= cursor_batch_version {
            return Ok(ForeignEventPage::empty(Vec::new()));
        }

        let rows = client
            .query(
                sql::SELECT_FOREIGN_EVENT_ROWS,
                &[
                    &volume_id,
                    &cursor_batch_version,
                    &target_batch_version,
                    &max_batch_count,
                    &max_response_bytes,
                ],
            )
            .await
            .map_err(|e| Self::classify_pg_error("postgres event_log page select failed", e))?;

        let Some(first_row) = rows.first() else {
            return Self::empty_foreign_event_page_gap(cursor_batch_version, target_batch_version);
        };

        let decode_err =
            |error| Self::classify_pg_error("postgres event page metadata decode failed", error);
        let first_batch_version = first_row
            .try_get::<_, Option<i64>>("first_batch_version")
            .map_err(decode_err)?
            .ok_or_else(|| {
                MetaError::Storage(
                    "postgres foreign event page missing first batch version".to_string(),
                )
            })?;
        let last_batch_version = first_row
            .try_get::<_, Option<i64>>("last_batch_version")
            .map_err(decode_err)?;
        let batch_count = first_row
            .try_get::<_, i64>("batch_count")
            .map_err(decode_err)?;
        let event_count = first_row
            .try_get::<_, i64>("event_count")
            .map_err(decode_err)?;
        let response_bytes = first_row
            .try_get::<_, i64>("response_bytes")
            .map_err(decode_err)?;
        let has_more = first_row
            .try_get::<_, bool>("has_more")
            .map_err(decode_err)?;
        let oversized = first_row
            .try_get::<_, bool>("oversized")
            .map_err(decode_err)?;
        Self::validate_foreign_event_page_continuity(
            cursor_batch_version,
            first_batch_version,
            target_batch_version,
        )?;

        Ok(ForeignEventPage {
            first_batch_version: Some(first_batch_version),
            last_batch_version,
            batch_count,
            event_count,
            response_bytes,
            has_more,
            oversized,
            rows,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{
        ChunkId, InodeAttr, PayloadRef, PayloadRefState, SliceId, SliceOrder, SliceRange,
        SliceRecord,
    };

    #[derive(Clone, Copy)]
    enum FailAt {
        Start,
        Commit,
        Rollback,
    }

    async fn assert_checkpoint_transaction_failure(stage: FailAt) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

        async fn read_query(peer: &mut DuplexStream) -> Vec<u8> {
            assert_eq!(peer.read_u8().await.unwrap(), b'Q');
            let len = peer.read_u32().await.unwrap();
            let mut sql = vec![0; (len - 4) as usize];
            peer.read_exact(&mut sql).await.unwrap();
            sql
        }

        let (socket, mut peer) = tokio::io::duplex(1024);
        peer.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
            .await
            .unwrap();
        let (mut client, connection) = tokio_postgres::Config::new()
            .user("test")
            .connect_raw(socket, tokio_postgres::NoTls)
            .await
            .unwrap();

        let server = async {
            // Consume startup, then acknowledge only commands before the fault.
            let len = peer.read_u32().await.unwrap();
            let mut startup = vec![0; (len - 4) as usize];
            peer.read_exact(&mut startup).await.unwrap();
            assert!(
                read_query(&mut peer)
                    .await
                    .starts_with(b"START TRANSACTION")
            );
            if !matches!(stage, FailAt::Start) {
                peer.write_all(b"C\0\0\0\x0aBEGIN\0Z\0\0\0\x05T")
                    .await
                    .unwrap();
                let sql = read_query(&mut peer).await;
                match stage {
                    FailAt::Commit => assert_eq!(sql, b"COMMIT\0"),
                    FailAt::Rollback => assert_eq!(sql, b"ROLLBACK\0"),
                    FailAt::Start => unreachable!(),
                }
            }
            // PostgreSQL ErrorResponse with admin_shutdown and a synthetic URI.
            let fields = b"SERROR\0C57P01\0Mpostgresql://redaction.invalid/checkpoint\0\0";
            peer.write_u8(b'E').await.unwrap();
            peer.write_u32(u32::try_from(fields.len() + 4).unwrap())
                .await
                .unwrap();
            peer.write_all(fields).await.unwrap();
            peer.write_all(b"Z\0\0\0\x05I").await.unwrap();
        };
        let operation = checkpoint_transaction(&mut client, async |_| match stage {
            FailAt::Start => panic!("unexpected checkpoint read"),
            FailAt::Commit => Ok(()),
            FailAt::Rollback => Err(MetaError::BootstrapCheckpointDescriptorMissing),
        });
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                (_, result) = async { tokio::join!(server, operation) } => result,
                _ = connection => panic!("connection ended before transaction failure"),
            }
        })
        .await
        .expect("checkpoint transaction timed out");
        let error = result.as_ref().expect_err("expected transaction failure");
        for rendered in [format!("{error}"), format!("{error:?}")] {
            assert!(!rendered.contains("redaction.invalid"));
            assert!(!rendered.contains("postgresql://"));
        }
        let Err(MetaError::RemoteUnavailable(detail)) = result else {
            panic!("expected an outer remote-unavailable error");
        };
        assert!(detail == "shared metadata operation failed");
    }

    #[tokio::test]
    async fn checkpoint_transaction_start_failure_is_redacted() {
        assert_checkpoint_transaction_failure(FailAt::Start).await;
    }

    #[tokio::test]
    async fn checkpoint_transaction_commit_failure_is_redacted() {
        assert_checkpoint_transaction_failure(FailAt::Commit).await;
    }

    #[tokio::test]
    async fn checkpoint_transaction_rollback_failure_is_redacted() {
        assert_checkpoint_transaction_failure(FailAt::Rollback).await;
    }

    #[tokio::test]
    async fn closed_checkpoint_query_is_remote_unavailable() {
        use tokio::io::AsyncWriteExt;
        let (socket, mut peer) = tokio::io::duplex(1024);
        // AuthenticationOk and ReadyForQuery complete startup without a real server.
        peer.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I")
            .await
            .unwrap();
        let (client, connection) = tokio_postgres::Config::new()
            .user("test")
            .connect_raw(socket, tokio_postgres::NoTls)
            .await
            .unwrap();
        drop(connection);
        assert!(matches!(
            read_checkpoint(&client, 1).await,
            Err(MetaError::RemoteUnavailable(_))
        ));
    }

    #[test]
    fn encoded_payload_byte_accounting_matches_event_payloads() {
        let events = vec![
            MetaEvent::RemoveAttr { ino: 1 },
            MetaEvent::RemoveAttr { ino: 2 },
            MetaEvent::RemoveAttr { ino: 3 },
        ];
        let expected = events
            .iter()
            .map(|event| encode_event(event).expect("test event should encode").len() as i64)
            .sum::<i64>();

        let mut oversized_event_span = None;
        let batches = PgMetaEngine::split_projected_event_batches(
            events,
            "client-slot:1",
            i64::MAX,
            &mut oversized_event_span,
        )
        .expect("test events should fit in one batch");

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].payload_bytes, expected);
    }

    #[test]
    fn large_regular_file_publication_fits_the_default_replay_byte_cap() {
        let slices = (0..200_000_u64)
            .map(|index| SliceRecord {
                slice_id: SliceId(index),
                order: SliceOrder(index),
                range: SliceRange::new(index as u32, index as u32 + 1)
                    .expect("fixture slice range"),
                payload: Some(PayloadRef::new_full(index, 1)),
                payload_state: PayloadRefState::Published,
            })
            .collect();
        let event = MetaEvent::PublishRegularFileBaseSlices {
            ino: 42,
            chunk_slices: vec![(ChunkId(0), slices)],
        };
        let payload = encode_event(&event).expect("publication event should encode");
        let response_bytes =
            encoded_event_response_bytes(event.kind(), payload.len(), "client-slot:1")
                .expect("publication response size should fit BIGINT");
        assert!(response_bytes > 2 * 1024 * 1024);
        assert!(response_bytes <= 8 * 1024 * 1024);

        let mut oversized_event_span = None;
        let batches = PgMetaEngine::split_projected_event_batches(
            vec![event],
            "client-slot:1",
            super::super::DEFAULT_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE,
            &mut oversized_event_span,
        )
        .expect("a valid publication event must fit the default replay cap");
        assert_eq!(batches.len(), 1);
    }

    #[test]
    fn regular_file_publication_and_following_setattr_are_one_byte_bounded_group() {
        let ino = 42;
        let events = vec![
            MetaEvent::SetXattr {
                ino: ino + 1,
                name: b"padding".to_vec(),
                value: vec![0; 1024],
                flags: 0,
            },
            MetaEvent::PublishRegularFileBaseSlices {
                ino,
                chunk_slices: vec![],
            },
            MetaEvent::SetAttr {
                attr: InodeAttr {
                    ino,
                    kind: crate::FileType::RegularFile,
                    mode: 0o644,
                    uid: 1,
                    gid: 1,
                    size: 0,
                    committed_size: 0,
                    nlink: 1,
                    mtime: 0,
                    ctime: 0,
                    atime: 0,
                    parent: 1,
                    crtime: 0,
                    win_attrs: 0,
                    content_epoch: 0,
                    committed_content_epoch: 0,
                    upload_state: crate::schema::UploadState::Ready,
                },
            },
        ];
        let response_bytes = events
            .iter()
            .map(|event| {
                let payload = encode_event(event).expect("test event should encode");
                encoded_event_response_bytes(event.kind(), payload.len(), "client-slot:1")
                    .expect("response size should fit BIGINT")
            })
            .collect::<Vec<_>>();
        let max_response_bytes = response_bytes[0] + response_bytes[1];
        assert!(response_bytes[2] < response_bytes[0]);
        assert!(response_bytes[1] + response_bytes[2] <= max_response_bytes);

        let mut oversized_event_span = None;
        let batches = PgMetaEngine::split_projected_event_batches(
            events,
            "client-slot:1",
            max_response_bytes,
            &mut oversized_event_span,
        )
        .expect("the pair fits the cap after starting a new batch");

        assert_eq!(batches.len(), 2);
        assert_eq!(batches[1].events.len(), 2);
        assert!(matches!(
            batches[1].events[0].event,
            MetaEvent::PublishRegularFileBaseSlices { ino: published_ino, .. } if published_ino == ino
        ));
        assert!(matches!(
            &batches[1].events[1].event,
            MetaEvent::SetAttr { attr } if attr.ino == ino
        ));
        assert_eq!(oversized_event_span, None);
    }

    #[test]
    fn foreign_event_page_rejects_a_missing_next_batch() {
        assert!(matches!(
            PgMetaEngine::validate_foreign_event_page_continuity(5, 51, 60),
            Err(MetaError::ReplayGap {
                local_version: 5,
                first_available_version: 51,
                target_version: 60,
            })
        ));
        assert!(PgMetaEngine::validate_foreign_event_page_continuity(5, 6, 60).is_ok());
        assert!(PgMetaEngine::validate_foreign_event_page_continuity(5, 0, 60).is_err());
        assert!(PgMetaEngine::validate_foreign_event_page_continuity(5, -1, 60).is_err());
    }

    #[test]
    fn empty_foreign_event_page_rejects_a_lagging_cursor() {
        let error = PgMetaEngine::empty_foreign_event_page_gap::<()>(5, 60)
            .expect_err("lagging empty page must fail");
        assert!(matches!(
            error,
            MetaError::ReplayGap {
                local_version: 5,
                first_available_version: 6,
                target_version: 60,
            }
        ));
    }

    #[test]
    fn empty_foreign_event_page_handles_the_maximum_version_boundary() {
        let error = PgMetaEngine::empty_foreign_event_page_gap::<()>(i64::MAX - 1, i64::MAX)
            .expect_err("maximum cursor boundary must produce a replay gap");
        assert!(matches!(
            error,
            MetaError::ReplayGap {
                local_version: version,
                first_available_version: first,
                target_version: target,
            } if version == i64::MAX - 1
                && first == i64::MAX
                && target == i64::MAX
        ));
    }

    #[test]
    fn replay_cursor_below_retained_floor_requires_rebootstrap() {
        let error = PgMetaEngine::validate_replay_cursor_against_floor(5, 8, 8, 12)
            .expect_err("a cursor below retained history must require rebootstrap");

        assert!(matches!(
            error,
            MetaError::RebootstrapRequired {
                local_version: 5,
                retained_floor: 8,
                checkpoint_version: 8,
                target_version: 12,
            }
        ));
    }

    #[test]
    fn replay_cursor_at_retained_floor_continues_normal_replay() {
        assert!(PgMetaEngine::validate_replay_cursor_against_floor(8, 8, 8, 12).is_ok());
    }

    #[test]
    fn negative_replay_cursor_is_invalid_state() {
        assert!(matches!(
            PgMetaEngine::validate_replay_cursor_against_floor(-1, 0, 0, 12),
            Err(MetaError::Storage(message))
                if message == "postgres replay state has invalid cursor (-1), retention floor (0), checkpoint (0), or target (12)"
        ));
    }

    #[test]
    fn negative_replay_target_is_invalid_state() {
        assert!(matches!(
            PgMetaEngine::validate_replay_cursor_against_floor(0, 0, 0, -1),
            Err(MetaError::Storage(message))
                if message == "postgres replay state has invalid cursor (0), retention floor (0), checkpoint (0), or target (-1)"
        ));
    }

    #[test]
    fn invalid_replay_state_reports_version_coordinates() {
        assert!(matches!(
            PgMetaEngine::validate_replay_cursor_against_floor(5, 10, 8, 12),
            Err(MetaError::Storage(message))
                if message == "postgres replay state has invalid cursor (5), retention floor (10), checkpoint (8), or target (12)"
        ));
    }

    #[test]
    fn invalid_replay_history_boundaries_are_rejected() {
        for (local_version, retained_floor, checkpoint_version) in
            [(5, 10, 8), (5, -1, 8), (5, 0, -1)]
        {
            assert!(matches!(
                PgMetaEngine::validate_replay_cursor_against_floor(
                    local_version,
                    retained_floor,
                    checkpoint_version,
                    12,
                ),
                Err(MetaError::Storage(_))
            ));
        }
    }

    #[test]
    fn bootstrap_compatibility_preserves_format_and_upgrade_errors_before_need_checkpoint() {
        let mut descriptor = BootstrapCheckpointDescriptor {
            volume_id: 1,
            volume_uuid: "uuid".to_string(),
            format_info_bytes: Vec::new(),
            metadata_format_version: SHARED_VOLUME_FORMAT.current + 1,
            remote_head_version: 10,
            checkpoint_version: 2,
            checkpoint_encoding: None,
            checkpoint_bytes: Vec::new(),
            checkpoint_sha256: Vec::new(),
            publication_state: "pending".to_string(),
            publication_generation: 1,
        };
        assert!(matches!(
            check_bootstrap_descriptor_compatibility(&descriptor, 8, true),
            Err(MetaError::UnsupportedFormatVersion { found, expected })
                if found == SHARED_VOLUME_FORMAT.current + 1
                    && expected == SHARED_VOLUME_FORMAT.current
        ));

        descriptor.metadata_format_version = SHARED_VOLUME_FORMAT.current;
        let mut json =
            serde_json::to_value(crate::baseline_fixtures::fixture_format_info()).unwrap();
        json["successor_field"] = serde_json::json!(true);
        descriptor.format_info_bytes = serde_json::to_vec(&json).unwrap();
        assert!(matches!(
            check_bootstrap_descriptor_compatibility(&descriptor, 8, true),
            Err(MetaError::UpgradeRequired { .. })
        ));

        descriptor.format_info_bytes.clear();
        assert!(matches!(
            check_bootstrap_descriptor_compatibility(&descriptor, 8, true),
            Err(MetaError::NeedCompatibleCheckpoint { replay_floor: 8 })
        ));
    }
}
