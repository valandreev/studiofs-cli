pub(super) mod roots;
use jiff::Timestamp;
use sha2::{Digest, Sha256};
use tokio_postgres::GenericClient;

use super::{OverlayConflictSets, RemoteApplyCoordinator, RemoteReplayApplyContext, sql};
use super::{PgMetaEngine, PgSnapshotBackend, SnapshotBackendAccess, janitor::pg_janitor_lock_key};
use crate::engine::{MetaError, MetaFormat, MetaInodes, MetaResult};
use crate::pg_transport::classify_postgres_error;
use crate::redb_engine::RedbMetaEngine;
use crate::schema::FormatInfo;
use crate::snapshot::{
    ServingCheckpoint, SnapshotCatalogEntry, SnapshotCreationState, SnapshotCut, SnapshotId,
    SnapshotLifecycle, SnapshotOrigin, SnapshotRetention, SnapshotSha256, SnapshotVolumeContext,
    SnapshotVolumeIdentityHint, VolumeId,
};
use crate::snapshot_ports::{
    SnapshotPortError, SnapshotPortFuture, SnapshotReconstruction, SnapshotSourceDescriptor,
    SnapshotSourceReader,
};
use std::path::Path;
use std::time::Duration;

pub(super) const MISSING_SNAPSHOT_CHECKPOINT: &str =
    "snapshot control plane operation failed: snapshot checkpoint is missing";

/// Inputs captured by one PostgreSQL Snapshot v2 registration transaction.
#[derive(Debug, Clone)]
pub(crate) struct SnapshotCaptureRequest {
    /// Optional stable identity for a projection-required registration.
    pub(crate) root_request: Option<[u8; 16]>,
    /// Verified PostgreSQL volume identifier.
    pub(crate) volume_id: VolumeId,
    /// Explicit manual or automatic origin.
    pub(crate) origin: SnapshotOrigin,
    /// Retention beginning at the later Ready transition.
    pub(crate) retention: SnapshotRetention,
}

struct RawSnapshotSource {
    cut_version: i64,
    captured_at: Timestamp,
    checkpoint_version: i64,
    checkpoint_format_version: i16,
    checkpoint_schema_version: i16,
    checkpoint_bytes: Vec<u8>,
    checkpoint_sha256: Vec<u8>,
    event_start_seq: Option<i64>,
    event_end_seq: Option<i64>,
    event_start_version: Option<i64>,
    event_end_version: Option<i64>,
    event_row_count: i64,
    format_info_bytes: Vec<u8>,
    event_rows: Vec<tokio_postgres::Row>,
}

struct LoadedSnapshotSource {
    cut: SnapshotCut,
    descriptor: SnapshotSourceDescriptor,
    checkpoint_bytes: Vec<u8>,
    format_info: FormatInfo,
    event_rows: Vec<tokio_postgres::Row>,
}

enum SnapshotSourceError {
    Retryable,
    Permanent,
    MissingFormatInfo,
    UpgradeRequired,
    NeedsMigration(u16),
    UnsupportedFormatVersion { found: u16, expected: u16 },
    UnsupportedCheckpointEncoding { format: i16, schema: i16 },
}

impl SnapshotSourceError {
    fn retryable(_: MetaError) -> Self {
        Self::Retryable
    }

    fn permanent(error: MetaError) -> Self {
        match error {
            MetaError::UnsupportedCheckpointEncoding { format, schema } => {
                Self::UnsupportedCheckpointEncoding { format, schema }
            }
            _ => Self::Permanent,
        }
    }

    fn local(error: MetaError) -> Self {
        match error {
            MetaError::UpgradeRequired { .. } => Self::UpgradeRequired,
            MetaError::NeedsMigration { found } => Self::NeedsMigration(found),
            MetaError::Serialization(_) => Self::Permanent,
            _ => Self::Retryable,
        }
    }

    fn into_port_error(self) -> SnapshotPortError {
        match self {
            Self::Retryable => SnapshotPortError::retryable(
                "snapshot source reconstruct",
                "snapshot source is temporarily unavailable",
            ),
            Self::Permanent => SnapshotPortError::permanent(
                "invalid_source",
                "snapshot source is invalid or incomplete",
            ),
            Self::MissingFormatInfo => SnapshotPortError::permanent(
                "missing_format_info",
                "snapshot source format info is missing",
            ),
            Self::UpgradeRequired => SnapshotPortError::permanent(
                "upgrade_required",
                "snapshot source requires a newer StudioFS client",
            ),
            Self::NeedsMigration(found) => SnapshotPortError::permanent(
                "needs_migration",
                &MetaError::NeedsMigration { found }.to_string(),
            ),
            Self::UnsupportedFormatVersion { found, expected } => SnapshotPortError::permanent(
                "unsupported_format_version",
                &format!(
                    "format {found} expected {expected} recreate metadata or run studiofs discover"
                ),
            ),
            Self::UnsupportedCheckpointEncoding { format, schema } => SnapshotPortError::permanent(
                "unsupported_checkpoint_encoding",
                &format!("unsupported serving checkpoint format {format} or schema {schema}"),
            ),
        }
    }
}

fn decode_snapshot_source_format_info(bytes: &[u8]) -> Result<FormatInfo, SnapshotSourceError> {
    if bytes.is_empty() {
        return Err(SnapshotSourceError::MissingFormatInfo);
    }
    crate::decode_format_info(bytes).map_err(|error| match error {
        MetaError::UnsupportedFormatVersion { found, expected } => {
            SnapshotSourceError::UnsupportedFormatVersion { found, expected }
        }
        MetaError::UpgradeRequired { .. } => SnapshotSourceError::UpgradeRequired,
        MetaError::NeedsMigration { found } => SnapshotSourceError::NeedsMigration(found),
        _ => SnapshotSourceError::Permanent,
    })
}

impl PgSnapshotBackend {
    /// Validates one locally discovered volume identity against PostgreSQL.
    ///
    /// The local hint is used only to select the candidate row. The returned
    /// context is suitable for Snapshot v2 catalog operations only after the
    /// transactionally locked row matches all identity fields byte-for-byte.
    ///
    /// # Errors
    ///
    /// Returns a redacted metadata error when the local hint is invalid, the
    /// authority is unavailable, the volume is missing or ambiguous, or any
    /// identity field differs.
    pub fn validate_snapshot_volume_context(
        &self,
        hint: &SnapshotVolumeIdentityHint,
    ) -> MetaResult<SnapshotVolumeContext> {
        hint.validate()
            .map_err(|_| MetaError::Storage("invalid local snapshot volume identity".into()))?;
        let hint = hint.clone();
        let command_pool = self.snapshot_command_pool()?;
        let command_timeout = self.snapshot_command_timeout();
        PgMetaEngine::run_async_once(async move {
            PgMetaEngine::with_postgres_client_timeout(
                command_pool,
                command_timeout,
                "validate snapshot volume identity",
                move |client| {
                    Box::pin(async move {
                        let tx = client.transaction().await.map_err(|error| {
                            classify_postgres_error(
                                "snapshot volume validation transaction unavailable",
                                error,
                            )
                        })?;
                        let outcome = async {
                            let rows = tx
                                .query(
                                    "SELECT vol, name, uuid FROM volumes WHERE vol = $1 OR uuid = $2 FOR UPDATE",
                                    &[&hint.volume_id, &hint.volume_uuid],
                                )
                                .await
                                .map_err(|error| {
                                    classify_postgres_error(
                                        "snapshot volume identity query unavailable",
                                        error,
                                    )
                                })?;
                            if rows.len() != 1 {
                                return Err(MetaError::Storage(
                                    "snapshot volume identity is missing or ambiguous".into(),
                                ));
                            }
                            let row = &rows[0];
                            let volume_id = row.get::<_, VolumeId>(0);
                            let volume_name = row.get::<_, String>(1);
                            let volume_uuid = row.get::<_, String>(2);
                            if volume_id != hint.volume_id
                                || volume_name != hint.volume_name
                                || volume_uuid != hint.volume_uuid
                            {
                                return Err(MetaError::Storage(
                                    "snapshot volume identity does not match PostgreSQL".into(),
                                ));
                            }
                            let context = SnapshotVolumeContext::new(
                                volume_id,
                                volume_name,
                                volume_uuid,
                            )
                            .map_err(|_| {
                                MetaError::Storage("PostgreSQL snapshot volume identity is invalid".into())
                            })?;
                            Ok(context)
                        }.await;
                        super::runtime::finish_pooled_transaction(tx, outcome, |error| matches!(error, MetaError::Storage(message) if matches!(message.as_str(), "snapshot volume identity is missing or ambiguous" | "snapshot volume identity does not match PostgreSQL" | "PostgreSQL snapshot volume identity is invalid")), |error| {
                            classify_postgres_error(
                                "snapshot volume validation commit unavailable",
                                error,
                            )
                        }).await
                    })
                },
            )
            .await?
        })
    }

    /// Registers a manual or automatic Snapshot v2 cut in PostgreSQL.
    ///
    /// PostgreSQL owns the short transaction, captured cut, immutable source
    /// checkpoint, public ID allocation, catalog row, and durable queued job.
    /// The method does not perform artifact-store I/O or report the snapshot
    /// Ready before a later worker publication CAS.
    ///
    /// # Errors
    ///
    /// Returns a redacted metadata error for connection, transaction, or
    /// control-plane failures.
    pub fn create_snapshot_v2(
        &self,
        origin: SnapshotOrigin,
        retention: SnapshotRetention,
    ) -> MetaResult<SnapshotCatalogEntry> {
        let postgres_url = self.snapshot_postgres_url()?.to_string();
        let request = SnapshotCaptureRequest {
            root_request: None,
            volume_id: self.snapshot_volume_id(),
            origin,
            retention,
        };

        PgMetaEngine::run_async_once(async move {
            PgMetaEngine::with_postgres_client_timeout_once(
                postgres_url,
                PgMetaEngine::default_connect_timeout(),
                PgMetaEngine::default_command_timeout(),
                "create snapshot",
                |mut client| async move {
                    let tx = client
                        .transaction()
                        .await
                        .map_err(|_| snapshot_control_error("begin snapshot transaction"))?;
                    // capture_snapshot_in_transaction takes the exclusive janitor xact lock,
                    // which fences creation against a running janitor session.
                    let entry = capture_snapshot_in_transaction(&tx, &request).await?;
                    tx.commit()
                        .await
                        .map_err(|_| snapshot_control_error("commit snapshot transaction"))?;
                    Ok(entry)
                },
            )
            .await
        })
    }

    /// Requests deletion of one Snapshot v2 catalog entry.
    ///
    /// The lifecycle CAS and cancellation of any queued or running creation
    /// claim happen in the same PostgreSQL transaction. A repeated request is
    /// intentionally idempotent and returns the current Deleting or Deleted
    /// catalog projection.
    pub fn delete_snapshot_v2(&self, snapshot_id: &SnapshotId) -> MetaResult<SnapshotCatalogEntry> {
        let postgres_url = self.snapshot_postgres_url()?.to_string();
        let snapshot_id = snapshot_id.clone();
        let volume_id = self.snapshot_volume_id();

        PgMetaEngine::run_async_once(async move {
            PgMetaEngine::with_postgres_client_timeout_once(
                postgres_url,
                PgMetaEngine::default_connect_timeout(),
                PgMetaEngine::default_command_timeout(),
                "delete snapshot",
                |mut client| async move {
                    let tx = client
                        .transaction()
                        .await
                        .map_err(|_| snapshot_control_error("begin snapshot deletion"))?;
                    let entry =
                        request_snapshot_delete_in_transaction(&tx, volume_id, &snapshot_id)
                            .await?;
                    tx.commit()
                        .await
                        .map_err(|_| snapshot_control_error("commit snapshot deletion"))?;
                    Ok(entry)
                },
            )
            .await
        })
    }

    async fn load_snapshot_source(
        postgres_url: String,
        volume_id: VolumeId,
        command_timeout: Duration,
        snapshot_id_text: String,
        expected_cut: Option<SnapshotCut>,
        expected_descriptor: Option<SnapshotSourceDescriptor>,
        load_event_rows: bool,
    ) -> Result<LoadedSnapshotSource, SnapshotSourceError> {
        let query_snapshot_id = snapshot_id_text.clone();
        let raw = PgMetaEngine::with_postgres_client_timeout_once(
            postgres_url,
            PgMetaEngine::default_connect_timeout(),
            command_timeout,
            "reconstruct snapshot source",
            move |client| async move {
                let Some(source) = client
                    .query_opt(
                        sql::SELECT_SNAPSHOT_SOURCE,
                        &[&volume_id, &query_snapshot_id],
                    )
                    .await
                    .map_err(|_| snapshot_control_error("read snapshot source checkpoint"))?
                else {
                    return Ok(None);
                };

                let cut_version: i64 = source.get(0);
                let captured_at: Timestamp = super::read_pg_time(&source, 1)?;
                let checkpoint_version: i64 = source.get(2);
                let checkpoint_format_version: i16 = source.get(3);
                let checkpoint_schema_version: i16 = source.get(4);
                let checkpoint_bytes: Vec<u8> = source.get(5);
                let checkpoint_sha256: Vec<u8> = source.get(6);
                let event_start_seq: Option<i64> = source.get(7);
                let event_end_seq: Option<i64> = source.get(8);
                let event_start_version: Option<i64> = source.get(9);
                let event_end_version: Option<i64> = source.get(10);
                let event_row_count: i64 = source.get(11);
                let format_info_bytes: Vec<u8> = source.get(12);
                let event_rows = if load_event_rows {
                    client
                        .query(
                            sql::SELECT_SNAPSHOT_EVENT_ROWS,
                            &[
                                &volume_id,
                                &checkpoint_version,
                                &cut_version,
                                &event_start_seq,
                                &event_end_seq,
                            ],
                        )
                        .await
                        .map_err(|_| snapshot_control_error("read snapshot event range"))?
                } else {
                    Vec::new()
                };
                Ok(Some(RawSnapshotSource {
                    cut_version,
                    captured_at,
                    checkpoint_version,
                    checkpoint_format_version,
                    checkpoint_schema_version,
                    checkpoint_bytes,
                    checkpoint_sha256,
                    event_start_seq,
                    event_end_seq,
                    event_start_version,
                    event_end_version,
                    event_row_count,
                    format_info_bytes,
                    event_rows,
                }))
            },
        )
        .await
        .map_err(SnapshotSourceError::retryable)?
        .ok_or_else(|| {
            SnapshotSourceError::permanent(snapshot_control_error(
                "snapshot source checkpoint is missing",
            ))
        })?;

        let cut = SnapshotCut::new(volume_id, raw.cut_version, raw.captured_at).map_err(|_| {
            SnapshotSourceError::permanent(snapshot_control_error("snapshot source cut is invalid"))
        })?;
        if raw.checkpoint_version < 0
            || raw.checkpoint_version > cut.cut_version()
            || raw.checkpoint_sha256.as_slice() != Sha256::digest(&raw.checkpoint_bytes).as_slice()
        {
            return Err(SnapshotSourceError::permanent(snapshot_control_error(
                "snapshot source checkpoint is invalid",
            )));
        }
        ServingCheckpoint::check_encoding(crate::CheckpointEncoding {
            format: raw.checkpoint_format_version,
            schema: raw.checkpoint_schema_version,
        })
        .map_err(SnapshotSourceError::permanent)?;
        let replay_proof = SnapshotSha256::from_bytes(
            raw.checkpoint_sha256.as_slice().try_into().map_err(|_| {
                SnapshotSourceError::permanent(snapshot_control_error(
                    "snapshot source checksum is invalid",
                ))
            })?,
        );
        let format_info = decode_snapshot_source_format_info(&raw.format_info_bytes)?;
        let descriptor = SnapshotSourceDescriptor {
            checkpoint_id: snapshot_id_text,
            checkpoint_version: raw.checkpoint_version,
            checkpoint_format_version: raw.checkpoint_format_version,
            checkpoint_schema_version: raw.checkpoint_schema_version,
            event_start_seq: raw.event_start_seq,
            event_end_seq: raw.event_end_seq,
            event_start_version: raw.event_start_version,
            event_end_version: raw.event_end_version,
            event_row_count: raw.event_row_count,
            replay_proof,
        };
        if expected_cut.is_some_and(|expected| expected != cut)
            || expected_descriptor
                .as_ref()
                .is_some_and(|expected| expected != &descriptor)
        {
            return Err(SnapshotSourceError::permanent(snapshot_control_error(
                "snapshot source descriptor does not match retained source",
            )));
        }
        if load_event_rows {
            validate_snapshot_event_rows(&raw, &cut, &descriptor)?;
        }

        Ok(LoadedSnapshotSource {
            cut,
            descriptor,
            checkpoint_bytes: raw.checkpoint_bytes,
            format_info,
            event_rows: raw.event_rows,
        })
    }

    fn reconstruct_loaded_snapshot_source(
        loaded: LoadedSnapshotSource,
        destination: &Path,
    ) -> Result<SnapshotReconstruction, SnapshotSourceError> {
        let checkpoint = ServingCheckpoint::decode_snapshot_source(
            &loaded.checkpoint_bytes,
            crate::CheckpointEncoding {
                format: loaded.descriptor.checkpoint_format_version,
                schema: loaded.descriptor.checkpoint_schema_version,
            },
            loaded.cut.volume_id(),
            loaded.descriptor.checkpoint_version,
        )
        .map_err(SnapshotSourceError::permanent)?;
        let local = RedbMetaEngine::open(destination).map_err(SnapshotSourceError::retryable)?;
        local
            .set_format_info(&loaded.format_info)
            .map_err(SnapshotSourceError::local)?;
        replay_namespace(
            &local,
            &checkpoint,
            loaded.descriptor.checkpoint_version,
            loaded.cut.cut_version(),
            loaded.event_rows,
        )?;
        Ok(SnapshotReconstruction {
            path: destination.to_path_buf(),
        })
    }
}

fn replay_namespace(
    local: &RedbMetaEngine,
    checkpoint: &ServingCheckpoint,
    checkpoint_version: i64,
    head: i64,
    event_rows: Vec<tokio_postgres::Row>,
) -> Result<(), SnapshotSourceError> {
    local
        .import_serving_checkpoint(checkpoint)
        .map_err(SnapshotSourceError::local)?;
    let replayed_rows = super::metadata_io::pg_rows_to_replayed_rows(event_rows)
        .map_err(SnapshotSourceError::local)?;
    let outcome = RemoteApplyCoordinator::new(local)
        .apply_replayed_rows(
            replayed_rows,
            None,
            "\0studiofs-snapshot-replay",
            RemoteReplayApplyContext {
                last_seq: checkpoint_version,
                current_namespace_version: checkpoint_version,
                flushed_event_seq: 0,
                next_event_seq: local
                    .get_counter(crate::schema::counters::NEXT_EVENT_SEQ)
                    .map_err(SnapshotSourceError::local)?,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .map_err(SnapshotSourceError::local)?;
    if outcome.max_version != head {
        return Err(SnapshotSourceError::permanent(snapshot_control_error(
            "snapshot replay did not reach captured cut",
        )));
    }

    Ok(())
}

impl PgMetaEngine {
    /// Validates a snapshot volume identity against PostgreSQL.
    pub fn validate_snapshot_volume_context(
        &self,
        hint: &SnapshotVolumeIdentityHint,
    ) -> MetaResult<SnapshotVolumeContext> {
        self.snapshot_backend()?
            .validate_snapshot_volume_context(hint)
    }

    /// Registers a manual or automatic Snapshot v2 cut in PostgreSQL.
    pub fn create_snapshot_v2(
        &self,
        origin: SnapshotOrigin,
        retention: SnapshotRetention,
    ) -> MetaResult<SnapshotCatalogEntry> {
        self.snapshot_backend()?
            .create_snapshot_v2(origin, retention)
    }

    /// Requests deletion of one Snapshot v2 catalog entry.
    pub fn delete_snapshot_v2(&self, snapshot_id: &SnapshotId) -> MetaResult<SnapshotCatalogEntry> {
        self.snapshot_backend()?.delete_snapshot_v2(snapshot_id)
    }
}

/// Transitions one eligible snapshot to Deleting and fences creation claims.
pub(crate) async fn request_snapshot_delete_in_transaction<C>(
    client: &C,
    volume_id: VolumeId,
    snapshot_id: &SnapshotId,
) -> MetaResult<SnapshotCatalogEntry>
where
    C: GenericClient + Sync,
{
    super::volume_protocol::fence_maintenance(client, volume_id).await?;
    let snapshot_id_text = snapshot_id.to_string();
    let row = client
        .query_opt(
            "SELECT lifecycle FROM snapshot_catalog WHERE vol = $1 AND id = $2 FOR UPDATE",
            &[&volume_id, &snapshot_id_text],
        )
        .await
        .map_err(|_| snapshot_control_error("load snapshot for deletion"))?
        .ok_or_else(|| MetaError::Storage("snapshot job not found".to_string()))?;
    let lifecycle: String = row.get(0);
    if lifecycle == SnapshotLifecycle::Deleted.as_str()
        || lifecycle == SnapshotLifecycle::Deleting.as_str()
    {
        return super::snapshot_jobs::load_catalog(client, volume_id, &snapshot_id_text).await;
    }
    if !matches!(lifecycle.as_str(), "creating" | "ready" | "failed") {
        return Err(snapshot_control_error(
            "invalid snapshot lifecycle for deletion",
        ));
    }

    client
        .execute(
            "UPDATE snapshot_catalog SET lifecycle = 'deleting', updated_at = clock_timestamp() WHERE vol = $1 AND id = $2 AND lifecycle = $3",
            &[&volume_id, &snapshot_id_text, &lifecycle],
        )
        .await
        .map_err(|_| snapshot_control_error("enter snapshot deletion"))?;
    client
        .execute(
            "UPDATE snapshot_creation_jobs SET state = 'failed', next_retry_at = NULL, failure_code = 'snapshot_deleted', failure_message = 'snapshot deletion requested', updated_at = clock_timestamp() WHERE vol = $1 AND snapshot_id = $2 AND state IN ('queued', 'running', 'retry_wait')",
            &[&volume_id, &snapshot_id_text],
        )
        .await
        .map_err(|_| snapshot_control_error("cancel snapshot creation"))?;
    client
        .execute(
            "WITH now AS (SELECT clock_timestamp() AS ts)
             UPDATE snapshot_creation_leases AS l
             SET owner = CASE
                     WHEN l.owner <> '' AND l.lease_expires_at > now.ts THEN l.owner
                     ELSE ''
                 END,
                 lease_expires_at = CASE
                     WHEN l.owner <> '' AND l.lease_expires_at > now.ts THEN l.lease_expires_at
                     ELSE now.ts
                 END,
                 fencing_token = l.fencing_token + 1,
                 renewed_at = now.ts
             FROM now
             WHERE l.vol = $1 AND l.snapshot_id = $2",
            &[&volume_id, &snapshot_id_text],
        )
        .await
        .map_err(|_| snapshot_control_error("fence snapshot creation"))?;

    super::snapshot_jobs::load_catalog(client, volume_id, &snapshot_id_text).await
}

/// Applies expiry only to a Ready row whose durable expiry has passed.
#[cfg(test)]
pub(crate) async fn expire_snapshot_in_transaction<C>(
    client: &C,
    volume_id: VolumeId,
    snapshot_id: &SnapshotId,
) -> MetaResult<Option<SnapshotCatalogEntry>>
where
    C: GenericClient + Sync,
{
    let snapshot_id_text = snapshot_id.to_string();
    let row = client
        .query_opt(
            "SELECT lifecycle, ready_at IS NOT NULL AND COALESCE(expires_at <= clock_timestamp(), FALSE) AS expired FROM snapshot_catalog WHERE vol = $1 AND id = $2 FOR UPDATE",
            &[&volume_id, &snapshot_id_text],
        )
        .await
        .map_err(|_| snapshot_control_error("load snapshot for expiry"))?;
    let Some(row) = row else {
        return Ok(None);
    };
    let lifecycle: String = row.get(0);
    let expired: bool = row.get(1);
    if lifecycle != SnapshotLifecycle::Ready.as_str() || !expired {
        return Ok(None);
    }
    request_snapshot_delete_in_transaction(client, volume_id, snapshot_id)
        .await
        .map(Some)
}

fn validate_snapshot_event_rows(
    raw: &RawSnapshotSource,
    cut: &SnapshotCut,
    descriptor: &SnapshotSourceDescriptor,
) -> Result<(), SnapshotSourceError> {
    if raw.event_row_count < 0 {
        return Err(SnapshotSourceError::permanent(snapshot_control_error(
            "snapshot event count is invalid",
        )));
    }
    let actual_count = i64::try_from(raw.event_rows.len()).map_err(|_| {
        SnapshotSourceError::permanent(snapshot_control_error("snapshot event count is too large"))
    })?;
    if actual_count != raw.event_row_count {
        return Err(SnapshotSourceError::permanent(snapshot_control_error(
            "snapshot event range is incomplete",
        )));
    }
    if raw.event_row_count == 0 {
        if cut.cut_version() != raw.checkpoint_version
            || descriptor.event_start_seq.is_some()
            || descriptor.event_end_seq.is_some()
            || descriptor.event_start_version.is_some()
            || descriptor.event_end_version.is_some()
        {
            return Err(SnapshotSourceError::permanent(snapshot_control_error(
                "empty snapshot event range is invalid",
            )));
        }
        return Ok(());
    }

    let (min_seq, max_seq, min_version, max_version) = raw.event_rows.iter().fold(
        (i64::MAX, i64::MIN, i64::MAX, i64::MIN),
        |(min_seq, max_seq, min_version, max_version), row| {
            let batch_version: i64 = row.get(0);
            let seq_id: i64 = row.get(1);
            (
                min_seq.min(seq_id),
                max_seq.max(seq_id),
                min_version.min(batch_version),
                max_version.max(batch_version),
            )
        },
    );
    if descriptor.event_start_seq != Some(min_seq)
        || descriptor.event_end_seq != Some(max_seq)
        || descriptor.event_start_version != Some(min_version)
        || descriptor.event_end_version != Some(max_version)
        || max_version != cut.cut_version()
    {
        return Err(SnapshotSourceError::permanent(snapshot_control_error(
            "snapshot event range does not reach captured cut",
        )));
    }
    Ok(())
}

fn validate_reconstruct_source_descriptor(
    volume_id: VolumeId,
    cut: &SnapshotCut,
    descriptor: &SnapshotSourceDescriptor,
) -> Result<(), SnapshotPortError> {
    if cut.volume_id() != volume_id
        || descriptor.checkpoint_version < 0
        || descriptor.checkpoint_version > cut.cut_version()
    {
        return Err(SnapshotPortError::permanent(
            "invalid_source",
            "snapshot source descriptor is invalid",
        ));
    }
    ServingCheckpoint::check_encoding(crate::CheckpointEncoding {
        format: descriptor.checkpoint_format_version,
        schema: descriptor.checkpoint_schema_version,
    })
    .map_err(|error| SnapshotSourceError::permanent(error).into_port_error())
}

fn unsupported_snapshot_backend() -> SnapshotPortError {
    SnapshotPortError::permanent(
        "unsupported_backend",
        "snapshot source requires a PostgreSQL-backed volume",
    )
}

impl<T: SnapshotBackendAccess + Send + Sync> SnapshotSourceReader for T {
    fn load_descriptor<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotSourceDescriptor> {
        Box::pin(async move {
            let loaded = PgSnapshotBackend::load_snapshot_source(
                self.snapshot_postgres_url()
                    .map_err(|_| unsupported_snapshot_backend())?
                    .to_string(),
                self.snapshot_volume_id(),
                self.snapshot_command_timeout(),
                snapshot_id.to_string(),
                None,
                None,
                false,
            )
            .await
            .map_err(SnapshotSourceError::into_port_error)?;
            Ok(loaded.descriptor)
        })
    }

    fn load_root_source<'a>(
        &'a self,
        descriptor: &'a SnapshotSourceDescriptor,
    ) -> SnapshotPortFuture<'a, crate::snapshot_ports::SnapshotRootSource> {
        Box::pin(async move {
            let url = self
                .snapshot_postgres_url()
                .map_err(|_| unsupported_snapshot_backend())?
                .to_string();
            let vol = self.snapshot_volume_id();
            PgMetaEngine::with_postgres_client_timeout_once(
                url,
                PgMetaEngine::default_connect_timeout(),
                self.snapshot_command_timeout(),
                "read snapshot roots",
                move |client| async move {
                    roots::read(&client, vol, &descriptor.checkpoint_id).await
                },
            )
            .await
            .map_err(|error| SnapshotSourceError::local(error).into_port_error())
        })
    }

    fn reconstruct<'a>(
        &'a self,
        cut: &'a SnapshotCut,
        descriptor: &'a SnapshotSourceDescriptor,
        destination: &'a Path,
    ) -> SnapshotPortFuture<'a, SnapshotReconstruction> {
        Box::pin(async move {
            validate_reconstruct_source_descriptor(self.snapshot_volume_id(), cut, descriptor)?;
            let snapshot_id = SnapshotId::parse(&descriptor.checkpoint_id).map_err(|_| {
                SnapshotPortError::permanent(
                    "invalid_source",
                    "snapshot source descriptor is invalid",
                )
            })?;
            let loaded = PgSnapshotBackend::load_snapshot_source(
                self.snapshot_postgres_url()
                    .map_err(|_| unsupported_snapshot_backend())?
                    .to_string(),
                self.snapshot_volume_id(),
                self.snapshot_command_timeout(),
                snapshot_id.to_string(),
                Some(*cut),
                Some(descriptor.clone()),
                true,
            )
            .await
            .map_err(SnapshotSourceError::into_port_error)?;
            let destination = destination.to_path_buf();
            tokio::task::spawn_blocking(move || {
                PgSnapshotBackend::reconstruct_loaded_snapshot_source(loaded, &destination)
                    .map_err(SnapshotSourceError::into_port_error)
            })
            .await
            .map_err(|_| {
                SnapshotPortError::retryable(
                    "snapshot source reconstruct",
                    "snapshot reconstruction task failed",
                )
            })?
        })
    }
}

/// Captures the current published metadata version through a generic PG client.
///
/// The helper intentionally participates in the caller's transaction. A
/// transaction caller therefore keeps the cut and its durable job under one
/// commit boundary, while a plain client remains useful for focused adapter
/// queries and compile-time GenericClient coverage.
///
/// # Errors
///
/// Returns a redacted metadata error when the published checkpoint is absent,
/// invalid, or cannot be read.
#[cfg(test)]
pub(crate) async fn capture_snapshot_cut<C>(
    client: &C,
    volume_id: VolumeId,
) -> MetaResult<SnapshotCut>
where
    C: GenericClient + Sync,
{
    let row = client
        .query_opt(
            "SELECT version, clock_timestamp() FROM metadata_state WHERE vol = $1 FOR SHARE",
            &[&volume_id],
        )
        .await
        .map_err(|_| snapshot_control_error("read published checkpoint"))?
        .ok_or_else(|| snapshot_control_error("published checkpoint is missing"))?;
    let cut_version: i64 = row.get(0);
    let captured_at: Timestamp = super::read_pg_time(&row, 1)?;
    SnapshotCut::new(volume_id, cut_version, captured_at)
        .map_err(|_| snapshot_control_error("published checkpoint is invalid"))
}

/// Registers one immutable Snapshot v2 cut and its durable queued job.
///
/// The caller owns the transaction and must commit it after this function
/// returns. The volume row is locked before ID allocation, which serializes
/// same-volume captures without a client-side collision retry. The source
/// checkpoint bytes, catalog row, and creation job are written before the same
/// transaction can commit; no artifact-store I/O occurs here.
///
/// # Errors
///
/// Returns a redacted metadata error for PostgreSQL failures or invalid volume,
/// retention, identity, or checkpoint data. The caller's transaction remains
/// responsible for rollback.
pub(crate) async fn capture_snapshot_in_transaction(
    client: &tokio_postgres::Transaction<'_>,
    request: &SnapshotCaptureRequest,
) -> MetaResult<SnapshotCatalogEntry> {
    request
        .retention
        .validate_for_origin(request.origin)
        .map_err(|_| snapshot_control_error("snapshot retention does not match origin"))?;

    let volume_row = client
        .query_opt(
            "WITH snapshot_lock AS (SELECT pg_advisory_xact_lock($1)) SELECT volumes.name, volumes.uuid FROM volumes CROSS JOIN snapshot_lock WHERE volumes.vol = $2 FOR UPDATE",
            &[&pg_janitor_lock_key(request.volume_id), &request.volume_id],
        )
        .await
        .map_err(|_| snapshot_control_error("lock snapshot janitor lease and volume"))?
        .ok_or_else(|| snapshot_control_error("snapshot volume is missing"))?;
    let volume_name: String = volume_row.get(0);
    let volume_uuid: String = volume_row.get(1);
    let volume = SnapshotVolumeContext::new(request.volume_id, volume_name, volume_uuid)
        .map_err(|_| snapshot_control_error("snapshot volume identity is invalid"))?;

    if let Some(key) = request.root_request
        && let Some(row) = client
            .query_opt(
                "SELECT id FROM snapshot_catalog WHERE vol=$1 AND root_request=$2",
                &[&request.volume_id, &&key[..]],
            )
            .await
            .map_err(|_| snapshot_control_error("read snapshot request"))?
    {
        let entry =
            super::snapshot_jobs::load_catalog(client, request.volume_id, row.get(0)).await?;
        if entry.origin != request.origin || entry.retention != request.retention {
            return Err(snapshot_control_error("snapshot request mismatch"));
        }
        return Ok(entry);
    }

    let checkpoint_row = client
        .query_opt(
            "SELECT version, checkpoint_version, clock_timestamp(), snapshot FROM metadata_state WHERE vol = $1 FOR SHARE",
            &[&request.volume_id],
        )
        .await
        .map_err(|_| snapshot_control_error("read published checkpoint"))?
        .ok_or_else(|| snapshot_control_error("snapshot checkpoint is missing"))?;
    let cut_version: i64 = checkpoint_row.get(0);
    let checkpoint_version: i64 = checkpoint_row.get(1);
    let captured_at: Timestamp = super::read_pg_time(&checkpoint_row, 2)?;
    let cut = SnapshotCut::new(request.volume_id, cut_version, captured_at)
        .map_err(|_| snapshot_control_error("published checkpoint is invalid"))?;
    let checkpoint_bytes: Vec<u8> = checkpoint_row.get(3);
    if checkpoint_version < 0 || checkpoint_version > cut_version {
        return Err(snapshot_control_error(
            "published checkpoint version is invalid",
        ));
    }
    let checkpoint = ServingCheckpoint::decode(&checkpoint_bytes)
        .map_err(|_| snapshot_control_error("published checkpoint payload is invalid"))?;
    let event_bounds = client
            .query_one(
            "SELECT min(seq_id), max(seq_id), min(batch_version), max(batch_version), count(*)::BIGINT FROM event_log WHERE vol = $1 AND batch_version > $2 AND batch_version <= $3",
            &[&request.volume_id, &checkpoint_version, &cut.cut_version()],
        )
        .await
        .map_err(|_| snapshot_control_error("read snapshot event range"))?;
    let event_start_seq: Option<i64> = event_bounds.get(0);
    let event_end_seq: Option<i64> = event_bounds.get(1);
    let event_start_version: Option<i64> = event_bounds.get(2);
    let event_end_version: Option<i64> = event_bounds.get(3);
    let event_row_count: i64 = event_bounds.get(4);
    let base_id = SnapshotId::from_cut(&volume.volume_name, cut.captured_at())
        .map_err(|_| snapshot_control_error("snapshot ID allocation failed"))?;
    let snapshot_id = allocate_snapshot_id(
        client,
        request.volume_id,
        &volume.volume_name,
        cut.captured_at(),
        &base_id,
    )
    .await?;
    let snapshot_id_text = snapshot_id.to_string();

    let retention_seconds = request
        .retention
        .ttl()
        .map(|duration| {
            i64::try_from(duration.as_secs())
                .map_err(|_| snapshot_control_error("snapshot retention is too large"))
        })
        .transpose()?;
    let origin = request.origin.as_str().to_string();
    let lifecycle = SnapshotLifecycle::Creating.as_str().to_string();
    let creation_state = SnapshotCreationState::Queued.as_str().to_string();
    let pin = roots::capture(
        client,
        &volume,
        &snapshot_id,
        cut_version,
        checkpoint_version,
        checkpoint,
    )
    .await?;
    if request.root_request.is_some() && pin.is_none() {
        return Err(snapshot_control_error("snapshot projection missing"));
    }
    let checkpoint_sha256 = Sha256::digest(&checkpoint_bytes).to_vec();
    let mut catalog = String::from(
        "INSERT INTO snapshot_catalog (vol, id, origin, cut_version, captured_at, lifecycle, retention_seconds",
    );
    let mut source = String::from(
        "INSERT INTO snapshot_source_checkpoints (vol, snapshot_id, cut_version, checkpoint_version, checkpoint_format_version, checkpoint_schema_version, checkpoint_bytes, checkpoint_sha256, event_start_seq, event_end_seq, event_start_version, event_end_version, event_row_count",
    );
    let captured = cut.captured_at();
    let mut catalog_args: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![
        &request.volume_id,
        &snapshot_id_text,
        &origin,
        &cut_version,
        &captured,
        &lifecycle,
        &retention_seconds,
    ];
    let mut source_args: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![
        &request.volume_id,
        &snapshot_id_text,
        &cut_version,
        &checkpoint_version,
        &ServingCheckpoint::BASELINE_FORMAT_VERSION,
        &ServingCheckpoint::BASELINE_SCHEMA_VERSION,
        &checkpoint_bytes,
        &checkpoint_sha256,
        &event_start_seq,
        &event_end_seq,
        &event_start_version,
        &event_end_version,
        &event_row_count,
    ];
    let key = request.root_request.as_ref().map(|k| k.as_slice());
    let uuid;
    let digest;
    if let Some(pin) = &pin {
        uuid = pin.volume.as_slice();
        digest = pin.proof.as_slice();
        catalog.push_str(", root_volume, root_revision, root_proof, root_request) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)");
        catalog_args.extend_from_slice(&[&uuid, &pin.revision, &digest, &key]);
        source.push_str(", root_manifest) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)");
        source_args.push(&pin.bytes);
    } else {
        catalog.push_str(") VALUES ($1,$2,$3,$4,$5,$6,$7)");
        source.push_str(") VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)");
    }
    client
        .execute(&catalog, &catalog_args)
        .await
        .map_err(|_| snapshot_control_error("insert snapshot catalog row"))?;
    client
        .execute(&source, &source_args)
        .await
        .map_err(|_| snapshot_control_error("retain snapshot checkpoint"))?;

    client
        .execute(
            "INSERT INTO snapshot_creation_jobs (vol, snapshot_id, state) VALUES ($1, $2, $3)",
            &[&request.volume_id, &snapshot_id_text, &creation_state],
        )
        .await
        .map_err(|_| snapshot_control_error("insert snapshot creation job"))?;

    Ok(SnapshotCatalogEntry {
        snapshot_id,
        volume,
        origin: request.origin,
        cut,
        lifecycle: SnapshotLifecycle::Creating,
        creation_state: SnapshotCreationState::Queued,
        retention: request.retention,
        ready_at: None,
        expires_at: None,
        artifact: None,
        failure: None,
    })
}

pub(crate) async fn allocate_snapshot_id<C>(
    client: &C,
    volume_id: VolumeId,
    volume_name: &str,
    captured_at: Timestamp,
    base_id: &SnapshotId,
) -> MetaResult<SnapshotId>
where
    C: GenericClient + Sync,
{
    let prefix = format!("{}-%", escape_like(base_id.as_str()));
    let base_id_text = base_id.to_string();
    let rows = client
        .query(
            "SELECT id FROM snapshot_catalog WHERE vol = $1 AND (id = $2 OR id LIKE $3 ESCAPE '\\') FOR UPDATE",
            &[&volume_id, &base_id_text, &prefix],
        )
        .await
        .map_err(|_| snapshot_control_error("allocate snapshot ID"))?;
    let existing = rows
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<std::collections::HashSet<_>>();

    for ordinal in 1..=existing.len().saturating_add(1) as u64 {
        let candidate = if ordinal == 1 {
            base_id.clone()
        } else {
            SnapshotId::with_collision_suffix(volume_name, captured_at, ordinal)
                .map_err(|_| snapshot_control_error("allocate snapshot ID"))?
        };
        if !existing.contains(candidate.as_str()) {
            return Ok(candidate);
        }
    }

    Err(snapshot_control_error("allocate snapshot ID"))
}

fn escape_like(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

fn snapshot_control_error(operation: &'static str) -> MetaError {
    match operation {
        "snapshot checkpoint is missing" => {
            MetaError::Storage(MISSING_SNAPSHOT_CHECKPOINT.to_owned())
        }
        "published checkpoint is missing" | "snapshot volume is missing" => MetaError::Storage(
            format!("snapshot control plane operation failed: {operation}"),
        ),
        _ => MetaError::RemoteUnavailable(format!(
            "snapshot control plane operation failed: {operation}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_control_plane_rows_are_permanent() {
        for operation in [
            "published checkpoint is missing",
            "snapshot volume is missing",
            "snapshot checkpoint is missing",
        ] {
            assert!(matches!(
                snapshot_control_error(operation),
                MetaError::Storage(_)
            ));
        }

        assert!(matches!(
            snapshot_control_error("read published checkpoint"),
            MetaError::RemoteUnavailable(_)
        ));
    }

    #[test]
    fn missing_format_info_is_reported_as_a_safe_permanent_error() {
        assert_eq!(
            SnapshotSourceError::MissingFormatInfo
                .into_port_error()
                .to_string(),
            "snapshot operation rejected: missing_format_info: snapshot source format info is missing"
        );
    }

    #[test]
    fn snapshot_source_format_info_preserves_upgrade_required() {
        let info = crate::baseline_fixtures::fixture_format_info();
        let mut json = serde_json::to_value(info).unwrap();
        json["successor_field"] = serde_json::json!(true);
        let error =
            decode_snapshot_source_format_info(&serde_json::to_vec(&json).unwrap()).unwrap_err();
        assert_eq!(
            error.into_port_error(),
            SnapshotPortError::permanent(
                "upgrade_required",
                "snapshot source requires a newer StudioFS client",
            ),
        );
    }

    #[test]
    fn snapshot_source_local_replay_preserves_upgrade_required() {
        let error = crate::events::decode_event(b"SFS-EVT\x02\x02\x2a").unwrap_err();
        assert_eq!(
            SnapshotSourceError::local(error).into_port_error(),
            SnapshotPortError::permanent(
                "upgrade_required",
                "snapshot source requires a newer StudioFS client",
            ),
        );
    }

    #[test]
    fn unsupported_format_is_reported_with_recreate_guidance() {
        assert_eq!(
            SnapshotSourceError::UnsupportedFormatVersion {
                found: 4,
                expected: 5,
            }
            .into_port_error()
            .to_string(),
            "snapshot operation rejected: unsupported_format_version: format 4 expected 5 recreate metadata or run studiofs discover"
        );
    }

    #[test]
    fn reconstruct_descriptor_validation_reports_unsupported_checkpoint_encoding() {
        let cut = SnapshotCut::new(7, 10, Timestamp::now()).unwrap();
        let base = SnapshotSourceDescriptor {
            checkpoint_id: "snap-20260101-000000".to_string(),
            checkpoint_version: 10,
            checkpoint_format_version: ServingCheckpoint::BASELINE_FORMAT_VERSION,
            checkpoint_schema_version: ServingCheckpoint::BASELINE_SCHEMA_VERSION,
            event_start_seq: None,
            event_end_seq: None,
            event_start_version: None,
            event_end_version: None,
            event_row_count: 0,
            replay_proof: SnapshotSha256::from_bytes([0; 32]),
        };
        assert!(validate_reconstruct_source_descriptor(7, &cut, &base).is_ok());

        for (format, schema) in [(ServingCheckpoint::FORMAT_VERSION + 1, 1), (4, 99), (0, 1)] {
            let mut unsupported = base.clone();
            unsupported.checkpoint_format_version = format;
            unsupported.checkpoint_schema_version = schema;
            let error = validate_reconstruct_source_descriptor(7, &cut, &unsupported).unwrap_err();
            assert_eq!(
                error,
                SnapshotPortError::permanent(
                    "unsupported_checkpoint_encoding",
                    &format!("unsupported serving checkpoint format {format} or schema {schema}"),
                )
            );
        }
    }
}
