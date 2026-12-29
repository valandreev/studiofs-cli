//! PostgreSQL implementation of the backend-neutral CLI administration port
//! [`crate::shared_metadata::admin::SharedMetadataAdminBackend`].

use std::time::Instant;
#[path = "admin/attachments.rs"]
mod attachments;
use crate::shared_metadata::byos::Protection;

use sha2::{Digest, Sha256};
use tokio_postgres::IsolationLevel;

use super::client_sessions::PublicationSession;
use super::migrations::{self, SCHEMA_ADVISORY_LOCK};
use crate::client_sessions::ClientSession;
use crate::compat::ClientCapabilities;
use crate::engine::{BootstrapCheckpointDescriptor, MetaError, MetaResult};
use crate::pg_transport::classify_postgres_admin_error;
use crate::schema::{CURRENT_FORMAT_VERSION, FormatInfo};
use crate::shared_metadata::admin::{
    ALLOCATOR_COUNTERS, AdminFuture, DestroyTarget, RestoreTargetStateKind, SchemaComponentRecord,
    SharedAdminError, SharedAdminOperationFailure, SharedCounterRecord, SharedEventRecord,
    SharedEventView, SharedMetadataAdminBackend, SharedMetadataStateRecord, SharedSchemaStatus,
    SharedVolumeExport, SharedVolumeHead, SharedVolumeRecord, SharedVolumeRestore,
    VolumeDestroyStart, rebind_shared_volume_id,
};
use crate::shared_metadata::lifecycle::crypto::{
    VolumeIdentityProvisioning, validate_volume_crypto_provisioning,
};
use crate::trash::{CompressionPolicy, VolumeSettings};
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, CutoverSharedState, VolumeProtocol,
};

/// Head version of a freshly initialized volume.
const INITIAL_METADATA_STATE_VERSION: i64 = 0;

pub(super) const FETCH_REMOTE_VOLUME_ID_QUERY: &str = r#"
    SELECT v.vol
    FROM volumes v
    INNER JOIN metadata_state ms ON ms.vol = v.vol
    WHERE v.name = $1
    LIMIT 2
    "#;

/// Snapshot v2 tables whose rows describe snapshots of the load target.
pub(super) const SNAPSHOT_V2_TABLES: [&str; 2] = ["snapshot_catalog", "snapshot_policies"];

/// Version-keyed reachability accounting, the payload upload ledger and the
/// payload GC queue and sweep checkpoint. A dump
/// carries none of them, so rows retained for the target would describe a
/// different history than the restored metadata and could let GC delete live
/// payloads.
pub(super) const ACCOUNTING_TABLES: [&str; 8] = [
    "snapshot_current_references",
    "snapshot_object_reachability",
    "snapshot_reachability_batches",
    "snapshot_reachability_bootstrap",
    "snapshot_payload_upload_objects",
    "snapshot_payload_upload_watermarks",
    "snapshot_payload_gc_candidates",
    "snapshot_payload_sweep_checkpoints",
];

/// Shared receipt authority and exact-retry receipts. Load rebuilds the
/// authority from the dump; stale rows could contradict it or turn a new
/// publication into a skipped "retry".
pub(super) const TRASH_AUTHORITY_TABLES: [&str; 2] =
    ["trash_entry_authority", "trash_publication_receipts"];

// Both callers hold SCHEMA_ADVISORY_LOCK through commit. Check the name
// here as well as in the CLI preflight. Only load ($7) can reuse a UUID.
// Keep the registration intact and leave the FK fence to FOR UPDATE below.
pub(super) fn init_pg_volume_upsert_sql() -> &'static str {
    r#"
    INSERT INTO volumes (name, uuid, block_size, encryption_enabled,
                         encryption_format_version, active_crypto_key_id)
    SELECT $1, $2, $3, $4, $5, $6
    WHERE NOT EXISTS (SELECT 1 FROM volumes WHERE name = $1 AND uuid <> $2)
    ON CONFLICT (uuid) DO UPDATE SET name = volumes.name
    WHERE $7
    RETURNING vol, name = $1 AND block_size = $3 AND encryption_enabled = $4
                   AND encryption_format_version = $5 AND active_crypto_key_id = $6
                   AS registration_matches
    "#
}

pub(super) fn init_pg_crypto_key_insert_sql() -> &'static str {
    r#"
            INSERT INTO volume_crypto_keys (vol, key_id, algorithm, key_material, state)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (vol, key_id) DO NOTHING
            "#
}

pub(super) fn init_pg_counter_seed_sql() -> &'static str {
    r#"
            INSERT INTO counters (vol, name, value)
            VALUES
                ($1, 'nextObjectId', 1),
                ($1, 'used_space', 0),
                ($1, 'total_inodes', 1)
            ON CONFLICT (vol, name) DO NOTHING
            "#
}

/// Reduces a driver error to an operation label and its SQLSTATE.
fn operation_failure(
    operation: impl Into<String>,
    error: &tokio_postgres::Error,
) -> SharedAdminError {
    SharedAdminOperationFailure {
        operation: operation.into(),
        code: error.code().map(|state| state.code().to_owned()),
    }
    .into()
}

fn integer_range(what: &str) -> crate::MetaError {
    crate::MetaError::Storage(format!("{what} exceeds PostgreSQL integer range"))
}

/// One PostgreSQL connection for one CLI admin step.
pub(crate) struct PgMetadataAdminBackend {
    client: tokio_postgres::Client,
    connection_task: AdminConnectionTask,
    destroy: Option<(i64, String)>,
}

impl PgMetadataAdminBackend {
    /// Connects to an already resolved StudioFS metadata DSN.
    pub(crate) async fn connect(metadata_dsn: &str) -> MetaResult<Self> {
        let (client, connection) = crate::connect_studiofs_postgres(metadata_dsn).await?;
        let connection_task = AdminConnectionTask(tokio::spawn(async move {
            connection.await.map_err(|error| {
                classify_postgres_admin_error("close postgres connection failed", error)
            })
        }));
        Ok(Self {
            client,
            connection_task,
            destroy: None,
        })
    }
}

struct AdminConnectionTask(tokio::task::JoinHandle<MetaResult<()>>);

impl Drop for AdminConnectionTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn changed_destroy_target() -> MetaError {
    MetaError::Storage("volume identity or storage binding changed; rerun destroy".into())
}

/// Refuses when `volume` is absent or holds a volume other than `expected`.
async fn verify_volume_uuid(
    client: &tokio_postgres::Client,
    volume: i64,
    expected: &str,
) -> MetaResult<()> {
    let row = client
        .query_opt("SELECT uuid FROM volumes WHERE vol = $1", &[&volume])
        .await
        .map_err(|error| super::PgMetaEngine::classify_pg_error("verify volume uuid", error))?;
    let remote: String = row.map(|row| row.get(0)).unwrap_or_default();
    if remote != expected {
        return Err(MetaError::UuidMismatch {
            local: expected.to_owned(),
            remote,
        });
    }
    Ok(())
}

impl SharedMetadataAdminBackend for PgMetadataAdminBackend {
    fn check_reachable(&mut self) -> AdminFuture<'_, MetaResult<()>> {
        Box::pin(async move {
            self.client
                .query_one("SELECT 1", &[])
                .await
                .map_err(|error| {
                    classify_postgres_admin_error("postgres health query failed", error)
                })?;
            Ok(())
        })
    }

    fn provision_schema(&mut self) -> AdminFuture<'_, MetaResult<()>> {
        Box::pin(async move {
            let failed = |error| classify_postgres_admin_error("provision postgres schema", error);
            let tx = self.client.transaction().await.map_err(failed)?;
            tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SCHEMA_ADVISORY_LOCK])
                .await
                .map_err(failed)?;
            super::schema::ensure_studiofs_pg_schema(&tx).await?;
            tx.commit().await.map_err(failed)?;
            Ok(())
        })
    }

    fn reclaim_abandoned_init<'a>(
        &'a mut self,
        _name: &'a str,
    ) -> AdminFuture<'a, MetaResult<bool>> {
        // ponytail: PostgreSQL reclaim is out of the Redis adapter; its interrupted
        // init keeps the existing destroy/UUID-adoption recovery.
        Box::pin(async { Ok(false) })
    }

    fn volume_name_exists<'a>(&'a mut self, name: &'a str) -> AdminFuture<'a, MetaResult<bool>> {
        Box::pin(async move {
            let has_volumes_table = self
                .client
                .query_one("SELECT to_regclass('volumes') IS NOT NULL", &[])
                .await
                .map_err(|error| {
                    classify_postgres_admin_error("postgres schema probe failed", error)
                })?;
            let has_volumes_table: bool = has_volumes_table.try_get(0).map_err(|_| {
                MetaError::Storage("decode postgres schema probe failed".to_owned())
            })?;
            if !has_volumes_table {
                return Ok(false);
            }

            let row = self
                .client
                .query_opt("SELECT vol FROM volumes WHERE name = $1 LIMIT 1", &[&name])
                .await
                .map_err(|error| {
                    classify_postgres_admin_error("postgres volume lookup failed", error)
                })?;

            Ok(row.is_some())
        })
    }

    fn create_volume<'a>(
        &'a mut self,
        name: &'a str,
        uuid: &'a str,
        encryption_enabled: bool,
        identity: &'a VolumeIdentityProvisioning<'a>,
    ) -> AdminFuture<'a, MetaResult<i64>> {
        Box::pin(async move {
            let block_size_i32 =
                i32::try_from(identity.block_size).map_err(|_| integer_range("block size"))?;
            let active_key = &identity.active_key;
            let active_key_id_i32 = i32::try_from(active_key.key_id)
                .map_err(|_| integer_range("active encryption key id"))?;
            let encryption_format_version_i16 =
                i16::try_from(identity.encryption_format_version)
                    .map_err(|_| integer_range("encryption format version"))?;
            let failed = |error| classify_postgres_admin_error("create postgres volume", error);
            let tx = self.client.transaction().await.map_err(failed)?;

            // Serialize DDL across concurrent initializers to avoid sequence-name races.
            tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SCHEMA_ADVISORY_LOCK])
                .await
                .map_err(failed)?;

            super::schema::ensure_studiofs_pg_schema(&tx).await?;

            let row = tx
                .query_opt(
                    init_pg_volume_upsert_sql(),
                    &[
                        &name,
                        &uuid,
                        &block_size_i32,
                        &encryption_enabled,
                        &encryption_format_version_i16,
                        &active_key_id_i32,
                        &false,
                    ],
                )
                .await
                .map_err(failed)?
                .ok_or_else(|| MetaError::Storage("volume name or UUID already exists".into()))?;
            let volume_id: i64 = row
                .try_get(0)
                .map_err(|_| MetaError::Storage("decode created volume ID failed".to_owned()))?;

            tx.execute(
                init_pg_crypto_key_insert_sql(),
                &[
                    &volume_id,
                    &active_key_id_i32,
                    &active_key.algorithm,
                    &active_key.key_material,
                    &active_key.state,
                ],
            )
            .await
            .map_err(failed)?;

            tx.execute(init_pg_counter_seed_sql(), &[&volume_id])
                .await
                .map_err(failed)?;
            // Baseline policy only; provisioning never activates a feature.
            super::insert_initial_volume_protocol(&tx, volume_id, "studiofs init").await?;

            tx.commit().await.map_err(failed)?;
            Ok(volume_id)
        })
    }

    fn seed_initial_metadata_state<'a>(
        &'a mut self,
        volume_id: i64,
        checkpoint: &'a [u8],
        format_info: &'a [u8],
    ) -> AdminFuture<'a, MetaResult<()>> {
        Box::pin(async move {
            let metadata_format_version = i16::try_from(CURRENT_FORMAT_VERSION)
                .map_err(|_| integer_range("metadata format version"))?;
            let checkpoint_sha256 = Sha256::digest(checkpoint);
            let failed =
                |error| classify_postgres_admin_error("seed postgres metadata_state", error);
            let tx = self.client.transaction().await.map_err(failed)?;
            let session = PublicationSession::begin(&tx, volume_id).await?;
            tx.execute(
                r#"
                INSERT INTO metadata_state (
                    vol,
                    metadata_format_version,
                    version,
                    checkpoint_version,
                    snapshot,
                    checkpoint_sha256,
                    format_info,
                    checkpoint_publication_state,
                    checkpoint_generation
                )
                VALUES ($1, $2, $3, $3, $4, $5, $6, 'published', 1)
                ON CONFLICT (vol) DO NOTHING
                "#,
                &[
                    &volume_id,
                    &metadata_format_version,
                    &INITIAL_METADATA_STATE_VERSION,
                    &checkpoint,
                    &checkpoint_sha256.as_slice(),
                    &format_info,
                ],
            )
            .await
            .map_err(|error| {
                classify_postgres_admin_error("failed to seed metadata_state", error)
            })?;
            session.finish(&tx, volume_id).await?;
            tx.commit().await.map_err(failed)?;
            Ok(())
        })
    }

    fn set_initial_volume_settings<'a>(
        &'a mut self,
        volume_id: i64,
        compression: CompressionPolicy,
        trash_days: u32,
        client_id: &'a str,
        now_ms: i64,
    ) -> AdminFuture<'a, MetaResult<Option<VolumeSettings>>> {
        Box::pin(super::set_shared_initial_volume_settings(
            &mut self.client,
            volume_id,
            compression,
            trash_days,
            client_id,
            now_ms,
        ))
    }

    fn read_discovery_checkpoint<'a>(
        &'a mut self,
        name: &'a str,
    ) -> AdminFuture<'a, Result<BootstrapCheckpointDescriptor, SharedAdminError>> {
        Box::pin(async move {
            let failed = |operation: &'static str| {
                move |error: tokio_postgres::Error| operation_failure(operation, &error)
            };
            let tx = self
                .client
                .build_transaction()
                .isolation_level(IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await
                .map_err(failed("start discovery transaction"))?;
            super::PgMetaEngine::validate_mount_components(&tx).await?;
            let rows = tx
                .query(FETCH_REMOTE_VOLUME_ID_QUERY, &[&name])
                .await
                .map_err(failed("query discovery volume"))?;
            let row = match rows.as_slice() {
                [row] => row,
                [] => {
                    return Err(SharedAdminError::VolumeNameNotFound {
                        name: name.to_owned(),
                    });
                }
                _ => return Err(MetaError::Storage("ambiguous shared volume name".into()).into()),
            };
            let volume_id: i64 = row
                .try_get("vol")
                .map_err(failed("decode discovery volume"))?;
            let descriptor = super::read_compatible_checkpoint(&tx, volume_id).await?;
            super::validate_checkpoint_replay(&tx, &descriptor).await?;
            tx.commit()
                .await
                .map_err(failed("commit discovery transaction"))?;
            Ok(descriptor)
        })
    }

    fn read_volume_destroy_target<'a>(
        &'a mut self,
        volume_id: i64,
        uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<Option<DestroyTarget>>> {
        Box::pin(async move {
            let row = self.client.query_opt(
                "SELECT v.name, v.uuid, m.format_info FROM volumes v JOIN metadata_state m USING (vol) WHERE v.vol = $1",
                &[&volume_id],
            ).await.map_err(|e| classify_postgres_admin_error("read destroy target", e))?
                .ok_or(MetaError::NotFormatted)?;
            let remote: String = row.try_get(1).map_err(|_| changed_destroy_target())?;
            if remote != uuid {
                return Err(MetaError::UuidMismatch {
                    local: uuid.to_owned(),
                    remote,
                });
            }
            let bytes: Vec<u8> = row.try_get(2).map_err(|_| changed_destroy_target())?;
            if bytes.is_empty() {
                // The first shared format has not been published yet.
                return Ok(None);
            }
            let target = DestroyTarget::from_stored(bytes)?;
            let name: String = row.try_get(0).map_err(|_| changed_destroy_target())?;
            if target.format().name != name || target.format().uuid != uuid {
                return Err(changed_destroy_target());
            }
            Ok(Some(target))
        })
    }

    fn begin_volume_destroy<'a>(
        &'a mut self,
        volume_id: i64,
        target: &'a DestroyTarget,
    ) -> AdminFuture<'a, MetaResult<VolumeDestroyStart>> {
        Box::pin(async move {
            if self.destroy.is_some() {
                return Err(changed_destroy_target());
            }
            // The dedicated admin session owns both rows through payload cleanup.
            // Closing it on any error rolls back and releases the locks.
            let failed = |e| classify_postgres_admin_error("lock destroy target", e);
            self.client.batch_execute("BEGIN").await.map_err(failed)?;
            let format = target.format();
            self.client
                .query_opt(
                    "SELECT 1 FROM volumes v JOIN metadata_state m USING (vol)
                 WHERE v.vol = $1 AND v.name = $2 AND v.uuid = $3 AND m.format_info = $4
                 FOR UPDATE OF v, m NOWAIT",
                    &[
                        &volume_id,
                        &format.name,
                        &format.uuid,
                        &target.stored_bytes(),
                    ],
                )
                .await
                .map_err(failed)?
                .ok_or_else(changed_destroy_target)?;
            self.destroy = Some((volume_id, format.uuid.clone()));
            Ok(VolumeDestroyStart::OwnsPayload)
        })
    }

    fn delete_volume(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>> {
        Box::pin(async move {
            let (locked, uuid) = self.destroy.take().ok_or_else(changed_destroy_target)?;
            if locked != volume_id {
                return Err(changed_destroy_target());
            }
            let failed = |e| classify_postgres_admin_error("delete volume rows", e);
            let deleted = self
                .client
                .execute(
                    "DELETE FROM volumes WHERE vol = $1 AND uuid = $2",
                    &[&volume_id, &uuid],
                )
                .await
                .map_err(failed)?;
            if deleted != 1 {
                return Err(changed_destroy_target());
            }
            self.client.batch_execute("COMMIT").await.map_err(failed)?;
            Ok(deleted)
        })
    }

    fn export_volume(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, Result<SharedVolumeExport, SharedAdminError>> {
        Box::pin(export_volume(&mut self.client, volume_id))
    }

    fn restore_volume<'a>(
        &'a mut self,
        restore: SharedVolumeRestore<'a>,
    ) -> AdminFuture<'a, Result<i64, SharedAdminError>> {
        Box::pin(restore_volume(&mut self.client, restore))
    }

    fn schema_status(
        &mut self,
        repair_baseline: bool,
    ) -> AdminFuture<'_, MetaResult<SharedSchemaStatus>> {
        Box::pin(async move {
            let (recorded, pending) =
                migrations::registered_schema_status(&self.client, repair_baseline).await?;
            Ok(SharedSchemaStatus {
                action: migrations::schema_action(&pending),
                recorded: recorded
                    .into_iter()
                    .map(|row| SchemaComponentRecord {
                        component: row.component,
                        version: row.version,
                    })
                    .collect(),
                pending: pending.iter().map(ToString::to_string).collect(),
            })
        })
    }

    fn migrate_schema(
        &mut self,
        repair_baseline: bool,
    ) -> AdminFuture<'_, MetaResult<Vec<String>>> {
        Box::pin(async move {
            let applied =
                migrations::migrate_registered_schema(&mut self.client, repair_baseline).await?;
            Ok(applied.iter().map(ToString::to_string).collect())
        })
    }

    fn read_volume_head(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Option<SharedVolumeHead>>> {
        Box::pin(async move {
            let row = self
                .client
                .query_opt(
                    "SELECT m.metadata_format_version, m.version, COALESCE(v.uuid, '')                      FROM metadata_state m LEFT JOIN volumes v ON v.vol = m.vol WHERE m.vol=$1",
                    &[&volume_id],
                )
                .await
                .map_err(|error| migrations::pg_failure("read shared volume head", &error))?;
            row.map(|row| {
                let failed = |_| MetaError::Storage("decode shared volume head failed".to_owned());
                Ok(SharedVolumeHead {
                    format: row
                        .try_get::<_, Option<i16>>(0)
                        .map_err(failed)?
                        .and_then(|format| u16::try_from(format).ok()),
                    head_version: row.try_get(1).map_err(failed)?,
                    uuid: row.try_get(2).map_err(failed)?,
                })
            })
            .transpose()
        })
    }

    fn collect_cutover_shared_state(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<(VolumeProtocol, CutoverSharedState)>> {
        Box::pin(super::collect_cutover_shared_state(&self.client, volume_id))
    }

    fn read_client_sessions(
        &mut self,
        volume_id: i64,
    ) -> AdminFuture<'_, MetaResult<Vec<ClientSession>>> {
        Box::pin(super::read_client_sessions(&self.client, volume_id))
    }

    fn upgrade_shared_format5<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<()>> {
        Box::pin(super::upgrade_shared_format5(
            &mut self.client,
            volume_id,
            expected_uuid,
        ))
    }

    fn upgrade_shared_format6<'a>(
        &'a mut self,
        volume_id: i64,
        expected_uuid: &'a str,
    ) -> AdminFuture<'a, MetaResult<FormatInfo>> {
        Box::pin(super::upgrade_shared_format6(
            &mut self.client,
            volume_id,
            expected_uuid,
        ))
    }

    fn inspect_feature_cutover<'a>(
        &'a mut self,
        volume_id: i64,
        volume_uuid: &'a str,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move {
            verify_volume_uuid(&self.client, volume_id, volume_uuid).await?;
            super::inspect_cutover_dry_run(&self.client, volume_id, request, actor, local).await
        })
    }

    fn execute_feature_cutover<'a>(
        &'a mut self,
        volume_id: i64,
        volume_uuid: &'a str,
        expected_epoch: Option<u64>,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        actor_id: &'a str,
        local: &'a CutoverLocalState,
    ) -> AdminFuture<'a, MetaResult<CutoverDryRunReport>> {
        Box::pin(async move {
            // A volume id never changes its UUID or comes back after deletion
            // (BIGSERIAL), so checking before the cutover transaction is exact.
            verify_volume_uuid(&self.client, volume_id, volume_uuid).await?;
            super::execute_feature_cutover(
                &mut self.client,
                volume_id,
                expected_epoch,
                request,
                actor,
                actor_id,
                local,
            )
            .await
        })
    }

    fn remote_metadata_size(&mut self, volume_id: i64) -> AdminFuture<'_, MetaResult<u64>> {
        Box::pin(super::query_remote_metadata_size(&self.client, volume_id))
    }

    fn abort(mut self: Box<Self>) -> AdminFuture<'static, ()> {
        self.connection_task.0.abort();
        Box::pin(async move {
            let _ = (&mut self.connection_task.0).await;
        })
    }

    fn close(self: Box<Self>) -> AdminFuture<'static, MetaResult<()>> {
        let Self {
            client,
            mut connection_task,
            ..
        } = *self;
        drop(client);
        Box::pin(async move {
            match (&mut connection_task.0).await {
                Ok(result) => result,
                Err(error) if error.is_cancelled() => Ok(()),
                Err(_) => Err(MetaError::Storage(
                    "postgres connection task failed".to_owned(),
                )),
            }
        })
    }
}

async fn export_volume(
    client: &mut tokio_postgres::Client,
    volume_id: i64,
) -> Result<SharedVolumeExport, SharedAdminError> {
    Ok(export_inner(client, volume_id, None).await?.0)
}

async fn export_inner(
    client: &mut tokio_postgres::Client,
    volume_id: i64,
    permit: Option<&Protection>,
) -> Result<(SharedVolumeExport, Option<attachments::Pair>), SharedAdminError> {
    // Keep checkpoint, counters, and event rows on one MVCC snapshot.
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(|source| operation_failure("start dump snapshot transaction", &source))?;

    let row = transaction
        .query_opt(
            r#"
            SELECT
                v.name,
                v.uuid,
                v.block_size,
                ms.metadata_format_version,
                ms.version,
                ms.checkpoint_version,
                ms.snapshot,
                ms.checkpoint_sha256,
                ms.format_info,
                ms.checkpoint_publication_state,
                ms.checkpoint_generation
            FROM volumes v
            JOIN metadata_state ms ON ms.vol = v.vol
            WHERE v.vol = $1
                    "#,
            &[&volume_id],
        )
        .await
        .map_err(|source| operation_failure("query metadata_state", &source))?
        .ok_or(SharedAdminError::VolumeNotFound { volume: volume_id })?;
    let decode_state_row =
        |source: tokio_postgres::Error| operation_failure("decode metadata_state row", &source);
    let publication_state: String = row.try_get(9).map_err(decode_state_row)?;
    // Alternate serving encodings are coordinator caches; only the
    // published baseline slot is authoritative backup content.
    if publication_state != "published" {
        return Err(SharedAdminError::CheckpointNotPublished {
            volume: volume_id,
            state: publication_state,
        });
    }
    let volume = SharedVolumeRecord {
        volume_id,
        name: row.try_get(0).map_err(decode_state_row)?,
        uuid: row.try_get(1).map_err(decode_state_row)?,
        block_size: row.try_get(2).map_err(decode_state_row)?,
    };
    let state_checkpoint_version: i64 = row.try_get(5).map_err(decode_state_row)?;
    let volume_protocol = super::read_volume_protocol(&transaction, volume_id).await?;
    let schema_revisions = migrations::recorded_schema_revisions(&transaction).await?;

    let counter_rows = transaction
        .query(
            "SELECT name, value FROM counters WHERE vol = $1 ORDER BY name",
            &[&volume.volume_id],
        )
        .await
        .map_err(|source| operation_failure("query counters", &source))?;
    let counters = counter_rows
        .into_iter()
        .map(|row| {
            Ok(SharedCounterRecord {
                name: row.try_get(0)?,
                value: row.try_get(1)?,
            })
        })
        .collect::<Result<Vec<_>, tokio_postgres::Error>>()
        .map_err(|source| operation_failure("decode counter rows", &source))?;

    let event_rows = transaction
        .query(
            r#"
            SELECT batch_version, event_type, event_payload, client_id, client_timestamp
            FROM event_log
            WHERE vol = $1 AND batch_version > $2
            ORDER BY seq_id
                    "#,
            &[&volume.volume_id, &state_checkpoint_version],
        )
        .await
        .map_err(|source| operation_failure("query event_log", &source))?;
    let events = event_rows
        .into_iter()
        .map(|row| {
            Ok(SharedEventRecord {
                batch_version: row.try_get(0)?,
                event_type: row.try_get(1)?,
                event_payload: row.try_get(2)?,
                client_id: row.try_get(3)?,
                client_timestamp: row.try_get(4)?,
            })
        })
        .collect::<Result<Vec<_>, tokio_postgres::Error>>()
        .map_err(|source| operation_failure("decode event_log rows", &source))?;
    let snapshot_entries: i64 = transaction
        .query_one(
            "SELECT count(*) FROM snapshot_catalog WHERE vol = $1 AND lifecycle <> 'deleted'",
            &[&volume.volume_id],
        )
        .await
        .and_then(|row| row.try_get(0))
        .map_err(|source| operation_failure("count snapshot_catalog entries", &source))?;

    let state = SharedMetadataStateRecord {
        format_version: row.try_get(3).map_err(decode_state_row)?,
        head_version: row.try_get(4).map_err(decode_state_row)?,
        checkpoint_version: state_checkpoint_version,
        checkpoint: row.try_get(6).map_err(decode_state_row)?,
        checkpoint_sha256: row.try_get(7).map_err(decode_state_row)?,
        format_info: row.try_get(8).map_err(decode_state_row)?,
        publication_state,
        generation: row.try_get(10).map_err(decode_state_row)?,
    };
    let export = SharedVolumeExport {
        volume,
        state,
        volume_protocol,
        schema_revisions,
        counters,
        events,
        snapshot_entries: u64::try_from(snapshot_entries)
            .map_err(|_| MetaError::Storage("snapshot_catalog count is negative".to_owned()))?,
    };
    let extension = attachments::capture(&transaction, &export, permit).await?;
    transaction
        .commit()
        .await
        .map_err(|source| operation_failure("commit dump snapshot transaction", &source))?;
    Ok((export, extension))
}

fn restore_counter_sql(name: &str) -> &'static str {
    if ALLOCATOR_COUNTERS.contains(&name) {
        "INSERT INTO counters (vol, name, value) VALUES ($1, $2, $3)
         ON CONFLICT (vol, name) DO UPDATE SET value = GREATEST(counters.value, EXCLUDED.value)"
    } else {
        "INSERT INTO counters (vol, name, value) VALUES ($1, $2, $3)"
    }
}

async fn restore_volume(
    client: &mut tokio_postgres::Client,
    restore: SharedVolumeRestore<'_>,
) -> Result<i64, SharedAdminError> {
    restore_inner(client, restore, None).await
}

async fn restore_inner(
    client: &mut tokio_postgres::Client,
    restore: SharedVolumeRestore<'_>,
    extension: Option<(&attachments::Pair, &Protection)>,
) -> Result<i64, SharedAdminError> {
    let paired = extension
        .map(|(pair, _)| pair.verify(restore).map(|bytes| (pair, bytes)))
        .transpose()?;
    let format = restore.validated_format()?;
    restore.validate_allocators()?;
    // Short schema transaction: DDL table locks must not span the load.
    let schema_tx = client
        .transaction()
        .await
        .map_err(|source| operation_failure("start schema transaction", &source))?;
    migrations::ensure_registered_schema(&schema_tx).await?;
    schema_tx
        .commit()
        .await
        .map_err(|source| operation_failure("commit schema transaction", &source))?;
    let tx = client
        .transaction()
        .await
        .map_err(|source| operation_failure("start load transaction", &source))?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SCHEMA_ADVISORY_LOCK])
        .await
        .map_err(|source| operation_failure("acquire load advisory lock", &source))?;

    // The crypto key row and the volume's active key, as `init` writes them.
    let identity = validate_volume_crypto_provisioning(format.block_size, &format.encryption)
        .map_err(|error| MetaError::Storage(error.to_string()))?;
    let active_key = &identity.active_key;
    let active_key_id = i32::try_from(active_key.key_id)
        .map_err(|_| MetaError::Storage("active encryption key id is out of range".to_owned()))?;
    let encryption_format_version = i16::try_from(identity.encryption_format_version)
        .map_err(|_| MetaError::Storage("encryption format version is out of range".to_owned()))?;
    let row = tx
        .query_opt(
            init_pg_volume_upsert_sql(),
            &[
                &restore.name,
                &restore.uuid,
                &restore.block_size,
                &identity.encryption_enabled,
                &encryption_format_version,
                &active_key_id,
                &true,
            ],
        )
        .await
        .map_err(|source| operation_failure("upsert volume", &source))?
        .ok_or_else(|| {
            MetaError::Storage("restore conflicts with an existing volume registration".into())
        })?;
    let target_vol: i64 = row
        .try_get(0)
        .map_err(|source| operation_failure("decode upserted volume row", &source))?;
    tx.execute(
        init_pg_crypto_key_insert_sql(),
        &[
            &target_vol,
            &active_key_id,
            &active_key.algorithm,
            &active_key.key_material,
            &active_key.state,
        ],
    )
    .await
    .map_err(|source| operation_failure("insert volume crypto key", &source))?;
    // The insert keeps an existing row, so the volume must not end up pointing
    // at a same-ID key that differs from the dump's (for example a retired one).
    let stored = tx
        .query_one(
            "SELECT algorithm, key_material, state FROM volume_crypto_keys
             WHERE vol = $1 AND key_id = $2",
            &[&target_vol, &active_key_id],
        )
        .await
        .map_err(|source| operation_failure("read volume crypto key", &source))?;
    let stored_algorithm: &str = stored
        .try_get(0)
        .map_err(|source| operation_failure("decode volume crypto key", &source))?;
    let stored_material: &[u8] = stored
        .try_get(1)
        .map_err(|source| operation_failure("decode volume crypto key", &source))?;
    let stored_state: &str = stored
        .try_get(2)
        .map_err(|source| operation_failure("decode volume crypto key", &source))?;
    if stored_algorithm != active_key.algorithm
        || stored_material != active_key.key_material
        || stored_state != active_key.state
    {
        return Err(SharedAdminError::RestoreCryptoKeyConflict {
            key_id: active_key.key_id,
        });
    }
    // Fence new FK-backed accounting rows until the replacement commits.
    tx.query_one(
        "SELECT vol FROM volumes WHERE vol = $1 FOR UPDATE",
        &[&target_vol],
    )
    .await
    .map_err(|source| operation_failure("lock load target volume", &source))?;
    let previous_state = tx
        .query_opt(
            "SELECT metadata_format_version FROM metadata_state WHERE vol = $1 FOR UPDATE",
            &[&target_vol],
        )
        .await
        .map_err(|source| operation_failure("lock load target format", &source))?;
    if (paired.is_some() && previous_state.is_some())
        || attachments::present(&tx, target_vol).await?
    {
        return Err(attachments::refused());
    }
    let protocol = restore.volume_protocol;
    if let Some(row) = &previous_state {
        let format = row
            .try_get(0)
            .map_err(|source| operation_failure("decode load target format", &source))?;
        crate::check_pg_volume_format(format)?;
        let target = super::read_volume_protocol(&tx, target_vol).await?;
        if target.requirements != protocol.requirements
            || target.write_requirement != protocol.write_requirement
        {
            return Err(SharedAdminError::RestorePolicyConflict);
        }
    }
    let state = restore.state;
    let format_info_bytes = rebind_shared_volume_id(state.format_info, target_vol, None)?;

    for (kind, tables) in [
        (RestoreTargetStateKind::SnapshotV2, &SNAPSHOT_V2_TABLES[..]),
        (RestoreTargetStateKind::Accounting, &ACCOUNTING_TABLES[..]),
        (
            RestoreTargetStateKind::TrashAuthority,
            &TRASH_AUTHORITY_TABLES[..],
        ),
    ] {
        let populated = tables_with_volume_rows(&tx, target_vol, tables).await?;
        if !populated.is_empty() {
            return Err(SharedAdminError::RestoreTargetHasState {
                kind,
                tables: populated,
            });
        }
    }

    // Preserve the more specific state refusals above. A UUID match alone
    // never authorizes a rename or a change of block size or encryption.
    let registration_matches: bool = row
        .try_get("registration_matches")
        .map_err(|source| operation_failure("decode volume registration", &source))?;
    if !registration_matches {
        return Err(MetaError::Storage(
            "restore conflicts with the registered volume identity".into(),
        )
        .into());
    }
    if previous_state.is_none() {
        super::insert_restored_volume_protocol(&tx, target_vol, protocol, "studiofs load").await?;
    } else {
        super::fence_maintenance(&tx, target_vol).await?;
    }
    let write_requirement = protocol.write_requirement as i16;
    let mut session = PublicationSession::begin(&tx, target_vol).await?;
    // The volume row lock blocks new FK-backed rows, so the guarded
    // snapshot and accounting tables stay empty until commit.
    // The target may have issued more IDs since this dump was taken. Keep
    // both high-water marks, even when restoring an initial empty volume.
    tx.execute(
        "DELETE FROM counters WHERE vol = $1 AND name NOT IN ($2, $3)",
        &[&target_vol, &ALLOCATOR_COUNTERS[0], &ALLOCATOR_COUNTERS[1]],
    )
    .await
    .map_err(|source| operation_failure("clear counters", &source))?;
    tx.execute("DELETE FROM event_log WHERE vol = $1", &[&target_vol])
        .await
        .map_err(|source| operation_failure("clear event log", &source))?;
    tx.execute("DELETE FROM metadata_state WHERE vol = $1", &[&target_vol])
        .await
        .map_err(|source| operation_failure("clear metadata_state", &source))?;
    tx.execute(
        "INSERT INTO metadata_state (vol, metadata_format_version, version, checkpoint_version, snapshot, checkpoint_sha256, format_info, checkpoint_publication_state, checkpoint_generation, write_requirement, event_log_prune_floor) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $4)",
        &[
            &target_vol,
            &state.format_version,
            &state.head_version,
            &state.checkpoint_version,
            &state.checkpoint,
            &state.checkpoint_sha256,
            &format_info_bytes,
            &state.publication_state,
            &state.generation,
            &write_requirement,
        ],
    )
    .await
    .map_err(|source| operation_failure("insert metadata_state", &source))?;

    // A previously interrupted initialization can leave a policy without
    // a metadata_state row. Verify that the inserted state uses that policy
    // only when the backup requires the same capabilities.
    if previous_state.is_none()
        && super::read_volume_protocol(&tx, target_vol)
            .await?
            .requirements
            != protocol.requirements
    {
        return Err(SharedAdminError::RestorePolicyConflict);
    }

    for counter in restore.rows.counters() {
        tx.execute(
            restore_counter_sql(counter.name),
            &[&target_vol, &counter.name, &counter.value],
        )
        .await
        .map_err(|source| {
            operation_failure(format!("insert counter '{}'", counter.name), &source)
        })?;
    }

    let mut renewed_at = Instant::now();
    for event in restore.rows.events() {
        // The restore owns the uncommitted lease row until commit, so it
        // renews well inside the lease instead of once per event.
        if renewed_at.elapsed() >= restore.lease_renew_interval {
            session.renew(&tx, target_vol).await?;
            renewed_at = Instant::now();
        }
        tx.execute(
            r#"
            INSERT INTO event_log (vol, batch_version, event_type, event_payload, client_id, client_timestamp)
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
            &[
                &target_vol,
                &event.batch_version,
                &event.event_type,
                &event.event_payload,
                &event.client_id,
                &event.client_timestamp,
            ],
        )
        .await
        .map_err(|source| {
            operation_failure(
                format!(
                    "insert event_log row for vol={target_vol} batch_version={} event_type={}",
                    event.batch_version, event.event_type
                ),
                &source,
            )
        })?;
    }

    let mut events = restore.rows.events().map(|event: SharedEventView<'_>| {
        (event.batch_version, event.event_type, event.event_payload)
    });
    super::seed_retained_authority(
        &tx,
        target_vol,
        state.checkpoint,
        state.checkpoint_version,
        &mut events,
    )
    .await?;

    if let Some((pair, image)) = paired {
        pair.install(&tx, target_vol, &image).await?;
    }
    session.finish(&tx, target_vol).await?;
    tx.commit()
        .await
        .map_err(|source| operation_failure("commit load transaction", &source))?;

    Ok(target_vol)
}

/// Returns the tables that hold at least one row for `vol`, in input order.
async fn tables_with_volume_rows(
    tx: &tokio_postgres::Transaction<'_>,
    vol: i64,
    tables: &[&'static str],
) -> Result<Vec<&'static str>, SharedAdminError> {
    // Table names are compile-time constants, never user input.
    let probes = tables
        .iter()
        .map(|table| format!("EXISTS (SELECT 1 FROM {table} WHERE vol = $1)"))
        .collect::<Vec<_>>()
        .join(", ");
    let row = tx
        .query_one(&format!("SELECT {probes}"), &[&vol])
        .await
        .map_err(|source| {
            operation_failure(
                format!("check load target rows in {}", tables.join(", ")),
                &source,
            )
        })?;
    let mut populated = Vec::new();
    for (index, table) in tables.iter().enumerate() {
        let has_rows: bool = row.try_get(index).map_err(|source| {
            operation_failure(format!("decode load target row check for {table}"), &source)
        })?;
        if has_rows {
            populated.push(*table);
        }
    }
    Ok(populated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_rebinds_persisted_postgres_volume_id() {
        let mut format_info = crate::FormatInfo::new(
            "test".to_string(),
            "test-uuid".to_string(),
            crate::FormatInfoDataStore {
                endpoint: "http://localhost:9000".to_string(),
                bucket: "test-bucket".to_string(),
                access_key: "test".to_string(),
                secret_key: "test".to_string(),
                region: "us-east-1".to_string(),
            },
            4,
        )
        .unwrap();
        format_info.metadata.backend = crate::MetadataBackend::Postgres;
        format_info.metadata.postgres = Some(crate::PostgresConfig {
            url: "postgres://localhost".to_string(),
            volume_id: 7,
        });
        let bytes = serde_json::to_vec(&format_info).unwrap();

        let rebound = rebind_shared_volume_id(&bytes, 42, None).unwrap();
        let rebound = crate::decode_format_info(&rebound).unwrap();

        assert_eq!(rebound.metadata.postgres.unwrap().volume_id, 42);
    }

    #[test]
    fn discover_volume_query_requires_metadata_state() {
        assert!(FETCH_REMOTE_VOLUME_ID_QUERY.contains("INNER JOIN metadata_state"));
        assert!(FETCH_REMOTE_VOLUME_ID_QUERY.contains("ms.vol = v.vol"));
    }

    #[test]
    fn recovery_replacement_preserves_both_allocator_high_water_marks() {
        for name in [
            super::super::PG_NEXT_CLIENT_SLOT_COUNTER,
            super::super::PG_NEXT_ALLOCATOR_NAMESPACE_COUNTER,
        ] {
            assert!(restore_counter_sql(name).contains("GREATEST(counters.value, EXCLUDED.value)"));
        }
        assert!(!restore_counter_sql("used_space").contains("ON CONFLICT"));
    }

    #[test]
    fn recovery_registration_refuses_ambiguous_names_and_identity_changes() {
        assert!(FETCH_REMOTE_VOLUME_ID_QUERY.contains("LIMIT 2"));
        let sql = init_pg_volume_upsert_sql();
        assert!(sql.contains("NOT EXISTS"));
        assert!(!sql.contains("SET name = EXCLUDED.name"));
        // Leave the FK-blocking lock to the explicit FOR UPDATE. Return the
        // identity result so the existing accounting rejection retains priority.
        assert!(!sql.contains("SET uuid ="));
        assert!(sql.contains("WHERE $7"));
        assert!(sql.contains("RETURNING vol, name = $1 AND block_size = $3"));
    }

    #[test]
    fn volume_upsert_sql_parameterizes_encryption_enabled() {
        let sql = init_pg_volume_upsert_sql();
        assert!(sql.contains("SELECT $1, $2, $3, $4, $5, $6"));
        assert!(!sql.contains("VALUES ($1, $2, $3, TRUE, $4, $5)"));
    }

    #[test]
    fn crypto_key_insert_sql_never_overwrites_existing_key_material() {
        let sql = init_pg_crypto_key_insert_sql();
        assert!(sql.contains("ON CONFLICT (vol, key_id) DO NOTHING"));
        assert!(!sql.contains("key_material = EXCLUDED.key_material"));
    }

    #[test]
    fn init_fresh_pg_volume_does_not_seed_legacy_inode_counter() {
        let sql = init_pg_counter_seed_sql();
        assert!(!sql.contains("'next_inode'"));
        assert!(sql.contains("'nextObjectId'"));
    }

    #[test]
    fn init_seeds_empty_pg_head_at_zero() {
        assert_eq!(INITIAL_METADATA_STATE_VERSION, 0);
    }

    #[test]
    fn restore_guards_cover_every_dump_unreproducible_table() {
        assert!(ACCOUNTING_TABLES.contains(&"snapshot_payload_gc_candidates"));
        assert!(SNAPSHOT_V2_TABLES.contains(&"snapshot_catalog"));
        assert!(TRASH_AUTHORITY_TABLES.contains(&"trash_publication_receipts"));
    }
}

#[cfg(test)]
#[path = "admin/byos_tests.rs"]
mod byos_tests;
