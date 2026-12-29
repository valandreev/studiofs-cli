//! Redis implementation of the Snapshot v2 job, catalog, and source ports, and of
//! the detached [`RemoteSnapshotBackend`] handle.
//!
//! [`RedisSnapshotBackend`] binds one volume of a [`RedisEventLogAdapter`]. The
//! job, catalog, and source ports are asynchronous and call the wire functions
//! in the parent module directly. The detached handle's methods are synchronous,
//! so they run on the same scoped-thread bridge as the upload ledger.
//!
//! Source reconstruction reuses the existing readers: the baseline bytes come
//! from the pinned checkpoint generation (`download_generation`), the event range
//! from `read_event_page`, and the local apply from `RemoteApplyCoordinator`,
//! exactly as the PostgreSQL reader does. Cleanup and mount leases are in
//! `snapshot_leases.rs`, and policies are in `snapshot_policy.rs`.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use sha2::{Digest, Sha256};

use crate::engine::{CheckpointEncoding, MetaError, MetaFormat, MetaInodes, MetaResult};
use crate::redb_engine::RedbMetaEngine;
use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::lifecycle::snapshot_policy::{
    RemoteSnapshotBackend, parse_snapshot_creation_state, parse_snapshot_lifecycle,
    parse_snapshot_origin, parse_snapshot_retention, validate_snapshot_lease_duration_ms,
};
use crate::shared_metadata::replication::remote_apply::{
    OverlayConflictSets, RemoteApplyCoordinator, RemoteReplayApplyContext,
};
use crate::shared_metadata::types::{RemoteCallContext, ReplayPageRequest, ReplayedEventRow};
use crate::snapshot::{
    ServingCheckpoint, SnapshotArtifactDescriptor, SnapshotCatalogEntry, SnapshotCreationJob,
    SnapshotCreationLease, SnapshotCreationState, SnapshotCut, SnapshotId, SnapshotLifecycle,
    SnapshotOrigin, SnapshotRetention, SnapshotSha256, SnapshotVolumeContext,
    SnapshotVolumeIdentityHint,
};
use crate::snapshot_ports::{
    SnapshotClaimOrFollow, SnapshotFailure, SnapshotJobClaim, SnapshotJobStore,
    SnapshotPayloadProof, SnapshotPortError, SnapshotPortFuture, SnapshotReconstruction,
    SnapshotRetry, SnapshotSourceDescriptor, SnapshotSourceReader, SnapshotWorkerId,
};
use tokio_util::sync::CancellationToken;

use super::{
    ArtifactRecord, CaptureOutcome, CatalogRows, ClaimOutcome, MAX_SNAPSHOT_LEASE, OP_CAPTURE,
    OP_CLAIM, OP_DELETE, OP_PUBLISH, OP_READ, OP_RELEASE, OP_RENEW, OP_RETRY, ProofRow,
    SnapOutcome, SourceRecord, capture_snapshot, claim_job, delete_snapshot, fail_job,
    publish_ready, put_proofs, read_catalog, read_catalog_page, read_source_record, release_job,
    renew_job, retry_wait_job, server_time_ms,
};
use crate::redis_engine::checkpoint::download_generation;
use crate::redis_engine::keyspace::VolumeKeys;
use crate::redis_engine::replay::read_event_page;
use crate::redis_engine::settings::{integrity, storage};
use crate::redis_engine::shared_adapter::RedisEventLogAdapter;
use crate::redis_engine::upload_ledger::run_sync;

/// Snapshot identity candidates tried per capture before giving up (mirrors PostgreSQL).
const SNAPSHOT_ID_ATTEMPTS: u64 = 8;
/// Bound on one snapshot call; the transport enforces its own deadlines.
const SNAPSHOT_CALL_TIMEOUT: Duration = Duration::from_secs(60);
/// Replay batches and bytes per source-reconstruction page.
const REPLAY_PAGE_BATCHES: usize = 64;
const REPLAY_PAGE_BYTES: usize = 8 * 1024 * 1024;

const OP_CONTEXT: &str = "validate_snapshot_volume_context";
const OP_SOURCE: &str = "snapshot_source";

/// Redis Snapshot v2 backend bound to one volume of a [`RedisEventLogAdapter`].
///
/// Construct with [`RedisSnapshotBackend::new`]. The CLI wiring that selects this
/// backend lives in the CLI adapter.
pub struct RedisSnapshotBackend {
    adapter: Arc<RedisEventLogAdapter>,
    volume_id: i64,
}

impl RedisSnapshotBackend {
    /// Binds Snapshot v2 operations to `volume_id` on `adapter`.
    #[must_use]
    pub const fn new(adapter: Arc<RedisEventLogAdapter>, volume_id: i64) -> Self {
        Self { adapter, volume_id }
    }

    /// The volume this handle operates on.
    #[must_use]
    pub const fn volume_id(&self) -> i64 {
        self.volume_id
    }

    pub(crate) fn keys(&self) -> SharedMetadataResult<VolumeKeys> {
        self.adapter.volume_keys(self.volume_id)
    }

    pub(crate) fn transport(&self) -> &dyn crate::redis_engine::transport::RedisCommandTransport {
        self.adapter.transport()
    }

    /// Reads the verified identity of the volume from `meta`, refusing when it is not active.
    pub(crate) async fn volume_context(
        &self,
        keys: &VolumeKeys,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<SnapshotVolumeContext> {
        let mut cmd = redis::cmd("HMGET");
        cmd.arg(keys.meta.as_str())
            .arg("state")
            .arg("name")
            .arg("uuid");
        let value =
            crate::redis_engine::settings::query(self.transport(), &cmd, OP_CONTEXT, ctx).await?;
        let redis::Value::Array(parts) = value else {
            return Err(storage(OP_CONTEXT, "volume identity is unavailable"));
        };
        let text = |index: usize| {
            parts
                .get(index)
                .and_then(crate::redis_engine::lua_library::text_of)
        };
        if text(0).as_deref() != Some("active") {
            return Err(storage(OP_CONTEXT, "snapshot volume is not active"));
        }
        let (Some(name), Some(uuid)) = (text(1), text(2)) else {
            return Err(storage(OP_CONTEXT, "snapshot volume identity is missing"));
        };
        SnapshotVolumeContext::new(self.volume_id, name, uuid)
            .map_err(|_| storage(OP_CONTEXT, "snapshot volume identity is invalid"))
    }
}

// ---------------------------------------------------------------------------
// Conversions between wire records and domain types
// ---------------------------------------------------------------------------

fn record_int(text: &str, operation: &'static str) -> SharedMetadataResult<i64> {
    text.parse::<i64>()
        .map_err(|_| storage(operation, "snapshot record integer is malformed"))
}

fn record_u64(text: &str, operation: &'static str) -> SharedMetadataResult<u64> {
    text.parse::<u64>()
        .map_err(|_| storage(operation, "snapshot record integer is malformed"))
}

fn millis_to_utc(millis: i64, operation: &'static str) -> SharedMetadataResult<Timestamp> {
    Timestamp::from_millisecond(millis)
        .map_err(|_| storage(operation, "snapshot timestamp is out of range"))
}

fn meta_storage(operation: &'static str, error: MetaError) -> SharedMetadataError {
    storage(operation, &error.to_string())
}

pub(super) fn parse_digest(
    hex: &str,
    operation: &'static str,
) -> SharedMetadataResult<SnapshotSha256> {
    // Check ASCII hex before byte-slicing: a multibyte string would panic on slice.
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(integrity(operation, "snapshot digest is malformed"));
    }
    let mut bytes = [0u8; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16)
            .map_err(|_| integrity(operation, "snapshot digest is malformed"))?;
    }
    Ok(SnapshotSha256::from_bytes(bytes))
}

/// Builds the domain catalog projection from one consistent set of records.
pub(super) fn catalog_entry(
    volume: &SnapshotVolumeContext,
    snapshot_id: &str,
    rows: &CatalogRows,
) -> SharedMetadataResult<SnapshotCatalogEntry> {
    let record = &rows.catalog;
    let snapshot_id = SnapshotId::parse(snapshot_id)
        .map_err(|_| storage(OP_READ, "snapshot identity is malformed"))?;
    let origin = parse_snapshot_origin(&record.origin).map_err(|e| meta_storage(OP_READ, e))?;
    let cut = SnapshotCut::new(
        volume.volume_id,
        record_int(&record.cut, OP_READ)?,
        millis_to_utc(record_int(&record.captured_ms, OP_READ)?, OP_READ)?,
    )
    .map_err(|_| storage(OP_READ, "snapshot cut is invalid"))?;
    let lifecycle =
        parse_snapshot_lifecycle(&record.lifecycle).map_err(|e| meta_storage(OP_READ, e))?;
    let retention_secs = record
        .retention_secs
        .as_deref()
        .map(|text| record_int(text, OP_READ))
        .transpose()?;
    let retention =
        parse_snapshot_retention(origin, retention_secs).map_err(|e| meta_storage(OP_READ, e))?;
    let job = rows
        .job
        .as_ref()
        .ok_or_else(|| storage(OP_READ, "snapshot creation job is missing"))?;
    let creation_state =
        parse_snapshot_creation_state(&job.state).map_err(|e| meta_storage(OP_READ, e))?;
    let ready_at = record
        .ready_ms
        .as_deref()
        .map(|text| millis_to_utc(record_int(text, OP_READ)?, OP_READ))
        .transpose()?;
    let expires_at = record
        .expires_ms
        .as_deref()
        .map(|text| millis_to_utc(record_int(text, OP_READ)?, OP_READ))
        .transpose()?;
    let artifact = rows
        .artifact
        .as_ref()
        .map(|art| artifact_descriptor(art, cut))
        .transpose()?;
    let failure = record
        .failure_msg
        .clone()
        .or_else(|| job.failure_msg.clone());
    Ok(SnapshotCatalogEntry {
        snapshot_id,
        volume: volume.clone(),
        origin,
        cut,
        lifecycle,
        creation_state,
        retention,
        ready_at,
        expires_at,
        artifact,
        failure,
    })
}

fn artifact_descriptor(
    art: &ArtifactRecord,
    cut: SnapshotCut,
) -> SharedMetadataResult<SnapshotArtifactDescriptor> {
    if record_int(&art.cut, OP_READ)? != cut.cut_version() {
        return Err(storage(OP_READ, "artifact cut does not match the catalog"));
    }
    SnapshotArtifactDescriptor::new(
        art.object_key.clone(),
        u16::try_from(record_u64(&art.format_version, OP_READ)?)
            .map_err(|_| storage(OP_READ, "artifact format is out of range"))?,
        u16::try_from(record_u64(&art.schema_version, OP_READ)?)
            .map_err(|_| storage(OP_READ, "artifact schema is out of range"))?,
        parse_digest(&art.sha256, OP_READ)?,
        record_u64(&art.byte_length, OP_READ)?,
        cut,
        millis_to_utc(record_int(&art.verified_ms, OP_READ)?, OP_READ)?,
    )
    .map_err(|_| storage(OP_READ, "snapshot artifact is invalid"))
}

fn creation_job(
    snapshot_id: &SnapshotId,
    rows: &CatalogRows,
) -> SharedMetadataResult<SnapshotCreationJob> {
    let job = rows
        .job
        .as_ref()
        .ok_or_else(|| storage(OP_READ, "snapshot creation job is missing"))?;
    let owner = (!job.owner.is_empty()).then(|| job.owner.clone());
    let expires = record_int(&job.expires_ms, OP_READ)?;
    Ok(SnapshotCreationJob {
        snapshot_id: snapshot_id.clone(),
        state: parse_snapshot_creation_state(&job.state).map_err(|e| meta_storage(OP_READ, e))?,
        retry_count: u32::try_from(record_u64(&job.retry_count, OP_READ)?)
            .map_err(|_| storage(OP_READ, "retry count is out of range"))?,
        lease_expires_at: match owner {
            Some(_) => Some(millis_to_utc(expires, OP_READ)?),
            None => None,
        },
        owner,
        fencing_token: record_int(&job.token, OP_READ)?,
        next_retry_at: job
            .next_retry_ms
            .as_deref()
            .map(|text| millis_to_utc(record_int(text, OP_READ)?, OP_READ))
            .transpose()?,
        failure: job.failure_msg.clone(),
    })
}

fn artifact_record(descriptor: &SnapshotArtifactDescriptor) -> ArtifactRecord {
    ArtifactRecord {
        object_key: descriptor.object_key.clone(),
        format_version: descriptor.format_version.to_string(),
        schema_version: descriptor.schema_version.to_string(),
        sha256: descriptor.sha256.to_hex(),
        byte_length: descriptor.byte_length.to_string(),
        cut: descriptor.cut.cut_version().to_string(),
        verified_ms: super::super::unix_millis(descriptor.verified_at).to_string(),
    }
}

/// Maps a shared error onto the redacted Snapshot v2 port seam.
fn port_error(operation: &'static str, error: SharedMetadataError) -> SnapshotPortError {
    match error {
        SharedMetadataError::NotFound { .. } => {
            SnapshotPortError::permanent("snapshot_not_found", "snapshot record does not exist")
        }
        other => SnapshotPortError::from_backend(operation, &other.to_string()),
    }
}

/// Maps a domain refusal code onto the port seam.
fn refused_port(code: &str) -> SnapshotPortError {
    match code {
        "SNAP_NOT_HELD" => {
            SnapshotPortError::permanent("stale_lease", "snapshot lease is no longer owned")
        }
        "SNAPSHOT_NOT_FOUND" => {
            SnapshotPortError::permanent("snapshot_not_found", "snapshot job does not exist")
        }
        "SNAPSHOT_STATE" => SnapshotPortError::permanent(
            "snapshot_state_conflict",
            "snapshot lifecycle does not allow this operation",
        ),
        "SNAPSHOT_NO_CHECKPOINT" => SnapshotPortError::permanent(
            "snapshot_checkpoint_missing",
            "published checkpoint is missing",
        ),
        "SNAPSHOT_ID_TAKEN" => {
            SnapshotPortError::permanent("snapshot_id_taken", "snapshot identity is already taken")
        }
        _ => SnapshotPortError::permanent("snapshot_refused", "snapshot operation was refused"),
    }
}

/// Maps a domain refusal code onto the shared error seen by synchronous callers.
fn refused_storage(operation: &'static str, code: &str) -> SharedMetadataError {
    let detail = match code {
        "SNAPSHOT_NOT_FOUND" => "snapshot job not found",
        "SNAPSHOT_NO_CHECKPOINT" => "published checkpoint is missing",
        "SNAPSHOT_ID_TAKEN" => "snapshot ID is taken",
        "SNAP_NOT_HELD" => "snapshot lease is no longer owned",
        "SNAPSHOT_STATE" => "snapshot lifecycle does not allow this operation",
        _ => "snapshot operation was refused",
    };
    storage(operation, detail)
}

fn lease_ms(lease_for: Duration) -> Result<Duration, SnapshotPortError> {
    validate_snapshot_lease_duration_ms(lease_for)?;
    Ok(lease_for.min(MAX_SNAPSHOT_LEASE))
}

pub(crate) fn call_context() -> RemoteCallContext {
    RemoteCallContext::with_timeout(SNAPSHOT_CALL_TIMEOUT, CancellationToken::new())
}

impl RedisSnapshotBackend {
    /// Builds the claim value from a fresh job read, after a successful claim.
    async fn claimed(
        &self,
        keys: &VolumeKeys,
        worker: &SnapshotWorkerId,
        snapshot_id: &str,
        fencing_token: i64,
        expires_ms: i64,
        ctx: &RemoteCallContext,
    ) -> Result<SnapshotJobClaim, SnapshotPortError> {
        let rows = match read_catalog(self.transport(), keys, snapshot_id, ctx)
            .await
            .map_err(|e| port_error(OP_CLAIM, e))?
        {
            SnapOutcome::Done(rows) => rows,
            SnapOutcome::Refused(code) => return Err(refused_port(&code)),
        };
        let id = SnapshotId::parse(snapshot_id).map_err(|_| {
            SnapshotPortError::permanent("invalid_snapshot", "snapshot identity is malformed")
        })?;
        let job = creation_job(&id, &rows).map_err(|e| port_error(OP_CLAIM, e))?;
        Ok(SnapshotJobClaim {
            job,
            lease: SnapshotCreationLease {
                owner: worker.as_str().to_owned(),
                expires_at: millis_to_utc(expires_ms, OP_CLAIM)
                    .map_err(|e| port_error(OP_CLAIM, e))?,
                fencing_token,
            },
        })
    }

    pub(crate) async fn read_entry(
        &self,
        keys: &VolumeKeys,
        snapshot_id: &SnapshotId,
        ctx: &RemoteCallContext,
    ) -> Result<SnapshotCatalogEntry, SnapshotPortError> {
        let volume = self
            .volume_context(keys, ctx)
            .await
            .map_err(|e| port_error(OP_READ, e))?;
        match read_catalog(self.transport(), keys, snapshot_id.as_str(), ctx)
            .await
            .map_err(|e| port_error(OP_READ, e))?
        {
            SnapOutcome::Done(rows) => catalog_entry(&volume, snapshot_id.as_str(), &rows)
                .map_err(|e| port_error(OP_READ, e)),
            SnapOutcome::Refused(code) => Err(refused_port(&code)),
        }
    }
}

impl SnapshotJobStore for RedisSnapshotBackend {
    fn claim_next<'a>(
        &'a self,
        worker: &'a SnapshotWorkerId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, Option<SnapshotJobClaim>> {
        Box::pin(async move {
            let lease = lease_ms(lease_for)?;
            let keys = self.keys().map_err(|e| port_error(OP_CLAIM, e))?;
            let ctx = call_context();
            let outcome = claim_job(self.transport(), &keys, "", worker.as_str(), lease, &ctx)
                .await
                .map_err(|e| port_error(OP_CLAIM, e))?;
            match outcome {
                SnapOutcome::Refused(code) => Err(refused_port(&code)),
                SnapOutcome::Done(ClaimOutcome::Idle | ClaimOutcome::Follow) => Ok(None),
                SnapOutcome::Done(ClaimOutcome::Claimed {
                    snapshot_id,
                    fencing_token,
                    expires_ms,
                }) => {
                    let claim = self
                        .claimed(&keys, worker, &snapshot_id, fencing_token, expires_ms, &ctx)
                        .await?;
                    Ok(Some(claim))
                }
            }
        })
    }

    fn claim_id_or_follow<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
        worker: &'a SnapshotWorkerId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotClaimOrFollow> {
        Box::pin(async move {
            let lease = lease_ms(lease_for)?;
            let keys = self.keys().map_err(|e| port_error(OP_CLAIM, e))?;
            let ctx = call_context();
            let outcome = claim_job(
                self.transport(),
                &keys,
                snapshot_id.as_str(),
                worker.as_str(),
                lease,
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_CLAIM, e))?;
            match outcome {
                SnapOutcome::Refused(code) => Err(refused_port(&code)),
                SnapOutcome::Done(ClaimOutcome::Claimed {
                    snapshot_id: claimed_id,
                    fencing_token,
                    expires_ms,
                }) => {
                    let claim = self
                        .claimed(&keys, worker, &claimed_id, fencing_token, expires_ms, &ctx)
                        .await?;
                    Ok(SnapshotClaimOrFollow::Claimed(claim))
                }
                SnapOutcome::Done(ClaimOutcome::Idle | ClaimOutcome::Follow) => Ok(
                    SnapshotClaimOrFollow::Follow(self.read_entry(&keys, snapshot_id, &ctx).await?),
                ),
            }
        })
    }

    fn renew_lease<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotCreationLease> {
        Box::pin(async move {
            let lease = lease_ms(lease_for)?;
            let keys = self.keys().map_err(|e| port_error(OP_RENEW, e))?;
            let ctx = call_context();
            let outcome = renew_job(
                self.transport(),
                &keys,
                claim.job.snapshot_id.as_str(),
                &claim.lease.owner,
                claim.lease.fencing_token,
                lease,
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_RENEW, e))?;
            match outcome {
                SnapOutcome::Refused(code) => Err(refused_port(&code)),
                SnapOutcome::Done(expires_ms) => Ok(SnapshotCreationLease {
                    owner: claim.lease.owner.clone(),
                    expires_at: millis_to_utc(expires_ms, OP_RENEW)
                        .map_err(|e| port_error(OP_RENEW, e))?,
                    fencing_token: claim.lease.fencing_token,
                }),
            }
        })
    }

    fn release_lease<'a>(&'a self, claim: &'a SnapshotJobClaim) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_RELEASE, e))?;
            let ctx = call_context();
            match release_job(
                self.transport(),
                &keys,
                claim.job.snapshot_id.as_str(),
                &claim.lease.owner,
                claim.lease.fencing_token,
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_RELEASE, e))?
            {
                SnapOutcome::Done(()) => Ok(()),
                SnapOutcome::Refused(code) => Err(refused_port(&code)),
            }
        })
    }

    fn mark_retry_wait<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        retry: SnapshotRetry,
    ) -> SnapshotPortFuture<'a, SnapshotCreationJob> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_RETRY, e))?;
            let ctx = call_context();
            let next_retry_ms = u64::try_from(super::super::unix_millis(retry.next_retry_at))
                .map_err(|_| {
                    SnapshotPortError::permanent("invalid_retry", "retry deadline is out of range")
                })?;
            let outcome = retry_wait_job(
                self.transport(),
                &keys,
                claim.job.snapshot_id.as_str(),
                &claim.lease.owner,
                claim.lease.fencing_token,
                retry.retry_count,
                next_retry_ms,
                ("snapshot_retry", retry.message.as_str()),
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_RETRY, e))?;
            if let SnapOutcome::Refused(code) = outcome {
                return Err(refused_port(&code));
            }
            let rows = match read_catalog(
                self.transport(),
                &keys,
                claim.job.snapshot_id.as_str(),
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_RETRY, e))?
            {
                SnapOutcome::Done(rows) => rows,
                SnapOutcome::Refused(code) => return Err(refused_port(&code)),
            };
            creation_job(&claim.job.snapshot_id, &rows).map_err(|e| port_error(OP_RETRY, e))
        })
    }

    fn mark_failed<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        failure: SnapshotFailure,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_CLAIM, e))?;
            let ctx = call_context();
            let outcome = fail_job(
                self.transport(),
                &keys,
                claim.job.snapshot_id.as_str(),
                &claim.lease.owner,
                claim.lease.fencing_token,
                (&failure.code, failure.message.as_str()),
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_CLAIM, e))?;
            if let SnapOutcome::Refused(code) = outcome {
                return Err(refused_port(&code));
            }
            self.read_entry(&keys, &claim.job.snapshot_id, &ctx).await
        })
    }

    fn publish_ready<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        descriptor: &'a SnapshotArtifactDescriptor,
        payload_proofs: &'a [SnapshotPayloadProof],
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_PUBLISH, e))?;
            let ctx = call_context();
            let snapshot_id = claim.job.snapshot_id.as_str();
            let rows: Vec<ProofRow> = payload_proofs
                .iter()
                .map(|proof| ProofRow {
                    object_id: proof.object_id,
                    offset: proof.offset,
                    length: proof.length,
                    sha256_hex: proof.sha256.to_hex(),
                })
                .collect();
            if let SnapOutcome::Refused(code) = put_proofs(
                self.transport(),
                &keys,
                snapshot_id,
                &claim.lease.owner,
                claim.lease.fencing_token,
                &rows,
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_PUBLISH, e))?
            {
                return Err(refused_port(&code));
            }
            let record = artifact_record(descriptor);
            if let SnapOutcome::Refused(code) = publish_ready(
                self.transport(),
                &keys,
                snapshot_id,
                &claim.lease.owner,
                claim.lease.fencing_token,
                &record,
                &ctx,
            )
            .await
            .map_err(|e| port_error(OP_PUBLISH, e))?
            {
                return Err(refused_port(&code));
            }
            self.read_entry(&keys, &claim.job.snapshot_id, &ctx).await
        })
    }

    fn load_catalog<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_READ, e))?;
            let ctx = call_context();
            self.read_entry(&keys, snapshot_id, &ctx).await
        })
    }

    fn load_catalog_roots<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, crate::snapshot_ports::SnapshotCatalogRoots> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_READ, e))?;
            super::roots::catalog(self.transport(), &keys, snapshot_id, &call_context())
                .await
                .map_err(|e| port_error(OP_READ, e))
        })
    }

    fn list_catalog<'a>(&'a self) -> SnapshotPortFuture<'a, Vec<SnapshotCatalogEntry>> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_READ, e))?;
            let ctx = call_context();
            let volume = self
                .volume_context(&keys, &ctx)
                .await
                .map_err(|e| port_error(OP_READ, e))?;
            let mut entries = Vec::new();
            let mut cursor = "0".to_owned();
            loop {
                let (next, page) = read_catalog_page(
                    self.transport(),
                    &keys,
                    &cursor,
                    super::MAX_CATALOG_PAGE,
                    &ctx,
                )
                .await
                .map_err(|e| port_error(OP_READ, e))?;
                for (id, rows) in &page {
                    entries.push(
                        catalog_entry(&volume, id, rows).map_err(|e| port_error(OP_READ, e))?,
                    );
                }
                if next == "0" {
                    break;
                }
                cursor = next;
            }
            Ok(entries)
        })
    }
}

impl SnapshotSourceReader for RedisSnapshotBackend {
    fn load_descriptor<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotSourceDescriptor> {
        Box::pin(async move {
            let (source, _) = self.load_source(snapshot_id).await?;
            descriptor_from_source(snapshot_id, &source)
        })
    }

    fn load_root_source<'a>(
        &'a self,
        descriptor: &'a SnapshotSourceDescriptor,
    ) -> SnapshotPortFuture<'a, crate::snapshot_ports::SnapshotRootSource> {
        Box::pin(async move {
            let keys = self.keys().map_err(|e| port_error(OP_SOURCE, e))?;
            super::roots::read(self.transport(), &keys, descriptor, &call_context())
                .await
                .map_err(|e| port_error(OP_SOURCE, e))
        })
    }

    fn reconstruct<'a>(
        &'a self,
        cut: &'a SnapshotCut,
        descriptor: &'a SnapshotSourceDescriptor,
        destination: &'a Path,
    ) -> SnapshotPortFuture<'a, SnapshotReconstruction> {
        Box::pin(async move {
            if cut.volume_id() != self.volume_id
                || descriptor.checkpoint_version < 0
                || descriptor.checkpoint_version > cut.cut_version()
            {
                return Err(SnapshotPortError::permanent(
                    "invalid_source",
                    "snapshot source descriptor is invalid",
                ));
            }
            let snapshot_id = SnapshotId::parse(&descriptor.checkpoint_id).map_err(|_| {
                SnapshotPortError::permanent(
                    "invalid_source",
                    "snapshot source descriptor is invalid",
                )
            })?;
            let (source, keys) = self.load_source(&snapshot_id).await?;
            let ctx = call_context();
            let source_version =
                record_int(&source.chk_version, OP_SOURCE).map_err(|e| port_error(OP_SOURCE, e))?;
            let source_cut =
                record_int(&source.cut, OP_SOURCE).map_err(|e| port_error(OP_SOURCE, e))?;
            if source_version != descriptor.checkpoint_version
                || source_cut != cut.cut_version()
                || source.sha256 != descriptor.replay_proof.to_hex()
            {
                return Err(SnapshotPortError::permanent(
                    "invalid_source",
                    "snapshot source descriptor is invalid",
                ));
            }
            let (format, schema) = parse_encoding(&source.enc)?;
            let generation =
                record_u64(&source.generation, OP_SOURCE).map_err(|e| port_error(OP_SOURCE, e))?;
            let chunks =
                record_u64(&source.chunks, OP_SOURCE).map_err(|e| port_error(OP_SOURCE, e))?;
            let byte_len =
                record_u64(&source.byte_len, OP_SOURCE).map_err(|e| port_error(OP_SOURCE, e))?;
            let bytes =
                download_generation(self.transport(), &keys, generation, chunks, byte_len, &ctx)
                    .await
                    .map_err(|e| port_error(OP_SOURCE, e))?
                    .ok_or_else(|| {
                        SnapshotPortError::retryable(
                            OP_SOURCE,
                            "snapshot source chunks are missing",
                        )
                    })?;
            let digest: [u8; 32] = Sha256::digest(&bytes).into();
            if SnapshotSha256::from_bytes(digest).to_hex() != source.sha256 {
                return Err(SnapshotPortError::permanent(
                    "invalid_source",
                    "snapshot source digest mismatch",
                ));
            }
            let checkpoint = ServingCheckpoint::decode_snapshot_source(
                &bytes,
                CheckpointEncoding { format, schema },
                self.volume_id,
                source_version,
            )
            .map_err(|_| {
                SnapshotPortError::permanent(
                    "invalid_source",
                    "snapshot source checkpoint is invalid",
                )
            })?;
            drop(bytes);

            let mut get = redis::cmd("GET");
            get.arg(keys.format_info.as_str());
            let format_bytes =
                match crate::redis_engine::settings::query(self.transport(), &get, OP_SOURCE, &ctx)
                    .await
                    .map_err(|e| port_error(OP_SOURCE, e))?
                {
                    redis::Value::BulkString(raw) => raw,
                    _ => {
                        return Err(SnapshotPortError::permanent(
                            "invalid_source",
                            "format info is missing",
                        ));
                    }
                };
            let format_info = crate::decode_format_info(&format_bytes).map_err(|_| {
                SnapshotPortError::permanent("invalid_source", "format info is invalid")
            })?;

            let rows = Self::replay_range(
                self.transport(),
                self.volume_id,
                self.adapter.diagnostics().as_ref(),
                &keys,
                source_version,
                cut.cut_version(),
                &ctx,
            )
            .await?;
            let destination = destination.to_path_buf();
            let target = cut.cut_version();
            tokio::task::spawn_blocking(move || {
                materialize(
                    &destination,
                    &format_info,
                    &checkpoint,
                    rows,
                    source_version,
                    target,
                )
            })
            .await
            .map_err(|_| {
                SnapshotPortError::retryable(OP_SOURCE, "snapshot reconstruction task failed")
            })?
        })
    }
}

impl RedisSnapshotBackend {
    /// Reads the source record of a snapshot that has not been deleted.
    async fn load_source(
        &self,
        snapshot_id: &SnapshotId,
    ) -> Result<(SourceRecord, VolumeKeys), SnapshotPortError> {
        let keys = self.keys().map_err(|e| port_error(OP_SOURCE, e))?;
        let ctx = call_context();
        let rows = match read_catalog(self.transport(), &keys, snapshot_id.as_str(), &ctx)
            .await
            .map_err(|e| port_error(OP_SOURCE, e))?
        {
            SnapOutcome::Done(rows) => rows,
            SnapOutcome::Refused(code) => return Err(refused_port(&code)),
        };
        if matches!(rows.catalog.lifecycle.as_str(), "deleting" | "deleted") {
            return Err(SnapshotPortError::permanent(
                "snapshot_not_found",
                "snapshot source is not retained",
            ));
        }
        let source = read_source_record(self.transport(), &keys, snapshot_id.as_str(), &ctx)
            .await
            .map_err(|e| port_error(OP_SOURCE, e))?
            .ok_or_else(|| {
                SnapshotPortError::permanent("snapshot_not_found", "snapshot source does not exist")
            })?;
        Ok((source, keys))
    }

    /// Reads every event batch in `(after, target]` in bounded pages, verifying progress.
    pub(super) async fn replay_range(
        transport: &dyn crate::redis_engine::transport::RedisCommandTransport,
        volume_id: i64,
        diagnostics: &crate::redis_engine::diagnostics::RedisDiagnosticsRecorder,
        keys: &VolumeKeys,
        after: i64,
        target: i64,
        ctx: &RemoteCallContext,
    ) -> Result<Vec<ReplayedEventRow>, SnapshotPortError> {
        let mut rows = Vec::new();
        if target <= after {
            return Ok(rows);
        }
        let mut cursor = after;
        loop {
            let request = ReplayPageRequest {
                volume_id,
                after_version: cursor,
                target_version: target,
                max_batches: REPLAY_PAGE_BATCHES,
                max_response_bytes: REPLAY_PAGE_BYTES,
            };
            let page = read_event_page(transport, keys, &request, diagnostics, ctx)
                .await
                .map_err(|e| port_error(OP_SOURCE, e))?;
            let Some(last) = page.last_batch_version else {
                if page.has_more {
                    return Err(SnapshotPortError::retryable(
                        OP_SOURCE,
                        "event replay made no progress",
                    ));
                }
                break;
            };
            rows.extend(page.rows);
            cursor = last;
            if !page.has_more {
                break;
            }
        }
        Ok(rows)
    }
}

fn parse_encoding(text: &str) -> Result<(i16, i16), SnapshotPortError> {
    let (format, schema) = text.split_once(':').ok_or_else(|| {
        SnapshotPortError::permanent("invalid_source", "source encoding is invalid")
    })?;
    let format = format.parse::<i16>().map_err(|_| {
        SnapshotPortError::permanent("invalid_source", "source encoding is invalid")
    })?;
    let schema = schema.parse::<i16>().map_err(|_| {
        SnapshotPortError::permanent("invalid_source", "source encoding is invalid")
    })?;
    Ok((format, schema))
}

pub(super) fn descriptor_from_source(
    snapshot_id: &SnapshotId,
    source: &SourceRecord,
) -> Result<SnapshotSourceDescriptor, SnapshotPortError> {
    let invalid =
        || SnapshotPortError::permanent("invalid_source", "snapshot source record is invalid");
    let checkpoint_version = source.chk_version.parse::<i64>().map_err(|_| invalid())?;
    let cut = source.cut.parse::<i64>().map_err(|_| invalid())?;
    let (format, schema) = parse_encoding(&source.enc)?;
    let replay_proof =
        parse_digest(&source.sha256, OP_SOURCE).map_err(|e| port_error(OP_SOURCE, e))?;
    let has_events = cut > checkpoint_version;
    Ok(SnapshotSourceDescriptor {
        checkpoint_id: snapshot_id.as_str().to_owned(),
        checkpoint_version,
        checkpoint_format_version: format,
        checkpoint_schema_version: schema,
        event_start_seq: None,
        event_end_seq: None,
        event_start_version: has_events.then_some(checkpoint_version + 1),
        event_end_version: has_events.then_some(cut),
        event_row_count: 0,
        replay_proof,
    })
}

/// Writes the reconstructed read model below `destination` on a blocking thread.
fn materialize(
    destination: &Path,
    format_info: &crate::schema::FormatInfo,
    checkpoint: &ServingCheckpoint,
    rows: Vec<ReplayedEventRow>,
    checkpoint_version: i64,
    target: i64,
) -> Result<SnapshotReconstruction, SnapshotPortError> {
    let local = RedbMetaEngine::open(destination).map_err(|_| {
        SnapshotPortError::retryable(OP_SOURCE, "local snapshot store is unavailable")
    })?;
    local.set_format_info(format_info).map_err(|_| {
        SnapshotPortError::permanent("invalid_source", "snapshot format info is invalid")
    })?;
    replay_namespace(&local, checkpoint, rows, checkpoint_version, target)?;
    Ok(SnapshotReconstruction {
        path: destination.to_path_buf(),
    })
}

pub(super) fn replay_namespace(
    local: &RedbMetaEngine,
    checkpoint: &ServingCheckpoint,
    rows: Vec<ReplayedEventRow>,
    checkpoint_version: i64,
    target: i64,
) -> Result<(), SnapshotPortError> {
    local.import_serving_checkpoint(checkpoint).map_err(|_| {
        SnapshotPortError::permanent("invalid_source", "snapshot checkpoint cannot be imported")
    })?;
    let next_event_seq = local
        .get_counter(crate::schema::counters::NEXT_EVENT_SEQ)
        .map_err(|_| {
            SnapshotPortError::retryable(OP_SOURCE, "local snapshot counter is unavailable")
        })?;
    let outcome = RemoteApplyCoordinator::new(local)
        .apply_replayed_rows(
            rows,
            None,
            "\0studiofs-snapshot-replay",
            RemoteReplayApplyContext {
                last_seq: checkpoint_version,
                current_namespace_version: checkpoint_version,
                flushed_event_seq: 0,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .map_err(|_| {
            SnapshotPortError::permanent("invalid_source", "snapshot event replay failed")
        })?;
    if outcome.max_version != target {
        return Err(SnapshotPortError::permanent(
            "invalid_source",
            "snapshot replay did not reach the captured cut",
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Detached synchronous handle
// ---------------------------------------------------------------------------

impl RemoteSnapshotBackend for RedisSnapshotBackend {
    fn validate_snapshot_volume_context(
        &self,
        hint: &SnapshotVolumeIdentityHint,
    ) -> MetaResult<SnapshotVolumeContext> {
        hint.validate()
            .map_err(|_| MetaError::Storage("invalid local snapshot volume identity".into()))?;
        let hint = hint.clone();
        run_sync(async move {
            let keys = self.keys()?;
            let ctx = call_context();
            let volume = self.volume_context(&keys, &ctx).await?;
            if hint.volume_id != volume.volume_id
                || hint.volume_name != volume.volume_name
                || hint.volume_uuid != volume.volume_uuid
            {
                return Err(storage(
                    OP_CONTEXT,
                    "snapshot volume identity does not match Redis",
                ));
            }
            Ok(volume)
        })
    }

    fn create_snapshot_v2(
        &self,
        origin: SnapshotOrigin,
        retention: SnapshotRetention,
    ) -> MetaResult<SnapshotCatalogEntry> {
        retention
            .validate_for_origin(origin)
            .map_err(|_| MetaError::Storage("snapshot retention does not match origin".into()))?;
        let retention_secs = retention.ttl().map_or(0, |ttl| ttl.as_secs());
        run_sync(async move {
            let keys = self.keys()?;
            let ctx = call_context();
            let volume = self.volume_context(&keys, &ctx).await?;
            let now = server_time_ms(self.transport(), &ctx).await?;
            let server_now = millis_to_utc(now, OP_CAPTURE)?;
            for ordinal in 1..=SNAPSHOT_ID_ATTEMPTS {
                let id = if ordinal == 1 {
                    SnapshotId::from_cut(&volume.volume_name, server_now)
                } else {
                    SnapshotId::with_collision_suffix(&volume.volume_name, server_now, ordinal)
                }
                .map_err(|_| storage(OP_CAPTURE, "snapshot ID allocation failed"))?;
                match capture_snapshot(
                    self.transport(),
                    &keys,
                    id.as_str(),
                    origin.as_str(),
                    retention_secs,
                    &ctx,
                )
                .await?
                {
                    SnapOutcome::Done(CaptureOutcome::Created {
                        captured_ms,
                        cut_version,
                        ..
                    }) => {
                        return Ok(SnapshotCatalogEntry {
                            snapshot_id: id,
                            volume: volume.clone(),
                            origin,
                            cut: SnapshotCut::new(
                                self.volume_id,
                                cut_version,
                                millis_to_utc(captured_ms, OP_CAPTURE)?,
                            )
                            .map_err(|_| storage(OP_CAPTURE, "captured cut is invalid"))?,
                            lifecycle: SnapshotLifecycle::Creating,
                            creation_state: SnapshotCreationState::Queued,
                            retention,
                            ready_at: None,
                            expires_at: None,
                            artifact: None,
                            failure: None,
                        });
                    }
                    SnapOutcome::Done(CaptureOutcome::Existing(_)) => {
                        return match read_catalog(self.transport(), &keys, id.as_str(), &ctx)
                            .await?
                        {
                            SnapOutcome::Done(rows) => catalog_entry(&volume, id.as_str(), &rows),
                            SnapOutcome::Refused(code) => Err(refused_storage(OP_CAPTURE, &code)),
                        };
                    }
                    SnapOutcome::Refused(code) if code == "SNAPSHOT_ID_TAKEN" => continue,
                    SnapOutcome::Refused(code) => return Err(refused_storage(OP_CAPTURE, &code)),
                }
            }
            Err(storage(OP_CAPTURE, "snapshot ID allocation failed"))
        })
    }

    fn delete_snapshot_v2(&self, snapshot_id: &SnapshotId) -> MetaResult<SnapshotCatalogEntry> {
        run_sync(async move {
            let keys = self.keys()?;
            let ctx = call_context();
            if let SnapOutcome::Refused(code) =
                delete_snapshot(self.transport(), &keys, snapshot_id.as_str(), &ctx).await?
            {
                return Err(refused_storage(OP_DELETE, &code));
            }
            let volume = self.volume_context(&keys, &ctx).await?;
            match read_catalog(self.transport(), &keys, snapshot_id.as_str(), &ctx).await? {
                SnapOutcome::Done(rows) => catalog_entry(&volume, snapshot_id.as_str(), &rows),
                SnapOutcome::Refused(code) => Err(refused_storage(OP_DELETE, &code)),
            }
        })
    }
}
