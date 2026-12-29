//! Backend-agnostic Snapshot v2 ports.

use crate::engine::MetaResult;
use crate::schema::PayloadRef;
use crate::snapshot::{
    SnapshotArtifactDescriptor, SnapshotCatalogEntry, SnapshotCleanupClaim, SnapshotCreationJob,
    SnapshotCreationLease, SnapshotCut, SnapshotId, SnapshotMountLease, SnapshotSha256, VolumeId,
};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::time::Duration;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

/// A validated message safe to expose beyond a storage adapter.
#[derive(Clone, Eq, PartialEq, Serialize)]
pub struct RedactedSnapshotMessage(String);

impl RedactedSnapshotMessage {
    /// Creates a safe message from a fixed, caller-controlled description.
    pub fn new(message: impl AsRef<str>) -> Self {
        let message = message.as_ref();
        if message.contains("://")
            || message.contains('@')
            || message.contains('?')
            || message.contains('&')
            || message.contains('=')
        {
            return Self("snapshot operation failed".to_string());
        }
        let safe = message
            .chars()
            .filter(|character| {
                character.is_ascii_alphanumeric()
                    || matches!(character, ' ' | '_' | '-' | '.' | '/' | ':')
            })
            .take(160)
            .collect::<String>();
        if safe.is_empty() {
            Self("snapshot operation failed".to_string())
        } else {
            Self(safe)
        }
    }

    /// Returns the sanitized message text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for RedactedSnapshotMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RedactedSnapshotMessage")
            .field(&self.0)
            .finish()
    }
}

impl std::fmt::Display for RedactedSnapshotMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Redacted failure categories crossing a Snapshot v2 port seam.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Error)]
pub enum SnapshotPortError {
    /// A bounded retry may succeed without changing the durable contract.
    #[error("snapshot operation retryable: {operation}: {message}")]
    Retryable {
        /// Fixed operation name, never a backend error string.
        operation: RedactedSnapshotMessage,
        /// Sanitized diagnostic message.
        message: RedactedSnapshotMessage,
    },
    /// The operation cannot succeed until its caller or data is corrected.
    #[error("snapshot operation rejected: {code}: {message}")]
    Permanent {
        /// Stable domain error code.
        code: RedactedSnapshotMessage,
        /// Sanitized diagnostic message.
        message: RedactedSnapshotMessage,
    },
    /// The caller cancelled before the port could complete.
    #[error("snapshot operation cancelled")]
    Cancelled,
}

impl SnapshotPortError {
    /// Converts an arbitrary backend failure into a safe retryable error.
    pub fn from_backend(operation: &str, _source: &str) -> Self {
        let operation = RedactedSnapshotMessage::new(safe_token(operation));
        Self::Retryable {
            operation,
            message: RedactedSnapshotMessage::new("backend unavailable"),
        }
    }

    /// Creates a safe retryable port error from caller-controlled tokens.
    pub fn retryable(operation: &str, message: &str) -> Self {
        Self::Retryable {
            operation: RedactedSnapshotMessage::new(safe_token(operation)),
            message: RedactedSnapshotMessage::new(message),
        }
    }

    /// Creates a safe permanent port error from caller-controlled tokens.
    pub fn permanent(code: &str, message: &str) -> Self {
        Self::Permanent {
            code: RedactedSnapshotMessage::new(safe_token(code)),
            message: RedactedSnapshotMessage::new(message),
        }
    }
}

fn safe_token(value: &str) -> String {
    if value.contains("://") || value.contains('@') || value.contains('?') {
        return "snapshot operation".to_string();
    }
    let token = value
        .chars()
        .filter(|character| {
            character.is_ascii_alphanumeric() || matches!(character, ' ' | '_' | '-' | '.')
        })
        .take(80)
        .collect::<String>();
    if token.is_empty() {
        "snapshot operation".to_string()
    } else {
        token
    }
}

/// Future returned by an asynchronous Snapshot v2 port.
pub type SnapshotPortFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, SnapshotPortError>> + Send + 'a>>;

/// One immutable fragment row that has been accepted by the upload ledger.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct UploadedFragmentLedgerEntry {
    /// Volume owning the payload object.
    pub volume_id: VolumeId,
    /// Never-reused payload object identity.
    pub object_id: u64,
    /// Zero-based fragment number.
    pub fragment_index: u32,
    /// Validated configured-prefix object key.
    pub object_key: String,
    /// Expected remote byte length.
    pub expected_byte_length: u64,
    /// Expected full-fragment SHA-256 digest.
    pub expected_sha256: [u8; 32],
}

/// One bounded PostgreSQL reconciliation claim for an uploaded fragment.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct UploadedFragmentReconciliationClaim {
    /// Immutable fragment proof selected by the claim.
    pub entry: UploadedFragmentLedgerEntry,
    /// Monotonic fence owned by the reconciliation worker.
    pub fencing_token: i64,
}

/// Result of a bounded remote-proof reconciliation attempt.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum UploadedFragmentReconciliationOutcome {
    /// Remote bytes match the durable fragment proof; normal janitor grace now
    /// governs eventual deletion if the object is never published.
    RemoteConfirmed,
    /// Remote proof was unavailable or mismatched; retry after the lease window.
    Retryable,
}

/// Result of claiming an upload object for remote fragment deletion.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum UploadedObjectDeletionClaim {
    /// No upload-ledger row exists; the caller may delete an untracked object.
    Untracked,
    /// The caller owns the object-level deletion fence.
    Claimed {
        /// Monotonic object-level fence owned by the caller.
        fencing_token: i64,
    },
    /// Publication, upload, reconciliation, or a snapshot currently protects it.
    Protected,
}

/// Result of a remote fragment deletion attempt.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum UploadedObjectDeletionOutcome {
    /// All remote fragments were deleted or were already absent.
    Deleted,
    /// Remote deletion failed and the object should be retried later.
    Retryable,
}

/// Durable upload-ledger operations used by an upload worker.
///
/// PostgreSQL-backed implementations persist these rows locally before the
/// remote PUT and replicate them asynchronously. Exact remote-byte validation
/// remains in janitor reconciliation, so the upload hot path does not read a
/// fragment back or wait for PostgreSQL.
pub trait UploadedFragmentLedger: Send + Sync {
    /// Returns the metadata volume identity used by the ledger.
    fn fragment_ledger_volume_id(&self) -> MetaResult<VolumeId>;

    /// Claims one bounded page of upload fragments for remote reconciliation.
    fn claim_uploaded_fragment_reconciliation(
        &self,
        owner: &str,
    ) -> MetaResult<Vec<UploadedFragmentReconciliationClaim>>;

    /// Completes a reconciliation claim if its fencing token is still current.
    fn finish_uploaded_fragment_reconciliation(
        &self,
        owner: &str,
        claim: &UploadedFragmentReconciliationClaim,
        outcome: UploadedFragmentReconciliationOutcome,
    ) -> MetaResult<()>;

    /// Claims an unreferenced upload object for remote fragment deletion.
    /// Shared-metadata backends must verify the maintenance epoch and required capabilities
    /// atomically with the reachability check and claim.
    fn claim_uploaded_object_deletion(
        &self,
        object_id: u64,
        owner: &str,
    ) -> MetaResult<UploadedObjectDeletionClaim>;

    /// Completes a deletion claim if its object-level fencing token is current.
    fn finish_uploaded_object_deletion(
        &self,
        object_id: u64,
        owner: &str,
        fencing_token: i64,
        outcome: UploadedObjectDeletionOutcome,
    ) -> MetaResult<()>;

    /// Durably records an upload attempt locally before remote I/O.
    fn begin_fragment_upload(&self, entry: &UploadedFragmentLedgerEntry) -> MetaResult<()>;

    /// Durably records a batch of upload attempts locally before remote I/O.
    ///
    /// Implementations may override this to persist the whole local ledger in
    /// one transaction. The default keeps smaller metadata engines compatible
    /// with the single-entry port.
    fn begin_fragment_uploads(&self, entries: &[UploadedFragmentLedgerEntry]) -> MetaResult<()> {
        for entry in entries {
            self.begin_fragment_upload(entry)?;
        }
        Ok(())
    }

    /// Durably records a successful remote PUT locally. The asynchronous
    /// replication worker publishes the expected bytes to PostgreSQL, while
    /// janitor reconciliation performs the remote stat/read/hash proof when it
    /// needs to recover an incomplete upload.
    fn confirm_fragment_uploaded(&self, entry: &UploadedFragmentLedgerEntry) -> MetaResult<()>;

    /// Durably records successful remote PUTs locally in one batch.
    ///
    /// Implementations may override this to persist the whole local ledger in
    /// one transaction. The default keeps smaller metadata engines compatible
    /// with the single-entry port.
    fn confirm_fragment_uploads(&self, entries: &[UploadedFragmentLedgerEntry]) -> MetaResult<()> {
        for entry in entries {
            self.confirm_fragment_uploaded(entry)?;
        }
        Ok(())
    }

    /// Captures a payload upload watermark for asynchronous publication.
    ///
    /// The caller must have proven that no persisted local payload holds an
    /// object ID without a replicated upload begin. Returns the captured counter,
    /// or `None` when the engine cannot prove quiescence or has no watermarks.
    fn report_quiescent_payload_upload_watermark(&self) -> MetaResult<Option<u64>> {
        Ok(None)
    }
}

/// Stable identity of one materializer worker.
#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize)]
pub struct SnapshotWorkerId(String);

impl SnapshotWorkerId {
    /// Creates a non-empty worker identity.
    pub fn new(value: impl Into<String>) -> Result<Self, SnapshotPortError> {
        let value = value.into();
        if value.trim().is_empty() {
            return Err(SnapshotPortError::Permanent {
                code: RedactedSnapshotMessage::new("invalid_worker"),
                message: RedactedSnapshotMessage::new("worker identity is empty"),
            });
        }
        Ok(Self(value))
    }

    /// Returns the worker identity.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for SnapshotWorkerId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

/// Stable identity of one mounted automatic-policy evaluator.
#[derive(Debug, Clone, Eq, PartialEq, Hash, Serialize)]
pub struct SnapshotPolicyEvaluatorId(String);

impl SnapshotPolicyEvaluatorId {
    /// Creates a non-empty evaluator identity.
    pub fn new(value: impl Into<String>) -> Result<Self, SnapshotPortError> {
        let value = value.into();
        if value.trim().is_empty() || value.len() > 128 || !value.is_ascii() {
            return Err(SnapshotPortError::permanent(
                "invalid_evaluator",
                "evaluator identity must be non-empty ASCII within 128 bytes",
            ));
        }
        Ok(Self(value))
    }

    /// Returns the evaluator identity.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for SnapshotPolicyEvaluatorId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::new(value).map_err(serde::de::Error::custom)
    }
}

/// A claimed durable creation job and its fencing lease.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotJobClaim {
    /// Durable job projection.
    pub job: SnapshotCreationJob,
    /// Lease that fences updates to the job.
    pub lease: SnapshotCreationLease,
}

/// Result of claiming a requested ID or following another worker's job.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotClaimOrFollow {
    /// This caller owns the durable job.
    Claimed(SnapshotJobClaim),
    /// The caller must observe the existing catalog entry.
    Follow(SnapshotCatalogEntry),
}

/// Redacted retry metadata for a creation job.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct SnapshotRetry {
    /// Retry ordinal.
    pub retry_count: u32,
    /// Earliest next retry time.
    #[serde(serialize_with = "crate::snapshot::serialize_timestamp")]
    pub next_retry_at: Timestamp,
    /// Safe failure description.
    pub message: RedactedSnapshotMessage,
}

/// Redacted terminal creation failure.
#[derive(Debug, Clone, Eq, PartialEq, Serialize)]
pub struct SnapshotFailure {
    /// Stable failure code.
    pub code: String,
    /// Safe failure description.
    pub message: RedactedSnapshotMessage,
}

/// Exact proof that a payload range was present and verified remotely.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotPayloadProof {
    /// Immutable payload object identity.
    pub object_id: u64,
    /// Byte offset within the object.
    pub offset: u64,
    /// Verified byte length.
    pub length: u32,
    /// Verified payload checksum.
    pub sha256: SnapshotSha256,
}

/// Reference to the immutable captured source used by a materializer.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotSourceDescriptor {
    /// Internal immutable source checkpoint key.
    pub checkpoint_id: String,
    /// Source checkpoint version.
    pub checkpoint_version: i64,
    /// Checkpoint envelope format version.
    pub checkpoint_format_version: i16,
    /// Serving-state schema version.
    pub checkpoint_schema_version: i16,
    /// First event sequence available to replay.
    pub event_start_seq: Option<i64>,
    /// Last event sequence included by the cut.
    pub event_end_seq: Option<i64>,
    /// First event batch version available to replay.
    pub event_start_version: Option<i64>,
    /// Last event batch version included by the cut.
    pub event_end_version: Option<i64>,
    /// Number of event rows captured for the bounded replay range.
    pub event_row_count: i64,
    /// SHA-256 proof for the immutable checkpoint bytes.
    pub replay_proof: SnapshotSha256,
}

impl std::fmt::Debug for SnapshotSourceDescriptor {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("SnapshotSourceDescriptor(REDACTED)")
    }
}

/// Result of reconstructing one immutable source artifact.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotReconstruction {
    /// Local path containing the reconstructed read model.
    pub path: std::path::PathBuf,
}

/// Payload bytes and their verified identity.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotPayloadBytes {
    /// Payload contents.
    pub bytes: Vec<u8>,
    /// Exact checksum of `bytes`.
    pub sha256: SnapshotSha256,
}

/// Stored artifact metadata returned by an artifact adapter.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotStoredArtifact {
    /// Exact validated object key returned by the storage adapter.
    pub object_key: String,
    /// Artifact locator.
    pub locator: SnapshotArtifactLocator,
    /// Byte length.
    pub byte_length: u64,
    /// Remote checksum.
    pub sha256: SnapshotSha256,
}

/// Downloaded artifact bytes.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotArtifactBytes {
    /// Artifact contents.
    pub bytes: Vec<u8>,
    /// Exact checksum of `bytes`.
    pub sha256: SnapshotSha256,
}

/// Artifact kind stored in object storage.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub enum SnapshotArtifactKind {
    /// Retryable materializer attempt object.
    Attempt,
    /// Immutable final metadata artifact.
    Metadata,
}

/// Validated artifact locator without a storage prefix or raw object key.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotArtifactLocator {
    /// Verified numeric volume identity.
    pub volume_id: VolumeId,
    /// Verified immutable volume UUID.
    pub volume_uuid: String,
    /// Public snapshot identity.
    pub snapshot_id: SnapshotId,
    /// Attempt ordinal, when this is an attempt artifact.
    pub attempt: Option<u64>,
    /// Artifact kind.
    pub kind: SnapshotArtifactKind,
}

/// Scope used for listing artifacts belonging to one verified snapshot.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SnapshotArtifactScope {
    /// Verified numeric volume identity.
    pub volume_id: VolumeId,
    /// Verified immutable volume UUID.
    pub volume_uuid: String,
    /// Public snapshot identity.
    pub snapshot_id: SnapshotId,
}

/// Durable snapshot catalog expectation, independent of worker source bytes.
#[derive(Clone, PartialEq, Eq)]
pub enum SnapshotCatalogRoots {
    /// No pin was recorded at registration.
    Legacy,
    /// The artifact must contain the matching manifest, even for zero roots.
    Required {
        /// Identity and revision recorded at capture.
        cut: crate::snapshot::root_manifest::Cut,
        /// Digest of the immutable manifest.
        proof: SnapshotSha256,
    },
}

/// Catalog and creation-job operations.
pub trait SnapshotJobStore: Send + Sync {
    /// Claims the next queued or retryable job through a fenced CAS.
    fn claim_next<'a>(
        &'a self,
        worker: &'a SnapshotWorkerId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, Option<SnapshotJobClaim>>;
    /// Claims a requested ID or follows the durable job already recorded for it.
    fn claim_id_or_follow<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
        worker: &'a SnapshotWorkerId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotClaimOrFollow>;
    /// Renews a lease only when its owner and fence still match.
    fn renew_lease<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotCreationLease>;
    /// Releases a lease only when its owner and fence still match.
    fn release_lease<'a>(&'a self, claim: &'a SnapshotJobClaim) -> SnapshotPortFuture<'a, ()>;
    /// Records a retry deadline for the current fenced claim.
    fn mark_retry_wait<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        retry: SnapshotRetry,
    ) -> SnapshotPortFuture<'a, SnapshotCreationJob>;
    /// Records a redacted terminal failure for the current fenced claim.
    fn mark_failed<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        failure: SnapshotFailure,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry>;
    /// Publishes the descriptor and Ready state only with the current fence.
    fn publish_ready<'a>(
        &'a self,
        claim: &'a SnapshotJobClaim,
        descriptor: &'a SnapshotArtifactDescriptor,
        payload_proofs: &'a [SnapshotPayloadProof],
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry>;
    /// Loads the authoritative catalog projection.
    fn load_catalog<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry>;

    /// Reads the retained pin independently of the artifact and creation source.
    /// Stores without a reader cannot establish legacy status.
    fn load_catalog_roots<'a>(
        &'a self,
        _snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogRoots> {
        Box::pin(async {
            Err(SnapshotPortError::permanent(
                "snapshot_roots_unsupported",
                "snapshot catalog root verification is unavailable",
            ))
        })
    }

    /// Lists the authoritative catalog projection for the verified volume.
    fn list_catalog<'a>(&'a self) -> SnapshotPortFuture<'a, Vec<SnapshotCatalogEntry>> {
        Box::pin(async {
            Err(SnapshotPortError::permanent(
                "snapshot_list_unsupported",
                "snapshot catalog listing is unavailable",
            ))
        })
    }
}

/// Authoritative deletion, expiry, and cleanup operations.
///
/// Implementations must apply equivalent retention, reachability, and cleanup
/// selection criteria atomically with the lifecycle transition or claim they guard.
pub trait SnapshotCleanupStore: Send + Sync {
    /// Enters Deleting through a lifecycle CAS and cancels future creation work.
    fn request_delete<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry>;

    /// Claims an expired Ready row or a retryable Deleting row through a lease.
    /// Shared-metadata backends must verify the maintenance epoch and required capabilities
    /// atomically with the claim.
    fn claim_next<'a>(
        &'a self,
        worker: &'a SnapshotWorkerId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, Option<SnapshotCleanupClaim>>;

    /// Renews a cleanup lease only while its owner and fence still match.
    /// Shared-metadata backends must verify the maintenance epoch and required capabilities
    /// atomically with renewal.
    fn renew_lease<'a>(
        &'a self,
        claim: &'a SnapshotCleanupClaim,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotCleanupClaim>;

    /// Releases a cleanup lease after a retryable remote cleanup failure.
    fn release_lease<'a>(&'a self, claim: &'a SnapshotCleanupClaim) -> SnapshotPortFuture<'a, ()>;

    /// Removes durable snapshot children and finalizes the catalog tombstone.
    /// Shared-metadata backends must verify the maintenance epoch, required capabilities,
    /// and current cleanup lease atomically with finalization.
    fn finalize_deleted<'a>(
        &'a self,
        claim: &'a SnapshotCleanupClaim,
    ) -> SnapshotPortFuture<'a, SnapshotCatalogEntry>;
}

/// PostgreSQL-authoritative leases that fence mounted snapshot cache use.
pub trait SnapshotMountStore: Send + Sync {
    /// Acquires a lease only for a currently Ready, unexpired snapshot.
    fn acquire<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
        owner: &'a str,
        cache_volume_uuid: &'a str,
        cache_sha256: &'a SnapshotSha256,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotMountLease>;

    /// Renews a lease only when its complete identity and fence still match and
    /// cleanup has not claimed the snapshot for deletion.
    fn renew<'a>(
        &'a self,
        lease: &'a SnapshotMountLease,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotMountLease>;

    /// Releases a lease only when its complete identity and fence still match.
    fn release<'a>(&'a self, lease: &'a SnapshotMountLease) -> SnapshotPortFuture<'a, ()>;

    /// Reports whether a matching lease is currently active.
    fn has_active_lease<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
        cache_volume_uuid: &'a str,
        cache_sha256: &'a SnapshotSha256,
    ) -> SnapshotPortFuture<'a, bool>;
}

/// Shared daily automatic-policy operations.
pub trait SnapshotPolicyStore: Send + Sync {
    /// Creates or updates one active policy through a generation CAS.
    fn set_policy<'a>(
        &'a self,
        policy: &'a crate::snapshot::SnapshotDailyPolicy,
        expected_generation: Option<i64>,
    ) -> SnapshotPortFuture<'a, crate::snapshot::SnapshotPolicyRecord>;
    /// Loads the one active policy for this verified volume.
    fn load_policy<'a>(
        &'a self,
    ) -> SnapshotPortFuture<'a, Option<crate::snapshot::SnapshotPolicyRecord>>;
    /// Whether this generation may run. PostgreSQL policies are active on set.
    fn policy_is_confirmed(&self, _generation: i64) -> SnapshotPortFuture<'_, bool> {
        Box::pin(async { Ok(true) })
    }

    /// Cancels the active policy only when its generation still matches.
    fn cancel_policy<'a>(&'a self, expected_generation: i64) -> SnapshotPortFuture<'a, ()>;

    /// Claims or renews the per-volume evaluator lease through a fencing CAS.
    fn claim_evaluator_lease<'a>(
        &'a self,
        context: &'a crate::snapshot::SnapshotVolumeContext,
        owner: &'a SnapshotPolicyEvaluatorId,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, crate::snapshot::SnapshotPolicyEvaluatorLease>;

    /// Renews the evaluator lease only when its owner and fence still match.
    fn renew_evaluator_lease<'a>(
        &'a self,
        lease: &'a crate::snapshot::SnapshotPolicyEvaluatorLease,
        lease_for: Duration,
    ) -> SnapshotPortFuture<'a, crate::snapshot::SnapshotPolicyEvaluatorLease>;

    /// Claims the latest eligible policy slot and queues its automatic job.
    ///
    /// `next_wake_at` is a backend-provided wake hint. Implementations may use
    /// the next local slot when known, but must retain a bounded fallback poll
    /// so a committed policy cannot be stranded by a lost wake-up.
    fn evaluate_due_slot<'a>(
        &'a self,
        context: &'a crate::snapshot::SnapshotVolumeContext,
        lease: &'a crate::snapshot::SnapshotPolicyEvaluatorLease,
        now: Timestamp,
    ) -> SnapshotPortFuture<'a, crate::snapshot::SnapshotPolicyEvaluation>;

    /// Releases the evaluator lease only when its owner and fence still match.
    fn release_evaluator_lease<'a>(
        &'a self,
        lease: &'a crate::snapshot::SnapshotPolicyEvaluatorLease,
    ) -> SnapshotPortFuture<'a, ()>;
}

/// Immutable snapshot registration data. The pin is independent of the candidate bytes.
#[derive(Clone)]
pub enum SnapshotRootSource {
    /// Ordinary sources have no root table.
    Legacy,
    /// The captured projection must be present and verified.
    Required {
        /// Identity retained at registration.
        cut: crate::snapshot::root_manifest::Cut,
        /// Independently retained canonical digest.
        proof: SnapshotSha256,
        /// Immutable candidate manifest.
        bytes: std::sync::Arc<[u8]>,
    },
}

/// Reconstructs the immutable read model for a captured cut.
pub trait SnapshotSourceReader: Send + Sync {
    /// Loads the immutable source descriptor for a captured snapshot.
    fn load_descriptor<'a>(
        &'a self,
        snapshot_id: &'a SnapshotId,
    ) -> SnapshotPortFuture<'a, SnapshotSourceDescriptor>;
    /// Load the immutable projection for this source. Manifest-aware adapters
    /// must fail on missing required data and never consult current bindings.
    fn load_root_source<'a>(
        &'a self,
        _descriptor: &'a SnapshotSourceDescriptor,
    ) -> SnapshotPortFuture<'a, SnapshotRootSource> {
        Box::pin(async { Ok(SnapshotRootSource::Legacy) })
    }

    /// Writes a reconstruction below the caller-owned temporary root.
    fn reconstruct<'a>(
        &'a self,
        cut: &'a SnapshotCut,
        descriptor: &'a SnapshotSourceDescriptor,
        destination: &'a Path,
    ) -> SnapshotPortFuture<'a, SnapshotReconstruction>;
}

/// Reads and verifies immutable payload ranges.
pub trait SnapshotPayloadReader: Send + Sync {
    /// Reads the exact remote payload range represented by a metadata reference.
    fn stat_and_read<'a>(
        &'a self,
        payload: &'a PayloadRef,
    ) -> SnapshotPortFuture<'a, SnapshotPayloadBytes>;

    /// Reads several ranges, allowing adapters to share one immutable object read.
    fn stat_and_read_batch<'a>(
        &'a self,
        payloads: &'a [PayloadRef],
    ) -> SnapshotPortFuture<'a, Vec<SnapshotPayloadBytes>> {
        Box::pin(async move {
            let mut result = Vec::with_capacity(payloads.len());
            for payload in payloads {
                result.push(self.stat_and_read(payload).await?);
            }
            Ok(result)
        })
    }
}

/// Supplies durable time and cancellation-aware waits.
pub trait SnapshotClock: Send + Sync {
    /// Returns the current UTC time used by domain decisions.
    fn now(&self) -> Timestamp;
    /// Waits until a deadline or cancellation, whichever comes first.
    fn sleep_until<'a>(
        &'a self,
        deadline: Timestamp,
        cancel: CancellationToken,
    ) -> SnapshotPortFuture<'a, ()>;
}

/// Stores immutable attempt and final artifact objects.
pub trait SnapshotArtifactStore: Send + Sync {
    /// Uploads an attempt object under a validated locator.
    fn put_attempt<'a>(
        &'a self,
        locator: &'a SnapshotArtifactLocator,
        source: &'a Path,
    ) -> SnapshotPortFuture<'a, SnapshotStoredArtifact>;
    /// Verifies and publishes an immutable final artifact from the local reconstruction.
    /// An existing image may be reused only after verifying the same logical
    /// metadata. Return the checksum and length of the actual final object.
    fn publish_final<'a>(
        &'a self,
        attempt: &'a SnapshotArtifactLocator,
        final_artifact: &'a SnapshotArtifactLocator,
        source: &'a Path,
        expected_sha256: &'a SnapshotSha256,
    ) -> SnapshotPortFuture<'a, SnapshotStoredArtifact>;
    /// Publish using the source requirement for any comparison with an existing
    /// final object. Legacy adapters cannot silently accept captured roots.
    fn publish_final_for_source<'a>(
        &'a self,
        attempt: &'a SnapshotArtifactLocator,
        final_artifact: &'a SnapshotArtifactLocator,
        source: &'a Path,
        expected_sha256: &'a SnapshotSha256,
        roots: &'a SnapshotRootSource,
    ) -> SnapshotPortFuture<'a, SnapshotStoredArtifact> {
        match roots {
            SnapshotRootSource::Legacy => {
                self.publish_final(attempt, final_artifact, source, expected_sha256)
            }
            SnapshotRootSource::Required { .. } => Box::pin(async {
                Err(SnapshotPortError::permanent(
                    "unsupported_snapshot_roots",
                    "artifact store cannot verify captured roots",
                ))
            }),
        }
    }

    /// Downloads an artifact by validated locator.
    fn get<'a>(
        &'a self,
        locator: &'a SnapshotArtifactLocator,
    ) -> SnapshotPortFuture<'a, SnapshotArtifactBytes>;
    /// Deletes an attempt or cleanup-eligible artifact idempotently.
    fn delete<'a>(&'a self, locator: &'a SnapshotArtifactLocator) -> SnapshotPortFuture<'a, ()>;
    /// Lists artifacts within one validated snapshot scope.
    fn list<'a>(
        &'a self,
        scope: &'a SnapshotArtifactScope,
    ) -> SnapshotPortFuture<'a, Vec<SnapshotStoredArtifact>>;

    /// Lists artifact locators without requiring artifact bodies.
    ///
    /// The default keeps adapters source-compatible by projecting the locators
    /// from `list`; storage-backed adapters should override it when listing can
    /// be served from object keys alone.
    fn list_locators<'a>(
        &'a self,
        scope: &'a SnapshotArtifactScope,
    ) -> SnapshotPortFuture<'a, Vec<SnapshotArtifactLocator>> {
        Box::pin(async move {
            Ok(self
                .list(scope)
                .await?
                .into_iter()
                .map(|artifact| artifact.locator)
                .collect())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_port_error_constructors_remain_redacted() {
        let error = SnapshotPortError::retryable(
            "postgres://user:password@db",
            "postgres://user:password@db?token=secret",
        );
        let rendered = format!("{error:?} {error}");
        assert!(!rendered.contains("password"));
        assert!(!rendered.contains("postgres://"));
    }

    #[test]
    fn deserialized_worker_id_rejects_empty_identity() {
        let error = serde_json::from_str::<SnapshotWorkerId>("\"\"");
        assert!(error.is_err());
    }

    #[test]
    fn deserialized_policy_evaluator_id_rejects_empty_identity() {
        let error = serde_json::from_str::<SnapshotPolicyEvaluatorId>("\"\"");
        assert!(error.is_err());
    }

    #[test]
    fn policy_evaluator_id_rejects_unbounded_or_non_ascii_identity() {
        assert!(SnapshotPolicyEvaluatorId::new("x".repeat(129)).is_err());
        assert!(SnapshotPolicyEvaluatorId::new("эvaluator").is_err());
        assert!(SnapshotPolicyEvaluatorId::new("x".repeat(128)).is_ok());
    }
}
