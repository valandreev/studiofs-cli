//! Backend-neutral request, response, fence, and call-context types for shared metadata ports.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use jiff::Timestamp;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::client_sessions::SessionCapabilities;
use crate::engine::{BootstrapCheckpointDescriptor, CheckpointEncoding};
use crate::events::MetaEvent;
use crate::schema::FormatInfo;
use crate::trash::VolumeSettings;
use crate::types::Ino;
use crate::volume_protocol::VolumeProtocol;

use super::error::{
    CancellationCause, RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};

/// Upper bound applied to every [`RemoteCallContext`] timeout so that deadline
/// construction can never overflow [`Instant`].
pub const MAX_REMOTE_CALL_TIMEOUT: Duration = Duration::from_secs(24 * 60 * 60);

/// Cooperative deadline and cancellation boundary passed to every remote port call.
#[derive(Clone, Debug)]
pub struct RemoteCallContext {
    /// Monotonic deadline by which the remote call must complete.
    pub deadline: Instant,
    /// Cooperative cancellation signal (for example mount shutdown or command Ctrl-C).
    pub cancel: CancellationToken,
    /// Owner of `cancel`, so a cancelled call maps to the right [`crate::MetaError`].
    pub cancel_cause: CancellationCause,
}

impl RemoteCallContext {
    /// Creates a caller-scoped context bounded by `timeout` from now.
    ///
    /// `timeout` is capped at [`MAX_REMOTE_CALL_TIMEOUT`].
    #[must_use]
    pub fn with_timeout(timeout: Duration, cancel: CancellationToken) -> Self {
        Self::new(timeout, cancel, CancellationCause::Caller)
    }

    /// Creates a context whose `cancel` token is a background worker's
    /// shutdown token; cancellation then maps to
    /// [`crate::MetaError::WorkerShutdownCancelled`].
    #[must_use]
    pub fn for_worker(timeout: Duration, shutdown: CancellationToken) -> Self {
        Self::new(timeout, shutdown, CancellationCause::WorkerShutdown)
    }

    fn new(timeout: Duration, cancel: CancellationToken, cancel_cause: CancellationCause) -> Self {
        Self {
            deadline: Instant::now() + timeout.min(MAX_REMOTE_CALL_TIMEOUT),
            cancel,
            cancel_cause,
        }
    }

    /// Returns `true` if cooperative cancellation has been requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Returns remaining time before `deadline`, or `None` if already expired.
    #[must_use]
    pub fn remaining(&self) -> Option<Duration> {
        self.deadline.checked_duration_since(Instant::now())
    }

    /// Checks cancellation and deadline up front, returning a typed error if expired or cancelled.
    pub fn check(&self, operation: &'static str) -> SharedMetadataResult<()> {
        if self.is_cancelled() {
            return Err(SharedMetadataError::Cancelled {
                operation,
                cause: self.cancel_cause,
            });
        }
        if self.remaining().is_none() {
            return Err(SharedMetadataError::DeadlineExceeded {
                operation,
                detail: RedactedBackendMessage::new("operation deadline elapsed before execution"),
            });
        }
        Ok(())
    }
}

/// Resolved shared volume identity and validated format metadata.
#[derive(Clone)]
pub struct SharedVolumeIdentity {
    /// Backend-scoped numeric volume identifier.
    pub volume_id: i64,
    /// Immutable volume UUID.
    pub volume_uuid: String,
    /// Shared metadata format version stored on the volume.
    pub metadata_format_version: u16,
    /// Decoded and validated shared `FormatInfo`.
    pub format_info: FormatInfo,
}

impl std::fmt::Debug for SharedVolumeIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedVolumeIdentity")
            .field("volume_id", &self.volume_id)
            .field("volume_uuid", &self.volume_uuid)
            .field("metadata_format_version", &self.metadata_format_version)
            .field("format_info", &"<redacted>")
            .finish()
    }
}

/// Filter describing which serving checkpoint encodings a client can decode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibleCheckpointQuery {
    /// Minimum supported serving checkpoint byte format (inclusive).
    pub min_format: i16,
    /// Maximum supported serving checkpoint byte format (inclusive).
    pub max_format: i16,
    /// Minimum supported serving checkpoint state schema (inclusive).
    pub min_schema: i16,
    /// Maximum supported serving checkpoint state schema (inclusive).
    pub max_schema: i16,
    /// Previously rejected `(format, schema, checkpoint_version)` tuples to skip.
    pub excluded: Vec<(i16, i16, i64)>,
}

/// Self-consistent bootstrap checkpoint descriptor paired with the durable prune floor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatibleCheckpointResult {
    /// Selected compatible published checkpoint descriptor.
    pub descriptor: BootstrapCheckpointDescriptor,
    /// Inclusive upper bound of pruned event-log batches observed in the same read.
    pub event_log_prune_floor: i64,
}

/// Consistent point-in-time observation of a volume's head, checkpoint, prune floor, and policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeHeadState {
    /// Shared metadata format version.
    pub metadata_format_version: u16,
    /// Current dense monotonic head version.
    pub head_version: i64,
    /// Newest compatible published checkpoint version.
    pub checkpoint_version: i64,
    /// Whether the baseline checkpoint slot is in the `published` state.
    pub checkpoint_published: bool,
    /// Whether the shared `format_info` blob has been published on the volume.
    pub format_info_present: bool,
    /// Inclusive upper bound of durably pruned event-log batches.
    pub event_log_prune_floor: i64,
    /// Cumulative encoded event payload bytes published on the volume.
    pub total_event_payload_bytes: i64,
    /// Cumulative encoded event payload bytes covered by the current checkpoint.
    pub checkpoint_total_event_bytes: i64,
    /// Age of the current checkpoint in milliseconds on the backend clock.
    pub checkpoint_age_ms: i64,
    /// Active per-volume protocol policy, if adopted (format 7+).
    pub policy: Option<VolumeProtocol>,
}

/// Server-enforced publication fence verified atomically with a publication
/// mutation, including head advance or checkpoint upsert.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationFence {
    /// Expected shared metadata format version.
    pub expected_format_version: u16,
    /// Maximum `write_requirement` supported by this binary.
    pub write_requirement: u16,
    /// Volume policy epoch validated by this writer.
    pub policy_epoch: u64,
    /// Registered client session identity.
    pub session_id: Uuid,
    /// Owner label recorded on the client session.
    pub session_owner: String,
    /// Active fencing token of the client session lease.
    pub session_fencing_token: i64,
}

/// Server-enforced maintenance fence verified atomically before destructive operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceFence {
    /// Volume policy epoch validated by this maintenance actor.
    pub policy_epoch: u64,
    /// Maintenance capabilities declared by this binary.
    pub capabilities: BTreeSet<String>,
    /// Legacy deletion-claim format version declared by this binary.
    pub deletion_format: u16,
    /// Volume format version validated by this actor.
    pub deletion_volume_format: u16,
}

/// One pre-encoded batch of events bounded to the replay envelope.
///
/// Every event in a batch belongs to the single `client_id` carried by the
/// enclosing [`PublishEventBatchRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedEventBatch {
    /// Events in application order, each with its encoded payload.
    pub events: Vec<EncodedEvent>,
    /// Total encoded payload byte count for freshness and budget accounting.
    pub payload_bytes: i64,
}

/// One domain event together with its encoded `SFS-EVT` payload.
///
/// The domain event drives atomic side-effect projections (retained trash,
/// ACL, reachability); the payload is what the backend stores and replays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedEvent {
    /// Domain event.
    pub event: MetaEvent,
    /// Encoded wire payload of `event`.
    pub payload: Vec<u8>,
}

/// Monotonic per-namespace payload upload watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PayloadUploadWatermark {
    /// 24-bit payload allocator namespace (`1..=0x00ff_ffff`).
    pub namespace: u32,
    /// Exclusive upper bound of payload counters whose upload begins are durably recorded.
    pub acked_through: u64,
}

/// Publication proof constructed only after checking the local journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachmentCut {
    pub(crate) head: u64,
    /// None identifies a volume before the first extension image is installed.
    pub(crate) revision: Option<u64>,
}

/// Coarse-grained atomic event-batch publication request.
///
/// The backend executes this as one atomic unit:
/// 1. Verify [`PublicationFence`] (format, write requirement, policy epoch, live session + fencing token).
/// 2. Check idempotency receipt when `retained_publication_digest` is present.
/// 3. Advance the dense monotonic per-volume head version for each batch in `batches`.
/// 4. Append all event rows under `(batch_version, seq_id)` for the single `client_id`.
/// 5. Co-commit side effects: retained trash authority CAS + receipt insert, ACL projection,
///    payload reachability / `PAYLOAD_PUBLICATION_FENCED` check + GC candidate enqueue,
///    and optional monotonic payload upload watermark advance.
/// 6. Emit a post-commit change notification hint only after commit succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishEventBatchRequest {
    /// Target volume identifier.
    pub volume_id: i64,
    /// Single client identity owning every event in this request (for example `client-slot:<slot>`).
    pub client_id: String,
    /// Client-observed Unix timestamp in milliseconds.
    pub client_timestamp_ms: i64,
    /// Server-enforced publication fence.
    pub fence: PublicationFence,
    /// One or more replay-bounded batches to publish atomically.
    pub batches: Vec<EncodedEventBatch>,
    /// Optional SHA-256 publication digest for idempotent recoverable-trash retry deduplication.
    pub retained_publication_digest: Option<[u8; 32]>,
    /// Verified ordinary head and attachment revision. Absent on ordinary volumes.
    pub attachment_cut: Option<AttachmentCut>,
    /// Optional quiescent payload upload watermark to advance monotonically.
    pub payload_watermark: Option<PayloadUploadWatermark>,
}

/// Result of an atomic event-batch publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishEventBatchResponse {
    /// Highest `batch_version` assigned to this publication (or the prior version if deduplicated).
    pub last_batch_version: i64,
    /// Volume head version observed after commit.
    pub head_version: i64,
    /// Published checkpoint version observed after commit.
    pub checkpoint_version: i64,
    /// Cumulative event payload bytes on the volume.
    pub total_event_payload_bytes: i64,
    /// Cumulative event payload bytes covered by the checkpoint.
    pub checkpoint_total_event_bytes: i64,
    /// Checkpoint age in milliseconds on the backend clock.
    pub checkpoint_age_ms: i64,
    /// `true` if `retained_publication_digest` matched an already-committed receipt.
    pub deduplicated: bool,
}

/// Request for one bounded, complete-batch replay page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayPageRequest {
    /// Target volume identifier.
    pub volume_id: i64,
    /// Exclusive lower bound (`batch_version > after_version`).
    pub after_version: i64,
    /// Inclusive frozen target (`batch_version <= target_version`).
    pub target_version: i64,
    /// Maximum complete batches returned in this page.
    pub max_batches: usize,
    /// Maximum cumulative response byte budget for this page.
    pub max_response_bytes: usize,
}

/// One raw event row returned in `(batch_version ASC, seq_id ASC)` order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayedEventRow {
    /// Dense monotonic batch version assigned at publication.
    pub batch_version: i64,
    /// Monotonic per-row tie-breaker within a batch.
    pub seq_id: i64,
    /// Event kind tag name.
    pub event_type: String,
    /// Encoded `SFS-EVT` (or legacy) payload bytes.
    pub event_payload: Vec<u8>,
    /// Single client identity that published this batch.
    pub client_id: String,
    /// Publishing client's timestamp in ms, when the backend returns it.
    pub client_timestamp: Option<i64>,
}

/// One bounded page of complete event batches plus retention bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayPage {
    /// Event rows ordered by `(batch_version ASC, seq_id ASC)`.
    pub rows: Vec<ReplayedEventRow>,
    /// Lowest `batch_version` in `rows`, if non-empty.
    pub first_batch_version: Option<i64>,
    /// Highest `batch_version` in `rows`, if non-empty.
    pub last_batch_version: Option<i64>,
    /// Number of complete batches in `rows`.
    pub batch_count: usize,
    /// Estimated total response bytes of `rows`.
    pub response_bytes: usize,
    /// Whether additional batches exist in `(last_batch_version, target_version]`.
    pub has_more: bool,
    /// Whether a single batch exceeded `max_response_bytes`.
    pub oversized: bool,
    /// Durable prune floor observed atomically with the page read.
    pub event_log_prune_floor: i64,
    /// Published checkpoint version observed atomically with the page read.
    pub checkpoint_version: i64,
}

/// Generic lease token with owner identity, monotonic fencing token, and server-clock expiry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseToken {
    /// Lease holder identity.
    pub owner: String,
    /// Monotonic fencing token that increments on takeover or expiry.
    pub fencing_token: i64,
    /// Lease expiration deadline on the backend clock.
    pub expires_at: Timestamp,
}

/// Serving checkpoint publication request fenced by a publication session and checkpoint lease.
#[derive(Clone, PartialEq, Eq)]
pub struct CheckpointPublishRequest {
    /// Target volume identifier.
    pub volume_id: i64,
    /// Expected shared metadata format version.
    pub metadata_format_version: u16,
    /// Observed head version at or above `checkpoint_version`.
    pub head_version: i64,
    /// Exact event-log version represented by this checkpoint.
    pub checkpoint_version: i64,
    /// Cumulative event payload bytes through `checkpoint_version`.
    pub total_event_payload_bytes: i64,
    /// Serialized serving checkpoint bytes, shared so retries and adapters never copy them.
    pub checkpoint_bytes: std::sync::Arc<Vec<u8>>,
    /// SHA-256 digest of `checkpoint_bytes`.
    pub checkpoint_sha256: [u8; 32],
    /// Serialized `FormatInfo` bytes (used only when the backend slot is empty).
    pub format_info_bytes: Vec<u8>,
    /// Declared checkpoint byte format and serving-state schema.
    pub encoding: CheckpointEncoding,
    /// Publication authority verified server-side in the same atomic step as the upsert.
    pub fence: PublicationFence,
    /// Active checkpoint coordination lease fencing this publication.
    pub lease: LeaseToken,
}

impl std::fmt::Debug for CheckpointPublishRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointPublishRequest")
            .field("volume_id", &self.volume_id)
            .field("metadata_format_version", &self.metadata_format_version)
            .field("head_version", &self.head_version)
            .field("checkpoint_version", &self.checkpoint_version)
            .field("checkpoint_bytes_len", &self.checkpoint_bytes.len())
            .field("format_info_bytes", &"<redacted>")
            .field("encoding", &self.encoding)
            .field("fence", &self.fence)
            .field("lease", &self.lease)
            .finish()
    }
}

/// Result of a fenced serving checkpoint publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointPublishResponse {
    /// Published checkpoint version.
    pub checkpoint_version: i64,
    /// Monotonic publication generation assigned by the backend.
    pub publication_generation: i64,
    /// Volume head version observed after publication.
    pub head_version: i64,
    /// Cumulative event payload bytes on the volume, observed in the same atomic step.
    pub total_event_payload_bytes: i64,
    /// Cumulative event payload bytes covered by the published checkpoint.
    pub checkpoint_total_event_bytes: i64,
    /// Age of the published checkpoint in milliseconds on the backend clock.
    pub checkpoint_age_ms: i64,
    /// Whether the backend checkpoint slot holds a `FormatInfo` record.
    pub format_info_present: bool,
}

/// Maintenance-fenced request to prune obsolete event-log batches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventLogPruneRequest {
    /// Target volume identifier.
    pub volume_id: i64,
    /// Maximum complete batches to delete in ascending order in one atomic step.
    /// A partial step advances the durable floor only through the last deleted batch.
    pub max_batches: usize,
    /// Server-enforced maintenance fence.
    pub fence: MaintenanceFence,
}

/// Result of one bounded event-log pruning step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventLogPruneResponse {
    /// Number of event rows removed in this step.
    pub pruned_rows: u64,
    /// Cumulative number of event rows pruned for the volume after this step.
    pub total_pruned_rows: u64,
    /// Durable floor after this step. With eligible batches remaining, it is the
    /// maximum of the prior floor and the last deleted batch (or the prior floor
    /// if nothing was deleted). With none remaining, it advances to the safe target.
    pub new_prune_floor: i64,
    /// Minimum of the published checkpoint version and any retained snapshot
    /// source floor, observed in the same atomic step.
    pub safe_target_floor: i64,
    /// Whether complete batches remain at or below `safe_target_floor`.
    pub more_remaining: bool,
}

/// Request to register a new client session lease on a volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRegistrationRequest {
    /// Target volume identifier.
    pub volume_id: i64,
    /// Process-local session UUID.
    pub session_id: Uuid,
    /// Session owner label (for example `client-slot:<slot>` or `janitor:<pid>`).
    pub owner: String,
    /// Client build version string.
    pub build: String,
    /// Declared protocol capabilities of this binary.
    pub capabilities: SessionCapabilities,
    /// Volume policy epoch validated by this binary.
    pub policy_epoch: u64,
    /// Requested lease TTL enforced on the backend clock.
    pub ttl: Duration,
}

/// Active client session lease returned by registration or renewal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLease {
    /// Process-local session UUID.
    pub session_id: Uuid,
    /// Session owner label.
    pub owner: String,
    /// Monotonic fencing token that increments on expiry or close.
    pub fencing_token: i64,
    /// Policy epoch stamped on the session.
    pub policy_epoch: u64,
    /// Lease expiration timestamp on the backend clock.
    pub expires_at: Timestamp,
}

/// Notification channel domain to watch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChangeNotificationScope {
    /// Metadata version / event-log publication hints for a volume.
    Metadata,
    /// Cross-client file-lock state change hints for a volume.
    FileLocks,
}

/// Kind of hint delivered by a change-notification subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeNotificationKind {
    /// A peer published new metadata; `observed_version` is an optional hint.
    MetadataChanged {
        /// Hint version from the notification payload, if supplied.
        observed_version: Option<i64>,
    },
    /// A peer changed a file-lock lease on `ino` (or `None` for a broad invalidation).
    FileLockChanged {
        /// Inode whose lock changed, if supplied.
        ino: Option<Ino>,
    },
    /// The underlying watch stream reconnected; callers MUST perform a safety refresh poll.
    Reconnected,
}

/// One at-least-once, coalescable notification hint delivered by a backend watch stream.
///
/// Notifications are strictly hints: correctness never depends on delivery, and
/// reconnects emit [`ChangeNotificationKind::Reconnected`] so callers run a
/// safety refresh against the authoritative version / lock state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeNotification {
    /// Volume that emitted the notification.
    pub volume_id: i64,
    /// Notification payload or reconnect signal.
    pub kind: ChangeNotificationKind,
}

/// Paired, never-reused `(inode, payload)` allocator namespaces minted for one client root.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AllocatorNamespacePair {
    /// 24-bit inode allocator namespace (`1..=0x00ff_ffff`).
    pub inode_namespace: u32,
    /// 24-bit payload allocator namespace (`1..=0x00ff_ffff`, distinct from `inode_namespace`).
    pub payload_namespace: u32,
}

/// Atomic compare-and-set update for shared [`VolumeSettings`].
///
/// On revision match, the backend atomically stores `next_settings`, advances
/// the volume head version, appends [`MetaEvent::SetVolumeSettings`], and emits
/// a post-commit metadata change notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeSettingsCasRequest {
    /// Target volume identifier.
    pub volume_id: i64,
    /// Expected current `VolumeSettings.revision`.
    pub expected_revision: u64,
    /// Replacement settings carrying `expected_revision + 1`.
    pub next_settings: VolumeSettings,
    /// Client identity recorded on the appended `SetVolumeSettings` event.
    pub client_id: String,
    /// Client-observed Unix timestamp in milliseconds.
    pub client_timestamp_ms: i64,
    /// Server-enforced publication fence.
    pub fence: PublicationFence,
}

/// Outcome of a shared [`VolumeSettings`] compare-and-set update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeSettingsCasOutcome {
    /// Update committed and published at `batch_version`.
    Applied {
        /// Persisted settings.
        settings: VolumeSettings,
        /// Assigned event-log batch version for `MetaEvent::SetVolumeSettings`.
        batch_version: i64,
    },
    /// Stored revision differed from `expected_revision`; no state was changed.
    RevisionConflict {
        /// Current authoritative settings observed in the shared backend.
        current: VolumeSettings,
    },
}

/// Mutable S3 object-store fields updated by `studiofs umeta`.
///
/// `Debug` redacts `access_key` and `secret_key` so credentials never appear in logs.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SharedS3SettingsPatch {
    /// Replacement S3 endpoint URL, if changed.
    pub endpoint: Option<String>,
    /// Replacement S3 bucket name, if changed.
    pub bucket: Option<String>,
    /// Replacement S3 access key, if changed.
    pub access_key: Option<String>,
    /// Replacement S3 secret key, if changed.
    pub secret_key: Option<String>,
    /// Replacement S3 region, if changed.
    pub region: Option<String>,
    /// Optional trash retention days update applied atomically in the same operation.
    pub trash_days: Option<u32>,
}

impl std::fmt::Debug for SharedS3SettingsPatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedS3SettingsPatch")
            .field(
                "endpoint",
                &self
                    .endpoint
                    .as_deref()
                    .map(crate::schema::redact_endpoint_for_debug),
            )
            .field("bucket", &self.bucket)
            .field(
                "access_key",
                &self.access_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "secret_key",
                &self.secret_key.as_ref().map(|_| "<redacted>"),
            )
            .field("region", &self.region)
            .field("trash_days", &self.trash_days)
            .finish()
    }
}

/// Request to atomically update mutable shared S3 settings (and optionally trash days) for `umeta`.
#[derive(Clone, PartialEq, Eq)]
pub struct SharedS3SettingsUpdateRequest {
    /// Target volume identifier.
    pub volume_id: i64,
    /// Expected immutable volume UUID verified before writing.
    pub expected_uuid: String,
    /// Fields to update (credentials redacted in `Debug`).
    pub patch: SharedS3SettingsPatch,
    /// When `--endpoint` or `--bucket` is updated, the verified `(endpoint, bucket)`
    /// pair that the patched format must match before committing.
    pub expected_s3_target: Option<(String, String)>,
    /// Client identity recorded when `patch.trash_days` emits `MetaEvent::SetVolumeSettings`.
    pub client_id: String,
    /// Client-observed Unix timestamp in milliseconds.
    pub client_timestamp_ms: i64,
    /// Server-enforced publication fence.
    pub fence: PublicationFence,
}

impl std::fmt::Debug for SharedS3SettingsUpdateRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_target = self
            .expected_s3_target
            .as_ref()
            .map(|(endpoint, bucket)| (crate::schema::redact_endpoint_for_debug(endpoint), bucket));
        f.debug_struct("SharedS3SettingsUpdateRequest")
            .field("volume_id", &self.volume_id)
            .field("expected_uuid", &self.expected_uuid)
            .field("patch", &self.patch)
            .field("expected_s3_target", &redacted_target)
            .field("client_id", &self.client_id)
            .field("client_timestamp_ms", &self.client_timestamp_ms)
            .field("fence", &self.fence)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_s3_settings_update_request_debug_redacts_expected_s3_target_endpoint() {
        let request = SharedS3SettingsUpdateRequest {
            volume_id: 7,
            expected_uuid: "uuid-1".into(),
            patch: SharedS3SettingsPatch {
                endpoint: Some(
                    "https://patch-user:patch-pass@s3.example.test/p?token=patch-tok#patch-frag"
                        .into(),
                ),
                bucket: Some("new-bucket".into()),
                access_key: Some("ak-secret".into()),
                secret_key: Some("sk-secret".into()),
                region: None,
                trash_days: None,
            },
            expected_s3_target: Some((
                "https://target-user:target-pass@s3.example.test/p?token=target-tok#target-frag"
                    .into(),
                "new-bucket".into(),
            )),
            client_id: "cli-umeta".into(),
            client_timestamp_ms: 1_700_000_000_000,
            fence: PublicationFence {
                expected_format_version: 3,
                write_requirement: 1,
                policy_epoch: 1,
                session_id: Uuid::nil(),
                session_owner: "cli-umeta".into(),
                session_fencing_token: 1,
            },
        };

        let rendered = format!("{request:?}");
        for secret in [
            "patch-user",
            "patch-pass",
            "patch-tok",
            "patch-frag",
            "target-user",
            "target-pass",
            "target-tok",
            "target-frag",
            "ak-secret",
            "sk-secret",
        ] {
            assert!(
                !rendered.contains(secret),
                "Debug output leaked {secret:?}: {rendered}"
            );
        }
        assert!(
            rendered.contains("expected_s3_target: Some((\"<redacted>\", \"new-bucket\"))"),
            "{rendered}"
        );
        assert!(rendered.contains("new-bucket"), "{rendered}");

        let clean = SharedS3SettingsUpdateRequest {
            expected_s3_target: Some(("https://s3.example.test".into(), "new-bucket".into())),
            ..request
        };
        let rendered_clean = format!("{clean:?}");
        assert!(
            rendered_clean.contains("https://s3.example.test"),
            "{rendered_clean}"
        );
    }
}
