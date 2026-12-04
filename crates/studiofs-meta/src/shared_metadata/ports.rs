//! Backend-neutral shared metadata port traits.
//!
//! Design rules enforced by this module:
//! - Every trait is object-safe (`Send + Sync`) and returns [`SharedMetadataFuture`]
//!   so background workers, bootstrap paths, and CLI commands can drive any
//!   async adapter (PostgreSQL via `PgRemoteRuntime`, or a future Redis/Kvrocks
//!   adapter) without foreground blocking or extra crate dependencies.
//! - Every remote-facing method accepts [`RemoteCallContext`] carrying a
//!   monotonic deadline and cooperative [`tokio_util::sync::CancellationToken`].
//! - **No trait method has a default body.** Safety-sensitive fencing,
//!   idempotency, lease, and notification contracts must never degrade silently
//!   into no-ops; an adapter that cannot uphold a primitive fails closed with
//!   [`crate::shared_metadata::SharedMetadataError::UnsupportedCapability`].
//! - Mounted foreground I/O **never** calls these ports; they are invoked only
//!   from background replication/checkpoint/lease workers, bootstrap/discover,
//!   and CLI admin/maintenance commands.
//!
//! Maintenance-fenced destructive operations for Snapshot v2 and Janitor GC
//! remain on the existing port seams in [`crate::snapshot_ports`] and
//! [`crate::janitor::JanitorMetadataSession`] rather than being duplicated
//! here; those seams are part of the same shared metadata protocol surface and
//! must uphold the same [`crate::shared_metadata::MaintenanceFence`] contract.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use uuid::Uuid;

use crate::client_sessions::ClientSession;
use crate::schema::{
    FileLockLease, FileLockLeaseAcquireOutcome, FileLockLeaseReleaseOutcome,
    FileLockLeaseRenewOutcome, FormatInfo, HardLockKind,
};
use crate::trash::VolumeSettings;
use crate::types::Ino;
use crate::volume_protocol::VolumeProtocol;

use super::capabilities::SharedBackendProfile;
use super::error::SharedMetadataResult;
use super::types::{
    AllocatorNamespacePair, ChangeNotification, ChangeNotificationScope, CheckpointPublishRequest,
    CheckpointPublishResponse, CompatibleCheckpointQuery, CompatibleCheckpointResult,
    EventLogPruneRequest, EventLogPruneResponse, LeaseToken, PayloadUploadWatermark,
    PublishEventBatchRequest, PublishEventBatchResponse, RemoteCallContext, ReplayPage,
    ReplayPageRequest, SessionLease, SessionRegistrationRequest, SharedS3SettingsUpdateRequest,
    SharedVolumeIdentity, VolumeHeadState, VolumeSettingsCasOutcome, VolumeSettingsCasRequest,
};

/// Object-safe boxed future returned by asynchronous shared metadata port methods.
pub type SharedMetadataFuture<'a, T> =
    Pin<Box<dyn Future<Output = SharedMetadataResult<T>> + Send + 'a>>;

/// Volume identity, protocol policy, and bootstrap checkpoint discovery port.
pub trait SharedVolumeBootstrapPort: Send + Sync {
    /// Returns the static primitive profile supported by this backend adapter.
    fn backend_profile(&self) -> SharedBackendProfile;

    /// Resolves a volume's numeric ID, immutable UUID, format version, and `FormatInfo`.
    fn resolve_volume<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SharedVolumeIdentity>;

    /// Reads the per-volume protocol policy record (`volume_protocol`), if present.
    fn read_volume_protocol<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<VolumeProtocol>>;

    /// Atomically reads the newest compatible published serving checkpoint,
    /// its payload, the remote head version, and the durable event-log prune floor.
    fn read_compatible_checkpoint<'a>(
        &'a self,
        volume_id: i64,
        query: &'a CompatibleCheckpointQuery,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CompatibleCheckpointResult>;
}

/// Atomic event-batch publication and bounded event-log replay port.
pub trait SharedEventLogPort: Send + Sync {
    /// Atomically verifies the publication fence, advances the dense monotonic
    /// per-volume head version, appends the single-client event batch(es),
    /// co-commits retained trash authority/receipts, ACL projection, payload
    /// reachability/GC fencing, and optional payload watermark, and emits a
    /// post-commit change notification hint.
    ///
    /// Keeping this as one coarse-grained call preserves the PostgreSQL
    /// 14-statement publication budget and allows non-SQL backends to execute
    /// it as a single atomic scripted CAS.
    fn publish_event_batch<'a>(
        &'a self,
        request: &'a PublishEventBatchRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, PublishEventBatchResponse>;

    /// Reads a consistent snapshot of the volume's head version, checkpoint
    /// freshness metrics, durable prune floor, and active protocol policy.
    fn read_head_state<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeHeadState>;

    /// Reads one bounded page of complete event batches in `(batch_version, seq_id)`
    /// order within `(after_version, target_version]`, coordinated against
    /// concurrent event-log pruning so cursors below the prune floor return
    /// [`crate::shared_metadata::SharedMetadataError::RebootstrapRequired`].
    fn read_event_page<'a>(
        &'a self,
        request: &'a ReplayPageRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ReplayPage>;
}

/// Lease-fenced serving checkpoint publication and maintenance-fenced event-log pruning port.
pub trait SharedCheckpointPort: Send + Sync {
    /// Attempts to claim or renew the single-flight per-volume checkpoint lease.
    /// Returns `Ok(None)` when another owner holds a live lease.
    fn claim_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>>;

    /// Releases a held checkpoint lease only if `owner` and `fencing_token` still match.
    fn release_checkpoint_lease<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()>;

    /// Atomically publishes a serving checkpoint if the caller's lease is active,
    /// the format matches, and `checkpoint_version` advances monotonically.
    fn publish_checkpoint<'a>(
        &'a self,
        request: &'a CheckpointPublishRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CheckpointPublishResponse>;

    /// Maintenance-fenced bounded pruning of complete event-log batches up to
    /// `min(checkpoint_version, snapshot_source_floor)` with monotonic floor advance.
    fn prune_event_log<'a>(
        &'a self,
        request: &'a EventLogPruneRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, EventLogPruneResponse>;
}

/// Client session lease registration, heartbeat, fencing, and inspection port.
pub trait SharedSessionPort: Send + Sync {
    /// Registers a new session lease on the backend clock with initial fencing token `1`.
    fn register_session<'a>(
        &'a self,
        request: &'a SessionRegistrationRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease>;

    /// Renews a session lease on the backend clock, incrementing its fencing
    /// token if the prior lease had already expired and monotonically advancing
    /// `policy_epoch`.
    fn renew_session<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a SessionLease,
        policy_epoch: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease>;

    /// Closes a session owned by `owner`, expiring its lease and incrementing
    /// its fencing token so in-flight publications are fenced.
    fn close_session<'a>(
        &'a self,
        volume_id: i64,
        session_id: Uuid,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()>;

    /// Lists all recorded sessions for a volume with active status evaluated on
    /// the backend clock.
    fn list_sessions<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<ClientSession>>;

    /// Prunes sessions expired for longer than `retention`, bounded to `max_sessions`.
    fn prune_expired_sessions<'a>(
        &'a self,
        volume_id: i64,
        retention: Duration,
        max_sessions: usize,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64>;
}

/// Cross-client hard file-lock lease port (extraction owned by SFS-1037).
pub trait SharedFileLockPort: Send + Sync {
    /// Reads the current authoritative file-lock lease for `ino`, if any.
    fn read_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<FileLockLease>>;

    /// Attempts to acquire a shared or exclusive file-lock lease on `ino`.
    fn acquire_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        kind: HardLockKind,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseAcquireOutcome>;

    /// Renews an existing file-lock lease if `owner` and `expected_generation` still match.
    fn renew_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        expected_generation: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseRenewOutcome>;

    /// Releases `owner`'s hold on the file-lock lease for `ino`.
    fn release_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseReleaseOutcome>;
}

/// Active subscription stream yielding best-effort change notification hints.
pub trait SharedChangeSubscription: Send {
    /// Awaits the next coalesced notification hint or reconnect signal, bounded by `ctx`.
    fn next_notification<'a>(
        &'a mut self,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ChangeNotification>;
}

/// Push change-notification subscription port.
///
/// Notifications are at-least-once hints only; correctness relies on bounded
/// version polling and a mandatory safety refresh whenever a subscription
/// reports [`crate::shared_metadata::ChangeNotificationKind::Reconnected`].
pub trait SharedChangeNotificationPort: Send + Sync {
    /// Opens a watch subscription for `volume_id` and `scope`.
    fn subscribe<'a>(
        &'a self,
        volume_id: i64,
        scope: ChangeNotificationScope,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Box<dyn SharedChangeSubscription>>;
}

/// Monotonic client-slot, paired allocator namespace, and payload watermark port.
pub trait SharedAllocatorPort: Send + Sync {
    /// Atomically reserves the next monotonic, never-reused per-volume client slot.
    fn reserve_client_slot<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64>;

    /// Atomically mints a distinct, never-reused `(inode, payload)` namespace pair.
    fn reserve_allocator_namespaces<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, AllocatorNamespacePair>;

    /// Monotonically advances the durable payload upload watermark for `watermark.namespace`.
    /// Must never regress or delete an existing watermark row.
    fn advance_payload_upload_watermark<'a>(
        &'a self,
        volume_id: i64,
        watermark: PayloadUploadWatermark,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64>;
}

/// Shared [`VolumeSettings`] revision CAS and `umeta` S3 settings update port.
pub trait SharedVolumeSettingsPort: Send + Sync {
    /// Reads the current shared [`VolumeSettings`] for `volume_id`.
    fn read_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettings>;

    /// Atomically updates [`VolumeSettings`] when `expected_revision` matches,
    /// advancing the volume head version, appending `MetaEvent::SetVolumeSettings`,
    /// and emitting a post-commit metadata change notification.
    fn compare_and_set_volume_settings<'a>(
        &'a self,
        request: &'a VolumeSettingsCasRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettingsCasOutcome>;

    /// Atomically updates mutable S3 settings in shared `FormatInfo` for `umeta`.
    ///
    /// An S3-only update emits no metadata event or change notification; mounted
    /// clients pick up credential/endpoint changes during their poll refresh and
    /// invoke `SharedS3CredentialsObserver` when the key pair changes. When
    /// `patch.trash_days` is `Some`, the same atomic step also updates
    /// `VolumeSettings`, appends `MetaEvent::SetVolumeSettings`, and notifies.
    fn update_shared_s3_settings<'a>(
        &'a self,
        request: &'a SharedS3SettingsUpdateRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FormatInfo>;
}
