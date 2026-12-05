//! Backend-neutral shared metadata port traits.
//!
//! Design rules enforced by this module:
//! - Every trait is object-safe (`Send + Sync`) and returns [`SharedMetadataFuture`]
//!   so background workers, bootstrap paths, and CLI commands can drive any
//!   async adapter (PostgreSQL via `PgRemoteRuntime`, or a future Redis/Kvrocks
//!   adapter) without extra crate dependencies.
//! - Every remote-facing method accepts [`RemoteCallContext`] carrying a
//!   monotonic deadline and cooperative [`tokio_util::sync::CancellationToken`].
//! - **No trait method has a default body.** Safety-sensitive fencing,
//!   idempotency, lease, and notification contracts must never degrade silently
//!   into no-ops; an adapter that cannot uphold a primitive fails closed with
//!   [`crate::shared_metadata::SharedMetadataError::UnsupportedCapability`].
//! - Local `redb` serves foreground metadata reads and writes. These ports
//!   serve background workers, bootstrap/discover, and CLI admin/maintenance
//!   commands. Cross-client hard file locks are the existing foreground
//!   exception: `flock` acquire and release wait for the shared backend within
//!   the remote lock command deadline. SFS-1037 owns extraction of that path.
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
use crate::compat::ClientCapabilities;
use crate::schema::{
    FileLockLease, FileLockLeaseAcquireOutcome, FileLockLeaseReleaseOutcome,
    FileLockLeaseRenewOutcome, FormatInfo, HardLockKind,
};
use crate::trash::VolumeSettings;
use crate::types::Ino;
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, VolumeProtocol,
};

use super::capabilities::SharedBackendProfile;
use super::error::SharedMetadataResult;
use super::types::{
    AllocatorNamespacePair, ChangeNotification, ChangeNotificationScope, CheckpointPublishRequest,
    CheckpointPublishResponse, CompatibleCheckpointQuery, CompatibleCheckpointResult,
    EventLogPruneRequest, EventLogPruneResponse, LeaseToken, PayloadUploadWatermark,
    PublicationFence, PublishEventBatchRequest, PublishEventBatchResponse, RemoteCallContext,
    ReplayPage, ReplayPageRequest, SessionLease, SessionRegistrationRequest,
    SharedS3SettingsUpdateRequest, SharedVolumeIdentity, VolumeHeadState, VolumeSettingsCasOutcome,
    VolumeSettingsCasRequest,
};

/// Object-safe boxed future returned by asynchronous shared metadata port methods.
pub type SharedMetadataFuture<'a, T> =
    Pin<Box<dyn Future<Output = SharedMetadataResult<T>> + Send + 'a>>;

/// Volume identity, protocol cutover, and bootstrap checkpoint discovery port.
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

    /// Inspects readiness for a feature cutover without modifying shared state.
    ///
    /// Uses the stored policy, live session and shared readiness observations,
    /// the actor's capabilities, and any observations of local unpublished work.
    /// The report is advisory and grants no authority to execute the cutover.
    fn inspect_cutover_dry_run<'a>(
        &'a self,
        volume_id: i64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport>;

    /// Executes Expand, Migrate, Activate, Deactivate, or Contract by epoch CAS.
    ///
    /// In one atomic server-side operation, compares `expected_epoch`, rechecks
    /// readiness using current shared state and sessions, verifies that
    /// previously admitted maintenance has drained before changing maintenance
    /// requirements, and commits the policy, fencing epoch, and audit record.
    /// An unchanged policy keeps its epoch. A stale epoch returns
    /// `PolicyEpochConflict` (mapped to `ProtocolRejection::EpochConflict`, as
    /// PostgreSQL reports it) and a readiness blocker returns `CutoverRefused`.
    /// Both failures leave the policy intact.
    /// `actor_id` identifies the operator in the policy change audit record.
    /// Contract marks the feature retired on this volume and performs no schema DDL.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the existing cutover operation"
    )]
    fn execute_feature_cutover<'a>(
        &'a self,
        volume_id: i64,
        expected_epoch: u64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        actor_id: &'a str,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport>;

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
    /// Checks the live session and policy epoch after local encoding negotiation
    /// fails, without publishing any events.
    fn validate_publication_session<'a>(
        &'a self,
        volume_id: i64,
        fence: &'a PublicationFence,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()>;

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

    /// Publishes a serving checkpoint with server-side verification of the
    /// publication fence, active checkpoint lease, matching format, and
    /// monotonic checkpoint version in the same atomic step as the upsert.
    ///
    /// If the backend also prunes superseded checkpoint encodings in this step,
    /// it must atomically verify the maintenance epoch and required maintenance
    /// capabilities before deleting them. A maintenance policy refusal leaves
    /// the superseded encodings in place and allows the fenced upsert to commit.
    fn publish_checkpoint<'a>(
        &'a self,
        request: &'a CheckpointPublishRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CheckpointPublishResponse>;

    /// Atomically verifies the maintenance fence, deletes up to `max_batches`
    /// complete batches in ascending order, and updates the durable prune floor.
    ///
    /// Only versions at or below the safe target are eligible. The target is the
    /// minimum of the published checkpoint version and any retained snapshot
    /// source floor. If eligible batches remain, advance only through the
    /// highest deleted batch, or keep the old floor if none were deleted. Once
    /// no eligible batches remain, advance to the safe target. The floor never
    /// regresses.
    ///
    /// Returns `Ok(None)` when nothing is eligible or another pruner currently
    /// holds the per-volume prune exclusion. Deletion and the floor advance are
    /// one atomic step that replay readers observe atomically with their page
    /// read (see [`SharedEventLogPort::read_event_page`]), so a reader never
    /// receives a page with a pruned hole.
    fn prune_event_log<'a>(
        &'a self,
        request: &'a EventLogPruneRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<EventLogPruneResponse>>;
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
///
/// This is the existing foreground exception to local-only metadata serving.
/// When cross-client hard locks are enabled, `flock` acquire and release wait
/// synchronously for the shared backend within the remote lock command deadline.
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

/// Shared recoverable-trash authority inspection port.
///
/// Atomic admission and transition of retained-entry authority rows happen
/// inside [`SharedEventLogPort::publish_event_batch`]. This narrow read-only
/// port lets the backend-neutral retained lifecycle sweep and conflict
/// classifier inspect authoritative retained records without SQL.
pub trait SharedRetainedAuthorityPort: Send + Sync {
    /// Lists all authoritative retained-entry records for `volume_id` in
    /// ascending receipt order.
    fn list_retained_authority<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<crate::trash::RetainedEntry>>;

    /// Reads the authoritative retained-entry records matching `receipts`.
    fn read_retained_authority_receipts<'a>(
        &'a self,
        volume_id: i64,
        receipts: &'a [Ino],
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<crate::trash::RetainedEntry>>;
}

/// Global per-volume janitor exclusion lease port (SFS-1037).
///
/// PostgreSQL retains its session-scoped advisory lock (`pg_janitor_lock_key`)
/// in `pg_engine/janitor.rs` because the lock is bound directly to the janitor
/// session's TCP connection. Non-SQL shared metadata backends (such as
/// Redis/Kvrocks) lack session-bound advisory locks and implement this port as
/// a renewable, monotonically fenced single-flight lease using the policy in
/// [`crate::shared_metadata::coordination::leases`].
pub trait SharedJanitorLockPort: Send + Sync {
    /// Attempts to claim the per-volume janitor lock lease for `owner` with `ttl`.
    ///
    /// Returns `Ok(None)` when another owner holds a live lease. When a prior
    /// lease has expired, the backend MUST advance `fencing_token` monotonically
    /// before granting ownership so stale holders remain fenced.
    fn try_acquire_janitor_lock<'a>(
        &'a self,
        volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>>;

    /// Renews a held janitor lock lease only if `lease.owner` and
    /// `lease.fencing_token` still match and the lease has not expired.
    ///
    /// Returns `Ok(None)` when ownership or fencing was lost.
    fn renew_janitor_lock<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>>;

    /// Releases a held janitor lock lease only if `lease.owner` and
    /// `lease.fencing_token` still match.
    ///
    /// Returns `Ok(true)` if released, or `Ok(false)` if the lease was already
    /// expired, absent, or owned by another holder/fencing token. A released
    /// lease keeps its token as an expired record, so the next acquisition
    /// advances it and an old token never matches a later lease.
    fn release_janitor_lock<'a>(
        &'a self,
        volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, bool>;
}
