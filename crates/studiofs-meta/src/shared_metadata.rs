//! Backend-neutral shared metadata protocol and capability contracts.
//!
//! This module defines the domain-granularity port traits, typed errors,
//! backend primitive profile, and diagnostic aliases that decouple replicated
//! metadata orchestration from PostgreSQL so a non-SQL backend (such as
//! Redis/Kvrocks) can implement the same consistency and fencing guarantees.
//!
//! # Architecture Invariants
//!
//! - **Local-first foreground path:** Mounted foreground metadata reads and
//!   writes use local `redb`. These ports serve background workers,
//!   bootstrap/discover, and CLI admin or maintenance commands. The existing
//!   foreground exception is cross-client hard file locks: `flock` acquire and
//!   release wait for the shared backend within the remote lock command deadline.

//! - **Coarse-grained atomic ports:** Multi-record invariants (such as fenced
//!   event-batch publication with retained-trash authority, ACL projection, and
//!   payload reachability fencing) are expressed as single atomic port calls
//!   rather than generic transaction or KV APIs.
//! - **No default trait methods:** Safety-sensitive contracts never silently
//!   degrade to no-ops; adapters lacking a required primitive fail closed with
//!   [`SharedMetadataError::UnsupportedCapability`](crate::shared_metadata::SharedMetadataError::UnsupportedCapability).
//! - **ADR 0018 reuse:** Protocol read/write/maintenance capabilities and
//!   per-volume policies stay in [`crate::compat`] and [`crate::volume_protocol`].
//!   [`SharedBackendProfile`](crate::shared_metadata::SharedBackendProfile) describes only backend storage primitives.
//! - **Maintenance ports:** Destructive Snapshot v2 and Janitor GC operations
//!   remain on [`crate::snapshot_ports`] and
//!   [`crate::janitor::JanitorMetadataSession`] and share the same
//!   [`MaintenanceFence`](crate::shared_metadata::MaintenanceFence) contract.

/// Backend-neutral administration port for the CLI admin commands.
pub mod admin;
pub(crate) mod byos;
/// Backend-primitive capability descriptor (`SharedBackendProfile`).
pub mod capabilities;
/// Backend-neutral checkpoints, bootstrap selection, pruning, and volume policy.
pub mod checkpoints;
/// Backend-neutral distributed lock leases, notification lifecycle, and worker management.
pub mod coordination;
/// Backend-neutral aliases for synchronization lifecycle and diagnostics.
pub mod diagnostics;
#[cfg(any(feature = "postgres", feature = "redis"))]
pub mod doctor;
/// Typed, redacted error surface (`SharedMetadataError`).
pub mod error;
/// Backend-neutral Snapshot v2, Janitor/GC, trash authority, volume settings, ACL, and crypto policies.
pub mod lifecycle;
/// Object-safe asynchronous shared metadata port traits (no default bodies).
pub mod ports;
/// Backend-neutral replication coordinator, event projection, and bounded replay.
pub mod replication;
/// Request, response, fence, and call-context domain types.
pub mod types;

#[cfg(test)]
mod tests;

pub use capabilities::{SharedBackendPrimitive, SharedBackendProfile};
pub use diagnostics::{
    SharedSyncDiagnostics, SharedSyncFailure, SharedSyncLifecycle, SharedSyncPageDiagnostics,
    SharedSyncStatus, SharedSyncWriteAuthorityReason,
};
pub use error::{
    CancellationCause, MaintenanceFenceReason, PublicationFenceReason, RedactedBackendMessage,
    RetainedAuthorityRejection, SharedMetadataError, SharedMetadataResult,
};
pub use ports::{
    SharedAllocatorPort, SharedChangeNotificationPort, SharedChangeSubscription,
    SharedCheckpointPort, SharedEventLogPort, SharedFileLockPort, SharedJanitorLockPort,
    SharedMetadataFuture, SharedRetainedAuthorityPort, SharedSessionPort,
    SharedVolumeBootstrapPort, SharedVolumeSettingsPort,
};
pub use types::{
    AllocatorNamespacePair, ChangeNotification, ChangeNotificationKind, ChangeNotificationScope,
    CheckpointPublishRequest, CheckpointPublishResponse, CompatibleCheckpointQuery,
    CompatibleCheckpointResult, EncodedEvent, EncodedEventBatch, EventLogPruneRequest,
    EventLogPruneResponse, LeaseToken, MaintenanceFence, PayloadUploadWatermark, PublicationFence,
    PublishEventBatchRequest, PublishEventBatchResponse, RemoteCallContext, ReplayPage,
    ReplayPageRequest, ReplayedEventRow, SessionLease, SessionRegistrationRequest,
    SharedS3SettingsPatch, SharedS3SettingsUpdateRequest, SharedVolumeIdentity, VolumeHeadState,
    VolumeSettingsCasOutcome, VolumeSettingsCasRequest,
};
