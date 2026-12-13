//! Backend-neutral replication coordinator, event projection, and bounded replay (SFS-1035).
//!
//! This module contains the storage-agnostic local-first replication machinery
//! shared across metadata backends:
//! - Local journal range algebra, durable cursor tracking, and pending window state (`local_state`).
//! - Event projection, conflict reconciliation, and decoded batch application (`remote_apply`).
//! - Bounded event batching, retained child-purge grouping, and retry digests (`batching`).
//! - Client session lifecycle, heartbeats, and single-flight refresh (`sessions`).
//! - Local inode/payload allocator windows and watermark capture (`allocator`).
//! - Retained trash lifecycle sweeps and terminal conflict classification (`retained`).
//! - Shared S3 credential refresh and observer delivery (`s3_credentials`).
//! - Flush orchestration and frozen-target pull/replay state machine (`coordinator`).
//!
//! Every remote interaction is expressed solely through the SFS-1034 port traits
//! in [`crate::shared_metadata::ports`]; this module has no backend-specific
//! transport or database driver dependencies.

/// Backend-neutral local inode/payload allocator window management and watermark capture.
pub(crate) mod allocator;
/// Backend-neutral bounded event batching, child-purge grouping, and publication digests.
pub(crate) mod batching;
/// Backend-neutral flush orchestration, frozen-target catch-up, and bounded replay state machine.
pub(crate) mod coordinator;
mod flush;
pub(crate) mod journal;
/// Backend-neutral local journal cursor, range algebra, and pending window state.
pub(crate) mod local_state;
pub(crate) mod projection;
/// Backend-neutral local journal projection, conflict resolution, and replay application.
pub(crate) mod remote_apply;
pub(crate) mod replay;
/// Backend-neutral retained trash lifecycle sweeps and terminal conflict classification.
pub(crate) mod retained;
/// Backend-neutral shared S3 credential refresh and observer delivery.
pub(crate) mod s3_credentials;
/// Backend-neutral client session lifecycle, heartbeats, and single-flight refresh.
pub(crate) mod sessions;

pub use remote_apply::validate_event_batch_client;
pub use retained::RetainedLifecycleSweep;
