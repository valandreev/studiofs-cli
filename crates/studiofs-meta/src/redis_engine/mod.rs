//! Redis-compatible shared metadata engine (SFS-1043).
//!
//! Implements the ADR 0020 keyspace, `studiofs_meta_v1` Lua library, atomic
//! event-batch publication with SFS-1014 fencing and co-committed side effects,
//! bounded ordered replay with prune-floor coordination, and retry-safe
//! unknown-outcome reconciliation over standalone Redis OSS (>= 8.0.3) and
//! Valkey (>= 8.1.3).

#![forbid(unsafe_code)]
#![warn(missing_docs)]

/// Connects a volume's `RedisConfig` binding to an admitted adapter (SFS-1048).
pub mod binding;
/// Deployment layout validation, explicit installation, sessions, and counters.
pub mod bootstrap;
/// Chunked lease-fenced serving checkpoints, reader pins, reaping, and pruning (SFS-1044).
pub mod checkpoint;
/// Feature cutover readiness read and atomic epoch CAS (SFS-1170).
pub mod cutover;
/// Thread-safe performance and size diagnostics recorder.
pub mod diagnostics;
/// Fenced file-lock leases: `FCALL` builders, decoders, and `SharedFileLockPort` (SFS-1045).
pub mod file_locks;
/// Redis `JanitorRemoteBackend` for one volume: deletion claims, settlement, candidates, sweep checkpoints (SFS-1047 WU4).
pub mod janitor_backend;
/// Fenced Janitor lock over `gc:lock` and its ambiguous-outcome reconciliation (SFS-1045 WU2).
pub mod janitor_lock;
/// Versioned `{global}` and `{v:<vol_id>}` keyspace and layout validator.
pub mod keyspace;
/// Embedded `studiofs_meta_v1` Lua 5.1 library, command builders, and decoders.
pub mod lua_library;
/// Maintenance-activity probe gating feature cutover (SFS-1045 WU4).
pub mod maintenance_probe;
/// Redis `SharedMetadataAdminBackend` for the CLI admin commands (SFS-1048).
pub mod metadata_admin;
/// Redis Pub/Sub change notifications over `ch:meta` / `ch:lock` (SFS-1046).
pub mod notifications;
/// Atomic event-batch publication with SFS-1014 fencing and co-committed state.
pub mod publish;
/// Retry-safe unknown-outcome reconciliation state machine.
pub mod reconcile;
/// Bounded ordered replay planner and head-state reader.
pub mod replay;
/// Retained trash authority: load seeding, lifecycle sweep, and bounded pruners (SFS-1047 WU2).
pub mod retained;
/// `SharedSessionPort` for the Redis backend: leases, listing, bounded pruning (SFS-1045 WU3).
pub mod sessions;
/// VolumeSettings (tags 19–21), `umeta` S3 settings, and retained authority.
pub mod settings;
/// Backend-neutral shared metadata port adapter (`RedisEventLogAdapter`).
pub mod shared_adapter;
/// Snapshot v2 cleanup claims and mount leases (SFS-1047 WU6).
pub mod snapshot_leases;
/// Snapshot v2 automatic policies: generation CAS, evaluator lease, idempotent slots (SFS-1047 WU6).
pub mod snapshot_policy;
/// Snapshot v2 catalog, creation jobs, cut capture, and payload proofs (SFS-1047 WU5).
pub mod snapshots;
/// Object-safe Redis command transport seam and error/deadline mapping.
pub mod transport;
/// Upload-fragment ledger and fenced payload deletion claims on `gc:uploads` (SFS-1047 WU3).
pub mod upload_ledger;
/// Redis `SharedVolumeAdminBackend` for the `quota`, `trash-days`, `compression` and `umeta` CLI commands (SFS-1048).
pub mod volume_admin;
/// Exact RESP2/RESP3 wire-size arithmetic and protocol size ceilings.
pub mod wire_bytes;

pub use checkpoint::CheckpointReapSummary;
pub use diagnostics::{
    RedisDiagnosticsRecorder, RedisDiagnosticsSnapshot, RedisPublishMetrics, RedisReplayPageMetrics,
};
pub use keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
pub use publish::{RedisBatchIdentity, RedisPublishOutcome};
pub use reconcile::UnknownOutcomeResolution;
pub use shared_adapter::RedisEventLogAdapter;
pub use transport::RedisCommandTransport;

// Redis stores floor milliseconds. Truncation would move -1 ns into the Unix epoch.
fn unix_millis(instant: jiff::Timestamp) -> i128 {
    instant.as_nanosecond().div_euclid(1_000_000)
}
