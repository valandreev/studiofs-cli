//! Temporary Redis seam for the policy and mount ports (SFS-1047 WU5 to WU6).
//!
//! `RemoteSnapshotBackend` requires `SnapshotPolicyStore` and `SnapshotMountStore`,
//! so the Redis backend implements both traits here. Every method refuses with a
//! permanent error until the policy generation CAS, evaluator lease, slot map,
//! and mount leases land. SFS-1047 WU6 replaces these bodies in the same branch
//! before the PR; this file must not ship in that state.

use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::snapshot::{
    SnapshotDailyPolicy, SnapshotId, SnapshotMountLease, SnapshotPolicyEvaluation,
    SnapshotPolicyEvaluatorLease, SnapshotPolicyRecord, SnapshotSha256, SnapshotVolumeContext,
};
use crate::snapshot_ports::{
    SnapshotMountStore, SnapshotPolicyEvaluatorId, SnapshotPolicyStore, SnapshotPortError,
    SnapshotPortFuture,
};

use super::snapshots::backend::RedisSnapshotBackend;

fn policy_pending() -> SnapshotPortError {
    SnapshotPortError::permanent(
        "redis_snapshot_policy_pending",
        "Redis snapshot policies are not yet available",
    )
}

fn mount_pending() -> SnapshotPortError {
    SnapshotPortError::permanent(
        "redis_snapshot_mount_pending",
        "Redis snapshot mount leases are not yet available",
    )
}

// SFS-1047 WU6: replace every body below with the generation CAS, evaluator lease,
// and slot map (`snap:policy`, `snap:policy:slots`).
impl SnapshotPolicyStore for RedisSnapshotBackend {
    fn set_policy<'a>(
        &'a self,
        _policy: &'a SnapshotDailyPolicy,
        _expected_generation: Option<i64>,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyRecord> {
        Box::pin(async { Err(policy_pending()) })
    }

    fn load_policy<'a>(&'a self) -> SnapshotPortFuture<'a, Option<SnapshotPolicyRecord>> {
        Box::pin(async { Err(policy_pending()) })
    }

    fn cancel_policy<'a>(&'a self, _expected_generation: i64) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async { Err(policy_pending()) })
    }

    fn claim_evaluator_lease<'a>(
        &'a self,
        _context: &'a SnapshotVolumeContext,
        _owner: &'a SnapshotPolicyEvaluatorId,
        _lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyEvaluatorLease> {
        Box::pin(async { Err(policy_pending()) })
    }

    fn renew_evaluator_lease<'a>(
        &'a self,
        _lease: &'a SnapshotPolicyEvaluatorLease,
        _lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyEvaluatorLease> {
        Box::pin(async { Err(policy_pending()) })
    }

    fn evaluate_due_slot<'a>(
        &'a self,
        _context: &'a SnapshotVolumeContext,
        _lease: &'a SnapshotPolicyEvaluatorLease,
        _now: DateTime<Utc>,
    ) -> SnapshotPortFuture<'a, SnapshotPolicyEvaluation> {
        Box::pin(async { Err(policy_pending()) })
    }

    fn release_evaluator_lease<'a>(
        &'a self,
        _lease: &'a SnapshotPolicyEvaluatorLease,
    ) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async { Err(policy_pending()) })
    }
}

// SFS-1047 WU6: replace every body below with per-mount fenced leases
// (`snap:mounts`, `snap:mounts:exp`), admitting only ready, unexpired snapshots.
impl SnapshotMountStore for RedisSnapshotBackend {
    fn acquire<'a>(
        &'a self,
        _snapshot_id: &'a SnapshotId,
        _owner: &'a str,
        _cache_volume_uuid: &'a str,
        _cache_sha256: &'a SnapshotSha256,
        _lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotMountLease> {
        Box::pin(async { Err(mount_pending()) })
    }

    fn renew<'a>(
        &'a self,
        _lease: &'a SnapshotMountLease,
        _lease_for: Duration,
    ) -> SnapshotPortFuture<'a, SnapshotMountLease> {
        Box::pin(async { Err(mount_pending()) })
    }

    fn release<'a>(&'a self, _lease: &'a SnapshotMountLease) -> SnapshotPortFuture<'a, ()> {
        Box::pin(async { Err(mount_pending()) })
    }

    fn has_active_lease<'a>(
        &'a self,
        _snapshot_id: &'a SnapshotId,
        _cache_volume_uuid: &'a str,
        _cache_sha256: &'a SnapshotSha256,
    ) -> SnapshotPortFuture<'a, bool> {
        Box::pin(async { Err(mount_pending()) })
    }
}
