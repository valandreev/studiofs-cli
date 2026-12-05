//! Backend-neutral Snapshot v2 catalog, job, cleanup/retention, policy
//! scheduling, reachability pinning, and remote backend contracts (SFS-1038).

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, NaiveDate, NaiveTime, Utc};

use crate::engine::{MetaError, MetaResult};
use crate::schema::FormatInfo;
use crate::snapshot::{
    SnapshotCatalogEntry, SnapshotCreationState, SnapshotDailyPolicy, SnapshotId,
    SnapshotLifecycle, SnapshotOrigin, SnapshotPolicyRecord, SnapshotPolicySlot, SnapshotRetention,
    SnapshotVolumeContext, SnapshotVolumeIdentityHint,
};
use crate::snapshot_ports::{
    SnapshotJobStore, SnapshotMountStore, SnapshotPolicyStore, SnapshotPortError,
    SnapshotSourceReader,
};

/// Default automatic-policy poll interval when no closer slot wake time exists.
pub const SNAPSHOT_POLICY_FALLBACK_POLL_SECS: i64 = 30;

/// Blocker preventing a `Deleting` snapshot from being finalized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotCleanupBlocker {
    /// At least one active read-mount lease still protects this snapshot.
    ActiveMountLease,
    /// An active creation lease still owns this snapshot.
    ActiveCreationLease,
}

/// Reason a snapshot mount lease acquisition is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMountRejection {
    /// The snapshot is not in the `Ready` lifecycle state.
    NotReady,
    /// The snapshot's retention deadline has already passed on the backend clock.
    Expired,
}

/// Conflict returned when a policy generation CAS fails or overflows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotPolicyGenerationConflict {
    /// Stored generation did not match `expected_generation`.
    StaleGeneration {
        /// Generation expected by caller.
        expected: i64,
        /// Current generation stored in the backend (if any).
        found: Option<i64>,
    },
    /// Incrementing the generation would overflow `i64`.
    Overflow,
}

/// Backend-neutral remote Snapshot v2 capability handle for CLI and mount
/// callers that must not open a volume's live local `redb` database a second
/// time.
pub trait RemoteSnapshotBackend:
    SnapshotJobStore + SnapshotSourceReader + SnapshotPolicyStore + SnapshotMountStore + Send + Sync
{
    /// Validates a locally discovered volume identity hint against the shared
    /// metadata authority and returns the authoritative [`SnapshotVolumeContext`].
    fn validate_snapshot_volume_context(
        &self,
        hint: &SnapshotVolumeIdentityHint,
    ) -> MetaResult<SnapshotVolumeContext>;

    /// Reads the shared [`FormatInfo`] for this volume, if published.
    fn read_shared_format_info(&self) -> MetaResult<Option<FormatInfo>>;

    /// Registers a new Snapshot v2 catalog entry and creation job.
    fn create_snapshot_v2(
        &self,
        origin: SnapshotOrigin,
        retention: SnapshotRetention,
    ) -> MetaResult<SnapshotCatalogEntry>;

    /// Requests asynchronous deletion of an existing Snapshot v2 catalog entry.
    fn delete_snapshot_v2(&self, snapshot_id: &SnapshotId) -> MetaResult<SnapshotCatalogEntry>;

    /// Upcasts this backend to an `Arc<dyn SnapshotJobStore>`.
    fn as_job_store(self: Arc<Self>) -> Arc<dyn SnapshotJobStore>;

    /// Upcasts this backend to an `Arc<dyn SnapshotSourceReader>`.
    fn as_source_reader(self: Arc<Self>) -> Arc<dyn SnapshotSourceReader>;

    /// Upcasts this backend to an `Arc<dyn SnapshotPolicyStore>`.
    fn as_policy_store(self: Arc<Self>) -> Arc<dyn SnapshotPolicyStore>;

    /// Upcasts this backend to an `Arc<dyn SnapshotMountStore>`.
    fn as_mount_store(self: Arc<Self>) -> Arc<dyn SnapshotMountStore>;
}

/// Validates a snapshot lease duration and returns its positive millisecond count.
pub fn validate_snapshot_lease_duration_ms(lease_for: Duration) -> Result<i64, SnapshotPortError> {
    let millis = i64::try_from(lease_for.as_millis()).map_err(|_| {
        SnapshotPortError::permanent("invalid_lease", "lease duration is too large")
    })?;
    if millis <= 0 {
        return Err(SnapshotPortError::permanent(
            "invalid_lease",
            "lease duration must be positive",
        ));
    }
    Ok(millis)
}

/// Parses a persisted snapshot creation job state string.
pub fn parse_snapshot_creation_state(value: &str) -> MetaResult<SnapshotCreationState> {
    match value {
        "queued" => Ok(SnapshotCreationState::Queued),
        "running" => Ok(SnapshotCreationState::Running),
        "retry_wait" => Ok(SnapshotCreationState::RetryWait),
        "completed" => Ok(SnapshotCreationState::Completed),
        "failed" => Ok(SnapshotCreationState::Failed),
        _ => Err(MetaError::Storage("invalid snapshot job state".to_owned())),
    }
}

/// Parses a persisted snapshot catalog lifecycle string.
pub fn parse_snapshot_lifecycle(value: &str) -> MetaResult<SnapshotLifecycle> {
    match value {
        "creating" => Ok(SnapshotLifecycle::Creating),
        "ready" => Ok(SnapshotLifecycle::Ready),
        "failed" => Ok(SnapshotLifecycle::Failed),
        "deleting" => Ok(SnapshotLifecycle::Deleting),
        "deleted" => Ok(SnapshotLifecycle::Deleted),
        _ => Err(MetaError::Storage("invalid snapshot lifecycle".to_owned())),
    }
}

/// Parses a persisted snapshot origin string.
pub fn parse_snapshot_origin(value: &str) -> MetaResult<SnapshotOrigin> {
    value
        .parse()
        .map_err(|_| MetaError::Storage("invalid snapshot origin".to_owned()))
}

/// Parses and validates persisted snapshot retention seconds against `origin`.
pub fn parse_snapshot_retention(
    origin: SnapshotOrigin,
    seconds: Option<i64>,
) -> MetaResult<SnapshotRetention> {
    let retention = match seconds {
        Some(seconds) if seconds > 0 => SnapshotRetention::manual(Some(Duration::from_secs(
            u64::try_from(seconds)
                .map_err(|_| MetaError::Storage("invalid snapshot retention".to_owned()))?,
        )))
        .map_err(|_| MetaError::Storage("invalid snapshot retention".to_owned()))?,
        Some(_) => return Err(MetaError::Storage("invalid snapshot retention".to_owned())),
        None => SnapshotRetention::manual(None)
            .map_err(|_| MetaError::Storage("invalid snapshot retention".to_owned()))?,
    };
    retention
        .validate_for_origin(origin)
        .map_err(|_| MetaError::Storage("snapshot retention does not match origin".to_owned()))?;
    Ok(retention)
}

/// Validates an automatic daily snapshot policy's retention duration and returns
/// its positive second count.
pub fn validate_snapshot_policy_retention_secs(
    policy: &SnapshotDailyPolicy,
) -> Result<i64, SnapshotPortError> {
    policy
        .retention()
        .validate_for_origin(SnapshotOrigin::Automatic)
        .map_err(|_| {
            SnapshotPortError::permanent("invalid_policy", "policy retention is invalid")
        })?;
    i64::try_from(policy.retention().ttl().map_or(0, |ttl| ttl.as_secs())).map_err(|_| {
        SnapshotPortError::permanent("invalid_policy", "policy retention is too large")
    })
}

/// Reconstructs a validated [`SnapshotPolicyRecord`] from stored fields.
pub fn parse_snapshot_policy_record(
    generation: i64,
    daily_at: NaiveTime,
    timezone: String,
    retention_seconds: i64,
) -> MetaResult<SnapshotPolicyRecord> {
    if generation <= 0 || retention_seconds <= 0 {
        return Err(MetaError::Storage("invalid snapshot policy row".to_owned()));
    }
    let policy = SnapshotDailyPolicy::new(
        daily_at,
        timezone,
        Duration::from_secs(
            u64::try_from(retention_seconds)
                .map_err(|_| MetaError::Storage("invalid snapshot policy retention".to_owned()))?,
        ),
    )
    .map_err(|_| MetaError::Storage("invalid snapshot policy row".to_owned()))?;
    Ok(SnapshotPolicyRecord { generation, policy })
}

/// Computes the fallback poll timestamp for automatic snapshot policy evaluation.
#[must_use]
pub fn next_snapshot_policy_poll(now: DateTime<Utc>) -> DateTime<Utc> {
    now + ChronoDuration::seconds(SNAPSHOT_POLICY_FALLBACK_POLL_SECS)
}

/// Computes the next wake time for `policy` after `local_date`, falling back to
/// [`next_snapshot_policy_poll`] when the next slot cannot be resolved in the future.
#[must_use]
pub fn next_snapshot_policy_wake(
    policy: &SnapshotDailyPolicy,
    local_date: NaiveDate,
    now: DateTime<Utc>,
) -> DateTime<Utc> {
    local_date
        .succ_opt()
        .and_then(|next_date| policy.resolve_local_slot(next_date).ok())
        .and_then(|slot| match slot {
            SnapshotPolicySlot::Due { due_at, .. } if due_at > now => Some(due_at),
            _ => None,
        })
        .unwrap_or_else(|| next_snapshot_policy_poll(now))
}

/// Evaluates the compare-and-set transition for a snapshot policy generation.
pub fn evaluate_snapshot_policy_generation_cas(
    current: Option<i64>,
    expected_generation: Option<i64>,
) -> Result<i64, SnapshotPolicyGenerationConflict> {
    if let Some(expected) = expected_generation
        && current != Some(expected)
    {
        return Err(SnapshotPolicyGenerationConflict::StaleGeneration {
            expected,
            found: current,
        });
    }
    current
        .unwrap_or(0)
        .checked_add(1)
        .ok_or(SnapshotPolicyGenerationConflict::Overflow)
}

/// Returns `true` when a snapshot is `Ready`, has been marked ready, and its
/// retention deadline has elapsed at `now` (making it eligible to transition to
/// `Deleting`).
#[must_use]
pub fn evaluate_snapshot_retention_expiry(
    lifecycle: SnapshotLifecycle,
    ready_at: Option<DateTime<Utc>>,
    expires_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> bool {
    lifecycle == SnapshotLifecycle::Ready
        && ready_at.is_some()
        && expires_at.is_some_and(|deadline| deadline <= now)
}

/// Checks whether active mount or creation leases block cleanup finalization of
/// a `Deleting` snapshot.
pub fn evaluate_snapshot_cleanup_blockers(
    has_active_mount_lease: bool,
    has_active_creation_lease: bool,
) -> Result<(), SnapshotCleanupBlocker> {
    if has_active_mount_lease {
        return Err(SnapshotCleanupBlocker::ActiveMountLease);
    }
    if has_active_creation_lease {
        return Err(SnapshotCleanupBlocker::ActiveCreationLease);
    }
    Ok(())
}

/// Evaluates whether a snapshot may admit a new read-mount lease at `now`.
pub fn evaluate_snapshot_mount_admission(
    lifecycle: SnapshotLifecycle,
    expires_at: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Result<(), SnapshotMountRejection> {
    if lifecycle != SnapshotLifecycle::Ready {
        return Err(SnapshotMountRejection::NotReady);
    }
    if expires_at.is_some_and(|deadline| deadline <= now) {
        return Err(SnapshotMountRejection::Expired);
    }
    Ok(())
}

/// Pure Snapshot v2 payload reachability pin predicate matching `SNAPSHOT_PIN_QUERY`.
///
/// An object with reachability interval `[start_version, end_version)` is pinned
/// by a snapshot at `cut_version` when the cut falls inside the interval and the
/// snapshot is `Creating`, `Ready`, or `Deleting` with an active mount lease.
#[must_use]
pub fn is_object_pinned_by_snapshot(
    cut_version: i64,
    start_version: i64,
    end_version: Option<i64>,
    lifecycle: SnapshotLifecycle,
    has_active_mount_lease: bool,
) -> bool {
    let in_interval =
        cut_version >= start_version && end_version.is_none_or(|end| cut_version < end);
    if !in_interval {
        return false;
    }
    match lifecycle {
        SnapshotLifecycle::Creating | SnapshotLifecycle::Ready => true,
        SnapshotLifecycle::Deleting => has_active_mount_lease,
        SnapshotLifecycle::Failed | SnapshotLifecycle::Deleted => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_duration_validation_rejects_zero_and_accepts_positive() {
        assert!(validate_snapshot_lease_duration_ms(Duration::ZERO).is_err());
        assert_eq!(
            validate_snapshot_lease_duration_ms(Duration::from_secs(60)).unwrap(),
            60_000
        );
    }

    #[test]
    fn policy_generation_cas_increments_and_rejects_stale_expected() {
        assert_eq!(evaluate_snapshot_policy_generation_cas(None, None), Ok(1));
        assert_eq!(
            evaluate_snapshot_policy_generation_cas(Some(3), Some(3)),
            Ok(4)
        );
        assert_eq!(
            evaluate_snapshot_policy_generation_cas(Some(4), Some(3)),
            Err(SnapshotPolicyGenerationConflict::StaleGeneration {
                expected: 3,
                found: Some(4),
            })
        );
        assert_eq!(
            evaluate_snapshot_policy_generation_cas(Some(i64::MAX), None),
            Err(SnapshotPolicyGenerationConflict::Overflow)
        );
    }

    #[test]
    fn retention_expiry_and_mount_admission_follow_lifecycle_and_clock() {
        let now = Utc::now();
        let past = now - ChronoDuration::seconds(1);
        let future = now + ChronoDuration::seconds(60);

        assert!(evaluate_snapshot_retention_expiry(
            SnapshotLifecycle::Ready,
            Some(past),
            Some(now),
            now,
        ));
        assert!(!evaluate_snapshot_retention_expiry(
            SnapshotLifecycle::Ready,
            Some(past),
            Some(future),
            now,
        ));
        assert!(!evaluate_snapshot_retention_expiry(
            SnapshotLifecycle::Creating,
            Some(past),
            Some(past),
            now,
        ));

        assert_eq!(
            evaluate_snapshot_mount_admission(SnapshotLifecycle::Ready, Some(future), now),
            Ok(())
        );
        assert_eq!(
            evaluate_snapshot_mount_admission(SnapshotLifecycle::Ready, None, now),
            Ok(())
        );
        assert_eq!(
            evaluate_snapshot_mount_admission(SnapshotLifecycle::Ready, Some(now), now),
            Err(SnapshotMountRejection::Expired)
        );
        assert_eq!(
            evaluate_snapshot_mount_admission(SnapshotLifecycle::Deleting, Some(future), now),
            Err(SnapshotMountRejection::NotReady)
        );
    }

    #[test]
    fn reachability_pin_rule_matches_interval_and_lifecycle_invariants() {
        // Inside [10, 20)
        assert!(is_object_pinned_by_snapshot(
            10,
            10,
            Some(20),
            SnapshotLifecycle::Ready,
            false
        ));
        assert!(is_object_pinned_by_snapshot(
            19,
            10,
            Some(20),
            SnapshotLifecycle::Creating,
            false
        ));
        // Half-open upper bound: cut_version == end_version is NOT pinned.
        assert!(!is_object_pinned_by_snapshot(
            20,
            10,
            Some(20),
            SnapshotLifecycle::Ready,
            false
        ));
        // Deleting only pins while a mount lease is active.
        assert!(is_object_pinned_by_snapshot(
            15,
            10,
            None,
            SnapshotLifecycle::Deleting,
            true
        ));
        assert!(!is_object_pinned_by_snapshot(
            15,
            10,
            None,
            SnapshotLifecycle::Deleting,
            false
        ));
        // Failed / Deleted never pin.
        assert!(!is_object_pinned_by_snapshot(
            15,
            10,
            None,
            SnapshotLifecycle::Deleted,
            true
        ));
    }

    #[test]
    fn cleanup_blockers_prioritize_mount_then_creation_lease() {
        assert_eq!(evaluate_snapshot_cleanup_blockers(false, false), Ok(()));
        assert_eq!(
            evaluate_snapshot_cleanup_blockers(true, true),
            Err(SnapshotCleanupBlocker::ActiveMountLease)
        );
        assert_eq!(
            evaluate_snapshot_cleanup_blockers(false, true),
            Err(SnapshotCleanupBlocker::ActiveCreationLease)
        );
    }
}
