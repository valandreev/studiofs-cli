//! Backend-neutral Snapshot v2 catalog, job, policy scheduling, and remote backend contracts (SFS-1038).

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
}
