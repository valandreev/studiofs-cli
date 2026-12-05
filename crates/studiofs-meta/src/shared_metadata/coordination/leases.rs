//! Shared lease inventory and pure single-flight fenced lease policy (SFS-1037).
//!
//! Every distributed lease family in StudioFS is cataloged here with its
//! exclusivity model, timing contract, and fencing guarantee so PostgreSQL and
//! non-SQL backends implement identical semantics.

use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};

use crate::shared_metadata::replication::sessions::{
    HEARTBEAT_INTERVAL as CLIENT_SESSION_HEARTBEAT,
    INACTIVE_SESSION_RETENTION as CLIENT_SESSION_RETENTION, LEASE_TTL as CLIENT_SESSION_TTL,
};
use crate::shared_metadata::types::LeaseToken;

/// Default renewable lease TTL for the global per-volume janitor lock on
/// non-PostgreSQL backends (PostgreSQL retains its session advisory lock).
pub const DEFAULT_JANITOR_LOCK_TTL: Duration = Duration::from_secs(60);

/// Default renewal interval for the global per-volume janitor lock lease.
pub const DEFAULT_JANITOR_LOCK_RENEW_INTERVAL: Duration = Duration::from_secs(15);

/// Exclusivity mode of a distributed lease family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseExclusivity {
    /// At most one active owner holds the lease at a time.
    SingleFlight,
    /// Multiple independent owners may hold concurrent leases (each with its
    /// own lease record and fencing token).
    MultiHolder,
    /// Shared readers may coexist, or a single exclusive writer holds the lease.
    SharedExclusive,
}

/// Complete inventory of distributed lease families in the shared metadata protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LeaseKind {
    /// `client_sessions`: mount and maintenance sessions (extracted in SFS-1035).
    ClientSession,
    /// `file_lock_leases`: shared/exclusive per-inode hard locks (extracted in SFS-1037).
    FileLock,
    /// `bootstrap_checkpoint_leases`: single-flight checkpoint publication (extracted in SFS-1036).
    BootstrapCheckpoint,
    /// `snapshot_creation_leases`: single-flight snapshot creation (deferred to SFS-1038/SFS-1039).
    SnapshotCreation,
    /// `snapshot_cleanup_leases`: single-flight snapshot cleanup (deferred to SFS-1038/SFS-1039).
    SnapshotCleanup,
    /// `snapshot_policy_evaluator_leases`: single-flight policy evaluation (deferred to SFS-1038/SFS-1039).
    SnapshotPolicyEvaluator,
    /// `snapshot_mount_leases`: multi-holder read-mount leases (deferred to SFS-1038/SFS-1039).
    SnapshotMount,
    /// Per-object payload deletion claim (`reconcile_owner` / `reconcile_fence`, deferred to SFS-1038/SFS-1039).
    PayloadDeletionClaim,
    /// Global per-volume Janitor lock (`SharedJanitorLockPort`; PG keeps session advisory lock).
    GlobalJanitor,
}

/// Static policy descriptor for a distributed lease family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeasePolicy {
    /// Lease family identifier.
    pub kind: LeaseKind,
    /// Exclusivity semantics.
    pub exclusivity: LeaseExclusivity,
    /// Whether ownership mutations require a monotonic fencing token / generation.
    pub requires_fencing: bool,
    /// Default lease TTL when not caller-specified.
    pub default_ttl: Option<Duration>,
    /// Default heartbeat/renewal cadence when not caller-specified.
    pub default_renew_interval: Option<Duration>,
    /// Retention duration for expired records before pruning, if applicable.
    pub inactive_retention: Option<Duration>,
}

/// Returns the canonical backend-neutral [`LeasePolicy`] for `kind`.
#[must_use]
pub const fn lease_policy_for(kind: LeaseKind) -> LeasePolicy {
    match kind {
        LeaseKind::ClientSession => LeasePolicy {
            kind,
            exclusivity: LeaseExclusivity::MultiHolder,
            requires_fencing: true,
            default_ttl: Some(CLIENT_SESSION_TTL),
            default_renew_interval: Some(CLIENT_SESSION_HEARTBEAT),
            inactive_retention: Some(CLIENT_SESSION_RETENTION),
        },
        LeaseKind::FileLock => LeasePolicy {
            kind,
            exclusivity: LeaseExclusivity::SharedExclusive,
            requires_fencing: true,
            default_ttl: None,
            default_renew_interval: None,
            inactive_retention: None,
        },
        LeaseKind::BootstrapCheckpoint => LeasePolicy {
            kind,
            exclusivity: LeaseExclusivity::SingleFlight,
            requires_fencing: true,
            default_ttl: Some(Duration::from_secs(300)),
            default_renew_interval: Some(Duration::from_secs(60)),
            inactive_retention: None,
        },
        LeaseKind::SnapshotCreation
        | LeaseKind::SnapshotCleanup
        | LeaseKind::SnapshotPolicyEvaluator => LeasePolicy {
            kind,
            exclusivity: LeaseExclusivity::SingleFlight,
            requires_fencing: true,
            default_ttl: Some(Duration::from_secs(60)),
            default_renew_interval: Some(Duration::from_secs(15)),
            inactive_retention: None,
        },
        LeaseKind::SnapshotMount => LeasePolicy {
            kind,
            exclusivity: LeaseExclusivity::MultiHolder,
            requires_fencing: true,
            default_ttl: Some(Duration::from_secs(60)),
            default_renew_interval: Some(Duration::from_secs(15)),
            inactive_retention: None,
        },
        LeaseKind::PayloadDeletionClaim => LeasePolicy {
            kind,
            exclusivity: LeaseExclusivity::SingleFlight,
            requires_fencing: true,
            default_ttl: Some(Duration::from_secs(300)),
            default_renew_interval: None,
            inactive_retention: None,
        },
        LeaseKind::GlobalJanitor => LeasePolicy {
            kind,
            exclusivity: LeaseExclusivity::SingleFlight,
            requires_fencing: true,
            default_ttl: Some(DEFAULT_JANITOR_LOCK_TTL),
            default_renew_interval: Some(DEFAULT_JANITOR_LOCK_RENEW_INTERVAL),
            inactive_retention: None,
        },
    }
}

/// Computes a server-clock expiration timestamp from `now` and `ttl`, returning
/// `None` when `ttl` is zero or exceeds chrono's representable range.
#[must_use]
pub fn compute_lease_expiry(now: DateTime<Utc>, ttl: Duration) -> Option<DateTime<Utc>> {
    if ttl.is_zero() {
        return None;
    }
    let delta = ChronoDuration::from_std(ttl).ok()?;
    now.checked_add_signed(delta)
}

/// Returns `true` when `lease` is live at `now` and matches both `owner` and
/// `fencing_token`.
#[must_use]
pub fn validate_lease_fence(
    current: Option<&LeaseToken>,
    owner: &str,
    fencing_token: i64,
    now: DateTime<Utc>,
) -> bool {
    matches!(
        current,
        Some(active)
            if active.expires_at > now
                && active.owner == owner
                && active.fencing_token == fencing_token
    )
}

/// Decision for acquiring or taking over a single-flight exclusive fenced lease
/// (such as [`crate::shared_metadata::SharedJanitorLockPort`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExclusiveLeaseAcquireDecision {
    /// Grant the lease with the returned token (monotonically advancing
    /// `fencing_token` on takeover or fresh acquisition).
    Acquired(LeaseToken),
    /// The lease cannot be granted: another owner holds an unexpired lease, or
    /// the expired lease's fencing token is exhausted (`i64::MAX`) and must not
    /// be reissued.
    HeldByOther {
        /// Current lease record that blocks the grant.
        current: LeaseToken,
    },
}

/// Pure policy for acquiring a single-flight exclusive fenced lease.
///
/// - If no lease exists, grants `fencing_token = 1`.
/// - If the existing lease has expired (`expires_at <= now`), grants ownership
///   to `owner` with `fencing_token = current.fencing_token + 1` so the expired
///   holder is strictly fenced. When the token is already `i64::MAX` the grant
///   fails closed with `HeldByOther` instead of reissuing the retired token;
///   this is permanent exhaustion, not ordinary contention.
/// - If the same `owner` already holds the live lease, extends `expires_at`
///   while preserving its `fencing_token`.
/// - If a different owner holds a live lease, returns `HeldByOther`.
#[must_use]
pub fn evaluate_exclusive_lease_acquire(
    current: Option<&LeaseToken>,
    owner: &str,
    now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
) -> ExclusiveLeaseAcquireDecision {
    match current {
        None => ExclusiveLeaseAcquireDecision::Acquired(LeaseToken {
            owner: owner.to_owned(),
            fencing_token: 1,
            expires_at,
        }),
        Some(active) if active.expires_at <= now => match active.fencing_token.checked_add(1) {
            Some(fencing_token) => ExclusiveLeaseAcquireDecision::Acquired(LeaseToken {
                owner: owner.to_owned(),
                fencing_token: fencing_token.max(1),
                expires_at,
            }),
            // An exhausted token space must never reissue the retired token.
            None => ExclusiveLeaseAcquireDecision::HeldByOther {
                current: active.clone(),
            },
        },
        Some(active) if active.owner == owner => {
            ExclusiveLeaseAcquireDecision::Acquired(LeaseToken {
                owner: owner.to_owned(),
                fencing_token: active.fencing_token,
                expires_at,
            })
        }
        Some(active) => ExclusiveLeaseAcquireDecision::HeldByOther {
            current: active.clone(),
        },
    }
}

/// Pure policy for renewing a single-flight exclusive fenced lease.
///
/// Succeeds only when the current lease is unexpired and both `owner` and
/// `fencing_token` match `expected`.
#[must_use]
pub fn evaluate_exclusive_lease_renew(
    current: Option<&LeaseToken>,
    expected: &LeaseToken,
    now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
) -> Option<LeaseToken> {
    if !validate_lease_fence(current, &expected.owner, expected.fencing_token, now) {
        return None;
    }
    Some(LeaseToken {
        owner: expected.owner.clone(),
        fencing_token: expected.fencing_token,
        expires_at,
    })
}

/// Pure policy for releasing a single-flight exclusive fenced lease.
///
/// Returns the record to persist only when the stored lease is live and matches
/// `expected.owner` and `expected.fencing_token`, so a stale or expired holder
/// can never delete a successor's lease. The record is an expired tombstone that
/// keeps the token, so the next acquisition advances past it and an old token
/// can never match a later lease.
#[must_use]
pub fn evaluate_exclusive_lease_release(
    current: Option<&LeaseToken>,
    expected: &LeaseToken,
    now: DateTime<Utc>,
) -> Option<LeaseToken> {
    validate_lease_fence(current, &expected.owner, expected.fencing_token, now).then(|| {
        LeaseToken {
            owner: expected.owner.clone(),
            fencing_token: expected.fencing_token,
            expires_at: now,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lease_inventory_covers_all_seven_families_with_fencing() {
        let all = [
            LeaseKind::ClientSession,
            LeaseKind::FileLock,
            LeaseKind::BootstrapCheckpoint,
            LeaseKind::SnapshotCreation,
            LeaseKind::SnapshotCleanup,
            LeaseKind::SnapshotPolicyEvaluator,
            LeaseKind::SnapshotMount,
            LeaseKind::PayloadDeletionClaim,
            LeaseKind::GlobalJanitor,
        ];
        for kind in all {
            let policy = lease_policy_for(kind);
            assert_eq!(policy.kind, kind);
            assert!(
                policy.requires_fencing,
                "lease family {kind:?} must require fencing"
            );
        }
    }

    #[test]
    fn exclusive_lease_takeover_advances_fencing_token_and_fences_stale_owner() {
        let t0 = Utc::now();
        let t1 = t0 + ChronoDuration::seconds(30);
        let t_expired = t1 + ChronoDuration::seconds(1);
        let t2 = t_expired + ChronoDuration::seconds(30);

        let first = match evaluate_exclusive_lease_acquire(None, "janitor-a", t0, t1) {
            ExclusiveLeaseAcquireDecision::Acquired(tok) => tok,
            other => panic!("expected acquire, got {other:?}"),
        };
        assert_eq!(first.fencing_token, 1);

        // Contention while live.
        assert!(matches!(
            evaluate_exclusive_lease_acquire(Some(&first), "janitor-b", t0, t1),
            ExclusiveLeaseAcquireDecision::HeldByOther { .. }
        ));

        // Takeover after expiry increments fencing token.
        let second =
            match evaluate_exclusive_lease_acquire(Some(&first), "janitor-b", t_expired, t2) {
                ExclusiveLeaseAcquireDecision::Acquired(tok) => tok,
                other => panic!("expected takeover, got {other:?}"),
            };
        assert_eq!(second.owner, "janitor-b");
        assert_eq!(second.fencing_token, 2);

        // Stale owner cannot renew or release successor's lease.
        assert!(!validate_lease_fence(
            Some(&second),
            &first.owner,
            first.fencing_token,
            t_expired
        ));
        assert!(evaluate_exclusive_lease_renew(Some(&second), &first, t_expired, t2).is_none());
        assert!(evaluate_exclusive_lease_release(Some(&second), &first, t_expired).is_none());

        // Active owner can renew and release.
        let renewed = evaluate_exclusive_lease_renew(Some(&second), &second, t_expired, t2)
            .expect("active owner renews");
        assert_eq!(renewed.fencing_token, 2);
        let tombstone = evaluate_exclusive_lease_release(Some(&renewed), &renewed, t_expired)
            .expect("active owner releases");

        // The released token is retired: reacquiring by the same owner advances it,
        // and releasing an already expired lease reports failure.
        let ExclusiveLeaseAcquireDecision::Acquired(reacquired) =
            evaluate_exclusive_lease_acquire(Some(&tombstone), &renewed.owner, t_expired, t2)
        else {
            panic!("reacquire after release");
        };
        assert!(reacquired.fencing_token > renewed.fencing_token);
        assert!(evaluate_exclusive_lease_release(Some(&reacquired), &reacquired, t2).is_none());

        let exhausted = LeaseToken {
            fencing_token: i64::MAX,
            ..tombstone
        };
        assert!(matches!(
            evaluate_exclusive_lease_acquire(Some(&exhausted), &renewed.owner, t2, t2),
            ExclusiveLeaseAcquireDecision::HeldByOther { .. }
        ));
    }
}
