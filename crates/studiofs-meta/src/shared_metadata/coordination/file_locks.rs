//! Backend-neutral file-lock lease policy, local cache, renewal tracker, and
//! port coordinator (SFS-1037).
//!
//! All shared/exclusive compatibility rules, upgrade/downgrade transitions,
//! expiry evaluation, monotonic generation advancement, and stale-owner fencing
//! live here without any SQL or database-driver dependency.

use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::schema::{
    FileLockLease, FileLockLeaseAcquireOutcome, FileLockLeaseReleaseOutcome,
    FileLockLeaseRenewOutcome, HardLockKind,
};
use crate::shared_metadata::error::SharedMetadataResult;
use crate::shared_metadata::ports::SharedFileLockPort;
use crate::shared_metadata::types::RemoteCallContext;
use crate::types::Ino;

/// Half-duration helper used to schedule lease renewal at 50% of TTL (minimum 1ms).
#[must_use]
pub(crate) fn half_duration(duration: Duration) -> Duration {
    let millis = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    Duration::from_millis((millis / 2).max(1))
}

/// Returns the normal renewal cadence for a file-lock lease with `lease_ttl`.
#[must_use]
pub(crate) fn file_lock_renewal_interval(lease_ttl: Duration) -> Duration {
    half_duration(lease_ttl)
}

/// Returns the shorter retry backoff used after a transient renewal failure.
#[must_use]
pub(crate) fn file_lock_retry_interval(lease_ttl: Duration) -> Duration {
    half_duration(lease_ttl.min(Duration::from_secs(1)))
}

/// Computes `now_ms + lease_ttl` saturating at `i64::MAX`.
#[must_use]
pub(crate) fn compute_file_lock_expiry_ms(now_ms: i64, lease_ttl: Duration) -> i64 {
    now_ms
        .checked_add(i64::try_from(lease_ttl.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(i64::MAX)
}

/// Returns `true` when `lease` has expired at `now_ms`.
#[must_use]
pub(crate) fn is_file_lock_expired(lease: &FileLockLease, now_ms: i64) -> bool {
    lease.lease_expires_at_unix_ms <= now_ms
}

/// Filters out an expired lease snapshot at `now_ms`.
#[must_use]
pub(crate) fn live_file_lock_lease(
    lease: Option<FileLockLease>,
    now_ms: i64,
) -> Option<FileLockLease> {
    lease.filter(|active| !is_file_lock_expired(active, now_ms))
}

/// Returns `true` when `owner` is currently a holder (exclusive or shared) of `lease`.
#[must_use]
pub(crate) fn is_file_lock_owner(lease: &FileLockLease, owner: &str) -> bool {
    lease.exclusive_owner.as_deref() == Some(owner) || lease.shared_owners.contains(owner)
}

/// Returns `true` when `owner` holding `expected_generation` has been fenced
/// (lease is absent, expired, owned by another client, or generation regressed/diverged).
///
/// For exclusive leases, `current.generation` must match `expected_generation`
/// exactly. For shared leases, another reader joining advances `generation`, so
/// `owner` remains unfenced while present in `shared_owners` and
/// `expected_generation > 0 && current.generation >= expected_generation`.
#[must_use]
pub(crate) fn is_file_lock_owner_fenced(
    current: Option<&FileLockLease>,
    owner: &str,
    expected_generation: u64,
    now_ms: i64,
) -> bool {
    let Some(active) = current else {
        return true;
    };
    if is_file_lock_expired(active, now_ms) {
        return true;
    }
    if expected_generation == 0 {
        return true;
    }
    match active.kind {
        // A newer generation under the same owner is this client's own later write
        // (e.g. a renew whose reply timed out after commit), so retries stay idempotent.
        HardLockKind::Exclusive => {
            active.exclusive_owner.as_deref() != Some(owner)
                || active.generation < expected_generation
        }
        HardLockKind::Shared => {
            !active.shared_owners.contains(owner) || active.generation < expected_generation
        }
    }
}

/// Pure backend-neutral decision for [`SharedFileLockPort::acquire_file_lock`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FileLockAcquireDecision {
    /// Persist `next` and emit a post-commit lock change notification for `(ino, next.generation)`.
    PersistAndNotify(FileLockLease),
    /// Conflict with an incompatible live holder; leave storage unchanged.
    Blocked(FileLockLease),
}

/// Evaluates a shared or exclusive file-lock acquisition against the stored row
/// state at `now_ms`.
///
/// `prior_generation` is the generation persisted on the existing row (even if
/// that row has already expired) or `0` if no row exists. Advancing from
/// `prior_generation` guarantees strictly monotonic generations across expiry
/// and cross-client takeover so a stale owner's generation can never collide
/// with a new holder's lease.
#[must_use]
pub(crate) fn evaluate_file_lock_acquire(
    current_row: Option<&FileLockLease>,
    prior_generation: u64,
    ino: Ino,
    owner: &str,
    kind: HardLockKind,
    now_ms: i64,
    lease_ttl: Duration,
) -> FileLockAcquireDecision {
    let lease_expires_at_unix_ms = compute_file_lock_expiry_ms(now_ms, lease_ttl);
    let live = current_row.filter(|lease| !is_file_lock_expired(lease, now_ms));

    match live {
        None => {
            let base_generation = current_row
                .map(|lease| lease.generation.max(prior_generation))
                .unwrap_or(prior_generation);
            let next_generation = base_generation.saturating_add(1).max(1);
            let next = FileLockLease {
                ino,
                kind,
                generation: next_generation,
                lease_expires_at_unix_ms,
                exclusive_owner: (kind == HardLockKind::Exclusive).then(|| owner.to_owned()),
                shared_owners: if kind == HardLockKind::Shared {
                    BTreeSet::from([owner.to_owned()])
                } else {
                    BTreeSet::new()
                },
            };
            FileLockAcquireDecision::PersistAndNotify(next)
        }
        Some(active) => {
            let is_self_exclusive = active.exclusive_owner.as_deref() == Some(owner);
            let is_self_shared = active.shared_owners.contains(owner);
            match kind {
                HardLockKind::Shared => {
                    if active.exclusive_owner.is_none() || is_self_exclusive {
                        let mut next = active.clone();
                        next.kind = HardLockKind::Shared;
                        next.generation = next.generation.saturating_add(1);
                        next.lease_expires_at_unix_ms = lease_expires_at_unix_ms;
                        next.exclusive_owner = None;
                        next.shared_owners.insert(owner.to_owned());
                        FileLockAcquireDecision::PersistAndNotify(next)
                    } else {
                        FileLockAcquireDecision::Blocked(active.clone())
                    }
                }
                HardLockKind::Exclusive => {
                    let shared_conflict = !(active.shared_owners.is_empty()
                        || (active.shared_owners.len() == 1 && is_self_shared));
                    if (active.exclusive_owner.is_none() || is_self_exclusive) && !shared_conflict {
                        FileLockAcquireDecision::PersistAndNotify(FileLockLease {
                            ino,
                            kind: HardLockKind::Exclusive,
                            generation: active.generation.saturating_add(1),
                            lease_expires_at_unix_ms,
                            exclusive_owner: Some(owner.to_owned()),
                            shared_owners: BTreeSet::new(),
                        })
                    } else {
                        FileLockAcquireDecision::Blocked(active.clone())
                    }
                }
            }
        }
    }
}

/// Pure backend-neutral decision for [`SharedFileLockPort::renew_file_lock`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FileLockRenewDecision {
    /// Persist `next` and emit a post-commit lock change notification for `(ino, next.generation)`.
    PersistAndNotify(FileLockLease),
    /// Ownership or fencing was lost; leave storage unchanged and return the current live lease.
    Lost(Option<FileLockLease>),
}

/// Evaluates a file-lock renewal at `now_ms`.
///
/// When `expected_generation` is `Some(gen)`, enforces fencing via
/// [`is_file_lock_owner_fenced`]. When `None` (legacy callers that do not track
/// a generation), verifies liveness and ownership only.
#[must_use]
pub(crate) fn evaluate_file_lock_renew(
    current_row: Option<&FileLockLease>,
    owner: &str,
    expected_generation: Option<u64>,
    now_ms: i64,
    lease_ttl: Duration,
) -> FileLockRenewDecision {
    let live = current_row.filter(|lease| !is_file_lock_expired(lease, now_ms));
    let Some(active) = live else {
        return FileLockRenewDecision::Lost(None);
    };

    if let Some(expected) = expected_generation {
        if is_file_lock_owner_fenced(Some(active), owner, expected, now_ms) {
            return FileLockRenewDecision::Lost(Some(active.clone()));
        }
    } else if !is_file_lock_owner(active, owner) {
        return FileLockRenewDecision::Lost(Some(active.clone()));
    }

    let mut next = active.clone();
    next.generation = next.generation.saturating_add(1);
    next.lease_expires_at_unix_ms = compute_file_lock_expiry_ms(now_ms, lease_ttl);
    FileLockRenewDecision::PersistAndNotify(next)
}

/// Pure backend-neutral decision for [`SharedFileLockPort::release_file_lock`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FileLockReleaseDecision {
    /// Other shared holders remain; persist `next` and notify `(ino, next.generation)`.
    UpdateAndNotify(FileLockLease),
    /// Last holder released; delete the lease record and notify `(ino, next_generation)`.
    DeleteAndNotify { next_generation: u64 },
    /// Caller did not hold the lease (or it had already expired); leave storage unchanged.
    NotHeld(Option<FileLockLease>),
}

/// Evaluates releasing `owner`'s hold on a file-lock lease at `now_ms`.
#[must_use]
pub(crate) fn evaluate_file_lock_release(
    current_row: Option<&FileLockLease>,
    owner: &str,
    now_ms: i64,
) -> FileLockReleaseDecision {
    let live = current_row.filter(|lease| !is_file_lock_expired(lease, now_ms));
    let Some(active) = live else {
        return FileLockReleaseDecision::NotHeld(None);
    };

    let is_self_exclusive = active.exclusive_owner.as_deref() == Some(owner);
    let is_self_shared = active.shared_owners.contains(owner);
    if !is_self_exclusive && !is_self_shared {
        return FileLockReleaseDecision::NotHeld(Some(active.clone()));
    }

    if is_self_exclusive {
        return FileLockReleaseDecision::DeleteAndNotify {
            next_generation: active.generation.saturating_add(1),
        };
    }

    let mut next = active.clone();
    next.shared_owners.remove(owner);
    if next.shared_owners.is_empty() {
        FileLockReleaseDecision::DeleteAndNotify {
            next_generation: active.generation.saturating_add(1),
        }
    } else {
        next.generation = next.generation.saturating_add(1);
        FileLockReleaseDecision::UpdateAndNotify(next)
    }
}

/// Tracked local state for one file-lock lease held by this client instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeldFileLockEntry {
    /// Configured lease TTL for renewals.
    pub lease_ttl: Duration,
    /// Last authoritative generation observed by this client.
    pub generation: u64,
    /// Next monotonic instant at which the renewal worker should renew.
    pub next_renew_at: Instant,
}

/// Thread-safe local cache of known authoritative file-lock lease snapshots.
#[derive(Default)]
pub(crate) struct FileLockCache {
    entries: Mutex<HashMap<Ino, FileLockLease>>,
}

impl FileLockCache {
    /// Inserts or updates a cached lease snapshot.
    pub(crate) fn insert(&self, snapshot: FileLockLease) {
        if let Ok(mut cache) = self.entries.lock() {
            cache.insert(snapshot.ino, snapshot);
        }
    }

    /// Removes any cached lease snapshot for `ino`.
    pub(crate) fn remove(&self, ino: Ino) {
        if let Ok(mut cache) = self.entries.lock() {
            cache.remove(&ino);
        }
    }

    /// Updates `ino` to `snapshot` when `Some`, or removes it when `None`.
    pub(crate) fn upsert(&self, ino: Ino, snapshot: Option<FileLockLease>) {
        match snapshot {
            Some(lease) => self.insert(lease),
            None => self.remove(ino),
        }
    }

    /// Returns a cloned non-expired lease snapshot for `ino`, evicting it if expired at `now_ms`.
    #[must_use]
    pub(crate) fn get_live(&self, ino: Ino, now_ms: i64) -> Option<FileLockLease> {
        let mut cache = self.entries.lock().ok()?;
        let expired = cache
            .get(&ino)
            .map(|lease| is_file_lock_expired(lease, now_ms))
            .unwrap_or(false);
        if expired {
            cache.remove(&ino);
            return None;
        }
        cache.get(&ino).cloned()
    }

    /// Returns all inode keys currently tracked in the cache (for periodic safety refresh).
    #[must_use]
    pub(crate) fn cached_inodes(&self) -> Vec<Ino> {
        self.entries
            .lock()
            .map(|cache| cache.keys().copied().collect())
            .unwrap_or_default()
    }
}

/// Thread-safe tracker of file-lock leases currently held by this client instance.
#[derive(Default)]
pub(crate) struct HeldFileLockTracker {
    held: Mutex<HashMap<Ino, HeldFileLockEntry>>,
}

impl HeldFileLockTracker {
    /// Records or updates a held lease with its current `generation` and `lease_ttl`.
    pub(crate) fn remember(&self, ino: Ino, lease_ttl: Duration, generation: u64, now: Instant) {
        if let Ok(mut held) = self.held.lock() {
            held.insert(
                ino,
                HeldFileLockEntry {
                    lease_ttl,
                    generation,
                    next_renew_at: now + file_lock_renewal_interval(lease_ttl),
                },
            );
        }
    }

    /// Records a renew reply atomically, ignoring it when the lease is no longer held
    /// (released meanwhile) or already tracked at a newer generation. Returns whether
    /// the reply was applied.
    pub(crate) fn remember_renewed(
        &self,
        ino: Ino,
        lease_ttl: Duration,
        generation: u64,
        now: Instant,
    ) -> bool {
        let Ok(mut held) = self.held.lock() else {
            return false;
        };
        match held.get_mut(&ino) {
            Some(entry) if entry.generation <= generation => {
                *entry = HeldFileLockEntry {
                    lease_ttl,
                    generation,
                    next_renew_at: now + file_lock_renewal_interval(lease_ttl),
                };
                true
            }
            _ => false,
        }
    }

    /// Removes `ino` from the held set (called on release or lease loss).
    pub(crate) fn forget(&self, ino: Ino) {
        if let Ok(mut held) = self.held.lock() {
            held.remove(&ino);
        }
    }

    /// Removes `ino` only while it is still tracked at `generation`, so a stale
    /// renew racing a newer same-client acquire cannot drop the live lease.
    pub(crate) fn forget_if_generation(&self, ino: Ino, generation: u64) {
        if let Ok(mut held) = self.held.lock()
            && held
                .get(&ino)
                .is_some_and(|entry| entry.generation == generation)
        {
            held.remove(&ino);
        }
    }

    /// Returns the last tracked generation for `ino`, or `0` if not locally held.
    #[must_use]
    pub(crate) fn generation(&self, ino: Ino) -> u64 {
        self.held
            .lock()
            .ok()
            .and_then(|held| held.get(&ino).map(|entry| entry.generation))
            .unwrap_or(0)
    }

    /// Schedules a shorter retry after a transient renewal error.
    pub(crate) fn schedule_retry(&self, ino: Ino, lease_ttl: Duration, now: Instant) {
        if let Ok(mut held) = self.held.lock()
            && let Some(entry) = held.get_mut(&ino)
        {
            entry.next_renew_at = now + file_lock_retry_interval(lease_ttl);
        }
    }

    /// Returns all held leases whose renewal deadline is due at or before `now`.
    #[must_use]
    pub(crate) fn due_renewals(&self, now: Instant) -> Vec<(Ino, Duration, u64)> {
        self.held
            .lock()
            .map(|held| {
                held.iter()
                    .filter_map(|(&ino, entry)| {
                        (entry.next_renew_at <= now).then_some((
                            ino,
                            entry.lease_ttl,
                            entry.generation,
                        ))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Backend-neutral coordinator driving [`SharedFileLockPort`] while keeping
/// `FileLockCache` and `HeldFileLockTracker` synchronized.
pub struct FileLockLeaseCoordinator {
    cache: FileLockCache,
    held: HeldFileLockTracker,
}

impl Default for FileLockLeaseCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl FileLockLeaseCoordinator {
    /// Creates an empty file-lock lease coordinator.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            cache: FileLockCache::default(),
            held: HeldFileLockTracker::default(),
        }
    }

    /// Returns a reference to the known-lease cache.
    #[must_use]
    pub(crate) fn cache(&self) -> &FileLockCache {
        &self.cache
    }

    /// Returns a reference to the held-lease renewal tracker.
    #[must_use]
    pub(crate) fn held(&self) -> &HeldFileLockTracker {
        &self.held
    }

    /// Acquires a file-lock lease through `port` and updates local cache/held tracking.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors SharedFileLockPort::acquire_file_lock"
    )]
    pub(crate) async fn acquire(
        &self,
        port: &dyn SharedFileLockPort,
        volume_id: i64,
        ino: Ino,
        owner: &str,
        kind: HardLockKind,
        lease_ttl: Duration,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<FileLockLeaseAcquireOutcome> {
        let outcome = port
            .acquire_file_lock(volume_id, ino, owner, kind, lease_ttl, ctx)
            .await?;
        self.record_acquire(&outcome, lease_ttl, Instant::now());
        Ok(outcome)
    }

    /// Records the local cache/held effect of an acquire outcome.
    pub(crate) fn record_acquire(
        &self,
        outcome: &FileLockLeaseAcquireOutcome,
        lease_ttl: Duration,
        now: Instant,
    ) {
        match outcome {
            FileLockLeaseAcquireOutcome::Acquired(snapshot) => {
                self.held
                    .remember(snapshot.ino, lease_ttl, snapshot.generation, now);
                self.cache.insert(snapshot.clone());
            }
            FileLockLeaseAcquireOutcome::Blocked(snapshot) => {
                self.cache.insert(snapshot.clone());
            }
        }
    }

    /// Renews a held file-lock lease through `port` using the tracked generation.
    pub(crate) async fn renew(
        &self,
        port: &dyn SharedFileLockPort,
        volume_id: i64,
        ino: Ino,
        owner: &str,
        lease_ttl: Duration,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<FileLockLeaseRenewOutcome> {
        let expected_generation = self.held.generation(ino);
        let outcome = port
            .renew_file_lock(volume_id, ino, owner, expected_generation, lease_ttl, ctx)
            .await?;
        self.record_renew(
            ino,
            &outcome,
            lease_ttl,
            expected_generation,
            Instant::now(),
        );
        Ok(outcome)
    }

    /// Records the local cache/held effect of a renew outcome.
    pub(crate) fn record_renew(
        &self,
        ino: Ino,
        outcome: &FileLockLeaseRenewOutcome,
        lease_ttl: Duration,
        expected_generation: u64,
        now: Instant,
    ) {
        match outcome {
            FileLockLeaseRenewOutcome::Renewed(snapshot) => {
                if self
                    .held
                    .remember_renewed(snapshot.ino, lease_ttl, snapshot.generation, now)
                {
                    self.cache.insert(snapshot.clone());
                }
            }
            FileLockLeaseRenewOutcome::Lost(snapshot) => {
                self.held.forget_if_generation(ino, expected_generation);
                self.cache.upsert(ino, snapshot.clone());
            }
        }
    }

    /// Releases a held file-lock lease through `port` and updates local cache/held tracking.
    pub(crate) async fn release(
        &self,
        port: &dyn SharedFileLockPort,
        volume_id: i64,
        ino: Ino,
        owner: &str,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<FileLockLeaseReleaseOutcome> {
        // The last local owner is gone. Stop renewal before the fallible RPC
        // so a failed release expires and a late reply cannot drop a new grant.
        self.held.forget(ino);
        let outcome = port.release_file_lock(volume_id, ino, owner, ctx).await?;
        self.record_release(ino, &outcome);
        Ok(outcome)
    }

    /// A release reply only updates the last known remote snapshot.
    fn record_release(&self, ino: Ino, outcome: &FileLockLeaseReleaseOutcome) {
        if self.held.generation(ino) != 0 {
            return;
        }
        match outcome {
            FileLockLeaseReleaseOutcome::Released(snapshot)
            | FileLockLeaseReleaseOutcome::NotHeld(snapshot) => {
                self.cache.upsert(ino, snapshot.clone());
            }
        }
    }

    /// Reads the authoritative lease for `ino` from `port` and refreshes the cache.
    pub(crate) async fn refresh_inode(
        &self,
        port: &dyn SharedFileLockPort,
        volume_id: i64,
        ino: Ino,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<Option<FileLockLease>> {
        let snapshot = port.read_file_lock(volume_id, ino, ctx).await?;
        self.cache.upsert(ino, snapshot.clone());
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn late_release_reply_preserves_new_grant_and_renewal() {
        let client = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(10);
        let now = Instant::now();
        let lease = FileLockLease {
            ino: 42,
            kind: HardLockKind::Exclusive,
            exclusive_owner: Some("client-a".to_owned()),
            shared_owners: BTreeSet::new(),
            generation: 3,
            lease_expires_at_unix_ms: 10_000,
        };
        client.record_acquire(
            &FileLockLeaseAcquireOutcome::Acquired(lease.clone()),
            ttl,
            now,
        );
        client.record_release(42, &FileLockLeaseReleaseOutcome::Released(None));

        assert_eq!(client.cache().get_live(42, 1), Some(lease));
        assert_eq!(client.held().due_renewals(now + ttl), vec![(42, ttl, 3)]);
    }

    #[test]
    fn shared_exclusive_transitions_and_monotonic_generation_across_expiry() {
        let ttl = Duration::from_secs(10);
        let t0 = 1_000_i64;

        // First acquire starts at generation 1.
        let l1 = match evaluate_file_lock_acquire(
            None,
            0,
            42,
            "client-a",
            HardLockKind::Shared,
            t0,
            ttl,
        ) {
            FileLockAcquireDecision::PersistAndNotify(lease) => lease,
            other => panic!("expected acquire, got {other:?}"),
        };
        assert_eq!(l1.generation, 1);
        assert_eq!(l1.shared_owners, BTreeSet::from(["client-a".to_owned()]));

        // Second reader joins shared lock -> generation 2.
        let l2 = match evaluate_file_lock_acquire(
            Some(&l1),
            l1.generation,
            42,
            "client-b",
            HardLockKind::Shared,
            t0 + 100,
            ttl,
        ) {
            FileLockAcquireDecision::PersistAndNotify(lease) => lease,
            other => panic!("expected shared join, got {other:?}"),
        };
        assert_eq!(l2.generation, 2);
        assert_eq!(l2.shared_owners.len(), 2);

        // Exclusive upgrade blocked while client-b also holds shared.
        assert!(matches!(
            evaluate_file_lock_acquire(
                Some(&l2),
                l2.generation,
                42,
                "client-a",
                HardLockKind::Exclusive,
                t0 + 200,
                ttl,
            ),
            FileLockAcquireDecision::Blocked(_)
        ));

        // client-b releases -> client-a remains at generation 3.
        let l3 = match evaluate_file_lock_release(Some(&l2), "client-b", t0 + 300) {
            FileLockReleaseDecision::UpdateAndNotify(lease) => lease,
            other => panic!("expected partial release update, got {other:?}"),
        };
        assert_eq!(l3.generation, 3);
        assert_eq!(l3.shared_owners, BTreeSet::from(["client-a".to_owned()]));

        // Sole shared holder upgrades to exclusive -> generation 4.
        let l4 = match evaluate_file_lock_acquire(
            Some(&l3),
            l3.generation,
            42,
            "client-a",
            HardLockKind::Exclusive,
            t0 + 400,
            ttl,
        ) {
            FileLockAcquireDecision::PersistAndNotify(lease) => lease,
            other => panic!("expected exclusive upgrade, got {other:?}"),
        };
        assert_eq!(l4.generation, 4);
        assert_eq!(l4.exclusive_owner.as_deref(), Some("client-a"));

        // After expiry, client-b takes over with strictly monotonic generation 5.
        let expired_now = l4.lease_expires_at_unix_ms + 1;
        let l5 = match evaluate_file_lock_acquire(
            Some(&l4),
            l4.generation,
            42,
            "client-b",
            HardLockKind::Exclusive,
            expired_now,
            ttl,
        ) {
            FileLockAcquireDecision::PersistAndNotify(lease) => lease,
            other => panic!("expected expired takeover, got {other:?}"),
        };
        assert_eq!(l5.generation, 5);
        assert_eq!(l5.exclusive_owner.as_deref(), Some("client-b"));

        // Stale client-a renew with generation 4 is fenced and rejected.
        assert!(is_file_lock_owner_fenced(
            Some(&l5),
            "client-a",
            l4.generation,
            expired_now
        ));
        assert!(matches!(
            evaluate_file_lock_renew(
                Some(&l5),
                "client-a",
                Some(l4.generation),
                expired_now,
                ttl,
            ),
            FileLockRenewDecision::Lost(Some(ref current)) if current.generation == 5
        ));
    }
}
