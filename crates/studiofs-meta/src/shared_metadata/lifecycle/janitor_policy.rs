//! Backend-neutral Janitor/GC eligibility, deletion-fence pruning, monotonic
//! payload upload watermark, and sweep key validation policies (SFS-1038).

use std::collections::{HashMap, HashSet};

use crate::janitor::{JanitorEligibility, JanitorProtection};

/// Number of low bits holding the per-namespace payload object counter (`2^39`).
pub const PAYLOAD_OBJECT_COUNTER_BITS: u32 = 39;

/// Bitmask for the per-namespace payload object counter (`(1 << 39) - 1 = 549_755_813_887`).
pub const PAYLOAD_OBJECT_COUNTER_MASK: u64 = (1_u64 << PAYLOAD_OBJECT_COUNTER_BITS) - 1;

/// Default seconds a deletion claim stays leased; an object's deletes must finish inside it.
pub const DEFAULT_JANITOR_DELETION_CLAIM_LEASE_SECS: i64 = 60;

/// Maximum finished deletion fence rows pruned per atomic janitor batch.
pub const JANITOR_DELETION_FENCE_PRUNE_BATCH_ROWS: usize = 1_024;

/// Maximum batches executed in one `prune_deletion_fences` call.
pub const JANITOR_DELETION_FENCE_PRUNE_MAX_BATCHES: usize = 64;

/// Authoritative remote reachability and GC candidate state returned by a
/// shared metadata backend for one janitor eligibility batch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JanitorRemoteProtection {
    /// Object IDs currently referenced by live remote metadata.
    pub referenced: HashSet<u64>,
    /// Object IDs pinned by a live or mount-leased snapshot.
    pub snapshot_pins: HashSet<u64>,
    /// Durable GC queue entries: `object_id -> (eligible_at_secs, is_eligible_now)`.
    pub gc_candidates: HashMap<u64, (i64, bool)>,
}

/// Lifecycle state of an upload-ledger object deletion fence row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeletionFenceState {
    /// Active upload still in progress.
    Uploading,
    /// Upload completed, awaiting metadata publication.
    Uploaded,
    /// Waiting for reconciliation retry.
    RetryWait,
    /// Published into live metadata.
    Published,
    /// Terminal fence awaiting or undergoing remote deletion.
    DeletePending,
    /// Remote deletion confirmed.
    Deleted,
}

/// Decomposes a namespaced payload object ID into `(payload_namespace, counter)`.
#[must_use]
pub const fn payload_object_namespace_and_counter(object_id: u64) -> (u32, u64) {
    let namespace = (object_id >> PAYLOAD_OBJECT_COUNTER_BITS) as u32;
    let counter = object_id & PAYLOAD_OBJECT_COUNTER_MASK;
    (namespace, counter)
}

/// Computes the monotonic watermark advance `max(current, proposed)`.
///
/// Watermarks strictly never regress and are never deleted once persisted.
#[must_use]
pub const fn advance_watermark_monotonic(current: Option<u64>, proposed: u64) -> u64 {
    match current {
        Some(existing) if existing >= proposed => existing,
        _ => proposed,
    }
}

/// Returns `true` when `object_id`'s per-namespace counter is strictly below
/// `watermark_acked_through`.
///
/// The owning client never allocates or registers a new object ID below its
/// acknowledged watermark, so a row-less ID below the watermark may be a
/// pruned deletion fence.
#[must_use]
pub const fn is_object_below_payload_watermark(
    object_id: u64,
    watermark_acked_through: u64,
) -> bool {
    (object_id & PAYLOAD_OBJECT_COUNTER_MASK) < watermark_acked_through
}

/// Pure pruned-fence predicate matching `snapshot_reachability::pruned_fence`.
///
/// A row-less object ID is treated as a pruned deletion fence (and therefore
/// fenced against late upload registration or publication) if and only if it is
/// below its namespace's acknowledged watermark and neither currently referenced
/// nor pinned by any snapshot.
#[must_use]
pub const fn is_pruned_deletion_fence(
    object_id: u64,
    watermark_acked_through: Option<u64>,
    is_referenced: bool,
    is_snapshot_pinned: bool,
) -> bool {
    matches!(
        watermark_acked_through,
        Some(acked_through)
            if is_object_below_payload_watermark(object_id, acked_through)
                && !is_referenced
                && !is_snapshot_pinned
    )
}

/// Pure policy deciding whether an upload-ledger deletion fence row may be
/// pruned by Janitor.
///
/// Only finished fences (`DeletePending` or `Deleted`) that have no active
/// reconciliation owner, no recorded `last_error`, and lie strictly below their
/// payload namespace watermark may be pruned.
#[must_use]
pub const fn is_deletion_fence_prunable(
    state: DeletionFenceState,
    has_reconcile_owner: bool,
    has_last_error: bool,
    below_watermark: bool,
) -> bool {
    matches!(
        state,
        DeletionFenceState::DeletePending | DeletionFenceState::Deleted
    ) && !has_reconcile_owner
        && !has_last_error
        && below_watermark
}

/// Pure policy deciding whether a GC candidate queue row may be pruned.
///
/// An acknowledged queue row only stops backfill from re-enqueueing its fence;
/// once the fence row itself has been pruned, the acknowledged queue row can be
/// removed.
#[must_use]
pub const fn is_gc_queue_row_prunable(is_acknowledged: bool, fence_row_exists: bool) -> bool {
    is_acknowledged && !fence_row_exists
}

/// Evaluates per-object janitor eligibility by combining local references,
/// local pending deletion markers, and authoritative remote protection state.
#[must_use]
pub fn evaluate_janitor_eligibility(
    object_ids: &[u64],
    local_referenced: &HashSet<u64>,
    local_pending_deletions: &HashMap<u64, i64>,
    remote: &JanitorRemoteProtection,
) -> JanitorProtection {
    let mut protection = HashMap::with_capacity(object_ids.len());
    for object_id in object_ids {
        let is_protected = local_referenced.contains(object_id)
            || remote.referenced.contains(object_id)
            || remote.snapshot_pins.contains(object_id);
        let gc_candidate = remote.gc_candidates.get(object_id).copied();
        protection.insert(
            *object_id,
            if is_protected {
                JanitorEligibility::Protected
            } else if gc_candidate.is_some_and(|(_, eligible)| !eligible) {
                JanitorEligibility::Deferred
            } else {
                let pending_deletion = local_pending_deletions.get(object_id).copied();
                let pending_deletion = gc_candidate
                    .map(|(eligible_at, _)| {
                        pending_deletion.map_or(eligible_at, |local| local.max(eligible_at))
                    })
                    .or(pending_deletion);
                JanitorEligibility::Eligible { pending_deletion }
            },
        );
    }
    protection
}

/// Extracts the canonical object ID from a data-prefix object key
/// (`<prefix><4-hex-shard>/<16-hex-object-id>[/0]`), validating shard match.
#[must_use]
pub fn canonical_sweep_object_id(prefix: &str, key: &str) -> Option<u64> {
    let suffix = key.strip_prefix(prefix)?;
    let mut parts = suffix.split('/');
    let shard = parts.next()?;
    let object_id = parts.next()?;
    let canonical_hex = |part: &str, length| {
        part.len() == length
            && part
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    if !canonical_hex(shard, 4) || !canonical_hex(object_id, 16) {
        return None;
    }
    let object_id = u64::from_str_radix(object_id, 16).ok()?;
    if u16::from_str_radix(shard, 16).ok()? != object_id as u16 {
        return None;
    }
    match (parts.next(), parts.next()) {
        (None, None) | (Some("0"), None) => Some(object_id),
        _ => None,
    }
}

/// Validates that a persisted sweep checkpoint key belongs to `prefix` and
/// contains no control characters or empty/traversal path segments.
#[must_use]
pub fn safe_sweep_key(prefix: &str, key: &str) -> bool {
    let Some(suffix) = key.strip_prefix(prefix) else {
        return false;
    };
    !suffix.is_empty()
        && !suffix
            .bytes()
            .any(|byte| byte == 0 || byte.is_ascii_control())
        && suffix
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_monotonicity_never_regresses_and_matches_id_layout() {
        assert_eq!(advance_watermark_monotonic(None, 10), 10);
        assert_eq!(advance_watermark_monotonic(Some(10), 25), 25);
        assert_eq!(advance_watermark_monotonic(Some(25), 24), 25);
        assert_eq!(advance_watermark_monotonic(Some(25), 25), 25);

        let object_id = (5_u64 << PAYLOAD_OBJECT_COUNTER_BITS) | 24_u64;
        assert_eq!(payload_object_namespace_and_counter(object_id), (5, 24));
        assert!(is_object_below_payload_watermark(object_id, 25));
        assert!(!is_object_below_payload_watermark(object_id, 24));
    }

    #[test]
    fn pruned_fence_and_deletion_fence_pruning_preserve_safety_invariants() {
        let obj = (2_u64 << PAYLOAD_OBJECT_COUNTER_BITS) | 10_u64;
        // Below watermark + unreferenced + unpinned => pruned fence.
        assert!(is_pruned_deletion_fence(obj, Some(11), false, false));
        // Referenced or snapshot-pinned => never a pruned fence.
        assert!(!is_pruned_deletion_fence(obj, Some(11), true, false));
        assert!(!is_pruned_deletion_fence(obj, Some(11), false, true));
        // At or above watermark => not pruned.
        assert!(!is_pruned_deletion_fence(obj, Some(10), false, false));
        assert!(!is_pruned_deletion_fence(obj, None, false, false));

        // Fence pruning requires finished state, no owner, no error, and below watermark.
        assert!(is_deletion_fence_prunable(
            DeletionFenceState::DeletePending,
            false,
            false,
            true
        ));
        assert!(is_deletion_fence_prunable(
            DeletionFenceState::Deleted,
            false,
            false,
            true
        ));
        assert!(!is_deletion_fence_prunable(
            DeletionFenceState::DeletePending,
            true,
            false,
            true
        ));
        assert!(!is_deletion_fence_prunable(
            DeletionFenceState::DeletePending,
            false,
            true,
            true
        ));
        assert!(!is_deletion_fence_prunable(
            DeletionFenceState::DeletePending,
            false,
            false,
            false
        ));
        assert!(!is_deletion_fence_prunable(
            DeletionFenceState::Published,
            false,
            false,
            true
        ));

        assert!(is_gc_queue_row_prunable(true, false));
        assert!(!is_gc_queue_row_prunable(true, true));
        assert!(!is_gc_queue_row_prunable(false, false));
    }

    #[test]
    fn janitor_eligibility_combines_local_and_remote_protection() {
        let local_referenced = HashSet::from([1]);
        let local_pending = HashMap::from([(4, 100), (5, 300)]);
        let remote = JanitorRemoteProtection {
            referenced: HashSet::from([2]),
            snapshot_pins: HashSet::from([3]),
            gc_candidates: HashMap::from([(4, (200, true)), (5, (250, true)), (6, (400, false))]),
        };

        let result = evaluate_janitor_eligibility(
            &[1, 2, 3, 4, 5, 6, 7],
            &local_referenced,
            &local_pending,
            &remote,
        );
        assert_eq!(result[&1], JanitorEligibility::Protected);
        assert_eq!(result[&2], JanitorEligibility::Protected);
        assert_eq!(result[&3], JanitorEligibility::Protected);
        assert_eq!(
            result[&4],
            JanitorEligibility::Eligible {
                pending_deletion: Some(200)
            }
        );
        assert_eq!(
            result[&5],
            JanitorEligibility::Eligible {
                pending_deletion: Some(300)
            }
        );
        assert_eq!(result[&6], JanitorEligibility::Deferred);
        assert_eq!(
            result[&7],
            JanitorEligibility::Eligible {
                pending_deletion: None
            }
        );
    }

    #[test]
    fn sweep_key_validation_accepts_canonical_and_rejects_traversal() {
        let key = "data/002a/000000000000002a/0";
        assert_eq!(canonical_sweep_object_id("data/", key), Some(0x2a));
        assert!(safe_sweep_key("data/", key));
        assert!(!safe_sweep_key("data/", "data/../escape"));
        assert!(!safe_sweep_key("data/", "other/002a/000000000000002a"));
        assert_eq!(
            canonical_sweep_object_id("data/", "data/002b/000000000000002a"),
            None
        );
    }
}
