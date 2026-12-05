//! Backend-neutral Janitor/GC eligibility and sweep key validation (SFS-1038).

use std::collections::{HashMap, HashSet};

use crate::janitor::{JanitorEligibility, JanitorProtection};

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

/// Combines local and remote protection to classify deletion eligibility.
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
/// contains no control characters or traversal path segments.
#[must_use]
pub fn safe_sweep_key(prefix: &str, key: &str) -> bool {
    let Some(suffix) = key.strip_prefix(prefix) else {
        return false;
    };
    !suffix.is_empty()
        && key.len() <= 1024
        && !key.bytes().any(|byte| byte.is_ascii_control())
        && !suffix.split('/').any(|part| matches!(part, "." | ".."))
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn sweep_checkpoint_accepts_empty_key_segment() {
        assert!(safe_sweep_key("vol/objects/", "vol/objects/import//file"));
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
