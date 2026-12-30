//! Backend-neutral local journal cursor, interval algebra, and pending window state.
//!
//! All local `redb` counter key names are kept byte-identical to 0.2.5/0.2.6 for
//! forward and backward local-cache compatibility.

use std::time::Instant;

use crate::engine::{MetaError, MetaInodes, MetaResult};
use crate::redb_engine::RedbMetaEngine;
use crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ;

use super::remote_apply::{
    HiddenWindowProjection, RemoteReplayApplyOutcome, RemoteReplayExecution,
    VisibleWindowProjection,
};

/// Local redb counter holding the last applied shared metadata batch version.
pub const LOCAL_PG_VERSION_COUNTER: &str = "pgLastAppliedBatchVersion";
/// Local redb counter holding the last applied namespace batch version.
pub(crate) const LOCAL_PG_NAMESPACE_VERSION_COUNTER: &str = "pgLastAppliedNamespaceBatchVersion";
/// Local redb counter holding `client_slot + 1` (0 means unassigned).
pub(crate) const LOCAL_PG_CLIENT_SLOT_COUNTER: &str = "pgClientSlotPlusOne";
/// Per-volume restore-stage owner tag; a replace that wiped it would orphan old stages.
pub const LOCAL_PG_RETAINED_RESTORE_OWNER_COUNTER: &str = "retainedRestoreOwner";
/// Local event log prune batch size (rows per redb transaction).
pub(crate) const LOCAL_EVENT_LOG_PRUNE_BATCH_ROWS: usize = 256;
/// Maximum local event log prune batches per poll tick.
pub(crate) const LOCAL_EVENT_LOG_PRUNE_MAX_BATCHES_PER_POLL: usize = 16;
/// Local redb counter marking pending local-graph recovery after redb repair.
pub(crate) const LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER: &str =
    "pgRedbRepairLocalGraphRecoveryPending";
/// Local redb counter recording the self-replay boundary during redb repair.
pub(crate) const LOCAL_PG_REPAIR_SELF_REPLAY_END_COUNTER: &str = "pgRedbRepairSelfReplayEnd";
/// Set by every open of this binary, which makes local events durable before
/// publishing them. A legacy image without it may predate its own published
/// events after an unclean shutdown.
pub(crate) const LOCAL_PG_PUBLICATION_FENCE_COUNTER: &str = "pgPublicationDurabilityFence";
/// Local redb counter marking a fresh client awaiting its initial checkpoint bootstrap.
pub(crate) const LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER: &str = "pgFreshClientPending";

pub(crate) const LEGACY_LOCAL_PG_INODE_ACTIVE_RANGE_START_COUNTER: &str = "pgInodeActiveRangeStart";
pub(crate) const LEGACY_LOCAL_PG_INODE_ACTIVE_RANGE_END_COUNTER: &str = "pgInodeActiveRangeEnd";
pub(crate) const LEGACY_LOCAL_PG_INODE_RESERVED_RANGE_END_COUNTER: &str = "pgInodeReservedRangeEnd";
pub(crate) const LOCAL_PG_INODE_CURRENT_WINDOW_START_COUNTER: &str = "pgInodeCurrentWindowStart";
pub(crate) const LOCAL_PG_INODE_CURRENT_WINDOW_END_COUNTER: &str = "pgInodeCurrentWindowEnd";
pub(crate) const LOCAL_PG_INODE_PREFETCHED_WINDOW_START_COUNTER: &str =
    "pgInodePrefetchedWindowStart";
pub(crate) const LOCAL_PG_INODE_PREFETCHED_WINDOW_NEXT_COUNTER: &str =
    "pgInodePrefetchedWindowNext";
pub(crate) const LOCAL_PG_INODE_PREFETCHED_WINDOW_END_COUNTER: &str = "pgInodePrefetchedWindowEnd";

/// Mode controlling how a startup serving checkpoint is imported into local `redb`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StartupSnapshotImportMode {
    ReplaceLocalState,
    ReplaceLocalStatePreservingEventLog,
    PreserveLocalState,
}

/// Hint attached to a local mutation to avoid unnecessary full window rescans.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PendingMutationHint {
    Unknown,
    /// A single redb xattr transaction ending in touch_xattr_ctime_in_txn.
    Xattr,
    LocalOnly,
    LocalOnlyDeletion,
}

/// Pending local mutation batch state guarded by `pending_state`.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PendingReplicationState {
    pub(crate) ops: u32,
    pub(crate) started_at: Option<Instant>,
    pub(crate) last_mutation_at: Option<Instant>,
    pub(crate) force_flush: bool,
    pub(crate) event_start: Option<u64>,
    pub(crate) event_end: u64,
}

/// Cached projection of the pending event window `[event_start, event_end)`.
/// It is valid only while the pending state still names exactly that window.
pub(crate) struct PendingHiddenWindow {
    pub(crate) event_start: u64,
    pub(crate) event_end: u64,
    pub(crate) projection: HiddenWindowProjection,
}

/// Cached projection of a remote-visible pending event window
/// `[event_start, event_end)`, valid under the same rule as
/// [`PendingHiddenWindow`].
pub(crate) struct PendingVisibleWindow {
    pub(crate) event_start: u64,
    pub(crate) event_end: u64,
    pub(crate) projection: VisibleWindowProjection,
}

/// Half-open local journal sequence range: `start` is included and `end` is excluded.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct LocalEventRange {
    pub(crate) start: u64,
    pub(crate) end: u64,
}

/// In-memory dispositions for local journal ranges not covered by the cursor.
///
/// These markers let a live engine skip work already rejected, locally retired,
/// or published while the contiguous durable cursor remains behind a gap.
/// Restart reloads the durable cursor and reevaluates the remaining local
/// journal. A BYOS quarantine also restores held and completed ranges.
#[derive(Clone, Default)]
pub(crate) struct LocalEventProgress {
    /// Durable attachment conflicts. Also included in rejected for cursor accounting.
    pub(crate) quarantined: Vec<LocalEventRange>,
    /// Derived from intact held operations. These SetAttr snapshots record
    /// child changes and carry no independent authority over their parents.
    pub(crate) held_parent_rows: Vec<(u64, crate::types::Ino)>,
    /// Unacknowledged oversized events and attachment conflicts.
    pub(crate) rejected: Vec<LocalEventRange>,
    /// Ranges fully retired locally, including applied publication prefixes.
    pub(crate) completed: Vec<LocalEventRange>,
    /// Completed without publication; the shared log cannot restore their local namespace.
    pub(crate) local_only_completed: Vec<LocalEventRange>,
    /// Ranges committed to the shared backend and awaiting local self-acknowledgment.
    pub(crate) published: Vec<LocalEventRange>,
    /// Complete projected prefixes, gated by the last batch of their publication.
    pub(crate) published_prefixes: Vec<(i64, Vec<LocalEventRange>)>,
}

/// Claimed snapshot of pending local mutations handed to the flush path.
#[derive(Clone, Copy)]
pub(crate) struct ClaimedPendingBatch {
    pub(crate) ops: u32,
    pub(crate) started_at: Option<Instant>,
    pub(crate) last_mutation_at: Option<Instant>,
    pub(crate) force_flush: bool,
    pub(crate) event_start: u64,
    pub(crate) event_end: u64,
}

/// Whether a recovered (unclean) redb image is still this client's local
/// authority: the publication fence was active and no graph repair was pending.
pub(crate) fn local_graph_survives_unclean_shutdown(local: &RedbMetaEngine) -> MetaResult<bool> {
    Ok(local.get_counter(LOCAL_PG_PUBLICATION_FENCE_COUNTER)? != 0
        && local.get_counter(LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER)? == 0)
}

/// Returns `true` when `name` is a local-only replication/allocator state counter
/// that must be preserved across serving-checkpoint imports.
pub(crate) fn is_local_pg_snapshot_state_counter(name: &str) -> bool {
    matches!(
        name,
        crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ
            | crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ
            | crate::schema::counters::LOCAL_DENTRY_MUTATION_BASELINE_VERSION
            | crate::schema::counters::LOCAL_RETAINED_CHILD_PURGE_SEQ
            | LOCAL_PG_CLIENT_SLOT_COUNTER
            | LOCAL_PG_RETAINED_RESTORE_OWNER_COUNTER
            | LOCAL_PG_REPAIR_LOCAL_GRAPH_RECOVERY_COUNTER
            | LOCAL_PG_REPAIR_SELF_REPLAY_END_COUNTER
            | LOCAL_PG_PUBLICATION_FENCE_COUNTER
            | LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER
            | LEGACY_LOCAL_PG_INODE_ACTIVE_RANGE_START_COUNTER
            | LEGACY_LOCAL_PG_INODE_ACTIVE_RANGE_END_COUNTER
            | LEGACY_LOCAL_PG_INODE_RESERVED_RANGE_END_COUNTER
            | LOCAL_PG_INODE_CURRENT_WINDOW_START_COUNTER
            | LOCAL_PG_INODE_CURRENT_WINDOW_END_COUNTER
            | LOCAL_PG_INODE_PREFETCHED_WINDOW_START_COUNTER
            | LOCAL_PG_INODE_PREFETCHED_WINDOW_NEXT_COUNTER
            | LOCAL_PG_INODE_PREFETCHED_WINDOW_END_COUNTER
    )
}

/// Sort ranges and merge overlaps or adjacency without replacing the vector.
pub(crate) fn merge_local_event_ranges(ranges: &mut Vec<LocalEventRange>) {
    if ranges.len() < 2 {
        return;
    }
    ranges.sort_unstable_by_key(|range| (range.start, range.end));
    let mut write_index = 0;
    for read_index in 1..ranges.len() {
        let range = ranges[read_index];
        if range.start <= ranges[write_index].end {
            ranges[write_index].end = ranges[write_index].end.max(range.end);
        } else {
            write_index += 1;
            ranges[write_index] = range;
        }
    }
    ranges.truncate(write_index + 1);
}

/// Remove acknowledged intervals and clip a remaining interval at `cursor`.
pub(crate) fn trim_local_event_ranges_before(ranges: &mut Vec<LocalEventRange>, cursor: u64) {
    ranges.retain(|range| range.end > cursor);
    for range in ranges.iter_mut() {
        range.start = range.start.max(cursor);
    }
}

/// Remove applied intervals from a sorted range set.
pub(crate) fn subtract_local_event_ranges(
    ranges: &[LocalEventRange],
    applied: &[LocalEventRange],
) -> Vec<LocalEventRange> {
    let mut remaining = Vec::new();
    for range in ranges {
        let mut cursor = range.start;
        for applied_range in applied {
            if applied_range.end <= cursor {
                continue;
            }
            if applied_range.start >= range.end {
                break;
            }
            if applied_range.start > cursor {
                remaining.push(LocalEventRange {
                    start: cursor,
                    end: applied_range.start.min(range.end),
                });
            }
            cursor = cursor.max(applied_range.end);
            if cursor >= range.end {
                break;
            }
        }
        if cursor < range.end {
            remaining.push(LocalEventRange {
                start: cursor,
                end: range.end,
            });
        }
    }
    remaining
}

/// Compute the durable flushed-event cursor implied by `progress` and `completed`.
pub(crate) fn flushed_event_seq_for_progress(
    cursor: u64,
    applied_version: i64,
    progress: &LocalEventProgress,
    completed: &[LocalEventRange],
) -> u64 {
    // A completed range cannot jump over a mapped publication whose remote version
    // has not replayed locally; once applied, that prefix counts as completed.
    // Unmapped publications are not barriers, so they cannot pin the cursor.
    let mut barriers = progress.rejected.clone();
    let mut completed = completed.to_vec();
    for (version, ranges) in &progress.published_prefixes {
        if *version <= applied_version {
            completed.extend_from_slice(ranges);
        } else {
            barriers.extend_from_slice(ranges);
        }
    }
    merge_local_event_ranges(&mut barriers);
    merge_local_event_ranges(&mut completed);
    flushed_event_seq_after_completed_ranges(cursor, &completed, &barriers)
}

/// Advance through completed intervals without crossing any rejected interval.
pub(crate) fn flushed_event_seq_after_completed_ranges(
    cursor: u64,
    completed: &[LocalEventRange],
    rejected: &[LocalEventRange],
) -> u64 {
    let mut next = cursor.max(1);
    let mut completed_index = completed.partition_point(|range| range.end <= next);
    let mut rejected_index = rejected.partition_point(|range| range.end <= next);

    loop {
        if rejected
            .get(rejected_index)
            .is_some_and(|range| range.start <= next)
        {
            break;
        }
        let Some(completed_range) = completed.get(completed_index) else {
            break;
        };
        if completed_range.start > next {
            break;
        }
        if let Some(rejected_range) = rejected.get(rejected_index)
            && rejected_range.start < completed_range.end
        {
            next = rejected_range.start;
            break;
        }

        next = completed_range.end;
        completed_index += 1;
        while rejected
            .get(rejected_index)
            .is_some_and(|range| range.end <= next)
        {
            rejected_index += 1;
        }
    }
    next
}

/// Acquire a mutex while honoring cooperative replay deadline/cancellation checks.
pub(crate) fn lock_with_replay_execution<'a, T>(
    mutex: &'a std::sync::Mutex<T>,
    execution: Option<&RemoteReplayExecution<'_>>,
    poison_message: &'static str,
) -> MetaResult<std::sync::MutexGuard<'a, T>> {
    if let Some(execution) = execution {
        loop {
            execution.check()?;
            match mutex.try_lock() {
                Ok(guard) => return Ok(guard),
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    return Err(MetaError::Storage(poison_message.to_string()));
                }
                Err(std::sync::TryLockError::WouldBlock) => execution.wait_for_lock_retry(),
            }
        }
    }

    mutex
        .lock()
        .map_err(|_| MetaError::Storage(poison_message.to_string()))
}

/// Load the persisted local applied batch version from local `redb`.
pub(crate) fn load_persisted_local_version(local: &RedbMetaEngine) -> MetaResult<i64> {
    let version = local.get_counter(LOCAL_PG_VERSION_COUNTER)?;
    Ok(version.min(i64::MAX as u64) as i64)
}

/// Load the persisted local applied namespace batch version from local `redb`.
pub(crate) fn load_persisted_namespace_version(local: &RedbMetaEngine) -> MetaResult<i64> {
    let version = local.get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)?;
    Ok(version.min(i64::MAX as u64) as i64)
}

/// Load the persisted durable flushed local event sequence cursor from local `redb`.
pub(crate) fn load_persisted_flushed_event_seq(local: &RedbMetaEngine) -> MetaResult<u64> {
    let flushed = local.get_counter(LOCAL_PG_FLUSHED_EVENT_SEQ)?;
    let pruned_through =
        local.get_counter(crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ)?;
    Ok(if pruned_through == 0 {
        flushed
    } else {
        flushed.max(pruned_through.saturating_add(1))
    })
}

/// Write the replay cursor counters inside an active local `redb` write transaction.
pub(crate) fn write_replay_position_in_txn(
    txn: &redb::WriteTransaction,
    outcome: &RemoteReplayApplyOutcome,
) -> MetaResult<()> {
    let positions = [
        (
            LOCAL_PG_VERSION_COUNTER,
            (outcome.max_version >= 0).then_some(outcome.max_version as u64),
        ),
        (
            LOCAL_PG_NAMESPACE_VERSION_COUNTER,
            (outcome.max_namespace_version >= 0).then_some(outcome.max_namespace_version as u64),
        ),
        (LOCAL_PG_FLUSHED_EVENT_SEQ, outcome.flushed_event_seq),
    ];
    RedbMetaEngine::update_counters_in_txn(txn, &positions)?;
    if let Some(flushed) = outcome.flushed_event_seq {
        RedbMetaEngine::prune_acknowledged_base_replacements_in_txn(txn, flushed)?;
    }
    Ok(())
}

/// Returns `true` when the local `redb` overlay tables contain any unacknowledged mutation.
pub(crate) fn has_any_local_overlay_mutation(local: &RedbMetaEngine) -> MetaResult<bool> {
    Ok(!local.local_overlay_inodes()?.is_empty()
        || !local.local_overlay_attr_inodes()?.is_empty()
        || !local.local_overlay_dentries()?.is_empty()
        || !local.local_overlay_symlink_inodes()?.is_empty()
        || !local.local_overlay_xattr_keys()?.is_empty()
        || !local.local_overlay_acl_keys()?.is_empty())
}

/// Determines how a startup serving checkpoint should be imported into local `redb`.
pub(crate) fn startup_snapshot_import_mode(
    local: &RedbMetaEngine,
    persisted_version: i64,
) -> MetaResult<Option<StartupSnapshotImportMode>> {
    if persisted_version > 0 {
        return Ok(None);
    }
    let has_unflushed_local_events = load_persisted_flushed_event_seq(local)?
        < local.get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?;
    if has_unflushed_local_events && has_any_local_overlay_mutation(local)? {
        return Ok(Some(StartupSnapshotImportMode::PreserveLocalState));
    }
    Ok(Some(StartupSnapshotImportMode::ReplaceLocalState))
}

/// Computes the replay starting version from a checkpoint version and advertised head.
pub(crate) fn snapshot_replay_start_version(
    checkpoint_version: i64,
    advertised_head_version: i64,
) -> i64 {
    checkpoint_version
        .max(0)
        .min(advertised_head_version.max(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_local_event_ranges_reuses_capacity_and_coalesces_intervals() {
        let mut ranges = Vec::with_capacity(16);
        ranges.extend([
            LocalEventRange { start: 9, end: 12 },
            LocalEventRange { start: 1, end: 3 },
            LocalEventRange { start: 3, end: 5 },
            LocalEventRange { start: 4, end: 10 },
            LocalEventRange { start: 15, end: 17 },
        ]);
        let capacity = ranges.capacity();

        merge_local_event_ranges(&mut ranges);

        assert_eq!(
            ranges,
            vec![
                LocalEventRange { start: 1, end: 12 },
                LocalEventRange { start: 15, end: 17 },
            ]
        );
        assert_eq!(ranges.capacity(), capacity);
    }
}
