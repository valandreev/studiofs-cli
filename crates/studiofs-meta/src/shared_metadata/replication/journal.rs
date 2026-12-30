//! Local journal selection, acknowledgment, replay transactions, and flush recovery.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
#[cfg(test)]
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tracing::warn;

use crate::engine::{MetaError, MetaInodes, MetaResult};
use crate::events::MetaEvent;
use crate::redb_engine::RedbMetaEngine;
use crate::schema::{ROOT_INO, UploadState};
use crate::types::{FileType, Ino};

use super::coordinator::{
    PendingServingReplay, PendingServingReplayMode, SelectedLocalEvents,
    attrs_are_repair_candidate_baseline, attrs_match_repair_candidate, local_event_range_contains,
    push_repaired_overlay_events, restorable_recovery_dentries, should_flush_due_interval,
};
#[cfg(test)]
use super::local_state::LOCAL_PG_NAMESPACE_VERSION_COUNTER;
use super::local_state::{
    ClaimedPendingBatch, LOCAL_PG_VERSION_COUNTER, LocalEventProgress, LocalEventRange,
    PendingHiddenWindow, PendingMutationHint, PendingReplicationState, PendingVisibleWindow,
    flushed_event_seq_for_progress, lock_with_replay_execution, merge_local_event_ranges,
    subtract_local_event_ranges, trim_local_event_ranges_before,
};
use super::remote_apply::{
    HiddenWindowProjection, RemoteApplyCoordinator, RemoteReplayApplyOutcome,
    RemoteReplayExecution, VisibleWindowProjection,
};

const LOCAL_ONLY_SUFFIX_CONTEXT_EVENTS: u64 = 16;

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CatchUpFaultPoint {
    BeforePageFetch {
        cursor: i64,
    },
    AfterPageFetch {
        cursor: i64,
        first_batch_version: Option<i64>,
        last_batch_version: Option<i64>,
    },
    AfterLocalPositionLockAcquired,
    AfterPendingStateRestore,
    BeforeLocalCommit {
        last_batch_version: i64,
    },
    BeforeFreshClientMarkerClear,
    /// Models a process interruption after the redb commit but before the
    /// in-memory cursor publication; drop and reopen the engine before retrying.
    AfterLocalCommit {
        last_batch_version: i64,
    },
}

#[cfg(test)]
/// Hook failures follow normal catch-up error handling and may update lifecycle state.
pub(crate) type CatchUpFaultHook = Arc<dyn Fn(CatchUpFaultPoint) -> MetaResult<()> + Send + Sync>;

/// Borrows the mount's existing journal state without widening its lock scope.
pub(crate) struct LocalJournal<'a> {
    pub(crate) local: &'a RedbMetaEngine,
    pub(crate) local_version: &'a AtomicI64,
    pub(crate) namespace_version: &'a AtomicI64,
    pub(crate) flushed_event_seq: &'a AtomicU64,
    /// Set after a failed publication whose outcome replay could not settle.
    /// The next publication replays first, so events a lost-reply publication
    /// already committed are acknowledged instead of published again.
    pub(crate) replay_before_publish: &'a AtomicBool,
    pub(crate) local_event_progress: &'a Mutex<LocalEventProgress>,
    pub(crate) local_position_lock: &'a Mutex<()>,
    pub(crate) pending_state: &'a Mutex<PendingReplicationState>,
    pub(crate) pending_hidden_window: &'a Mutex<Option<PendingHiddenWindow>>,
    pub(crate) pending_visible_window: &'a Mutex<Option<PendingVisibleWindow>>,
    pub(crate) active_open_inodes: &'a Mutex<HashMap<Ino, u32>>,
    pub(crate) inflight_replication_ops: &'a AtomicU32,
    pub(crate) volume_id: i64,
    pub(crate) flush_interval: Duration,
    pub(crate) flush_idle_grace: Duration,
    pub(crate) flush_ops_threshold: u32,
    #[cfg(test)]
    pub(crate) catch_up_fault_hook: &'a Mutex<Option<CatchUpFaultHook>>,
}

impl<'a> LocalJournal<'a> {
    /// Acquire the local replay position and pending mutation state together.
    ///
    /// When an operation needs both locks, it must acquire
    /// `local_position_lock` before `pending_state` and retain both until the
    /// coupled local cursor/serving-state transition is complete.
    pub(crate) fn lock_local_position_and_pending_state(
        &self,
    ) -> MetaResult<(
        std::sync::MutexGuard<'a, ()>,
        std::sync::MutexGuard<'a, PendingReplicationState>,
    )> {
        self.lock_local_position_and_pending_state_with_execution(None)
    }

    pub(crate) fn lock_local_position_and_pending_state_with_execution(
        &self,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<(
        std::sync::MutexGuard<'a, ()>,
        std::sync::MutexGuard<'a, PendingReplicationState>,
    )> {
        let position_guard = lock_with_replay_execution(
            self.local_position_lock,
            execution,
            "pg local position lock poisoned",
        )?;
        #[cfg(test)]
        self.run_catch_up_fault_hook(CatchUpFaultPoint::AfterLocalPositionLockAcquired)?;
        let pending_state = lock_with_replay_execution(
            self.pending_state,
            execution,
            "pg pending state lock poisoned",
        )?;
        if let Some(execution) = execution {
            execution.check()?;
        }
        Ok((position_guard, pending_state))
    }

    #[cfg(test)]
    pub(crate) fn persist_local_version(&self, version: i64) -> MetaResult<()> {
        let _guard = self
            .local_position_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg local position lock poisoned".to_string()))?;
        self.persist_local_version_locked(version)
    }

    /// Persist the version while the caller holds `local_position_lock`.
    pub(crate) fn persist_local_version_locked(&self, version: i64) -> MetaResult<()> {
        if version < 0 {
            return Ok(());
        }
        if version <= self.local_version.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.local
            .set_counter(LOCAL_PG_VERSION_COUNTER, version as u64)?;
        self.local_version.store(version, Ordering::SeqCst);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn persist_namespace_version(&self, version: i64) -> MetaResult<()> {
        if version < 0 {
            return Ok(());
        }
        let _guard = self
            .local_position_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg local position lock poisoned".to_string()))?;
        if version <= self.namespace_version.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.local
            .set_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER, version as u64)?;
        self.namespace_version.store(version, Ordering::SeqCst);
        Ok(())
    }

    pub(crate) fn reset_local_event_progress_after_state_replacement_locked(
        &self,
    ) -> MetaResult<()> {
        self.flushed_event_seq.store(0, Ordering::SeqCst);
        *self
            .local_event_progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = LocalEventProgress::default();
        self.local.clear_pending_self_replay()
    }

    #[cfg(test)]
    pub(crate) fn persist_flushed_event_seq(&self, seq: u64) -> MetaResult<()> {
        let _guard = self
            .local_position_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg local position lock poisoned".to_string()))?;
        if seq <= self.flushed_event_seq.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.local
            .persist_flushed_and_clear_base_replacements(Some(seq), &[], None)?;
        self.flushed_event_seq.store(seq, Ordering::SeqCst);
        Ok(())
    }

    pub(crate) fn quarantine_attachment_conflicts(
        &self,
        image: &crate::shared_metadata::byos::Image,
        end: u64,
    ) -> MetaResult<()> {
        let (_position, _pending) = self.lock_local_position_and_pending_state()?;
        let start = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        // Conflict selection must still see all rows of held operations.
        let excluded = self.local_event_exclusions(false)?;
        let mut progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("local journal progress poisoned".into()))?;
        let blocked =
            self.local
                .attachment_conflicts(image, start, end, &excluded, &progress.quarantined)?;
        if blocked.is_empty() || blocked == progress.quarantined {
            return Ok(());
        }
        let parents = self.local.held_parent_rows(&blocked)?;
        let tx = self.local.begin_write_txn()?;
        RedbMetaEngine::reconcile_held_parents(&tx, &parents, &progress.completed)?;
        RedbMetaEngine::save_attachment_progress(
            &tx,
            &blocked,
            &progress.completed,
            &progress.local_only_completed,
        )?;
        tx.commit()?;
        progress.rejected.extend_from_slice(&blocked);
        merge_local_event_ranges(&mut progress.rejected);
        progress.held_parent_rows = parents;
        progress.quarantined = blocked;
        self.local.publication_progress.notify_waiters();
        warn!(
            volume_id = self.volume_id,
            "BYOS conflict: unpublished local work quarantined for explicit recovery"
        );
        Ok(())
    }

    pub(crate) fn reject_local_event_ranges(&self, ranges: &[LocalEventRange]) -> MetaResult<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        let (_position_guard, _pending_state) = self.lock_local_position_and_pending_state()?;
        let cursor = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        let mut progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))?;
        for range in ranges {
            let start = range.start.max(cursor);
            if start < range.end {
                progress.rejected.push(LocalEventRange {
                    start,
                    end: range.end,
                });
            }
        }
        merge_local_event_ranges(&mut progress.rejected);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn mark_local_event_ranges_published(
        &self,
        ranges: &[LocalEventRange],
    ) -> MetaResult<()> {
        self.mark_local_event_ranges_published_with_prefix(ranges, None)
    }

    pub(crate) fn mark_local_event_ranges_published_with_prefix(
        &self,
        ranges: &[LocalEventRange],
        prefix: Option<(i64, Vec<LocalEventRange>)>,
    ) -> MetaResult<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        let (_position_guard, _pending_state) = self.lock_local_position_and_pending_state()?;
        let mut progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))?;
        let cursor = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        for range in ranges {
            let start = range.start.max(cursor);
            if start < range.end {
                progress.published.push(LocalEventRange {
                    start,
                    end: range.end,
                });
            }
        }
        merge_local_event_ranges(&mut progress.published);
        if let Some((last, mut prefix)) = prefix {
            if !progress.quarantined.is_empty() {
                // A successful reply covers the whole request. Gate each
                // projected row by its own version and any hidden local
                // bookkeeping by the final version of this same request.
                let proof = self.local.dispatched_versions()?;
                if proof.last().is_some_and(|p| p.version == last) {
                    for part in proof.into_iter().take_while(|p| p.version < last) {
                        prefix = subtract_local_event_ranges(&prefix, &part.ranges);
                        progress
                            .published_prefixes
                            .push((part.version, part.ranges));
                    }
                }
            }
            progress.published_prefixes.push((last, prefix));
        }
        Ok(())
    }

    pub(crate) fn complete_local_event_ranges(&self, ranges: &[LocalEventRange]) -> MetaResult<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        let (_position_guard, _pending_state) = self.lock_local_position_and_pending_state()?;
        self.complete_local_event_ranges_locked(ranges)
    }

    /// Complete ranges while the caller holds the local-position and pending-state locks.
    pub(crate) fn complete_local_event_ranges_locked(
        &self,
        ranges: &[LocalEventRange],
    ) -> MetaResult<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        let mut progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))?;
        let cursor = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        // Commit the in-memory ledger only after the matching durable cursor write succeeds.
        let mut completed_ranges = progress.completed.clone();
        for range in ranges {
            let start = range.start.max(cursor);
            if start < range.end {
                completed_ranges.push(LocalEventRange {
                    start,
                    end: range.end,
                });
            }
        }
        merge_local_event_ranges(&mut completed_ranges);
        let mut local_only_completed = progress.local_only_completed.clone();
        local_only_completed.extend(subtract_local_event_ranges(ranges, &progress.published));
        merge_local_event_ranges(&mut local_only_completed);

        let next = flushed_event_seq_for_progress(
            cursor,
            self.local_version.load(Ordering::SeqCst),
            &progress,
            &completed_ranges,
        );
        // One write transaction covers the cursor and the marker prune; none opens when neither changes.
        let advanced = (next > cursor).then_some(next);
        self.local.persist_flushed_and_clear_base_replacements(
            advanced,
            ranges,
            (!progress.quarantined.is_empty()).then_some([
                &progress.quarantined,
                &completed_ranges,
                &local_only_completed,
            ]),
        )?;
        if let Some(next) = advanced {
            self.flushed_event_seq.store(next, Ordering::SeqCst);
            trim_local_event_ranges_before(&mut completed_ranges, next);
            trim_local_event_ranges_before(&mut progress.published, next);
        }
        trim_local_event_ranges_before(&mut local_only_completed, next);
        progress.completed = completed_ranges;
        progress.local_only_completed = local_only_completed;
        drop(progress);
        // Journal rewrites in place change event boundaries without advancing NEXT_EVENT_SEQ.
        *self.lock_pending_visible_window() = None;
        *self.lock_pending_hidden_window() = None;
        Ok(())
    }

    /// Return the cursor implied by completed ranges without persisting it.
    ///
    /// The caller holds `local_position_lock` and `pending_state`, so progress
    /// cannot change between this calculation and the replay transaction.
    pub(crate) fn flushed_event_seq_after_completed_ranges_locked(
        &self,
        cursor: u64,
        applied_version: i64,
    ) -> MetaResult<u64> {
        let progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))?;
        Ok(flushed_event_seq_for_progress(
            cursor,
            applied_version,
            &progress,
            &progress.completed,
        ))
    }

    /// Trim acknowledged ranges while the caller holds `local_position_lock`
    /// and `pending_state`.
    pub(crate) fn trim_local_event_progress_before_locked(
        &self,
        cursor: u64,
        applied_version: i64,
    ) -> MetaResult<()> {
        let mut progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))?;
        let cursor = cursor.max(self.flushed_event_seq.load(Ordering::SeqCst));
        let mut prefixes = std::mem::take(&mut progress.published_prefixes);
        prefixes.retain(|(version, ranges)| {
            if *version <= applied_version {
                progress.completed.extend_from_slice(ranges);
                false
            } else {
                true
            }
        });
        progress.published_prefixes = prefixes;
        merge_local_event_ranges(&mut progress.completed);
        trim_local_event_ranges_before(&mut progress.rejected, cursor);
        trim_local_event_ranges_before(&mut progress.completed, cursor);
        trim_local_event_ranges_before(&mut progress.local_only_completed, cursor);
        trim_local_event_ranges_before(&mut progress.published, cursor);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn unprocessed_local_event_progress(&self) -> MetaResult<LocalEventProgress> {
        self.local_event_progress
            .lock()
            .map(|progress| progress.clone())
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))
    }

    /// A held name and genuine edits remain private authority. Parent time
    /// snapshots must neither mask a peer's chmod nor replay on restart.
    pub(crate) fn local_event_overlay_exclusions(&self) -> MetaResult<Vec<LocalEventRange>> {
        self.local_event_exclusions(true)
    }

    fn local_event_exclusions(&self, overlay: bool) -> MetaResult<Vec<LocalEventRange>> {
        let progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))?;
        let mut ranges = progress
            .published
            .iter()
            .chain(progress.completed.iter())
            .copied()
            .collect::<Vec<_>>();
        if overlay {
            ranges.extend(
                progress
                    .held_parent_rows
                    .iter()
                    .map(|&(start, _)| LocalEventRange {
                        start,
                        end: start + 1,
                    }),
            );
        }
        merge_local_event_ranges(&mut ranges);
        Ok(ranges)
    }

    #[cfg(test)]
    pub(crate) fn persist_replay_position(
        &self,
        outcome: &RemoteReplayApplyOutcome,
    ) -> MetaResult<()> {
        if outcome.max_version > self.local_version.load(Ordering::SeqCst) {
            self.persist_local_version(outcome.max_version)?;
        }
        if outcome.max_namespace_version > self.namespace_version.load(Ordering::SeqCst) {
            self.persist_namespace_version(outcome.max_namespace_version)?;
        }
        if let Some(flushed_event_seq) = outcome.flushed_event_seq {
            self.persist_flushed_event_seq(flushed_event_seq)?;
        }
        Ok(())
    }

    pub(crate) fn publish_replay_position(&self, outcome: &RemoteReplayApplyOutcome) {
        if outcome.max_version >= 0 {
            self.local_version
                .fetch_max(outcome.max_version, Ordering::SeqCst);
        }
        if outcome.max_namespace_version >= 0 {
            self.namespace_version
                .fetch_max(outcome.max_namespace_version, Ordering::SeqCst);
        }
        if let Some(flushed_event_seq) = outcome.flushed_event_seq
            && self
                .flushed_event_seq
                .fetch_max(flushed_event_seq, Ordering::SeqCst)
                < flushed_event_seq
        {
            self.local.publication_progress.notify_waiters();
        }
    }

    #[cfg(test)]
    pub(crate) fn run_catch_up_fault_hook(&self, point: CatchUpFaultPoint) -> MetaResult<()> {
        let hook = self
            .catch_up_fault_hook
            .lock()
            .map_err(|_| MetaError::Storage("catch-up fault hook lock poisoned".to_string()))?
            .clone();
        if let Some(hook) = hook {
            hook(point)?;
        }
        Ok(())
    }

    pub(super) fn select_unprocessed_local_events<'events>(
        &self,
        event_start: u64,
        keys: &[u64],
        events: &'events [MetaEvent],
    ) -> MetaResult<SelectedLocalEvents<'events>> {
        let progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))?;
        let first_seq = event_start.max(1);
        let event_end = first_seq.saturating_add(events.len() as u64);
        let has_processed_ranges = progress
            .rejected
            .iter()
            .chain(progress.completed.iter())
            .chain(progress.published.iter())
            .any(|range| range.start < event_end && first_seq < range.end);
        if !has_processed_ranges && keys.is_empty() {
            let ranges = (first_seq < event_end)
                .then_some(LocalEventRange {
                    start: first_seq,
                    end: event_end,
                })
                .into_iter()
                .collect();
            return Ok(SelectedLocalEvents {
                events: Cow::Borrowed(events),
                ranges,
            });
        }

        let mut selected_events = Vec::with_capacity(events.len());
        let mut ranges: Vec<LocalEventRange> = Vec::new();
        for (index, event) in events.iter().enumerate() {
            let seq = keys
                .get(index)
                .copied()
                .unwrap_or_else(|| first_seq.saturating_add(index as u64));
            let already_processed = local_event_range_contains(&progress.rejected, seq)
                || local_event_range_contains(&progress.completed, seq)
                || local_event_range_contains(&progress.published, seq);
            if already_processed {
                continue;
            }
            selected_events.push(event.clone());
            let event_end = seq.saturating_add(1);
            if let Some(previous) = ranges.last_mut()
                && previous.end == seq
            {
                previous.end = event_end;
            } else {
                ranges.push(LocalEventRange {
                    start: seq,
                    end: event_end,
                });
            }
        }
        Ok(SelectedLocalEvents {
            events: Cow::Owned(selected_events),
            ranges,
        })
    }

    pub(crate) fn acknowledge_pending_state_if_unchanged(
        &self,
        expected_state: PendingReplicationState,
        event_start: u64,
        event_end: u64,
    ) -> MetaResult<()> {
        let (_position_guard, mut state) = self.lock_local_position_and_pending_state()?;
        if *state != expected_state {
            return Ok(());
        }
        self.complete_local_event_ranges_locked(&[LocalEventRange {
            start: event_start,
            end: event_end,
        }])?;
        Self::clear_pending_state(&mut state);
        Ok(())
    }

    pub(crate) fn current_inode_is_unpublished_regular(&self, ino: Ino) -> MetaResult<bool> {
        if let Some(lifecycle) = self.local.get_inode_lifecycle(ino)? {
            return Ok(!lifecycle.has_published_base);
        }
        match self.local.get_attr(ino) {
            Ok(attr) => Ok(attr.kind == FileType::RegularFile && attr.is_unpublished_empty_draft()),
            Err(MetaError::InodeNotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn source_has_local_only_deleted_inode(source_events: &[MetaEvent], ino: Ino) -> bool {
        let mut has_graph_removal = false;
        let mut has_attr_removal = false;
        for event in source_events {
            match event {
                MetaEvent::RemoveRegularFileGraph { ino: event_ino } if *event_ino == ino => {
                    has_graph_removal = true;
                }
                MetaEvent::RemoveAttr { ino: event_ino } if *event_ino == ino => {
                    has_attr_removal = true;
                }
                MetaEvent::RemoveEntry { .. } => return false,
                _ => {}
            }
        }
        has_graph_removal && has_attr_removal
    }

    pub(crate) fn projected_suffix_is_local_only(
        &self,
        source_events: &[MetaEvent],
        projected_events: &[MetaEvent],
    ) -> MetaResult<bool> {
        let mut graph_counts = HashMap::<Ino, usize>::new();
        let mut attr_counts = HashMap::<Ino, usize>::new();
        let mut source_is_only_file_deletions = true;
        for event in source_events {
            match event {
                MetaEvent::RemoveRegularFileGraph { ino } => {
                    *graph_counts.entry(*ino).or_default() += 1;
                }
                MetaEvent::RemoveAttr { ino } => {
                    *attr_counts.entry(*ino).or_default() += 1;
                }
                _ => {
                    source_is_only_file_deletions = false;
                    break;
                }
            }
        }
        if source_is_only_file_deletions
            && !attr_counts.is_empty()
            && attr_counts.iter().all(|(ino, attr_count)| {
                graph_counts.get(ino).copied().unwrap_or_default() >= *attr_count
            })
            && projected_events.len() == attr_counts.values().sum::<usize>()
            && projected_events.iter().all(|event| {
                matches!(event, MetaEvent::RemoveAttr { ino } if attr_counts.contains_key(ino))
            })
        {
            return Ok(true);
        }
        if projected_events.is_empty() {
            return Ok(false);
        }
        let unpublished_empty_inodes = source_events
            .iter()
            .filter_map(|event| match event {
                MetaEvent::SetAttr { attr } if attr.is_unpublished_empty_draft() => Some(attr.ino),
                _ => None,
            })
            .collect::<HashSet<_>>();
        for event in projected_events {
            let local_only = match event {
                MetaEvent::SetAttr { attr } => attr.is_unpublished_empty_draft(),
                MetaEvent::AddEntry { entry, .. } => {
                    entry.kind == FileType::RegularFile
                        && (unpublished_empty_inodes.contains(&entry.ino)
                            || self.current_inode_is_unpublished_regular(entry.ino)?
                            || Self::source_has_local_only_deleted_inode(source_events, entry.ino))
                }
                MetaEvent::RemoveAttr { ino } => {
                    Self::source_has_local_only_deleted_inode(source_events, *ino)
                }
                _ => false,
            };
            if !local_only {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(crate) fn clear_pending_state(state: &mut PendingReplicationState) {
        *state = PendingReplicationState::default();
    }

    pub(super) fn finish_claimed_batch(&self, batch: ClaimedPendingBatch) {
        self.inflight_replication_ops
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                Some(current.saturating_sub(batch.ops))
            })
            .ok();
    }

    fn stale_published_setup_prefix_len(&self, events: &[MetaEvent]) -> MetaResult<usize> {
        let mut stale_inodes = HashSet::new();
        for (index, event) in events.iter().enumerate() {
            match event {
                MetaEvent::SetAttr { attr }
                    if attr.kind == FileType::RegularFile
                        && attr.upload_state == UploadState::Ready
                        && attr.size == 0
                        && attr.committed_size == 0
                        && attr.content_epoch == 0
                        && attr.committed_content_epoch == 0
                        && self
                            .local
                            .get_base_attr(attr.ino)?
                            .is_some_and(|base_attr| {
                                base_attr.kind == FileType::RegularFile
                                    && (base_attr.committed_size > attr.committed_size
                                        || base_attr.committed_content_epoch
                                            > attr.committed_content_epoch)
                            }) =>
                {
                    stale_inodes.insert(attr.ino);
                }
                // The same create's parent mtime/ctime update directly follows its setup.
                MetaEvent::SetAttr { attr }
                    if attr.kind == FileType::Directory
                        && Self::follows_stale_setup_under(
                            events,
                            index,
                            attr.ino,
                            &stale_inodes,
                        ) => {}
                MetaEvent::AddEntry { entry, .. }
                    if entry.kind == FileType::RegularFile && stale_inodes.contains(&entry.ino) => {
                }
                _ => return Ok(index),
            }
        }
        Ok(events.len())
    }

    /// Whether `events[index]` directly follows a stale file setup under `parent`.
    fn follows_stale_setup_under(
        events: &[MetaEvent],
        index: usize,
        parent: Ino,
        stale_inodes: &HashSet<Ino>,
    ) -> bool {
        matches!(
            index.checked_sub(1).and_then(|previous| events.get(previous)),
            Some(MetaEvent::SetAttr { attr })
                if attr.parent == parent && stale_inodes.contains(&attr.ino)
        )
    }

    fn initial_root_snapshot_prefix_len(event_start: u64, events: &[MetaEvent]) -> usize {
        if event_start != 0 {
            return 0;
        }

        matches!(
            events.first(),
            Some(MetaEvent::SetAttr { attr })
                if attr.ino == ROOT_INO
                    && attr.kind == FileType::Directory
                    && attr.parent == ROOT_INO
                    && attr.content_epoch == 0
                    && attr.committed_content_epoch == 0
                    && attr.upload_state == UploadState::Ready
        )
        .then_some(1)
        .unwrap_or_default()
    }

    pub(crate) fn restore_pending_state_from_local_log(&self) -> MetaResult<()> {
        self.restore_pending_state_from_local_log_with_replay(PendingServingReplay::Replay)
    }

    /// Recompute pending counters after a flush step that only moved journal progress.
    pub(super) fn recompute_pending_state_from_local_log(&self) -> MetaResult<()> {
        self.restore_pending_state_from_local_log_with_replay(PendingServingReplay::Skip)
    }

    fn restore_pending_state_from_local_log_with_replay(
        &self,
        serving_replay: PendingServingReplay,
    ) -> MetaResult<()> {
        let (_position_guard, mut state) = self.lock_local_position_and_pending_state()?;
        self.restore_pending_state_from_local_log_locked(&mut state, serving_replay)?;
        #[cfg(test)]
        self.run_catch_up_fault_hook(CatchUpFaultPoint::AfterPendingStateRestore)?;
        Ok(())
    }

    /// Restore pending state and serving replay while the caller holds both locks in canonical order.
    pub(crate) fn restore_pending_state_from_local_log_with_state(
        &self,
        state: &mut PendingReplicationState,
    ) -> MetaResult<()> {
        self.restore_pending_state_from_local_log_locked(state, PendingServingReplay::Replay)
    }

    /// Restore pending state after a replay page of only this client's own
    /// batches that left the serving view unchanged, while the caller holds
    /// both locks in canonical order.
    ///
    /// Such a page mirrors already-served events into `base_*`; serving
    /// reconciliation journals an intent for every real correction, so with
    /// none journaled the local mutations' serving rows are intact and the
    /// pending events need no replay. The one serving write a self page makes
    /// without an intent is clearing the regular-file graph of a removed
    /// inode, so a pending event on such an inode still forces the replay.
    /// Skipping it keeps the page from re-applying the whole unflushed
    /// backlog while every foreground mutation waits on `pending_state`.
    pub(crate) fn restore_pending_state_after_self_page_with_state(
        &self,
        state: &mut PendingReplicationState,
        cleared_inodes: &HashSet<Ino>,
    ) -> MetaResult<()> {
        self.restore_pending_state_from_local_log_with_mode(
            state,
            PendingServingReplayMode::UnlessTouching(cleared_inodes),
        )
    }

    fn restore_pending_state_from_local_log_locked(
        &self,
        state: &mut PendingReplicationState,
        serving_replay: PendingServingReplay,
    ) -> MetaResult<()> {
        self.restore_pending_state_from_local_log_with_mode(
            state,
            PendingServingReplayMode::Fixed(serving_replay),
        )
    }

    fn restore_pending_state_from_local_log_with_mode(
        &self,
        state: &mut PendingReplicationState,
        mode: PendingServingReplayMode<'_>,
    ) -> MetaResult<()> {
        let mut event_start = self.flushed_event_seq.load(Ordering::SeqCst);
        let event_end = self
            .local
            .get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?;
        if event_end <= event_start {
            Self::clear_pending_state(state);
            return Ok(());
        }

        let mut keys = Vec::new();
        let pending_events =
            self.local
                .read_journal_rows(event_start, event_end, &mut keys, || Ok(()))?;
        // `studiofs init` publishes the initial root in the serving checkpoint,
        // while the local redb journal still contains the root setup event.
        // Treat that one event as acknowledged so every later local mutation
        // does not repeatedly re-project the startup baseline.
        let initial_root_prefix_len =
            Self::initial_root_snapshot_prefix_len(event_start, &pending_events);
        if initial_root_prefix_len > 0 {
            let prefix_start = event_start.max(1);
            event_start = event_start
                .max(1)
                .saturating_add(initial_root_prefix_len as u64);
            self.complete_local_event_ranges_locked(&[LocalEventRange {
                start: prefix_start,
                end: event_start,
            }])?;
        }
        let pending_events = &pending_events[initial_root_prefix_len..];
        let stale_setup_prefix_len = if self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("progress lock poisoned".into()))?
            .quarantined
            .is_empty()
        {
            self.stale_published_setup_prefix_len(pending_events)?
        } else {
            0
        };
        if stale_setup_prefix_len > 0 {
            let prefix_start = event_start.max(1);
            event_start = event_start
                .max(1)
                .saturating_add(stale_setup_prefix_len as u64);
            self.complete_local_event_ranges_locked(&[LocalEventRange {
                start: prefix_start,
                end: event_start,
            }])?;
        }
        let pending_events = &pending_events[stale_setup_prefix_len..];
        if pending_events.is_empty() {
            Self::clear_pending_state(state);
            return Ok(());
        }
        let serving_replay = mode.resolve(pending_events);
        let keys = keys
            .get(initial_root_prefix_len + stale_setup_prefix_len..)
            .unwrap_or_default();
        let selected = self.select_unprocessed_local_events(event_start, keys, pending_events)?;
        let projected = RemoteApplyCoordinator::project_local_batch(selected.events.as_ref());
        // Retire local-only completion snapshots before replay can resurrect their overlays.
        if !selected.events.is_empty()
            && projected.visible_ops == 0
            && !projected.needs_local_replay
        {
            self.complete_local_event_ranges_locked(&selected.ranges)?;
        }
        if serving_replay == PendingServingReplay::Replay {
            self.replay_pending_serving_state(event_start, event_end, keys, pending_events)?;
        }
        if selected.events.is_empty() {
            Self::clear_pending_state(state);
            return Ok(());
        }
        if projected.visible_ops == 0 {
            if projected.needs_local_replay {
                let now = Instant::now();
                state.ops = 0;
                state.force_flush = false;
                state.event_start = selected.ranges.first().map(|range| range.start);
                state.event_end = event_end;
                state.started_at.get_or_insert(now);
                state.last_mutation_at = Some(now);
                return Ok(());
            }
            Self::clear_pending_state(state);
            return Ok(());
        }

        let now = Instant::now();
        state.ops = projected.visible_ops;
        state.force_flush = true;
        state.event_start = selected.ranges.first().map(|range| range.start);
        state.event_end = event_end;
        state.started_at = Some(now);
        state.last_mutation_at = Some(now);
        Ok(())
    }

    /// Re-apply unflushed, unpublished local events over serving state.
    fn replay_pending_serving_state(
        &self,
        event_start: u64,
        event_end: u64,
        keys: &[u64],
        pending_events: &[MetaEvent],
    ) -> MetaResult<()> {
        let replay_start = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        // Published ranges may remain behind a durable cursor gap after a foreign rename.
        let replay_exclusions = self.local_event_overlay_exclusions()?;
        let serving_events = if replay_exclusions.is_empty() && event_start.max(1) >= replay_start {
            Cow::Borrowed(pending_events)
        } else {
            Cow::Owned(
                pending_events
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| {
                        let seq = keys
                            .get(*index)
                            .copied()
                            .unwrap_or_else(|| event_start.max(1).saturating_add(*index as u64));
                        seq >= replay_start && !local_event_range_contains(&replay_exclusions, seq)
                    })
                    .map(|(_, event)| event.clone())
                    .collect::<Vec<_>>(),
            )
        };
        let parents = if cfg!(feature = "test-byos") {
            self.local_event_progress
                .lock()
                .map_err(|_| MetaError::Storage("local journal progress poisoned".into()))?
                .held_parent_rows
                .clone()
        } else {
            Vec::new()
        };
        self.local
            .apply_pending_serving_state(&serving_events, &parents, &replay_exclusions)
            .map_err(|source| MetaError::LocalReplayFailed {
                operation: "restoring pending serving state",
                start_seq: replay_start,
                end_seq: event_end,
                source: Box::new(source),
            })?;
        Ok(())
    }

    /// Restore the local regular-file serving graph that redb recovery can lose
    /// after an upload has reached object storage but before its epoch publishes.
    ///
    /// Uploaded overlay transitions are deliberately acknowledged locally: they
    /// do not create a PostgreSQL metadata backlog.  A redb repair resets the
    /// remote replay position but must not turn that acknowledgement into a
    /// reason to discard the only durable local graph for the pending epoch.
    /// This method applies only the durable recovery rows to serving state; it
    /// never reads the local event journal, moves the flushed cursor, or
    /// re-submits history.
    pub(crate) fn restore_acknowledged_uploaded_regular_file_overlays_after_redb_repair(
        &self,
    ) -> MetaResult<bool> {
        let recoveries = self.local.pending_uploaded_regular_file_recoveries()?;
        let inos: Vec<_> = recoveries.iter().map(|record| record.attr.ino).collect();
        let current_attrs: HashMap<_, _> = self
            .local
            .get_attrs_batch(&inos)?
            .into_iter()
            .map(|attr| (attr.ino, attr))
            .collect();
        let mut restored_inodes = 0usize;
        let mut obsolete_recovery_inodes = Vec::new();
        let mut restored_events = Vec::new();
        let mut unresolved_recoveries = 0usize;
        for recovery in recoveries {
            let attr = recovery.attr.clone();
            let ino = attr.ino;

            let Some(current) = current_attrs.get(&ino) else {
                match recovery.had_published_inode {
                    Some(true) => obsolete_recovery_inodes.push(ino),
                    Some(false) => {
                        let Some(saved_dentries) = recovery.dentries.as_deref() else {
                            unresolved_recoveries = unresolved_recoveries.saturating_add(1);
                            warn!(
                                ino,
                                "redb repair retained an unpublished uploaded recovery row without saved namespace identity"
                            );
                            continue;
                        };
                        match restorable_recovery_dentries(self.local, ino, saved_dentries)? {
                            Some(dentries) => {
                                push_repaired_overlay_events(
                                    &mut restored_events,
                                    attr,
                                    recovery.overlay,
                                    &dentries,
                                );
                                restored_inodes = restored_inodes.saturating_add(1);
                            }
                            None => {
                                unresolved_recoveries = unresolved_recoveries.saturating_add(1);
                                warn!(
                                    ino,
                                    "redb repair retained an unpublished uploaded recovery row without a restorable namespace entry"
                                );
                            }
                        }
                    }
                    None => {
                        unresolved_recoveries = unresolved_recoveries.saturating_add(1);
                        warn!(
                            ino,
                            "redb repair retained an uploaded recovery row with unknown publication state"
                        );
                    }
                }
                continue;
            };
            if current.kind != FileType::RegularFile || current.crtime != attr.crtime {
                obsolete_recovery_inodes.push(ino);
                continue;
            }
            let over_baseline = attrs_are_repair_candidate_baseline(current, &attr);
            if !over_baseline && !attrs_match_repair_candidate(current, &attr) {
                if current.content_epoch > attr.content_epoch
                    || (!current.is_upload_pending()
                        && current.content_epoch == attr.content_epoch
                        && self
                            .local
                            .pending_recovery_payloads_are_published(&recovery)?)
                {
                    obsolete_recovery_inodes.push(ino);
                } else {
                    unresolved_recoveries = unresolved_recoveries.saturating_add(1);
                    warn!(
                        ino,
                        recovery_epoch = attr.content_epoch,
                        current_epoch = current.content_epoch,
                        "redb repair retained an uploaded recovery row because its content identity no longer matches"
                    );
                }
                continue;
            }

            let dentries = match recovery.dentries.as_deref() {
                Some(saved) => match restorable_recovery_dentries(self.local, ino, saved) {
                    Ok(Some(dentries)) => dentries,
                    Ok(None) => {
                        unresolved_recoveries = unresolved_recoveries.saturating_add(1);
                        warn!(
                            ino,
                            "redb repair restored uploaded data but retained the recovery row because its namespace entry conflicts"
                        );
                        Vec::new()
                    }
                    Err(error) => return Err(error),
                },
                None => {
                    unresolved_recoveries = unresolved_recoveries.saturating_add(1);
                    warn!(
                        ino,
                        "redb repair restored uploaded data but retained the recovery row because it has no saved namespace identity"
                    );
                    Vec::new()
                }
            };
            let mut restored_attr = current.clone();
            restored_attr.size = attr.size;
            restored_attr.content_epoch = attr.content_epoch;
            restored_attr.upload_state = attr.upload_state;
            if let Some(baseline) = recovery.baseline_attr.as_ref()
                && baseline.ino == attr.ino
                && baseline.crtime == attr.crtime
            {
                if attr.mode != baseline.mode {
                    restored_attr.mode = attr.mode;
                }
                if attr.uid != baseline.uid {
                    restored_attr.uid = attr.uid;
                }
                if attr.gid != baseline.gid {
                    restored_attr.gid = attr.gid;
                }
                if attr.mtime != baseline.mtime {
                    restored_attr.mtime = attr.mtime;
                }
                if attr.ctime != baseline.ctime {
                    restored_attr.ctime = attr.ctime;
                }
                if attr.atime != baseline.atime {
                    restored_attr.atime = attr.atime;
                }
                if attr.parent != baseline.parent {
                    restored_attr.parent = attr.parent;
                }
                if attr.win_attrs != baseline.win_attrs {
                    restored_attr.win_attrs = attr.win_attrs;
                }
            }
            restored_attr.nlink = restored_attr
                .nlink
                .saturating_add(u32::try_from(dentries.len()).unwrap_or(u32::MAX));
            if !dentries.is_empty() {
                restored_attr.ctime = attr.ctime;
            }
            push_repaired_overlay_events(
                &mut restored_events,
                restored_attr,
                recovery.overlay,
                &dentries,
            );
            restored_inodes = restored_inodes.saturating_add(1);
        }

        self.local
            .apply_redb_repair_recovery(&restored_events, &obsolete_recovery_inodes)?;
        if restored_inodes > 0 {
            tracing::warn!(
                restored_inodes,
                "redb repair restored acknowledged uploaded regular-file serving overlays"
            );
        }
        Ok(unresolved_recoveries == 0)
    }

    #[cfg(test)]
    pub(crate) fn mark_pending_after_mutation(
        &self,
        before_seq: u64,
        after_seq: u64,
        hint: PendingMutationHint,
    ) -> MetaResult<bool> {
        let state = self
            .pending_state
            .lock()
            .map_err(|_| MetaError::Storage("pg pending state lock poisoned".to_string()))?;
        self.mark_pending_after_mutation_locked(state, before_seq, after_seq, hint)
    }

    /// Consume the writer's guard so acknowledgement can release it before
    /// acquiring local_position_lock and rechecking the pending state.
    pub(crate) fn mark_pending_after_mutation_locked(
        &self,
        mut state: MutexGuard<'_, PendingReplicationState>,
        before_seq: u64,
        after_seq: u64,
        hint: PendingMutationHint,
    ) -> MetaResult<bool> {
        if after_seq <= before_seq {
            return Ok(false);
        }
        let now = Instant::now();
        if state.ops > 0
            && state.event_start.is_some_and(|start| start <= before_seq)
            && after_seq <= state.event_end
        {
            return Ok(false);
        }
        let event_start = state.event_start.unwrap_or(before_seq).min(before_seq);
        let event_end = state.event_end.max(after_seq);
        if matches!(
            hint,
            PendingMutationHint::LocalOnly | PendingMutationHint::LocalOnlyDeletion
        ) {
            // The namespace wrapper has already established that this
            // mutation is local-only. Keep the event range for local serving-
            // state replay, but do not read and project it again on every
            // hot-path mutation. A local-only deletion is also allowed to
            // retire a fully canceled range immediately: there is no remote
            // work and no serving replay left once the unpublished inode has
            // been removed.
            if hint == PendingMutationHint::LocalOnlyDeletion
                && state.ops == 0
                && self.inflight_replication_ops.load(Ordering::SeqCst) == 0
            {
                let events = self.local.read_events_range(event_start, event_end)?;
                let projected = RemoteApplyCoordinator::project_local_batch(&events);
                if projected.visible_ops == 0 && !projected.needs_local_replay {
                    let expected_state = *state;
                    drop(state);
                    self.acknowledge_pending_state_if_unchanged(
                        expected_state,
                        event_start,
                        event_end,
                    )?;
                    return Ok(false);
                }
            }
            state.event_start = Some(event_start);
            state.started_at.get_or_insert(now);
            state.last_mutation_at = Some(now);
            state.event_end = event_end;
            return Ok(false);
        }
        if self.extend_hidden_pending_window(&mut state, before_seq, after_seq, now)? {
            return Ok(false);
        }
        // Only the captured transaction tail has known provenance. Scratch
        // promotion and restore can also journal xattrs without a ctime touch.
        let trailing_xattr = hint == PendingMutationHint::Xattr
            && after_seq - before_seq == 2
            && after_seq == event_end;
        if state.event_start == Some(event_start)
            && let Some(needs_eager_flush) =
                self.extend_visible_pending_window(&mut state, after_seq, now, trailing_xattr)?
        {
            return Ok(needs_eager_flush);
        }
        if state.ops > 0 && state.event_start.is_some() && before_seq >= state.event_end {
            // A local-only suffix cannot change the already projected remote
            // operation count. Keep it in the range so a later flush can
            // restore serving state, but avoid re-projecting the whole older
            // prefix on every deferred namespace mutation.
            let context_start = before_seq.saturating_sub(LOCAL_ONLY_SUFFIX_CONTEXT_EVENTS);
            let events_with_context = self.local.read_events_range(context_start, after_seq)?;
            let suffix_len =
                usize::try_from(after_seq.saturating_sub(before_seq)).unwrap_or(usize::MAX);
            let context_len = events_with_context.len().saturating_sub(suffix_len);
            let suffix = &events_with_context[context_len..];
            let suffix_projected = RemoteApplyCoordinator::project_local_batch(suffix);
            let suffix_is_local_only = suffix_projected.visible_ops == 0
                || self.projected_suffix_is_local_only(
                    &events_with_context,
                    &suffix_projected.events,
                )?;
            if suffix_is_local_only {
                state.last_mutation_at = Some(now);
                state.event_end = after_seq;
                return Ok(false);
            }
        }
        let events = self.local.read_events_range(event_start, event_end)?;
        let projected = RemoteApplyCoordinator::project_pending_batch(&events, trailing_xattr);
        if projected.visible_ops == 0 {
            if projected.needs_local_replay {
                state.ops = 0;
                state.force_flush = false;
                state.event_start = Some(event_start);
                state.event_end = event_end;
                state.last_mutation_at = Some(now);
                if state.started_at.is_none() {
                    state.started_at = Some(now);
                }
                self.cache_hidden_pending_window(event_start, event_end, &events);
                return Ok(false);
            }
            if state.ops == 0 {
                if self.inflight_replication_ops.load(Ordering::SeqCst) > 0 {
                    return Ok(false);
                }
                let expected_state = *state;
                drop(state);
                self.acknowledge_pending_state_if_unchanged(
                    expected_state,
                    event_start,
                    event_end,
                )?;
            } else {
                state.event_start = Some(event_start);
                state.event_end = event_end;
            }
            return Ok(false);
        }
        if state.ops == 0 {
            state.started_at = Some(now);
        }
        state.ops = projected.visible_ops;
        state.last_mutation_at = Some(now);
        state.event_start = Some(event_start);
        state.event_end = event_end;
        state.force_flush = projected.needs_eager_flush || state.ops >= self.flush_ops_threshold;
        *self.lock_pending_visible_window() = Some(PendingVisibleWindow {
            event_start,
            event_end,
            projection: VisibleWindowProjection::from_events(&events, &projected),
        });
        Ok(projected.needs_eager_flush)
    }

    /// Extends a remote-visible pending window through `after_seq` without
    /// decoding the window again, and returns whether the window needs an
    /// eager flush.
    ///
    /// Concurrent writers keep extending the window while a flush is
    /// in flight, so re-projecting it on every mutation is quadratic in the
    /// window and serializes every writer on `pending_state`. Returns `None`
    /// when the cached projection does not name this window or cannot prove
    /// that the earlier events keep their projection; the caller then
    /// re-projects the whole window.
    fn extend_visible_pending_window(
        &self,
        state: &mut PendingReplicationState,
        after_seq: u64,
        now: Instant,
        trailing_xattr: bool,
    ) -> MetaResult<Option<bool>> {
        let Some(event_start) = state.event_start else {
            return Ok(None);
        };
        // Extend from the window's end to include any intervening committed events.
        let window_end = state.event_end;
        if state.ops == 0 || after_seq <= window_end {
            return Ok(None);
        }
        let mut cached = self.lock_pending_visible_window();
        let Some(window) = cached.as_mut().filter(|window| {
            window.event_start == event_start
                && window.event_end == window_end
                && window.projection.visible_ops() == state.ops
        }) else {
            return Ok(None);
        };
        let suffix = self.local.read_events_range(window_end, after_seq)?;
        let complete = u64::try_from(suffix.len()).ok() == Some(after_seq - window_end);
        if !complete || !window.projection.extend(&suffix, trailing_xattr) {
            *cached = None;
            return Ok(None);
        }
        window.event_end = after_seq;
        let needs_eager_flush = window.projection.needs_eager_flush();
        state.ops = window.projection.visible_ops();
        state.last_mutation_at = Some(now);
        state.event_end = after_seq;
        state.force_flush = needs_eager_flush || state.ops >= self.flush_ops_threshold;
        Ok(Some(needs_eager_flush))
    }

    /// Same poisoning rule as [`Self::lock_pending_hidden_window`].
    fn lock_pending_visible_window(&self) -> MutexGuard<'_, Option<PendingVisibleWindow>> {
        self.pending_visible_window
            .lock()
            .unwrap_or_else(|poisoned| {
                self.pending_visible_window.clear_poison();
                let mut cached = poisoned.into_inner();
                *cached = None;
                cached
            })
    }

    /// Extends a pending window that projects no remote-visible operation by
    /// the mutation `[before_seq, after_seq)` without decoding the window again.
    ///
    /// A window kept only for local serving replay is never claimed for a
    /// flush, so it grows for as long as an unpublished file keeps changing.
    /// Re-projecting it on every mutation is quadratic in that history. The
    /// cached window projection decides from the mutation's own events
    /// whether the window stays invisible; any other case returns `false` and
    /// the caller re-projects the whole window.
    fn extend_hidden_pending_window(
        &self,
        state: &mut PendingReplicationState,
        before_seq: u64,
        after_seq: u64,
        now: Instant,
    ) -> MetaResult<bool> {
        let Some(event_start) = state.event_start else {
            return Ok(false);
        };
        if state.ops != 0 || before_seq != state.event_end {
            return Ok(false);
        }
        let mut cached = self.lock_pending_hidden_window();
        let Some(window) = cached
            .as_mut()
            .filter(|window| window.event_start == event_start && window.event_end == before_seq)
        else {
            return Ok(false);
        };
        let suffix = self.local.read_events_range(before_seq, after_seq)?;
        let complete = u64::try_from(suffix.len()).ok() == Some(after_seq - before_seq);
        if !complete || !window.projection.extend_if_suffix_stays_hidden(&suffix) {
            *cached = None;
            return Ok(false);
        }
        window.event_end = after_seq;
        state.event_end = after_seq;
        state.last_mutation_at = Some(now);
        if state.started_at.is_none() {
            state.started_at = Some(now);
        }
        Ok(true)
    }

    fn cache_hidden_pending_window(&self, event_start: u64, event_end: u64, events: &[MetaEvent]) {
        *self.lock_pending_hidden_window() = Some(PendingHiddenWindow {
            event_start,
            event_end,
            projection: HiddenWindowProjection::from_events(events),
        });
    }

    /// The window cache is only an optimization, so a poisoned lock must not
    /// fail a committed mutation. A panic may have left the cache half
    /// updated: drop it so the caller falls back to the full projection.
    fn lock_pending_hidden_window(&self) -> MutexGuard<'_, Option<PendingHiddenWindow>> {
        self.pending_hidden_window
            .lock()
            .unwrap_or_else(|poisoned| {
                self.pending_hidden_window.clear_poison();
                let mut cached = poisoned.into_inner();
                *cached = None;
                cached
            })
    }

    pub(crate) fn request_pending_flush(&self) {
        if let Ok(mut state) = self.pending_state.lock() {
            state.force_flush = true;
        }
    }

    pub(crate) fn claim_pending_batch(&self, force: bool) -> Option<ClaimedPendingBatch> {
        let mut state = self.pending_state.lock().ok()?;
        if state.ops == 0 {
            return None;
        }
        let should_flush = force
            || state.force_flush
            || should_flush_due_interval(&state, self.flush_idle_grace, self.flush_interval);
        if !should_flush {
            return None;
        }
        let event_start = state.event_start?;
        let batch = ClaimedPendingBatch {
            ops: state.ops,
            started_at: state.started_at,
            last_mutation_at: state.last_mutation_at,
            force_flush: state.force_flush,
            event_start,
            event_end: state.event_end,
        };
        Self::clear_pending_state(&mut state);
        self.inflight_replication_ops
            .fetch_add(batch.ops, Ordering::SeqCst);
        Some(batch)
    }

    pub(super) fn pending_batch_is_due(&self) -> bool {
        let Ok(state) = self.pending_state.lock() else {
            return false;
        };
        state.ops > 0
            && state.event_start.is_some()
            && (state.force_flush
                || should_flush_due_interval(&state, self.flush_idle_grace, self.flush_interval))
    }

    pub(crate) fn restore_pending_batch(&self, batch: ClaimedPendingBatch) {
        self.finish_claimed_batch(batch);
        if let Ok(mut state) = self.pending_state.lock() {
            state.ops = state.ops.saturating_add(batch.ops);
            state.force_flush |= batch.force_flush;
            state.event_start = Some(
                state
                    .event_start
                    .map(|current| current.min(batch.event_start))
                    .unwrap_or(batch.event_start),
            );
            state.event_end = state.event_end.max(batch.event_end);
            state.started_at = match (state.started_at, batch.started_at) {
                (Some(current), Some(claimed)) => Some(current.min(claimed)),
                (Some(current), None) => Some(current),
                (None, Some(claimed)) => Some(claimed),
                (None, None) => None,
            };
            state.last_mutation_at = match (state.last_mutation_at, batch.last_mutation_at) {
                (Some(current), Some(claimed)) => Some(current.max(claimed)),
                (Some(current), None) => Some(current),
                (None, Some(claimed)) => Some(claimed),
                (None, None) => None,
            };
        }
    }
}
