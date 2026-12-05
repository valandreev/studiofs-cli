#[cfg(test)]
use super::LOCAL_PG_NAMESPACE_VERSION_COUNTER;
use super::{
    LOCAL_EVENT_LOG_PRUNE_BATCH_ROWS, LOCAL_EVENT_LOG_PRUNE_MAX_BATCHES_PER_POLL,
    LOCAL_PG_VERSION_COUNTER, LocalEventRange, PendingReplicationState, PgMetaEngine,
    StartupSnapshotImportMode,
};
use crate::engine::{MetaError, MetaInodes, MetaResult};
use crate::redb_engine::{LocalEventLogPruneBatch, RedbMetaEngine};
use crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ;
use crate::shared_metadata::replication::local_state as common_local_state;
pub(super) use common_local_state::{
    flushed_event_seq_for_progress, lock_with_replay_execution, merge_local_event_ranges,
    subtract_local_event_ranges, trim_local_event_ranges_before,
};
use std::sync::atomic::{AtomicBool, Ordering};

impl PgMetaEngine {
    /// Acquire the local replay position and pending mutation state together.
    ///
    /// When an operation needs both locks, it must acquire
    /// `local_position_lock` before `pending_state` and retain both until the
    /// coupled local cursor/serving-state transition is complete.
    pub(super) fn lock_local_position_and_pending_state(
        &self,
    ) -> MetaResult<(
        std::sync::MutexGuard<'_, ()>,
        std::sync::MutexGuard<'_, PendingReplicationState>,
    )> {
        self.lock_local_position_and_pending_state_with_execution(None)
    }

    pub(super) fn lock_local_position_and_pending_state_with_execution(
        &self,
        execution: Option<&super::remote_apply::RemoteReplayExecution<'_>>,
    ) -> MetaResult<(
        std::sync::MutexGuard<'_, ()>,
        std::sync::MutexGuard<'_, PendingReplicationState>,
    )> {
        let position_guard = lock_with_replay_execution(
            &self.local_position_lock,
            execution,
            "pg local position lock poisoned",
        )?;
        #[cfg(test)]
        self.run_catch_up_fault_hook(super::CatchUpFaultPoint::AfterLocalPositionLockAcquired)?;
        let pending_state = lock_with_replay_execution(
            &self.pending_state,
            execution,
            "pg pending state lock poisoned",
        )?;
        if let Some(execution) = execution {
            execution.check()?;
        }
        Ok((position_guard, pending_state))
    }

    pub(super) fn load_persisted_local_version(local: &RedbMetaEngine) -> MetaResult<i64> {
        common_local_state::load_persisted_local_version(local)
    }

    pub(super) fn load_persisted_namespace_version(local: &RedbMetaEngine) -> MetaResult<i64> {
        common_local_state::load_persisted_namespace_version(local)
    }

    #[cfg(test)]
    pub(super) fn persist_local_version(&self, version: i64) -> MetaResult<()> {
        let _guard = self
            .local_position_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg local position lock poisoned".to_string()))?;
        self.persist_local_version_locked(version)
    }

    /// Persist the version while the caller holds `local_position_lock`.
    pub(super) fn persist_local_version_locked(&self, version: i64) -> MetaResult<()> {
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
    pub(super) fn persist_namespace_version(&self, version: i64) -> MetaResult<()> {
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

    pub(super) fn load_persisted_flushed_event_seq(local: &RedbMetaEngine) -> MetaResult<u64> {
        common_local_state::load_persisted_flushed_event_seq(local)
    }

    pub(super) fn reset_local_event_progress_after_state_replacement_locked(
        &self,
    ) -> MetaResult<()> {
        self.flushed_event_seq.store(0, Ordering::SeqCst);
        *self
            .local_event_progress
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            super::LocalEventProgress::default();
        self.local.clear_pending_self_replay()
    }

    pub(super) fn prune_local_event_log_once(&self) -> MetaResult<LocalEventLogPruneBatch> {
        // This fences cursor and snapshot changes; queue-only mutations do not move the safe boundary.
        let _position_guard = self
            .local_position_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg local position lock poisoned".to_string()))?;
        let exclusive_floor = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        self.local
            .prune_local_event_log_before(exclusive_floor, LOCAL_EVENT_LOG_PRUNE_BATCH_ROWS)
    }

    pub(super) fn prune_local_event_log_for_poll(&self, shutdown: &AtomicBool) -> MetaResult<()> {
        for _ in 0..LOCAL_EVENT_LOG_PRUNE_MAX_BATCHES_PER_POLL {
            if shutdown.load(Ordering::Acquire) {
                break;
            }
            let batch = self.prune_local_event_log_once()?;
            if batch.rows < LOCAL_EVENT_LOG_PRUNE_BATCH_ROWS {
                break;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn persist_flushed_event_seq(&self, seq: u64) -> MetaResult<()> {
        let _guard = self
            .local_position_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg local position lock poisoned".to_string()))?;
        self.persist_flushed_event_seq_locked(seq)
    }

    /// Persist the cursor while the caller holds `local_position_lock`.
    pub(super) fn persist_flushed_event_seq_locked(&self, seq: u64) -> MetaResult<()> {
        if seq <= self.flushed_event_seq.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.local.set_counter(LOCAL_PG_FLUSHED_EVENT_SEQ, seq)?;
        self.flushed_event_seq.store(seq, Ordering::SeqCst);
        Ok(())
    }

    pub(super) fn reject_local_event_ranges(&self, ranges: &[LocalEventRange]) -> MetaResult<()> {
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
    pub(super) fn mark_local_event_ranges_published(
        &self,
        ranges: &[LocalEventRange],
    ) -> MetaResult<()> {
        self.mark_local_event_ranges_published_with_prefix(ranges, None)
    }

    pub(super) fn mark_local_event_ranges_published_with_prefix(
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
        if let Some(prefix) = prefix {
            progress.published_prefixes.push(prefix);
        }
        Ok(())
    }

    pub(super) fn complete_local_event_ranges(&self, ranges: &[LocalEventRange]) -> MetaResult<()> {
        if ranges.is_empty() {
            return Ok(());
        }
        let (_position_guard, _pending_state) = self.lock_local_position_and_pending_state()?;
        self.complete_local_event_ranges_locked(ranges)
    }

    /// Complete ranges while the caller holds the local-position and pending-state locks.
    pub(super) fn complete_local_event_ranges_locked(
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
        if next > cursor {
            self.persist_flushed_event_seq_locked(next)?;
            trim_local_event_ranges_before(&mut completed_ranges, next);
            trim_local_event_ranges_before(&mut progress.published, next);
        }
        trim_local_event_ranges_before(&mut local_only_completed, next);
        progress.completed = completed_ranges;
        progress.local_only_completed = local_only_completed;
        Ok(())
    }

    /// Return the cursor implied by completed ranges without persisting it.
    ///
    /// The caller holds `local_position_lock` and `pending_state`, so progress
    /// cannot change between this calculation and the replay transaction.
    pub(super) fn flushed_event_seq_after_completed_ranges_locked(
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
    pub(super) fn trim_local_event_progress_before_locked(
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
    pub(super) fn unprocessed_local_event_progress(&self) -> MetaResult<super::LocalEventProgress> {
        self.local_event_progress
            .lock()
            .map(|progress| progress.clone())
            .map_err(|_| MetaError::Storage("pg local event progress lock poisoned".to_string()))
    }

    /// Return published and completed ranges that no longer reserve local
    /// overlay conflicts. Rejected ranges intentionally remain local authority.
    pub(super) fn local_event_overlay_exclusions(&self) -> MetaResult<Vec<LocalEventRange>> {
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
        merge_local_event_ranges(&mut ranges);
        Ok(ranges)
    }

    #[cfg(test)]
    pub(super) fn persist_replay_position(
        &self,
        outcome: &super::RemoteReplayApplyOutcome,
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

    pub(super) fn write_replay_position_in_txn(
        txn: &redb::WriteTransaction,
        outcome: &super::RemoteReplayApplyOutcome,
    ) -> MetaResult<()> {
        common_local_state::write_replay_position_in_txn(txn, outcome)
    }

    pub(super) fn publish_replay_position(&self, outcome: &super::RemoteReplayApplyOutcome) {
        if outcome.max_version >= 0 {
            self.local_version
                .fetch_max(outcome.max_version, Ordering::SeqCst);
        }
        if outcome.max_namespace_version >= 0 {
            self.namespace_version
                .fetch_max(outcome.max_namespace_version, Ordering::SeqCst);
        }
        if let Some(flushed_event_seq) = outcome.flushed_event_seq {
            self.flushed_event_seq
                .fetch_max(flushed_event_seq, Ordering::SeqCst);
        }
    }

    pub(super) fn has_any_local_overlay_mutation(local: &RedbMetaEngine) -> MetaResult<bool> {
        common_local_state::has_any_local_overlay_mutation(local)
    }

    pub(super) fn startup_snapshot_import_mode(
        local: &RedbMetaEngine,
        persisted_version: i64,
    ) -> MetaResult<Option<StartupSnapshotImportMode>> {
        common_local_state::startup_snapshot_import_mode(local, persisted_version)
    }

    pub(super) fn snapshot_replay_start_version(
        checkpoint_version: i64,
        advertised_head_version: i64,
    ) -> i64 {
        common_local_state::snapshot_replay_start_version(
            checkpoint_version,
            advertised_head_version,
        )
    }
}
