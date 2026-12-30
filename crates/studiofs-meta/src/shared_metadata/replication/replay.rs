//! Bounded page selection and atomic replay into the local serving view.

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tracing::warn;

use crate::engine::{MetaError, MetaInodes, MetaResult, PgSyncPageDiagnostics};
use crate::shared_metadata::{ReplayPage, ReplayPageRequest};
use crate::types::Ino;

use super::coordinator::elapsed_micros;
#[cfg(test)]
use super::journal::CatchUpFaultPoint;
use super::journal::LocalJournal;
use super::local_state::{LocalEventRange, merge_local_event_ranges, write_replay_position_in_txn};
use super::remote_apply::{
    DecodedReplayBatch, OverlayConflictSets, RecentFlush, RemoteApplyCoordinator,
    RemoteReplayApplyContext, RemoteReplayApplyOutcome, RemoteReplayExecution,
};

pub(crate) struct ReplayWindow {
    pub(crate) target_version: i64,
    pub(crate) max_batches: i64,
    pub(crate) max_response_bytes: i64,
    pub(crate) apply_timeout: Duration,
}

pub(crate) enum ReplayPageUpdate {
    Selected(PgSyncPageDiagnostics),
    Applied(PgSyncPageDiagnostics),
}

impl LocalJournal<'_> {
    pub(crate) fn pull_and_apply_page(
        &self,
        window: ReplayWindow,
        recent_flush: Option<&RecentFlush>,
        current_client_id: impl FnOnce() -> MetaResult<String>,
        fetch: impl FnOnce(ReplayPageRequest) -> MetaResult<ReplayPage>,
        cancelled: &dyn Fn() -> bool,
        mut report: impl FnMut(ReplayPageUpdate) -> bool,
    ) -> MetaResult<bool> {
        let target_version = window.target_version;
        let last_batch_version = self.local_version.load(Ordering::SeqCst);
        if last_batch_version >= target_version {
            return Ok(false);
        }

        let client_id = current_client_id()?;
        let max_batches = usize::try_from(window.max_batches).unwrap_or(64);
        let max_response_bytes =
            usize::try_from(window.max_response_bytes).unwrap_or(8 * 1024 * 1024);

        #[cfg(test)]
        self.run_catch_up_fault_hook(CatchUpFaultPoint::BeforePageFetch {
            cursor: last_batch_version,
        })?;

        let page_started = Instant::now();
        let request = crate::shared_metadata::ReplayPageRequest {
            volume_id: self.volume_id,
            after_version: last_batch_version,
            target_version,
            max_batches,
            max_response_bytes,
        };
        let page = fetch(request)?;
        let query_duration_us = elapsed_micros(page_started);

        #[cfg(test)]
        if !page.rows.is_empty() {
            self.run_catch_up_fault_hook(CatchUpFaultPoint::AfterPageFetch {
                cursor: last_batch_version,
                first_batch_version: page.first_batch_version,
                last_batch_version: page.last_batch_version,
            })?;
        }

        if page.rows.is_empty() {
            return Ok(false);
        }

        let event_count = page.rows.len();
        let page_diagnostics = PgSyncPageDiagnostics {
            first_batch_version: page
                .first_batch_version
                .and_then(|value| value.try_into().ok()),
            last_batch_version: page
                .last_batch_version
                .and_then(|value| value.try_into().ok()),
            batch_count: page.batch_count.try_into().unwrap_or_default(),
            event_count: event_count.try_into().unwrap_or_default(),
            response_bytes: page.response_bytes.try_into().unwrap_or_default(),
            has_more: page.has_more,
            oversized: page.oversized,
            query_duration_us,
            ..PgSyncPageDiagnostics::default()
        };
        let should_log = report(ReplayPageUpdate::Selected(page_diagnostics));
        if page.batch_count > 0 && should_log {
            tracing::debug!(
                volume_id = self.volume_id,
                local_applied_version = last_batch_version,
                target_version,
                remaining_version_distance = target_version
                    .saturating_sub(last_batch_version)
                    .max(0),
                first_batch_version = ?page.first_batch_version,
                last_batch_version = ?page.last_batch_version,
                batch_count = page.batch_count,
                event_count,
                response_bytes = page.response_bytes,
                has_more = page.has_more,
                oversized = page.oversized,
                "shared foreign event page selected"
            );
        }
        if page.oversized {
            warn!(
                volume_id = self.volume_id,
                batch_version = ?page.first_batch_version,
                response_bytes = page.response_bytes,
                max_response_bytes = window.max_response_bytes,
                "shared foreign event page contains an oversized atomic batch"
            );
        }

        let batches = RemoteApplyCoordinator::decode_replayed_rows(&page.rows, client_id.as_str())?;
        RemoteApplyCoordinator::validate_decoded_batch_continuity(
            last_batch_version,
            &batches,
            target_version,
        )?;
        let committed_tier_page = self.local.tier_capture.prepare(&batches);
        // A page of only this client's own batches mirrors events the local
        // serving view already exposes; see
        // `restore_pending_state_after_self_page_with_state`.
        let self_page_cleared_inodes = batches.iter().all(|batch| batch.is_self_batch).then(|| {
            batches
                .iter()
                .flat_map(|batch| &batch.events)
                .filter_map(|event| match event {
                    crate::events::MetaEvent::RemoveAttr { ino }
                    | crate::events::MetaEvent::RemoveRegularFileGraph { ino } => Some(*ino),
                    _ => None,
                })
                .collect::<std::collections::HashSet<_>>()
        });
        // Keep the cursor snapshot, serving-state reconcile, and pending replay
        // atomic with local metadata mutations after decoding the remote page.
        let apply_started = Instant::now();
        // Local replay gets its own budget after the remote fetch.
        let deadline = apply_started
            .checked_add(window.apply_timeout)
            .ok_or_else(|| {
                MetaError::Storage("postgres catch-up replay deadline is out of range".to_string())
            })?;
        let execution = RemoteReplayExecution::new(deadline, &cancelled);
        execution.check()?;
        let (position_guard, mut pending_state) =
            self.lock_local_position_and_pending_state_with_execution(Some(&execution))?;
        let flushed_event_seq = self.flushed_event_seq.load(Ordering::SeqCst);
        let next_event_seq = self
            .local
            .get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?;
        let initial_overlay =
            self.local_overlay_conflicts_with_active_open_inodes(None, Some(&execution))?;
        let outcome = self.apply_replay_page_atomically_locked(
            batches,
            recent_flush,
            RemoteReplayApplyContext {
                last_seq: last_batch_version,
                current_namespace_version: self.namespace_version.load(Ordering::SeqCst),
                flushed_event_seq,
                next_event_seq,
                initial_overlay,
            },
            Some(&execution),
        )?;
        // Only an acknowledged self-batch advances the local journal cursor;
        // foreign batches update the base view without changing pending events.
        if outcome.flushed_event_seq.is_some() {
            match &self_page_cleared_inodes {
                Some(cleared_inodes) if !outcome.serving_reconciled => self
                    .restore_pending_state_after_self_page_with_state(
                        &mut pending_state,
                        cleared_inodes,
                    )?,
                _ => self.restore_pending_state_from_local_log_with_state(&mut pending_state)?,
            }
        }
        drop(pending_state);
        drop(position_guard);
        if let Some(record) = committed_tier_page {
            record();
        }
        report(ReplayPageUpdate::Applied(PgSyncPageDiagnostics {
            apply_duration_us: elapsed_micros(apply_started),
            total_duration_us: elapsed_micros(page_started),
            ..page_diagnostics
        }));
        Ok(outcome.changed)
    }

    pub(crate) fn pull_and_reconcile(
        &self,
        recent_flush: Option<&RecentFlush>,
        pull: impl FnOnce() -> MetaResult<bool>,
    ) -> MetaResult<bool> {
        let mut changed = pull()?;
        let _pending_state = self
            .pending_state
            .lock()
            .map_err(|_| MetaError::Storage("pg pending state lock poisoned".to_string()))?;
        let overlay = self.local_overlay_conflicts()?;
        changed |= RemoteApplyCoordinator::new(self.local).reconcile_recent_flush(
            recent_flush,
            self.local_version.load(Ordering::SeqCst),
            &overlay,
        )?;
        Ok(changed)
    }
    fn active_open_inode_overlay(
        &self,
        active_open_inodes: Option<&HashSet<Ino>>,
    ) -> OverlayConflictSets {
        let mut overlay = OverlayConflictSets::default();
        if let Some(active_open_inodes) = active_open_inodes {
            overlay
                .remove_attr_inodes
                .extend(active_open_inodes.iter().copied());
        } else if let Ok(active) = self.active_open_inodes.lock() {
            overlay.remove_attr_inodes.extend(active.keys().copied());
        }
        overlay
    }

    pub(crate) fn local_overlay_conflicts(&self) -> MetaResult<OverlayConflictSets> {
        self.local_overlay_conflicts_with_active_open_inodes(None, None)
    }

    pub(crate) fn local_overlay_conflicts_with_active_open_inodes(
        &self,
        active_open_inodes: Option<&HashSet<Ino>>,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<OverlayConflictSets> {
        if let Some(execution) = execution {
            execution.check()?;
        }
        let active_open_overlay = self.active_open_inode_overlay(active_open_inodes);
        let start = self.flushed_event_seq.load(Ordering::SeqCst);
        let end = self
            .local
            .get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?;
        if end <= start {
            return Ok(active_open_overlay);
        }

        let overlay_exclusions = self.local_event_overlay_exclusions()?;
        Ok(RemoteApplyCoordinator::merge_overlay_conflicts(
            &RemoteApplyCoordinator::overlay_conflicts_for_local_range(
                self.local,
                start,
                end,
                &overlay_exclusions,
                execution,
            )?,
            &active_open_overlay,
        ))
    }

    #[cfg(test)]
    pub(crate) fn apply_replay_page_atomically(
        &self,
        batches: Vec<DecodedReplayBatch>,
        recent_flush: Option<&RecentFlush>,
        context: RemoteReplayApplyContext,
    ) -> MetaResult<RemoteReplayApplyOutcome> {
        self.apply_replay_page_atomically_with_execution(batches, recent_flush, context, None)
    }

    #[cfg(test)]
    pub(crate) fn apply_replay_page_atomically_with_execution(
        &self,
        batches: Vec<DecodedReplayBatch>,
        recent_flush: Option<&RecentFlush>,
        context: RemoteReplayApplyContext,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<RemoteReplayApplyOutcome> {
        let (_position_guard, _pending_state) =
            self.lock_local_position_and_pending_state_with_execution(execution)?;
        self.apply_replay_page_atomically_locked(batches, recent_flush, context, execution)
    }

    /// Apply a page while the caller holds both locks in canonical order.
    pub(crate) fn apply_replay_page_atomically_locked(
        &self,
        batches: Vec<DecodedReplayBatch>,
        recent_flush: Option<&RecentFlush>,
        context: RemoteReplayApplyContext,
        execution: Option<&RemoteReplayExecution<'_>>,
    ) -> MetaResult<RemoteReplayApplyOutcome> {
        if batches.is_empty() {
            return Ok(RemoteReplayApplyOutcome {
                changed: false,
                max_version: context.last_seq,
                max_namespace_version: context.current_namespace_version,
                flushed_event_seq: None,
                serving_reconciled: false,
                scratch_reconciliation: Default::default(),
            });
        }
        let (
            local_event_ack_barrier,
            mut published_prefixes,
            mut published_ranges,
            local_only_completed,
            sparse,
        ) = {
            let progress = self.local_event_progress.lock().map_err(|_| {
                MetaError::Storage("pg local event progress lock poisoned".to_string())
            })?;
            (
                progress.rejected.first().map(|range| range.start),
                progress.published_prefixes.clone(),
                progress.published.clone(),
                progress.local_only_completed.clone(),
                !progress.quarantined.is_empty(),
            )
        };
        let mut local_event_overlay_exclusions = self.local_event_overlay_exclusions()?;
        let txn = self.local.begin_write_txn()?;
        // A lost reply or process exit can erase the in-memory publication
        // ledger. Match only the earliest still-eligible prefix, retaining the
        // actual journal keys across quarantines and pruned intervals.
        let mut recovered = Vec::new();
        if sparse && batches.iter().any(|b| b.is_self_batch) {
            let start = context.flushed_event_seq.max(1);
            let (keys, rows) = crate::RedbMetaEngine::read_events_range_in_write_txn_with_check(
                &txn,
                start,
                context.next_event_seq,
                || execution.map_or(Ok(()), RemoteReplayExecution::check),
            )?;
            let selected = self.select_unprocessed_local_events(start, &keys, &rows)?;
            let mut seqs = selected.ranges.iter().flat_map(|r| r.start..r.end);
            let mut remaining = &selected.events[..];
            let mut pending = crate::RedbMetaEngine::read_pending_self_replay_in_txn(&txn)?;
            if pending.cursor != context.flushed_event_seq {
                pending.batches.clear();
            }
            for batch in &batches {
                if !batch.is_self_batch
                    || published_prefixes
                        .iter()
                        .any(|(v, _)| *v == batch.batch_version)
                {
                    pending.batches.clear();
                    continue;
                }
                let Some(consumed) = RemoteApplyCoordinator::matching_self_batch(
                    &txn,
                    remaining,
                    &pending.batches,
                    &batch.events,
                    execution,
                )?
                else {
                    if pending.batches.len() >= 64 {
                        pending.batches.remove(0);
                    }
                    pending.batches.push(batch.events.clone());
                    continue;
                };
                let mut ranges = seqs
                    .by_ref()
                    .take(consumed)
                    .map(|start| LocalEventRange {
                        start,
                        end: start + 1,
                    })
                    .collect::<Vec<_>>();
                merge_local_event_ranges(&mut ranges);
                recovered.extend_from_slice(&ranges);
                published_prefixes.push((batch.batch_version, ranges));
                remaining = &remaining[consumed..];
                pending.batches.clear();
            }
            published_ranges.extend_from_slice(&recovered);
            merge_local_event_ranges(&mut published_ranges);
            local_event_overlay_exclusions.extend_from_slice(&recovered);
            merge_local_event_ranges(&mut local_event_overlay_exclusions);
        }
        let result = RemoteApplyCoordinator::new(self.local)
            .with_local_event_ack_barrier(local_event_ack_barrier)
            .with_local_event_overlay_exclusions(local_event_overlay_exclusions)
            .with_published_prefixes(published_prefixes)
            .with_published_ranges(published_ranges)
            .with_local_only_completed(local_only_completed)
            .apply_decoded_batches_in_txn(&txn, batches, recent_flush, context, execution);
        let mut outcome = match result {
            Ok(outcome) => outcome,
            Err(error) => {
                if let Err(abort_error) = txn.abort() {
                    tracing::warn!(
                        error = %abort_error,
                        "failed to abort redb write transaction during catch-up rollback"
                    );
                }
                return Err(error);
            }
        };
        let flushed_event_seq = outcome
            .flushed_event_seq
            .unwrap_or_else(|| self.flushed_event_seq.load(Ordering::SeqCst));
        let completed_seq = self.flushed_event_seq_after_completed_ranges_locked(
            flushed_event_seq,
            outcome.max_version,
        )?;
        if outcome.flushed_event_seq.is_some() || completed_seq > flushed_event_seq {
            outcome.flushed_event_seq = Some(completed_seq);
        }
        if local_event_ack_barrier.is_some() {
            let progress = self
                .local_event_progress
                .lock()
                .map_err(|_| MetaError::Storage("local journal progress poisoned".into()))?;
            if !progress.quarantined.is_empty() {
                let mut completed = progress.completed.clone();
                completed.extend_from_slice(&recovered);
                for (version, ranges) in &progress.published_prefixes {
                    if *version <= outcome.max_version {
                        completed.extend_from_slice(ranges);
                    }
                }
                super::local_state::merge_local_event_ranges(&mut completed);
                crate::RedbMetaEngine::save_attachment_progress(
                    &txn,
                    &progress.quarantined,
                    &completed,
                )?;
            }
        }
        if let Err(error) = write_replay_position_in_txn(&txn, &outcome) {
            if let Err(abort_error) = txn.abort() {
                tracing::warn!(
                    error = %abort_error,
                    "failed to abort redb write transaction during catch-up rollback"
                );
            }
            return Err(error);
        }

        #[cfg(test)]
        if let Err(error) = self.run_catch_up_fault_hook(CatchUpFaultPoint::BeforeLocalCommit {
            last_batch_version: outcome.max_version,
        }) {
            if let Err(abort_error) = txn.abort() {
                tracing::warn!(
                    error = %abort_error,
                    "failed to abort redb write transaction during injected catch-up rollback"
                );
            }
            return Err(error);
        }
        if let Some(execution) = execution
            && let Err(error) = execution.check()
        {
            if let Err(abort_error) = txn.abort() {
                tracing::warn!(
                    error = %abort_error,
                    "failed to abort redb write transaction during catch-up rollback"
                );
            }
            return Err(error);
        }
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))?;

        #[cfg(test)]
        self.run_catch_up_fault_hook(CatchUpFaultPoint::AfterLocalCommit {
            last_batch_version: outcome.max_version,
        })?;
        self.local
            .finish_scratch_reconciliation(outcome.scratch_reconciliation)?;
        if !recovered.is_empty() {
            let mut progress = self
                .local_event_progress
                .lock()
                .map_err(|_| MetaError::Storage("progress lock poisoned".into()))?;
            progress.completed.extend(recovered);
            merge_local_event_ranges(&mut progress.completed);
        }
        self.publish_replay_position(&outcome);
        self.trim_local_event_progress_before_locked(
            self.flushed_event_seq.load(Ordering::SeqCst),
            outcome.max_version,
        )?;
        if sparse {
            self.local.publication_progress.notify_waiters();
        }
        Ok(outcome)
    }
}
