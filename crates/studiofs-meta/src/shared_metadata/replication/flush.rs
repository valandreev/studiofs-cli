//! Local journal publication and recovery after rejected or ambiguous flushes.

use std::ops::Range;
use std::sync::atomic::Ordering;
use tracing::warn;

use crate::engine::{MetaError, MetaResult};
use crate::events::MetaEvent;

use super::journal::LocalJournal;
use super::local_state::{ClaimedPendingBatch, LocalEventRange};
use super::remote_apply::{RecentFlush, RemoteApplyCoordinator};
use super::retained::{RetainedLosses, selected_local_event_seq};

impl LocalJournal<'_> {
    /// The caller holds the replication lock for both publication and reconciliation.
    pub(crate) fn flush(
        &self,
        force: bool,
        validate_remote: impl FnOnce() -> MetaResult<()>,
        replay_upload_ledger: impl FnOnce() -> MetaResult<()>,
        publish: impl FnOnce(ClaimedPendingBatch) -> MetaResult<Option<RecentFlush>>,
        reconcile: impl FnOnce(Option<&RecentFlush>) -> MetaResult<bool>,
    ) -> MetaResult<()> {
        if force {
            validate_remote()?;
            replay_upload_ledger()?;
        } else {
            replay_upload_ledger()?;
            if !self.pending_batch_is_due() {
                return Ok(());
            }
            validate_remote()?;
        }
        let recent_flush = match self.claim_pending_batch(force) {
            Some(batch) => publish(batch)?,
            None if force => None,
            None => return Ok(()),
        };
        reconcile(recent_flush.as_ref())?;
        Ok(())
    }

    pub(crate) fn flush_pending_claimed_batch(
        &self,
        batch: ClaimedPendingBatch,
        publish: impl FnOnce(Vec<MetaEvent>, &[u64], &mut Option<Range<usize>>) -> MetaResult<i64>,
        classify_retained_losses: impl FnOnce(
            &[MetaEvent],
            &[LocalEventRange],
        ) -> MetaResult<RetainedLosses>,
    ) -> MetaResult<Option<RecentFlush>> {
        // A restored claim can start below a cursor that a retired record advanced.
        let event_start = batch
            .event_start
            .max(self.flushed_event_seq.load(Ordering::SeqCst));
        let mut keys = Vec::new();
        let events =
            self.local
                .read_journal_rows(event_start, batch.event_end, &mut keys, || Ok(()))?;
        if events.is_empty() {
            return Ok(None);
        }
        let selected = self.select_unprocessed_local_events(event_start, &keys, &events)?;
        if selected.events.is_empty() {
            self.recompute_pending_state_from_local_log()?;
            return Ok(None);
        }
        let mut projected_source_event_indices = Vec::with_capacity(selected.events.len());
        let mut projected = RemoteApplyCoordinator::project_local_batch_with_event_sources(
            selected.events.as_ref(),
            &mut projected_source_event_indices,
        );
        if projected.events.is_empty() {
            if !projected.needs_local_replay {
                self.complete_local_event_ranges(&selected.ranges)?;
            }
            self.recompute_pending_state_from_local_log()?;
            return Ok(None);
        }
        // Match before transport splitting, retaining any local-only replay suffix.
        let published_prefix = RemoteApplyCoordinator::matching_local_prefix(
            selected.events.as_ref(),
            &projected.events,
            None,
        )?
        .and_then(|consumed| {
            consumed
                .checked_sub(1)
                .and_then(|index| selected_local_event_seq(&selected.ranges, index))
        })
        .map(|last_seq| {
            selected
                .ranges
                .iter()
                .filter(|range| range.start <= last_seq)
                .map(|range| LocalEventRange {
                    start: range.start,
                    end: range.end.min(last_seq.saturating_add(1)),
                })
                .collect::<Vec<_>>()
        });
        let projected_event_seqs = projected_source_event_indices
            .iter()
            .map(|&selected_index| {
                selected_local_event_seq(&selected.ranges, selected_index).ok_or_else(|| {
                    MetaError::Storage("projected event has no local journal sequence".to_string())
                })
            })
            .collect::<MetaResult<Vec<_>>>()?;
        if cfg!(feature = "test-byos") {
            let held = self
                .local_event_progress
                .lock()
                .map_err(|_| MetaError::Storage("progress lock poisoned".into()))?
                .quarantined
                .clone();
            if !held.is_empty() {
                self.local.project_directory_links(
                    &held,
                    &mut projected.events,
                    &projected_event_seqs,
                )?;
            }
        }
        let mut oversized_projected_event_span = None;
        let batch_version = match publish(
            projected.events,
            &projected_event_seqs,
            &mut oversized_projected_event_span,
        ) {
            Ok(batch_version) => batch_version,
            Err(error @ MetaError::EventTooLarge { .. }) => {
                let projected_span = oversized_projected_event_span.ok_or_else(|| {
                    MetaError::Storage(
                        "oversized event error did not identify its projected index".to_string(),
                    )
                })?;
                // A child-purge group is rejected as a whole, in one ledger update.
                let mut rejected = Vec::with_capacity(projected_span.len());
                for projected_index in projected_span {
                    let selected_index = *projected_source_event_indices
                        .get(projected_index)
                        .ok_or_else(|| {
                            MetaError::Storage(
                                "oversized projected event has no local source index".to_string(),
                            )
                        })?;
                    let event_start = selected_local_event_seq(&selected.ranges, selected_index)
                        .ok_or_else(|| {
                            MetaError::Storage(
                                "oversized projected event has no local journal sequence"
                                    .to_string(),
                            )
                        })?;
                    let event_end = event_start.checked_add(1).ok_or_else(|| {
                        MetaError::Storage("local event sequence exceeds u64".to_string())
                    })?;
                    rejected.push(LocalEventRange {
                        start: event_start,
                        end: event_end,
                    });
                }
                self.reject_local_event_ranges(&rejected)?;
                return Err(error);
            }
            Err(MetaError::TargetChanged) => return Err(MetaError::TargetChanged),
            Err(error) => {
                // A losing offline terminal receipt record is final. Retire only
                // that record so the durable cursor can pass it once the rest of
                // the accepted local journal is acknowledged.
                let (losing, stale_expiries) = classify_retained_losses(selected.events.as_ref(), &selected.ranges)
                    .unwrap_or_else(|classify_error| {
                        warn!(
                            volume_id = self.volume_id,
                            error = %classify_error,
                            "could not classify retained receipt conflicts; keeping the local journal pending"
                        );
                        (Vec::new(), Vec::new())
                    });
                // Revert the stale overlay, then retire its journal range. A crash in
                // between leaves the proposal pending; it replays and shared commit
                // rejects it again, since a rejected revision never becomes current.
                for (receipt, settings_revision) in stale_expiries {
                    self.local
                        .discard_stale_retained_expiry(receipt, settings_revision)?;
                }
                let losing = losing
                    .into_iter()
                    .filter_map(|index| selected_local_event_seq(&selected.ranges, index))
                    .map(|start| LocalEventRange {
                        start,
                        end: start.saturating_add(1),
                    })
                    .collect::<Vec<_>>();
                if !losing.is_empty() {
                    warn!(
                        volume_id = self.volume_id,
                        retired = losing.len(),
                        "retained receipt lost its shared terminal transition; publishing the remaining local journal"
                    );
                    self.complete_local_event_ranges(&losing)?;
                }
                return Err(error);
            }
        };
        // A hidden suffix after the projected prefix was not published. Leave it
        // selectable so the next batch starts at the self-ack boundary.
        #[cfg(feature = "test-byos")]
        crate::contract_harness::attachments::interrupted(true)?;
        let published_ranges = published_prefix.as_deref().unwrap_or(&selected.ranges);
        self.mark_local_event_ranges_published_with_prefix(
            published_ranges,
            published_prefix
                .clone()
                .map(|ranges| (batch_version, ranges)),
        )?;
        #[cfg(feature = "test-byos")]
        crate::contract_harness::attachments::interrupted(false)?;
        // The replay pass acknowledges only the local prefix represented by the
        // projected batch. The remaining local-only suffix must stay replayable.
        self.recompute_pending_state_from_local_log()?;
        Ok(Some(RecentFlush {
            batch_version,
            overlay: projected.overlay,
        }))
    }

    pub(crate) fn flush_pending_claimed_batch_with_restore(
        &self,
        batch: ClaimedPendingBatch,
        publish: impl FnOnce(Vec<MetaEvent>, &[u64], &mut Option<Range<usize>>) -> MetaResult<i64>,
        classify_retained_losses: impl FnOnce(
            &[MetaEvent],
            &[LocalEventRange],
        ) -> MetaResult<RetainedLosses>,
        recover_through_replay: impl FnOnce() -> MetaResult<bool>,
        catch_up_to_remote_head: impl FnOnce() -> MetaResult<()>,
    ) -> MetaResult<Option<RecentFlush>> {
        // A failed publication may have committed (lost reply). Until replay
        // has reached the remote head, which covers every batch committed
        // before it was read, publishing again could repeat those events
        // under a new identity. One bounded recovery page is not enough.
        if self.replay_before_publish.load(Ordering::SeqCst) {
            if let Err(err) = catch_up_to_remote_head() {
                self.restore_pending_batch(batch);
                return Err(err);
            }
            self.replay_before_publish.store(false, Ordering::SeqCst);
            if self.flushed_event_seq.load(Ordering::SeqCst) >= batch.event_end {
                self.finish_claimed_batch(batch);
                return Ok(None);
            }
        }
        match self.flush_pending_claimed_batch(batch, publish, classify_retained_losses) {
            Ok(recent_flush) => {
                self.finish_claimed_batch(batch);
                Ok(recent_flush)
            }
            Err(MetaError::TargetChanged) => {
                self.restore_pending_batch(batch);
                Err(MetaError::TargetChanged)
            }
            Err(err @ MetaError::EventTooLarge { .. }) => {
                self.finish_claimed_batch(batch);
                self.recompute_pending_state_from_local_log()?;
                warn!(
                    error = %err,
                    volume_id = self.volume_id,
                    attempted_event_start = batch.event_start,
                    attempted_event_end = batch.event_end,
                    "postgres flush rejected one oversized event and restored remaining local work"
                );
                Err(err)
            }
            Err(err) => {
                let recovered_from_remote = recover_through_replay()
                    .map(|_| self.flushed_event_seq.load(Ordering::SeqCst) >= batch.event_end)
                    .unwrap_or(false);
                if recovered_from_remote {
                    self.finish_claimed_batch(batch);
                    return Ok(None);
                }
                // The publication may still have committed beyond the one
                // page replayed here; the next flush catches up first.
                self.replay_before_publish.store(true, Ordering::SeqCst);
                self.restore_pending_batch(batch);
                Err(err)
            }
        }
    }
}
