//! PostgreSQL runtime wiring for local replication flushes.

use super::{ClaimedPendingBatch, PgMetaEngine, RecentFlush};
use crate::engine::{MetaError, MetaResult};
use crate::shared_metadata::replication::journal::LocalJournal;
use std::sync::atomic::Ordering;

impl PgMetaEngine {
    pub(super) fn local_journal(&self) -> LocalJournal<'_> {
        LocalJournal {
            local: &self.local,
            local_version: &self.local_version,
            namespace_version: &self.namespace_version,
            flushed_event_seq: &self.flushed_event_seq,
            replay_before_publish: &self.replay_before_publish,
            local_event_progress: &self.local_event_progress,
            local_position_lock: &self.local_position_lock,
            pending_state: &self.pending_state,
            pending_hidden_window: &self.pending_hidden_window,
            pending_visible_window: &self.pending_visible_window,
            active_open_inodes: &self.active_open_inodes,
            inflight_replication_ops: &self.inflight_replication_ops,
            volume_id: self.volume_id,
            flush_interval: self.flush_interval,
            flush_idle_grace: self.flush_idle_grace,
            flush_ops_threshold: self.flush_ops_threshold,
            #[cfg(test)]
            catch_up_fault_hook: &self.catch_up_fault_hook,
        }
    }

    pub(super) fn signal_poll_wakeup(&self) {
        self.background_workers.signal_poll_wakeup();
    }

    #[cfg(test)]
    pub(super) fn flush_pending_claimed_batch(
        &self,
        batch: ClaimedPendingBatch,
    ) -> MetaResult<Option<RecentFlush>> {
        self.local_journal().flush_pending_claimed_batch(
            batch,
            |events, event_seqs, oversized| {
                self.push_projected_event_log_batch_locked(
                    events,
                    Some(event_seqs),
                    None,
                    oversized,
                )
            },
            |events, ranges| self.losing_retained_terminal_records(events, ranges),
        )
    }

    pub(super) fn flush_pending_claimed_batch_with_restore(
        &self,
        batch: ClaimedPendingBatch,
    ) -> MetaResult<Option<RecentFlush>> {
        let journal = self.local_journal();
        let cut = self.publication_image().and_then(|sample| {
            let Some((cut, image)) = sample else {
                return Ok(None);
            };
            if let Some(image) = image {
                journal.quarantine_attachment_conflicts(&image, batch.event_end)?;
            }
            Ok(Some(cut))
        });
        let cut = match cut {
            Ok(cut) => cut,
            Err(error) => {
                journal.restore_pending_batch(batch);
                return Err(error);
            }
        };
        #[cfg(feature = "test-byos")]
        crate::contract_harness::attachments::interleave_publication();
        journal.flush_pending_claimed_batch_with_restore(
            batch,
            |events, event_seqs, oversized| {
                self.push_projected_event_log_batch_locked(events, Some(event_seqs), cut, oversized)
            },
            |events, ranges| self.losing_retained_terminal_records(events, ranges),
            || {
                #[cfg(feature = "test-byos")]
                if crate::contract_harness::attachments::skip_recovery() {
                    return Ok(false);
                }
                self.pull_foreign_events_locked(None)
            },
            || self.catch_up_to_remote_head_locked(),
        )
    }

    /// Replays to a freshly read remote head before a publication that
    /// follows a failed one. The caller holds `replication_lock`.
    pub(super) fn catch_up_to_remote_head_locked(&self) -> MetaResult<()> {
        const MAX_PAGES_PER_FLUSH: usize = 64;
        let target = self.read_remote_metadata_head_version_unrecorded()?;
        for _ in 0..MAX_PAGES_PER_FLUSH {
            let cursor = self.local_version.load(Ordering::SeqCst);
            if cursor >= target {
                return Ok(());
            }
            self.pull_foreign_events_locked_to_target(None, target, None)?;
            if self.local_version.load(Ordering::SeqCst) == cursor {
                break;
            }
        }
        if self.local_version.load(Ordering::SeqCst) >= target {
            return Ok(());
        }
        Err(MetaError::Storage(format!(
            "publication waits for replay to reach remote head {target} after a failed publication"
        )))
    }

    pub(super) fn flush_due_pending(&self) -> MetaResult<()> {
        self.flush_with_retry(false)
    }

    // Only a rejected compare-and-set proves no batch committed. An
    // ambiguous error must still go through the replay-before-publish gate.
    pub(super) fn flush_with_retry(&self, force: bool) -> MetaResult<()> {
        use crate::attachments::AttachmentStore;
        let shutdown = self.background_workers.poll_shutdown_ref();
        for delay in [2, 4, 8, 0] {
            {
                let _guard = self
                    .replication_lock
                    .lock()
                    .map_err(|_| MetaError::Storage("pg replication lock poisoned".to_string()))?;
                match self.flush_local_replication(force) {
                    Err(MetaError::TargetChanged) if delay > 0 && self.activated() => (),
                    result => {
                        result?;
                        if force {
                            self.retire_abandoned_uploads_or_warn();
                        }
                        return Ok(());
                    }
                }
            }
            if shutdown.load(Ordering::Acquire) {
                return Err(MetaError::WorkerShutdownCancelled);
            }
            std::thread::park_timeout(std::time::Duration::from_millis(delay));
            if shutdown.load(Ordering::Acquire) {
                return Err(MetaError::WorkerShutdownCancelled);
            }
        }
        Err(MetaError::TargetChanged)
    }

    pub(super) fn flush_local_replication(&self, force: bool) -> MetaResult<()> {
        self.local_journal().flush(
            force,
            || self.ensure_remote_format_validated(),
            || self.replay_local_upload_ledger(),
            |batch| self.flush_pending_claimed_batch_with_restore(batch),
            |recent| self.pull_and_reconcile_foreign_events_locked(recent),
        )
    }
}
