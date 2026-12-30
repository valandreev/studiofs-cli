use super::{
    LOCAL_EVENT_LOG_PRUNE_BATCH_ROWS, LOCAL_EVENT_LOG_PRUNE_MAX_BATCHES_PER_POLL, PgMetaEngine,
};
use crate::engine::{MetaError, MetaResult};
use crate::redb_engine::LocalEventLogPruneBatch;
use std::sync::atomic::{AtomicBool, Ordering};

impl PgMetaEngine {
    pub(super) fn prune_local_event_log_once(&self) -> MetaResult<LocalEventLogPruneBatch> {
        // This fences cursor and snapshot changes; queue-only mutations do not move the safe boundary.
        let _position_guard = self
            .local_position_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg local position lock poisoned".to_string()))?;
        let exclusive_floor = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        let progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("progress lock poisoned".into()))?;
        if progress.quarantined.is_empty() {
            drop(progress);
            return self
                .local
                .prune_local_event_log_before(exclusive_floor, LOCAL_EVENT_LOG_PRUNE_BATCH_ROWS);
        }
        use crate::shared_metadata::replication::local_state::subtract_local_event_ranges;
        // Local-only drafts still supply overlay bindings during foreign apply.
        let safe = subtract_local_event_ranges(
            &subtract_local_event_ranges(&progress.completed, &progress.quarantined),
            &progress.local_only_completed,
        );
        drop(progress);
        self.local
            .prune_local_event_log(exclusive_floor, LOCAL_EVENT_LOG_PRUNE_BATCH_ROWS, &safe)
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
}
