//! PostgreSQL engine entry point for bounded event-log retention.
//!
//! The safe-floor rules and the maintenance-fenced driver are backend-neutral
//! (`crate::shared_metadata::checkpoints::pruning`); the prune transaction is
//! the PostgreSQL `SharedCheckpointPort::prune_event_log` implementation.

use super::PgMetaEngine;
use crate::compat::ClientCapabilities;
use crate::engine::{MetaError, MetaResult};
use crate::shared_metadata::checkpoints::pruning::prune_event_log_fenced;
#[cfg(test)]
pub(super) use crate::shared_metadata::checkpoints::pruning::{
    calculate_safe_prune_floor, should_skip_event_log_prune,
};
use crate::shared_metadata::{EventLogPruneResponse, RemoteCallContext, SharedMetadataError};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tracing::debug;

impl PgMetaEngine {
    pub(super) fn validate_event_log_prune_batch_limit(batch_limit: i64) -> MetaResult<()> {
        if batch_limit <= 0 {
            return Err(MetaError::Storage(
                "postgres event-log prune batch limit must be positive".to_string(),
            ));
        }
        Ok(())
    }

    /// Runs one bounded, maintenance-fenced event-log retention step.
    ///
    /// Returns `None` when pruning is not currently eligible or another
    /// maintenance attempt owns the per-volume prune exclusion.
    pub(super) fn run_event_log_prune_once(&self) -> MetaResult<Option<EventLogPruneResponse>> {
        Self::validate_event_log_prune_batch_limit(self.event_log_prune_batches)?;
        let max_batches = usize::try_from(self.event_log_prune_batches).map_err(|_| {
            MetaError::Storage("postgres event-log prune batch limit exceeds usize".to_string())
        })?;
        let adapter = self.shared_adapter();
        let timeout = self.port_deadline_budget();
        let volume_id = self.volume_id;
        let cached_epoch = Arc::clone(&self.maintenance_policy_epoch);
        let result = self.run_async(async move {
            let cancel = CancellationToken::new();
            prune_event_log_fenced(
                adapter.as_ref(),
                adapter.as_ref(),
                volume_id,
                max_batches,
                &ClientCapabilities::current(),
                &cached_epoch,
                // Each remote call gets its own full deadline, as one prune
                // transaction did before the extraction.
                || RemoteCallContext::with_timeout(timeout, cancel.clone()),
            )
            .await
            .map_err(SharedMetadataError::into_meta_error)
        });
        if let Ok(Some(prune)) = &result {
            debug!(
                volume_id = self.volume_id,
                safe_prune_floor = prune.safe_target_floor,
                durable_prune_floor = prune.new_prune_floor,
                pruned_rows = prune.pruned_rows,
                total_pruned_rows = prune.total_pruned_rows,
                "postgres event-log prune maintenance completed"
            );
        }
        result
    }
}
