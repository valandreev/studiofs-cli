//! PostgreSQL transport and diagnostics wiring for the shared replay coordinator.

use super::{MetadataSyncSource, PgMetaEngine, RecentFlush, RemoteApplyCoordinator};
use crate::engine::{MetaError, MetaInodes, MetaResult, PgSyncLifecycle};
pub(super) use crate::shared_metadata::replication::coordinator::replay_cancelled;
use crate::types::{FileType, Ino};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::warn;

impl PgMetaEngine {
    pub(super) fn frozen_sync_target_version(&self) -> MetaResult<i64> {
        crate::shared_metadata::replication::coordinator::frozen_sync_target_version(
            &self.metadata_startup_target_version,
            &self.metadata_remote_head_version,
            || self.remote_metadata_head_version(),
            || self.current_pg_sync_lifecycle(),
        )
    }

    pub(super) fn reconcile_imported_snapshot_regular_files_with_active_open_inodes(
        &self,
        active_open_inodes: Option<&HashSet<Ino>>,
    ) -> MetaResult<()> {
        let reconcile_inodes = self
            .local
            .list_inode_attrs()?
            .into_iter()
            .filter(|attr| attr.kind == FileType::RegularFile)
            .map(|attr| attr.ino)
            .collect::<HashSet<_>>();
        let overlay = self
            .local_journal()
            .local_overlay_conflicts_with_active_open_inodes(active_open_inodes, None)?;
        RemoteApplyCoordinator::new(&self.local)
            .reconcile_regular_file_serving_from_base_with_overlay(&reconcile_inodes, &overlay)?;
        Ok(())
    }

    /// Record aggregate sync state after a metadata operation.
    ///
    /// Replay helpers record their remote failure before returning, so callers
    /// pass `true` to avoid repeating those remote failure transitions.
    pub(super) fn record_metadata_sync_result(
        &self,
        source: MetadataSyncSource,
        result: &MetaResult<bool>,
        remote_operation_recorded: bool,
    ) {
        match result {
            Ok(changed) => {
                self.record_pg_sync_success();
                self.metadata_source_connected
                    .store(true, Ordering::Release);
                self.metadata_last_successful_sync_unix_ms
                    .store(Self::now_millis(), Ordering::Relaxed);
                self.observe_checkpoint_freshness();
                if source == MetadataSyncSource::FallbackPoll && *changed {
                    self.metadata_fallback_poll_discoveries
                        .fetch_add(1, Ordering::Relaxed);
                }
                if let Err(error) = self.try_complete_catchup_sync() {
                    self.record_pg_sync_failure(&error);
                    warn!(
                        error = %error,
                        volume_id = self.volume_id,
                        "metadata catch-up lifecycle recovery could not be completed"
                    );
                }
            }
            Err(error @ MetaError::WorkerShutdownCancelled) => {
                self.record_pg_sync_failure(error);
            }
            Err(error) => {
                if !matches!(error, MetaError::CatchUpCancelled) {
                    self.metadata_sync_errors.fetch_add(1, Ordering::Relaxed);
                }
                if !remote_operation_recorded {
                    self.record_pg_sync_failure(error);
                    if !matches!(
                        error,
                        MetaError::CatchUpCancelled | MetaError::CatchUpDeadlineExceeded
                    ) {
                        self.invalidate_remote_validation();
                    }
                    self.record_metadata_source_result(result);
                    if matches!(
                        error,
                        MetaError::ReplayGap { .. } | MetaError::RebootstrapRequired { .. }
                    ) {
                        self.mark_rebootstrap_required();
                    }
                }
            }
        }
    }

    pub(super) fn sync_metadata_with_source(&self, source: MetadataSyncSource) -> MetaResult<bool> {
        let mut remote_operation_recorded = false;
        let result = (|| {
            self.ensure_remote_format_validated()?;
            let _guard = self
                .replication_lock
                .lock()
                .map_err(|_| MetaError::Storage("pg replication lock poisoned".to_string()))?;
            // `pull_foreign_events_locked` records every error after this
            // boundary through `record_remote_operation_result`.
            remote_operation_recorded = true;
            let changed = self.pull_foreign_events_locked(None)?;
            Ok(changed)
        })();
        self.record_metadata_sync_result(source, &result, remote_operation_recorded);
        result
    }

    pub(super) fn pull_foreign_events_locked(
        &self,
        recent_flush: Option<&RecentFlush>,
    ) -> MetaResult<bool> {
        let target_version = self.frozen_sync_target_version()?;
        self.pull_foreign_events_locked_to_target(recent_flush, target_version, None)
    }

    /// Pull and replay foreign events up to an already-frozen target version.
    ///
    /// The caller must hold `replication_lock`; keeping target resolution
    /// outside this helper lets a startup session reuse one target for all
    /// bounded replay pages.
    pub(super) fn pull_foreign_events_locked_to_target(
        &self,
        recent_flush: Option<&RecentFlush>,
        target_version: i64,
        caller_shutdown: Option<&AtomicBool>,
    ) -> MetaResult<bool> {
        let result = (|| {
            self.ensure_remote_format_validated()?;
            self.pull_foreign_events_locked_inner(recent_flush, target_version, caller_shutdown)
        })();
        if let Err(error) = &result
            && super::volume_protocol::is_volume_read_policy_rejection(error)
        {
            self.freeze_mount_policy(PgSyncLifecycle::Degraded);
        }
        self.record_remote_operation_result(result)
    }

    fn pull_foreign_events_locked_inner(
        &self,
        recent_flush: Option<&RecentFlush>,
        target_version: i64,
        caller_shutdown: Option<&AtomicBool>,
    ) -> MetaResult<bool> {
        use crate::shared_metadata::replication::replay::{ReplayPageUpdate, ReplayWindow};
        self.local_journal().pull_and_apply_page(
            ReplayWindow {
                target_version,
                max_batches: self.sync_max_batches_per_page,
                max_response_bytes: self.sync_max_response_bytes_per_page,
                apply_timeout: self.command_timeout,
            },
            recent_flush,
            || self.current_client_id(),
            |request| {
                let adapter = self.shared_adapter();
                let deadline_budget = self.port_deadline_budget();
                self.run_async(async move {
                    let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                        deadline_budget,
                        tokio_util::sync::CancellationToken::new(),
                    );
                    crate::shared_metadata::replication::coordinator::pull_event_page_via_port(
                        adapter.as_ref(),
                        &request,
                        &ctx,
                    )
                    .await
                })
            },
            &|| replay_cancelled(self.background_workers.poll_shutdown_ref(), caller_shutdown),
            |update| match update {
                ReplayPageUpdate::Selected(page) => self.record_pg_sync_page_selected(page),
                ReplayPageUpdate::Applied(page) => {
                    self.record_pg_sync_page_applied(page);
                    false
                }
            },
        )
    }

    pub(super) fn pull_and_reconcile_foreign_events_locked(
        &self,
        recent_flush: Option<&RecentFlush>,
    ) -> MetaResult<bool> {
        self.local_journal().pull_and_reconcile(recent_flush, || {
            self.pull_foreign_events_locked(recent_flush)
        })
    }
}
