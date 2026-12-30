use super::{MetadataSyncSource, PgMetaEngine, sql};
use crate::engine::{
    LocalOutboundAckSnapshot, MetaError, MetaReplication, MetaResult, MetadataAuthorityStatus,
    MetadataCheckpointFreshnessDiagnostics, MetadataCoherenceProgress,
    MetadataInvalidationDiagnostics, MetadataReplicationBacklog, PgSyncDiagnostics,
    PgSyncLifecycle, PgSyncStatus,
};
use crate::types::Ino;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::warn;

/// Query the persisted PostgreSQL metadata size without opening a local cache.
pub async fn query_remote_metadata_size(
    client: &tokio_postgres::Client,
    volume_id: i64,
) -> MetaResult<u64> {
    let row = client
        .query_one(sql::SELECT_REMOTE_METADATA_SIZE, &[&volume_id])
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres metadata size query failed", error)
        })?;
    let bytes: i64 = row.get(0);
    Ok(bytes.max(0) as u64)
}

impl MetaReplication for PgMetaEngine {
    fn local_commit_generation(&self) -> Option<u64> {
        self.local.local_commit_generation()
    }

    fn take_invalidation_batches(&self) -> Vec<crate::coherence::InvalidationBatch> {
        self.local.take_invalidation_batches()
    }

    fn flush_metadata(&self) -> MetaResult<()> {
        self.flush_with_retry(true)?;
        self.write_checkpoint_with_lease()?;
        self.local.flush_local_metadata()
    }

    fn flush_local_metadata(&self) -> MetaResult<()> {
        self.local.flush_local_metadata()
    }

    fn request_eager_flush(&self) {
        self.local_journal().request_pending_flush();
        self.signal_poll_wakeup();
    }

    fn sync_metadata(&self) -> MetaResult<()> {
        let shutdown = self.background_workers.poll_shutdown_ref();
        if matches!(
            self.current_pg_sync_lifecycle(),
            PgSyncLifecycle::CatchingUp | PgSyncLifecycle::Degraded
        ) {
            self.run_startup_catch_up_session(MetadataSyncSource::Manual, shutdown)?;
        } else {
            match self.sync_metadata_with_source(MetadataSyncSource::Manual) {
                Ok(_) => {}
                Err(MetaError::RebootstrapRequired { .. } | MetaError::ReplayGap { .. }) => {
                    self.run_startup_catch_up_session(MetadataSyncSource::Manual, shutdown)?;
                }
                Err(error) => return Err(error),
            }
        }
        if matches!(
            self.current_pg_sync_lifecycle(),
            PgSyncLifecycle::TargetReached
                | PgSyncLifecycle::AllocatorPending
                | PgSyncLifecycle::Live
        ) && let Err(error) = self.backfill_current_reference_ledger_if_needed()
        {
            warn!(
                error = %error,
                volume_id = self.volume_id,
                backend = ?self.backend.backend_kind(),
                "shared metadata snapshot reachability bootstrap did not complete"
            );
        }
        self.local.sync_local_metadata()
    }

    fn sync_local_metadata(&self) -> MetaResult<()> {
        self.local.sync_local_metadata()
    }

    fn note_active_open_inode(&self, ino: Ino) {
        if let Ok(mut active) = self.active_open_inodes.lock() {
            *active.entry(ino).or_insert(0) += 1;
        }
    }

    fn note_inactive_open_inode(&self, ino: Ino) {
        if let Ok(mut active) = self.active_open_inodes.lock()
            && let Some(count) = active.get_mut(&ino)
        {
            *count = count.saturating_sub(1);
            if *count == 0 {
                active.remove(&ino);
            }
        }
    }

    fn note_open_handle(&self, ino: Ino, open: bool) {
        if let Ok(mut handles) = self.open_handle_inodes.lock() {
            let count = handles.entry(ino).or_insert(0);
            *count = if open {
                count.saturating_add(1)
            } else {
                count.saturating_sub(1)
            };
            if *count == 0 {
                handles.remove(&ino);
            }
        }
    }

    fn sync_metadata_for_invalidation_poll(&self) -> MetaResult<()> {
        let _ = self.sync_metadata_with_source(MetadataSyncSource::FallbackPoll)?;
        Ok(())
    }

    fn invalidation_sender_id(&self) -> Option<String> {
        self.current_client_id().ok()
    }

    fn metadata_invalidation_notifier(&self) -> Option<Arc<tokio::sync::Notify>> {
        Some(Arc::clone(&self.metadata_invalidation_notify))
    }

    fn metadata_invalidation_diagnostics(&self) -> MetadataInvalidationDiagnostics {
        let last_successful_sync_unix_ms = self
            .metadata_last_successful_sync_unix_ms
            .load(Ordering::Relaxed);
        MetadataInvalidationDiagnostics {
            notifications_received: self.metadata_notify_received.load(Ordering::Relaxed),
            listener_reconnects: self.metadata_notify_reconnects.load(Ordering::Relaxed),
            fallback_poll_discoveries: self
                .metadata_fallback_poll_discoveries
                .load(Ordering::Relaxed),
            sync_errors: self.metadata_sync_errors.load(Ordering::Relaxed),
            last_successful_sync_unix_ms: (last_successful_sync_unix_ms > 0)
                .then_some(last_successful_sync_unix_ms),
        }
    }

    fn metadata_checkpoint_freshness_diagnostics(&self) -> MetadataCheckpointFreshnessDiagnostics {
        self.checkpoint_freshness_diagnostics()
    }

    fn metadata_coherence_progress(&self) -> MetadataCoherenceProgress {
        let applied_version = u64::try_from(self.local_version.load(Ordering::Acquire)).ok();
        let remote_head_version =
            u64::try_from(self.metadata_remote_head_version.load(Ordering::Acquire)).ok();
        MetadataCoherenceProgress {
            applied_version,
            remote_head_version,
            source_connected: self.metadata_source_connected.load(Ordering::Acquire),
            remote_authoritative: true,
        }
    }

    fn metadata_version_token(&self) -> Option<String> {
        Some(self.local_version.load(Ordering::SeqCst).to_string())
    }

    fn namespace_version_token(&self) -> Option<String> {
        Some(self.namespace_version.load(Ordering::SeqCst).to_string())
    }

    fn replication_backlog(&self) -> MetadataReplicationBacklog {
        let pending_ops = self
            .pending_state
            .lock()
            .map(|state| state.ops)
            .unwrap_or(0);
        let inflight_ops = self.inflight_replication_ops.load(Ordering::SeqCst);
        MetadataReplicationBacklog {
            pending_ops,
            inflight_ops,
        }
    }

    fn path_publication(
        &self,
        inos: &std::collections::HashSet<Ino>,
        end: u64,
    ) -> MetaResult<crate::engine::PathPublication> {
        use crate::engine::PathPublication;
        use crate::events::MetaEvent;
        use crate::shared_metadata::replication::local_state::merge_local_event_ranges;
        let progress = self
            .local_event_progress
            .lock()
            .map_err(|_| MetaError::Storage("progress lock poisoned".into()))?;
        if progress.quarantined.is_empty() {
            return Ok(PathPublication::Cursor);
        }
        if inos.is_empty() || inos.contains(&crate::schema::ROOT_INO) {
            return Ok(PathPublication::Quarantined);
        }
        let mut covered = progress.completed.clone();
        let held = progress.quarantined.clone();
        let cursor = self.flushed_event_seq.load(Ordering::SeqCst).max(1);
        drop(progress);
        for range in &held {
            for event in self.local.read_events_range(range.start, range.end)? {
                if event.primary_ino().is_some_and(|ino| inos.contains(&ino))
                    || matches!(event,MetaEvent::AddEntry{ref entry,..}|MetaEvent::RenameEntry{ref entry,..} if inos.contains(&entry.ino))
                {
                    return Ok(PathPublication::Quarantined);
                }
            }
        }
        covered.extend(held);
        merge_local_event_ranges(&mut covered);
        if covered.iter().any(|r| r.start <= cursor && r.end >= end) {
            Ok(PathPublication::Completed)
        } else {
            Ok(PathPublication::Cursor)
        }
    }

    fn local_outbound_ack_snapshot(&self) -> Option<LocalOutboundAckSnapshot> {
        let (_position_guard, pending_state) = self
            .local_journal()
            .lock_local_position_and_pending_state()
            .ok()?;
        let (local_event_end, durable_cursor) = self.local.local_outbound_ack_positions().ok()?;
        Some(LocalOutboundAckSnapshot {
            local_event_end,
            durable_cursor,
            pending_ops: pending_state.ops,
            inflight_ops: self.inflight_replication_ops.load(Ordering::SeqCst),
        })
    }

    fn metadata_authority_status(&self) -> MetadataAuthorityStatus {
        MetadataAuthorityStatus {
            inode_id_headroom: self.inode_id_headroom_available.load(Ordering::Acquire),
            object_id_headroom: self.object_id_headroom_available.load(Ordering::Acquire),
        }
    }

    fn pg_sync_status(&self) -> PgSyncStatus {
        PgSyncStatus::new(
            self.current_pg_sync_lifecycle(),
            self.metadata_authority_status(),
        )
    }

    fn pg_sync_diagnostics(&self) -> PgSyncDiagnostics {
        let status = self.pg_sync_status();
        let progress = self.pg_sync_progress_snapshot();
        let raw_local_version = self.local_version.load(Ordering::Acquire);
        let raw_startup_target_version =
            self.metadata_startup_target_version.load(Ordering::Acquire);
        let local_applied_version = u64::try_from(raw_local_version).ok();
        let startup_target_version = u64::try_from(raw_startup_target_version).ok();
        let observed_remote_head_version =
            u64::try_from(self.metadata_remote_head_version.load(Ordering::Acquire)).ok();
        let checkpoint = self.metadata_checkpoint_freshness_diagnostics();
        let remote_head_version = match (observed_remote_head_version, checkpoint.head_version) {
            (Some(observed), Some(checkpoint)) => Some(observed.max(checkpoint)),
            (observed, checkpoint) => observed.or(checkpoint),
        };
        let remaining_version_distance = (raw_startup_target_version >= 0).then(|| {
            u64::try_from(
                raw_startup_target_version
                    .saturating_sub(raw_local_version)
                    .max(0),
            )
            .unwrap_or_default()
        });
        let last_successful_sync_unix_ms = self
            .metadata_last_successful_sync_unix_ms
            .load(Ordering::Acquire);
        let last_successful_sync_unix_ms =
            (last_successful_sync_unix_ms > 0).then_some(last_successful_sync_unix_ms);

        PgSyncDiagnostics {
            byos_quarantined_events: self
                .local_event_progress
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .quarantined
                .iter()
                .map(|r| r.end - r.start)
                .sum(),
            backend: Some(self.backend.backend_kind()),
            local_applied_version,
            startup_target_version,
            remote_head_version,
            remaining_version_distance,
            current_page: progress.current_page,
            last_page: progress.last_page,
            last_sync_error: progress.last_sync_error,
            checkpoint,
            rebootstrap_required: progress.rebootstrap_required,
            source_connected: self.metadata_source_connected.load(Ordering::Acquire),
            sync_errors: self.metadata_sync_errors.load(Ordering::Relaxed),
            last_successful_sync_unix_ms,
            ..PgSyncDiagnostics::from_status(status)
        }
    }

    fn check_consistency(&self) -> MetaResult<()> {
        self.check_remote_identity()
    }

    fn remote_metadata_size(&self) -> MetaResult<Option<u64>> {
        let Some(command_pool) = self.backend.postgres_pool().cloned() else {
            return Ok(None);
        };
        let volume_id = self.volume_id;
        let command_timeout = self.command_timeout;
        let size = self.run_async(async move {
            Self::with_postgres_client_timeout(
                command_pool,
                command_timeout,
                "fetch remote metadata size",
                move |client| {
                    Box::pin(async move { query_remote_metadata_size(client, volume_id).await })
                },
            )
            .await
        });
        self.record_metadata_source_result(&size);
        Ok(Some(size?))
    }

    fn prepare_for_close(&self) -> MetaResult<()> {
        self.local.seal_relaxed_durability_for_close();
        let join_timeout = Self::default_prepare_for_close_join_timeout();
        let deadline = std::time::Instant::now() + join_timeout;
        let _start_guard = loop {
            match self.lock_worker_start_lock.try_lock() {
                Ok(guard) => break guard,
                Err(std::sync::TryLockError::Poisoned(_)) => {
                    self.background_workers.signal_stop();
                    return Err(MetaError::Storage(
                        "pg background worker start state poisoned".to_string(),
                    ));
                }
                Err(std::sync::TryLockError::WouldBlock) => {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        self.background_workers.signal_stop();
                        return Err(MetaError::Timeout(
                            "pg worker registration or close is still in progress; worker ownership and metadata storage remain active".to_string(),
                        ));
                    }
                    std::thread::park_timeout(remaining.min(std::time::Duration::from_millis(5)));
                }
            }
        };
        self.background_workers
            .shutdown(deadline.saturating_duration_since(std::time::Instant::now()))?;
        self.release_client_session(deadline);
        Ok(())
    }
}
