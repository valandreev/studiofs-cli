use super::{MetadataSyncSource, PgMetaEngine};
use crate::engine::{MetaError, MetaResult, PgSyncLifecycle};
use crate::shared_metadata::byos;
pub(super) use crate::shared_metadata::replication::coordinator::retained_lifecycle_due;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::{Duration, Instant};
use tracing::warn;

impl PgMetaEngine {
    pub(super) fn default_prepare_for_close_join_timeout() -> Duration {
        Self::env_duration_ms("STUDIOFS_PG_PREPARE_FOR_CLOSE_JOIN_TIMEOUT_MS", 2_000)
    }

    /// Run one interruptible startup catch-up session to the frozen target.
    pub(super) fn run_startup_catch_up_session(
        &self,
        source: MetadataSyncSource,
        shutdown: &AtomicBool,
    ) -> MetaResult<bool> {
        use crate::shared_metadata::replication::coordinator::{StartupReplay, run_startup_replay};
        let (result, remote_operation_recorded) = run_startup_replay(
            StartupReplay {
                replication_lock: &self.replication_lock,
                local_version: &self.local_version,
                caller_shutdown: shutdown,
                worker_shutdown: self.background_workers.poll_shutdown_ref(),
            },
            || self.ensure_remote_format_validated(),
            || self.current_pg_sync_lifecycle(),
            || self.frozen_sync_target_version(),
            |target| self.pull_foreign_events_locked_to_target(None, target, Some(shutdown)),
            || self.pull_snapshot_locked(super::StartupSnapshotImportMode::PreserveLocalState),
            || self.reset_startup_catch_up_after_stall(),
        );
        // Fresh-client completion reacquires replication_lock, so record the
        // aggregate session result only after the page-drain lock is released.
        self.record_metadata_sync_result(source, &result, remote_operation_recorded);
        result
    }

    /// Clear the stalled startup target and leave the engine degraded so a
    /// later poll can capture a fresh target and retry recovery.
    pub(super) fn reset_startup_catch_up_after_stall(&self) {
        self.metadata_startup_target_version
            .store(-1, Ordering::Release);
        self.transition_pg_sync_lifecycle(PgSyncLifecycle::Degraded);
    }

    pub(super) fn start_background_poll(
        engine: Weak<Self>,
        replication_interval: Option<Duration>,
        shutdown: Arc<AtomicBool>,
        wakeup: Arc<(Mutex<bool>, Condvar)>,
    ) -> MetaResult<std::thread::JoinHandle<()>> {
        std::thread::Builder::new()
            .name("pg-meta-poll".into())
            .spawn(move || {
                let _cancellation = super::runtime::WorkerRemoteCancellationScope::enter();
                let mut last_retained_sweep: Option<Instant> = None;
                let mut s3_refresh_failed = false;
                let mut poll_deadline = replication_interval.map(|interval| Instant::now() + interval);
                let mut heartbeat_deadline = Instant::now() + super::client_sessions::HEARTBEAT_INTERVAL;
                loop {
                    if shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    let (wakeup_lock, wakeup_cv) = &*wakeup;
                    let mut wakeup_guard = wakeup_lock
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    let deadline = poll_deadline.map_or(heartbeat_deadline, |poll| poll.min(heartbeat_deadline));
                    while !*wakeup_guard {
                        if shutdown.load(Ordering::Acquire) {
                            return;
                        }
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining == Duration::ZERO {
                            break;
                        }
                        let nap = remaining.min(Duration::from_millis(250));
                        let wait_result = wakeup_cv.wait_timeout(wakeup_guard, nap);
                        wakeup_guard = match wait_result {
                            Ok((guard, _)) => guard,
                            Err(poisoned) => poisoned.into_inner().0,
                        };
                    }
                    let poll_due = poll_deadline.is_some_and(|deadline| *wakeup_guard || Instant::now() >= deadline);
                    *wakeup_guard = false;
                    drop(wakeup_guard);
                    if shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    let Some(engine) = engine.upgrade() else {
                        break;
                    };
                    if Instant::now() >= heartbeat_deadline {
                        if replication_interval.is_some() && engine.remote_identity_validated.load(Ordering::Acquire) {
                            engine.heartbeat_client_session();
                        }
                        // The check handles confirmed denials and leaves inconclusive
                        // results for the next heartbeat.
                        let _ = engine.recheck_mount_access();
                        heartbeat_deadline = Instant::now() + super::client_sessions::HEARTBEAT_INTERVAL;
                    }
                    if !poll_due {
                        continue;
                    }
                    if let Err(error) = engine.prune_local_event_log_for_poll(&shutdown) {
                        warn!(
                            error = %error,
                            volume_id = engine.volume_id,
                            "local redb event-log pruning did not complete"
                        );
                    }
                    if let Err(error) = engine.flush_due_pending()
                        && !matches!(
                            &error,
                            MetaError::CatchUpCancelled | MetaError::WorkerShutdownCancelled
                        )
                    {
                        warn!(
                            error = %error,
                            volume_id = engine.volume_id,
                            "background metadata flush did not complete"
                        );
                    }
                    let local_version_before = engine.local_version.load(Ordering::Acquire);
                    let sync_result = if matches!(
                        engine.current_pg_sync_lifecycle(),
                        PgSyncLifecycle::CatchingUp | PgSyncLifecycle::Degraded
                    ) {
                        engine.run_startup_catch_up_session(
                            MetadataSyncSource::FallbackPoll,
                            &shutdown,
                        )
                    } else {
                        engine.sync_metadata_with_source(MetadataSyncSource::FallbackPoll)
                    };
                    if let Ok(initial_changed) = sync_result {
                        if engine.remote_identity_validated.load(Ordering::Acquire) {
                            engine.heartbeat_client_session();
                        }
                        match engine.refresh_shared_s3_format_info() {
                            Ok(()) => s3_refresh_failed = false,
                            Err(error) if !s3_refresh_failed => {
                                warn!(
                                    error = %error,
                                    volume_id = engine.volume_id,
                                    "shared S3 settings refresh deferred until a later metadata poll"
                                );
                                s3_refresh_failed = true;
                            }
                            Err(error) => {
                                tracing::debug!(
                                    error = %error,
                                    volume_id = engine.volume_id,
                                    "shared S3 settings refresh remains deferred"
                                );
                            }
                        }
                        if matches!(
                            engine.current_pg_sync_lifecycle(),
                            PgSyncLifecycle::TargetReached
                                | PgSyncLifecycle::AllocatorPending
                                | PgSyncLifecycle::Live
                        ) && let Err(error) =
                            engine.backfill_current_reference_ledger_if_needed()
                        {
                            warn!(
                                error = %error,
                                volume_id = engine.volume_id,
                                backend = ?engine.backend.backend_kind(),
                                "shared metadata snapshot reachability bootstrap did not complete"
                            );
                        }
                        let local_version_after = engine.local_version.load(Ordering::Acquire);
                        if initial_changed || local_version_after > local_version_before {
                            engine.metadata_invalidation_notify.notify_one();
                        }
                        if matches!(
                            engine.current_pg_sync_lifecycle(),
                            PgSyncLifecycle::Live | PgSyncLifecycle::TargetReached
                        ) && let Err(error) = engine.run_event_log_prune_once()
                        {
                            warn!(
                                error = %error,
                                volume_id = engine.volume_id,
                                backend = ?engine.backend.backend_kind(),
                                "shared metadata background event-log pruning did not complete"
                            );
                        }
                        // Expiry and purge settlement need write authority; read-only
                        // snapshot engines never run this loop.
                        if retained_lifecycle_due(
                            matches!(engine.current_pg_sync_lifecycle(), PgSyncLifecycle::Live),
                            last_retained_sweep,
                            Instant::now(),
                            super::retained::RETAINED_LIFECYCLE_INTERVAL,
                        ) {
                            last_retained_sweep = Some(Instant::now());
                            let now = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map_or(0, |elapsed| elapsed.as_secs());
                            if let Err(error) = engine.run_retained_lifecycle_once(now) {
                                warn!(
                                    error = %error,
                                    volume_id = engine.volume_id,
                                    "retained trash expiry or purge settlement deferred"
                                );
                            }
                        }
                    } else if let Err(error) = sync_result
                        && !matches!(
                            &error,
                            MetaError::CatchUpCancelled | MetaError::WorkerShutdownCancelled
                        )
                    {
                        warn!(
                            error = %error,
                            volume_id = engine.volume_id,
                            backend = ?engine.backend.backend_kind(),
                            "shared metadata background synchronization did not complete"
                        );
                    }
                    poll_deadline = replication_interval.map(|interval| Instant::now() + interval);
                }
            })
            .map_err(|error| {
                MetaError::Storage(format!("failed to spawn pg-meta-poll thread: {error}"))
            })
    }
}

// Called only from an internal worker with a separately protected reader.
// No production worker can supply this scope while ADR 0024 is closed.
impl PgMetaEngine {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "ADR 0024 blocks public activation")
    )]
    pub(crate) async fn refresh_attachment_peer(
        &self,
        source: MetadataSyncSource,
        permit: Option<&byos::Protection>,
        backend: &mut dyn byos::Backend,
    ) -> byos::Result<Option<byos::Image>> {
        let ctx = byos::RemoteCallContext::for_worker(
            self.command_timeout,
            self.background_workers.metadata_notify_cancel(),
        );
        byos::refresh_peer(permit, backend, &ctx, &self.local, || {
            let _scope = super::runtime::WorkerRemoteCancellationScope::enter();
            if matches!(
                self.current_pg_sync_lifecycle(),
                PgSyncLifecycle::CatchingUp | PgSyncLifecycle::Degraded
            ) {
                self.run_startup_catch_up_session(
                    source,
                    self.background_workers.poll_shutdown_ref(),
                )
            } else {
                self.sync_metadata_with_source(source)
            }
        })
        .await
    }
}
