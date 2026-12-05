use super::{PgBackgroundWorker, PgMetaEngine};
use crate::engine::{MetaEngineCore, MetaError, MetaResult};
use crate::shared_metadata::coordination::notifications::{
    FileLockNotificationHooks, FileLockNotificationLoopConfig, NotificationBackoffPolicy,
    run_file_lock_notification_loop,
};
use crate::types::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

struct PgFileLockNotificationHooks {
    engine: Weak<PgMetaEngine>,
}

impl FileLockNotificationHooks for PgFileLockNotificationHooks {
    fn is_alive(&self) -> bool {
        self.engine.upgrade().is_some()
    }

    fn can_refresh(&self) -> bool {
        self.engine
            .upgrade()
            .is_some_and(|engine| engine.remote_identity_validated.load(Ordering::Acquire))
    }
}

impl PgMetaEngine {
    pub(super) fn ensure_lock_notify_listener_started(&self) -> MetaResult<()> {
        if !self.lock_workers_enabled || !self.remote_identity_validated.load(Ordering::Acquire) {
            return Ok(());
        }

        if self
            .background_workers
            .has_handle(PgBackgroundWorker::LockNotify)
        {
            return Ok(());
        }

        let _start_guard = self
            .lock_worker_start_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg lock worker start state poisoned".to_string()))?;
        if !self.remote_identity_validated.load(Ordering::Acquire)
            || self
                .background_workers
                .has_handle(PgBackgroundWorker::LockNotify)
        {
            return Ok(());
        }
        let engine = self.self_weak.get().cloned().ok_or_else(|| {
            MetaError::Storage("pg lock worker bootstrap missing self weak ref".to_string())
        })?;

        let handle = Self::start_lock_notify_listener(
            engine,
            self.background_workers.poll_shutdown(),
            self.background_workers.lock_notify_cancel(),
        )?;
        self.background_workers
            .install_handle(PgBackgroundWorker::LockNotify, handle)
    }

    pub(super) fn ensure_lock_renew_worker_started(&self) -> MetaResult<()> {
        if !self.lock_workers_enabled {
            return Ok(());
        }

        if self
            .background_workers
            .has_handle(PgBackgroundWorker::LockRenew)
        {
            return Ok(());
        }

        let _start_guard = self
            .lock_worker_start_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg lock worker start state poisoned".to_string()))?;
        if self
            .background_workers
            .has_handle(PgBackgroundWorker::LockRenew)
        {
            return Ok(());
        }
        let engine = self.self_weak.get().cloned().ok_or_else(|| {
            MetaError::Storage("pg lock worker bootstrap missing self weak ref".to_string())
        })?;

        let handle =
            Self::start_lock_renew_worker(engine, self.background_workers.poll_shutdown())?;
        self.background_workers
            .install_handle(PgBackgroundWorker::LockRenew, handle)
    }

    pub(super) fn ensure_lock_workers_started(&self) -> MetaResult<()> {
        self.ensure_lock_notify_listener_started()?;
        self.ensure_lock_renew_worker_started()
    }

    fn start_lock_notify_listener(
        engine: Weak<Self>,
        shutdown: Arc<AtomicBool>,
        cancel: CancellationToken,
    ) -> MetaResult<std::thread::JoinHandle<()>> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| MetaError::Storage(format!("failed to build tokio runtime: {e}")))?;
        std::thread::Builder::new()
            .name("pg-lock-notify".into())
            .spawn(move || {
                let Some(initial) = engine.upgrade() else {
                    return;
                };
                // Private single-connection pool: connections opened here are driven by this
                // thread's runtime, so they must never be returned to the shared command pool.
                let pool = match super::runtime::PgConnectionPool::new(
                    initial.command_pool.postgres_url().to_owned(),
                    initial.connect_timeout,
                    initial.command_timeout,
                    1,
                ) {
                    Ok(pool) => Arc::new(pool),
                    Err(_) => return,
                };
                let adapter = Arc::new(super::shared_adapter::PgSharedMetadataAdapter::new(
                    pool,
                    initial.command_timeout,
                ));
                let cache = Arc::clone(&initial.file_lock_coordinator);
                let config = FileLockNotificationLoopConfig {
                    volume_id: initial.volume_id,
                    connect_timeout: initial.connect_timeout,
                    read_timeout: initial.command_timeout,
                    idle_poll_interval: Duration::from_millis(
                        Self::LOCK_NOTIFY_IDLE_POLL_INTERVAL_MS,
                    ),
                    safety_refresh_interval: Self::default_lock_notify_safety_refresh_interval(),
                    backoff: NotificationBackoffPolicy::FILE_LOCK_DEFAULT,
                };
                // Drop the strong Arc immediately so the worker never keeps PgMetaEngine alive.
                drop(initial);

                let hooks = PgFileLockNotificationHooks { engine };
                rt.block_on(run_file_lock_notification_loop(
                    adapter.as_ref(),
                    adapter.as_ref(),
                    cache.cache(),
                    config,
                    shutdown.as_ref(),
                    &cancel,
                    &hooks,
                ));
            })
            .map_err(|e| MetaError::Storage(format!("failed to spawn pg-lock-notify thread: {e}")))
    }

    fn start_lock_renew_worker(
        engine: Weak<Self>,
        shutdown: Arc<AtomicBool>,
    ) -> MetaResult<std::thread::JoinHandle<()>> {
        std::thread::Builder::new()
            .name("pg-lock-renew".into())
            .spawn(move || {
                while !shutdown.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(50));
                    let Some(engine_arc) = engine.upgrade() else {
                        break;
                    };
                    let due = engine_arc
                        .file_lock_coordinator
                        .held()
                        .due_renewals(Instant::now());

                    for (ino, lease_ttl, _expected_generation) in due {
                        if shutdown.load(Ordering::Acquire) {
                            break;
                        }
                        let result = engine_arc.renew_file_lock_lease(ino, lease_ttl);
                        match result {
                            Ok(FileLockLeaseRenewOutcome::Renewed(_))
                            | Ok(FileLockLeaseRenewOutcome::Lost(_)) => {
                                // `renew_file_lock_lease` already updated `file_lock_coordinator`.
                            }
                            Err(_) => {
                                engine_arc.file_lock_coordinator.held().schedule_retry(
                                    ino,
                                    lease_ttl,
                                    Instant::now(),
                                );
                            }
                        }
                    }
                }
            })
            .map_err(|e| MetaError::Storage(format!("failed to spawn pg-lock-renew thread: {e}")))
    }
}
