use super::{MetadataSyncSource, PgBackgroundWorker, PgMetaEngine};
use crate::engine::{MetaError, MetaResult};
use crate::shared_metadata::coordination::notifications::{
    MetadataNotificationHooks, MetadataNotificationLoopConfig, NotificationBackoffPolicy,
    NotificationControl, run_metadata_notification_loop,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

struct PgMetadataNotificationHooks {
    engine: Weak<PgMetaEngine>,
}

impl MetadataNotificationHooks for PgMetadataNotificationHooks {
    fn is_alive(&self) -> bool {
        self.engine.upgrade().is_some()
    }

    fn on_access_denied(&self) {
        if let Some(engine) = self.engine.upgrade()
            && let Some(access) = &engine.mount_access
        {
            access.revoke();
        }
    }

    fn on_reconnect_attempt(&self) {
        if let Some(engine_arc) = self.engine.upgrade() {
            engine_arc
                .metadata_notify_reconnects
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_notification_received(&self) {
        if let Some(engine_arc) = self.engine.upgrade() {
            engine_arc
                .metadata_notify_received
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn reconcile_metadata(&self, from_notification: bool) -> Result<NotificationControl, ()> {
        let Some(engine_arc) = self.engine.upgrade() else {
            return Ok(NotificationControl::Stop);
        };
        let changed = engine_arc
            .sync_metadata_with_source(MetadataSyncSource::Notify)
            .map_err(|_| ())?;
        #[cfg(test)]
        if from_notification {
            engine_arc
                .metadata_notify_syncs_completed
                .fetch_add(1, Ordering::Release);
        }
        #[cfg(not(test))]
        let _ = from_notification;
        if changed {
            engine_arc.metadata_invalidation_notify.notify_one();
        }
        Ok(NotificationControl::Continue)
    }
}

impl PgMetaEngine {
    pub(super) fn ensure_metadata_notify_listener_started(&self) -> MetaResult<()> {
        if self
            .background_workers
            .has_handle(PgBackgroundWorker::MetadataNotify)
        {
            return Ok(());
        }

        let _start_guard = self.lock_worker_start_lock.lock().map_err(|_| {
            MetaError::Storage("pg background worker start state poisoned".to_string())
        })?;
        if self
            .background_workers
            .has_handle(PgBackgroundWorker::MetadataNotify)
        {
            return Ok(());
        }

        let engine = self.self_weak.get().cloned().ok_or_else(|| {
            MetaError::Storage("pg metadata notify bootstrap missing self weak ref".to_string())
        })?;

        let handle = Self::start_metadata_notify_listener(
            engine,
            self.background_workers.poll_shutdown(),
            self.background_workers.metadata_notify_cancel(),
        )?;
        self.background_workers
            .install_handle(PgBackgroundWorker::MetadataNotify, handle)
    }

    fn start_metadata_notify_listener(
        engine: Weak<Self>,
        shutdown: Arc<AtomicBool>,
        cancel: CancellationToken,
    ) -> MetaResult<std::thread::JoinHandle<()>> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| MetaError::Storage(format!("failed to build tokio runtime: {e}")))?;
        std::thread::Builder::new()
            .name("pg-meta-notify".into())
            .spawn(move || {
                let _cancellation = super::runtime::WorkerRemoteCancellationScope::enter();
                let Some(initial) = engine.upgrade() else {
                    return;
                };
                let adapter = initial.shared_adapter();
                let config = MetadataNotificationLoopConfig {
                    volume_id: initial.volume_id,
                    connect_timeout: initial.connect_timeout,
                    idle_poll_interval: Duration::from_millis(
                        Self::METADATA_NOTIFY_IDLE_POLL_INTERVAL_MS,
                    ),
                    backoff: NotificationBackoffPolicy {
                        min_delay: Duration::from_millis(
                            Self::METADATA_NOTIFY_RECONNECT_MIN_DELAY_MS,
                        ),
                        max_delay: Duration::from_millis(
                            Self::METADATA_NOTIFY_RECONNECT_MAX_DELAY_MS,
                        ),
                    },
                };
                // Drop the strong Arc immediately so the worker never keeps PgMetaEngine alive.
                drop(initial);

                let hooks = PgMetadataNotificationHooks { engine };
                rt.block_on(run_metadata_notification_loop(
                    adapter.as_ref(),
                    config,
                    shutdown.as_ref(),
                    &cancel,
                    &hooks,
                ));
            })
            .map_err(|e| MetaError::Storage(format!("failed to spawn pg-meta-notify thread: {e}")))
    }
}
