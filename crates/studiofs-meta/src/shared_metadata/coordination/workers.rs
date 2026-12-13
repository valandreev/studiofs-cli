//! Backend-neutral owned background worker lifecycle registry (SFS-1037).
//!
//! Manages cancellation signals, wakeup condvars, idempotent thread handle
//! installation, bounded shutdown joining, and `Drop` reaping for shared
//! metadata background workers (poll, checkpoint, metadata-notify, lock-notify,
//! and lock-renew) without any backend transport dependency.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::engine::{MetaError, MetaResult};

/// Identifies a managed shared-metadata background worker thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum BackgroundWorkerKind {
    /// Periodic fallback poll, session heartbeat, and S3 settings refresh worker.
    Poll,
    /// Serving checkpoint generation and event-log pruning worker.
    Checkpoint,
    /// Push metadata change-notification listener.
    MetadataNotify,
    /// Push file-lock change-notification listener and safety-refresh worker.
    LockNotify,
    /// Periodic held file-lock lease renewal worker.
    LockRenew,
}

impl BackgroundWorkerKind {
    /// Human-readable label used in diagnostics and timeout messages.
    #[must_use]
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::Poll => "poll",
            Self::Checkpoint => "checkpoint",
            Self::MetadataNotify => "metadata-notify",
            Self::LockNotify => "notify",
            Self::LockRenew => "renew",
        }
    }
}

pub(crate) struct BackgroundWorkerState {
    pub(crate) poll_handle: Option<std::thread::JoinHandle<()>>,
    pub(crate) checkpoint_handle: Option<std::thread::JoinHandle<()>>,
    pub(crate) metadata_notify_handle: Option<std::thread::JoinHandle<()>>,
    pub(crate) lock_notify_handle: Option<std::thread::JoinHandle<()>>,
    pub(crate) lock_renew_handle: Option<std::thread::JoinHandle<()>>,
    pub(crate) shutdown_complete: bool,
    pub(crate) shutdown_in_progress: bool,
    pub(crate) shutdown_error: Option<MetaError>,
}

/// Owns background worker cancellation tokens, wakeups, and thread join handles.
pub(crate) struct BackgroundWorkerRegistry {
    poll_shutdown: Arc<AtomicBool>,
    pub(crate) poll_wakeup: Arc<(Mutex<bool>, Condvar)>,
    checkpoint_wakeup: Arc<(Mutex<bool>, Condvar)>,
    lock_renew_wakeup: Arc<(Mutex<()>, Condvar)>,
    lock_notify_cancel: CancellationToken,
    metadata_notify_cancel: CancellationToken,
    pub(crate) state: Mutex<BackgroundWorkerState>,
    state_changed: Condvar,
}

impl Default for BackgroundWorkerRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl BackgroundWorkerRegistry {
    /// Creates a fresh registry with no running workers.
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            poll_shutdown: Arc::new(AtomicBool::new(false)),
            poll_wakeup: Arc::new((Mutex::new(false), Condvar::new())),
            checkpoint_wakeup: Arc::new((Mutex::new(false), Condvar::new())),
            lock_renew_wakeup: Arc::new((Mutex::new(()), Condvar::new())),
            lock_notify_cancel: CancellationToken::new(),
            metadata_notify_cancel: CancellationToken::new(),
            state: Mutex::new(BackgroundWorkerState {
                poll_handle: None,
                checkpoint_handle: None,
                metadata_notify_handle: None,
                lock_notify_handle: None,
                lock_renew_handle: None,
                shutdown_complete: false,
                shutdown_in_progress: false,
                shutdown_error: None,
            }),
            state_changed: Condvar::new(),
        }
    }

    /// Returns a cloned handle to the cooperative shutdown flag.
    #[must_use]
    pub(crate) fn poll_shutdown(&self) -> Arc<AtomicBool> {
        self.poll_shutdown.clone()
    }

    /// Returns a shared reference to the cooperative shutdown flag.
    #[must_use]
    pub(crate) fn poll_shutdown_ref(&self) -> &AtomicBool {
        self.poll_shutdown.as_ref()
    }

    /// Returns the poll worker wakeup pair.
    #[must_use]
    pub(crate) fn poll_wakeup(&self) -> Arc<(Mutex<bool>, Condvar)> {
        self.poll_wakeup.clone()
    }

    /// Returns the checkpoint worker wakeup pair.
    #[must_use]
    pub(crate) fn checkpoint_wakeup(&self) -> Arc<(Mutex<bool>, Condvar)> {
        self.checkpoint_wakeup.clone()
    }

    pub(crate) fn lock_renew_wakeup(&self) -> Arc<(Mutex<()>, Condvar)> {
        self.lock_renew_wakeup.clone()
    }

    /// Returns the file-lock notification listener's cancellation token.
    #[must_use]
    pub(crate) fn lock_notify_cancel(&self) -> CancellationToken {
        self.lock_notify_cancel.clone()
    }

    /// Returns the metadata notification listener's cancellation token.
    #[must_use]
    pub(crate) fn metadata_notify_cancel(&self) -> CancellationToken {
        self.metadata_notify_cancel.clone()
    }

    /// Returns `true` if a handle is currently installed for `worker`.
    #[must_use]
    pub(crate) fn has_handle(&self, worker: BackgroundWorkerKind) -> bool {
        self.state
            .lock()
            .map(|state| worker_slot(&state, worker).is_some())
            .unwrap_or(false)
    }

    /// Returns `(installed, finished)` for `worker` (test helper).
    #[cfg(test)]
    #[must_use]
    pub(crate) fn handle_status(&self, worker: BackgroundWorkerKind) -> (bool, bool) {
        self.state
            .lock()
            .ok()
            .and_then(|state| {
                worker_slot(&state, worker).map(|handle| (true, handle.is_finished()))
            })
            .unwrap_or((false, false))
    }

    /// Installs a spawned worker thread handle unless shutdown has begun or the
    /// slot is already occupied.
    pub(crate) fn install_handle(
        &self,
        worker: BackgroundWorkerKind,
        handle: std::thread::JoinHandle<()>,
    ) -> MetaResult<()> {
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(_) => {
                self.signal_stop();
                reap_worker_handles(vec![(worker, handle)]);
                return Err(MetaError::Storage(
                    "shared metadata background worker state poisoned".to_string(),
                ));
            }
        };
        if state.shutdown_complete
            || state.shutdown_in_progress
            || self.poll_shutdown_ref().load(Ordering::Acquire)
        {
            self.signal_stop();
            if !state.shutdown_complete
                && !state.shutdown_in_progress
                && worker_slot(&state, worker).is_none()
            {
                // Startup can finish after close times out on its start lock.
                // Retain that handle so a retry must join it before succeeding.
                *worker_slot_mut(&mut state, worker) = Some(handle);
            } else {
                drop(state);
                reap_worker_handles(vec![(worker, handle)]);
            }
            return Err(MetaError::Storage(
                "shared metadata background workers are closing or already shut down".to_string(),
            ));
        }
        let slot = worker_slot_mut(&mut state, worker);
        if slot.is_some() {
            self.signal_stop();
            drop(state);
            reap_worker_handles(vec![(worker, handle)]);
            return Err(MetaError::Storage(format!(
                "shared metadata background worker handle already installed: {}",
                worker.label()
            )));
        }
        *slot = Some(handle);
        Ok(())
    }

    /// Wakes the periodic poll worker.
    pub(crate) fn signal_poll_wakeup(&self) {
        let (wakeup_lock, wakeup_cv) = &*self.poll_wakeup;
        let mut wakeup_guard = wakeup_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *wakeup_guard = true;
        wakeup_cv.notify_one();
    }

    /// Wakes the checkpoint worker.
    pub(crate) fn signal_checkpoint_wakeup(&self) {
        let (wakeup_lock, wakeup_cv) = &*self.checkpoint_wakeup;
        let mut wakeup_guard = wakeup_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *wakeup_guard = true;
        wakeup_cv.notify_one();
    }

    /// Cancels all listeners, sets the shutdown flag, and wakes sleeping workers.
    pub(crate) fn signal_stop(&self) {
        self.lock_notify_cancel.cancel();
        self.metadata_notify_cancel.cancel();
        self.poll_shutdown.store(true, Ordering::Release);
        self.signal_poll_wakeup();
        self.signal_checkpoint_wakeup();
        // Order notification after the renewal worker's shutdown predicate check.
        let (lock, wakeup) = &*self.lock_renew_wakeup;
        let _guard = lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        wakeup.notify_all();
    }

    /// Stops and joins every installed worker thread within `timeout`.
    ///
    /// Any thread that does not exit before `timeout` remains owned by the
    /// registry so a subsequent retry or `Drop` can join it cleanly.
    pub(crate) fn shutdown(&self, timeout: Duration) -> MetaResult<()> {
        let deadline = Instant::now() + timeout;
        let handles = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            while state.shutdown_in_progress {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(MetaError::Timeout(
                        "shared metadata background worker shutdown is still in progress; worker handles remain owned and metadata storage stays open".to_string(),
                    ));
                }
                let (next_state, _) = self
                    .state_changed
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state = next_state;
            }
            if state.shutdown_complete {
                return match &state.shutdown_error {
                    Some(error) => Err(error.clone()),
                    None => Ok(()),
                };
            }

            self.signal_stop();
            state.shutdown_in_progress = true;
            take_all_handles(&mut state)
        };

        let mut join_error = None;
        let mut timeout_error = None;
        for (worker, handle) in handles {
            match join_worker_until(handle, deadline, worker) {
                WorkerJoinResult::Joined(result) => {
                    if let Err(error) = result {
                        join_error.get_or_insert(error);
                    }
                }
                WorkerJoinResult::TimedOut(handle, error) => {
                    timeout_error.get_or_insert(error);
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    debug_assert!(worker_slot(&state, worker).is_none());
                    *worker_slot_mut(&mut state, worker) = Some(handle);
                }
            }
        }

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.shutdown_in_progress = false;
        state.shutdown_complete = !has_handles(&state);
        if let Some(error) = join_error {
            state.shutdown_error.get_or_insert(error);
        }
        self.state_changed.notify_all();
        if let Some(error) = timeout_error {
            Err(error)
        } else if let Some(error) = &state.shutdown_error {
            Err(error.clone())
        } else {
            Ok(())
        }
    }
}

impl Drop for BackgroundWorkerRegistry {
    fn drop(&mut self) {
        self.signal_stop();
        let handles = match self.state.get_mut() {
            Ok(state) => take_all_handles(state),
            Err(poisoned) => take_all_handles(poisoned.into_inner()),
        };
        if !handles.is_empty() {
            reap_worker_handles(handles);
        }
    }
}

fn worker_slot(
    state: &BackgroundWorkerState,
    worker: BackgroundWorkerKind,
) -> Option<&std::thread::JoinHandle<()>> {
    match worker {
        BackgroundWorkerKind::Poll => state.poll_handle.as_ref(),
        BackgroundWorkerKind::Checkpoint => state.checkpoint_handle.as_ref(),
        BackgroundWorkerKind::MetadataNotify => state.metadata_notify_handle.as_ref(),
        BackgroundWorkerKind::LockNotify => state.lock_notify_handle.as_ref(),
        BackgroundWorkerKind::LockRenew => state.lock_renew_handle.as_ref(),
    }
}

fn worker_slot_mut(
    state: &mut BackgroundWorkerState,
    worker: BackgroundWorkerKind,
) -> &mut Option<std::thread::JoinHandle<()>> {
    match worker {
        BackgroundWorkerKind::Poll => &mut state.poll_handle,
        BackgroundWorkerKind::Checkpoint => &mut state.checkpoint_handle,
        BackgroundWorkerKind::MetadataNotify => &mut state.metadata_notify_handle,
        BackgroundWorkerKind::LockNotify => &mut state.lock_notify_handle,
        BackgroundWorkerKind::LockRenew => &mut state.lock_renew_handle,
    }
}

enum WorkerJoinResult {
    Joined(MetaResult<()>),
    TimedOut(std::thread::JoinHandle<()>, MetaError),
}

fn join_worker_until(
    handle: std::thread::JoinHandle<()>,
    deadline: Instant,
    worker: BackgroundWorkerKind,
) -> WorkerJoinResult {
    while !handle.is_finished() {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            let worker_label = worker.label();
            warn!(
                worker = worker_label,
                "shared metadata background thread did not stop before shutdown join timeout"
            );
            return WorkerJoinResult::TimedOut(
                handle,
                MetaError::Timeout(format!(
                    "shared metadata {worker_label} background thread did not stop before shutdown join timeout; its handle remains owned and metadata storage stays open"
                )),
            );
        }
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }

    WorkerJoinResult::Joined(join_worker(handle, worker.label()))
}

fn has_handles(state: &BackgroundWorkerState) -> bool {
    state.poll_handle.is_some()
        || state.checkpoint_handle.is_some()
        || state.metadata_notify_handle.is_some()
        || state.lock_notify_handle.is_some()
        || state.lock_renew_handle.is_some()
}

fn take_all_handles(
    state: &mut BackgroundWorkerState,
) -> Vec<(BackgroundWorkerKind, std::thread::JoinHandle<()>)> {
    [
        (BackgroundWorkerKind::Poll, state.poll_handle.take()),
        (
            BackgroundWorkerKind::Checkpoint,
            state.checkpoint_handle.take(),
        ),
        (
            BackgroundWorkerKind::MetadataNotify,
            state.metadata_notify_handle.take(),
        ),
        (
            BackgroundWorkerKind::LockNotify,
            state.lock_notify_handle.take(),
        ),
        (
            BackgroundWorkerKind::LockRenew,
            state.lock_renew_handle.take(),
        ),
    ]
    .into_iter()
    .filter_map(|(worker, handle)| handle.map(|handle| (worker, handle)))
    .collect()
}

fn reap_worker_handles(handles: Vec<(BackgroundWorkerKind, std::thread::JoinHandle<()>)>) {
    let payload = Arc::new(Mutex::new(Some(handles)));
    let reaper_payload = payload.clone();
    match std::thread::Builder::new()
        .name("shared-worker-reaper".into())
        .spawn(move || {
            let handles = reaper_payload
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .unwrap_or_default();
            for (worker, handle) in handles {
                let _ = join_worker(handle, worker.label());
            }
        }) {
        Ok(_) => {}
        Err(error) => {
            warn!(
                %error,
                "could not start shared worker cleanup thread; retaining worker handles for process lifetime"
            );
            let handles = payload
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .unwrap_or_default();
            let _ = Box::leak(Box::new(handles));
        }
    }
}

fn join_worker(handle: std::thread::JoinHandle<()>, worker: &str) -> MetaResult<()> {
    handle.join().map_err(|_| {
        warn!(
            worker,
            "shared metadata background thread panicked during shutdown join"
        );
        MetaError::Storage(format!(
            "shared metadata {worker} background thread panicked during shutdown join"
        ))
    })
}
