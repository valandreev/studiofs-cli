//! Backend-neutral notification subscription, reconnect backoff, and
//! fallback-poll reconciliation drivers (SFS-1037).
//!
//! Notifications are strictly at-least-once hints; correctness never depends on
//! delivery. Every subscription performs a mandatory safety refresh on connect
//! and reconnect, and periodic polling reconciles any dropped notifications
//! (including `VolumeSettings`, file-lock releases, and `umeta` S3 credential
//! updates that emit no event).

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;

use crate::shared_metadata::error::{SharedMetadataError, SharedMetadataResult};
use crate::shared_metadata::ports::{SharedChangeNotificationPort, SharedFileLockPort};
use crate::shared_metadata::types::{
    ChangeNotificationKind, ChangeNotificationScope, RemoteCallContext,
};
use crate::types::Ino;

use super::file_locks::FileLockCache;

/// Exponential reconnect backoff policy for push change-notification streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NotificationBackoffPolicy {
    /// Initial delay after a failed connection or stream error.
    pub min_delay: Duration,
    /// Upper bound on reconnect delay.
    pub max_delay: Duration,
}

impl NotificationBackoffPolicy {
    /// Default file-lock notification reconnect backoff (fixed 250ms).
    pub(crate) const FILE_LOCK_DEFAULT: Self = Self {
        min_delay: Duration::from_millis(250),
        max_delay: Duration::from_millis(250),
    };

    /// Computes the next backoff delay after a failed attempt.
    #[must_use]
    pub(crate) fn next_delay(self, current: Duration) -> Duration {
        current
            .saturating_mul(2)
            .max(self.min_delay)
            .min(self.max_delay)
    }
}

/// Control decision returned by notification callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotificationControl {
    /// Keep running the notification loop.
    Continue,
    /// Owner dropped or requested immediate clean exit.
    Stop,
}

/// Configuration for [`run_metadata_notification_loop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MetadataNotificationLoopConfig {
    /// Volume to watch.
    pub volume_id: i64,
    /// Timeout for establishing the watch subscription.
    pub connect_timeout: Duration,
    /// Idle poll slice passed to `SharedChangeSubscription::next_notification`.
    pub idle_poll_interval: Duration,
    /// Reconnect backoff policy.
    pub backoff: NotificationBackoffPolicy,
}

/// Hooks invoked by [`run_metadata_notification_loop`] to reconcile state and
/// record diagnostics without coupling to any specific engine type.
pub(crate) trait MetadataNotificationHooks {
    /// Returns `false` if the owning engine has been dropped.
    fn is_alive(&self) -> bool;

    /// A controller rejected the notification account or subscription.
    fn on_access_denied(&self) {}

    /// Called before each reconnect attempt after the initial subscribe.
    fn on_reconnect_attempt(&self);

    /// Called when a `MetadataChanged` notification hint arrives.
    fn on_notification_received(&self);

    /// Reconciles local metadata against the shared backend (replaying events
    /// including `VolumeSettings` and waking VFS invalidation if changed).
    ///
    /// `from_notification` is `true` for a `MetadataChanged` hint and `false`
    /// for a post-connect / reconnect safety refresh.
    fn reconcile_metadata(&self, from_notification: bool) -> Result<NotificationControl, ()>;
}

/// Drives the backend-neutral metadata change-notification loop over
/// [`SharedChangeNotificationPort`].
///
/// Behavior:
/// 1. Opens a [`ChangeNotificationScope::Metadata`] subscription.
/// 2. Immediately runs `reconcile_metadata(false)` so notifications missed
///    before subscribe or during disconnect are never lost.
/// 3. For every `MetadataChanged` hint, records receipt and reconciles.
/// 4. For `Reconnected`, runs a mandatory safety refresh.
/// 5. On stream error, backs off exponentially and reconnects; on clean stream
///    end, resets backoff and reconnects unless cancelled/shutting down.
pub(crate) async fn run_metadata_notification_loop(
    port: &dyn SharedChangeNotificationPort,
    config: MetadataNotificationLoopConfig,
    shutdown: &AtomicBool,
    cancel: &CancellationToken,
    hooks: &dyn MetadataNotificationHooks,
) {
    let mut attempted_subscribe = false;
    let mut reconnect_delay = config.backoff.min_delay;

    while !shutdown.load(Ordering::Acquire) && !cancel.is_cancelled() {
        if !hooks.is_alive() {
            break;
        }
        if attempted_subscribe {
            hooks.on_reconnect_attempt();
        }
        attempted_subscribe = true;

        let session_result =
            run_metadata_subscription_session(port, config, shutdown, cancel, hooks).await;

        if shutdown.load(Ordering::Acquire) || cancel.is_cancelled() || !hooks.is_alive() {
            break;
        }

        match session_result {
            Ok(NotificationControl::Stop) => break,
            Ok(NotificationControl::Continue) => {
                reconnect_delay = config.backoff.min_delay;
            }
            Err(error) => {
                if matches!(error, SharedMetadataError::ControllerAccessDenied) {
                    hooks.on_access_denied();
                }
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(reconnect_delay) => {}
                }
                reconnect_delay = config.backoff.next_delay(reconnect_delay);
            }
        }
    }
}

async fn run_metadata_subscription_session(
    port: &dyn SharedChangeNotificationPort,
    config: MetadataNotificationLoopConfig,
    shutdown: &AtomicBool,
    cancel: &CancellationToken,
    hooks: &dyn MetadataNotificationHooks,
) -> SharedMetadataResult<NotificationControl> {
    let connect_ctx = RemoteCallContext::for_worker(config.connect_timeout, cancel.clone());
    let mut sub = port
        .subscribe(
            config.volume_id,
            ChangeNotificationScope::Metadata,
            &connect_ctx,
        )
        .await?;

    if !hooks.is_alive() {
        return Ok(NotificationControl::Stop);
    }

    // Mandatory post-connect safety refresh catches changes published before LISTEN/subscribe.
    match hooks.reconcile_metadata(false) {
        Ok(NotificationControl::Continue) => {}
        Ok(NotificationControl::Stop) => return Ok(NotificationControl::Stop),
        Err(()) => {
            return Err(SharedMetadataError::Unavailable {
                operation: "metadata_notify_reconcile",
                detail: crate::shared_metadata::RedactedBackendMessage::new(
                    "metadata reconciliation failed after subscribe",
                ),
            });
        }
    }

    while !shutdown.load(Ordering::Acquire) && !cancel.is_cancelled() {
        let poll_ctx = RemoteCallContext::for_worker(config.idle_poll_interval, cancel.clone());
        match sub.next_notification(&poll_ctx).await {
            Ok(notification) => {
                if notification.volume_id != config.volume_id {
                    continue;
                }
                if !hooks.is_alive() {
                    return Ok(NotificationControl::Stop);
                }
                match notification.kind {
                    ChangeNotificationKind::MetadataChanged { .. } => {
                        hooks.on_notification_received();
                        match hooks.reconcile_metadata(true) {
                            Ok(NotificationControl::Continue) => {}
                            Ok(NotificationControl::Stop) => {
                                return Ok(NotificationControl::Stop);
                            }
                            Err(()) => {
                                return Err(SharedMetadataError::Unavailable {
                                    operation: "metadata_notify_reconcile",
                                    detail: crate::shared_metadata::RedactedBackendMessage::new(
                                        "metadata reconciliation failed after notification",
                                    ),
                                });
                            }
                        }
                    }
                    ChangeNotificationKind::Reconnected => match hooks.reconcile_metadata(false) {
                        Ok(NotificationControl::Continue) => {}
                        Ok(NotificationControl::Stop) => {
                            return Ok(NotificationControl::Stop);
                        }
                        Err(()) => {
                            return Err(SharedMetadataError::Unavailable {
                                operation: "metadata_notify_reconcile",
                                detail: crate::shared_metadata::RedactedBackendMessage::new(
                                    "metadata reconciliation failed after reconnect",
                                ),
                            });
                        }
                    },
                    ChangeNotificationKind::FileLockChanged { .. } => {}
                }
            }
            Err(SharedMetadataError::DeadlineExceeded { .. }) => {
                if !hooks.is_alive() {
                    return Ok(NotificationControl::Stop);
                }
            }
            Err(SharedMetadataError::Cancelled { .. }) => {
                return Ok(NotificationControl::Stop);
            }
            Err(SharedMetadataError::NotFound { .. }) => {
                // Clean stream EOF: reconnect with reset backoff.
                return Ok(NotificationControl::Continue);
            }
            Err(err) => return Err(err),
        }
    }

    Ok(NotificationControl::Stop)
}

/// Configuration for [`run_file_lock_notification_loop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileLockNotificationLoopConfig {
    /// Volume to watch.
    pub volume_id: i64,
    /// Timeout for establishing the watch subscription.
    pub connect_timeout: Duration,
    /// Timeout for each authoritative file-lock refresh read.
    pub read_timeout: Duration,
    /// Idle poll slice passed to `SharedChangeSubscription::next_notification`.
    pub idle_poll_interval: Duration,
    /// Periodic fallback polling interval to reconcile cached locks even when notifications drop.
    pub safety_refresh_interval: Duration,
    /// Reconnect backoff policy.
    pub backoff: NotificationBackoffPolicy,
}

/// Hooks for checking liveness/readiness during [`run_file_lock_notification_loop`].
pub(crate) trait FileLockNotificationHooks {
    /// Returns `false` if the owning engine has been dropped.
    fn is_alive(&self) -> bool;

    /// Returns `true` when remote identity is validated and lock reads may run.
    fn can_refresh(&self) -> bool;
}

/// Drives the backend-neutral file-lock notification and safety-refresh loop
/// over [`SharedChangeNotificationPort`] and [`SharedFileLockPort`].
///
/// Notifications are treated purely as hints:
/// - `FileLockChanged { ino: Some(ino) }` refreshes `ino` from `lock_port`.
/// - `FileLockChanged { ino: None }` or `Reconnected` refreshes every cached inode.
/// - Every `safety_refresh_interval`, all cached inodes are polled even if no
///   notifications arrived, guaranteeing convergence after dropped hints.
pub(crate) async fn run_file_lock_notification_loop(
    notify_port: &dyn SharedChangeNotificationPort,
    lock_port: &dyn SharedFileLockPort,
    cache: &FileLockCache,
    config: FileLockNotificationLoopConfig,
    shutdown: &AtomicBool,
    cancel: &CancellationToken,
    hooks: &dyn FileLockNotificationHooks,
) {
    let mut reconnect_delay = config.backoff.min_delay;

    while !shutdown.load(Ordering::Acquire) && !cancel.is_cancelled() {
        if !hooks.is_alive() {
            break;
        }

        let session_result = run_file_lock_subscription_session(
            notify_port,
            lock_port,
            cache,
            config,
            shutdown,
            cancel,
            hooks,
        )
        .await;

        if shutdown.load(Ordering::Acquire) || cancel.is_cancelled() || !hooks.is_alive() {
            break;
        }

        match session_result {
            Ok(NotificationControl::Stop) => break,
            Ok(NotificationControl::Continue) => {
                reconnect_delay = config.backoff.min_delay;
            }
            Err(_) => {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => break,
                    () = tokio::time::sleep(reconnect_delay) => {}
                }
                reconnect_delay = config.backoff.next_delay(reconnect_delay);
            }
        }
    }
}

async fn run_file_lock_subscription_session(
    notify_port: &dyn SharedChangeNotificationPort,
    lock_port: &dyn SharedFileLockPort,
    cache: &FileLockCache,
    config: FileLockNotificationLoopConfig,
    shutdown: &AtomicBool,
    cancel: &CancellationToken,
    hooks: &dyn FileLockNotificationHooks,
) -> SharedMetadataResult<NotificationControl> {
    let connect_ctx = RemoteCallContext::for_worker(config.connect_timeout, cancel.clone());
    let mut sub = notify_port
        .subscribe(
            config.volume_id,
            ChangeNotificationScope::FileLocks,
            &connect_ctx,
        )
        .await?;

    if !hooks.is_alive() {
        return Ok(NotificationControl::Stop);
    }

    // Direct lease reads can fill the cache before the first subscribe, so every
    // (re)subscribe reconciles it; an empty cache makes this a no-op.
    if hooks.can_refresh() {
        refresh_cached_inodes(lock_port, cache, config, cancel, hooks).await?;
    }

    let mut next_safety_refresh = Instant::now() + config.safety_refresh_interval;
    while !shutdown.load(Ordering::Acquire) && !cancel.is_cancelled() {
        let poll_ctx = RemoteCallContext::for_worker(config.idle_poll_interval, cancel.clone());
        match sub.next_notification(&poll_ctx).await {
            Ok(notification) => {
                if notification.volume_id != config.volume_id {
                    continue;
                }
                if !hooks.is_alive() {
                    return Ok(NotificationControl::Stop);
                }
                if !hooks.can_refresh() {
                    continue;
                }
                match notification.kind {
                    ChangeNotificationKind::FileLockChanged { ino: Some(ino) } => {
                        refresh_one_inode(lock_port, cache, config, ino, cancel).await?;
                        // A steady stream of targeted hints must not starve the safety sweep.
                        if Instant::now() >= next_safety_refresh {
                            refresh_cached_inodes(lock_port, cache, config, cancel, hooks).await?;
                            next_safety_refresh = Instant::now() + config.safety_refresh_interval;
                        }
                    }
                    ChangeNotificationKind::FileLockChanged { ino: None }
                    | ChangeNotificationKind::Reconnected => {
                        refresh_cached_inodes(lock_port, cache, config, cancel, hooks).await?;
                        next_safety_refresh = Instant::now() + config.safety_refresh_interval;
                    }
                    ChangeNotificationKind::MetadataChanged { .. } => {}
                }
            }
            Err(SharedMetadataError::DeadlineExceeded { .. }) => {
                if !hooks.is_alive() {
                    return Ok(NotificationControl::Stop);
                }
                if Instant::now() >= next_safety_refresh {
                    if hooks.can_refresh() {
                        refresh_cached_inodes(lock_port, cache, config, cancel, hooks).await?;
                    }
                    next_safety_refresh = Instant::now() + config.safety_refresh_interval;
                }
            }
            Err(SharedMetadataError::Cancelled { .. }) => {
                return Ok(NotificationControl::Stop);
            }
            Err(SharedMetadataError::NotFound { .. }) => {
                return Ok(NotificationControl::Continue);
            }
            Err(err) => return Err(err),
        }
    }

    Ok(NotificationControl::Stop)
}

async fn refresh_one_inode(
    lock_port: &dyn SharedFileLockPort,
    cache: &FileLockCache,
    config: FileLockNotificationLoopConfig,
    ino: Ino,
    cancel: &CancellationToken,
) -> SharedMetadataResult<()> {
    let ctx = RemoteCallContext::for_worker(config.read_timeout, cancel.clone());
    let snapshot = lock_port
        .read_file_lock(config.volume_id, ino, &ctx)
        .await?;
    cache.upsert(ino, snapshot);
    Ok(())
}

async fn refresh_cached_inodes(
    lock_port: &dyn SharedFileLockPort,
    cache: &FileLockCache,
    config: FileLockNotificationLoopConfig,
    cancel: &CancellationToken,
    hooks: &dyn FileLockNotificationHooks,
) -> SharedMetadataResult<()> {
    for ino in cache.cached_inodes() {
        if !hooks.is_alive() || cancel.is_cancelled() {
            return Ok(());
        }
        refresh_one_inode(lock_port, cache, config, ino, cancel).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn notification_backoff_doubles_and_caps() {
        let policy = NotificationBackoffPolicy {
            min_delay: Duration::from_millis(250),
            max_delay: Duration::from_millis(5_000),
        };
        let d1 = policy.next_delay(policy.min_delay);
        assert_eq!(d1, Duration::from_millis(500));
        let d2 = policy.next_delay(d1);
        assert_eq!(d2, Duration::from_millis(1_000));
        let capped = policy.next_delay(Duration::from_secs(10));
        assert_eq!(capped, policy.max_delay);
    }
}
