//! Thread-safe diagnostics for the Redis metadata engine (SFS-1043).
//!
//! The recorder holds monotonic counters and the last publish and replay-page
//! metrics. Diagnostics never gate a publish or replay, so a poisoned lock is
//! recovered instead of propagated.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Metrics for one `publish_event_batch` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisPublishMetrics {
    /// Batches reported by this call.
    pub batch_count: usize,
    /// Events reported by this call.
    pub event_count: usize,
    /// Raw payload bytes reported by this call.
    pub payload_bytes: usize,
    /// Exact RESP2 wire bytes reported by this call.
    pub wire_bytes: usize,
    /// Call duration in microseconds.
    pub duration_us: u64,
    /// Whether the server answered from an existing receipt.
    pub deduplicated: bool,
    /// Whether the ephemeral change notification failed.
    pub notify_failed: bool,
    /// Whether an unknown-outcome batch was reconciled before this publish.
    pub reconciled: bool,
    /// `WAITAOF` local-acknowledgement count.
    pub waitaof_numlocal: i64,
    /// First batch version in this call's range.
    pub first_batch_version: i64,
    /// Last batch version in this call's range.
    pub last_batch_version: i64,
}

/// Metrics for one paged replay read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisReplayPageMetrics {
    /// First batch version returned, if any.
    pub first_batch_version: Option<i64>,
    /// Last batch version returned, if any.
    pub last_batch_version: Option<i64>,
    /// Batches returned.
    pub batch_count: usize,
    /// Events returned.
    pub event_count: usize,
    /// Wire bytes predicted by `events:idx` before `XRANGE`.
    pub planned_wire_bytes: usize,
    /// Wire bytes actually received from the server.
    pub actual_response_bytes: usize,
    /// `XRANGE` calls issued for this page.
    pub xrange_chunks: usize,
    /// Whether more batches remain after this page.
    pub has_more: bool,
    /// Whether a single batch exceeded a page cap.
    pub oversized: bool,
    /// Page duration in microseconds.
    pub duration_us: u64,
}

/// Point-in-time copy of every counter and last-operation metric.
///
/// Counters are read individually, so a snapshot taken during concurrent
/// activity is not an atomic cross-field view.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RedisDiagnosticsSnapshot {
    /// Total `publish_event_batch` calls.
    pub publish_calls: u64,
    /// Total batches reported across publishes.
    pub published_batches: u64,
    /// Total events reported across publishes.
    pub published_events: u64,
    /// Total payload bytes reported across publishes.
    pub published_payload_bytes: u64,
    /// Total wire bytes reported across publishes.
    pub published_wire_bytes: u64,
    /// Publishes answered from an existing receipt.
    pub deduplicated_publishes: u64,
    /// Publishes whose notification failed.
    pub notify_failures: u64,
    /// Reconciliations started.
    pub reconciliations_attempted: u64,
    /// Reconciliations that found the batch already committed.
    pub reconciliations_recovered_committed: u64,
    /// Reconciliations that republished the batch.
    pub reconciliations_republished: u64,
    /// Publishes refused because the client slot was retired.
    pub slot_retired_errors: u64,
    /// Replay pages read.
    pub replay_pages: u64,
    /// Batches returned across replay pages.
    pub replayed_batches: u64,
    /// Events returned across replay pages.
    pub replayed_events: u64,
    /// Actual response bytes received across replay pages.
    pub replayed_wire_bytes: u64,
    /// Replay gaps detected.
    pub replay_gaps: u64,
    /// Times a client was required to rebootstrap.
    pub rebootstrap_required: u64,
    /// Pub/Sub change-notification subscriptions opened.
    pub subscriptions_opened: u64,
    /// Pub/Sub notifications received on a subscribed channel.
    pub notifications_received: u64,
    /// Received notifications whose payload did not decode (treated as broad hints).
    pub malformed_notifications: u64,
    /// Largest publish duration observed, in microseconds.
    pub max_publish_duration_us: u64,
    /// Largest replay page duration observed, in microseconds.
    pub max_replay_duration_us: u64,
    /// Metrics from the most recent publish.
    pub last_publish: Option<RedisPublishMetrics>,
    /// Metrics from the most recent replay page.
    pub last_replay_page: Option<RedisReplayPageMetrics>,
}

/// Thread-safe recorder for Redis engine diagnostics.
#[derive(Debug, Default)]
pub struct RedisDiagnosticsRecorder {
    publish_calls: AtomicU64,
    published_batches: AtomicU64,
    published_events: AtomicU64,
    published_payload_bytes: AtomicU64,
    published_wire_bytes: AtomicU64,
    deduplicated_publishes: AtomicU64,
    notify_failures: AtomicU64,
    reconciliations_attempted: AtomicU64,
    reconciliations_recovered_committed: AtomicU64,
    reconciliations_republished: AtomicU64,
    slot_retired_errors: AtomicU64,
    replay_pages: AtomicU64,
    replayed_batches: AtomicU64,
    replayed_events: AtomicU64,
    replayed_wire_bytes: AtomicU64,
    replay_gaps: AtomicU64,
    rebootstrap_required: AtomicU64,
    subscriptions_opened: AtomicU64,
    notifications_received: AtomicU64,
    malformed_notifications: AtomicU64,
    max_publish_duration_us: AtomicU64,
    max_replay_duration_us: AtomicU64,
    last_publish: Mutex<Option<RedisPublishMetrics>>,
    last_replay_page: Mutex<Option<RedisReplayPageMetrics>>,
}

fn usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn bump(counter: &AtomicU64, by: u64) {
    counter.fetch_add(by, Ordering::Relaxed);
}

fn lock_slot<T>(slot: &Mutex<T>) -> MutexGuard<'_, T> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

impl RedisDiagnosticsRecorder {
    /// Records one publish call. `deduplicated` and `notify_failed` each add one
    /// to their counters. `reconciled` is not counted here; use
    /// [`Self::record_reconcile_attempt`] and its siblings for that.
    pub fn record_publish(&self, metrics: RedisPublishMetrics) {
        bump(&self.publish_calls, 1);
        bump(&self.published_batches, usize_to_u64(metrics.batch_count));
        bump(&self.published_events, usize_to_u64(metrics.event_count));
        bump(
            &self.published_payload_bytes,
            usize_to_u64(metrics.payload_bytes),
        );
        bump(&self.published_wire_bytes, usize_to_u64(metrics.wire_bytes));
        if metrics.deduplicated {
            bump(&self.deduplicated_publishes, 1);
        }
        if metrics.notify_failed {
            bump(&self.notify_failures, 1);
        }
        self.max_publish_duration_us
            .fetch_max(metrics.duration_us, Ordering::Relaxed);
        *lock_slot(&self.last_publish) = Some(metrics);
    }

    /// Records one replay page. Totals add `actual_response_bytes`, not the
    /// planned size.
    pub fn record_replay_page(&self, metrics: RedisReplayPageMetrics) {
        bump(&self.replay_pages, 1);
        bump(&self.replayed_batches, usize_to_u64(metrics.batch_count));
        bump(&self.replayed_events, usize_to_u64(metrics.event_count));
        bump(
            &self.replayed_wire_bytes,
            usize_to_u64(metrics.actual_response_bytes),
        );
        self.max_replay_duration_us
            .fetch_max(metrics.duration_us, Ordering::Relaxed);
        *lock_slot(&self.last_replay_page) = Some(metrics);
    }

    /// Counts one reconciliation attempt.
    pub fn record_reconcile_attempt(&self) {
        bump(&self.reconciliations_attempted, 1);
    }

    /// Counts a reconciliation that found the batch already committed.
    pub fn record_reconcile_committed(&self) {
        bump(&self.reconciliations_recovered_committed, 1);
    }

    /// Counts a reconciliation that republished the batch.
    pub fn record_reconcile_republished(&self) {
        bump(&self.reconciliations_republished, 1);
    }

    /// Counts a publish refused because the client slot was retired.
    pub fn record_slot_retired(&self) {
        bump(&self.slot_retired_errors, 1);
    }

    /// Counts one detected replay gap.
    pub fn record_replay_gap(&self) {
        bump(&self.replay_gaps, 1);
    }

    /// Counts one required rebootstrap.
    pub fn record_rebootstrap_required(&self) {
        bump(&self.rebootstrap_required, 1);
    }

    /// Counts one opened change-notification subscription.
    pub fn record_subscription_opened(&self) {
        bump(&self.subscriptions_opened, 1);
    }

    /// Counts one notification received on a subscribed channel.
    pub fn record_notification_received(&self) {
        bump(&self.notifications_received, 1);
    }

    /// Counts one notification whose payload failed to decode.
    pub fn record_malformed_notification(&self) {
        bump(&self.malformed_notifications, 1);
    }

    /// Returns a copy of every counter and the last-operation metrics.
    #[must_use]
    pub fn snapshot(&self) -> RedisDiagnosticsSnapshot {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        RedisDiagnosticsSnapshot {
            publish_calls: load(&self.publish_calls),
            published_batches: load(&self.published_batches),
            published_events: load(&self.published_events),
            published_payload_bytes: load(&self.published_payload_bytes),
            published_wire_bytes: load(&self.published_wire_bytes),
            deduplicated_publishes: load(&self.deduplicated_publishes),
            notify_failures: load(&self.notify_failures),
            reconciliations_attempted: load(&self.reconciliations_attempted),
            reconciliations_recovered_committed: load(&self.reconciliations_recovered_committed),
            reconciliations_republished: load(&self.reconciliations_republished),
            slot_retired_errors: load(&self.slot_retired_errors),
            replay_pages: load(&self.replay_pages),
            replayed_batches: load(&self.replayed_batches),
            replayed_events: load(&self.replayed_events),
            replayed_wire_bytes: load(&self.replayed_wire_bytes),
            replay_gaps: load(&self.replay_gaps),
            rebootstrap_required: load(&self.rebootstrap_required),
            subscriptions_opened: load(&self.subscriptions_opened),
            notifications_received: load(&self.notifications_received),
            malformed_notifications: load(&self.malformed_notifications),
            max_publish_duration_us: load(&self.max_publish_duration_us),
            max_replay_duration_us: load(&self.max_replay_duration_us),
            last_publish: lock_slot(&self.last_publish).clone(),
            last_replay_page: lock_slot(&self.last_replay_page).clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn publish(batches: usize, events: usize, duration_us: u64) -> RedisPublishMetrics {
        RedisPublishMetrics {
            batch_count: batches,
            event_count: events,
            payload_bytes: events * 10,
            wire_bytes: events * 40,
            duration_us,
            deduplicated: false,
            notify_failed: false,
            reconciled: false,
            waitaof_numlocal: 1,
            first_batch_version: 1,
            last_batch_version: i64::try_from(batches).unwrap_or(i64::MAX),
        }
    }

    fn replay(batches: usize, events: usize, duration_us: u64) -> RedisReplayPageMetrics {
        RedisReplayPageMetrics {
            first_batch_version: Some(1),
            last_batch_version: Some(i64::try_from(batches).unwrap_or(i64::MAX)),
            batch_count: batches,
            event_count: events,
            planned_wire_bytes: 100,
            actual_response_bytes: 90,
            xrange_chunks: 1,
            has_more: false,
            oversized: false,
            duration_us,
        }
    }

    #[test]
    fn fresh_recorder_snapshot_is_default() {
        let recorder = RedisDiagnosticsRecorder::default();
        assert_eq!(recorder.snapshot(), RedisDiagnosticsSnapshot::default());
    }

    #[test]
    fn publish_totals_flags_and_maximum_duration_accumulate() {
        let recorder = RedisDiagnosticsRecorder::default();
        recorder.record_publish(publish(2, 5, 300));
        let mut dedup = publish(0, 0, 50);
        dedup.deduplicated = true;
        recorder.record_publish(dedup.clone());
        let mut notify = publish(1, 1, 100);
        notify.notify_failed = true;
        recorder.record_publish(notify.clone());

        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.publish_calls, 3);
        assert_eq!(snapshot.published_batches, 3);
        assert_eq!(snapshot.published_events, 6);
        assert_eq!(snapshot.published_payload_bytes, 60);
        assert_eq!(snapshot.published_wire_bytes, 240);
        assert_eq!(snapshot.deduplicated_publishes, 1);
        assert_eq!(snapshot.notify_failures, 1);
        assert_eq!(snapshot.max_publish_duration_us, 300);
        assert_eq!(snapshot.last_publish, Some(notify));
    }

    #[test]
    fn reconciled_flag_is_not_double_counted() {
        let recorder = RedisDiagnosticsRecorder::default();
        let mut metrics = publish(1, 1, 1);
        metrics.reconciled = true;
        recorder.record_publish(metrics);
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.reconciliations_attempted, 0);
        assert_eq!(snapshot.reconciliations_recovered_committed, 0);
        assert_eq!(snapshot.reconciliations_republished, 0);
    }

    #[test]
    fn replay_totals_use_actual_bytes_and_track_maximum_duration() {
        let recorder = RedisDiagnosticsRecorder::default();
        recorder.record_replay_page(replay(3, 9, 40));
        recorder.record_replay_page(replay(1, 1, 90));
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.replay_pages, 2);
        assert_eq!(snapshot.replayed_batches, 4);
        assert_eq!(snapshot.replayed_events, 10);
        assert_eq!(snapshot.replayed_wire_bytes, 180);
        assert_eq!(snapshot.max_replay_duration_us, 90);
        assert_eq!(snapshot.last_replay_page, Some(replay(1, 1, 90)));
    }

    #[test]
    fn event_counters_increment_independently() {
        let recorder = RedisDiagnosticsRecorder::default();
        recorder.record_reconcile_attempt();
        recorder.record_reconcile_attempt();
        recorder.record_reconcile_committed();
        recorder.record_reconcile_republished();
        recorder.record_slot_retired();
        recorder.record_replay_gap();
        recorder.record_rebootstrap_required();
        recorder.record_rebootstrap_required();
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.reconciliations_attempted, 2);
        assert_eq!(snapshot.reconciliations_recovered_committed, 1);
        assert_eq!(snapshot.reconciliations_republished, 1);
        assert_eq!(snapshot.slot_retired_errors, 1);
        assert_eq!(snapshot.replay_gaps, 1);
        assert_eq!(snapshot.rebootstrap_required, 2);
        assert_eq!(snapshot.publish_calls, 0);
        assert_eq!(snapshot.last_publish, None);
    }

    #[test]
    fn subscription_counters_increment_independently() {
        let recorder = RedisDiagnosticsRecorder::default();
        recorder.record_subscription_opened();
        recorder.record_notification_received();
        recorder.record_notification_received();
        recorder.record_malformed_notification();
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.subscriptions_opened, 1);
        assert_eq!(snapshot.notifications_received, 2);
        assert_eq!(snapshot.malformed_notifications, 1);
        assert_eq!(snapshot.publish_calls, 0);
        assert_eq!(snapshot.replay_pages, 0);
    }

    #[test]
    fn concurrent_recording_loses_no_counts() {
        let recorder = RedisDiagnosticsRecorder::default();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..100 {
                        recorder.record_publish(publish(1, 2, 7));
                        recorder.record_replay_page(replay(1, 1, 3));
                        recorder.record_reconcile_attempt();
                    }
                });
            }
        });
        let snapshot = recorder.snapshot();
        assert_eq!(snapshot.publish_calls, 800);
        assert_eq!(snapshot.published_events, 1600);
        assert_eq!(snapshot.replay_pages, 800);
        assert_eq!(snapshot.reconciliations_attempted, 800);
        assert_eq!(snapshot.max_publish_duration_us, 7);
    }

    #[test]
    fn poisoned_last_metrics_lock_is_recovered() {
        let recorder = RedisDiagnosticsRecorder::default();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = recorder.last_publish.lock();
            panic!("poison the slot");
        }));
        recorder.record_publish(publish(1, 1, 1));
        assert_eq!(recorder.snapshot().publish_calls, 1);
        assert!(recorder.snapshot().last_publish.is_some());
    }
}
