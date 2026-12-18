//! Per-direction token-bucket bandwidth throttle for payload object transfers.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use std::collections::VecDeque;
use std::sync::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Upload/download bandwidth limiter shared by all payload transfers of a mount.
#[derive(Default)]
pub struct PayloadThrottle {
    upload: Direction,
    download: Direction,
    cancelled: AtomicBool,
    cancellation_changed: Notify,
}

impl PayloadThrottle {
    /// Create a throttle with the given limits in Mbit/s; `0` means unlimited.
    pub fn new(upload_mbps: u64, download_mbps: u64) -> Self {
        let throttle = Self::default();
        throttle.set_limits(Some(upload_mbps), Some(download_mbps));
        throttle
    }

    /// Update only the provided directions, so partial updates never overwrite each other.
    pub fn set_limits(&self, upload_mbps: Option<u64>, download_mbps: Option<u64>) {
        if let Some(mbps) = upload_mbps {
            self.upload.set_limit(mbps);
        }
        if let Some(mbps) = download_mbps {
            self.download.set_limit(mbps);
        }
    }

    /// Cancel the throttle and wake every waiter; pending and later acquires return `false`.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.cancellation_changed.notify_waiters();
        self.upload.changed.notify_waiters();
        self.download.changed.notify_waiters();
    }

    /// Current `(upload, download)` limits in Mbit/s.
    pub fn limits(&self) -> (u64, u64) {
        (self.upload.limit(), self.download.limit())
    }

    /// Cumulative `(upload, download)` time spent waiting for budget, in nanoseconds.
    pub fn wait_nanos(&self) -> (u64, u64) {
        (self.upload.wait_nanos(), self.download.wait_nanos())
    }

    /// Wait for upload budget for `bytes`; returns `false` if the throttle was cancelled.
    pub async fn acquire_upload(&self, bytes: usize) -> bool {
        self.upload
            .acquire(bytes as u64, false, Charge::Reservation, self)
            .await
    }

    /// Wait for download budget for `bytes`, with `foreground` reads served first;
    /// returns `false` if the throttle was cancelled.
    pub async fn acquire_download(&self, bytes: usize, foreground: bool) -> bool {
        self.download
            .acquire(bytes as u64, foreground, Charge::Reservation, self)
            .await
    }

    /// Completed GETs cannot be refunded if the caller drops its wait.
    pub(crate) async fn settle_download(&self, bytes: u64, foreground: bool) -> bool {
        self.download
            .acquire(bytes, foreground, Charge::Completed, self)
            .await
    }

    pub(crate) fn retain_download(&self, bytes: u64, foreground: bool) {
        let mut queue = self
            .download
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.credit_front();
        if queue.limit_mbps != 0 {
            let index = queue.insertion_index(foreground);
            queue.retain_at(index, foreground, bytes as f64);
        }
        drop(queue);
        self.download.changed.notify_waiters();
    }
}

enum Charge {
    Reservation,
    Completed,
}

#[derive(Default)]
struct Direction {
    wait_nanos: AtomicU64,
    state: Mutex<Queue>,
    changed: Notify,
}

#[derive(Default)]
struct Queue {
    limit_mbps: u64,
    // Abandoned completed traffic drains even while idle. Only the live
    // head needs a timer, regardless of the number of cancelled callers.
    foreground_unpaid: f64,
    background_unpaid: f64,
    next_id: u64,
    waiters: VecDeque<Waiter>,
    last_update: Option<Instant>,
}

struct Waiter {
    id: u64,
    foreground: bool,
    remaining: f64,
    // Coalesce abandoned charges between live tickets without a task or
    // queue entry per cancellation. Only higher priority traffic may skip this debt.
    unpaid_after: f64,
}

impl Queue {
    fn insertion_index(&self, foreground: bool) -> usize {
        if foreground {
            self.waiters.partition_point(|waiter| waiter.foreground)
        } else {
            self.waiters.len()
        }
    }

    // Keep debt after its same-class predecessor, or at the head of its
    // class even when no live waiter remains.
    fn retain_at(&mut self, index: usize, foreground: bool, bytes: f64) {
        if index > 0 && self.waiters[index - 1].foreground == foreground {
            self.waiters[index - 1].unpaid_after += bytes;
        } else if foreground {
            self.foreground_unpaid += bytes;
        } else {
            self.background_unpaid += bytes;
        }
    }

    fn unpaid_before(&self, foreground: bool) -> f64 {
        if foreground {
            self.foreground_unpaid
        } else {
            self.foreground_unpaid + self.background_unpaid
        }
    }

    // Settle at the actual handoff, even if the preempted task is polled much later.
    fn credit_front(&mut self) {
        let now = Instant::now();
        if let Some(last) = self.last_update.replace(now) {
            let elapsed = now.duration_since(last).as_secs_f64();
            let credit = elapsed * self.limit_mbps as f64 * 125_000.0;
            let mut available = (credit - self.foreground_unpaid).max(0.0);
            self.foreground_unpaid = (self.foreground_unpaid - credit).max(0.0);
            if self.waiters.front().is_none_or(|w| !w.foreground) {
                let paid = available.min(self.background_unpaid);
                self.background_unpaid -= paid;
                available -= paid;
            }
            if let Some(front) = self.waiters.front_mut() {
                front.remaining = (front.remaining - available).max(0.0);
            }
        }
    }
}

impl Direction {
    fn limit(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .limit_mbps
    }

    fn wait_nanos(&self) -> u64 {
        self.wait_nanos.load(Ordering::Relaxed)
    }

    fn set_limit(&self, mbps: u64) {
        let mut queue = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.credit_front();
        queue.limit_mbps = mbps;
        if mbps == 0 {
            queue.foreground_unpaid = 0.0;
            queue.background_unpaid = 0.0;
            for waiter in &mut queue.waiters {
                waiter.unpaid_after = 0.0;
                waiter.remaining = 0.0;
            }
        }
        drop(queue);
        self.changed.notify_waiters();
    }

    async fn acquire(
        &self,
        bytes: u64,
        foreground: bool,
        charge: Charge,
        throttle: &PayloadThrottle,
    ) -> bool {
        if throttle.cancelled.load(Ordering::Acquire) {
            return false;
        }
        // Unlimited mode never waits.
        if bytes == 0 || self.limit() == 0 {
            return true;
        }
        let started = Instant::now();
        let ticket_id = {
            let mut queue = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            queue.next_id = queue.next_id.wrapping_add(1);
            let id = queue.next_id;
            queue.credit_front();
            let waiter = Waiter {
                id,
                foreground,
                remaining: bytes as f64,
                unpaid_after: 0.0,
            };
            let index = queue.insertion_index(foreground);
            queue.waiters.insert(index, waiter);
            id
        };
        if foreground {
            // Wake queued waiters after the guard is released so they re-check their position.
            self.changed.notify_waiters();
        }
        let ticket = WaitTicket {
            direction: self,
            id: ticket_id,
            charge,
        };

        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let cancelled_signal = throttle.cancellation_changed.notified();
            tokio::pin!(cancelled_signal);
            cancelled_signal.as_mut().enable();
            if throttle.cancelled.load(Ordering::Acquire) {
                return false;
            }
            let (rate, remaining) = {
                let mut queue = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                queue.credit_front();
                (
                    queue.limit_mbps,
                    queue
                        .waiters
                        .front()
                        .filter(|waiter| waiter.id == ticket_id)
                        .map(|waiter| queue.unpaid_before(waiter.foreground) + waiter.remaining),
                )
            };
            if rate == 0 {
                if throttle.cancelled.load(Ordering::Acquire) {
                    return false;
                }
                drop(ticket);
                self.record_wait(started);
                return true;
            }
            let Some(remaining) = remaining else {
                tokio::select! {
                    _ = &mut changed => continue,
                    _ = &mut cancelled_signal => return false,
                }
            };
            // Sub-byte remainders would round to a zero sleep and spin.
            if remaining < 1.0 {
                self.record_wait(started);
                return true;
            }
            let wait = Duration::from_secs_f64(remaining / (rate as f64 * 125_000.0));
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = &mut changed => {}
                _ = &mut cancelled_signal => return false,
            }
        }
    }

    fn record_wait(&self, started: Instant) {
        self.wait_nanos.fetch_add(
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }
}

struct WaitTicket<'a> {
    direction: &'a Direction,
    charge: Charge,
    id: u64,
}

impl WaitTicket<'_> {
    fn remove(&mut self) {
        let mut queue = self
            .direction
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.credit_front();
        if let Some(index) = queue.waiters.iter().position(|waiter| waiter.id == self.id)
            && let Some(waiter) = queue.waiters.remove(index)
            && queue.limit_mbps != 0
        {
            let mut unpaid = waiter.unpaid_after;
            if matches!(self.charge, Charge::Completed) && waiter.remaining >= 1.0 {
                unpaid += waiter.remaining;
            }
            queue.retain_at(index, waiter.foreground, unpaid);
        }
        drop(queue);
        self.direction.changed.notify_waiters();
    }
}

impl Drop for WaitTicket<'_> {
    fn drop(&mut self) {
        self.remove();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test(start_paused = true)]
    async fn cancelled_prefetch_preserves_queued_background_turns() {
        let throttle = PayloadThrottle::new(0, 1);
        let start = Instant::now();
        let mut first = Box::pin(throttle.acquire_download(125_000, false));
        assert!(futures::poll!(&mut first).is_pending());
        throttle.retain_download(125_000, false);
        let mut second = Box::pin(throttle.acquire_download(125_000, false));
        assert!(futures::poll!(&mut second).is_pending());

        assert!(first.await);
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        assert!(second.await);
        assert_eq!(start.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn unlimited_mode_clears_cancelled_prefetch_debt() {
        let throttle = PayloadThrottle::new(0, 1);
        throttle.retain_download(125_000, false);
        throttle.set_limits(None, Some(0));
        throttle.set_limits(None, Some(1));

        let start = Instant::now();
        assert!(throttle.acquire_download(125_000, false).await);
        assert_eq!(start.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_prefetch_behind_foreground_stays_background() {
        let throttle = PayloadThrottle::new(0, 1);
        let mut first = Box::pin(throttle.acquire_download(125_000, true));
        assert!(futures::poll!(&mut first).is_pending());
        let mut prefetch = Box::pin(throttle.acquire_download(125_000, false));
        assert!(futures::poll!(&mut prefetch).is_pending());
        for _ in 0..1000 {
            let mut charge = Box::pin(throttle.settle_download(125, false));
            assert!(futures::poll!(&mut charge).is_pending());
        }
        assert_eq!(throttle.download.state.lock().unwrap().waiters.len(), 2);
        drop(prefetch);
        let start = Instant::now();
        assert!(first.await);
        assert!(throttle.acquire_download(125_000, true).await);
        assert_eq!(start.elapsed(), Duration::from_secs(2));
        assert!(throttle.acquire_download(125_000, false).await);
        assert_eq!(start.elapsed(), Duration::from_secs(4));
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_prefetch_at_front_keeps_only_unpaid_bytes() {
        let throttle = PayloadThrottle::new(0, 1);
        let mut charge = Box::pin(throttle.settle_download(250_000, false));
        assert!(futures::poll!(&mut charge).is_pending());
        tokio::time::advance(Duration::from_millis(500)).await;
        drop(charge);
        tokio::time::advance(Duration::from_millis(500)).await;
        throttle.set_limits(None, Some(2));

        let start = Instant::now();
        assert!(throttle.acquire_download(125_000, true).await);
        assert_eq!(start.elapsed(), Duration::from_millis(500));
        assert!(throttle.acquire_download(125_000, false).await);
        assert_eq!(start.elapsed(), Duration::from_millis(1500));
    }

    #[tokio::test(start_paused = true)]
    async fn abandoned_charges_preserve_live_turns_and_follow_rate_changes() {
        let throttle = PayloadThrottle::new(0, 1);
        let first = throttle.acquire_download(125_000, true);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        for _ in 0..1000 {
            let mut charge = Box::pin(throttle.settle_download(125, true));
            assert!(futures::poll!(&mut charge).is_pending());
        }
        assert_eq!(throttle.download.state.lock().unwrap().waiters.len(), 1);
        let started = Instant::now();
        assert!(first.await);
        assert_eq!(started.elapsed(), Duration::from_secs(1));
        tokio::time::advance(Duration::from_millis(500)).await;
        throttle.set_limits(None, Some(2));
        assert!(throttle.acquire_download(125_000, true).await);
        assert_eq!(started.elapsed(), Duration::from_millis(2250));
        throttle.retain_download(125_000, true);
        throttle.set_limits(None, Some(0));
        throttle.set_limits(None, Some(1));
        assert!(throttle.acquire_download(125_000, true).await);
        assert_eq!(started.elapsed(), Duration::from_millis(3250));
        throttle.retain_download(125_000, true);
        throttle.cancel();
        assert!(!throttle.settle_download(125_000, true).await);
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_objects_share_the_whole_object_budget() {
        let throttle = Arc::new(PayloadThrottle::new(1, 0));
        let started = Instant::now();
        let first = {
            let throttle = throttle.clone();
            tokio::spawn(async move { throttle.acquire_upload(62_500).await })
        };
        let second = {
            let throttle = throttle.clone();
            tokio::spawn(async move { throttle.acquire_upload(62_500).await })
        };
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(520)).await;
        tokio::task::yield_now().await;
        assert!(first.is_finished());
        assert!(!second.is_finished());
        tokio::time::advance(Duration::from_millis(520)).await;
        first.await.unwrap();
        second.await.unwrap();
        assert!(Instant::now() - started >= Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn preempted_prefetch_keeps_only_time_spent_at_the_front() {
        let throttle = PayloadThrottle::new(0, 1);
        let prefetch = throttle.acquire_download(125_000, false);
        tokio::pin!(prefetch);
        assert!(futures::poll!(&mut prefetch).is_pending());
        tokio::time::advance(Duration::from_millis(400)).await;
        let foreground = throttle.acquire_download(62_500, true);
        tokio::pin!(foreground);
        assert!(futures::poll!(&mut foreground).is_pending());
        tokio::time::advance(Duration::from_millis(300)).await;
        assert!(futures::poll!(&mut prefetch).is_pending());
        assert!(foreground.await);
        assert!(futures::poll!(&mut prefetch).is_pending());
        tokio::time::advance(Duration::from_millis(599)).await;
        assert!(futures::poll!(&mut prefetch).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut prefetch).is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_download_jumps_a_queued_prefetch() {
        let throttle = Arc::new(PayloadThrottle::new(0, 1));
        let first = throttle.clone();
        let prefetch = tokio::spawn(async move { first.acquire_download(125_000, false).await });
        tokio::task::yield_now().await;
        let foreground_started = Instant::now();
        assert!(throttle.acquire_download(1, true).await);
        assert!(Instant::now() - foreground_started < Duration::from_millis(10));
        assert!(!prefetch.is_finished());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(prefetch.await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn object_larger_than_one_second_is_charged_in_full() {
        let throttle = PayloadThrottle::new(1, 0);
        let task = tokio::spawn(async move { throttle.acquire_upload(250_000).await });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(task.await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_waiter_refunds_budget_for_next_object() {
        let throttle = Arc::new(PayloadThrottle::new(1, 0));
        let first = throttle.clone();
        let task = tokio::spawn(async move { first.acquire_upload(125_000).await });
        tokio::task::yield_now().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let start = Instant::now();
        assert!(throttle.acquire_upload(125_000).await);
        assert_eq!(Instant::now() - start, Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn unlimited_rate_does_not_wait() {
        let throttle = PayloadThrottle::new(0, 0);
        let start = Instant::now();
        assert!(throttle.acquire_upload(1_000_000).await);
        assert_eq!(Instant::now(), start);
        assert_eq!(throttle.wait_nanos(), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn finite_live_rate_update_keeps_elapsed_credit() {
        let throttle = Arc::new(PayloadThrottle::new(1, 0));
        let waiting = throttle.clone();
        let task = tokio::spawn(async move { waiting.acquire_upload(125_000).await });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(500)).await;
        throttle.set_limits(Some(2), Some(0));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(250)).await;
        tokio::task::yield_now().await;
        assert!(task.is_finished());
        assert!(task.await.unwrap());
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_wait_without_holding_the_permit() {
        let throttle = Arc::new(PayloadThrottle::new(1, 0));
        let waiter = throttle.clone();
        let task = tokio::spawn(async move { waiter.acquire_upload(125_000).await });
        tokio::task::yield_now().await;
        throttle.cancel();
        assert!(!task.await.unwrap());
        assert!(!throttle.acquire_upload(1,).await);
    }
}
