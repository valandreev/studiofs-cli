//! Short-lived publication receipts for local generation barriers.
use crate::Ino;
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, OnceLock, Weak,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::Notify;

/// One wake source per metadata engine. Only active snapshots retain receipts.
#[derive(Default)]
pub struct PublicationProgress {
    changed: Notify,
    watches: Mutex<Vec<Weak<PublicationWatch>>>,
}

impl PublicationProgress {
    /// Register before opening the capture transaction.
    pub fn subscribe(&self) -> Arc<PublicationWatch> {
        let watch = Arc::new(PublicationWatch::default());
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        watches.retain(|w| w.strong_count() != 0);
        watches.push(Arc::downgrade(&watch));
        watch
    }

    /// Arm before sampling the cursor and receipts.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.changed.notified()
    }

    pub(crate) fn notify_waiters(&self) {
        self.changed.notify_waiters();
    }

    pub(crate) fn finalized(&self, receipts: &[(Ino, u64, u64)]) {
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        watches.retain(|weak| {
            let Some(watch) = weak.upgrade() else {
                return false;
            };
            for &receipt in receipts {
                watch.record(receipt);
            }
            true
        });
        drop(watches);
        self.notify_waiters();
    }
}

/// During a walk finalization can overtake enumeration. Buffer only a bounded
/// number of concurrent receipts, then retain one position per pending inode.
#[derive(Default)]
pub struct PublicationWatch {
    during_capture: Mutex<Vec<(Ino, u64, u64)>>,
    targets: OnceLock<CapturedEpochs>,
}

struct CapturedEpochs {
    initial: u64,
    pending: HashMap<Ino, (u64, AtomicU64)>,
}

impl PublicationWatch {
    const CAPTURE_LIMIT: usize = 65_536;

    fn record(&self, (ino, epoch, end): (Ino, u64, u64)) {
        if self.targets.get().is_none() {
            let mut early = self
                .during_capture
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.targets.get().is_none() {
                if early.len() <= Self::CAPTURE_LIMIT {
                    early.push((ino, epoch, end));
                }
                return;
            }
        }
        if let Some(capture) = self.targets.get()
            && end > capture.initial
            && let Some((target, position)) = capture.pending.get(&ino)
            && epoch >= *target
            && epoch != 0
        {
            position.fetch_min(end, Ordering::Release);
        }
    }

    /// Freeze the scope. A caller must discard the capture on overflow.
    #[must_use]
    pub fn seal(&self, initial: u64, pending: impl Iterator<Item = (Ino, u64)>) -> bool {
        let targets = pending
            .map(|(ino, epoch)| (ino, (epoch, AtomicU64::new(u64::MAX))))
            .collect();
        let early = {
            let mut early = self
                .during_capture
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if early.len() > Self::CAPTURE_LIMIT
                || self
                    .targets
                    .set(CapturedEpochs {
                        initial,
                        pending: targets,
                    })
                    .is_err()
            {
                return false;
            }
            std::mem::take(&mut *early)
        };
        for receipt in early {
            self.record(receipt);
        }
        true
    }

    /// Exclusive end of the first committed publication covering the epoch.
    pub fn finalization_end(&self, ino: Ino) -> Option<u64> {
        let end = self
            .targets
            .get()?
            .pending
            .get(&ino)?
            .1
            .load(Ordering::Acquire);
        (end != u64::MAX).then_some(end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_snapshot_discards_delayed_pre_capture_receipts() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        progress.finalized(&[(7, 1, 12)]);
        assert!(watch.seal(10, [(7, 1), (8, 2)].into_iter()));
        // A writer can be descheduled after redb commit, before notification.
        progress.finalized(&[(7, 1, 10), (8, 1, 16), (7, 2, 20)]);
        assert_eq!(watch.finalization_end(7), Some(12));
        assert_eq!(watch.finalization_end(8), None);
    }
}
