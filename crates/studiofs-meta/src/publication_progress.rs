//! Short-lived publication receipts for local generation barriers.
use crate::Ino;
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, OnceLock, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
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
        self.deliver(receipts.iter().map(|&(ino, epoch, end)| Receipt {
            ino,
            epoch,
            end,
            deleted_after: None,
        }));
    }

    /// The guarded orphan removal committed. Only epochs strictly newer
    /// than the last published generation can be excused by this removal.
    pub(crate) fn orphan_removed(&self, ino: Ino, epoch: u64, published: u64, end: u64) {
        self.deliver(std::iter::once(Receipt {
            ino,
            epoch,
            end,
            deleted_after: Some(published),
        }));
    }

    fn deliver(&self, receipts: impl Iterator<Item = Receipt> + Clone) {
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        watches.retain(|weak| {
            let Some(watch) = weak.upgrade() else {
                return false;
            };
            for receipt in receipts.clone() {
                watch.record(receipt);
            }
            true
        });
        drop(watches);
        self.notify_waiters();
    }
}

#[derive(Clone, Copy)]
struct Receipt {
    ino: Ino,
    epoch: u64,
    end: u64,
    // Some(0) also covers a never-published empty draft.
    deleted_after: Option<u64>,
}

struct PendingEpoch {
    epoch: u64,
    finalization_end: AtomicU64,
    deleted: AtomicBool,
}

/// During a walk finalization can overtake enumeration. Buffer only a bounded
/// number of concurrent receipts, then retain one position per pending inode.
#[derive(Default)]
pub struct PublicationWatch {
    during_capture: Mutex<Vec<Receipt>>,
    targets: OnceLock<CapturedEpochs>,
}

struct CapturedEpochs {
    initial: u64,
    pending: HashMap<Ino, PendingEpoch>,
}

impl PublicationWatch {
    const CAPTURE_LIMIT: usize = 65_536;

    fn record(&self, receipt: Receipt) {
        if self.targets.get().is_none() {
            let mut early = self
                .during_capture
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if self.targets.get().is_none() {
                if early.len() <= Self::CAPTURE_LIMIT {
                    early.push(receipt);
                }
                return;
            }
        }
        if let Some(capture) = self.targets.get()
            && receipt.end > capture.initial
            && let Some(target) = capture.pending.get(&receipt.ino)
            && receipt.epoch >= target.epoch
        {
            match receipt.deleted_after {
                Some(published) if published == 0 || published < target.epoch => {
                    target.deleted.store(true, Ordering::Release);
                }
                None if receipt.epoch != 0 => {
                    target
                        .finalization_end
                        .fetch_min(receipt.end, Ordering::Release);
                }
                _ => {}
            }
        }
    }

    /// Freeze the scope. A caller must discard the capture on overflow.
    #[must_use]
    pub fn seal(&self, initial: u64, pending: impl Iterator<Item = (Ino, u64)>) -> bool {
        let targets = pending
            .map(|(ino, epoch)| {
                (
                    ino,
                    PendingEpoch {
                        epoch,
                        finalization_end: AtomicU64::new(u64::MAX),
                        deleted: AtomicBool::new(false),
                    },
                )
            })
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

    /// Positive proof of guarded removal for this captured unpublished epoch.
    pub fn deleted_before_publish(&self, ino: Ino) -> bool {
        self.targets
            .get()
            .and_then(|c| c.pending.get(&ino))
            .is_some_and(|target| target.deleted.load(Ordering::Acquire))
    }

    /// Exclusive end of the first committed publication covering the epoch.
    pub fn finalization_end(&self, ino: Ino) -> Option<u64> {
        let end = self
            .targets
            .get()?
            .pending
            .get(&ino)?
            .finalization_end
            .load(Ordering::Acquire);
        (end != u64::MAX).then_some(end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_snapshot_orphan_proof_covers_only_unpublished_captured_epochs() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        progress.orphan_removed(1, 0, 0, 11);
        progress.orphan_removed(2, 3, 2, 12);
        assert!(watch.seal(10, [(1, 0), (2, 2), (3, 2), (4, 1), (5, 2)].into_iter()));
        let wake = progress.notified();
        progress.orphan_removed(3, 1, 0, 13);
        progress.orphan_removed(4, 1, 0, 10);
        progress.orphan_removed(5, 2, 1, 14);
        assert!(futures::FutureExt::now_or_never(wake).is_some());
        assert!(watch.deleted_before_publish(1));
        assert!(!watch.deleted_before_publish(2));
        assert!(!watch.deleted_before_publish(3));
        assert!(!watch.deleted_before_publish(4));
        assert!(watch.deleted_before_publish(5));
        assert_eq!(watch.finalization_end(5), None);
    }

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
