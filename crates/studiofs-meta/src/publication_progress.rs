//! Short-lived publication receipts for local generation barriers.
use crate::Ino;
use std::collections::{HashMap, VecDeque};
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
        self.deliver(|watch| {
            for &(ino, epoch, end) in receipts {
                watch.record(Receipt {
                    ino,
                    epoch,
                    end,
                    removal: None,
                });
            }
        });
    }

    /// The guarded orphan removal committed. Only epochs strictly newer
    /// than the last published generation can be excused by this removal.
    pub(crate) fn orphan_removed(
        &self,
        ino: Ino,
        epoch: u64,
        published: u64,
        end: u64,
        objects: Vec<u64>,
    ) {
        let removal = Arc::new(Removal {
            published,
            end,
            objects,
        });
        self.deliver(|watch| {
            watch.record(Receipt {
                ino,
                epoch,
                end,
                removal: Some(removal.clone()),
            });
        });
    }

    /// Only a committed GC acknowledgement of an actual pending marker counts.
    /// Delivery can overtake the orphan notification or the end of capture.
    pub(crate) fn cleanup_completed(&self, object_id: u64, end: u64) {
        self.deliver(|watch| {
            let mut cleanup = watch
                .cleanup
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let capture = watch.targets.get();
            if capture.is_none_or(|c| end > c.initial) {
                cleanup.complete(object_id, end, capture.is_some());
            }
        });
    }

    fn deliver(&self, record: impl Fn(&PublicationWatch)) {
        let mut watches = self
            .watches
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        watches.retain(|weak| {
            let Some(watch) = weak.upgrade() else {
                return false;
            };
            record(&watch);
            true
        });
        drop(watches);
        self.notify_waiters();
    }
}

struct Receipt {
    ino: Ino,
    epoch: u64,
    end: u64,
    removal: Option<Arc<Removal>>,
}

#[derive(Default)]
struct Cleanup {
    during_capture: Vec<Receipt>,
    overflow: bool,
    required: usize,
    // Known object IDs have a reserved position, even before their first ack.
    tracked: HashMap<u64, u64>,
    // Rolling window for acknowledgements that may precede a removal notice.
    recent: HashMap<u64, u64>,
    order: VecDeque<u64>,
}

impl Cleanup {
    fn complete(&mut self, id: u64, end: u64, sealed: bool) {
        if let Some(position) = self.tracked.get_mut(&id) {
            *position = (*position).max(end);
            if sealed {
                return;
            }
            // A tentative owner may fall out of scope at seal while a second
            // owner of the same packed object has yet to deliver its removal.
        }
        if let Some(position) = self.recent.get_mut(&id) {
            *position = (*position).max(end);
            return;
        }
        if self.order.len() == PublicationWatch::CAPTURE_LIMIT
            && let Some(oldest) = self.order.pop_front()
        {
            self.recent.remove(&oldest);
        }
        self.order.push_back(id);
        self.recent.insert(id, end);
    }

    fn reserve(&mut self, objects: &[u64]) -> bool {
        if objects.len() > PublicationWatch::CAPTURE_LIMIT - self.required {
            return false;
        }
        self.required += objects.len();
        for id in objects {
            self.tracked
                .entry(*id)
                .or_insert_with(|| self.recent.get(id).copied().unwrap_or(0));
        }
        true
    }
}

struct Removal {
    // Zero also covers a never-published empty draft.
    published: u64,
    end: u64,
    objects: Vec<u64>,
}

struct PendingEpoch {
    epoch: u64,
    finalization_end: AtomicU64,
    deleted: OnceLock<Arc<Removal>>,
}

/// During a walk finalization can overtake enumeration. Buffer only a bounded
/// number of concurrent receipts, then retain one position per pending inode.
#[derive(Default)]
pub struct PublicationWatch {
    targets: OnceLock<CapturedEpochs>,
    cleanup: Mutex<Cleanup>,
}

struct CapturedEpochs {
    initial: u64,
    pending: HashMap<Ino, PendingEpoch>,
}

impl CapturedEpochs {
    fn record(&self, receipt: Receipt, cleanup: &mut Cleanup) {
        if receipt.end > self.initial
            && let Some(target) = self.pending.get(&receipt.ino)
            && receipt.epoch >= target.epoch
        {
            match receipt.removal {
                Some(removal)
                    if (removal.published == 0 || removal.published < target.epoch)
                        && target.deleted.get().is_none()
                        && cleanup.reserve(&removal.objects) =>
                {
                    let _ = target.deleted.set(removal);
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
}

impl PublicationWatch {
    pub(crate) const CAPTURE_LIMIT: usize = 65_536;

    fn record(&self, receipt: Receipt) {
        let mut cleanup = self
            .cleanup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(capture) = self.targets.get() {
            capture.record(receipt, &mut cleanup);
        } else if !cleanup.overflow {
            // Protect tentative matches while walking. An incomplete early
            // buffer invalidates the capture so no proof is silently lost.
            if cleanup.during_capture.len() == Self::CAPTURE_LIMIT
                || receipt
                    .removal
                    .as_ref()
                    .is_some_and(|r| !cleanup.reserve(&r.objects))
            {
                cleanup.overflow = true;
            } else {
                cleanup.during_capture.push(receipt);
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
                        deleted: OnceLock::new(),
                    },
                )
            })
            .collect();
        let mut cleanup = self
            .cleanup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cleanup.overflow || self.targets.get().is_some() {
            return false;
        }
        // Replay under the same lock as incoming receipts. Only eligible
        // removals keep their reservation and any already observed positions.
        let capture = CapturedEpochs {
            initial,
            pending: targets,
        };
        let tentative = std::mem::take(&mut cleanup.tracked);
        cleanup.required = 0;
        for receipt in std::mem::take(&mut cleanup.during_capture) {
            capture.record(receipt, &mut cleanup);
        }
        for (id, end) in &mut cleanup.tracked {
            if let Some(previous) = tentative.get(id) {
                *end = (*end).max(*previous);
            }
        }
        self.targets.set(capture).is_ok()
    }

    /// Positive proof of guarded removal for this captured unpublished epoch.
    pub fn deleted_before_publish(&self, ino: Ino) -> bool {
        let Some(removal) = self
            .targets
            .get()
            .and_then(|c| c.pending.get(&ino))
            .and_then(|target| target.deleted.get())
        else {
            return false;
        };
        if removal.objects.is_empty() {
            return true;
        }
        let cleanup = self
            .cleanup
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        removal.objects.iter().all(|id| {
            cleanup
                .tracked
                .get(id)
                .is_some_and(|&end| end > removal.end)
        })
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
        progress.orphan_removed(1, 0, 0, 11, vec![]);
        progress.orphan_removed(2, 3, 2, 12, vec![]);
        assert!(watch.seal(10, [(1, 0), (2, 2), (3, 2), (4, 1), (5, 2)].into_iter()));
        let wake = progress.notified();
        progress.orphan_removed(3, 1, 0, 13, vec![]);
        progress.orphan_removed(4, 1, 0, 10, vec![]);
        progress.orphan_removed(5, 2, 1, 14, vec![]);
        assert!(futures::FutureExt::now_or_never(wake).is_some());
        assert!(watch.deleted_before_publish(1));
        assert!(!watch.deleted_before_publish(2));
        assert!(!watch.deleted_before_publish(3));
        assert!(!watch.deleted_before_publish(4));
        assert!(watch.deleted_before_publish(5));
        assert_eq!(watch.finalization_end(5), None);
    }

    #[test]
    fn path_snapshot_gc_receipts_follow_commit_order_across_capture() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        // GC can commit and notify while the orphan writer is descheduled.
        progress.cleanup_completed(41, 15);
        progress.orphan_removed(1, 2, 1, 14, vec![41, 42]);
        progress.cleanup_completed(41, 12);
        progress.cleanup_completed(42, 13);
        assert!(watch.seal(10, [(1, 2), (2, 1)].into_iter()));
        assert!(!watch.deleted_before_publish(1));
        progress.orphan_removed(2, 2, 1, 16, vec![42]);
        let wake = progress.notified();
        progress.cleanup_completed(42, 17);
        assert!(futures::FutureExt::now_or_never(wake).is_some());
        assert!(watch.deleted_before_publish(1));
        assert!(
            !watch.deleted_before_publish(2),
            "published epoch still needs ack"
        );
    }

    #[test]
    fn path_snapshot_gc_receipt_budget_never_truncates_an_obligation() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        progress.orphan_removed(
            1,
            1,
            0,
            11,
            (0..PublicationWatch::CAPTURE_LIMIT as u64).collect(),
        );
        assert!(watch.seal(10, [(1, 1), (2, 1)].into_iter()));
        progress.orphan_removed(2, 1, 0, 12, vec![99]);
        progress.cleanup_completed(99, 13);
        assert!(!watch.deleted_before_publish(1));
        assert!(!watch.deleted_before_publish(2));
    }

    #[test]
    fn path_snapshot_cleanup_budget_is_scoped_when_capture_seals() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        let limit = PublicationWatch::CAPTURE_LIMIT as u64;
        progress.orphan_removed(90, 1, 0, 11, (0..limit).collect());
        assert!(watch.seal(10, [(1, 2), (2, 1)].into_iter()));
        // Neither delayed, stale nor already published generations can charge the scope.
        progress.orphan_removed(1, 2, 0, 10, vec![11]);
        progress.orphan_removed(1, 1, 0, 12, vec![12]);
        progress.orphan_removed(1, 3, 2, 13, vec![13]);
        progress.orphan_removed(2, 1, 0, 14, vec![20]);
        progress.cleanup_completed(20, 15);
        assert!(watch.deleted_before_publish(2));
        assert!(!watch.deleted_before_publish(1));
        assert_eq!(watch.cleanup.lock().unwrap().required, 1);
    }

    #[test]
    fn path_snapshot_cleanup_budget_protects_acknowledgements_during_churn() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        let still_walking = progress.subscribe();
        progress.orphan_removed(1, 1, 0, 11, vec![1, 2]);
        progress.cleanup_completed(1, 12);
        assert!(watch.seal(10, [(1, 1), (2, 1)].into_iter()));
        // Only integer notifications, no files, payloads or worker activity.
        let end = PublicationWatch::CAPTURE_LIMIT as u64 + 100;
        for id in 100..end {
            progress.cleanup_completed(id, id);
        }
        assert!(still_walking.seal(10, [(1, 1)].into_iter()));
        assert!(!watch.deleted_before_publish(1));
        assert!(!still_walking.deleted_before_publish(1));
        progress.cleanup_completed(2, end);
        assert!(watch.deleted_before_publish(1));
        assert!(still_walking.deleted_before_publish(1));
        // A committed acknowledgement can overtake its removal notification.
        progress.cleanup_completed(3, end + 2);
        progress.orphan_removed(2, 1, 0, end + 1, vec![3]);
        assert!(watch.deleted_before_publish(2));
    }

    #[test]
    fn path_snapshot_cleanup_budget_keeps_early_ack_for_shared_object() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        // Only the second inode sharing this packed object is in scope.
        progress.orphan_removed(90, 1, 0, 11, vec![5]);
        progress.cleanup_completed(5, 13);
        assert!(watch.seal(10, [(1, 1)].into_iter()));
        progress.orphan_removed(1, 1, 0, 12, vec![5]);
        assert!(watch.deleted_before_publish(1));
    }

    #[test]
    fn path_snapshot_cleanup_budget_rejects_incomplete_early_capture() {
        let progress = PublicationProgress::default();
        let watch = progress.subscribe();
        let limit = PublicationWatch::CAPTURE_LIMIT as u64;
        progress.orphan_removed(1, 1, 0, 11, (0..limit).collect());
        progress.orphan_removed(2, 1, 0, 12, vec![limit]);
        assert!(!watch.seal(10, [(1, 1), (2, 1)].into_iter()));
        assert!(!watch.deleted_before_publish(2));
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
