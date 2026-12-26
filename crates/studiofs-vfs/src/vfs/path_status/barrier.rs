//! Publication fences are mount-local values. No file handles, transactions,
//! session permits or worker tasks are retained between requests.
use super::*;
use studiofs_meta::LocalOutboundAckSnapshot;
use studiofs_meta::publication_progress::{PublicationProgress, PublicationWatch};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use uuid::Uuid;

const MAX_SNAPSHOTS: usize = 8;
const TTL: Duration = Duration::from_secs(300);

/// Opaque, mount-scoped reference to a captured generation set.
#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub struct BarrierToken(Uuid);

impl std::fmt::Debug for BarrierToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BarrierToken(..)")
    }
}

/// A step either returns progress or reaches a terminal result.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BarrierOutcome {
    /// Caller deadline elapsed without enough evidence.
    Progress,
    /// All captured obligations are acknowledged.
    Synced,
    /// A captured inode has a sticky upload failure.
    Error,
    /// The node budget did not cover the scope.
    Truncated,
}

/// Counts describe only the original snapshot.
#[derive(Debug, Serialize)]
pub struct BarrierProgress {
    /// Current outcome.
    pub outcome: BarrierOutcome,
    /// Files still awaiting publication or its acknowledgement.
    pub remaining_inodes: usize,
    /// Logical bytes in those captured generations.
    pub remaining_bytes: Option<u64>,
    /// Exclusive journal positions remaining, including known finalizations.
    pub metadata_gap: Option<u64>,
    /// Local-only entries outside the barrier.
    pub skipped: usize,
    /// Open handles with excluded writer buffers.
    pub unflushed_handles: usize,
    /// Causes currently preventing confirmation.
    pub reasons: Vec<Reason>,
}

/// Failure to start or resume a mounted barrier.
#[derive(Debug, thiserror::Error)]
pub enum BarrierError {
    /// The walk could not be performed.
    #[error(transparent)]
    Walk(#[from] VfsError),
    /// The token is unknown on this mount or its lifetime elapsed.
    #[error("unknown or expired publication token")]
    UnknownToken,
    /// No more retained snapshots can be admitted.
    #[error("publication snapshot limit reached")]
    Capacity,
    /// The owning mount is shutting down.
    #[error("mount is stopping")]
    MountLost,
}

struct Target {
    epoch: u64,
    bytes: u64,
    // Immutable once proven. A later write cannot move this fence again.
    published: bool,
}

struct Snapshot {
    // Admission quota only. No session or data lock is retained.
    _slot: OwnedSemaphorePermit,
    expires: Instant,
    initial: u64,
    progress: Arc<PublicationProgress>,
    watch: Arc<PublicationWatch>,
    targets: HashMap<Ino, Target>,
    incomplete: bool,
    skipped: usize,
    unflushed: usize,
    truncated: bool,
    failed: AtomicBool,
    failure: Notify,
}

pub(in crate::vfs) struct BarrierRegistry {
    snapshots: Mutex<HashMap<BarrierToken, Arc<Snapshot>>>,
    slots: Arc<Semaphore>,
    pub(in crate::vfs) cleanup: Notify,
}

impl Default for BarrierRegistry {
    fn default() -> Self {
        Self {
            snapshots: Mutex::default(),
            slots: Arc::new(Semaphore::new(MAX_SNAPSHOTS)),
            cleanup: Notify::new(),
        }
    }
}

impl BarrierRegistry {
    pub(in crate::vfs) fn fail_inode(&self, ino: Ino) {
        for snapshot in self.snapshots.lock().values() {
            if snapshot.targets.contains_key(&ino) {
                snapshot.failed.store(true, Ordering::Release);
                snapshot.failure.notify_waiters();
            }
        }
    }

    fn reserve(&self) -> Result<OwnedSemaphorePermit, BarrierError> {
        let now = Instant::now();
        self.snapshots.lock().retain(|_, s| s.expires > now);
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| BarrierError::Capacity)
    }

    fn insert(&self, snapshot: Snapshot) -> BarrierToken {
        let token = BarrierToken(Uuid::new_v4());
        self.snapshots.lock().insert(token, Arc::new(snapshot));
        token
    }
}

impl StudioVfs {
    /// Pin a local view for the walk only. Never flush a handle or request an upload.
    pub async fn capture_sync_barrier(
        &self,
        root: Ino,
        budget: Option<usize>,
        cancel: &CancellationToken,
    ) -> Result<BarrierToken, BarrierError> {
        if self.shutdown_requested() {
            return Err(BarrierError::MountLost);
        }
        let slot = self.barriers.reserve()?;
        // Wait for the existing namespace drainer to commit the fixed admission
        // prefix. No file is flushed and no journal view is held across the wait.
        let deferred = &self.state.namespace.deferred;
        let cutoff = deferred.inner.lock().admitted_operations;
        loop {
            let changed = deferred.notify.notified();
            if deferred.inner.lock().settled_operations >= cutoff {
                break;
            }
            tokio::select! {
                _ = changed => {},
                _ = cancel.cancelled() => return Err(VfsError::from(std::io::Error::from(std::io::ErrorKind::Interrupted)).into()),
                _ = self.state.shutdown.background_shutdown_token.cancelled() => return Err(BarrierError::MountLost),
            }
        }
        if let Some(error) = self.deferred_namespace_shutdown_error() {
            return Err(error.into());
        }
        let progress = self
            .sync_meta()
            .path_snapshot()
            .map_err(VfsError::from)?
            .progress();
        let watch = progress.subscribe();
        // Freeze only the mount's volatile deltas before opening the redb view.
        // A later write while walking a large directory must not move its fence.
        let mut volatile: HashMap<_, _> = self
            .state
            .namespace
            .dirty_attrs
            .lock()
            .iter()
            .map(|(&ino, a)| (ino, (a.content_epoch, a.size, 0usize, false)))
            .collect();
        for (&ino, (epoch, _, count, staged)) in &mut volatile {
            let (handles, materializing) = self.state.writer_stack.buffered_handles(ino);
            *count = handles
                .into_iter()
                .filter(|fh| self.handle_table.get(*fh).is_some())
                .count();
            *staged = materializing
                || self.has_pending_local_dirty_payloads_for_inode(ino)
                || self.inode_has_pending_uploads_newer_than(ino, epoch.saturating_sub(1))
                || self
                    .state
                    .upload
                    .pending_epoch_finalizations
                    .lock()
                    .contains(&(ino, *epoch));
        }
        let mut targets = HashMap::new();
        let mut unflushed = 0;
        let mut incomplete = false;
        let mut failed = false;
        let (walk, initial) = self
            .walk_status(root, budget, cancel, false, |ino, obs| {
                failed |= obs.status().state == PathSyncState::Error;
                let Some(sample) = &obs.sample else {
                    incomplete = true;
                    return;
                };
                if sample.attr.kind != FileType::RegularFile {
                    return;
                }
                let Some(row) = &sample.lifecycle else {
                    incomplete = true;
                    return;
                };
                let mut epoch = row.local_content_epoch;
                let mut bytes = row.local_visible_size;
                if let Some(&(dirty_epoch, size, handles, staged)) = volatile.get(&ino) {
                    unflushed += handles;
                    // Staging can precede redb settlement. Exclude data that
                    // exists only in the open handles' writer buffers.
                    if (handles == 0 || staged) && dirty_epoch > epoch {
                        epoch = dirty_epoch;
                        bytes = size;
                    }
                }
                let published = epoch != 0
                    && row.has_published_base
                    && row.published_content_epoch >= epoch
                    && row.state == InodeLifecycleState::Published
                    && !row.local_view_differs_from_published()
                    && sample.attr.committed_content_epoch == epoch
                    && sample.attr.committed_size == bytes
                    && sample.attr.upload_state == MetaUploadState::Ready;
                targets.insert(
                    ino,
                    Target {
                        epoch,
                        bytes,
                        published,
                    },
                );
            })
            .await?;
        if walk.truncated {
            targets = HashMap::new();
        }
        if !watch.seal(
            initial,
            targets
                .iter()
                .filter(|(_, t)| !t.published)
                .map(|(&ino, t)| (ino, t.epoch)),
        ) {
            return Err(BarrierError::Capacity);
        }
        Ok(self.barriers.insert(Snapshot {
            _slot: slot,
            expires: Instant::now() + TTL,
            initial,
            progress,
            watch,
            targets,
            incomplete,
            skipped: walk.skipped,
            unflushed,
            truncated: walk.truncated,
            failed: AtomicBool::new(failed),
            failure: Notify::new(),
        }))
    }

    /// Wait for committed local notifications until the caller's absolute deadline.
    pub async fn wait_sync_barrier(
        &self,
        token: BarrierToken,
        deadline: Instant,
    ) -> Result<BarrierProgress, BarrierError> {
        self.wait_with_ack(token, deadline, || {
            self.sync_meta().local_outbound_ack_snapshot()
        })
        .await
    }

    pub(super) async fn wait_with_ack(
        &self,
        token: BarrierToken,
        deadline: Instant,
        ack: impl Fn() -> Option<LocalOutboundAckSnapshot>,
    ) -> Result<BarrierProgress, BarrierError> {
        let snapshot = self
            .barriers
            .snapshots
            .lock()
            .get(&token)
            .cloned()
            .ok_or(BarrierError::UnknownToken)?;
        loop {
            if self.shutdown_requested() {
                return Err(BarrierError::MountLost);
            }
            if Instant::now() >= snapshot.expires {
                self.barriers.snapshots.lock().remove(&token);
                return Err(BarrierError::UnknownToken);
            }
            // notify_waiters covers futures created before the signal even when
            // first polled afterwards. Arm both before taking the read view.
            let failure = snapshot.failure.notified();
            let changed = snapshot.progress.notified();
            let cleanup = self.barriers.cleanup.notified();
            let mut awaiting_cleanup = false;
            let step = snapshot.evaluate(self, ack(), &mut awaiting_cleanup);
            if step.outcome != BarrierOutcome::Progress {
                self.barriers.snapshots.lock().remove(&token);
                return Ok(step);
            }
            if Instant::now() >= deadline {
                return Ok(step);
            }
            tokio::select! {
                _ = changed => {},
                _ = failure => {},
                _ = cleanup, if awaiting_cleanup => {},
                _ = self.state.shutdown.background_shutdown_token.cancelled() => return Err(BarrierError::MountLost),
                _ = tokio::time::sleep_until(deadline.min(snapshot.expires)) => {},
            }
        }
    }
}

impl Snapshot {
    fn evaluate(
        &self,
        vfs: &StudioVfs,
        ack: Option<LocalOutboundAckSnapshot>,
        awaiting_cleanup: &mut bool,
    ) -> BarrierProgress {
        let mut step = BarrierProgress {
            outcome: BarrierOutcome::Progress,
            remaining_inodes: 0,
            remaining_bytes: (!self.incomplete).then_some(0),
            metadata_gap: None,
            skipped: self.skipped,
            unflushed_handles: self.unflushed,
            reasons: vec![],
        };
        if self.truncated {
            step.outcome = BarrierOutcome::Truncated;
            step.remaining_bytes = None;
            return step;
        }
        let view = vfs.sync_meta().path_snapshot().ok();
        let mut required = self.initial;
        let mut unavailable = self.incomplete
            || vfs.sync_status().lifecycle != PgSyncLifecycle::Live
            || vfs
                .state
                .local_dirty
                .overlay_metadata_degraded
                .load(Ordering::Acquire)
            || vfs
                .state
                .namespace
                .deferred
                .degraded
                .load(Ordering::Acquire);
        let cursor = ack
            .filter(|a| {
                a.durable_cursor > 0
                    && a.durable_cursor <= a.local_event_end
                    && a.local_event_end >= self.initial
            })
            .map(|a| a.durable_cursor);
        unavailable |= cursor.is_none();
        let mut uploading = false;
        let mut publishing = false;
        if vfs
            .state
            .upload
            .upload_sticky_errors
            .lock()
            .keys()
            .any(|ino| self.targets.contains_key(ino))
        {
            self.failed.store(true, Ordering::Release);
        }
        for (&ino, target) in &self.targets {
            let end = if target.published {
                Some(self.initial)
            } else {
                self.watch.finalization_end(ino)
            };
            if let Some(end) = end {
                required = required.max(end);
                if cursor.is_some_and(|c| c >= end.max(self.initial)) {
                    continue;
                }
            } else {
                let row = view.as_ref().and_then(|v| v.lifecycle(ino).ok().flatten());
                let deleted = self.watch.deleted_before_publish(ino)
                    || row.as_ref().is_some_and(|row| {
                        row.state == InodeLifecycleState::DeletedBeforePublish
                            && row.local_content_epoch >= target.epoch
                            && (row.published_content_epoch == 0
                                || row.published_content_epoch < target.epoch)
                            && row.deferred_cleanup_object_ids.is_empty()
                    });
                if deleted {
                    if vfs.open_count(ino) == 0
                        && !vfs.inode_has_pending_uploads(ino)
                        && !vfs.inode_has_local_dirty_state(ino)
                        && !vfs.state.writer_stack.has_unsettled_writers(ino)
                    {
                        continue;
                    }
                    *awaiting_cleanup = true;
                    publishing = true;
                } else {
                    match row {
                        Some(row) if row.state == InodeLifecycleState::Uploading => {
                            uploading = true
                        }
                        Some(_) => publishing = true,
                        None => unavailable = true,
                    }
                }
            }
            step.remaining_inodes += 1;
            step.remaining_bytes = step
                .remaining_bytes
                .and_then(|n| n.checked_add(target.bytes));
        }
        step.metadata_gap = cursor.map(|c| required.saturating_sub(c));
        if self.failed.load(Ordering::Acquire) {
            step.outcome = BarrierOutcome::Error;
            step.reasons.push(Reason::SyncFailed);
        } else {
            if unavailable {
                step.reasons.push(Reason::StatusUnavailable);
            }
            if uploading {
                step.reasons.push(Reason::Uploading);
            }
            if publishing {
                step.reasons.push(Reason::PublishingMetadata);
            }
            if step.metadata_gap.is_some_and(|gap| gap > 0) {
                step.reasons.push(Reason::MetadataSyncPending);
            }
            if step.reasons.is_empty() && step.remaining_inodes == 0 {
                step.outcome = BarrierOutcome::Synced;
            }
        }
        step
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::tests::make_unstarted_test_vfs;

    #[test]
    fn tokens_are_mount_local_bounded_and_expire_without_sleeping() {
        let tmp = studiofs_test_support::workspace_target_tempdir("barrier-tokens-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "barrier-one");
        let tmp2 = studiofs_test_support::workspace_target_tempdir("barrier-tokens-");
        let (_rt2, other, _meta2) = make_unstarted_test_vfs(&tmp2, "barrier-two");
        let capture =
            || rt.block_on(vfs.capture_sync_barrier(ROOT_INO, None, &CancellationToken::new()));
        let token = capture().unwrap();
        assert!(matches!(
            rt.block_on(other.wait_sync_barrier(token, Instant::now())),
            Err(BarrierError::UnknownToken)
        ));
        for _ in 1..MAX_SNAPSHOTS {
            assert_ne!(capture().unwrap(), token);
        }
        assert!(matches!(capture(), Err(BarrierError::Capacity)));
        {
            let mut snapshots = vfs.barriers.snapshots.lock();
            Arc::get_mut(snapshots.get_mut(&token).unwrap())
                .unwrap()
                .expires = Instant::now();
        }
        assert!(matches!(
            rt.block_on(vfs.wait_sync_barrier(token, Instant::now())),
            Err(BarrierError::UnknownToken)
        ));
        assert_ne!(capture().unwrap(), token);
    }

    #[test]
    fn concurrent_walks_reserve_capacity_before_pinning_the_view() {
        let tmp = studiofs_test_support::workspace_target_tempdir("barrier-slots-");
        let (rt, vfs, _meta) = crate::vfs::tests::make_unstarted_test_vfs(&tmp, "slots");
        rt.block_on(async {
            let cancel = CancellationToken::new();
            let mut walks = vec![];
            for _ in 0..MAX_SNAPSHOTS {
                let mut walk = Box::pin(vfs.capture_sync_barrier(ROOT_INO, None, &cancel));
                assert!(futures::poll!(&mut walk).is_pending());
                walks.push(walk);
            }
            assert!(matches!(
                vfs.capture_sync_barrier(ROOT_INO, None, &cancel).await,
                Err(BarrierError::Capacity)
            ));
            drop(walks);
            assert!(
                vfs.capture_sync_barrier(ROOT_INO, None, &cancel)
                    .await
                    .is_ok()
            );
        });
    }
}
