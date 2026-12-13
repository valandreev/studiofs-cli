use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use studiofs_meta::types::Ino;
use studiofs_meta::{FileLockLeaseAcquireOutcome, HardLockKind};

use super::{StudioVfs, VfsError, VfsResult, VfsState};
use crate::VfsMeta;
use crate::runtime::{MetaExecutor, run_meta};
use crate::{LockTier, OrderedMutex};

#[derive(Clone)]
pub(super) struct DistributedFlock {
    pub(super) lease_ttl: Duration,
    pub(super) retry_base_ms: u64,
    pub(super) retry_max_ms: u64,
}

/// File-level lock kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockKind {
    /// Shared (read) lock.
    Shared,
    /// Exclusive (write) lock.
    Exclusive,
    /// Unlock.
    Unlock,
}

/// Internal state for a file-level lock.
#[derive(Debug)]
pub(super) struct FileLock {
    kind: LockKind,
    owner: u64,
    /// Per-owner shared lock reference counts (only meaningful when `kind == Shared`).
    shared_counts: HashMap<u64, u32>,
}

impl FileLock {
    fn downgrade(&mut self) {
        self.kind = LockKind::Shared;
        self.shared_counts.clear();
        self.shared_counts.insert(self.owner, 1);
        self.owner = 0;
    }
}

pub(super) struct FileLockState {
    pub(super) file_locks: OrderedMutex<HashMap<Ino, FileLock>>,
    pending_acquires: OrderedMutex<HashSet<Ino>>,
    #[cfg(test)]
    backend: std::sync::OnceLock<tests::Backend>,
    pub(super) lock_notify: tokio::sync::Notify,
}

impl FileLockState {
    pub(super) fn new() -> Self {
        Self {
            file_locks: OrderedMutex::new(HashMap::new(), LockTier::FileLock),
            pending_acquires: OrderedMutex::new(HashSet::new(), LockTier::FileLock),
            #[cfg(test)]
            backend: std::sync::OnceLock::new(),
            lock_notify: tokio::sync::Notify::new(),
        }
    }
}

fn file_lock_allows(entry: Option<&FileLock>, op: LockKind, owner: u64) -> bool {
    match entry {
        None => true,
        Some(entry) => match op {
            LockKind::Shared => {
                entry.kind == LockKind::Shared
                    || (entry.kind == LockKind::Exclusive && entry.owner == owner)
            }
            LockKind::Exclusive => match entry.kind {
                LockKind::Unlock => true,
                LockKind::Exclusive => entry.owner == owner,
                LockKind::Shared => {
                    entry.shared_counts.len() == 1 && entry.shared_counts.contains_key(&owner)
                }
            },
            LockKind::Unlock => true,
        },
    }
}

/// Owns the inode reservation until local commit or remote rollback finishes.
/// Never drop this while holding either file-lock mutex.
struct FlockReservation {
    state: Arc<VfsState>,
    meta: MetaExecutor<dyn VfsMeta>,
    ino: Ino,
    lease_ttl: Duration,
    previous: Option<LockKind>,
}

impl Drop for FlockReservation {
    fn drop(&mut self) {
        self.state
            .file_lock
            .pending_acquires
            .lock()
            .remove(&self.ino);
        self.state.file_lock.lock_notify.notify_waiters();
    }
}

impl FlockReservation {
    async fn apply(&self, op: LockKind) -> VfsResult<bool> {
        let ino = self.ino;
        #[cfg(test)]
        if self.state.file_lock.backend.get().is_some() {
            let state = self.state.clone();
            return run_meta(self.meta.clone(), move |_| {
                state
                    .file_lock
                    .backend
                    .get()
                    .unwrap()
                    .operation(tests::Step::Lease(op))
            })
            .await;
        }
        let meta = self.meta.clone();
        match op {
            LockKind::Shared | LockKind::Exclusive => {
                let kind = match op {
                    LockKind::Shared => HardLockKind::Shared,
                    LockKind::Exclusive => HardLockKind::Exclusive,
                    LockKind::Unlock => unreachable!("unlock handled above"),
                };
                let lease_ttl = self.lease_ttl;
                let outcome = run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                    engine.acquire_file_lock_lease(ino, kind, lease_ttl)
                })
                .await?;
                Ok(matches!(outcome, FileLockLeaseAcquireOutcome::Acquired(_)))
            }
            LockKind::Unlock => {
                run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                    engine.release_file_lock_lease(ino)
                })
                .await?;
                Ok(true)
            }
        }
    }

    async fn finish_cancelled(&self, op: LockKind) {
        if self.previous == Some(LockKind::Exclusive) && op == LockKind::Shared {
            // A peer can join immediately after the downgrade. Reacquiring
            // Exclusive is no longer safe, so retain the owner's granted mode.
            let mut locks = self.state.file_lock.file_locks.lock();
            if let Some(entry) = locks.get_mut(&self.ino) {
                entry.downgrade();
            }
            return;
        }
        // PostgreSQL leases are per client, not per local owner. A reentrant
        // acquire must leave the existing lease intact, including conversions.
        let restore = self.previous.unwrap_or(LockKind::Unlock);
        if restore != op && !matches!(self.apply(restore).await, Ok(true)) {
            tracing::warn!(
                ino = self.ino,
                ?restore,
                "failed to roll back distributed flock"
            );
        }
    }

    async fn sync(&self) -> VfsResult<()> {
        #[cfg(test)]
        let state = self.state.clone();
        run_meta(self.meta.clone(), move |engine| {
            #[cfg(test)]
            if let Some(b) = state.file_lock.backend.get() {
                return b.operation(tests::Step::Sync).map(|_| ());
            }
            engine.sync_metadata()
        })
        .await
    }

    async fn acquire(self, op: LockKind, cancelled: Arc<AtomicBool>) -> VfsResult<Option<Self>> {
        let downgrade = self.previous == Some(LockKind::Exclusive) && op == LockKind::Shared;
        if downgrade {
            // Sync while we still hold Exclusive. After granting Shared the
            // backend may admit peers, so no fallible sync can follow it.
            self.sync().await?;
            if cancelled.load(Ordering::Relaxed) {
                return Ok(None);
            }
        }
        if !self.apply(op).await? {
            return Ok(None);
        }
        if !downgrade
            && !cancelled.load(Ordering::Relaxed)
            && let Err(error) = self.sync().await
        {
            self.finish_cancelled(op).await;
            return Err(error);
        }
        Ok(Some(self))
    }

    async fn release(self, vfs: Arc<StudioVfs>) -> VfsResult<()> {
        let flush = async {
            #[cfg(test)]
            if self.state.file_lock.backend.get().is_some() {
                let state = self.state.clone();
                run_meta(self.meta.clone(), move |_| {
                    state
                        .file_lock
                        .backend
                        .get()
                        .unwrap()
                        .operation(tests::Step::Flush)
                })
                .await?;
            }
            vfs.flush(self.ino).await?;
            #[cfg(test)]
            let state = self.state.clone();
            run_meta(self.meta.clone(), move |engine| {
                #[cfg(test)]
                if let Some(backend) = state.file_lock.backend.get() {
                    backend.operation(tests::Step::FlushMetadata)?;
                }
                engine.flush_metadata()?;
                Ok(())
            })
            .await
        }
        .await;
        let release = self.apply(LockKind::Unlock).await;
        flush.and(release.map(|_| ()))
    }
}

/// Dropping run_meta's waiter cannot stop an already submitted blocking call.
/// Transfer the same future to shutdown-owned cleanup so a late grant cannot
/// race a subsequent owner or leave a renewed lease without a local holder.
struct FlockAttempt<'a> {
    vfs: &'a StudioVfs,
    runtime: tokio::runtime::Handle,
    op: LockKind,
    cancelled: Arc<AtomicBool>,
    work: Option<futures::future::BoxFuture<'static, VfsResult<Option<FlockReservation>>>>,
}

impl Drop for FlockAttempt<'_> {
    fn drop(&mut self) {
        if let Some(work) = self.work.take() {
            self.cancelled.store(true, Ordering::Relaxed);
            let op = self.op;
            self.vfs
                .spawn_background_cleanup_task_on(&self.runtime, async move {
                    if let Ok(Some(lease)) = work.await {
                        lease.finish_cancelled(op).await;
                    }
                });
        }
    }
}

impl StudioVfs {
    async fn wait_for_flock_retry(&self, wait: impl Future<Output = ()>) {
        let shutdown = self.state.shutdown.shutdown_notify.notified();
        if !self.shutdown_requested() {
            tokio::select! {
                _ = wait => {}
                _ = shutdown => {}
            }
        }
    }

    /// Acquire or release a file-level lock (flock semantics).
    ///
    /// - `Shared`: multiple readers allowed, blocks if exclusive lock held by another owner.
    /// - `Exclusive`: single writer, blocks if any lock held by another owner.
    /// - `Unlock`: release the lock.
    ///
    /// If `blocking` is false and the lock cannot be acquired, returns `VfsError::WouldBlock`.
    pub async fn flock(
        self: &Arc<Self>,
        ino: Ino,
        op: LockKind,
        owner: u64,
        blocking: bool,
    ) -> VfsResult<()> {
        let distributed = self.distributed_flock.as_ref();
        #[cfg(test)]
        let distributed =
            distributed.or_else(|| self.state.file_lock.backend.get().map(|b| &b.cfg));
        loop {
            // Declare admission before the attempt so cancellation registers
            // cleanup before shutdown can acquire the gate and join tasks.
            let admission = self.try_mutating_operation_admission()?;
            self.reject_private_store_ino(ino)?;
            let notified = self.state.file_lock.lock_notify.notified();
            let mut reservation = None;
            let local_allowed = {
                let mut pending = self.state.file_lock.pending_acquires.lock();
                // All local owners share one remote lease, including conversions
                // and the final unlock. Never overlap their remote operations.
                if pending.contains(&ino) {
                    false
                } else {
                    let locks = self.state.file_lock.file_locks.lock();
                    if file_lock_allows(locks.get(&ino), op, owner) {
                        if let Some(cfg) = distributed {
                            pending.insert(ino);
                            reservation = Some(FlockReservation {
                                state: self.state.clone(),
                                meta: self.meta.clone(),
                                ino,
                                lease_ttl: cfg.lease_ttl,
                                previous: locks.get(&ino).map(|entry| entry.kind),
                            });
                        }
                        true
                    } else {
                        false
                    }
                }
            };
            if !local_allowed {
                if !blocking && op != LockKind::Unlock {
                    return Err(VfsError::WouldBlock);
                }
                drop(admission);
                self.wait_for_flock_retry(notified).await;
                continue;
            }

            if op == LockKind::Unlock {
                let (had_local_lock, release_remote_lock) = {
                    let mut locks = self.state.file_lock.file_locks.lock();
                    let mut had = false;
                    let mut release_remote = false;
                    if let Some(entry) = locks.get_mut(&ino) {
                        match entry.kind {
                            LockKind::Shared => {
                                if let Some(shared_count) = entry.shared_counts.get_mut(&owner) {
                                    had = true;
                                    *shared_count = shared_count.saturating_sub(1);
                                    if *shared_count == 0 {
                                        entry.shared_counts.remove(&owner);
                                    }
                                }
                                if entry.shared_counts.is_empty() {
                                    release_remote = true;
                                    locks.remove(&ino);
                                }
                            }
                            LockKind::Exclusive if entry.owner == owner => {
                                had = true;
                                release_remote = true;
                                locks.remove(&ino);
                            }
                            _ => {}
                        }
                    }
                    (had, release_remote)
                };

                if release_remote_lock && let Some(lease) = reservation.take() {
                    // Once the last local owner is removed, the entire release
                    // belongs to shutdown, even if the caller drops its waiter.
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let vfs = self.clone();
                    self.spawn_background_cleanup_task_on(
                        &tokio::runtime::Handle::current(),
                        async move {
                            let result = lease.release(vfs).await;
                            if let Err(Err(_)) = tx.send(result) {
                                tracing::warn!(ino, "cancelled flock release failed");
                            }
                        },
                    );
                    drop(admission);
                    return rx
                        .await
                        .map_err(|_| VfsError::Other("flock release task stopped".into()))?;
                }
                if had_local_lock && reservation.is_none() {
                    self.state.file_lock.lock_notify.notify_waiters();
                }
                return Ok(());
            }

            if let (Some(cfg), Some(lease)) = (distributed, reservation.take()) {
                let cancelled = Arc::new(AtomicBool::new(false));
                let mut attempt = FlockAttempt {
                    vfs: self,
                    runtime: tokio::runtime::Handle::current(),
                    op,
                    work: Some(Box::pin(lease.acquire(op, cancelled.clone()))),
                    cancelled,
                };
                let result = attempt.work.as_mut().expect("new flock attempt").await;
                attempt.work = None;
                reservation = result?;
                if reservation.is_none() {
                    if !blocking {
                        return Err(VfsError::WouldBlock);
                    }
                    let retry_delay_ms = cfg.retry_base_ms.min(cfg.retry_max_ms);
                    drop(attempt);
                    drop(admission);
                    self.wait_for_flock_retry(tokio::time::sleep(Duration::from_millis(
                        retry_delay_ms,
                    )))
                    .await;
                    continue;
                }
            }

            let committed = {
                let mut locks = self.state.file_lock.file_locks.lock();
                match op {
                    LockKind::Shared => {
                        let entry = locks.entry(ino).or_insert(FileLock {
                            kind: LockKind::Unlock,
                            owner: 0,
                            shared_counts: HashMap::new(),
                        });
                        match entry.kind {
                            LockKind::Unlock | LockKind::Shared => {
                                entry.kind = LockKind::Shared;
                                entry.owner = 0;
                                entry
                                    .shared_counts
                                    .entry(owner)
                                    .and_modify(|count| *count = count.saturating_add(1))
                                    .or_insert(1);
                                true
                            }
                            LockKind::Exclusive if entry.owner == owner => {
                                entry.downgrade();
                                true
                            }
                            _ => false,
                        }
                    }
                    LockKind::Exclusive => {
                        let entry = locks.entry(ino).or_insert(FileLock {
                            kind: LockKind::Unlock,
                            owner: 0,
                            shared_counts: HashMap::new(),
                        });
                        match entry.kind {
                            LockKind::Unlock => {
                                *entry = FileLock {
                                    kind: LockKind::Exclusive,
                                    owner,
                                    shared_counts: HashMap::new(),
                                };
                                true
                            }
                            LockKind::Shared
                                if entry.shared_counts.len() == 1
                                    && entry.shared_counts.contains_key(&owner) =>
                            {
                                entry.kind = LockKind::Exclusive;
                                entry.owner = owner;
                                entry.shared_counts.clear();
                                true
                            }
                            LockKind::Exclusive if entry.owner == owner => true,
                            _ => false,
                        }
                    }
                    LockKind::Unlock => true,
                }
            };
            if committed {
                return Ok(());
            }
            if let Some(lease) = reservation {
                lease.finish_cancelled(op).await;
            }
            if !blocking {
                return Err(VfsError::WouldBlock);
            }
            drop(admission);
            self.wait_for_flock_retry(notified).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{DataStoreConfig, VfsConfig};
    use super::*;
    use std::sync::Arc;
    use studiofs_meta::schema::{CURRENT_FORMAT_VERSION, FormatInfo, MetadataConfig};
    use studiofs_meta::{MetaFormat, RedbMetaEngine};
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    fn test_format_info(volume_suffix: &str) -> FormatInfo {
        let volume_name = format!("locking-{volume_suffix}-{}", std::process::id());
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: volume_name.clone(),
            uuid: format!("locking-uuid-{volume_suffix}"),
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "studiofs-test".into(),
            access_key: "test".into(),
            secret_key: "test".into(),
            region: "us-east-1".into(),
            data_prefix: format!("{volume_name}/objects/"),
            metadata: MetadataConfig::default(),
            encryption: studiofs_meta::EncryptionConfig::new(
                [0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH],
            ),
            block_size: 4 * 1024 * 1024,
        }
    }

    fn make_test_vfs(
        tmp: &TempDir,
        volume_suffix: &str,
    ) -> (Arc<Runtime>, Arc<StudioVfs>, Arc<RedbMetaEngine>) {
        let db_path = tmp.path().join("meta.redb");
        let meta = Arc::new(RedbMetaEngine::open(&db_path).expect("open RedbMetaEngine"));
        meta.init_root(0, 0).expect("init root");

        let format_info = test_format_info(volume_suffix);
        meta.set_format_info(&format_info).expect("set format info");
        let data_config = DataStoreConfig::from(&format_info);

        let cache_dir = tmp.path().join("cache");
        let rt = Arc::new(Runtime::new().expect("runtime"));
        let _guard = rt.enter();
        let vfs = StudioVfs::new(
            meta.clone(),
            &data_config,
            cache_dir.to_str().expect("cache dir str"),
            64 * 1024 * 1024,
            32 * 1024 * 1024,
            VfsConfig::default()
                .try_into()
                .expect("default VFS config should validate"),
        )
        .expect("create vfs");
        vfs.start().expect("start vfs background workers");
        (rt, vfs, meta)
    }

    #[test]
    fn shared_unlock_requires_matching_owner() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "shared-unlock-owner");
        let file = vfs
            .create(1, b"shared.txt", 1000, 1000, 0o644)
            .expect("create file");

        rt.block_on(async {
            vfs.flock(file.ino, LockKind::Shared, 1, false)
                .await
                .expect("owner 1 shared lock");
            vfs.flock(file.ino, LockKind::Shared, 2, false)
                .await
                .expect("owner 2 shared lock");

            vfs.flock(file.ino, LockKind::Unlock, 3, false)
                .await
                .expect("foreign unlock should be a no-op");

            let blocked = vfs.flock(file.ino, LockKind::Exclusive, 4, false).await;
            assert!(matches!(blocked, Err(VfsError::WouldBlock)));

            vfs.flock(file.ino, LockKind::Unlock, 1, false)
                .await
                .expect("owner 1 unlock");
            let still_blocked = vfs.flock(file.ino, LockKind::Exclusive, 4, false).await;
            assert!(matches!(still_blocked, Err(VfsError::WouldBlock)));

            vfs.flock(file.ino, LockKind::Unlock, 2, false)
                .await
                .expect("owner 2 unlock");
            vfs.flock(file.ino, LockKind::Exclusive, 4, false)
                .await
                .expect("exclusive lock after final shared unlock");
        });
    }

    #[test]
    fn exclusive_upgrade_requires_sole_shared_owner() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "shared-upgrade-owner");
        let file = vfs
            .create(1, b"upgrade.txt", 1000, 1000, 0o644)
            .expect("create file");

        rt.block_on(async {
            vfs.flock(file.ino, LockKind::Shared, 1, false)
                .await
                .expect("owner 1 shared lock");
            vfs.flock(file.ino, LockKind::Shared, 2, false)
                .await
                .expect("owner 2 shared lock");

            let blocked = vfs.flock(file.ino, LockKind::Exclusive, 1, false).await;
            assert!(matches!(blocked, Err(VfsError::WouldBlock)));

            vfs.flock(file.ino, LockKind::Unlock, 2, false)
                .await
                .expect("owner 2 unlock");
            vfs.flock(file.ino, LockKind::Exclusive, 1, false)
                .await
                .expect("owner 1 can upgrade once sole remaining shared owner");
        });
    }

    #[test]
    fn pending_acquire_serializes_shared_and_exclusive_attempts() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "pending-conflict");
        let ino = vfs.create(1, b"pending", 1000, 1000, 0o644).unwrap().ino;
        vfs.state.file_lock.pending_acquires.lock().insert(ino);
        rt.block_on(async {
            for op in [LockKind::Exclusive, LockKind::Shared] {
                assert!(matches!(
                    vfs.flock(ino, op, 1, false).await,
                    Err(VfsError::WouldBlock)
                ));
            }
        });
    }

    #[test]
    fn blocking_flock_rechecks_after_pending_acquire_resolves() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "pending-recheck");
        let file = vfs
            .create(1, b"pending.txt", 1000, 1000, 0o644)
            .expect("create file");

        rt.block_on(async {
            vfs.state.file_lock.pending_acquires.lock().insert(file.ino);
            let mut waiter = Box::pin(vfs.flock(file.ino, LockKind::Exclusive, 2, true));
            assert!(futures::poll!(&mut waiter).is_pending());

            vfs.state
                .file_lock
                .pending_acquires
                .lock()
                .remove(&file.ino);
            vfs.state.file_lock.lock_notify.notify_waiters();

            tokio::time::timeout(LIMIT, waiter)
                .await
                .expect("waiter task should complete")
                .expect("waiter should acquire after pending state is cleared");
        });
    }

    const LIMIT: Duration = Duration::from_secs(5);

    use Step::*;

    #[derive(Debug, Copy, Clone, PartialEq, Eq)]
    pub(super) enum Step {
        Lease(LockKind),
        Sync,
        Flush,
        FlushMetadata,
    }

    pub(super) struct Backend {
        pub(super) cfg: DistributedFlock,
        calls: std::sync::Mutex<Vec<Step>>,
        pause: Step,
        entered: tokio::sync::Notify,
        resume: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        blocked: std::sync::Mutex<Option<LockKind>>,
        fail_sync: std::sync::atomic::AtomicBool,
    }

    impl Backend {
        pub(super) fn operation(&self, op: Step) -> studiofs_meta::MetaResult<bool> {
            let first = {
                let mut calls = self.calls.lock().unwrap();
                let first = !calls.contains(&op);
                calls.push(op);
                first
            };
            if first && op == self.pause {
                self.entered.notify_one();
                self.resume
                    .lock()
                    .unwrap()
                    .recv_timeout(LIMIT)
                    .expect("resume metadata");
            }
            if op == Sync
                && self
                    .fail_sync
                    .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                return Err(studiofs_meta::MetaError::Storage(
                    "injected sync failure".into(),
                ));
            }
            Ok(!matches!(op, Lease(kind) if *self.blocked.lock().unwrap() == Some(kind)))
        }
    }

    fn install_backend(vfs: &StudioVfs, pause: Step) -> std::sync::mpsc::Sender<()> {
        let (tx, rx) = std::sync::mpsc::channel();
        assert!(
            vfs.state
                .file_lock
                .backend
                .set(Backend {
                    cfg: DistributedFlock {
                        lease_ttl: LIMIT,
                        retry_base_ms: 1,
                        retry_max_ms: 1
                    },
                    calls: Default::default(),
                    pause,
                    entered: Default::default(),
                    resume: std::sync::Mutex::new(rx),
                    blocked: Default::default(),
                    fail_sync: false.into(),
                })
                .is_ok()
        );
        tx
    }

    fn cancel_at(pause: Step) {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "cancel");
        let ino = vfs.create(1, b"cancel", 1000, 1000, 0o644).unwrap().ino;
        let resume = install_backend(&vfs, pause);
        let backend = vfs.state.file_lock.backend.get().unwrap();
        rt.block_on(async {
            let mut first = Box::pin(vfs.flock(ino, LockKind::Exclusive, 1, false));
            tokio::select! {
                result = &mut first => panic!("early result {result:?}"),
                result = tokio::time::timeout(LIMIT, backend.entered.notified()) => result.unwrap(),
            }
            let mut waiter = Box::pin(vfs.flock(ino, LockKind::Exclusive, 2, true));
            assert!(futures::poll!(&mut waiter).is_pending());
            drop(first);
            resume.send(()).unwrap();
            tokio::time::timeout(LIMIT, waiter)
                .await
                .expect("waiter must wake")
                .unwrap();
            let calls = backend.calls.lock().unwrap();
            let unlock = calls
                .iter()
                .position(|op| *op == Lease(LockKind::Unlock))
                .expect("cancelled lease released");
            assert_eq!(unlock, if pause == Sync { 2 } else { 1 }, "{calls:?}");
            assert_eq!(&calls[unlock + 1..], &[Lease(LockKind::Exclusive), Sync]);
        });
    }

    #[test]
    fn cancelled_during_acquire_wakes_waiter() {
        cancel_at(Lease(LockKind::Exclusive));
    }

    #[test]
    fn cancelled_during_sync_wakes_waiter() {
        cancel_at(Sync);
    }

    #[test]
    fn sync_failure_releases_lease_before_return() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "sync-error");
        let ino = vfs.create(1, b"sync", 1000, 1000, 0o644).unwrap().ino;
        let _resume = install_backend(&vfs, Lease(LockKind::Shared));
        let backend = vfs.state.file_lock.backend.get().unwrap();
        backend
            .fail_sync
            .store(true, std::sync::atomic::Ordering::Relaxed);
        rt.block_on(async {
            let result = vfs.flock(ino, LockKind::Exclusive, 1, false).await;
            assert!(matches!(result, Err(VfsError::Meta(studiofs_meta::MetaError::Storage(msg))) if msg == "injected sync failure"));
            assert_eq!(*backend.calls.lock().unwrap(), [Lease(LockKind::Exclusive), Sync, Lease(LockKind::Unlock)]);
            vfs.flock(ino, LockKind::Exclusive, 2, false).await.unwrap();
        });
    }

    #[test]
    fn failed_shared_join_and_upgrade_preserve_existing_lease() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "conversion");
        let ino = vfs.create(1, b"conversion", 1000, 1000, 0o644).unwrap().ino;
        let _resume = install_backend(&vfs, Lease(LockKind::Unlock));
        let backend = vfs.state.file_lock.backend.get().unwrap();
        rt.block_on(async {
            vfs.flock(ino, LockKind::Shared, 1, false).await.unwrap();
            for (op, owner) in [(LockKind::Shared, 2), (LockKind::Exclusive, 1)] {
                backend
                    .fail_sync
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                assert!(matches!(
                    vfs.flock(ino, op, owner, false).await,
                    Err(VfsError::Meta(_))
                ));
                assert!(matches!(
                    vfs.flock(ino, LockKind::Exclusive, 3, false).await,
                    Err(VfsError::WouldBlock)
                ));
            }
            assert_eq!(
                *backend.calls.lock().unwrap(),
                [
                    Lease(LockKind::Shared),
                    Sync,
                    Lease(LockKind::Shared),
                    Sync,
                    Lease(LockKind::Exclusive),
                    Sync,
                    Lease(LockKind::Shared),
                ]
            );
        });
    }

    #[test]
    fn cancelled_final_unlock_finishes_once_before_next_owner() {
        for pause in [Lease(LockKind::Unlock), Flush, FlushMetadata] {
            let tmp = studiofs_test_support::workspace_target_tempdir("test-");
            let (rt, vfs, _meta) = make_test_vfs(&tmp, "unlock");
            let ino = vfs.create(1, b"unlock", 1000, 1000, 0o644).unwrap().ino;
            let resume = install_backend(&vfs, pause);
            let backend = vfs.state.file_lock.backend.get().unwrap();
            rt.block_on(async {
                vfs.flock(ino, LockKind::Exclusive, 1, false).await.unwrap();
                let mut unlock = Box::pin(vfs.flock(ino, LockKind::Unlock, 1, false));
                tokio::select! {
                    result = &mut unlock => panic!("early unlock {result:?}"),
                    result = tokio::time::timeout(LIMIT, backend.entered.notified()) => result.unwrap(),
                }
                let notified = vfs.state.file_lock.lock_notify.notified();
                tokio::pin!(notified);
                drop(unlock);
                assert!(futures::poll!(&mut notified).is_pending());
                assert!(matches!(vfs.flock(ino, LockKind::Exclusive, 2, false).await, Err(VfsError::WouldBlock)));
                let mut waiter = Box::pin(vfs.flock(ino, LockKind::Exclusive, 2, true));
                assert!(futures::poll!(&mut waiter).is_pending());
                resume.send(()).unwrap();
                tokio::time::timeout(LIMIT, waiter).await.unwrap().unwrap();
                assert_eq!(*backend.calls.lock().unwrap(), [Lease(LockKind::Exclusive), Sync, Flush, FlushMetadata, Lease(LockKind::Unlock), Lease(LockKind::Exclusive), Sync]);
            });
        }
    }

    #[test]
    fn shutdown_joins_cancelled_flock_before_close() {
        for op in [LockKind::Exclusive, LockKind::Unlock] {
            let tmp = studiofs_test_support::workspace_target_tempdir("test-");
            let (rt, vfs, _meta) = make_test_vfs(&tmp, "shutdown");
            let ino = vfs.create(1, b"lock", 1000, 1000, 0o644).unwrap().ino;
            let resume = install_backend(&vfs, Lease(op));
            let backend = vfs.state.file_lock.backend.get().unwrap();
            rt.block_on(async {
                if op == LockKind::Unlock {
                    vfs.flock(ino, LockKind::Exclusive, 1, false).await.unwrap();
                }
                let mut active = Box::pin(vfs.flock(ino, op, 1, false));
                tokio::select! {
                    result = &mut active => panic!("early result {result:?}"),
                    result = tokio::time::timeout(LIMIT, backend.entered.notified()) => result.unwrap(),
                }
                let mut waiter = Box::pin(vfs.flock(ino, LockKind::Shared, 2, true));
                assert!(futures::poll!(&mut waiter).is_pending());
                let cleanup = &vfs.state.shutdown.background_cleanup_tasks;
                if op == LockKind::Unlock {
                    assert!(!cleanup.lock().is_empty());
                }
                let mut shutdown = Box::pin(vfs.shutdown(Duration::ZERO));
                assert!(futures::poll!(&mut shutdown).is_pending());
                assert!(vfs.shutdown_requested());
                let token = &vfs.state.shutdown.background_shutdown_token;
                if op == LockKind::Exclusive {
                    assert!(!token.is_cancelled(), "shutdown crossed active acquisition");
                }
                drop(active);
                if op == LockKind::Exclusive {
                    assert!(!cleanup.lock().is_empty());
                }
                tokio::select! {
                    result = &mut shutdown => panic!("closed before release {result:?}"),
                    result = tokio::time::timeout(LIMIT, async {
                        token.cancelled().await;
                        while !cleanup.lock().is_empty() {
                            tokio::task::yield_now().await;
                        }
                    }) => result.expect("shutdown must take ownership of cleanup"),
                }
                assert!(matches!(tokio::time::timeout(LIMIT, waiter).await.unwrap(), Err(VfsError::Other(_))));
                assert!(futures::poll!(&mut shutdown).is_pending());
                resume.send(()).unwrap();
                tokio::time::timeout(LIMIT, shutdown).await.unwrap().unwrap();
                assert!(!vfs.state.file_lock.pending_acquires.lock().contains(&ino));
                let calls = backend.calls.lock().unwrap();
                assert_eq!(calls.last(), Some(&Lease(LockKind::Unlock)));
                assert_eq!(calls.iter().filter(|&&step| step == Lease(LockKind::Unlock)).count(), 1);
            });
        }
    }

    #[test]
    fn shutdown_rejects_late_acquire_and_unlock() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "late");
        let ino = vfs.create(1, b"late", 1000, 1000, 0o644).unwrap().ino;
        let _resume = install_backend(&vfs, Lease(LockKind::Shared));
        let backend = vfs.state.file_lock.backend.get().unwrap();
        rt.block_on(async {
            vfs.flock(ino, LockKind::Exclusive, 1, false).await.unwrap();
            vfs.shutdown(Duration::ZERO).await.unwrap();
            for op in [LockKind::Exclusive, LockKind::Unlock] {
                assert!(matches!(vfs.flock(ino, op, 1, false).await, Err(VfsError::Other(message)) if message == "VFS is shutting down"));
            }
            assert_eq!(*backend.calls.lock().unwrap(), [Lease(LockKind::Exclusive), Sync]);
            assert_eq!(vfs.state.file_lock.file_locks.lock()[&ino].owner, 1);
        });
    }

    #[test]
    fn cancelled_downgrade_during_sync_keeps_exclusive() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "cancel-down");
        let ino = vfs.create(1, b"down", 1000, 1000, 0o644).unwrap().ino;
        rt.block_on(async {
            vfs.flock(ino, LockKind::Exclusive, 1, false).await.unwrap();
            let resume = install_backend(&vfs, Sync);
            let backend = vfs.state.file_lock.backend.get().unwrap();
            let mut down = Box::pin(vfs.flock(ino, LockKind::Shared, 1, false));
            tokio::select! {
                result = &mut down => panic!("early downgrade {result:?}"),
                result = tokio::time::timeout(LIMIT, backend.entered.notified()) => result.unwrap(),
            }
            let done = vfs.state.file_lock.lock_notify.notified();
            drop(down);
            resume.send(()).unwrap();
            tokio::time::timeout(LIMIT, done).await.unwrap();
            assert!(matches!(
                vfs.flock(ino, LockKind::Shared, 2, false).await,
                Err(VfsError::WouldBlock)
            ));
            assert_eq!(*backend.calls.lock().unwrap(), [Sync]);
            assert_eq!(
                vfs.state.file_lock.file_locks.lock()[&ino].kind,
                LockKind::Exclusive
            );
        });
    }

    #[test]
    fn cancelled_applied_downgrade_keeps_shared_owner_when_peer_joins() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "downgrade");
        let ino = vfs.create(1, b"down", 1000, 1000, 0o644).unwrap().ino;
        let resume = install_backend(&vfs, Lease(LockKind::Shared));
        let backend = vfs.state.file_lock.backend.get().unwrap();
        rt.block_on(async {
            vfs.flock(ino, LockKind::Exclusive, 1, false).await.unwrap();
            let mut down = Box::pin(vfs.flock(ino, LockKind::Shared, 1, false));
            tokio::select! {
                result = &mut down => panic!("early downgrade {result:?}"),
                result = tokio::time::timeout(LIMIT, backend.entered.notified()) => result.unwrap(),
            }
            *backend.blocked.lock().unwrap() = Some(LockKind::Exclusive);
            let done = vfs.state.file_lock.lock_notify.notified();
            drop(down);
            resume.send(()).unwrap();
            tokio::time::timeout(LIMIT, done).await.unwrap();
            vfs.flock(ino, LockKind::Shared, 2, false).await.unwrap();
            vfs.flock(ino, LockKind::Unlock, 2, false).await.unwrap();
            assert!(matches!(
                vfs.flock(ino, LockKind::Exclusive, 2, false).await,
                Err(VfsError::WouldBlock)
            ));
            assert_eq!(
                *backend.calls.lock().unwrap(),
                [
                    Lease(LockKind::Exclusive),
                    Sync,
                    Sync,
                    Lease(LockKind::Shared),
                    Lease(LockKind::Shared),
                    Sync
                ]
            );
        });
    }

    #[test]
    fn failed_sync_and_blocked_downgrade_preserve_exclusive_without_reacquiring() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "down-error");
        let ino = vfs.create(1, b"down", 1000, 1000, 0o644).unwrap().ino;
        let _resume = install_backend(&vfs, Lease(LockKind::Unlock));
        let backend = vfs.state.file_lock.backend.get().unwrap();
        rt.block_on(async {
            vfs.flock(ino, LockKind::Exclusive, 1, false).await.unwrap();
            backend.fail_sync.store(true, Ordering::Relaxed);
            assert!(matches!(
                vfs.flock(ino, LockKind::Shared, 1, false).await,
                Err(VfsError::Meta(_))
            ));
            assert!(matches!(
                vfs.flock(ino, LockKind::Shared, 2, false).await,
                Err(VfsError::WouldBlock)
            ));
            assert_eq!(
                *backend.calls.lock().unwrap(),
                [Lease(LockKind::Exclusive), Sync, Sync]
            );
            *backend.blocked.lock().unwrap() = Some(LockKind::Shared);
            assert!(matches!(
                vfs.flock(ino, LockKind::Shared, 1, false).await,
                Err(VfsError::WouldBlock)
            ));
            *backend.blocked.lock().unwrap() = None;
            assert!(matches!(
                vfs.flock(ino, LockKind::Shared, 2, false).await,
                Err(VfsError::WouldBlock)
            ));
            assert_eq!(
                *backend.calls.lock().unwrap(),
                [
                    Lease(LockKind::Exclusive),
                    Sync,
                    Sync,
                    Sync,
                    Lease(LockKind::Shared)
                ]
            );
        });
    }
}
